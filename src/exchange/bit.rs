use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};
use tokio::sync::RwLock;
use tracing::{debug, info, warn};

use super::ws_client::BaseWebsocketClient;
use super::ExchangeContext;
use crate::config::*;
use crate::protocol::{CorrelationID, CorrelationIDSource, TickerData};
use crate::ticker_aggregator::TickerEvent;

pub struct BitDataService {
    ctx: Arc<ExchangeContext>,
    symbols: Arc<RwLock<Vec<String>>>,
    new_symbols: Arc<RwLock<Vec<String>>>,
    last_symbol_md_time: Arc<RwLock<std::collections::HashMap<String, i64>>>,
    connected: Arc<RwLock<bool>>,
    wss_url: String,
}

impl BitDataService {
    pub fn new(ctx: ExchangeContext) -> Self {
        let wss_url = if ctx.simulated {
            match ctx.product.as_str() {
                "spot" => SIMULATED_WSS_API_SPOT_BIT.to_string(),
                _ => SIMULATED_WSS_API_FUTURES_BIT.to_string(),
            }
        } else {
            match ctx.product.as_str() {
                "spot" => WSS_API_SPOT_BIT.to_string(),
                _ => WSS_API_FUTURES_BIT.to_string(),
            }
        };

        Self {
            ctx: Arc::new(ctx),
            symbols: Arc::new(RwLock::new(Vec::new())),
            new_symbols: Arc::new(RwLock::new(Vec::new())),
            last_symbol_md_time: Arc::new(RwLock::new(std::collections::HashMap::new())),
            connected: Arc::new(RwLock::new(false)),
            wss_url,
        }
    }

    pub async fn subscribe_symbols(&self, symbols: Vec<String>) {
        let mut ns = self.new_symbols.write().await;
        ns.extend(symbols);
    }

    pub async fn start(self: Arc<Self>) {
        let s = self.clone();
        tokio::spawn(async move { s.run_connection_loop().await });
    }

    async fn run_connection_loop(self: Arc<Self>) {
        loop {
            let mut ws = BaseWebsocketClient::new(&self.wss_url, true, 5);
            if !ws.connect().await {
                tokio::time::sleep(Duration::from_secs(5)).await;
                continue;
            }
            *self.connected.write().await = true;
            self.ctx.metrics.set_exchange_connected(true);

            self.re_subscribe_all(&mut ws).await;

            let self_mon = self.clone();
            let mon_handle = tokio::spawn(async move { self_mon.monitor_market_data().await });

            loop {
                // Check new symbols
                {
                    let mut ns = self.new_symbols.write().await;
                    if !ns.is_empty() {
                        let new: Vec<String> = {
                            let syms = self.symbols.read().await;
                            ns.drain(..).filter(|s| !syms.contains(s)).collect()
                        };
                        if !new.is_empty() {
                            self.do_subscribe(&mut ws, new).await;
                        }
                    }
                }

                match ws.recv().await {
                    Some(data) if data.is_null() => continue,
                    Some(data) => {
                        let ts = now_usec();
                        self.process_data(ts, &data).await;
                    }
                    None => break,
                }

                if !*self.connected.read().await {
                    break;
                }
            }

            *self.connected.write().await = false;
            self.ctx.metrics.set_exchange_connected(false);
            mon_handle.abort();
            ws.disconnect().await;

            warn!("Bit.com disconnected, reconnecting in 5s...");
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    }

    async fn do_subscribe(&self, ws: &mut BaseWebsocketClient, new_symbols: Vec<String>) {
        let mut syms = self.symbols.write().await;

        let batch_size = 6;
        for chunk in new_symbols.chunks(batch_size) {
            let mut instruments: Vec<String> = Vec::new();
            for s in chunk {
                syms.push(s.clone());
                let mut md = self.last_symbol_md_time.write().await;
                md.insert(s.to_lowercase(), now_usec());
                instruments.push(s.clone());
            }

            let msg = if self.ctx.product == "spot" {
                json!({
                    "type": "subscribe",
                    "pairs": instruments,
                    "channels": ["depth1"],
                    "interval": "100ms"
                })
            } else {
                json!({
                    "type": "subscribe",
                    "instruments": instruments,
                    "channels": ["depth1"],
                    "interval": "100ms"
                })
            };

            info!("Bit.com subscribing: {:?}", instruments);
            ws.send_json(&msg).await;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    async fn re_subscribe_all(&self, ws: &mut BaseWebsocketClient) {
        let syms = {
            let s = self.symbols.read().await;
            s.clone()
        };
        {
            let mut s = self.symbols.write().await;
            s.clear();
        }
        {
            let mut m = self.last_symbol_md_time.write().await;
            m.clear();
        }
        if !syms.is_empty() {
            self.do_subscribe(ws, syms).await;
        }
    }

    async fn process_data(&self, timestamp: i64, raw_data: &Value) {
        let channel = match raw_data.get("channel").and_then(|v| v.as_str()) {
            Some(c) => c,
            None => return,
        };

        if channel == "subscription" {
            info!("Bit.com subscription ack: {:?}", raw_data.get("data"));
            return;
        }

        if channel != "depth1" {
            debug!("Bit.com unknown channel: {}", channel);
            return;
        }

        let data = match raw_data.get("data") {
            Some(d) => d,
            None => return,
        };

        let product = &self.ctx.product;

        if product == "spot" {
            // Spot: data.pair, data.best_bid/best_bid_qty/best_ask/best_ask_qty
            let symbol = match data.get("pair").and_then(|v| v.as_str()) {
                Some(s) => s.to_string(),
                None => return,
            };

            let mut md = self.last_symbol_md_time.write().await;
            md.insert(symbol.to_lowercase(), timestamp);
            drop(md);

            let ticker = TickerData {
                bid1p: data.get("best_bid").cloned().unwrap_or(Value::Null),
                bid1s: data.get("best_bid_qty").cloned().unwrap_or(Value::Null),
                ask1p: data.get("best_ask").cloned().unwrap_or(Value::Null),
                ask1s: data.get("best_ask_qty").cloned().unwrap_or(Value::Null),
            };
            let exch_ts = raw_data.get("timestamp").cloned().unwrap_or(json!(0));
            let seq = raw_data.get("timestamp").cloned().unwrap_or(Value::Null);
            let cid = CorrelationID::new(CorrelationIDSource::Ticker);

            let _ = self.ctx.ticker_tx.send(TickerEvent {
                symbol,
                ticker,
                correlation_id: cid,
                exch_timestamp: exch_ts,
                seq,
            });
        } else {
            // Futures: data.instrument_id, data.bids[0], data.asks[0]
            let symbol = match data.get("instrument_id").and_then(|v| v.as_str()) {
                Some(s) => s.to_string(),
                None => return,
            };

            let mut md = self.last_symbol_md_time.write().await;
            md.insert(symbol.to_lowercase(), timestamp);
            drop(md);

            let bids = data.get("bids").and_then(|v| v.as_array());
            let asks = data.get("asks").and_then(|v| v.as_array());

            let (bid_p, bid_s) = if let Some(b) = bids.and_then(|b| b.first()) {
                let arr = b.as_array();
                (
                    arr.and_then(|a| a.get(0)).cloned().unwrap_or(Value::Null),
                    arr.and_then(|a| a.get(1)).cloned().unwrap_or(Value::Null),
                )
            } else {
                (Value::Null, Value::Null)
            };

            let (ask_p, ask_s) = if let Some(a) = asks.and_then(|a| a.first()) {
                let arr = a.as_array();
                (
                    arr.and_then(|a| a.get(0)).cloned().unwrap_or(Value::Null),
                    arr.and_then(|a| a.get(1)).cloned().unwrap_or(Value::Null),
                )
            } else {
                (Value::Null, Value::Null)
            };

            let ticker = TickerData {
                bid1p: bid_p,
                bid1s: bid_s,
                ask1p: ask_p,
                ask1s: ask_s,
            };
            let exch_ts = raw_data.get("timestamp").cloned().unwrap_or(json!(0));
            let seq = raw_data.get("timestamp").cloned().unwrap_or(Value::Null);
            let cid = CorrelationID::new(CorrelationIDSource::Ticker);

            let _ = self.ctx.ticker_tx.send(TickerEvent {
                symbol,
                ticker,
                correlation_id: cid,
                exch_timestamp: exch_ts,
                seq,
            });
        }
    }

    async fn monitor_market_data(&self) {
        loop {
            tokio::time::sleep(Duration::from_secs(5)).await;
            let now = now_usec() / 1_000_000;
            let md = self.last_symbol_md_time.read().await;
            for (sym, last_time) in md.iter() {
                let last_sec = *last_time / 1_000_000;
                if now - last_sec > 10 {
                    warn!("[{}] Bit.com no data for >10s, force reconnect", sym);
                    *self.connected.write().await = false;
                    self.ctx.metrics.set_exchange_connected(false);
                    return;
                }
            }
        }
    }
}

fn now_usec() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_micros() as i64
}
