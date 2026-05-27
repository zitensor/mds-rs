use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};
use tokio::sync::RwLock;
use tracing::{debug, error, info, warn};

use super::ws_client::BaseWebsocketClient;
use super::ExchangeContext;
use crate::config::*;
use crate::protocol::{CorrelationID, CorrelationIDSource, TickerData};
use crate::ticker_aggregator::TickerEvent;

pub struct KucoinDataService {
    ctx: Arc<ExchangeContext>,
    symbols: Arc<RwLock<Vec<String>>>,
    new_symbols: Arc<RwLock<Vec<String>>>,
    last_symbol_md_time: Arc<RwLock<std::collections::HashMap<String, i64>>>,
    connected: Arc<RwLock<bool>>,
    sub_id: Arc<RwLock<u64>>,
}

impl KucoinDataService {
    pub fn new(ctx: ExchangeContext) -> Self {
        Self {
            ctx: Arc::new(ctx),
            symbols: Arc::new(RwLock::new(Vec::new())),
            new_symbols: Arc::new(RwLock::new(Vec::new())),
            last_symbol_md_time: Arc::new(RwLock::new(std::collections::HashMap::new())),
            connected: Arc::new(RwLock::new(false)),
            sub_id: Arc::new(RwLock::new(0)),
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

    async fn get_ws_endpoint(&self) -> Option<String> {
        let url = if self.ctx.product == "spot" {
            format!("{}/api/v1/bullet-public", REST_API_SPOT_KUCOIN)
        } else {
            format!("{}/api/v1/bullet-public", REST_API_FUT_KUCOIN)
        };

        let client = reqwest::Client::new();
        match client.post(&url).send().await {
            Ok(resp) => match resp.json::<Value>().await {
                Ok(data) => {
                    if data.get("code").and_then(|v| v.as_str()) != Some("200000") {
                        error!("KuCoin token error: {:?}", data);
                        return None;
                    }
                    let ws_data = data.get("data")?;
                    let token = ws_data.get("token")?.as_str()?;
                    let servers = ws_data.get("instanceServers")?.as_array()?;
                    let server = servers.first()?;
                    let endpoint = server.get("endpoint")?.as_str()?;
                    let connect_id = uuid::Uuid::new_v4().to_string().replace('-', "");
                    Some(format!("{}?token={}&connectId={}", endpoint, token, connect_id))
                }
                Err(e) => {
                    error!("KuCoin parse token response error: {}", e);
                    None
                }
            },
            Err(e) => {
                error!("KuCoin get token error: {}", e);
                None
            }
        }
    }

    async fn run_connection_loop(self: Arc<Self>) {
        loop {
            let ws_url = match self.get_ws_endpoint().await {
                Some(url) => url,
                None => {
                    warn!("Failed to get KuCoin WS endpoint, retrying in 5s");
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    continue;
                }
            };

            let mut ws = BaseWebsocketClient::new(&ws_url, false, 5);
            if !ws.connect().await {
                tokio::time::sleep(Duration::from_secs(5)).await;
                continue;
            }

            // Wait for welcome message
            if let Some(msg) = ws.recv().await {
                if msg.get("type").and_then(|v| v.as_str()) == Some("welcome") {
                    info!("KuCoin WebSocket connected (welcome received)");
                } else {
                    warn!("KuCoin unexpected first message: {:?}", msg);
                }
            }

            *self.connected.write().await = true;

            // Re-subscribe
            self.re_subscribe_all(&mut ws).await;

            // Spawn ping task
            let self_ping = self.clone();
            let ping_handle = tokio::spawn(async move { self_ping.ping_loop().await });

            // Spawn monitor
            let self_mon = self.clone();
            let mon_handle = tokio::spawn(async move { self_mon.monitor_market_data().await });

            // Main receive + subscribe loop
            let mut ping_counter = 0u64;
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

                match tokio::time::timeout(Duration::from_secs(1), ws.recv()).await {
                    Ok(Some(data)) => {
                        if data.is_null() {
                            continue;
                        }
                        let msg_type = data.get("type").and_then(|v| v.as_str()).unwrap_or("");
                        match msg_type {
                            "pong" => { debug!("KuCoin pong"); }
                            "welcome" => {}
                            "ack" => { debug!("KuCoin subscription ack"); }
                            "message" => {
                                let ts = now_usec();
                                self.process_data(ts, &data).await;
                            }
                            _ => {
                                debug!("KuCoin unknown message type: {}", msg_type);
                            }
                        }
                    }
                    Ok(None) => {
                        info!("KuCoin WebSocket disconnected");
                        break;
                    }
                    Err(_) => {
                        // Timeout - send ping if needed
                        ping_counter += 1;
                        if ping_counter >= 15 {
                            let ping = json!({
                                "id": format!("{}", now_usec() / 1000),
                                "type": "ping"
                            });
                            ws.send_json(&ping).await;
                            ping_counter = 0;
                        }
                    }
                }

                if !*self.connected.read().await {
                    break;
                }
            }

            *self.connected.write().await = false;
            ping_handle.abort();
            mon_handle.abort();
            ws.disconnect().await;

            warn!("KuCoin disconnected, reconnecting in 5s...");
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    }

    async fn ping_loop(&self) {
        // Handled inline in the main loop above
        loop {
            tokio::time::sleep(Duration::from_secs(60)).await;
        }
    }

    async fn do_subscribe(&self, ws: &mut BaseWebsocketClient, new_symbols: Vec<String>) {
        for symbol in &new_symbols {
            let mut syms = self.symbols.write().await;
            syms.push(symbol.clone());

            let topic = if self.ctx.product == "spot" {
                format!("/market/ticker:{}", symbol)
            } else {
                format!("/contractMarket/tickerV2:{}", symbol)
            };

            let msg = json!({
                "type": "subscribe",
                "topic": topic,
                "response": true
            });

            info!("KuCoin subscribing: {}", topic);
            ws.send_json(&msg).await;

            let mut md = self.last_symbol_md_time.write().await;
            md.insert(symbol.to_lowercase(), now_usec());

            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        let mut sid = self.sub_id.write().await;
        *sid += 1;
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
        let topic = match raw_data.get("topic").and_then(|v| v.as_str()) {
            Some(t) => t.to_string(),
            None => return,
        };
        let subject = raw_data.get("subject").and_then(|v| v.as_str()).unwrap_or("");
        let data = match raw_data.get("data") {
            Some(d) => d,
            None => return,
        };

        match subject {
            "trade.ticker" => {
                // Spot ticker: topic = "/market/ticker:BTC-USDT"
                let parts: Vec<&str> = topic.split(':').collect();
                if parts.len() < 2 {
                    return;
                }
                let symbol = parts[1].to_string();

                let mut md = self.last_symbol_md_time.write().await;
                md.insert(symbol.to_lowercase(), timestamp);
                drop(md);

                let ticker = TickerData {
                    bid1p: data.get("bestBid").cloned().unwrap_or(Value::Null),
                    bid1s: data.get("bestBidSize").cloned().unwrap_or(Value::Null),
                    ask1p: data.get("bestAsk").cloned().unwrap_or(Value::Null),
                    ask1s: data.get("bestAskSize").cloned().unwrap_or(Value::Null),
                };
                let exch_ts = data.get("time").cloned().unwrap_or(json!(0));
                let seq = data.get("sequence").cloned().unwrap_or(Value::Null);
                let cid = CorrelationID::new(CorrelationIDSource::Ticker);

                let _ = self.ctx.ticker_tx.send(TickerEvent {
                    symbol,
                    ticker,
                    correlation_id: cid,
                    exch_timestamp: exch_ts,
                    seq,
                });
            }
            "tickerV2" => {
                // Futures ticker
                let symbol = data.get("symbol").and_then(|v| v.as_str()).unwrap_or("").to_string();
                if symbol.is_empty() {
                    return;
                }

                let mut md = self.last_symbol_md_time.write().await;
                md.insert(symbol.to_lowercase(), timestamp);
                drop(md);

                let ticker = TickerData {
                    bid1p: data.get("bestBidPrice").cloned().unwrap_or(Value::Null),
                    bid1s: data.get("bestBidSize").cloned().unwrap_or(Value::Null),
                    ask1p: data.get("bestAskPrice").cloned().unwrap_or(Value::Null),
                    ask1s: data.get("bestAskSize").cloned().unwrap_or(Value::Null),
                };
                // ts is in nanoseconds, convert to ms
                let ts_ns = data.get("ts").and_then(|v| v.as_i64()).unwrap_or(0);
                let exch_ts = json!(ts_ns / 1_000_000);
                let seq = data.get("sequence").cloned().unwrap_or(Value::Null);
                let cid = CorrelationID::new(CorrelationIDSource::Ticker);

                let _ = self.ctx.ticker_tx.send(TickerEvent {
                    symbol,
                    ticker,
                    correlation_id: cid,
                    exch_timestamp: exch_ts,
                    seq,
                });
            }
            _ => {
                debug!("KuCoin unknown subject: {}", subject);
            }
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
                    warn!("[{}] KuCoin no data for >10s, force reconnect", sym);
                    *self.connected.write().await = false;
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
