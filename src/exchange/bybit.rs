use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};
use tokio::sync::{mpsc, RwLock};
use tracing::{debug, info, warn};

use super::ws_client::BaseWebsocketClient;
use super::ExchangeContext;
use crate::config::{
    SIMULATED_WSS_API_BYBIT_INVERSE, SIMULATED_WSS_API_BYBIT_LINEAR,
    SIMULATED_WSS_API_BYBIT_SPOT, WSS_API_BYBIT_INVERSE, WSS_API_BYBIT_LINEAR,
    WSS_API_BYBIT_SPOT,
};
use crate::protocol::{CorrelationID, CorrelationIDSource, TickerData};
use crate::ticker_aggregator::TickerEvent;

pub struct BybitDataService {
    ctx: Arc<ExchangeContext>,
    symbols: Arc<RwLock<Vec<String>>>,
    new_symbols: Arc<RwLock<Vec<String>>>,
    last_symbol_md_time: Arc<RwLock<HashMap<String, i64>>>,
    connected: Arc<RwLock<bool>>,
    wss_url: String,
    req_id: Arc<RwLock<u64>>,
}

impl BybitDataService {
    pub fn new(ctx: ExchangeContext) -> Self {
        let wss_url = if ctx.simulated {
            match ctx.product.as_str() {
                "spot" => SIMULATED_WSS_API_BYBIT_SPOT.to_string(),
                "inverse" => SIMULATED_WSS_API_BYBIT_INVERSE.to_string(),
                _ => SIMULATED_WSS_API_BYBIT_LINEAR.to_string(),
            }
        } else {
            match ctx.product.as_str() {
                "spot" => WSS_API_BYBIT_SPOT.to_string(),
                "inverse" => WSS_API_BYBIT_INVERSE.to_string(),
                _ => WSS_API_BYBIT_LINEAR.to_string(),
            }
        };

        Self {
            ctx: Arc::new(ctx),
            symbols: Arc::new(RwLock::new(Vec::new())),
            new_symbols: Arc::new(RwLock::new(Vec::new())),
            last_symbol_md_time: Arc::new(RwLock::new(HashMap::new())),
            connected: Arc::new(RwLock::new(false)),
            wss_url,
            req_id: Arc::new(RwLock::new(0)),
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
            let mut ws = BaseWebsocketClient::new(&self.wss_url, false, 5);
            if !ws.connect().await {
                tokio::time::sleep(Duration::from_secs(5)).await;
                continue;
            }

            *self.connected.write().await = true;
            info!("Bybit connected to {}", self.wss_url);

            self.re_subscribe_all().await;

            let self_sub = self.clone();
            let sub_handle = tokio::spawn(async move { self_sub.subscribe_service_loop().await });

            let self_mon = self.clone();
            let mon_handle = tokio::spawn(async move { self_mon.monitor_market_data().await });

            self.receive_loop(&mut ws).await;

            *self.connected.write().await = false;
            sub_handle.abort();
            mon_handle.abort();

            warn!("Bybit disconnected, reconnecting in 5s...");
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    }

    async fn receive_loop(self: &Arc<Self>, ws: &mut BaseWebsocketClient) {
        let (data_tx, mut data_rx) = mpsc::channel::<(i64, Value)>(1_000_000);

        let self_proc = self.clone();
        let proc_handle = tokio::spawn(async move {
            while let Some((ts, raw)) = data_rx.recv().await {
                self_proc.process_data(ts, raw).await;
            }
        });

        loop {
            // Check for new symbols to subscribe
            {
                let mut ns = self.new_symbols.write().await;
                if !ns.is_empty() && *self.connected.read().await {
                    let new: Vec<String> = {
                        let syms = self.symbols.read().await;
                        ns.drain(..).filter(|s| !syms.contains(s)).collect()
                    };
                    if !new.is_empty() {
                        self.do_subscribe(ws, new).await;
                    }
                }
            }

            // Use timeout to periodically check new_symbols
            match tokio::time::timeout(Duration::from_millis(100), ws.recv()).await {
                Ok(Some(data)) if data.is_null() => continue,
                Ok(Some(data)) => {
                    let ts = now_usec();
                    if data_tx.try_send((ts, data)).is_err() {
                        warn!("Bybit data queue full, dropping");
                    }
                }
                Ok(None) => break,
                Err(_) => continue, // timeout, loop back to check new_symbols
            }
        }

        proc_handle.abort();
    }

    async fn do_subscribe(&self, ws: &mut BaseWebsocketClient, new_symbols: Vec<String>) {
        let mut channels = Vec::new();

        for symbol in &new_symbols {
            let mut syms = self.symbols.write().await;
            syms.push(symbol.clone());

            let mut md = self.last_symbol_md_time.write().await;
            md.insert(symbol.clone(), now_usec());

            channels.push(format!("orderbook.1.{}", symbol));
            channels.push(format!("kline.1.{}", symbol));
        }

        // Batch subscribe: max 6 channels per request
        for batch in channels.chunks(6) {
            let mut rid = self.req_id.write().await;
            *rid += 1;
            let msg = json!({
                "op": "subscribe",
                "args": batch,
                "req_id": *rid,
            });
            info!("Bybit subscribing batch: {:?}", batch);
            ws.send_json(&msg).await;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    async fn re_subscribe_all(&self) {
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
            let mut ns = self.new_symbols.write().await;
            ns.extend(syms);
        }
    }

    async fn subscribe_service_loop(&self) {
        loop {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    async fn process_data(&self, timestamp: i64, raw_data: Value) {
        // Bybit subscription response
        if raw_data.get("op").is_some() {
            let success = raw_data.get("success").and_then(|v| v.as_bool()).unwrap_or(false);
            if !success {
                warn!("Bybit subscription failed: {:?}", raw_data);
            }
            return;
        }

        let topic = match raw_data.get("topic").and_then(|v| v.as_str()) {
            Some(t) => t.to_string(),
            None => return,
        };

        if topic.starts_with("orderbook.") {
            self.handle_orderbook(&topic, &raw_data, timestamp).await;
        } else if topic.starts_with("kline.") {
            self.handle_kline(&topic, &raw_data, timestamp).await;
        } else {
            debug!("Bybit unknown topic: {}", topic);
        }
    }

    async fn handle_orderbook(&self, topic: &str, raw: &Value, timestamp: i64) {
        // topic format: "orderbook.{level}.{SYMBOL}"
        let parts: Vec<&str> = topic.split('.').collect();
        if parts.len() < 3 {
            return;
        }
        let symbol = parts[2..].join(".");

        let data = match raw.get("data") {
            Some(d) => d,
            None => return,
        };

        // Extract best bid/ask from 1-level orderbook
        let bids = data.get("b").and_then(|v| v.as_array());
        let asks = data.get("a").and_then(|v| v.as_array());

        let (bid_px, bid_sz) = if let Some(b) = bids.and_then(|arr| arr.first()) {
            let entry = b.as_array();
            (
                entry.and_then(|e| e.get(0)).cloned().unwrap_or(Value::Null),
                entry.and_then(|e| e.get(1)).cloned().unwrap_or(Value::Null),
            )
        } else {
            (Value::Null, Value::Null)
        };

        let (ask_px, ask_sz) = if let Some(a) = asks.and_then(|arr| arr.first()) {
            let entry = a.as_array();
            (
                entry.and_then(|e| e.get(0)).cloned().unwrap_or(Value::Null),
                entry.and_then(|e| e.get(1)).cloned().unwrap_or(Value::Null),
            )
        } else {
            (Value::Null, Value::Null)
        };

        let ts_val = raw.get("ts").cloned().unwrap_or(json!(0));
        let seq = raw.get("u").cloned().unwrap_or(Value::Null);

        let ticker = TickerData {
            bid1p: bid_px,
            bid1s: bid_sz,
            ask1p: ask_px,
            ask1s: ask_sz,
        };

        let cid = CorrelationID::new(CorrelationIDSource::Ticker);

        let _ = self.ctx.ticker_tx.send(TickerEvent {
            symbol: symbol.clone(),
            ticker,
            correlation_id: cid,
            exch_timestamp: ts_val,
            seq,
        });

        // Update last MD time
        let mut md = self.last_symbol_md_time.write().await;
        md.insert(symbol, timestamp);
    }

    async fn handle_kline(&self, topic: &str, raw: &Value, timestamp: i64) {
        // topic format: "kline.{interval}.{SYMBOL}"
        let parts: Vec<&str> = topic.split('.').collect();
        if parts.len() < 3 {
            return;
        }
        let interval = parts[1];
        let symbol = parts[2..].join(".");

        let freq = match interval {
            "1" => 60u64,
            "5" => 300,
            "15" => 900,
            "60" => 3600,
            "240" => 14400,
            "D" => 86400,
            _ => 60,
        };

        let data_arr = match raw.get("data").and_then(|v| v.as_array()) {
            Some(arr) => arr,
            None => return,
        };

        for item in data_arr {
            let kline = json!({
                "freq": freq,
                "open": item.get("open").cloned().unwrap_or(Value::Null),
                "high": item.get("high").cloned().unwrap_or(Value::Null),
                "low": item.get("low").cloned().unwrap_or(Value::Null),
                "close": item.get("close").cloned().unwrap_or(Value::Null),
                "volume": item.get("volume").cloned().unwrap_or(Value::Null),
                "turnover": item.get("turnover").cloned().unwrap_or(Value::Null),
                "opentime": item.get("start").cloned().unwrap_or(Value::Null),
                "closetime": item.get("end").cloned().unwrap_or(Value::Null),
                "time": item.get("start").cloned().unwrap_or(Value::Null),
                "product": self.ctx.product,
            });

            let ts_val = raw.get("ts").cloned().unwrap_or(json!(0));
            let cid = CorrelationID::with_timestamp(CorrelationIDSource::Kline, timestamp);
            self.ctx.sub_mgr.on_kline(&symbol, freq, kline, cid, ts_val).await;
        }

        // Update last MD time
        let mut md = self.last_symbol_md_time.write().await;
        md.insert(symbol, timestamp);
    }

    async fn monitor_market_data(&self) {
        loop {
            tokio::time::sleep(Duration::from_secs(5)).await;
            let now = now_usec() / 1_000_000;
            let md = self.last_symbol_md_time.read().await;
            for (sym, last_time) in md.iter() {
                let last_sec = *last_time / 1_000_000;
                if now - last_sec > 10 {
                    warn!("[Bybit][{}] No data for >10s, force reconnect", sym);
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
