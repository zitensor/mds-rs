use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};
use tokio::sync::{mpsc, RwLock};
use tracing::{debug, error, info, warn};

use super::ws_client::BaseWebsocketClient;
use super::ExchangeContext;
use crate::config::*;
use crate::orderbook::BinanceOrderBook;
use crate::protocol::{CorrelationID, CorrelationIDSource, TickerData, TradeEntry};
use crate::ticker_aggregator::TickerEvent;

pub struct BinanceDataService {
    ctx: Arc<ExchangeContext>,
    symbols: Arc<RwLock<Vec<String>>>,
    new_symbols: Arc<RwLock<Vec<String>>>,
    books: Arc<RwLock<HashMap<String, BinanceOrderBook>>>,
    last_symbol_md_time: Arc<RwLock<HashMap<String, i64>>>,
    connected: Arc<RwLock<bool>>,
    sub_id: Arc<RwLock<u64>>,
    depth_prevu: Arc<RwLock<HashMap<String, u64>>>,
    wss_url: String,
    rest_url: String,
}

impl BinanceDataService {
    pub fn new(ctx: ExchangeContext) -> Self {
        let (wss_url, rest_url) = if ctx.simulated {
            match ctx.product.as_str() {
                "spot" => (
                    format!("{}/ws/binance_md", SIMULATED_WSS_API_SPOT_BINANCE),
                    SIMULATED_REST_API_SPOT_BINANCE.to_string(),
                ),
                "futures" => (
                    format!("{}/ws/binance_md", SIMULATED_WSS_API_CM_BINANCE),
                    SIMULATED_REST_API_UM_BINANCE.to_string(),
                ),
                _ => (
                    format!("{}/ws/binance_md", SIMULATED_WSS_API_UM_BINANCE),
                    SIMULATED_REST_API_UM_BINANCE.to_string(),
                ),
            }
        } else {
            match ctx.product.as_str() {
                "spot" => (
                    format!("{}/ws/binance_md", WSS_API_SPOT_BINANCE),
                    REST_API_SPOT_BINANCE.to_string(),
                ),
                "futures" => (
                    format!("{}/ws/binance_md", WSS_API_FUT_BINANCE),
                    REST_API_FUT_BINANCE.to_string(),
                ),
                _ => (
                    format!("{}/ws/binance_md", WSS_API_SWAP_BINANCE),
                    REST_API_SWAP_BINANCE.to_string(),
                ),
            }
        };

        Self {
            ctx: Arc::new(ctx),
            symbols: Arc::new(RwLock::new(Vec::new())),
            new_symbols: Arc::new(RwLock::new(Vec::new())),
            books: Arc::new(RwLock::new(HashMap::new())),
            last_symbol_md_time: Arc::new(RwLock::new(HashMap::new())),
            connected: Arc::new(RwLock::new(false)),
            sub_id: Arc::new(RwLock::new(0)),
            depth_prevu: Arc::new(RwLock::new(HashMap::new())),
            wss_url,
            rest_url,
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

            // Re-subscribe
            self.re_subscribe_all().await;

            // Spawn subscribe service
            let self_sub = self.clone();
            let sub_handle = tokio::spawn(async move { self_sub.subscribe_service_loop().await });

            // Spawn monitor
            let self_mon = self.clone();
            let mon_handle = tokio::spawn(async move { self_mon.monitor_market_data().await });

            // Main receive loop
            self.receive_loop(&mut ws).await;

            *self.connected.write().await = false;
            sub_handle.abort();
            mon_handle.abort();

            warn!("Binance disconnected, reconnecting in 5s...");
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    }

    async fn receive_loop(self: &Arc<Self>, ws: &mut BaseWebsocketClient) {
        let (data_tx, mut data_rx) = mpsc::channel::<(i64, Value)>(1_000_000);

        // Spawn data processor
        let self_proc = self.clone();
        let proc_handle = tokio::spawn(async move {
            while let Some((ts, raw)) = data_rx.recv().await {
                self_proc.process_data(ts, raw).await;
            }
        });

        // Spawn subscribe sender that shares the ws send
        // For simplicity, we handle subscribe inline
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

            match tokio::time::timeout(Duration::from_millis(100), ws.recv()).await {
                Ok(Some(data)) if data.is_null() => continue,
                Ok(Some(data)) => {
                    let ts = now_usec();
                    if data_tx.try_send((ts, data)).is_err() {
                        warn!("Binance data queue full, dropping");
                    }
                }
                Ok(None) => break,
                Err(_) => continue,
            }
        }

        proc_handle.abort();
    }

    async fn do_subscribe(&self, ws: &mut BaseWebsocketClient, new_symbols: Vec<String>) {
        let mut channels = Vec::new();
        let product = &self.ctx.product;

        for symbol in &new_symbols {
            let sym_lower = symbol.to_lowercase();
            let mut syms = self.symbols.write().await;
            syms.push(symbol.clone());

            if product == "spot" {
                channels.push(format!("{}@trade", sym_lower));
            } else {
                channels.push(format!("{}@aggTrade", sym_lower));
            }
            channels.push(format!("{}@depth@100ms", sym_lower));
            channels.push(format!("{}@bookTicker", sym_lower));
            channels.push(format!("{}@kline_1m", sym_lower));

            let mut books = self.books.write().await;
            books.insert(symbol.clone(), BinanceOrderBook::new(symbol));
            let mut md_time = self.last_symbol_md_time.write().await;
            md_time.insert(sym_lower, now_usec());
        }

        let mut sid = self.sub_id.write().await;
        *sid += 1;
        let msg = json!({
            "method": "SUBSCRIBE",
            "params": channels,
            "id": *sid,
        });
        info!("Binance subscribing: {:?}", channels);
        ws.send_json(&msg).await;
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
            let mut b = self.books.write().await;
            b.clear();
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
        // Handled inline in receive_loop for simplicity
        loop {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    async fn process_data(&self, timestamp: i64, raw_data: Value) {
        // Check if subscription response
        if let Some(id) = raw_data.get("id").and_then(|v| v.as_u64()) {
            let sid = *self.sub_id.read().await;
            if id == sid {
                info!("Binance subscription confirmed, id={}", id);
                return;
            }
        }

        let event_type = raw_data.get("e").and_then(|v| v.as_str()).unwrap_or("");
        let sym = match raw_data.get("s").and_then(|v| v.as_str()) {
            Some(s) => s.to_string(),
            None => {
                // bookTicker without 'e' field (spot)
                if raw_data.get("u").is_some() && raw_data.get("b").is_some() {
                    if let Some(s) = raw_data.get("s").and_then(|v| v.as_str()) {
                        s.to_string()
                    } else {
                        return;
                    }
                } else {
                    return;
                }
            }
        };

        // Update last MD time
        {
            let mut md = self.last_symbol_md_time.write().await;
            md.insert(sym.to_lowercase(), timestamp);
        }

        let _product = &self.ctx.product;

        match event_type {
            "aggTrade" | "trade" => {
                let price = raw_data.get("p").cloned().unwrap_or(Value::Null);
                let qty = raw_data.get("q").cloned().unwrap_or(Value::Null);
                let is_buyer_maker = raw_data.get("m").and_then(|v| v.as_bool()).unwrap_or(false);
                let exch_ts = raw_data.get("T").cloned().unwrap_or(Value::Null);

                let trades = vec![TradeEntry {
                    side: if is_buyer_maker { "SELL" } else { "BUY" }.to_string(),
                    price,
                    size: qty,
                }];

                let cid = CorrelationID::with_timestamp(CorrelationIDSource::MarketTrade, timestamp);
                self.ctx.sub_mgr.on_market_trades(&sym, trades, cid, exch_ts, Value::Null).await;
            }
            "bookTicker" => {
                self.handle_book_ticker(&sym, &raw_data, timestamp).await;
            }
            "depthUpdate" => {
                self.handle_depth_update(&sym, &raw_data, timestamp).await;
            }
            "kline" => {
                self.handle_kline(&sym, &raw_data, timestamp).await;
            }
            "" => {
                // Spot bookTicker (no 'e' field)
                if raw_data.get("u").is_some() && raw_data.get("b").is_some() {
                    self.handle_book_ticker(&sym, &raw_data, timestamp).await;
                }
            }
            _ => {
                debug!("Binance unknown event: {}", event_type);
            }
        }
    }

    async fn handle_book_ticker(&self, sym: &str, raw: &Value, _timestamp: i64) {
        let ticker = TickerData {
            bid1p: raw.get("b").cloned().unwrap_or(Value::Null),
            bid1s: raw.get("B").cloned().unwrap_or(Value::Null),
            ask1p: raw.get("a").cloned().unwrap_or(Value::Null),
            ask1s: raw.get("A").cloned().unwrap_or(Value::Null),
        };
        let exch_ts = raw.get("E").cloned().unwrap_or(json!(0));
        let seq = raw.get("u").cloned().unwrap_or(Value::Null);
        let cid = CorrelationID::new(CorrelationIDSource::Ticker);

        let _ = self.ctx.ticker_tx.send(TickerEvent {
            symbol: sym.to_string(),
            ticker,
            correlation_id: cid,
            exch_timestamp: exch_ts,
            seq,
        });
    }

    async fn handle_depth_update(&self, sym: &str, raw: &Value, _timestamp: i64) {
        let bids = raw.get("b").cloned().unwrap_or(json!([]));
        let asks = raw.get("a").cloned().unwrap_or(json!([]));
        let exch_ts = raw.get("E").cloned().unwrap_or(Value::Null);
        let seq = raw.get("u").cloned().unwrap_or(Value::Null);
        let last_update_id = raw.get("u").and_then(|v| v.as_u64()).unwrap_or(0);
        let first_update_id = raw.get("U").and_then(|v| v.as_u64()).unwrap_or(0);
        let prev_update_id = raw.get("pu").and_then(|v| v.as_u64()).unwrap_or(0);

        let mut books = self.books.write().await;
        let book = match books.get_mut(sym) {
            Some(b) => b,
            None => return,
        };

        let product = &self.ctx.product;

        // Check sequence continuity
        let prev_u = {
            let dp = self.depth_prevu.read().await;
            dp.get(sym).copied().unwrap_or(0)
        };

        if product == "spot" && prev_u > 0 && prev_u + 1 != first_update_id {
            book.initialized = false;
            book.synchronized = false;
        } else if (product == "swap" || product == "futures") && prev_u > 0 && prev_u != prev_update_id {
            book.initialized = false;
            book.synchronized = false;
        }

        if !book.initialized {
            book.buffered_depth_updates.push(raw.clone());
            if book.should_fetch_snapshot() {
                let rest_url = self.rest_url.clone();
                let symbol = sym.to_string();
                let product = product.clone();
                let books_ref = self.books.clone();
                let sub_mgr = self.ctx.sub_mgr.clone();
                tokio::spawn(async move {
                    fetch_and_apply_snapshot(&rest_url, &symbol, &product, books_ref, sub_mgr).await;
                });
            }
            let mut dp = self.depth_prevu.write().await;
            dp.insert(sym.to_string(), last_update_id);
            return;
        }

        if !book.synchronized {
            book.buffered_depth_updates.push(raw.clone());
            // Try to synchronize from buffered
            // Simplified: just mark synchronized after snapshot applied
            let mut dp = self.depth_prevu.write().await;
            dp.insert(sym.to_string(), last_update_id);
            return;
        }

        // Normal update
        let bids_arr = value_to_levels(&bids);
        let asks_arr = value_to_levels(&asks);
        let (bids_diff, asks_diff) = book.update(
            if bids_arr.is_empty() { None } else { Some(&bids_arr) },
            if asks_arr.is_empty() { None } else { Some(&asks_arr) },
        );

        book.last_update_id = last_update_id;
        let cid = book.correlation_id.clone().unwrap_or_else(|| CorrelationID::new(CorrelationIDSource::BookDiff));

        // Push diff/depth depending on client preferences
        let bids_val = serde_json::to_value(&bids_diff).unwrap();
        let asks_val = serde_json::to_value(&asks_diff).unwrap();

        // Get full depth for clients that want DEPTH instead of DIFF
        let full_depth = {
            let books = self.books.read().await;
            books.get(sym).map(|b| b.get_depth(None))
        };

        self.ctx.sub_mgr.on_book_diff(
            sym,
            bids_val,
            asks_val,
            cid,
            exch_ts,
            seq,
            full_depth,
        ).await;

        let mut dp = self.depth_prevu.write().await;
        dp.insert(sym.to_string(), last_update_id);
    }

    async fn handle_kline(&self, sym: &str, raw: &Value, timestamp: i64) {
        let k = match raw.get("k") {
            Some(v) => v,
            None => return,
        };

        let interval = k.get("i").and_then(|v| v.as_str()).unwrap_or("1m");
        let freq = match interval {
            "1m" => 60u64,
            "5m" => 300,
            "15m" => 900,
            "1h" => 3600,
            "4h" => 14400,
            "1d" => 86400,
            _ => 60,
        };

        let kline = json!({
            "freq": freq,
            "open": k.get("o").cloned().unwrap_or(Value::Null),
            "high": k.get("h").cloned().unwrap_or(Value::Null),
            "low": k.get("l").cloned().unwrap_or(Value::Null),
            "close": k.get("c").cloned().unwrap_or(Value::Null),
            "volume": k.get("v").cloned().unwrap_or(Value::Null),
            "count": k.get("n").cloned().unwrap_or(json!(0)),
            "opentime": k.get("t").and_then(|v| v.as_i64()).map(|t| t * 1000).unwrap_or(0),
            "closetime": k.get("T").and_then(|v| v.as_i64()).map(|t| t * 1000).unwrap_or(0),
            "amount": k.get("q").cloned().unwrap_or(Value::Null),
            "time": k.get("t").and_then(|v| v.as_i64()).map(|t| t * 1000).unwrap_or(0),
            "product": self.ctx.product,
        });

        let exch_ts = json!(raw.get("E").and_then(|v| v.as_i64()).unwrap_or(0) * 1000);
        let cid = CorrelationID::with_timestamp(CorrelationIDSource::Kline, timestamp);
        self.ctx.sub_mgr.on_kline(sym, freq, kline, cid, exch_ts).await;
    }

    async fn monitor_market_data(&self) {
        loop {
            tokio::time::sleep(Duration::from_secs(5)).await;
            let now = now_usec() / 1_000_000; // seconds
            let md = self.last_symbol_md_time.read().await;
            for (sym, last_time) in md.iter() {
                let last_sec = *last_time / 1_000_000;
                if now - last_sec > 10 {
                    warn!("[{}] No data for >10s, force reconnect", sym);
                    // Signal disconnect by setting connected = false
                    *self.connected.write().await = false;
                    return;
                }
            }
        }
    }
}

async fn fetch_and_apply_snapshot(
    rest_url: &str,
    symbol: &str,
    product: &str,
    books: Arc<RwLock<HashMap<String, BinanceOrderBook>>>,
    _sub_mgr: crate::subscription::SubscriptionManager,
) {
    let url = match product {
        "spot" => format!("{}/api/v3/depth?symbol={}&limit=1000", rest_url, symbol),
        "swap" => format!("{}/fapi/v1/depth?symbol={}&limit=1000", rest_url, symbol),
        "futures" => format!("{}/dapi/v1/depth?symbol={}&limit=1000", rest_url, symbol),
        _ => return,
    };

    info!("Fetching snapshot for {} from {}", symbol, url);
    match reqwest::get(&url).await {
        Ok(resp) => match resp.json::<Value>().await {
            Ok(data) => {
                let bids = data.get("bids").and_then(|v| v.as_array());
                let asks = data.get("asks").and_then(|v| v.as_array());
                let last_update_id = data.get("lastUpdateId").and_then(|v| v.as_u64()).unwrap_or(0);

                if let (Some(b), Some(a)) = (bids, asks) {
                    let bids_levels: Vec<Vec<String>> = b.iter().filter_map(|l| {
                        l.as_array().map(|arr| arr.iter().filter_map(|v| v.as_str().map(|s| s.to_string())).collect())
                    }).collect();
                    let asks_levels: Vec<Vec<String>> = a.iter().filter_map(|l| {
                        l.as_array().map(|arr| arr.iter().filter_map(|v| v.as_str().map(|s| s.to_string())).collect())
                    }).collect();

                    let mut books = books.write().await;
                    if let Some(book) = books.get_mut(symbol) {
                        book.partial(&bids_levels, &asks_levels);
                        book.last_update_id = last_update_id;
                        book.synchronized = true;
                        info!("Snapshot applied for {}, lastUpdateId={}", symbol, last_update_id);
                    }
                }
            }
            Err(e) => error!("Failed to parse snapshot for {}: {}", symbol, e),
        },
        Err(e) => error!("Failed to fetch snapshot for {}: {}", symbol, e),
    }
}

fn value_to_levels(val: &Value) -> Vec<Vec<String>> {
    val.as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(|l| {
                    l.as_array().map(|inner| {
                        inner.iter().filter_map(|v| v.as_str().map(|s| s.to_string())).collect()
                    })
                })
                .collect()
        })
        .unwrap_or_default()
}

fn now_usec() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_micros() as i64
}
