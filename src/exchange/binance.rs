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
use crate::subscription::{DepthNeed, FullDepth};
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
    /// false 时不订阅 depth 流：不拉快照、不维护订单簿，orderBook 类订阅收不到数据
    depth_enabled: bool,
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

        // [mds-test] 测试用接入点覆盖：两个环境变量都不设置时，行为与上游完全一致。
        //   MDS_BINANCE_WSS_URL   WS 基地址（不含 /ws/...），例如 wss://fstream.binance.com/market
        //   MDS_BINANCE_REST_URL  REST 基地址，例如 https://data-api.binance.vision
        let wss_url = match std::env::var("MDS_BINANCE_WSS_URL") {
            Ok(base) if !base.is_empty() => format!("{}/ws/binance_md", base.trim_end_matches('/')),
            _ => wss_url,
        };
        let rest_url = match std::env::var("MDS_BINANCE_REST_URL") {
            Ok(base) if !base.is_empty() => base.trim_end_matches('/').to_string(),
            _ => rest_url,
        };

        // [mds-test] MDS_DISABLE_DEPTH=1：只要成交和盘口时关掉订单簿。不设置时行为不变。
        let depth_enabled = !env_flag("MDS_DISABLE_DEPTH");
        if !depth_enabled {
            warn!("MDS_DISABLE_DEPTH is set: depth streams are not subscribed, orderBook subscriptions will receive no data");
        }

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
            depth_enabled,
        }
    }

    pub async fn subscribe_symbols(&self, symbols: Vec<String>) {
        let mut ns = self.new_symbols.write().await;
        ns.extend(symbols);
    }

    /// 给已订阅 symbol 的新订阅者补推一次当前全量深度。
    ///
    /// 对齐 binanceDataWSS.py::apply_for_resource (L479-485)：交易所侧已经
    /// 订阅过的 symbol 不会再走快照流程，新客户端只能收到 DIFF，
    /// 因此需要主动补一次基准盘口。
    pub async fn resend_depth(&self, symbol: &str) {
        let payload = {
            let books = self.books.read().await;
            let Some(book) = books.get(symbol) else {
                warn!("resend_depth: no book for {}", symbol);
                return;
            };
            if !book.initialized {
                warn!("resend_depth: book for {} not initialized yet", symbol);
                return;
            }
            let (bids, asks) = book.get_depth(None);
            let cid = book
                .correlation_id
                .clone()
                .unwrap_or_else(|| CorrelationID::new(CorrelationIDSource::OrderBook));
            let last_id = book.last_update_id;
            (bids, asks, cid, last_id)
        };

        let (bids, asks, cid, last_id) = payload;
        let exch_ts = json!(cid.time);
        self.ctx
            .sub_mgr
            .on_order_book(symbol, bids, asks, cid, exch_ts, json!(last_id))
            .await;
        info!("Resent current depth for {} (lastUpdateId={})", symbol, last_id);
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

            // Re-subscribe
            self.re_subscribe_all().await;

            // 断流监控通过这个通道要求接收循环退出，从而触发外层重连
            let (stale_tx, stale_rx) = mpsc::channel::<()>(1);

            // Spawn monitor
            let self_mon = self.clone();
            let mon_handle = tokio::spawn(async move { self_mon.monitor_market_data(stale_tx).await });

            // Main receive loop
            self.receive_loop(&mut ws, stale_rx).await;

            *self.connected.write().await = false;
            self.ctx.metrics.set_exchange_connected(false);
            mon_handle.abort();
            ws.disconnect().await;

            warn!("Binance disconnected, reconnecting in 5s...");
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    }

    async fn receive_loop(
        self: &Arc<Self>,
        ws: &mut BaseWebsocketClient,
        mut stale_rx: mpsc::Receiver<()>,
    ) {
        let (data_tx, mut data_rx) = mpsc::channel::<(i64, Value)>(1_000_000);

        // Spawn data processor
        let self_proc = self.clone();
        let proc_handle = tokio::spawn(async move {
            while let Some((ts, raw)) = data_rx.recv().await {
                self_proc.process_data(ts, raw).await;
            }
        });

        loop {
            // 监控判定断流 -> 退出接收循环，由外层重连
            if stale_rx.try_recv().is_ok() {
                warn!("Stale market data detected, closing connection to reconnect");
                break;
            }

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
            // CM futures 额外订阅 @ticker（对齐 binanceDataWSS.py:439）
            if product == "futures" {
                channels.push(format!("{}@ticker", sym_lower));
            }
            if self.depth_enabled {
                channels.push(format!("{}@depth@100ms", sym_lower));
            }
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
                    price: price.clone(),
                    size: qty.clone(),
                }];

                let cid = CorrelationID::with_timestamp(CorrelationIDSource::MarketTrade, timestamp);
                self.ctx.sub_mgr.on_market_trades(&sym, trades, cid, exch_ts.clone(), Value::Null).await;

                // 成交会吃掉盘口档位，Python 侧据此推一次全量深度快照
                // （binanceDataWSS.py:207-216 走 dw='whole' -> on_snapshot_diff）。
                // 仅在订单簿已同步时触发，否则推出去的深度是错的。
                self.push_trade_driven_depth(&sym, is_buyer_maker, &price, &qty, exch_ts)
                    .await;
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

    /// 成交驱动的全量深度推送。
    ///
    /// 对齐 binanceDataWSS.py:207-216：把成交价量当成一次盘口更新
    /// （买方是 maker 说明吃的是买盘，反之吃卖盘），随后推全量深度。
    /// Python 用 override_level 覆盖对侧档位，这里语义上等价于按成交价更新该档。
    async fn push_trade_driven_depth(
        &self,
        sym: &str,
        is_buyer_maker: bool,
        price: &Value,
        qty: &Value,
        exch_ts: Value,
    ) {
        let (Some(px), Some(sz)) = (price.as_str(), qty.as_str()) else {
            return;
        };

        let payload = {
            let mut books = self.books.write().await;
            let Some(book) = books.get_mut(sym) else {
                return;
            };
            // 订单簿没同步时推出去的深度不可信，直接跳过
            if !book.initialized || !book.synchronized {
                return;
            }
            let level = vec![vec![px.to_string(), sz.to_string()]];
            let (bids_diff, asks_diff) = if is_buyer_maker {
                book.update(Some(&level), None)
            } else {
                book.update(None, Some(&level))
            };
            let cid = book
                .correlation_id
                .clone()
                .unwrap_or_else(|| CorrelationID::new(CorrelationIDSource::BookDiff));
            // 全量深度只在有订阅者要的时候才算，且只算到它们要的最大档数。
            // 在更新之后查需求：此后才加入的订阅者，补推的基准盘口已含这次更新。
            let demand = self.ctx.sub_mgr.depth_demand(sym).await;
            let full = full_depth_of(book, demand.for_trade());
            (bids_diff, asks_diff, cid, demand.snapshot, full)
        };

        let (bids_diff, asks_diff, cid, wants_snapshot, full) = payload;
        // Python 走的是 on_snapshot_diff（orderbook_snapshot 订阅者）
        if let Some(fd) = full.as_ref().filter(|_| wants_snapshot) {
            self.ctx
                .sub_mgr
                .on_snapshot_diff(
                    sym,
                    fd.bids.clone(),
                    fd.asks.clone(),
                    cid.clone(),
                    exch_ts.clone(),
                    Value::Null,
                )
                .await;
        }
        // 同时把 diff 推给常规 DIFF/DEPTH 订阅者
        self.ctx
            .sub_mgr
            .on_book_diff(
                sym,
                serde_json::to_value(&bids_diff).unwrap(),
                serde_json::to_value(&asks_diff).unwrap(),
                cid,
                exch_ts,
                Value::Null,
                full,
            )
            .await;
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
        let exch_ts = raw.get("E").cloned().unwrap_or(Value::Null);
        let seq = raw.get("E").cloned().unwrap_or(Value::Null);
        let last_update_id = raw.get("u").and_then(|v| v.as_u64()).unwrap_or(0);
        let first_update_id = raw.get("U").and_then(|v| v.as_u64()).unwrap_or(0);
        let prev_update_id = raw.get("pu").and_then(|v| v.as_u64()).unwrap_or(0);
        let product = self.ctx.product.clone();

        // 决定本轮要做什么。所有订单簿操作都在这个块里完成，
        // 出块即释放写锁，之后才做 await 推送（避免持锁跨 await）。
        enum Action {
            Nothing,
            FetchSnapshot,
            Replayed(Vec<crate::orderbook::BufferedApply>),
            Normal {
                bids_diff: Vec<Vec<String>>,
                asks_diff: Vec<Vec<String>>,
                cid: CorrelationID,
                full_depth: Option<FullDepth>,
            },
        }

        let action = {
            let mut books = self.books.write().await;
            let book = match books.get_mut(sym) {
                Some(b) => b,
                None => return,
            };

            // 序列连续性校验：现货看 U 与上一条 u 是否衔接，合约看 pu。
            let prev_u = {
                let dp = self.depth_prevu.read().await;
                dp.get(sym).copied().unwrap_or(0)
            };
            if product == "spot" && prev_u > 0 && prev_u + 1 != first_update_id {
                warn!("[{}] spot depth gap: prev_u={} U={}", sym, prev_u, first_update_id);
                book.initialized = false;
                book.synchronized = false;
            } else if (product == "swap" || product == "futures")
                && prev_u > 0
                && prev_u != prev_update_id
            {
                warn!("[{}] contract depth gap: prev_u={} pu={}", sym, prev_u, prev_update_id);
                book.initialized = false;
                book.synchronized = false;
            }

            if !book.initialized {
                // 快照未到：缓冲起来，攒够了就去拉快照
                book.buffered_depth_updates.push(raw.clone());
                if book.should_fetch_snapshot() {
                    Action::FetchSnapshot
                } else {
                    Action::Nothing
                }
            } else if !book.synchronized {
                // 快照已应用但尚未对齐：缓冲当前这条，然后尝试回放
                book.buffered_depth_updates.push(raw.clone());
                let applied = book.apply_buffered_updates(&product);
                if book.synchronized {
                    info!("[{}] order book synchronized, replayed {} updates", sym, applied.len());
                }
                Action::Replayed(applied)
            } else {
                // 正常增量更新
                let bids_arr = value_to_levels(raw.get("b").unwrap_or(&Value::Null));
                let asks_arr = value_to_levels(raw.get("a").unwrap_or(&Value::Null));
                let (bids_diff, asks_diff) = book.update(
                    if bids_arr.is_empty() { None } else { Some(&bids_arr) },
                    if asks_arr.is_empty() { None } else { Some(&asks_arr) },
                );
                book.last_update_id = last_update_id;
                let cid = book
                    .correlation_id
                    .clone()
                    .unwrap_or_else(|| CorrelationID::new(CorrelationIDSource::BookDiff));
                let need = self.ctx.sub_mgr.depth_demand(sym).await.depth;
                let full_depth = full_depth_of(book, need);
                Action::Normal {
                    bids_diff,
                    asks_diff,
                    cid,
                    full_depth,
                }
            }
        };

        // depth_prevu 始终记录最新的 u，供下一条做连续性校验
        {
            let mut dp = self.depth_prevu.write().await;
            dp.insert(sym.to_string(), last_update_id);
        }

        match action {
            Action::Nothing => {}
            Action::FetchSnapshot => {
                let rest_url = self.rest_url.clone();
                let symbol = sym.to_string();
                let books_ref = self.books.clone();
                let sub_mgr = self.ctx.sub_mgr.clone();
                tokio::spawn(async move {
                    fetch_and_apply_snapshot(&rest_url, &symbol, &product, books_ref, sub_mgr).await;
                });
            }
            Action::Replayed(applied) => {
                for a in applied {
                    let bids_val = serde_json::to_value(&a.bids_diff).unwrap();
                    let asks_val = serde_json::to_value(&a.asks_diff).unwrap();
                    let need = self.ctx.sub_mgr.depth_demand(sym).await.depth;
                    let full_depth = {
                        let books = self.books.read().await;
                        books.get(sym).and_then(|b| full_depth_of(b, need))
                    };
                    self.ctx
                        .sub_mgr
                        .on_book_diff(
                            sym,
                            bids_val,
                            asks_val,
                            a.correlation_id,
                            a.exch_timestamp,
                            a.seq,
                            full_depth,
                        )
                        .await;
                }
            }
            Action::Normal {
                bids_diff,
                asks_diff,
                cid,
                full_depth,
            } => {
                let bids_val = serde_json::to_value(&bids_diff).unwrap();
                let asks_val = serde_json::to_value(&asks_diff).unwrap();
                self.ctx
                    .sub_mgr
                    .on_book_diff(sym, bids_val, asks_val, cid, exch_ts, seq, full_depth)
                    .await;
            }
        }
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
        // 非 CM futures 额外带 base/quote 计价成交额（binanceDataWSS.py:310-314）
        let kline = if self.ctx.product != "futures" {
            let mut k2 = kline;
            if let Some(obj) = k2.as_object_mut() {
                obj.insert(
                    "base_ccy_amount".to_string(),
                    k.get("v").cloned().unwrap_or(Value::Null),
                );
                obj.insert(
                    "quote_ccy_amount".to_string(),
                    k.get("q").cloned().unwrap_or(Value::Null),
                );
            }
            k2
        } else {
            kline
        };

        let exch_ts = json!(raw.get("E").and_then(|v| v.as_i64()).unwrap_or(0) * 1000);
        let cid = CorrelationID::with_timestamp(CorrelationIDSource::Kline, timestamp);
        self.ctx.sub_mgr.on_kline(sym, freq, kline, cid, exch_ts).await;
    }

    /// 断流监控：任一 symbol 超过 10 秒没有行情就通知接收循环退出重连。
    ///
    /// 与 Python 的 monitor_market_data 一致：只通知不自行退出，
    /// 这样单次误报之后仍会继续监控。
    async fn monitor_market_data(&self, stale_tx: mpsc::Sender<()>) {
        loop {
            tokio::time::sleep(Duration::from_secs(5)).await;
            let now_sec = now_usec() / 1_000_000;
            let stale = {
                let md = self.last_symbol_md_time.read().await;
                find_stale(&md, now_sec, self.depth_enabled)
            };
            if let Some((sym, gap)) = stale {
                warn!("[{}] no market data for more than [{}] seconds, reconnect", sym, gap);
                // 通道容量 1，已有待处理信号时发送失败也无妨
                let _ = stale_tx.try_send(());
            }
        }
    }
}

/// 断流判定，返回 (交易对, 已静默秒数)。
///
/// per_symbol=true（上游行为）：任何一个交易对超过 10 秒没有行情就算断流。depth@100ms
/// 在盘口有变化时每 100ms 推一次，正常情况下每个交易对都不会静默这么久。
///
/// per_symbol=false（MDS_DISABLE_DEPTH）：没有 depth 之后，冷门交易对十几秒没有成交、
/// 买一卖一也没变是常态，按单个交易对判断会反复误报并断开整条连接。此时只在
/// 所有交易对都超过 10 秒没有行情时才认为连接断流。
fn find_stale(md: &HashMap<String, i64>, now_sec: i64, per_symbol: bool) -> Option<(String, i64)> {
    let gap = |last: i64| now_sec - last / 1_000_000;
    let hit = if per_symbol {
        md.iter().find(|(_, last)| gap(**last) > 10)
    } else {
        md.iter().max_by_key(|(_, last)| **last).filter(|(_, last)| gap(**last) > 10)
    };
    hit.map(|(sym, last)| (sym.clone(), gap(*last)))
}

async fn fetch_and_apply_snapshot(
    rest_url: &str,
    symbol: &str,
    product: &str,
    books: Arc<RwLock<HashMap<String, BinanceOrderBook>>>,
    sub_mgr: crate::subscription::SubscriptionManager,
) {
    let url = match product {
        "spot" => format!("{}/api/v3/depth?symbol={}&limit=1000", rest_url, symbol),
        "swap" => format!("{}/fapi/v1/depth?symbol={}&limit=1000", rest_url, symbol),
        "futures" => format!("{}/dapi/v1/depth?symbol={}&limit=1000", rest_url, symbol),
        _ => return,
    };

    info!("Fetching snapshot for {} from {}", symbol, url);
    let data = match reqwest::get(&url).await {
        Ok(resp) => match resp.json::<Value>().await {
            Ok(d) => d,
            Err(e) => {
                error!("Failed to parse snapshot for {}: {}", symbol, e);
                return;
            }
        },
        Err(e) => {
            error!("Failed to fetch snapshot for {}: {}", symbol, e);
            return;
        }
    };

    let (Some(b), Some(a)) = (
        data.get("bids").and_then(|v| v.as_array()),
        data.get("asks").and_then(|v| v.as_array()),
    ) else {
        error!("Snapshot for {} has no bids/asks: {}", symbol, data);
        return;
    };
    let last_update_id = data.get("lastUpdateId").and_then(|v| v.as_u64()).unwrap_or(0);
    let bids_levels = json_levels(b);
    let asks_levels = json_levels(a);

    // 应用快照并立刻尝试回放空窗期缓冲的 diff，全部在锁内完成
    let (bids_diff, asks_diff, cid, replayed, synchronized) = {
        let mut books = books.write().await;
        let Some(book) = books.get_mut(symbol) else {
            return;
        };
        let (bd, ad) = book.partial(&bids_levels, &asks_levels);
        book.last_update_id = last_update_id;
        let cid = book
            .correlation_id
            .clone()
            .unwrap_or_else(|| CorrelationID::new(CorrelationIDSource::OrderBook));
        // partial() 只置 initialized；这里回放缓冲才真正对齐
        let replayed = book.apply_buffered_updates(product);
        (bd, ad, cid, replayed, book.synchronized)
    };

    info!(
        "Snapshot applied for {}, lastUpdateId={}, replayed={}, synchronized={}",
        symbol,
        last_update_id,
        replayed.len(),
        synchronized
    );

    // 快照本身要作为 DEPTH 全量推给客户端 —— 对应 Python 的
    // on_raw_depth_data(ORDER_BOOK_SNAPSHOT) 分支，客户端需要这个基准。
    let exch_ts = json!(cid.time);
    sub_mgr
        .on_order_book(
            symbol,
            serde_json::to_value(&bids_diff).unwrap(),
            serde_json::to_value(&asks_diff).unwrap(),
            cid,
            exch_ts,
            json!(last_update_id),
        )
        .await;

    // 再把回放出来的增量按序推出去
    for r in replayed {
        let need = sub_mgr.depth_demand(symbol).await.depth;
        let full_depth = {
            let books = books.read().await;
            books.get(symbol).and_then(|bk| full_depth_of(bk, need))
        };
        sub_mgr
            .on_book_diff(
                symbol,
                serde_json::to_value(&r.bids_diff).unwrap(),
                serde_json::to_value(&r.asks_diff).unwrap(),
                r.correlation_id,
                r.exch_timestamp,
                r.seq,
                full_depth,
            )
            .await;
    }
}

/// 按订阅者的需求生成全量盘口；没人要就不生成。
fn full_depth_of(book: &BinanceOrderBook, need: DepthNeed) -> Option<FullDepth> {
    let levels = match need {
        DepthNeed::Nothing => return None,
        DepthNeed::Top(n) => Some(n),
        DepthNeed::Full => None,
    };
    let (bids, asks) = book.get_depth(levels);
    Some(FullDepth { bids, asks, levels })
}

fn json_levels(arr: &[Value]) -> Vec<Vec<String>> {
    arr.iter()
        .filter_map(|l| {
            l.as_array().map(|inner| {
                inner
                    .iter()
                    .filter_map(|v| v.as_str().map(|s| s.to_string()))
                    .collect()
            })
        })
        .collect()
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

#[cfg(test)]
mod stale_tests {
    use super::find_stale;
    use std::collections::HashMap;

    fn md(entries: &[(&str, i64)]) -> HashMap<String, i64> {
        // 值是微秒时间戳
        entries.iter().map(|(s, sec)| (s.to_string(), sec * 1_000_000)).collect()
    }

    #[test]
    fn per_symbol_mode_flags_any_quiet_symbol() {
        let m = md(&[("btcusdt", 99), ("nearusdt", 85)]);
        assert_eq!(find_stale(&m, 100, true), Some(("nearusdt".to_string(), 15)));
        assert_eq!(find_stale(&md(&[("btcusdt", 99), ("nearusdt", 90)]), 100, true), None);
    }

    #[test]
    fn connection_mode_ignores_a_quiet_symbol_while_others_flow() {
        let m = md(&[("btcusdt", 99), ("nearusdt", 40)]);
        assert_eq!(find_stale(&m, 100, false), None);
    }

    #[test]
    fn connection_mode_flags_when_every_symbol_is_quiet() {
        let m = md(&[("btcusdt", 88), ("nearusdt", 40)]);
        assert_eq!(find_stale(&m, 100, false), Some(("btcusdt".to_string(), 12)));
        assert_eq!(find_stale(&md(&[("btcusdt", 90)]), 100, false), None);
        assert_eq!(find_stale(&HashMap::new(), 100, false), None);
    }
}
