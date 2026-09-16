use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};
use tokio::sync::{mpsc, RwLock};
use tracing::{debug, info, warn};

use super::ws_client::BaseWebsocketClient;
use super::ExchangeContext;
use crate::config::{
    SIMULATED_WSS_API_OKEX_KLINE, SIMULATED_WSS_API_OKEX_PUB, WSS_API_OKEX_KLINE,
    WSS_API_OKEX_PUB,
};
use crate::protocol::{CorrelationID, CorrelationIDSource, TickerData};
use crate::ticker_aggregator::TickerEvent;

use std::collections::HashMap;

pub struct OkxDataService {
    ctx: Arc<ExchangeContext>,
    symbols: Arc<RwLock<Vec<String>>>,
    new_symbols: Arc<RwLock<Vec<String>>>,
    last_symbol_md_time: Arc<RwLock<HashMap<String, i64>>>,
    connected: Arc<RwLock<bool>>,
    pub_wss_url: String,
    biz_wss_url: String,
}

impl OkxDataService {
    pub fn new(ctx: ExchangeContext) -> Self {
        let (pub_wss_url, biz_wss_url) = if ctx.simulated {
            (
                SIMULATED_WSS_API_OKEX_PUB.to_string(),
                SIMULATED_WSS_API_OKEX_KLINE.to_string(),
            )
        } else {
            (
                WSS_API_OKEX_PUB.to_string(),
                WSS_API_OKEX_KLINE.to_string(),
            )
        };

        Self {
            ctx: Arc::new(ctx),
            symbols: Arc::new(RwLock::new(Vec::new())),
            new_symbols: Arc::new(RwLock::new(Vec::new())),
            last_symbol_md_time: Arc::new(RwLock::new(HashMap::new())),
            connected: Arc::new(RwLock::new(false)),
            pub_wss_url,
            biz_wss_url,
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
            let mut pub_ws = BaseWebsocketClient::new(&self.pub_wss_url, false, 5);
            let mut biz_ws = BaseWebsocketClient::new(&self.biz_wss_url, false, 5);

            if !pub_ws.connect().await {
                tokio::time::sleep(Duration::from_secs(5)).await;
                continue;
            }
            if !biz_ws.connect().await {
                tokio::time::sleep(Duration::from_secs(5)).await;
                continue;
            }

            *self.connected.write().await = true;
            self.ctx.metrics.set_exchange_connected(true);
            info!("OKX connected (public + business)");

            self.re_subscribe_all(&mut pub_ws, &mut biz_ws).await;

            let self_sub = self.clone();
            let sub_handle = tokio::spawn(async move { self_sub.subscribe_service_loop().await });

            let self_mon = self.clone();
            let mon_handle = tokio::spawn(async move { self_mon.monitor_market_data().await });

            // Spawn ping task for keepalive
            let self_ping_pub = self.clone();
            let ping_handle = tokio::spawn(async move {
                loop {
                    tokio::time::sleep(Duration::from_secs(25)).await;
                    if !*self_ping_pub.connected.read().await {
                        break;
                    }
                }
            });

            self.receive_loop(&mut pub_ws, &mut biz_ws).await;

            *self.connected.write().await = false;
            self.ctx.metrics.set_exchange_connected(false);
            sub_handle.abort();
            mon_handle.abort();
            ping_handle.abort();

            warn!("OKX disconnected, reconnecting in 5s...");
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    }

    async fn receive_loop(
        self: &Arc<Self>,
        pub_ws: &mut BaseWebsocketClient,
        biz_ws: &mut BaseWebsocketClient,
    ) {
        let (data_tx, mut data_rx) = mpsc::channel::<(i64, Value)>(1_000_000);

        let self_proc = self.clone();
        let proc_handle = tokio::spawn(async move {
            while let Some((ts, raw)) = data_rx.recv().await {
                self_proc.process_data(ts, raw).await;
            }
        });

        // Ping interval tracking
        let mut last_ping = std::time::Instant::now();

        loop {
            // Check new symbols
            {
                let mut ns = self.new_symbols.write().await;
                if !ns.is_empty() && *self.connected.read().await {
                    let new: Vec<String> = {
                        let syms = self.symbols.read().await;
                        ns.drain(..).filter(|s| !syms.contains(s)).collect()
                    };
                    if !new.is_empty() {
                        self.do_subscribe(pub_ws, biz_ws, new).await;
                    }
                }
            }

            // Send ping every 25s
            if last_ping.elapsed() > Duration::from_secs(25) {
                pub_ws.send_text("ping").await;
                biz_ws.send_text("ping").await;
                last_ping = std::time::Instant::now();
            }

            // 必须给 select 加超时：本循环完全由 recv 驱动，无人订阅时一条消息
            // 都不会来，上面的 ping 分支就永远不执行，OKX 会按空闲断掉连接。
            // 100ms 与新 symbol 的检查节奏一致。
            let step = tokio::time::timeout(Duration::from_millis(100), async {
                tokio::select! {
                    msg = pub_ws.recv() => msg,
                    msg = biz_ws.recv() => msg,
                }
            })
            .await;

            match step {
                // 超时：回到循环顶部检查新 symbol 与 ping
                Err(_) => continue,
                // 保活应答（纯文本 pong）或无法解析的帧，忽略
                Ok(Some(data)) if data.is_null() => continue,
                Ok(Some(data)) => {
                    let ts = now_usec();
                    let _ = data_tx.try_send((ts, data));
                }
                Ok(None) => break,
            }
        }

        proc_handle.abort();
    }

    async fn do_subscribe(
        &self,
        pub_ws: &mut BaseWebsocketClient,
        biz_ws: &mut BaseWebsocketClient,
        new_symbols: Vec<String>,
    ) {
        let mut ticker_args = Vec::new();
        let mut kline_args = Vec::new();

        for symbol in &new_symbols {
            let mut syms = self.symbols.write().await;
            syms.push(symbol.clone());

            let mut md = self.last_symbol_md_time.write().await;
            md.insert(symbol.clone(), now_usec());

            ticker_args.push(json!({
                "channel": "tickers",
                "instId": symbol,
            }));
            kline_args.push(json!({
                "channel": "candle1m",
                "instId": symbol,
            }));
        }

        if !ticker_args.is_empty() {
            let msg = json!({
                "op": "subscribe",
                "args": ticker_args,
            });
            info!("OKX subscribing tickers: {:?}", new_symbols);
            pub_ws.send_json(&msg).await;
        }

        if !kline_args.is_empty() {
            let msg = json!({
                "op": "subscribe",
                "args": kline_args,
            });
            info!("OKX subscribing klines: {:?}", new_symbols);
            biz_ws.send_json(&msg).await;
        }
    }

    async fn re_subscribe_all(
        &self,
        _pub_ws: &mut BaseWebsocketClient,
        _biz_ws: &mut BaseWebsocketClient,
    ) {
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
        // OKX push format: {"arg":{"channel":"tickers","instId":"..."},"data":[...]}
        let arg = match raw_data.get("arg") {
            Some(a) => a,
            None => {
                // Could be pong or event response
                if raw_data.get("event").is_some() {
                    debug!("OKX event: {:?}", raw_data);
                }
                return;
            }
        };

        let channel = arg.get("channel").and_then(|v| v.as_str()).unwrap_or("");
        let inst_id = arg.get("instId").and_then(|v| v.as_str()).unwrap_or("");

        if channel == "tickers" {
            self.handle_ticker(inst_id, &raw_data, timestamp).await;
        } else if channel.starts_with("candle") {
            self.handle_kline(inst_id, channel, &raw_data, timestamp).await;
        } else {
            debug!("OKX unknown channel: {}", channel);
        }
    }

    async fn handle_ticker(&self, inst_id: &str, raw: &Value, timestamp: i64) {
        let data_arr = match raw.get("data").and_then(|v| v.as_array()) {
            Some(arr) => arr,
            None => return,
        };

        for item in data_arr {
            let bid_px = item.get("bidPx").cloned().unwrap_or(Value::Null);
            let bid_sz = item.get("bidSz").cloned().unwrap_or(Value::Null);
            let ask_px = item.get("askPx").cloned().unwrap_or(Value::Null);
            let ask_sz = item.get("askSz").cloned().unwrap_or(Value::Null);
            let ts_str = item.get("ts").and_then(|v| v.as_str()).unwrap_or("0");
            let ts_ms: i64 = ts_str.parse().unwrap_or(0);

            // OKX timestamps are UTC, convert to UTC+8 then to microseconds
            let exch_timestamp = (ts_ms + 8 * 3600 * 1000) * 1000;

            let ticker = TickerData {
                bid1p: bid_px,
                bid1s: bid_sz,
                ask1p: ask_px,
                ask1s: ask_sz,
            };

            let cid = CorrelationID::new(CorrelationIDSource::Ticker);

            let _ = self.ctx.ticker_tx.send(TickerEvent {
                symbol: inst_id.to_string(),
                ticker,
                correlation_id: cid,
                exch_timestamp: json!(exch_timestamp),
                seq: Value::Null,
            });

            // Update last MD time
            let mut md = self.last_symbol_md_time.write().await;
            md.insert(inst_id.to_string(), timestamp);
        }
    }

    async fn handle_kline(
        &self,
        inst_id: &str,
        channel: &str,
        raw: &Value,
        timestamp: i64,
    ) {
        let data_arr = match raw.get("data").and_then(|v| v.as_array()) {
            Some(arr) => arr,
            None => return,
        };

        // channel format: "candle1m", "candle5m", etc.
        let freq = match channel {
            "candle1m" => 60u64,
            "candle5m" => 300,
            "candle15m" => 900,
            "candle1H" => 3600,
            "candle4H" => 14400,
            "candle1D" => 86400,
            _ => 60,
        };

        for item in data_arr {
            // OKX kline data is array: [ts, open, high, low, close, vol, volCcy, volCcyQuote, confirm]
            let arr = match item.as_array() {
                Some(a) => a,
                None => continue,
            };
            if arr.len() < 9 {
                continue;
            }

            let ts_str = arr[0].as_str().unwrap_or("0");
            let ts_ms: i64 = ts_str.parse().unwrap_or(0);

            let kline = json!({
                "freq": freq,
                "open": arr[1],
                "high": arr[2],
                "low": arr[3],
                "close": arr[4],
                "volume": arr[5],
                // liqLib 的 marketData.py:279-280 硬取 amount/count，缺 key 会
                // KeyError 打挂消息循环。OKX 的 volCcyQuote 是计价币成交额，
                // 语义等同 amount；OKX kline 不提供成交笔数，count 补 0 占位。
                "amount": arr[7],
                "count": 0,
                "volCcy": arr[6],
                "volCcyQuote": arr[7],
                "confirm": arr[8],
                "opentime": ts_ms * 1000,
                // 微秒：消费端算 bar id 时会除两次 1000
                "time": ts_ms * 1000,
                "product": self.ctx.product,
            });

            let exch_ts = json!((ts_ms + 8 * 3600 * 1000) * 1000);
            let cid = CorrelationID::with_timestamp(CorrelationIDSource::Kline, timestamp);
            self.ctx.sub_mgr.on_kline(inst_id, freq, kline, cid, exch_ts).await;
        }

        // Update last MD time
        let mut md = self.last_symbol_md_time.write().await;
        md.insert(inst_id.to_string(), timestamp);
    }

    async fn monitor_market_data(&self) {
        loop {
            tokio::time::sleep(Duration::from_secs(5)).await;
            let now = now_usec() / 1_000_000;
            let md = self.last_symbol_md_time.read().await;
            for (sym, last_time) in md.iter() {
                let last_sec = *last_time / 1_000_000;
                if now - last_sec > 10 {
                    warn!("[OKX][{}] No data for >10s, force reconnect", sym);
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
