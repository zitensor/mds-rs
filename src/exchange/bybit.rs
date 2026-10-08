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

/// 应用层保活间隔。Bybit 空闲连接约 60s 被服务端重置，官方要求 20s 一次 ping。
const PING_INTERVAL_SECS: u64 = 20;

/// 把 bybit v5 的一根 kline 转成 liqLib 消费端要求的形状。
///
/// 抽成独立函数是为了能被测试锁住契约：消费端
/// (liqLib/client/marketData.py:269-285) 对 amount/count/time 是**硬取**，
/// 少一个 key 就 KeyError 打挂整个 MDS 消息循环，而这类故障在 Pod 层面
/// 完全看不出来（Running、零重启）。
fn build_kline(item: &Value, freq: u64, product: &str) -> Value {
    let start_ms = item
        .get("start")
        .and_then(|v| v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse().ok())))
        .unwrap_or(0);
    let turnover = item.get("turnover").cloned().unwrap_or(Value::Null);
    json!({
        "freq": freq,
        "open": item.get("open").cloned().unwrap_or(Value::Null),
        "high": item.get("high").cloned().unwrap_or(Value::Null),
        "low": item.get("low").cloned().unwrap_or(Value::Null),
        "close": item.get("close").cloned().unwrap_or(Value::Null),
        "volume": item.get("volume").cloned().unwrap_or(Value::Null),
        // amount = 成交额（bybit 叫 turnover）；count = 成交笔数，
        // bybit v5 的 kline 流不提供，补 0 占位。
        "amount": turnover.clone(),
        "count": 0,
        "turnover": turnover,
        "opentime": item.get("start").cloned().unwrap_or(Value::Null),
        "closetime": item.get("end").cloned().unwrap_or(Value::Null),
        // **微秒**：消费端算 bar id 时除两次 1000
        // (参考 infrastructure/.../huobiContractDataWSS.py:330 `id * 1000000`)
        "time": start_ms * 1000,
        "product": product,
    })
}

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
            self.ctx.metrics.set_exchange_connected(true);
            info!("Bybit connected to {}", self.wss_url);

            self.re_subscribe_all().await;

            let self_sub = self.clone();
            let sub_handle = tokio::spawn(async move { self_sub.subscribe_service_loop().await });

            let self_mon = self.clone();
            let mon_handle = tokio::spawn(async move { self_mon.monitor_market_data().await });

            self.receive_loop(&mut ws).await;

            *self.connected.write().await = false;
            self.ctx.metrics.set_exchange_connected(false);
            sub_handle.abort();
            mon_handle.abort();
            let _ = tokio::time::timeout(Duration::from_secs(3), ws.disconnect()).await;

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

        // Bybit 会重置空闲约 60s 的连接（实测 "Connection reset without closing
        // handshake"），官方要求 20s 一次 {"op":"ping"}。OKX 分支已有保活
        // (okx.rs:144)，这里漏了 —— 表现为每分钟断一次重连，重连期间行情整段丢失。
        let mut last_ping = std::time::Instant::now();

        loop {
            // The stale-data monitor requests a reconnect by clearing this flag.
            // Leave the socket loop as well, otherwise existing quotes keep flowing
            // while all new subscriptions remain blocked indefinitely.
            if !*self.connected.read().await {
                break;
            }
            if last_ping.elapsed() > Duration::from_secs(PING_INTERVAL_SECS) {
                if !ws.send_json(&json!({"op": "ping"})).await {
                    break;
                }
                last_ping = std::time::Instant::now();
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
                        if !self.do_subscribe(ws, new).await {
                            break;
                        }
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

    async fn do_subscribe(&self, ws: &mut BaseWebsocketClient, new_symbols: Vec<String>) -> bool {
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
            if !ws.send_json(&msg).await {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        true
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
            // 字段名与单位对齐 liqLib 的消费端（见 build_kline 的注释）
            let kline = build_kline(item, freq, self.ctx.product.as_str());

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

#[cfg(test)]
mod tests {
    use super::*;

    fn test_service() -> (BybitDataService, mpsc::UnboundedReceiver<TickerEvent>) {
        let (message_tx, _) = mpsc::unbounded_channel();
        let (close_tx, _) = mpsc::unbounded_channel();
        let (ticker_tx, ticker_rx) = mpsc::unbounded_channel();
        let ctx = ExchangeContext {
            sub_mgr: crate::subscription::SubscriptionManager::new(
                crate::server::WsServer::new(message_tx, close_tx),
            ),
            ticker_tx,
            product: "linear".into(),
            simulated: false,
            metrics: Arc::new(crate::metrics::ServiceMetrics::default()),
        };
        (BybitDataService::new(ctx), ticker_rx)
    }

    #[tokio::test]
    async fn stale_data_reconnects_and_replays_pending_subscriptions() {
        use futures_util::{SinkExt, StreamExt};
        use tokio_tungstenite::{accept_async, tungstenite::Message};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (events_tx, mut events_rx) = mpsc::unbounded_channel();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            for round in 0..2 {
                let (socket, _) = listener.accept().await.unwrap();
                let mut ws = accept_async(socket).await.unwrap();
                while let Some(Ok(message)) = ws.next().await {
                    match message {
                        Message::Text(text) => {
                            let payload: Value = serde_json::from_str(&text).unwrap();
                            if payload["op"] != "subscribe" { continue; }
                            events_tx.send((round, payload)).unwrap();
                            if round == 1 {
                                ws.send(Message::Text(json!({
                                    "topic": "orderbook.1.AAVEUSDT",
                                    "ts": 1,
                                    "data": {"b": [["175.8", "1"]], "a": [["175.9", "2"]], "u": 1}
                                }).to_string())).await.unwrap();
                            }
                        }
                        Message::Close(_) => {
                            let _ = ws.flush().await;
                            events_tx.send((round, Value::Null)).unwrap();
                            break;
                        }
                        _ => {}
                    }
                }
            }
        });
        let (mut service, mut ticker_rx) = test_service();
        service.wss_url = url;
        let service = Arc::new(service);
        service.subscribe_symbols(vec!["ADAUSDT".into()]).await;
        let runner = tokio::spawn(service.clone().run_connection_loop());
        let outcome = tokio::time::timeout(Duration::from_secs(18), async {
            let (round, initial) = events_rx.recv().await.unwrap();
            assert_eq!(round, 0);
            assert!(initial["args"].as_array().unwrap().contains(&json!("orderbook.1.ADAUSDT")));
            // Reproduce the monitor firing while the WebSocket remains healthy.
            service.last_symbol_md_time.write().await.insert("ADAUSDT".into(), now_usec() - 20_000_000);
            let (_, closed) = events_rx.recv().await.unwrap();
            assert!(closed.is_null(), "stale monitor must close the actual socket");
            service.subscribe_symbols(vec!["AAVEUSDT".into()]).await;
            let (round, replay) = events_rx.recv().await.unwrap();
            assert_eq!(round, 1);
            let args = replay["args"].as_array().unwrap();
            assert!(args.contains(&json!("orderbook.1.ADAUSDT")));
            assert!(args.contains(&json!("orderbook.1.AAVEUSDT")));
            assert_eq!(ticker_rx.recv().await.unwrap().symbol, "AAVEUSDT");
            assert!(service.ctx.metrics.snapshot(0).exchange_connected);
        }).await;
        runner.abort();
        server.abort();
        assert!(outcome.is_ok(), "stale connection never recovered");
    }

    #[tokio::test]
    async fn failed_subscription_is_retained_for_reconnect() {
        let (service, _) = test_service();
        let mut ws = BaseWebsocketClient::new("ws://127.0.0.1:1", false, 1);
        assert!(!service.do_subscribe(&mut ws, vec!["AAVEUSDT".into()]).await);
        service.re_subscribe_all().await;
        assert_eq!(*service.new_symbols.read().await, vec!["AAVEUSDT".to_string()]);
    }

    #[test]
    fn demo_trading_uses_mainnet_public_streams() {
        // Bybit Demo Trading has no separate public WebSocket; its official
        // public market data source is the mainnet stream.
        assert_eq!(SIMULATED_WSS_API_BYBIT_SPOT, WSS_API_BYBIT_SPOT);
        assert_eq!(SIMULATED_WSS_API_BYBIT_LINEAR, WSS_API_BYBIT_LINEAR);
        assert_eq!(SIMULATED_WSS_API_BYBIT_INVERSE, WSS_API_BYBIT_INVERSE);
        assert!(!SIMULATED_WSS_API_BYBIT_LINEAR.contains("testnet"));
    }

    /// bybit v5 kline 流的真实样本（实测抓包）
    fn sample() -> Value {
        json!({
            "start": 1786936620000i64,
            "end": 1786936679999i64,
            "interval": "1",
            "open": "63363",
            "close": "63369.8",
            "high": "63369.9",
            "low": "63356.9",
            "volume": "9.747",
            "turnover": "617589.4395",
            "confirm": false,
            "timestamp": 1786936650219i64
        })
    }

    /// liqLib 的 marketData.py:269-285 对这些 key 是**硬取**，
    /// 少一个就 KeyError 打挂整个 MDS 消息循环（Pod 仍显示 Running）。
    #[test]
    fn kline_has_all_keys_liqlib_requires() {
        let k = build_kline(&sample(), 60, "linear");
        for key in ["freq", "time", "open", "high", "low", "close",
                    "volume", "amount", "count"] {
            assert!(k.get(key).is_some(), "缺少 liqLib 必需的 key: {key}");
        }
    }

    /// 消费端 `id = time/1000/1000` 期望微秒；发毫秒会让 bar id 差 1000 倍，
    /// K 线索引全错（策略启动时会 exit("Kline Data Problem")）。
    #[test]
    fn kline_time_is_microseconds() {
        let k = build_kline(&sample(), 60, "linear");
        assert_eq!(k["time"], json!(1786936620000000i64));
        // 反推 bar id 必须回到原始秒级时间戳
        let id = k["time"].as_i64().unwrap() / 1000 / 1000;
        assert_eq!(id, 1786936620);
    }

    /// amount 是成交额，bybit 的字段名叫 turnover。
    #[test]
    fn amount_maps_to_turnover() {
        let k = build_kline(&sample(), 60, "linear");
        assert_eq!(k["amount"], json!("617589.4395"));
        assert_eq!(k["volume"], json!("9.747"));
    }

    /// count 必须存在且可被 float() 解析 —— 消费端做 float(msg['kline']['count'])。
    #[test]
    fn count_is_numeric_placeholder() {
        let k = build_kline(&sample(), 60, "linear");
        assert!(k["count"].is_number(), "count 必须是数字, 得到 {}", k["count"]);
    }

    /// start 有时是字符串。解析失败不能让 time 变成 null（消费端会 TypeError）。
    #[test]
    fn handles_string_start_and_missing_fields() {
        let k = build_kline(&json!({"start": "1786936620000"}), 60, "linear");
        assert_eq!(k["time"], json!(1786936620000000i64));

        // 全空也必须产出完整的 key 集合，且 time 是数字
        let empty = build_kline(&json!({}), 60, "linear");
        assert_eq!(empty["time"], json!(0));
        assert!(empty["count"].is_number());
    }
}
