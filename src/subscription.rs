use std::collections::HashMap;
use std::sync::Arc;

use serde_json::Value;
use tokio::sync::RwLock;
use tracing::{debug, info};

use crate::protocol::{
    CorrelationID, DepthPush, DiffPush, KlinePush, NormalizedSubscription, TickerData, TickerPush,
    TradeEntry, TradesPush,
};
use crate::server::WsServer;

/// 订阅者需要多深的"全量盘口"。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DepthNeed {
    /// 没有订阅者需要全量盘口
    Nothing,
    /// 前 n 档就够
    Top(usize),
    /// 需要整本订单簿
    Full,
}

impl DepthNeed {
    fn merge(self, other: DepthNeed) -> DepthNeed {
        match (self, other) {
            (DepthNeed::Full, _) | (_, DepthNeed::Full) => DepthNeed::Full,
            (DepthNeed::Top(a), DepthNeed::Top(b)) => DepthNeed::Top(a.max(b)),
            (DepthNeed::Nothing, x) | (x, DepthNeed::Nothing) => x,
        }
    }
}

/// 某个 symbol 当前的订阅者对全量盘口的需求。
///
/// 全量盘口要把订单簿逐档转成 JSON，成本和档数成正比；
/// 调用方据此决定算不算、算多少档，而不是每条行情都无条件算整本。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DepthDemand {
    /// 有订阅者订了 orderbook_snapshot（每笔成交后推整本，见 on_snapshot_diff）
    pub snapshot: bool,
    /// bookDiff=false 的订阅者（on_book_diff 里收 DEPTH 而不是 DIFF）需要的档数
    pub depth: DepthNeed,
}

impl DepthDemand {
    /// 成交驱动的推送：on_snapshot_diff 发的是不截断的整本
    pub fn for_trade(&self) -> DepthNeed {
        if self.snapshot {
            DepthNeed::Full
        } else {
            self.depth
        }
    }

    fn of<'a>(subs: impl Iterator<Item = &'a NormalizedSubscription>) -> Self {
        let mut demand = DepthDemand {
            snapshot: false,
            depth: DepthNeed::Nothing,
        };
        for sub in subs.filter(|s| s.order_book) {
            if sub.orderbook_snapshot.is_some() {
                demand.snapshot = true;
            }
            if !sub.book_diff {
                demand.depth = demand.depth.merge(match sub.book_level {
                    Some(n) => DepthNeed::Top(n),
                    None => DepthNeed::Full,
                });
            }
        }
        demand
    }
}

/// 一份算好的全量盘口，以及它覆盖到第几档。
pub struct FullDepth {
    pub bids: Value,
    pub asks: Value,
    /// 生成时截到的档数；None 表示整本
    pub levels: Option<usize>,
}

impl FullDepth {
    /// 这份数据够不够一个想要 `want` 档（None = 整本）的订阅者用。
    ///
    /// 需求是在生成数据之前查的，其间可能有要更多档的订阅者加入；
    /// 不够深的数据不能发给它（它入订时已经收过一次基准全量，不会缺数据）。
    fn covers(&self, want: Option<usize>) -> bool {
        match (self.levels, want) {
            (None, _) => true,
            (Some(have), Some(n)) => n <= have,
            (Some(_), None) => false,
        }
    }
}

/// Manages client subscriptions and dispatches data to clients.
/// Mirrors infrastructure/MarketDataService/marketDataService.py
#[derive(Clone)]
pub struct SubscriptionManager {
    /// symbol -> { connection_id -> subscription }
    client_requests: Arc<RwLock<HashMap<String, HashMap<String, NormalizedSubscription>>>>,
    ws_server: WsServer,
}

impl SubscriptionManager {
    pub fn new(ws_server: WsServer) -> Self {
        Self {
            client_requests: Arc::new(RwLock::new(HashMap::new())),
            ws_server,
        }
    }

    /// Returns true if this is the first subscriber for the symbol (need to subscribe on exchange).
    pub async fn apply_for_resource(
        &self,
        connection_id: &str,
        sub: NormalizedSubscription,
    ) -> bool {
        let symbol = sub.symbol.clone();
        let mut requests = self.client_requests.write().await;
        let symbol_subs = requests.entry(symbol.clone()).or_default();
        let is_first = symbol_subs.is_empty();
        symbol_subs.insert(connection_id.to_string(), sub);
        info!(
            "Subscription added: {} -> {}, all symbols: {:?}",
            connection_id,
            symbol,
            requests.keys().collect::<Vec<_>>()
        );
        is_first
    }

    pub async fn connection_close(&self, connection_id: &str) {
        let mut requests = self.client_requests.write().await;
        let mut empty_symbols = Vec::new();

        for (symbol, conns) in requests.iter_mut() {
            if conns.remove(connection_id).is_some() {
                info!("Removed subscription: {} -> {}", connection_id, symbol);
                if conns.is_empty() {
                    empty_symbols.push(symbol.clone());
                }
            }
        }

        for symbol in empty_symbols {
            requests.remove(&symbol);
            info!("Removed empty symbol: {}", symbol);
        }
    }

    pub async fn get_subscribed_symbols(&self) -> Vec<String> {
        let requests = self.client_requests.read().await;
        requests.keys().cloned().collect()
    }

    /// 这个 symbol 的订阅者当前需要多深的全量盘口。
    pub async fn depth_demand(&self, symbol: &str) -> DepthDemand {
        let requests = self.client_requests.read().await;
        match requests.get(symbol) {
            Some(symbol_subs) => DepthDemand::of(symbol_subs.values()),
            None => DepthDemand::of(std::iter::empty()),
        }
    }

    pub async fn on_ticker(
        &self,
        symbol: &str,
        ticker: TickerData,
        correlation_id: CorrelationID,
        exch_timestamp: Value,
        seq: Value,
    ) {
        let requests = self.client_requests.read().await;
        if let Some(symbol_subs) = requests.get(symbol) {
            let msg = TickerPush {
                data_type: "TICKER",
                ticker,
                correlation_id,
                exch_timestamp,
                symbol: symbol.to_string(),
                seq,
            };
            let json = serde_json::to_value(&msg).unwrap();
            for (conn_id, sub) in symbol_subs {
                if sub.ticker {
                    self.ws_server.send_message_to_client(conn_id, json.clone()).await;
                }
            }
            debug!("Sent ticker for {}", symbol);
        }
    }

    pub async fn on_market_trades(
        &self,
        symbol: &str,
        trades: Vec<TradeEntry>,
        correlation_id: CorrelationID,
        exch_timestamp: Value,
        seq: Value,
    ) {
        let requests = self.client_requests.read().await;
        if let Some(symbol_subs) = requests.get(symbol) {
            let msg = TradesPush {
                data_type: "TRADES",
                trades,
                correlation_id,
                exch_timestamp,
                symbol: symbol.to_string(),
                seq,
            };
            let json = serde_json::to_value(&msg).unwrap();
            for (conn_id, sub) in symbol_subs {
                if sub.trades {
                    self.ws_server.send_message_to_client(conn_id, json.clone()).await;
                }
            }
        }
    }

    pub async fn on_order_book(
        &self,
        symbol: &str,
        bids: Value,
        asks: Value,
        correlation_id: CorrelationID,
        exch_timestamp: Value,
        seq: Value,
    ) {
        let requests = self.client_requests.read().await;
        if let Some(symbol_subs) = requests.get(symbol) {
            for (conn_id, sub) in symbol_subs {
                if sub.order_book {
                    let (trimmed_bids, trimmed_asks) = if let Some(level) = sub.book_level {
                        (
                            trim_depth(&bids, level),
                            trim_depth(&asks, level),
                        )
                    } else {
                        (bids.clone(), asks.clone())
                    };
                    let msg = DepthPush {
                        data_type: "DEPTH".to_string(),
                        bids: trimmed_bids,
                        asks: trimmed_asks,
                        correlation_id: correlation_id.clone(),
                        exch_timestamp: exch_timestamp.clone(),
                        symbol: symbol.to_string(),
                        seq: seq.clone(),
                    };
                    let json = serde_json::to_value(&msg).unwrap();
                    self.ws_server.send_message_to_client(conn_id, json).await;
                }
            }
        }
    }

    /// Push diff (incremental book update) or full depth depending on client bookDiff setting.
    /// When bookDiff=false and full_depth is provided, sends DEPTH instead.
    pub async fn on_book_diff(
        &self,
        symbol: &str,
        bids_diff: Value,
        asks_diff: Value,
        correlation_id: CorrelationID,
        exch_timestamp: Value,
        seq: Value,
        full_depth: Option<FullDepth>,
    ) {
        let requests = self.client_requests.read().await;
        if let Some(symbol_subs) = requests.get(symbol) {
            for (conn_id, sub) in symbol_subs {
                if sub.order_book {
                    if sub.book_diff {
                        let msg = DiffPush {
                            data_type: "DIFF",
                            bids: bids_diff.clone(),
                            asks: asks_diff.clone(),
                            correlation_id: correlation_id.clone(),
                            exch_timestamp: exch_timestamp.clone(),
                            symbol: symbol.to_string(),
                            seq: seq.clone(),
                        };
                        let json = serde_json::to_value(&msg).unwrap();
                        self.ws_server.send_message_to_client(conn_id, json).await;
                    } else if let Some(fd) =
                        full_depth.as_ref().filter(|fd| fd.covers(sub.book_level))
                    {
                        let (trimmed_bids, trimmed_asks) = if let Some(level) = sub.book_level {
                            (trim_depth(&fd.bids, level), trim_depth(&fd.asks, level))
                        } else {
                            (fd.bids.clone(), fd.asks.clone())
                        };
                        let msg = DepthPush {
                            data_type: "DEPTH".to_string(),
                            bids: trimmed_bids,
                            asks: trimmed_asks,
                            correlation_id: correlation_id.clone(),
                            exch_timestamp: exch_timestamp.clone(),
                            symbol: symbol.to_string(),
                            seq: seq.clone(),
                        };
                        let json = serde_json::to_value(&msg).unwrap();
                        self.ws_server.send_message_to_client(conn_id, json).await;
                    }
                }
            }
        }
    }

    pub async fn on_snapshot_diff(
        &self,
        symbol: &str,
        bids: Value,
        asks: Value,
        correlation_id: CorrelationID,
        exch_timestamp: Value,
        seq: Value,
    ) {
        let requests = self.client_requests.read().await;
        if let Some(symbol_subs) = requests.get(symbol) {
            for (conn_id, sub) in symbol_subs {
                if sub.order_book {
                    if let Some(level) = sub.orderbook_snapshot {
                        let data_type = format!("orderbook_snapshot:{}", level);
                        let msg = DepthPush {
                            data_type,
                            bids: bids.clone(),
                            asks: asks.clone(),
                            correlation_id: correlation_id.clone(),
                            exch_timestamp: exch_timestamp.clone(),
                            symbol: symbol.to_string(),
                            seq: seq.clone(),
                        };
                        let json = serde_json::to_value(&msg).unwrap();
                        self.ws_server.send_message_to_client(conn_id, json).await;
                    }
                }
            }
        }
    }

    pub async fn on_kline(
        &self,
        symbol: &str,
        freq_seconds: u64,
        kline: Value,
        correlation_id: CorrelationID,
        exch_timestamp: Value,
    ) {
        let requests = self.client_requests.read().await;
        if let Some(symbol_subs) = requests.get(symbol) {
            let msg = KlinePush {
                data_type: "KLINE",
                kline,
                correlation_id,
                exch_timestamp,
                symbol: symbol.to_string(),
                freq: freq_seconds,
            };
            let json = serde_json::to_value(&msg).unwrap();
            for (conn_id, sub) in symbol_subs {
                if sub.kline && sub.kline_freq.contains(&freq_seconds) {
                    self.ws_server.send_message_to_client(conn_id, json.clone()).await;
                }
            }
        }
    }
}

fn trim_depth(depth: &Value, level: usize) -> Value {
    if let Some(arr) = depth.as_array() {
        Value::Array(arr.iter().take(level).cloned().collect())
    } else {
        depth.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sub(order_book: bool, book_diff: bool, book_level: Option<usize>, snapshot: Option<usize>) -> NormalizedSubscription {
        NormalizedSubscription {
            symbol: "BTCUSDT".to_string(),
            ticker: true,
            trades: true,
            order_book,
            book_level,
            book_diff,
            kline: false,
            kline_freq: vec![],
            orderbook_snapshot: snapshot,
        }
    }

    fn demand(subs: &[NormalizedSubscription]) -> DepthDemand {
        DepthDemand::of(subs.iter())
    }

    /// 只有 DIFF / ticker / trades 订阅者时，谁都不需要全量盘口
    #[test]
    fn diff_only_subscribers_need_no_full_depth() {
        let d = demand(&[sub(true, true, None, None), sub(false, false, None, None), sub(true, true, Some(5), None)]);
        assert!(!d.snapshot);
        assert_eq!(d.depth, DepthNeed::Nothing);
        assert_eq!(d.for_trade(), DepthNeed::Nothing);
        assert_eq!(demand(&[]).for_trade(), DepthNeed::Nothing);
    }

    /// bookDiff=false：取各订阅者 bookLevel 的最大值；有人没给 bookLevel 就要整本
    #[test]
    fn depth_subscribers_need_max_book_level() {
        let d = demand(&[sub(true, false, Some(5), None), sub(true, false, Some(20), None), sub(true, true, None, None)]);
        assert_eq!(d.depth, DepthNeed::Top(20));
        assert_eq!(d.for_trade(), DepthNeed::Top(20));

        let d = demand(&[sub(true, false, Some(5), None), sub(true, false, None, None)]);
        assert_eq!(d.depth, DepthNeed::Full);
    }

    /// orderbook_snapshot 只影响成交驱动的推送，且要的是整本
    #[test]
    fn snapshot_subscriber_needs_full_book_on_trades_only() {
        let d = demand(&[sub(true, true, None, Some(10))]);
        assert!(d.snapshot);
        assert_eq!(d.depth, DepthNeed::Nothing);
        assert_eq!(d.for_trade(), DepthNeed::Full);

        // orderBook=false 时 on_snapshot_diff / on_book_diff 都不会发给它
        let d = demand(&[sub(false, false, None, Some(10))]);
        assert!(!d.snapshot);
        assert_eq!(d.for_trade(), DepthNeed::Nothing);
    }

    #[test]
    fn full_depth_covers_only_requests_within_its_levels() {
        let fd = |levels| FullDepth { bids: Value::Null, asks: Value::Null, levels };
        assert!(fd(None).covers(None));
        assert!(fd(None).covers(Some(1000)));
        assert!(fd(Some(20)).covers(Some(20)));
        assert!(fd(Some(20)).covers(Some(5)));
        assert!(!fd(Some(20)).covers(Some(21)));
        assert!(!fd(Some(20)).covers(None));
    }
}
