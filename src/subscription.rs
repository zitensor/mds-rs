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
        full_depth: Option<(Value, Value)>,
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
                    } else if let Some((ref bids, ref asks)) = full_depth {
                        let (trimmed_bids, trimmed_asks) = if let Some(level) = sub.book_level {
                            (trim_depth(bids, level), trim_depth(asks, level))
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
