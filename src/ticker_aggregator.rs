use std::collections::HashMap;
use std::sync::Arc;

use serde_json::Value;
use tokio::sync::mpsc;
use tracing::debug;

use crate::protocol::{CorrelationID, TickerData};
use crate::subscription::SubscriptionManager;
use crate::metrics::ServiceMetrics;

#[derive(Debug, Clone)]
pub struct TickerEvent {
    pub symbol: String,
    pub ticker: TickerData,
    pub correlation_id: CorrelationID,
    pub exch_timestamp: Value,
    pub seq: Value,
}

/// Ticker aggregator that batches and deduplicates ticker updates per symbol.
/// Mirrors the process_data_ticker pattern in infrastructure.
pub struct TickerAggregator {
    rx: mpsc::UnboundedReceiver<TickerEvent>,
    sub_mgr: SubscriptionManager,
    metrics: Arc<ServiceMetrics>,
}

impl TickerAggregator {
    pub fn new(
        rx: mpsc::UnboundedReceiver<TickerEvent>,
        sub_mgr: SubscriptionManager,
        metrics: Arc<ServiceMetrics>,
    ) -> Self {
        Self { rx, sub_mgr, metrics }
    }

    pub async fn run(mut self) {
        loop {
            // Wait for first event
            let first = match self.rx.recv().await {
                Some(e) => e,
                None => return,
            };
            self.metrics.mark_exchange_event();

            let mut params_dict: HashMap<String, TickerEvent> = HashMap::new();
            params_dict.insert(first.symbol.clone(), first);

            // Drain up to 100 more without blocking
            let drain_count = self.rx.len().min(100);
            for _ in 0..drain_count {
                if let Ok(evt) = self.rx.try_recv() {
                    params_dict.insert(evt.symbol.clone(), evt);
                }
            }

            // Dispatch aggregated tickers
            for (_, evt) in params_dict {
                self.sub_mgr
                    .on_ticker(
                        &evt.symbol,
                        evt.ticker,
                        evt.correlation_id,
                        evt.exch_timestamp,
                        evt.seq,
                    )
                    .await;
            }
            debug!("Ticker aggregator flushed batch");
        }
    }
}

pub fn create_ticker_channel() -> (mpsc::UnboundedSender<TickerEvent>, mpsc::UnboundedReceiver<TickerEvent>) {
    mpsc::unbounded_channel()
}
