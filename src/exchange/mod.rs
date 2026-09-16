pub mod ws_client;
pub mod binance;
pub mod okx;
pub mod bybit;
pub mod kucoin;
pub mod bit;

use std::sync::Arc;
use tokio::sync::mpsc;

use crate::subscription::SubscriptionManager;
use crate::ticker_aggregator::TickerEvent;
use crate::metrics::ServiceMetrics;

pub struct ExchangeContext {
    pub sub_mgr: SubscriptionManager,
    pub ticker_tx: mpsc::UnboundedSender<TickerEvent>,
    pub product: String,
    pub simulated: bool,
    pub metrics: Arc<ServiceMetrics>,
}
