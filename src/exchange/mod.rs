pub mod ws_client;
pub mod binance;
pub mod okx;
pub mod bybit;
pub mod kucoin;
pub mod bit;

use tokio::sync::mpsc;

use crate::subscription::SubscriptionManager;
use crate::ticker_aggregator::TickerEvent;

pub struct ExchangeContext {
    pub sub_mgr: SubscriptionManager,
    pub ticker_tx: mpsc::UnboundedSender<TickerEvent>,
    pub product: String,
    pub simulated: bool,
}
