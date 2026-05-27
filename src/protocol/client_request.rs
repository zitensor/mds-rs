use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
pub struct ClientSubscribeRequest {
    pub symbol: String,

    #[serde(default)]
    pub ticker: Option<bool>,

    #[serde(default)]
    pub trades: Option<bool>,

    #[serde(rename = "orderBook", default)]
    pub order_book: Option<bool>,

    #[serde(rename = "bookLevel", default)]
    pub book_level: Option<usize>,

    #[serde(rename = "bookDiff", default)]
    pub book_diff: Option<bool>,

    #[serde(default)]
    pub kline: Option<bool>,

    #[serde(rename = "klineFreq", default)]
    pub kline_freq: Option<Vec<u64>>,

    #[serde(default)]
    pub orderbook_snapshot: Option<usize>,
}

/// Normalized subscription after applying defaults per infrastructure logic.
#[derive(Debug, Clone)]
pub struct NormalizedSubscription {
    pub symbol: String,
    pub ticker: bool,
    pub trades: bool,
    pub order_book: bool,
    pub book_level: Option<usize>,
    pub book_diff: bool,
    pub kline: bool,
    pub kline_freq: Vec<u64>,
    pub orderbook_snapshot: Option<usize>,
}

impl ClientSubscribeRequest {
    /// Apply default value rules matching infrastructure/MarketDataService/marketDataService.py
    pub fn normalize(self) -> NormalizedSubscription {
        let ticker = self.ticker.unwrap_or(false);
        let trades = self.trades.unwrap_or(false);
        let order_book = self.order_book.unwrap_or(false);
        let book_level = self.book_level;

        let book_diff = match self.book_diff {
            Some(v) => v,
            None => order_book, // default true when orderBook is true
        };

        let kline_freq = self.kline_freq.unwrap_or_default();
        let kline = if self.kline.unwrap_or(false) {
            !kline_freq.is_empty()
        } else {
            false
        };

        NormalizedSubscription {
            symbol: self.symbol.to_uppercase(),
            ticker,
            trades,
            order_book,
            book_level,
            book_diff,
            kline,
            kline_freq,
            orderbook_snapshot: self.orderbook_snapshot,
        }
    }
}
