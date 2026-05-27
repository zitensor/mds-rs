use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CorrelationIDSource {
    OrderBook,
    MarketTrade,
    SelfOrderUpdate,
    SelfTrade,
    Time,
    Ticker,
    Kline,
    Quote,
    BookDiff,
}

impl CorrelationIDSource {
    pub fn value(&self) -> &'static str {
        match self {
            Self::OrderBook => "1",
            Self::MarketTrade => "2",
            Self::SelfOrderUpdate => "3",
            Self::SelfTrade => "4",
            Self::Time => "5",
            Self::Ticker => "6",
            Self::Kline => "7",
            Self::Quote => "8",
            Self::BookDiff => "9",
        }
    }
}

#[derive(Debug, Clone)]
pub struct CorrelationID {
    pub time: i64,
    pub source: CorrelationIDSource,
}

impl CorrelationID {
    pub fn new(source: CorrelationIDSource) -> Self {
        let time = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_micros() as i64;
        Self { time, source }
    }

    pub fn with_timestamp(source: CorrelationIDSource, timestamp: i64) -> Self {
        Self {
            time: timestamp,
            source,
        }
    }
}

impl fmt::Display for CorrelationID {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}|{}", self.time, self.source.value())
    }
}

impl serde::Serialize for CorrelationID {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_str(&self.to_string())
    }
}
