use serde::Serialize;
use serde_json::Value;

use super::CorrelationID;

#[derive(Debug, Clone, Serialize)]
pub struct TickerPush {
    #[serde(rename = "dataType")]
    pub data_type: &'static str,
    pub ticker: TickerData,
    #[serde(rename = "correlationID")]
    pub correlation_id: CorrelationID,
    #[serde(rename = "exchTimestamp")]
    pub exch_timestamp: Value,
    pub symbol: String,
    pub seq: Value,
}

#[derive(Debug, Clone, Serialize)]
pub struct TickerData {
    pub bid1p: Value,
    pub bid1s: Value,
    pub ask1p: Value,
    pub ask1s: Value,
}

#[derive(Debug, Clone, Serialize)]
pub struct TradesPush {
    #[serde(rename = "dataType")]
    pub data_type: &'static str,
    pub trades: Vec<TradeEntry>,
    #[serde(rename = "correlationID")]
    pub correlation_id: CorrelationID,
    #[serde(rename = "exchTimestamp")]
    pub exch_timestamp: Value,
    pub symbol: String,
    pub seq: Value,
}

#[derive(Debug, Clone, Serialize)]
pub struct TradeEntry {
    pub side: String,
    pub price: Value,
    pub size: Value,
}

#[derive(Debug, Clone, Serialize)]
pub struct DepthPush {
    #[serde(rename = "dataType")]
    pub data_type: String,
    pub bids: Value,
    pub asks: Value,
    #[serde(rename = "correlationID")]
    pub correlation_id: CorrelationID,
    #[serde(rename = "exchTimestamp")]
    pub exch_timestamp: Value,
    pub symbol: String,
    pub seq: Value,
}

#[derive(Debug, Clone, Serialize)]
pub struct DiffPush {
    #[serde(rename = "dataType")]
    pub data_type: &'static str,
    pub bids: Value,
    pub asks: Value,
    #[serde(rename = "correlationID")]
    pub correlation_id: CorrelationID,
    #[serde(rename = "exchTimestamp")]
    pub exch_timestamp: Value,
    pub symbol: String,
    pub seq: Value,
}

#[derive(Debug, Clone, Serialize)]
pub struct KlinePush {
    #[serde(rename = "dataType")]
    pub data_type: &'static str,
    pub kline: Value,
    #[serde(rename = "correlationID")]
    pub correlation_id: CorrelationID,
    #[serde(rename = "exchTimestamp")]
    pub exch_timestamp: Value,
    pub symbol: String,
    pub freq: u64,
}
