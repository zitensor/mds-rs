use std::collections::BTreeMap;

use ordered_float::OrderedFloat;
use serde_json::Value;

use crate::protocol::{CorrelationID, CorrelationIDSource};

/// Rust equivalent of infrastructure/MarketDataService/orderBook.py BinanceOrderBook.
/// Uses BTreeMap with OrderedFloat keys for sorted price levels.
pub struct BinanceOrderBook {
    pub symbol: String,
    pub bids: BTreeMap<OrderedFloat<f64>, String>,
    pub asks: BTreeMap<OrderedFloat<f64>, String>,
    pub last_update_id: u64,
    pub buffered_depth_updates: Vec<Value>,
    pub initialized: bool,
    pub synchronized: bool,
    pub fetch_snapshot: bool,
    pub correlation_id: Option<CorrelationID>,
    pub exec_timestamp: i64,
}

impl BinanceOrderBook {
    pub fn new(symbol: &str) -> Self {
        Self {
            symbol: symbol.to_string(),
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
            last_update_id: 0,
            buffered_depth_updates: Vec::new(),
            initialized: false,
            synchronized: false,
            fetch_snapshot: true,
            correlation_id: None,
            exec_timestamp: 0,
        }
    }

    pub fn clear(&mut self) {
        self.bids.clear();
        self.asks.clear();
        self.initialized = false;
        self.last_update_id = 0;
        self.buffered_depth_updates.clear();
        self.fetch_snapshot = true;
        self.synchronized = false;
    }

    /// Returns true when we have enough buffered updates and should fetch snapshot.
    pub fn should_fetch_snapshot(&mut self) -> bool {
        if self.buffered_depth_updates.len() > 10 && self.fetch_snapshot {
            self.fetch_snapshot = false;
            true
        } else {
            false
        }
    }

    /// Initialize from snapshot data.
    pub fn partial(&mut self, bids: &[Vec<String>], asks: &[Vec<String>]) -> (Vec<Vec<String>>, Vec<Vec<String>>) {
        self.clear();
        let bids_diff = self.update_levels_snapshot(&bids, true);
        let asks_diff = self.update_levels_snapshot(&asks, false);
        self.initialized = true;
        self.fetch_snapshot = false;
        self.correlation_id = Some(CorrelationID::new(CorrelationIDSource::OrderBook));
        self.exec_timestamp = self.correlation_id.as_ref().unwrap().time;
        (bids_diff, asks_diff)
    }

    /// Incremental update.
    pub fn update(
        &mut self,
        bids: Option<&Vec<Vec<String>>>,
        asks: Option<&Vec<Vec<String>>>,
    ) -> (Vec<Vec<String>>, Vec<Vec<String>>) {
        let bids_diff = if let Some(b) = bids {
            self.apply_updates(b, true)
        } else {
            vec![]
        };
        let asks_diff = if let Some(a) = asks {
            self.apply_updates(a, false)
        } else {
            vec![]
        };
        self.correlation_id = Some(CorrelationID::new(CorrelationIDSource::BookDiff));
        self.exec_timestamp = self.correlation_id.as_ref().unwrap().time;
        (bids_diff, asks_diff)
    }

    /// Get depth at given level (None = all).
    pub fn get_depth(&self, level: Option<usize>) -> (Value, Value) {
        let bids_vec: Vec<Vec<String>> = self.bids.iter().rev().map(|(p, s)| {
            vec![p.to_string(), s.clone()]
        }).collect();
        let asks_vec: Vec<Vec<String>> = self.asks.iter().map(|(p, s)| {
            vec![p.to_string(), s.clone()]
        }).collect();

        let (b, a) = if let Some(lvl) = level {
            (
                bids_vec.into_iter().take(lvl).collect::<Vec<_>>(),
                asks_vec.into_iter().take(lvl).collect::<Vec<_>>(),
            )
        } else {
            (bids_vec, asks_vec)
        };

        (serde_json::to_value(b).unwrap(), serde_json::to_value(a).unwrap())
    }

    fn update_levels_snapshot(&mut self, levels: &[Vec<String>], is_bid: bool) -> Vec<Vec<String>> {
        let book = if is_bid { &mut self.bids } else { &mut self.asks };
        let mut diff = Vec::new();
        for level in levels {
            if level.len() >= 2 {
                let price: f64 = level[0].parse().unwrap_or(0.0);
                let qty = &level[1];
                if price > 0.0 {
                    book.insert(OrderedFloat(price), qty.clone());
                    diff.push(vec![level[0].clone(), qty.clone()]);
                }
            }
        }
        diff
    }

    fn apply_updates(&mut self, levels: &[Vec<String>], is_bid: bool) -> Vec<Vec<String>> {
        let book = if is_bid { &mut self.bids } else { &mut self.asks };
        let mut diff = Vec::new();
        for level in levels {
            if level.len() >= 2 {
                let price: f64 = level[0].parse().unwrap_or(0.0);
                let qty = &level[1];
                if price > 0.0 {
                    if qty.parse::<f64>().unwrap_or(0.0) == 0.0 {
                        book.remove(&OrderedFloat(price));
                    } else {
                        book.insert(OrderedFloat(price), qty.clone());
                    }
                    diff.push(vec![level[0].clone(), qty.clone()]);
                }
            }
        }
        diff
    }
}
