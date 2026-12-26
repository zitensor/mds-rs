use std::collections::BTreeMap;

use ordered_float::OrderedFloat;
use serde_json::Value;

use crate::protocol::{CorrelationID, CorrelationIDSource};

/// 一条被回放的缓冲 diff，需要在释放订单簿锁之后推给客户端。
pub struct BufferedApply {
    pub bids_diff: Vec<Vec<String>>,
    pub asks_diff: Vec<Vec<String>>,
    pub seq: Value,
    pub exch_timestamp: Value,
    pub correlation_id: CorrelationID,
}

fn json_u64(v: &Value, key: &str) -> u64 {
    v.get(key).and_then(|x| x.as_u64()).unwrap_or(0)
}

/// 从 depthUpdate 报文里取出 b/a 档位数组
fn levels_of(v: &Value, key: &str) -> Vec<Vec<String>> {
    v.get(key)
        .and_then(|x| x.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|l| {
                    l.as_array().map(|inner| {
                        inner
                            .iter()
                            .filter_map(|x| x.as_str().map(|s| s.to_string()))
                            .collect()
                    })
                })
                .collect()
        })
        .unwrap_or_default()
}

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

    /// 回放快照之后缓冲的增量更新，把订单簿对齐到实时流。
    ///
    /// 移植自 binanceDataWSS.py::apply_buffered_updates (L339-380)。
    /// Binance 的 depth 同步要求：快照的 lastUpdateId 必须落在某条 diff 的
    /// [U, u] 区间内，从那条开始逐条应用，后续要求 pu(合约)/U(现货) 严格衔接。
    ///
    /// 返回需要推给客户端的 diff 列表（调用方在释放锁后再推）。
    pub fn apply_buffered_updates(&mut self, product: &str) -> Vec<BufferedApply> {
        let mut out = Vec::new();
        let mut found = false;
        let buffered = std::mem::take(&mut self.buffered_depth_updates);

        for d in &buffered {
            let last_update_id = json_u64(d, "u");
            let first_update_id = json_u64(d, "U");

            // 已经被快照覆盖的旧 diff 直接跳过
            if product == "spot" && last_update_id < self.last_update_id + 1 {
                continue;
            }
            if product == "swap" && last_update_id < self.last_update_id {
                continue;
            }

            if !found {
                let in_range = match product {
                    "swap" | "futures" => {
                        // 快照 id 落在 [U, u] 内
                        first_update_id <= self.last_update_id
                            && last_update_id >= self.last_update_id
                    }
                    "spot" => {
                        // 保留 +1 形式以对齐 Binance 文档与 Python 实现的表述：
                        // spot 的基准是 lastUpdateId+1
                        #[allow(clippy::int_plus_one)]
                        {
                            first_update_id <= self.last_update_id + 1
                                && last_update_id >= self.last_update_id + 1
                        }
                    }
                    _ => false,
                };
                if in_range {
                    out.push(self.apply_one(d));
                    self.synchronized = true;
                    found = true;
                }
            }

            if found {
                // 同一条不会被重复应用：apply_one 已把 last_update_id 推进到 u，
                // 下面的衔接条件对当前这条必然不成立。
                let continuous = match product {
                    "swap" => json_u64(d, "pu") == self.last_update_id,
                    "spot" => json_u64(d, "U") == self.last_update_id + 1,
                    // futures 在 Python 里不做逐条衔接校验
                    _ => false,
                };
                if continuous {
                    out.push(self.apply_one(d));
                }
            } else if product == "futures" {
                // 首条没对上就保留缓冲等下一轮（Python 是 return）
                self.buffered_depth_updates = buffered.clone();
                return out;
            } else {
                // 无法对齐，重新初始化订单簿
                self.initialized = false;
                self.synchronized = false;
            }
        }

        out
    }

    /// 应用一条 diff 并推进 last_update_id
    fn apply_one(&mut self, d: &Value) -> BufferedApply {
        let bids = levels_of(d, "b");
        let asks = levels_of(d, "a");
        let (bids_diff, asks_diff) = self.update(
            if bids.is_empty() { None } else { Some(&bids) },
            if asks.is_empty() { None } else { Some(&asks) },
        );
        self.last_update_id = json_u64(d, "u");
        BufferedApply {
            bids_diff,
            asks_diff,
            // Python 的 diff seq 用的是 'E'（BINANCE_OB_DIFF_SEQ）
            seq: d.get("E").cloned().unwrap_or(Value::Null),
            exch_timestamp: d.get("E").cloned().unwrap_or(Value::Null),
            correlation_id: self
                .correlation_id
                .clone()
                .unwrap_or_else(|| CorrelationID::new(CorrelationIDSource::BookDiff)),
        }
    }

    /// Initialize from snapshot data.
    ///
    /// 注意：只置 `initialized`，**不置** `synchronized` —— 与 Python 的
    /// partial() 一致。快照之后必须先回放缓冲的 diff 才算同步完成，
    /// 否则订单簿会带着空窗期的缺口进入实时更新路径且无法自愈。
    pub fn partial(&mut self, bids: &[Vec<String>], asks: &[Vec<String>]) -> (Vec<Vec<String>>, Vec<Vec<String>>) {
        // clear() 会清空 buffered_depth_updates，但快照到达时那些缓冲的 diff
        // 正是用来补空窗期的，必须留着回放。
        let buffered = std::mem::take(&mut self.buffered_depth_updates);
        self.clear();
        self.buffered_depth_updates = buffered;

        let bids_diff = self.update_levels_snapshot(bids, true);
        let asks_diff = self.update_levels_snapshot(asks, false);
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
    ///
    /// 只格式化需要的前 `level` 档：先截断再转字符串，
    /// 而不是把整本订单簿都转完再丢掉多余的部分。
    pub fn get_depth(&self, level: Option<usize>) -> (Value, Value) {
        let n = level.unwrap_or(usize::MAX);
        let bids: Vec<Vec<String>> = self
            .bids
            .iter()
            .rev()
            .take(n)
            .map(|(p, s)| vec![p.to_string(), s.clone()])
            .collect();
        let asks: Vec<Vec<String>> = self
            .asks
            .iter()
            .take(n)
            .map(|(p, s)| vec![p.to_string(), s.clone()])
            .collect();

        (serde_json::to_value(bids).unwrap(), serde_json::to_value(asks).unwrap())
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn levels(pairs: &[(&str, &str)]) -> Vec<Vec<String>> {
        pairs
            .iter()
            .map(|(p, q)| vec![p.to_string(), q.to_string()])
            .collect()
    }

    /// depthUpdate 报文。U=first, u=last, pu=prev
    fn diff_msg(first: u64, last: u64, prev: u64, bids: &[(&str, &str)]) -> Value {
        json!({
            "e": "depthUpdate",
            "U": first,
            "u": last,
            "pu": prev,
            "E": 1700000000000i64,
            "b": bids.iter().map(|(p, q)| vec![*p, *q]).collect::<Vec<_>>(),
            "a": [],
        })
    }

    fn book_with_snapshot() -> BinanceOrderBook {
        let mut b = BinanceOrderBook::new("BTCUSDT");
        b.partial(
            &levels(&[("100.0", "1"), ("99.0", "2")]),
            &levels(&[("101.0", "3")]),
        );
        b.last_update_id = 1000;
        b
    }

    #[test]
    fn snapshot_sets_initialized_but_not_synchronized() {
        let b = book_with_snapshot();
        // 关键：快照只算 initialized，必须回放缓冲才算 synchronized
        assert!(b.initialized);
        assert!(!b.synchronized, "快照本身不应直接标记为已同步");
        assert_eq!(b.bids.len(), 2);
        assert_eq!(b.asks.len(), 1);
    }

    /// partial 必须保留缓冲的 diff（它们正是用来补空窗期的）
    #[test]
    fn partial_preserves_buffered_updates() {
        let mut b = BinanceOrderBook::new("BTCUSDT");
        b.buffered_depth_updates.push(diff_msg(1, 2, 0, &[]));
        b.buffered_depth_updates.push(diff_msg(3, 4, 2, &[]));
        b.partial(&levels(&[("100.0", "1")]), &levels(&[]));
        assert_eq!(
            b.buffered_depth_updates.len(),
            2,
            "快照应用时不能丢掉缓冲的增量"
        );
    }

    /// 合约：快照 id 落在 [U, u] 内的那条开始应用，后续按 pu 衔接
    #[test]
    fn swap_replays_from_matching_range_and_chains_by_pu() {
        let mut b = book_with_snapshot();
        // 快照 last_update_id = 1000
        b.buffered_depth_updates = vec![
            diff_msg(900, 950, 890, &[("98.0", "9")]),   // 太旧，跳过
            diff_msg(995, 1005, 990, &[("100.0", "5")]), // 命中区间
            diff_msg(1006, 1010, 1005, &[("99.0", "7")]), // pu 衔接
            diff_msg(1020, 1030, 1015, &[("97.0", "1")]), // pu 断裂，不应用
        ];
        let applied = b.apply_buffered_updates("swap");

        assert!(b.synchronized);
        assert_eq!(applied.len(), 2, "应只回放命中的两条");
        assert_eq!(b.last_update_id, 1010);
        // 命中条把 100.0 改成 5，衔接条把 99.0 改成 7
        assert_eq!(b.bids.get(&OrderedFloat(100.0)).unwrap(), "5");
        assert_eq!(b.bids.get(&OrderedFloat(99.0)).unwrap(), "7");
        // 太旧那条不该生效
        assert!(!b.bids.contains_key(&OrderedFloat(98.0)));
        // pu 断裂那条不该生效
        assert!(!b.bids.contains_key(&OrderedFloat(97.0)));
    }

    /// 现货：命中条件是 U <= lastUpdateId+1 <= u，衔接按 U == last+1
    #[test]
    fn spot_replays_by_first_update_id_chain() {
        let mut b = book_with_snapshot();
        b.buffered_depth_updates = vec![
            diff_msg(500, 900, 0, &[("98.0", "9")]),      // u < 1001，跳过
            diff_msg(1000, 1002, 0, &[("100.0", "5")]),   // 命中：1000<=1001<=1002
            diff_msg(1003, 1004, 0, &[("99.0", "7")]),    // U == 1002+1，衔接
            diff_msg(1010, 1011, 0, &[("97.0", "1")]),    // 断裂
        ];
        let applied = b.apply_buffered_updates("spot");

        assert!(b.synchronized);
        assert_eq!(applied.len(), 2);
        assert_eq!(b.last_update_id, 1004);
        assert_eq!(b.bids.get(&OrderedFloat(100.0)).unwrap(), "5");
        assert_eq!(b.bids.get(&OrderedFloat(99.0)).unwrap(), "7");
        assert!(!b.bids.contains_key(&OrderedFloat(98.0)));
        assert!(!b.bids.contains_key(&OrderedFloat(97.0)));
    }

    /// 完全对不上时要求重新初始化，而不是带着缺口继续
    #[test]
    fn unmatchable_buffer_triggers_reinitialize() {
        let mut b = book_with_snapshot();
        // 全部远超快照 id，无法衔接
        b.buffered_depth_updates = vec![diff_msg(5000, 5001, 4999, &[("100.0", "5")])];
        let applied = b.apply_buffered_updates("swap");

        assert!(applied.is_empty());
        assert!(!b.synchronized);
        assert!(!b.initialized, "无法对齐时必须重新初始化订单簿");
    }

    /// futures 首条对不上时保留缓冲等下一轮（Python 是 return）
    #[test]
    fn futures_keeps_buffer_when_not_matched() {
        let mut b = book_with_snapshot();
        b.buffered_depth_updates = vec![diff_msg(5000, 5001, 4999, &[("100.0", "5")])];
        let applied = b.apply_buffered_updates("futures");

        assert!(applied.is_empty());
        assert!(!b.synchronized);
        // 仍保留，等下一条到来后再试
        assert_eq!(b.buffered_depth_updates.len(), 1);
        assert!(b.initialized, "futures 不应因单次未命中就重置");
    }

    /// 回放产生的 diff 要带上 E 作为 seq（对齐 BINANCE_OB_DIFF_SEQ）
    #[test]
    fn replayed_diff_carries_event_time_as_seq() {
        let mut b = book_with_snapshot();
        b.buffered_depth_updates = vec![diff_msg(995, 1005, 990, &[("100.0", "5")])];
        let applied = b.apply_buffered_updates("swap");
        assert_eq!(applied.len(), 1);
        assert_eq!(applied[0].seq, json!(1700000000000i64));
        assert_eq!(applied[0].exch_timestamp, json!(1700000000000i64));
        assert_eq!(applied[0].bids_diff, levels(&[("100.0", "5")]));
    }

    /// qty=0 表示删档
    #[test]
    fn zero_quantity_removes_level() {
        let mut b = book_with_snapshot();
        assert_eq!(b.bids.len(), 2);
        b.update(Some(&levels(&[("99.0", "0")])), None);
        assert_eq!(b.bids.len(), 1);
        assert!(!b.bids.contains_key(&OrderedFloat(99.0)));
    }

    /// bids 降序、asks 升序
    #[test]
    fn depth_ordering_is_correct() {
        let mut b = BinanceOrderBook::new("BTCUSDT");
        b.partial(
            &levels(&[("99.0", "1"), ("101.0", "2"), ("100.0", "3")]),
            &levels(&[("103.0", "1"), ("102.0", "2")]),
        );
        let (bids, asks) = b.get_depth(None);
        let bids = bids.as_array().unwrap();
        let asks = asks.as_array().unwrap();
        // bids 从高到低
        assert_eq!(bids[0][0], "101");
        assert_eq!(bids[1][0], "100");
        assert_eq!(bids[2][0], "99");
        // asks 从低到高
        assert_eq!(asks[0][0], "102");
        assert_eq!(asks[1][0], "103");
    }

    #[test]
    fn get_depth_respects_level_limit() {
        let mut b = BinanceOrderBook::new("BTCUSDT");
        b.partial(
            &levels(&[("99.0", "1"), ("100.0", "2"), ("101.0", "3")]),
            &levels(&[("102.0", "1"), ("103.0", "2")]),
        );
        let (bids, asks) = b.get_depth(Some(2));
        assert_eq!(bids.as_array().unwrap().len(), 2);
        assert_eq!(asks.as_array().unwrap().len(), 2);
    }

    /// 截断后的结果必须是全量结果的前缀（顺序、格式都一致）
    #[test]
    fn limited_depth_is_prefix_of_full_depth() {
        let mut b = BinanceOrderBook::new("BTCUSDT");
        let bids: Vec<(String, String)> = (0..50).map(|i| (format!("{}.50", 1000 - i), format!("0.{:03}", i + 1))).collect();
        let asks: Vec<(String, String)> = (0..30).map(|i| (format!("{}.25", 1001 + i), format!("1.{:03}", i + 1))).collect();
        let as_levels = |v: &[(String, String)]| -> Vec<Vec<String>> {
            v.iter().map(|(p, q)| vec![p.clone(), q.clone()]).collect()
        };
        b.partial(&as_levels(&bids), &as_levels(&asks));

        let (full_bids, full_asks) = b.get_depth(None);
        let (full_bids, full_asks) = (full_bids.as_array().unwrap(), full_asks.as_array().unwrap());
        assert_eq!(full_bids.len(), 50);
        assert_eq!(full_asks.len(), 30);

        for n in [0usize, 1, 5, 30, 40, 50, 1000] {
            let (bids, asks) = b.get_depth(Some(n));
            assert_eq!(bids.as_array().unwrap()[..], full_bids[..n.min(50)], "bids n={}", n);
            assert_eq!(asks.as_array().unwrap()[..], full_asks[..n.min(30)], "asks n={}", n);
        }
    }

    /// 攒够 10 条才拉快照，且只拉一次
    #[test]
    fn snapshot_fetch_triggers_once_after_ten_updates() {
        let mut b = BinanceOrderBook::new("BTCUSDT");
        for _ in 0..10 {
            b.buffered_depth_updates.push(diff_msg(1, 2, 0, &[]));
            assert!(!b.should_fetch_snapshot());
        }
        b.buffered_depth_updates.push(diff_msg(1, 2, 0, &[]));
        assert!(b.should_fetch_snapshot(), "超过 10 条应触发拉快照");
        // 不应重复触发
        assert!(!b.should_fetch_snapshot());
    }

    #[test]
    fn empty_buffer_replay_is_noop() {
        let mut b = book_with_snapshot();
        let applied = b.apply_buffered_updates("swap");
        assert!(applied.is_empty());
        assert!(!b.synchronized);
        assert!(b.initialized);
    }
}
