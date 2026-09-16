use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};

use serde::Serialize;

#[derive(Default)]
pub struct ServiceMetrics {
    exchange_connected: AtomicBool,
    last_exchange_event_ms: AtomicI64,
}

impl ServiceMetrics {
    pub fn set_exchange_connected(&self, connected: bool) {
        self.exchange_connected.store(connected, Ordering::Relaxed);
    }

    pub fn mark_exchange_event(&self) {
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|value| value.as_millis() as i64)
            .unwrap_or(0);
        self.last_exchange_event_ms
            .store(now_ms, Ordering::Relaxed);
    }

    pub fn snapshot(&self, strategy_connections: usize) -> StatusSnapshot {
        let last = self.last_exchange_event_ms.load(Ordering::Relaxed);
        StatusSnapshot {
            role: "MDS",
            process_healthy: true,
            exchange_connected: self.exchange_connected.load(Ordering::Relaxed),
            strategy_connections,
            last_exchange_event_ms: (last > 0).then_some(last),
        }
    }
}

#[derive(Debug, Serialize)]
pub struct StatusSnapshot {
    pub role: &'static str,
    pub process_healthy: bool,
    pub exchange_connected: bool,
    pub strategy_connections: usize,
    pub last_exchange_event_ms: Option<i64>,
}
