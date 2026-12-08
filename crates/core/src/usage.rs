//! In-memory usage ledger (persistent storage is on the roadmap).

use std::collections::BTreeMap;
use std::sync::Mutex;

use serde::{Deserialize, Serialize};

use crate::types::Usage;

/// Aggregated usage for one `provider/model` key.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct UsageTotals {
    pub requests: u64,
    pub failures: u64,
    pub attempts: u64,
    pub input_tokens: u64,
    pub output_tokens: u64,
    /// Sum of estimated costs for priced routes (USD).
    pub estimated_cost_usd: f64,
}

/// Thread-safe usage counters keyed by `provider/model`.
#[derive(Debug, Default)]
pub struct UsageLedger {
    inner: Mutex<BTreeMap<String, UsageTotals>>,
}

impl UsageLedger {
    pub fn record(&self, key: &str, usage: Option<&Usage>, attempts: u32, failed: bool) {
        let mut map = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let t = map.entry(key.to_string()).or_default();
        t.requests += 1;
        t.attempts += attempts as u64;
        if failed {
            t.failures += 1;
        }
        if let Some(u) = usage {
            t.input_tokens += u.input_tokens;
            t.output_tokens += u.output_tokens;
            t.estimated_cost_usd += u.cost_usd.unwrap_or(0.0);
        }
    }

    pub fn snapshot(&self) -> BTreeMap<String, UsageTotals> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }
}
