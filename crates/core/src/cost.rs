//! Cost estimation from a configurable price table.
//!
//! `cost = input_tokens / 1e6 * input_price + output_tokens / 1e6 * output_price`

use serde::{Deserialize, Serialize};

/// Price per one million tokens, in USD.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Price {
    pub input_per_million: f64,
    pub output_per_million: f64,
}

impl Price {
    pub fn cost(&self, input_tokens: u64, output_tokens: u64) -> f64 {
        input_tokens as f64 / 1_000_000.0 * self.input_per_million
            + output_tokens as f64 / 1_000_000.0 * self.output_per_million
    }
}

/// Rough, provider-independent input token estimate used only for pre-call
/// budget checks: about four characters per token, plus a small per-message
/// overhead. Actual usage reported by the provider is what gets recorded.
pub fn estimate_input_tokens(text_chars: usize, messages: usize) -> u64 {
    (text_chars as u64).div_ceil(4) + 4 * messages as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formula_matches_blueprint() {
        let p = Price {
            input_per_million: 3.0,
            output_per_million: 15.0,
        };
        let c = p.cost(2_000_000, 500_000);
        assert!((c - (6.0 + 7.5)).abs() < 1e-9);
        assert_eq!(p.cost(0, 0), 0.0);
    }

    #[test]
    fn estimate_rounds_up() {
        assert_eq!(estimate_input_tokens(0, 0), 0);
        assert_eq!(estimate_input_tokens(1, 1), 5);
        assert_eq!(estimate_input_tokens(8, 2), 10);
    }
}
