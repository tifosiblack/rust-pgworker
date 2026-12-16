//! Exponential back-off between job retries.
//!
//! Reproduces graphile-worker's documented formula exactly: `exp(least(10, attempt))` seconds (see
//! upstream `docs/exponential-backoff.md` and `PLAN.md` §6). A table-driven test will assert this
//! matches the documented delay table for attempts 1-24 once milestone M2 lands.

/// Returns the delay, in whole seconds, before retrying after the given attempt number (1-based).
pub fn backoff_seconds(attempt: u32) -> f64 {
    let capped = attempt.min(10) as f64;
    capped.exp()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_documented_first_attempt() {
        // exp(1) ~= 2.718282s, per upstream's documented table.
        assert!((backoff_seconds(1) - std::f64::consts::E).abs() < 1e-9);
    }

    #[test]
    fn caps_at_ten() {
        assert_eq!(backoff_seconds(10), backoff_seconds(24));
    }
}
