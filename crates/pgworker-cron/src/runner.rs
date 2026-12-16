//! The main cron loop: an async task that backfills once on startup, then fires due cron items
//! minute-by-minute until told to shut down. Reproduces upstream `cron.ts`'s `runCron`/
//! `restartCronAfterDelay`, simplified where the difference is unobservable (see the module-level
//! comments on [`CronRunner::run`]).

use std::time::Duration as StdDuration;

use chrono::{Duration, Utc};
use pgworker_types::WorkerError;
use tokio::sync::watch;
use tokio_postgres::Client;
use tracing::{debug, error};

use crate::parse::ParsedCronItem;
use crate::schedule::{register_and_backfill, round_up_to_minute, tick};

/// Exponential backoff for retrying after a database error, matching upstream's `CRON_RETRY`
/// (`minDelay: 200ms, maxDelay: 60s, multiplier: 1.5`); upstream's `maxAttempts: Infinity` is
/// reproduced by simply never giving up as long as `shutdown` hasn't fired.
const RETRY_MIN_DELAY: StdDuration = StdDuration::from_millis(200);
const RETRY_MAX_DELAY: StdDuration = StdDuration::from_secs(60);
const RETRY_MULTIPLIER: f64 = 1.5;

/// Owns a parsed crontab (or programmatic cron item list) and knows how to run it to completion
/// against a single Postgres connection. Construct via [`CronRunner::new`], then call
/// [`CronRunner::run`] inside a task alongside the worker pool.
#[derive(Debug)]
pub struct CronRunner {
    schema: String,
    items: Vec<ParsedCronItem>,
}

impl CronRunner {
    /// Validates `items` and wraps them for running. Unlike upstream (which only rejects
    /// duplicate identifiers when parsing a crontab *file*, not a programmatic item list), this
    /// always rejects duplicates: feeding them to [`crate::schedule::register_and_backfill`]'s
    /// shared-batch SQL would otherwise surface a confusing Postgres error instead of a clear one
    /// here.
    pub fn new(schema: impl Into<String>, items: Vec<ParsedCronItem>) -> Result<Self, WorkerError> {
        let mut identifiers: Vec<&str> = items.iter().map(|i| i.identifier.as_str()).collect();
        identifiers.sort_unstable();
        if identifiers.windows(2).any(|w| w[0] == w[1]) {
            return Err(WorkerError::InvalidCrontab(
                "duplicate cron item identifiers found; use a unique `?id=`/`identifier` for each"
                    .to_string(),
            ));
        }
        Ok(Self {
            schema: schema.into(),
            items,
        })
    }

    pub fn items(&self) -> &[ParsedCronItem] {
        &self.items
    }

    /// Runs the backfill-then-tick loop until `shutdown` is set to `true`, reconnecting to the
    /// retry loop (with backoff) on any database error rather than propagating it — a transient
    /// database blip should not permanently stop cron scheduling, matching upstream's own
    /// `restartCronAfterDelay` behaviour.
    ///
    /// Unlike upstream, a single iteration never explicitly detects/logs "clock skew": skipped
    /// minutes are implicitly caught up because `next_ts` only advances by one minute per
    /// *scheduled* tick, and the `tokio::time::sleep` below resolves immediately (no wait) if
    /// `next_ts` is already in the past, which happens naturally after a slow tick or a resumed
    /// backoff.
    pub async fn run(&self, client: &Client, mut shutdown: watch::Receiver<bool>) {
        let mut delay = RETRY_MIN_DELAY;
        loop {
            if *shutdown.borrow() {
                return;
            }
            match self.run_once(client, &mut shutdown).await {
                Ok(()) => return, // shutdown requested cleanly mid-loop
                Err(e) => {
                    error!(error = %e, "cron loop failed, retrying after backoff");
                    tokio::select! {
                        _ = tokio::time::sleep(delay) => {}
                        _ = shutdown.changed() => {
                            if *shutdown.borrow() {
                                return;
                            }
                        }
                    }
                    delay = RETRY_MAX_DELAY.min(StdDuration::from_secs_f64(
                        delay.as_secs_f64() * RETRY_MULTIPLIER,
                    ));
                }
            }
        }
    }

    async fn run_once(
        &self,
        client: &Client,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Result<(), WorkerError> {
        let now = Utc::now();
        register_and_backfill(client, &self.schema, &self.items, now).await?;

        let mut next_ts = round_up_to_minute(now);
        loop {
            if *shutdown.borrow() {
                return Ok(());
            }
            let wait = (next_ts - Utc::now()).to_std().unwrap_or(StdDuration::ZERO);
            tokio::select! {
                _ = tokio::time::sleep(wait) => {}
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        return Ok(());
                    }
                    continue;
                }
            }
            debug!(ts = %next_ts, "cron tick");
            tick(client, &self.schema, &self.items, next_ts).await?;
            next_ts += Duration::minutes(1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parse::{CronItem, CronItemOptions, parse_cron_items, parse_crontab};

    #[test]
    fn rejects_duplicate_identifiers_even_from_programmatic_items_which_upstream_allows() {
        let raw = vec![
            CronItem {
                match_pattern: "* * * * *".to_string(),
                task: "one".to_string(),
                identifier: Some("dup".to_string()),
                options: CronItemOptions::default(),
                payload: None,
            },
            CronItem {
                match_pattern: "* * * * *".to_string(),
                task: "two".to_string(),
                identifier: Some("dup".to_string()),
                options: CronItemOptions::default(),
                payload: None,
            },
        ];
        let items = parse_cron_items(&raw).unwrap();
        let err = CronRunner::new("pgworker", items).unwrap_err();
        assert!(matches!(err, WorkerError::InvalidCrontab(_)));
    }

    #[test]
    fn new_accepts_unique_identifiers() {
        let items = parse_crontab("* * * * * one\n* * * * * two\n").unwrap();
        assert!(CronRunner::new("pgworker", items).is_ok());
    }
}
