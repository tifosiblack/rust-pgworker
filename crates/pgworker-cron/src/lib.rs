//! Crontab parsing, schedule matching, backfill, and the distributed-safe scheduling loop,
//! matching graphile-worker's crontab grammar:
//!
//! ```text
//! * * * * * task ?opts {payload}
//! ```
//!
//! See `PLAN.md` §7 for the full grammar (including `?id=`, `?fill=`, `?max=`, `?queue=`,
//! `?jobKey=`, `?jobKeyMode=`, `?priority=`) and upstream `docs/cron.md` for the reference
//! behaviour this must reproduce, including backfill via time phrases like `4w3d2h1m`.
//!
//! The crate is split into three modules by concern:
//! - [`matcher`]: resolving the 5 crontab time fields into number lists and matching a timestamp
//!   against them (including the date/day-of-week "exclusionary OR" rule).
//! - [`parse`]: the crontab text grammar (and the equivalent programmatic [`parse::CronItem`]
//!   API) on top of [`matcher`].
//! - [`schedule`]/[`runner`]: backfill-on-startup and the per-minute scheduling loop, built on
//!   the `_private_known_crontabs` table installed by `pgworker-migrate`.

mod matcher;
mod parse;
mod runner;
mod schedule;

pub use matcher::{CronMatch, TimestampDigest, parse_cron_pattern};
pub use parse::{
    CronItem, CronItemOptions, ParsedCronItem, parse_cron_item, parse_cron_items, parse_crontab,
    parse_crontab_line, parse_time_phrase,
};
pub use runner::CronRunner;
pub use schedule::{register_and_backfill, tick};
