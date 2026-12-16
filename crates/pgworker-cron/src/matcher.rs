//! Cron-pattern matching: resolving the 5 crontab time fields into concrete number lists and
//! checking whether a given minute matches, reproducing upstream `cronMatcher.ts` exactly
//! (including its date/day-of-week "exclusionary" OR semantics; see [`CronMatch::matches`]).

use chrono::{DateTime, Datelike, Timelike, Utc};
use pgworker_types::WorkerError;

/// A fully resolved crontab time pattern: sorted, deduplicated lists of the values each field
/// accepts. Unlike a syntactic representation (`*`, `*/5`, ...), this is what upstream actually
/// stores and matches against, which matters because the "exclusionary" behaviour below is
/// defined in terms of *how many values are in the list*, not how it was written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CronMatch {
    /// 0-59
    pub minutes: Vec<u32>,
    /// 0-23
    pub hours: Vec<u32>,
    /// 1-31
    pub dates: Vec<u32>,
    /// 1-12
    pub months: Vec<u32>,
    /// 0-6, 0 = Sunday
    pub dows: Vec<u32>,
}

/// The minute/hour/date/month/day-of-week a timestamp decomposes into for matching purposes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimestampDigest {
    pub minute: u32,
    pub hour: u32,
    pub date: u32,
    pub month: u32,
    /// 0 = Sunday, matching `Date.prototype.getUTCDay()`.
    pub dow: u32,
}

impl TimestampDigest {
    pub fn from_utc(ts: DateTime<Utc>) -> Self {
        Self {
            minute: ts.minute(),
            hour: ts.hour(),
            date: ts.day(),
            month: ts.month(),
            dow: ts.weekday().num_days_from_sunday(),
        }
    }
}

impl CronMatch {
    /// Returns true if this pattern fires for `digest`.
    ///
    /// Minute/hour/month must all match plainly. Date-of-month and day-of-week have a special
    /// combined rule straight from cron(5): if *both* fields are restricted (not "every value"),
    /// a match on *either* one is sufficient; if only one is restricted, only that one needs to
    /// match; if neither is restricted, this stage always passes.
    pub fn matches(&self, digest: &TimestampDigest) -> bool {
        if !(self.minutes.contains(&digest.minute)
            && self.hours.contains(&digest.hour)
            && self.months.contains(&digest.month))
        {
            return false;
        }
        let date_is_exclusionary = self.dates.len() != 31;
        let dow_is_exclusionary = self.dows.len() != 7;
        match (date_is_exclusionary, dow_is_exclusionary) {
            (true, true) => self.dates.contains(&digest.date) || self.dows.contains(&digest.dow),
            (true, false) => self.dates.contains(&digest.date),
            (false, true) => self.dows.contains(&digest.dow),
            (false, false) => true,
        }
    }
}

/// Parses one comma-separated crontab field (e.g. `"1,5-10,*/15"`) into a sorted, deduplicated
/// list of the values it selects, in `[min, max]`. `wrap`, when set, treats the value `max + 1`
/// as equivalent to `min` (used for the day-of-week field, where cron traditionally also accepts
/// `7` for Sunday in addition to `0`).
pub(crate) fn parse_crontab_range(
    label: &str,
    range: &str,
    min: u32,
    max: u32,
    wrap: bool,
) -> Result<Vec<u32>, WorkerError> {
    let mut numbers = Vec::new();
    for part in range.split(',') {
        if !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit()) {
            let n: u32 = part.parse().map_err(|_| too_large(label, part, min, max))?;
            add_number(&mut numbers, n, min, max, wrap, label)?;
            continue;
        }
        if let Some((a, b)) = part.split_once('-')
            && !a.is_empty()
            && !b.is_empty()
            && a.bytes().all(|c| c.is_ascii_digit())
            && b.bytes().all(|c| c.is_ascii_digit())
        {
            let a_n: u32 = a.parse().map_err(|_| too_large(label, a, min, max))?;
            let b_n: u32 = b.parse().map_err(|_| too_large(label, b, min, max))?;
            if b_n <= a_n {
                return Err(WorkerError::InvalidCrontab(format!(
                    "invalid range '{part}' in {label}: destination is not larger than source"
                )));
            }
            for n in a_n..=b_n {
                add_number(&mut numbers, n, min, max, wrap, label)?;
            }
            continue;
        }
        if part == "*" {
            numbers.extend(min..=max);
            continue;
        }
        if let Some(divisor_str) = part.strip_prefix("*/")
            && !divisor_str.is_empty()
            && divisor_str.bytes().all(|b| b.is_ascii_digit())
        {
            let divisor: u32 = divisor_str
                .parse()
                .map_err(|_| unsupported_syntax(label, part))?;
            if divisor >= 1 {
                let mut n = min;
                while n <= max {
                    numbers.push(n);
                    n += divisor;
                }
                continue;
            }
            return Err(WorkerError::InvalidCrontab(format!(
                "invalid wildcard expression '{part}' in {label}: divisor '{divisor_str}' expected to be greater than zero"
            )));
        }
        return Err(unsupported_syntax(label, part));
    }
    numbers.sort_unstable();
    numbers.dedup();
    Ok(numbers)
}

fn add_number(
    numbers: &mut Vec<u32>,
    number: u32,
    min: u32,
    max: u32,
    wrap: bool,
    label: &str,
) -> Result<(), WorkerError> {
    let wrapped = if wrap && number == max + 1 {
        min
    } else {
        number
    };
    if wrapped > max {
        return Err(too_large(label, &number.to_string(), min, max));
    }
    if wrapped < min {
        return Err(WorkerError::InvalidCrontab(format!(
            "too small value '{number}' in {label}: expected values in the range {min}-{max}."
        )));
    }
    numbers.push(wrapped);
    Ok(())
}

fn too_large(label: &str, value: &str, min: u32, max: u32) -> WorkerError {
    WorkerError::InvalidCrontab(format!(
        "too large value '{value}' in {label}: expected values in the range {min}-{max}."
    ))
}

fn unsupported_syntax(label: &str, part: &str) -> WorkerError {
    WorkerError::InvalidCrontab(format!(
        "unsupported syntax '{part}' in {label}: this doesn't appear to be a number, range or wildcard"
    ))
}

/// Parses the 5 whitespace-separated crontab time fields (minute, hour, date, month,
/// day-of-week), in that order, into a [`CronMatch`].
pub(crate) fn parse_cron_match(
    fields: [&str; 5],
    location: &str,
) -> Result<CronMatch, WorkerError> {
    let minutes = parse_crontab_range(
        &format!("minutes range in {location}"),
        fields[0],
        0,
        59,
        false,
    )?;
    let hours = parse_crontab_range(
        &format!("hours range in {location}"),
        fields[1],
        0,
        23,
        false,
    )?;
    let dates = parse_crontab_range(
        &format!("dates range in {location}"),
        fields[2],
        1,
        31,
        false,
    )?;
    let months = parse_crontab_range(
        &format!("months range in {location}"),
        fields[3],
        1,
        12,
        false,
    )?;
    let dows = parse_crontab_range(
        &format!("days of week range in {location}"),
        fields[4],
        0,
        6,
        true,
    )?;
    Ok(CronMatch {
        minutes,
        hours,
        dates,
        months,
        dows,
    })
}

/// Parses a standalone cron pattern string (5 whitespace-separated fields, no command), as used
/// by [`crate::CronItem::match_pattern`] for programmatically-defined cron items.
pub fn parse_cron_pattern(pattern: &str, source: &str) -> Result<CronMatch, WorkerError> {
    let fields: Vec<&str> = pattern.split_whitespace().collect();
    let fields: [&str; 5] = fields.try_into().map_err(|_| {
        WorkerError::InvalidCrontab(format!("invalid cron pattern '{pattern}' in {source}"))
    })?;
    parse_cron_match(fields, source)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn digest(minute: u32, hour: u32, date: u32, month: u32, dow: u32) -> TimestampDigest {
        TimestampDigest {
            minute,
            hour,
            date,
            month,
            dow,
        }
    }

    #[test]
    fn wildcard_matches_everything() {
        let m = parse_cron_pattern("* * * * *", "test").unwrap();
        assert!(m.matches(&digest(0, 0, 1, 1, 0)));
        assert!(m.matches(&digest(59, 23, 31, 12, 6)));
    }

    #[test]
    fn step_wildcard_expands_correctly() {
        let m = parse_cron_match(["*/15", "*", "*", "*", "*"], "test").unwrap();
        assert_eq!(m.minutes, vec![0, 15, 30, 45]);
    }

    #[test]
    fn range_and_list_combine() {
        let m = parse_cron_match(["0", "9-11,13", "*", "*", "*"], "test").unwrap();
        assert_eq!(m.hours, vec![9, 10, 11, 13]);
    }

    #[test]
    fn day_of_week_wraps_seven_to_zero() {
        let m = parse_cron_match(["0", "0", "*", "*", "7"], "test").unwrap();
        assert_eq!(m.dows, vec![0]);
    }

    #[test]
    fn both_date_and_dow_restricted_matches_either() {
        // 15th of the month OR Monday (dow=1).
        let m = parse_cron_match(["0", "0", "15", "*", "1"], "test").unwrap();
        assert!(m.matches(&digest(0, 0, 15, 6, 3))); // date matches, dow doesn't
        assert!(m.matches(&digest(0, 0, 2, 6, 1))); // dow matches, date doesn't
        assert!(!m.matches(&digest(0, 0, 2, 6, 3))); // neither matches
    }

    #[test]
    fn only_date_restricted_ignores_dow() {
        let m = parse_cron_match(["0", "0", "15", "*", "*"], "test").unwrap();
        assert!(m.matches(&digest(0, 0, 15, 6, 3)));
        assert!(!m.matches(&digest(0, 0, 16, 6, 3)));
    }

    #[test]
    fn rejects_backwards_range() {
        let err = parse_cron_match(["10-5", "*", "*", "*", "*"], "test").unwrap_err();
        assert!(matches!(err, WorkerError::InvalidCrontab(_)));
    }

    #[test]
    fn rejects_out_of_range_value() {
        let err = parse_cron_match(["60", "*", "*", "*", "*"], "test").unwrap_err();
        assert!(matches!(err, WorkerError::InvalidCrontab(_)));
    }
}
