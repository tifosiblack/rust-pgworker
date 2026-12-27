//! Parses the graphile-worker crontab grammar:
//!
//! ```text
//! * * * * * task_identifier ?opt1=value1&opt2=value2 {"payload": "value"}
//! ```
//!
//! Reproduces upstream `crontab.ts`/`cronConstants.ts` by hand (no regex crate — the grammar is
//! small enough that a couple of tokenizing passes are clearer and avoid pulling in a dependency
//! purely for this), including its exact error messages where practical, since those are the
//! primary way users debug a bad crontab file.

use std::collections::HashMap;

use chrono::Duration;
use pgworker_types::{JobKeyMode, WorkerError};
use serde_json::{Map, Value};

use crate::matcher::{CronMatch, parse_cron_match};

/// The options accepted after `?` on a crontab line (or via [`CronItem`]'s `options` field),
/// mirroring upstream's `ParsedCronItemOptions`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct CronItemOptions {
    /// How far back to look for missed runs when the worker starts (`?fill=`), e.g. after
    /// downtime. Zero means no backfilling.
    pub backfill_period: Duration,
    pub max_attempts: Option<i16>,
    pub queue_name: Option<String>,
    pub job_key: Option<String>,
    /// Only `Replace`/`PreserveRunAt` are valid here (not `UnsafeDedupe`) — matching upstream's
    /// `CRONTAB_OPTIONS_JOB_KEY_MODE` regex, which accepts the same two values.
    pub job_key_mode: Option<JobKeyMode>,
    pub priority: Option<i16>,
}

/// One cron item, fully parsed/validated and ready to be matched against timestamps.
#[derive(Debug, Clone, PartialEq)]
pub struct ParsedCronItem {
    /// Unique identifier used to track backfill state in `_private_known_crontabs`; defaults to
    /// `task` if `?id=` wasn't given.
    pub identifier: String,
    pub task: String,
    pub cron_match: CronMatch,
    pub options: CronItemOptions,
    /// Extra fields merged into every scheduled job's payload (a `_cron` key is added
    /// automatically on top of this at schedule time). `None` if the crontab line had no
    /// `{...}` payload.
    pub payload: Option<Value>,
}

/// One second in milliseconds, etc. — matches upstream `cronConstants.ts` exactly so the parsed
/// durations agree bit-for-bit.
mod period_ms {
    pub const SECOND: i64 = 1000;
    pub const MINUTE: i64 = 60 * SECOND;
    pub const HOUR: i64 = 60 * MINUTE;
    pub const DAY: i64 = 24 * HOUR;
    pub const WEEK: i64 = 7 * DAY;
}

/// Parses a time phrase like `4w3d2h1m` (4 weeks, 3 days, 2 hours, 1 minute) into a [`Duration`].
/// Supported units: `s`econd, `m`inute, `h`our, `d`ay, `w`eek.
pub fn parse_time_phrase(phrase: &str) -> Result<Duration, WorkerError> {
    if phrase.is_empty() {
        return Err(WorkerError::InvalidCrontab(format!(
            "invalid time phrase '{phrase}'"
        )));
    }
    let mut remaining = phrase;
    let mut total_ms: i64 = 0;
    while !remaining.is_empty() {
        let digit_end = remaining
            .find(|c: char| !c.is_ascii_digit())
            .unwrap_or(remaining.len());
        if digit_end == 0 {
            return Err(WorkerError::InvalidCrontab(format!(
                "invalid time phrase '{phrase}', did not understand '{remaining}'"
            )));
        }
        let quantity: i64 = remaining[..digit_end]
            .parse()
            .map_err(|_| WorkerError::InvalidCrontab(format!("invalid time phrase '{phrase}'")))?;
        let after_digits = &remaining[digit_end..];
        let mut chars = after_digits.chars();
        let period = chars.next().ok_or_else(|| {
            WorkerError::InvalidCrontab(format!(
                "invalid time phrase '{phrase}', did not understand '{remaining}'"
            ))
        })?;
        let unit_ms = match period {
            's' => period_ms::SECOND,
            'm' => period_ms::MINUTE,
            'h' => period_ms::HOUR,
            'd' => period_ms::DAY,
            'w' => period_ms::WEEK,
            _ => {
                return Err(WorkerError::InvalidCrontab(format!(
                    "invalid time phrase '{phrase}', did not understand '{remaining}'"
                )));
            }
        };
        total_ms = quantity
            .checked_mul(unit_ms)
            .and_then(|ms| total_ms.checked_add(ms))
            .ok_or_else(|| {
                WorkerError::InvalidCrontab(format!("invalid time phrase '{phrase}', too long"))
            })?;
        remaining = chars.as_str();
    }
    Ok(Duration::milliseconds(total_ms))
}

/// Decodes one `application/x-www-form-urlencoded` component: `+` becomes a space, `%XX` becomes
/// the corresponding byte, matching Node's `querystring.parse` (used by upstream for `?opts`).
fn decode_component(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 3 <= bytes.len() => {
                match std::str::from_utf8(&bytes[i + 1..i + 3])
                    .ok()
                    .and_then(|hex| u8::from_str_radix(hex, 16).ok())
                {
                    Some(byte) => {
                        out.push(byte);
                        i += 3;
                    }
                    None => {
                        out.push(bytes[i]);
                        i += 1;
                    }
                }
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

enum OptionValue {
    Single(String),
    /// The key appeared more than once; upstream treats this as an error ("did you specify it
    /// more than once?") rather than taking the first/last value.
    Duplicate,
}

fn parse_query_string(options: &str) -> HashMap<String, OptionValue> {
    let mut map: HashMap<String, OptionValue> = HashMap::new();
    for pair in options.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (key, value) = match pair.split_once('=') {
            Some((k, v)) => (decode_component(k), decode_component(v)),
            None => (decode_component(pair), String::new()),
        };
        map.entry(key)
            .and_modify(|existing| *existing = OptionValue::Duplicate)
            .or_insert(OptionValue::Single(value));
    }
    map
}

fn invalid_value(line_number: usize, key: &str, value: &str) -> WorkerError {
    WorkerError::InvalidCrontab(format!(
        "options on line {line_number} of crontab contains invalid value for '{key}', value '{value}' is not compatible with this option."
    ))
}

fn is_valid_id_option(s: &str) -> bool {
    let mut chars = s.chars();
    match chars.next() {
        Some(c) if c.is_ascii_alphabetic() || c == '_' => {}
        _ => return false,
    }
    chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
}

fn is_valid_queue_option(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b':'))
}

fn is_valid_signed_int(s: &str) -> bool {
    let digits = s.strip_prefix('-').unwrap_or(s);
    !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit())
}

/// Parses the `?id=...&fill=...&...` options string (the part after `?`, before any `{payload}`)
/// into [`CronItemOptions`] plus an optional `?id=` override.
fn parse_crontab_options(
    line_number: usize,
    options_string: Option<&str>,
) -> Result<(CronItemOptions, Option<String>), WorkerError> {
    let mut backfill_period = Duration::zero();
    let mut max_attempts = None;
    let mut identifier = None;
    let mut queue_name = None;
    let mut job_key = None;
    let mut job_key_mode = None;
    let mut priority = None;

    if let Some(options_string) = options_string {
        for (key, value) in parse_query_string(options_string) {
            let value = match value {
                OptionValue::Single(v) => v,
                OptionValue::Duplicate => {
                    return Err(WorkerError::InvalidCrontab(format!(
                        "options on line {line_number} of crontab contains invalid value for '{key}', did you specify it more than once?"
                    )));
                }
            };
            match key.as_str() {
                "id" => {
                    if !is_valid_id_option(&value) {
                        return Err(invalid_value(line_number, "id", &value));
                    }
                    identifier = Some(value);
                }
                "fill" => {
                    backfill_period = parse_time_phrase(&value)
                        .map_err(|_| invalid_value(line_number, "fill", &value))?;
                }
                "max" => {
                    if value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) {
                        return Err(invalid_value(line_number, "max", &value));
                    }
                    max_attempts = Some(
                        value
                            .parse::<i16>()
                            .map_err(|_| invalid_value(line_number, "max", &value))?,
                    );
                }
                "queue" => {
                    if !is_valid_queue_option(&value) {
                        return Err(invalid_value(line_number, "queue", &value));
                    }
                    queue_name = Some(value);
                }
                "jobKey" => {
                    job_key = Some(value);
                }
                "jobKeyMode" => {
                    job_key_mode = Some(match value.as_str() {
                        "replace" => JobKeyMode::Replace,
                        "preserve_run_at" => JobKeyMode::PreserveRunAt,
                        _ => return Err(invalid_value(line_number, "jobKeyMode", &value)),
                    });
                }
                "priority" => {
                    if !is_valid_signed_int(&value) {
                        return Err(invalid_value(line_number, "priority", &value));
                    }
                    priority = Some(
                        value
                            .parse::<i16>()
                            .map_err(|_| invalid_value(line_number, "priority", &value))?,
                    );
                }
                other => {
                    return Err(WorkerError::InvalidCrontab(format!(
                        "options on line {line_number} of crontab contains unsupported key '{other}'; supported keys are: 'id', 'fill', 'max', 'queue', 'jobKey', 'jobKeyMode', 'priority'."
                    )));
                }
            }
        }
    }

    if job_key_mode.is_none() && job_key.is_some() {
        job_key_mode = Some(JobKeyMode::Replace);
    }

    Ok((
        CronItemOptions {
            backfill_period,
            max_attempts,
            queue_name,
            job_key,
            job_key_mode,
            priority,
        },
        identifier,
    ))
}

fn parse_crontab_payload(
    line_number: usize,
    payload_string: Option<&str>,
) -> Result<Option<Value>, WorkerError> {
    let Some(payload_string) = payload_string else {
        return Ok(None);
    };
    json5::from_str(payload_string).map(Some).map_err(|e| {
        WorkerError::InvalidCrontab(format!(
            "failed to parse JSON5 payload on line {line_number} of crontab: {e}"
        ))
    })
}

fn invalid_command(line_number: usize) -> WorkerError {
    WorkerError::InvalidCrontab(format!(
        "invalid command specification in line {line_number} of crontab."
    ))
}

/// Splits a command (everything after the 5 time fields) into `task`, `?opts`, `{payload}`, then
/// parses each part.
fn parse_crontab_command(
    command: &str,
    line_number: usize,
) -> Result<(String, CronItemOptions, Option<Value>, String), WorkerError> {
    let mut chars = command.char_indices();
    match chars.next() {
        Some((_, c)) if c.is_ascii_alphabetic() || c == '_' => {}
        _ => return Err(invalid_command(line_number)),
    }
    let mut end = command.len();
    for (i, c) in chars {
        if c.is_ascii_alphanumeric() || matches!(c, '_' | ':' | '/' | '-') {
            continue;
        }
        end = i;
        break;
    }
    let task = &command[..end];
    let mut rest = &command[end..];

    if !rest.is_empty() {
        if !rest.starts_with(char::is_whitespace) {
            return Err(invalid_command(line_number));
        }
        rest = rest.trim_start();
    }

    let mut options_part: Option<&str> = None;
    if let Some(after_q) = rest.strip_prefix('?') {
        let opt_end = after_q.find(char::is_whitespace).unwrap_or(after_q.len());
        options_part = Some(&after_q[..opt_end]);
        rest = &after_q[opt_end..];
        if !rest.is_empty() {
            if !rest.starts_with(char::is_whitespace) {
                return Err(invalid_command(line_number));
            }
            rest = rest.trim_start();
        }
    }

    let payload_part = if rest.is_empty() {
        None
    } else if rest.starts_with('{') && rest.ends_with('}') {
        Some(rest)
    } else {
        return Err(invalid_command(line_number));
    };

    let (options, identifier) = parse_crontab_options(line_number, options_part)?;
    let payload = parse_crontab_payload(line_number, payload_part)?;
    let identifier = identifier.unwrap_or_else(|| task.to_string());
    Ok((task.to_string(), options, payload, identifier))
}

/// Parses one non-comment, non-empty line of a crontab file, e.g. `"*/15 * * * * my_task"`.
pub fn parse_crontab_line(line: &str, line_number: usize) -> Result<ParsedCronItem, WorkerError> {
    let mut rest = line;
    let mut fields: [&str; 5] = [""; 5];
    for field in &mut fields {
        let trimmed = rest.trim_start();
        if trimmed.is_empty() {
            return Err(WorkerError::InvalidCrontab(format!(
                "could not process line '{line_number}' of crontab: '{line}'"
            )));
        }
        let end = trimmed.find(char::is_whitespace).unwrap_or(trimmed.len());
        let token = &trimmed[..end];
        if token.is_empty()
            || !token
                .bytes()
                .all(|b| b.is_ascii_digit() || matches!(b, b'*' | b'/' | b',' | b'-'))
        {
            return Err(WorkerError::InvalidCrontab(format!(
                "could not process line '{line_number}' of crontab: '{line}'"
            )));
        }
        *field = token;
        rest = &trimmed[end..];
    }
    let command = rest.trim_start();
    if command.is_empty() {
        return Err(WorkerError::InvalidCrontab(format!(
            "could not process line '{line_number}' of crontab: '{line}'"
        )));
    }

    let location = format!("line {line_number} of crontab");
    let cron_match = parse_cron_match(fields, &location)?;
    let (task, options, payload, identifier) = parse_crontab_command(command, line_number)?;

    Ok(ParsedCronItem {
        identifier,
        task,
        cron_match,
        options,
        payload,
    })
}

/// Parses a full crontab file: blank lines and lines starting with `#` are skipped; every other
/// line is parsed with [`parse_crontab_line`]. Errors if any two items end up with the same
/// `identifier` (whether explicit via `?id=` or defaulted from the task name).
pub fn parse_crontab(crontab: &str) -> Result<Vec<ParsedCronItem>, WorkerError> {
    let mut items = Vec::new();
    for (idx, line) in crontab.split(['\n']).enumerate() {
        let line = line.strip_suffix('\r').unwrap_or(line).trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        items.push(parse_crontab_line(line, idx + 1)?);
    }

    let mut identifiers: Vec<&str> = items.iter().map(|i| i.identifier.as_str()).collect();
    identifiers.sort_unstable();
    let duplicates: Vec<&str> = identifiers
        .windows(2)
        .filter_map(|w| (w[0] == w[1]).then_some(w[0]))
        .collect();
    if !duplicates.is_empty() {
        let mut unique_duplicates = duplicates.clone();
        unique_duplicates.sort_unstable();
        unique_duplicates.dedup();
        return Err(WorkerError::InvalidCrontab(format!(
            "invalid crontab; duplicate identifiers found: '{}' - please use '?id=...' to specify unique identifiers for your cron items",
            unique_duplicates.join("', '")
        )));
    }

    Ok(items)
}

/// A programmatically-defined cron item (the equivalent of upstream's `CronItem`, for callers who
/// don't want to maintain a crontab text file). `match_pattern` is the same 5-field time
/// expression as a crontab line's first 5 columns, e.g. `"*/15 * * * *"`.
#[derive(Debug, Clone)]
pub struct CronItem {
    pub match_pattern: String,
    pub task: String,
    pub identifier: Option<String>,
    pub options: CronItemOptions,
    pub payload: Option<Value>,
}

/// Parses a single programmatically-defined [`CronItem`] into a [`ParsedCronItem`].
pub fn parse_cron_item(item: &CronItem, source: &str) -> Result<ParsedCronItem, WorkerError> {
    let cron_match = crate::matcher::parse_cron_pattern(&item.match_pattern, source)?;
    let identifier = item.identifier.clone().unwrap_or_else(|| item.task.clone());
    Ok(ParsedCronItem {
        identifier,
        task: item.task.clone(),
        cron_match,
        options: item.options.clone(),
        payload: item.payload.clone(),
    })
}

/// Parses a list of programmatically-defined [`CronItem`]s, matching upstream's
/// `parseCronItems`. Unlike [`parse_crontab`], duplicate identifiers are not checked here (nor
/// are they by upstream): [`crate::CronRunner::new`] validates that regardless of source.
pub fn parse_cron_items(items: &[CronItem]) -> Result<Vec<ParsedCronItem>, WorkerError> {
    items
        .iter()
        .enumerate()
        .map(|(idx, item)| parse_cron_item(item, &format!("item {idx} of parse_cron_items call")))
        .collect()
}

/// Builds the payload for a scheduled job: the item's own payload (if an object) with a `_cron`
/// key merged in, matching upstream `makeJobForItem`.
pub(crate) fn merge_cron_payload(payload: &Option<Value>, ts: &str, backfilled: bool) -> Value {
    let mut map = match payload {
        Some(Value::Object(map)) => map.clone(),
        _ => Map::new(),
    };
    map.insert(
        "_cron".to_string(),
        serde_json::json!({ "ts": ts, "backfilled": backfilled }),
    );
    Value::Object(map)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_time_phrase() {
        // 4 weeks, 3 days, 2 hours, 1 minute = 44761 minutes, matching upstream's documented example.
        let d = parse_time_phrase("4w3d2h1m").unwrap();
        assert_eq!(d.num_minutes(), 44761);
    }

    #[test]
    fn rejects_malformed_time_phrase() {
        assert!(parse_time_phrase("4x").is_err());
        assert!(parse_time_phrase("").is_err());
    }

    #[test]
    fn parses_minimal_line() {
        let item = parse_crontab_line("*/15 * * * * my_task", 1).unwrap();
        assert_eq!(item.task, "my_task");
        assert_eq!(item.identifier, "my_task");
        assert_eq!(item.cron_match.minutes, vec![0, 15, 30, 45]);
        assert_eq!(item.options.backfill_period, Duration::zero());
        assert_eq!(item.payload, None);
    }

    #[test]
    fn parses_all_options_and_payload() {
        let item = parse_crontab_line(
            "0 0 * * * send_report ?id=report&fill=1d&max=3&queue=reports&jobKey=weekly&jobKeyMode=preserve_run_at&priority=5 {\"format\":\"pdf\"}",
            2,
        )
        .unwrap();
        assert_eq!(item.task, "send_report");
        assert_eq!(item.identifier, "report");
        assert_eq!(item.options.max_attempts, Some(3));
        assert_eq!(item.options.queue_name, Some("reports".to_string()));
        assert_eq!(item.options.job_key, Some("weekly".to_string()));
        assert_eq!(item.options.job_key_mode, Some(JobKeyMode::PreserveRunAt));
        assert_eq!(item.options.priority, Some(5));
        assert_eq!(item.options.backfill_period, Duration::days(1));
        assert_eq!(item.payload, Some(serde_json::json!({"format": "pdf"})));
    }

    #[test]
    fn job_key_without_mode_defaults_to_replace() {
        let item = parse_crontab_line("* * * * * t ?jobKey=foo", 1).unwrap();
        assert_eq!(item.options.job_key_mode, Some(JobKeyMode::Replace));
    }

    #[test]
    fn rejects_unsupported_option_key() {
        let err = parse_crontab_line("* * * * * t ?bogus=1", 1).unwrap_err();
        assert!(matches!(err, WorkerError::InvalidCrontab(_)));
    }

    #[test]
    fn rejects_duplicate_option_key() {
        let err = parse_crontab_line("* * * * * t ?id=a&id=b", 1).unwrap_err();
        assert!(matches!(err, WorkerError::InvalidCrontab(_)));
    }

    #[test]
    fn parses_crontab_skipping_comments_and_blanks() {
        let items =
            parse_crontab("# a comment\n\n*/5 * * * * one\n0 0 * * * two ?id=two_id\n").unwrap();
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].task, "one");
        assert_eq!(items[1].identifier, "two_id");
    }

    #[test]
    fn rejects_duplicate_identifiers() {
        let err = parse_crontab("* * * * * one\n* * * * * one\n").unwrap_err();
        assert!(matches!(err, WorkerError::InvalidCrontab(_)));
    }

    #[test]
    fn merges_cron_metadata_into_payload() {
        let payload = Some(serde_json::json!({"a": 1}));
        let merged = merge_cron_payload(&payload, "2024-01-01T00:00:00.000Z", true);
        assert_eq!(
            merged,
            serde_json::json!({"a": 1, "_cron": {"ts": "2024-01-01T00:00:00.000Z", "backfilled": true}})
        );
    }
}
