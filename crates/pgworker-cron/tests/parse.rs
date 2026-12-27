//! Tests for the crontab grammar through the public parsing API, mostly its error paths: the
//! messages are the primary way users debug a bad crontab file.

use chrono::Duration;
use pgworker_cron::{
    CronItem, CronItemOptions, parse_cron_item, parse_cron_pattern, parse_crontab,
    parse_crontab_line, parse_time_phrase,
};
use serde_json::json;

/// Asserts `line` is rejected with a message containing `expected`.
fn assert_rejected(line: &str, expected: &str) {
    match parse_crontab_line(line, 7) {
        Ok(item) => panic!("{line:?} should be rejected, got {item:?}"),
        Err(e) => {
            let message = e.to_string();
            assert!(
                message.contains(expected),
                "{line:?}: expected {expected:?} in {message:?}"
            );
        }
    }
}

#[test]
fn time_phrase_units() {
    for (phrase, expected) in [
        ("30s", Duration::seconds(30)),
        ("5m", Duration::minutes(5)),
        ("2h", Duration::hours(2)),
        ("1d", Duration::days(1)),
        ("1w", Duration::weeks(1)),
        ("0s", Duration::zero()),
    ] {
        assert_eq!(parse_time_phrase(phrase).unwrap(), expected, "{phrase}");
    }
}

#[test]
fn time_phrase_errors() {
    for phrase in ["", "5", "h", "1h5", "1h m", "-1h", "99999999999999999999s"] {
        assert!(parse_time_phrase(phrase).is_err(), "{phrase:?}");
    }
}

#[test]
fn time_phrase_overflow_is_rejected() {
    for phrase in ["9999999999999999w", "9223372036854775s9223372036854775s"] {
        assert!(parse_time_phrase(phrase).is_err(), "{phrase}");
    }
}

#[test]
fn time_field_errors() {
    for (line, expected) in [
        ("60 * * * * t", "too large value '60' in minutes range"),
        ("* 24 * * * t", "too large value '24' in hours range"),
        ("* * 0 * * t", "too small value '0' in dates range"),
        ("* * * 13 * t", "too large value '13' in months range"),
        ("* * * * 8 t", "too large value '8' in days of week range"),
        ("99999999999 * * * * t", "too large value '99999999999'"),
        ("1-99999999999 * * * * t", "too large value '99999999999'"),
        ("99999999999-1 * * * * t", "too large value '99999999999'"),
        ("5-5 * * * * t", "destination is not larger than source"),
        ("*/0 * * * * t", "expected to be greater than zero"),
        ("*/99999999999 * * * * t", "unsupported syntax"),
        ("1,,2 * * * * t", "unsupported syntax ''"),
        ("1-2-3 * * * * t", "unsupported syntax '1-2-3'"),
        ("1/5 * * * * t", "unsupported syntax '1/5'"),
    ] {
        assert_rejected(line, expected);
    }
}

#[test]
fn malformed_lines_report_the_line_number() {
    for line in ["* * *", "* * * * *", "a * * * * t"] {
        assert_rejected(line, "could not process line '7' of crontab");
    }
}

#[test]
fn malformed_commands_are_rejected() {
    for line in [
        "* * * * * 1task",
        "* * * * * task!",
        "* * * * * task trailing",
        "* * * * * task ?id=a trailing",
        "* * * * * task {\"unclosed\": 1",
    ] {
        assert_rejected(line, "invalid command specification in line 7");
    }
    assert_rejected(
        "* * * * * task {nope nope}",
        "failed to parse JSON5 payload",
    );
}

#[test]
fn invalid_option_values_name_the_option() {
    for (option, value) in [
        ("id", "1abc"),
        ("id", ""),
        ("id", "a!"),
        ("fill", "soon"),
        ("max", ""),
        ("max", "-1"),
        ("max", "99999"),
        ("queue", ""),
        ("queue", "a!"),
        ("jobKeyMode", "unsafe_dedupe"),
        ("priority", "-"),
        ("priority", "high"),
        ("priority", "99999"),
    ] {
        assert_rejected(
            &format!("* * * * * t ?{option}={value}"),
            &format!("invalid value for '{option}', value '{value}'"),
        );
    }
}

#[test]
fn option_values_are_url_decoded() {
    let key = |raw: &str| {
        parse_crontab_line(&format!("* * * * * t ?jobKey={raw}"), 1)
            .unwrap()
            .options
            .job_key
            .unwrap()
    };
    assert_eq!(key("a+b%20c%26d"), "a b c&d");
    assert_eq!(key("caf%C3%A9"), "café");
    // Not valid escapes: kept as they are.
    assert_eq!(key("100%"), "100%");
    assert_eq!(key("%zz"), "%zz");
}

#[test]
fn stray_separators_and_negative_priorities_are_accepted() {
    let item = parse_crontab_line("* * * * * t ?&priority=-3&&jobKeyMode=replace&", 1).unwrap();
    assert_eq!(item.options.priority, Some(-3));
    assert_eq!(item.options.job_key, None);
}

#[test]
fn json5_payloads_and_crlf_files_are_accepted() {
    let items = parse_crontab("0 0 * * * t ?id=a {to: 'x', n: [1,],}\r\n\r\n# end\r\n").unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].identifier, "a");
    assert_eq!(items[0].payload, Some(json!({"to": "x", "n": [1]})));
}

#[test]
fn duplicate_identifiers_are_listed_once_each() {
    let err = parse_crontab("* * * * * b\n* * * * * a\n* * * * * b\n* * * * * a\n* * * * * a\n")
        .unwrap_err()
        .to_string();
    assert!(err.contains("found: 'a', 'b' - please"), "{err}");
}

#[test]
fn cron_items_default_their_identifier_and_report_their_source() {
    let mut item = CronItem {
        match_pattern: "0 9 * * 1-5".to_string(),
        task: "digest".to_string(),
        identifier: None,
        options: CronItemOptions::default(),
        payload: Some(json!({"a": 1})),
    };
    let parsed = parse_cron_item(&item, "my source").unwrap();
    assert_eq!(parsed.identifier, "digest");
    assert_eq!(parsed.cron_match.dows, [1, 2, 3, 4, 5]);
    assert_eq!(parsed.payload, Some(json!({"a": 1})));

    item.match_pattern = "0 9 * *".to_string();
    let err = parse_cron_item(&item, "my source").unwrap_err().to_string();
    assert!(
        err.contains("invalid cron pattern '0 9 * *' in my source"),
        "{err}"
    );
}

#[test]
fn only_day_of_week_restricted_ignores_the_date() {
    use pgworker_cron::TimestampDigest;

    let mondays = parse_cron_pattern("0 0 * * 1", "test").unwrap();
    let at = |date: &str| {
        TimestampDigest::from_utc(
            format!("{date}T00:00:00Z")
                .parse()
                .expect("valid timestamp"),
        )
    };
    assert!(mondays.matches(&at("2024-01-01"))); // a Monday
    assert!(!mondays.matches(&at("2024-01-07"))); // a Sunday
}
