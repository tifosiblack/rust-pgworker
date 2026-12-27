//! TOML config file parsing and the connection-string resolution precedence (`PLAN.md` §9):
//! CLI flag > config file > `DATABASE_URL` > assembled `PG*` env vars.

use serde::Deserialize;

/// Optional overrides read from the `--config`/`-C` TOML file. Every field mirrors a CLI flag;
/// an explicit CLI flag always wins over the same setting here (see [`resolve_connection_string`]
/// for the one case — the connection string — where upstream's precedence is non-obvious).
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileConfig {
    pub connection: Option<String>,
    pub schema: Option<String>,
    pub jobs: Option<u32>,
    pub max_pool_size: Option<u32>,
    pub poll_interval: Option<u64>,
    pub crontab: Option<String>,
    pub task_directory: Option<String>,
    pub runtime: Option<String>,
}

pub fn parse_config_file(contents: &str) -> Result<FileConfig, String> {
    toml::from_str(contents).map_err(|e| format!("invalid config file: {e}"))
}

/// Resolves the connection string using the precedence documented in `PLAN.md` §9.
///
/// `cli` must be `None` unless `-c`/`--connection` was *explicitly* passed on the command line —
/// deliberately not clap's `env = "DATABASE_URL"` sugar, which would populate it from the
/// environment before the config file is even read, making the config file unable to ever win
/// against `DATABASE_URL`. `env_lookup` is injected so this is unit-testable without mutating
/// real process environment variables.
pub fn resolve_connection_string(
    cli: Option<&str>,
    file: Option<&str>,
    env_lookup: &dyn Fn(&str) -> Option<String>,
) -> Option<String> {
    if let Some(value) = cli {
        return Some(value.to_string());
    }
    if let Some(value) = file {
        return Some(value.to_string());
    }
    if let Some(value) = env_lookup("DATABASE_URL") {
        return Some(value);
    }
    assemble_from_pg_env(env_lookup)
}

/// Assembles a `postgres://` connection string from the standard libpq `PG*` environment
/// variables, the same ones graphile-worker's CLI falls back to. Requires at least `PGDATABASE`
/// to be set; otherwise there's nothing sensible to assemble. These variables hold plain text, so
/// whatever is special in a URL gets percent-encoded.
fn assemble_from_pg_env(env_lookup: &dyn Fn(&str) -> Option<String>) -> Option<String> {
    let dbname = env_lookup("PGDATABASE")?;
    let host = env_lookup("PGHOST").unwrap_or_else(|| "localhost".to_string());
    let port = env_lookup("PGPORT").unwrap_or_else(|| "5432".to_string());
    let mut conn = String::from("postgres://");
    if let Some(user) = env_lookup("PGUSER") {
        conn.push_str(&percent_encode(&user));
        if let Some(password) = env_lookup("PGPASSWORD") {
            conn.push(':');
            conn.push_str(&percent_encode(&password));
        }
        conn.push('@');
    }
    conn.push_str(&format!("{host}:{port}/{}", percent_encode(&dbname)));
    Some(conn)
}

/// Percent-encodes everything but RFC 3986's unreserved characters.
fn percent_encode(text: &str) -> String {
    let mut encoded = String::with_capacity(text.len());
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            encoded.push(char::from(byte));
        } else {
            encoded.push_str(&format!("%{byte:02X}"));
        }
    }
    encoded
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn env(vars: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let map: HashMap<String, String> = vars
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        move |key: &str| map.get(key).cloned()
    }

    #[test]
    fn cli_flag_wins_over_everything() {
        let lookup = env(&[("DATABASE_URL", "postgres://env")]);
        let result =
            resolve_connection_string(Some("postgres://cli"), Some("postgres://file"), &lookup);
        assert_eq!(result.as_deref(), Some("postgres://cli"));
    }

    #[test]
    fn config_file_wins_over_database_url() {
        let lookup = env(&[("DATABASE_URL", "postgres://env")]);
        let result = resolve_connection_string(None, Some("postgres://file"), &lookup);
        assert_eq!(result.as_deref(), Some("postgres://file"));
    }

    #[test]
    fn database_url_wins_over_pg_star_vars() {
        let lookup = env(&[("DATABASE_URL", "postgres://env"), ("PGDATABASE", "mydb")]);
        let result = resolve_connection_string(None, None, &lookup);
        assert_eq!(result.as_deref(), Some("postgres://env"));
    }

    #[test]
    fn falls_back_to_assembled_pg_vars() {
        let lookup = env(&[
            ("PGDATABASE", "mydb"),
            ("PGHOST", "db.example.com"),
            ("PGPORT", "5433"),
            ("PGUSER", "alice"),
            ("PGPASSWORD", "secret"),
        ]);
        let result = resolve_connection_string(None, None, &lookup);
        assert_eq!(
            result.as_deref(),
            Some("postgres://alice:secret@db.example.com:5433/mydb")
        );
    }

    #[test]
    fn assembled_pg_vars_have_defaults_and_optional_credentials() {
        let lookup = env(&[("PGDATABASE", "mydb")]);
        let result = resolve_connection_string(None, None, &lookup);
        assert_eq!(result.as_deref(), Some("postgres://localhost:5432/mydb"));

        let lookup = env(&[("PGDATABASE", "mydb"), ("PGUSER", "alice")]);
        let result = resolve_connection_string(None, None, &lookup);
        assert_eq!(
            result.as_deref(),
            Some("postgres://alice@localhost:5432/mydb")
        );
    }

    #[test]
    fn assembled_pg_vars_are_percent_encoded() {
        let lookup = env(&[
            ("PGDATABASE", "my db"),
            ("PGUSER", "alice@corp"),
            ("PGPASSWORD", "p@s/s:%41é"),
        ]);
        let result = resolve_connection_string(None, None, &lookup);
        assert_eq!(
            result.as_deref(),
            Some("postgres://alice%40corp:p%40s%2Fs%3A%2541%C3%A9@localhost:5432/my%20db")
        );
    }

    #[test]
    fn no_source_returns_none() {
        let lookup = env(&[]);
        assert_eq!(resolve_connection_string(None, None, &lookup), None);
    }

    #[test]
    fn parses_toml_config_file() {
        let config = parse_config_file(
            r#"
            connection = "postgres://file"
            schema = "custom_schema"
            jobs = 4
            "#,
        )
        .unwrap();
        assert_eq!(config.connection.as_deref(), Some("postgres://file"));
        assert_eq!(config.schema.as_deref(), Some("custom_schema"));
        assert_eq!(config.jobs, Some(4));
    }

    #[test]
    fn rejects_unknown_fields() {
        assert!(parse_config_file("unknown_field = true").is_err());
    }
}
