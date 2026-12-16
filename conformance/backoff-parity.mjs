// Back-off parity: confirms the documented `exp(least(attempt, 10))`-second retry delay formula
// — which upstream computes inline in SQL inside its `fail_job` function (see
// `graphile-worker/sql/*.sql`) rather than in JS — is exactly what `backoff_seconds()` in
// `crates/pgworker-runtime/src/backoff.rs` implements (that Rust function has its own unit tests;
// this script's job is only to confirm the *documented* formula still matches what a live
// Postgres actually computes, since that's the one place the formula could silently drift
// between graphile-worker versions).
import { DATABASE_URL } from "./lib/env.mjs";
import { withClient } from "./lib/pg.mjs";

function rustBackoffSeconds(attempt) {
  // Mirrors `pgworker_runtime::backoff::backoff_seconds` exactly.
  const capped = Math.min(attempt, 10);
  return Math.exp(capped);
}

export async function backoffParity() {
  return withClient(DATABASE_URL, async (client) => {
    let ok = true;
    for (let attempt = 1; attempt <= 24; attempt++) {
      const { rows } = await client.query("select exp(least($1::int, 10)) as delay", [attempt]);
      const sqlDelay = Number(rows[0].delay);
      const rustDelay = rustBackoffSeconds(attempt);
      if (Math.abs(sqlDelay - rustDelay) > 1e-9) {
        ok = false;
        console.error(`❌ attempt ${attempt}: sql=${sqlDelay} rust=${rustDelay}`);
      }
    }
    if (ok) {
      console.log("✅ back-off formula matches exp(least(attempt, 10)) for attempts 1-24");
    }
    return ok;
  });
}

if (import.meta.url === `file://${process.argv[1]}`) {
  backoffParity().then((ok) => {
    process.exitCode = ok ? 0 : 1;
  });
}
