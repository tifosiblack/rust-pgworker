// Orchestrates the full conformance suite (PLAN.md §15): schema parity, the behavioural corpus,
// cron parity, back-off parity, admin-function parity, cleanup parity, and the concurrency
// stress test. Run `npm run install-schema` once before this to (re)install both schemas.
import { adminParity } from "./admin-parity.mjs";
import { backoffParity } from "./backoff-parity.mjs";
import { behavioralCorpus } from "./behavioral-corpus.mjs";
import { cleanupParity } from "./cleanup-parity.mjs";
import { concurrencyStress } from "./concurrency-stress.mjs";
import { cronParity } from "./cron-parity.mjs";
import { schemaDiff } from "./schema-diff.mjs";

const CHECKS = [
  ["Schema parity", schemaDiff],
  ["Behavioural corpus (add_job/add_jobs/remove_job)", behavioralCorpus],
  ["Cron parity", cronParity],
  ["Back-off parity", backoffParity],
  ["Admin function parity", adminParity],
  ["Cleanup parity", cleanupParity],
  ["Concurrency/locking stress test", concurrencyStress],
];

async function main() {
  let allOk = true;
  for (const [label, check] of CHECKS) {
    console.log(`\n== ${label} ==`);
    const ok = await check();
    allOk &&= ok;
  }
  console.log(`\n${allOk ? "✅ All conformance checks passed." : "❌ Some conformance checks failed."}`);
  process.exitCode = allOk ? 0 : 1;
}

main().catch((err) => {
  console.error(err);
  process.exitCode = 1;
});
