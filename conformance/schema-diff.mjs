// Diffs `information_schema` between the two installed schemas (tables, columns, types,
// defaults, nullability, indexes) allowing only the schema-name rename itself — everything else
// must match exactly, since `pgworker`'s migrations were derived by running every upstream
// migration against a scratch database and transcribing the resulting end state (see
// `crates/pgworker-migrate/sql/README.md`). Any unexplained difference found here is a bug, not a
// deviation.
import { DATABASE_URL, GRAPHILE_WORKER_SCHEMA, PGWORKER_SCHEMA } from "./lib/env.mjs";
import { withClient } from "./lib/pg.mjs";

async function fetchColumns(client, schema) {
  const { rows } = await client.query(
    `select table_name, column_name, data_type, udt_name, is_nullable, column_default,
            character_maximum_length, numeric_precision, numeric_scale
     from information_schema.columns
     where table_schema = $1 and table_name != 'migrations'
     order by table_name, ordinal_position`,
    [schema],
  );
  return rows;
}

async function fetchIndexes(client, schema) {
  const { rows } = await client.query(
    `select tablename, indexdef
     from pg_indexes
     where schemaname = $1 and tablename != 'migrations'
     order by tablename, indexdef`,
    [schema],
  );
  // Index/constraint *names* are DDL-history artifacts (e.g. upstream's tables were renamed at
  // some point, leaving auto-generated "..._pkey1" names; ours were created fresh), not part of
  // the schema's observable behaviour. Normalize both the schema prefix and the index name itself
  // out of the definition so only the structurally meaningful part (columns, uniqueness,
  // predicate, INCLUDE list) is compared.
  return rows.map((row) => ({
    tablename: row.tablename,
    indexdef: row.indexdef
      .replace(/^CREATE (UNIQUE )?INDEX \S+ ON /, "CREATE $1INDEX ON ")
      .replaceAll(`${schema}.`, ""),
  }));
}

async function fetchRoutines(client, schema) {
  const { rows } = await client.query(
    `select r.routine_name, r.data_type as return_type,
            (select string_agg(p.parameter_name || ' ' || p.data_type, ', ' order by p.ordinal_position)
             from information_schema.parameters p
             where p.specific_schema = r.specific_schema and p.specific_name = r.specific_name) as parameters
     from information_schema.routines r
     where r.routine_schema = $1
     order by r.routine_name`,
    [schema],
  );
  return rows;
}

function diffArrays(label, left, right, keyFn) {
  const leftKeys = new Set(left.map(keyFn));
  const rightKeys = new Set(right.map(keyFn));
  const onlyLeft = [...leftKeys].filter((k) => !rightKeys.has(k));
  const onlyRight = [...rightKeys].filter((k) => !leftKeys.has(k));
  const mismatches = [];
  for (const row of left) {
    const key = keyFn(row);
    if (!rightKeys.has(key)) continue;
    const other = right.find((r) => keyFn(r) === key);
    const a = JSON.stringify(row);
    const b = JSON.stringify(other);
    if (a !== b) mismatches.push({ key, graphile_worker: row, pgworker: other });
  }
  const ok = onlyLeft.length === 0 && onlyRight.length === 0 && mismatches.length === 0;
  if (!ok) {
    console.error(`❌ ${label} mismatch:`);
    if (onlyLeft.length) console.error(`  only in graphile_worker: ${onlyLeft.join(", ")}`);
    if (onlyRight.length) console.error(`  only in pgworker: ${onlyRight.join(", ")}`);
    for (const m of mismatches) {
      console.error(`  ${m.key}:`);
      console.error(`    graphile_worker: ${JSON.stringify(m.graphile_worker)}`);
      console.error(`    pgworker:        ${JSON.stringify(m.pgworker)}`);
    }
  } else {
    console.log(`✅ ${label} match (${left.length} entries)`);
  }
  return ok;
}

export async function schemaDiff() {
  return withClient(DATABASE_URL, async (client) => {
    const gwColumns = await fetchColumns(client, GRAPHILE_WORKER_SCHEMA);
    const pwColumns = await fetchColumns(client, PGWORKER_SCHEMA);
    const gwIndexes = await fetchIndexes(client, GRAPHILE_WORKER_SCHEMA);
    const pwIndexes = await fetchIndexes(client, PGWORKER_SCHEMA);
    const gwRoutines = await fetchRoutines(client, GRAPHILE_WORKER_SCHEMA);
    const pwRoutines = await fetchRoutines(client, PGWORKER_SCHEMA);

    const columnsOk = diffArrays(
      "columns",
      gwColumns,
      pwColumns,
      (r) => `${r.table_name}.${r.column_name}`,
    );
    const indexesOk = diffArrays(
      "indexes",
      gwIndexes,
      pwIndexes,
      (r) => `${r.tablename}::${r.indexdef}`,
    );
    const routinesOk = diffArrays("routines", gwRoutines, pwRoutines, (r) => r.routine_name);

    return columnsOk && indexesOk && routinesOk;
  });
}

if (import.meta.url === `file://${process.argv[1]}`) {
  schemaDiff().then((ok) => {
    process.exitCode = ok ? 0 : 1;
  });
}
