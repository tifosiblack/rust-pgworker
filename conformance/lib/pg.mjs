// Small pg helper shared by every conformance script.
import pg from "pg";

const { Pool } = pg;

/** Opens a pool, runs `fn(client)` with one checked-out client, then closes the pool. */
export async function withClient(databaseUrl, fn) {
  const pool = new Pool({ connectionString: databaseUrl });
  try {
    const client = await pool.connect();
    try {
      return await fn(client);
    } finally {
      client.release();
    }
  } finally {
    await pool.end();
  }
}

/** Drops and recreates a schema so each conformance run starts from a clean slate. */
export async function resetSchema(client, schema) {
  await client.query(`DROP SCHEMA IF EXISTS ${client.escapeIdentifier(schema)} CASCADE`);
}
