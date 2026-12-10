// A service's own database: its own schema, plus an outbox (messages waiting to be sent) and an inbox (messages already handled).
import pg from 'pg';
import { DATABASE_URL, laneOf, schemaOf } from './config.js';

const COMMON_DDL = `
  CREATE TABLE IF NOT EXISTS outbox (id bigserial PRIMARY KEY, event_id uuid NOT NULL DEFAULT gen_random_uuid(), type text NOT NULL, key text NOT NULL,
    lane int NOT NULL, data jsonb NOT NULL, published_at timestamptz);
  CREATE INDEX IF NOT EXISTS outbox_unpublished ON outbox (lane, id) WHERE published_at IS NULL;
  CREATE TABLE IF NOT EXISTS inbox (event_id uuid PRIMARY KEY);
`;

// Creates the service's schema and tables (safe to call again, and from several processes at once), returns its pool and tx().
export async function openDb(service, ddl = '') {
  const schema = schemaOf(service);
  const admin = new pg.Client({ connectionString: DATABASE_URL });
  await admin.connect();
  try {
    await admin.query('SELECT pg_advisory_lock(hashtext($1))', [schema]); // two copies of a service start at the same time: take turns creating tables
    await admin.query(`CREATE SCHEMA IF NOT EXISTS ${schema}`);
    await admin.query(`SET search_path TO ${schema}`);
    await admin.query(COMMON_DDL + ddl);
  } finally {
    await admin.end(); // closing the connection also releases the advisory lock
  }
  const pool = new pg.Pool({ connectionString: DATABASE_URL, options: `-c search_path=${schema}`, max: 8 });

  // One local transaction. emit() writes the outgoing message to the OUTBOX inside it:
  // the change and the message are saved together or not at all. The message's lane comes from its key.
  async function tx(fn) {
    const c = await pool.connect();
    try {
      await c.query('BEGIN');
      const emit = async (type, key, data) => {
        await c.query('INSERT INTO outbox (type, key, lane, data) VALUES ($1, $2, $3, $4)', [type, key, laneOf(key), JSON.stringify(data)]);
      };
      const out = await fn(c, emit);
      await c.query('COMMIT');
      return out;
    } catch (err) {
      await c.query('ROLLBACK').catch(() => {});
      throw err;
    } finally {
      c.release();
    }
  }

  return { pool, tx, close: () => pool.end() };
}
