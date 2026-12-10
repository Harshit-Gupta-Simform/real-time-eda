// Test isolation: every test process gets its own namespace, so tests never touch a running `npm start` system.
// Import this file FIRST, before shared/config.js.
import { randomBytes } from 'node:crypto';
import pg from 'pg';
import { createClient } from 'redis';

process.env.MINI_NS ??= `minitest_${randomBytes(3).toString('hex')}`;

const DATABASE_URL = process.env.DATABASE_URL ?? 'postgres://postgres:eda-demo@localhost:5433/postgres';
const REDIS_URL = process.env.REDIS_URL ?? 'redis://localhost:6380';

// drops every schema and Redis key of this namespace
export async function cleanup() {
  const ns = process.env.MINI_NS;
  const db = new pg.Client({ connectionString: DATABASE_URL });
  const redis = createClient({ url: REDIS_URL });
  await Promise.all([db.connect(), redis.connect()]);
  try {
    const { rows } = await db.query('SELECT schema_name FROM information_schema.schemata WHERE starts_with(schema_name, $1)', [`${ns}_`]);
    for (const r of rows) await db.query(`DROP SCHEMA "${r.schema_name}" CASCADE`);
    const keys = await redis.keys(`${ns}:*`);
    if (keys.length) await redis.del(keys);
  } finally {
    await Promise.all([db.end(), redis.quit()]);
  }
}
