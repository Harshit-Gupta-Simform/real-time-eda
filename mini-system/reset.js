// npm run reset: wipes the system's data (all Postgres schemas and Redis keys of this namespace). Stop `npm start` first.
import pg from 'pg';
import { createClient } from 'redis';
import { DATABASE_URL, NS, REDIS_URL } from './shared/config.js';

const db = new pg.Client({ connectionString: DATABASE_URL });
const redis = createClient({ url: REDIS_URL });
await Promise.all([db.connect(), redis.connect()]);
try {
  const { rows } = await db.query('SELECT schema_name FROM information_schema.schemata WHERE starts_with(schema_name, $1)', [`${NS}_`]);
  for (const r of rows) await db.query(`DROP SCHEMA ${r.schema_name} CASCADE`);
  const keys = await redis.keys(`${NS}:*`);
  if (keys.length) await redis.del(keys);
  console.log(`reset: dropped ${rows.length} schema(s) and ${keys.length} key(s) of namespace "${NS}"`);
} finally {
  await Promise.all([db.end(), redis.quit()]);
}
