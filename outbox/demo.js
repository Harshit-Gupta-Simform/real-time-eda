// The outbox pattern, shown by breaking things.
// Needs: Postgres on localhost:5433 and Redis on localhost:6380:
//   docker run -d --rm --name eda-postgres -e POSTGRES_PASSWORD=eda-demo -p 127.0.0.1:5433:5432 postgres:16-alpine
//   docker run -d --rm --name eda-redis -p 127.0.0.1:6380:6379 redis:7
// Run: node demo.js
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import pg from 'pg';
import { createClient } from 'redis';

const run = randomUUID().slice(0, 6);
const SCHEMA = `demo_${run}`; // everything lives in its own schema, dropped at the end
const STREAM = `eda:outbox:${run}:events`;

// ponytail: ONE database connection, used one step at a time. Real services use a pool.
const db = new pg.Client({ connectionString: process.env.DATABASE_URL ?? 'postgres://postgres:eda-demo@localhost:5433/postgres' });
const redis = createClient({ url: process.env.REDIS_URL ?? 'redis://localhost:6380' });
await Promise.all([db.connect(), redis.connect()]);

const log = (who, text) => console.log(`  ${who.padEnd(10)} ${text}`);
const step = (n, t) => console.log(`\n── ${n}. ${t} ──`);
class Crash extends Error {}

await db.query(`CREATE SCHEMA ${SCHEMA}`);
await db.query(`SET search_path TO ${SCHEMA}`);
await db.query(`
  CREATE TABLE bookings (id text PRIMARY KEY, status text NOT NULL);
  CREATE TABLE outbox (            -- the "tray": events waiting to be sent
    id           bigserial PRIMARY KEY,                 -- order of creation
    event_id     uuid NOT NULL DEFAULT gen_random_uuid(), -- identity of the event, never changes, survives re-sends
    type         text NOT NULL,
    data         jsonb NOT NULL,
    published_at timestamptz                            -- NULL = still in the tray
  );
  CREATE TABLE processed_events (  -- the consumer's memory of what it already did
    service  text NOT NULL,
    event_id uuid NOT NULL,
    PRIMARY KEY (service, event_id)                     -- the database itself refuses duplicates
  );
  CREATE TABLE charges (booking_id text NOT NULL, amount int NOT NULL); -- the "effect" we must not repeat
`);
await redis.xGroupCreate(STREAM, 'payments', '0', { MKSTREAM: true });

const inStream = async () => (await redis.xLen(STREAM));
const status = async (id) => (await db.query('SELECT status FROM bookings WHERE id=$1', [id])).rows[0]?.status ?? '(no such booking)';
const outboxRows = async (id) => (await db.query(`SELECT count(*)::int n FROM outbox WHERE data->>'bookingId'=$1`, [id])).rows[0].n;
const unsent = async () => (await db.query('SELECT count(*)::int n FROM outbox WHERE published_at IS NULL')).rows[0].n;
const chargesFor = async (id) => (await db.query('SELECT count(*)::int n FROM charges WHERE booking_id=$1', [id])).rows[0].n;

// ───────────── API, the WRONG way: two separate writes ─────────────
async function bookNaive(id, { crashBetween }) {
  await db.query(`INSERT INTO bookings VALUES ($1,'PENDING')`, [id]); // write 1: database
  if (crashBetween) throw new Crash('process dies here');
  await redis.xAdd(STREAM, '*', { eventId: randomUUID(), type: 'booking.requested', data: JSON.stringify({ bookingId: id }) }); // write 2
}

// ───────────── API, the RIGHT way: one transaction, event goes in the outbox table ─────────────
async function bookWithOutbox(id, { crashBeforeCommit = false } = {}) {
  await db.query('BEGIN');
  try {
    await db.query(`INSERT INTO bookings VALUES ($1,'PENDING')`, [id]);
    await db.query(`INSERT INTO outbox (type, data) VALUES ('booking.requested', $1)`, [JSON.stringify({ bookingId: id, amount: 100 })]);
    if (crashBeforeCommit) throw new Crash('process dies before COMMIT');
    await db.query('COMMIT'); // both rows saved, or neither
  } catch (err) {
    await db.query('ROLLBACK'); // (if the whole process died, the database rolls back by itself)
    throw err;
  }
}

// ───────────── relay: moves events from the outbox table to the Redis stream ─────────────
let redisDown = false;
let relayCrashAfterPublish = false;
async function relayOnce() {
  // ponytail: one relay only. With several, add FOR UPDATE SKIP LOCKED so they don't grab the same rows.
  const { rows } = await db.query('SELECT id, event_id, type, data FROM outbox WHERE published_at IS NULL ORDER BY id LIMIT 100');
  for (const r of rows) {
    try {
      if (redisDown) throw new Error('Redis unreachable');
      await redis.xAdd(STREAM, '*', { eventId: r.event_id, type: r.type, data: JSON.stringify(r.data) });
    } catch (err) {
      log('relay', `could not publish event #${r.id}: ${err.message}. Leaving it in the outbox, will retry`);
      return;
    }
    if (relayCrashAfterPublish) {
      relayCrashAfterPublish = false;
      log('relay', `💥 CRASHED after publishing #${r.id}, before marking it as sent`);
      return;
    }
    await db.query('UPDATE outbox SET published_at = now() WHERE id=$1', [r.id]);
    log('relay', `published event #${r.id} (${r.type}) and marked it sent`);
  }
}

// ───────────── consumer: handles each event once, even if it arrives several times ─────────────
async function consumeAll() {
  const res = await redis.xReadGroup('payments', 'payments-1', { key: STREAM, id: '>' }, { COUNT: 50 });
  for (const m of res?.[0].messages ?? []) {
    const { bookingId, amount } = JSON.parse(m.message.data);
    await db.query('BEGIN');
    // the marker and the effect are ONE transaction: either both happen or neither
    const first = await db.query(
      `INSERT INTO processed_events VALUES ('payments',$1) ON CONFLICT DO NOTHING RETURNING event_id`,
      [m.message.eventId],
    );
    if (first.rowCount === 1) {
      await db.query('INSERT INTO charges VALUES ($1,$2)', [bookingId, amount]);
      await db.query(`UPDATE bookings SET status='PAID' WHERE id=$1`, [bookingId]);
      log('payments', `charged ${amount} for ${bookingId}`);
    } else {
      log('payments', `event ${m.message.eventId.slice(0, 8)} for ${bookingId} already processed, ignoring the duplicate`);
    }
    await db.query('COMMIT');
    await redis.xAck(STREAM, 'payments', m.id);
  }
}

try {
  step(1, 'WITHOUT outbox: save to the database, then publish. The process dies between the two writes');
  await assert.rejects(bookNaive('N1', { crashBetween: true }), Crash);
  await consumeAll();
  log('result', `database: N1 is ${await status('N1')}   |   events in the stream: ${await inStream()}`);
  log('result', 'a booking nobody will ever process. Nothing logged an error. This is the dual-write bug');
  assert.equal(await status('N1'), 'PENDING');
  assert.equal(await inStream(), 0);

  step(2, 'WITH outbox: the process dies BEFORE the transaction commits');
  await assert.rejects(bookWithOutbox('B1', { crashBeforeCommit: true }), Crash);
  log('result', `booking: ${await status('B1')}   |   outbox rows: ${await outboxRows('B1')}`);
  log('result', 'neither exists. Consistent: no booking and no event, so nothing is stuck');
  assert.equal(await status('B1'), '(no such booking)');
  assert.equal(await outboxRows('B1'), 0);

  step(3, 'WITH outbox: commit succeeds, then the app dies before anything is published');
  await bookWithOutbox('B2');
  log('result', `booking: ${await status('B2')}   |   outbox rows waiting: ${await unsent()}   |   events in stream: ${await inStream()}`);
  log('system', 'the event is safe in the database. The relay (now or later) delivers it');
  await relayOnce();
  await consumeAll();
  log('result', `B2 is ${await status('B2')}`);
  assert.equal(await status('B2'), 'PAID');

  step(4, 'Redis is DOWN while a booking is made: the event waits in the outbox');
  redisDown = true;
  await bookWithOutbox('B3');
  await relayOnce();
  log('result', `B3 is ${await status('B3')}, outbox rows waiting: ${await unsent()}`);
  assert.equal(await unsent(), 1);
  redisDown = false;
  log('system', 'Redis comes back');
  await relayOnce();
  await consumeAll();
  log('result', `B3 is ${await status('B3')}, outbox rows waiting: ${await unsent()}`);
  assert.equal(await status('B3'), 'PAID');
  assert.equal(await unsent(), 0);

  step(5, 'The relay crashes after publishing but before marking it sent: the event is published TWICE');
  await bookWithOutbox('B4');
  relayCrashAfterPublish = true;
  await relayOnce(); // publishes, then "crashes"
  await relayOnce(); // restarted relay: row still looks unsent, so it publishes again
  log('result', `events in stream for B4: 2 identical copies (same eventId)`);
  await consumeAll();
  log('result', `B4 charged ${await chargesFor('B4')} time(s)`);
  assert.equal(await chargesFor('B4'), 1);

  step(6, 'Final proof: the same event delivered 3 more times still changes nothing');
  const { rows: [ev] } = await db.query(`SELECT event_id, data FROM outbox WHERE data->>'bookingId'='B4'`);
  for (let i = 0; i < 3; i++) await redis.xAdd(STREAM, '*', { eventId: ev.event_id, type: 'booking.requested', data: JSON.stringify(ev.data) });
  await consumeAll();
  log('result', `B4 charged ${await chargesFor('B4')} time(s) in total`);
  assert.equal(await chargesFor('B4'), 1);

  console.log('\nall checks passed');
} finally {
  await db.query(`DROP SCHEMA ${SCHEMA} CASCADE`);
  await redis.del(STREAM);
  await Promise.all([db.end(), redis.quit()]);
}
