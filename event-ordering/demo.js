// Event ORDERING: what breaks it, and the fixes. Every event is about one booking and carries a sequence number (1, 2, 3 ...).
// Needs Postgres on localhost:5433 and Redis on localhost:6380 (see ../outbox/demo.js). Run: node demo.js
//
//   1. THE PROBLEM   two workers share one stream: a slow worker finishes event 1 AFTER event 2 → old data overwrites new
//   2. FIX: version  keep the last version applied; throw away anything older (fine when each event is a full "set status")
//   3. FIX: gap      each event needs its predecessor: apply only seq = version+1, otherwise wait and retry
//   4. FIX: shard    same booking → same stream → ONE consumer: order for free, still parallel across bookings
//   5. COST of 4     one stuck event holds back everything behind it on its shard
//   6. OUTBOX        two relays reorder rows (SKIP LOCKED); fix: relay per shard
import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import pg from 'pg';
import { createClient } from 'redis';

const run = randomUUID().slice(0, 6);
const K = (s) => `eda:ord:${run}:${s}`;
const DEAD = K('dead-letter');
const SCHEMA = `ord_${run}`;
const DB_URL = process.env.DATABASE_URL ?? 'postgres://postgres:eda-demo@localhost:5433/postgres';
const CLAIM_IDLE_MS = 400; // an unacked event idle this long is given to a worker again
const MAX_ATTEMPTS = 3;
const STATUS = ['PENDING', 'PAID', 'TICKETED', 'DONE']; // what event #1, #2, #3, #4 sets

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const log = (who, text) => console.log(`  ${who.padEnd(10)} ${text}`);
const step = (n, t) => console.log(`\n── ${n}. ${t} ──`);
const until = async (cond, what) => {
  for (let i = 0; i < 300; i++) {
    if (await cond()) return;
    await sleep(50);
  }
  throw new Error(`timed out waiting for: ${what}`);
};

const redis = createClient({ url: process.env.REDIS_URL ?? 'redis://localhost:6380' });
const admin = new pg.Client({ connectionString: DB_URL });
await Promise.all([redis.connect(), admin.connect()]);
await admin.query(`CREATE SCHEMA ${SCHEMA}`);
const pool = new pg.Pool({ connectionString: DB_URL, options: `-c search_path=${SCHEMA}`, max: 8 });
await pool.query(`
  CREATE TABLE bookings (id text PRIMARY KEY, status text NOT NULL, version int NOT NULL DEFAULT 0, applied int[] NOT NULL DEFAULT '{}'); -- applied = the order events really took effect
  CREATE TABLE outbox (id bigserial PRIMARY KEY, booking text NOT NULL, seq int NOT NULL, shard int NOT NULL, published_at timestamptz);`);

// ───────────── helpers ─────────────
const shardOf = (id, n) => parseInt(createHash('md5').update(id).digest('hex').slice(0, 8), 16) % n; // same id → same shard, always
const idsOnShard = (prefix, shard, n, count) => { // find booking ids that land on a given shard (so the demo is predictable)
  const out = [];
  for (let i = 0; out.length < count; i++) if (shardOf(`${prefix}-${i}`, n) === shard) out.push(`${prefix}-${i}`);
  return out;
};
const group = (stream) => redis.xGroupCreate(stream, 'g', '0', { MKSTREAM: true });
const pub = (stream, booking, seq) => redis.xAdd(stream, '*', { booking, seq: String(seq) });
const get = async (id) => (await pool.query('SELECT status, version, applied FROM bookings WHERE id=$1', [id])).rows[0];
const t0 = Date.now();
const appliedAt = new Map(); // "booking:seq" -> ms since start
let quiet = false;

// ───────────── the consumer side: how an event is applied. Three strategies ─────────────
function handler(mode, { delayOf = () => 0, poison = new Set() } = {}) {
  return async (d, who) => {
    await sleep(delayOf(d)); // pretend the work takes time
    if (poison.has(`${d.booking}:${d.seq}`)) throw new Error('downstream timeout');
    const status = STATUS[d.seq - 1];
    const note = (text) => !quiet && log(who, `${d.booking} #${d.seq} ${text}`);
    if (mode === 'blind') { // "just do what the event says": the last one to ARRIVE wins
      await pool.query(`INSERT INTO bookings (id, status, version, applied) VALUES ($1, $2, $3::int, ARRAY[$3::int])
        ON CONFLICT (id) DO UPDATE SET status = EXCLUDED.status, version = EXCLUDED.version, applied = bookings.applied || $3::int`, [d.booking, status, d.seq]);
      note(`→ ${status}`);
    } else if (mode === 'version') { // only a NEWER version may overwrite
      const r = await pool.query(`INSERT INTO bookings (id, status, version, applied) VALUES ($1, $2, $3::int, ARRAY[$3::int])
        ON CONFLICT (id) DO UPDATE SET status = EXCLUDED.status, version = EXCLUDED.version, applied = bookings.applied || $3::int
        WHERE bookings.version < EXCLUDED.version`, [d.booking, status, d.seq]);
      note(r.rowCount ? `→ ${status}` : 'is OLDER than what is stored: thrown away');
    } else { // 'strict': each event needs the one before it
      const c = await pool.connect();
      try {
        await c.query('BEGIN');
        await c.query(`INSERT INTO bookings (id, status) VALUES ($1, 'NEW') ON CONFLICT DO NOTHING`, [d.booking]);
        const { rows: [b] } = await c.query('SELECT version FROM bookings WHERE id=$1 FOR UPDATE', [d.booking]); // one event per booking at a time
        if (d.seq <= b.version) note('already applied or older: ignored');
        else if (d.seq > b.version + 1) throw new Error(`#${d.seq} arrived before #${b.version + 1}`);
        else {
          await c.query('UPDATE bookings SET status=$2, version=$3::int, applied = applied || $3::int WHERE id=$1', [d.booking, status, d.seq]);
          note(`→ ${status}`);
        }
        await c.query('COMMIT');
      } catch (err) {
        await c.query('ROLLBACK').catch(() => {});
        throw err;
      } finally {
        c.release();
      }
    }
    appliedAt.set(`${d.booking}:${d.seq}`, Date.now() - t0);
  };
}

// worker: read events of one stream, apply, ack. 'inline' = retry the SAME event in place (nothing behind it moves);
// default = leave it pending and let another claim pick it up later (events behind it carry on).
const workers = [];
function startWorker({ stream, name, handle, inline = false }) {
  const conn = redis.duplicate(); // own connection: a blocking read would freeze a shared one
  let running = true;
  const deadLetter = async (m, why) => {
    await conn.xAdd(DEAD, '*', { ...m.message, stream });
    await conn.xAck(stream, 'g', m.id);
    log(name, `🚨 ${why} → dead-letter stream`);
  };
  async function process(m) {
    const d = { booking: m.message.booking, seq: Number(m.message.seq) };
    if (inline) {
      for (let a = 1; ; a++) {
        try {
          await handle(d, name);
          break;
        } catch (err) {
          if (a >= MAX_ATTEMPTS) return deadLetter(m, `gave up on ${d.booking} #${d.seq} after ${a} attempts, moving on`);
          log(name, `${d.booking} #${d.seq} failed (${err.message}), retrying in place: everything behind it waits`);
          await sleep(200);
        }
      }
      return conn.xAck(stream, 'g', m.id);
    }
    const [info] = await conn.xPendingRange(stream, 'g', m.id, m.id, 1);
    if (!info) return; // another worker already finished it
    if (info.deliveriesCounter > MAX_ATTEMPTS) return deadLetter(m, `gave up on ${d.booking} #${d.seq} after ${MAX_ATTEMPTS} attempts`);
    try {
      await handle(d, name);
      await conn.xAck(stream, 'g', m.id);
    } catch (err) {
      log(name, `${d.booking} #${d.seq} not applied (${err.message}): stays pending, tried again later`);
    }
  }
  const done = (async () => {
    await conn.connect();
    while (running) {
      try {
        if (!inline) for (const m of (await conn.xAutoClaim(stream, 'g', name, CLAIM_IDLE_MS, '0-0', { COUNT: 10 })).messages.filter(Boolean)) if (running) await process(m);
        const res = await conn.xReadGroup('g', name, { key: stream, id: '>' }, { COUNT: 1, BLOCK: 100 });
        for (const m of (res?.[0].messages ?? []).filter(Boolean)) if (running) await process(m);
      } catch (err) {
        log(name, `worker error: ${err.message}`);
        await sleep(100);
      }
    }
    await conn.quit();
  })();
  workers.push({ stop: async () => { running = false; await done; } });
}
const stopWorkers = async () => { await Promise.all(workers.splice(0).map((w) => w.stop())); };

try {
  step(1, 'THE PROBLEM: two workers share one stream. Event #1 is slow (250ms), #2 and #3 are fast');
  const s1 = K('s1');
  await group(s1);
  const slowFirst = (d) => (d.seq === 1 ? 250 : 40);
  startWorker({ stream: s1, name: 'worker-1', handle: handler('blind', { delayOf: slowFirst }) });
  startWorker({ stream: s1, name: 'worker-2', handle: handler('blind', { delayOf: slowFirst }) });
  for (const seq of [1, 2, 3]) await pub(s1, 'A1', seq);
  await until(async () => (await get('A1'))?.applied.length === 3, 'A1 events');
  let b = await get('A1');
  log('result', `events took effect in the order ${JSON.stringify(b.applied)}; final status ${b.status} (the truth is TICKETED)`);
  assert.deepEqual(b.applied, [2, 3, 1]); // published 1,2,3 but #1 finished last
  assert.equal(b.status, 'PENDING'); // the OLD event overwrote the new state
  await stopWorkers();

  step(2, 'FIX 1, version check: only a NEWER version may overwrite. Same workers, same delays');
  const s2 = K('s2');
  await group(s2);
  startWorker({ stream: s2, name: 'worker-1', handle: handler('version', { delayOf: slowFirst }) });
  startWorker({ stream: s2, name: 'worker-2', handle: handler('version', { delayOf: slowFirst }) });
  for (const seq of [1, 2, 3]) await pub(s2, 'A2', seq);
  await sleep(600); // #1 finishes last and is thrown away, so applied never reaches length 3
  b = await get('A2');
  log('result', `applied ${JSON.stringify(b.applied)}, final status ${b.status}, version ${b.version}`);
  assert.deepEqual(b.applied, [2, 3]);
  assert.equal(b.status, 'TICKETED');
  assert.equal(b.version, 3);
  await stopWorkers();

  step(3, 'FIX 2, gap check: each event needs its predecessor. Events ARRIVE as #3, #1, #2');
  const s3 = K('s3');
  await group(s3);
  startWorker({ stream: s3, name: 'worker-1', handle: handler('strict') });
  startWorker({ stream: s3, name: 'worker-2', handle: handler('strict') });
  for (const seq of [3, 1, 2]) await pub(s3, 'A3', seq);
  await until(async () => (await get('A3'))?.version === 3, 'A3 to reach version 3');
  b = await get('A3');
  log('result', `applied ${JSON.stringify(b.applied)}, final status ${b.status}: the early #3 waited for #1 and #2`);
  assert.deepEqual(b.applied, [1, 2, 3]);
  assert.equal(b.status, 'TICKETED');

  log('edge', 'now #3 NEVER arrives: #4 can only wait, and waiting has a limit');
  const deadBefore = await redis.xLen(DEAD);
  for (const seq of [1, 2, 4]) await pub(s3, 'A3B', seq);
  await until(async () => (await redis.xLen(DEAD)) === deadBefore + 1, '#4 to be dead-lettered');
  b = await get('A3B');
  log('result', `A3B stuck at version ${b.version}; #4 sits in the dead-letter stream for a human`);
  assert.equal(b.version, 2);
  await stopWorkers();

  step(4, 'FIX 3, shard by booking: same booking → same stream → ONE consumer. No version check at all');
  const SHARDS = 3;
  const streams = [...Array(SHARDS)].map((_, k) => K(`shard-${k}`));
  await Promise.all(streams.map(group));
  let work = 0;
  const jitter = () => { const ms = 10 + Math.floor(Math.random() * 60); work += ms; return ms; }; // random speeds, to stress the ordering
  quiet = true;
  streams.forEach((stream, k) => startWorker({ stream, name: `shard-${k}`, handle: handler('blind', { delayOf: jitter }) }));
  const ids = [0, 1, 2].flatMap((k) => idsOnShard('P', k, SHARDS, 2)); // 2 bookings per shard
  log('setup', `6 bookings × 4 events, spread over ${SHARDS} shards: ${[0, 1, 2].map((k) => `shard ${k} = ${ids.filter((i) => shardOf(i, SHARDS) === k).join(', ')}`).join(' | ')}`);
  const start = Date.now();
  for (let seq = 1; seq <= 4; seq++) for (const id of ids) await pub(streams[shardOf(id, SHARDS)], id, seq); // interleaved across bookings
  await until(async () => Number((await pool.query(`SELECT count(*) FROM bookings WHERE id LIKE 'P-%' AND cardinality(applied) = 4`)).rows[0].count) === ids.length, 'all 24 events');
  const took = Date.now() - start;
  quiet = false;
  for (const id of ids) assert.deepEqual((await get(id)).applied, [1, 2, 3, 4], `${id} out of order`);
  log('result', `every booking took effect in order 1,2,3,4 with NO guard in the handler. 24 events needed ${work}ms of work; took ${took}ms (one consumer would need ${work}ms)`);
  assert.ok(took < work * 0.8, 'sharding should run bookings in parallel');
  await stopWorkers();

  step(5, 'THE COST of sharding: one stuck event holds back everything behind it on its shard');
  const [x, z] = idsOnShard('H', 0, 2, 2); // x and z share shard 0
  const [y] = idsOnShard('H', 1, 2, 1); // y is alone on shard 1
  const hs = [K('h0'), K('h1')];
  await Promise.all(hs.map(group));
  const poison = new Set([`${x}:1`]); // x's first event can never be applied
  hs.forEach((stream, k) => startWorker({ stream, name: `shard-${k}`, inline: true, handle: handler('blind', { poison }) }));
  const t5 = Date.now() - t0;
  await pub(hs[0], x, 1); // poison
  await pub(hs[0], x, 2);
  await pub(hs[0], z, 1); // innocent bystander on the same shard
  await pub(hs[1], y, 1); // other shard
  await until(() => appliedAt.has(`${z}:1`) && appliedAt.has(`${x}:2`) && appliedAt.has(`${y}:1`), 'all events on both shards');
  const delay = (k) => appliedAt.get(k) - t5;
  log('result', `other shard: ${y} applied after ${delay(`${y}:1`)}ms | same shard: ${x} #2 after ${delay(`${x}:2`)}ms, ${z} (did nothing wrong) after ${delay(`${z}:1`)}ms`);
  assert.ok(delay(`${y}:1`) < 150);
  assert.ok(delay(`${z}:1`) > 350); // waited for the poison event's 3 attempts
  assert.ok(delay(`${x}:2`) > 350);
  assert.deepEqual((await get(x)).applied, [2]); // and when it finally moves on, #1 is missing: a gap a human must resolve
  await stopWorkers();

  step(6, 'OUTBOX: two relays with SKIP LOCKED publish rows in the WRONG order');
  async function relay(stream, { shard = null, delayFirst = 0, limit = 1 }) {
    const c = await pool.connect();
    try {
      await c.query('BEGIN');
      const { rows } = await c.query(`SELECT id, booking, seq FROM outbox WHERE published_at IS NULL AND ($1::int IS NULL OR shard = $1::int)
        ORDER BY id LIMIT $2 FOR UPDATE SKIP LOCKED`, [shard, limit]);
      for (const [i, r] of rows.entries()) {
        if (i === 0 && delayFirst) await sleep(delayFirst); // a slow network call, a GC pause...
        await redis.xAdd(stream, '*', { booking: r.booking, seq: String(r.seq) });
        await c.query('UPDATE outbox SET published_at = now() WHERE id = $1', [r.id]);
      }
      await c.query('COMMIT');
    } finally {
      c.release();
    }
  }
  const order = async (stream) => (await redis.xRange(stream, '-', '+')).map((e) => `${e.message.booking}#${e.message.seq}`);

  const s6a = K('s6a');
  await pool.query('INSERT INTO outbox (booking, seq, shard) VALUES ($1, 1, 0), ($1, 2, 0)', ['R-a']);
  const slow = relay(s6a, { delayFirst: 150 }); // relay A takes row 1 and is slow
  await sleep(30);
  await relay(s6a, {}); // relay B skips the locked row 1 and takes row 2 right away
  await slow;
  log('result', `booking R-a created #1 then #2, but the stream holds: ${(await order(s6a)).join(', ')}`);
  assert.deepEqual(await order(s6a), ['R-a#2', 'R-a#1']);

  log('fix', 'one relay PER SHARD: each booking always goes through the same relay, in id order');
  await pool.query('TRUNCATE outbox');
  const [bx] = idsOnShard('R', 0, 2, 1);
  const [by] = idsOnShard('R', 1, 2, 1);
  for (const [bk, seq] of [[bx, 1], [bx, 2], [by, 1], [by, 2]]) await pool.query('INSERT INTO outbox (booking, seq, shard) VALUES ($1, $2, $3)', [bk, seq, shardOf(bk, 2)]);
  const s6b = K('s6b');
  await Promise.all([relay(s6b, { shard: 0, delayFirst: 150, limit: 10 }), relay(s6b, { shard: 1, limit: 10 })]); // shard 0's relay is slow
  const got = await order(s6b);
  log('result', `stream: ${got.join(', ')}  (the two bookings interleave, each stays in order)`);
  for (const bk of [bx, by]) assert.deepEqual(got.filter((e) => e.startsWith(`${bk}#`)), [`${bk}#1`, `${bk}#2`]);
  assert.notDeepEqual(got, [`${bx}#1`, `${bx}#2`, `${by}#1`, `${by}#2`]); // genuinely different global order, and that is fine

  console.log('\nall checks passed');
} finally {
  await stopWorkers();
  await pool.end();
  await admin.query(`DROP SCHEMA ${SCHEMA} CASCADE`);
  const keys = await redis.keys(K('*'));
  if (keys.length) await redis.del(keys);
  await Promise.all([admin.end(), redis.quit()]);
}
