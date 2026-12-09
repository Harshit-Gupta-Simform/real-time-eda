// LANES + SERVICE COPIES: who owns a lane, what happens when a copy is slow, frozen or dead.
// Needs Postgres on localhost:5433 and Redis on localhost:6380 (see ../outbox/demo.js). Run: node demo.js
//
// Setup: 4 lanes (Redis streams). A service runs as 2 copies (A, B). A lane may be read by ONE copy at a time:
// the owner holds a lease (a Redis key with a 600ms TTL that the owner renews every 100ms).
//
//   1. SPLIT         A owns lanes 0,1 and B owns 2,3. Every event is handled by the owner of its lane
//   2. SLOW, ALIVE   a slow event keeps the lease (renewals continue): the lane just waits, nobody steals it. Another service is not held back
//   3. CRASH         A dies after charging but before saving: B takes the lane over, retries, the provider's idempotency key stops a 2nd charge
//   4. LOST LEASE    A is slow AND cut off from Redis: B takes the lane while A is still working on the same event.
//                    4a without protection: charged twice, status goes backwards.  4b with inbox + gap check + idempotency key: handled once
//
// NOT covered: dead-letter after N failures (see ../event-ordering), the outbox relay (events are published straight to the lanes).
import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import pg from 'pg';
import { createClient } from 'redis';

const run = randomUUID().slice(0, 6);
const SCHEMA = `lane_${run}`;
const DB_URL = process.env.DATABASE_URL ?? 'postgres://postgres:eda-demo@localhost:5433/postgres';
const LANES = 4;
const LEASE_TTL_MS = 600; // a lane lease dies this long after the owner's last renewal
const TICK_MS = 100; // how often a copy renews its leases and looks for free lanes
const GRACE_MS = 300; // a copy takes a lane that is NOT its favourite only after seeing it free this long
const CLAIM_IDLE_MS = 300; // an unfinished event idle this long may be taken over by the lane's owner

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const log = (who, text) => console.log(`  ${who.padEnd(8)} ${text}`);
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
const pool = new pg.Pool({ connectionString: DB_URL, options: `-c search_path=${SCHEMA}`, max: 12 });
await pool.query(`
  CREATE TABLE payments (booking text PRIMARY KEY, status text NOT NULL DEFAULT 'NEW', version int NOT NULL DEFAULT 0,
    applied int[] NOT NULL DEFAULT '{}', applied_by text[] NOT NULL DEFAULT '{}'); -- applied = the order events took effect, applied_by = which copy did it
  CREATE TABLE inbox (service text NOT NULL, event_id text NOT NULL, PRIMARY KEY (service, event_id));`);

// ───────────── helpers ─────────────
const laneOf = (id) => parseInt(createHash('md5').update(id).digest('hex').slice(0, 8), 16) % LANES; // same booking → same lane
const idsOnLane = (prefix, lane, count) => {
  const out = [];
  for (let i = 0; out.length < count; i++) if (laneOf(`${prefix}-${i}`) === lane) out.push(`${prefix}-${i}`);
  return out;
};
let w; // the current scenario's lanes and leases (every scenario gets fresh keys)
async function newWorld(tag, services) {
  w = { lane: (k) => `eda:lane:${run}:${tag}:lane${k}`, lease: (svc, k) => `eda:lane:${run}:${tag}:lease:${svc}:${k}` };
  for (const svc of services) for (let k = 0; k < LANES; k++) await redis.xGroupCreate(w.lane(k), svc, '0', { MKSTREAM: true }); // one group per service = its own bookmark
}
const pub = (booking, seq) => redis.xAdd(w.lane(laneOf(booking)), '*', { id: `${booking}:${seq}`, booking, seq: String(seq) });
const get = async (id) => (await pool.query('SELECT status, version, applied, applied_by FROM payments WHERE booking=$1', [id])).rows[0];
const owner = (svc, k) => redis.get(w.lease(svc, k));
let mark = Date.now(); // time zero of the current scenario
const doneAt = new Map(); // "service:booking:seq" -> ms after mark
let quiet = false;

// ───────────── fake payment provider: charges are idempotent per key ─────────────
const bump = (m, k) => m.set(k, (m.get(k) ?? 0) + 1);
const provider = { seen: new Set(), effects: new Map(), calls: new Map() }; // effects = REAL charges per booking, calls = how often we asked
async function authorize(key, booking, ms) {
  bump(provider.calls, booking);
  await sleep(ms);
  if (!provider.seen.has(key)) { // same key again → same charge, no second one
    provider.seen.add(key);
    bump(provider.effects, booking);
  }
}
const capture = (booking) => { if (!provider.effects.get(booking)) throw new Error('capture before authorize'); };

// ───────────── the service's event handler. event #1 = authorize the card, #2 = capture the money ─────────────
const slow = new Map(); // event id -> ms, used once: "this event is slow the first time"
const faults = { crashAfterProvider: null }; // "copy:event id": that copy dies after the provider call, before saving
const payments = ({ safe }) => async (d, ctx) => {
  await pool.query('INSERT INTO payments (booking) VALUES ($1) ON CONFLICT DO NOTHING', [d.booking]);
  const c = await pool.connect();
  try {
    await c.query('BEGIN');
    if (safe) {
      // layer 1, inbox: the primary key lets ONE transaction in; a second one WAITS for the first to finish, then sees the duplicate
      const inbox = await c.query(`INSERT INTO inbox (service, event_id) VALUES ('pay', $1) ON CONFLICT DO NOTHING`, [d.id]);
      if (!inbox.rowCount) {
        ctx.note(`${d.id} was already handled by someone else: skipped`);
        await c.query('COMMIT');
        return;
      }
      // layer 2, gap check: apply only the next number
      const { rows: [b] } = await c.query('SELECT version FROM payments WHERE booking=$1 FOR UPDATE', [d.booking]);
      if (d.seq <= b.version) {
        ctx.note(`${d.id} already applied: ignored`);
        await c.query('COMMIT');
        return;
      }
      if (d.seq > b.version + 1) throw new Error(`#${d.seq} arrived before #${b.version + 1}`);
    }
    const ms = slow.get(d.id) ?? 20;
    slow.delete(d.id);
    // layer 3, idempotency key: asking the provider twice with the same key charges once
    if (d.seq === 1) await authorize(safe ? `auth-${d.booking}` : randomUUID(), d.booking, ms);
    else {
      await sleep(ms);
      capture(d.booking);
    }
    if (faults.crashAfterProvider === `${ctx.name}:${d.id}`) {
      faults.crashAfterProvider = null;
      ctx.crash();
      throw new Error('process died');
    }
    const status = d.seq === 1 ? 'AUTHORIZED' : 'CAPTURED';
    await c.query(`UPDATE payments SET status=$2, version=$3::int, applied = applied || $3::int, applied_by = applied_by || $4::text WHERE booking=$1`, [d.booking, status, d.seq, ctx.name]);
    await c.query('COMMIT');
    ctx.note(`${d.id} → ${status}`);
  } catch (err) {
    await c.query('ROLLBACK').catch(() => {});
    throw err;
  } finally {
    c.release();
  }
};
const seats = async () => sleep(10); // a second service: a fast, harmless handler

// ───────────── a service copy: owns lanes through leases, one loop per owned lane ─────────────
const RENEW = `if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('pexpire', KEYS[1], ARGV[2]) else return 0 end`; // renew only if still mine
const copies = [];
function startCopy({ service, name, prefer = [], handle }) {
  const world = w;
  const copy = { name, dead: false, frozen: false, owned: new Set(), loops: new Set() };
  const say = (t) => log(name, t);
  const ctx = { name, note: (t) => !quiet && say(t), crash: () => { copy.dead = true; say('💥 crashed: no goodbye, its leases are left to expire'); } };
  const lease = (k) => world.lease(service, k);
  // asked before every event: do I still own this lane? (a copy that was cut off finds out here)
  const stillMine = async (k) => !copy.dead && (await redis.get(lease(k))) === name;

  async function laneLoop(k) {
    const c = redis.duplicate(); // own connection: a blocking read freezes a shared one
    await c.connect();
    const stream = world.lane(k);
    try {
      while (await stillMine(k)) {
        let batch = (await c.xAutoClaim(stream, service, name, CLAIM_IDLE_MS, '0-0', { COUNT: 10 })).messages.filter(Boolean); // unfinished events first (a dead or cut-off copy left them)
        if (!batch.length) {
          if ((await c.xPending(stream, service)).pending) { await sleep(50); continue; } // an unfinished event is ahead of everything new: wait for it
          batch = ((await c.xReadGroup(service, name, { key: stream, id: '>' }, { COUNT: 1, BLOCK: 100 }))?.[0].messages ?? []).filter(Boolean);
        }
        for (const m of batch) {
          if (!(await stillMine(k))) break;
          const d = { id: m.message.id, booking: m.message.booking, seq: Number(m.message.seq) };
          try {
            await handle(d, ctx);
            await c.xAck(stream, service, m.id);
            doneAt.set(`${service}:${d.id}`, Date.now() - mark);
          } catch (err) {
            if (!copy.dead) say(`${d.id} not applied (${err.message}): stays pending, tried again`);
          }
        }
      }
    } finally {
      copy.owned.delete(k);
      if (!copy.dead) say(`left lane ${k}: it is not mine any more`);
      await c.quit();
    }
  }

  const control = (async () => {
    const freeSince = new Map();
    while (!copy.dead) {
      if (!copy.frozen) { // frozen = cannot reach Redis (partition, long pause): no renewals, no new lanes
        try {
          for (let k = 0; k < LANES; k++) {
            if (copy.owned.has(k)) {
              if (!(await redis.eval(RENEW, { keys: [lease(k)], arguments: [name, String(LEASE_TTL_MS)] }))) { copy.owned.delete(k); say(`lost lane ${k}`); }
              continue;
            }
            if (await redis.exists(lease(k))) { freeSince.delete(k); continue; }
            if (!freeSince.has(k)) freeSince.set(k, Date.now());
            if (!prefer.includes(k) && Date.now() - freeSince.get(k) < GRACE_MS) continue; // favourites at once, others only if left free for a while
            if (await redis.set(lease(k), name, { NX: true, PX: LEASE_TTL_MS })) {
              copy.owned.add(k);
              freeSince.delete(k);
              say(`took lane ${k}`);
              const p = laneLoop(k).catch((err) => say(`lane ${k} error: ${err.message}`));
              copy.loops.add(p);
              p.finally(() => copy.loops.delete(p));
            }
          }
        } catch (err) {
          say(`control error: ${err.message}`);
        }
      }
      await sleep(TICK_MS);
    }
  })();
  copy.stop = async () => { copy.dead = true; await control; await Promise.all(copy.loops); };
  copies.push(copy);
  return copy;
}
const stopCopies = async () => { await Promise.all(copies.splice(0).map((c) => c.stop())); slow.clear(); };
const waitOwned = (svc) => until(async () => (await Promise.all([0, 1, 2, 3].map((k) => owner(svc, k)))).every(Boolean), `all lanes of ${svc} owned`);
const versionIs = (id, v) => async () => (await get(id))?.version === v;

try {
  step(1, 'SPLIT: two copies of Payments, four lanes. Each lane gets exactly one owner');
  await newWorld('s1', ['pay']);
  quiet = true;
  startCopy({ service: 'pay', name: 'A', prefer: [0, 1], handle: payments({ safe: true }) });
  startCopy({ service: 'pay', name: 'B', prefer: [2, 3], handle: payments({ safe: true }) });
  await waitOwned('pay');
  const owners = await Promise.all([0, 1, 2, 3].map((k) => owner('pay', k)));
  log('lanes', owners.map((o, k) => `lane ${k} → ${o}`).join('   '));
  assert.deepEqual(owners, ['A', 'A', 'B', 'B']);
  const ids = [0, 1, 2, 3].flatMap((k) => idsOnLane('s1', k, 2)); // 8 bookings, 2 per lane
  mark = Date.now();
  for (const seq of [1, 2]) for (const id of ids) await pub(id, seq); // interleaved across bookings
  await until(async () => Number((await pool.query(`SELECT count(*) FROM payments WHERE booking LIKE 's1-%' AND version = 2`)).rows[0].count) === ids.length, 'all 8 bookings');
  for (const id of ids) {
    const lane = laneOf(id);
    const b = await get(id);
    assert.deepEqual(b.applied, [1, 2], `${id} out of order`);
    assert.deepEqual(b.applied_by, [owners[lane], owners[lane]], `${id} was handled by a copy that does not own lane ${lane}`);
    assert.equal(provider.effects.get(id), 1);
  }
  log('result', `8 bookings × 2 events: all in order, each handled only by the owner of its lane, each charged once (${provider.calls.size} bookings, ${[...provider.calls.values()].reduce((a, b) => a + b)} provider calls)`);
  quiet = false;
  await stopCopies();

  step(2, 'SLOW BUT ALIVE: event x#1 takes 1000ms. The copy keeps renewing its lease, so nobody steals the lane');
  await newWorld('s2', ['pay', 'seats']);
  startCopy({ service: 'pay', name: 'A', prefer: [0, 1], handle: payments({ safe: true }) });
  startCopy({ service: 'pay', name: 'B', prefer: [2, 3], handle: payments({ safe: true }) });
  startCopy({ service: 'seats', name: 'S', prefer: [0, 1, 2, 3], handle: seats }); // a different service on the SAME lanes: its own bookmark
  await waitOwned('pay');
  await waitOwned('seats');
  const [x, z] = idsOnLane('s2', 0, 2); // both on lane 0 (owner A)
  const [y] = idsOnLane('s2', 2, 1); // lane 2 (owner B)
  slow.set(`${x}:1`, 1000);
  mark = Date.now();
  await pub(x, 1);
  await pub(x, 2);
  await pub(z, 1); // innocent: shares the lane with x
  await pub(y, 1); // other lane
  const need = [`pay:${x}:1`, `pay:${x}:2`, `pay:${z}:1`, `pay:${y}:1`, `seats:${z}:1`];
  await until(() => need.every((k) => doneAt.has(k)), 'all events');
  log('timing', `Payments: ${y} (other lane) after ${doneAt.get(`pay:${y}:1`)}ms | ${x}#1 after ${doneAt.get(`pay:${x}:1`)}ms, ${x}#2 after ${doneAt.get(`pay:${x}:2`)}ms, ${z} (bystander) after ${doneAt.get(`pay:${z}:1`)}ms`);
  log('timing', `Seats service handled the same bystander ${z} after only ${doneAt.get(`seats:${z}:1`)}ms: it has its own bookmark`);
  assert.ok(doneAt.get(`pay:${y}:1`) < 400); // other lane: not affected
  assert.ok(doneAt.get(`pay:${z}:1`) > 900); // same lane: waited for the slow event
  assert.ok(doneAt.get(`pay:${x}:1`) <= doneAt.get(`pay:${x}:2`) && doneAt.get(`pay:${x}:2`) <= doneAt.get(`pay:${z}:1`)); // and the order held
  assert.ok(doneAt.get(`seats:${z}:1`) < 400); // another service: not affected
  assert.equal(await owner('pay', 0), 'A'); // never stolen
  for (const id of [x, z]) assert.deepEqual((await get(id)).applied_by, id === x ? ['A', 'A'] : ['A']);
  assert.equal(provider.calls.get(x), 1);
  await stopCopies();

  step(3, 'CRASH: copy A dies after the provider charged x but before it saved. Copy B takes the lane over');
  await newWorld('s3', ['pay']);
  startCopy({ service: 'pay', name: 'A', prefer: [0, 1], handle: payments({ safe: true }) });
  startCopy({ service: 'pay', name: 'B', prefer: [2, 3], handle: payments({ safe: true }) });
  await waitOwned('pay');
  const [x3, z3] = idsOnLane('s3', 0, 2);
  const [y3] = idsOnLane('s3', 2, 1);
  faults.crashAfterProvider = `A:${x3}:1`;
  mark = Date.now();
  for (const seq of [1, 2]) for (const id of [x3, z3, y3]) await pub(id, seq);
  await until(async () => (await versionIs(x3, 2)()) && (await versionIs(z3, 2)()) && (await versionIs(y3, 2)()), 'all bookings');
  const b3 = await get(x3);
  log('result', `${x3} #1 finished after ${doneAt.get(`pay:${x3}:1`)}ms (the lease had to expire first), lane 0 owner is now ${await owner('pay', 0)}`);
  log('result', `provider was asked ${provider.calls.get(x3)} times for ${x3} but charged ${provider.effects.get(x3)} time(s): the idempotency key did its job`);
  assert.equal(await owner('pay', 0), 'B');
  assert.deepEqual(b3.applied, [1, 2]);
  assert.deepEqual(b3.applied_by, ['B', 'B']);
  assert.deepEqual((await get(z3)).applied, [1, 2]); // the events behind the crashed one stayed in order
  assert.equal(provider.calls.get(x3), 2);
  assert.equal(provider.effects.get(x3), 1);
  assert.ok(doneAt.get(`pay:${y3}:2`) < 500); // the other lane never noticed
  await stopCopies();

  for (const safe of [false, true]) {
    step(safe ? '4b' : '4a', `LOST LEASE, ${safe ? 'WITH' : 'WITHOUT'} protection: A is slow (1600ms) and cut off from Redis, B takes the lane and picks up the SAME event`);
    await newWorld(safe ? 's4s' : 's4u', ['pay']);
    const A = startCopy({ service: 'pay', name: 'A', prefer: [0, 1], handle: payments({ safe }) });
    startCopy({ service: 'pay', name: 'B', prefer: [2, 3], handle: payments({ safe }) });
    await waitOwned('pay');
    const [x4, z4] = idsOnLane(safe ? 's4s' : 's4u', 0, 2);
    slow.set(`${x4}:1`, 1600);
    mark = Date.now();
    for (const [id, seq] of [[x4, 1], [x4, 2], [z4, 1]]) await pub(id, seq);
    await until(() => provider.calls.get(x4) === 1, 'A to call the provider');
    A.frozen = true;
    log('freeze', 'A can no longer reach Redis: lease renewals stop. A keeps working, it does not know yet');
    if (!safe) {
      await until(async () => (await get(x4))?.applied.length === 3, 'A to finish late');
      const b = await get(x4);
      log('result', `${x4}: events took effect as ${JSON.stringify(b.applied)}, final status ${b.status} (the truth is CAPTURED), real charges: ${provider.effects.get(x4)}`);
      assert.equal(provider.effects.get(x4), 2); // customer charged twice
      assert.deepEqual(b.applied, [1, 2, 1]); // the late copy overwrote newer data
      assert.equal(b.status, 'AUTHORIZED');
    } else {
      await until(async () => (await versionIs(x4, 2)()) && (await versionIs(z4, 1)()), 'B to finish');
      await until(() => !A.owned.has(0), 'A to leave the lane');
      const b = await get(x4);
      log('result', `${x4}: applied ${JSON.stringify(b.applied)} by ${JSON.stringify(b.applied_by)}, status ${b.status}, real charges: ${provider.effects.get(x4)}, provider calls: ${provider.calls.get(x4)}`);
      assert.deepEqual(b.applied, [1, 2]);
      assert.deepEqual(b.applied_by, ['A', 'B']); // A finished #1, B waited for it, saw the duplicate, then did #2
      assert.equal(b.status, 'CAPTURED');
      assert.equal(provider.effects.get(x4), 1);
      assert.equal(provider.calls.get(x4), 1); // B never even called the provider
      assert.deepEqual((await get(z4)).applied_by, ['B']);
      assert.equal(await owner('pay', 0), 'B');
    }
    await stopCopies();
  }

  console.log('\nall checks passed');
} finally {
  await stopCopies();
  await pool.end();
  await admin.query(`DROP SCHEMA ${SCHEMA} CASCADE`);
  const keys = await redis.keys(`eda:lane:${run}:*`);
  if (keys.length) await redis.del(keys);
  await Promise.all([admin.end(), redis.quit()]);
}
