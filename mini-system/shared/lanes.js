// The messaging machinery every service shares. A service starts with startService(); this file does the rest:
//   LEASES       one copy of a service reads a lane at a time. The owner holds a lease (a Redis key with a short TTL) and keeps renewing it.
//                A copy takes its favourite lanes at once and other lanes only after they sat free for GRACE_MS (that is the takeover).
//   LANE LOOP    claim unfinished events first, read nothing new while one is unfinished (order!), then read the next event.
//   INBOX        the event is handled inside ONE transaction that also records its id: a repeat is recognised and skipped.
//   RELAY        the owner of a lane publishes that lane's outbox rows to Redis, in id order (no SKIP LOCKED: it would reorder).
//   RETRIES      a failing handler rolls back; the event stays pending and is claimed again; after MAX_ATTEMPTS it goes to the dead-letter stream.
// The saga logic itself is NOT here: it lives in the service files, as handlers.
import { createClient } from 'redis';
import { CLAIM_IDLE_MS, DEAD_KEY, GRACE_MS, LANES, LEASE_TTL_MS, MAX_ATTEMPTS, REDIS_URL, TICK_MS, laneKey, leaseKey } from './config.js';

const RENEW = `if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('pexpire', KEYS[1], ARGV[2]) else return 0 end`; // renew only if still mine
const RELEASE = `if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end`;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const quiet = process.env.NODE_TEST_CONTEXT && !process.env.MINI_VERBOSE; // `node --test` output stays readable

/**
 * @param {object} o
 * @param {string} o.name        service name = consumer group = lease namespace
 * @param {string} o.copy        this copy's label ('A', 'B', ...)
 * @param {object} o.db          from openDb(): its outbox and inbox are used here
 * @param {number[]} [o.prefer]  lanes this copy takes at once
 * @param {Record<string, (c, emit, data, msg, ctx) => Promise<void>>} o.handlers  by message type; '*' = any type without its own handler
 */
export async function startService({ name, copy, db, prefer = [], handlers }) {
  const consumer = `${name}-${copy}`;
  const say = (text) => !quiet && console.log(`  ${consumer.padEnd(14)} ${text}`);
  const redis = createClient({ url: REDIS_URL });
  await redis.connect();
  for (let k = 0; k < LANES; k++) {
    await redis.xGroupCreate(laneKey(k), name, '0', { MKSTREAM: true }).catch((e) => { if (!/BUSYGROUP/.test(e.message)) throw e; }); // my own bookmark on every lane
  }

  let running = true;
  const owned = new Set();
  const generation = new Map(); // lane -> token of the CURRENT ownership; loops started under an older token stop (a lost-then-retaken lease must not leave two loops on one lane)
  const loops = new Set();
  const lastError = new Map(); // stream entry id -> why the last attempt failed (for the dead-letter reason)
  // asked before every event: do I still own this lane, and is this loop the one started for the current ownership? (a copy that was cut off finds out here)
  const stillMine = async (k, token) => running && generation.get(k) === token && (await redis.get(leaseKey(name, k))) === consumer;
  const release = (k, token) => { if (generation.get(k) === token) { generation.delete(k); owned.delete(k); } };

  async function deadLetter(c, stream, k, m, reason) {
    await c.xAdd(DEAD_KEY, '*', { ...m.message, service: name, lane: String(k), reason });
    await c.xAck(stream, name, m.id);
    lastError.delete(m.id);
    say(`🚨 ${m.message.type} ${m.message.key} → dead-letter (${reason})`);
  }

  async function handle(c, stream, k, m) {
    const { id, type, key } = m.message;
    const handler = handlers[type] ?? handlers['*'];
    if (!handler) return c.xAck(stream, name, m.id); // not for me: every service group sees every message
    let data;
    try {
      data = JSON.parse(m.message.data);
    } catch {
      return deadLetter(c, stream, k, m, 'unreadable data'); // retrying can never fix it
    }
    const [info] = await c.xPendingRange(stream, name, m.id, m.id, 1);
    if (!info) return; // someone else already finished and acked it
    if (info.deliveriesCounter > MAX_ATTEMPTS) return deadLetter(c, stream, k, m, `gave up after ${MAX_ATTEMPTS} attempts: ${lastError.get(m.id) ?? 'failed repeatedly'}`);
    const afters = [];
    try {
      await db.tx(async (cl, emit) => {
        const first = await cl.query('INSERT INTO inbox (event_id) VALUES ($1) ON CONFLICT DO NOTHING', [id]); // a second transaction on the same id WAITS here, then sees the repeat
        if (first.rowCount === 0) { say(`${type} ${key} already handled: skipped`); return; }
        await handler(cl, emit, data, { id, type, key }, { after: (fn) => afters.push(fn), redis, copy });
      });
    } catch (err) {
      lastError.set(m.id, err.message);
      return say(`${type} ${key} failed (attempt ${info.deliveriesCounter}): ${err.message}. Rolled back, stays pending, tried again`);
    }
    for (const fn of afters) { try { fn(); } catch (err) { say(`after-commit hook failed: ${err.message}`); } }
    await c.xAck(stream, name, m.id);
    lastError.delete(m.id);
  }

  async function laneLoop(k, token) {
    const c = redis.duplicate(); // own connection: a blocking read freezes a shared one
    await c.connect();
    const stream = laneKey(k);
    try {
      while (await stillMine(k, token)) {
        try {
          let batch = (await c.xAutoClaim(stream, name, consumer, CLAIM_IDLE_MS, '0-0', { COUNT: 10 })).messages.filter(Boolean); // unfinished events first
          if (!batch.length) {
            if ((await c.xPending(stream, name)).pending) { await sleep(50); continue; } // an unfinished event is ahead of everything new: wait for it
            batch = ((await c.xReadGroup(name, consumer, { key: stream, id: '>' }, { COUNT: 1, BLOCK: 100 }))?.[0].messages ?? []).filter(Boolean);
          }
          for (const m of batch) {
            if (!(await stillMine(k, token))) break;
            await handle(c, stream, k, m);
          }
        } catch (err) {
          if (running) { say(`lane ${k} error: ${err.message}`); await sleep(100); }
        }
      }
    } finally {
      release(k, token);
      await c.quit().catch(() => {});
    }
  }

  // Publishes the outbox rows of lane k. Only the lane's owner does this, so rows go out in id order.
  async function relayLoop(k, token) {
    while (await stillMine(k, token)) {
      try {
        await db.tx(async (cl) => {
          const { rows } = await cl.query('SELECT id, event_id, type, key, data FROM outbox WHERE lane = $1 AND published_at IS NULL ORDER BY id LIMIT 50 FOR UPDATE', [k]);
          for (const r of rows) {
            await redis.xAdd(laneKey(k), '*', { id: r.event_id, type: r.type, key: r.key, data: JSON.stringify(r.data) });
            await cl.query('UPDATE outbox SET published_at = now() WHERE id = $1', [r.id]);
          }
        });
      } catch (err) {
        if (running) say(`relay lane ${k} error: ${err.message}`);
      }
      await sleep(50);
    }
  }

  const track = (p) => { loops.add(p); p.finally(() => loops.delete(p)); };
  const freeSince = new Map();
  const control = (async () => {
    while (running) {
      try {
        for (let k = 0; k < LANES && running; k++) {
          if (owned.has(k)) {
            if (!(await redis.eval(RENEW, { keys: [leaseKey(name, k)], arguments: [consumer, String(LEASE_TTL_MS)] }))) { owned.delete(k); generation.delete(k); say(`lost lane ${k}`); }
            continue;
          }
          if (await redis.exists(leaseKey(name, k))) { freeSince.delete(k); continue; }
          if (!freeSince.has(k)) freeSince.set(k, Date.now());
          if (!prefer.includes(k) && Date.now() - freeSince.get(k) < GRACE_MS) continue; // favourites at once, other lanes only if left free for a while
          if (await redis.set(leaseKey(name, k), consumer, { NX: true, PX: LEASE_TTL_MS })) {
            const token = {};
            generation.set(k, token);
            owned.add(k);
            freeSince.delete(k);
            say(`took lane ${k}`);
            track(laneLoop(k, token).catch((err) => say(`lane ${k} stopped: ${err.message}`)));
            track(relayLoop(k, token));
          }
        }
      } catch (err) {
        if (running) say(`control error: ${err.message}`);
      }
      await sleep(TICK_MS);
    }
  })();

  let closing;
  const shutdown = (release) => closing ??= (async () => { // runs once, however often it is asked (Ctrl+C reaches a child twice: from the terminal and from the launcher)
    running = false;
    await control;
    await Promise.all(loops);
    if (release) for (let k = 0; k < LANES; k++) await redis.eval(RELEASE, { keys: [leaseKey(name, k)], arguments: [consumer] }); // only deletes leases that are still mine
    await redis.quit();
  })();
  return {
    redis,
    owned: () => [...owned].sort((a, b) => a - b),
    stop: () => shutdown(true), // graceful: the lanes are free at once
    crash: () => shutdown(false), // simulated death: the leases are left to expire
  };
}
