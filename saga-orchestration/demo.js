// Saga, ORCHESTRATION version: one coordinator holds the whole flow; the other services only obey commands.
// Needs Postgres on localhost:5433 and Redis on localhost:6380 (see ../outbox/demo.js). Run: node demo.js
// Compare with ../saga-choreography: same booking, same failures, different shape.
//
//                       ┌───────────────────────── ORCHESTRATOR ─────────────────────────┐
//   FLOW (one place)    │ seats.hold → payments.charge → tickets.issue → booking.confirmed │
//   UNDO (one place)    │ undo whatever might be done, newest first: tickets.void → payments.refund → seats.release │
//                       └──────────────────────────────────────────────────────────────────┘
//   seats / payments / tickets know NOTHING about each other. They take a command and send back a reply:
//   commands: seats.hold  seats.release  payments.charge  payments.refund  tickets.issue  tickets.void
//   replies : seats.held/rejected/released   payment.succeeded/failed/refunded   ticket.issued/failed/voided
//
// The saga's progress lives in ONE table (sagas). Its `stack` lists the steps that MAY be done (command sent, not yet undone).
// Undo = pop the stack one step at a time. A step that is still in flight counts as "maybe done", so it is undone too.
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import pg from 'pg';
import { createClient } from 'redis';

const run = randomUUID().slice(0, 6);
const STREAM = `eda:orch:${run}:events`;
const DEAD = `eda:orch:${run}:dead-letter`;
const CLAIM_IDLE_MS = 300; // an event untouched this long is treated as abandoned and re-given to a worker
const MAX_ATTEMPTS = 3;
const TIMEOUT_MS = 2500; // a saga still RUNNING after this long is cancelled (my own addition: the saga sources don't cover timeouts)
const DB_URL = process.env.DATABASE_URL ?? 'postgres://postgres:eda-demo@localhost:5433/postgres';

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const log = (who, text) => console.log(`  ${who.padEnd(16)} ${text}`);
const step = (n, t) => console.log(`\n── ${n}. ${t} ──`);
const until = async (cond, what) => {
  for (let i = 0; i < 200; i++) {
    if (await cond()) return;
    await sleep(50);
  }
  throw new Error(`timed out waiting for: ${what}`);
};
class Crash extends Error {}

const redis = createClient({ url: process.env.REDIS_URL ?? 'redis://localhost:6380' });
const admin = new pg.Client({ connectionString: DB_URL });
await Promise.all([redis.connect(), admin.connect()]);

// ───────────── things that go wrong on purpose ─────────────
const faults = {
  ticketFails: new Set(), // booking ids whose ticket cannot be issued (business failure)
  refundFailures: new Map(), // booking id -> how many refund attempts the provider rejects (Infinity = down for good)
  crashBeforeCommit: new Set(), // "type:bookingId": the worker dies after doing the work but before COMMIT
  crashAfterCommit: new Set(), // "type:bookingId": the worker dies after COMMIT but before ack
};

// ───────────── fake payment provider with idempotency keys ─────────────
const provider = {
  saved: new Map(), // key -> saved result of the first call
  refunded: new Map(), // key -> amount
  calls: {}, // key -> how many times we called
  charge(key, { bookingId, amount, card }) {
    this.calls[key] = (this.calls[key] ?? 0) + 1;
    if (!this.saved.has(key)) this.saved.set(key, card === 'declined' ? { ok: false, reason: 'card declined' } : { ok: true, bookingId, amount });
    return this.saved.get(key); // same key again = same answer, no second charge
  },
  refund(key, bookingId, amount) {
    this.calls[key] = (this.calls[key] ?? 0) + 1;
    const left = faults.refundFailures.get(bookingId) ?? 0;
    if (left > 0) {
      faults.refundFailures.set(bookingId, left - 1);
      throw new Error('payment provider unavailable');
    }
    this.refunded.set(key, amount);
  },
  net: (id) => (provider.saved.get(`charge-${id}`)?.ok ? provider.saved.get(`charge-${id}`).amount : 0) - (provider.refunded.get(`refund-${id}`) ?? 0),
};

// ───────────── a service = its own database + outbox + inbox + relay + workers (same as the choreography demo) ─────────────
const COMMON_DDL = `
  CREATE TABLE outbox (id bigserial PRIMARY KEY, event_id uuid NOT NULL DEFAULT gen_random_uuid(), type text NOT NULL, data jsonb NOT NULL, published_at timestamptz);
  CREATE TABLE processed_events (event_id uuid PRIMARY KEY); -- the inbox`;

const loops = [];
const workers = [];
const dupes = {}; // service -> how many duplicate deliveries its inbox turned away

async function createService(name, ddl, handlers) {
  const schema = `orch_${run}_${name}`;
  await admin.query(`CREATE SCHEMA ${schema}`);
  const pool = new pg.Pool({ connectionString: DB_URL, options: `-c search_path=${schema}`, max: 6 });
  await pool.query(`${COMMON_DDL}\n${ddl}`);
  await redis.xGroupCreate(STREAM, name, '0', { MKSTREAM: true }).catch((e) => { if (!/BUSYGROUP/.test(e.message)) throw e; });
  dupes[name] = 0;
  return { name, schema, pool, handlers };
}

// One local transaction. emit() writes to the OUTBOX inside it: the change and the message are saved together or not at all.
async function tx(svc, fn) {
  const c = await svc.pool.connect();
  try {
    await c.query('BEGIN');
    const emit = (type, data) => c.query('INSERT INTO outbox (type, data) VALUES ($1, $2)', [type, JSON.stringify(data)]);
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

// Handle one message. The inbox marker and the effect are ONE transaction: a repeat is recognised and ignored.
function consume(svc, who, type, d, eventId) {
  return tx(svc, async (c, emit) => {
    const first = await c.query('INSERT INTO processed_events VALUES ($1) ON CONFLICT DO NOTHING', [eventId]);
    if (first.rowCount === 0) {
      dupes[svc.name]++;
      log(who, `already handled ${eventId.slice(0, 8)} (${type} ${d.bookingId}), ignoring the repeat`);
      return 'duplicate';
    }
    log(who, `← ${type} ${d.bookingId}`);
    await svc.handlers[type](c, emit, d);
    if (faults.crashBeforeCommit.delete(`${type}:${d.bookingId}`)) throw new Crash(); // work done, never committed
    return 'done';
  });
}

function startRelay(svc) {
  loop(`${svc.name}-relay`, () =>
    tx(svc, async (c) => {
      const { rows } = await c.query('SELECT id, event_id, type, data FROM outbox WHERE published_at IS NULL ORDER BY id LIMIT 50 FOR UPDATE SKIP LOCKED');
      for (const r of rows) {
        await redis.xAdd(STREAM, '*', { eventId: r.event_id, type: r.type, data: JSON.stringify(r.data) });
        await c.query('UPDATE outbox SET published_at = now() WHERE id = $1', [r.id]);
        log(`${svc.name}-relay`, `→ ${r.type} ${r.data.bookingId}`);
      }
    }), 50);
}

function loop(name, fn, everyMs) {
  let on = true;
  const p = (async () => {
    while (on) {
      try {
        await fn();
      } catch (err) {
        log(name, `error: ${err.message}`);
      }
      await sleep(everyMs);
    }
  })();
  loops.push(async () => { on = false; await p; });
}

let respawn = 0;
function startWorker(svc, name) {
  const conn = redis.duplicate(); // own connection: a blocking read would freeze a shared one
  let running = true;

  const deadLetter = async (m, why) => {
    await conn.xAdd(DEAD, '*', { ...m.message, group: svc.name });
    await conn.xAck(STREAM, svc.name, m.id);
    log(name, `🚨 ALERT: ${why} → dead-letter stream, a human must look`);
  };

  async function process(m) {
    const { type, eventId } = m.message;
    if (!svc.handlers[type]) return conn.xAck(STREAM, svc.name, m.id); // not for me; each group sees every message
    const [info] = await conn.xPendingRange(STREAM, svc.name, m.id, m.id, 1);
    if (!info) return; // another copy already finished and acked it while this one was busy
    let d;
    try {
      d = JSON.parse(m.message.data);
    } catch {
      return deadLetter(m, `unreadable ${type} message (not JSON); retrying can never fix it`); // poison: straight to dead-letter
    }
    if (info.deliveriesCounter > MAX_ATTEMPTS) return deadLetter(m, `gave up on ${type} ${d.bookingId} after ${MAX_ATTEMPTS} attempts`);
    try {
      const result = await consume(svc, name, type, d, eventId);
      if (result === 'done' && faults.crashAfterCommit.delete(`${type}:${d.bookingId}`)) throw new Crash(); // committed, ack never sent
      await conn.xAck(STREAM, svc.name, m.id);
    } catch (err) {
      if (!(err instanceof Crash)) return log(name, `failed (attempt ${info.deliveriesCounter}): ${err.message}. Rolled back, stays pending, will be retried`);
      running = false;
      log(name, '💥 CRASHED, and a fresh copy is started');
      setTimeout(() => workers.push(startWorker(svc, `${svc.name}-${++respawn + 2}`)), 100);
    }
  }

  const done = (async () => {
    await conn.connect();
    while (running) {
      // handle claimed messages RIGHT AWAY: waiting in the blocking read would let their idle clock run out and another copy steal them
      const stuck = (await conn.xAutoClaim(STREAM, svc.name, name, CLAIM_IDLE_MS, '0-0', { COUNT: 10 })).messages;
      for (const m of stuck.filter(Boolean)) if (running) await process(m);
      const res = await conn.xReadGroup(svc.name, name, { key: STREAM, id: '>' }, { COUNT: 10, BLOCK: 200 });
      for (const m of (res?.[0].messages ?? []).filter(Boolean)) if (running) await process(m);
    }
    await conn.quit();
  })();
  return { svc: svc.name, stop: async () => { running = false; await done; } };
}
const stopWorkers = (svcName) => Promise.all(workers.filter((w) => w.svc === svcName).map((w) => w.stop()));
const row = async (c, sql, args) => (await c.query(sql, args)).rows[0];

// ───────────── the three PARTICIPANTS: dumb on purpose. Command in, reply out. No knowledge of the flow. ─────────────

// SEATS: seats.hold / seats.release. holds.status HELD | RELEASED | REJECTED (a RELEASED row also serves as a tombstone).
const releaseSeats = async (c, emit, d) => {
  const held = await row(c, `UPDATE holds SET status='RELEASED' WHERE booking_id=$1 AND status='HELD' RETURNING seats`, [d.bookingId]);
  if (held) await c.query('UPDATE inventory SET available = available + $1', [held.seats]);
  else await c.query(`INSERT INTO holds VALUES ($1, 0, 'RELEASED') ON CONFLICT DO NOTHING`, [d.bookingId]);
  await emit('seats.released', { bookingId: d.bookingId }); // always replies, so the orchestrator can move on
};
const seats = await createService('seats', `
  CREATE TABLE inventory (available int NOT NULL CHECK (available >= 0));
  INSERT INTO inventory VALUES (10);
  CREATE TABLE holds (booking_id text PRIMARY KEY, seats int NOT NULL, status text NOT NULL);`, {
  'seats.hold': async (c, emit, d) => {
    if (await row(c, 'SELECT 1 FROM holds WHERE booking_id=$1', [d.bookingId])) return; // already decided (maybe released first)
    const ok = await row(c, 'UPDATE inventory SET available = available - $1 WHERE available >= $1 RETURNING available', [d.seats]);
    if (!ok) {
      await c.query(`INSERT INTO holds VALUES ($1, $2, 'REJECTED')`, [d.bookingId, d.seats]);
      return emit('seats.rejected', { bookingId: d.bookingId, reason: 'sold out' });
    }
    await c.query(`INSERT INTO holds VALUES ($1, $2, 'HELD')`, [d.bookingId, d.seats]);
    await emit('seats.held', { bookingId: d.bookingId });
  },
  'seats.release': releaseSeats,
});

// PAYMENTS: payments.charge / payments.refund. charges.status CHARGED | REFUNDED | FAILED | CANCELLED (cancelled = tombstone).
const payments = await createService('payments', `CREATE TABLE charges (booking_id text PRIMARY KEY, amount int NOT NULL, status text NOT NULL);`, {
  'payments.charge': async (c, emit, d) => {
    if (await row(c, 'SELECT 1 FROM charges WHERE booking_id=$1', [d.bookingId])) return; // refunded/cancelled before we got here
    const res = provider.charge(`charge-${d.bookingId}`, d); // idempotency key from the booking id: a retry can't charge twice
    if (!res.ok) {
      await c.query(`INSERT INTO charges VALUES ($1, $2, 'FAILED')`, [d.bookingId, d.amount]);
      return emit('payment.failed', { bookingId: d.bookingId, reason: res.reason });
    }
    await c.query(`INSERT INTO charges VALUES ($1, $2, 'CHARGED')`, [d.bookingId, d.amount]);
    await emit('payment.succeeded', { bookingId: d.bookingId });
  },
  'payments.refund': async (c, emit, d) => {
    const ch = await row(c, 'SELECT status, amount FROM charges WHERE booking_id=$1', [d.bookingId]);
    if (ch?.status === 'CHARGED') {
      provider.refund(`refund-${d.bookingId}`, d.bookingId, ch.amount); // may throw: transaction rolls back, message is retried
      await c.query(`UPDATE charges SET status='REFUNDED' WHERE booking_id=$1`, [d.bookingId]);
    } else if (!ch) await c.query(`INSERT INTO charges VALUES ($1, 0, 'CANCELLED')`, [d.bookingId]); // nothing charged yet: never charge later
    await emit('payment.refunded', { bookingId: d.bookingId }); // always replies, even if there was nothing to refund
  },
});

// TICKETS: tickets.issue / tickets.void. tickets.status ISSUED | VOIDED | FAILED | CANCELLED.
const tickets = await createService('tickets', `CREATE TABLE tickets (booking_id text PRIMARY KEY, status text NOT NULL);`, {
  'tickets.issue': async (c, emit, d) => {
    if (await row(c, 'SELECT 1 FROM tickets WHERE booking_id=$1', [d.bookingId])) return;
    if (faults.ticketFails.has(d.bookingId)) {
      await c.query(`INSERT INTO tickets VALUES ($1, 'FAILED')`, [d.bookingId]);
      return emit('ticket.failed', { bookingId: d.bookingId, reason: 'ticket printer jammed' });
    }
    await c.query(`INSERT INTO tickets VALUES ($1, 'ISSUED')`, [d.bookingId]);
    await emit('ticket.issued', { bookingId: d.bookingId });
  },
  'tickets.void': async (c, emit, d) => {
    const t = await row(c, 'SELECT status FROM tickets WHERE booking_id=$1', [d.bookingId]);
    if (!t) await c.query(`INSERT INTO tickets VALUES ($1, 'CANCELLED')`, [d.bookingId]);
    else if (t.status === 'ISSUED') await c.query(`UPDATE tickets SET status='VOIDED' WHERE booking_id=$1`, [d.bookingId]);
    await emit('ticket.voided', { bookingId: d.bookingId });
  },
});

// ───────────── the ORCHESTRATOR: the ONLY place that knows the flow ─────────────
const FLOW = [ // the whole workflow, in order, with its undo. Adding a step = adding one line here.
  { step: 'seats', do: 'seats.hold', undo: 'seats.release' },
  { step: 'payment', do: 'payments.charge', undo: 'payments.refund' },
  { step: 'ticket', do: 'tickets.issue', undo: 'tickets.void' },
];
const REPLIES = { // which reply means what, for which step
  'seats.held': ['seats', 'ok'], 'seats.rejected': ['seats', 'fail'], 'seats.released': ['seats', 'undone'],
  'payment.succeeded': ['payment', 'ok'], 'payment.failed': ['payment', 'fail'], 'payment.refunded': ['payment', 'undone'],
  'ticket.issued': ['ticket', 'ok'], 'ticket.failed': ['ticket', 'fail'], 'ticket.voided': ['ticket', 'undone'],
};
const stepOf = (name) => FLOW.find((f) => f.step === name);

const onReply = (type) => async (c, emit, d) => {
  const [stepName, kind] = REPLIES[type];
  // FOR UPDATE: the saga row is the referee. The timeout sweep and a reply can never change it at the same time.
  const s = await row(c, 'SELECT id, status, stack, request FROM sagas WHERE id=$1 FOR UPDATE', [d.bookingId]);
  if (!s) return;
  const stack = [...s.stack];
  const save = (status, reason) => c.query('UPDATE sagas SET status=$2, stack=$3::text[], reason=COALESCE($4, reason) WHERE id=$1', [s.id, status, stack, reason ?? null]);
  const send = (cmd) => emit(cmd, { bookingId: s.id, ...s.request });
  const startUndo = async (reason) => { // undo the newest maybe-done step first
    await save('COMPENSATING', reason);
    await send(stepOf(stack.at(-1)).undo);
  };

  if (s.status === 'RUNNING') {
    if (stack.at(-1) !== stepName || kind === 'undone') return log('orchestrator', `ignoring stale ${type} for ${s.id}`);
    if (kind === 'ok') {
      const next = FLOW[FLOW.findIndex((f) => f.step === stepName) + 1];
      if (next) {
        stack.push(next.step);
        await save('RUNNING');
        return send(next.do);
      }
      await save('COMPLETED');
      return emit('booking.confirmed', { bookingId: s.id });
    }
    stack.pop(); // the step failed, so it did NOT happen: nothing to undo for it
    if (!stack.length) {
      await save('REJECTED', d.reason);
      return emit('booking.rejected', { bookingId: s.id, reason: d.reason });
    }
    return startUndo(d.reason);
  }
  if (s.status === 'COMPENSATING') {
    if (kind !== 'undone' || stack.at(-1) !== stepName) return log('orchestrator', `${s.id} is being cancelled, ignoring late ${type}`);
    stack.pop();
    if (stack.length) return startUndo();
    await save('CANCELLED');
    return emit('booking.cancelled', { bookingId: s.id });
  }
  // COMPLETED / REJECTED / CANCELLED: finished, nothing to do
};
const saga = await createService('orchestrator', `
  CREATE TABLE sagas (id text PRIMARY KEY, status text NOT NULL, stack text[] NOT NULL, reason text, request jsonb NOT NULL, deadline timestamptz NOT NULL);`,
Object.fromEntries(Object.keys(REPLIES).map((t) => [t, onReply(t)])));

// the customer-facing API: saves the saga AND its first command in one transaction (outbox)
const book = (id, { seats: n = 2, amount = 100, card = 'ok' } = {}) =>
  tx(saga, async (c, emit) => {
    const request = { seats: n, amount, card };
    await c.query(`INSERT INTO sagas (id, status, stack, request, deadline) VALUES ($1, 'RUNNING', $2::text[], $3, now() + $4 * interval '1 millisecond')`,
      [id, [FLOW[0].step], JSON.stringify(request), TIMEOUT_MS]);
    await emit(FLOW[0].do, { bookingId: id, ...request });
  }).then(() => log('api', `booking ${id} created (${n} seats, ${amount}, card ${card})`));

// timeout watcher: a saga stuck RUNNING past its deadline starts undoing. SKIP LOCKED: if a reply is mid-update, it wins and we look again later.
const sweepTimeouts = () =>
  tx(saga, async (c, emit) => {
    const { rows } = await c.query(`SELECT id, stack, request FROM sagas WHERE status='RUNNING' AND deadline < now() FOR UPDATE SKIP LOCKED`);
    for (const r of rows) {
      log('orch-timer', `${r.id} is past its deadline → cancelling (maybe-done steps: ${r.stack.join(', ')})`);
      await c.query(`UPDATE sagas SET status='COMPENSATING', reason='timed out' WHERE id=$1`, [r.id]);
      await emit(stepOf(r.stack.at(-1)).undo, { bookingId: r.id, ...r.request });
    }
  });

// ───────────── test helpers ─────────────
const q = async (svc, sql, args) => (await svc.pool.query(sql, args)).rows[0];
const status = async (id) => (await q(saga, 'SELECT status FROM sagas WHERE id=$1', [id]))?.status;
const holdOf = async (id) => (await q(seats, 'SELECT status FROM holds WHERE booking_id=$1', [id]))?.status;
const chargeOf = async (id) => (await q(payments, 'SELECT status FROM charges WHERE booking_id=$1', [id]))?.status;
const ticketOf = async (id) => (await q(tickets, 'SELECT status FROM tickets WHERE booking_id=$1', [id]))?.status;
const available = async () => (await q(seats, 'SELECT available FROM inventory')).available;
const waitStatus = (id, s) => until(async () => (await status(id)) === s, `${id} to be ${s}`);
const trail = async (id) => (await redis.xRange(STREAM, '-', '+')).map((e) => e.message).filter((m) => { try { return JSON.parse(m.data).bookingId === id; } catch { return false; } }).map((m) => m.type);
const showTrail = async (id, last) => {
  await until(async () => (await trail(id)).includes(last), `${id} trail to reach ${last}`);
  log('result', `${id} trail: ${(await trail(id)).join(' → ')}`);
};
const pendingCount = async (group) => (await redis.xPending(STREAM, group)).pending;
const unfinished = async () => (await saga.pool.query(`SELECT id, status, stack, reason FROM sagas WHERE status IN ('RUNNING','COMPENSATING') ORDER BY id`)).rows;

// ───────────── start everything ─────────────
for (const svc of [seats, payments, tickets, saga]) startRelay(svc);
loop('orch-timer', sweepTimeouts, 100);
workers.push(startWorker(tickets, 'tickets-1'));
for (const svc of [seats, payments, saga]) workers.push(startWorker(svc, `${svc.name}-1`), startWorker(svc, `${svc.name}-2`)); // two copies each

try {
  step(1, 'Happy path: the orchestrator sends one command at a time and waits for each reply');
  await book('B1');
  await waitStatus('B1', 'COMPLETED');
  await showTrail('B1', 'booking.confirmed');
  assert.deepEqual(await trail('B1'), ['seats.hold', 'seats.held', 'payments.charge', 'payment.succeeded', 'tickets.issue', 'ticket.issued', 'booking.confirmed']);
  assert.equal(await available(), 8);
  assert.equal(provider.net('B1'), 100);

  step(2, 'Step 1 fails (sold out): the orchestrator sees an empty stack, so there is nothing to undo');
  await book('B2', { seats: 20 });
  await waitStatus('B2', 'REJECTED');
  await showTrail('B2', 'booking.rejected');
  assert.deepEqual(await trail('B2'), ['seats.hold', 'seats.rejected', 'booking.rejected']);
  assert.equal(await chargeOf('B2'), undefined); // payments was never even asked

  step(3, 'Step 2 fails (card declined): the orchestrator orders the seats released');
  await book('B3', { card: 'declined' });
  await waitStatus('B3', 'CANCELLED');
  await showTrail('B3', 'booking.cancelled');
  assert.deepEqual(await trail('B3'), ['seats.hold', 'seats.held', 'payments.charge', 'payment.failed', 'seats.release', 'seats.released', 'booking.cancelled']);
  assert.equal(await available(), 8);
  assert.equal(provider.net('B3'), 0);

  step(4, 'Step 3 fails (ticket): the orchestrator pops its stack: refund first, then release (reverse order, by data not by wiring)');
  faults.ticketFails.add('B4');
  await book('B4');
  await waitStatus('B4', 'CANCELLED');
  await showTrail('B4', 'booking.cancelled');
  assert.deepEqual(await trail('B4'), ['seats.hold', 'seats.held', 'payments.charge', 'payment.succeeded', 'tickets.issue', 'ticket.failed', 'payments.refund', 'payment.refunded', 'seats.release', 'seats.released', 'booking.cancelled']);
  assert.equal(await available(), 8);
  assert.equal(provider.net('B4'), 0);

  step(5, 'A compensation FAILS but only temporarily: the refund command is retried until it works');
  faults.ticketFails.add('B5');
  faults.refundFailures.set('B5', 2);
  await book('B5');
  await waitStatus('B5', 'CANCELLED');
  await showTrail('B5', 'booking.cancelled');
  assert.equal(provider.calls['refund-B5'], 3); // 2 rejected + 1 success
  assert.equal(provider.net('B5'), 0);
  assert.equal(await available(), 8);

  step(6, 'A compensation FAILS for good: dead-letter, and ONE QUERY shows exactly which sagas are stuck and where');
  faults.ticketFails.add('B6');
  faults.refundFailures.set('B6', Infinity);
  await book('B6');
  await until(async () => (await redis.xLen(DEAD)) === 1, 'dead-letter entry');
  const stuck = await unfinished();
  log('monitoring', `SELECT … FROM sagas WHERE status IN ('RUNNING','COMPENSATING') → ${JSON.stringify(stuck)}`);
  assert.equal(stuck.length, 1);
  assert.equal(stuck[0].id, 'B6');
  assert.equal(stuck[0].status, 'COMPENSATING');
  assert.deepEqual(stuck[0].stack, ['seats', 'payment']); // still owes: refund, then release
  assert.equal(await chargeOf('B6'), 'CHARGED');
  assert.equal(await holdOf('B6'), 'HELD');
  log('human', 'provider fixed → replaying the dead-lettered command');
  faults.refundFailures.delete('B6');
  const [dead] = await redis.xRange(DEAD, '-', '+');
  await redis.xAdd(STREAM, '*', { eventId: dead.message.eventId, type: dead.message.type, data: dead.message.data });
  await waitStatus('B6', 'CANCELLED');
  assert.equal(provider.net('B6'), 0);
  assert.equal(await available(), 8);

  step(7, 'Duplicates: a participant dies after finishing but before ack, and one reply is published 3 extra times');
  faults.crashAfterCommit.add('payments.charge:B7');
  await book('B7');
  await waitStatus('B7', 'COMPLETED');
  await until(async () => (await pendingCount('payments')) === 0, 'payments pending list to drain');
  assert.equal(provider.calls['charge-B7'], 1);
  assert.ok(dupes.payments >= 1);
  const ev = (await redis.xRange(STREAM, '-', '+')).find((e) => e.message.type === 'payment.succeeded' && JSON.parse(e.message.data).bookingId === 'B7').message;
  for (let i = 0; i < 3; i++) await redis.xAdd(STREAM, '*', { eventId: ev.eventId, type: ev.type, data: ev.data });
  await until(() => dupes.orchestrator >= 3, 'orchestrator to see the 3 repeats');
  assert.equal((await trail('B7')).filter((t) => t === 'tickets.issue').length, 1); // the saga advanced once, not four times
  assert.equal(await ticketOf('B7'), 'ISSUED');
  log('result', `orchestrator inbox turned away ${dupes.orchestrator} repeat(s); tickets.issue was sent once`);

  step(8, 'Crash BETWEEN the provider call and COMMIT: the money moved, our database says nothing happened');
  faults.crashBeforeCommit.add('payments.charge:B8');
  await book('B8');
  await waitStatus('B8', 'COMPLETED');
  log('result', `provider was called ${provider.calls['charge-B8']} times for B8 but moved money once: ${provider.net('B8')}`);
  assert.equal(provider.calls['charge-B8'], 2);
  assert.equal(provider.net('B8'), 100);
  assert.equal(await chargeOf('B8'), 'CHARGED');

  step(9, 'A stuck step (tickets DOWN): timeout starts the undo. The in-flight ticket counts as "maybe done", so it is voided FIRST');
  await stopWorkers('tickets');
  log('system', 'tickets service stopped');
  await book('B9');
  await waitStatus('B9', 'COMPENSATING');
  await sleep(600);
  log('result', `while tickets is down: saga ${await status('B9')}, charge ${await chargeOf('B9')}, seats ${await holdOf('B9')}: the refund waits its turn`);
  assert.equal(await chargeOf('B9'), 'CHARGED'); // strict reverse order: no refund until the ticket is dealt with
  assert.equal(await holdOf('B9'), 'HELD');
  log('system', 'tickets service comes back');
  workers.push(startWorker(tickets, 'tickets-2'));
  await waitStatus('B9', 'CANCELLED');
  await showTrail('B9', 'booking.cancelled');
  assert.deepEqual(await trail('B9'), ['seats.hold', 'seats.held', 'payments.charge', 'payment.succeeded', 'tickets.issue', 'tickets.void', 'ticket.issued', 'ticket.voided', 'payments.refund', 'payment.refunded', 'seats.release', 'seats.released', 'booking.cancelled']);
  assert.equal(await ticketOf('B9'), 'VOIDED');
  assert.equal(await chargeOf('B9'), 'REFUNDED');
  assert.equal(await holdOf('B9'), 'RELEASED');
  assert.equal(provider.net('B9'), 0);

  step(10, 'The ORCHESTRATOR itself dies after committing a decision but before ack: its state is in the database, so another copy carries on');
  faults.crashAfterCommit.add('payment.succeeded:B10');
  await book('B10');
  await waitStatus('B10', 'COMPLETED');
  await until(async () => (await pendingCount('orchestrator')) === 0, 'orchestrator pending list to drain');
  assert.equal((await trail('B10')).filter((t) => t === 'tickets.issue').length, 1); // not sent twice
  assert.equal(await ticketOf('B10'), 'ISSUED');
  assert.equal(await available(), 2); // B1, B7, B8, B10 hold 8 of 10

  step(11, 'Poison message: unreadable data goes straight to the dead-letter stream and the worker keeps running');
  const deadBefore = await redis.xLen(DEAD);
  await redis.xAdd(STREAM, '*', { eventId: randomUUID(), type: 'seats.hold', data: '{not json' });
  await until(async () => (await redis.xLen(DEAD)) === deadBefore + 1, 'poison message in dead-letter');

  step(12, 'Two customers race for the LAST 2 seats at the same moment (two seats workers, one inventory row)');
  await Promise.all([book('R1'), book('R2')]);
  const terminal = ['COMPLETED', 'REJECTED', 'CANCELLED'];
  await until(async () => terminal.includes(await status('R1')) && terminal.includes(await status('R2')), 'both races to finish');
  const outcome = [await status('R1'), await status('R2')].sort();
  log('result', `R1 ${await status('R1')}, R2 ${await status('R2')}   seats left ${await available()}`);
  assert.deepEqual(outcome, ['COMPLETED', 'REJECTED']); // exactly one wins, never both, never overselling
  assert.equal(await available(), 0);

  step(13, 'Final state');
  const { rows } = await saga.pool.query('SELECT id, status, reason, stack FROM sagas ORDER BY id');
  for (const r of rows) log(r.id, `${r.status.padEnd(11)} ${(r.reason ?? '').padEnd(15)} stack: [${r.stack.join(', ')}]`);
  const ids = [...Array(10)].map((_, i) => `B${i + 1}`).concat(['R1', 'R2']);
  const net = ids.reduce((s, id) => s + provider.net(id), 0);
  log('result', `seats left: ${await available()}   money kept by provider: ${net}   (5 confirmed bookings × 100)`);
  assert.equal((await unfinished()).length, 0); // nothing stuck
  assert.equal(net, 500);
  console.log('\nall checks passed');
} finally {
  for (const stop of loops) await stop();
  for (const w of workers) await w.stop();
  await Promise.all([seats, payments, tickets, saga].map((s) => s.pool.end()));
  for (const s of [seats, payments, tickets, saga]) await admin.query(`DROP SCHEMA ${s.schema} CASCADE`);
  await redis.del([STREAM, DEAD]);
  await Promise.all([admin.end(), redis.quit()]);
}
