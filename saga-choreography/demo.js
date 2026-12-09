// Saga, CHOREOGRAPHY version: nobody is in charge. Each service reacts to events and publishes its own.
// Needs Postgres on localhost:5433 and Redis on localhost:6380 (see ../outbox/demo.js). Run: node demo.js
//
//   HAPPY PATH   booking.requested → [seats] seats.held → [payments] payment.succeeded → [tickets] ticket.issued → [booking] booking.confirmed
//   UNDO PATHS   payment.failed ─────────────────────────────────────────────────────┐
//                ticket.failed → [payments] payment.refunded ────────────────────────┤→ [seats] seats.released → [booking] booking.cancelled
//                booking.timed_out → [payments] refunded | cancelled  (+ [tickets] voids the ticket)
//
// Every service has its OWN database (a schema here), its OWN outbox, its OWN processed_events, its OWN relay.
// Every service may run as several copies sharing that database (payments runs two).
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import pg from 'pg';
import { createClient } from 'redis';

const run = randomUUID().slice(0, 6);
const STREAM = `eda:saga:${run}:events`;
const DEAD = `eda:saga:${run}:dead-letter`;
const CLAIM_IDLE_MS = 300; // an event untouched this long is treated as abandoned and re-given to a worker
const MAX_ATTEMPTS = 3;
const TIMEOUT_MS = 2500; // a booking still PENDING after this long is cancelled (my own addition: the saga sources don't cover timeouts)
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

// ───────────── fake payment provider with idempotency keys (same idea as ../redis-streams-booking) ─────────────
const provider = {
  saved: new Map(), // key -> saved result of the first call
  refunded: new Map(), // key -> amount
  calls: {}, // key -> how many times we called (to prove our own side doesn't repeat work)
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

// ───────────── a service = its own database + outbox + inbox + relay + workers ─────────────
const COMMON_DDL = `
  CREATE TABLE outbox (id bigserial PRIMARY KEY, event_id uuid NOT NULL DEFAULT gen_random_uuid(), type text NOT NULL, data jsonb NOT NULL, published_at timestamptz);
  CREATE TABLE processed_events (event_id uuid PRIMARY KEY); -- no 'service' column needed: the database is already this service's own`;

const loops = [];
const workers = [];
const dupes = {}; // service -> how many duplicate deliveries its inbox turned away

async function createService(name, ddl, handlers) {
  const schema = `saga_${run}_${name}`;
  await admin.query(`CREATE SCHEMA ${schema}`);
  const pool = new pg.Pool({ connectionString: DB_URL, options: `-c search_path=${schema}`, max: 6 });
  await pool.query(`${COMMON_DDL}\n${ddl}`);
  await redis.xGroupCreate(STREAM, name, '0', { MKSTREAM: true }).catch((e) => { if (!/BUSYGROUP/.test(e.message)) throw e; });
  dupes[name] = 0;
  return { name, schema, pool, handlers };
}

// One local transaction. emit() writes to the OUTBOX inside it: the change and the event are saved together or not at all.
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

// Handle one event. The inbox marker and the effect are ONE transaction: a repeat is recognised and ignored.
function consume(svc, who, type, d, eventId) {
  return tx(svc, async (c, emit) => {
    const first = await c.query('INSERT INTO processed_events VALUES ($1) ON CONFLICT DO NOTHING', [eventId]);
    if (first.rowCount === 0) {
      dupes[svc.name]++;
      log(who, `already handled event ${eventId.slice(0, 8)} (${type} ${d.bookingId}), ignoring the repeat`);
      return 'duplicate';
    }
    log(who, `← ${type} ${d.bookingId}`);
    await svc.handlers[type](c, emit, d);
    if (faults.crashBeforeCommit.delete(`${type}:${d.bookingId}`)) throw new Crash(); // work done, never committed
    return 'done';
  });
}

// relay: outbox rows → stream. SKIP LOCKED lets several copies run a relay without taking the same rows.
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

// worker: read events for my service's group, handle, ack. Rescue events other workers left hanging.
let respawn = 0;
function startWorker(svc, name) {
  const conn = redis.duplicate(); // own connection: a blocking read would freeze a shared one
  let running = true;

  async function process(m) {
    const { type, eventId } = m.message;
    const d = JSON.parse(m.message.data);
    if (!svc.handlers[type]) return conn.xAck(STREAM, svc.name, m.id); // not mine; each group sees every event
    const [info] = await conn.xPendingRange(STREAM, svc.name, m.id, m.id, 1);
    if (!info) return; // another copy already finished and acked it while this one was busy: nothing left to do
    if (info.deliveriesCounter > MAX_ATTEMPTS) {
      await conn.xAdd(DEAD, '*', { ...m.message, group: svc.name });
      await conn.xAck(STREAM, svc.name, m.id);
      return log(name, `🚨 ALERT: gave up on ${type} ${d.bookingId} after ${MAX_ATTEMPTS} attempts → dead-letter stream, a human must look`);
    }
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
      // handle claimed events RIGHT AWAY: waiting in the blocking read below would let their idle clock run out and another copy steal them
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

// ───────────── the four services ─────────────
const row = async (c, sql, args) => (await c.query(sql, args)).rows[0];

// SEATS. Step T1 "hold seats", compensation C1 "release seats".
// holds.status HELD | RELEASED | REJECTED. A release that arrives BEFORE the hold leaves a RELEASED row, so the late hold is skipped.
const releaseSeats = async (c, emit, d) => {
  const held = await row(c, `UPDATE holds SET status='RELEASED' WHERE booking_id=$1 AND status='HELD' RETURNING seats`, [d.bookingId]);
  if (held) await c.query('UPDATE inventory SET available = available + $1', [held.seats]);
  else await c.query(`INSERT INTO holds VALUES ($1, 0, 'RELEASED') ON CONFLICT DO NOTHING`, [d.bookingId]);
  await emit('seats.released', { bookingId: d.bookingId });
};
const seats = await createService('seats', `
  CREATE TABLE inventory (available int NOT NULL CHECK (available >= 0));
  INSERT INTO inventory VALUES (10);
  CREATE TABLE holds (booking_id text PRIMARY KEY, seats int NOT NULL, status text NOT NULL);`, {
  'booking.requested': async (c, emit, d) => {
    if (await row(c, 'SELECT 1 FROM holds WHERE booking_id=$1', [d.bookingId])) return; // already decided (maybe cancelled first)
    const ok = await row(c, 'UPDATE inventory SET available = available - $1 WHERE available >= $1 RETURNING available', [d.seats]);
    if (!ok) {
      await c.query(`INSERT INTO holds VALUES ($1, $2, 'REJECTED')`, [d.bookingId, d.seats]);
      return emit('seats.rejected', { bookingId: d.bookingId, reason: 'sold out' });
    }
    await c.query(`INSERT INTO holds VALUES ($1, $2, 'HELD')`, [d.bookingId, d.seats]);
    await emit('seats.held', { bookingId: d.bookingId, amount: d.amount, card: d.card });
  },
  'payment.failed': releaseSeats,
  'payment.refunded': releaseSeats,
  'payment.cancelled': releaseSeats,
});

// PAYMENTS. Step T2 "charge card", compensation C2 "refund card".
// charges.status CHARGED | REFUNDED | FAILED | CANCELLED (cancelled = a refund request arrived before any charge: tombstone).
const refund = async (c, emit, d) => {
  const ch = await row(c, 'SELECT status, amount FROM charges WHERE booking_id=$1', [d.bookingId]);
  if (ch?.status === 'CHARGED') {
    provider.refund(`refund-${d.bookingId}`, d.bookingId, ch.amount); // may throw: whole transaction rolls back, event is retried
    await c.query(`UPDATE charges SET status='REFUNDED' WHERE booking_id=$1`, [d.bookingId]);
    await emit('payment.refunded', { bookingId: d.bookingId });
  } else if (!ch) {
    await c.query(`INSERT INTO charges VALUES ($1, 0, 'CANCELLED')`, [d.bookingId]);
    await emit('payment.cancelled', { bookingId: d.bookingId });
  } // FAILED / REFUNDED / CANCELLED: nothing was charged or it is already undone
};
const payments = await createService('payments', `CREATE TABLE charges (booking_id text PRIMARY KEY, amount int NOT NULL, status text NOT NULL);`, {
  'seats.held': async (c, emit, d) => {
    if (await row(c, 'SELECT 1 FROM charges WHERE booking_id=$1', [d.bookingId])) return; // cancelled before we got here
    const res = provider.charge(`charge-${d.bookingId}`, d); // idempotency key from the booking id: a retry can't charge twice
    if (!res.ok) {
      await c.query(`INSERT INTO charges VALUES ($1, $2, 'FAILED')`, [d.bookingId, d.amount]);
      return emit('payment.failed', { bookingId: d.bookingId, reason: res.reason });
    }
    await c.query(`INSERT INTO charges VALUES ($1, $2, 'CHARGED')`, [d.bookingId, d.amount]);
    await emit('payment.succeeded', { bookingId: d.bookingId });
  },
  'ticket.failed': refund,
  'booking.timed_out': refund,
});

// TICKETS. Step T3 "issue ticket", compensation C3 "void ticket" (only needed when the saga is cancelled by a timeout).
const tickets = await createService('tickets', `CREATE TABLE tickets (booking_id text PRIMARY KEY, status text NOT NULL);`, {
  'payment.succeeded': async (c, emit, d) => {
    if (await row(c, 'SELECT 1 FROM tickets WHERE booking_id=$1', [d.bookingId])) return;
    if (faults.ticketFails.has(d.bookingId)) {
      await c.query(`INSERT INTO tickets VALUES ($1, 'FAILED')`, [d.bookingId]);
      return emit('ticket.failed', { bookingId: d.bookingId, reason: 'ticket printer jammed' });
    }
    await c.query(`INSERT INTO tickets VALUES ($1, 'ISSUED')`, [d.bookingId]);
    await emit('ticket.issued', { bookingId: d.bookingId });
  },
  'booking.timed_out': async (c, emit, d) => {
    const t = await row(c, 'SELECT status FROM tickets WHERE booking_id=$1', [d.bookingId]);
    if (!t) await c.query(`INSERT INTO tickets VALUES ($1, 'CANCELLED')`, [d.bookingId]); // never issue it later
    else if (t.status === 'ISSUED') {
      await c.query(`UPDATE tickets SET status='VOIDED' WHERE booking_id=$1`, [d.bookingId]);
      await emit('ticket.voided', { bookingId: d.bookingId });
    }
  },
});

// BOOKING: owns the customer's booking and the final verdict. Its status column is the referee for races:
// every change is "UPDATE ... WHERE status = <what I expect>", so exactly one of two competing events can win.
const toCancelling = (reason) => async (c, _emit, d) => {
  await c.query(`UPDATE bookings SET status='CANCELLING', reason=$2 WHERE id=$1 AND status='PENDING'`, [d.bookingId, reason]);
};
const booking = await createService('booking', `CREATE TABLE bookings (id text PRIMARY KEY, status text NOT NULL, reason text, deadline timestamptz NOT NULL);`, {
  'ticket.issued': async (c, emit, d) => {
    const r = await c.query(`UPDATE bookings SET status='CONFIRMED' WHERE id=$1 AND status='PENDING'`, [d.bookingId]);
    if (r.rowCount) await emit('booking.confirmed', { bookingId: d.bookingId });
    else log('booking', `ignoring late ticket.issued for ${d.bookingId}: it is already being cancelled`);
  },
  'seats.rejected': async (c, emit, d) => {
    const r = await c.query(`UPDATE bookings SET status='REJECTED', reason=$2 WHERE id=$1 AND status='PENDING'`, [d.bookingId, d.reason]);
    if (r.rowCount) await emit('booking.rejected', { bookingId: d.bookingId, reason: d.reason });
  },
  'payment.failed': toCancelling('payment failed'),
  'ticket.failed': toCancelling('ticket failed'),
  'seats.released': async (c, emit, d) => {
    const r = await c.query(`UPDATE bookings SET status='CANCELLED' WHERE id=$1 AND status='CANCELLING'`, [d.bookingId]);
    if (r.rowCount) await emit('booking.cancelled', { bookingId: d.bookingId });
  },
});

// the customer-facing API: saves the booking AND the first event in one transaction (outbox)
const book = (id, { seats: n = 2, amount = 100, card = 'ok' } = {}) =>
  tx(booking, async (c, emit) => {
    await c.query(`INSERT INTO bookings VALUES ($1, 'PENDING', NULL, now() + $2 * interval '1 millisecond')`, [id, TIMEOUT_MS]);
    await emit('booking.requested', { bookingId: id, seats: n, amount, card });
  }).then(() => log('api', `booking ${id} created (${n} seats, ${amount}, card ${card})`));

// timeout watcher: a booking stuck in PENDING past its deadline is cancelled. The UPDATE decides the race with a late success.
const sweepTimeouts = () =>
  tx(booking, async (c, emit) => {
    const { rows } = await c.query(`UPDATE bookings SET status='CANCELLING', reason='timed out' WHERE status='PENDING' AND deadline < now() RETURNING id`);
    for (const r of rows) {
      log('booking-timer', `${r.id} is past its deadline → cancelling`);
      await emit('booking.timed_out', { bookingId: r.id });
    }
  });

// ───────────── test helpers ─────────────
const q = async (svc, sql, args) => (await svc.pool.query(sql, args)).rows[0];
const status = async (id) => (await q(booking, 'SELECT status FROM bookings WHERE id=$1', [id]))?.status;
const holdOf = async (id) => (await q(seats, 'SELECT status FROM holds WHERE booking_id=$1', [id]))?.status;
const chargeOf = async (id) => (await q(payments, 'SELECT status FROM charges WHERE booking_id=$1', [id]))?.status;
const ticketOf = async (id) => (await q(tickets, 'SELECT status FROM tickets WHERE booking_id=$1', [id]))?.status;
const available = async () => (await q(seats, 'SELECT available FROM inventory')).available;
const waitStatus = (id, s) => until(async () => (await status(id)) === s, `${id} to be ${s}`);
const trail = async (id) => (await redis.xRange(STREAM, '-', '+')).map((e) => e.message).filter((m) => JSON.parse(m.data).bookingId === id).map((m) => m.type);
const showTrail = async (id, last) => { await until(async () => (await trail(id)).includes(last), `${id} trail to reach ${last}`); return log('result', `${id} event trail: ${(await trail(id)).join(' → ')}`); };
const pendingCount = async (group) => (await redis.xPending(STREAM, group)).pending;

// ───────────── start everything ─────────────
for (const svc of [seats, payments, tickets, booking]) startRelay(svc);
loop('booking-timer', sweepTimeouts, 100);
for (const name of ['seats-1', 'tickets-1', 'booking-1']) workers.push(startWorker({ seats, tickets, booking }[name.split('-')[0]], name));
workers.push(startWorker(payments, 'payments-1'), startWorker(payments, 'payments-2')); // payments runs as TWO copies on one database

try {
  step(1, 'Happy path: every step succeeds');
  await book('B1');
  await waitStatus('B1', 'CONFIRMED');
  await showTrail('B1', 'booking.confirmed');
  assert.deepEqual(await trail('B1'), ['booking.requested', 'seats.held', 'payment.succeeded', 'ticket.issued', 'booking.confirmed']);
  assert.equal(await available(), 8);
  assert.equal(provider.net('B1'), 100);

  step(2, 'T1 fails (sold out): nothing was done yet, so there is nothing to undo');
  await book('B2', { seats: 20 });
  await waitStatus('B2', 'REJECTED');
  await showTrail('B2', 'booking.rejected');
  assert.deepEqual(await trail('B2'), ['booking.requested', 'seats.rejected', 'booking.rejected']);
  assert.equal(await chargeOf('B2'), undefined); // payments never even heard of it

  step(3, 'T2 fails (card declined): undo T1 by releasing the seats');
  await book('B3', { card: 'declined' });
  await waitStatus('B3', 'CANCELLED');
  await showTrail('B3', 'booking.cancelled');
  assert.deepEqual(await trail('B3'), ['booking.requested', 'seats.held', 'payment.failed', 'seats.released', 'booking.cancelled']);
  assert.equal(await available(), 8);
  assert.equal(provider.net('B3'), 0);

  step(4, 'T3 fails (ticket cannot be issued): undo in REVERSE order, refund first, then release the seats');
  faults.ticketFails.add('B4');
  await book('B4');
  await waitStatus('B4', 'CANCELLED');
  await showTrail('B4', 'booking.cancelled');
  assert.deepEqual(await trail('B4'), ['booking.requested', 'seats.held', 'payment.succeeded', 'ticket.failed', 'payment.refunded', 'seats.released', 'booking.cancelled']);
  assert.equal(await available(), 8);
  assert.equal(provider.net('B4'), 0);

  step(5, 'A compensation FAILS but only temporarily: the refund is retried until it works');
  faults.ticketFails.add('B5');
  faults.refundFailures.set('B5', 2); // provider rejects the first 2 refund attempts
  await book('B5');
  await waitStatus('B5', 'CANCELLED');
  await showTrail('B5', 'booking.cancelled');
  assert.equal(provider.calls['refund-B5'], 3); // 2 rejected + 1 success
  assert.equal(provider.net('B5'), 0);
  assert.equal(await available(), 8);

  step(6, 'A compensation FAILS for good: dead-letter, alert, and the saga stays unfinished until a human fixes it');
  faults.ticketFails.add('B6');
  faults.refundFailures.set('B6', Infinity);
  await book('B6');
  await until(async () => (await redis.xLen(DEAD)) === 1, 'dead-letter entry');
  log('result', `B6 is ${await status('B6')}, charge ${await chargeOf('B6')}, seats ${await holdOf('B6')}: money and seats are both still held, nothing is lost or guessed`);
  assert.equal(await status('B6'), 'CANCELLING');
  assert.equal(await chargeOf('B6'), 'CHARGED');
  assert.equal(await holdOf('B6'), 'HELD');
  assert.equal(await available(), 6);
  log('human', 'provider fixed → replaying the dead-lettered event');
  faults.refundFailures.delete('B6');
  const [dead] = await redis.xRange(DEAD, '-', '+');
  await redis.xAdd(STREAM, '*', { eventId: dead.message.eventId, type: dead.message.type, data: dead.message.data });
  await waitStatus('B6', 'CANCELLED');
  assert.equal(provider.net('B6'), 0);
  assert.equal(await available(), 8);

  step(7, 'Duplicates: a worker dies after finishing but before ack, and the same event is also published 3 extra times');
  faults.crashAfterCommit.add('seats.held:B7'); // whichever payments copy takes it will die after COMMIT
  await book('B7');
  await waitStatus('B7', 'CONFIRMED'); // the saga continued: the work and its outbox row were already committed
  await until(async () => (await pendingCount('payments')) === 0, 'payments pending list to drain');
  log('result', `payments inbox turned away ${dupes.payments} repeat(s); provider was called ${provider.calls['charge-B7']} time(s) for B7`);
  assert.equal(provider.calls['charge-B7'], 1);
  assert.ok(dupes.payments >= 1);
  const ev = (await redis.xRange(STREAM, '-', '+')).find((e) => e.message.type === 'payment.succeeded' && JSON.parse(e.message.data).bookingId === 'B7').message;
  for (let i = 0; i < 3; i++) await redis.xAdd(STREAM, '*', { eventId: ev.eventId, type: ev.type, data: ev.data });
  await until(() => dupes.tickets >= 3, 'tickets to see the 3 repeats');
  assert.equal((await trail('B7')).filter((t) => t === 'ticket.issued').length, 1); // issued once, not four times
  assert.equal(await ticketOf('B7'), 'ISSUED');

  step(8, 'Crash BETWEEN the provider call and COMMIT: the money moved, our database says nothing happened');
  faults.crashBeforeCommit.add('seats.held:B8');
  await book('B8');
  await waitStatus('B8', 'CONFIRMED');
  log('result', `provider was called ${provider.calls['charge-B8']} times for B8 but moved money once: ${provider.net('B8')}`);
  assert.equal(provider.calls['charge-B8'], 2); // second call replayed the saved result because the key was the same
  assert.equal(provider.net('B8'), 100);
  assert.equal(await chargeOf('B8'), 'CHARGED');

  step(9, 'A stuck step (tickets service is DOWN): timeout cancels the saga, and a late ticket is voided');
  await stopWorkers('tickets');
  log('system', 'tickets service stopped');
  const before = Date.now();
  await book('B9');
  await waitStatus('B9', 'CANCELLED');
  log('result', `B9 cancelled after ${((Date.now() - before) / 1000).toFixed(1)}s: charge ${await chargeOf('B9')}, seats ${await holdOf('B9')}, ticket ${await ticketOf('B9')}`);
  assert.equal(await chargeOf('B9'), 'REFUNDED');
  assert.equal(await holdOf('B9'), 'RELEASED');
  assert.equal(await ticketOf('B9'), undefined); // the tickets service never saw anything yet
  log('system', 'tickets service comes back and reads what it missed, in order');
  workers.push(startWorker(tickets, 'tickets-2'));
  await until(async () => (await ticketOf('B9')) === 'VOIDED', 'late ticket to be voided');
  await showTrail('B9', 'ticket.voided');
  assert.equal(await status('B9'), 'CANCELLED'); // the late ticket.issued did NOT resurrect it
  assert.equal(provider.net('B9'), 0);
  assert.equal((await trail('B9')).includes('booking.confirmed'), false);
  assert.equal(await available(), 4); // B1, B7, B8 hold 6 of 10 seats; B9's seats came back

  step(10, 'Final state');
  const { rows } = await booking.pool.query('SELECT id, status, reason FROM bookings ORDER BY id');
  for (const r of rows) log(r.id, `${r.status.padEnd(10)} ${r.reason ?? ''}`);
  const net = [...Array(9)].reduce((s, _, i) => s + provider.net(`B${i + 1}`), 0);
  log('result', `seats left: ${await available()}   money kept by provider: ${net}   (3 confirmed bookings × 2 seats × 100)`);
  assert.deepEqual(rows.map((r) => r.status), ['CONFIRMED', 'REJECTED', 'CANCELLED', 'CANCELLED', 'CANCELLED', 'CANCELLED', 'CONFIRMED', 'CONFIRMED', 'CANCELLED']);
  assert.equal(net, 300);
  assert.equal(await available(), 4);
  console.log('\nall checks passed');
} finally {
  for (const stop of loops) await stop();
  for (const w of workers) await w.stop();
  await Promise.all([seats, payments, tickets, booking].map((s) => s.pool.end()));
  for (const s of [seats, payments, tickets, booking]) await admin.query(`DROP SCHEMA ${s.schema} CASCADE`);
  await redis.del([STREAM, DEAD]);
  await Promise.all([admin.end(), redis.quit()]);
}
