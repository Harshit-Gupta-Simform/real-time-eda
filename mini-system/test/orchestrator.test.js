import { cleanup } from './ns.js'; // first: sets MINI_NS before config is loaded
import { test, after } from 'node:test';
import assert from 'node:assert/strict';
import { createClient } from 'redis';

const { EVENT_ID, REDIS_URL } = await import('../shared/config.js');
const { listDead, replayDead } = await import('../shared/dead.js');
const { makeProbe } = await import('./probe.js');
const seats = await import('../seats/index.js');
const payments = await import('../payments/index.js');
const tickets = await import('../tickets/index.js');
const orchestrator = await import('../orchestrator/index.js');

const redis = createClient({ url: REDIS_URL });
await redis.connect();
const open = []; // everything started here is stopped in after(), even when a test fails halfway
const track = (stop) => { let done = false; const once = async () => { if (!done) { done = true; await stop(); } }; open.push(once); return once; };
after(async () => {
  for (const stop of open.reverse()) await stop().catch(() => {});
  await redis.quit();
  await cleanup();
});

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const until = async (cond, what, ms = 8000) => {
  const end = Date.now() + ms;
  while (!(await cond())) {
    if (Date.now() > end) throw new Error(`timed out waiting for: ${what}`);
    await sleep(25);
  }
};
const boot = async (mod, opts) => {
  const s = await mod.start(opts);
  s.stop = track(s.stop);
  return s;
};

// the three participants (one copy each) and a probe that stands in for the API: it sends booking.requested and sees every message
const seatsSvc = await boot(seats);
const paymentsSvc = await boot(payments, { copy: 'S' }); // one copy that takes all lanes at once
const ticketsSvc = await boot(tickets);
const probe = await makeProbe('orp');
probe.stop = track(probe.stop);

let n = 0;
const book = (extra = {}) => {
  const id = `or-${++n}`;
  return probe.send('booking.requested', id, { bookingId: id, userId: 'alice', seats: 2, amount: 10000, simulate: {}, ...extra }).then(() => id);
};
const trail = (id) => probe.seen.filter((m) => m.key === id).map((m) => m.type);
const finished = (id, last) => probe.waitFor((m) => m.key === id && m.type === last, 15000);
const resetSeats = () => seatsSvc.db.pool.query('UPDATE inventory SET available = 10 WHERE event_id = $1', [EVENT_ID]);
const available = async () => (await seatsSvc.db.pool.query('SELECT available FROM inventory WHERE event_id = $1', [EVENT_ID])).rows[0].available;
const net = async (id) => {
  const [c] = (await paymentsSvc.db.pool.query('SELECT ok, amount FROM provider_charges WHERE key = $1', [`charge-${id}`])).rows;
  const [r] = (await paymentsSvc.db.pool.query('SELECT amount FROM provider_refunds WHERE key = $1', [`refund-${id}`])).rows;
  return (c?.ok ? c.amount : 0) - (r?.amount ?? 0);
};
const sagaOf = async (orch, id) => (await orch.db.pool.query('SELECT status, stack, reason FROM sagas WHERE id = $1', [id])).rows[0];
const withOrchestrator = async (deadlineMs, fn) => {
  const orch = await boot(orchestrator, { deadlineMs });
  try { await fn(orch); } finally { await orch.stop(); }
};

test('happy path: seats, charge, ticket, confirmed', () => withOrchestrator(1500, async () => {
  await resetSeats();
  const id = await book();
  await finished(id, 'booking.confirmed');
  assert.deepEqual(trail(id), ['booking.requested', 'seats.hold', 'seats.held', 'payments.charge', 'payment.succeeded', 'tickets.issue', 'ticket.issued', 'booking.confirmed']);
  assert.equal(await available(), 8);
  assert.equal(await net(id), 10000);
}));

test('sold out: rejected at the first step, nothing to undo', () => withOrchestrator(1500, async () => {
  const id = await book({ seats: 20 });
  await finished(id, 'booking.rejected');
  assert.deepEqual(trail(id), ['booking.requested', 'seats.hold', 'seats.rejected', 'booking.rejected']);
}));

test('card declined: the seats are released', () => withOrchestrator(1500, async () => {
  await resetSeats();
  const id = await book({ simulate: { paymentDeclines: true } });
  await finished(id, 'booking.cancelled');
  assert.deepEqual(trail(id), ['booking.requested', 'seats.hold', 'seats.held', 'payments.charge', 'payment.failed', 'seats.release', 'seats.released', 'booking.cancelled']);
  assert.equal(await available(), 10);
}));

test('ticket fails: undone in reverse order, refund first then release', () => withOrchestrator(1500, async () => {
  await resetSeats();
  const id = await book({ simulate: { ticketFails: true } });
  await finished(id, 'booking.cancelled');
  assert.deepEqual(trail(id), ['booking.requested', 'seats.hold', 'seats.held', 'payments.charge', 'payment.succeeded', 'tickets.issue', 'ticket.failed',
    'payments.refund', 'payment.refunded', 'seats.release', 'seats.released', 'booking.cancelled']);
  assert.equal(await net(id), 0);
  assert.equal(await available(), 10);
}));

test('tickets down: the saga times out and undoes everything', () => withOrchestrator(1500, async (orch) => {
  await resetSeats();
  const id = await book({ simulate: { ticketsDown: true } });
  const done = await finished(id, 'booking.cancelled');
  assert.equal(done.data.reason, 'timed out');
  assert.deepEqual(await sagaOf(orch, id), { status: 'CANCELLED', stack: [], reason: 'timed out' });
  assert.equal(await net(id), 0);
  assert.equal(await available(), 10);
  assert.equal((await orch.db.pool.query(`SELECT count(*)::int AS n FROM sagas WHERE status IN ('RUNNING', 'COMPENSATING')`)).rows[0].n, 0);
}));

test('refund fails: the saga stays COMPENSATING, one dead message, and replay finishes it', () => withOrchestrator(1500, async (orch) => {
  await resetSeats();
  const id = await book({ simulate: { ticketFails: true, refundFails: true } });
  await until(async () => (await listDead(redis)).some((e) => e.key === id && e.type === 'payments.refund'), 'the refund in the dead-letter stream');
  assert.deepEqual(await sagaOf(orch, id), { status: 'COMPENSATING', stack: ['seats', 'payment'], reason: 'ticket printer jammed' });
  assert.ok((await replayDead(redis)) >= 1);
  await finished(id, 'booking.cancelled');
  assert.equal((await sagaOf(orch, id)).status, 'CANCELLED');
  assert.equal(await net(id), 0);
  assert.equal(await available(), 10);
}));

test('two bookings race for the last seats: exactly one wins', () => withOrchestrator(1500, async () => {
  await resetSeats();
  const [a, b] = await Promise.all([book({ seats: 6 }), book({ seats: 6 })]);
  await until(() => [a, b].every((id) => trail(id).some((t) => t === 'booking.confirmed' || t === 'booking.rejected')), 'both bookings to finish');
  assert.deepEqual([a, b].map((id) => trail(id).at(-1)).sort(), ['booking.confirmed', 'booking.rejected']);
  assert.equal(await available(), 4);
}));

test('the orchestrator restarts mid-saga: the saga continues from its saved state', async () => {
  await resetSeats();
  const first = await boot(orchestrator, { copy: 'A', deadlineMs: 20000 });
  const id = await book();
  await probe.waitFor((m) => m.key === id && m.type === 'payments.charge'); // the saga reached step 2
  await first.crash(); // dies; the reply to the charge now waits in the lane
  const second = await boot(orchestrator, { copy: 'B', deadlineMs: 20000 });
  await finished(id, 'booking.confirmed');
  assert.equal(trail(id).filter((t) => t === 'tickets.issue').length, 1);
  assert.equal(trail(id).filter((t) => t === 'booking.confirmed').length, 1);
  await second.stop();
});
