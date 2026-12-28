// The whole system as real processes (node start.js), driven through HTTP and Socket.IO like a browser would.
// The scenarios share one running system and run in order: each one states how many seats it expects (10 at the start).
import { cleanup } from './ns.js'; // first: sets MINI_NS, which the launcher and every process inherit
import { test, after } from 'node:test';
import assert from 'node:assert/strict';
import { io } from 'socket.io-client';
import { createClient } from 'redis';
import { book, bootSystem, getBooking, guests, login, seatsLeft, until, watch } from './helpers.js';

const { DEAD_KEY, REDIS_URL, faultKey } = await import('../shared/config.js');
const { openDb } = await import('../shared/db.js');

const sys = await bootSystem({ apiPort: 3200, controlPort: 3201 });
const redis = createClient({ url: REDIS_URL });
await redis.connect();
const payments = await openDb('payments', '');
const tickets = await openDb('tickets', '');
after(async () => {
  await sys.stop();
  await Promise.all([payments.close(), tickets.close(), redis.quit()]);
  await cleanup();
});

const alice = await login(sys.base, 'alice');
const bob = await login(sys.base, 'bob');
const placed = async (token, attendees, simulate, key) => {
  const res = await book(sys.base, token, { attendees, ...(simulate ? { simulate } : {}) }, key);
  assert.ok([200, 202].includes(res.status), `booking answered ${res.status}`);
  return (await res.json()).id;
};
const waitStatus = (id, token, want, ms = 25000) => until(async () => { const b = await getBooking(sys.base, token, id); return want.includes(b.status) ? b : null; }, `booking ${id} to be ${want}`, ms);
const waitSeats = (n) => until(async () => (await seatsLeft(sys.base)) === n, `${n} seats left`, 8000);
const logTypes = (w, id) => w.events.filter((e) => e.name === 'log' && e.bookingId === id).map((e) => e.type);
const stopService = async (service, seconds) => {
  assert.equal((await fetch(`${sys.base}/demo/stop`, { method: 'POST', headers: { authorization: `Bearer ${alice}` }, body: JSON.stringify({ service, seconds }) })).status, 200);
  await until(async () => (await sys.state()).pids[service === 'payments' ? 'payments-A' : service] === undefined, `${service} to be down`, 4000);
};
const backUp = () => until(async () => { const s = await sys.state(); return Object.keys(s.stopped).length === 0 && Object.keys(s.pids).length === 6; }, 'every service to be running again', 15000);
const HAPPY = ['booking.requested', 'seats.hold', 'seats.held', 'payments.charge', 'payment.succeeded', 'tickets.issue', 'ticket.issued', 'booking.confirmed'];

test('1. happy path: 2 attendees, one with SAVE10, ends CONFIRMED with the full event trail', async () => {
  assert.equal(await seatsLeft(sys.base), 10);
  const w = await watch(sys.base, alice);
  const id = await placed(alice, [{ name: 'Ann', code: 'SAVE10' }, { name: 'Bo' }]);
  const b = await waitStatus(id, alice, ['CONFIRMED']);
  assert.equal(b.totalCents, 19000);
  await w.until((e) => e.name === 'booking' && e.id === id && e.status === 'CONFIRMED', 'CONFIRMED pushed');
  assert.deepEqual(logTypes(w, id), HAPPY);
  await waitSeats(8);
  w.close();
});

test('2. invalid bookings are refused with 422 and create nothing', async () => {
  const before = (await (await fetch(`${sys.base}/bookings`, { headers: { authorization: `Bearer ${alice}` } })).json()).length;
  assert.equal((await book(sys.base, alice, { attendees: [] })).status, 422);
  assert.equal((await book(sys.base, alice, { attendees: [{ name: 'Ann', code: 'NOPE' }] })).status, 422);
  const after = (await (await fetch(`${sys.base}/bookings`, { headers: { authorization: `Bearer ${alice}` } })).json()).length;
  assert.equal(after, before);
  await waitSeats(8);
});

test('3. a double click books once', async () => {
  const [a, b] = await Promise.all([placed(alice, guests(1), undefined, 'click-1'), placed(alice, guests(1), undefined, 'click-1')]);
  assert.equal(a, b);
  await waitStatus(a, alice, ['CONFIRMED']);
  await waitSeats(7);
});

test('4. payment declines: cancelled, seats come back', async () => {
  const id = await placed(alice, guests(1), { paymentDeclines: true });
  const b = await waitStatus(id, alice, ['CANCELLED']);
  assert.equal(b.reason, 'card declined');
  await waitSeats(7);
});

test('5. ticket fails: the refund happens before the seats are released', async () => {
  const w = await watch(sys.base, alice);
  const id = await placed(alice, guests(1), { ticketFails: true });
  const b = await waitStatus(id, alice, ['CANCELLED']);
  assert.equal(b.reason, 'ticket printer jammed');
  await w.until((e) => e.name === 'log' && e.bookingId === id && e.type === 'booking.cancelled', 'the trail to finish');
  const types = logTypes(w, id);
  assert.ok(types.indexOf('payments.refund') < types.indexOf('seats.release'), types.join(' → '));
  await waitSeats(7);
  w.close();
});

test('6. refund fails: needs attention, then replay finishes the undo', async () => {
  const id = await placed(alice, guests(1), { ticketFails: true, refundFails: true });
  const stuck = await until(async () => { const b = await getBooking(sys.base, alice, id); return b.needsAttention ? b : null; }, 'needs attention', 15000);
  assert.equal(stuck.status, 'CANCELLING');
  const replay = await fetch(`${sys.base}/demo/replay`, { method: 'POST', headers: { authorization: `Bearer ${alice}` } });
  assert.ok((await replay.json()).replayed >= 1);
  const done = await waitStatus(id, alice, ['CANCELLED']);
  assert.equal(done.needsAttention, false);
  await waitSeats(7);
});

test('7. tickets down: the saga times out after about 8 seconds and is undone', { timeout: 60000 }, async () => {
  const t0 = Date.now();
  const id = await placed(alice, guests(1), { ticketsDown: true });
  const b = await waitStatus(id, alice, ['CANCELLED'], 30000);
  assert.equal(b.reason, 'timed out');
  assert.ok(Date.now() - t0 >= 7000, 'it must have waited for the deadline');
  await waitSeats(7);
});

test('8. kill a Payments copy: the other takes the lane over, the booking finishes with ONE charge, the launcher restarts the dead copy', { timeout: 60000 }, async () => {
  const before = (await sys.state()).pids;
  const id = await placed(alice, guests(1), { killPaymentsCopy: true });
  await waitStatus(id, alice, ['CONFIRMED'], 30000);
  assert.equal(await redis.get(faultKey('kill', id)), '1'); // a copy really died here
  const [charge] = (await payments.pool.query('SELECT ok, calls FROM provider_charges WHERE key = $1', [`charge-${id}`])).rows;
  assert.deepEqual(charge, { ok: true, calls: 2 }); // the provider was asked twice (once before the crash, once by the retry) and charged once
  assert.equal((await payments.pool.query('SELECT count(*)::int AS n FROM charges WHERE booking_id = $1', [id])).rows[0].n, 1);
  const now = await until(async () => {
    const p = (await sys.state()).pids;
    return p['payments-A'] && p['payments-B'] && (p['payments-A'] !== before['payments-A'] || p['payments-B'] !== before['payments-B']) ? p : null;
  }, 'the dead copy to be started again', 15000);
  assert.equal(now.api, before.api); // nobody else was touched
  await waitSeats(6);
});

test('9a. tickets stopped for 5 seconds: the booking finishes late, nothing is lost', { timeout: 60000 }, async () => {
  const deadBefore = await redis.xLen(DEAD_KEY);
  await stopService('tickets', 5);
  const t0 = Date.now();
  const id = await placed(alice, guests(1));
  await waitStatus(id, alice, ['CONFIRMED'], 30000);
  assert.ok(Date.now() - t0 >= 3500, 'it had to wait for tickets to come back');
  assert.equal(await redis.xLen(DEAD_KEY), deadBefore);
  await backUp();
  await waitSeats(5);
});

test('9b. tickets stopped for 20 seconds: the saga times out; when tickets returns the late issue and the void cancel out', { timeout: 90000 }, async () => {
  await stopService('tickets', 20);
  const id = await placed(alice, guests(1));
  const b = await waitStatus(id, alice, ['CANCELLED'], 50000);
  assert.equal(b.reason, 'timed out');
  const [ticket] = (await tickets.pool.query('SELECT status FROM tickets WHERE booking_id = $1', [id])).rows;
  assert.notEqual(ticket?.status, 'ISSUED');
  await backUp();
  await waitSeats(5);
});

test('10. the orchestrator is down for 5 seconds: the request waits, then the booking completes without a repeated command', { timeout: 60000 }, async () => {
  const w = await watch(sys.base, alice);
  await stopService('orchestrator', 5);
  const id = await placed(alice, guests(1));
  await waitStatus(id, alice, ['CONFIRMED'], 30000);
  await w.until((e) => e.name === 'log' && e.bookingId === id && e.type === 'booking.confirmed', 'the trail to finish');
  assert.equal(logTypes(w, id).filter((t) => t === 'tickets.issue').length, 1);
  await backUp();
  await waitSeats(4);
  w.close();
});

test('11. two people race for the last two seats: exactly one wins', async () => {
  await waitStatus(await placed(alice, guests(2)), alice, ['CONFIRMED']); // leaves exactly 2
  await waitSeats(2);
  const [a, b] = await Promise.all([placed(alice, guests(2)), placed(bob, guests(2))]);
  const [x, y] = await Promise.all([waitStatus(a, alice, ['CONFIRMED', 'REJECTED']), waitStatus(b, bob, ['CONFIRMED', 'REJECTED'])]);
  assert.deepEqual([x.status, y.status].sort(), ['CONFIRMED', 'REJECTED']);
  await waitSeats(0);
});

test('12. security: no token, no socket; and nobody sees another user\'s booking or log', async () => {
  const bad = io(sys.base, { auth: {}, reconnection: false });
  assert.equal((await new Promise((resolve) => bad.on('connect_error', resolve))).message, 'unauthorized');
  bad.close();

  const spy = await watch(sys.base, bob);
  const id = await placed(alice, guests(1)); // no seats left: ends REJECTED, but still produces a full trail for alice
  await waitStatus(id, alice, ['REJECTED']);
  await new Promise((r) => setTimeout(r, 500));
  assert.equal(spy.events.filter((e) => e.name === 'log' || e.name === 'booking').length, 0);
  assert.equal((await fetch(`${sys.base}/bookings/${id}`, { headers: { authorization: `Bearer ${bob}` } })).status, 404);
  spy.close();
});
