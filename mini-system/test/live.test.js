import { cleanup } from './ns.js'; // first: sets MINI_NS before config is loaded
import { test, after } from 'node:test';
import assert from 'node:assert/strict';
import { io } from 'socket.io-client';

const { start: startApi } = await import('../api/index.js');
const seats = await import('../seats/index.js');
const payments = await import('../payments/index.js');
const tickets = await import('../tickets/index.js');
const orchestrator = await import('../orchestrator/index.js');

const open = [];
const track = (stop) => { let done = false; const once = async () => { if (!done) { done = true; await stop(); } }; open.push(once); return once; };
after(async () => {
  for (const stop of open.reverse()) await stop().catch(() => {});
  await cleanup();
});

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const until = async (cond, what, ms = 10000) => {
  const end = Date.now() + ms;
  while (!(await cond())) {
    if (Date.now() > end) throw new Error(`timed out waiting for: ${what}`);
    await sleep(25);
  }
};

for (const mod of [seats, tickets, orchestrator]) { const s = await mod.start(); s.stop = track(s.stop); }
const pay = await payments.start({ copy: 'S' });
pay.stop = track(pay.stop);
const api = await startApi({ port: 0, demoMode: true });
api.stop = track(api.stop);
const base = `http://127.0.0.1:${api.port}`;

const post = (path, { token, key, body } = {}) =>
  fetch(base + path, { method: 'POST', headers: { 'content-type': 'application/json', ...(token ? { authorization: `Bearer ${token}` } : {}), ...(key ? { 'idempotency-key': key } : {}) }, body: JSON.stringify(body ?? {}) });
const get = (path, token) => fetch(base + path, { headers: token ? { authorization: `Bearer ${token}` } : {} });
const login = async (user) => (await (await post('/login', { body: { user } })).json()).token;
const book = async (token, key, extra = {}) => (await (await post('/bookings', { token, key, body: { attendees: [{ name: 'Ann' }], ...extra } })).json()).id;

// a socket that records everything the server pushes
async function watch(token) {
  const socket = io(base, { auth: { token }, reconnection: false });
  const events = [];
  for (const name of ['log', 'booking', 'seats']) socket.on(name, (e) => events.push({ name, ...e }));
  await new Promise((resolve, reject) => { socket.on('connect', resolve); socket.on('connect_error', reject); });
  track(async () => socket.close());
  return { socket, events, waitFor: (pred, what) => until(() => events.some(pred), what) };
}

test('a socket without a valid token is rejected', async () => {
  for (const auth of [{}, { token: 'garbage' }]) {
    const socket = io(base, { auth, reconnection: false });
    const err = await new Promise((resolve) => socket.on('connect_error', resolve));
    assert.equal(err.message, 'unauthorized');
    socket.close();
  }
});

test('the owner sees every step of the booking live, in order, ending CONFIRMED; others see only the seat count', async () => {
  const alice = await login('alice');
  const bob = await login('bob');
  const a = await watch(alice);
  const b = await watch(bob);
  const id = await book(alice, 'live-1');
  await a.waitFor((e) => e.name === 'booking' && e.id === id && e.status === 'CONFIRMED', 'CONFIRMED pushed to alice');
  const types = a.events.filter((e) => e.name === 'log' && e.bookingId === id).map((e) => e.type);
  assert.deepEqual(types, ['booking.requested', 'seats.hold', 'seats.held', 'payments.charge', 'payment.succeeded', 'tickets.issue', 'ticket.issued', 'booking.confirmed']);
  const statuses = a.events.filter((e) => e.name === 'booking' && e.id === id).map((e) => e.status).filter((s, i, all) => s !== all[i - 1]);
  assert.deepEqual(statuses, ['SEATS HELD', 'PAID', 'CONFIRMED']);

  assert.equal(b.events.filter((e) => e.name === 'log').length, 0); // bob never sees alice's log lines
  assert.equal(b.events.filter((e) => e.name === 'booking').length, 0);
  assert.ok(b.events.some((e) => e.name === 'seats')); // but the seat count is for everyone

  // a reload shows the same state, and GET /seats equals the last count that was pushed
  const mine = await (await get('/bookings', alice)).json();
  assert.equal(mine.find((x) => x.id === id).status, 'CONFIRMED');
  const lastPushed = b.events.filter((e) => e.name === 'seats').at(-1).available;
  assert.equal((await (await get('/seats')).json()).available, lastPushed);
});

test('a stuck undo shows needs attention, and replay finishes the booking', async () => {
  const alice = await login('alice');
  const a = await watch(alice);
  const id = await book(alice, 'live-2', { simulate: { ticketFails: true, refundFails: true } });
  await a.waitFor((e) => e.name === 'booking' && e.id === id && e.needsAttention === true, 'needs attention pushed');
  assert.equal(a.events.filter((e) => e.name === 'booking' && e.id === id).at(-1).status, 'CANCELLING');

  assert.equal((await post('/demo/replay')).status, 401); // replay needs a login
  const replay = await post('/demo/replay', { token: alice });
  assert.equal(replay.status, 200);
  assert.ok((await replay.json()).replayed >= 1);
  await a.waitFor((e) => e.name === 'booking' && e.id === id && e.status === 'CANCELLED', 'CANCELLED after replay');
  const last = a.events.filter((e) => e.name === 'booking' && e.id === id).at(-1);
  assert.equal(last.needsAttention, false);
});

test('replay with nothing dead answers 0', async () => {
  const alice = await login('alice');
  const r = await post('/demo/replay', { token: alice });
  assert.deepEqual(await r.json(), { replayed: 0 });
});
