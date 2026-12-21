import { cleanup } from './ns.js'; // first: sets MINI_NS before config is loaded
import { test, after } from 'node:test';
import assert from 'node:assert/strict';
import { createClient } from 'redis';

const { EVENT_ID, REDIS_URL, TOTAL_SEATS, faultKey } = await import('../shared/config.js');
const { listDead, replayDead } = await import('../shared/dead.js');
const { makeProbe } = await import('./probe.js');
const seats = await import('../seats/index.js');
const payments = await import('../payments/index.js');
const tickets = await import('../tickets/index.js');

const redis = createClient({ url: REDIS_URL });
await redis.connect();
const open = []; // everything a test started: stopped in after() even when a test fails halfway
const track = (stop) => { let done = false; const once = async () => { if (!done) { done = true; await stop(); } }; open.push(once); return once; };
after(async () => {
  for (const stop of open) await stop().catch(() => {});
  await redis.quit();
  await cleanup();
});

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const until = async (cond, what, ms = 6000) => {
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
const probe = async (name) => {
  const p = await makeProbe(name);
  p.stop = track(p.stop);
  return p;
};
const rows = async (s, sql, args = []) => (await s.db.pool.query(sql, args)).rows;
const cmd = (id, extra = {}) => ({ bookingId: id, seats: 2, amount: 10000, simulate: {}, ...extra });
const reply = (p, type, id) => p.waitFor((m) => m.type === type && m.key === id);
const REPLIES = new Set(['seats.held', 'seats.rejected', 'seats.released', 'payment.succeeded', 'payment.failed', 'payment.refunded', 'ticket.issued', 'ticket.failed', 'ticket.voided']);
const noReply = async (p, ids, ms = 700) => { await sleep(ms); return p.seen.filter((m) => m.key === ids && REPLIES.has(m.type)); };

// ───────────── seats ─────────────
const available = async (s) => (await rows(s, 'SELECT available FROM inventory WHERE event_id = $1', [EVENT_ID]))[0].available;

test('seats: hold 2 replies seats.held and announces the new count with seats.changed', async () => {
  const s = await boot(seats);
  const p = await probe('pr1');
  const before = await available(s);
  await p.send('seats.hold', 's1-a', cmd('s1-a'));
  await reply(p, 'seats.held', 's1-a');
  await p.waitFor((m) => m.type === 'seats.changed' && m.key === EVENT_ID && m.data.available === before - 2);
  assert.equal(await available(s), before - 2);
  await p.stop();
  await s.stop();
});

test('seats: reset puts every seat back and a late release of an old hold cannot add seats beyond the total', async () => {
  const s = await boot(seats);
  const p = await probe('pr1r');
  await p.send('seats.hold', 's1r-a', cmd('s1r-a', { seats: 3 }));
  await reply(p, 'seats.held', 's1r-a');
  const resetId = p.seen.length;
  await p.send('seats.reset', EVENT_ID, {}); // a new probe also sees old history: only count what comes after
  await until(async () => p.seen.slice(resetId).some((m) => m.type === 'seats.changed' && m.data.available === TOTAL_SEATS), 'seats.changed after the reset');
  assert.equal(await available(s), TOTAL_SEATS);
  await p.send('seats.release', 's1r-a', cmd('s1r-a', { seats: 3 })); // a saga that was in flight undoes its old hold
  await reply(p, 'seats.released', 's1r-a');
  assert.equal(await available(s), TOTAL_SEATS);
  await p.stop();
  await s.stop();
});

test('seats: hold 20 replies seats.rejected with reason sold out', async () => {
  const s = await boot(seats);
  const p = await probe('pr2');
  const before = await available(s);
  await p.send('seats.hold', 's2-a', cmd('s2-a', { seats: 20 }));
  const m = await reply(p, 'seats.rejected', 's2-a');
  assert.equal(m.data.reason, 'sold out');
  assert.equal(await available(s), before);
  await p.stop();
  await s.stop();
});

test('seats: release after hold restores the seats and replies seats.released', async () => {
  const s = await boot(seats);
  const p = await probe('pr3');
  const before = await available(s);
  await p.send('seats.hold', 's3-a', cmd('s3-a'));
  await reply(p, 'seats.held', 's3-a');
  await p.send('seats.release', 's3-a', cmd('s3-a'));
  await reply(p, 'seats.released', 's3-a');
  assert.equal(await available(s), before);
  assert.equal((await rows(s, 'SELECT status FROM holds WHERE booking_id = $1', ['s3-a']))[0].status, 'RELEASED');
  await p.stop();
  await s.stop();
});

test('seats: release before hold leaves a tombstone, the later hold changes nothing', async () => {
  const s = await boot(seats);
  const p = await probe('pr4');
  const before = await available(s);
  await p.send('seats.release', 's4-a', cmd('s4-a'));
  await reply(p, 'seats.released', 's4-a');
  await p.send('seats.hold', 's4-a', cmd('s4-a'));
  assert.deepEqual((await noReply(p, 's4-a')).map((m) => m.type), ['seats.released']); // the hold produced no reply
  assert.equal(await available(s), before);
  await p.stop();
  await s.stop();
});

// ───────────── payments ─────────────
const money = async (s, id) => {
  const [c] = await rows(s, 'SELECT ok, amount, calls FROM provider_charges WHERE key = $1', [`charge-${id}`]);
  const [r] = await rows(s, 'SELECT amount FROM provider_refunds WHERE key = $1', [`refund-${id}`]);
  return { calls: c?.calls ?? 0, net: (c?.ok ? c.amount : 0) - (r?.amount ?? 0) };
};

test('payments: charge replies payment.succeeded; the same command twice charges the provider once', async () => {
  const s = await boot(payments);
  const p = await probe('pr5');
  await p.send('payments.charge', 's5-a', cmd('s5-a'));
  await reply(p, 'payment.succeeded', 's5-a');
  await p.send('payments.charge', 's5-a', cmd('s5-a')); // a second command (new event id) for the same booking
  await sleep(700);
  assert.equal(p.seen.filter((m) => m.type === 'payment.succeeded' && m.key === 's5-a').length, 1);
  assert.deepEqual(await money(s, 's5-a'), { calls: 1, net: 10000 });
  await p.stop();
  await s.stop();
});

test('payments: simulate.paymentDeclines replies payment.failed', async () => {
  const s = await boot(payments);
  const p = await probe('pr6');
  await p.send('payments.charge', 's6-a', cmd('s6-a', { simulate: { paymentDeclines: true } }));
  const m = await reply(p, 'payment.failed', 's6-a');
  assert.equal(m.data.reason, 'card declined');
  assert.equal((await money(s, 's6-a')).net, 0);
  await p.stop();
  await s.stop();
});

test('payments: refund after charge replies payment.refunded and nets the money to 0', async () => {
  const s = await boot(payments);
  const p = await probe('pr7');
  await p.send('payments.charge', 's7-a', cmd('s7-a'));
  await reply(p, 'payment.succeeded', 's7-a');
  await p.send('payments.refund', 's7-a', cmd('s7-a'));
  await reply(p, 'payment.refunded', 's7-a');
  assert.equal((await money(s, 's7-a')).net, 0);
  assert.equal((await rows(s, 'SELECT status FROM charges WHERE booking_id = $1', ['s7-a']))[0].status, 'REFUNDED');
  await p.stop();
  await s.stop();
});

test('payments: refundFails is dead-lettered after 3 attempts; after the cleared marker and replayDead the refund succeeds', async () => {
  const s = await boot(payments);
  const p = await probe('pr8');
  const id = 's8-a';
  await p.send('payments.charge', id, cmd(id, { simulate: { refundFails: true } }));
  await reply(p, 'payment.succeeded', id);
  await p.send('payments.refund', id, cmd(id, { simulate: { refundFails: true } }));
  await until(async () => (await listDead(redis)).some((e) => e.key === id), 'the refund in the dead-letter stream');
  assert.equal(p.seen.filter((m) => m.type === 'payment.refunded' && m.key === id).length, 0);
  assert.equal((await money(s, id)).net, 10000); // still charged
  assert.equal(await replayDead(redis) >= 1, true);
  assert.equal(await redis.get(faultKey('cleared', id)), '1');
  await reply(p, 'payment.refunded', id);
  assert.equal((await money(s, id)).net, 0);
  await p.stop();
  await s.stop();
});

test('payments: copy A owns lanes 0,1 and copy B owns lanes 2,3', async () => {
  const a = await boot(payments, { copy: 'A' });
  const b = await boot(payments, { copy: 'B' });
  await until(() => a.owned().length + b.owned().length === 4, 'all lanes owned');
  assert.deepEqual(a.owned(), [0, 1]);
  assert.deepEqual(b.owned(), [2, 3]);
  await a.stop();
  await b.stop();
});

// ───────────── tickets ─────────────
const ticketStatus = async (s, id) => (await rows(s, 'SELECT status FROM tickets WHERE booking_id = $1', [id]))[0]?.status;

test('tickets: issue replies ticket.issued', async () => {
  const s = await boot(tickets);
  const p = await probe('pr9');
  await p.send('tickets.issue', 's9-a', cmd('s9-a'));
  await reply(p, 'ticket.issued', 's9-a');
  assert.equal(await ticketStatus(s, 's9-a'), 'ISSUED');
  await p.stop();
  await s.stop();
});

test('tickets: simulate.ticketFails replies ticket.failed', async () => {
  const s = await boot(tickets);
  const p = await probe('pr10');
  await p.send('tickets.issue', 's10-a', cmd('s10-a', { simulate: { ticketFails: true } }));
  const m = await reply(p, 'ticket.failed', 's10-a');
  assert.equal(m.data.reason, 'ticket printer jammed');
  assert.equal(await ticketStatus(s, 's10-a'), 'FAILED');
  await p.stop();
  await s.stop();
});

test('tickets: void after issue replies ticket.voided and the row is VOIDED', async () => {
  const s = await boot(tickets);
  const p = await probe('pr11');
  await p.send('tickets.issue', 's11-a', cmd('s11-a'));
  await reply(p, 'ticket.issued', 's11-a');
  await p.send('tickets.void', 's11-a', cmd('s11-a'));
  await reply(p, 'ticket.voided', 's11-a');
  assert.equal(await ticketStatus(s, 's11-a'), 'VOIDED');
  await p.stop();
  await s.stop();
});

test('tickets: void before issue leaves a tombstone, the later issue does nothing', async () => {
  const s = await boot(tickets);
  const p = await probe('pr12');
  await p.send('tickets.void', 's12-a', cmd('s12-a'));
  await reply(p, 'ticket.voided', 's12-a');
  await p.send('tickets.issue', 's12-a', cmd('s12-a'));
  assert.deepEqual((await noReply(p, 's12-a')).map((m) => m.type), ['ticket.voided']);
  assert.equal(await ticketStatus(s, 's12-a'), 'CANCELLED');
  await p.stop();
  await s.stop();
});

test('tickets: simulate.ticketsDown is retried then dead-lettered, no ticket exists', async () => {
  const s = await boot(tickets);
  const p = await probe('pr13');
  await p.send('tickets.issue', 's13-a', cmd('s13-a', { simulate: { ticketsDown: true } }));
  await until(async () => (await listDead(redis)).some((e) => e.key === 's13-a' && e.service === 'tickets'), 'the issue in the dead-letter stream');
  assert.equal(await ticketStatus(s, 's13-a'), undefined);
  await p.stop();
  await s.stop();
});
