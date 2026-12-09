// Ticket booking with Redis Streams: success, declined payment, sold out, crash, service down, poison event.
// Needs Redis on localhost:6380 (see ../redis/demo.js). Run: node demo.js
//
//   API ──booking.requested──► [ ONE STREAM ] ◄── every service reads it through its own group
//   payments  : booking.requested  → charge card  → payment.succeeded | payment.failed
//   bookings  : payment.*          → confirm or fail booking (release seats) → booking.confirmed | booking.failed
//   notifications : booking.*      → send the customer an email
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { createClient } from 'redis';

const redis = createClient({ url: process.env.REDIS_URL ?? 'redis://localhost:6380' });
await redis.connect();

const run = randomUUID().slice(0, 6); // fresh keys per run
const K = (s) => `eda:booking:${run}:${s}`;
const STREAM = K('events');
const DEAD = K('dead-letter');
const CLAIM_IDLE_MS = 300; // an event untouched this long is treated as abandoned
const MAX_ATTEMPTS = 3;
const CARD_LIMIT = 1000;

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const until = async (cond, what) => {
  for (let i = 0; i < 200; i++) {
    if (await cond()) return;
    await sleep(50);
  }
  throw new Error(`timed out waiting for: ${what}`);
};
const log = (who, text) => console.log(`  ${who.padEnd(15)} ${text}`);
const step = (n, t) => console.log(`\n── ${n}. ${t} ──`);

// ───────────── a fake payment provider that behaves like Stripe API v1's idempotency keys ─────────────
// Modelled on https://docs.stripe.com/api/idempotent_requests and https://docs.stripe.com/error-low-level :
//  - first request with a key executes, and its result (success OR error) is saved
//  - same key again while the first is still running  → 409 ("wait and retry with the SAME key")
//  - same key again after it finished                 → the saved response is replayed, no second charge
//  - same key with different parameters               → an error
// Not modelled: the 24h key expiry (after that, the same key can run a NEW charge in the real thing).
const provider = {
  saved: new Map(), // idempotency key -> { params, state: 'running' | 'done', response }
  moneyMoved: [], // booking ids that were really charged (the thing that must never contain a duplicate)
  conflicts: 0,
  replays: 0,
  async charge(key, params, delayMs = 0) {
    const prev = this.saved.get(key);
    if (prev) {
      if (JSON.stringify(prev.params) !== JSON.stringify(params)) return { status: 400, error: 'idempotency key reused with different parameters' };
      if (prev.state === 'running') {
        this.conflicts++;
        return { status: 409, error: 'a request with this key is still executing' };
      }
      this.replays++;
      return { ...prev.response, replayed: true }; // real header: Idempotent-Replayed: true
    }
    const entry = { params, state: 'running' };
    this.saved.set(key, entry); // saved as soon as execution begins
    await sleep(delayMs); // the provider (or network) is slow
    const response = params.amount > CARD_LIMIT ? { status: 402, error: 'card_declined' } : { status: 200 };
    if (response.status === 200) this.moneyMoved.push(params.bookingId);
    entry.response = response;
    entry.state = 'done';
    return response;
  },
};

// ───────────── producing: add an event to the stream ─────────────
async function publish(from, type, data) {
  const id = await redis.xAdd(STREAM, '*', { eventId: randomUUID(), type, data: JSON.stringify(data) });
  log(from, `publishes ${type} ${data.bookingId}   (stream id ${id})`);
}

// ───────────── consuming: a worker is a loop: rescue stuck events, read new ones, handle, ack ─────────────
class Crash extends Error {}
const acks = []; // every ack a worker sent and what Redis answered (1 = removed it, 0 = someone else already had)
const drained = []; // booking ids a worker found in its OWN pending list when it restarted

function startWorker(group, name, handle) {
  const conn = redis.duplicate(); // own connection: a blocking read would freeze a shared one
  let running = true;

  async function process(m) {
    const [info] = await conn.xPendingRange(STREAM, group, m.id, m.id, 1);
    if (info.deliveriesCounter > MAX_ATTEMPTS) {
      await conn.xAdd(DEAD, '*', { ...m.message, group, originalId: m.id });
      await conn.xAck(STREAM, group, m.id); // stop retrying; a human looks at the dead-letter stream
      return log(name, `gave up on ${m.message.type} after ${MAX_ATTEMPTS} attempts → moved to dead-letter stream`);
    }
    try {
      await handle(m.message.type, JSON.parse(m.message.data), m.message.eventId, name);
      const n = await conn.xAck(STREAM, group, m.id); // "done": only now does Redis stop tracking it for this group
      acks.push({ name, type: m.message.type, bookingId: JSON.parse(m.message.data).bookingId, n });
      if (n === 0) log(name, 'ack answered 0: another worker already finished this event');
    } catch (err) {
      if (err instanceof Crash) {
        running = false;
        return log(name, '💥 CRASHED before sending ack');
      }
      log(name, `failed (attempt ${info.deliveriesCounter}): ${err.message}. Stays pending, will be retried`);
    }
  }

  const loop = (async () => {
    await conn.connect();
    // On startup, first finish whatever is still pending under MY OWN name ('0' = my pending, '>' = new events).
    const own = (await conn.xReadGroup(group, name, { key: STREAM, id: '0' }, { COUNT: 100 }))?.[0].messages.filter(Boolean) ?? [];
    if (own.length) log(name, `restarted: found ${own.length} event(s) still pending under my own name, finishing them first`);
    for (const m of own) {
      drained.push(JSON.parse(m.message.data).bookingId);
      await process(m);
    }
    while (running) {
      const stuck = (await conn.xAutoClaim(STREAM, group, name, CLAIM_IDLE_MS, '0-0', { COUNT: 10 })).messages;
      const res = await conn.xReadGroup(group, name, { key: STREAM, id: '>' }, { COUNT: 10, BLOCK: 200 });
      for (const m of [...stuck, ...(res?.[0].messages ?? [])].filter(Boolean)) {
        if (!running) break;
        await process(m);
      }
    }
    await conn.quit();
  })();

  return { stop: async () => { running = false; await loop; } };
}

// ───────────── the services ─────────────
let crashNext = false;
let crashed = false;
let slowStarted = false;

async function payments(type, d, _eventId, who) {
  if (type !== 'booking.requested') return; // each group sees every event and only acts on its own
  log(who, `received ${type} ${d.bookingId}`);
  // The SAME key for every attempt at this booking's charge, from any worker, any restart.
  // It is derived from the booking, never random per attempt (Stripe: "Derive the key from a user-attached object").
  const key = `booking-${d.bookingId}-charge`;
  const params = { bookingId: d.bookingId, amount: d.amount };
  const delayMs = who === 'payments-slow' ? 1500 : 0; // far beyond CLAIM_IDLE_MS plus the claim loop's ~200ms polling
  if (delayMs) {
    slowStarted = true;
    log(who, 'sends the charge to the provider, which is slow today (1.5s, longer than the claim limit, but nobody is dead)');
  }

  let res;
  for (let attempt = 0; attempt < 20; attempt++) {
    res = await provider.charge(key, params, delayMs);
    if (res.status !== 409) break;
    log(who, '409 from provider: same key is still running. Waiting, then retrying with the SAME key (never a new one)');
    await sleep(200);
  }
  if (res.status === 409) throw new Error('provider still busy'); // give up this attempt, event stays pending

  if (res.status === 402) {
    log(who, 'card declined');
    return publish(who, 'payment.failed', { bookingId: d.bookingId, reason: 'card declined' });
  }
  log(who, res.replayed ? 'provider REPLAYED the saved result: no new charge' : `provider CHARGED ${d.amount}`);
  if (crashNext && !res.replayed) {
    crashNext = false;
    crashed = true;
    throw new Crash(); // money taken, event not published, no ack
  }
  await publish(who, 'payment.succeeded', { bookingId: d.bookingId });
}

async function bookings(type, d, _eventId, who) {
  if (type !== 'payment.succeeded' && type !== 'payment.failed') return;
  log(who, `received ${type} ${d.bookingId}`);
  const key = K(`booking:${d.bookingId}`);
  const b = await redis.hGetAll(key);
  // ponytail: read-then-write is not atomic; fine with one bookings worker, use a Lua script/transaction with more
  if (b.status !== 'PENDING') return log(who, `booking is already ${b.status}, ignoring duplicate`);
  if (type === 'payment.succeeded') {
    await redis.hSet(key, 'status', 'CONFIRMED');
    await publish(who, 'booking.confirmed', { bookingId: d.bookingId });
  } else {
    await redis.hSet(key, 'status', 'FAILED');
    await redis.incrBy(K('seats'), Number(b.seats));
    log(who, `released ${b.seats} seat(s)`);
    await publish(who, 'booking.failed', { bookingId: d.bookingId, reason: d.reason });
  }
}

const emails = [];
async function notifications(type, d, eventId, who) {
  if (type !== 'booking.confirmed' && type !== 'booking.failed') return;
  if (d.bookingId === 'B5') throw new Error('email provider rejects this address'); // a "poison" event
  if (!(await redis.set(K(`emailed:${eventId}`), '1', { NX: true }))) return log(who, 'already emailed, skipping duplicate');
  emails.push(`${d.bookingId}:${type}`);
  log(who, `📧 emails customer: ${d.bookingId} ${type === 'booking.confirmed' ? 'is confirmed' : `failed (${d.reason})`}`);
}

// ───────────── the API: what the customer's request does ─────────────
async function book(id, seats, amount) {
  log('api', `customer asks for ${seats} seat(s) on ${id}, amount ${amount}`);
  const left = await redis.decrBy(K('seats'), seats); // atomic hold: two customers can't both take the last seat
  if (left < 0) {
    await redis.incrBy(K('seats'), seats);
    return log('api', `REJECTED: only ${left + seats} seat(s) left. No event published, nothing to undo`);
  }
  await redis.hSet(K(`booking:${id}`), { status: 'PENDING', seats });
  await publish('api', 'booking.requested', { bookingId: id, seats, amount });
}

const status = async (id) => (await redis.hGet(K(`booking:${id}`), 'status')) ?? null;
const seatsLeft = async () => Number(await redis.get(K('seats')));
const workers = [];
let pay2; // the payments-2 worker, restarted later in step 7

try {
  step(0, 'Setup: 5 seats, an empty stream, and one consumer group per service');
  await redis.set(K('seats'), 5);
  // MKSTREAM creates the stream if it doesn't exist. '0' = a group reads from the very beginning, so it can never miss events.
  for (const g of ['payments', 'bookings', 'notifications']) await redis.xGroupCreate(STREAM, g, '0', { MKSTREAM: true });
  log('redis', 'stream created, groups: payments, bookings, notifications');
  workers.push(startWorker('payments', 'payments-1', payments), startWorker('bookings', 'bookings-1', bookings));
  log('system', 'payments-1 and bookings-1 are running. notifications is DOWN');

  step(1, 'SUCCESS path: B1 books 2 seats, pays 100');
  await book('B1', 2, 100);
  await until(async () => (await status('B1')) === 'CONFIRMED', 'B1 confirmed');
  log('system', `B1 is CONFIRMED, seats left: ${await seatsLeft()}. Nobody called anybody: each service just reacted to an event`);

  step(2, 'FAILURE: payment declined (B2 pays 99999)');
  await book('B2', 2, 99_999);
  await until(async () => (await status('B2')) === 'FAILED', 'B2 failed');
  log('system', `B2 is FAILED, its seats were released, seats left: ${await seatsLeft()}`);

  step(3, 'FAILURE: sold out (B3 wants 4 seats, 3 left)');
  await book('B3', 4, 100);

  step(4, 'FAILURE: a service was DOWN. Notifications starts late and catches up from the stream');
  log('redis', `events waiting for the notifications group: ${(await redis.xInfoGroups(STREAM)).find((g) => g.name === 'notifications').lag}`);
  workers.push(startWorker('notifications', 'notifications-1', notifications));
  await until(() => emails.length === 2, 'two emails');

  step(5, 'FAILURE: payments-1 CRASHES right after charging, before publishing or acking (B4)');
  crashNext = true;
  await book('B4', 1, 50);
  await until(() => crashed, 'crash');
  log('redis', `events delivered but never acknowledged: ${(await redis.xPending(STREAM, 'payments')).pending}`);
  log('system', 'a replacement worker, payments-2, starts and will rescue it once the event is idle long enough');
  pay2 = startWorker('payments', 'payments-2', payments);
  workers.push(pay2);
  await until(async () => (await status('B4')) === 'CONFIRMED', 'B4 confirmed');
  log('system', `provider has really charged: ${provider.moneyMoved.join(', ')} (B4 once, even though two workers handled it)`);

  step(6, 'FAILURE: a poison event (B5 always fails to email). It must not block B6 behind it');
  await book('B5', 1, 50);
  await book('B6', 1, 50);
  await until(() => emails.includes('B6:booking.confirmed'), 'B6 emailed');
  await until(async () => (await redis.xLen(DEAD)) === 1, 'dead letter');

  step(7, 'RESTART: a worker crashes, comes back under the SAME name, and finishes its own pending event first');
  await redis.incrBy(K('seats'), 2);
  log('system', 'the venue releases 2 more seats');
  crashed = false;
  crashNext = true;
  await book('B7', 1, 50);
  await until(() => crashed, 'second crash'); // payments-2 is the only payments worker, so it takes the hit
  log('redis', `events delivered but never acknowledged: ${(await redis.xPending(STREAM, 'payments')).pending}`);
  log('system', 'payments-2 restarts immediately (well before the 300ms claim limit)');
  pay2 = startWorker('payments', 'payments-2', payments);
  workers.push(pay2);
  await until(async () => (await status('B7')) === 'CONFIRMED', 'B7 confirmed');
  log('system', 'B7 finished by the restarted worker reading its own pending list, no other worker had to rescue it');

  step(8, 'SLOW, NOT DEAD: a worker is slow, another worker claims its event, and BOTH send the charge. The idempotency key protects the money');
  await pay2.stop(); // only payments-slow and payments-fast will exist
  workers.push(startWorker('payments', 'payments-slow', payments));
  await book('B8', 1, 50);
  await until(() => slowStarted, 'slow worker started');
  log('system', 'payments-fast starts while payments-slow is still waiting on the provider; the event has been idle past the limit');
  workers.push(startWorker('payments', 'payments-fast', payments));
  // only the PAYMENTS workers: bookings and notifications also ack this event, but in their own groups
  const b8Acks = () => acks.filter((a) => a.name.startsWith('payments-') && a.type === 'booking.requested' && a.bookingId === 'B8');
  await until(() => b8Acks().length === 2, 'both workers finished B8');
  await until(() => emails.includes('B8:booking.confirmed'), 'B8 emailed');
  await sleep(500); // give any duplicate time to show up

  console.log('\n── The stream afterwards: a complete, ordered history of everything that happened ──');
  const all = await redis.xRange(STREAM, '-', '+');
  all.forEach((m, i) => console.log(`  #${String(i + 1).padStart(2)} ${m.message.type.padEnd(20)} ${JSON.parse(m.message.data).bookingId}`));
  const dead = await redis.xRange(DEAD, '-', '+');
  console.log(`\n  dead-letter stream: ${dead.map((m) => `${m.message.type} ${JSON.parse(m.message.data).bookingId} (group ${m.message.group})`)}`);
  console.log(`  final: B1 ${await status('B1')}, B2 ${await status('B2')}, B4 ${await status('B4')}, B6 ${await status('B6')}, B7 ${await status('B7')}, B8 ${await status('B8')}, seats left ${await seatsLeft()}`);

  assert.equal(await status('B1'), 'CONFIRMED');
  assert.equal(await status('B2'), 'FAILED');
  assert.equal(await status('B3'), null, 'sold-out booking never created');
  assert.equal(await status('B4'), 'CONFIRMED');
  assert.deepEqual([...provider.moneyMoved].sort(), ['B1', 'B4', 'B5', 'B6', 'B7', 'B8'], 'each booking charged exactly once (B2 declined; B5 only has a broken email)');
  assert.equal(await status('B5'), 'CONFIRMED');
  assert.deepEqual(emails.sort(), ['B1:booking.confirmed', 'B2:booking.failed', 'B4:booking.confirmed', 'B6:booking.confirmed', 'B7:booking.confirmed', 'B8:booking.confirmed']);
  // step 7: the restarted worker found B7 in its own pending list (not rescued by a claim)
  assert.ok(drained.includes('B7'), 'B7 was finished from the restarted worker\'s own pending list');
  assert.equal(await status('B7'), 'CONFIRMED');
  // step 8: both workers handled B8 and sent the charge, but money moved once and Redis honoured one ack
  assert.equal(provider.moneyMoved.filter((b) => b === 'B8').length, 1, 'B8 charged once');
  assert.ok(provider.conflicts >= 1, 'the claiming worker hit the 409 while the first request was still running');
  assert.ok(provider.replays >= 1, 'and then got the saved result instead of charging again');
  assert.equal(b8Acks().reduce((sum, a) => sum + a.n, 0), 1, 'exactly one of the two acks removed the event');
  const b8Events = all.filter((m) => JSON.parse(m.message.data).bookingId === 'B8').map((m) => m.message.type);
  assert.equal(b8Events.filter((t) => t === 'payment.succeeded').length, 2, 'payment.succeeded was published twice');
  assert.equal(b8Events.filter((t) => t === 'booking.confirmed').length, 1, 'but the booking was confirmed only once');
  assert.equal(await status('B8'), 'CONFIRMED');
  assert.equal(await seatsLeft(), 0);
  console.log('\nall checks passed');
} finally {
  await Promise.all(workers.map((w) => w.stop()));
  const keys = await redis.keys(`eda:booking:${run}:*`);
  if (keys.length) await redis.del(keys);
  await redis.quit();
}
