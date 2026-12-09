// Redis Streams: events that are REMEMBERED, and what "delivered at least once" means in practice.
// Needs Redis on localhost:6380 (see ../redis/demo.js). Run: node demo.js
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { createClient } from 'redis';

const redis = createClient({ url: process.env.REDIS_URL ?? 'redis://localhost:6380' });
await redis.connect();

const run = randomUUID().slice(0, 8); // fresh keys per run so reruns don't see old data
const STREAM = `eda:demo:${run}:orders`;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const step = (n, t) => console.log(`\n── ${n}. ${t} ──`);
const log = (who, text) => console.log(`  ${who.padEnd(10)} ${text}`);

// publish: append an event to the stream (it stays there). eventId lets consumers spot duplicates.
const publish = (type, data) => redis.xAdd(STREAM, '*', { eventId: randomUUID(), type, data: JSON.stringify(data) });

// read up to `count` NEW events for this consumer (">" = never delivered to anyone in this group)
async function readNew(group, consumer, count = 10) {
  const res = await redis.xReadGroup(group, consumer, { key: STREAM, id: '>' }, { COUNT: count });
  return res?.[0].messages ?? [];
}
const ack = (group, id) => redis.xAck(STREAM, group, id);
const pending = async (group) => (await redis.xPending(STREAM, group)).pending;

try {
  step(1, 'The stream REMEMBERS: events published while nobody is listening are not lost');
  await publish('order.placed', { orderId: '101' });
  await publish('order.placed', { orderId: '102' });
  await publish('order.delivered', { orderId: '101' });
  log('publisher', 'published 3 events. No consumer exists yet. (With pub/sub they would be gone.)');

  await redis.xGroupCreate(STREAM, 'billing', '0'); // '0' = start from the very beginning
  const caughtUp = await readNew('billing', 'billing-1');
  for (const m of caughtUp) {
    log('billing-1', `got ${m.message.type} ${m.message.data}`);
    await ack('billing', m.id); // "I finished this one, you can forget it for my group"
  }
  assert.equal(caughtUp.length, 3);

  step(2, 'Each GROUP gets its own full copy (billing and audit are independent services)');
  await redis.xGroupCreate(STREAM, 'audit', '0');
  const auditSaw = await readNew('audit', 'audit-1');
  for (const m of auditSaw) await ack('audit', m.id);
  log('audit-1', `got all ${auditSaw.length} events too, without affecting billing`);
  assert.equal(auditSaw.length, 3);

  step(3, 'A consumer crashes BEFORE acknowledging: the event is not lost, another consumer takes over');
  await publish('order.delivered', { orderId: '102' });
  const [first] = await readNew('billing', 'billing-1');
  log('billing-1', `got ${first.message.type} ${first.message.data} ... and crashes before ack`);
  log('redis', `pending (delivered but not acknowledged): ${await pending('billing')}`);
  assert.equal(await pending('billing'), 1);

  await sleep(300); // wait until the event has been stuck long enough to count as abandoned
  const claimed = await redis.xAutoClaim(STREAM, 'billing', 'billing-2', 200, '0-0', { COUNT: 10 });
  for (const m of claimed.messages) {
    log('billing-2', `took over ${m.message.type} ${m.message.data}, processed it, acks`);
    await ack('billing', m.id);
  }
  log('redis', `pending now: ${await pending('billing')}`);
  assert.equal(claimed.messages.length, 1);
  assert.equal(await pending('billing'), 0);

  step(4, 'The catch: a crash AFTER doing the work but BEFORE ack means the event arrives TWICE');
  await publish('payment.charge', { orderId: '103', amount: 25 });
  let charges = 0;

  // A "charge" handler. The dedupe key makes it safe to run twice for the same event.
  async function charge(who, m, { dedupe }) {
    if (dedupe) {
      const firstTime = await redis.set(`eda:demo:${run}:done:${m.message.eventId}`, '1', { NX: true });
      if (!firstTime) return log(who, `already charged for event ${m.message.eventId.slice(0, 8)}, skipping`);
    }
    charges++;
    log(who, `CHARGED ${m.message.data} (total charges so far: ${charges})`);
  }

  const [e] = await readNew('billing', 'billing-1');
  await charge('billing-1', e, { dedupe: false });
  log('billing-1', 'crashes before ack');
  await sleep(300);
  const [again] = (await redis.xAutoClaim(STREAM, 'billing', 'billing-2', 200, '0-0')).messages;
  await charge('billing-2', again, { dedupe: false });
  await ack('billing', again.id);
  log('result', `customer charged ${charges} times for ONE order (bug!)`);
  assert.equal(charges, 2);

  step(5, 'The fix: make the handler idempotent (running it twice has the same effect as once)');
  charges = 0;
  await publish('payment.charge', { orderId: '104', amount: 40 });
  const [e2] = await readNew('billing', 'billing-1');
  await charge('billing-1', e2, { dedupe: true });
  log('billing-1', 'crashes before ack');
  await sleep(300);
  const [again2] = (await redis.xAutoClaim(STREAM, 'billing', 'billing-2', 200, '0-0')).messages;
  await charge('billing-2', again2, { dedupe: true });
  await ack('billing', again2.id);
  log('result', `customer charged ${charges} time(s) for ONE order`);
  assert.equal(charges, 1);

  console.log('\nall checks passed');
} finally {
  const keys = await redis.keys(`eda:demo:${run}:*`);
  if (keys.length) await redis.del(keys);
  await redis.quit();
}
