// Redis pub/sub basics. Needs Redis on localhost:6380:
//   docker run -d --rm --name eda-redis -p 127.0.0.1:6380:6379 redis:7
// Run: node demo.js
import assert from 'node:assert/strict';
import { createClient } from 'redis';

const URL = process.env.REDIS_URL ?? 'redis://localhost:6380';
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const step = (n, t) => console.log(`\n── ${n}. ${t} ──`);

// A connection that is subscribed can ONLY listen, so publishers and listeners use separate connections.
const publisher = createClient({ url: URL });
await publisher.connect();

async function listener(name) {
  const c = createClient({ url: URL });
  await c.connect();
  const got = [];
  const onMessage = (message, channel) => {
    got.push(channel);
    console.log(`  ${name.padEnd(8)} ← [${channel}] ${message}`);
  };
  return { client: c, got, onMessage };
}

const billing = await listener('billing');
const tracker = await listener('tracker');
const audit = await listener('audit');

step(1, 'Fan-out: one publish, every subscriber of that channel gets a copy');
await billing.client.subscribe('order.delivered', billing.onMessage);
await tracker.client.subscribe('driver.moved', tracker.onMessage);
await tracker.client.subscribe('order.delivered', tracker.onMessage);
let n = await publisher.publish('order.delivered', '{"orderId":"101"}');
console.log(`  publisher → [order.delivered]   (Redis says ${n} subscriber(s) received it)`);
await sleep(100);

step(2, 'Channels are separate: driver.moved only reaches who subscribed to it');
n = await publisher.publish('driver.moved', '{"orderId":"101","lat":12.9}');
console.log(`  publisher → [driver.moved]      (${n} received it)`);
await sleep(100);

step(3, 'Pattern subscribe: audit listens to everything starting with "order."');
await audit.client.pSubscribe('order.*', audit.onMessage);
await publisher.publish('order.placed', '{"orderId":"102"}');
await publisher.publish('order.delivered', '{"orderId":"102"}');
await publisher.publish('driver.moved', '{"orderId":"102"}'); // not matched by order.*
await sleep(100);

step(4, 'The catch: Redis pub/sub does NOT remember. Nobody listening = message is gone');
n = await publisher.publish('payment.failed', '{"orderId":"103"}'); // nobody subscribes to this yet
console.log(`  publisher → [payment.failed]    (${n} received it, so it vanished)`);
await billing.client.subscribe('payment.failed', billing.onMessage); // too late
await sleep(100);
console.log('  billing subscribed AFTER the publish and never saw it. Same thing happens if a service is down or restarting.');

assert.deepEqual(billing.got, ['order.delivered', 'order.delivered']); // steps 1 and 3, nothing from step 4
assert.deepEqual(tracker.got, ['order.delivered', 'driver.moved', 'order.delivered', 'driver.moved']);
assert.deepEqual(audit.got, ['order.placed', 'order.delivered']);
console.log('\nall checks passed');

await Promise.all([publisher, billing.client, tracker.client, audit.client].map((c) => c.quit()));
