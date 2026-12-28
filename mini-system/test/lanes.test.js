import { cleanup } from './ns.js'; // first: sets MINI_NS before config is loaded
import { test, after } from 'node:test';
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { createClient } from 'redis';

const { DEAD_KEY, REDIS_URL, faultKey, laneKey, laneOf, leaseKey } = await import('../shared/config.js');
const { openDb } = await import('../shared/db.js');
const { startService } = await import('../shared/lanes.js');
const { listDead, replayDead } = await import('../shared/dead.js');
const { makeProbe } = await import('./probe.js');

const redis = createClient({ url: REDIS_URL });
await redis.connect();
const open = []; // everything a test started: stopped in after() even when a test fails halfway, so the process can exit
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
const keyOnLane = (prefix, lane) => {
  for (let i = 0; ; i++) if (laneOf(`${prefix}-${i}`) === lane) return `${prefix}-${i}`;
};
const ALL = [0, 1, 2, 3];
// A service named wN handles 'a.b' and records only messages whose key starts with tN-: a new consumer group starts reading every lane from the
// beginning, so it also sees the messages of earlier tests, and those must not count.
async function worker(name, { copy = 'A', prefer = ALL, handlers, db } = {}) {
  const calls = [];
  const mine = `t${name.slice(1)}-`;
  const database = db ?? (await openDb(name, ''));
  const service = await startService({
    name,
    copy,
    db: database,
    prefer,
    handlers: handlers ?? { 'a.b': async (c, emit, data, msg) => { if (msg.key.startsWith(mine)) calls.push({ ...msg, data }); } },
  });
  const stop = track(async () => { await service.stop(); if (!db) await database.close(); });
  return { service, calls, db: database, stop };
}
const probe = async (name) => {
  const p = await makeProbe(name);
  p.stop = track(p.stop);
  return p;
};
const dropDead = async (service) => {
  for (const e of await listDead(redis)) if (e.service === service) await redis.xDel(DEAD_KEY, e.id);
};

test('a message sent through the outbox reaches the handler once and the outbox row is marked published', async () => {
  const w = await worker('w1');
  const p = await probe('p1');
  await p.send('a.b', 't1-a', { n: 1 });
  await until(() => w.calls.length === 1, 'handler call');
  await sleep(500);
  assert.equal(w.calls.length, 1);
  assert.deepEqual(w.calls[0].data, { n: 1 });
  assert.equal(w.calls[0].key, 't1-a');
  const { rows } = await p.db.pool.query('SELECT published_at FROM outbox');
  assert.equal(rows.length, 1);
  assert.notEqual(rows[0].published_at, null);
  await p.stop();
  await w.stop();
});

test('the same event id delivered twice runs the handler once', async () => {
  const w = await worker('w2');
  const p = await probe('p2');
  await p.send('a.b', 't2-a', { n: 1 });
  await until(() => w.calls.length === 1, 'first delivery');
  const [first] = await redis.xRange(laneKey(laneOf('t2-a')), '-', '+', { COUNT: 1000 }).then((es) => es.filter((e) => e.message.key === 't2-a'));
  await redis.xAdd(laneKey(laneOf('t2-a')), '*', first.message); // the very same event again (same id)
  await sleep(600);
  assert.equal(w.calls.length, 1);
  await p.stop();
  await w.stop();
});

test('messages of one key are handled in the order they were sent', async () => {
  const w = await worker('w3');
  const p = await probe('p3');
  const keys = [0, 1, 2, 3, 4].map((i) => `t3-k${i}`);
  for (let n = 0; n < 20; n++) await p.send('a.b', keys[n % 5], { n });
  await until(() => w.calls.length === 20, 'all 20 messages');
  for (const k of keys) {
    const ns = w.calls.filter((c) => c.key === k).map((c) => c.data.n);
    assert.deepEqual(ns, [...ns].sort((a, b) => a - b), `${k} out of order`);
    assert.equal(ns.length, 4);
  }
  await p.stop();
  await w.stop();
});

test('a failing handler is retried then dead-lettered after 3 attempts, and the lane moves on', async () => {
  let attempts = 0;
  const good = [];
  const w = await worker('w4', {
    handlers: {
      'bad.msg': async () => { attempts++; throw new Error('always fails'); },
      'good.msg': async (c, emit, data) => { good.push(data.n); },
    },
  });
  const p = await probe('p4');
  await p.send('bad.msg', 't4-a', { n: 1 });
  await p.send('good.msg', 't4-a', { n: 2 }); // same key = same lane = right behind the bad one
  await until(() => good.length === 1, 'the message behind the bad one');
  assert.equal(attempts, 3);
  const dead = (await listDead(redis)).filter((e) => e.service === 'w4');
  assert.equal(dead.length, 1);
  assert.equal(dead[0].type, 'bad.msg');
  assert.equal(dead[0].lane, laneOf('t4-a'));
  assert.match(dead[0].reason, /always fails/);
  await dropDead('w4');
  await p.stop();
  await w.stop();
});

test('unreadable data is dead-lettered at once and the worker keeps running', async () => {
  const w = await worker('w5');
  const key = 't5-a';
  await redis.xAdd(laneKey(laneOf(key)), '*', { id: randomUUID(), type: 'a.b', key, data: '{not json' });
  await until(async () => (await listDead(redis)).some((e) => e.service === 'w5'), 'poison in the dead-letter stream');
  assert.equal(w.calls.length, 0);
  const p = await probe('p5');
  await p.send('a.b', key, { n: 1 });
  await until(() => w.calls.length === 1, 'a normal message afterwards');
  await dropDead('w5');
  await p.stop();
  await w.stop();
});

test('a type without a handler is acknowledged and skipped', async () => {
  const w = await worker('w6');
  const p = await probe('p6');
  await p.send('zzz.unknown', 't6-a', {});
  await p.send('a.b', 't6-a', { n: 1 });
  await until(() => w.calls.length === 1, 'the handled message');
  await until(async () => (await redis.xPending(laneKey(laneOf('t6-a')), 'w6')).pending === 0, 'nothing left pending');
  await p.stop();
  await w.stop();
});

test('two copies split the lanes by preference', async () => {
  const db = await openDb('w7', '');
  const a = await worker('w7', { copy: 'A', prefer: [0, 1], db });
  const b = await worker('w7', { copy: 'B', prefer: [2, 3], db });
  await until(() => a.service.owned().length + b.service.owned().length === 4, 'all lanes owned');
  assert.deepEqual(a.service.owned(), [0, 1]);
  assert.deepEqual(b.service.owned(), [2, 3]);
  await a.stop();
  await b.stop();
  await db.close();
});

test('when a copy crashes the other takes all lanes within 2 seconds and relays the unpublished outbox rows in order', async () => {
  const db = await openDb('w8', '');
  const a = await worker('w8', { copy: 'A', prefer: [0, 1], db });
  const b = await worker('w8', { copy: 'B', prefer: [2, 3], db });
  await until(() => a.service.owned().length + b.service.owned().length === 4, 'all lanes owned');
  await a.service.crash(); // dies without releasing its leases
  const key = keyOnLane('t8', 0);
  for (let n = 1; n <= 5; n++) await db.tx(async (c, emit) => emit('a.b', key, { n })); // lane 0 has no owner now: the rows wait in the outbox
  const t0 = Date.now();
  await until(() => b.service.owned().length === 4, 'B to take over every lane', 2000);
  await until(() => b.calls.length === 5, 'the 5 rows to be relayed and handled');
  assert.ok(Date.now() - t0 < 2500);
  assert.deepEqual(b.calls.map((c) => c.data.n), [1, 2, 3, 4, 5]);
  await b.stop();
  await db.close();
});

test('a slow handler keeps its lane (lease renewed): nobody steals it', async () => {
  const db = await openDb('w9', '');
  const handlers = { 'slow.msg': async () => sleep(1200) };
  const a = await worker('w9', { copy: 'A', prefer: [0, 1], db, handlers });
  const b = await worker('w9', { copy: 'B', prefer: [2, 3], db, handlers });
  await until(() => a.service.owned().length + b.service.owned().length === 4, 'all lanes owned');
  const key = keyOnLane('t9', 0);
  await db.tx(async (c, emit) => emit('slow.msg', key, {}));
  for (let i = 0; i < 14; i++) { // 1.4s: longer than the handler and more than twice the lease
    assert.ok(!b.service.owned().includes(0), 'B stole lane 0 from a live, busy owner');
    await sleep(100);
  }
  assert.ok(a.service.owned().includes(0));
  await a.stop();
  await b.stop();
  await db.close();
});

test('replayDead re-publishes dead entries with the same event id, empties the dead stream, and returns 0 when it is empty', async () => {
  assert.equal(await replayDead(redis), 0); // nothing dead: no error, nothing happens
  const w = await worker('w10');
  const key = 't10-a';
  const eventId = randomUUID();
  await redis.xAdd(DEAD_KEY, '*', { id: eventId, type: 'a.b', key, data: JSON.stringify({ bookingId: key }), service: 'w10', lane: String(laneOf(key)), reason: 'test' });
  assert.equal(await replayDead(redis), 1);
  await until(() => w.calls.length === 1, 'replayed message handled');
  assert.equal(w.calls[0].id, eventId);
  assert.deepEqual((await listDead(redis)).filter((e) => e.service === 'w10'), []);
  assert.equal(await redis.get(faultKey('cleared', key)), '1');
  await w.stop();
});

test('stopping a service twice is harmless', async () => {
  const w = await worker('w11');
  await w.service.stop();
  await w.service.stop();
  await w.stop();
});

test('a copy that loses its lease and gets it back still runs ONE loop per lane, so messages stay one at a time and in order', async () => {
  let active = 0;
  let maxActive = 0;
  const done = [];
  const handlers = {
    'a.b': async (c, emit, data, msg) => {
      if (!msg.key.startsWith('t12-')) return;
      active++;
      maxActive = Math.max(maxActive, active);
      await sleep(data.slow ? 500 : 100);
      done.push(data.n);
      active--;
    },
  };
  const w = await worker('w12', { handlers });
  const key = keyOnLane('t12', 0);
  await until(() => w.service.owned().includes(0), 'lane 0 owned');
  await w.db.tx(async (c, emit) => emit('a.b', key, { n: 0, slow: true }));
  await until(() => active === 1, 'the slow message to be in progress');
  await redis.del(leaseKey('w12', 0)); // as if the lease expired during a pause: the copy loses the lane while busy, then takes it back
  await sleep(700);
  assert.ok(w.service.owned().includes(0), 'the copy should have taken its lane back');
  await w.db.tx(async (c, emit) => { for (let n = 1; n <= 6; n++) await emit('a.b', key, { n }); });
  await until(() => done.length === 7, 'all messages handled', 8000);
  assert.equal(maxActive, 1, 'two loops read the same lane at the same time');
  assert.deepEqual(done, [0, 1, 2, 3, 4, 5, 6]);
  await w.stop();
});
