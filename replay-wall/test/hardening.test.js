// Tests for the findings of the edge-case review of steps 1 and 2.
import './env.js';
import http from 'node:http';
import test, { after, before, beforeEach } from 'node:test';
import assert from 'node:assert/strict';
import { key } from '../config.js';
import { connect, clearNamespace } from '../redis.js';
import { applyTo, emptyCanvas, hashOf, loadCanvas } from '../canvas.js';
import { startIngest } from '../ingest.js';
import { startProjector } from '../projector.js';
import * as loadgen from '../loadgen.js';
import { auditEvents, readLog, runAudit } from '../audit.js';
import { canvasAt } from '../replay.js';
import { startProxy } from './proxy.js';

let redis;
before(async () => { redis = await connect(); });
after(async () => { await clearNamespace(redis); await redis.quit(); });
beforeEach(() => clearNamespace(redis));

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const ev = (bot, seq, x, y, color) => ({ type: 'PixelPlaced', v: 1, eventId: `${bot}:${seq}`, ts: Date.now(), x, y, color });
const append = (e) => redis.xAdd(key.stream, '*', { e: JSON.stringify(e) });
const lastId = async () => (await redis.xRevRange(key.stream, '+', '-', { COUNT: 1 }))[0]?.id;
const until = async (fn, ms = 5000) => {
  const end = Date.now() + ms;
  for (;;) { const v = await fn(); if (v) return v; if (Date.now() > end) throw new Error('timed out waiting'); await sleep(20); }
};
const appliedIs = (id) => async () => (await redis.get(key.applied)) === id;

// finding 1
test('the projector survives a dropped Redis connection and carries on', async () => {
  const proxy = await startProxy();
  const projector = await startProjector({ url: proxy.url });
  try {
    await append(ev('p', 1, 1, 1, 1));
    await until(appliedIs(await lastId()));
    proxy.sever();
    await sleep(300);
    await append(ev('p', 2, 2, 2, 2));
    await until(appliedIs(await lastId()), 10000);
    const canvas = await loadCanvas(redis);
    assert.equal(canvas[2 * 512 + 2], 2);
  } finally { await projector.stop(); await proxy.close(); }
});

// finding 2
test('entries the projector cannot use are skipped and counted, and the position moves past them', async () => {
  await append(ev('p', 1, 1, 1, 5));
  await redis.xAdd(key.stream, '*', { e: 'not json' });
  await redis.xAdd(key.stream, '*', { other: 'no e field' });
  await append({ ...ev('p', 9, 0, 0, 1), x: 600 }); // outside the canvas
  await append(ev('p', 2, 2, 2, 6));
  const projector = await startProjector();
  try {
    const last = await lastId();
    await until(appliedIs(last));
    const canvas = await loadCanvas(redis);
    assert.equal(canvas[1 * 512 + 1], 5);
    assert.equal(canvas[2 * 512 + 2], 6);
    assert.equal(canvas.filter((b) => b !== 0).length, 2, 'nothing else was painted (x=600 must not wrap into the next row)');
    const stats = await redis.hGetAll(key.stats);
    assert.equal(stats.skipped, '3');
    assert.equal(stats.applied, '2');
    assert.equal(hashOf((await canvasAt(redis, { upToId: last })).canvas), hashOf(canvas)); // replay skips the same entries
    const report = await runAudit({ redis, manifest: { bots: { p: 2 } } });
    assert.equal(report.unreadable, 3);
    assert.equal(report.ok, false);
  } finally { await projector.stop(); }
});

// finding 3
test('ingest stores a batch completely or not at all, also when the connection to Redis is cut in the middle', async () => {
  const proxy = await startProxy();
  const ingest = await startIngest({ url: proxy.url });
  try {
    const batch = Array.from({ length: 3000 }, (_, i) => ev('c', i + 1, i % 512, 0, 1));
    proxy.cutAfterBytes(100_000);
    const res = await fetch(`http://127.0.0.1:${ingest.port}/events`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(batch) });
    assert.equal(res.status, 503);
    assert.equal(await redis.xLen(key.stream), 0, 'a failed batch left part of its events in the log');
  } finally { await ingest.close(); await proxy.close(); }
});

for (const stored of [true, false]) {
  test(`after a failed request (${stored ? 'the events were stored but the reply was an error' : 'nothing was stored'}) the load generator never reuses an event id`, async () => {
    let requests = 0;
    const stub = http.createServer(async (req, res) => {
      const chunks = []; for await (const c of req) chunks.push(c);
      const batch = JSON.parse(Buffer.concat(chunks).toString());
      requests++;
      if (requests > 1 || stored) for (const e of batch) await append(e);
      res.writeHead(requests === 1 ? 503 : 202).end('{}');
    });
    await new Promise((r) => stub.listen(0, '127.0.0.1', r));
    try {
      const run = await loadgen.runLoad({ port: stub.address().port, rate: 400, seconds: 1, bots: 4, senders: 1 });
      assert.ok(run.errors > 0);
      const report = auditEvents(await readLog(redis), run.manifest);
      assert.deepEqual([report.lost, report.duplicated, report.outOfOrder, report.unexpected], [0, 0, 0, 0]);
      assert.equal(report.ok, true);
    } finally { await new Promise((r) => stub.close(r)); }
  });
}

test('auditEvents does not count events listed as "maybe sent" as lost, but still counts the others', () => {
  const manifest = { bots: { b0: 3 }, maybe: ['b0:2'] };
  const entry = (n) => ({ id: `${n}-0`, event: { eventId: `b0:${n}` } });
  assert.equal(auditEvents([entry(1), entry(3)], manifest).ok, true);
  assert.equal(auditEvents([entry(1), entry(2), entry(3)], manifest).ok, true);
  const r = auditEvents([entry(1), entry(2)], manifest); // b0:3 is not "maybe": it is lost
  assert.equal(r.lost, 1);
});

// finding 4
test('two projectors on one log do not corrupt the canvas or double-count', async () => {
  const total = 6000;
  for (let i = 0; i < total; i++) await append(ev('q', i + 1, i % 10, 0, i % 16)); // many writes to the same few pixels: any misordering shows
  const a = await startProjector();
  const b = await startProjector();
  try {
    await until(appliedIs(await lastId()), 15000);
    await sleep(200);
    const expected = emptyCanvas();
    for (const { event } of await readLog(redis)) applyTo(expected, event);
    assert.equal(hashOf(await loadCanvas(redis)), hashOf(expected));
    assert.equal(await redis.get(key.applied), await lastId());
    assert.equal((await redis.hGet(key.stats, 'applied')), String(total));
  } finally { await a.stop(); await b.stop(); }
});

// finding 6
test('the audit compares the canvas at one point even while new events keep arriving', async () => {
  const ingest = await startIngest();
  const projector = await startProjector();
  let writing = true;
  try {
    const run = await loadgen.runLoad({ port: ingest.port, rate: 200, seconds: 1, bots: 4, senders: 1 });
    const writer = (async () => { let n = 0; while (writing) { await append(ev('extra', ++n, n % 512, 5, 3)); await sleep(2); } })();
    await sleep(50);
    const report = await runAudit({ redis, manifest: run.manifest });
    writing = false; await writer;
    assert.equal(report.caughtUp, true);
    assert.equal(report.canvasMatches, true);
  } finally { writing = false; await projector.stop(); await ingest.close(); }
});

test('the audit notices an event whose x, y or color is not what its painter sent', () => {
  const pixelFor = (bot, seq) => ({ x: seq, y: 0, color: 1 });
  const good = { id: '1-0', event: { eventId: 'b0:1', x: 1, y: 0, color: 1 } };
  const swapped = { id: '2-0', event: { eventId: 'b0:2', x: 0, y: 2, color: 1 } };
  const r = auditEvents([good, swapped], { bots: { b0: 2 } }, { pixelFor });
  assert.equal(r.corrupted, 1);
  assert.equal(r.ok, false);
  assert.equal(auditEvents([good], { bots: { b0: 1 } }, { pixelFor }).corrupted, 0);
});

test('every event the load generator sends is the pixel its pixelFor says, so the audit can check content', async () => {
  const ingest = await startIngest();
  const projector = await startProjector();
  try {
    const run = await loadgen.runLoad({ port: ingest.port, rate: 200, seconds: 1, bots: 4, senders: 2 });
    const report = await runAudit({ redis, manifest: run.manifest, pixelFor: loadgen.pixelFor });
    assert.equal(report.corrupted, 0);
    assert.equal(report.ok, true);
  } finally { await projector.stop(); await ingest.close(); }
});
