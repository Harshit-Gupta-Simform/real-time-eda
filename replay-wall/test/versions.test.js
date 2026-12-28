// Event versions as the running pipeline sees them: ingest, projector, replay and audit with v1 and v2 events together.
import './env.js';
import test, { after, before, beforeEach } from 'node:test';
import assert from 'node:assert/strict';
import { key } from '../config.js';
import { connect, clearNamespace } from '../redis.js';
import { applyTo, emptyCanvas, hashOf, loadCanvas } from '../canvas.js';
import { startIngest } from '../ingest.js';
import { startProjector } from '../projector.js';
import { runLoad } from '../loadgen.js';
import { readLog, runAudit } from '../audit.js';
import { canvasAt, verifyRebuild } from '../replay.js';
import { takeSnapshot } from '../snapshot.js';

let redis;
before(async () => { redis = await connect(); });
after(async () => { await clearNamespace(redis); await redis.quit(); });
beforeEach(() => clearNamespace(redis));

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const v1 = (n, x, y, color) => ({ type: 'PixelPlaced', v: 1, eventId: `s:${n}`, ts: 1, x, y, color });
const v2 = (n, x, y, color, layer) => ({ type: 'PixelPlaced', v: 2, eventId: `s:${n}`, ts: 1, x, y, color, ...(layer === undefined ? {} : { layer }) });
const post = (port, body) => fetch(`http://127.0.0.1:${port}/events`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) });
const append = (e) => redis.xAdd(key.stream, '*', { e: JSON.stringify(e) });
const lastId = async () => (await redis.xRevRange(key.stream, '+', '-', { COUNT: 1 }))[0]?.id;
const until = async (fn, ms = 5000) => {
  const end = Date.now() + ms;
  for (;;) { const v = await fn(); if (v) return v; if (Date.now() > end) throw new Error('timed out waiting'); await sleep(20); }
};
const appliedIs = (id) => async () => (await redis.get(key.applied)) === id;

test('ingest accepts v1 and v2 events side by side and stores each as it was sent', async () => {
  const ingest = await startIngest();
  try {
    assert.equal((await post(ingest.port, [v1(1, 1, 1, 3), v2(2, 2, 2, 4, 3), v2(3, 3, 3, 5)])).status, 202);
    const log = await readLog(redis);
    assert.deepEqual(log.map((l) => l.event.originalV), [1, 2, 2]);
    const raw = (await redis.xRange(key.stream, '-', '+')).map((m) => JSON.parse(m.message.e));
    assert.equal(raw[0].v, 1);
    assert.equal('layer' in raw[0], false, 'the stored v1 event was not rewritten');
    assert.equal(raw[1].layer, 3);
  } finally { await ingest.close(); }
});

test('ingest rejects events that break their schema, naming the problem, and stores nothing', async () => {
  const ingest = await startIngest();
  try {
    const bad = [
      [{ ...v1(1, 1, 1, 3), v: 3 }, /version/],
      [{ ...v1(1, 1, 1, 3), type: 'Nope' }, /type/],
      [{ ...v1(1, 1, 1, 3), extra: 1 }, /extra/],
      [{ ...v1(1, 1, 1, 3), layer: 0 }, /layer/], // v1 has no layer
      [v2(1, 1, 1, 3, 4), /layer/],
      [v2(1, 1, 1, 3, -1), /layer/],
      [v2(1, 1, 1, 3, 1.5), /layer/],
      [{ ...v2(1, 1, 1, 3), color: 16 }, /color/],
      [{ ...v2(1, 1, 1, 3), x: 512 }, /x/],
      [{ ...v2(1, 1, 1, 3), eventId: 'nocolon' }, /eventId/],
      [{ ...v2(1, 1, 1, 3), ts: 'now' }, /ts/],
    ];
    for (const [event, why] of bad) {
      const res = await post(ingest.port, [v1(9, 0, 0, 1), event]);
      assert.equal(res.status, 400, JSON.stringify(event));
      assert.match((await res.json()).error, why, JSON.stringify(event));
    }
    assert.equal(await redis.xLen(key.stream), 0);
  } finally { await ingest.close(); }
});

test('the projector paints v1 and v2 events the same way, and a v2 event without a layer reads as layer 0', async () => {
  await append(v1(1, 1, 1, 3));
  await append(v2(2, 2, 2, 4, 2));
  await append(v2(3, 3, 3, 5));
  const projector = await startProjector();
  try {
    await until(appliedIs(await lastId()));
    const canvas = await loadCanvas(redis);
    assert.deepEqual([canvas[512 + 1], canvas[2 * 512 + 2], canvas[3 * 512 + 3]], [3, 4, 5]);
    assert.deepEqual((await readLog(redis)).map((l) => l.event.layer), [0, 2, 0]);
  } finally { await projector.stop(); }
});

test('entries with a version or type the schemas do not know are skipped and counted, not applied', async () => {
  await append(v1(1, 1, 1, 3));
  await append({ ...v1(2, 2, 2, 4), v: 9 });
  await append({ ...v1(3, 3, 3, 5), type: 'Other' });
  await append({ ...v1(4, 4, 4, 6), extra: true });
  const projector = await startProjector();
  try {
    await until(appliedIs(await lastId()));
    assert.equal((await loadCanvas(redis)).filter((b) => b !== 0).length, 1);
    assert.equal(await redis.hGet(key.stats, 'skipped'), '3');
  } finally { await projector.stop(); }
});

test('replay across a version change: history before the change replays, and snapshots agree with a rebuild from zero', async () => {
  const events = [v1(1, 1, 1, 1), v1(2, 2, 2, 2), v2(3, 1, 1, 7, 1), v2(4, 4, 4, 9, 3)];
  const ids = [];
  for (const e of events) ids.push(await append(e));
  const projector = await startProjector();
  try {
    await until(appliedIs(ids.at(-1)));
    const expected = (n) => { const c = emptyCanvas(); for (const e of events.slice(0, n)) applyTo(c, e); return hashOf(c); };
    for (let n = 1; n <= 4; n++) assert.equal(hashOf((await canvasAt(redis, { upToId: ids[n - 1] })).canvas), expected(n), `after ${n} events`);
    await takeSnapshot(redis);
    await append(v2(5, 5, 5, 5, 0));
    await until(appliedIs(await lastId()));
    assert.equal((await verifyRebuild(redis)).ok, true);
  } finally { await projector.stop(); }
});

test('switching producers from v1 to v2 while the load runs: nothing lost, no content differs, both versions are in the log', async () => {
  const ingest = await startIngest();
  const projector = await startProjector();
  try {
    const run = await runLoad({ port: ingest.port, rate: 400, seconds: 3, bots: 8, senders: 2, switchAfterSeconds: 1.5 });
    const report = await runAudit({ redis, manifest: run.manifest, pixelFor: (await import('../loadgen.js')).pixelFor });
    assert.equal(run.errors, 0);
    assert.ok(report.versions[1] > 0 && report.versions[2] > 0, JSON.stringify(report.versions));
    assert.equal(report.versions[1] + report.versions[2], run.sent);
    assert.equal(report.corrupted, 0);
    assert.equal(report.ok, true);
  } finally { await projector.stop(); await ingest.close(); }
});
