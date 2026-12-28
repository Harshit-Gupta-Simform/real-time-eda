import './env.js';
import test, { after, before, beforeEach } from 'node:test';
import assert from 'node:assert/strict';
import { key } from '../config.js';
import { connect, clearNamespace } from '../redis.js';
import { applyTo, emptyCanvas, hashOf, loadCanvas } from '../canvas.js';
import { startProjector } from '../projector.js';
import { listSnapshots, takeSnapshot } from '../snapshot.js';
import { canvasAt, verifyRebuild } from '../replay.js';

let redis;
before(async () => { redis = await connect(); });
after(async () => { await clearNamespace(redis); await redis.quit(); });
beforeEach(() => clearNamespace(redis));

const ev = (n, x, y, color) => ({ type: 'PixelPlaced', v: 1, eventId: `r:${n}`, ts: 0, x, y, color });
const add = (id, e) => redis.xAdd(key.stream, id, { e: JSON.stringify(e) });
const until = async (fn, ms = 5000) => {
  const end = Date.now() + ms;
  for (;;) { const v = await fn(); if (v) return v; if (Date.now() > end) throw new Error('timed out waiting'); await new Promise((r) => setTimeout(r, 20)); }
};
const expected = (events) => { const c = emptyCanvas(); for (const e of events) applyTo(c, e); return c; };

// a log with known ids: pixel (1,1) is painted 1, then 2, then 3, and other pixels in between
const E = [ev(1, 1, 1, 1), ev(2, 2, 2, 5), ev(3, 1, 1, 2), ev(4, 3, 3, 6), ev(5, 1, 1, 3)];
const IDS = ['1000-0', '2000-0', '2000-1', '3000-0', '4000-0'];
const fillLog = async () => { for (let i = 0; i < E.length; i++) await add(IDS[i], E[i]); };

test('canvasAt an id shows the canvas as it was after that entry', async () => {
  await fillLog();
  for (let n = 1; n <= E.length; n++) {
    const r = await canvasAt(redis, { upToId: IDS[n - 1] });
    assert.equal(hashOf(r.canvas), hashOf(expected(E.slice(0, n))), `after entry ${n}`);
    assert.equal(r.id, IDS[n - 1]);
  }
  const first = await canvasAt(redis, { upToId: IDS[0] });
  assert.equal(first.canvas[1 * 512 + 1], 1); // the pixel had its first color then, not the last
});

test('canvasAt a time includes every entry stored at or before that millisecond', async () => {
  await fillLog();
  assert.equal(hashOf((await canvasAt(redis, { atMs: 2000 })).canvas), hashOf(expected(E.slice(0, 3)))); // both entries of ms 2000
  assert.equal(hashOf((await canvasAt(redis, { atMs: 2999 })).canvas), hashOf(expected(E.slice(0, 3))));
  assert.equal(hashOf((await canvasAt(redis, { atMs: 3000 })).canvas), hashOf(expected(E.slice(0, 4))));
});

test('before the first entry the canvas is empty, after the last it is the whole log', async () => {
  await fillLog();
  assert.equal(hashOf((await canvasAt(redis, { atMs: 999 })).canvas), hashOf(emptyCanvas()));
  assert.equal(hashOf((await canvasAt(redis, { atMs: 99999 })).canvas), hashOf(expected(E)));
});

test('a snapshot gives the same canvas as a replay from zero, and replays fewer entries', async () => {
  await fillLog();
  const projector = await startProjector();
  try {
    await until(async () => (await redis.get(key.applied)) === IDS.at(-1));
    // take the snapshot when only the first 3 entries were applied: build it by hand through the log
    await redis.set(key.applied, IDS[2]);
    await redis.set(key.canvas, Buffer.from(expected(E.slice(0, 3))));
    const snap = await takeSnapshot(redis);
    assert.equal(snap.id, IDS[2]);
    const withSnap = await canvasAt(redis, { upToId: IDS.at(-1) });
    const fromZero = await canvasAt(redis, { upToId: IDS.at(-1), useSnapshots: false });
    assert.equal(hashOf(withSnap.canvas), hashOf(fromZero.canvas));
    assert.equal(hashOf(withSnap.canvas), hashOf(expected(E)));
    assert.equal(withSnap.fromSnapshot, IDS[2]);
    assert.equal(withSnap.entriesApplied, 2);
    assert.equal(fromZero.fromSnapshot, null);
    assert.equal(fromZero.entriesApplied, 5);
  } finally { await projector.stop(); }
});

test('replay picks the newest snapshot that is not after the requested point', async () => {
  await fillLog();
  for (const n of [1, 3, 5]) { // snapshots after entries 1, 3 and 5
    await redis.set(key.applied, IDS[n - 1]);
    await redis.set(key.canvas, Buffer.from(expected(E.slice(0, n))));
    await takeSnapshot(redis);
  }
  assert.deepEqual((await listSnapshots(redis)).map((s) => s.id), [IDS[0], IDS[2], IDS[4]]);
  assert.equal((await canvasAt(redis, { upToId: IDS[3] })).fromSnapshot, IDS[2]); // entry 4 -> snapshot 3
  assert.equal((await canvasAt(redis, { atMs: 2500 })).fromSnapshot, IDS[2]);
  assert.equal((await canvasAt(redis, { upToId: IDS[0] })).fromSnapshot, IDS[0]);
  assert.equal((await canvasAt(redis, { atMs: 500 })).fromSnapshot, null);
});

test('takeSnapshot does nothing while nothing has been applied', async () => {
  assert.equal(await takeSnapshot(redis), null);
  assert.deepEqual(await listSnapshots(redis), []);
});

test('verifyRebuild: both rebuilds match the live canvas', async () => {
  await fillLog();
  const projector = await startProjector();
  try {
    await until(async () => (await redis.get(key.applied)) === IDS.at(-1));
    await takeSnapshot(redis);
    await add('5000-0', ev(6, 9, 9, 7));
    await until(async () => (await redis.get(key.applied)) === '5000-0');
    const v = await verifyRebuild(redis);
    assert.equal(v.snapshotId, IDS.at(-1));
    assert.deepEqual([v.fromZeroMatches, v.fromSnapshotMatches, v.ok], [true, true, true]);
  } finally { await projector.stop(); }
});

test('verifyRebuild fails when the live canvas, or a stored snapshot, was changed without an event', async () => {
  await fillLog();
  const projector = await startProjector();
  try {
    await until(async () => (await redis.get(key.applied)) === IDS.at(-1));
    const snap = await takeSnapshot(redis);
    await redis.setRange(`${key.snapshotPrefix}${snap.id}`, 100, String.fromCharCode(15)); // a corrupt snapshot
    const bad = await verifyRebuild(redis);
    assert.equal(bad.fromZeroMatches, true);
    assert.equal(bad.fromSnapshotMatches, false);
    assert.equal(bad.ok, false);
    await redis.del([`${key.snapshotPrefix}${snap.id}`, key.snapshotIndex]);
    await takeSnapshot(redis);
    await redis.setRange(key.canvas, 200, String.fromCharCode(15)); // the live canvas drifts
    const drift = await verifyRebuild(redis);
    assert.equal(drift.fromZeroMatches, false);
    assert.equal(drift.ok, false);
  } finally { await projector.stop(); }
});

test('verifyRebuild without any snapshot checks only the rebuild from zero and says so', async () => {
  await fillLog();
  const projector = await startProjector();
  try {
    await until(async () => (await redis.get(key.applied)) === IDS.at(-1));
    const v = await verifyRebuild(redis);
    assert.equal(v.snapshotId, null);
    assert.equal(v.fromSnapshotMatches, null);
    assert.equal(v.fromZeroMatches, true);
    assert.equal(v.ok, false); // the snapshot path was not proven
  } finally { await projector.stop(); }
});

test('verifyRebuild with skipZero only checks the snapshot path (the cheap check used while load is running)', async () => {
  await fillLog();
  const projector = await startProjector();
  try {
    await until(async () => (await redis.get(key.applied)) === IDS.at(-1));
    await takeSnapshot(redis);
    const v = await verifyRebuild(redis, { skipZero: true });
    assert.equal(v.fromZeroMatches, null);
    assert.equal(v.fromSnapshotMatches, true);
    assert.equal(v.ok, true);
  } finally { await projector.stop(); }
});
