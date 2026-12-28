import './env.js';
import test, { after, before, beforeEach } from 'node:test';
import assert from 'node:assert/strict';
import { key } from '../config.js';
import { connect, clearNamespace } from '../redis.js';
import { loadCanvas, emptyCanvas, applyTo, hashOf } from '../canvas.js';
import { startIngest } from '../ingest.js';
import { startProjector } from '../projector.js';
import { runLoad } from '../loadgen.js';
import { readLog, runAudit } from '../audit.js';

let redis;
before(async () => { redis = await connect(); });
after(async () => { await clearNamespace(redis); await redis.quit(); });
beforeEach(() => clearNamespace(redis));

const ev = (bot, seq, x, y, color) => ({ type: 'PixelPlaced', v: 1, eventId: `${bot}:${seq}`, ts: Date.now(), x, y, color });
const post = (port, body, path = '/events') => fetch(`http://127.0.0.1:${port}${path}`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: typeof body === 'string' ? body : JSON.stringify(body) });
const until = async (fn, ms = 5000) => {
  const end = Date.now() + ms;
  for (;;) { const v = await fn(); if (v) return v; if (Date.now() > end) throw new Error('timed out waiting'); await new Promise((r) => setTimeout(r, 20)); }
};
const append = (e) => redis.xAdd(key.stream, '*', { e: JSON.stringify(e) });
const lastId = async () => (await redis.xRevRange(key.stream, '+', '-', { COUNT: 1 }))[0]?.id;
const appliedIs = (id) => async () => (await redis.get(key.applied)) === id;

test('ingest answers 202 and appends a valid batch to the log in order', async () => {
  const ingest = await startIngest();
  try {
    const res = await post(ingest.port, [ev('b0', 1, 1, 1, 3), ev('b0', 2, 2, 2, 4)]);
    assert.equal(res.status, 202);
    assert.deepEqual(await res.json(), { accepted: 2 });
    const log = await readLog(redis);
    assert.deepEqual(log.map((l) => l.event.eventId), ['b0:1', 'b0:2']);
  } finally { await ingest.close(); }
});

test('ingest rejects a batch with one invalid event and appends nothing', async () => {
  const ingest = await startIngest();
  try {
    for (const bad of [{ ...ev('b0', 2, 1, 1, 3), color: 16 }, { ...ev('b0', 2, 512, 1, 3) }, { ...ev('b0', 2, 1, 1, 3), x: 1.5 }, { ...ev('b0', 2, 1, 1, 3), type: 'Nope' }, { ...ev('b0', 2, 1, 1, 3), eventId: undefined }]) {
      const res = await post(ingest.port, [ev('b0', 1, 1, 1, 3), bad]);
      assert.equal(res.status, 400);
      assert.match((await res.json()).error, /event 1/);
    }
    assert.equal((await readLog(redis)).length, 0);
    assert.equal((await post(ingest.port, '{nope')).status, 400);
    assert.equal((await post(ingest.port, [])).status, 400);
  } finally { await ingest.close(); }
});

test('ingest only serves POST /events', async () => {
  const ingest = await startIngest();
  try {
    assert.equal((await post(ingest.port, [ev('b0', 1, 1, 1, 3)], '/other')).status, 404);
    assert.equal((await fetch(`http://127.0.0.1:${ingest.port}/events`)).status, 404);
  } finally { await ingest.close(); }
});

test('projector applies the log to the canvas and records the last applied id', async () => {
  await append(ev('b0', 1, 5, 6, 9));
  await append(ev('b0', 2, 5, 6, 2)); // overwrites the same pixel
  await append(ev('b1', 1, 0, 0, 15));
  const projector = await startProjector();
  try {
    const id = await lastId();
    await until(appliedIs(id));
    const canvas = await loadCanvas(redis);
    const expected = emptyCanvas();
    for (const { event } of await readLog(redis)) applyTo(expected, event);
    assert.equal(hashOf(canvas), hashOf(expected));
    assert.equal(canvas[6 * 512 + 5], 2);
  } finally { await projector.stop(); }
});

test('projector picks up events that arrive after it started', async () => {
  const projector = await startProjector();
  try {
    await append(ev('b0', 1, 7, 7, 5));
    await until(appliedIs(await lastId()));
    assert.equal((await loadCanvas(redis))[7 * 512 + 7], 5);
  } finally { await projector.stop(); }
});

test('after a restart the projector continues where it stopped and never re-applies old events', async () => {
  await append(ev('b0', 1, 1, 1, 3));
  await append(ev('b0', 2, 1, 1, 8)); // the pixel ends up 8, a re-apply of event 1 would make it 3
  let projector = await startProjector();
  await until(appliedIs(await lastId()));
  await projector.stop();
  await append(ev('b0', 3, 2, 2, 4));
  projector = await startProjector();
  try {
    await until(appliedIs(await lastId()));
    const canvas = await loadCanvas(redis);
    assert.equal(canvas[1 * 512 + 1], 8);
    assert.equal(canvas[2 * 512 + 2], 4);
  } finally { await projector.stop(); }
});

test('projector publishes its applied count and latency numbers', async () => {
  const projector = await startProjector();
  try {
    for (let i = 1; i <= 20; i++) await append(ev('b0', i, i, 0, 1));
    const stats = await until(async () => { const s = await redis.hGetAll(key.stats); return Number(s.applied) === 20 ? s : null; });
    assert.ok(Number(stats.p99Ms) >= 0);
    assert.equal(stats.appliedId, await lastId());
  } finally { await projector.stop(); }
});

test('a load run through ingest and projector audits clean', async () => {
  const ingest = await startIngest();
  const projector = await startProjector();
  try {
    const run = await runLoad({ port: ingest.port, rate: 300, seconds: 2, bots: 20, senders: 2 });
    assert.equal(run.errors, 0);
    assert.ok(run.sent >= 500, `sent ${run.sent}`);
    const report = await runAudit({ redis, manifest: run.manifest });
    assert.deepEqual([report.lost, report.duplicated, report.outOfOrder, report.unexpected], [0, 0, 0, 0]);
    assert.equal(report.total, run.sent);
    assert.equal(report.canvasMatches, true);
    assert.equal(report.ok, true);
  } finally { await projector.stop(); await ingest.close(); }
});

test('the audit fails when the live canvas was tampered with', async () => {
  const ingest = await startIngest();
  const projector = await startProjector();
  try {
    const run = await runLoad({ port: ingest.port, rate: 100, seconds: 1, bots: 5, senders: 1 });
    assert.equal((await runAudit({ redis, manifest: run.manifest })).ok, true);
    await redis.setRange(key.canvas, 100, String.fromCharCode(15)); // a pixel changes without an event
    const report = await runAudit({ redis, manifest: run.manifest });
    assert.equal(report.canvasMatches, false);
    assert.equal(report.ok, false);
  } finally { await projector.stop(); await ingest.close(); }
});

test('the audit reports an event that disappeared from the log as lost', async () => {
  const ingest = await startIngest();
  const projector = await startProjector();
  try {
    const run = await runLoad({ port: ingest.port, rate: 100, seconds: 1, bots: 5, senders: 1 });
    const [first] = await readLog(redis);
    await redis.xDel(key.stream, first.id);
    const report = await runAudit({ redis, manifest: run.manifest });
    assert.equal(report.lost, 1);
    assert.deepEqual(report.lostSample, [first.event.eventId]);
    assert.equal(report.ok, false);
  } finally { await projector.stop(); await ingest.close(); }
});

test('ingest answers the browser preflight and allows the page (another port) to post', async () => {
  const ingest = await startIngest();
  try {
    const pre = await fetch(`http://127.0.0.1:${ingest.port}/events`, { method: 'OPTIONS', headers: { origin: 'http://127.0.0.1:4001', 'access-control-request-method': 'POST', 'access-control-request-headers': 'content-type' } });
    assert.equal(pre.status, 204);
    assert.equal(pre.headers.get('access-control-allow-origin'), '*');
    assert.match(pre.headers.get('access-control-allow-headers'), /content-type/i);
    const ok = await post(ingest.port, [ev('c', 1, 1, 1, 1)]);
    assert.equal(ok.headers.get('access-control-allow-origin'), '*');
    const bad = await post(ingest.port, 'nope');
    assert.equal(bad.status, 400);
    assert.equal(bad.headers.get('access-control-allow-origin'), '*'); // the page must be able to read the error too
  } finally { await ingest.close(); }
});
