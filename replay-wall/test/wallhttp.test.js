import './env.js';
import test, { after, before, beforeEach } from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { key, SIZE } from '../config.js';
import { connect, clearNamespace } from '../redis.js';
import { createHandler } from '../wall-http.js';
import { startProjector } from '../projector.js';
import { takeSnapshot } from '../snapshot.js';

let redis, server, base, projector;
before(async () => {
  redis = await connect();
  server = http.createServer(createHandler(redis));
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  base = `http://127.0.0.1:${server.address().port}`;
});
after(async () => { server.closeAllConnections(); server.close(); await clearNamespace(redis); await redis.quit(); });
beforeEach(async () => { await clearNamespace(redis); });

const ev = (seq, x, y, color) => ({ type: 'PixelPlaced', v: 1, eventId: `h:${seq}`, ts: Date.now(), x, y, color });
const append = (e) => redis.xAdd(key.stream, '*', { e: JSON.stringify(e) });
const withProjector = async (fn) => {
  projector = await startProjector();
  try { return await fn(); } finally { await projector.stop(); }
};
const until = async (fn) => { for (let i = 0; i < 200; i++) { if (await fn()) return; await new Promise((r) => setTimeout(r, 25)); } throw new Error('timed out'); };

test('GET /canvas returns the full canvas and the log id it is up to', async () => {
  await withProjector(async () => {
    const id = await append(ev(1, 3, 2, 9));
    await until(async () => (await redis.get(key.applied)) === id);
    const res = await fetch(`${base}/canvas`);
    assert.equal(res.status, 200);
    assert.equal(res.headers.get('x-applied-id'), id);
    const bytes = new Uint8Array(await res.arrayBuffer());
    assert.equal(bytes.length, SIZE * SIZE);
    assert.equal(bytes[2 * SIZE + 3], 9);
  });
});

test('GET /canvas on an empty system returns an empty canvas at 0-0', async () => {
  const res = await fetch(`${base}/canvas`);
  assert.equal(res.headers.get('x-applied-id'), '0-0');
  assert.equal((await res.arrayBuffer()).byteLength, SIZE * SIZE);
});

test('GET /replay?upTo=<id> returns the canvas as it was after that log entry', async () => {
  const a = await append(ev(1, 1, 1, 4));
  await append(ev(2, 1, 1, 6));
  const bytes = new Uint8Array(await (await fetch(`${base}/replay?upTo=${a}`)).arrayBuffer());
  assert.equal(bytes[1 * SIZE + 1], 4);
});

test('GET /replay?at=<ms> uses the newest snapshot at or before that time and still gives the right canvas', async () => {
  await withProjector(async () => {
    const a = await append(ev(1, 5, 5, 2));
    await until(async () => (await redis.get(key.applied)) === a);
    await takeSnapshot(redis);
    await new Promise((r) => setTimeout(r, 5));
    const b = await append(ev(2, 5, 5, 8));
    const res = await fetch(`${base}/replay?at=${a.split('-')[0]}`);
    assert.equal(res.headers.get('x-applied-id'), a);
    assert.equal(new Uint8Array(await res.arrayBuffer())[5 * SIZE + 5], 2);
    const later = await fetch(`${base}/replay?at=${b.split('-')[0]}`);
    assert.equal(new Uint8Array(await later.arrayBuffer())[5 * SIZE + 5], 8);
  });
});

test('GET /replay rejects anything that is not a plain number or log id', async () => {
  for (const q of ['', 'at=abc', 'at=-1', 'at=1e9', 'at=1.5', 'upTo=5', 'upTo=a-b', 'upTo=1-2-3', 'at=1&upTo=1-0', `at=${'9'.repeat(30)}`]) {
    const res = await fetch(`${base}/replay?${q}`);
    assert.equal(res.status, 400, `query "${q}" should be rejected`);
    await res.arrayBuffer();
  }
});

test('GET /range returns the times of the first and last log entry, or nulls for an empty log', async () => {
  assert.deepEqual(await (await fetch(`${base}/range`)).json(), { firstMs: null, lastMs: null });
  const a = await append(ev(1, 0, 0, 1));
  const b = await append(ev(2, 0, 0, 1));
  assert.deepEqual(await (await fetch(`${base}/range`)).json(), { firstMs: Number(a.split('-')[0]), lastMs: Number(b.split('-')[0]) });
});

test('unknown paths answer 404 and the page files are served', async () => {
  assert.equal((await fetch(`${base}/nope`)).status, 404);
  assert.equal((await fetch(`${base}/../package.json`)).status, 404);
  const js = await fetch(`${base}/wallstate.js`);
  assert.equal(js.status, 200);
  assert.match(js.headers.get('content-type'), /javascript/);
  await js.text();
  const page = await fetch(`${base}/`);
  assert.equal(page.status, 200);
  assert.match(page.headers.get('content-type'), /html/);
  await page.text();
});
