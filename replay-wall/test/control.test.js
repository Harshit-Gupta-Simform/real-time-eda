import './env.js';
import test, { after, before, beforeEach } from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { key } from '../config.js';
import { connect, clearNamespace } from '../redis.js';
import { createHandler } from '../wall-http.js';
import { readStatus } from '../control.js';
import { startWall } from '../wall.js';
import { connectViewer } from '../viewer.js';

let redis, server, base;
before(async () => {
  redis = await connect();
  server = http.createServer(createHandler(redis));
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  base = `http://127.0.0.1:${server.address().port}`;
});
after(async () => { server.closeAllConnections(); server.close(); await clearNamespace(redis); await redis.quit(); });
beforeEach(async () => { await clearNamespace(redis); });

const add = (id, v, extra = {}) => redis.xAdd(key.stream, id, { e: JSON.stringify({ type: 'PixelPlaced', v, eventId: `p:${id.split('-')[0]}`, ts: 1, x: 1, y: 1, color: 2, ...extra }) });

test('status of an empty system', async () => {
  const s = await readStatus(redis);
  assert.deepEqual({ applied: s.applied, lag: s.lagMs, versions: s.versions, servers: s.servers, history: s.jobs.history, flags: s.flags }, { applied: 0, lag: { projector: 0, fanout: 0 }, versions: {}, servers: [], history: [], flags: [] });
});

test('status reports lag per reader, versions in flight, live servers, jobs and flags', async () => {
  await add('1000-0', 1);
  await add('4000-0', 2, { layer: 1 });
  await redis.set(key.applied, '4000-0');
  await redis.set(key.fanout, '1000-0');
  await redis.hSet(key.stats, { applied: '2', p50Ms: '1', p99Ms: '7' });
  await redis.hSet(key.conns, { 11: JSON.stringify({ n: 3, at: Date.now() }), 12: JSON.stringify({ n: 9, at: Date.now() - 60000 }) });
  await redis.lPush(key.jobHistory, JSON.stringify({ job: 'snapshot', attempt: 1, ok: false, retryInMs: 1000 }));
  await redis.hSet(key.flags, 'flood', JSON.stringify({ count: 300, of: 1000, at: 1 }));
  const s = await readStatus(redis);
  assert.equal(s.applied, 2);
  assert.deepEqual(s.latencyMs, { p50: 1, p99: 7 });
  assert.deepEqual(s.lagMs, { projector: 0, fanout: 3000 });
  assert.deepEqual(s.versions, { 1: 1, 2: 1 });
  assert.deepEqual(s.servers, [{ pid: 11, connections: 3 }]); // 12 stopped reporting
  assert.equal(s.jobs.history[0].job, 'snapshot');
  assert.deepEqual(s.flags, [{ painter: 'flood', count: 300, of: 1000, at: 1 }]);
});

test('the control room page, its numbers and the newest timelapse frame are served', async () => {
  const page = await fetch(`${base}/control`);
  assert.equal(page.status, 200);
  assert.match(page.headers.get('content-type'), /text\/html/);
  assert.equal((await (await fetch(`${base}/status`)).json()).applied, 0);
  assert.equal((await fetch(`${base}/frame`)).status, 404);
  await redis.hSet(key.frames, { '900-0': Buffer.from('old').toString('base64'), '1000-0': Buffer.from('new').toString('base64') });
  const frame = await fetch(`${base}/frame`);
  assert.equal(frame.headers.get('content-type'), 'image/png');
  assert.equal(await frame.text(), 'new');
});

test('each Socket.IO server reports how many browsers it holds', async () => {
  const wall = await startWall({ port: 0, servers: 2 });
  const viewer = await connectViewer({ port: wall.port });
  try {
    let s;
    for (let i = 0; i < 100; i++) { s = await readStatus(redis); if (s.servers.length === 2 && s.servers.some((x) => x.connections === 1)) break; await new Promise((r) => setTimeout(r, 50)); }
    assert.equal(s.servers.length, 2);
    assert.equal(s.servers.reduce((a, x) => a + x.connections, 0), 1);
    // a server that dies must not stay in Redis: every entry expires unless its server keeps reporting
    for (const ttl of await redis.hTTL(key.conns, s.servers.map((x) => String(x.pid)))) assert.ok(ttl > 0, `entry without an expiry (${ttl})`);
  } finally { viewer.close(); await wall.close(); }
});
