import './env.js';
import test, { after, before, beforeEach } from 'node:test';
import assert from 'node:assert/strict';
import { key, SIZE } from '../config.js';
import { connect, clearNamespace } from '../redis.js';
import { readConsistent, hashOf } from '../canvas.js';
import { startIngest } from '../ingest.js';
import { startProjector } from '../projector.js';
import { startFanout } from '../fanout.js';
import { startWall } from '../wall.js';
import { connectViewer } from '../viewer.js';

let redis;
before(async () => { redis = await connect(); });
after(async () => { await clearNamespace(redis); await redis.quit(); });
beforeEach(() => clearNamespace(redis));

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const until = async (fn, ms = 8000) => {
  const end = Date.now() + ms;
  for (;;) { const v = await fn(); if (v) return v; if (Date.now() > end) throw new Error('timed out waiting'); await sleep(25); }
};
const ev = (bot, seq, x, y, color) => ({ type: 'PixelPlaced', v: 1, eventId: `${bot}:${seq}`, ts: Date.now(), x, y, color });
const post = (port, events) => fetch(`http://127.0.0.1:${port}/events`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(events) });
const liveHash = async () => hashOf((await readConsistent(redis)).canvas);
const allMatch = (viewers) => async () => { const h = await liveHash(); return viewers.every((v) => hashOf(v.state.canvas) === h); };

/** The whole live path: ingest, projector, fan-out, 3 Socket.IO servers. */
async function system(t) {
  const ingest = await startIngest();
  const projector = await startProjector();
  const fanout = await startFanout();
  const wall = await startWall({ port: 0, servers: 3 });
  const viewers = [];
  const s = { ingest, projector, fanout, wall, viewers, addViewers: async (n) => { for (let i = 0; i < n; i++) viewers.push(await connectViewer({ port: wall.port })); } };
  t.after(async () => { for (const v of viewers) v.close(); await wall.close(); await s.fanout.close(); await projector.stop(); await ingest.close(); }); // s.fanout: a test may have replaced it
  return s;
}

test('a painted pixel reaches every viewer, on every server', async (t) => {
  const s = await system(t);
  await s.addViewers(9);
  const servers = new Set(s.viewers.map((v) => v.pid));
  assert.equal(servers.size, 3, `viewers should spread over the 3 servers, got ${[...servers]}`);
  await post(s.ingest.port, [ev('b', 1, 10, 20, 5), ev('b', 2, 11, 21, 6)]);
  await until(allMatch(s.viewers));
  assert.equal(s.viewers[0].state.canvas[20 * SIZE + 10], 5);
  const lag = s.viewers[0].lag; // ms from the log entry being written to the batch reaching the viewer
  assert.ok(lag.length >= 1 && lag.every((ms) => ms >= 0 && ms < 2000), `lag: ${lag}`);
});

test('a viewer that joins late loads the canvas and then follows the live batches', async (t) => {
  const s = await system(t);
  await post(s.ingest.port, [ev('b', 1, 1, 1, 7)]);
  await until(async () => (await redis.get(key.applied)) !== null);
  await s.addViewers(1);
  assert.equal(s.viewers[0].state.canvas[1 * SIZE + 1], 7);
  await post(s.ingest.port, [ev('b', 2, 2, 2, 8)]);
  await until(allMatch(s.viewers));
});

test('when a server is killed under load its viewers reconnect and every canvas matches the live one', async (t) => {
  const s = await system(t);
  await s.addViewers(12);
  let seq = 0;
  const painter = setInterval(() => { const events = []; for (let i = 0; i < 20; i++) { seq++; events.push(ev('p', seq, seq % SIZE, (seq * 7) % SIZE, 1 + (seq % 15))); } post(s.ingest.port, events).catch(() => {}); }, 20);
  t.after(() => clearInterval(painter));
  await sleep(500);
  const victim = s.viewers[0].pid;
  const hitViewers = s.viewers.filter((v) => v.pid === victim);
  assert.ok(hitViewers.length >= 1);
  s.wall.kill(victim);
  await sleep(1500);
  clearInterval(painter);
  await until(allMatch(s.viewers), 15000);
  assert.ok(s.viewers.every((v) => v.connected()), 'every viewer is connected again');
  assert.ok(Math.max(...hitViewers.map((v) => v.maxGapMs)) > 150, 'the viewers of the killed server saw a pause in the batches (normally one every 50 ms)');
  assert.ok(s.viewers.some((v) => v.reloads > 1), 'viewers of the killed server loaded the canvas again');
  assert.ok(!s.viewers.some((v) => v.pid === victim), 'no viewer is on the dead server any more');
  assert.equal((await s.wall.pids()).length, 3, 'the killed server was started again');
});

test('when the fan-out worker is restarted under load no event is missed', async (t) => {
  const s = await system(t);
  await s.addViewers(6);
  let seq = 0;
  const painter = setInterval(() => { const events = []; for (let i = 0; i < 20; i++) { seq++; events.push(ev('p', seq, seq % SIZE, (seq * 11) % SIZE, 1 + (seq % 15))); } post(s.ingest.port, events).catch(() => {}); }, 20);
  t.after(() => clearInterval(painter));
  await sleep(400);
  await s.fanout.close();
  await sleep(400); // events keep being written while the fan-out worker is down
  s.fanout = await startFanout();
  await sleep(400);
  clearInterval(painter);
  await until(allMatch(s.viewers), 15000);
});
