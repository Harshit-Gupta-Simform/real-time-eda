import './ns.js'; // first: sets MINI_NS, which the launcher and every process inherit
import { test, after } from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { io } from 'socket.io-client';
import { bootSystem, until } from './helpers.js';

const sys = await bootSystem({ apiPort: 3100, controlPort: 3101 });
after(() => sys.stop());

const ctl = (path, body) => fetch(sys.control + path, body ? { method: 'POST', body: JSON.stringify(body) } : undefined);
const post = (path, { token, body } = {}) =>
  fetch(sys.base + path, { method: 'POST', headers: { 'content-type': 'application/json', ...(token ? { authorization: `Bearer ${token}` } : {}) }, body: JSON.stringify(body ?? {}) });

test('everything is running: one process per service and copy, nothing stopped', async () => {
  const s = await sys.state();
  assert.deepEqual(Object.keys(s.pids).sort(), ['api', 'orchestrator', 'payments-A', 'payments-B', 'seats', 'tickets']);
  assert.deepEqual(s.stopped, {});
});

test('stop refuses the api, unknown services and other durations', async () => {
  assert.equal((await ctl('/stop', { service: 'api', seconds: 5 })).status, 400);
  assert.equal((await ctl('/stop', { service: 'nope', seconds: 5 })).status, 400);
  assert.equal((await ctl('/stop', { service: 'tickets', seconds: 7 })).status, 400);
  assert.equal((await fetch(sys.control + '/stop', { method: 'POST', body: '{nope' })).status, 400);
});

test('stopping a service kills it, holds it down, ignores a repeat, then starts it again; the others carry on', async () => {
  const before = (await sys.state()).pids;
  const res = await ctl('/stop', { service: 'tickets', seconds: 5 });
  assert.equal(res.status, 200);
  assert.deepEqual(await res.json(), { ok: true });
  const held = await sys.state();
  assert.ok(held.stopped.tickets > 0 && held.stopped.tickets <= 5000);
  await until(async () => (await sys.state()).pids.tickets === undefined, 'the tickets process to be gone', 3000);
  assert.deepEqual(await (await ctl('/stop', { service: 'tickets', seconds: 20 })).json(), { ok: true, ignored: true }); // already stopped: a second request does nothing
  assert.equal((await fetch(sys.base + '/seats')).status, 200); // the api never noticed
  await until(async () => Object.keys((await sys.state()).stopped).length === 0, 'the hold to end', 8000);
  const after = await until(async () => { const p = (await sys.state()).pids; return p.tickets ? p : null; }, 'tickets to be started again', 5000);
  assert.notEqual(after.tickets, before.tickets);
  assert.equal(after.api, before.api);
  assert.equal(after.seats, before.seats);
});

test('a process that dies is started again by the launcher', async () => {
  const pid = (await sys.state()).pids['payments-B'];
  process.kill(pid, 'SIGKILL');
  const now = await until(async () => { const p = (await sys.state()).pids['payments-B']; return p && p !== pid ? p : null; }, 'payments-B to be restarted', 8000);
  assert.notEqual(now, pid);
});

test('the API forwards stop requests and tells connected pages', async () => {
  const login = await (await post('/login', { body: { user: 'alice' } })).json();
  assert.equal((await post('/demo/stop', { body: { service: 'seats', seconds: 5 } })).status, 401);
  assert.equal((await post('/demo/stop', { token: login.token, body: { service: 'api', seconds: 5 } })).status, 400);

  const socket = io(sys.base, { auth: { token: login.token }, reconnection: false });
  const events = [];
  socket.on('service', (e) => events.push({ name: 'service', ...e }));
  socket.on('log', (e) => events.push({ name: 'log', ...e }));
  await new Promise((resolve) => socket.on('connect', resolve));
  assert.equal((await post('/demo/stop', { token: login.token, body: { service: 'seats', seconds: 5 } })).status, 200);
  await until(() => events.some((e) => e.name === 'service' && e.service === 'seats' && e.stopped === true), 'the stop to be pushed', 5000);
  assert.ok(events.some((e) => e.name === 'log' && e.text === 'demo: seats stopped for 5s'));
  await until(() => events.some((e) => e.name === 'service' && e.service === 'seats' && e.stopped === false), 'the restart to be pushed', 10000);
  assert.ok(events.some((e) => e.name === 'log' && e.text === 'demo: seats is back'));
  socket.close();
});

test('a second launcher on a taken control port stops at once and starts no services', async () => {
  const second = spawn(process.execPath, ['start.js'], { cwd: new URL('..', import.meta.url).pathname, env: { ...process.env, API_PORT: '3102', CONTROL_PORT: '3101', DEMO_MODE: '1' }, stdio: ['ignore', 'pipe', 'pipe'] });
  let out = '';
  second.stdout.on('data', (d) => { out += d; });
  second.stderr.on('data', (d) => { out += d; });
  const code = await Promise.race([new Promise((r) => second.on('exit', r)), new Promise((r) => setTimeout(() => { second.kill('SIGKILL'); r('hung'); }, 8000))]);
  assert.equal(code, 1, out);
  assert.match(out, /3101/);
  assert.doesNotMatch(out, /processes started/); // it must fail BEFORE spawning anything
  assert.equal((await fetch('http://127.0.0.1:3102/seats').catch(() => null)), null); // no api of the second launcher is running
});

test('SIGTERM to the launcher stops every process', async () => {
  const pids = Object.values((await sys.state()).pids);
  assert.ok(pids.length >= 6);
  assert.equal(await sys.stop(), 0);
  for (const pid of pids) assert.throws(() => process.kill(pid, 0), /ESRCH/, `process ${pid} is still running`);
});
