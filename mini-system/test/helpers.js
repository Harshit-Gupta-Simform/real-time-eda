// Helpers for tests that run the WHOLE system as real processes (npm start).
import { spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { io } from 'socket.io-client';
import { cleanup } from './ns.js';

const ROOT = new URL('..', import.meta.url).pathname;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

export const until = async (cond, what, ms = 10000) => {
  const end = Date.now() + ms;
  for (;;) {
    const v = await cond();
    if (v) return v;
    if (Date.now() > end) throw new Error(`timed out waiting for: ${what}`);
    await sleep(50);
  }
};

// Starts `node start.js` in its own namespace and waits until the system really works (the seat count has travelled seats → lane → api).
export async function bootSystem({ apiPort = 3100, controlPort = 3101 } = {}) {
  const child = spawn(process.execPath, ['start.js'], {
    cwd: ROOT,
    env: { ...process.env, API_PORT: String(apiPort), CONTROL_PORT: String(controlPort), DEMO_MODE: '1' },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let output = '';
  child.stdout.on('data', (d) => { output += d; });
  child.stderr.on('data', (d) => { output += d; });
  const exited = new Promise((resolve) => child.on('exit', (code) => resolve(code)));
  const base = `http://127.0.0.1:${apiPort}`;
  const control = `http://127.0.0.1:${controlPort}`;
  const state = async () => (await fetch(`${control}/state`)).json();

  await until(async () => {
    try {
      return (await (await fetch(`${base}/seats`)).json()).available === 10;
    } catch {
      return false;
    }
  }, `the system to be ready\n${output}`, 30000);

  let stopping;
  const stop = () => stopping ??= (async () => {
    child.kill('SIGTERM');
    const code = await Promise.race([exited, sleep(10000).then(() => { child.kill('SIGKILL'); return exited; })]);
    await cleanup();
    return code;
  })();
  return { base, control, state, stop, output: () => output };
}

// ───────────── talking to the API like a browser would ─────────────
export const login = async (base, user) => (await (await fetch(`${base}/login`, { method: 'POST', body: JSON.stringify({ user }) })).json()).token;

export const book = (base, token, body, key = randomUUID()) =>
  fetch(`${base}/bookings`, { method: 'POST', headers: { 'content-type': 'application/json', authorization: `Bearer ${token}`, 'idempotency-key': key }, body: JSON.stringify(body) });

export const getBooking = async (base, token, id) => (await fetch(`${base}/bookings/${id}`, { headers: { authorization: `Bearer ${token}` } })).json();
export const seatsLeft = async (base) => (await (await fetch(`${base}/seats`)).json()).available;
export const guests = (n) => Array.from({ length: n }, (_, i) => ({ name: `Guest ${i + 1}` }));

// a socket that records everything the server pushes: { name: 'log' | 'booking' | 'seats' | 'service', ...payload }
export async function watch(base, token) {
  const socket = io(base, { auth: { token }, reconnection: false });
  const events = [];
  for (const name of ['log', 'booking', 'seats', 'service']) socket.on(name, (e) => events.push({ name, ...e }));
  await new Promise((resolve, reject) => { socket.on('connect', resolve); socket.on('connect_error', reject); });
  return { events, until: (pred, what, ms) => until(() => events.some(pred), what, ms), close: () => socket.close() };
}
