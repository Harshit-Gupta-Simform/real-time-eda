// npm start: runs every service as its own OS process, with coloured logs. Ctrl+C stops them all.
//   - a process that dies is started again after 3 seconds (so "kill a Payments copy" heals);
//   - in demo mode a control endpoint on 127.0.0.1 lets the API stop a service for 5/10/20 seconds: the process is killed and NOT restarted until the time is over.
import { spawn } from 'node:child_process';
import { createServer } from 'node:http';
import { createInterface } from 'node:readline';
import { CONTROL_PORT } from './shared/config.js';

const ROOT = new URL('.', import.meta.url).pathname;
const DEMO = process.env.DEMO_MODE !== '0'; // demo mode is the default for the launcher
const RESTART_AFTER_MS = 3000;
const STOPPABLE = ['seats', 'tickets', 'orchestrator', 'payments']; // never the api: it serves the page
const STOP_SECONDS = [5, 10, 20];
const COLORS = ['\x1b[36m', '\x1b[33m', '\x1b[32m', '\x1b[35m', '\x1b[34m', '\x1b[31m'];

// payments runs twice: two copies of one service, sharing its lanes
const DEFS = [
  { name: 'api', service: 'api', file: 'api/index.js' },
  { name: 'orchestrator', service: 'orchestrator', file: 'orchestrator/index.js' },
  { name: 'seats', service: 'seats', file: 'seats/index.js' },
  { name: 'payments-A', service: 'payments', file: 'payments/index.js', env: { COPY: 'A' } },
  { name: 'payments-B', service: 'payments', file: 'payments/index.js', env: { COPY: 'B' } },
  { name: 'tickets', service: 'tickets', file: 'tickets/index.js' },
].map((d, i) => ({ ...d, color: COLORS[i % COLORS.length], proc: null, timer: null, done: Promise.resolve() }));

const holds = new Map(); // service -> time (ms) until which it must stay down
let shuttingDown = false;
const heldFor = (service) => Math.max((holds.get(service) ?? 0) - Date.now(), 0);

function say(def, text) {
  console.log(`${def.color}[${def.name.padEnd(12)}]\x1b[0m ${text}`);
}

function spawnChild(def) {
  def.timer = null;
  const proc = spawn(process.execPath, [def.file], {
    cwd: ROOT,
    env: { ...process.env, DEMO_MODE: DEMO ? '1' : '0', ...def.env },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  def.proc = proc;
  for (const stream of [proc.stdout, proc.stderr]) createInterface({ input: stream }).on('line', (line) => say(def, line));
  def.done = new Promise((resolve) => proc.once('exit', resolve));
  proc.once('exit', (code, signal) => {
    def.proc = null;
    if (shuttingDown) return;
    say(def, `stopped (${signal ?? `exit ${code}`})`);
    scheduleRestart(def);
  });
}

function scheduleRestart(def) {
  clearTimeout(def.timer);
  const held = heldFor(def.service);
  def.timer = setTimeout(() => spawnChild(def), held || RESTART_AFTER_MS);
  say(def, held ? `held down for ${Math.ceil(held / 1000)}s more` : `starting again in ${RESTART_AFTER_MS / 1000}s`);
}

function kill(def) {
  const { proc } = def;
  if (!proc) return;
  proc.kill('SIGTERM');
  const hard = setTimeout(() => proc.kill('SIGKILL'), 2000); // did not leave quietly
  proc.once('exit', () => clearTimeout(hard));
}

function stopService(service, seconds) {
  holds.set(service, Date.now() + seconds * 1000);
  for (const def of DEFS.filter((d) => d.service === service)) {
    clearTimeout(def.timer);
    if (def.proc) kill(def);
    else scheduleRestart(def);
  }
}

const state = () => ({
  stopped: Object.fromEntries(STOPPABLE.filter((s) => heldFor(s) > 0).map((s) => [s, heldFor(s)])), // service -> ms still to go
  pids: Object.fromEntries(DEFS.filter((d) => d.proc).map((d) => [d.name, d.proc.pid])),
});

let control;
const controlReady = !DEMO ? Promise.resolve() : new Promise((resolve, reject) => {
  control = createServer(async (req, res) => {
    const send = (status, body) => res.writeHead(status, { 'content-type': 'application/json' }).end(JSON.stringify(body));
    if (req.method === 'GET' && req.url === '/state') return send(200, state());
    if (req.method === 'POST' && req.url === '/stop') {
      let raw = '';
      for await (const chunk of req) if (raw.length < 1000) raw += chunk;
      let body;
      try { body = JSON.parse(raw); } catch { return send(400, { error: 'body is not valid JSON' }); }
      if (!STOPPABLE.includes(body?.service) || !STOP_SECONDS.includes(body?.seconds)) return send(400, { error: `service: ${STOPPABLE.join('|')}, seconds: ${STOP_SECONDS.join('|')}` });
      if (heldFor(body.service) > 0) return send(200, { ok: true, ignored: true }); // already stopped: nothing to do
      stopService(body.service, body.seconds);
      return send(200, { ok: true });
    }
    send(404, { error: 'not found' });
  });
  control.once('error', reject);
  control.listen(CONTROL_PORT, '127.0.0.1', resolve);
});

async function shutdown() {
  if (shuttingDown) return;
  shuttingDown = true;
  console.log('\nstopping every service...');
  for (const def of DEFS) { clearTimeout(def.timer); kill(def); }
  await Promise.all(DEFS.map((d) => d.done));
  control?.close();
  process.exit(0);
}
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);

try {
  await controlReady; // a second launcher must fail here, before it starts six processes of its own
} catch (err) {
  console.error(`cannot listen on 127.0.0.1:${CONTROL_PORT} (${err.code ?? err.message}): is mini-system already running?`);
  process.exit(1);
}
DEFS.forEach(spawnChild);
console.log(`mini-system: ${DEFS.length} processes started${DEMO ? ' (demo mode: simulate box and stop control are on)' : ''}`);
