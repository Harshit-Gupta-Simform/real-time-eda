// The API: login, bookings, seats left. It answers a booking request at once (202) and leaves the work to the saga.
// The booking row and the `booking.requested` message are saved in ONE transaction (outbox), so a booking is never saved without its message.
import { createHash, randomBytes } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import jwt from 'jsonwebtoken';
import { Server } from 'socket.io';
import { API_PORT, CONTROL_PORT, DEMO_MODE, EVENT_ID, TOTAL_SEATS } from '../shared/config.js';
import { listDead, replayDead } from '../shared/dead.js';
import { openDb } from '../shared/db.js';
import { startService } from '../shared/lanes.js';
import { runIfMain } from '../shared/run.js';
import { validateBooking } from './booking.js';
import { isDone, nextStatus } from './status.js';

const DDL = `
  CREATE TABLE IF NOT EXISTS bookings (id text PRIMARY KEY, user_id text NOT NULL, idem_key text NOT NULL, body_hash text NOT NULL, status text NOT NULL,
    attendees jsonb NOT NULL, total_cents int NOT NULL, simulate jsonb NOT NULL, reason text, needs_attention boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT now(), UNIQUE (user_id, idem_key));
  CREATE TABLE IF NOT EXISTS seats_view (event_id text PRIMARY KEY, available int NOT NULL);`; // seats_view: this service's own copy of the seat count, fed by seats.changed

const USERS = ['alice', 'bob', 'carol']; // no passwords: this is a learning system
const MAX_BODY = 10_000;
const SECRET = process.env.JWT_SECRET ?? randomBytes(32).toString('hex'); // random per start unless given: tokens do not survive a restart

class HttpError extends Error {
  constructor(status, message) { super(message); this.status = status; }
}

async function readJson(req) {
  if (Number(req.headers['content-length']) > MAX_BODY) { // refuse up front: no need to read a huge upload
    req.resume();
    throw new HttpError(413, 'body too large');
  }
  let size = 0;
  const chunks = [];
  for await (const chunk of req) {
    size += chunk.length;
    if (size <= MAX_BODY) chunks.push(chunk);
    else if (size > 1_000_000) req.destroy(); // do not keep reading a huge upload
  }
  if (size > MAX_BODY) throw new HttpError(413, 'body too large');
  let body;
  try {
    body = JSON.parse(Buffer.concat(chunks).toString() || '{}');
  } catch {
    throw new HttpError(400, 'body is not valid JSON');
  }
  if (body === null || typeof body !== 'object' || Array.isArray(body)) throw new HttpError(400, 'body must be a JSON object');
  return body;
}

const userOf = (req) => {
  const token = /^Bearer (.+)$/.exec(req.headers.authorization ?? '')?.[1];
  try {
    return jwt.verify(token, SECRET, { algorithms: ['HS256'] }).sub;
  } catch {
    return null;
  }
};

const UNDO_COMMANDS = new Set(['tickets.void', 'payments.refund', 'seats.release']); // a dead-lettered undo = a booking that needs a human
const STOPPABLE = ['seats', 'tickets', 'orchestrator', 'payments']; // never the api: it serves the page
const STOP_SECONDS = [5, 10, 20];
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const live = (r) => ({ id: r.id, status: r.status, reason: r.reason, needsAttention: r.needs_attention }); // what the page is told on every change

const shape = (r) => ({ id: r.id, status: r.status, totalCents: r.total_cents, attendees: r.attendees, reason: r.reason, needsAttention: r.needs_attention, createdAt: r.created_at });

export async function start({ port = API_PORT, demoMode = DEMO_MODE } = {}) {
  const db = await openDb('api', DDL);
  const q = async (sql, args) => (await db.pool.query(sql, args)).rows;

  async function createBooking(user, key, body) {
    const v = validateBooking(body, { demoMode });
    if (!v.ok) throw Object.assign(new HttpError(422, 'invalid booking'), { errors: v.errors });
    const hash = createHash('sha256').update(JSON.stringify({ attendees: v.attendees.map(({ name, code }) => ({ name, code })), simulate: v.simulate })).digest('hex');
    const id = `b-${randomBytes(4).toString('hex')}`;
    const created = await db.tx(async (c, emit) => {
      const ins = await c.query(
        `INSERT INTO bookings (id, user_id, idem_key, body_hash, status, attendees, total_cents, simulate) VALUES ($1, $2, $3, $4, 'PENDING', $5, $6, $7)
         ON CONFLICT (user_id, idem_key) DO NOTHING`,
        [id, user, key, hash, JSON.stringify(v.attendees), v.totalCents, JSON.stringify(v.simulate)]);
      if (!ins.rowCount) return false;
      await emit('booking.requested', id, { bookingId: id, userId: user, seats: v.attendees.length, amount: v.totalCents, simulate: v.simulate });
      return true;
    });
    if (created) return { status: 202, booking: { id, status: 'PENDING', totalCents: v.totalCents } };
    const [existing] = await q('SELECT id, status, total_cents, body_hash FROM bookings WHERE user_id = $1 AND idem_key = $2', [user, key]);
    if (existing.body_hash !== hash) throw new HttpError(409, 'this Idempotency-Key was already used for a different booking');
    return { status: 200, booking: { id: existing.id, status: existing.status, totalCents: existing.total_cents } };
  }

  const routes = {
    'POST /login': async (req) => {
      const { user } = await readJson(req);
      if (typeof user !== 'string' || !USERS.includes(user)) throw new HttpError(401, 'unknown user');
      return { body: { token: jwt.sign({ sub: user }, SECRET, { algorithm: 'HS256', expiresIn: '1h' }), user } };
    },
    'POST /bookings': async (req) => {
      const user = userOf(req);
      if (!user) throw new HttpError(401, 'login first');
      const body = await readJson(req);
      const key = req.headers['idempotency-key'];
      if (typeof key !== 'string' || key.length < 1 || key.length > 100) throw new HttpError(400, 'Idempotency-Key header (1 to 100 characters) is required');
      const { status, booking } = await createBooking(user, key, body);
      return { status, body: booking };
    },
    'GET /bookings': async (req) => {
      const user = userOf(req);
      if (!user) throw new HttpError(401, 'login first');
      return { body: (await q('SELECT * FROM bookings WHERE user_id = $1 ORDER BY created_at DESC', [user])).map(shape) };
    },
    'GET /seats': async () => {
      const [row] = await q('SELECT available FROM seats_view LIMIT 1');
      return { body: { available: row?.available ?? null, total: TOTAL_SEATS, demo: demoMode } };
    },
  };
  let stopped = {}; // services the launcher currently holds down: service -> ms to go (polled)
  const requested = new Map(); // service -> who asked and for how long, to tell them when it is back
  if (demoMode) {
    routes['POST /demo/replay'] = async (req) => { // puts every dead-lettered message back on its lane (and clears its simulated fault)
      if (!userOf(req)) throw new HttpError(401, 'login first');
      await readJson(req); // the body is not used, but it is checked like on every other POST
      return { body: { replayed: await replayDead(service.redis) } };
    };
    routes['POST /demo/reset-seats'] = async (req) => { // asks the seats service (the owner of the count) to put every seat back
      if (!userOf(req)) throw new HttpError(401, 'login first');
      await readJson(req);
      await db.tx(async (c, emit) => emit('seats.reset', EVENT_ID, {}));
      return { status: 202, body: { ok: true } };
    };
    routes['POST /demo/stop'] = async (req) => { // the launcher does the killing; this only checks the request and forwards it
      const user = userOf(req);
      if (!user) throw new HttpError(401, 'login first');
      const { service: target, seconds } = await readJson(req);
      if (!STOPPABLE.includes(target) || !STOP_SECONDS.includes(seconds)) throw new HttpError(400, `service must be one of ${STOPPABLE.join(', ')} and seconds one of ${STOP_SECONDS.join(', ')}`);
      let out;
      try {
        const r = await fetch(`http://127.0.0.1:${CONTROL_PORT}/stop`, { method: 'POST', body: JSON.stringify({ service: target, seconds }), signal: AbortSignal.timeout(2000) });
        if (!r.ok) throw new Error(`launcher answered ${r.status}`);
        out = await r.json();
      } catch {
        throw new HttpError(502, 'the launcher did not answer');
      }
      if (!out.ignored) requested.set(target, { user, seconds });
      return { body: out };
    };
    routes['GET /demo/state'] = async () => ({ body: { stopped: Object.keys(stopped) } });
  }

  const server = createServer(async (req, res) => {
    const send = (status, body) => res.writeHead(status, { 'content-type': 'application/json' }).end(JSON.stringify(body));
    try {
      const { pathname } = new URL(req.url, 'http://x');
      if (req.method === 'GET' && pathname === '/') {
        const page = await readFile(new URL('../web/index.html', import.meta.url)).catch(() => null);
        return page ? res.writeHead(200, { 'content-type': 'text/html; charset=utf-8' }).end(page) : send(404, { error: 'not found' });
      }
      const one = /^\/bookings\/(b-[0-9a-f]{8})$/.exec(pathname);
      if (req.method === 'GET' && one) {
        const user = userOf(req);
        if (!user) throw new HttpError(401, 'login first');
        const [row] = await q('SELECT * FROM bookings WHERE id = $1 AND user_id = $2', [one[1], user]); // someone else's booking looks exactly like a missing one
        return row ? send(200, shape(row)) : send(404, { error: 'not found' });
      }
      const route = routes[`${req.method} ${pathname}`];
      if (!route) return send(404, { error: 'not found' });
      const { status = 200, body } = await route(req);
      send(status, body);
    } catch (err) {
      if (err instanceof HttpError) {
        if (err.status === 413) res.setHeader('connection', 'close'); // whatever is still being uploaded is not wanted
        return send(err.status, { error: err.message, ...(err.errors ? { errors: err.errors } : {}) });
      }
      console.error(err);
      send(500, { error: 'internal error' });
    }
  });

  // Socket.IO: the token is checked once per connection, before it is accepted. Identity comes from the token, never from what the client says.
  const io = new Server(server);
  io.use((socket, next) => {
    try {
      socket.data.user = jwt.verify(socket.handshake.auth?.token, SECRET, { algorithms: ['HS256'] }).sub;
      next();
    } catch {
      next(new Error('unauthorized'));
    }
  });
  io.on('connection', (socket) => socket.join(`user:${socket.data.user}`)); // a personal room: only this user's bookings are pushed here

  // Every message on every lane passes through here (inside the inbox transaction). Status changes are saved; pushes to the browser happen after the commit.
  const onMessage = async (c, emit, data, msg, ctx) => {
    if (msg.type === 'seats.changed') {
      await c.query('INSERT INTO seats_view VALUES ($1, $2) ON CONFLICT (event_id) DO UPDATE SET available = $2', [EVENT_ID, data.available]);
      return ctx.after(() => io.emit('seats', { available: data.available }));
    }
    if (!data?.bookingId) return;
    const [b] = (await c.query('SELECT * FROM bookings WHERE id = $1 FOR UPDATE', [data.bookingId])).rows;
    if (!b) return;
    const status = nextStatus(b.status, msg.type);
    const reason = (msg.type === 'booking.cancelled' || msg.type === 'booking.rejected') && data.reason ? data.reason : b.reason;
    const needsAttention = isDone(status) ? false : b.needs_attention;
    const changed = status !== b.status || reason !== b.reason || needsAttention !== b.needs_attention;
    if (changed) await c.query('UPDATE bookings SET status = $2, reason = $3, needs_attention = $4 WHERE id = $1', [b.id, status, reason, needsAttention]);
    ctx.after(() => {
      const room = io.to(`user:${b.user_id}`);
      room.emit('log', { bookingId: b.id, at: new Date().toISOString(), type: msg.type, text: data.reason ? `${msg.type} (${data.reason})` : msg.type });
      if (changed) room.emit('booking', live({ ...b, status, reason, needs_attention: needsAttention }));
    });
  };
  const service = await startService({ name: 'api', copy: 'A', db, prefer: [0, 1, 2, 3], handlers: { '*': onMessage } });

  // dead-lettered undo commands are noticed here: the booking is flagged so the page can say "needs attention"
  let running = true;
  const watcher = (async () => {
    while (running) {
      try {
        for (const e of await listDead(service.redis)) {
          if (!UNDO_COMMANDS.has(e.type)) continue;
          const [b] = await q(`UPDATE bookings SET needs_attention = true WHERE id = $1 AND NOT needs_attention AND status NOT IN ('CONFIRMED', 'CANCELLED', 'REJECTED') RETURNING *`, [e.key]);
          if (b) io.to(`user:${b.user_id}`).emit('booking', live(b));
        }
      } catch (err) {
        if (running) console.log(`  api            dead-letter check failed: ${err.message}`);
      }
      await sleep(500);
    }
  })();

  // demo mode: watch which services the launcher holds down, tell every page, and tell whoever asked when the service is back
  const stateWatcher = (async () => {
    while (running && demoMode) {
      try {
        const next = (await (await fetch(`http://127.0.0.1:${CONTROL_PORT}/state`, { signal: AbortSignal.timeout(1000) })).json()).stopped;
        for (const svc of STOPPABLE) {
          const now = svc in next;
          const was = svc in stopped;
          const ask = requested.get(svc);
          const tell = (text) => ask && io.to(`user:${ask.user}`).emit('log', { bookingId: null, at: new Date().toISOString(), type: 'demo', text });
          if (now && !was) { io.emit('service', { service: svc, stopped: true, seconds: ask?.seconds }); tell(`demo: ${svc} stopped for ${ask?.seconds}s`); }
          if (!now && was) { io.emit('service', { service: svc, stopped: false }); tell(`demo: ${svc} is back`); requested.delete(svc); }
        }
        stopped = next;
      } catch { /* no launcher: nothing to watch */ }
      await sleep(500);
    }
  })();

  await new Promise((resolve) => server.listen(port, resolve));

  return {
    db,
    io,
    port: server.address().port,
    stop: async () => {
      running = false;
      await Promise.all([watcher, stateWatcher]);
      await service.stop();
      io.disconnectSockets(true);
      server.closeAllConnections();
      await new Promise((resolve) => io.close(resolve)); // also closes the HTTP server
      await db.close();
    },
  };
}

runIfMain(import.meta.url, async () => {
  const api = await start();
  console.log(`  api            http://localhost:${api.port}`);
  return api;
});
