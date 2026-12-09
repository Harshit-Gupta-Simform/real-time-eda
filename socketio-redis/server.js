// Same order flow as ../socketio, but safe to run MANY copies of this server at once:
//   - the event bus is Redis pub/sub (every server hears every event)
//   - orders live in Redis (a server can't see another server's memory)
// Run two copies: PORT=8094 JWT_SECRET=... node server.js   and   PORT=8095 JWT_SECRET=... node server.js
import { createServer } from 'node:http';
import { Server } from 'socket.io';
import { createClient } from 'redis';
import jwt from 'jsonwebtoken';

const SECRET = process.env.JWT_SECRET; // every server must share the same secret to accept the same tokens
if (!SECRET) throw new Error('JWT_SECRET is required');
const PORT = Number(process.env.PORT) || 8094;
const REDIS_URL = process.env.REDIS_URL ?? 'redis://localhost:6380';
const tag = `[server :${PORT}]`;

// ---- shared state: Redis. One connection for commands, one for listening (a listener can't run commands) ----
const redis = createClient({ url: REDIS_URL });
const sub = redis.duplicate();
await Promise.all([redis.connect(), sub.connect()]);

// ponytail: plain-text demo passwords; real app = hashed (argon2/bcrypt) in a DB
const users = new Map([
  ['alice', { password: 'pw-alice', role: 'customer' }],
  ['bob', { password: 'pw-bob', role: 'driver' }],
  ['carol', { password: 'pw-carol', role: 'customer' }],
]);
const STATUSES = new Set(['placed', 'accepted', 'picked_up', 'delivered']);

const getOrder = async (id) => {
  if (!/^\d{1,10}$/.test(String(id))) return null; // ids are plain numbers; reject anything else
  const raw = await redis.get(`eda:order:${id}`);
  return raw ? JSON.parse(raw) : null;
};
const saveOrder = (id, order) => redis.set(`eda:order:${id}`, JSON.stringify(order));
await redis.set('eda:order:99', JSON.stringify({ customer: 'alice', driver: 'bob', status: 'placed' }), { NX: true });
await redis.set('eda:order:100', JSON.stringify({ customer: 'carol', driver: 'bob', status: 'placed' }), { NX: true });

await redis.set('eda:next-order-id', 100, { NX: true }); // INCR hands out 101+, never colliding with seeds 99/100

// ---- the bus: publish goes to Redis, so EVERY server (including this one) receives it ----
const publish = (name, e) => {
  console.log(`${tag} publish ${name} ${JSON.stringify(e)}`);
  return redis.publish(name, JSON.stringify(e));
};

// ---- login (HTTP) ----
const http = createServer(async (req, res) => {
  if (req.method !== 'POST' || req.url !== '/login') return res.writeHead(404).end();
  let body = '';
  for await (const chunk of req) {
    body += chunk;
    if (body.length > 10_000) return res.writeHead(413).end();
  }
  let creds;
  try {
    creds = JSON.parse(body);
  } catch {
    return res.writeHead(400).end();
  }
  const user = typeof creds?.username === 'string' ? users.get(creds.username) : undefined;
  if (!user || user.password !== creds.password) return res.writeHead(401).end();
  const token = jwt.sign({ sub: creds.username, role: user.role }, SECRET, { expiresIn: '1h' });
  res.writeHead(200, { 'content-type': 'application/json' }).end(JSON.stringify({ token }));
});

const io = new Server(http);

// ---- authentication ----
io.use((socket, next) => {
  try {
    const p = jwt.verify(socket.handshake.auth?.token, SECRET, { algorithms: ['HS256'] });
    socket.data.user = { id: p.sub, role: p.role };
    next();
  } catch {
    next(new Error('unauthorized'));
  }
});

const reply = (ack, value) => typeof ack === 'function' && ack(value);
const FORBIDDEN = { error: 'forbidden' };
// async handlers must never throw (an unhandled rejection would kill the server)
const safe = (fn) => async (msg, ack) => {
  try {
    await fn(msg, ack);
  } catch (err) {
    console.error(tag, err);
    reply(ack, { error: 'server error' });
  }
};

io.on('connection', (socket) => {
  const user = socket.data.user;
  socket.join(`user:${user.id}`);

  // ---- authorization ----
  socket.on('order:join', safe(async (orderId, ack) => {
    const o = await getOrder(orderId);
    if (!o || (o.customer !== user.id && o.driver !== user.id)) return reply(ack, FORBIDDEN);
    socket.join(`order:${orderId}`);
    reply(ack, { ok: true, status: o.status });
  }));

  socket.on('order:place', safe(async (msg, ack) => {
    const { items } = msg ?? {};
    if (user.role !== 'customer') return reply(ack, FORBIDDEN);
    if (typeof items !== 'string' || !items || items.length > 200) return reply(ack, { error: 'bad input' });
    const orderId = String(await redis.incr('eda:next-order-id')); // atomic: two servers never hand out the same id
    // ponytail: driver is always bob; real app = dispatch logic
    await saveOrder(orderId, { customer: user.id, driver: 'bob', status: 'placed', items });
    socket.join(`order:${orderId}`);
    // events carry everything subscribers need, so they don't have to look anything up
    await publish('order.placed', { orderId, items, customer: user.id, driver: 'bob' });
    reply(ack, { ok: true, orderId });
  }));

  socket.on('order:message', safe(async (msg, ack) => {
    const { orderId, text } = msg ?? {};
    if (!socket.rooms.has(`order:${orderId}`)) return reply(ack, FORBIDDEN);
    if (typeof text !== 'string' || !text || text.length > 500) return reply(ack, { error: 'bad input' });
    await publish('order.message', { orderId, from: user.id, text });
    reply(ack, { ok: true });
  }));

  socket.on('driver:location', safe(async (msg, ack) => {
    const { orderId, lat, lng } = msg ?? {};
    if (user.role !== 'driver' || !socket.rooms.has(`order:${orderId}`)) return reply(ack, FORBIDDEN);
    if (!Number.isFinite(lat) || !Number.isFinite(lng)) return reply(ack, { error: 'bad input' });
    await publish('driver.moved', { orderId, lat, lng });
    reply(ack, { ok: true });
  }));

  socket.on('order:setStatus', safe(async (msg, ack) => {
    const { orderId, status } = msg ?? {};
    if (user.role !== 'driver' || !socket.rooms.has(`order:${orderId}`)) return reply(ack, FORBIDDEN);
    if (!STATUSES.has(status)) return reply(ack, { error: 'bad input' });
    const order = await getOrder(orderId);
    if (!order) return reply(ack, FORBIDDEN);
    await saveOrder(orderId, { ...order, status });
    await publish('order.status_changed', { orderId, status, customer: order.customer });
    reply(ack, { ok: true });
  }));
});

// ---- events from Redis -> the clients connected to THIS server ----
// Every server runs this. A server with nobody in the room simply delivers to nobody.
const handlers = {
  'order.placed': (e) => io.to(`user:${e.driver}`).emit('order:new', { orderId: e.orderId, items: e.items }),
  'order.message': (e) => io.to(`order:${e.orderId}`).emit('order:message', e),
  'driver.moved': (e) => io.to(`order:${e.orderId}`).emit('driver:moved', e),
  'order.status_changed': (e) => {
    io.to(`order:${e.orderId}`).emit('order:status', { orderId: e.orderId, status: e.status });
    io.to(`user:${e.customer}`).emit('notification', { text: `Order ${e.orderId} is now ${e.status}` });
  },
};
for (const [channel, handle] of Object.entries(handlers)) {
  await sub.subscribe(channel, (message) => {
    console.log(`${tag} heard ${channel}`);
    try {
      handle(JSON.parse(message));
    } catch (err) {
      console.error(tag, err);
    }
  });
}

http.listen(PORT, () => console.log(`${tag} ready`));
