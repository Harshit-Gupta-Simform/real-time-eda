// Socket.IO with: login (JWT) -> authentication (handshake) -> authorization (per action)
// -> private delivery (rooms) -> internal event bus (stand-in for Kafka/Redis later).
//
// Run: JWT_SECRET=anything-long-and-random node server.js
import { createServer } from 'node:http';
import { EventEmitter } from 'node:events';
import { Server } from 'socket.io';
import jwt from 'jsonwebtoken';

const SECRET = process.env.JWT_SECRET;
if (!SECRET) throw new Error('JWT_SECRET is required');
const PORT = Number(process.env.PORT) || 8091;

// ---- fake database (replace with a real DB later) ----
// ponytail: plain-text demo passwords; real app = hashed (argon2/bcrypt) in a DB
const users = new Map([
  ['alice', { password: 'pw-alice', role: 'customer' }],
  ['bob', { password: 'pw-bob', role: 'driver' }],
  ['carol', { password: 'pw-carol', role: 'customer' }],
]);
const orders = new Map([
  ['99', { customer: 'alice', driver: 'bob', status: 'placed' }],
  ['100', { customer: 'carol', driver: 'bob', status: 'placed' }],
]);
const STATUSES = new Set(['placed', 'accepted', 'picked_up', 'delivered']);
let nextOrderId = 101;

// ---- step 1: LOGIN (plain HTTP). Proves who you are, hands back a signed token ----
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
const bus = new EventEmitter(); // ponytail: in-process only; swap for Redis/Kafka to span servers
const publish = (name, e) => {
  console.log(`[bus] ${name} ${JSON.stringify(e)}`);
  bus.emit(name, e);
};

// ---- step 2: AUTHENTICATION. Runs once per connection, before 'connection' fires ----
io.use((socket, next) => {
  try {
    const p = jwt.verify(socket.handshake.auth?.token, SECRET, { algorithms: ['HS256'] });
    socket.data.user = { id: p.sub, role: p.role }; // identity comes from the token, never from client messages
    next();
  } catch {
    next(new Error('unauthorized'));
  }
});

const reply = (ack, value) => typeof ack === 'function' && ack(value);
const FORBIDDEN = { error: 'forbidden' };

io.on('connection', (socket) => {
  const user = socket.data.user;
  socket.join(`user:${user.id}`); // personal room: lets the system message just this person

  // ---- step 3: AUTHORIZATION. Being logged in is not enough; check each action ----
  socket.on('order:join', (orderId, ack) => {
    const o = orders.get(String(orderId));
    // same answer for "doesn't exist" and "not yours": don't leak which orders exist
    if (!o || (o.customer !== user.id && o.driver !== user.id)) return reply(ack, FORBIDDEN);
    socket.join(`order:${orderId}`);
    reply(ack, { ok: true, status: o.status });
  });

  // ---- step 4: EVENTS. Client -> server, always re-checked ----
  socket.on('order:place', (msg, ack) => {
    const { items } = msg ?? {};
    if (user.role !== 'customer') return reply(ack, FORBIDDEN);
    if (typeof items !== 'string' || !items || items.length > 200) return reply(ack, { error: 'bad input' });
    const orderId = String(nextOrderId++);
    // ponytail: driver is always bob; real app = dispatch logic
    orders.set(orderId, { customer: user.id, driver: 'bob', status: 'placed', items });
    socket.join(`order:${orderId}`); // the customer who placed it is a participant
    publish('order.placed', { orderId, items });
    reply(ack, { ok: true, orderId });
  });

  socket.on('order:message', (msg, ack) => {
    const { orderId, text } = msg ?? {};
    if (!socket.rooms.has(`order:${orderId}`)) return reply(ack, FORBIDDEN);
    if (typeof text !== 'string' || !text || text.length > 500) return reply(ack, { error: 'bad input' });
    io.to(`order:${orderId}`).emit('order:message', { orderId, from: user.id, text });
    reply(ack, { ok: true });
  });

  socket.on('driver:location', (msg, ack) => {
    const { orderId, lat, lng } = msg ?? {};
    if (user.role !== 'driver' || !socket.rooms.has(`order:${orderId}`)) return reply(ack, FORBIDDEN);
    if (!Number.isFinite(lat) || !Number.isFinite(lng)) return reply(ack, { error: 'bad input' });
    publish('driver.moved', { orderId, lat, lng }); // publish an EVENT; don't push to sockets directly
    reply(ack, { ok: true });
  });

  socket.on('order:setStatus', (msg, ack) => {
    const { orderId, status } = msg ?? {};
    if (user.role !== 'driver' || !socket.rooms.has(`order:${orderId}`)) return reply(ack, FORBIDDEN);
    if (!STATUSES.has(status)) return reply(ack, { error: 'bad input' });
    orders.get(String(orderId)).status = status;
    publish('order.status_changed', { orderId, status });
    reply(ack, { ok: true });
  });
});

// ---- step 5: EVENTS server -> clients. Subscribers decide WHO hears each event ----
bus.on('order.placed', (e) => {
  const { driver } = orders.get(e.orderId);
  io.to(`user:${driver}`).emit('order:new', e); // only the assigned driver is told
});

bus.on('driver.moved', (e) => io.to(`order:${e.orderId}`).emit('driver:moved', e));

bus.on('order.status_changed', (e) => {
  io.to(`order:${e.orderId}`).emit('order:status', e); // everyone in the order's room
  const { customer } = orders.get(String(e.orderId));
  io.to(`user:${customer}`).emit('notification', { text: `Order ${e.orderId} is now ${e.status}` }); // one person
});

http.listen(PORT, () => console.log(`http://localhost:${PORT}`));
