// Plays one order from "placed" to "delivered" and prints who hears what.
// Run: node demo.js
//   "→" = something a person sends   "←" = something a person receives   [bus] = internal server event
import { spawn } from 'node:child_process';
import { io } from 'socket.io-client';

const PORT = 8093;
const URL = `http://localhost:${PORT}`;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const show = (v) => JSON.stringify(v);

const server = spawn('node', ['server.js'], { env: { ...process.env, PORT, JWT_SECRET: 'demo-secret-demo-secret' } });
await new Promise((r) => server.stdout.once('data', r));
server.stdout.on('data', (d) => d.toString().trim().split('\n').forEach((l) => console.log(`      ${l}`)));

const heardBy = { alice: 0, bob: 0, carol: 0 };

async function join(name) {
  const res = await fetch(`${URL}/login`, { method: 'POST', body: JSON.stringify({ username: name, password: `pw-${name}` }) });
  const { token } = await res.json();
  const socket = io(URL, { auth: { token }, reconnection: false });
  await new Promise((r) => socket.on('connect', r));
  socket.onAny((event, data) => {
    heardBy[name]++;
    console.log(`  ${name.padEnd(5)} ← ${event} ${show(data)}`);
  });
  return socket;
}

// send an event and print the server's reply (the "acknowledgement")
async function send(name, socket, event, data) {
  console.log(`  ${name.padEnd(5)} → ${event} ${show(data)}`);
  const reply = await socket.timeout(1000).emitWithAck(event, data);
  console.log(`  ${name.padEnd(5)} ✓ reply ${show(reply)}`);
  await sleep(150); // let the resulting events arrive before the next step prints
  return reply;
}

const step = (n, title) => console.log(`\n── ${n}. ${title} ──`);

step(0, 'Everyone logs in and connects (alice = customer, bob = driver, carol = unrelated customer)');
const alice = await join('alice');
const bob = await join('bob');
const carol = await join('carol');

step(1, 'Alice places an order');
const { orderId } = await send('alice', alice, 'order:place', { items: '2 pizzas' });
console.log('        → bus event reaches ONLY the assigned driver (bob), via his personal room');

step(2, 'Bob sees the new order, joins its room, and accepts it');
await send('bob', bob, 'order:join', orderId);
await send('bob', bob, 'order:setStatus', { orderId, status: 'accepted' });
console.log('        → status goes to the order room AND a private notification goes to alice');

step(3, 'Alice and Bob chat inside the order room');
await send('alice', alice, 'order:message', { orderId, text: 'How long will it take?' });
await send('bob', bob, 'order:message', { orderId, text: '10 minutes' });

step(4, 'Bob picks it up and drives (location updates)');
await send('bob', bob, 'order:setStatus', { orderId, status: 'picked_up' });
await send('bob', bob, 'driver:location', { orderId, lat: 12.91, lng: 77.6 });
await send('bob', bob, 'driver:location', { orderId, lat: 12.93, lng: 77.62 });

step(5, 'Bob delivers the order');
await send('bob', bob, 'order:setStatus', { orderId, status: 'delivered' });

step(6, 'Carol tries to snoop and alice tries to fake a delivery');
await send('carol', carol, 'order:join', orderId);
await send('alice', alice, 'order:setStatus', { orderId, status: 'delivered' });

console.log(`\n── Summary: events each person received ──`);
console.log(`  alice: ${heardBy.alice}   bob: ${heardBy.bob}   carol: ${heardBy.carol}  (carol was never part of the order)\n`);

[alice, bob, carol].forEach((s) => s.close());
server.kill();
