// Two Socket.IO servers + Redis. Alice and Carol connect to server A, Bob (the driver) to server B.
// Run: node demo.js   (needs Redis on localhost:6380, see ../redis/demo.js)
//   "→" = a person sends   "←" = a person receives   [A]/[B] = what each server does
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { io } from 'socket.io-client';

const PORT = { A: 8094, B: 8095 };
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const show = (v) => JSON.stringify(v);
const env = { ...process.env, JWT_SECRET: 'demo-secret-demo-secret' };

function startServer(label) {
  const proc = spawn('node', ['server.js'], { env: { ...env, PORT: PORT[label] } });
  proc.stderr.on('data', (d) => process.stderr.write(d));
  const ready = new Promise((resolve) =>
    proc.stdout.on('data', (d) => {
      for (const line of d.toString().trim().split('\n')) {
        console.log(`      [${label}] ${line.replace(/^\[server :\d+\] /, '')}`);
        if (line.includes('ready')) resolve();
      }
    }),
  );
  return { proc, ready };
}

const servers = { A: startServer('A'), B: startServer('B') };
await Promise.all([servers.A.ready, servers.B.ready]);

const heardBy = { alice: [], bob: [], carol: [] };

async function join(name, label) {
  const url = `http://localhost:${PORT[label]}`;
  const res = await fetch(`${url}/login`, { method: 'POST', body: JSON.stringify({ username: name, password: `pw-${name}` }) });
  const { token } = await res.json();
  const socket = io(url, { auth: { token }, reconnection: false });
  await new Promise((r) => socket.on('connect', r));
  socket.onAny((event, data) => {
    heardBy[name].push(event);
    console.log(`  ${name.padEnd(5)} ← ${event} ${show(data)}`);
  });
  console.log(`  ${name} is connected to server ${label}`);
  return socket;
}

async function send(name, socket, event, data) {
  console.log(`  ${name.padEnd(5)} → ${event} ${show(data)}`);
  const reply = await socket.timeout(1000).emitWithAck(event, data);
  console.log(`  ${name.padEnd(5)} ✓ reply ${show(reply)}`);
  await sleep(200);
  return reply;
}

const step = (n, title) => console.log(`\n── ${n}. ${title} ──`);

try {
  step(0, 'Connect: alice and carol on server A, bob on server B');
  const alice = await join('alice', 'A');
  const carol = await join('carol', 'A');
  const bob = await join('bob', 'B');

  step(1, 'Alice (server A) places an order. Bob (server B) must be told');
  const { orderId } = await send('alice', alice, 'order:place', { items: '2 pizzas' });

  step(2, 'Bob (server B) joins the order and accepts it. Alice (server A) must be told');
  await send('bob', bob, 'order:join', orderId);
  await send('bob', bob, 'order:setStatus', { orderId, status: 'accepted' });

  step(3, 'Chat across servers');
  await send('alice', alice, 'order:message', { orderId, text: 'How long?' });
  await send('bob', bob, 'order:message', { orderId, text: '10 minutes' });

  step(4, 'Bob drives and delivers');
  await send('bob', bob, 'driver:location', { orderId, lat: 12.91, lng: 77.6 });
  await send('bob', bob, 'order:setStatus', { orderId, status: 'delivered' });

  step(5, 'Carol (server A, same server as alice) tries to snoop');
  await send('carol', carol, 'order:join', orderId);

  console.log('\n── Summary ──');
  for (const [n, evs] of Object.entries(heardBy)) console.log(`  ${n.padEnd(5)} received ${evs.length} events`);

  // checks: events crossed servers in both directions, and carol heard nothing
  assert.ok(heardBy.bob.includes('order:new'), 'bob (server B) heard alice\'s order from server A');
  assert.ok(heardBy.alice.includes('driver:moved'), 'alice (server A) heard bob\'s location from server B');
  assert.ok(heardBy.alice.filter((e) => e === 'notification').length === 2, 'alice got both status notifications');
  assert.equal(heardBy.carol.length, 0, 'carol, on the same server as alice, heard nothing');
  console.log('\nall checks passed');
} finally {
  servers.A.proc.kill();
  servers.B.proc.kill();
  setTimeout(() => process.exit(process.exitCode ?? 0), 100);
}
