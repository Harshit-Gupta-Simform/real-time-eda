// Self-check: starts the server, then tries to break it. Run: node test.js
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { io } from 'socket.io-client';

const PORT = 8092;
const URL = `http://localhost:${PORT}`;
const server = spawn('node', ['server.js'], { env: { ...process.env, PORT, JWT_SECRET: 'test-secret-test-secret' } });
await new Promise((r) => server.stdout.once('data', r));

const login = async (u, p = `pw-${u}`) => {
  const res = await fetch(`${URL}/login`, { method: 'POST', body: JSON.stringify({ username: u, password: p }) });
  return res.ok ? (await res.json()).token : null;
};
const connect = (token) =>
  new Promise((resolve, reject) => {
    const s = io(URL, { auth: { token }, reconnection: false });
    s.on('connect', () => resolve(s));
    s.on('connect_error', reject);
  });
const ask = (s, ev, data) => s.timeout(1000).emitWithAck(ev, data);
const heard = (s, ev) => new Promise((r) => { // resolves with the event, or null if nothing arrives
  const t = setTimeout(() => r(null), 300);
  s.once(ev, (d) => { clearTimeout(t); r(d); });
});

try {
  // authentication
  assert.equal(await login('alice', 'wrong'), null, 'wrong password rejected');
  await assert.rejects(connect(undefined), /unauthorized/, 'no token rejected');
  await assert.rejects(connect('garbage'), /unauthorized/, 'fake token rejected');

  const alice = await connect(await login('alice')); // customer of order 99
  const bob = await connect(await login('bob')); //     driver of orders 99 and 100
  const carol = await connect(await login('carol')); // customer of order 100 only

  // authorization: who may join which room
  assert.deepEqual(await ask(alice, 'order:join', '99'), { ok: true, status: 'placed' });
  assert.deepEqual(await ask(bob, 'order:join', '99'), { ok: true, status: 'placed' });
  assert.deepEqual(await ask(carol, 'order:join', '99'), { error: 'forbidden' }, "carol can't join alice's order");
  assert.deepEqual(await ask(carol, 'order:join', '12345'), { error: 'forbidden' }, 'same answer for unknown order');
  assert.deepEqual(await ask(carol, 'order:join', '100'), { ok: true, status: 'placed' });

  // privacy: room message reaches participants only
  let [toBob, toCarol] = [heard(bob, 'order:message'), heard(carol, 'order:message')];
  await ask(alice, 'order:message', { orderId: '99', text: 'hi' });
  assert.equal((await toBob).text, 'hi');
  assert.equal(await toCarol, null, 'carol must not see order 99 chat');
  assert.deepEqual(await ask(carol, 'order:message', { orderId: '99', text: 'spy' }), { error: 'forbidden' });

  // role checks: customers can't do driver things
  assert.deepEqual(await ask(alice, 'driver:location', { orderId: '99', lat: 1, lng: 2 }), { error: 'forbidden' });
  assert.deepEqual(await ask(alice, 'order:setStatus', { orderId: '99', status: 'delivered' }), { error: 'forbidden' });

  // event flow: driver -> bus -> right room only
  let [aliceMoved, carolMoved] = [heard(alice, 'driver:moved'), heard(carol, 'driver:moved')];
  assert.deepEqual(await ask(bob, 'driver:location', { orderId: '99', lat: 12.9, lng: 77.5 }), { ok: true });
  assert.equal((await aliceMoved).lat, 12.9);
  assert.equal(await carolMoved, null);

  // event flow: status change -> room event + private notification to the customer
  const [aliceStatus, aliceNote, carolNote] = [heard(alice, 'order:status'), heard(alice, 'notification'), heard(carol, 'notification')];
  await ask(bob, 'order:setStatus', { orderId: '99', status: 'picked_up' });
  assert.equal((await aliceStatus).status, 'picked_up');
  assert.match((await aliceNote).text, /picked_up/);
  assert.equal(await carolNote, null);

  // bad input doesn't crash the server
  assert.deepEqual(await ask(bob, 'order:setStatus', null), { error: 'forbidden' });
  assert.deepEqual(await ask(bob, 'order:setStatus', { orderId: '99', status: 'hacked' }), { error: 'bad input' });

  console.log('all checks passed');
} finally {
  server.kill();
  setTimeout(() => process.exit(process.exitCode ?? 0), 100);
}
