import { cleanup } from './ns.js'; // first: sets MINI_NS before config is loaded
import { test, after } from 'node:test';
import assert from 'node:assert/strict';

const { start } = await import('../api/index.js');

const open = [];
const boot = async (opts) => {
  const api = await start({ port: 0, ...opts });
  open.push(api.stop);
  return { ...api, base: `http://127.0.0.1:${api.port}` };
};
after(async () => {
  for (const stop of open) await stop().catch(() => {});
  await cleanup();
});

const api = await boot({ demoMode: false });
const demo = await boot({ demoMode: true });

const post = (base, path, { token, key, body, raw } = {}) =>
  fetch(base + path, {
    method: 'POST',
    headers: { 'content-type': 'application/json', ...(token ? { authorization: `Bearer ${token}` } : {}), ...(key ? { 'idempotency-key': key } : {}) },
    body: raw ?? JSON.stringify(body ?? {}),
  });
const get = (base, path, token) => fetch(base + path, { headers: token ? { authorization: `Bearer ${token}` } : {} });
const login = async (base, user) => (await (await post(base, '/login', { body: { user } })).json()).token;
const count = async (a, table) => (await a.db.pool.query(`SELECT count(*)::int AS n FROM ${table}`)).rows[0].n;
const ann = { attendees: [{ name: 'Ann', code: 'SAVE10' }, { name: 'Bo' }] };

test('login: known user gets a token, unknown user or malformed body does not', async () => {
  const ok = await post(api.base, '/login', { body: { user: 'alice' } });
  assert.equal(ok.status, 200);
  const j = await ok.json();
  assert.equal(j.user, 'alice');
  assert.equal(typeof j.token, 'string');
  assert.equal((await post(api.base, '/login', { body: { user: 'mallory' } })).status, 401);
  assert.equal((await post(api.base, '/login', { body: {} })).status, 401);
  assert.equal((await post(api.base, '/login', { raw: '{nope' })).status, 400);
});

test('bookings need a valid token', async () => {
  assert.equal((await post(api.base, '/bookings', { key: 'k', body: ann })).status, 401);
  assert.equal((await post(api.base, '/bookings', { token: 'garbage', key: 'k', body: ann })).status, 401);
  assert.equal((await get(api.base, '/bookings')).status, 401);
});

test('malformed JSON answers 400 and a body over 10 KB answers 413', async () => {
  const token = await login(api.base, 'alice');
  assert.equal((await post(api.base, '/bookings', { token, key: 'bad-json', raw: '{nope' })).status, 400);
  assert.equal((await post(api.base, '/bookings', { token, key: 'too-big', raw: 'x'.repeat(10_500) })).status, 413);
  assert.equal((await post(api.base, '/login', { raw: 'x'.repeat(10_500) })).status, 413);
});

test('a missing or oversized Idempotency-Key answers 400', async () => {
  const token = await login(api.base, 'alice');
  assert.equal((await post(api.base, '/bookings', { token, body: ann })).status, 400);
  assert.equal((await post(api.base, '/bookings', { token, key: 'k'.repeat(101), body: ann })).status, 400);
});

test('invalid bookings answer 422 and create nothing', async () => {
  const token = await login(api.base, 'alice');
  const before = await count(api, 'bookings');
  const empty = await post(api.base, '/bookings', { token, key: 'v1', body: { attendees: [] } });
  assert.equal(empty.status, 422);
  assert.ok((await empty.json()).errors.length > 0);
  assert.equal((await post(api.base, '/bookings', { token, key: 'v2', body: { attendees: [{ name: 'Ann', code: 'NOPE' }] } })).status, 422);
  assert.equal(await count(api, 'bookings'), before);
});

test('a valid booking answers 202, is saved as PENDING and queues exactly one booking.requested', async () => {
  const token = await login(api.base, 'alice');
  const res = await post(api.base, '/bookings', { token, key: 'ok-1', body: ann });
  assert.equal(res.status, 202);
  const b = await res.json();
  assert.match(b.id, /^b-[0-9a-f]{8}$/);
  assert.equal(b.status, 'PENDING');
  assert.equal(b.totalCents, 19000); // 9000 with SAVE10 + 10000 without
  const [row] = (await api.db.pool.query('SELECT user_id, status, total_cents FROM bookings WHERE id = $1', [b.id])).rows;
  assert.deepEqual(row, { user_id: 'alice', status: 'PENDING', total_cents: 19000 });
  const { rows } = await api.db.pool.query(`SELECT type, key, data FROM outbox WHERE key = $1`, [b.id]);
  assert.equal(rows.length, 1);
  assert.equal(rows[0].type, 'booking.requested');
  assert.deepEqual(rows[0].data, { bookingId: b.id, userId: 'alice', seats: 2, amount: 19000, simulate: {} });
});

test('the same key and body again returns the same booking, the same key with another body is a conflict', async () => {
  const token = await login(api.base, 'alice');
  const first = await (await post(api.base, '/bookings', { token, key: 'dup-1', body: ann })).json();
  const again = await post(api.base, '/bookings', { token, key: 'dup-1', body: ann });
  assert.equal(again.status, 200);
  assert.equal((await again.json()).id, first.id);
  assert.equal((await api.db.pool.query('SELECT count(*)::int AS n FROM bookings WHERE idem_key = $1', ['dup-1'])).rows[0].n, 1);
  assert.equal((await api.db.pool.query('SELECT count(*)::int AS n FROM outbox WHERE key = $1', [first.id])).rows[0].n, 1);
  assert.equal((await post(api.base, '/bookings', { token, key: 'dup-1', body: { attendees: [{ name: 'Someone else' }] } })).status, 409);
});

test('two clicks at the same moment create one booking', async () => {
  const token = await login(api.base, 'alice');
  const [a, b] = await Promise.all([1, 2].map(() => post(api.base, '/bookings', { token, key: 'race-1', body: ann }).then((r) => r.json())));
  assert.equal(a.id, b.id);
});

test('an attendee name with HTML is stored exactly as given', async () => {
  const token = await login(api.base, 'alice');
  const name = '<img src=x onerror=alert(1)>';
  const { id } = await (await post(api.base, '/bookings', { token, key: 'xss-1', body: { attendees: [{ name }] } })).json();
  const b = await (await get(api.base, `/bookings/${id}`, token)).json();
  assert.equal(b.attendees[0].name, name);
});

test("another user's booking looks exactly like a missing one", async () => {
  const alice = await login(api.base, 'alice');
  const bob = await login(api.base, 'bob');
  const { id } = await (await post(api.base, '/bookings', { token: alice, key: 'own-1', body: ann })).json();
  const theirs = await get(api.base, `/bookings/${id}`, bob);
  const missing = await get(api.base, '/bookings/b-00000000', bob);
  assert.equal(theirs.status, 404);
  assert.equal(missing.status, 404);
  assert.equal(await theirs.text(), await missing.text());
  assert.equal((await get(api.base, `/bookings/${id}`, alice)).status, 200);
  const list = await (await get(api.base, '/bookings', bob)).json();
  assert.ok(!list.some((x) => x.id === id));
});

test('simulate flags are ignored when demo mode is off or when not exactly true', async () => {
  const flags = { paymentDeclines: true };
  const offToken = await login(api.base, 'alice');
  const off = await (await post(api.base, '/bookings', { token: offToken, key: 'sim-off', body: { ...ann, simulate: flags } })).json();
  assert.deepEqual((await api.db.pool.query('SELECT simulate FROM bookings WHERE id = $1', [off.id])).rows[0].simulate, {});

  const onToken = await login(demo.base, 'alice');
  const on = await (await post(demo.base, '/bookings', { token: onToken, key: 'sim-on', body: { ...ann, simulate: { ...flags, ticketFails: 'true', refundFails: 1 } } })).json();
  assert.deepEqual((await demo.db.pool.query('SELECT simulate FROM bookings WHERE id = $1', [on.id])).rows[0].simulate, flags);
});

test('GET /seats answers the total even before any count is known', async () => {
  const r = await get(api.base, '/seats');
  assert.equal(r.status, 200);
  assert.deepEqual(await r.json(), { available: null, total: 10, demo: false }); // `demo` tells the page whether to show the simulate box
  assert.equal((await (await get(demo.base, '/seats')).json()).demo, true);
});

test('demo-only routes do not exist when demo mode is off', async () => {
  const token = await login(api.base, 'alice');
  assert.equal((await post(api.base, '/demo/replay', { token })).status, 404);
  assert.equal((await post(api.base, '/demo/stop', { token, body: { service: 'tickets', seconds: 5 } })).status, 404);
  assert.equal((await post(api.base, '/demo/reset-seats', { token })).status, 404);
});

test('a JSON body that is not an object is a 400, never a 500', async () => {
  const token = await login(demo.base, 'alice');
  for (const raw of ['null', '[]', '"text"', '42']) {
    assert.equal((await post(demo.base, '/login', { raw })).status, 400, `login ${raw}`);
    assert.equal((await post(demo.base, '/bookings', { token, key: 'np-1', raw })).status, 400, `bookings ${raw}`);
    assert.equal((await post(demo.base, '/demo/stop', { token, raw })).status, 400, `stop ${raw}`);
  }
});

test('a body over the limit is a 413 even when it is huge', async () => {
  const token = await login(api.base, 'alice');
  assert.equal((await post(api.base, '/bookings', { token, key: 'huge-1', raw: 'x'.repeat(2_000_000) })).status, 413);
  assert.equal((await post(api.base, '/login', { raw: 'x'.repeat(2_000_000) })).status, 413);
});

test('POST /demo/replay checks its body like every other POST', async () => {
  const token = await login(demo.base, 'alice');
  assert.equal((await post(demo.base, '/demo/replay', { token, raw: '{nope' })).status, 400);
  assert.equal((await post(demo.base, '/demo/replay', { token, raw: 'x'.repeat(20_000) })).status, 413);
  assert.equal((await post(demo.base, '/demo/replay', { token })).status, 200);
});

test('POST /demo/reset-seats needs a login and is accepted in demo mode', async () => {
  assert.equal((await post(demo.base, '/demo/reset-seats', {})).status, 401);
  const token = await login(demo.base, 'alice');
  assert.equal((await post(demo.base, '/demo/reset-seats', { token, raw: '{nope' })).status, 400);
  assert.equal((await post(demo.base, '/demo/reset-seats', { token })).status, 202);
});
