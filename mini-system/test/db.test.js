import { cleanup } from './ns.js'; // first: sets MINI_NS before config is loaded
import { test, after } from 'node:test';
import assert from 'node:assert/strict';

const { laneOf, LANES } = await import('../shared/config.js');
const { openDb } = await import('../shared/db.js');

const DDL = 'CREATE TABLE IF NOT EXISTS t (v int)';
const count = async (db, table) => (await db.pool.query(`SELECT count(*)::int AS n FROM ${table}`)).rows[0].n;

after(cleanup);

test('laneOf is stable and in range', () => {
  assert.equal(laneOf('b-1'), laneOf('b-1'));
  const lanes = new Set();
  for (let i = 0; i < 20; i++) {
    const l = laneOf(`b-${i}`);
    assert.ok(Number.isInteger(l) && l >= 0 && l < LANES);
    lanes.add(l);
  }
  assert.ok(lanes.size >= 2);
});

test('tx commits state and outbox row together', async () => {
  const db = await openDb('commit', DDL);
  await db.tx(async (c, emit) => {
    await c.query('INSERT INTO t VALUES (1)');
    await emit('x.y', 'k1', { a: 1 });
  });
  assert.equal(await count(db, 't'), 1);
  const { rows } = await db.pool.query('SELECT type, key, lane, data, published_at FROM outbox');
  assert.equal(rows.length, 1);
  assert.equal(rows[0].type, 'x.y');
  assert.equal(rows[0].key, 'k1');
  assert.equal(rows[0].lane, laneOf('k1'));
  assert.deepEqual(rows[0].data, { a: 1 });
  assert.equal(rows[0].published_at, null);
  await db.close();
});

test('tx rolls back state and outbox row together', async () => {
  const db = await openDb('rollback', DDL);
  await assert.rejects(
    db.tx(async (c, emit) => {
      await c.query('INSERT INTO t VALUES (1)');
      await emit('x.y', 'k1', { a: 1 });
      throw new Error('boom');
    }),
    /boom/,
  );
  assert.equal(await count(db, 't'), 0);
  assert.equal(await count(db, 'outbox'), 0);
  await db.close();
});

test('openDb is safe to call concurrently', async () => {
  const dbs = await Promise.all([1, 2, 3].map(() => openDb('same', DDL)));
  assert.equal(dbs.length, 3);
  await Promise.all(dbs.map((d) => d.close()));
});
