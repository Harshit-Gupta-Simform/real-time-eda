import './env.js';
import test, { after, before, beforeEach } from 'node:test';
import assert from 'node:assert/strict';
import { key } from '../config.js';
import { connect, clearNamespace } from '../redis.js';
import { loadCanvas } from '../canvas.js';
import { applyBatch } from '../projector.js';

let redis;
before(async () => { redis = await connect(); });
after(async () => { await clearNamespace(redis); await redis.quit(); });
beforeEach(() => clearNamespace(redis));

const msg = (id, x, y, color, extra = {}) => ({ id, message: { e: JSON.stringify({ type: 'PixelPlaced', v: 1, eventId: `m:${id.replace("-", "")}`, ts: 0, x, y, color, ...extra }) } });
const A = [msg('1000-0', 1, 1, 1), msg('1000-1', 1, 1, 2)];
const B = [msg('2000-0', 1, 1, 3)];

test('applyBatch applies a batch that starts at the canvas position and moves the position to its last id', async () => {
  const r = await applyBatch(redis, '0-0', A);
  assert.deepEqual([r.ok, r.applied, r.skipped, r.nextId], [true, 2, 0, '1000-1']);
  assert.equal(await redis.get(key.applied), '1000-1');
  assert.equal((await loadCanvas(redis))[512 + 1], 2);
});

test('a batch that was read earlier than the canvas position is refused and changes nothing', async () => {
  await applyBatch(redis, '0-0', A);
  await applyBatch(redis, '1000-1', B);
  const stale = await applyBatch(redis, '0-0', A); // a slow or second projector lands its old batch
  assert.equal(stale.ok, false);
  assert.equal((await loadCanvas(redis))[512 + 1], 3);
  assert.equal(await redis.get(key.applied), '2000-0');
  assert.equal(await redis.hGet(key.stats, 'applied'), '3');
  assert.equal((await applyBatch(redis, '9-9', A)).ok, false); // a position that does not exist is refused too
});

test('entries that cannot be used are skipped and counted, and the position still moves past them', async () => {
  const r = await applyBatch(redis, '0-0', [{ id: '1-0', message: { e: 'nope' } }, msg('1-1', 600, 0, 1), msg('1-2', 2, 2, 7)]);
  assert.deepEqual([r.ok, r.applied, r.skipped], [true, 1, 2]);
  assert.equal(await redis.get(key.applied), '1-2');
  assert.equal(await redis.hGet(key.stats, 'skipped'), '2');
});
