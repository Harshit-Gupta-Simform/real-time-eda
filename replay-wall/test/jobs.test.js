import './env.js';
import test, { after, before, beforeEach } from 'node:test';
import assert from 'node:assert/strict';
import { key, SIZE } from '../config.js';
import { connect, clearNamespace } from '../redis.js';
import { listSnapshots } from '../snapshot.js';
import { startJobs, parseFail } from '../jobs.js';

let redis;
before(async () => { redis = await connect(); });
after(async () => { await clearNamespace(redis); await redis.quit(); });
beforeEach(async () => { await clearNamespace(redis); });

const until = async (fn) => { for (let i = 0; i < 400; i++) { const v = await fn(); if (v) return v; await new Promise((r) => setTimeout(r, 25)); } throw new Error('timed out'); };
const history = async () => (await redis.lRange(key.jobHistory, 0, -1)).map((s) => JSON.parse(s)).reverse(); // oldest first
const paint = async (id, color) => { await redis.setRange(key.canvas, 0, String.fromCharCode(color)); await redis.set(key.applied, id); };
const withJobs = async (opts, fn) => {
  const jobs = await startJobs({ every: null, backoffMs: 50, ...opts });
  try { return await fn(jobs); } finally { await jobs.stop(); }
};

test('the snapshot job saves the canvas and the frame job renders it as a PNG', async () => {
  await paint('1000-0', 3);
  await withJobs({}, async ({ run }) => {
    await run('snapshot');
    await until(async () => (await listSnapshots(redis)).length === 1);
    await run('frame');
    const png = await until(() => redis.hGet(key.frames, '1000-0'));
    const bytes = Buffer.from(png, 'base64');
    assert.equal(bytes.subarray(1, 4).toString(), 'PNG');
    assert.equal(bytes.readUInt32BE(16), SIZE);
  });
});

test('only the newest snapshots are kept, with their frames', async () => {
  await withJobs({ keep: 2 }, async ({ run }) => {
    for (const id of ['1000-0', '2000-0', '3000-0']) {
      await paint(id, 3);
      await run('snapshot');
      await until(async () => (await listSnapshots(redis)).at(-1)?.id === id);
      await run('frame');
      await until(() => redis.hExists(key.frames, id));
    }
    await until(async () => (await listSnapshots(redis)).length === 2);
    assert.deepEqual((await listSnapshots(redis)).map((s) => s.id), ['2000-0', '3000-0']);
    assert.equal(await redis.exists(`${key.snapshotPrefix}1000-0`), 0);
    assert.equal(await redis.hExists(key.frames, '1000-0'), 0);
  });
});

test('the moderation job flags a painter who floods, and leaves the canvas alone', async () => {
  const add = (who, n) => redis.xAdd(key.stream, '*', { e: JSON.stringify({ type: 'PixelPlaced', v: 1, eventId: `${who}:${n}`, ts: Date.now(), x: 1, y: 1, color: 2 }) });
  for (let i = 1; i <= 6; i++) await add('flood', i);
  await add('calm', 1);
  await withJobs({ floodLimit: 5 }, async ({ run }) => {
    await run('moderation');
    await until(() => redis.hExists(key.flags, 'flood'));
    assert.equal(await redis.hExists(key.flags, 'calm'), 0);
    assert.equal(await redis.exists(key.canvas), 0);
  });
});

test('a job told to fail twice is retried with growing delays and then succeeds', async () => {
  await withJobs({ attempts: 4, fail: { moderation: 2 } }, async ({ run }) => {
    await run('moderation');
    const runs = await until(async () => { const h = await history(); return h.at(-1)?.ok && h; });
    assert.deepEqual(runs.map((r) => [r.attempt, r.ok, r.retryInMs]), [[1, false, 50], [2, false, 100], [3, true, null]]);
  });
});

test('a job told to fail every time ends in the failed list', async () => {
  await withJobs({ attempts: 3, fail: { moderation: 'always' } }, async ({ run, queue }) => {
    await run('moderation');
    const failed = await until(async () => { const f = await queue.getFailed(); return f.length && f; });
    assert.equal(failed[0].attemptsMade, 3);
    assert.equal((await history()).at(-1).retryInMs, null);
  });
});

test('with an interval the jobs run again and again', async () => {
  await paint('1000-0', 3);
  await withJobs({ every: { snapshot: 100 } }, async () => {
    await until(async () => (await history()).filter((r) => r.job === 'snapshot' && r.ok).length >= 3);
  });
});

test('parseFail reads the failure setting and rejects a wrong one', () => {
  assert.deepEqual(parseFail('snapshot:2, moderation:always'), { snapshot: 2, moderation: 'always' });
  assert.deepEqual(parseFail(undefined), {});
  assert.throws(() => parseFail('nosuchjob:1'), /RW_FAIL/);
  assert.throws(() => parseFail('frame:x'), /RW_FAIL/);
});
