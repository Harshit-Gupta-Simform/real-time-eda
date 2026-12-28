import './env.js';
import test from 'node:test';
import assert from 'node:assert/strict';
import { startChecks } from '../ticker.js';

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

test('checks never overlap, stop() waits for the one still running, and none start after stop', async () => {
  let running = 0, maxRunning = 0, finished = 0;
  const run = async () => { running++; maxRunning = Math.max(maxRunning, running); await sleep(60); running--; finished++; return { ok: true }; };
  const t = startChecks({ everyMs: 10, run });
  await sleep(200);
  const results = await t.stop();
  assert.equal(maxRunning, 1);
  assert.equal(running, 0);
  assert.equal(results.length, finished);
  assert.ok(finished >= 2, `only ${finished} checks ran`);
  await sleep(100);
  assert.equal(finished, results.length);
});

test('a check that throws is recorded as not ok and the ticker keeps going', async () => {
  let calls = 0;
  const run = async () => { if (++calls === 1) throw new Error('boom'); return { ok: true }; };
  const t = startChecks({ everyMs: 10, run });
  await sleep(100);
  const results = await t.stop();
  assert.deepEqual(results[0], { ok: false, error: 'boom' });
  assert.ok(results.length >= 2 && results[1].ok);
});
