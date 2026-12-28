import './ns.js';
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';

test('a service process stops cleanly once even when it gets SIGINT and SIGTERM together (Ctrl+C reaches it twice)', async () => {
  const child = spawn(process.execPath, ['test/fixtures/stop-once.js'], { cwd: new URL('..', import.meta.url).pathname, stdio: ['ignore', 'pipe', 'pipe'] });
  let err = '';
  child.stderr.on('data', (d) => { err += d; });
  const exited = new Promise((resolve) => child.on('exit', (code) => resolve(code)));
  await new Promise((r) => setTimeout(r, 500)); // let it start
  child.kill('SIGINT');
  child.kill('SIGTERM');
  assert.equal(await exited, 0, err);
  assert.equal(err, '');
});
