import './env.js';
import test from 'node:test';
import assert from 'node:assert/strict';
import { WallState } from '../public/wallstate.js';

const SIZE = 4;
const batch = (prev, upTo, ...px) => ({ prev, upTo, px });
const loaded = (appliedId = '5-0', bytes = new Uint8Array(SIZE * SIZE)) => { const s = new WallState(SIZE); s.beginLoad(); s.finishLoad(bytes, appliedId); return s; };

test('a batch that follows the canvas is applied and moves the position', () => {
  const s = loaded('5-0');
  assert.equal(s.push(batch('5-0', '7-1', 1, 0, 9, 2, 3, 4)), 'applied');
  assert.equal(s.canvas[1], 9);
  assert.equal(s.canvas[3 * SIZE + 2], 4);
  assert.equal(s.appliedId, '7-1');
});

test('a batch the canvas already contains is ignored', () => {
  const s = loaded('9-0');
  assert.equal(s.push(batch('5-0', '9-0', 0, 0, 7)), 'old');
  assert.equal(s.canvas[0], 0);
});

test('a batch that overlaps the canvas is applied (replaying events already applied gives the same canvas)', () => {
  const s = loaded('6-0');
  s.canvas[0] = 3; // pixel 0 was painted by an event inside the overlap and later again
  assert.equal(s.push(batch('5-0', '8-0', 0, 0, 1, 0, 0, 3)), 'applied');
  assert.equal(s.canvas[0], 3); // the last write in the batch wins, as in the log
  assert.equal(s.appliedId, '8-0');
});

test('a batch that starts after the canvas position means missed events: gap, nothing applied', () => {
  const s = loaded('5-0');
  assert.equal(s.push(batch('6-0', '9-0', 0, 0, 7)), 'gap');
  assert.equal(s.canvas[0], 0);
  assert.equal(s.appliedId, '5-0');
  assert.equal(s.stale, true);
});

test('batches that arrive while the canvas is loading are kept and applied after it', () => {
  const s = new WallState(SIZE);
  s.beginLoad();
  assert.equal(s.push(batch('3-0', '4-0', 0, 0, 1)), 'queued'); // older than what the load will return
  assert.equal(s.push(batch('5-0', '6-0', 1, 0, 2)), 'queued');
  s.finishLoad(new Uint8Array(SIZE * SIZE), '5-0');
  assert.equal(s.canvas[0], 0); // the old batch was ignored
  assert.equal(s.canvas[1], 2);
  assert.equal(s.appliedId, '6-0');
  assert.equal(s.stale, false);
});

test('a finished load clears the stale flag; a queued batch with a gap makes it stale again', () => {
  const s = loaded('5-0');
  s.push(batch('8-0', '9-0', 0, 0, 1));
  assert.equal(s.stale, true);
  s.beginLoad();
  s.push(batch('9-0', '10-0', 0, 0, 1));
  s.finishLoad(new Uint8Array(SIZE * SIZE), '6-0'); // the projector is still behind
  assert.equal(s.stale, true);
});

test('compares ids as numbers, not as text', () => {
  const s = loaded('9-0');
  assert.equal(s.push(batch('9-0', '10-0', 0, 0, 5)), 'applied'); // "10-0" is after "9-0" although it sorts before as text
});

test('a canvas shorter than full size (Redis stores up to the last painted pixel) is padded', () => {
  const s = loaded('1-0', new Uint8Array([1, 2]));
  assert.equal(s.canvas.length, SIZE * SIZE);
  assert.equal(s.canvas[1], 2);
});
