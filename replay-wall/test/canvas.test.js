import './env.js';
import test from 'node:test';
import assert from 'node:assert/strict';
import { SIZE } from '../config.js';
import { applyTo, compareIds, emptyCanvas, hashOf, offsetOf } from '../canvas.js';

test('applyTo puts the color at row y, column x', () => {
  const c = emptyCanvas();
  applyTo(c, { x: 3, y: 2, color: 7 });
  assert.equal(c[2 * SIZE + 3], 7);
  assert.equal(offsetOf(3, 2), 2 * SIZE + 3);
});

test('the last write to a pixel wins', () => {
  const c = emptyCanvas();
  applyTo(c, { x: 0, y: 0, color: 1 });
  applyTo(c, { x: 0, y: 0, color: 9 });
  assert.equal(c[0], 9);
});

test('hashOf is the same for equal canvases and differs when one pixel differs', () => {
  const a = emptyCanvas();
  const b = emptyCanvas();
  assert.equal(hashOf(a), hashOf(b));
  applyTo(b, { x: 511, y: 511, color: 1 });
  assert.notEqual(hashOf(a), hashOf(b));
});

test('compareIds orders stream ids by time, then counter, as numbers', () => {
  assert.equal(compareIds('9-0', '10-0'), -1);
  assert.equal(compareIds('10-2', '10-10'), -1);
  assert.equal(compareIds('10-1', '10-1'), 0);
  assert.equal(compareIds('11-0', '10-9'), 1);
});
