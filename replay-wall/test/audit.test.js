import './env.js';
import test from 'node:test';
import assert from 'node:assert/strict';
import { auditEvents } from '../audit.js';

const entry = (id, eventId) => ({ id: `${id}-0`, event: { eventId } });
const manifest = { bots: { b0: 3, b1: 2 } }; // b0 sent b0:1..3, b1 sent b1:1..2

test('a complete, ordered log is clean', () => {
  const log = [entry(1, 'b0:1'), entry(2, 'b1:1'), entry(3, 'b0:2'), entry(4, 'b0:3'), entry(5, 'b1:2')];
  const r = auditEvents(log, manifest);
  assert.deepEqual([r.lost, r.duplicated, r.outOfOrder, r.unexpected], [0, 0, 0, 0]);
  assert.equal(r.ok, true);
  assert.equal(r.total, 5);
});

test('an event that was sent but is not in the log is reported as lost', () => {
  const log = [entry(1, 'b0:1'), entry(2, 'b0:3'), entry(3, 'b1:1'), entry(4, 'b1:2')];
  const r = auditEvents(log, manifest);
  assert.equal(r.lost, 1);
  assert.deepEqual(r.lostSample, ['b0:2']);
  assert.equal(r.ok, false);
});

test('an event id that appears twice is reported as duplicated', () => {
  const log = [entry(1, 'b0:1'), entry(2, 'b0:2'), entry(3, 'b0:2'), entry(4, 'b0:3'), entry(5, 'b1:1'), entry(6, 'b1:2')];
  const r = auditEvents(log, manifest);
  assert.equal(r.duplicated, 1);
  assert.equal(r.ok, false);
});

test('events of one bot in the wrong order are reported as out of order', () => {
  const log = [entry(1, 'b0:2'), entry(2, 'b0:1'), entry(3, 'b0:3'), entry(4, 'b1:1'), entry(5, 'b1:2')];
  const r = auditEvents(log, manifest);
  assert.equal(r.outOfOrder, 1);
  assert.equal(r.ok, false);
});

test('an event nobody sent is reported as unexpected', () => {
  const log = [entry(1, 'b0:1'), entry(2, 'b0:2'), entry(3, 'b0:3'), entry(4, 'b1:1'), entry(5, 'b1:2'), entry(6, 'ghost:1')];
  const r = auditEvents(log, manifest);
  assert.equal(r.unexpected, 1);
  assert.equal(r.ok, false);
});
