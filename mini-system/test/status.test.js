import { test } from 'node:test';
import assert from 'node:assert/strict';

const { nextStatus } = await import('../api/status.js');

test('forward messages move the status forward', () => {
  assert.equal(nextStatus('PENDING', 'seats.held'), 'SEATS HELD');
  assert.equal(nextStatus('SEATS HELD', 'payment.succeeded'), 'PAID');
  assert.equal(nextStatus('PAID', 'booking.confirmed'), 'CONFIRMED');
});

test('an undo command means CANCELLING, and the terminal events end it', () => {
  for (const cmd of ['tickets.void', 'payments.refund', 'seats.release']) assert.equal(nextStatus('PAID', cmd), 'CANCELLING');
  assert.equal(nextStatus('CANCELLING', 'booking.cancelled'), 'CANCELLED');
  assert.equal(nextStatus('PENDING', 'booking.rejected'), 'REJECTED');
});

test('messages that say nothing about the status leave it alone', () => {
  for (const type of ['booking.requested', 'seats.hold', 'payments.charge', 'tickets.issue', 'ticket.issued', 'payment.failed', 'seats.rejected', 'whatever']) {
    assert.equal(nextStatus('PAID', type), 'PAID', type);
  }
});

test('a finished booking never changes again', () => {
  for (const done of ['CONFIRMED', 'CANCELLED', 'REJECTED']) {
    for (const type of ['seats.held', 'payments.refund', 'booking.cancelled', 'booking.confirmed']) assert.equal(nextStatus(done, type), done);
  }
});

test('once a booking is CANCELLING, late forward replies cannot move it forward again', () => {
  for (const type of ['seats.held', 'payment.succeeded', 'booking.confirmed']) assert.equal(nextStatus('CANCELLING', type), 'CANCELLING', type);
  assert.equal(nextStatus('CANCELLING', 'tickets.void'), 'CANCELLING');
  assert.equal(nextStatus('CANCELLING', 'booking.cancelled'), 'CANCELLED');
  assert.equal(nextStatus('CANCELLING', 'booking.rejected'), 'REJECTED');
});
