import './ns.js';
import { test } from 'node:test';
import assert from 'node:assert/strict';

const { validateBooking } = await import('../api/booking.js');
const ok = (name, code) => ({ name, ...(code === undefined ? {} : { code }) });

test('an empty, missing or malformed attendees list is rejected', () => {
  for (const body of [{}, { attendees: [] }, { attendees: 'alice' }, null, 'x', { attendees: [null] }]) {
    const r = validateBooking(body, { demoMode: false });
    assert.equal(r.ok, false, JSON.stringify(body));
    assert.ok(r.errors.length > 0);
  }
});

test('more than 4 attendees is rejected', () => {
  const r = validateBooking({ attendees: [1, 2, 3, 4, 5].map((i) => ok(`p${i}`)) }, { demoMode: false });
  assert.equal(r.ok, false);
});

test('a name must be 1 to 50 characters after trimming', () => {
  assert.equal(validateBooking({ attendees: [ok('   ')] }, { demoMode: false }).ok, false);
  assert.equal(validateBooking({ attendees: [ok('x'.repeat(51))] }, { demoMode: false }).ok, false);
  assert.equal(validateBooking({ attendees: [{ name: 42 }] }, { demoMode: false }).ok, false);
  const r = validateBooking({ attendees: [ok('  Ann  ')] }, { demoMode: false });
  assert.equal(r.ok, true);
  assert.equal(r.attendees[0].name, 'Ann');
  assert.equal(validateBooking({ attendees: [ok('x'.repeat(50))] }, { demoMode: false }).ok, true);
});

test('an unknown discount code is rejected', () => {
  const r = validateBooking({ attendees: [ok('Ann', 'NOPE')] }, { demoMode: false });
  assert.equal(r.ok, false);
  assert.match(r.errors.join(' '), /NOPE/);
});

test('each attendee is priced on their own: SAVE10 9000, HALF 5000, no code 10000, total is the sum', () => {
  const r = validateBooking({ attendees: [ok('A', 'save10'), ok('B'), ok('C', 'HALF'), ok('D', '')] }, { demoMode: false });
  assert.equal(r.ok, true);
  assert.deepEqual(r.attendees.map((a) => a.priceCents), [9000, 10000, 5000, 10000]);
  assert.equal(r.attendees[0].code, 'SAVE10'); // stored in upper case
  assert.equal(r.attendees[1].code, undefined);
  assert.equal(r.totalCents, 34000);
});

test('simulate flags are kept only in demo mode and only when exactly true', () => {
  const body = { attendees: [ok('Ann')], simulate: { paymentDeclines: true, ticketFails: 'true', refundFails: 1, ticketsDown: false, killPaymentsCopy: true, bogus: true } };
  assert.deepEqual(validateBooking(body, { demoMode: true }).simulate, { paymentDeclines: true, killPaymentsCopy: true });
  assert.deepEqual(validateBooking(body, { demoMode: false }).simulate, {});
  assert.deepEqual(validateBooking({ attendees: [ok('Ann')], simulate: 'paymentDeclines' }, { demoMode: true }).simulate, {});
});
