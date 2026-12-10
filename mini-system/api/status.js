// What a booking's status is after a message passed by. Pure.
const DONE = new Set(['CONFIRMED', 'CANCELLED', 'REJECTED']);
const UNDO_COMMANDS = new Set(['tickets.void', 'payments.refund', 'seats.release']);
const BY_TYPE = {
  'seats.held': 'SEATS HELD',
  'payment.succeeded': 'PAID',
  'booking.confirmed': 'CONFIRMED',
  'booking.cancelled': 'CANCELLED',
  'booking.rejected': 'REJECTED',
};

export function nextStatus(current, type) {
  if (DONE.has(current)) return current; // a finished booking never changes again
  if (UNDO_COMMANDS.has(type)) return 'CANCELLING';
  return BY_TYPE[type] ?? current;
}

export const isDone = (status) => DONE.has(status);
