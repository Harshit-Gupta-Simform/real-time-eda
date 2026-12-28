// TICKETS: obeys tickets.issue / tickets.void, replies ticket.issued | ticket.failed | ticket.voided.
// tickets.status: ISSUED | VOIDED | FAILED | CANCELLED (CANCELLED = void arrived before issue: a tombstone).
import { openDb } from '../shared/db.js';
import { startService } from '../shared/lanes.js';
import { runIfMain } from '../shared/run.js';

const DDL = 'CREATE TABLE IF NOT EXISTS tickets (booking_id text PRIMARY KEY, status text NOT NULL);';

const row = async (c, sql, args) => (await c.query(sql, args)).rows[0];

export async function start({ copy = 'A' } = {}) {
  const db = await openDb('tickets', DDL);
  const handlers = {
    'tickets.issue': async (c, emit, d) => {
      if (await row(c, 'SELECT 1 FROM tickets WHERE booking_id = $1', [d.bookingId])) return; // already decided (maybe voided first)
      if (d.simulate?.ticketsDown) throw new Error('tickets service unavailable'); // a technical failure: retried, then dead-lettered
      if (d.simulate?.ticketFails) {
        await c.query(`INSERT INTO tickets VALUES ($1, 'FAILED')`, [d.bookingId]);
        return emit('ticket.failed', d.bookingId, { bookingId: d.bookingId, reason: 'ticket printer jammed' }); // a business failure: a reply
      }
      await c.query(`INSERT INTO tickets VALUES ($1, 'ISSUED')`, [d.bookingId]);
      await emit('ticket.issued', d.bookingId, { bookingId: d.bookingId });
    },
    'tickets.void': async (c, emit, d) => {
      const t = await row(c, 'SELECT status FROM tickets WHERE booking_id = $1', [d.bookingId]);
      if (!t) await c.query(`INSERT INTO tickets VALUES ($1, 'CANCELLED')`, [d.bookingId]);
      else if (t.status === 'ISSUED') await c.query(`UPDATE tickets SET status = 'VOIDED' WHERE booking_id = $1`, [d.bookingId]);
      await emit('ticket.voided', d.bookingId, { bookingId: d.bookingId });
    },
  };

  const service = await startService({ name: 'tickets', copy, db, prefer: [0, 1, 2, 3], handlers });
  return {
    db,
    owned: service.owned,
    stop: async () => { await service.stop(); await db.close(); },
    crash: async () => { await service.crash(); await db.close(); },
  };
}

runIfMain(import.meta.url, () => start({ copy: process.env.COPY }));
