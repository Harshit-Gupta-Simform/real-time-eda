// SEATS: obeys seats.hold / seats.release, replies seats.held | seats.rejected | seats.released. It knows nothing about the booking flow.
// holds.status: HELD | RELEASED | REJECTED. A RELEASED row for a booking that never held anything is a tombstone: a hold arriving late changes nothing.
import { EVENT_ID, TOTAL_SEATS } from '../shared/config.js';
import { openDb } from '../shared/db.js';
import { startService } from '../shared/lanes.js';
import { runIfMain } from '../shared/run.js';

const DDL = `
  CREATE TABLE IF NOT EXISTS inventory (event_id text PRIMARY KEY, available int NOT NULL CHECK (available >= 0));
  CREATE TABLE IF NOT EXISTS holds (booking_id text PRIMARY KEY, seats int NOT NULL, status text NOT NULL);`;

const row = async (c, sql, args) => (await c.query(sql, args)).rows[0];

export async function start({ copy = 'A' } = {}) {
  const db = await openDb('seats', DDL);
  // every change of the seat count is announced, so the API can show "seats left" live
  const announce = async (c, emit) => emit('seats.changed', EVENT_ID, { available: (await row(c, 'SELECT available FROM inventory WHERE event_id = $1', [EVENT_ID])).available });
  await db.tx(async (c, emit) => {
    const seeded = await c.query('INSERT INTO inventory VALUES ($1, $2) ON CONFLICT DO NOTHING', [EVENT_ID, TOTAL_SEATS]);
    if (seeded.rowCount) await announce(c, emit);
  });

  const handlers = {
    'seats.reset': async (c, emit) => { // demo only: every seat back. Old holds are marked RELEASED so a late release of one cannot add seats beyond the total.
      await c.query(`UPDATE holds SET status = 'RELEASED' WHERE status = 'HELD'`);
      await c.query('UPDATE inventory SET available = $1 WHERE event_id = $2', [TOTAL_SEATS, EVENT_ID]);
      await announce(c, emit);
    },
    'seats.hold': async (c, emit, d) => {
      if (await row(c, 'SELECT 1 FROM holds WHERE booking_id = $1', [d.bookingId])) return; // already decided (maybe released first)
      const ok = await row(c, 'UPDATE inventory SET available = available - $1 WHERE event_id = $2 AND available >= $1 RETURNING available', [d.seats, EVENT_ID]);
      if (!ok) {
        await c.query(`INSERT INTO holds VALUES ($1, $2, 'REJECTED')`, [d.bookingId, d.seats]);
        return emit('seats.rejected', d.bookingId, { bookingId: d.bookingId, reason: 'sold out' });
      }
      await c.query(`INSERT INTO holds VALUES ($1, $2, 'HELD')`, [d.bookingId, d.seats]);
      await emit('seats.held', d.bookingId, { bookingId: d.bookingId });
      await announce(c, emit);
    },
    'seats.release': async (c, emit, d) => {
      const held = await row(c, `UPDATE holds SET status = 'RELEASED' WHERE booking_id = $1 AND status = 'HELD' RETURNING seats`, [d.bookingId]);
      if (held) {
        await c.query('UPDATE inventory SET available = available + $1 WHERE event_id = $2', [held.seats, EVENT_ID]);
        await announce(c, emit);
      } else {
        await c.query(`INSERT INTO holds VALUES ($1, 0, 'RELEASED') ON CONFLICT DO NOTHING`, [d.bookingId]); // nothing held yet: never hold later
      }
      await emit('seats.released', d.bookingId, { bookingId: d.bookingId }); // always replies, so the orchestrator can move on
    },
  };

  const service = await startService({ name: 'seats', copy, db, prefer: [0, 1, 2, 3], handlers });
  return {
    db,
    owned: service.owned,
    stop: async () => { await service.stop(); await db.close(); },
    crash: async () => { await service.crash(); await db.close(); },
  };
}

runIfMain(import.meta.url, () => start({ copy: process.env.COPY }));
