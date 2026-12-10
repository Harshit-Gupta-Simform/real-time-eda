// The ORCHESTRATOR: the ONLY place that knows the booking flow. Seats, Payments and Tickets just obey commands and send replies.
//
//   FLOW (one list)   seats.hold → payments.charge → tickets.issue → booking.confirmed
//   UNDO (same list)  undo whatever MAY be done, newest first: tickets.void → payments.refund → seats.release
//
// The saga's progress is ONE row in `sagas`. Its `stack` lists the steps that MAY be done (command sent, not yet undone).
// Undo = pop the stack one step at a time. A step still in flight counts as "maybe done", so it is undone too.
import { SAGA_DEADLINE_MS } from '../shared/config.js';
import { openDb } from '../shared/db.js';
import { startService } from '../shared/lanes.js';
import { runIfMain } from '../shared/run.js';

const DDL = `CREATE TABLE IF NOT EXISTS sagas (id text PRIMARY KEY, status text NOT NULL, stack text[] NOT NULL, reason text, request jsonb NOT NULL, deadline timestamptz NOT NULL);`;

const FLOW = [ // the whole workflow, in order, with its undo. Adding a step = adding one line here.
  { step: 'seats', do: 'seats.hold', undo: 'seats.release' },
  { step: 'payment', do: 'payments.charge', undo: 'payments.refund' },
  { step: 'ticket', do: 'tickets.issue', undo: 'tickets.void' },
];
const REPLIES = { // which reply means what, for which step
  'seats.held': ['seats', 'ok'], 'seats.rejected': ['seats', 'fail'], 'seats.released': ['seats', 'undone'],
  'payment.succeeded': ['payment', 'ok'], 'payment.failed': ['payment', 'fail'], 'payment.refunded': ['payment', 'undone'],
  'ticket.issued': ['ticket', 'ok'], 'ticket.failed': ['ticket', 'fail'], 'ticket.voided': ['ticket', 'undone'],
};
const stepOf = (name) => FLOW.find((f) => f.step === name);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const row = async (c, sql, args) => (await c.query(sql, args)).rows[0];

export async function start({ copy = 'A', deadlineMs = SAGA_DEADLINE_MS } = {}) {
  const db = await openDb('orchestrator', DDL);

  // a customer asked for a booking: save the saga and send its first command (one transaction, via the outbox)
  const onRequested = async (c, emit, d) => {
    const request = { seats: d.seats, amount: d.amount, simulate: d.simulate ?? {} };
    const created = await c.query(
      `INSERT INTO sagas (id, status, stack, request, deadline) VALUES ($1, 'RUNNING', $2::text[], $3, now() + $4 * interval '1 millisecond') ON CONFLICT DO NOTHING`,
      [d.bookingId, [FLOW[0].step], JSON.stringify(request), deadlineMs]);
    if (created.rowCount) await emit(FLOW[0].do, d.bookingId, { bookingId: d.bookingId, ...request });
  };

  const onReply = (type) => async (c, emit, d) => {
    const [stepName, kind] = REPLIES[type];
    // FOR UPDATE: the saga row is the referee. The timeout sweep and a reply can never change it at the same time.
    const s = await row(c, 'SELECT id, status, stack, reason, request FROM sagas WHERE id = $1 FOR UPDATE', [d.bookingId]);
    if (!s) return;
    const stack = [...s.stack];
    const save = (status, reason) => c.query('UPDATE sagas SET status = $2, stack = $3::text[], reason = COALESCE($4, reason) WHERE id = $1', [s.id, status, stack, reason ?? null]);
    const send = (cmd) => emit(cmd, s.id, { bookingId: s.id, ...s.request });
    const startUndo = async (reason) => { // undo the newest maybe-done step first
      await save('COMPENSATING', reason);
      await send(stepOf(stack.at(-1)).undo);
    };

    if (s.status === 'RUNNING') {
      if (stack.at(-1) !== stepName || kind === 'undone') return; // a stale or repeated reply
      if (kind === 'ok') {
        const next = FLOW[FLOW.findIndex((f) => f.step === stepName) + 1];
        if (next) {
          stack.push(next.step);
          await save('RUNNING');
          return send(next.do);
        }
        await save('COMPLETED');
        return emit('booking.confirmed', s.id, { bookingId: s.id });
      }
      stack.pop(); // the step failed, so it did NOT happen: nothing to undo for it
      if (!stack.length) {
        await save('REJECTED', d.reason);
        return emit('booking.rejected', s.id, { bookingId: s.id, reason: d.reason });
      }
      return startUndo(d.reason);
    }
    if (s.status === 'COMPENSATING') {
      if (kind !== 'undone' || stack.at(-1) !== stepName) return; // being cancelled: late forward replies are ignored
      stack.pop();
      if (stack.length) return startUndo();
      await save('CANCELLED');
      return emit('booking.cancelled', s.id, { bookingId: s.id, reason: s.reason });
    }
    // COMPLETED / REJECTED / CANCELLED: finished, nothing to do
  };

  // timeout watcher: a saga stuck RUNNING past its deadline starts undoing. SKIP LOCKED: if a reply is mid-update, it wins and we look again later.
  const sweep = () => db.tx(async (c, emit) => {
    const { rows } = await c.query(`SELECT id, stack, request FROM sagas WHERE status = 'RUNNING' AND deadline < now() FOR UPDATE SKIP LOCKED`);
    for (const r of rows) {
      await c.query(`UPDATE sagas SET status = 'COMPENSATING', reason = 'timed out' WHERE id = $1`, [r.id]);
      await emit(stepOf(r.stack.at(-1)).undo, r.id, { bookingId: r.id, ...r.request });
    }
  });

  const handlers = { 'booking.requested': onRequested, ...Object.fromEntries(Object.keys(REPLIES).map((t) => [t, onReply(t)])) };
  const service = await startService({ name: 'orchestrator', copy, db, prefer: [0, 1, 2, 3], handlers });

  let running = true;
  const timer = (async () => {
    while (running) {
      try { await sweep(); } catch (err) { if (running) console.log(`  orchestrator   timeout sweep failed: ${err.message}`); }
      await sleep(100);
    }
  })();
  const halt = async () => { running = false; await timer; };
  return {
    db,
    owned: service.owned,
    stop: async () => { await halt(); await service.stop(); await db.close(); },
    crash: async () => { await halt(); await service.crash(); await db.close(); },
  };
}

runIfMain(import.meta.url, () => start({ copy: process.env.COPY }));
