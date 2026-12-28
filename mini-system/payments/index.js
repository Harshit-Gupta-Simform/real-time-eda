// PAYMENTS: obeys payments.charge / payments.refund, replies payment.succeeded | payment.failed | payment.refunded. Runs as two copies (A, B).
// charges.status: CHARGED | REFUNDED | FAILED | CANCELLED (CANCELLED = refund arrived before charge: a tombstone).
//
// The fake payment PROVIDER is an outside system. Its tables are written with autocommit through db.pool, OUTSIDE the handler's transaction:
// if this process dies after the provider took the money but before our own transaction commits, the provider still remembers.
// Both calls carry an idempotency key, so asking twice moves the money once.
import { faultKey } from '../shared/config.js';
import { openDb } from '../shared/db.js';
import { startService } from '../shared/lanes.js';
import { runIfMain } from '../shared/run.js';

const DDL = `
  CREATE TABLE IF NOT EXISTS charges (booking_id text PRIMARY KEY, amount int NOT NULL, status text NOT NULL);
  CREATE TABLE IF NOT EXISTS provider_charges (key text PRIMARY KEY, ok boolean NOT NULL, amount int NOT NULL, calls int NOT NULL DEFAULT 1);
  CREATE TABLE IF NOT EXISTS provider_refunds (key text PRIMARY KEY, amount int NOT NULL, calls int NOT NULL DEFAULT 1);`;

const row = async (c, sql, args) => (await c.query(sql, args)).rows[0];

export async function start({ copy = 'A' } = {}) {
  const db = await openDb('payments', DDL);

  // same key again = the saved answer of the first call, no second charge; `calls` counts how often we asked
  const providerCharge = async (key, amount, declines) =>
    row(db.pool, 'INSERT INTO provider_charges (key, ok, amount) VALUES ($1, $2, $3) ON CONFLICT (key) DO UPDATE SET calls = provider_charges.calls + 1 RETURNING ok', [key, !declines, amount]);
  const providerRefund = async (key, amount) =>
    db.pool.query('INSERT INTO provider_refunds (key, amount) VALUES ($1, $2) ON CONFLICT (key) DO UPDATE SET calls = provider_refunds.calls + 1', [key, amount]);

  const handlers = {
    'payments.charge': async (c, emit, d, msg, ctx) => {
      if (await row(c, 'SELECT 1 FROM charges WHERE booking_id = $1', [d.bookingId])) return; // already decided (maybe refunded first)
      const res = await providerCharge(`charge-${d.bookingId}`, d.amount, d.simulate?.paymentDeclines);
      if (!res.ok) {
        await c.query(`INSERT INTO charges VALUES ($1, $2, 'FAILED')`, [d.bookingId, d.amount]);
        return emit('payment.failed', d.bookingId, { bookingId: d.bookingId, reason: 'card declined' }); // a business failure: a reply
      }
      // simulate: the money moved, then this process dies before saving. Only the FIRST attempt dies (a marker in Redis), so the retry can finish.
      if (d.simulate?.killPaymentsCopy && (await ctx.redis.set(faultKey('kill', d.bookingId), '1', { NX: true }))) process.kill(process.pid, 'SIGKILL');
      await c.query(`INSERT INTO charges VALUES ($1, $2, 'CHARGED')`, [d.bookingId, d.amount]);
      await emit('payment.succeeded', d.bookingId, { bookingId: d.bookingId });
    },
    'payments.refund': async (c, emit, d, msg, ctx) => {
      const ch = await row(c, 'SELECT status, amount FROM charges WHERE booking_id = $1', [d.bookingId]);
      if (ch?.status === 'CHARGED') {
        // simulate: the provider is unavailable until a human replays (replay sets the "cleared" marker). Technical failure: retried, then dead-lettered.
        if (d.simulate?.refundFails && !(await ctx.redis.get(faultKey('cleared', d.bookingId)))) throw new Error('payment provider unavailable');
        await providerRefund(`refund-${d.bookingId}`, ch.amount);
        await c.query(`UPDATE charges SET status = 'REFUNDED' WHERE booking_id = $1`, [d.bookingId]);
      } else if (!ch) {
        await c.query(`INSERT INTO charges VALUES ($1, 0, 'CANCELLED')`, [d.bookingId]); // nothing charged yet: never charge later
      }
      await emit('payment.refunded', d.bookingId, { bookingId: d.bookingId }); // always replies, even if there was nothing to refund
    },
  };

  const prefer = copy === 'A' ? [0, 1] : copy === 'B' ? [2, 3] : [0, 1, 2, 3]; // the two copies split the lanes; the other lanes are taken over if a copy dies
  const service = await startService({ name: 'payments', copy, db, prefer, handlers });
  return {
    db,
    owned: service.owned,
    stop: async () => { await service.stop(); await db.close(); },
    crash: async () => { await service.crash(); await db.close(); },
  };
}

runIfMain(import.meta.url, () => start({ copy: process.env.COPY }));
