// Checks a booking request and prices it. Pure: no database, no network.
import { PRICE_CENTS } from '../shared/config.js';

export const MAX_ATTENDEES = 4;
export const CODES = { SAVE10: 10, HALF: 50 }; // discount code -> percent off
const FLAGS = ['paymentDeclines', 'ticketFails', 'refundFails', 'ticketsDown', 'killPaymentsCopy']; // the simulate box

/**
 * @returns {{ ok: true, attendees: Array<{ name: string, code?: string, priceCents: number }>, totalCents: number, simulate: Record<string, true> }
 *         | { ok: false, errors: string[] }}
 */
export function validateBooking(body, { demoMode }) {
  const errors = [];
  const list = body?.attendees;
  if (!Array.isArray(list) || list.length < 1) errors.push(`attendees must be a list of 1 to ${MAX_ATTENDEES} people`);
  else if (list.length > MAX_ATTENDEES) errors.push(`at most ${MAX_ATTENDEES} attendees per booking`);

  const attendees = [];
  if (Array.isArray(list) && list.length >= 1 && list.length <= MAX_ATTENDEES) {
    list.forEach((a, i) => {
      const who = `attendee ${i + 1}`;
      const name = typeof a?.name === 'string' ? a.name.trim() : '';
      if (!name || name.length > 50) errors.push(`${who}: name must be 1 to 50 characters`);
      let code;
      if (a?.code !== undefined && a?.code !== null && a.code !== '') {
        code = typeof a.code === 'string' ? a.code.trim().toUpperCase() : '';
        if (!(code in CODES)) { errors.push(`${who}: unknown discount code "${String(a.code).trim().slice(0, 20)}"`); code = undefined; }
      }
      const percent = code ? CODES[code] : 0;
      attendees.push({ name, ...(code ? { code } : {}), priceCents: Math.round((PRICE_CENTS * (100 - percent)) / 100) });
    });
  }
  if (errors.length) return { ok: false, errors };

  // only demo mode honours the simulate box, and only a real `true` counts ("true" or 1 do not)
  const simulate = {};
  if (demoMode && body.simulate && typeof body.simulate === 'object') for (const f of FLAGS) if (body.simulate[f] === true) simulate[f] = true;
  return { ok: true, attendees, totalCents: attendees.reduce((sum, a) => sum + a.priceCents, 0), simulate };
}
