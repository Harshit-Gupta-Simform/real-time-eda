import { COLORS, SIZE } from './config.js';

const inRange = (n, max) => Number.isInteger(n) && n >= 0 && n < max;

/**
 * The event stored in a log entry's `e` field, or null when the entry cannot be used for the canvas
 * (missing field, not JSON, a pixel outside the canvas or a color outside the palette).
 * The projector, the replay and the audit all read entries through this, so they skip exactly the same ones.
 * (Step 3 turns this into the one place that also upgrades old versions.)
 */
export function parseEvent(text) {
  if (typeof text !== 'string') return null;
  let e;
  try { e = JSON.parse(text); } catch { return null; }
  if (e === null || typeof e !== 'object') return null;
  return inRange(e.x, SIZE) && inRange(e.y, SIZE) && inRange(e.color, COLORS) ? e : null;
}
