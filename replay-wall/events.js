import { upgrade, validateEvent } from './schemas.js';

/**
 * The event stored in a log entry's `e` field, in the current version's shape (plus `originalV`, the version it was written in),
 * or null when the entry cannot be used: missing field, not JSON, not valid for its own type and version, or a version that cannot be upgraded.
 * The projector, the replay and the audit all read entries through this, so they skip exactly the same ones.
 */
export function parseEvent(text) {
  if (typeof text !== 'string') return null;
  let e;
  try { e = JSON.parse(text); } catch { return null; }
  if (validateEvent(e) !== null) return null;
  try { return upgrade(e); } catch { return null; }
}
