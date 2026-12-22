import { applyTo, emptyCanvas, hashOf, readConsistent } from './canvas.js';
import { key } from './config.js';
import { parseEvent } from './events.js';
import { loadSnapshot, newestSnapshotUpTo } from './snapshot.js';

const PAGE = 10000;

/**
 * The canvas as it was at a point of the log: after the entry with id `upToId`, or after the last entry stored at or before `atMs`.
 * Starts from the newest snapshot that is not after that point (when there is one and `useSnapshots` is on) and applies the log from there.
 */
export async function canvasAt(redis, { upToId, atMs, useSnapshots = true }) {
  const end = upToId ?? String(atMs); // an id without a counter as the end of a range means "all counters of that millisecond"
  const snap = useSnapshots ? await newestSnapshotUpTo(redis, { upToId, atMs }) : null;
  const saved = snap ? await loadSnapshot(redis, snap.id) : null; // a snapshot whose data is gone is ignored: replay then starts from zero
  const canvas = saved ?? emptyCanvas();
  let start = saved ? `(${snap.id}` : '-';
  let id = saved ? snap.id : '0-0';
  let entriesApplied = 0;
  for (;;) {
    const page = await redis.xRange(key.stream, start, end, { COUNT: PAGE });
    for (const m of page) { const e = parseEvent(m.message.e); if (e) applyTo(canvas, e); id = m.id; } // entries the projector skips are skipped here too
    entriesApplied += page.length;
    if (page.length < PAGE) break;
    start = `(${page.at(-1).id}`;
  }
  return { canvas, id, fromSnapshot: saved ? snap.id : null, entriesApplied };
}

/**
 * Rebuilds the canvas two ways (from an empty canvas, and from the newest snapshot) up to the id the live canvas is at,
 * and compares both with the live canvas. `ok` needs both to match, so a missing snapshot is not a pass.
 * With `skipZero` only the snapshot path is checked (the rebuild from zero grows with the log, so it is not run while load is on).
 */
export async function verifyRebuild(redis, { skipZero = false } = {}) {
  const { canvas: live, appliedId } = await readConsistent(redis);
  const liveHash = hashOf(live);
  let t = Date.now();
  const zero = skipZero ? null : await canvasAt(redis, { upToId: appliedId, useSnapshots: false });
  const zeroMs = Date.now() - t;
  t = Date.now();
  const snap = await canvasAt(redis, { upToId: appliedId });
  const snapMs = Date.now() - t;
  const fromZeroMatches = zero ? hashOf(zero.canvas) === liveHash : null;
  const fromSnapshotMatches = snap.fromSnapshot === null ? null : hashOf(snap.canvas) === liveHash;
  return {
    appliedId,
    snapshotId: snap.fromSnapshot,
    fromZeroMatches,
    fromSnapshotMatches,
    ok: (skipZero || fromZeroMatches) && fromSnapshotMatches === true,
    fromZero: zero && { ms: zeroMs, entries: zero.entriesApplied },
    fromSnapshot: { ms: snapMs, entries: snap.entriesApplied },
  };
}
