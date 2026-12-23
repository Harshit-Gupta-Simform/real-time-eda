import { applyTo, compareIds, emptyCanvas, hashOf, readConsistent } from './canvas.js';
import { key } from './config.js';
import { parseEvent } from './events.js';

const SAMPLE = 10;
const seqOf = (eventId) => Number(eventId.slice(eventId.lastIndexOf(':') + 1));
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

/**
 * Compares the log with what the load generator says it sent.
 * @param entries  [{ id, event }] in log order; event is null for an entry that could not be read
 * @param manifest { bots: { <botId>: n }, maybe?: [eventId] } meaning the bot used the numbers <botId>:1 .. <botId>:n; the ones in `maybe` may or may not have reached the log
 * @param opts     { pixelFor(bot, seq) -> { x, y, color } } to also check that each event holds the pixel its painter sent
 */
export function auditEvents(entries, manifest, { pixelFor } = {}) {
  const seen = new Set();
  const maybe = new Set(manifest.maybe ?? []);
  const lastSeq = new Map(); // bot -> highest sequence seen so far
  let duplicated = 0, outOfOrder = 0, unexpected = 0, unreadable = 0, corrupted = 0;
  const versions = {}; // how many readable entries were written in each version
  for (const { event } of entries) {
    if (event === null) { unreadable++; continue; }
    const { eventId } = event;
    const written = event.originalV ?? event.v;
    if (written !== undefined) versions[written] = (versions[written] ?? 0) + 1;
    if (typeof eventId !== 'string' || !eventId.includes(':')) { unexpected++; continue; }
    if (seen.has(eventId)) { duplicated++; continue; }
    seen.add(eventId);
    const bot = eventId.slice(0, eventId.lastIndexOf(':'));
    const seq = seqOf(eventId);
    if (!Object.hasOwn(manifest.bots, bot) || !(seq >= 1 && seq <= manifest.bots[bot])) { unexpected++; continue; }
    if (seq < (lastSeq.get(bot) ?? 0)) outOfOrder++;
    else lastSeq.set(bot, seq);
    if (pixelFor) {
      const want = pixelFor(bot, seq);
      const layerWrong = want.layer !== undefined && event.layer !== (event.originalV === 2 ? want.layer : 0); // a v1 event reads as layer 0
      if (event.x !== want.x || event.y !== want.y || event.color !== want.color || layerWrong) corrupted++;
    }
  }
  let lost = 0;
  const lostSample = [];
  for (const [bot, n] of Object.entries(manifest.bots)) {
    for (let s = 1; s <= n; s++) {
      const id = `${bot}:${s}`;
      if (seen.has(id) || maybe.has(id)) continue;
      lost++;
      if (lostSample.length < SAMPLE) lostSample.push(id);
    }
  }
  return { total: entries.length, versions, lost, lostSample, duplicated, outOfOrder, unexpected, unreadable, corrupted, ok: !lost && !duplicated && !outOfOrder && !unexpected && !unreadable && !corrupted };
}

/** Reads the log in order: [{ id, event }], up to and including `upToId` when given. event is null for an entry that cannot be used. */
export async function readLog(redis, { upToId } = {}) {
  const out = [];
  let start = '-';
  for (;;) {
    const page = await redis.xRange(key.stream, start, upToId ?? '+', { COUNT: 10000 });
    for (const m of page) out.push({ id: m.id, event: parseEvent(m.message.e) });
    if (page.length < 10000) return out;
    start = `(${page.at(-1).id}`;
  }
}

/**
 * Waits until the projector has applied everything that was in the log when the audit started, then reads the live canvas and the log
 * up to the same point, and checks the log (against the manifest) and the canvas (against a rebuild from that log).
 */
export async function runAudit({ redis, manifest, pixelFor, timeoutMs = 30000 }) {
  const deadline = Date.now() + timeoutMs;
  const lastAtStart = (await redis.xRevRange(key.stream, '+', '-', { COUNT: 1 }))[0]?.id ?? '0-0';
  let live, appliedId;
  for (;;) {
    ({ canvas: live, appliedId } = await readConsistent(redis));
    if (compareIds(appliedId, lastAtStart) >= 0 || Date.now() > deadline) break;
    await sleep(50);
  }
  const log = await readLog(redis, { upToId: appliedId }); // the same point in the log as the canvas
  const rebuilt = emptyCanvas();
  for (const { event } of log) if (event) applyTo(rebuilt, event);
  const report = auditEvents(log, manifest, { pixelFor });
  const caughtUp = compareIds(appliedId, lastAtStart) >= 0;
  const canvasMatches = hashOf(live) === hashOf(rebuilt);
  return { ...report, lastId: lastAtStart, appliedId, caughtUp, canvasMatches, ok: report.ok && caughtUp && canvasMatches };
}
