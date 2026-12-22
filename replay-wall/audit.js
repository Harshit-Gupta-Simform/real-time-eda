import { applyTo, compareIds, emptyCanvas, hashOf, loadCanvas } from './canvas.js';
import { key } from './config.js';

const SAMPLE = 10;
const seqOf = (eventId) => Number(eventId.slice(eventId.lastIndexOf(':') + 1));

/**
 * Compares the log with what the load generator says it sent.
 * @param entries  [{ id, event }] in log order
 * @param manifest { bots: { <botId>: n } } meaning the bot sent <botId>:1 .. <botId>:n
 */
export function auditEvents(entries, manifest) {
  const seen = new Set();
  const lastSeq = new Map(); // bot -> highest sequence seen so far
  let duplicated = 0, outOfOrder = 0, unexpected = 0;
  for (const { event } of entries) {
    const { eventId } = event;
    if (seen.has(eventId)) { duplicated++; continue; }
    seen.add(eventId);
    const bot = eventId.slice(0, eventId.lastIndexOf(':'));
    const seq = seqOf(eventId);
    if (!(bot in manifest.bots) || !(seq >= 1 && seq <= manifest.bots[bot])) { unexpected++; continue; }
    if (seq < (lastSeq.get(bot) ?? 0)) outOfOrder++;
    else lastSeq.set(bot, seq);
  }
  let lost = 0;
  const lostSample = [];
  for (const [bot, n] of Object.entries(manifest.bots)) {
    for (let s = 1; s <= n; s++) {
      if (seen.has(`${bot}:${s}`)) continue;
      lost++;
      if (lostSample.length < SAMPLE) lostSample.push(`${bot}:${s}`);
    }
  }
  return { total: entries.length, lost, lostSample, duplicated, outOfOrder, unexpected, ok: !lost && !duplicated && !outOfOrder && !unexpected };
}

/** Reads the whole log: [{ id, event }] in order. */
export async function readLog(redis) {
  const out = [];
  let start = '-';
  for (;;) {
    const page = await redis.xRange(key.stream, start, '+', { COUNT: 10000 });
    for (const m of page) if (start === '-' || m.id !== start) out.push({ id: m.id, event: JSON.parse(m.message.e) });
    if (page.length < 10000) return out;
    start = page.at(-1).id;
  }
}

/** Waits until the projector has applied the whole log, then checks the log and the canvas. */
export async function runAudit({ redis, manifest, timeoutMs = 30000 }) {
  const log = await readLog(redis);
  const lastId = log.length ? log.at(-1).id : '0-0';
  const deadline = Date.now() + timeoutMs;
  let appliedId = (await redis.get(key.applied)) ?? '0-0';
  while (compareIds(appliedId, lastId) < 0 && Date.now() < deadline) {
    await new Promise((r) => setTimeout(r, 50));
    appliedId = (await redis.get(key.applied)) ?? '0-0';
  }
  const rebuilt = emptyCanvas();
  for (const { event } of log) applyTo(rebuilt, event);
  const live = await loadCanvas(redis);
  const report = auditEvents(log, manifest);
  const caughtUp = compareIds(appliedId, lastId) === 0;
  const canvasMatches = caughtUp && hashOf(live) === hashOf(rebuilt);
  return { ...report, lastId, appliedId, caughtUp, canvasMatches, ok: report.ok && canvasMatches };
}
