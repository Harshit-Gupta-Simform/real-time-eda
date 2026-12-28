import { COLORS, SIZE } from './config.js';

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const MAX_BATCH = 2000;

const mix = (h, k) => { h = Math.imul(h ^ (h >>> 16), k); h = Math.imul(h ^ (h >>> 13), 0xc2b2ae35); return (h ^ (h >>> 16)) >>> 0; };

/** The pixel (and, for v2 events, the layer) painter `bot` paints with its number `seq`. Fixed by the id alone, so the audit can check that what is in the log is what was sent. */
export function pixelFor(bot, seq) {
  let h = 2166136261; // FNV-1a over "<bot>:<seq>"
  for (const ch of `${bot}:${seq}`) { h ^= ch.charCodeAt(0); h = Math.imul(h, 16777619); }
  return { x: mix(h, 0x85ebca6b) % SIZE, y: mix(h, 0x27d4eb2f) % SIZE, color: mix(h, 0x165667b1) % COLORS, layer: mix(h, 0x1b873593) % 4 }; // layer is only sent in v2 events
}

/**
 * Plays `bots` painters through `senders` parallel connections at `rate` events/s in total, for `seconds`.
 * Every bot numbers its own events (<bot>:1, <bot>:2 ...). Each sender sends its batches one after the other, so one bot's events reach the server in order.
 * The manifest says how far each bot got. When a request fails the generator cannot know whether the batch was stored (the reply may have been lost),
 * so its events are listed in `manifest.maybe` and their numbers are never used again.
 * Events are sent as `version` 1 or 2; with `switchAfterSeconds` the painters start on v1 and move to v2 once that many seconds have passed.
 */
export async function runLoad({ port, rate, seconds, bots = 100, senders = 4, host = '127.0.0.1', version = 1, switchAfterSeconds = null }) {
  const url = `http://${host}:${port}/events`;
  const counts = Object.fromEntries(Array.from({ length: bots }, (_, i) => [`b${i}`, 0]));
  const maybe = [];
  const start = Date.now();
  const perSender = rate / senders;
  const total = Math.floor(seconds * perSender);
  let sent = 0, errors = 0;

  await Promise.all(Array.from({ length: senders }, async (_, s) => {
    const mine = Object.keys(counts).filter((_, i) => i % senders === s);
    if (!mine.length) throw new Error(`bots (${bots}) must be at least senders (${senders})`);
    let done = 0, turn = 0;
    while (done < total) {
      const due = Math.floor(Math.min((Date.now() - start) / 1000, seconds) * perSender) - done;
      if (due <= 0) { await sleep(5); continue; }
      const n = Math.min(due, MAX_BATCH);
      const batch = [];
      const v = version === 2 || (switchAfterSeconds !== null && (Date.now() - start) / 1000 >= switchAfterSeconds) ? 2 : 1;
      for (let i = 0; i < n; i++) {
        const bot = mine[turn++ % mine.length];
        const seq = ++counts[bot]; // the number is used up from now on, whatever happens to the request
        const { x, y, color, layer } = pixelFor(bot, seq);
        batch.push({ type: 'PixelPlaced', v, eventId: `${bot}:${seq}`, ts: Date.now(), x, y, color, ...(v === 2 ? { layer } : {}) });
      }
      let ok = false;
      try { ok = (await fetch(url, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(batch) })).status === 202; } catch { /* counted below */ }
      done += n;
      if (ok) sent += n; else { errors += n; maybe.push(...batch.map((e) => e.eventId)); }
    }
  }));

  const elapsed = (Date.now() - start) / 1000;
  return { manifest: { bots: counts, maybe }, sent, errors, seconds: elapsed, achievedRate: sent / elapsed };
}
