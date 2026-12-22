import { key } from './config.js';
import { offsetOf } from './canvas.js';
import { connect } from './redis.js';

const BATCH = 1000; // events read and applied per round trip
const BUCKETS = 10001; // latency histogram: 1 ms buckets up to 10 s
const STATS_EVERY_MS = 250;

/**
 * Reads the log in order and applies it to the canvas.
 * The position is the id stored next to the canvas and written in the same transaction, so a crash can neither lose nor repeat an event.
 */
export async function startProjector({ url } = {}) {
  const redis = await connect(url);
  const reader = redis.duplicate(); // a blocking read would freeze a shared connection
  await reader.connect();
  let applied = (await redis.get(key.applied)) ?? '0-0';
  const hist = new Uint32Array(BUCKETS); // ingest-to-canvas latency since this projector started
  let total = 0;
  let statsAt = 0;
  let running = true;

  const percentile = (p) => {
    const want = Math.ceil(total * p);
    let seen = 0;
    for (let ms = 0; ms < BUCKETS; ms++) { seen += hist[ms]; if (seen >= want) return ms; }
    return BUCKETS - 1;
  };

  const loop = (async () => {
    while (running) {
      let messages;
      try { messages = (await reader.xRead({ key: key.stream, id: applied }, { COUNT: BATCH, BLOCK: 100 }))?.[0].messages; }
      catch (err) { if (!running) return; console.error(`projector: ${err.message}`); await new Promise((r) => setTimeout(r, 100)); continue; }
      if (!messages?.length) continue;
      const now = Date.now();
      const multi = redis.multi();
      for (const m of messages) {
        const e = JSON.parse(m.message.e);
        multi.setRange(key.canvas, offsetOf(e.x, e.y), String.fromCharCode(e.color));
        hist[Math.min(Math.max(now - Number(m.id.split('-')[0]), 0), BUCKETS - 1)]++;
      }
      total += messages.length;
      const next = messages.at(-1).id;
      multi.set(key.applied, next);
      multi.hIncrBy(key.stats, 'applied', messages.length);
      if (messages.length < BATCH || now - statsAt >= STATS_EVERY_MS) { // under load the numbers refresh every 250 ms, when idle after every batch
        statsAt = now;
        multi.hSet(key.stats, { appliedId: next, p50Ms: percentile(0.5), p99Ms: percentile(0.99) });
      }
      try { await multi.exec(); applied = next; } // the position moves only after the transaction went through
      catch (err) { console.error(`projector: ${err.message}`); await new Promise((r) => setTimeout(r, 100)); }
    }
  })();

  return {
    stop: async () => { running = false; await loop; await reader.quit(); await redis.quit(); },
  };
}
