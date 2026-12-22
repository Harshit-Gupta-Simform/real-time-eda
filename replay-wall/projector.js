import { key } from './config.js';
import { offsetOf } from './canvas.js';
import { parseEvent } from './events.js';
import { connect, duplicate } from './redis.js';

const BATCH = 1000; // events read and applied per round trip
const BUCKETS = 10001; // latency histogram: 1 ms buckets up to 10 s
const STATS_EVERY_MS = 250;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// One atomic step: apply the batch only if the canvas is still at the position the batch was read from.
// A projector that is late (or a second one by mistake) therefore cannot write old events over newer ones or move the position back.
// ARGV: 1 from id, 2 next id, 3 events to apply, 4 entries skipped, 5 p50, 6 p99, 7 write latency numbers (1/0), then offset and color per event
const APPLY = `
local cur = redis.call('GET', KEYS[2])
if cur == false then cur = '0-0' end
if cur ~= ARGV[1] then return 0 end
local n = tonumber(ARGV[3])
for i = 0, n - 1 do
  redis.call('SETRANGE', KEYS[1], tonumber(ARGV[8 + 2 * i]), string.char(tonumber(ARGV[9 + 2 * i])))
end
redis.call('SET', KEYS[2], ARGV[2])
redis.call('HINCRBY', KEYS[3], 'applied', n)
if tonumber(ARGV[4]) > 0 then redis.call('HINCRBY', KEYS[3], 'skipped', ARGV[4]) end
if ARGV[7] == '1' then redis.call('HSET', KEYS[3], 'appliedId', ARGV[2], 'p50Ms', ARGV[5], 'p99Ms', ARGV[6]) end
return 1`;

/**
 * Applies stream messages (read starting after `fromId`) to the canvas. Entries that cannot be used are skipped and counted.
 * Returns { ok: false } without changing anything when the canvas is no longer at `fromId`.
 */
export async function applyBatch(redis, fromId, messages, latency) {
  const pixels = [];
  let skipped = 0;
  for (const m of messages) {
    const e = parseEvent(m.message.e);
    if (e) pixels.push(String(offsetOf(e.x, e.y)), String(e.color)); else skipped++;
  }
  const nextId = messages.at(-1).id;
  const done = await redis.eval(APPLY, {
    keys: [key.canvas, key.applied, key.stats],
    arguments: [fromId, nextId, String(pixels.length / 2), String(skipped), String(latency?.p50Ms ?? 0), String(latency?.p99Ms ?? 0), latency ? '1' : '0', ...pixels],
  });
  return { ok: done === 1, applied: pixels.length / 2, skipped, nextId };
}

/**
 * Reads the log in order and applies it to the canvas.
 * The position is the id stored next to the canvas and moves in the same atomic step, so a crash can neither lose nor repeat an event.
 */
export async function startProjector({ url } = {}) {
  const redis = await connect(url);
  const reader = await duplicate(redis); // a blocking read would freeze a shared connection
  let position = (await redis.get(key.applied)) ?? '0-0';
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
      try {
        const messages = (await reader.xRead({ key: key.stream, id: position }, { COUNT: BATCH, BLOCK: 100 }))?.[0].messages;
        if (!messages?.length) continue;
        const now = Date.now();
        const buckets = messages.map((m) => Math.min(Math.max(now - Number(m.id.split('-')[0]), 0), BUCKETS - 1));
        for (const b of buckets) hist[b]++;
        total += buckets.length;
        const writeStats = messages.length < BATCH || now - statsAt >= STATS_EVERY_MS; // under load every 250 ms, when idle after every batch
        const result = await applyBatch(redis, position, messages, writeStats ? { p50Ms: percentile(0.5), p99Ms: percentile(0.99) } : null);
        if (result.ok) { position = result.nextId; if (writeStats) statsAt = now; continue; }
        for (const b of buckets) hist[b]--; // someone else applied these entries: take back the numbers and continue from where the canvas really is
        total -= buckets.length;
        position = (await redis.get(key.applied)) ?? '0-0';
      } catch (err) {
        if (!running) return;
        console.error(`projector: ${err.message}`);
        await sleep(100);
      }
    }
  })();

  return {
    stop: async () => { running = false; await loop; await reader.quit(); await redis.quit(); },
  };
}
