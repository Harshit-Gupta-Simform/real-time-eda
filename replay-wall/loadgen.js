const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const MAX_BATCH = 2000;

/**
 * Plays `bots` painters through `senders` parallel connections at `rate` events/s in total, for `seconds`.
 * Every bot numbers its own events (<bot>:1, <bot>:2 ...), and only events the server accepted (202) enter the manifest.
 * Each sender sends its batches one after the other, so one bot's events reach the server in order.
 */
export async function runLoad({ port, rate, seconds, bots = 100, senders = 4, host = '127.0.0.1' }) {
  const url = `http://${host}:${port}/events`;
  const counts = Object.fromEntries(Array.from({ length: bots }, (_, i) => [`b${i}`, 0]));
  const start = Date.now();
  const perSender = rate / senders;
  const total = Math.floor(seconds * perSender);
  let sent = 0, errors = 0;

  await Promise.all(Array.from({ length: senders }, async (_, s) => {
    const mine = Object.keys(counts).filter((_, i) => i % senders === s);
    let done = 0, turn = 0;
    while (done < total) {
      const due = Math.floor(Math.min((Date.now() - start) / 1000, seconds) * perSender) - done;
      if (due <= 0) { await sleep(5); continue; }
      const n = Math.min(due, MAX_BATCH);
      const next = {};
      const batch = [];
      for (let i = 0; i < n; i++) {
        const bot = mine[turn++ % mine.length];
        next[bot] = (next[bot] ?? counts[bot]) + 1;
        batch.push({ type: 'PixelPlaced', v: 1, eventId: `${bot}:${next[bot]}`, ts: Date.now(), x: Math.floor(Math.random() * 512), y: Math.floor(Math.random() * 512), color: Math.floor(Math.random() * 16) });
      }
      let ok = false;
      try { ok = (await fetch(url, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(batch) })).status === 202; } catch { /* counted below */ }
      done += n;
      if (ok) { Object.assign(counts, next); sent += n; } else errors += n; // a failed batch is not in the manifest
    }
  }));

  const elapsed = (Date.now() - start) / 1000;
  return { manifest: { bots: counts }, sent, errors, seconds: elapsed, achievedRate: sent / elapsed };
}
