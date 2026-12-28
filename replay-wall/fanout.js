import { Server } from 'socket.io';
import { createAdapter } from '@socket.io/redis-streams-adapter';
import { key } from './config.js';
import { offsetOf } from './canvas.js';
import { parseEvent } from './events.js';
import { connect, duplicate } from './redis.js';

const COUNT = 2000; // log entries per batch at most
const EVERY_MS = 50; // at most one batch per 50 ms: under load many entries share one message
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

/** Turns log entries (read after `prev`) into one batch for the browsers. Entries the projector skips are left out here too. */
export function toBatch(prev, messages) {
  const px = [];
  for (const m of messages) {
    const e = parseEvent(m.message.e);
    if (e) px.push(e.x, e.y, e.color);
  }
  return { prev, upTo: messages.at(-1).id, px };
}

/**
 * Reads the log in order and pushes it, in batches, to every Socket.IO server through the Redis Streams adapter.
 * The position is stored after each push (at least once): after a restart it continues from there, and a batch that was already
 * delivered is ignored by the browsers, because every batch says which log entry it follows (`prev`).
 */
export async function startFanout({ url } = {}) {
  const redis = await connect(url);
  const reader = await duplicate(redis); // blocking reads
  const adapterClient = await duplicate(redis); // the adapter reads its own stream with blocking reads
  const io = new Server({ adapter: createAdapter(adapterClient) }); // no http server: it only broadcasts
  let position = (await redis.get(key.fanout)) ?? (await redis.get(key.applied)) ?? '0-0'; // first start: from where the canvas is, not from the whole log
  let running = true;
  let lastPushAt = 0;

  const loop = (async () => {
    while (running) {
      try {
        const messages = (await reader.xRead({ key: key.stream, id: position }, { COUNT, BLOCK: 500 }))?.[0].messages;
        if (!messages?.length) continue;
        const wait = lastPushAt + EVERY_MS - Date.now();
        if (wait > 0) await sleep(wait);
        const batch = toBatch(position, messages);
        lastPushAt = Date.now();
        io.emit('batch', batch);
        position = batch.upTo;
        await redis.set(key.fanout, position);
      } catch (err) {
        if (!running) break;
        console.error(`fanout: ${err.message}`);
        await sleep(200); // Redis is away: try again from the same position
      }
    }
  })();

  let closing;
  return {
    close: () => closing ??= (async () => {
      running = false;
      await loop; // a blocking read ends within BLOCK ms
      await io.of('/').adapter.close(); // a Server without an http server cannot be closed with io.close()
      await Promise.all([redis, reader, adapterClient].map((c) => c.quit().catch(() => c.destroy())));
    })(),
  };
}
