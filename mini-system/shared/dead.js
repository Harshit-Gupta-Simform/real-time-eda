// The dead-letter stream: messages a service gave up on. A human looks, fixes the cause, and replays.
import { DEAD_KEY, faultKey, laneKey } from './config.js';

const parse = (raw) => { try { return JSON.parse(raw); } catch { return undefined; } };

// id = the entry's id in the dead-letter stream (used to remove it); eventId = the message's own event id
export async function listDead(redis) {
  return (await redis.xRange(DEAD_KEY, '-', '+')).map((e) => ({
    id: e.id,
    eventId: e.message.id,
    type: e.message.type,
    key: e.message.key,
    rawData: e.message.data,
    data: parse(e.message.data) ?? e.message.data,
    service: e.message.service,
    lane: Number(e.message.lane),
    reason: e.message.reason,
  }));
}

// Puts every replayable dead message back on its lane with its ORIGINAL event id (so a service that already handled it skips it),
// marks its booking's simulated fault as cleared, and removes it from the dead-letter stream. Returns how many were replayed.
// Unreadable messages stay where they are: replaying them could only fail again.
export async function replayDead(redis) {
  let replayed = 0;
  for (const e of await listDead(redis)) {
    const data = parse(e.rawData);
    if (data === undefined) continue;
    if (data?.bookingId) await redis.set(faultKey('cleared', data.bookingId), '1');
    await redis.xAdd(laneKey(e.lane), '*', { id: e.eventId, type: e.type, key: e.key, data: e.rawData });
    await redis.xDel(DEAD_KEY, e.id);
    replayed++;
  }
  return replayed;
}
