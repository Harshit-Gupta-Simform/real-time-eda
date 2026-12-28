// The numbers of the control room, read from Redis in one go. Read only: it never touches a reader's position.
import { NS, key } from './config.js';
import { compareIds } from './canvas.js';
import { parseEvent } from './events.js';

const SAMPLE = 1000; // newest log entries looked at for "schema versions in flight"
const SERVER_STALE_MS = 3000; // a server reports every second
const msOf = (id) => Number(id.split('-')[0]);
const json = (entries) => Object.entries(entries).map(([k, v]) => [k, JSON.parse(v)]);

export async function readStatus(redis) {
  // ponytail: job counts come straight from BullMQ's keys, so the wall servers need no Queue client; recheck on a BullMQ major upgrade
  const bull = `${NS}:bull:jobs`;
  const [recent, applied, fanout, stats, conns, history, flags, snapshots, frames, waiting, active, delayed, failed] = await Promise.all([
    redis.xRevRange(key.stream, '+', '-', { COUNT: SAMPLE }),
    redis.get(key.applied),
    redis.get(key.fanout),
    redis.hGetAll(key.stats),
    redis.hGetAll(key.conns),
    redis.lRange(key.jobHistory, 0, 19),
    redis.hGetAll(key.flags),
    redis.zCard(key.snapshotIndex),
    redis.hLen(key.frames),
    redis.lLen(`${bull}:wait`),
    redis.lLen(`${bull}:active`),
    redis.zCard(`${bull}:delayed`),
    redis.zCard(`${bull}:failed`),
  ]);
  const head = recent[0]?.id;
  const lag = (position) => (head ? Math.max(0, msOf(head) - msOf(position ?? recent.at(-1).id)) : 0); // how far behind the newest entry, in time
  const versions = {};
  for (const m of recent) {
    const e = parseEvent(m.message.e);
    if (!e) continue;
    const v = e.originalV ?? e.v;
    versions[v] = (versions[v] ?? 0) + 1;
  }
  return {
    at: Date.now(),
    applied: Number(stats.applied ?? 0),
    skipped: Number(stats.skipped ?? 0),
    latencyMs: { p50: Number(stats.p50Ms ?? 0), p99: Number(stats.p99Ms ?? 0) },
    lagMs: { projector: lag(applied), fanout: lag(fanout) },
    versions,
    servers: json(conns).filter(([, c]) => Date.now() - c.at < SERVER_STALE_MS).map(([pid, c]) => ({ pid: Number(pid), connections: c.n })),
    jobs: { waiting, active, delayed, failed, history: history.map((h) => JSON.parse(h)) },
    flags: json(flags).map(([painter, f]) => ({ painter, ...f })),
    snapshots,
    frames,
  };
}

/** The newest timelapse frame as PNG bytes, or null. */
export async function newestFrame(redis) {
  const id = (await redis.hKeys(key.frames)).sort(compareIds).at(-1);
  const png = id ? await redis.hGet(key.frames, id) : null;
  return png ? Buffer.from(png, 'base64') : null;
}
