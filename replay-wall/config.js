// Every constant and key name of the Replay Wall in one place. Env vars: RW_NS, REDIS_URL, INGEST_PORT.
const env = process.env;

export const NS = env.RW_NS ?? 'rw'; // prefix of every Redis key: tests use their own, so they never touch a running system
if (!/^[a-z0-9_]+$/.test(NS)) throw new Error('RW_NS may only contain lowercase letters, digits and _');

export const REDIS_URL = env.REDIS_URL ?? 'redis://localhost:6380';
export const INGEST_PORT = Number(env.INGEST_PORT) || 4000;

export const SIZE = 512; // the canvas is SIZE x SIZE pixels
export const COLORS = 16; // colors 0..15, one byte per pixel

export const key = {
  stream: `${NS}:log`, // the event log: the source of truth
  canvas: `${NS}:canvas`, // current canvas: a string of SIZE*SIZE bytes, one per pixel
  applied: `${NS}:applied`, // id of the last log entry applied to the canvas (written together with the canvas)
  stats: `${NS}:stats`, // projector numbers for the control room and the benchmark
  snapshotIndex: `${NS}:snaps`, // sorted set of snapshot ids, scored by the millisecond of the id
  snapshotPrefix: `${NS}:snap:`, // <prefix><log id> holds the full canvas as it was after that log entry
};

export const WALL_PORT = Number(env.WALL_PORT) || 4001; // the Socket.IO servers (one port, shared through the sticky balancer)
export const WALL_SERVERS = Number(env.WALL_SERVERS) || 3;
key.fanout = `${NS}:fanout`; // id of the last log entry the fan-out worker has pushed to the Socket.IO servers
key.frames = `${NS}:frames`; // hash: snapshot id -> that canvas as a PNG (base64)
key.flags = `${NS}:flags`; // hash: painter -> what the moderation job saw. It only records; the canvas never changes
key.jobHistory = `${NS}:jobhist`; // newest first: one entry per job attempt
key.conns = `${NS}:conns`; // hash: Socket.IO server pid -> { n: browsers connected, at }
