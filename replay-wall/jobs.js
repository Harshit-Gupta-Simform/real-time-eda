// Background jobs on BullMQ: snapshot, timelapse frame, moderation. None of them is on the event path.
import { deflateSync, crc32 } from 'node:zlib';
import { Queue, Worker } from 'bullmq';
import { NS, SIZE, key } from './config.js';
import { connect } from './redis.js';
import { parseEvent } from './events.js';
import { listSnapshots, loadSnapshot, takeSnapshot } from './snapshot.js';
import { PALETTE } from './public/wallstate.js';

export const EVERY_MS = { snapshot: 10_000, frame: 30_000, moderation: 5_000 };
const HISTORY = 200; // attempts kept

/** "snapshot:2,moderation:always": fail a job's first N attempts, or all of them. For demos and tests. */
export function parseFail(text) {
  const fail = {};
  for (const part of (text ?? '').split(',').map((p) => p.trim()).filter(Boolean)) {
    const [job, n] = part.split(':');
    if (!Object.hasOwn(EVERY_MS, job) || !(n === 'always' || /^\d+$/.test(n))) throw new Error(`RW_FAIL: cannot read "${part}" (use <${Object.keys(EVERY_MS).join('|')}>:<number|always>)`);
    fail[job] = n === 'always' ? n : Number(n);
  }
  return fail;
}

const chunk = (type, data) => {
  const body = Buffer.concat([Buffer.from(type), data]);
  const out = Buffer.alloc(body.length + 8);
  out.writeUInt32BE(data.length, 0);
  body.copy(out, 4);
  out.writeUInt32BE(crc32(body), body.length + 4);
  return out;
};
/** The canvas as an indexed-colour PNG: its bytes already are palette numbers. */
function toPng(canvas) {
  const header = Buffer.from([0, 0, 0, 0, 0, 0, 0, 0, 8, 3, 0, 0, 0]);
  header.writeUInt32BE(SIZE, 0);
  header.writeUInt32BE(SIZE, 4);
  const rows = Buffer.alloc(SIZE * (SIZE + 1)); // every row starts with a filter byte, 0 = none
  for (let y = 0; y < SIZE; y++) canvas.copy(rows, y * (SIZE + 1) + 1, y * SIZE, (y + 1) * SIZE);
  const palette = Buffer.from(PALETTE.map((h) => h.slice(1)).join(''), 'hex');
  return Buffer.concat([Buffer.from('\x89PNG\r\n\x1a\n', 'latin1'), chunk('IHDR', header), chunk('PLTE', palette), chunk('IDAT', deflateSync(rows)), chunk('IEND', Buffer.alloc(0))]);
}

// Every job may run twice (retry, or a worker that died half way): each one writes the same thing again.
const processors = (redis, { keep, floodLimit }) => ({
  async snapshot() {
    await takeSnapshot(redis);
    // ponytail: only the newest `keep` snapshots stay (256 KB each); replay of an older time rebuilds from the start of the log
    const old = (await listSnapshots(redis)).slice(0, -keep).map((s) => s.id);
    if (old.length) await redis.multi().zRem(key.snapshotIndex, old).del(old.map((id) => `${key.snapshotPrefix}${id}`)).hDel(key.frames, old).exec();
  },
  async frame() {
    const newest = (await listSnapshots(redis)).at(-1);
    if (!newest || (await redis.hExists(key.frames, newest.id))) return;
    const canvas = await loadSnapshot(redis, newest.id);
    if (canvas) await redis.hSet(key.frames, newest.id, toPng(canvas).toString('base64'));
  },
  async moderation() {
    const recent = await redis.xRevRange(key.stream, '+', '-', { COUNT: 1000 });
    const painters = new Map();
    for (const m of recent) {
      const e = parseEvent(m.message.e);
      if (!e) continue;
      const who = e.eventId.slice(0, e.eventId.lastIndexOf(':'));
      painters.set(who, (painters.get(who) ?? 0) + 1);
    }
    for (const [who, count] of painters) if (count > floodLimit) await redis.hSet(key.flags, who, JSON.stringify({ count, of: recent.length, at: Date.now() }));
  },
});

/** Starts the queue, its worker and (unless `every` is null) the repeating schedules. */
export async function startJobs({ url, every = EVERY_MS, attempts = 4, backoffMs = 1000, fail = {}, keep = 360, floodLimit = 200 } = {}) {
  const redis = await connect(url);
  const queueClient = await connect(url);
  const workerClient = await connect(url);
  const prefix = `${NS}:bull`; // inside the namespace, so reset and the tests clear it too
  const queue = new Queue('jobs', { connection: queueClient, prefix });
  const run_ = processors(redis, { keep, floodLimit });
  const worker = new Worker('jobs', async (job) => {
    const n = job.data.fail;
    if (n === 'always' || job.attemptsMade < n) throw new Error(`injected failure (attempt ${job.attemptsMade + 1})`);
    await run_[job.name]();
  }, { connection: workerClient, prefix, concurrency: 3 });

  const record = async (job, error) => {
    const retryInMs = error && job.attemptsMade < job.opts.attempts ? backoffMs * 2 ** (job.attemptsMade - 1) : null;
    const entry = { job: job.name, id: job.id, attempt: job.attemptsMade, ok: !error, error: error?.message ?? null, retryInMs, at: Date.now() };
    try { await redis.multi().lPush(key.jobHistory, JSON.stringify(entry)).lTrim(key.jobHistory, 0, HISTORY - 1).exec(); } catch (err) { console.error(`jobs: ${err.message}`); }
  };
  worker.on('completed', (job) => record(job));
  worker.on('failed', (job, err) => job && record(job, err));
  worker.on('error', (err) => console.error(`jobs: ${err.message}`));

  const options = { attempts, backoff: { type: 'exponential', delay: backoffMs }, removeOnComplete: { count: 50 }, removeOnFail: { count: 50 } };
  const data = (name) => ({ fail: fail[name] ?? 0 });
  for (const [name, ms] of Object.entries(every ?? {})) await queue.upsertJobScheduler(name, { every: ms }, { name, data: data(name), opts: options });

  return {
    queue,
    run: (name) => queue.add(name, data(name), options),
    stop: async () => {
      await worker.close();
      await queue.close();
      await Promise.all([redis, queueClient, workerClient].map((c) => c.quit().catch(() => c.destroy())));
    },
  };
}
