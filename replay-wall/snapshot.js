import { RESP_TYPES } from 'redis';
import { compareIds, readConsistent, emptyCanvas } from './canvas.js';
import { key } from './config.js';

const msOf = (id) => Number(id.split('-')[0]);

/** Saves the live canvas together with the log id it is up to. Returns null while nothing has been applied. */
export async function takeSnapshot(redis) {
  const { canvas, appliedId } = await readConsistent(redis);
  if (appliedId === '0-0') return null;
  await redis.multi().set(`${key.snapshotPrefix}${appliedId}`, canvas).zAdd(key.snapshotIndex, { score: msOf(appliedId), value: appliedId }).exec();
  return { id: appliedId, bytes: canvas.length };
}

/** [{ id, ms }] oldest first. */
export async function listSnapshots(redis) {
  const ids = await redis.zRange(key.snapshotIndex, 0, -1);
  return ids.sort(compareIds).map((id) => ({ id, ms: msOf(id) }));
}

/** The newest snapshot that is not after the requested point (a log id, or a time in ms), or null. */
export async function newestSnapshotUpTo(redis, { upToId, atMs }) {
  const ms = upToId ? msOf(upToId) : atMs;
  const ids = await redis.zRangeByScore(key.snapshotIndex, '-inf', ms);
  const fits = upToId ? ids.filter((id) => compareIds(id, upToId) <= 0) : ids; // a snapshot from the same millisecond is part of "up to that time"
  if (!fits.length) return null;
  return { id: fits.sort(compareIds).at(-1) };
}

/** The saved canvas for a snapshot id, or null when its data is gone. */
export async function loadSnapshot(redis, id) {
  const raw = await redis.withCommandOptions({ typeMapping: { [RESP_TYPES.BLOB_STRING]: Buffer } }).get(`${key.snapshotPrefix}${id}`);
  if (!raw) return null;
  const canvas = emptyCanvas();
  raw.copy(canvas);
  return canvas;
}
