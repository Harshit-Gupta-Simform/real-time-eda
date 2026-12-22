import { createHash } from 'node:crypto';
import { RESP_TYPES } from 'redis';
import { SIZE, key } from './config.js';

export const emptyCanvas = () => Buffer.alloc(SIZE * SIZE);
export const offsetOf = (x, y) => y * SIZE + x;
export const applyTo = (canvas, { x, y, color }) => { canvas[offsetOf(x, y)] = color; }; // last write wins
export const hashOf = (canvas) => createHash('sha256').update(canvas).digest('hex');

/** Stream ids are "<ms>-<counter>". Compares them as numbers: -1, 0 or 1. */
export function compareIds(a, b) {
  const [am, as] = a.split('-').map(Number);
  const [bm, bs] = b.split('-').map(Number);
  return am !== bm ? Math.sign(am - bm) : Math.sign(as - bs);
}

/** The live canvas from Redis, padded to full size (Redis only stores up to the last pixel ever written). */
export async function loadCanvas(redis) {
  const raw = await redis.withCommandOptions({ typeMapping: { [RESP_TYPES.BLOB_STRING]: Buffer } }).get(key.canvas);
  const canvas = emptyCanvas();
  if (raw) raw.copy(canvas);
  return canvas;
}
