import { COLORS, SIZE } from './config.js';

const isInt = (n, max) => Number.isInteger(n) && n >= 0 && n < max;

/** Returns a message saying what is wrong with the event, or null when it is valid. (Step 3 replaces this with versioned schema files.) */
export function validateEvent(e) {
  if (e === null || typeof e !== 'object' || Array.isArray(e)) return 'must be an object';
  if (e.type !== 'PixelPlaced') return 'type must be "PixelPlaced"';
  if (e.v !== 1) return 'v must be 1';
  if (typeof e.eventId !== 'string' || !/^.+:\d+$/.test(e.eventId)) return 'eventId must look like "<painter>:<number>"';
  if (!Number.isFinite(e.ts)) return 'ts must be a number';
  if (!isInt(e.x, SIZE) || !isInt(e.y, SIZE)) return `x and y must be whole numbers from 0 to ${SIZE - 1}`;
  if (!isInt(e.color, COLORS)) return `color must be a whole number from 0 to ${COLORS - 1}`;
  return null;
}
