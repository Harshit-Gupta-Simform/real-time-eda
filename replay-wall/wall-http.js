import { readFile } from 'node:fs/promises';
import { SIZE, key } from './config.js';
import { readConsistent } from './canvas.js';
import { canvasAt } from './replay.js';
import { newestFrame, readStatus } from './control.js';

const FILES = { // the only files served: nothing is looked up from the request path
  '/': ['index.html', 'text/html; charset=utf-8'],
  '/wallstate.js': ['wallstate.js', 'text/javascript; charset=utf-8'],
  '/control': ['control.html', 'text/html; charset=utf-8'],
};
const ms = (id) => Number(id.split('-')[0]);

/** The plain HTTP side of a wall server: the page, the live canvas, the replay slider's canvas and the log's time range. */
export function createHandler(redis) {
  const bytes = (res, canvas, id) => { res.writeHead(200, { 'content-type': 'application/octet-stream', 'x-applied-id': id, 'cache-control': 'no-store' }); res.end(Buffer.from(canvas.buffer, canvas.byteOffset, SIZE * SIZE)); };
  const fail = (res, status, error) => { res.writeHead(status, { 'content-type': 'application/json' }); res.end(JSON.stringify({ error })); };

  return async (req, res) => {
    try {
      if (req.method !== 'GET') return fail(res, 405, 'GET only');
      const url = new URL(req.url, 'http://x');
      if (FILES[url.pathname]) {
        const [file, type] = FILES[url.pathname];
        res.writeHead(200, { 'content-type': type, 'cache-control': 'no-store' });
        return res.end(await readFile(new URL(`public/${file}`, import.meta.url)));
      }
      if (url.pathname === '/status') {
        res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' });
        return res.end(JSON.stringify(await readStatus(redis)));
      }
      if (url.pathname === '/frame') {
        const png = await newestFrame(redis);
        if (!png) return fail(res, 404, 'no frame yet');
        res.writeHead(200, { 'content-type': 'image/png', 'cache-control': 'no-store' });
        return res.end(png);
      }
      if (url.pathname === '/canvas') {
        const { canvas, appliedId } = await readConsistent(redis);
        return bytes(res, canvas, appliedId);
      }
      if (url.pathname === '/replay') {
        const at = url.searchParams.get('at');
        const upTo = url.searchParams.get('upTo');
        if ((at === null) === (upTo === null)) return fail(res, 400, 'give exactly one of at (milliseconds) or upTo (log id)');
        if (at !== null && !/^\d{1,15}$/.test(at)) return fail(res, 400, 'at must be a whole number of milliseconds');
        if (upTo !== null && !/^\d{1,15}-\d{1,10}$/.test(upTo)) return fail(res, 400, 'upTo must look like 1700000000000-0');
        const r = await canvasAt(redis, at !== null ? { atMs: Number(at) } : { upToId: upTo });
        return bytes(res, r.canvas, r.id);
      }
      if (url.pathname === '/range') {
        const [first] = await redis.xRange(key.stream, '-', '+', { COUNT: 1 });
        const [last] = await redis.xRevRange(key.stream, '+', '-', { COUNT: 1 });
        res.writeHead(200, { 'content-type': 'application/json' });
        return res.end(JSON.stringify({ firstMs: first ? ms(first.id) : null, lastMs: last ? ms(last.id) : null }));
      }
      return fail(res, 404, 'not found');
    } catch (err) {
      console.error(`wall: ${err.message}`);
      if (!res.headersSent) fail(res, 503, 'could not read from Redis');
    }
  };
}
