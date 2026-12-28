import http from 'node:http';
import { key } from './config.js';
import { connect } from './redis.js';
import { validateEvent } from './schemas.js';

const MAX_BODY = 1_000_000;
const MAX_BATCH = 5000;

// Any origin may post: the page is served from another port, and a pixel is not a secret. (Restrict this if the wall is ever put on the internet.)
const CORS = { 'access-control-allow-origin': '*', 'access-control-allow-methods': 'POST, OPTIONS', 'access-control-allow-headers': 'content-type' };
const reply = (res, status, body) => { res.writeHead(status, { 'content-type': 'application/json', ...CORS }); res.end(JSON.stringify(body)); };

async function readBody(req) {
  let size = 0;
  const chunks = [];
  for await (const c of req) {
    size += c.length;
    if (size > MAX_BODY) throw Object.assign(new Error('body too large'), { status: 413 });
    chunks.push(c);
  }
  return Buffer.concat(chunks).toString();
}

/** The only door for new pixels: POST /events with one event or an array of events. */
export async function startIngest({ port = 0, url } = {}) {
  const redis = await connect(url);
  const server = http.createServer(async (req, res) => {
    try {
      if (req.method === 'OPTIONS' && req.url === '/events') { res.writeHead(204, CORS); return res.end(); } // the browser's question before a cross-port POST
      if (req.method !== 'POST' || req.url !== '/events') return reply(res, 404, { error: 'POST /events only' });
      let body;
      try { body = JSON.parse(await readBody(req)); } catch (err) { return reply(res, err.status ?? 400, { error: err.status ? err.message : 'body is not valid JSON' }); }
      const batch = Array.isArray(body) ? body : [body];
      if (!batch.length) return reply(res, 400, { error: 'send at least one event' });
      if (batch.length > MAX_BATCH) return reply(res, 400, { error: `at most ${MAX_BATCH} events per request` });
      for (let i = 0; i < batch.length; i++) {
        const problem = validateEvent(batch[i]);
        if (problem) return reply(res, 400, { error: `event ${i}: ${problem}` });
      }
      // one transaction: the batch is stored completely or not at all, in order. Events are stored as they were sent (their schema allows no unknown fields).
      const tx = redis.multi();
      for (const event of batch) tx.xAdd(key.stream, '*', { e: JSON.stringify(event) });
      await tx.exec();
      reply(res, 202, { accepted: batch.length });
    } catch (err) {
      console.error(`ingest: ${err.message}`);
      if (!res.headersSent) reply(res, 503, { error: 'could not store the events' });
    }
  });
  await new Promise((resolve) => server.listen(port, '127.0.0.1', resolve));
  return {
    port: server.address().port,
    close: async () => { server.closeAllConnections(); await new Promise((r) => server.close(r)); await redis.quit(); },
  };
}

