// A TCP proxy in front of Redis for tests: it can cut every connection, or cut after a number of bytes were sent to Redis.
import net from 'node:net';
import { REDIS_URL } from '../config.js';

export async function startProxy() {
  const target = new URL(REDIS_URL);
  const sockets = new Set();
  let up = 0;
  let cutAt = null;
  const sever = () => { for (const s of sockets) s.destroy(); sockets.clear(); };
  const server = net.createServer((client) => {
    const redis = net.connect(Number(target.port), target.hostname === 'localhost' ? '127.0.0.1' : target.hostname);
    sockets.add(client); sockets.add(redis);
    for (const s of [client, redis]) { s.on('error', () => {}); s.on('close', () => { client.destroy(); redis.destroy(); sockets.delete(client); sockets.delete(redis); }); }
    client.on('data', (d) => {
      up += d.length;
      if (cutAt !== null && up >= cutAt) { cutAt = null; sever(); return; } // the rest of this chunk never reaches Redis
      redis.write(d);
    });
    redis.on('data', (d) => client.write(d));
  });
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  return {
    url: `redis://127.0.0.1:${server.address().port}`,
    sever,
    cutAfterBytes: (n) => { up = 0; cutAt = n; },
    close: async () => { sever(); await new Promise((r) => server.close(r)); },
  };
}
