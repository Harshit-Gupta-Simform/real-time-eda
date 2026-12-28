import cluster from 'node:cluster';
import http from 'node:http';
import { setupMaster } from '@socket.io/sticky';
import { WALL_PORT, WALL_SERVERS } from './config.js';

/**
 * The balancer and the Socket.IO servers. This process accepts the connections and hands each one to a server process,
 * always the same one for the same Socket.IO session (it routes by the `sid` of the session, not by IP address).
 * A server process that dies is started again.
 */
export async function startWall({ port = WALL_PORT, servers = WALL_SERVERS } = {}) {
  cluster.setupPrimary({ exec: new URL('wall-worker.js', import.meta.url).pathname, serialization: 'advanced' }); // advanced: the sticky balancer sends request bytes (Buffers) to the servers
  const httpServer = http.createServer();
  setupMaster(httpServer, { loadBalancingMethod: 'least-connection' });
  const ready = new Set(); // worker pids that finished starting
  let closing = false;
  const fork = () => {
    const worker = cluster.fork();
    worker.on('message', (m) => { if (m === 'ready') ready.add(worker.process.pid); });
    worker.on('exit', () => { ready.delete(worker.process.pid); if (!closing) fork(); });
    return worker;
  };
  const workers = Array.from({ length: servers }, fork);
  await new Promise((resolve) => httpServer.listen(port, '127.0.0.1', resolve));
  const until = async (n) => { for (let i = 0; ready.size < n; i++) { if (i > 400) throw new Error('servers did not start'); await new Promise((r) => setTimeout(r, 25)); } };
  await until(servers);
  return {
    port: httpServer.address().port,
    pids: () => [...ready],
    /** Kills one of this wall's own server processes (the one with that pid). */
    kill: (pid) => { if (!ready.has(pid)) throw new Error(`${pid} is not a server of this wall`); process.kill(pid, 'SIGKILL'); },
    close: async () => {
      closing = true;
      for (const w of Object.values(cluster.workers)) w?.process.kill('SIGKILL');
      httpServer.closeAllConnections();
      await new Promise((r) => httpServer.close(r));
    },
  };
}
