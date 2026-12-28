import { WALL_PORT, WALL_SERVERS } from '../config.js';
import { startWall } from '../wall.js';

const wall = await startWall();
console.log(`wall listening on ${wall.port} (${WALL_SERVERS} servers: ${wall.pids().join(', ')}); open http://localhost:${WALL_PORT}/`);
for (const sig of ['SIGINT', 'SIGTERM']) process.on(sig, async () => { await wall.close(); process.exit(0); });
