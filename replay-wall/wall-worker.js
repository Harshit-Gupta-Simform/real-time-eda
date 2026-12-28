// One Socket.IO server process. The wall's primary starts several of these (see wall.js); they share Redis through the Streams adapter.
import http from 'node:http';
import { Server } from 'socket.io';
import { createAdapter } from '@socket.io/redis-streams-adapter';
import { setupWorker } from '@socket.io/sticky';
import { connect, duplicate } from './redis.js';
import { createHandler } from './wall-http.js';

// The balancer may hand this process a connection as soon as it exists, before Redis is connected (it is in cluster.workers from the moment it is forked).
// Keep those messages and play them to the sticky handler once it is installed, so no connection is lost while a replacement server starts.
const early = [];
const keep = (message, socket) => early.push([message, socket]);
process.on('message', keep);

const redis = await connect();
const adapterClient = await duplicate(redis);
const httpServer = http.createServer(createHandler(redis));
const io = new Server(httpServer, { adapter: createAdapter(adapterClient) });
setupWorker(io);
process.off('message', keep);
for (const [message, socket] of early) process.emit('message', message, socket);
io.on('connection', (socket) => socket.emit('hello', { pid: process.pid })); // lets a viewer (and the chaos script) know which server it is on
process.send('ready');
