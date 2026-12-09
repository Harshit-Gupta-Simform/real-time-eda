// WebSocket server with rooms. Messages are JSON:
//   client -> server: {type:'join', room, name}  |  {type:'say', text}
//   server -> client: {type:'say', name, text}   |  {type:'info', text}
import { WebSocketServer, WebSocket } from 'ws';

const wss = new WebSocketServer({ port: 8090 });
const rooms = new Map(); // room name -> Set of open connections

const send = (ws, msg) => ws.readyState === WebSocket.OPEN && ws.send(JSON.stringify(msg));

function broadcast(room, msg, except) {
  for (const c of rooms.get(room) ?? []) if (c !== except) send(c, msg);
}

function leave(ws) {
  const set = rooms.get(ws.room);
  if (!set) return;
  set.delete(ws);
  if (!set.size) rooms.delete(ws.room);
  broadcast(ws.room, { type: 'info', text: `${ws.name} left` });
}

// Heartbeat: ping everyone each interval; anyone who didn't pong since the last ping is dead.
const HEARTBEAT_MS = Number(process.env.HEARTBEAT_MS) || 30_000;
const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) {
      ws.terminate(); // fires 'close', which runs leave()
      continue;
    }
    ws.isAlive = false;
    ws.ping();
  }
}, HEARTBEAT_MS);
wss.on('close', () => clearInterval(heartbeat));

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.on('pong', () => (ws.isAlive = true));

  ws.on('message', (data) => {
    let msg;
    try {
      msg = JSON.parse(data.toString());
    } catch {
      return send(ws, { type: 'info', text: 'invalid JSON' });
    }

    if (msg.type === 'join' && typeof msg.room === 'string' && typeof msg.name === 'string') {
      leave(ws); // one room per connection
      ws.room = msg.room;
      ws.name = msg.name;
      if (!rooms.has(ws.room)) rooms.set(ws.room, new Set());
      rooms.get(ws.room).add(ws);
      broadcast(ws.room, { type: 'info', text: `${ws.name} joined` }, ws);
    } else if (msg.type === 'say' && ws.room && typeof msg.text === 'string') {
      broadcast(ws.room, { type: 'say', name: ws.name, text: msg.text }, ws);
    } else {
      send(ws, { type: 'info', text: 'join a room first, or unknown message' });
    }
  });

  ws.on('close', () => leave(ws));
});

console.log('ws://localhost:8090');
