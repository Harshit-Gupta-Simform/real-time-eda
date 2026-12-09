// Usage: node client.js <name> <room>. Type a line + Enter to send to your room.
// Auto-reconnects with growing delay (1s, 2s, 4s ... max 10s) and rejoins the room.
const [user = 'anon', room = 'lobby'] = process.argv.slice(2);
let ws;
let delay = 1000;

function connect() {
  ws = new WebSocket('ws://localhost:8090');

  ws.onopen = () => {
    delay = 1000; // reset backoff after a successful connection
    ws.send(JSON.stringify({ type: 'join', room, name: user }));
    console.log(`connected as ${user} in room "${room}"`);
  };
  ws.onmessage = (e) => {
    const m = JSON.parse(e.data);
    console.log(m.type === 'say' ? `${m.name}: ${m.text}` : `* ${m.text}`);
  };
  ws.onclose = () => {
    console.log(`disconnected, retrying in ${delay / 1000}s`);
    setTimeout(connect, delay);
    delay = Math.min(delay * 2, 10_000);
  };
  ws.onerror = () => {}; // 'close' always follows and handles the retry
}

process.stdin.on('data', (d) => {
  if (ws?.readyState !== WebSocket.OPEN) return console.log('(not connected, message dropped)');
  ws.send(JSON.stringify({ type: 'say', text: d.toString().trim() }));
});
process.stdin.on('end', () => process.exit());

connect();
