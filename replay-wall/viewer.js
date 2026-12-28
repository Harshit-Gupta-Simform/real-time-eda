// A viewer as a Node program: the same connect / load / follow rule as the page, used by the tests and the chaos run.
import { io } from 'socket.io-client';
import { SIZE } from './config.js';
import { WallState } from './public/wallstate.js';

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

export async function connectViewer({ port }) {
  const base = `http://127.0.0.1:${port}`;
  const state = new WallState(SIZE);
  const viewer = { state, pid: null, reloads: 0, lag: [], maxGapMs: 0, connected: () => socket.connected, close: () => { closed = true; socket.close(); } }; // maxGapMs: longest time between two batches, kills included
  let closed = false;
  let lastBatchAt = Date.now();
  let loading = false;

  async function reload() {
    if (loading) return;
    loading = true;
    state.beginLoad();
    try {
      for (;;) {
        try {
          const res = await fetch(`${base}/canvas`);
          if (!res.ok) throw new Error(`status ${res.status}`);
          state.finishLoad(new Uint8Array(await res.arrayBuffer()), res.headers.get('x-applied-id'));
          viewer.reloads++;
          break;
        } catch (err) {
          if (closed) return;
          await sleep(200); // the server answering may just have been killed: ask again
        }
      }
    } finally { loading = false; }
    if (state.stale) { await sleep(200); reload(); } // the projector was still behind the pushed batches: load again
  }

  const socket = io(base, { reconnectionDelay: 100, reconnectionDelayMax: 500 });
  socket.on('hello', ({ pid }) => { viewer.pid = pid; });
  socket.on('connect', () => reload()); // on the first connect and on every reconnect: load the canvas, then follow
  socket.on('batch', (b) => { viewer.maxGapMs = Math.max(viewer.maxGapMs, Date.now() - lastBatchAt); lastBatchAt = Date.now(); viewer.lag.push(Date.now() - Number(b.upTo.split('-')[0])); if (state.push(b) === 'gap' && !loading) reload(); });
  while (!viewer.reloads || viewer.pid === null) { await sleep(10); if (closed) break; }
  return viewer;
}
