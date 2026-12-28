// The browser's side of the live wall, also used by the Node viewers of the tests, so the rule that is tested is the rule the page runs.
// Rule: load the canvas together with the log id it is up to, then apply every pushed batch that continues from there.
// A batch is { prev, upTo, px: [x, y, color, x, y, color, ...] } and covers the log entries after `prev` up to `upTo`.

export const PALETTE = ['#000000', '#ffffff', '#9d9d9d', '#be2633', '#e06f8b', '#493c2b', '#a46422', '#eb8931', '#f7e26b', '#a3ce27', '#44891a', '#2f484e', '#1b2632', '#005784', '#31a2f2', '#b2dcef'];

const num = (id) => id.split('-').map(Number);
const after = (a, b) => { const [am, as] = num(a); const [bm, bs] = num(b); return am !== bm ? am > bm : as > bs; }; // is id a after id b?

export class WallState {
  constructor(size) {
    this.size = size;
    this.canvas = new Uint8Array(size * size);
    this.appliedId = '0-0';
    this.stale = false; // set when events were missed: the caller must load the canvas again
    this.loading = false;
    this.queue = [];
  }

  beginLoad() { this.loading = true; this.queue = []; }

  /** `bytes` may be shorter than the canvas (Redis stores up to the last painted pixel). */
  finishLoad(bytes, appliedId) {
    this.canvas = new Uint8Array(this.size * this.size);
    this.canvas.set(bytes.subarray(0, this.canvas.length));
    this.appliedId = appliedId;
    this.stale = false;
    this.loading = false;
    const queued = this.queue;
    this.queue = [];
    for (const b of queued) this.push(b);
  }

  /** Returns 'applied', 'old' (already in the canvas), 'queued' (a load is running) or 'gap' (events were missed). */
  push({ prev, upTo, px }) {
    if (this.loading) { this.queue.push({ prev, upTo, px }); return 'queued'; }
    if (this.stale) return 'gap';
    if (!after(upTo, this.appliedId)) return 'old';
    if (after(prev, this.appliedId)) { this.stale = true; return 'gap'; }
    // A batch that overlaps the canvas is replayed whole: replaying entries that are already in it changes nothing the batch does not set again.
    for (let i = 0; i < px.length; i += 3) this.canvas[px[i + 1] * this.size + px[i]] = px[i + 2];
    this.appliedId = upTo;
    return 'applied';
  }
}
