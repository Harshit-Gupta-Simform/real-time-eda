// Live-wall proof run: the whole path (ingest, projector, fan-out worker, balancer with 3 Socket.IO servers) as separate processes,
// many viewers connected, load running, and while it runs: one Socket.IO server is killed, then the fan-out worker,
// then the job worker, then the projector.
// Afterwards every viewer's canvas must equal the live canvas and the audit must pass.
// With --kills 0 this is the scripted final run: nothing is killed, the job worker runs with injected failures (retries happen under load),
// and at the end the canvas rebuilt from the log and from a snapshot must both equal the live one. The report is reports/final-*.json.
// Usage: node chaos.js --rate 1000 --seconds 60 [--viewers 30] [--bots 200] [--senders 4] [--kills 0]
import { spawn } from 'node:child_process';
import { readFileSync, mkdirSync, writeFileSync } from 'node:fs';

process.env.RW_NS ??= 'rwbench'; // its own namespace and ports: never touches a running wall
process.env.INGEST_PORT ??= '4100';
process.env.WALL_PORT ??= '4101';
const args = Object.fromEntries(process.argv.slice(2).reduce((a, x, i, all) => (x.startsWith('--') ? [...a, [x.slice(2), Number(all[i + 1])]] : a), []));
const { rate = 1000, seconds = 60, viewers: viewerCount = 30, bots = 200, senders = 4, kills = 1 } = args;
if (!kills) process.env.RW_FAIL ??= 'snapshot:2,moderation:always';

const { NS, WALL_PORT, INGEST_PORT } = await import('./config.js');
const { clearNamespace, connect } = await import('./redis.js');
const { readConsistent, hashOf } = await import('./canvas.js');
const { runLoad, pixelFor } = await import('./loadgen.js');
const { runAudit } = await import('./audit.js');
const { connectViewer } = await import('./viewer.js');
const { hardware } = await import('./hardware.js');
const { verifyRebuild } = await import('./replay.js');
const { readStatus } = await import('./control.js');

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const redis = await connect();
await clearNamespace(redis);

// Each process is started again 300 ms after it dies (as a service manager would), unless the run is over.
let over = false;
const procs = {};
const supervise = (name) => {
  const start = () => {
    const child = spawn(process.execPath, [new URL(`bin/${name}.js`, import.meta.url).pathname], { stdio: ['ignore', 'ignore', 'inherit'] });
    procs[name] = child;
    child.on('exit', () => { if (!over) setTimeout(start, 300); });
  };
  start();
};
const parentOf = (pid) => Number(readFileSync(`/proc/${pid}/stat`, 'utf8').split(') ')[1].split(' ')[1]); // Linux
const killed = [];
const kill = (what, pid) => { process.kill(pid, 'SIGKILL'); killed.push({ what, pid, atSeconds: Number(((Date.now() - startedAt) / 1000).toFixed(1)) }); console.log(`killed ${what} (pid ${pid}) at ${killed.at(-1).atSeconds}s`); };

const percentile = (sorted, p) => sorted[Math.min(sorted.length - 1, Math.floor(sorted.length * p))];
let startedAt = Date.now();
const connected = [];
try {
  for (const name of ['ingest', 'projector', 'fanout', 'wall', 'jobs']) supervise(name);
  for (let i = 0; ; i++) { // wait until the ingest and the wall answer
    try { await fetch(`http://127.0.0.1:${INGEST_PORT}/events`); await fetch(`http://127.0.0.1:${WALL_PORT}/range`); break; } catch { if (i > 200) throw new Error('processes did not start'); await sleep(50); }
  }
  for (let i = 0; i < viewerCount; i++) connected.push(await connectViewer({ port: WALL_PORT }));
  const perServer = {};
  for (const v of connected) perServer[v.pid] = (perServer[v.pid] ?? 0) + 1;
  console.log(`${viewerCount} viewers on servers ${JSON.stringify(perServer)}; load: ${rate}/s for ${seconds}s (namespace ${NS})`);

  startedAt = Date.now();
  const plan = (kills ? [
    [seconds * 0.25, () => { const victim = connected[0].pid; if (parentOf(victim) !== procs.wall.pid) throw new Error('refusing to kill a process that is not a server of this run'); kill('socket.io server', victim); }],
    [seconds * 0.5, () => kill('fanout worker', procs.fanout.pid)],
    [seconds * 0.6, () => kill('job worker', procs.jobs.pid)],
    [seconds * 0.75, () => kill('projector', procs.projector.pid)],
  ] : []).map(([at, fn]) => sleep(at * 1000).then(fn));
  const load = await runLoad({ port: INGEST_PORT, rate, seconds, bots, senders });
  await Promise.all(plan);
  const loadEndedAt = Date.now();

  const audit = await runAudit({ redis, manifest: load.manifest, pixelFor, timeoutMs: 120000 });
  let matching = 0;
  for (let i = 0; i < 1200; i++) { // up to 60 s for every viewer to show the live canvas
    const live = hashOf((await readConsistent(redis)).canvas);
    matching = connected.filter((v) => hashOf(v.state.canvas) === live).length;
    if (matching === connected.length) break;
    await sleep(50);
  }
  const settleSeconds = (Date.now() - loadEndedAt) / 1000;
  const lag = connected.flatMap((v) => v.lag).sort((a, b) => a - b);
  const stats = await redis.hGetAll((await import('./config.js')).key.stats);
  const report = {
    at: new Date().toISOString(),
    target: { rate, seconds, viewers: viewerCount, bots, senders, servers: Object.keys(perServer).length },
    hardware: { ...hardware((await redis.info('server')).match(/redis_version:(.*)/)[1].trim()), note: 'load generator, all server processes, the viewers and Redis share this machine' },
    load: { sent: load.sent, errors: load.errors, maybe: load.manifest.maybe.length, achievedRate: Math.round(load.achievedRate) },
    viewersBefore: perServer,
    kills: killed,
    viewers: {
      total: connected.length,
      matchingLiveCanvas: matching,
      connectedAtEnd: connected.filter((v) => v.connected()).length,
      canvasLoadsMin: Math.min(...connected.map((v) => v.reloads)),
      canvasLoadsMax: Math.max(...connected.map((v) => v.reloads)),
      settleSecondsAfterLoad: Number(settleSeconds.toFixed(2)),
      lagMs: { batches: lag.length, p50: percentile(lag, 0.5), p99: percentile(lag, 0.99), max: lag.at(-1), note: 'from the newest log entry of a batch being written to the batch reaching a viewer' },
      longestPauseMs: { max: Math.max(...connected.map((v) => v.maxGapMs)), note: 'longest time any viewer went without a batch (normally one every 50 ms); shows what the kills cost' },
    },
    projector: { applied: Number(stats.applied), skipped: Number(stats.skipped ?? 0) },
    audit: { total: audit.total, lost: audit.lost, duplicated: audit.duplicated, outOfOrder: audit.outOfOrder, unexpected: audit.unexpected, unreadable: audit.unreadable, corrupted: audit.corrupted, caughtUp: audit.caughtUp, ok: audit.ok },
  };
  const { jobs, snapshots, frames, latencyMs } = await readStatus(redis);
  const rebuild = await verifyRebuild(redis);
  const attempts = {}; // of the last attempts recorded, per job
  for (const h of jobs.history) { const j = attempts[h.job] ??= { ok: 0, failed: 0 }; j[h.ok ? 'ok' : 'failed']++; }
  report.projector.latencyMs = latencyMs;
  report.jobs = { snapshots, frames, gaveUp: jobs.failed, recentAttempts: attempts };
  report.replay = { fromZeroMatches: rebuild.fromZeroMatches, fromSnapshotMatches: rebuild.fromSnapshotMatches, fromZero: rebuild.fromZero, fromSnapshot: rebuild.fromSnapshot };
  report.ok = audit.ok && !load.errors && matching === connected.length && report.viewers.connectedAtEnd === connected.length && killed.length === (kills ? 4 : 0) && rebuild.ok && (kills > 0 || report.load.achievedRate >= rate * 0.99);
  mkdirSync(new URL('reports/', import.meta.url), { recursive: true });
  writeFileSync(new URL(`reports/${kills ? 'chaos' : 'final'}-${rate}x${seconds}-${Date.now()}.json`, import.meta.url), JSON.stringify(report, null, 2));
  console.log(JSON.stringify(report, null, 2));
  process.exitCode = report.ok ? 0 : 1;
} finally {
  over = true;
  for (const v of connected) v.close();
  for (const c of Object.values(procs)) c.kill('SIGINT');
  await sleep(500);
  await clearNamespace(redis);
  await redis.quit();
}
