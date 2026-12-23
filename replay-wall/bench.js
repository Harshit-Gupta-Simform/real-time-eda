// Benchmark: starts ingest and projector as separate processes, runs the load generator, audits the result and writes a report.
// Usage: node bench.js --rate 1000 --seconds 300 [--bots 200] [--senders 4] [--snapshots 10] [--switch 150]
// --switch <s>: the painters send v1 events until <s> seconds have passed and v2 events after that (a schema change while the load is running).
// --snapshots <s>: every <s> seconds take a snapshot and check, while the load is running, that rebuilding from zero and from the newest snapshot gives the live canvas.
import { spawn } from 'node:child_process';
import { cpus, totalmem } from 'node:os';
import { mkdirSync, writeFileSync } from 'node:fs';

process.env.RW_NS ??= 'rwbench'; // its own namespace: never touches the running wall
process.env.INGEST_PORT ??= '4100';
const args = Object.fromEntries(process.argv.slice(2).reduce((a, x, i, all) => (x.startsWith('--') ? [...a, [x.slice(2), Number(all[i + 1])]] : a), []));
const { rate = 1000, seconds = 30, bots = 200, senders = 4, snapshots = 0, switch: switchAfter = null } = args;

const { key, NS } = await import('./config.js');
const { clearNamespace, connect } = await import('./redis.js');
const { runLoad, pixelFor } = await import('./loadgen.js');
const { runAudit } = await import('./audit.js');
const { takeSnapshot } = await import('./snapshot.js');
const { verifyRebuild } = await import('./replay.js');
const { startChecks } = await import('./ticker.js');

const redis = await connect();
await clearNamespace(redis);
const run = (name) => spawn(process.execPath, [new URL(`bin/${name}.js`, import.meta.url).pathname], { stdio: ['ignore', 'ignore', 'inherit'] });
const children = [run('ingest'), run('projector')];
const stop = async () => { for (const c of children) c.kill('SIGINT'); await Promise.all(children.map((c) => new Promise((r) => (c.exitCode !== null ? r() : c.once('exit', r))))); };

try {
  const port = Number(process.env.INGEST_PORT);
  for (let i = 0; ; i++) { // wait for the ingest to answer
    try { await fetch(`http://127.0.0.1:${port}/events`); break; } catch { if (i > 100) throw new Error('ingest did not start'); await new Promise((r) => setTimeout(r, 50)); }
  }
  console.log(`load: ${rate} events/s for ${seconds}s, ${bots} bots, ${senders} senders (namespace ${NS})`);
  // while the load runs: a snapshot, then a check that the snapshot path gives the live canvas (the rebuild from zero grows with the log, so it waits until the end)
  const checker = snapshots ? startChecks({ everyMs: snapshots * 1000, run: async () => { const snap = await takeSnapshot(redis); return { snapshot: snap?.id ?? null, ...(await verifyRebuild(redis, { skipZero: true })) }; } }) : null;
  const load = await runLoad({ port, rate, seconds, bots, senders, switchAfterSeconds: switchAfter });
  const checks = checker ? await checker.stop() : []; // waits for a check that is still running
  const loadEndedAt = Date.now();
  const audit = await runAudit({ redis, manifest: load.manifest, pixelFor, timeoutMs: 120000 });
  const drainSeconds = (Date.now() - loadEndedAt) / 1000;
  const final = snapshots ? await verifyRebuild(redis) : null; // uses the newest snapshot the ticker took, which is up to one interval old
  const stats = await redis.hGetAll(key.stats);
  const redisVersion = (await redis.info('server')).match(/redis_version:(.*)/)[1].trim();
  const report = {
    at: new Date().toISOString(),
    target: { rate, seconds, bots, senders, switchToV2AfterSeconds: switchAfter },
    hardware: { cpu: cpus()[0].model, cores: cpus().length, memGB: Math.round(totalmem() / 2 ** 30), node: process.version, redis: redisVersion, note: 'load generator, ingest, projector and Redis share this machine' },
    load: { sent: load.sent, errors: load.errors, maybe: load.manifest.maybe.length, seconds: Number(load.seconds.toFixed(2)), achievedRate: Math.round(load.achievedRate) },
    projector: { applied: Number(stats.applied), skipped: Number(stats.skipped ?? 0), p50Ms: Number(stats.p50Ms), p99Ms: Number(stats.p99Ms), drainSecondsAfterLoad: Number(drainSeconds.toFixed(2)) },
    replay: final && {
      snapshotEverySeconds: snapshots,
      checksDuringLoad: checks.length,
      checksTookMs: checks.map((c) => c.fromSnapshot?.ms),
      checksDuringLoadOk: checks.filter((c) => c.ok).length,
      final: { appliedId: final.appliedId, snapshotId: final.snapshotId, fromZeroMatches: final.fromZeroMatches, fromSnapshotMatches: final.fromSnapshotMatches, ok: final.ok, fromZero: final.fromZero, fromSnapshot: final.fromSnapshot },
    },
    audit: { total: audit.total, versionsInLog: audit.versions, lost: audit.lost, duplicated: audit.duplicated, outOfOrder: audit.outOfOrder, unexpected: audit.unexpected, unreadable: audit.unreadable, corrupted: audit.corrupted, caughtUp: audit.caughtUp, canvasMatchesRebuild: audit.canvasMatches, ok: audit.ok },
  };
  mkdirSync(new URL('reports/', import.meta.url), { recursive: true });
  writeFileSync(new URL(`reports/bench-${rate}x${seconds}-${Date.now()}.json`, import.meta.url), JSON.stringify(report, null, 2));
  console.log(JSON.stringify(report, null, 2));
  process.exitCode = audit.ok && !load.errors && (!snapshots || (final.ok && checks.every((c) => c.ok))) ? 0 : 1;
} finally {
  await stop();
  await clearNamespace(redis);
  await redis.quit();
}
