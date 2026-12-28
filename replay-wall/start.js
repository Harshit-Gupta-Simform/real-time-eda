// Starts the Replay Wall processes and stops them together on Ctrl+C. Redis must be running at REDIS_URL.
import { spawn } from 'node:child_process';

const PROCESSES = ['ingest', 'projector', 'fanout', 'wall', 'jobs'];
const children = PROCESSES.map((name) => spawn(process.execPath, [new URL(`bin/${name}.js`, import.meta.url).pathname], { stdio: 'inherit' }));
let stopping = false;
const stop = () => { if (stopping) return; stopping = true; for (const c of children) c.kill('SIGINT'); };
process.on('SIGINT', stop);
process.on('SIGTERM', stop);
for (const c of children) c.on('exit', () => { stop(); if (children.every((x) => x.exitCode !== null || x.signalCode !== null)) process.exit(0); });
