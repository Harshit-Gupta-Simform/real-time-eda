// Every constant and key name of the system in one place. Env vars: MINI_NS, DATABASE_URL, REDIS_URL, API_PORT, CONTROL_PORT, DEMO_MODE, SAGA_DEADLINE_MS.
import { createHash } from 'node:crypto';

const env = process.env;

export const NS = env.MINI_NS ?? 'mini'; // prefix of every Postgres schema and Redis key: tests use their own, so they never touch a running system
if (!/^[a-z0-9_]+$/.test(NS)) throw new Error('MINI_NS may only contain lowercase letters, digits and _'); // it ends up in SQL identifiers

export const DATABASE_URL = env.DATABASE_URL ?? 'postgres://postgres:eda-demo@localhost:5433/postgres';
export const REDIS_URL = env.REDIS_URL ?? 'redis://localhost:6380';
export const API_PORT = Number(env.API_PORT) || 3000;
export const CONTROL_PORT = Number(env.CONTROL_PORT) || 3001;
export const DEMO_MODE = env.DEMO_MODE === '1'; // simulate flags and demo routes only work when this is on

export const LANES = 4;
export const LEASE_TTL_MS = 600; // a lane lease dies this long after the owner's last renewal
export const TICK_MS = 100; // how often a copy renews its leases and looks for free lanes
export const GRACE_MS = 300; // a copy takes a lane that is NOT its favourite only after seeing it free this long
export const CLAIM_IDLE_MS = 300; // an unfinished event idle this long may be taken over by the lane's owner
export const MAX_ATTEMPTS = 3; // deliveries before a message goes to the dead-letter stream
export const SAGA_DEADLINE_MS = Number(env.SAGA_DEADLINE_MS) || 8000; // a saga still RUNNING after this long is undone

export const EVENT_ID = 'EVT-1';
export const TOTAL_SEATS = 10;
export const PRICE_CENTS = 10000; // per attendee

// same key -> same lane, always
export const laneOf = (key) => parseInt(createHash('md5').update(String(key)).digest('hex').slice(0, 8), 16) % LANES;

export const schemaOf = (service) => `${NS}_${service}`;
export const laneKey = (k) => `${NS}:lane:${k}`;
export const leaseKey = (service, k) => `${NS}:lease:${service}:${k}`;
export const DEAD_KEY = `${NS}:dead`;
export const faultKey = (kind, bookingId) => `${NS}:fault:${kind}:${bookingId}`; // kind: 'kill' (already killed once) | 'cleared' (replay fixed the simulated fault)
