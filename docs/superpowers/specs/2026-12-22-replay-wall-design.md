# Replay Wall: design

Status: built (all six steps). The numbers below are targets; measured results are in `replay-wall/reports/`.

## 1. Intent and why

The owner is learning real-time event-driven architecture and needs one proof-of-concept that lets them mark their goal at 100%. The goal's Definition of Done (verbatim):

1. Event-driven architecture fully implemented and documented
2. Message queue system handling 1000+ events/second
3. Redis Streams operational with event replay capability
4. BullMQ processing background jobs with retry logic
5. Socket.io scaling solution tested across multiple servers
6. Event schema and versioning strategy documented and enforced

The owner rejected a booking system with microservices added to it: the POC must be interesting to look at and every technology must be there because the demo needs it. The existing `mini-system/` (booking saga) stays as it is and is not part of this POC.

**The product:** a shared pixel canvas (r/place style) where many painters (people and bots) change pixel colors at once. Every change is an event in an ordered log. The canvas is only the result of applying that log, so it can be rewound, replayed and rebuilt. A control room beside the canvas shows the machinery working. A scripted "prove it" run attacks the system and an auditor reports the result.

## 2. Goals, non-goals, anti-goals

**Goals**
- Each DoD item is demonstrated by something that runs and is checked by a test or the audit, not described in prose.
- Every number quoted comes from a recorded run.
- A viewer understands the demo in under a minute (canvas, slider, dashboard).

**Non-goals**
- User accounts and authentication, and any abuse protection or rate limiting (not in scope, so the load bots are never throttled).
- Production deployment, scaling to millions of users, multi-region.
- Surviving the loss of Redis's data (see Constraints).
- Anything about bookings, payments or sagas.

**Anti-goals (a failure even if it technically works)**
- A throughput figure that cannot be reproduced, or that only counts events accepted and not events actually applied.
- Replay that "looks right" but is not checked against the live canvas.
- A schema document that nothing enforces.
- A BullMQ demo where jobs never fail.

## 3. Constraints

- Node.js (ESM, like `mini-system`), Redis, tests with `node:test`, a launcher script that starts, stops and restarts the processes.
- Redis holds everything: log, current canvas, snapshots, BullMQ queues. No per-event database transaction (the likely limit on throughput in `mini-system`; to be confirmed by the first measurement).
- Socket.IO behind a sticky load balancer. Socket.IO's documentation requires sticky sessions even when a Redis adapter is used. The Redis Streams adapter is used because the documentation states it resumes after a temporary Redis disconnection and supports connection state recovery; the pub/sub Redis adapter does not.
- BullMQ retries are configured per job with `attempts` and `backoff`; a job without `attempts` is not retried.
- If Redis loses its data, the log is lost. This is accepted for the POC; persistence settings are a builder decision and must be stated in the runbook.
- Tests use their own key namespace (as `MINI_NS` does in `mini-system`) so they never touch a running system.
- Running Docker (Redis, load balancer) is allowed only when the owner asks for it.

## 4. Approaches considered

**Build order**
1. Demo first: thin end-to-end path, then features. Rejected: the hard claims (1000+/s, surviving a killed server, replay that matches) would be tested last, when the design is fixed.
2. **Proof first (chosen, per the owner's "go with your recommendations")**: build the load generator and the auditor first against the thinnest pipe, then grow the system; the audit must stay green after every step.
3. Component by component: rejected, integration problems appear at the end.

**Log layout**
- Single log (chosen, recommended). One global order makes replay and the audit simple. A single Redis stream is expected to carry 1000+/s, to be measured in step 1.
- Tiles (N logs, one per canvas region). Order only inside a tile; replay needs a merge across tiles. Benefits (parallel readers, regional subscription) are not needed for the DoD. The mapping "pixel to log" is one function, so tiles can be switched on later if step 1 shows a single log is not enough.

**Workload ideas considered:** fleet tracker (realistic, less interesting to watch), control room only (abstract without a workload), real public firehose (depends on a third party, rates unverified), multiplayer race. The wall plus control room was chosen by the owner.

## 5. Design

### 5.1 Components

| Component | Responsibility |
|---|---|
| Ingest API | Only entry for new events. Validates against the schema, rejects invalid events with a clear error, appends valid ones to the log. |
| Event log | One Redis stream. Source of truth. Entries are never edited. |
| Projector | Consumer group reader. Applies events to the current canvas in order. Stores the last applied log id together with the canvas, updated atomically, so a redelivered event is skipped. |
| Fan-out worker | Consumer group reader. Pushes each event to the Socket.IO servers. |
| Socket.IO servers (3) | Hold browser connections. Share messages through the Redis Streams adapter. |
| Sticky load balancer | Routes a browser to the same server every time. |
| Replay service | Serves the slider: nearest snapshot at or before time T, plus a range read of the log up to T. |
| BullMQ workers | Snapshot job (canvas plus the log id it covers), timelapse-frame job, moderation job. |
| Launcher | Starts, stops, restarts and kills processes (also used by the chaos script). |
| Canvas page | Draws the canvas, sends clicks, replay slider. |
| Control room | Events/s, lag per reader, connections per server, schema versions in flight, job states and attempts. |
| Load generator, chaos script, auditor | The proof tools (5.6). |

### 5.2 Event flow
```
painter -> Ingest API (validate) -> Event log (one Redis stream)
   +-> Projector -> current canvas (+ last applied id)
   +-> Fan-out worker -> Socket.IO x3 -> browsers
   +-> every N seconds: BullMQ snapshot job -> snapshot (canvas + log id)
slider -> Replay service -> snapshot + log range -> browser
```
Browser (re)connect rule: load the current canvas together with its last applied log id, then apply pushed events with a higher id and ignore the rest. This makes duplicate delivery and reconnects safe.

### 5.3 Event model and schema versioning (DoD 6)
- Every event has: `type`, `v` (integer schema version), `eventId` (painter id plus a per-painter sequence number, used for the audit and de-duplication), `ts`, and the payload.
- First type: `PixelPlaced`. v1 = x, y, color. v2 = adds a layer (the live change used in the demo).
- Schemas are files in the repository, one per type and version.
- Enforcement: (a) the Ingest API rejects events that do not match their schema; (b) a test fails if an existing version's schema is changed in a way that breaks old events (rule: a published version is immutable; changes are a new version); (c) readers upgrade old events to the current shape on read, so history written as v1 replays after v2 exists.
- Demo requirement: switch producers from v1 to v2 while load is running; the audit passes and old history still replays.

### 5.4 Replay (DoD 3)
- Log ids are Redis stream ids (millisecond timestamp plus counter), so a time maps to an id and a range read gives the history up to that time.
- Replay to time T = nearest snapshot at or before T, then apply the log from the snapshot's id to T.
- Rebuild check: replay from an empty canvas (and separately from the latest snapshot) and compare a hash with the live canvas at the same log id.
- Replay readers do not use the live consumer groups, so scrubbing never changes the position of the projector or fan-out worker.
- Retention: the log must cover the longest replay shown in the demo. Exact trimming policy is the builder's decision and goes in the runbook.

### 5.5 Background jobs (DoD 4)
- Snapshot job runs repeatedly. Timelapse-frame job renders frames from snapshots. Moderation job checks recent events.
- Failure injection (configurable, deterministic): a job fails its first N attempts, with `attempts` and exponential `backoff`, then succeeds; another job fails every attempt and ends in the failed list.
- The control room shows each attempt and the delay before the next. Event-path throughput must not drop measurably while jobs run (measured in the final run).

### 5.6 Proof tools
- **Load generator:** N bots, each sending numbered events (`eventId` = bot id plus sequence) at a requested rate for a requested time; records everything it sent.
- **Chaos script:** kills a Socket.IO server, the projector, the fan-out worker, or a BullMQ worker during a run (stretch: restart Redis).
- **Auditor:** compares sent against applied: lost (sent, never applied), duplicated (applied twice), out of order (per bot); then rebuilds the canvas from the log and compares the hash with the live canvas. Writes a report with the measured numbers.

### 5.7 Acceptance checks per DoD item

| DoD | Check |
|---|---|
| 1. EDA implemented and documented | The whole system runs as the flow above; this document plus a runbook (how to start, load-test, kill things, read the report). |
| 2. 1000+ events/s | Sustain at least 1000 events/s for at least 5 minutes (builder may lengthen), "handled" = applied to the canvas by the projector. Report: achieved rate, ingest-to-canvas latency (median and 99th percentile), ceiling found by increasing the rate. The auditor reports lost 0, duplicated 0, out of order 0. |
| 3. Streams with replay | Replay to a chosen time; rebuild from zero and from a snapshot both hash-match live. |
| 4. BullMQ with retry | Injected-failure job shows retries with growing delays and ends as designed; failed list visible. |
| 5. Socket.IO across servers | 3 servers, browsers on different servers, one server killed under load; clients recover and every browser's canvas matches live afterwards. |
| 6. Schema and versioning | Documented; invalid events rejected; breaking-change check fails when it should; v1 to v2 under load with a passing audit. |

### 5.8 Build order (proof first)
1. Pipe and proof: ingest, log, projector, load generator, auditor; measure throughput.
2. Replay and snapshots.
3. Schemas, validation, v2 under load.
4. Live wall: 3 Socket.IO servers, sticky balancing, kill test.
5. BullMQ jobs with failure injection.
6. Control room and the scripted final run with the report.

The auditor must be green after every step. Each piece is written test first.

## 6. Decisions

**Decided by the owner:** the DoD; not a booking system; the Replay Wall with a control room; the proof-first build order; "go with your recommendations" for the choices marked below.

**My calls (the owner can change them):**
- Single log first, tiles optional later (mapping function kept in one place).
- New folder `replay-wall/`, Node and Redis, separate from `mini-system/`.
- No per-event Postgres transaction.
- Sustain target: 1000 events/s for 5 minutes, measured at the projector.
- Event identity `eventId` = painter id plus sequence, used for audit and de-duplication.
- Browser reconnect rule in 5.2.

**More calls, made after a builder review (all changeable):**
- **Fan-out and consistency.** The fan-out worker sends events in small batches (for example every 50 ms), each carrying its log id. The Socket.IO adapter delivers each batch to all 3 servers, and each server pushes it to its own browsers. Consistency is eventual: after load stops and a short settle time, every viewer's canvas must equal the live canvas. The kill test checks it that way, with Node `socket.io-client` programs as viewers (no browser automation). The page itself is checked by hand, not by automated tests.
- **Load test scope.** The load generator runs on the same machine, and the report states the hardware. There are two runs: step 1 on the bare pipe (finds the ceiling), and a final run with the wall, 3 Socket.IO servers and BullMQ jobs all running, which must also sustain 1000 events/s. Several ingest processes are allowed, and pipelining or batching Redis writes at ingest and batched reads in the projector are allowed. The projector stays one reader and applies events strictly in log order.
- **Duplicates.** The Ingest API does not de-duplicate. The load bots never resend an event. The auditor counts any repeated `eventId` in the log as a failure. This is a stated limit of the POC (clients that retry could create duplicates).
- **Snapshots and trimming.** Replay can always fall back to an older snapshot or to a rebuild from zero. The log is not trimmed during the POC. If a trimming policy is added later, it may trim only up to the oldest snapshot that is kept. Snapshot jobs therefore are not on the critical path for correctness, only for replay speed.
- **v2 layer.** v2 adds an optional `layer` field; v1 events upgrade to `layer` 0. The field is stored in the event, and the canvas stays single-layer and shows no layers.
- **Moderation job.** It only records flags (in a list the control room shows). It never changes the canvas, so "canvas = the log applied in order" stays true.
- **Redis.** The existing Redis container (`eda-redis`, port 6380) is reused with a separate key namespace. The launcher does not start Redis; the runbook says it must be running at `REDIS_URL`. BullMQ needs Redis set to not evict keys (`maxmemory-policy noeviction`); the builder checks this against the current docs and the Redis version.

## 7. Left to the builder
Canvas size and number of colors (suggested: 512 by 512, 16 colors); canvas storage format in Redis; snapshot interval; log retention and trimming policy; the sticky load balancer (nginx in Docker, or a small Node proxy); latency targets beyond reporting them; control-room layout; the exact failure-injection settings; Redis persistence settings; names of files and processes.

## 8. Known risks
- The single log or the Socket.IO fan-out may not reach 1000+/s; step 1 measures the log and projector, step 4 the fan-out. If a limit is found, tiles or batching are the first options.
- Sending every pixel to every browser may be the real bottleneck, not the log.
- A log that is never trimmed grows; retention must be sized for the longest demo.
- Chaos results depend on the machine; the report states the hardware.
