# Mini booking system Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build the approved mini booking system: a web page, an API, an orchestrated saga over 4 Redis lanes, 2 Payments copies with lane leases, real crashes and service stops, all started by one command.

**Architecture:** Five kinds of Node processes (api, orchestrator, seats, payments x2, tickets), each with its own Postgres schema, outbox and inbox, talking only through 4 Redis streams ("lanes") chosen by booking id. One shared infrastructure library (`shared/`) holds leases, lane loops, inbox, relay and dead-letter. The saga flow, undo order and handlers stay readable in the service files.

**Tech Stack:** Node.js ESM, `node:http`, `socket.io`, `pg`, `redis`, `jsonwebtoken`, `node:test`. Plain HTML + vanilla JS page.

**Spec:** `mini-system/docs/design.md` (approved). Reuse logic from `saga-orchestration/demo.js` (orchestrator, tombstones, provider idempotency), `lane-ownership/demo.js` (leases, lane loop, takeover), `event-ordering/demo.js` (relay per lane), `socketio/server.js` (JWT handshake, rooms).

## Global Constraints

- Node.js ESM only. `node:http` + `socket.io`; **no Express**, no front-end framework, no build step, no ORM.
- Versions as in the other demos: `pg ^8.23.1`, `redis ^6.4.0`, `socket.io ^4.8.4`, `jsonwebtoken ^9.0.3`; `socket.io-client ^4.8.4` for tests.
- Postgres `postgres://postgres:eda-demo@localhost:5433/postgres` and Redis `redis://localhost:6380` by default; env vars `DATABASE_URL`, `REDIS_URL`. One schema per service named `${NS}_${service}`; `NS` = env `MINI_NS`, default `mini`. Every Redis key starts with `${NS}:`.
- 4 lanes `${NS}:lane:0..3`; lane = md5(key) mod 4. Lease 600ms TTL, renewed every 100ms; non-favourite lane taken after 300ms free; unfinished event claimed after 300ms idle; 3 attempts then dead-letter `${NS}:dead`; saga deadline 8000ms (env `SAGA_DEADLINE_MS` may override for tests).
- Event `EVT-1`, 10 seats, price 10000 cents per attendee, 1 to 4 attendees, name 1 to 50 chars after trim, codes `SAVE10` (10% off) and `HALF` (50% off), case-insensitive, anything else rejected with 422.
- JWT HS256, 1h, users `alice`, `bob`, `carol`, no passwords; secret from `JWT_SECRET` or random at API start.
- Simulate flags honoured only when `DEMO_MODE=1`; only boolean `true` counts. Stop durations 5, 10 or 20 seconds; stoppable services `seats`, `tickets`, `orchestrator`, `payments` (both copies), never `api`. Launcher control endpoint listens on `127.0.0.1` only and exists only in demo mode.
- Ports: API `API_PORT` default 3000, launcher control `CONTROL_PORT` default 3001.
- Nothing is called verified unless the command was run and its output seen. Commit messages end with the `Co-Authored-By: Claude Sonnet 5.5 <noreply@anthropic.com>` line. The git root is `real-time-eda/`; paths below are relative to it.

## Review Focus

Failure modes the spec implies but no spec line pins down; each has a test in the task named:
1. Another user's booking id on `GET /bookings/:id` answers 404, same as a missing one (Task 5).
2. Malformed JSON → 400, body over 10 KB → 413, on every POST (Task 5).
3. Simulate flags sent when demo mode is off, or as non-boolean values (`"true"`, `1`), have no effect (Task 5).
4. Replay with an empty dead-letter stream returns 0 and does nothing; a second stop request for an already stopped service is ignored (Tasks 2 and 7).
5. An attendee name like `<img src=x onerror=alert(1)>` is stored as given and shown as text, never as HTML (Tasks 5 and 9).

---

## File Structure

```
mini-system/
  package.json  .gitignore (none: root one applies)  README.md
  start.js              launcher: spawns services, restarts, control endpoint
  reset.js              drops ${NS}_* schemas and ${NS}:* keys
  shared/config.js      constants, env, laneOf, key helpers
  shared/db.js          openDb(service, ddl): pool, tx(), outbox + inbox tables
  shared/lanes.js       startService(): leases, lane loops, inbox consume, relay, retries, dead-letter
  shared/dead.js        listDead(), replayDead()
  shared/run.js         runIfMain(importMetaUrl, start): SIGTERM-safe entrypoint helper
  seats/index.js  payments/index.js  tickets/index.js   each exports start(), runs itself when launched
  orchestrator/index.js
  api/index.js          http + socket.io + consumer, exports start()
  api/booking.js        validateBooking(), pure
  api/status.js         nextStatus(), pure
  web/index.html
  test/ns.js            random MINI_NS + cleanup for tests
  test/probe.js         in-process probe service for component tests
  test/*.test.js        node:test files
  test/e2e.test.js  test/helpers.js
```

## Message shapes (used by every task)

Stream entry fields: `{ id: <uuid>, type, key, data: <JSON string> }`. `key` picks the lane: the booking id, or `EVT-1` for `seats.changed`. Parsed `data`:
- `booking.requested`: `{ bookingId, userId, seats, amount, simulate }` (`amount` in cents; `seats` = attendee count)
- commands `seats.hold`, `seats.release`, `payments.charge`, `payments.refund`, `tickets.issue`, `tickets.void`: `{ bookingId, seats, amount, simulate }`
- replies `seats.held`, `seats.rejected`, `seats.released`, `payment.succeeded`, `payment.failed`, `payment.refunded`, `ticket.issued`, `ticket.failed`, `ticket.voided`: `{ bookingId, reason? }`
- terminal `booking.confirmed`, `booking.cancelled`, `booking.rejected`: `{ bookingId, reason? }`
- `seats.changed`: `{ available }`
- `simulate`: `{ paymentDeclines, ticketFails, refundFails, ticketsDown, killPaymentsCopy }`, booleans.

---

### Task 1: Skeleton, config, database helper

**Files:**
- Create: `mini-system/package.json`, `mini-system/shared/config.js`, `mini-system/shared/db.js`, `mini-system/reset.js`, `mini-system/test/ns.js`, `mini-system/test/db.test.js`

**Interfaces:**
- Produces `shared/config.js`: `NS, DATABASE_URL, REDIS_URL, API_PORT, CONTROL_PORT, DEMO_MODE (boolean), LANES, LEASE_TTL_MS, TICK_MS, GRACE_MS, CLAIM_IDLE_MS, MAX_ATTEMPTS, SAGA_DEADLINE_MS, EVENT_ID, TOTAL_SEATS, PRICE_CENTS`, `laneOf(key: string): number`, `schemaOf(service: string): string`, `laneKey(k: number): string`, `leaseKey(service: string, k: number): string`, `DEAD_KEY: string`, `faultKey(kind: 'kill' | 'cleared', bookingId: string): string`.
- Produces `shared/db.js`: `openDb(service: string, ddl: string): Promise<Db>` with `Db = { pool, tx<T>(fn: (c, emit) => Promise<T>): Promise<T>, close(): Promise<void> }` and `emit(type: string, key: string, data: object): Promise<void>`.
- Produces `test/ns.js`: importing it sets `process.env.MINI_NS` to `minitest_<6 hex>` if unset; exports `cleanup(): Promise<void>` (drops that namespace's schemas and keys).

- [ ] **Step 1: Write the failing tests** in `test/db.test.js` (import `./ns.js` first, then `config.js`, `db.js` dynamically):
  - `laneOf is stable and in range`: same key twice gives the same number in 0..3; 20 different keys use at least 2 lanes.
  - `tx commits state and outbox row together`: ddl `CREATE TABLE IF NOT EXISTS t (v int)`; inside `tx` insert a row and `emit('x.y', 'k1', {a:1})`; afterwards `t` has 1 row and `outbox` has 1 row with `type='x.y'`, `key='k1'`, `lane = laneOf('k1')`, `published_at IS NULL`.
  - `tx rolls back state and outbox row together`: throw inside `tx`; both tables are empty.
  - `openDb is safe to call concurrently`: `Promise.all` of three `openDb('same', ddl)` resolves.
  - `after(cleanup)`.
- [ ] **Step 2: Run** `cd mini-system && npm install && node --test test/db.test.js`. Expected: FAIL (modules missing).
- [ ] **Step 3: Implement** `package.json` (`type: module`; scripts `start: node start.js`, `reset: node reset.js`, `test: node --test --test-concurrency=1 test/`; the dependencies in Global Constraints), `config.js`, `db.js`, `reset.js`. `openDb` runs `CREATE SCHEMA IF NOT EXISTS`, then the common DDL plus `ddl` under `pg_advisory_lock(hashtext(schema))`, all idempotent. Common tables: `outbox(id bigserial PK, event_id uuid NOT NULL DEFAULT gen_random_uuid(), type text, key text, lane int, data jsonb, published_at timestamptz)` with an index on `(lane, id) WHERE published_at IS NULL`, and `inbox(event_id uuid PRIMARY KEY)`. Pool `max: 8`, `search_path` set to the schema. `reset.js` drops every schema starting with `${NS}_` and deletes `${NS}:*` keys.
- [ ] **Step 4: Run** the same command. Expected: 4 tests pass.
- [ ] **Step 5: Commit** `mini-system/package.json mini-system/package-lock.json mini-system/shared mini-system/reset.js mini-system/test` with message `feat(mini-system): config and database helper with outbox/inbox`.

---

### Task 2: Lanes, leases, inbox, relay, retries, dead-letter

**Files:**
- Create: `mini-system/shared/lanes.js`, `mini-system/shared/dead.js`, `mini-system/shared/run.js`, `mini-system/test/probe.js`, `mini-system/test/lanes.test.js`

**Interfaces:**
- Consumes: Task 1 `config.js`, `openDb`.
- Produces `shared/lanes.js`: `startService({ name: string, copy: string, db: Db, prefer?: number[], handlers: Record<string, Handler> }): Promise<Service>` where
  `Handler = (c, emit, data: object, msg: { id: string, type: string, key: string }, ctx: { after(fn: () => void): void, redis, copy: string }) => Promise<void>` and
  `Service = { stop(): Promise<void>, crash(): Promise<void>, owned(): number[], redis }`. Key `'*'` in `handlers` handles any type without its own handler; types with no handler are acked and skipped.
- Produces `shared/dead.js`: `listDead(redis): Promise<Array<{ id, type, key, data, service, lane, reason }>>`, `replayDead(redis): Promise<number>` (sets `faultKey('cleared', data.bookingId)` for entries with a booking id, re-adds the entry to its lane with the **same event id**, deletes it from the dead stream, returns the count).
- Produces `shared/run.js`: `runIfMain(importMetaUrl: string, start: () => Promise<{ stop(): Promise<void> }>): void`: when the file is the process entrypoint, starts it and stops it on SIGTERM/SIGINT then exits 0.
- Produces `test/probe.js`: `makeProbe(): Promise<{ send(type, key, data): Promise<void>, seen: Msg[], waitFor(pred: (m) => boolean, ms?: number): Promise<Msg>, db, stop(): Promise<void> }>`: a service named `probe` (copy `P`) owning all lanes, recording every message (`'*'` handler), and sending through its own outbox.

- [ ] **Step 1: Write the failing tests** in `test/lanes.test.js` using `makeProbe` and extra `startService` instances:
  - `a message sent through the outbox reaches the handler once and the outbox row is marked published`.
  - `the same event id delivered twice runs the handler once` (XADD the same `id` twice).
  - `messages of one key are handled in order`: 20 messages over 5 keys; for each key the handler saw them in sent order.
  - `a failing handler is retried then dead-lettered after 3 attempts, and the lane moves on`: the next message on that lane is handled afterwards; the dead entry has `service`, `lane`, `reason`.
  - `unreadable data is dead-lettered at once` (1 attempt, worker keeps running).
  - `a type without a handler is acknowledged and skipped`.
  - `two copies split the lanes by preference`: copy A `prefer [0,1]`, copy B `prefer [2,3]` → `owned()` is `[0,1]` and `[2,3]`.
  - `when a copy crashes the other takes all lanes within 2 seconds and unpublished outbox rows of those lanes are relayed in id order`.
  - `a slow handler keeps its lane (lease renewed), nobody steals it` (handler sleeps 1200ms; other copy's `owned()` never contains that lane).
  - `replayDead re-publishes dead entries with the same event id, empties the dead stream, and returns 0 when it is empty` (Review Focus 4).
- [ ] **Step 2: Run** `node --test test/lanes.test.js`. Expected: FAIL (modules missing).
- [ ] **Step 3: Implement** `lanes.js` by porting `lane-ownership/demo.js` `startCopy` (lease via `SET NX PX`, renewal with the compare-and-extend Lua script, `GRACE_MS` for non-favourite lanes, `stillMine` check before each event, claim pending first, no new reads while an entry is pending) and adding:
  - consumer groups `name` on every lane created at start (`MKSTREAM`, ignore `BUSYGROUP`); consumer name `${name}-${copy}`;
  - per message: parse `data` (failure → dead-letter now); `db.tx`: insert `inbox(event_id)` first (`ON CONFLICT DO NOTHING`; conflict → skip), run the handler, commit, then run `ctx.after` callbacks, then `XACK`; `deliveriesCounter > MAX_ATTEMPTS` → write `{...entry, service, lane, reason}` to `DEAD_KEY` and ack;
  - **a relay per owned lane**: loop every ~50ms, `SELECT ... WHERE lane=$1 AND published_at IS NULL ORDER BY id LIMIT 50 FOR UPDATE` (plain `FOR UPDATE`, **no SKIP LOCKED**, which reorders), `XADD` to the lane, set `published_at`, in one transaction.
  `crash()` stops loops without releasing leases; `stop()` releases leases it owns first.
- [ ] **Step 4: Run** the same command. Expected: all tests pass.
- [ ] **Step 5: Commit** `mini-system/shared mini-system/test` with `feat(mini-system): lanes with leases, inbox, per-lane relay and dead-letter`.

---

### Task 3: Seats, Payments, Tickets

**Files:**
- Create: `mini-system/seats/index.js`, `mini-system/payments/index.js`, `mini-system/tickets/index.js`, `mini-system/test/participants.test.js`

**Interfaces:**
- Consumes: Task 2 `startService`, `openDb`, `runIfMain`, `faultKey`, `makeProbe`.
- Produces: each file exports `start(opts?: { copy?: string }): Promise<{ stop(), crash() }>` (default copy `'A'`; payments `A` prefers lanes `[0,1]`, `B` prefers `[2,3]`, the others prefer all four lanes) and runs itself via `runIfMain(import.meta.url, () => start({ copy: process.env.COPY }))`. Service name = folder name; DB service name = same.
- Behaviour: commands in, replies out with the shapes above. Port the handlers of `saga-orchestration/demo.js` (tombstones: a `RELEASED`/`CANCELLED` row stops a later hold/charge/issue). Differences from the demo:
  - seats: table `inventory(event_id PK, available int CHECK >= 0)` seeded with `EVT-1`/10 at start (and emit `seats.changed {available}` then); every inventory change emits `seats.changed` with key `EVT-1`.
  - payments: fake provider tables `provider_charges(key PK, ok bool, amount int)` and `provider_refunds(key PK, amount int)` written with **autocommit through `db.pool`, outside the handler transaction** (the provider is external and must survive a rollback or crash); keys `charge-<bookingId>` and `refund-<bookingId>`; `simulate.paymentDeclines` → `payment.failed` reason `card declined`; `simulate.refundFails` and no `faultKey('cleared', id)` marker → throw `payment provider unavailable`; `simulate.killPaymentsCopy`: after the provider call and before commit, if `redis.set(faultKey('kill', id), '1', { NX: true })` succeeds → `process.kill(process.pid, 'SIGKILL')`.
  - tickets: `simulate.ticketFails` → `ticket.failed` reason `ticket printer jammed`; `simulate.ticketsDown` on `tickets.issue` → throw `tickets service unavailable`.

- [ ] **Step 1: Write the failing tests** in `test/participants.test.js` (each test starts the service in-process with `makeProbe`; clean namespace per file):
  - seats: `hold 2 → seats.held and seats.changed {available:8}`; `hold 20 → seats.rejected reason 'sold out'`; `release after hold restores 10 and replies seats.released`; `release before hold leaves a tombstone: the later hold changes nothing` (available stays 10).
  - payments: `charge → payment.succeeded; the same command sent twice with different event ids charges the provider once` (`provider_charges` has 1 row); `paymentDeclines → payment.failed`; `refund after charge → payment.refunded and net money 0`; `refund with refundFails is dead-lettered after 3 attempts; after setting the cleared marker and replayDead the refund succeeds`; `a copy-B payments service owns lanes 2,3` (prefer check).
  - tickets: `issue → ticket.issued`; `ticketFails → ticket.failed`; `void after issue → ticket.voided and row VOIDED`; `void before issue → tombstone, later issue does nothing`; `ticketsDown → dead-lettered`.
- [ ] **Step 2: Run** `node --test test/participants.test.js`. Expected: FAIL.
- [ ] **Step 3: Implement** the three services as described.
- [ ] **Step 4: Run** the same command. Expected: all pass. (The SIGKILL branch is exercised in Task 8.)
- [ ] **Step 5: Commit** `mini-system/seats mini-system/payments mini-system/tickets mini-system/test` with `feat(mini-system): seats, payments and tickets services`.

---

### Task 4: Orchestrator

**Files:**
- Create: `mini-system/orchestrator/index.js`, `mini-system/test/orchestrator.test.js`

**Interfaces:**
- Consumes: Tasks 2 and 3. Port `FLOW`, `REPLIES`, `onReply`, `sweepTimeouts` and the `sagas` table from `saga-orchestration/demo.js`; `request` now holds `{ seats, amount, simulate }`.
- Produces: `start(): Promise<{ stop(), crash() }>` (name `orchestrator`, one copy, owns all lanes), self-running via `runIfMain`. Adds handler `booking.requested` → insert saga `RUNNING`, stack `['seats']`, deadline `now() + SAGA_DEADLINE_MS`, emit `seats.hold` (`ON CONFLICT DO NOTHING`, no emit on conflict). Emits terminal events `booking.confirmed|cancelled|rejected` with key = booking id. The sweep runs every 100ms using `FOR UPDATE SKIP LOCKED` on the saga row only (not the outbox).

- [ ] **Step 1: Write the failing tests** in `test/orchestrator.test.js` (probe sends `booking.requested`; real seats, payments, tickets and orchestrator in-process; `SAGA_DEADLINE_MS=1500` set before imports). Assert the exact message trail per booking (types in order, as in the orchestration demo):
  - happy path: `booking.requested, seats.hold, seats.held, payments.charge, payment.succeeded, tickets.issue, ticket.issued, booking.confirmed`.
  - sold out (seats 20): `booking.requested, seats.hold, seats.rejected, booking.rejected`.
  - `paymentDeclines`: `... payment.failed, seats.release, seats.released, booking.cancelled`.
  - `ticketFails`: `... ticket.failed, payments.refund, payment.refunded, seats.release, seats.released, booking.cancelled`; money net 0, seats back to 10.
  - `ticketsDown`: saga ends `CANCELLED` with reason `timed out` after the deadline; charge `REFUNDED`, seats `RELEASED`, no leftover `COMPENSATING` row.
  - `refundFails`: saga stays `COMPENSATING`, dead stream has 1 entry; after `replayDead` the saga reaches `CANCELLED`.
  - race: two bookings of 6 seats each at once → one `booking.confirmed`, one `booking.rejected`; seats left 4.
  - restart: `crash()` the orchestrator after the `payment.succeeded` is sent but before `tickets.issue` is seen, start a new one → the booking still ends `booking.confirmed` and `tickets.issue` appears once.
- [ ] **Step 2: Run** `node --test test/orchestrator.test.js`. Expected: FAIL.
- [ ] **Step 3: Implement** the orchestrator.
- [ ] **Step 4: Run** the same command. Expected: all pass.
- [ ] **Step 5: Commit** `mini-system/orchestrator mini-system/test` with `feat(mini-system): saga orchestrator`.

---

### Task 5: API core (auth, validation, bookings, idempotency)

**Files:**
- Create: `mini-system/api/index.js` (HTTP part), `mini-system/api/booking.js`, `mini-system/test/api.test.js`, `mini-system/test/booking.test.js`

**Interfaces:**
- Consumes: Tasks 1 and 2.
- Produces `api/booking.js`: `validateBooking(body: unknown, opts: { demoMode: boolean }): { ok: true, attendees: Array<{ name: string, code?: string, priceCents: number }>, totalCents: number, simulate: Record<string, boolean> } | { ok: false, errors: string[] }`. Pure.
- Produces `api/index.js`: `start(opts?: { port?: number }): Promise<{ stop(), port: number, io }>`; self-running via `runIfMain`. API schema tables: `bookings(id text PK, user_id text, idem_key text, body_hash text, status text, attendees jsonb, total_cents int, simulate jsonb, reason text, needs_attention bool DEFAULT false, created_at timestamptz DEFAULT now(), UNIQUE (user_id, idem_key))`, `seats_view(event_id text PK, available int)`.
- Routes: `POST /login {user}` → `{ token, user }` or 401; `POST /bookings` (Bearer, header `Idempotency-Key` 1 to 100 chars) → `202 { id, status: 'PENDING', totalCents }` for a new booking (booking row + `booking.requested` outbox row in **one transaction**), `200` with the existing booking for a repeated key and same body hash (sha256 of canonical JSON of `{attendees, simulate}`), `409` for the same key with a different body, `422 { errors }` for invalid input, `400` for malformed JSON or a missing key, `413` over 10 KB; `GET /bookings` (own, newest first); `GET /bookings/:id` (own only; others and unknown ids answer 404); `GET /seats` → `{ available, total }`; `GET /` serves `web/index.html` (404 until Task 9). Booking id `b-<8 hex>`.

- [ ] **Step 1: Write the failing tests.** `test/booking.test.js` (pure): empty or missing `attendees` → errors; 5 attendees → error; empty or 51-char name (after trim) → error; code `NOPE` → error; `save10` → `priceCents 9000`; `HALF` → 5000; no code → 10000; total is the sum; flags `{ paymentDeclines: true }` kept with `demoMode: true`, dropped with `demoMode: false`; `"true"` and `1` are dropped even in demo mode (Review Focus 3). `test/api.test.js` (API in-process, Postgres + Redis, no other services): login ok, unknown user 401; missing token 401; invalid JSON 400 and a body over 10 KB 413 (Review Focus 2); missing `Idempotency-Key` 400; `POST /bookings` returns 202 and stores a `PENDING` row plus one `booking.requested` outbox row with the right `seats` and `amount`; repeating with the same key returns 200 with the same id and no second row; same key different body 409; name `<img src=x onerror=alert(1)>` is stored verbatim (Review Focus 5); alice's booking is 404 for bob (Review Focus 1); a booking with the flags while demo mode is off stores `simulate: {}`.
- [ ] **Step 2: Run** `node --test test/booking.test.js test/api.test.js`. Expected: FAIL.
- [ ] **Step 3: Implement** `booking.js` and the HTTP part of `index.js` (`node:http`, JSON helper with the 10 KB limit as in `socketio/server.js`, JWT via `jsonwebtoken` HS256 1h, users alice/bob/carol).
- [ ] **Step 4: Run** the same command. Expected: all pass.
- [ ] **Step 5: Commit** `mini-system/api mini-system/test` with `feat(mini-system): API with login, validation, pricing and idempotent bookings`.

---

### Task 6: API live updates (consumer, Socket.IO, seats view, dead-letter, replay)

**Files:**
- Modify: `mini-system/api/index.js`
- Create: `mini-system/api/status.js`, `mini-system/test/live.test.js`, `mini-system/test/status.test.js`

**Interfaces:**
- Consumes: Task 5 `start`, Task 2 `startService`, `listDead`, `replayDead`.
- Produces `api/status.js`: `nextStatus(current: string, type: string): string`. `seats.held` → `SEATS HELD`; `payment.succeeded` → `PAID`; `booking.confirmed` → `CONFIRMED`; undo commands `tickets.void`, `payments.refund`, `seats.release` → `CANCELLING`; `booking.cancelled` → `CANCELLED`; `booking.rejected` → `REJECTED`; any other type, and any change away from `CONFIRMED`, `CANCELLED` or `REJECTED`, returns `current`.
- The API runs `startService({ name: 'api', copy: 'A', handlers: { '*': ... } })` owning all lanes. The `'*'` handler (inside the inbox transaction): for messages with `data.bookingId`, update the booking status and `reason`; clear `needs_attention` on a terminal status; for `seats.changed` upsert `seats_view`. Via `ctx.after`: emit to room `user:<id>` the Socket.IO events `log { bookingId, at, type, text }` (every message of that user's bookings) and `booking { id, status, reason, needsAttention }`; emit to everyone `seats { available }`.
- Socket.IO handshake auth as in `socketio/server.js` (`jwt.verify`, HS256, `socket.data.user`; no token or bad token → `unauthorized`), socket joins `user:<id>`.
- Dead-letter poll every 500ms: for entries whose `type` is an undo command, set `needs_attention = true` on that booking and emit `booking`. Demo-only routes (JWT, `DEMO_MODE`): `POST /demo/replay` → `{ replayed: number }` (calls `replayDead`); `POST /demo/stop` is added in Task 7.

- [ ] **Step 1: Write the failing tests.** `test/status.test.js`: each mapping above; `CONFIRMED` never changes; `CANCELLING` then `CANCELLED`. `test/live.test.js` (API + all services in-process, `socket.io-client`): a socket without a token is rejected; alice receives `log` and `booking` events for her booking in order ending `CONFIRMED`; bob's socket receives none of alice's `log` events but does receive `seats`; a reload (`GET /bookings`) shows the final status; after `refundFails` the booking shows `needsAttention: true`, then `POST /demo/replay` returns 1 and it ends `CANCELLED` with `needsAttention: false`; `POST /demo/replay` with nothing dead returns `{ replayed: 0 }` (Review Focus 4); `GET /seats` equals the last pushed `seats` value.
- [ ] **Step 2: Run** `node --test test/status.test.js test/live.test.js`. Expected: FAIL.
- [ ] **Step 3: Implement** `status.js` and the live part of `index.js`.
- [ ] **Step 4: Run** the same command plus `node --test test/api.test.js`. Expected: all pass.
- [ ] **Step 5: Commit** `mini-system/api mini-system/test` with `feat(mini-system): live booking status, seats view and replay over Socket.IO`.

---

### Task 7: Launcher, control endpoint, stop-a-service

**Files:**
- Create: `mini-system/start.js`, `mini-system/test/launcher.test.js`
- Modify: `mini-system/api/index.js` (add `POST /demo/stop`, state polling)

**Interfaces:**
- Produces `start.js` (a script, not a module): spawns `node api/index.js`, `orchestrator/index.js`, `seats/index.js`, `payments/index.js` with `COPY=A` and again with `COPY=B`, `tickets/index.js`, all with `DEMO_MODE=1` inherited plus the current env; prefixes each output line with a coloured service name; restarts a child that exits (not during shutdown) after 3000ms unless it is held; on SIGINT/SIGTERM sends SIGTERM to all children (SIGKILL after 2s) and exits.
- Control server `http` on `127.0.0.1:CONTROL_PORT` (only when `DEMO_MODE=1`): `POST /stop { service, seconds }` → 200 `{ ok: true }`; 400 for a service outside `seats|tickets|orchestrator|payments` or seconds outside `5|10|20`; **a service that is already held is ignored** with 200 `{ ok: true, ignored: true }`. Stopping kills the child(ren) (SIGTERM, SIGKILL after 2s) and holds restart until the time is over. `GET /state` → `{ stopped: { <service>: <ms remaining> } }`.
- `api/index.js`: `POST /demo/stop { service, seconds }` (JWT, demo mode only) validates the same lists and forwards to the control endpoint; the API polls `GET /state` every 500ms and, on change, emits `service { service, stopped: boolean, seconds? }` to everyone and a `log` line `demo: <service> stopped for <n>s` / `demo: <service> is back` to the requesting user's room.

- [ ] **Step 1: Write the failing test** `test/launcher.test.js`: spawn `node start.js` with random `MINI_NS`, `API_PORT=3100`, `CONTROL_PORT=3101`; wait until `GET /seats` answers 200; then assert: `POST /stop` for `api` and for `tickets` with 7 seconds → 400; `tickets` 5 seconds → 200 and `/state` lists `tickets`; the same request again → `ignored: true` (Review Focus 4); `/state` is empty again within 9 seconds and `GET /seats` still answers; kill one `payments` child with SIGKILL → it is restarted within 6 seconds (a new pid listed in `ps` by command line is acceptable; or assert via lease owner change in Redis); SIGTERM to the launcher → all children gone within 5 seconds. Clean the namespace at the end.
- [ ] **Step 2: Run** `node --test test/launcher.test.js`. Expected: FAIL.
- [ ] **Step 3: Implement** `start.js` and the API additions.
- [ ] **Step 4: Run** the same command. Expected: passes. Also run `npm start` by hand for 10 seconds and Ctrl+C: all processes stop.
- [ ] **Step 5: Commit** `mini-system/start.js mini-system/api mini-system/test` with `feat(mini-system): launcher with restart and stop-a-service control`.

---

### Task 8: End-to-end suite

**Files:**
- Create: `mini-system/test/helpers.js`, `mini-system/test/e2e.test.js`

**Interfaces:**
- Consumes: everything. `helpers.js` exports `bootSystem(): Promise<{ base: string, stop(): Promise<void> }>` (spawns `node start.js` with random `MINI_NS`, `API_PORT=3200`, `CONTROL_PORT=3201`, waits for `/seats`, `stop` = SIGTERM + cleanup), `login(base, user): Promise<string>`, `book(base, token, body, key?): Promise<Response>`, `watch(base, token): Promise<{ events: any[], until(pred, ms?): Promise<any>, close() }>` (Socket.IO client collecting `log`/`booking`/`seats`/`service` events), `ids(n)`: helper to build attendee lists.

- [ ] **Step 1: Write the scenarios** in `test/e2e.test.js`, one `test()` each, sharing one booted system (seats are limited, so tests run in order and use `before` to reset nothing; each test states the seats it expects). Assert final booking status via `GET /bookings/:id`, the event-log order via the watched events, and seats via `GET /seats`:
  1. happy path, 2 attendees with `SAVE10` on one: total 19000, ends `CONFIRMED`, log order `seats.hold → seats.held → payments.charge → payment.succeeded → tickets.issue → ticket.issued → booking.confirmed`.
  2. `422` for empty attendees and for a bad code; nothing created.
  3. double click: same key twice → same id, one booking, seats reduced once.
  4. `paymentDeclines` → `CANCELLED`, seats unchanged.
  5. `ticketFails` → `CANCELLED`, log shows `payments.refund` before `seats.release`.
  6. `refundFails` → `CANCELLING` with `needsAttention`, `POST /demo/replay` → `CANCELLED`.
  7. `ticketsDown` → `CANCELLED` after ~8s with reason `timed out`.
  8. `killPaymentsCopy`: the booking still ends `CONFIRMED`; Redis `faultKey('kill')` exists; the payments provider table shows exactly **one** charge for it; the dead PID is replaced by the launcher.
  9. stop `tickets` 5s while a booking runs → ends `CONFIRMED` late (after the stop ended); no dead-letter; stop `tickets` 20s → booking `CANCELLED` timed out, and after tickets returns the ticket row is not `ISSUED`.
  10. stop `orchestrator` 5s mid-saga → the booking still reaches a terminal status after the restart, with no repeated `tickets.issue`.
  11. race: alice and bob book the last seats at the same time → one `CONFIRMED`, one `REJECTED`, seats 0 (arrange seats first with earlier bookings).
  12. security: Socket.IO without token rejected; bob never receives alice's `log` events; `GET /bookings/:id` of another user is 404.
- [ ] **Step 2: Run** `node --test test/e2e.test.js`. Expected: FAIL first on missing helpers, then run scenario by scenario until green; fix defects in the earlier tasks' code (and say so in the commit).
- [ ] **Step 3: Run the whole suite** `npm test`. Expected: all pass, no leftover `minitest_*` schemas (`psql` count 0) or `minitest*` keys (Redis scan empty).
- [ ] **Step 4: Commit** `mini-system/test` (and any fixes) with `test(mini-system): end-to-end scenarios`.

---

### Task 9: The page, README, final check

**Files:**
- Create: `mini-system/web/index.html`, `mini-system/README.md`

**Interfaces:**
- Consumes: the API routes and Socket.IO events of Tasks 5 to 7. The page opens `/socket.io/socket.io.js` from the API.

- [ ] **Step 1: Implement** `web/index.html` per section 7.9 of the design: login dropdown (alice, bob, carol); seats left (live); attendee rows (name, optional code, add/remove, max 4); simulate checkboxes (the five flags) and the stop row (service dropdown, 5/10/20, Stop button, a "stopped" marker per service); **Book** button (new `Idempotency-Key` per new form content, same key reused for a repeated click on unchanged content); current booking status line (`PENDING → SEATS HELD → PAID → CONFIRMED`, or `CANCELLING → CANCELLED`, `REJECTED`, `CANCELLING (needs attention)`); live event log; my bookings list; **Replay failed messages** button; inline 422/409 messages. **All user-supplied text (names, reasons) is inserted with `textContent`, never `innerHTML`** (Review Focus 5). Demo controls are hidden if the API reports demo mode off (`GET /seats` includes `demo: boolean`; add it to the API response in this task with its test).
- [ ] **Step 2: Write `README.md`**: prerequisites (the two containers), `npm install`, `npm start`, open `http://localhost:3000`, what each simulate box does, `npm test`, `npm run reset`.
- [ ] **Step 3: Check the page** with the browser tools (or by hand): login as alice, book 2 attendees, watch it reach `CONFIRMED`; then each simulate box once; kill a Payments copy and see the takeover in the log; stop Tickets for 5s; submit the name `<img src=x onerror=alert(1)>` and confirm it appears as text and no alert fires; reload and confirm the state returns. Record what was seen.
- [ ] **Step 4: Run** `npm test` once more. Expected: all pass.
- [ ] **Step 5: Commit** `mini-system/web mini-system/README.md mini-system/api` with `feat(mini-system): web page and README`.

---

## Self-review notes

- Spec coverage: sections 2 to 4 (goals, non-goals) → Tasks 1 to 9 and Global Constraints; 7.1 → Tasks 3, 4, 5, 7; 7.2 → Task 2; 7.3 → Tasks 1 and 2; 7.4 → Tasks 4, 5, 6; 7.5 → Task 5; 7.6 → Tasks 5, 6; 7.7 and 7.7.1 → Tasks 3, 6, 7, 8; 7.8 → Task 3; 7.9 → Task 9; 8 → Task 8; 10 (gaps) → documented in the README, not fixed.
- Names used across tasks: `startService`, `openDb`, `faultKey`, `replayDead`, `listDead`, `runIfMain`, `makeProbe`, `validateBooking`, `nextStatus`, `bootSystem` are defined once and used with the same signature.
- Known design call made here, to be checked: the relay uses plain `FOR UPDATE` and one relay per owned lane, never `SKIP LOCKED`; the provider tables live outside the handler transaction on purpose.
