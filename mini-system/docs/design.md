# Mini booking system: design

Status: draft for approval. Nothing is built yet.
Location: `real-time-eda/mini-system/` (the sandbox is not a git repo, so this file lives next to the code).

## 1. Intent

Harshit is learning real-time event-driven architecture step by step. The sandbox has 11 separate demos
(WebSocket, Socket.IO + JWT, Redis pub/sub, Redis Streams, booking, outbox, inbox/idempotency, saga
choreography, saga orchestration, event ordering, lane ownership). They have never run together.

This project joins them into **one runnable ticket-booking system with one web page**, so the whole flow
can be seen end to end: HTTP request, orchestrated saga, undo steps, lanes, copies of a service, a real
crash and takeover, and live status in the browser. The purpose is learning, not a product. Readability of
the code and visibility of what happens matter more than features.

## 2. Goals

- A browser page where a logged-in user books tickets and watches the booking move through the saga live.
- Every failure path from the earlier demos can be triggered **from the page** and seen to end well.
- The system uses, together: per-service database + outbox + inbox, an orchestrated saga with undo steps,
  idempotency keys, 4 lanes with order per booking, 2 copies of Payments sharing lanes via leases, retries,
  dead-letter and replay, saga timeout, JWT-protected HTTP and Socket.IO.
- Each service is a separate OS process. "Kill a Payments copy" kills a real process.
- One command starts everything; one command runs an automated end-to-end check.

## 3. Non-goals

- Real payments, real users, passwords, registration, multiple events, seat maps, booking history pages beyond a simple "my bookings" list.
- Production hardening (rate limits, TLS, HTTPS cookies, secrets management, input size limits beyond the validation below).
- Redis persistence (AOF), changing the number of lanes at runtime, cleaning old events or old rows.
- More than one copy of the orchestrator, API, Seats or Tickets (the lease code allows it; it is not exercised).
- Docker per service, build tools, front-end frameworks.

## 4. Anti-goals (would be a failure even if it works)

- Saga or ordering logic buried in a clever shared library so that the code can no longer be read as the lesson.
  The saga flow, the undo order and the handlers must be readable in the service files.
- A page that shows only the final result. The live event log is part of the purpose.
- Test-only flags that remain active when not in demo mode.

## 5. Constraints and fixed calls

Chosen by Harshit:
- UI: one simple web page (login, attendees form, simulate box, book button, live status, live event log, "my bookings").
- Failure triggering: a "simulate" box on the page with checkboxes; flags travel in the booking request and the fake services obey them. Demo-only.
- Booking content: an `attendees` list (name, optional discount code). The server rejects an empty list or a bad code and prices each attendee separately.
- Multi-worker scope: 4 lanes; **Payments runs as two copies with lane leases**; a "kill a Payments copy" checkbox.
- A "stop a service for N seconds" control in the simulate box, so the user can watch events wait in the lanes and the service catch up (added after the user asked what happens to events when a service stops).
- Structure: separate processes launched by one command. Not one process, not Docker.
- The event log panel stays.

Chosen by the assistant (Harshit can change them):
- Node.js ESM, `node:http` + `socket.io` (no Express), `pg`, `redis`, `jsonwebtoken`. Versions as in the other demos (`pg ^8.23`, `redis ^6.4`, `socket.io ^4.8`, `jsonwebtoken ^9.0.3`, `socket.io-client` for tests).
- Plain HTML + vanilla JS page, no build step, served by the API process.
- Reuse the existing Postgres (localhost:5433, user postgres, password eda-demo) and Redis (localhost:6380) containers, same env vars as the other demos (`DATABASE_URL`, `REDIS_URL`).
- Orchestrated saga (not choreography), reusing the design of `saga-orchestration/demo.js`.

## 6. Approaches considered

1. One process with everything inside: easiest to read, but "kill a Payments copy" would be a thrown error, not a crash, and it does not look like separate services. Rejected.
2. **Separate processes started by one launcher (chosen)**: real crashes and real takeover, each service has its own DB schema and Redis connection; costs a launcher and more files.
3. One Docker container per service: most realistic, but images and compose slow down learning. Rejected.

## 7. Architecture

### 7.1 Processes

| Process | Count | Owns (own Postgres schema) |
|---|---|---|
| `api` | 1 | `bookings`, `inbox`, `outbox`, `seats_view` (read model of seats left) |
| `orchestrator` | 1 | `sagas`, `inbox`, `outbox` |
| `seats` | 1 | `seats` (event EVT-1, total 10), `inbox`, `outbox` |
| `payments` | 2 (copy A, copy B) | `charges`, `inbox`, `outbox` (the fake provider's idempotency memory is in this schema too) |
| `tickets` | 1 | `tickets`, `inbox`, `outbox` |

A launcher `start.js` starts them, prefixes and colours their logs, restarts a process that died after a few
seconds (so the system recovers after "kill a copy"), can hold a service down for a chosen time (7.7.1), and stops all on Ctrl+C. Each service creates its own
schema/tables on boot (`IF NOT EXISTS`). A `reset` script drops the schemas and the Redis keys.

### 7.2 Lanes and messages

- 4 Redis streams `mini:lane:0..3`. Every message carries `booking` (id); lane = md5(booking) mod 4.
  **All message kinds use the same lanes**: commands (`seats.hold`, `payments.charge`, `tickets.issue`, undo
  commands), replies (`seats.held`, `payment.succeeded`, ...), `booking.requested`, terminal events, and
  `seats.changed` (key = event id, so it has a fixed lane).
- Each service has its own consumer group per lane (its own bookmark). A service acts on the message types it
  knows and acknowledges the rest. The `api` also reads everything, to feed the event log.
- A lane is read by one copy of a service at a time. The owner holds a lease (Redis key, 600ms TTL, renewed
  every 100ms), as in `lane-ownership/demo.js`. A copy takes favourite lanes at once and other lanes only after
  they were free for 300ms. Before each event the owner re-checks its lease. Unfinished events are claimed first
  (idle 300ms) and nothing new is read while one is pending.
- Payments copy A prefers lanes 0,1 and copy B prefers 2,3. Other services have one copy that takes all lanes.
- Retries: a failing message stays pending and is retried; after 3 attempts it goes to the dead-letter stream
  `mini:dead` with the service and lane. A malformed message is dead-lettered at once. Business failures
  (declined, sold out) are replies, not retries.

### 7.3 Outbox, inbox

- Every service writes state change + outgoing messages (`outbox` rows with their lane) + inbox row in **one
  transaction**. The inbox row is inserted first; a duplicate waits for the first transaction, then is skipped.
- Outbox relay: the copy that owns lane k publishes the outbox rows of lane k in id order (no SKIP LOCKED
  multi-relay, because that reorders). On takeover the new owner relays what is left. Rows are marked published after `XADD`.
  (At-least-once: a crash between `XADD` and marking can publish twice; the inbox absorbs it.)

### 7.4 The booking flow

1. `POST /bookings` (JWT, header `Idempotency-Key`, body `{attendees:[{name, code?}], simulate?}`).
   The API validates, prices, and in one transaction inserts the booking (`PENDING`) and the outbox row `booking.requested`
   (attendee count, total, simulate flags). It answers `202 {id, status}` immediately.
   Same key, same body → the same booking (no second booking). Same key, different body → `409`.
2. The orchestrator consumes `booking.requested`, creates the saga row (`RUNNING`, step stack, deadline 8s) and sends
   `seats.hold`. Flow: `seats.hold` → `payments.charge` → `tickets.issue`. Undo in reverse: `tickets.void`,
   `payments.refund`, `seats.release`, only for steps that may have run (the stack of the orchestration demo).
3. Replies drive the saga: success → next step; business failure → start the undo from the steps done; undo
   replies pop the stack. Terminal: `booking.confirmed`, `booking.cancelled` (with reason) or `booking.rejected`
   (sold out, nothing to undo).
4. The saga has a deadline (8s). A sweep (with `FOR UPDATE SKIP LOCKED`) times out a stuck saga and undoes it, including a late in-flight step (tombstones for undo-before-do), as in the orchestration demo.
5. The `api` consumes everything: it updates the booking status/steps, keeps the seats-left view from `seats.changed`,
   and pushes to Socket.IO (see 7.6).

Booking statuses on the page: `PENDING → SEATS HELD → PAID → CONFIRMED`, or `CANCELLING → CANCELLED`, or `REJECTED`,
or `CANCELLING (needs attention)` when an undo is dead-lettered.

### 7.5 Validation and pricing (api)

- `attendees`: 1 to 4 entries; name 1 to 50 chars after trim; code optional. Empty or missing list, bad shape → `422` with a message list.
- Codes (fixed list in the api, case-insensitive): `SAVE10` 10% off, `HALF` 50% off; any other code → `422`.
- Base price 100.00 per attendee, integer cents. Total = sum of the per-attendee prices. One seat per attendee.

### 7.6 Auth and live updates

- `POST /login {user}` with hardcoded users `alice`, `bob`, `carol` (no password) → JWT (HS256, 1h). The secret
  comes from an env var with a random fallback generated at start-up.
- REST needs `Authorization: Bearer`. Socket.IO handshake needs the token; the socket joins room `user:<id>`.
- Pushed to a user: status and event-log lines of that user's bookings only. Pushed to everyone: `seats left`.
- On connect, the page loads "my bookings" (`GET /bookings`) and the current seats left (`GET /seats`) so a reload shows state.

### 7.7 The simulate box (demo mode only)

Honoured only when `DEMO_MODE=1` (`start.js` sets it); otherwise the flags are ignored (the API strips them).
Flags travel inside the commands so the fake services obey them:

| Checkbox | Effect |
|---|---|
| payment declines | `payments.charge` replies `payment.failed` (a business failure) → undo seats |
| ticket fails | `tickets.issue` replies `ticket.failed` → refund then release |
| refund fails | refund throws technical errors, so after 3 attempts it is dead-lettered; booking shows `CANCELLING (needs attention)`; a "Replay failed messages" button (dev endpoint) puts it back and the refund then succeeds |
| tickets down | Tickets throws technical errors for this booking; the saga deadline times out and undoes it |
| kill a Payments copy | the copy that handles `payments.charge` kills its own process (SIGKILL) after the provider call, before saving, **once** (a Redis `SET NX` marker per booking); the other copy takes the lane over after the lease expires and the booking still finishes with one charge; the launcher restarts the dead copy |
| stop a service for N seconds | a separate control, not tied to one booking: a dropdown (`seats`, `tickets`, `orchestrator`, `payments` = both copies) and a duration (5, 10 or 20 seconds). The launcher kills that service's process(es) and does not restart them until the time is over. While it is down its events wait in the lanes and its bookmark stays; after the restart it catches up. With 5s (shorter than the 8s saga deadline) bookings finish late but normally; with 20s the saga times out and is undone. The `api` is not in the list because it serves the page. See 7.7.1 |

#### 7.7.1 Stop-a-service control

- Page → `POST /demo/stop {service, seconds}` on the api (JWT required, demo mode only) → the api calls a small control endpoint of the launcher.
- The launcher's control endpoint listens only on `127.0.0.1`, exists only when `DEMO_MODE=1`, and accepts only the services in the list above and 5/10/20 seconds. A second request for a service that is already stopped is ignored.
- The launcher's normal "restart a dead process" rule is paused for a stopped service until its time is over. Other services keep running.
- The event log shows `demo: tickets stopped for 10s` when it starts and `demo: tickets is back` when the launcher restarts it (how the api learns this is the builder's call).
- Stopping is a real kill (SIGTERM, then SIGKILL if needed), so a message that was being handled is recovered the same way as after a crash: retry, inbox, idempotency key.
- The page shows a visible "stopped" marker for the service until it is back.

Seats: 10 seats on EVT-1; the page shows seats left live; two tabs racing for the last seats: one wins, the other is rejected.

### 7.8 Fake payment provider

In the `payments` schema: a `provider_charges` table keyed by idempotency key (`charge-<saga id>`, `refund-<saga id>`).
Calling twice with the same key returns the first result and does not charge again.

### 7.9 The page (`web/index.html`)

Login dropdown + button; seats left; attendee rows (name, optional code, add/remove); simulate checkboxes; a "stop a service" row (service dropdown, 5/10/20s, Stop button) with a "stopped" marker per service; Book button
(generates a new idempotency key per click on a new form submission, reuses it for a double click); the current
booking's status line; the live event log (time, message type, step result); "my bookings" list; "Replay failed messages" button.
Error messages from `422`/`409` are shown inline.

## 8. Verification

- `npm test` runs an automated end-to-end check against the running system using HTTP + a Socket.IO client, with assertions
  on final states, the event trail, seats, charge count: happy path; empty attendees → 422; bad code → 422; per-attendee price; double click → one booking;
  sold out; race for the last seats; payment declines; ticket fails (reverse undo); refund fails → dead-letter → replay; tickets down → timeout;
  kill a Payments copy → takeover, one charge; stop Tickets for 5s → booking still confirmed, late, nothing lost; stop Tickets for 20s → saga times out and is undone, and when Tickets returns the old `issue` and the `void` net to zero; stop the orchestrator mid-saga → the saga resumes after the restart; Socket.IO without a token is rejected; one user cannot see another user's booking.
- The page itself is checked once manually (or by browser automation) after the tests pass.
- Same rule as the earlier demos: nothing is called verified unless it was run.

## 9. Left to the builder

File layout inside each service, exact table columns, message field names, log wording, colours in the launcher, page styling,
how the replay endpoint is protected in demo mode, which pieces of `saga-orchestration`, `saga-choreography` and `lane-ownership` to copy into `shared/`.

## 10. Known gaps (documented, not fixed)

Redis AOF off (a Redis restart loses streams); malformed-event handling beyond dead-lettering; stuck COMPENSATING has no automatic alert (only the "needs attention" status);
outbox/inbox/stream rows are never cleaned; the lane count cannot be changed; a Redis lease cannot fully fence a frozen process (the inbox and the gap check are the safety net, as in `lane-ownership`).
