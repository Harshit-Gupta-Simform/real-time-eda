# Mini booking system

One small ticket-booking system that uses everything from the other demos together: an HTTP API, an orchestrated saga, four Redis lanes,
two copies of Payments sharing the lanes, outbox/inbox in every service, retries and dead-letter, and live status in the browser over Socket.IO.

Design: [docs/design.md](docs/design.md) · Plan: [docs/plan.md](docs/plan.md)

## Run it

Needs Postgres and Redis (the throwaway containers from `../outbox/demo.js`):

```
docker run -d --rm --name eda-postgres -e POSTGRES_PASSWORD=eda-demo -p 127.0.0.1:5433:5432 postgres:16-alpine
docker run -d --rm --name eda-redis -p 127.0.0.1:6380:6379 redis:7
```

```
npm install
npm start          # six processes: api, orchestrator, seats, payments (copy A and B), tickets
```

Open http://localhost:3000, log in as alice, bob or carol (no passwords), add attendees and click **Book**.
Ctrl+C stops everything. `npm run reset` wipes the data (stop the system first). `npm test` runs all checks (about two minutes, uses its own namespace so it never touches a running system).

Settings (environment variables): `DATABASE_URL`, `REDIS_URL`, `API_PORT` (3000), `CONTROL_PORT` (3001), `MINI_NS` (`mini`, prefix of every schema and Redis key), `DEMO_MODE=0` (turns the simulate box off).

## What to try

10 seats, 100.00 per person. Codes: `SAVE10` (10% off), `HALF` (50% off). Up to 4 people per booking.

| Simulate box | What you see |
|---|---|
| payment declines | the seats are released, the booking ends CANCELLED |
| ticket fails | refund first, then the seats are released |
| refund fails | after 3 tries the refund is dead-lettered: CANCELLING (needs attention). **Replay failed messages** finishes it |
| tickets down | no answer: after 8 seconds the saga times out and undoes everything |
| kill a Payments copy | a real process dies after the charge, the other copy takes its lane over, one charge only, the launcher restarts the copy |
| stop a service (5/10/20 s) | the service process is killed and held down; its events wait in the lanes and it catches up when it returns |

Open two browser tabs and book the last seats at the same time: one wins, the other is REJECTED.

## Known gaps (on purpose)

Redis runs without persistence (a Redis restart loses the lanes); old events and rows are never cleaned; the number of lanes cannot change;
a stuck undo only shows "needs attention" (no alert); a Redis lease cannot fully fence a frozen process (the inbox, the provider's idempotency key and the saga's stale-reply checks are the safety net; there is no version or gap check in this system);
the simulate box and demo routes only exist in demo mode.
