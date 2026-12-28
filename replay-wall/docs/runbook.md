# Runbook

## Start

```bash
docker run -d --rm --name eda-redis -p 127.0.0.1:6380:6379 redis:7
npm install
npm start
```

Canvas: http://localhost:4001. Control room: http://localhost:4001/control. `npm run reset` removes the data (restart `npm start` afterwards).

## Load test, kill test, final run

All three use their own Redis namespace and leave the running wall alone. Do not run two of them at once.

| Command | What it does |
|---|---|
| `npm run bench -- --rate 1000 --seconds 30` | Ingest, log and projector only; `--switch` changes to schema v2 under load. |
| `node chaos.js --rate 1000 --seconds 60` | Whole system; kills a Socket.IO server, the fan-out worker, the job worker and the projector. |
| `npm run final` | Whole system for 5 minutes at 1000 events/s, with failing jobs; checks replay at the end. |

## Read the report

Each run writes a file in `reports/` and exits with 1 if `ok` is false.

- `load.achievedRate`: events/s really sent.
- `audit`: `lost`, `duplicated` and `outOfOrder` must be 0.
- `viewers.matchingLiveCanvas`: must equal `viewers.total`.
- `projector.latencyMs`: ingest to canvas, median and 99th percentile.
- `replay`: the canvas rebuilt from the log and from a snapshot equals the live one.
- `jobs`: `gaveUp` counts jobs that used all their attempts, up to the 50 that are kept; `recentAttempts` covers the last 20 attempts (the final run makes `moderation` fail on purpose).

## Control room

Updates every second: events/s, lag of the projector and the fan-out worker behind the newest entry, browsers per Socket.IO server, schema versions among the newest 1000 events, job attempts with the next retry delay, moderation flags and the newest timelapse frame.

Background jobs: [jobs.md](jobs.md). Live wall: [live-wall.md](live-wall.md). Events and versions: [events.md](events.md).
