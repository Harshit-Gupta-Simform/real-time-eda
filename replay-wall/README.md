# Replay Wall

A shared 512 x 512 pixel canvas built on real-time event-driven architecture. Every change is an event in a Redis Stream, so the canvas can be rebuilt and replayed at any time.

Uses Redis Streams, Socket.IO (3 server processes), BullMQ and versioned JSON Schemas.

## Requirements

- Docker (for Redis 7.4 or newer)
- Node.js (tested with 25.9)

## Start

Run these from this folder.

```bash
docker run -d --rm --name eda-redis -p 127.0.0.1:6380:6379 redis:7
```

```bash
npm install
```

```bash
npm start
```

- Canvas: http://localhost:4001 (click to paint, tick "Replay mode" to rewind)
- Control room: http://localhost:4001/control

`Ctrl+C` stops the app. `npm run reset` removes the data. Stopping the Redis container also removes it.

## Test

```bash
npm test
```

```bash
npm run final
```

`npm test` needs Redis running. `npm run final` runs the whole system for 5 minutes at 1000 events/s and writes a report to `reports/`.

## More

- [Runbook](docs/runbook.md): load test, kill test and how to read a report
- [Live wall](docs/live-wall.md): how a pixel reaches every browser
- [Events and versioning](docs/events.md)
- [Background jobs](docs/jobs.md)
- [Design](../docs/superpowers/specs/2026-12-22-replay-wall-design.md)
