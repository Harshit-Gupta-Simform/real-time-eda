# The live wall (step 4)

How a pixel gets from the log to every browser, and what happens when a part dies.

```
ingest -> log (Redis stream) -+-> projector -> canvas
                              |
                              +-> fan-out worker --(Redis Streams adapter)--> 3 Socket.IO servers -> browsers
browser --GET /canvas--> any server        (canvas + the log id it is up to)
browser --GET /replay?at=<ms>--> any server (the slider: nearest snapshot + log range)
```

## Parts

| File | What it does |
|---|---|
| `fanout.js` | Reads the log in order and pushes it to the Socket.IO servers as batches (at most one per 50 ms, up to 2000 entries). Keeps its position in `<ns>:fanout`, stored after each push (at least once). |
| `wall.js` | The balancer process. Accepts connections and hands each to one of N server processes (`WALL_SERVERS`, default 3), always the same one for the same Socket.IO session. Starts a server again when one dies. |
| `wall-worker.js` | One Socket.IO server process. Uses the Redis Streams adapter, so a batch pushed by the fan-out worker reaches the browsers of every server. |
| `wall-http.js` | Plain HTTP on every server: the page, `/canvas`, `/replay?at=<ms>` or `?upTo=<id>`, `/range`. Inputs are checked (whole numbers and log ids only). |
| `public/wallstate.js` | The rule a viewer follows. Used by the page and by the Node viewers of the tests. |
| `viewer.js`, `chaos.js` | A viewer as a Node program, and the proof run that kills things under load. |

## The rule a viewer follows

A batch is `{ prev, upTo, px }`: the pixels of the log entries after `prev` up to `upTo`.

1. On every connect and reconnect: load `/canvas` (the canvas and the log id it is up to). Batches that arrive during the load are kept.
2. A batch that ends at or before the canvas position is ignored. A batch that starts at or before it is applied (replaying entries the canvas already has changes nothing).
3. A batch that starts after the canvas position means events were missed (for example the projector was still a moment behind the load): load the canvas again.

The canvas and the log position come from one atomic read, so the two always belong together.

## Decisions

- **Sticky routing.** Socket.IO needs every request of one session on the same server, even with a Redis adapter. `@socket.io/sticky` routes by the session id (`sid`), not by client address, so clients that all come from one address (tests, one machine) still spread over the servers.
- **3 servers = 3 processes on one machine** under one balancer process. The balancer is one process (a single point of failure, accepted for the POC). That the servers do not share memory and talk only through Redis is what would let them run on several hosts; that was not tested.
- **The adapter's own recovery is not used.** After a reconnect the viewer loads the canvas again. That is correct whatever the adapter replays, and costs 256 KB per reconnect.
- **Fan-out uses a stored position, not a consumer group,** because the batch must say which entry it follows (`prev`) so a viewer can detect a gap.
- **Painting** goes from the page straight to the ingest (CORS allows any origin: a pixel is not a secret; restrict it before putting the wall on the internet).

## Two things found while building it

- The sticky balancer sends the first request bytes to the servers over IPC. The cluster must be set up with `serialization: 'advanced'`, otherwise every request fails with a socket error.
- A server that was just started is in the balancer's list before it has connected to Redis, so connections handed to it in that moment were lost (viewers waited forever after a kill). The server now keeps those messages and plays them once it is ready (`wall-worker.js`).

## Run it

```
npm start                      # ingest 4000, projector, fan-out, wall 4001
open http://localhost:4001/    # click to paint; open it in two windows
node chaos.js --rate 1000 --seconds 60 --viewers 30   # proof run, writes reports/chaos-*.json
```
