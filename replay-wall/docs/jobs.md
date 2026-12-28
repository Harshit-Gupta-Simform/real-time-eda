# Background jobs (step 5)

`npm start` runs a job worker (`bin/jobs.js`, BullMQ) next to the other processes. No job is on the event path.

| Job | Every | What it does |
|---|---|---|
| `snapshot` | 10 s | Saves the canvas with the log id it is up to. The newest 360 are kept (about 1 hour, 92 MB); older replay times rebuild from the start of the log. |
| `frame` | 30 s | Renders the newest snapshot as a PNG into the hash `rw:frames`. |
| `moderation` | 5 s | Flags a painter with more than 200 of the last 1000 events in `rw:flags`. It never changes the canvas. |

## Retries

Each job gets 4 attempts with exponential backoff (1 s, 2 s, 4 s). Every attempt is recorded in the list `rw:jobhist` with its delay; a job that used all attempts is in BullMQ's failed list.

Failure injection, for the demo:

```bash
RW_FAIL=snapshot:2,moderation:always npm start
```

`snapshot` then fails twice and succeeds on the third attempt; `moderation` fails every time.

```bash
docker exec eda-redis redis-cli lrange rw:jobhist 0 9
```

Start once without `RW_FAIL` to switch it off (a job already scheduled may still fail once).

## Notes

- Redis must run with `maxmemory-policy noeviction` (the default of the `redis:7` image); BullMQ needs it.
- The `eda-redis` container is started with `--rm` and no volume: stopping it loses the log, the snapshots and the queues.
- `npm run reset` also removes the job schedules: restart `npm start` afterwards.
- A worker killed in the middle of a job is noticed by BullMQ's stalled check (30 s by default), which runs the job again.
