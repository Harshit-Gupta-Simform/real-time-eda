# Events and schema versioning

This is the strategy for DoD item 6 ("event schema and versioning strategy documented and enforced"). It says what an event looks like, how it may change, and what stops a bad change.

## What an event is

Every event is one JSON object, stored as one entry in the Redis stream `<namespace>:log`, in a field called `e`.
The fields every event has:

| Field | Meaning |
|---|---|
| `type` | What happened, for example `PixelPlaced` |
| `v` | The schema version this event was written in (a whole number, starting at 1) |
| `eventId` | `<painter>:<number>`: the painter's id, a colon, and that painter's own running number. The audit uses it to find lost and repeated events |
| `ts` | When the painter made the event, in milliseconds since 1970 |

The other fields depend on the type and version.

### PixelPlaced

| Version | Fields on top of the common ones | Notes |
|---|---|---|
| v1 | `x` (0 to 511), `y` (0 to 511), `color` (0 to 15) | The first version |
| v2 | the same, plus optional `layer` (0 to 3) | Leaving `layer` out means layer 0. A v1 event reads as layer 0 |

The schemas are the files in `schemas/` (`PixelPlaced.v1.json`, `PixelPlaced.v2.json`), written in JSON Schema. They allow no fields that are not listed.

## The rules

1. **A published version never changes.** A schema file that is in `schemas/lock.json` may not be edited or deleted. If an event needs to change, add a new version file.
2. **Events are stored as they were sent.** The log keeps a v1 event as v1 forever. Nothing rewrites history.
3. **Readers upgrade.** Everything that reads the log (the projector, replay, the audit) goes through `parseEvent` in `events.js`, which checks the entry against its own version's schema and then upgrades it to the current version. The upgraded event also carries `originalV`, the version it was written in. An entry that is not valid, or has a type or version nobody knows, is skipped and counted (`stats.skipped`), and the audit reports it as unreadable.
4. **Writers are checked at the door.** The ingest API validates every event in a request against its own schema. If any event is invalid, the whole request is rejected with `400` and a message such as `event 3: color must be <= 15`, and nothing is stored.
5. **Old versions keep being accepted** while producers move over. When a version should stop being accepted, that is a decision to write down here, not something that happens by accident.

## How it is enforced

| What | Where | What fails |
|---|---|---|
| Bad events are rejected | `ingest.js` calls `validateEvent` (`schemas.js`) | the request gets `400` |
| Bad entries are not applied | `events.js` `parseEvent` | the entry is skipped and counted |
| A published schema was changed, deleted or is not registered | `checkSchemas` in `schemas.js`; run it with `npm run schemas:check`; it is also a test | `npm test` fails |
| A new version has no upgrader from the version before it | `checkSchemas` | `npm test` fails |
| An example in a schema does not upgrade into a valid current event | `checkSchemas` and `test/schemas.test.js` | `npm test` fails |
| Canvas size or palette in a schema differs from `config.js` | `test/schemas.test.js` | `npm test` fails |

## How to add a version

1. Copy the newest schema file to `PixelPlaced.v<n+1>.json`, change what must change, set `"v": { "const": <n+1> }`, and give it examples.
2. Add the upgrader from the old version in `UPGRADERS` in `schemas.js`, and the default of any new optional field in `DEFAULTS`.
3. Run `npm run schemas:lock` to register the new file.
4. Run `npm test`. If an existing version was touched, or the new one cannot be reached from the old ones, it fails here.
5. Roll producers over. Events written in the old version keep working, because readers upgrade them.

## What was shown under load

`node bench.js --rate 1000 --seconds 300 --snapshots 10 --switch 150` sends v1 events for the first 150 seconds and v2 events after that, while snapshots and replay checks run. The report in `reports/` lists how many events of each version are in the log, and the audit must still say: nothing lost, nothing repeated, nothing out of order, every event's content equal to what its painter sent, and the rebuilt canvas equal to the live one.
