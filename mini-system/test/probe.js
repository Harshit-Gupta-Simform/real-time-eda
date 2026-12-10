// A small in-process service for component tests: it owns every lane, records every message it sees, and can send messages through its own outbox.
// Use a different `name` per test (a service name = a consumer group = its own bookmark; a new group starts reading each lane from the beginning).
import { openDb } from '../shared/db.js';
import { startService } from '../shared/lanes.js';

export async function makeProbe(name = 'probe') {
  const db = await openDb(name, '');
  const seen = [];
  const service = await startService({
    name,
    copy: 'P',
    db,
    prefer: [0, 1, 2, 3],
    handlers: { '*': async (c, emit, data, msg) => { seen.push({ ...msg, data }); } },
  });
  const waitFor = async (pred, ms = 5000) => {
    const end = Date.now() + ms;
    for (;;) {
      const hit = seen.find(pred);
      if (hit) return hit;
      if (Date.now() > end) throw new Error(`probe ${name}: timed out waiting for a message (saw ${seen.map((m) => m.type).join(', ') || 'nothing'})`);
      await new Promise((r) => setTimeout(r, 25));
    }
  };
  return {
    db,
    seen,
    service,
    waitFor,
    send: (type, key, data) => db.tx(async (c, emit) => emit(type, key, data)),
    stop: async () => { await service.stop(); await db.close(); },
  };
}
