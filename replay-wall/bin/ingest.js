import { INGEST_PORT } from '../config.js';
import { startIngest } from '../ingest.js';

const ingest = await startIngest({ port: INGEST_PORT });
console.log(`ingest listening on ${ingest.port}`);
for (const sig of ['SIGINT', 'SIGTERM']) process.on(sig, async () => { await ingest.close(); process.exit(0); });
