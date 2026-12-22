import { startProjector } from '../projector.js';

const projector = await startProjector();
console.log('projector running');
for (const sig of ['SIGINT', 'SIGTERM']) process.on(sig, async () => { await projector.stop(); process.exit(0); });
