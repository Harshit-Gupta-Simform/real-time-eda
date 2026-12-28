import { startFanout } from '../fanout.js';

const fanout = await startFanout();
console.log('fanout running');
for (const sig of ['SIGINT', 'SIGTERM']) process.on(sig, async () => { await fanout.close(); process.exit(0); });
