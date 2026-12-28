import { parseFail, startJobs } from '../jobs.js';

const jobs = await startJobs({ fail: parseFail(process.env.RW_FAIL) });
console.log('jobs running');
for (const sig of ['SIGINT', 'SIGTERM']) process.on(sig, async () => { await jobs.stop(); process.exit(0); });
