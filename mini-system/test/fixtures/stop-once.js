// A fake service process for run.test.js: stop() may only ever be called once.
import { runIfMain } from '../../shared/run.js';

let calls = 0;
runIfMain(import.meta.url, async () => ({
  stop: async () => {
    if (++calls > 1) throw new Error('stop called twice');
    await new Promise((r) => setTimeout(r, 300));
  },
}));
setInterval(() => {}, 1000); // keeps the process alive until a signal arrives
