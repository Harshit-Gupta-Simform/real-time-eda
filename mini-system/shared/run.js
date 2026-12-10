// Lets a service file be both a module (tests import start()) and a program (`node seats/index.js`).
import { pathToFileURL } from 'node:url';

export function runIfMain(importMetaUrl, start) {
  if (!process.argv[1] || importMetaUrl !== pathToFileURL(process.argv[1]).href) return;
  start()
    .then((service) => {
      let quitting;
      const quit = () => quitting ??= (async () => { // once only: Ctrl+C reaches this process from the terminal AND from the launcher
        await service.stop();
        process.exit(0);
      })();
      process.on('SIGTERM', quit);
      process.on('SIGINT', quit);
    })
    .catch((err) => {
      console.error(err);
      process.exit(1);
    });
}
