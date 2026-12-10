// Lets a service file be both a module (tests import start()) and a program (`node seats/index.js`).
import { pathToFileURL } from 'node:url';

export function runIfMain(importMetaUrl, start) {
  if (!process.argv[1] || importMetaUrl !== pathToFileURL(process.argv[1]).href) return;
  start()
    .then((service) => {
      const quit = async () => {
        await service.stop();
        process.exit(0);
      };
      process.on('SIGTERM', quit);
      process.on('SIGINT', quit);
    })
    .catch((err) => {
      console.error(err);
      process.exit(1);
    });
}
