import { createClient } from 'redis';
import { NS, REDIS_URL } from './config.js';

export async function connect(url = REDIS_URL) {
  const client = createClient({ url });
  client.on('error', (err) => console.error(`redis: ${err.message}`));
  await client.connect();
  return client;
}

/** Deletes every key of this namespace. Used by reset.js, the benchmark and the tests. */
export async function clearNamespace(client) {
  const keys = [];
  for await (const batch of client.scanIterator({ MATCH: `${NS}:*`, COUNT: 500 })) keys.push(...batch);
  if (keys.length) await client.del(keys);
  return keys.length;
}
