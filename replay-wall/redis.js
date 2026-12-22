import { createClient } from 'redis';
import { NS, REDIS_URL } from './config.js';

const onError = (err) => console.error(`redis: ${err.message}`); // without a listener an 'error' event ends the whole process

export async function connect(url = REDIS_URL) {
  const client = createClient({ url });
  client.on('error', onError);
  await client.connect();
  return client;
}

/** A second connection with the same settings, for blocking reads. It reconnects by itself and logs errors instead of crashing. */
export async function duplicate(client) {
  const copy = client.duplicate();
  copy.on('error', onError);
  await copy.connect();
  return copy;
}

/** Deletes every key of this namespace. Used by reset.js, the benchmark and the tests. */
export async function clearNamespace(client) {
  const keys = [];
  for await (const batch of client.scanIterator({ MATCH: `${NS}:*`, COUNT: 500 })) keys.push(...batch);
  if (keys.length) await client.del(keys);
  return keys.length;
}
