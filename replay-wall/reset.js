import { NS } from './config.js';
import { clearNamespace, connect } from './redis.js';

const redis = await connect();
console.log(`reset: removed ${await clearNamespace(redis)} key(s) of namespace "${NS}"`);
await redis.quit();
