import { cpus, totalmem } from 'node:os';

/** The machine the numbers of a report were measured on. */
export const hardware = (redisVersion) => ({ cpu: cpus()[0].model, cores: cpus().length, memGB: Math.round(totalmem() / 2 ** 30), node: process.version, redis: redisVersion });
