import { SCHEMA_DIR, checkSchemas, lockSchemas } from './schemas.js';

const [command] = process.argv.slice(2);
if (command === 'lock') {
  console.log(Object.keys(lockSchemas()).map((f) => `locked ${f}`).join('\n'));
} else if (command === 'check') {
  const problems = checkSchemas();
  console.log(problems.length ? problems.map((p) => `- ${p}`).join('\n') : `schemas in ${SCHEMA_DIR} are fine`);
  process.exitCode = problems.length ? 1 : 0;
} else {
  console.error('usage: node schemas-cli.js check | lock');
  process.exitCode = 2;
}
