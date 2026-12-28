// The event schemas: one JSON Schema file per event type and version in ./schemas, a lock file with their hashes, and the upgraders.
//
// Rules (docs/events.md):
//  1. A published version is immutable. Changing an event means a new version file.
//  2. A new version needs an upgrader from the version before it, and every example in every schema must upgrade into a valid current event.
//  3. Events are stored as they were sent. Readers upgrade them to the current version when they read them.
import { createHash } from 'node:crypto';
import { readdirSync, readFileSync, writeFileSync } from 'node:fs';
import path from 'node:path';
import Ajv from 'ajv';

export const SCHEMA_DIR = new URL('./schemas/', import.meta.url).pathname;
const FILE = /^([A-Za-z]+)\.v(\d+)\.json$/;
const LOCK = 'lock.json';

// UPGRADERS[type][n] turns a version n event into a version n+1 event.
export const UPGRADERS = {
  PixelPlaced: { 1: (e) => ({ ...e, v: 2 }) }, // v2 only added an optional field, which reads as DEFAULTS below
};
// What a field reads as when an event of the current version leaves it out.
const DEFAULTS = { PixelPlaced: { layer: 0 } };

const sha256 = (buf) => createHash('sha256').update(buf).digest('hex');

/** { <type>: { <version>: { schema, file } } } for the schema files in a folder. */
export function loadSchemas(dir = SCHEMA_DIR) {
  const out = {};
  for (const file of readdirSync(dir).sort()) {
    const m = FILE.exec(file);
    if (!m) continue;
    (out[m[1]] ??= {})[Number(m[2])] = { schema: JSON.parse(readFileSync(path.join(dir, file), 'utf8')), file };
  }
  return out;
}

const ajv = new Ajv();
const schemas = loadSchemas();
const validators = new Map(); // "<type>@<version>" -> compiled validator
for (const [type, versions] of Object.entries(schemas)) for (const [v, { schema }] of Object.entries(versions)) validators.set(`${type}@${v}`, ajv.compile(schema));

const knownVersions = (type) => Object.keys(schemas[type]).map(Number).sort((a, b) => a - b);
export const currentVersion = (type) => knownVersions(type).at(-1);

/** null when the event is valid for its own type and version, otherwise a message saying what is wrong. */
export function validateEvent(e) {
  if (e === null || typeof e !== 'object' || Array.isArray(e)) return 'must be an object';
  if (typeof e.type !== 'string' || !Object.hasOwn(schemas, e.type)) return `unknown event type "${e.type}"`;
  const validate = validators.get(`${e.type}@${e.v}`);
  if (!Number.isInteger(e.v) || !validate) return `unknown version ${JSON.stringify(e.v)} of ${e.type} (known: ${knownVersions(e.type).join(', ')})`;
  if (validate(e)) return null;
  const err = validate.errors[0];
  if (err.keyword === 'additionalProperties') return `has a field that ${e.type} v${e.v} does not allow: "${err.params.additionalProperty}"`;
  if (err.keyword === 'required') return `is missing "${err.params.missingProperty}"`;
  return `${err.instancePath ? err.instancePath.slice(1) : 'event'} ${err.message}`;
}

/** The event in the current version's shape, plus `originalV`, the version it was written in. Throws for an event that cannot be upgraded. */
export function upgrade(event) {
  const { type } = event;
  const originalV = event.v;
  const current = currentVersion(type);
  let e = event;
  while (e.v < current) {
    const step = UPGRADERS[type]?.[e.v];
    if (!step) throw new Error(`no upgrader from v${e.v} to v${e.v + 1} for ${type}`);
    e = step(e);
  }
  if (e.v !== current) throw new Error(`unknown version ${e.v} of ${type}`);
  return { ...DEFAULTS[type], ...e, originalV };
}

/** Problems in a schemas folder: published files that changed or vanished, files not in the lock, versions without an upgrader or whose examples do not upgrade cleanly. */
export function checkSchemas(dir = SCHEMA_DIR, { upgraders = UPGRADERS } = {}) {
  const problems = [];
  let lock = {};
  try { lock = JSON.parse(readFileSync(path.join(dir, LOCK), 'utf8')); } catch { problems.push(`${LOCK} is missing or unreadable (run: npm run schemas:lock)`); }
  const files = readdirSync(dir).filter((f) => FILE.test(f));
  for (const file of files) {
    if (!lock[file]) problems.push(`${file} is not registered in ${LOCK} (run: npm run schemas:lock)`);
    else if (lock[file] !== sha256(readFileSync(path.join(dir, file)))) problems.push(`${file} was changed after it was published: a published version is immutable, add a new version instead`);
  }
  for (const file of Object.keys(lock)) if (!files.includes(file)) problems.push(`${file} is in ${LOCK} but missing: published versions must not be deleted`);

  const found = loadSchemas(dir);
  for (const [type, versions] of Object.entries(found)) {
    const nums = Object.keys(versions).map(Number).sort((a, b) => a - b);
    const local = new Ajv();
    const validate = Object.fromEntries(nums.map((n) => [n, local.compile(versions[n].schema)]));
    for (const n of nums.slice(0, -1)) if (!upgraders[type]?.[n]) problems.push(`${type}: no upgrader from v${n} to v${n + 1}`);
    const latest = nums.at(-1);
    for (const n of nums) {
      const { examples } = versions[n].schema;
      if (!examples?.length) { problems.push(`${versions[n].file} has no examples`); continue; }
      for (const example of examples) {
        if (!validate[n](example)) { problems.push(`${versions[n].file}: an example is not valid for its own schema`); continue; }
        let e = example;
        while (e.v < latest && upgraders[type]?.[e.v]) e = upgraders[type][e.v](e);
        if (e.v === latest && !validate[latest](e)) problems.push(`${versions[n].file}: an example does not upgrade into a valid v${latest} event`);
      }
    }
  }
  return problems;
}

/** Writes the lock file: the hash of every schema file in the folder. Run it when you add a new version. */
export function lockSchemas(dir = SCHEMA_DIR) {
  const lock = {};
  for (const file of readdirSync(dir).filter((f) => FILE.test(f)).sort()) lock[file] = sha256(readFileSync(path.join(dir, file)));
  writeFileSync(path.join(dir, LOCK), JSON.stringify(lock, null, 2) + '\n');
  return lock;
}
