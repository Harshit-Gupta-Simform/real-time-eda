import './env.js';
import test from 'node:test';
import assert from 'node:assert/strict';
import { cpSync, mkdtempSync, readFileSync, rmSync, writeFileSync, readdirSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { COLORS, SIZE } from '../config.js';
import { SCHEMA_DIR, checkSchemas, currentVersion, loadSchemas, lockSchemas, upgrade, validateEvent } from '../schemas.js';

const v1 = { type: 'PixelPlaced', v: 1, eventId: 'b0:1', ts: 5, x: 3, y: 4, color: 7 };

test('the schemas folder holds PixelPlaced v1 and v2, and v2 is the current version', () => {
  const found = loadSchemas();
  assert.deepEqual(Object.keys(found.PixelPlaced).map(Number).sort(), [1, 2]);
  assert.equal(currentVersion('PixelPlaced'), 2);
});

test('the canvas size and palette in the schemas are the ones in config.js', () => {
  for (const { schema } of Object.values(loadSchemas().PixelPlaced)) {
    assert.equal(schema.properties.x.maximum, SIZE - 1);
    assert.equal(schema.properties.y.maximum, SIZE - 1);
    assert.equal(schema.properties.color.maximum, COLORS - 1);
  }
});

test('validateEvent returns null for a valid event and a message naming the problem otherwise', () => {
  assert.equal(validateEvent(v1), null);
  assert.equal(validateEvent({ ...v1, v: 2, layer: 3 }), null);
  assert.match(validateEvent({ ...v1, color: 16 }), /color/);
  assert.match(validateEvent({ ...v1, extra: 1 }), /extra/);
  assert.match(validateEvent({ ...v1, v: 5 }), /version 5/);
  assert.match(validateEvent({ ...v1, type: 'Nope' }), /Nope/);
  assert.match(validateEvent(null), /object/);
  assert.match(validateEvent([v1]), /object/);
  assert.match(validateEvent({ ...v1, v: '1' }), /version/);
});

test('upgrade brings an old event to the current version and says which version it came from', () => {
  const up = upgrade(v1);
  assert.deepEqual(up, { ...v1, v: 2, layer: 0, originalV: 1 });
  assert.deepEqual(upgrade({ ...v1, v: 2, layer: 2 }), { ...v1, v: 2, layer: 2, originalV: 2 });
  assert.equal(upgrade({ ...v1, v: 2 }).layer, 0); // a v2 event may leave the layer out
  assert.equal(v1.v, 1, 'the input is not changed');
  assert.throws(() => upgrade({ ...v1, v: 9 }), /version 9/);
});

test('compatibility rule: every example of every published version is valid, and upgrades into a valid current event', () => {
  for (const [type, versions] of Object.entries(loadSchemas())) {
    for (const [v, { schema }] of Object.entries(versions)) {
      assert.ok(schema.examples?.length, `${type} v${v} needs at least one example`);
      for (const example of schema.examples) {
        assert.equal(validateEvent(example), null, `${type} v${v} example`);
        const up = upgrade(example);
        const { originalV, ...rest } = up;
        assert.equal(validateEvent(rest), null, `${type} v${v} example upgraded`);
        assert.equal(up.v, currentVersion(type));
      }
    }
  }
});

test('the schemas in the repository pass the check (nothing published was changed, everything is registered)', () => {
  assert.deepEqual(checkSchemas(), []);
});

const withCopy = (fn) => {
  const dir = mkdtempSync(path.join(tmpdir(), 'rw-schemas-'));
  try { cpSync(SCHEMA_DIR, dir, { recursive: true }); return fn(dir); } finally { rmSync(dir, { recursive: true, force: true }); }
};
const edit = (dir, file, change) => { const p = path.join(dir, file); const s = JSON.parse(readFileSync(p, 'utf8')); change(s); writeFileSync(p, JSON.stringify(s, null, 2) + '\n'); };

test('the check fails when a published schema is changed', () => withCopy((dir) => {
  edit(dir, 'PixelPlaced.v1.json', (s) => { s.properties.color.maximum = 31; });
  const problems = checkSchemas(dir);
  assert.equal(problems.length, 1);
  assert.match(problems[0], /PixelPlaced\.v1\.json.*changed/);
}));

test('the check fails when a published schema is deleted, or a schema file is not registered in the lock', () => withCopy((dir) => {
  rmSync(path.join(dir, 'PixelPlaced.v1.json'));
  assert.match(checkSchemas(dir).join('\n'), /PixelPlaced\.v1\.json.*missing/);
  cpSync(path.join(SCHEMA_DIR, 'PixelPlaced.v1.json'), path.join(dir, 'PixelPlaced.v1.json'));
  cpSync(path.join(SCHEMA_DIR, 'PixelPlaced.v2.json'), path.join(dir, 'PixelPlaced.v3.json'));
  assert.match(checkSchemas(dir).join('\n'), /PixelPlaced\.v3\.json.*not registered/);
}));

test('a new version needs an upgrader from the version before it, and its examples must upgrade cleanly', () => withCopy((dir) => {
  cpSync(path.join(SCHEMA_DIR, 'PixelPlaced.v2.json'), path.join(dir, 'PixelPlaced.v3.json'));
  edit(dir, 'PixelPlaced.v3.json', (s) => { s.properties.v = { const: 3 }; s.examples = s.examples.map((e) => ({ ...e, v: 3 })); });
  lockSchemas(dir); // registered, but nobody wrote the upgrader from v2 to v3
  const problems = checkSchemas(dir).join('\n');
  assert.match(problems, /PixelPlaced.*no upgrader from v2 to v3/);
}));

test('lockSchemas records a hash for every schema file and nothing else', () => withCopy((dir) => {
  lockSchemas(dir);
  const lock = JSON.parse(readFileSync(path.join(dir, 'lock.json'), 'utf8'));
  assert.deepEqual(Object.keys(lock).sort(), readdirSync(dir).filter((f) => f.endsWith('.json') && f !== 'lock.json').sort());
  for (const h of Object.values(lock)) assert.match(h, /^[0-9a-f]{64}$/);
}));
