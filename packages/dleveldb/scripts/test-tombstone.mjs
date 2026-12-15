import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { LevelStore } from '../src/store.ts';

const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dleveldb-tombstone-'));

function assert(cond, msg) {
  if (!cond) {
    throw new Error(msg);
  }
}

const store = await LevelStore.open(dir);

await store.put('a', Buffer.from('v1'), 1000);
let got = await store.get('a');
assert(got && got.value.toString() === 'v1', 'put/get live value');

await store.delete('a', 2000);
got = await store.get('a');
assert(got === null, 'get hides tombstone');

const inspected = await store.inspect('a');
assert(inspected && inspected.deleted === true && inspected.mtimeMs === 2000, 'inspect sees tombstone');

const listed = await store.list({ includeDeleted: true });
assert(listed.objects.length === 1 && listed.objects[0].deleted === true, 'list includeDeleted');

const hidden = await store.list({});
assert(hidden.objects.length === 0, 'list default skips tombstone');

// Older put must not resurrect after we re-open path via put with older mtime.
// LevelStore.put always writes; version gating lives in replicateLocalPut.
// Here we verify newer put after tombstone clears deleted flag.
await store.put('a', Buffer.from('v2'), 3000);
got = await store.get('a');
assert(got && got.value.toString() === 'v2' && !got.deleted, 'put after tombstone restores live');

const older = { value: Buffer.from('old'), size: 3, crc: 0, mtimeMs: 100, deleted: false };
const tomb = { value: Buffer.alloc(0), size: 0, crc: 0, mtimeMs: 500, deleted: true };
const newer = { value: Buffer.from('new'), size: 3, crc: 0, mtimeMs: 900, deleted: false };
assert(LevelStore.pickNewest([older, tomb])?.deleted === true, 'pickNewest prefers tombstone over older live');
assert(LevelStore.pickNewest([tomb, newer])?.value.toString() === 'new', 'pickNewest prefers newer live over tombstone');

await store.close();
fs.rmSync(dir, { recursive: true, force: true });
console.log('ok: tombstone store');
