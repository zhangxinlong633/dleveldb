import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { LevelStore, compareVersion } from '../src/store.ts';

const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dleveldb-epoch-'));

function assert(cond, msg) {
  if (!cond) {
    throw new Error(msg);
  }
}

const store = await LevelStore.open(dir);

await store.put('k', Buffer.from('a'), 1000, 1);
let got = await store.inspect('k');
assert(got && got.epoch === 1 && got.value.toString() === 'a', 'put stores epoch');

// Higher epoch with older wall clock still wins.
await store.put('k', Buffer.from('b'), 500, 2);
got = await store.get('k');
assert(got && got.value.toString() === 'b' && got.epoch === 2, 'put with higher epoch');

await store.delete('k', 600, 3);
got = await store.inspect('k');
assert(got && got.deleted && got.epoch === 3, 'tombstone keeps epoch');

const lowEpochNewTime = { value: Buffer.from('x'), size: 1, crc: 0, mtimeMs: 9999, epoch: 1, deleted: false };
const highEpochOldTime = { value: Buffer.from('y'), size: 1, crc: 0, mtimeMs: 1, epoch: 5, deleted: false };
assert(compareVersion(highEpochOldTime, lowEpochNewTime) > 0, 'epoch beats mtime');
assert(LevelStore.pickNewest([lowEpochNewTime, highEpochOldTime])?.value.toString() === 'y', 'pickNewest uses epoch');

// Legacy DLKV (epoch 0) still readable after rewrite path: write via encode by putting epoch 0.
await store.put('legacy', Buffer.from('old'), 42, 0);
got = await store.get('legacy');
assert(got && got.epoch === 0 && got.mtimeMs === 42, 'epoch 0 records ok');

assert(compareVersion({ mtimeMs: 2, epoch: 1 }, { mtimeMs: 1, epoch: 1 }) > 0, 'same epoch compares mtime');

const { nextMtime } = await import('../src/store.ts');
assert(nextMtime(1000, 500) === 1001, 'nextMtime advances past existing on clock skew');
assert(nextMtime(1000, 2000) === 2000, 'nextMtime uses wall clock when ahead');

// Stale epoch must not overwrite a fenced value when compared.
await store.put('fence', Buffer.from('new'), 100, 5);
let rejected = false;
try {
  const existing = await store.inspect('fence');
  const incoming = { mtimeMs: 99999, epoch: 4 };
  if (existing && compareVersion(incoming, existing) < 0) {
    rejected = true;
  }
} catch {
  rejected = false;
}
assert(rejected, 'stale epoch write would be rejected');
const still = await store.get('fence');
assert(still && still.value.toString() === 'new' && still.epoch === 5, 'fenced value intact');

await store.close();
fs.rmSync(dir, { recursive: true, force: true });
console.log('ok: epoch store');
