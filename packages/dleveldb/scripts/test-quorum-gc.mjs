import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { LevelStore, resolveQuorumRead, tombstoneReplicated } from '../src/store.ts';
import { DLevelDBError } from '../src/types.ts';

function assert(cond, msg) {
  if (!cond) {
    throw new Error(msg);
  }
}

const live = { value: Buffer.from('v'), size: 1, crc: 1, mtimeMs: 10, epoch: 1, deleted: false };
const newer = { value: Buffer.from('n'), size: 1, crc: 1, mtimeMs: 20, epoch: 1, deleted: false };
const tomb = { value: Buffer.alloc(0), size: 0, crc: 0, mtimeMs: 30, epoch: 2, deleted: true };

const picked = resolveQuorumRead(
  [
    { ok: true, record: live },
    { ok: true, record: newer },
    { ok: false, record: null },
  ],
  2,
);
assert(picked?.record?.value.toString() === 'n', 'read quorum returns newest live');

const gone = resolveQuorumRead(
  [
    { ok: true, record: live },
    { ok: true, record: tomb },
  ],
  2,
);
assert(gone === null, 'newer tombstone hides older value');

let failed = false;
try {
  resolveQuorumRead([{ ok: true, record: live }, { ok: false, record: null }], 2);
} catch (err) {
  failed = err instanceof DLevelDBError && err.code === 'QUORUM_FAILED';
}
assert(failed, 'short read throws QUORUM_FAILED');

const lenient = resolveQuorumRead(
  [{ ok: true, record: live }, { ok: false, record: null }],
  2,
  false,
);
assert(lenient?.record?.value.toString() === 'v', 'non-strict read degrades to newest answer');

const tombLocal = { mtimeMs: 100, epoch: 3 };
assert(
  tombstoneReplicated(
    tombLocal,
    [
      { mtimeMs: 100, epoch: 3, deleted: true },
      { mtimeMs: 100, epoch: 3, deleted: true },
      null,
    ],
    2,
  ),
  'two delete confirmations meet quorum',
);
assert(
  !tombstoneReplicated(
    tombLocal,
    [
      { mtimeMs: 100, epoch: 3, deleted: true },
      { mtimeMs: 50, epoch: 1, deleted: false },
    ],
    2,
  ),
  'live replica blocks tombstone gc',
);

const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dleveldb-gc-'));
const store = await LevelStore.open(dir);
await store.put('keep', Buffer.from('a'), 5_000, 1);
await store.delete('old', 1_000, 1);
await store.delete('fresh', 9_000, 1);
const removed = await store.gcTombstones(5_000);
assert(removed === 1, 'only tombstones older than cutoff are purged');
assert((await store.inspect('old')) === null, 'old tombstone purged');
assert((await store.inspect('fresh'))?.deleted === true, 'fresh tombstone kept');
assert((await store.get('keep'))?.value.toString() === 'a', 'live key kept');
await store.close();
fs.rmSync(dir, { recursive: true, force: true });
console.log('ok: quorum read + tombstone gc');
