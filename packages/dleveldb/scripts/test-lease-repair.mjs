import { LeaseTable } from '../src/lease.ts';
import { planReadRepair } from '../src/store.ts';

function assert(cond, msg) {
  if (!cond) {
    throw new Error(msg);
  }
}

const table = new LeaseTable();

const first = table.grant('k', 'a:1', 1000, 'tok-1', 0);
assert(first.granted && first.lease.holder === 'a:1', 'first grant wins');

const conflict = table.grant('k', 'b:2', 1000, 'tok-2', 10);
assert(!conflict.granted && conflict.lease.holder === 'a:1', 'second holder is rejected');

assert(table.heldByOther('k', 'b:2', 10), 'other holder sees active lease');
assert(!table.heldByOther('k', 'a:1', 10), 'holder is not blocked by itself');

const renewed = table.grant('k', 'a:1', 1000, 'tok-3', 500);
assert(renewed.granted && renewed.lease.token === 'tok-3', 'holder may renew');

const afterExpiry = table.grant('k', 'b:2', 1000, 'tok-4', 5000);
assert(afterExpiry.granted && afterExpiry.lease.holder === 'b:2', 'expired lease can be taken over');

assert(!table.heldByOther('k', 'c:3', 9000), 'expiry releases the key');
assert(table.get('k', 9000) === null, 'expired lease reads as null');

table.release('k', 'b:2');
assert(table.get('k', 9000) === null, 'release clears lease');

const live = { value: Buffer.from('v'), size: 1, crc: 1, mtimeMs: 10, epoch: 1, deleted: false };
const newer = { value: Buffer.from('n'), size: 1, crc: 1, mtimeMs: 20, epoch: 1, deleted: false };
const tomb = { value: Buffer.alloc(0), size: 0, crc: 0, mtimeMs: 30, epoch: 1, deleted: true };

const repairs = planReadRepair(newer, [
  { ok: true, address: 'a:1', record: newer },
  { ok: true, address: 'b:2', record: live },
  { ok: true, address: 'c:3', record: null },
  { ok: false, address: 'd:4', record: null },
]);
assert(repairs.length === 1 && repairs[0].address === 'b:2', 'only stale live replica is repaired');
assert(repairs[0].record.value.toString() === 'n', 'repair carries newest record');

const tombRepairs = planReadRepair(tomb, [
  { ok: true, address: 'a:1', record: live },
  { ok: true, address: 'b:2', record: tomb },
]);
assert(tombRepairs.length === 1 && tombRepairs[0].record.deleted === true, 'tombstone repairs stale replica');

const none = planReadRepair(newer, [
  { ok: true, address: 'a:1', record: newer },
  { ok: true, address: 'b:2', record: null },
]);
assert(none.length === 0, 'missing record is not treated as stale');

const equal = planReadRepair(newer, [{ ok: true, address: 'a:1', record: { ...newer } }]);
assert(equal.length === 0, 'equal versions need no repair');

console.log('ok: lease + read repair plan');
