import fs from 'node:fs';
import path from 'node:path';
import { crc32 } from 'node:zlib';
import { ClassicLevel } from 'classic-level';
import { DLevelDBError, type KVEntry, type KVMeta, type KVValue, type ScanOptions, type ScanResult } from './types.js';

/** v1：无 epoch。 */
const MAGIC_V1 = Buffer.from('DLKV');
const MAGIC_DEL_V1 = Buffer.from('DLDL');
/** v2：header 末尾带 u32 epoch。 */
const MAGIC_V2 = Buffer.from('DLK2');
const MAGIC_DEL_V2 = Buffer.from('DLD2');
const HEADER_V1 = 4 + 4 + 8 + 4;
const HEADER_V2 = HEADER_V1 + 4;

export interface LevelStoreStats {
  objects: number;
  deleted: number;
  bytesLogical: number;
  bytesOnDisk: number;
  blockFiles: number;
  puts: number;
  gets: number;
  deletes: number;
  flushes: number;
  fsyncs: number;
  indexSlots: number;
}

export function isLevelDbDir(dir: string): boolean {
  return fs.existsSync(path.join(dir, 'CURRENT')) || fs.existsSync(path.join(dir, 'LOCK'));
}

function isNotFound(err: unknown): boolean {
  if (!err || typeof err !== 'object') {
    return false;
  }
  const code = (err as { code?: string }).code;
  return code === 'LEVEL_NOT_FOUND' || code === 'NOT_FOUND';
}

/** epoch 优先，其次 mtime；>0 表示 a 更新。 */
export function compareVersion(
  a: { mtimeMs: number; epoch?: number },
  b: { mtimeMs: number; epoch?: number },
): number {
  const ea = a.epoch ?? 0;
  const eb = b.epoch ?? 0;
  if (ea !== eb) {
    return ea - eb;
  }
  return a.mtimeMs - b.mtimeMs;
}

function encodeRecord(value: Buffer, mtimeMs: number, epoch: number): Buffer {
  const rec = Buffer.alloc(HEADER_V2 + value.length);
  MAGIC_V2.copy(rec, 0);
  rec.writeUInt32LE(crc32(value) >>> 0, 4);
  rec.writeBigUInt64LE(BigInt(mtimeMs), 8);
  rec.writeUInt32LE(value.length, 16);
  rec.writeUInt32LE(epoch >>> 0, 20);
  value.copy(rec, HEADER_V2);
  return rec;
}

function encodeTombstone(mtimeMs: number, epoch: number): Buffer {
  const rec = Buffer.alloc(HEADER_V2);
  MAGIC_DEL_V2.copy(rec, 0);
  rec.writeUInt32LE(0, 4);
  rec.writeBigUInt64LE(BigInt(mtimeMs), 8);
  rec.writeUInt32LE(0, 16);
  rec.writeUInt32LE(epoch >>> 0, 20);
  return rec;
}

function decodeRecord(raw: Buffer): KVValue {
  if (raw.length >= HEADER_V2 && raw.subarray(0, 4).equals(MAGIC_DEL_V2)) {
    return {
      value: Buffer.alloc(0),
      size: 0,
      crc: 0,
      mtimeMs: Number(raw.readBigUInt64LE(8)),
      epoch: raw.readUInt32LE(20),
      deleted: true,
    };
  }
  if (raw.length >= HEADER_V2 && raw.subarray(0, 4).equals(MAGIC_V2)) {
    const crc = raw.readUInt32LE(4);
    const mtimeMs = Number(raw.readBigUInt64LE(8));
    const size = raw.readUInt32LE(16);
    const epoch = raw.readUInt32LE(20);
    const end = Math.min(raw.length, HEADER_V2 + size);
    const value = raw.subarray(HEADER_V2, end);
    return { value, size: value.length, crc, mtimeMs, epoch, deleted: false };
  }
  if (raw.length >= HEADER_V1 && raw.subarray(0, 4).equals(MAGIC_DEL_V1)) {
    return {
      value: Buffer.alloc(0),
      size: 0,
      crc: 0,
      mtimeMs: Number(raw.readBigUInt64LE(8)),
      epoch: 0,
      deleted: true,
    };
  }
  if (raw.length >= HEADER_V1 && raw.subarray(0, 4).equals(MAGIC_V1)) {
    const crc = raw.readUInt32LE(4);
    const mtimeMs = Number(raw.readBigUInt64LE(8));
    const size = raw.readUInt32LE(16);
    const end = Math.min(raw.length, HEADER_V1 + size);
    const value = raw.subarray(HEADER_V1, end);
    return { value, size: value.length, crc, mtimeMs, epoch: 0, deleted: false };
  }
  return { value: raw, size: raw.length, crc: crc32(raw) >>> 0, mtimeMs: 0, epoch: 0, deleted: false };
}

function dirSize(dir: string): number {
  let total = 0;
  if (!fs.existsSync(dir)) {
    return 0;
  }
  const stack = [dir];
  while (stack.length > 0) {
    const current = stack.pop()!;
    let entries: fs.Dirent[];
    try {
      entries = fs.readdirSync(current, { withFileTypes: true });
    } catch {
      continue;
    }
    for (const entry of entries) {
      const full = path.join(current, entry.name);
      if (entry.isDirectory()) {
        stack.push(full);
      } else if (entry.isFile()) {
        try {
          total += fs.statSync(full).size;
        } catch {
          // ignore
        }
      }
    }
  }
  return total;
}

export interface QuorumSample {
  ok: boolean;
  record: KVValue | null;
  address?: string;
}

/** 读法定人数：成功应答不足则抛错；最新版本是墓碑或空则返回 null。 */
export function resolveQuorumRead(
  samples: QuorumSample[],
  quorum: number,
  strict = true,
): QuorumSample | null {
  const answered = samples.filter((sample) => sample.ok);
  if (answered.length < quorum) {
    if (strict) {
      throw new DLevelDBError(
        'QUORUM_FAILED',
        `read quorum ${quorum} not met (acks=${answered.length})`,
      );
    }
    if (answered.length === 0) {
      throw new DLevelDBError('QUORUM_FAILED', 'no replica answered');
    }
  }
  let best: QuorumSample | null = null;
  for (const sample of answered) {
    if (!sample.record) {
      continue;
    }
    if (!best?.record || compareVersion(sample.record, best.record) > 0) {
      best = sample;
    }
  }
  if (!best?.record || best.record.deleted) {
    return null;
  }
  return best;
}

/**
 * 墓碑可回收：至少 quorum 份应答是不旧于本地墓碑的删除。
 * 缺失（null）和仍存活的副本不算确认。
 */
export function tombstoneReplicated(
  local: { mtimeMs: number; epoch?: number },
  samples: Array<{ mtimeMs: number; epoch?: number; deleted?: boolean } | null>,
  quorum: number,
): boolean {
  let confirms = 0;
  for (const sample of samples) {
    if (sample?.deleted && compareVersion(sample, local) >= 0) {
      confirms += 1;
    }
  }
  return confirms >= quorum;
}

export interface ReadRepairTarget {
  address: string;
  record: KVValue;
}

/**
 * 读时发现落后副本，列出需要补齐的目标。
 * 只修「有记录但更旧」的副本；缺失（null）和不可达的跳过。
 */
export function planReadRepair(
  newest: KVValue | null | undefined,
  samples: QuorumSample[],
): ReadRepairTarget[] {
  if (!newest) {
    return [];
  }
  const out: ReadRepairTarget[] = [];
  for (const sample of samples) {
    if (!sample.ok || !sample.address || !sample.record) {
      continue;
    }
    if (compareVersion(sample.record, newest) < 0) {
      out.push({ address: sample.address, record: newest });
    }
  }
  return out;
}

/** 单调 wall clock：至少比已有 mtime 大 1，缓解时钟回拨。 */
export function nextMtime(existingMs: number | undefined, now = Date.now()): number {
  if (existingMs === undefined || !Number.isFinite(existingMs)) {
    return now;
  }
  return Math.max(now, existingMs + 1);
}

export class LevelStore {
  private puts = 0;
  private gets = 0;
  private deletes = 0;
  private flushes = 0;
  private fsyncs = 0;
  private objects = 0;
  private deleted = 0;
  private bytesLogical = 0;

  private constructor(
    readonly dataDir: string,
    private readonly db: ClassicLevel<string, Buffer>,
    private readonly sync: boolean,
  ) {}

  static async open(dataDir: string, opts: { sync?: boolean } = {}): Promise<LevelStore> {
    fs.mkdirSync(dataDir, { recursive: true });
    const db = new ClassicLevel<string, Buffer>(dataDir, {
      keyEncoding: 'utf8',
      valueEncoding: 'buffer',
    });
    await db.open();
    return new LevelStore(dataDir, db, opts.sync ?? false);
  }

  async put(key: string, value: Buffer, mtimeMs = Date.now(), epoch = 0): Promise<void> {
    const existing = await this.inspect(key);
    await this.db.put(key, encodeRecord(value, mtimeMs, epoch), { sync: this.sync });
    this.puts += 1;
    if (this.sync) {
      this.fsyncs += 1;
    }
    if (existing && !existing.deleted) {
      this.bytesLogical += value.length - existing.size;
    } else {
      this.objects += 1;
      this.bytesLogical += value.length;
      if (existing?.deleted) {
        this.deleted = Math.max(0, this.deleted - 1);
      }
    }
  }

  async get(key: string): Promise<KVValue | null> {
    const found = await this.inspect(key);
    if (!found || found.deleted) {
      return null;
    }
    this.gets += 1;
    return found;
  }

  /** 含墓碑；供 repair / 版本比较。 */
  async inspect(key: string): Promise<KVValue | null> {
    try {
      const raw = await this.db.get(key);
      if (raw === undefined) {
        return null;
      }
      return decodeRecord(raw);
    } catch (err) {
      if (isNotFound(err)) {
        return null;
      }
      throw err;
    }
  }

  async head(key: string): Promise<KVMeta | null> {
    const found = await this.get(key);
    if (!found) {
      return null;
    }
    return {
      size: found.size,
      crc: found.crc,
      mtimeMs: found.mtimeMs,
      epoch: found.epoch ?? 0,
      deleted: false,
    };
  }

  async delete(key: string, mtimeMs = Date.now(), epoch = 0): Promise<boolean> {
    const existing = await this.inspect(key);
    if (!existing) {
      await this.db.put(key, encodeTombstone(mtimeMs, epoch), { sync: this.sync });
      this.deletes += 1;
      this.deleted += 1;
      if (this.sync) {
        this.fsyncs += 1;
      }
      return true;
    }
    if (existing.deleted) {
      if (compareVersion({ mtimeMs, epoch }, existing) <= 0) {
        return false;
      }
      await this.db.put(key, encodeTombstone(mtimeMs, epoch), { sync: this.sync });
      this.deletes += 1;
      if (this.sync) {
        this.fsyncs += 1;
      }
      return true;
    }
    await this.db.put(key, encodeTombstone(mtimeMs, epoch), { sync: this.sync });
    this.deletes += 1;
    this.deleted += 1;
    this.objects = Math.max(0, this.objects - 1);
    this.bytesLogical = Math.max(0, this.bytesLogical - existing.size);
    if (this.sync) {
      this.fsyncs += 1;
    }
    return true;
  }

  async list(opts: ScanOptions = {}): Promise<ScanResult> {
    const prefix = opts.prefix ?? '';
    const startAfter = opts.startAfter;
    const maxKeys = Math.max(1, opts.maxKeys ?? 1000);
    const includeDeleted = opts.includeDeleted === true;
    const objects: KVEntry[] = [];
    let truncated = false;
    const iterator = this.db.iterator({
      gte: startAfter && startAfter >= prefix ? startAfter : prefix,
      keys: true,
      values: true,
    });
    try {
      for await (const [key, raw] of iterator) {
        if (prefix && !key.startsWith(prefix)) {
          break;
        }
        if (startAfter && key <= startAfter) {
          continue;
        }
        if (raw === undefined) {
          continue;
        }
        const rec = decodeRecord(raw);
        if (rec.deleted && !includeDeleted) {
          continue;
        }
        if (objects.length >= maxKeys) {
          truncated = true;
          break;
        }
        objects.push({
          key,
          size: rec.size,
          crc: rec.crc,
          mtimeMs: rec.mtimeMs,
          epoch: rec.epoch ?? 0,
          deleted: rec.deleted || undefined,
        });
      }
    } finally {
      await iterator.close();
    }
    return { objects, truncated };
  }

  /** 直接删掉记录，供墓碑 GC。 */
  async purge(key: string): Promise<boolean> {
    const existing = await this.inspect(key);
    if (!existing) {
      return false;
    }
    await this.db.del(key, { sync: this.sync });
    if (existing.deleted) {
      this.deleted = Math.max(0, this.deleted - 1);
    } else {
      this.objects = Math.max(0, this.objects - 1);
      this.bytesLogical = Math.max(0, this.bytesLogical - existing.size);
    }
    return true;
  }

  /** 清掉 mtime 早于 cutoff 的墓碑。 */
  async gcTombstones(cutoffMs: number): Promise<number> {
    let removed = 0;
    let startAfter: string | undefined;
    for (;;) {
      const page = await this.list({ includeDeleted: true, maxKeys: 1000, startAfter });
      for (const obj of page.objects) {
        if (obj.deleted && obj.mtimeMs < cutoffMs) {
          if (await this.purge(obj.key)) {
            removed += 1;
          }
        }
      }
      if (!page.truncated || page.objects.length === 0) {
        break;
      }
      startAfter = page.objects[page.objects.length - 1]?.key;
      if (!startAfter) {
        break;
      }
    }
    return removed;
  }

  async flush(): Promise<void> {
    this.flushes += 1;
    if (this.sync) {
      return;
    }
    const tick = `__dleveldb_flush__:${Date.now()}:${Math.random()}`;
    await this.db.put(tick, Buffer.alloc(0), { sync: true });
    await this.db.del(tick, { sync: true });
    this.fsyncs += 1;
  }

  async compact(): Promise<void> {
    let first: string | undefined;
    let last: string | undefined;
    for await (const key of this.db.keys()) {
      if (first === undefined) {
        first = key;
      }
      last = key;
    }
    if (first !== undefined && last !== undefined) {
      await this.db.compactRange(first, last);
    }
  }

  async close(): Promise<void> {
    if (this.db.status !== 'closed') {
      await this.db.close();
    }
  }

  stats(): LevelStoreStats {
    return {
      objects: this.objects,
      deleted: this.deleted,
      bytesLogical: this.bytesLogical,
      bytesOnDisk: dirSize(this.dataDir),
      blockFiles: 0,
      puts: this.puts,
      gets: this.gets,
      deletes: this.deletes,
      flushes: this.flushes,
      fsyncs: this.fsyncs,
      indexSlots: this.objects,
    };
  }

  /** 在多份本地记录里取版本最新的一份（含墓碑）。 */
  static pickNewest(records: Array<KVValue | null | undefined>): KVValue | null {
    let best: KVValue | null = null;
    for (const rec of records) {
      if (!rec) {
        continue;
      }
      if (!best || compareVersion(rec, best) > 0) {
        best = rec;
      }
    }
    return best;
  }
}
