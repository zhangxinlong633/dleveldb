import path from 'node:path';
import { ChordRing } from './chord.js';
import { effectiveReplicas, effectiveWriteQuorum } from './config.js';
import { hashKey } from './hash.js';
import { mergeScan } from './rpc.js';
import { HttpTransport } from './rpc.js';
import { openLocalShards, ReplicaStoreSet, sumStats, type LocalShard } from './shards.js';
import { LeaseTable } from './lease.js';
import {
  compareVersion,
  LevelStore,
  nextMtime,
  planReadRepair,
  resolveQuorumRead,
  tombstoneReplicated,
  type QuorumSample,
} from './store.js';
import type {
  DLevelDBConfig,
  DLevelDBStats,
  DLevelDBStatus,
  KVMeta,
  KVValue,
  ScanOptions,
  ScanResult,
  VnodeInfo,
} from './types.js';
import { DLevelDBError } from './types.js';

const REPAIR_NOTE =
  '节点加入和周期稳定之后，会把本机负责的 key 从其他存活节点的主分片和副本里按较新的 mtime 补齐。主节点不可达时，偏好列表里第一个还活着的节点按写法定人数把数据写入副本。';

/** 版本记号：写入时间和校验和。每次写入的时间单调递增，所以记号不会重复。 */
export function versionOf(meta: { mtimeMs: number; crc: number }): string {
  return `${meta.mtimeMs}.${meta.crc}`;
}

export class DLevelDB {
  readonly config: DLevelDBConfig;
  readonly ring: ChordRing;
  readonly transport: HttpTransport;
  private readonly shards: LocalShard[];
  private readonly shardById: Map<string, LocalShard>;
  private readonly replicas: ReplicaStoreSet;
  readonly usesLegacyLayout: boolean;
  private stabilizeTimer: ReturnType<typeof setInterval> | undefined;
  private repairTimer: ReturnType<typeof setInterval> | undefined;
  private lastTombstoneGcMs = 0;
  private readonly leases = new LeaseTable();
  private readonly putIfLocks = new Map<string, Promise<void>>();
  private joining = false;
  private closed = false;

  private constructor(
    config: DLevelDBConfig,
    shards: LocalShard[],
    usesLegacyLayout: boolean,
    replicas: ReplicaStoreSet,
    ring: ChordRing,
    transport: HttpTransport,
  ) {
    this.config = config;
    this.shards = shards;
    this.usesLegacyLayout = usesLegacyLayout;
    this.replicas = replicas;
    this.ring = ring;
    this.transport = transport;
    this.shardById = new Map(shards.map((s) => [s.info.id, s]));
  }

  static async open(config: DLevelDBConfig): Promise<DLevelDB> {
    const sync = config.sync ?? config.fsyncOnFlush ?? true;
    const { shards, usesLegacyLayout } = await openLocalShards({
      dataDir: path.resolve(config.dataDir),
      nodeId: config.nodeId,
      address: config.advertiseAddr,
      vnodeCount: config.vnodeCount,
      sync,
    });
    const ring = new ChordRing({
      nodeId: config.nodeId,
      address: config.advertiseAddr,
      localVnodes: shards.map((s) => s.info),
      successorListLen: Math.max(4, config.replicas),
    });
    const transport = new HttpTransport(config.advertiseAddr, config.rpcTimeoutMs, config.tls);
    ring.setTransport(transport);
    const replicas = new ReplicaStoreSet(path.resolve(config.dataDir), sync);
    const db = new DLevelDB(config, shards, usesLegacyLayout, replicas, ring, transport);
    if (config.peers.length > 0) {
      void db.joinWithRetry(config.peers);
    }
    db.stabilizeTimer = setInterval(() => {
      void db.ring.stabilize();
      void db.maybeGcTombstones();
      db.leases.sweep();
    }, config.stabilizeIntervalMs);
    db.stabilizeTimer.unref();
    // 副本修复与 500ms 稳定心跳解耦：平时每 10 秒跑一轮（测试传入小 stabilizeIntervalMs 时按比例缩小），
    // 避免空闲集群每秒全表扫副本吃掉 50%+ CPU。
    const repairEvery = Math.min(15_000, Math.max(500, config.stabilizeIntervalMs * 20));
    db.repairTimer = setInterval(() => {
      void db.repairOnJoin();
    }, repairEvery);
    db.repairTimer.unref();
    return db;
  }

  async close(): Promise<void> {
    this.closed = true;
    if (this.stabilizeTimer) {
      clearInterval(this.stabilizeTimer);
      this.stabilizeTimer = undefined;
    }
    if (this.repairTimer) {
      clearInterval(this.repairTimer);
      this.repairTimer = undefined;
    }
    for (const shard of this.shards) {
      await shard.store.flush();
      await shard.store.close();
    }
    await this.replicas.close();
  }

  async put(key: string, value: Buffer): Promise<void> {
    const prefs = this.prefs(key);
    const primary = prefs[0];
    if (!primary) {
      throw new DLevelDBError('PRIMARY_UNAVAILABLE', 'empty preference list');
    }
    if (this.isLocal(primary.address)) {
      await this.putAsPrimary(key, value, prefs);
      return;
    }
    try {
      await this.transport.proxyPut(primary.address, key, value);
    } catch (err) {
      if (!this.primaryUnreachable(err)) {
        throw err;
      }
      await this.putWhilePrimaryDown(key, value, prefs);
    }
  }

  /**
   * 条件写入：expect 是读到的版本记号，null 表示要求键不存在。
   * 平时在主节点上按键串行比较并写入。主节点不可达时，和普通写入一样由第一个存活的
   * 偏好节点协调：先拿到存活节点多数的 failover 租约，再按它们里最新的版本比较。
   * 网络分区时和普通写入一样可能两边各自成功，只防进程退出。
   */
  async putIf(key: string, value: Buffer, expect: string | null): Promise<void> {
    const prefs = this.prefs(key);
    const primary = prefs[0];
    if (!primary) {
      throw new DLevelDBError('PRIMARY_UNAVAILABLE', 'empty preference list');
    }
    if (this.isLocal(primary.address)) {
      await this.putIfAsPrimary(key, value, expect, prefs);
      return;
    }
    try {
      await this.transport.proxyPutIf(primary.address, key, value, expect);
    } catch (err) {
      if (!this.primaryUnreachable(err)) {
        throw err;
      }
      await this.putIfWhilePrimaryDown(key, value, expect, prefs);
    }
  }

  async putIfWhilePrimaryDown(
    key: string,
    value: Buffer,
    expect: string | null,
    prefs = this.prefs(key),
    forwarded = false,
  ): Promise<void> {
    const live: VnodeInfo[] = [];
    for (const vnode of prefs) {
      if (this.isLocal(vnode.address) || (await this.transport.ping(vnode.address))) {
        live.push(vnode);
      }
    }
    const w = this.writeQuorum();
    if (live.length < w) {
      throw new DLevelDBError('QUORUM_FAILED', `write quorum ${w} not met while primary is down (live=${live.length})`);
    }
    const coordinator = live[0];
    if (!coordinator) {
      throw new DLevelDBError('PRIMARY_UNAVAILABLE', 'no live replica');
    }
    if (!this.isLocal(coordinator.address)) {
      if (forwarded) {
        throw new DLevelDBError('NOT_PRIMARY', 'not the failover coordinator');
      }
      await this.transport.proxyFailoverPutIf(coordinator.address, key, value, expect);
      return;
    }
    const owner = prefs[0]?.id;
    if (!owner) {
      throw new DLevelDBError('PRIMARY_UNAVAILABLE', 'empty preference list');
    }
    await this.serialPutIf(key, async () => {
      await this.acquireFailoverLease(key, live);
      const newest = await this.newestState(key, live);
      const version = newest && !newest.deleted ? versionOf(newest) : null;
      if (version !== expect) {
        throw new DLevelDBError('PRECONDITION_FAILED', `version of ${key} is ${version ?? 'absent'}`);
      }
      const mtimeMs = nextMtime(newest?.mtimeMs ?? 0);
      const epoch = (newest?.epoch ?? 0) + 1;
      const results = await Promise.allSettled(
        live.map((vnode) => this.replicatePut(vnode.address, owner, key, value, mtimeMs, epoch)),
      );
      const acks = results.filter((result) => result.status === 'fulfilled').length;
      if (acks < w) {
        throw new DLevelDBError('QUORUM_FAILED', `write quorum ${w} not met while primary is down (acks=${acks})`);
      }
    });
  }

  /** 本地和 peers 里最新的一条（含删除标记），比较版本用。 */
  private async newestState(key: string, peers: VnodeInfo[]): Promise<KVValue | null> {
    let best = await this.localAnyInspect(key);
    const tried = new Set<string>([this.config.advertiseAddr]);
    for (const vnode of peers) {
      if (tried.has(vnode.address)) {
        continue;
      }
      tried.add(vnode.address);
      try {
        const remote = await this.transport.proxyInspectAny(vnode.address, key);
        if (remote && (!best || compareVersion(remote, best) > 0)) {
          best = { ...remote, value: Buffer.alloc(0) };
        }
      } catch {
        continue;
      }
    }
    return best;
  }

  private async serialPutIf(key: string, work: () => Promise<void>): Promise<void> {
    const run = (this.putIfLocks.get(key) ?? Promise.resolve()).catch(() => undefined).then(work);
    this.putIfLocks.set(key, run);
    try {
      await run;
    } finally {
      if (this.putIfLocks.get(key) === run) {
        this.putIfLocks.delete(key);
      }
    }
  }

  async putIfAsPrimary(key: string, value: Buffer, expect: string | null, prefs = this.prefs(key)): Promise<void> {
    const primary = prefs[0];
    if (!primary || !this.shardById.has(primary.id)) {
      throw new DLevelDBError('NOT_PRIMARY', `this node is not primary for ${key}`);
    }
    // 主节点刚恢复时本地可能落后于它不在时的 failover 写入，按副本里最新的比较。
    await this.serialPutIf(key, async () => {
      const newest = await this.newestState(key, prefs);
      const version = newest && !newest.deleted ? versionOf(newest) : null;
      if (version !== expect) {
        throw new DLevelDBError('PRECONDITION_FAILED', `version of ${key} is ${version ?? 'absent'}`);
      }
      await this.putAsPrimary(key, value, prefs);
    });
  }

  async get(key: string): Promise<KVValue | null> {
    return this.readValue(key, false);
  }

  async head(key: string): Promise<KVMeta | null> {
    const found = await this.readValue(key, true);
    if (!found) {
      return null;
    }
    return { size: found.size, crc: found.crc, mtimeMs: found.mtimeMs, epoch: found.epoch ?? 0 };
  }

  async delete(key: string): Promise<boolean> {
    const prefs = this.prefs(key);
    const primary = prefs[0];
    if (!primary) {
      throw new DLevelDBError('PRIMARY_UNAVAILABLE', 'empty preference list');
    }
    if (!this.isLocal(primary.address)) {
      try {
        return await this.transport.proxyDelete(primary.address, key);
      } catch (err) {
        if (!this.primaryUnreachable(err)) {
          throw err;
        }
        return this.deleteWhilePrimaryDown(key, prefs);
      }
    }
    return this.deleteAsPrimary(key, prefs);
  }

  async scan(opts: ScanOptions = {}): Promise<ScanResult> {
    const maxKeys = Math.max(1, opts.maxKeys ?? 1000);
    const normalized: ScanOptions = { ...opts, maxKeys };
    if (this.isSingleStoreFastPath()) {
      return await this.shards[0]!.store.list(normalized);
    }

    const addresses = this.scanTargets();
    const reachable: string[] = [];
    const downNodeIds = new Set<string>();
    const downVnodes: string[] = [];

    for (const addr of addresses) {
      if (this.isLocal(addr)) {
        reachable.push(addr);
        continue;
      }
      const ok = await this.transport.ping(addr);
      if (ok) {
        reachable.push(addr);
      } else {
        for (const vnode of this.ring.sortedKnown()) {
          if (vnode.address === addr) {
            downNodeIds.add(vnode.nodeId);
            downVnodes.push(vnode.id);
          }
        }
      }
    }

    const parts: ScanResult[] = [];
    for (const addr of reachable) {
      if (this.isLocal(addr)) {
        parts.push(await this.scanLocalPrimaries(normalized));
      } else {
        try {
          parts.push(await this.transport.proxyScan(addr, normalized));
        } catch {
          for (const vnode of this.ring.sortedKnown()) {
            if (vnode.address === addr) {
              downVnodes.push(vnode.id);
            }
          }
        }
      }
    }

    const uniqueDown = [...new Set(downVnodes)];
    if (uniqueDown.length > 0) {
      for (const addr of reachable) {
        if (this.isLocal(addr)) {
          parts.push(await this.scanLocalReplicas(uniqueDown, normalized));
        } else {
          try {
            parts.push(await this.transport.proxyScanReplica(addr, uniqueDown, normalized));
          } catch {
            // ignore
          }
        }
      }
    }
    void downNodeIds;
    return mergeScan(parts, maxKeys);
  }

  async flush(): Promise<void> {
    for (const shard of this.shards) {
      await shard.store.flush();
    }
    await this.replicas.flush();
  }

  async compact(): Promise<void> {
    for (const shard of this.shards) {
      await shard.store.compact();
    }
    await this.replicas.compact();
  }

  lookup(key: string): { hash: string; preference: VnodeInfo[]; primary: VnodeInfo | null } {
    const hash = hashKey(key);
    const preference = this.prefs(key);
    return { hash, preference, primary: preference[0] ?? null };
  }

  stats(): DLevelDBStats {
    const base = sumStats(this.shards.map((s) => s.store.stats()));
    return {
      ...base,
      dataDir: path.resolve(this.config.dataDir),
      nodeId: this.config.nodeId,
      vnodeCount: this.config.vnodeCount,
      peers: [...this.config.peers],
      configuredReplicas: this.config.replicas,
      effectiveReplicas: this.effectiveN(),
      writeQuorum: this.writeQuorum(),
      readQuorum: this.readQuorum(),
    };
  }

  status(): DLevelDBStatus {
    return {
      layer: '分布式 LevelDB',
      nodeId: this.config.nodeId,
      address: this.config.advertiseAddr,
      vnodes: this.ring.snapshot().map((s) => ({
        id: s.info.id,
        seq: s.info.seq,
        hash: s.info.hash,
        successor: s.successor,
        predecessor: s.predecessor,
        successorList: s.successorList,
      })),
      peers: [...this.config.peers],
      knownVnodes: this.ring.sortedKnown(),
      physicalNodes: this.ring.physicalNodeCount(),
      configuredReplicas: this.config.replicas,
      effectiveReplicas: this.effectiveN(),
      writeQuorum: this.writeQuorum(),
      readQuorum: this.readQuorum(),
      usesLegacyLayout: this.usesLegacyLayout,
      repair: { implemented: true, note: REPAIR_NOTE },
    };
  }

  effectiveN(): number {
    return effectiveReplicas(this.config.replicas, this.ring.physicalNodeCount());
  }

  writeQuorum(): number {
    return effectiveWriteQuorum(this.config.writeQuorum, this.effectiveN());
  }

  readQuorum(): number {
    return effectiveWriteQuorum(this.config.readQuorum, this.effectiveN());
  }

  isSingleStoreFastPath(): boolean {
    return this.config.vnodeCount === 1 && this.config.peers.length === 0 && this.shards.length === 1;
  }

  async scanLocalPrimaries(opts: ScanOptions): Promise<ScanResult> {
    const maxKeys = Math.max(1, opts.maxKeys ?? 1000);
    const parts = await Promise.all(this.shards.map((s) => s.store.list(opts)));
    return mergeScan(parts, maxKeys);
  }

  async scanLocalReplicas(vnodeIds: string[], opts: ScanOptions): Promise<ScanResult> {
    const maxKeys = Math.max(1, opts.maxKeys ?? 1000);
    const parts: ScanResult[] = [];
    for (const id of vnodeIds) {
      const store = await this.replicas.get(id);
      if (!store) {
        continue;
      }
      parts.push(await store.list(opts));
    }
    return mergeScan(parts, maxKeys);
  }

  async putAsPrimary(key: string, value: Buffer, prefs = this.prefs(key)): Promise<void> {
    const primary = prefs[0];
    if (!primary || !this.shardById.has(primary.id)) {
      throw new DLevelDBError('NOT_PRIMARY', `this node is not primary for ${key}`);
    }
    const shard = this.shardById.get(primary.id)!;
    const observed = await this.observeVersion(key, prefs);
    const epoch = observed.epoch;
    const mtimeMs = nextMtime(observed.mtimeMs);
    await shard.store.put(key, value, mtimeMs, epoch);
    const n = this.effectiveN();
    const w = this.writeQuorum();
    if (n <= 1) {
      return;
    }
    await shard.store.flush();
    const followers = prefs.slice(1, n);
    const results = await Promise.allSettled(
      followers.map((vnode) => this.replicatePut(vnode.address, primary.id, key, value, mtimeMs, epoch)),
    );
    const acks = 1 + results.filter((r) => r.status === 'fulfilled').length;
    if (acks < w) {
      throw new DLevelDBError('QUORUM_FAILED', `write quorum ${w} not met (acks=${acks}, n=${n})`);
    }
  }

  /** Primary is down. The first live preference node writes the value onto W live copies. */
  async putWhilePrimaryDown(
    key: string,
    value: Buffer,
    prefs = this.prefs(key),
    forwarded = false,
  ): Promise<void> {
    const live: VnodeInfo[] = [];
    for (const vnode of prefs) {
      if (this.isLocal(vnode.address) || (await this.transport.ping(vnode.address))) {
        live.push(vnode);
      }
    }
    const w = this.writeQuorum();
    if (live.length < w) {
      throw new DLevelDBError(
        'QUORUM_FAILED',
        `write quorum ${w} not met while primary is down (live=${live.length})`,
      );
    }
    const coordinator = live[0];
    if (!coordinator) {
      throw new DLevelDBError('PRIMARY_UNAVAILABLE', 'no live replica');
    }
    if (!this.isLocal(coordinator.address)) {
      if (forwarded) {
        throw new DLevelDBError('NOT_PRIMARY', 'not the failover coordinator');
      }
      await this.transport.proxyFailoverPut(coordinator.address, key, value);
      return;
    }
    const owner = prefs[0]?.id;
    if (!owner) {
      throw new DLevelDBError('PRIMARY_UNAVAILABLE', 'empty preference list');
    }
    await this.acquireFailoverLease(key, live);
    const observed = await this.observeVersion(key, live);
    const epoch = observed.epoch + 1;
    const mtimeMs = nextMtime(observed.mtimeMs);
    const results = await Promise.allSettled(
      live.map((vnode) => this.replicatePut(vnode.address, owner, key, value, mtimeMs, epoch)),
    );
    const acks = results.filter((result) => result.status === 'fulfilled').length;
    if (acks < w) {
      throw new DLevelDBError('QUORUM_FAILED', `write quorum ${w} not met while primary is down (acks=${acks})`);
    }
  }

  async deleteAsPrimary(key: string, prefs = this.prefs(key)): Promise<boolean> {
    const primary = prefs[0];
    if (!primary || !this.shardById.has(primary.id)) {
      throw new DLevelDBError('NOT_PRIMARY', `this node is not primary for ${key}`);
    }
    const shard = this.shardById.get(primary.id)!;
    const observed = await this.observeVersion(key, prefs);
    const epoch = observed.epoch;
    const mtimeMs = nextMtime(observed.mtimeMs);
    const deleted = await shard.store.delete(key, mtimeMs, epoch);
    const n = this.effectiveN();
    const w = this.writeQuorum();
    if (n <= 1) {
      return deleted;
    }
    await shard.store.flush();
    const followers = prefs.slice(1, n);
    const results = await Promise.allSettled(
      followers.map((vnode) => this.replicateDelete(vnode.address, primary.id, key, mtimeMs, epoch)),
    );
    const acks = 1 + results.filter((r) => r.status === 'fulfilled').length;
    if (acks < w) {
      throw new DLevelDBError('QUORUM_FAILED', `delete quorum ${w} not met (acks=${acks}, n=${n})`);
    }
    return deleted;
  }

  /** Primary is down. The first live preference node deletes the key on W live copies. */
  async deleteWhilePrimaryDown(key: string, prefs = this.prefs(key), forwarded = false): Promise<boolean> {
    const live: VnodeInfo[] = [];
    for (const vnode of prefs) {
      if (this.isLocal(vnode.address) || (await this.transport.ping(vnode.address))) {
        live.push(vnode);
      }
    }
    const w = this.writeQuorum();
    if (live.length < w) {
      throw new DLevelDBError('QUORUM_FAILED', `delete quorum ${w} not met while primary is down (live=${live.length})`);
    }
    const coordinator = live[0];
    if (!coordinator) {
      throw new DLevelDBError('PRIMARY_UNAVAILABLE', 'no live replica');
    }
    if (!this.isLocal(coordinator.address)) {
      if (forwarded) {
        throw new DLevelDBError('NOT_PRIMARY', 'not the failover coordinator');
      }
      await this.transport.proxyFailoverDelete(coordinator.address, key);
      return true;
    }
    const owner = prefs[0]?.id;
    if (!owner) {
      throw new DLevelDBError('PRIMARY_UNAVAILABLE', 'empty preference list');
    }
    await this.acquireFailoverLease(key, live);
    const observed = await this.observeVersion(key, live);
    const epoch = observed.epoch + 1;
    const mtimeMs = nextMtime(observed.mtimeMs);
    const results = await Promise.allSettled(
      live.map((vnode) => this.replicateDelete(vnode.address, owner, key, mtimeMs, epoch)),
    );
    const acks = results.filter((result) => result.status === 'fulfilled').length;
    if (acks < w) {
      throw new DLevelDBError('QUORUM_FAILED', `delete quorum ${w} not met while primary is down (acks=${acks})`);
    }
    return true;
  }

  async replicateLocalPut(
    ownerVnodeId: string,
    key: string,
    value: Buffer,
    mtimeMs = Date.now(),
    epoch = 0,
  ): Promise<void> {
    const store = await this.replicas.open(ownerVnodeId);
    const existing = await store.inspect(key);
    const incoming = { mtimeMs, epoch };
    if (existing && compareVersion(incoming, existing) < 0) {
      throw new DLevelDBError(
        'STALE_EPOCH',
        `rejected stale put epoch=${epoch} mtime=${mtimeMs} (have epoch=${existing.epoch ?? 0} mtime=${existing.mtimeMs})`,
      );
    }
    if (
      existing &&
      compareVersion(incoming, existing) === 0 &&
      !existing.deleted &&
      existing.value.equals(value)
    ) {
      return;
    }
    await store.put(key, value, mtimeMs, epoch);
    if (this.effectiveN() > 1) {
      await store.flush();
    }
  }

  async replicateLocalDelete(
    ownerVnodeId: string,
    key: string,
    mtimeMs = Date.now(),
    epoch = 0,
  ): Promise<boolean> {
    const store = await this.replicas.open(ownerVnodeId);
    const existing = await store.inspect(key);
    const incoming = { mtimeMs, epoch };
    if (existing && compareVersion(incoming, existing) < 0) {
      throw new DLevelDBError(
        'STALE_EPOCH',
        `rejected stale delete epoch=${epoch} mtime=${mtimeMs} (have epoch=${existing.epoch ?? 0} mtime=${existing.mtimeMs})`,
      );
    }
    if (existing?.deleted && compareVersion(incoming, existing) === 0) {
      return false;
    }
    const deleted = await store.delete(key, mtimeMs, epoch);
    if (this.effectiveN() > 1) {
      await store.flush();
    }
    return deleted;
  }

  async localPrimaryGet(key: string, vnodeId: string): Promise<KVValue | null> {
    const shard = this.shardById.get(vnodeId);
    if (shard) {
      return shard.store.get(key);
    }
    return null;
  }

  async localPrimaryHead(key: string, vnodeId: string): Promise<KVMeta | null> {
    const shard = this.shardById.get(vnodeId);
    if (shard) {
      return shard.store.head(key);
    }
    return null;
  }

  async localReplicaGet(key: string, ownerVnodeId: string): Promise<KVValue | null> {
    const store = await this.replicas.get(ownerVnodeId);
    return store ? store.get(key) : null;
  }

  async localReplicaHead(key: string, ownerVnodeId: string): Promise<KVMeta | null> {
    const store = await this.replicas.get(ownerVnodeId);
    return store ? store.head(key) : null;
  }

  /** 含墓碑；按 mtime 取本地最新版本。 */
  async localAnyInspect(key: string): Promise<KVValue | null> {
    const records: Array<KVValue | null> = [];
    for (const shard of this.shards) {
      records.push(await shard.store.inspect(key));
    }
    await this.replicas.discover();
    for (const id of this.replicas.ids()) {
      const store = await this.replicas.get(id);
      records.push(store ? await store.inspect(key) : null);
    }
    return LevelStore.pickNewest(records);
  }

  async localAnyGet(key: string): Promise<KVValue | null> {
    const best = await this.localAnyInspect(key);
    if (!best || best.deleted) {
      return null;
    }
    return best;
  }

  async localAnyHead(key: string): Promise<KVMeta | null> {
    const best = await this.localAnyGet(key);
    if (!best) {
      return null;
    }
    return { size: best.size, crc: best.crc, mtimeMs: best.mtimeMs, epoch: best.epoch ?? 0, deleted: false };
  }

  ownsPrimary(vnodeId: string): boolean {
    return this.shardById.has(vnodeId);
  }

  private async readValue(key: string, headOnly: boolean): Promise<KVValue | null> {
    const prefs = this.prefs(key);
    if (prefs.length === 0) {
      const local = await this.localAnyInspect(key);
      const winner = resolveQuorumRead(
        [{ ok: true, address: this.config.advertiseAddr, record: local }],
        1,
      );
      if (!winner?.record || winner.record.deleted) {
        return null;
      }
      return headOnly ? { ...winner.record, value: Buffer.alloc(0) } : winner.record;
    }
    const samples: QuorumSample[] = [];
    const seen = new Set<string>();
    for (const vnode of prefs) {
      if (seen.has(vnode.address)) {
        continue;
      }
      seen.add(vnode.address);
      if (this.isLocal(vnode.address)) {
        samples.push({ ok: true, address: vnode.address, record: await this.localAnyInspect(key) });
        continue;
      }
      try {
        const remote = await this.transport.proxyInspectAny(vnode.address, key);
        samples.push({
          ok: true,
          address: vnode.address,
          record: remote ? { ...remote, value: Buffer.alloc(0) } : null,
        });
      } catch {
        samples.push({ ok: false, address: vnode.address, record: null });
      }
    }
    const winner = resolveQuorumRead(samples, this.readQuorum(), this.config.readQuorumStrict === true);
    if (!winner?.record) {
      return null;
    }
    void this.repairStaleReplicas(key, winner, samples);
    if (headOnly) {
      return { ...winner.record, value: Buffer.alloc(0) };
    }
    if (!winner.address || this.isLocal(winner.address) || winner.record.size === 0) {
      return winner.record;
    }
    const full = await this.transport.proxyGetAny(winner.address, key);
    if (!full || compareVersion(full, winner.record) < 0) {
      return null;
    }
    return full;
  }

  /**
   * 读修复：把最新版本顺手推给更旧的存活副本。
   * 后台失败不影响本次读结果。
   */
  private async repairStaleReplicas(
    key: string,
    winner: QuorumSample,
    samples: QuorumSample[],
  ): Promise<void> {
    let newest = winner.record;
    if (!newest) {
      return;
    }
    const targets = planReadRepair(newest, samples);
    if (targets.length === 0) {
      return;
    }
    // 远端样本只带元数据，值被清空；推空值出去会把副本写坏。
    if (!newest.deleted && newest.value.length !== newest.size) {
      if (!winner.address || this.isLocal(winner.address)) {
        return;
      }
      try {
        const full = await this.transport.proxyGetAny(winner.address, key);
        if (!full || compareVersion(full, newest) !== 0 || full.crc !== newest.crc) {
          return;
        }
        newest = full;
      } catch {
        return;
      }
    }
    const owner = this.prefs(key)[0]?.id;
    if (!owner) {
      return;
    }
    for (const target of targets) {
      try {
        if (this.isLocal(target.address)) {
          const store = await this.localStoreHolding(key, target.record);
          if (!store) {
            continue;
          }
          if (newest.deleted) {
            await store.delete(key, newest.mtimeMs, newest.epoch ?? 0);
          } else {
            await store.put(key, newest.value, newest.mtimeMs, newest.epoch ?? 0);
          }
          continue;
        }
        if (newest.deleted) {
          await this.replicateDelete(target.address, owner, key, newest.mtimeMs, newest.epoch ?? 0);
        } else {
          await this.replicatePut(
            target.address,
            owner,
            key,
            newest.value,
            newest.mtimeMs,
            newest.epoch ?? 0,
          );
        }
      } catch {
        // Another read or repair pass will retry.
      }
    }
  }

  /** 本地哪份 store 存着这份较旧的记录（主分片或副本）。 */
  private async localStoreHolding(
    key: string,
    stale: KVValue,
  ): Promise<LevelStore | undefined> {
    for (const shard of this.shards) {
      const rec = await shard.store.inspect(key);
      if (rec && compareVersion(rec, stale) === 0) {
        return shard.store;
      }
    }
    await this.replicas.discover();
    for (const store of this.replicas.all()) {
      const rec = await store.inspect(key);
      if (rec && compareVersion(rec, stale) === 0) {
        return store;
      }
    }
    return undefined;
  }

  private async maybeGcTombstones(): Promise<void> {
    const interval = this.config.tombstoneGcIntervalMs;
    if (!interval || interval < 0) {
      return;
    }
    const now = Date.now();
    if (now - this.lastTombstoneGcMs < interval) {
      return;
    }
    this.lastTombstoneGcMs = now;
    try {
      await this.gcTombstones(now);
    } catch {
      // GC is best-effort; the next interval retries.
    }
  }

  /**
   * 丢掉早于 TTL、且偏好列表上已有法定人数确认删除的墓碑。
   */
  async gcTombstones(now = Date.now()): Promise<number> {
    const ttl = this.config.tombstoneTtlMs;
    if (!ttl || ttl < 0) {
      return 0;
    }
    const cutoff = now - ttl;
    const quorum = this.readQuorum();
    let removed = 0;
    const stores = await this.localStores();
    for (const store of stores) {
      let startAfter: string | undefined;
      for (;;) {
        const page = await store.list({ includeDeleted: true, maxKeys: 1000, startAfter });
        for (const entry of page.objects) {
          if (!entry.deleted || entry.mtimeMs >= cutoff) {
            continue;
          }
          const samples = await this.versionSamples(entry.key);
          if (!tombstoneReplicated(entry, samples, quorum)) {
            continue;
          }
          for (const target of stores) {
            const rec = await target.inspect(entry.key);
            if (rec && compareVersion(rec, entry) <= 0 && (await target.purge(entry.key))) {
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
    }
    return removed;
  }

  private async localStores(): Promise<LevelStore[]> {
    await this.replicas.discover();
    return [...this.shards.map((shard) => shard.store), ...this.replicas.all()];
  }

  private async versionSamples(
    key: string,
  ): Promise<Array<{ mtimeMs: number; epoch?: number; deleted?: boolean } | null>> {
    const samples: Array<{ mtimeMs: number; epoch?: number; deleted?: boolean } | null> = [];
    const seen = new Set<string>();
    for (const vnode of this.prefs(key)) {
      if (seen.has(vnode.address)) {
        continue;
      }
      seen.add(vnode.address);
      if (this.isLocal(vnode.address)) {
        const local = await this.localAnyInspect(key);
        samples.push(local);
        continue;
      }
      try {
        samples.push(await this.transport.proxyInspectAny(vnode.address, key));
      } catch {
        // Unreachable peers do not confirm the delete.
      }
    }
    return samples;
  }

  /** 在偏好列表上观察当前 fence（含墓碑）。 */
  private async observeVersion(
    key: string,
    peers: VnodeInfo[],
  ): Promise<{ epoch: number; mtimeMs: number }> {
    let best = { epoch: 0, mtimeMs: 0 };
    const local = await this.localAnyInspect(key);
    if (local) {
      best = { epoch: local.epoch ?? 0, mtimeMs: local.mtimeMs };
    }
    const tried = new Set<string>([this.config.advertiseAddr]);
    for (const vnode of peers) {
      if (tried.has(vnode.address)) {
        continue;
      }
      tried.add(vnode.address);
      try {
        const remote = await this.transport.proxyInspectAny(vnode.address, key);
        if (remote && compareVersion(remote, best) > 0) {
          best = { epoch: remote.epoch ?? 0, mtimeMs: remote.mtimeMs };
        }
      } catch {
        continue;
      }
    }
    return best;
  }

  /**
   * 取 failover 租约：协调器要拿到存活的偏好节点多数同意。
   * 有人已持有且未过期就抛 NOT_PRIMARY。
   */
  private async acquireFailoverLease(key: string, live: VnodeInfo[]): Promise<void> {
    const ttl = this.config.failoverLeaseMs ?? 5000;
    const quorum = this.writeQuorum();
    const holder = this.config.advertiseAddr;
    const token = `${holder}#${Date.now()}#${Math.random().toString(36).slice(2, 10)}`;
    const now = Date.now();
    const local = this.leases.grant(key, holder, ttl, token, now);
    if (!local.granted) {
      throw new DLevelDBError(
        'NOT_PRIMARY',
        `failover lease held by ${local.lease.holder} until ${local.lease.expiresAt}`,
      );
    }
    let grants = 1;
    for (const vnode of live) {
      if (this.isLocal(vnode.address)) {
        continue;
      }
      try {
        const ok = await this.transport.proxyLeaseGrant(vnode.address, key, holder, ttl, token);
        if (ok) {
          grants += 1;
        }
      } catch {
        // Unreachable peers do not vote.
      }
    }
    if (grants < quorum) {
      this.leases.release(key, holder);
      throw new DLevelDBError(
        'QUORUM_FAILED',
        `failover lease ${quorum} not met (grants=${grants})`,
      );
    }
  }

  /** 处理其他节点发来的租约请求。 */
  grantFailoverLease(key: string, holder: string, durationMs: number, token: string): boolean {
    return this.leases.grant(key, holder, durationMs, token).granted;
  }

  releaseFailoverLease(key: string, holder: string): void {
    this.leases.release(key, holder);
  }

  private async replicatePut(
    address: string,
    ownerVnodeId: string,
    key: string,
    value: Buffer,
    mtimeMs: number,
    epoch: number,
  ): Promise<void> {
    if (this.isLocal(address)) {
      await this.replicateLocalPut(ownerVnodeId, key, value, mtimeMs, epoch);
      return;
    }
    await this.transport.replicatePut(address, ownerVnodeId, key, value, mtimeMs, epoch);
  }

  private async replicateDelete(
    address: string,
    ownerVnodeId: string,
    key: string,
    mtimeMs: number,
    epoch: number,
  ): Promise<void> {
    if (this.isLocal(address)) {
      await this.replicateLocalDelete(ownerVnodeId, key, mtimeMs, epoch);
      return;
    }
    await this.transport.replicateDelete(address, ownerVnodeId, key, mtimeMs, epoch);
  }

  private prefs(key: string): VnodeInfo[] {
    return this.ring.preferenceList(hashKey(key), this.effectiveN());
  }

  private isLocal(address: string): boolean {
    return address === this.config.advertiseAddr;
  }

  private scanTargets(): string[] {
    const addrs = new Set<string>([this.config.advertiseAddr, ...this.config.peers, ...this.ring.physicalAddresses()]);
    return [...addrs];
  }

  private async joinWithRetry(peers: string[]): Promise<void> {
    if (this.joining) {
      return;
    }
    this.joining = true;
    const delays = [200, 500, 1000, 2000, 2000, 5000];
    let attempt = 0;
    while (!this.closed) {
      for (const peer of peers) {
        try {
          await this.ring.join(peer);
          await this.ring.stabilize();
          void this.repairOnJoin();
          this.joining = false;
          return;
        } catch {
          // try next peer
        }
      }
      if (this.closed) {
        break;
      }
      const delay = delays[Math.min(attempt, delays.length - 1)] ?? 5000;
      attempt += 1;
      await new Promise((resolve) => setTimeout(resolve, delay));
    }
  }

  /** Copy keys this node is responsible for from any live peer, keeping the newer mtime. */
  async repairOnJoin(): Promise<void> {
    if (this.repairing || this.closed) {
      return;
    }
    this.repairing = true;
    try {
      const vnodeIds = this.ring.sortedKnown().map((vnode) => vnode.id);
      for (const addr of this.scanTargets()) {
        if (this.isLocal(addr) || !(await this.transport.ping(addr))) {
          continue;
        }
        try {
          await this.repairFrom(addr, vnodeIds);
        } catch {
          // This peer can be down. Another live peer still has the copies.
        }
      }
    } finally {
      this.repairing = false;
    }
  }

  private repairing = false;

  private primaryUnreachable(err: unknown): boolean {
    return err instanceof DLevelDBError && (err.code === 'PRIMARY_UNAVAILABLE' || err.code === 'TIMEOUT');
  }

  private async repairFrom(addr: string, vnodeIds: string[]): Promise<void> {
    const scanOpts = { maxKeys: 10_000, includeDeleted: true };
    const pages = [
      await this.transport.proxyScan(addr, scanOpts),
      vnodeIds.length > 0
        ? await this.transport.proxyScanReplica(addr, vnodeIds, scanOpts)
        : { objects: [], truncated: false },
    ];
    for (const page of pages) {
      for (const entry of page.objects) {
        const prefs = this.prefs(entry.key);
        const owner = prefs[0];
        if (!owner || !prefs.some((vnode) => this.isLocal(vnode.address))) {
          continue;
        }
        const local = await this.localAnyInspect(entry.key);
        if (local && compareVersion(local, entry) >= 0) {
          continue;
        }
        const entryEpoch = entry.epoch ?? 0;
        if (entry.deleted) {
          if (this.ownsPrimary(owner.id)) {
            const shard = this.shardById.get(owner.id);
            if (shard) {
              await shard.store.delete(entry.key, entry.mtimeMs, entryEpoch);
            }
          } else {
            await this.replicateLocalDelete(owner.id, entry.key, entry.mtimeMs, entryEpoch);
          }
          continue;
        }
        const remote = await this.transport.proxyGetAny(addr, entry.key);
        if (!remote) {
          continue;
        }
        const remoteVer = {
          mtimeMs: remote.mtimeMs || entry.mtimeMs,
          epoch: remote.epoch ?? entryEpoch,
        };
        if (local && compareVersion(local, remoteVer) >= 0) {
          continue;
        }
        if (this.ownsPrimary(owner.id)) {
          const shard = this.shardById.get(owner.id);
          if (shard) {
            await shard.store.put(entry.key, remote.value, remoteVer.mtimeMs, remoteVer.epoch);
          }
        } else {
          await this.replicateLocalPut(owner.id, entry.key, remote.value, remoteVer.mtimeMs, remoteVer.epoch);
        }
      }
    }
  }
}
