import { loadTls } from './tls.js';
import type { DLevelDBConfig } from './types.js';

export function majority(n: number): number {
  if (n <= 0) {
    return 0;
  }
  return Math.floor(n / 2) + 1;
}

/** 有效副本数不能超过不同物理机数量；单机时恒为 1。 */
export function effectiveReplicas(configuredN: number, physicalNodes: number): number {
  const n = Math.max(1, configuredN);
  const p = Math.max(1, physicalNodes);
  return Math.min(n, p);
}

/** 未显式配置时，写法定人数取有效 N 的多数。 */
export function effectiveWriteQuorum(configuredW: number | undefined, effectiveN: number): number {
  if (effectiveN <= 0) {
    return 0;
  }
  if (configuredW === undefined || Number.isNaN(configuredW)) {
    return majority(effectiveN);
  }
  const w = Math.max(1, Math.floor(configuredW));
  return Math.min(w, effectiveN);
}

export function parsePeerList(raw: string | undefined): string[] {
  if (!raw) {
    return [];
  }
  const seen = new Set<string>();
  const out: string[] = [];
  for (const part of raw.split(',')) {
    const addr = part.trim();
    if (!addr || seen.has(addr)) {
      continue;
    }
    seen.add(addr);
    out.push(addr);
  }
  return out;
}

function envFirst(env: NodeJS.ProcessEnv, ...names: string[]): string | undefined {
  for (const name of names) {
    const value = env[name];
    if (value !== undefined && value !== '') {
      return value;
    }
  }
  return undefined;
}

export function loadConfig(env: NodeJS.ProcessEnv = process.env, overrides: Partial<DLevelDBConfig> = {}): DLevelDBConfig {
  const port = Number(envFirst(env, 'DLEVELDB_PORT', 'S3DFS_API_PORT') ?? 9000);
  const advertiseAddr = overrides.advertiseAddr ?? envFirst(env, 'DLEVELDB_ADVERTISE_ADDR', 'S3DFS_ADVERTISE_ADDR') ?? `127.0.0.1:${port}`;
  const configuredPeers = parsePeerList(overrides.peers ? overrides.peers.join(',') : envFirst(env, 'DLEVELDB_PEERS', 'S3DFS_PEERS'));
  const peers = configuredPeers.filter((p) => p !== advertiseAddr);

  const vnodeCount = overrides.vnodeCount ?? Math.max(1, Number(envFirst(env, 'DLEVELDB_VNODES', 'S3DFS_VNODES') ?? 1) || 1);
  const replicas = overrides.replicas ?? Math.max(1, Number(envFirst(env, 'DLEVELDB_REPLICAS', 'S3DFS_REPLICAS') ?? 3) || 3);
  const quorumRaw = envFirst(env, 'DLEVELDB_WRITE_QUORUM', 'S3DFS_WRITE_QUORUM');
  const writeQuorum =
    overrides.writeQuorum ??
    (quorumRaw === undefined ? undefined : Math.max(1, Number(quorumRaw) || 1));
  const readRaw = envFirst(env, 'DLEVELDB_READ_QUORUM');
  const readQuorum =
    overrides.readQuorum ?? (readRaw === undefined ? undefined : Math.max(1, Number(readRaw) || 1));
  const strictRaw = envFirst(env, 'DLEVELDB_READ_QUORUM_STRICT');
  const readQuorumStrict =
    overrides.readQuorumStrict ??
    (strictRaw === undefined ? false : ['1', 'true', 'yes', 'on'].includes(strictRaw.toLowerCase()));
  const ttlRaw = envFirst(env, 'DLEVELDB_TOMBSTONE_TTL_MS');
  const tombstoneTtlMs =
    overrides.tombstoneTtlMs ?? (ttlRaw === undefined ? 86_400_000 : Number(ttlRaw));
  const gcRaw = envFirst(env, 'DLEVELDB_TOMBSTONE_GC_INTERVAL_MS');
  const tombstoneGcIntervalMs =
    overrides.tombstoneGcIntervalMs ?? (gcRaw === undefined ? 60_000 : Number(gcRaw));
  const leaseRaw = envFirst(env, 'DLEVELDB_FAILOVER_LEASE_MS');
  const failoverLeaseMs =
    overrides.failoverLeaseMs ?? (leaseRaw === undefined ? 5_000 : Number(leaseRaw));

  const syncRaw = envFirst(env, 'DLEVELDB_SYNC');
  const sync =
    overrides.sync ??
    overrides.fsyncOnFlush ??
    (syncRaw === undefined ? true : !['0', 'false', 'no', 'off'].includes(syncRaw.toLowerCase()));

  return {
    dataDir: overrides.dataDir ?? envFirst(env, 'DLEVELDB_DATA_DIR', 'S3DFS_DATA_DIR') ?? './data',
    nodeId: overrides.nodeId ?? envFirst(env, 'DLEVELDB_NODE_ID', 'S3DFS_NODE_ID') ?? 'node1',
    advertiseAddr,
    peers,
    vnodeCount,
    replicas,
    writeQuorum,
    readQuorum,
    readQuorumStrict,
    tombstoneTtlMs,
    tombstoneGcIntervalMs,
    failoverLeaseMs,
    sync,
    fsyncOnFlush: sync,
    stabilizeIntervalMs:
      overrides.stabilizeIntervalMs ?? (Number(envFirst(env, 'DLEVELDB_STABILIZE_INTERVAL_MS', 'S3DFS_STABILIZE_INTERVAL_MS') ?? 500) || 500),
    rpcTimeoutMs: overrides.rpcTimeoutMs ?? (Number(envFirst(env, 'DLEVELDB_RPC_TIMEOUT_MS', 'S3DFS_RPC_TIMEOUT_MS') ?? 10000) || 10000),
    tls: overrides.tls ?? loadTls(env),
  };
}
