export interface VnodeInfo {
  /** `{nodeId}-{seq}` */
  id: string;
  nodeId: string;
  seq: number;
  /** SHA-1 hex，40 字符 */
  hash: string;
  /** 该物理节点 API 的 host:port */
  address: string;
}

export interface KVMeta {
  size: number;
  crc: number;
  mtimeMs: number;
  /**
   * 写世代。failover 写会 +1；复制/repair 拒绝更低 epoch，
   * 防止旧 primary 恢复后用更高 wall-clock 盖掉新值。
   */
  epoch?: number;
  /** 墓碑：键已删，但仍参与版本比较，防止 repair 把旧值复活。 */
  deleted?: boolean;
}

export interface KVValue extends KVMeta {
  value: Buffer;
}

export interface KVEntry extends KVMeta {
  key: string;
}

export interface ScanOptions {
  prefix?: string;
  startAfter?: string;
  maxKeys?: number;
  /** 默认 false；repair 需要 true 才能看到墓碑。 */
  includeDeleted?: boolean;
}

export interface ScanResult {
  objects: KVEntry[];
  truncated: boolean;
}

export interface DLevelDBConfig {
  dataDir: string;
  nodeId: string;
  advertiseAddr: string;
  peers: string[];
  vnodeCount: number;
  replicas: number;
  writeQuorum?: number;
  /** 未设置时与写法定人数相同，取有效副本数的多数。 */
  readQuorum?: number;
  /**
   * 读应答不足法定人数时是否报错。默认 false：退化为「应答里取最新」，
   * 保住可用性；设 true 则强制强一致读。
   */
  readQuorumStrict?: boolean;
  /** failover 协调器租约时长，默认 5 秒。 */
  failoverLeaseMs?: number;
  /** 墓碑保留时间。默认 24 小时；小于 0 表示不回收。 */
  tombstoneTtlMs?: number;
  /** 墓碑回收扫描间隔。默认 60 秒。 */
  tombstoneGcIntervalMs?: number;
  /** 写入是否同步落盘，默认 true。 */
  sync?: boolean;
  /** @deprecated 标准品不再使用 packed block，保留仅为兼容旧调用方。 */
  blockSize?: number;
  /** @deprecated 标准品不再使用 packed block，保留仅为兼容旧调用方。 */
  bufferSize?: number;
  /** 兼容旧字段，等同于 sync。 */
  fsyncOnFlush?: boolean;
  stabilizeIntervalMs: number;
  rpcTimeoutMs: number;
  /** 配了就走双向 TLS（DLEVELDB_TLS_CERT / _KEY / _CA）。 */
  tls?: import('./tls.js').TlsMaterial;
}

export type DLevelDBErrorCode =
  | 'PRIMARY_UNAVAILABLE'
  | 'QUORUM_FAILED'
  | 'TIMEOUT'
  | 'BAD_REQUEST'
  | 'NOT_PRIMARY'
  | 'STALE_EPOCH'
  | 'PRECONDITION_FAILED';

export class DLevelDBError extends Error {
  readonly code: DLevelDBErrorCode;

  constructor(code: DLevelDBErrorCode, message: string) {
    super(message);
    this.name = 'DLevelDBError';
    this.code = code;
  }
}

export interface DLevelDBStats {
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
  dataDir: string;
  nodeId: string;
  vnodeCount: number;
  peers: string[];
  configuredReplicas: number;
  effectiveReplicas: number;
  writeQuorum: number;
  readQuorum: number;
}

export interface DLevelDBStatus {
  layer: '分布式 LevelDB';
  nodeId: string;
  address: string;
  vnodes: {
    id: string;
    seq: number;
    hash: string;
    successor: VnodeInfo | null;
    predecessor: VnodeInfo | null;
    successorList: VnodeInfo[];
  }[];
  peers: string[];
  knownVnodes: VnodeInfo[];
  physicalNodes: number;
  configuredReplicas: number;
  effectiveReplicas: number;
  writeQuorum: number;
  readQuorum: number;
  usesLegacyLayout: boolean;
  repair: {
    implemented: boolean;
    note: string;
  };
}

export interface ChordTransport {
  findSuccessor(address: string, hash: string, hops?: number): Promise<VnodeInfo>;
  notify(address: string, vnode: VnodeInfo, targetId: string): Promise<void>;
  getPredecessor(address: string, vnodeId: string): Promise<VnodeInfo | null>;
  getSuccessorList(address: string, vnodeId: string): Promise<VnodeInfo[]>;
  ping(address: string): Promise<boolean>;
  announce(address: string, vnodes: VnodeInfo[]): Promise<VnodeInfo[]>;
}
