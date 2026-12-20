# dleveldb 设计说明

| | |
| --- | --- |
| 读者 | 对接放置规则或 HTTP RPC 的人 |
| 本文回答 | key 落在哪、磁盘上有什么、故障时 Put 由谁接受、对外有哪些路径 |
| 相关 | 分层和读写路径见 [architecture.md](architecture.md) |

## 放置

- key 的哈希：`SHA-1(utf8(key))`，160 位，写成 40 个十六进制字符。
- vnode 的哈希：`SHA-1(utf8(`${nodeId}:${seq}`))`。注意哈希输入里的序号**不补零**，例如 `node1:0`、`node1:10`。对外展示的 id 则是 `{nodeId}-{seq}`，例如 `node1-0`。
- 主副本 = 环上 key 哈希的后继（successor）。
- 偏好列表：从主副本沿环前进，每个物理 `nodeId` 最多选一个 vnode，直到凑满 N 个，或环上没有更多物理机。
- 有效副本数：`N_eff = min(配置的 N, 当前不同物理机数量)`。
- 写法定人数：未配置时取 `N_eff` 的多数 `floor(N_eff / 2) + 1`；显式配置时也不会超过 `N_eff`。

## 磁盘布局

```
data/shards/{nodeId}-{seq}/    # 本机主副本，标准 LevelDB 目录（有 CURRENT、MANIFEST、*.ldb）
data/replicas/{owner-vnode}/   # 其他 vnode 的副本，同样是标准 LevelDB
```

不会再创建 packed-block 用的 `data/index` 或 `data/blocks`。

LevelDB 中的 value 默认编码为：

```
magic "DLKV"   4 bytes
crc32          uint32 LE，对原始 value 计算
mtimeMs        uint64 LE
size           uint32 LE
value          size bytes
```

`Get` 返回原始字节和元数据；`Head` 只返回 size / crc / mtime。若读到的是没有信封的旧数据，则按原始字节处理，mtime 记为 0。

## 副本与故障

- 写入先落主副本的 shard，再复制到偏好列表中的跟随者；跟随者把数据写到 `replicas/{主 vnode id}/`，而不是写进自己的主 shard。这样即使所有权日后仍指向原来的 vnode，副本也找得到。
- 失败的 vnode 留在 known 集合里并标为 down，key 的所有者不变。
- Chord 的 `findSuccessor`、stabilize、finger 只使用仍然活着的 vnode。
- 主副本不可达时，偏好列表里第一个还活着的节点在剩余副本达到写法定人数时接受 Put，数据写进该主 vnode 的副本库。
- 读取顺序：本机所有 shard → 本机所有已发现的 replica 目录 → 其他节点的 `get-any` / `head-any`。
- `repairOnJoin` 在加入环之后以及每个稳定周期运行。本机负责的 key 会从其他存活节点的主分片和副本里按较新的 `mtime` 补齐。

## 双向 TLS

`DLEVELDB_TLS_CERT`、`DLEVELDB_TLS_KEY`、`DLEVELDB_TLS_CA` 是三个 PEM 文件的路径，要么都配，要么都不配，只配一部分时进程启动失败。都配了以后：

- HTTP 口换成 HTTPS，要求客户端出示证书，并且只认 `DLEVELDB_TLS_CA` 签发的证书（`requestCert` + `rejectUnauthorized`，最低 TLS 1.2）。明文请求和不带证书的请求在握手时就断开。
- 节点之间的 Chord、复制、转发和 failover 请求都走 `https://`，带上本机证书。
- s3dfs 里的 link 传输（长连接帧协议）也换成 `tls.connect` / `tls.createServer`，校验规则相同。
- 证书谁来签、多久换由部署方决定。dleveldb 只读文件，不签证、不轮换；换证书要重启进程。
- 所有节点要一起开或一起关，混开的集群里明文节点和加密节点互相连不上。

`scripts/test-tls.mjs` 用 openssl 生成 P-256 证书起两个节点，检查加密节点之间能写能读，明文请求和不带证书的请求都被拒绝。

## HTTP RPC

规范前缀是 `/_dleveldb/`。同时也接受 `/_s3dfs/` 以及旧的 `/_s3dfs/dleveldb/`。请求头以 `x-dleveldb-*` 为准，并接受 `x-s3dfs-*` 作为别名。

| 方法 | 路径 | 作用 |
| --- | --- | --- |
| GET | `/_dleveldb/cluster` | 集群状态：vnode、后继、有效 N / W |
| GET | `/_dleveldb/cluster/lookup?key=` | 某个 key 的哈希和偏好列表 |
| GET | `/_dleveldb/stats` | 本机统计 |
| GET | `/health` | API 进程探活（Nest 提供） |
| POST | `/_dleveldb/flush` | 刷新本地分片 |
| POST | `/_dleveldb/compact` | 压缩本地 LevelDB |
| POST | `/_dleveldb/kv/put` | 客户端写入（可被转发到主副本） |
| POST | `/_dleveldb/kv/put-if` | 条件写入。请求头 `x-dleveldb-if-match: <版本>` 要求当前版本相同，`x-dleveldb-if-none-match: *` 要求 key 不存在；不满足返回 412。平时在主副本上按 key 串行执行，和副本里最新的版本比较。主副本不可达时由偏好列表里第一个存活节点协调：拿到存活节点多数的 failover 租约后，按它们里最新的版本比较再写。网络分区时和普通 Put 一样可能两边都成功，只防进程退出 |
| POST | `/_dleveldb/kv/failover-put-if` | 主副本不可达时转给协调节点的条件写入，key 已带命名空间。本机不是协调节点时返回 `NOT_PRIMARY` |
| POST | `/_dleveldb/kv/failover-put` | 主副本不可达时，由偏好列表中的协调节点写入副本库。`forwarded=true` 且本机不是协调节点时返回 `NOT_PRIMARY` |
| GET | `/_dleveldb/kv/get?key=` | 客户端读取 |
| GET | `/_dleveldb/kv/head?key=` | 只取元数据 |
| POST | `/_dleveldb/kv/delete` | 客户端删除 |
| POST | `/_dleveldb/kv/scan` | 前缀扫描（集群归并） |
| GET/POST | `/_dleveldb/chord/*` | Chord：ping、find_successor、notify、predecessor、successor_list、announce（部分是 GET） |
| POST | `/_dleveldb/put` | 仅当本机是主副本时写入 |
| POST | `/_dleveldb/put-if` | 仅当本机是主副本时做条件写入（按 key 串行） |
| POST | `/_dleveldb/replicate` | 跟随者接收复制 |
| POST | `/_dleveldb/replicate-delete` | 跟随者接收删除 |
| GET | `/_dleveldb/get-any?key=` | 在本机任意 shard / replica 中查找 |
| GET | `/_dleveldb/head-any?key=` | 同上，只取元数据 |

写入的 key 放在请求头 `x-dleveldb-key`（URL 编码）里，body 是原始字节。`Get` 成功时，响应头带 `x-dleveldb-size`、`x-dleveldb-crc`、`x-dleveldb-mtime`，以及给条件写入用的 `x-dleveldb-version`（`<mtime>.<crc>`）。
