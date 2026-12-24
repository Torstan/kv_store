# kvstore_server v1 实施方案

> **历史基线说明**：本文件为已冻结的 v1 实施契约与设计基线，仅保留历史对照。其中 [D001](../DECISIONS.md#d001-kvrocks-style-three-column-family-rocksdb-layout-and-versioned-metadata) 的 3 个数据 CF 二进制编码、26 条核心数据命令语义及 [D002](../DECISIONS.md#d002-dual-thread-pool-execution-with-per-key-moodycamel-style-mpsc-queues-and-libco-wakeup-pipes) 双线程池隔离仍有效；自 v1 之后，仓库已新增 `replication` 第 4 CF、`src/replication/` 模块、复制控制命令与 5 步退出顺序（[D005](../DECISIONS.md#d005-asynchronous-master-slave-replication-via-rocksdb-checkpoint-full-sync-and-wal-logical-op-incremental-sync)）、WAL/缓存/批处理优化（[D006](../DECISIONS.md#d006-compact-set-wal-reference-post-flush-archived-wal-trimming-shared-block-cache-and-geometric-resp2-encoding)、[D007](../DECISIONS.md#d007-striped-db-lock-waiter-counted-write-notification-pipeline-batch-scatter-gather-and-in-shard-batch-storage-apis)）及扩展验证体系（[D008](../DECISIONS.md#d008-lean-implementation-independent-verification-targets-lean-4-genmc-libfuzzer-real-redis-differential)）。当前架构与有效契约以根目录 [AGENTS.md](../AGENTS.md) 和 [DECISIONS.md](../DECISIONS.md) 为准。

## 1. 目标说明

在 `/Users/ginobili/code/self/kv_store` 中使用 C++17 构建 `kvstore_server`：一个高性能、持久化、兼容 Redis 协议（RESP2，Redis 6.0 语义）的 KV 服务端，底层基于 **RocksDB**（git submodule `third_party/rocksdb`）与 **libco**（`/Users/ginobili/code/self/libco`）。

核心架构目标：
1. **Kvrocks 风格的 RocksDB 数据映射**：通过 3 个 Column Family（`default`、`metadata`、`zset_score`）实现 `String`、`Hash`、`List`、`Set`、`ZSet` 五种数据结构，并引入带版本号（`version`）的元数据支持 O(1) `DEL` 与惰性 TTL 过期。
2. **双线程池架构**：
   - **libco I/O 线程池**：每个连接一个协程 + 持久化 `co::FdWatcher` 处理客户端 TCP 连接（不启用全局 syscall hook，避免干扰 RocksDB 文件 I/O）。
   - **RocksDB 工作线程池**：`M` 个工作线程与 `M` 个无锁 Moodycamel 风格 per-producer 分块 MPSC 队列（`MpscBlockQueue`，参考 `/Users/ginobili/code/self/cpp_util/concurrent_queue/include/concurrent_queue/simple_concurrent_queue.h` 并适配显式 `ProducerId` 与消费端块回收）一一对应，按序执行命令。
   - **按 Key 哈希确定性分片**：每个 key 通过 `Fnv1a64(key) % M` 路由到固定分片线程，实现单 key 天然单写者/单所有者串行化，无需额外的 key 级互斥锁。
3. **软件设计哲学（深模块与信息隐藏）**：
   - 严格划分 `protocol`、`command`、`runtime`、`storage`、`server` 五个核心模块边界。
   - RocksDB 头文件严格限制在 `src/storage/` 内部；`libco` 头文件严格限制在 `src/server/` 内部；二进制编码与元数据格式严格隐藏在 `src/storage/` 内部。

---

## 2. 模块边界与职责

| 模块 | 对外暴露接口 | 内部隐藏的复杂度 |
| --- | --- | --- |
| `src/storage/` | `StorageEngine` 领域操作方法 + `StorageStatus` / `KeyType` 值类型 | RocksDB `DB*`/CF/`WriteBatch`/`Iterator`、Kvrocks 二进制编解码、保序 IEEE-754 double 编码、单调版本号生成、惰性过期判断 |
| `src/runtime/` | `MpscBlockQueue<T>`、`ShardExecutor`（`ShardForKey`、`Submit`、`Start`/`Stop`） | per-producer 子队列、block 分配与回收、自旋+休眠防丢唤醒屏障、工作线程生命周期 |
| `src/protocol/` | `RespParser`、`RespEncoder`、`CommandArgs` | 增量 TCP 流解析、inline 与 multibulk RESP2 帧解析、二进制安全与长度上限保护、零多余分配的响应拼装 |
| `src/command/` | `CommandDispatcher`（`Classify`、`ExecuteLocal`、`ExecuteSingleKey`、`ExecuteMultiKeyShard`、`MergeMultiKeyResults`） | Redis 6.0 命令表、参数数量/数值/选项校验、单命令内重复参数归一化、`WRONGTYPE` 与错误格式化 |
| `src/server/` | `KvStoreServer`（`Start`、`Stop`、`BoundPort`） | TCP 监听配置、Accept 循环、`libco` `ThreadEnv`/`FdWatcher`/`CoCond`、wakeup pipe、支持 pipeline 的连接协程、嵌套式优雅退出 |

---

## 3. Kvrocks 风格 RocksDB 存储布局

单个 RocksDB 实例内划分 3 个 Column Family：
1. **`metadata` CF**：存储复合类型的 `Metadata`，以及 `String` 类型的内联 `Metadata + value`。
2. **`default`（subkey）CF**：存储 Hash 字段、List 元素、Set 成员、以及 ZSet 的 `member -> score`。
3. **`zset_score` CF**：存储 ZSet 的 `(保序编码 score, member) -> empty`，支持 O(log N + K) 的 `ZRANGE` 范围扫描。

### 二进制编码规则（所有整数均采用大端序 Big-Endian）

- **Metadata Key（`metadata` CF）**：原始 `user_key` 字节序列。
- **Metadata Value（`metadata` CF）**：
  - **String**：`[flags: 1B (type=1)][expire_ms: 8B][原始 value 字节]`
  - **Hash / Set / ZSet**：`[flags: 1B (type=2|4|5)][expire_ms: 8B][version: 8B][size: 8B]`（固定 25 字节）。
  - **List**：`[flags: 1B (type=3)][expire_ms: 8B][version: 8B][size: 8B][head: 8B][tail: 8B]`（固定 41 字节；初始化时 `head = tail = 1ULL << 63`）。
- **Internal Subkey（`default` CF）**：`[key_len: 4B][user_key][version: 8B][subkey]`
  - **Hash**：`subkey = field`，`value = field_value`
  - **List**：`subkey = uint64_be(index)`，`value = element`（`LPUSH` 写 `--head`，`RPUSH` 写 `tail++`）
  - **Set**：`subkey = member`，`value = ""`
  - **ZSet（`default` CF）**：`subkey = member`，`value = uint64_be(raw_double_bits)`
- **ZSet Score Key（`zset_score` CF）**：`[key_len: 4B][user_key][version: 8B][encoded_score: 8B][member] -> ""`
  - **保序 IEEE-754 double 编码**：`-0.0` 归一化为 `+0.0`；拒绝 `NaN`；正数/零翻转符号位 `u ^ (1ULL << 63)`，负数按位取反 `~u`，按大端序写入 8 字节。
- **单调版本号生成器**：原子 CAS 保证严格单调递增非零 `uint64_t`（以 `now_us << 11` 为下界）。
- **原子性与边界细节**：
  - 所有写命令通过单个 `rocksdb::WriteBatch` 提交。
  - 复合类型 `size` 降为 `0` 时自动删除 `metadata` CF 中的元数据键。
  - 多参数写命令在查询 RocksDB 前对单命令内重复 field/member 去重归一化。

---

## 4. v1 支持的命令契约（Redis 6.0 语义，共 26 条）

| 分类 | 命令列表 | 关键契约说明 |
| --- | --- | --- |
| **通用与连接 (6)** | `PING [msg]`、`DEL key [...]`、`EXISTS key [...]`、`TYPE key`、`EXPIRE key seconds`、`TTL key` | `DEL` 为 O(1) 删除元数据；`EXISTS` 对重复存在的 key 累加计数；`EXPIRE <= 0` 立即删除；`TTL` 返回 `-2`（不存在/已过期）、`-1`（无过期）或四舍五入的剩余秒数 `>= 0`。 |
| **String (4)** | `GET`、`SET key val [EX sec \| PX ms]`、`MGET key [...]`、`INCRBY key delta` | `SET` 可覆盖任意已有类型并校验 TTL `> 0`；`MGET` 遇到非 string 键返回 `nil`；`INCRBY` 检测 `int64` 溢出并保留原有 TTL。 |
| **Hash (4)** | `HSET key f v [f v ...]`、`HGET key f`、`HDEL key f [...]`、`HGETALL key` | `HSET` 仅返回新增字段数量；`HDEL` 在 `size == 0` 时删除元数据。 |
| **List (4)** | `LPUSH key e [...]`、`RPUSH key e [...]`、`LPOP key`、`LRANGE key start stop` | `LPUSH k a b c` 结果为 `[c, b, a]`；`LRANGE` 支持负索引与越界裁剪；`LPOP` 在 `size == 0` 时删除元数据。 |
| **Set (4)** | `SADD key m [...]`、`SREM key m [...]`、`SISMEMBER key m`、`SMEMBERS key` | 单命令内自动处理重复成员；`SREM` 在 `size == 0` 时删除元数据。 |
| **ZSet (4)** | `ZADD key s m [s m ...]`、`ZREM key m [...]`、`ZSCORE key m`、`ZRANGE key start stop [WITHSCORES]` | 拒绝 `NaN`；更新已有成员分数时原子替换 `zset_score` 项且不增加 `size`；`ZRANGE` 支持负索引与 `WITHSCORES`。 |

---

## 5. 优雅退出顺序契约

严格按依赖反向嵌套退出：
1. 停止 `Accept` 循环，不再接收新连接。
2. 通知所有 `IoWorker` 停止接收新命令、取消空闲连接的 `FdWatcher`；正在等待 RocksDB 回复的连接等待在途响应完成后自然退出，并 `join` 全部 `IoWorker` 线程。
3. 停止 `ShardExecutor`，唤醒并 `join` 全部 RocksDB 工作线程。
4. 关闭 `StorageEngine`（关闭 RocksDB）。

---

## 6. 验证矩阵

- `test_encoding`：大端序、保序 double 编码、`NaN` 拒绝、前缀安全 subkey、5 种 metadata 编解码、版本号单调性。
- `test_mpsc_queue`：单/多生产者 FIFO、8P-1C 超过 300 万条压测验证运行期 block 回收、`WaitDequeue` 休眠/唤醒竞争测试。
- `test_resp`：逐字节分片、pipeline、二进制安全载荷、inline 命令、畸形帧与超限拒绝。
- `test_storage`：独立临时 RocksDB 目录 + 可注入伪时钟，覆盖全部 26 条命令语义、重复参数、`WRONGTYPE`、O(1) 版本隔离与重启持久化。
- `test_shard_executor`：并发下同 key 按序执行、多 key 跨分片扇出汇总、优雅关闭。
- `test_server_e2e`：真实 TCP 服务端多客户端并发、pipeline、半包发送、重启持久化、优雅关闭；辅以 `redis-cli` 与 `redis-benchmark` 冒烟验证，以及 ASan/UBSan/TSan 与 `clang-format`/`clang-tidy` 检查。
