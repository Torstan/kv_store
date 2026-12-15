# Architectural Decisions

This file records significant architectural decisions and deliberate deferrals for `kvstore_server`.

---

## D001: Kvrocks-Style Three-Column-Family RocksDB Layout and Versioned Metadata

- **Date**: 2026-12-14
- **Status**: Accepted
- **Context / Boundary**: `src/storage/` owns the persistent mapping of Redis data structures (`String`, `Hash`, `List`, `Set`, `ZSet`) onto RocksDB. Deleting or expiring large compound keys must not block worker threads with O(N) subkey scans, and `ZRANGE` must serve score-ordered slices in O(log N + K) without scanning all members.
- **Choice**:
  - Use three Column Families inside one RocksDB instance: `metadata`, `default` (subkeys), and `zset_score`.
  - Store `String` values inline in `metadata` CF (`[flags:1B][expire_ms:8B][payload]`).
  - Store compound metadata in `metadata` CF with a strictly monotonic 64-bit `version` and `size` (plus `head`/`tail` for `List`), and prefix every subkey and `zset_score` key with `[key_len:4B][key][version:8B]`.
  - Encode ZSet scores in `zset_score` CF with an order-preserving IEEE-754 big-endian transform (`-0.0` normalized to `+0.0`, `NaN` rejected) so RocksDB's default bytewise comparator matches Redis `(score, member)` ordering.
  - Perform all mutations of a command inside one atomic `rocksdb::WriteBatch`.
- **Rationale**: Matches Kvrocks' proven on-disk layout: `DEL` and passive expiration are O(1) metadata operations, `GET`/`SET` require a single CF lookup, `LPUSH`/`RPUSH`/`LPOP`/`LRANGE` map to contiguous ordered indices, and `ZRANGE` scans `zset_score` sequentially without in-memory sorting.
- **Alternatives Considered**:
  - Single CF with prefix tags: increases compaction interference between metadata and large subkey payloads and complicates future per-CF tuning or compaction filters.
  - Unversioned subkeys with synchronous O(N) deletion: simpler encoding, but causes severe tail-latency spikes on `DEL` or key overwrite.
- **Reversal Cost**: High once persistent data directories exist on disk (on-disk format change).
- **Revisit Conditions**: When adding namespaces/databases (`SELECT`), multi-key transactions, or custom RocksDB comparators/compaction filters.

---

## D002: Dual Thread-Pool Execution with Per-Key Moodycamel-Style MPSC Queues and libco Wakeup Pipes

- **Date**: 2026-12-14
- **Status**: Accepted
- **Context / Boundary**: `src/server/` (`libco`) and `src/runtime/` coordinate network I/O and RocksDB storage execution. `libco`'s `CoCond`/`WaitRecord` are strictly single-thread confined, and calling RocksDB directly on `libco` I/O threads would stall unrelated client coroutines during disk I/O or compaction stalls. Meanwhile, `/Users/ginobili/code/self/cpp_util/concurrent_queue/include/concurrent_queue/simple_concurrent_queue.h` uses a global `static thread_local` producer cache and defers block deallocation until queue destruction (2M-element cap).
- **Choice**:
  - Separate execution into two pools: `N` `libco` I/O worker threads (`IoWorker`) and `M` RocksDB worker threads (`ShardExecutor`), paired 1:1 with `M` lock-free per-producer block queues (`MpscBlockQueue`).
  - Route every key deterministically via `Fnv1a64(key) % M`, making each shard worker the single owner/writer for its key partition (eliminating per-key mutexes while preserving single-key linearizability). Multi-key commands (`MGET`, `DEL`, `EXISTS`) scatter-gather grouped by shard.
  - Adapt the simplified Moodycamel algorithm to MPSC with explicit dense `ProducerId`s (one per `IoWorker`) and immediate single-consumer block reclamation/recycling upon draining a block.
  - Use non-blocking sockets + persistent `co::FdWatcher` directly (without `co_enable_hook_sys()`) so RocksDB file I/O is never intercepted by syscall hooks.
  - Return completed requests to the originating `IoWorker` via a per-`IoWorker` `MpscBlockQueue` + coalesced non-blocking wakeup pipe (`co::FdWatcher`), waking the waiting connection coroutine via a reusable per-connection `co::CoCond`.
- **Rationale**: Decouples network concurrency from storage latency, eliminates producer-producer queue contention and key-lock contention, respects `libco`'s single-thread coroutine contracts, and supports unbounded server uptime without memory growth.
- **Alternatives Considered**:
  - Direct RocksDB calls on `libco` worker threads with striped key mutexes: simpler wiring, but blocks all coroutines sharing an I/O thread during disk reads/writes.
  - Reusing `SimpleConcurrentQueue` verbatim: incompatible with multi-shard submission from one thread (`thread_local` slot exhaustion) and unbounded server lifetime (2M cap / no runtime block reclamation).
- **Reversal Cost**: Medium (confined to `src/runtime/` and `src/server/`; `src/storage/`, `src/protocol/`, and `src/command/` are unaffected).
- **Revisit Conditions**: If hot-key skew saturates a single RocksDB shard thread or if cross-key atomic commands (`RENAME`, `MSET` atomicity, `MULTI`/`EXEC`) are added.

---

## D003: Deferred Background Compaction GC and Scoped v1 Command Surface

- **Date**: 2026-12-14
- **Status**: Deferred (v1 scope boundary)
- **Context / Boundary**: Versioned metadata leaves orphaned subkeys in `default` and `zset_score` CFs after O(1) `DEL`, key overwrite, or passive TTL expiration until cleaned up during RocksDB compaction.
- **Choice**:
  - Implement 26 core Redis 6.0 commands in v1 (`PING`, `DEL`, `EXISTS`, `TYPE`, `EXPIRE`, `TTL`, plus 4 commands each for String, Hash, List, Set, ZSet).
  - Enforce passive expiration on read/write and version isolation immediately, while deferring RocksDB `CompactionFilter` background garbage collection of orphaned subkeys and expired keys to v2.
- **Rationale**: Keeps v1 focused on the core architecture, clean module boundaries, and full data-structure correctness without introducing RocksDB compaction-time metadata lookups and snapshot-safety hazards prematurely.
- **Temporary Approach**: Orphaned subkeys remain invisible to all commands (filtered by `version` prefix) and occupy disk space until a future compaction filter is enabled.
- **Revisit Conditions**: Before production deployment under high key-churn or heavy TTL workloads where space amplification from orphaned subkeys becomes material.

---

## D004: RocksDB as Git Submodule and External Local libco Linkage

- **Date**: 2026-12-14
- **Status**: Accepted
- **Context / Boundary**: Build system (`CMakeLists.txt`, `Makefile`) must build reproducibly on macOS arm64 (and Linux) with C++17 while integrating RocksDB latest release source and `/Users/ginobili/code/self/libco` without modifying `libco`.
- **Choice**:
  - Vendor RocksDB at `third_party/rocksdb` (updated 2026-12-15: populated from local release archive `/Users/ginobili/code/opensource/rocksdb/rocksdb-v11.12.tar.gz` after direct GitHub submodule clone hit repeated network drops; `CMakeLists.txt` builds `third_party/rocksdb` statically with `CMAKE_CXX_STANDARD 20` scoped strictly to RocksDB while keeping all `kvstore` targets strictly C++17), with RocksDB tests/tools/benchmarks/warnings-as-errors disabled.
  - Compile `libco`'s core coroutine and kqueue/epoll runtime sources from configurable `LIBCO_DIR` (default `/Users/ginobili/code/self/libco`) into static library `libco_runtime` **excluding** `co_hook_sys_call.cpp` (with a minimal `co::co_cleanup_sys_envs` stub in `src/server/libco_nohook_stub.cpp`). This avoids `libco`'s static `::fcntl()` interposition rejecting macOS `F_FULLFSYNC` calls issued by RocksDB (`EINVAL`), and keeps `libco`'s own tests out of `kvstore`'s `ctest` suite without modifying `libco`.
  - Apply strict compiler warnings (`-Wall -Wextra -Wpedantic -Wshadow -Werror`) exclusively to `kvstore` targets.
- **Rationale**: Guarantees exact RocksDB source version control without relying on system Homebrew packages, avoids duplicating or mutating `libco`, and isolates third-party compiler warnings from project lint/build gates.
- **Reversal Cost**: Low (build-system-only change in `CMakeLists.txt`).
- **Revisit Conditions**: If deploying in CI environments without local `/Users/ginobili/code/self/libco` (convert `libco` to a submodule or FetchContent dependency).

---

## D005: Asynchronous Master-Slave Replication via RocksDB Checkpoint Full Sync and WAL Logical-Op Incremental Sync

- **Date**: 2026-12-15
- **Status**: Accepted
- **Context / Boundary**: `src/storage/`, `src/replication/`, `src/command/`, and `src/server/` collaborate to provide asynchronous master-slave replication with full sync, WAL-based incremental sync, and eventual consistency across 1-to-N replicas without blocking `libco` client I/O threads or violating `ShardExecutor`'s single-owner-per-key invariant.
- **Choice**:
  - **4th Column Family (`replication`) & `atomic_flush = true`**: Add a `replication` CF inside the existing RocksDB instance (opened seamlessly via `create_missing_column_families = true`) to store `self_repl_id`, `min_version`, and durable `replica_state` (`master_repl_id`, `applied_master_seq`). Enable `db_opts.atomic_flush = true` and configurable archived WAL retention (`--wal-ttl-seconds`, default `3600`; `--wal-size-limit-mb`, default `512`).
  - **Full Sync via RocksDB `Checkpoint`**: Master creates a hard-linked `Checkpoint`, opens it momentarily with `DB::OpenForReadOnly` to read the exact recovered `exact_seq` (avoiding `CreateCheckpoint`'s pre-flush sequence skew under concurrent writes), streams SST/MANIFEST files with per-file CRC32 checksums, and Slave atomically swaps its RocksDB directory under `StorageEngine`'s `std::shared_mutex` unique lock before resuming incremental sync strictly at `exact_seq + 1`.
  - **Incremental Sync via Logical `WalOp` in `WriteBatch::PutLogData`**: Every `StorageEngine` write attaches a binary-safe versioned logical `WalOp` (`KVOP`) containing Master's `write_ts_ms` and absolute `expire_at_ms` via `WriteBatch::PutLogData`. Master tails WAL with `DB::GetUpdatesSince()` + `WriteBatch::Handler::LogData`, enforces strict sequence continuity (`batch.sequence == expected_next_seq`) to detect WAL eviction and fall back to full sync, and streams CRC32-checked frames.
  - **Exactly-Once Atomic Replay & Deterministic TTL**: Slave routes each received `WalOp` through `ShardExecutor` (using dedicated producer slot `io_threads`) to preserve single-owner-per-key ordering with concurrent client reads, evaluates passive TTL expiration against `op.write_ts_ms`, and commits both the data mutation and updated `replica_state` in one atomic `WriteBatch`.
  - **Control Plane & Socket Handoff**: Reuse the main RESP2 TCP port for `REPLICAOF`/`SLAVEOF`, `INFO replication`, `ROLE`, and internal `PSYNC`. Replicas enforce read-only mode (`-READONLY`) on client writes. Upon `PSYNC`, `IoWorker` detaches and hands off the client socket fd to a dedicated `ReplicationManager` `FeedSession` thread so bulk file transfer and WAL tailing never stall `libco` event loops. Cascading replication and automatic failover/sentinel remain explicitly out of scope.
- **Rationale**: Combines fast SST-level full seeding with clean logical-command WAL replay, eliminates duplicate execution of non-idempotent commands (`INCRBY`, `LPUSH`, `RPUSH`, `LPOP`) across Checkpoint boundaries and slave crashes, prevents TTL/clock-skew divergence, and keeps RocksDB and `libco` boundaries strictly decoupled.
- **Alternatives Considered**:
  - Physical CF-level `PutCF`/`DeleteCF` WAL replay: simpler TTL handling, but does not expose logical command ops from WAL as requested.
  - Snapshot iterator KV scanning for full sync: avoids DB directory swap, but incurs higher CPU/write amplification on large datasets and prolongs snapshot compaction pinning.
- **Reversal Cost**: Medium (confined to `src/replication/` and `src/storage/` replication hooks; existing 3-CF data layout from D001 is preserved).
- **Revisit Conditions**: If cascading replication (slave-of-slave), semi-synchronous `WAIT` durability, or Raft/Sentinel automatic failover is added in a future milestone.
