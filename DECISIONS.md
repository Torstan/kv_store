# Architectural Decisions

This file records significant architectural decisions and deliberate deferrals for `kvstore_server`.

> **Status Convention**: Decision status (`Accepted`, `Deferred`, `Partially Superseded`, `Superseded`) records architectural adoption and is separate from implementation completeness or verification status. Original rationales and heading anchors are preserved; later scope changes are recorded via dated revision notes and bidirectional links.

---

## D001: Kvrocks-Style Three-Column-Family RocksDB Layout and Versioned Metadata

- **Date**: 2026-12-14
- **Status**: Accepted (extended by [D005](#d005-asynchronous-master-slave-replication-via-rocksdb-checkpoint-full-sync-and-wal-logical-op-incremental-sync) and [D006](#d006-compact-set-wal-reference-post-flush-archived-wal-trimming-shared-block-cache-and-geometric-resp2-encoding))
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
- **Revisions**:
  - **2026-12-25**: Cross-referenced subsequent extensions — [D005](#d005-asynchronous-master-slave-replication-via-rocksdb-checkpoint-full-sync-and-wal-logical-op-incremental-sync) added a 4th `replication` CF and `atomic_flush = true` while preserving D001's three data CFs and binary encodings; [D006](#d006-compact-set-wal-reference-post-flush-archived-wal-trimming-shared-block-cache-and-geometric-resp2-encoding) added shared LRU block cache tuning, `iterate_upper_bound` prefix scans, and compact `KVOS` WAL markers.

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
- **Revisions**:
  - **2026-12-25**: Cross-referenced subsequent extensions — [D005](#d005-asynchronous-master-slave-replication-via-rocksdb-checkpoint-full-sync-and-wal-logical-op-incremental-sync) added a dedicated replica applier producer slot (`io_threads`) on `ShardExecutor`; [D007](#d007-striped-db-lock-waiter-counted-write-notification-pipeline-batch-scatter-gather-and-in-shard-batch-storage-apis) added connection pipeline batch scatter-gather (up to 256 commands, 8-byte SBO tasks) and `MpscBlockQueue` hot-path tuning; [D008](#d008-lean-implementation-independent-verification-targets-lean-4-genmc-libfuzzer-real-redis-differential) verified and hardened the `IoWorker` wakeup-pipe RC11 `seq_cst` Dekker fence.
  - **2026-12-31**: Cross-referenced [D010](#d010-raii-shardproducer-slot-ownership-unified-walopview-encoding-and-centralized-storage-write-commit-gateway) — replaced raw integer `ShardExecutor::Submit(producer_id, ...)` and `ReplicationConfig::replica_producer_id` with move-only RAII `ShardProducer` handles issued by `ShardExecutor::AcquireProducer` while preserving dense lock-free `MpscBlockQueue` slots and zero hot-path overhead.

---

## D003: Deferred Background Compaction GC and Scoped v1 Command Surface

- **Date**: 2026-12-14
- **Status**: Deferred (background CompactionFilter GC) / Partially Superseded (command surface expanded by [D005](#d005-asynchronous-master-slave-replication-via-rocksdb-checkpoint-full-sync-and-wal-logical-op-incremental-sync))
- **Context / Boundary**: Versioned metadata leaves orphaned subkeys in `default` and `zset_score` CFs after O(1) `DEL`, key overwrite, or passive TTL expiration until cleaned up during RocksDB compaction.
- **Choice**:
  - Implement 26 core Redis 6.0 commands in v1 (`PING`, `DEL`, `EXISTS`, `TYPE`, `EXPIRE`, `TTL`, plus 4 commands each for String, Hash, List, Set, ZSet).
  - Enforce passive expiration on read/write and version isolation immediately, while deferring RocksDB `CompactionFilter` background garbage collection of orphaned subkeys and expired keys to v2.
- **Rationale**: Keeps v1 focused on the core architecture, clean module boundaries, and full data-structure correctness without introducing RocksDB compaction-time metadata lookups and snapshot-safety hazards prematurely.
- **Temporary Approach**: Orphaned subkeys remain invisible to all commands (filtered by `version` prefix) and occupy disk space until a future compaction filter is enabled.
- **Revisit Conditions**: Before production deployment under high key-churn or heavy TTL workloads where space amplification from orphaned subkeys becomes material.
- **Revisions**:
  - **2026-12-25**: Clarified partial supersession — [D005](#d005-asynchronous-master-slave-replication-via-rocksdb-checkpoint-full-sync-and-wal-logical-op-incremental-sync) added 4 replication/control commands (`REPLICAOF`/`SLAVEOF`, `INFO`, `ROLE`, internal `PSYNC`). The 26 core data-command scope and the deferral of background `CompactionFilter` GC remain active.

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
- **Revisions**:
  - **2026-12-25**: Clarified repository tracking — `third_party/rocksdb` is committed directly as a vendored RocksDB v11.12 source tree (no `.gitmodules`); `LIBCO_DIR` remains an external local path.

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
- **Revisions**:
  - **2026-12-25**: Cross-referenced subsequent updates — [D006](#d006-compact-set-wal-reference-post-flush-archived-wal-trimming-shared-block-cache-and-geometric-resp2-encoding) added compact 13-byte `KVOS` WAL records for `SET` (retaining `KVOP` v1 compatibility) and post-flush `ArchivedWalTrimmer`; [D007](#d007-striped-db-lock-waiter-counted-write-notification-pipeline-batch-scatter-gather-and-in-shard-batch-storage-apis) replaced the single `db_mu` with 64-stripe `StripedSharedMutex` (all stripes acquired exclusively during `SwapFromCheckpoint`) and waiter-counted `NotifyWriteCommitted`; [D008](#d008-lean-implementation-independent-verification-targets-lean-4-genmc-libfuzzer-real-redis-differential) formalized D005's observable contract in `spec/lean/ReplSpec.lean` and hardened `+FULLRESYNC` / `WalOp` validation.
  - **2026-12-30**: Recorded known control-plane limitation (TODO) — `REPLICAOF`/`SLAVEOF` and `REPLICAOF NO ONE` currently execute synchronously on the connection's `IoWorker` thread (`ReplicaOf`/`PromoteToMaster` join active replication threads and call `ResetReplId`); offloading them onto a dedicated background control thread is deferred to keep the thread model minimal unless live topology switching under strict sibling-connection latency SLAs is required.
  - **2026-12-31**: Cross-referenced [D009](#d009-deepened-module-boundaries-raii-checkpointstaging-commandpipeline-decoupling-and-split-replication-wire-codecs) — Checkpoint/staging directory lifecycles moved exclusively into `StorageEngine` RAII handles (`CheckpointSnapshot`/`CheckpointStaging`, removing `ReplicationConfig::db_path`), `ROLE` RESP2 formatting moved to `src/command/` via `RoleInfo`, and `repl_protocol` split into pure `repl_codec` and socket `repl_transport` while preserving D005 wire and semantic compatibility.
  - **2026-12-31**: Cross-referenced [D010](#d010-raii-shardproducer-slot-ownership-unified-walopview-encoding-and-centralized-storage-write-commit-gateway) — removed `ReplicationConfig::replica_producer_id` in favor of `ReplicationManager::Start()` acquiring an exclusive `ShardProducer` handle from `ShardExecutor`.

---

## D006: Compact SET WAL Reference, Post-Flush Archived WAL Trimming, Shared Block Cache, and Geometric RESP2 Encoding

- **Date**: 2026-12-15
- **Status**: Accepted
- **Context / Boundary**: Dual-platform benchmarking exposed two severe storage/protocol regressions: (1) `HGETALL` on 10K-field hashes degraded to 10–30 QPS (97–206 ms/op) because `RespEncoder::AppendBulkString` called exact-size `std::string::reserve()` on every element ($O(N^2)$ `memcpy`), compound scans lacked `iterate_upper_bound` / pre-reservation, and RocksDB used its small default block cache; (2) sustained 4 KiB `SET` overwrites amplified disk usage to 8.0–8.9 GiB in 6 seconds because `SET` wrote the value twice into the WAL (`Put` + `PutLogData`), `db_opts.max_total_wal_size` defaulted to `0` (2 GiB across 4 CFs), and RocksDB's `PurgeObsoleteWALFiles()` throttled archived WAL enforcement to once every 600s under `WAL_ttl_seconds = 3600`.
- **Choice**:
  - **Geometric RESP2 Growth & Array Pre-Reserve**: Make `RespEncoder::AppendBulkString` grow geometrically (`max(needed, capacity * 2)`) with a single stack header format, and pre-reserve output buffers once in `CommandDispatcher` for `HGETALL`, `SMEMBERS`, `LRANGE`, `ZRANGE`, and `MGET`.
  - **Bounded Compound Scans & Shared Table/Cache Tuning**: Add `ComputePrefixUpperBound` and set `ReadOptions::iterate_upper_bound` across `HGetAll`, `SMembers`, `LRange`, and `ZRange`; skip empty-size scans, pre-reserve output vectors, and slice subkeys directly via `prefix.size()` after prefix validation. Configure a shared lazy `LRUCache` (`--block-cache-mb`, default `256` MiB), 16 KiB data blocks, 10-bit Bloom filter, and cached/pinned L0 index/filter blocks across all 4 CFs.
  - **Compact `SET` WAL Marker (`KVOS`)**: Master `SET` attaches a 13-byte `KVOS` (`magic + version + write_ts_ms`) `PutLogData` record instead of duplicating `key` and `value`; `WalOpExtractorHandler` reconstructs the standard `WalOp{kSet}` from the immediately preceding `metadata_cf` `PutCF` while retaining full backward compatibility with legacy `KVOP` v1 WAL records and unchanged `PSYNC` wire frames.
  - **Prompt Archived WAL Enforcement & Live WAL Cap**: Register an `EventListener` (`ArchivedWalTrimmer`) that trims `db_path/archive/*.log` against `wal_ttl_seconds` and `wal_size_limit_mb` immediately after every flush (and on `FlushAll()`), cap `max_total_wal_size` at `min(128 MiB, wal_size_limit_mb)` (or `128 MiB`), and raise `max_background_jobs` to `4`.
- **Rationale**: Eliminates $O(N^2)$ RESP2 encoding (118–201× speedup on 10K `HGETALL`), halves `SET` WAL write volume and double 4 KiB heap copies without changing the D001 on-disk data layout or D005 replication wire protocol, and enforces `--wal-size-limit-mb` in real time (-90–92% disk footprint on 4 KiB overwrite bursts).
- **Alternatives Considered**:
  - Modifying vendored RocksDB `wal_manager.cc`: breaks clean upstream submodule boundary; external `EventListener` keeps `third_party/rocksdb` untouched.
  - Adding LZ4/ZSTD compression dependencies: violates zero-external-library build contract (D004) and still would not bound uncompacted/archived WAL growth on incompressible payloads.
- **Reversal Cost**: Low (confined to `src/protocol/resp.cpp`, `src/command/dispatcher.cpp`, and `src/storage/`; `KVOP` v1 WAL decoding and D001/D005 wire/data contracts remain unchanged).
- **Revisit Conditions**: If compound write commands (`HSET`/`LPUSH`/`RPUSH`) also require WAL payload deduplication or if RocksDB upstream removes the 600s `WAL_size_limit_MB` purge throttle.
- **Revisions**:
  - **2026-12-31**: Cross-referenced [D009](#d009-deepened-module-boundaries-raii-checkpointstaging-commandpipeline-decoupling-and-split-replication-wire-codecs) — moved `KVOS` compact `SET` WAL LogData codecs from `rocksdb_store` into RocksDB-free `wal_op` alongside `KVOP` v1 with identical binary encoding.

---

## D007: Striped DB Lock, Waiter-Counted Write Notification, Pipeline Batch Scatter-Gather, and In-Shard Batch Storage APIs

- **Date**: 2026-12-15
- **Status**: Accepted
- **Context / Boundary**: Multi-thread benchmarks (`kv_2_4` / `kv_4_4` vs `kv_1_1`) and deep-pipeline (`d64`) workloads across `src/storage/`, `src/command/`, `src/server/`, and `src/runtime/` showed negative thread scaling (`kv_4_4 < kv_2_4 < kv_1_1` on `B4 SET d64`, `kv_4_4 < kv_2_4` on `B2 GET d64`) and heavy `d64` overhead on String/Hash/Set operations. Root causes were: (1) every storage op acquired a shared lock on a single global `std::shared_mutex db_mu` (cache-line bouncing across RocksDB worker cores); (2) every write called `NotifyWriteCommitted()`, which locked a global `write_mu` and invoked `write_cv.notify_all()` even with zero replicas attached; (3) `ConnectionCoroutine` dispatched every pipelined command individually across `MpscBlockQueue` + wakeup pipe + `CoCond` with `std::function` heap captures and `ToUpperAscii` string allocations; (4) `HSET` overwrite of existing fields unconditionally rewrote unchanged `metadata_cf`, and batched reads/writes performed per-command `Get`/`Write` calls instead of RocksDB `MultiGet` / merged `WriteBatch`.
- **Choice**:
  - **Cache-Line-Padded Striped Shared Lock (`StripedSharedMutex`)**: Replace the single `db_mu` in `StorageEngine::Impl` with 64 cache-line-aligned `std::shared_mutex` stripes indexed by a per-thread monotonic `thread_local` slot. Normal reads/writes acquire only their own stripe's shared lock (zero cross-core contention); rare `SwapFromCheckpoint` acquires all 64 stripes in ascending `0..63` order.
  - **Dekker Waiter-Counted Write Notification**: Guard `NotifyWriteCommitted()` with an atomic `write_waiters` counter (`seq_cst` fence + `acquire` load fast path returning immediately when `0`), paired with `write_waiters.fetch_add(1, seq_cst)` and a `LatestSequenceNumber()` re-check in `WaitForWriteAfter()` before blocking on `write_cv`.
  - **Connection Pipeline Batch Scatter-Gather & 8-Byte SBO Tasks**: In `ConnectionCoroutine`, drain up to `256` buffered RESP commands per read cycle, group contiguous `kSingleKey` / `kLocal` / `kError` windows by target shard (`0..M-1`), submit at most one task per touched shard using 8-byte stack-pointer captures (zero `std::function` heap allocations), suspend `reply_cond` once per window, and flush responses in strict arrival order.
  - **Zero-Alloc `CommandOp` Dispatch & In-Shard Batch Storage APIs**: Replace `ToUpperAscii` string allocations with `CommandOp` enum dispatch (`IdentifyCommandOp`). Add `GetBatch`, `SetBatch`, `HSetSingle`/`HSetBatch`, `HGetBatch`, `SAddSingle`/`SAddBatch`, and `SIsMemberBatch` on `StorageEngine` using RocksDB `MultiGet`, `PinnableSlice` probes, maximal distinct-key run splitting (preserving duplicate-key ordering within a shard), and merged `WriteBatch` commits (emitting one `PutLogData` record per logical command so D005 WAL replication semantics are bit-for-bit unchanged). Skip no-op `metadata_cf` writes in `HSET` when an existing hash has `added == 0` (no new fields and not recreated).
  - **`MpscBlockQueue` Hot-Path Tuning**: Relax consumer hot-path loads to `memory_order_acquire` with explicit `seq_cst` Dekker fences on sleep/wake transitions and CPU pause/yield hints during short spin.
- **Rationale**: Eliminates global lock/mutex bouncing across RocksDB worker threads, amortizes cross-thread queue hops, wakeup-pipe syscalls, coroutine suspensions, and RocksDB `WriteBatch`/WAL commits across pipelined commands (3–6.5× `d64` throughput gains and positive multi-thread scaling), while keeping D001 on-disk format, D002 non-blocking `libco` isolation, and D005 replication wire/WAL compatibility completely intact.
- **Alternatives Considered**:
  - Removing dual-pool separation to run RocksDB directly on `libco` I/O threads: would lower `d=1` latency/CPU, but violates D002 by stalling unrelated client coroutines during disk reads, WAL sync, or compaction.
  - Disabling WAL or `PutLogData` on standalone masters: would improve write throughput artificially, but breaks D001 persistence and D005 incremental replication guarantees.
- **Reversal Cost**: Low to Medium (confined to internal implementation of `src/storage/`, `src/command/`, `src/server/`, and `src/runtime/`; external protocols, CLI flags, and on-disk formats are unchanged).
- **Revisit Conditions**: If single-connection `d=1` non-pipelined throughput becomes the primary bottleneck (would require revisiting D002's dual-pool boundary) or if `ZSET`/`LIST` deep-pipeline write workloads also warrant dedicated in-shard batch APIs.
- **Revisions**:
  - **2026-12-30**: Noted post-D007 API consolidation — `HSetSingle`/`SAddSingle` were merged into `(const T*, size_t)` view overloads on `StorageEngine::HSet` / `StorageEngine::SAdd` (and the redundant `MultiKeyOp` enum was removed in favor of `CommandOp`) without altering D007's batch execution strategy.
  - **2026-12-31**: Cross-referenced [D009](#d009-deepened-module-boundaries-raii-checkpointstaging-commandpipeline-decoupling-and-split-replication-wire-codecs) — encapsulated `CommandOp`, pipeline windowing, single/multi-key shard bucketing, and admin/read-only enforcement inside per-connection `CommandPipeline` while preserving D007's reusable buffers, 8-byte SBO shard tasks, and in-shard batch storage APIs.
  - **2026-12-31**: Cross-referenced [D010](#d010-raii-shardproducer-slot-ownership-unified-walopview-encoding-and-centralized-storage-write-commit-gateway) — unified batch-write commits under `WriteAndNotifyUnlocked` with consistent null-slice and closed-DB guards (`HSetBatch`/`SAddBatch`) and deduplicated `Set`/`SetBatch` TTL validation.

---

## D008: Lean Implementation-Independent Verification Targets (Lean 4, GenMC, libFuzzer, Real-Redis Differential)

- **Date**: 2026-12-15
- **Status**: Accepted
- **Context / Boundary**: `spec/lean/`, `tests/formal/`, and `Makefile` (zero `CMakeLists.txt` or `src/` intrusion). After initially evaluating a broader 3.8k-line suite, pruned all zero-finding extra harnesses (duplicate GenMC models, RocksDB reference-model fuzzer, extra chaos scripts) to retain only the single-file Lean 4 replication protocol proof plus the three minimal black-box targets that actually exposed real production defects, while keeping default `make test` fast and dependency-free.
- **Choice**:
  - **Single-File Lean 4 Replication Protocol Proof (`make spec-proof`, [spec/lean/ReplSpec.lean](spec/lean/ReplSpec.lean))**: Formalizes D005's external observable contract (Checkpoint full sync, contiguous WAL streaming, `ArchivedWalTrimmer` WAL eviction, crash-restart idempotence, `-READONLY` write gating, and `REPLICAOF NO ONE` promotion + version-floor collision freedom) with zero `sorry` and standard core axioms only; no Lake project.
  - **Weak-Memory Model Checking (`make spec-genmc`, [tests/formal/genmc_ioworker_wakeup_test.c](tests/formal/genmc_ioworker_wakeup_test.c))**: Exhaustively verifies `IoWorker::DispatcherCoroutine`'s coalesced wakeup-pipe + `MpscBlockQueue` handshake under RC11 and ARMv8 via Docker `genmc/genmc` (with `-DMUTATE_MISSING_FENCE` negative check confirming lost wakeups are caught when the `seq_cst` fence is removed).
  - **Zero-RocksDB Parser Fuzzer (`make spec-fuzz`, [tests/formal/fuzz_protocol_parsers.cpp](tests/formal/fuzz_protocol_parsers.cpp))**: Compiles directly with LLVM `libFuzzer + ASan + UBSan` across `RespParser` chunk-size invariance & round-trip and magic-guided `DecodeWalOp` across all 14 `WalOpType`s (>1M runs in ~20s, zero RocksDB build required).
  - **Real-Redis Black-Box Differential Testing (`make spec-diff-redis`, [tests/formal/diff_redis.py](tests/formal/diff_redis.py))**: Compares `kvstore_server` against official Docker Redis (`redis:7.0-alpine`) purely over RESP2 TCP across all 26 documented Redis 6.0 commands, parser edge probes, 200-entry collections, deep TCP pipelines, and 3,000+ stateful randomized commands.
- **Observed Defect Discovery (7 Production Bugs Found & Fixed)**:
  1. `spec-diff-redis`: non-canonical integers (`"-0"`, `"00"`, `"007"`) accepted across `INCRBY`/`SET EX`/`EXPIRE`/`LRANGE`/`ZRANGE` -> consolidated into `ParseCanonicalInt64`.
  2. `spec-diff-redis`: `ZADD` accepted `1e-400` zero-underflow (`errno == ERANGE && val == 0.0`) -> rejected in `ParseScore`.
  3. `spec-fuzz`: `RespParser` off-by-one `max_inline_bytes` rejection when `\r\n` splits across TCP chunks, plus missing `max_inline_bytes` enforcement on unfragmented `*`/`$` header lines -> fixed with `ExceedsPendingLineLimit` and consistent checks.
  4. `spec-genmc` (RC11): `IoWorker::DispatcherCoroutine()` lacked `std::atomic_thread_fence(std::memory_order_seq_cst)` between `wakeup_pending_.store(false, seq_cst)` and `completions_.TryDequeue()` (`acquire`), allowing RC11 StoreLoad lost wakeups (50ms stall) -> added explicit `seq_cst` fence in `src/server/server.cpp`.
  5. `spec-fuzz`: `DecodeWalOp` accepted `NaN` double scores inside `WalOpType::kZAdd` -> rejected in `src/storage/wal_op.cpp`.
  6. `spec-diff-redis` / TTL oracle: `EXPIRE` and `SET PX` silently saturated `int64_t` millisecond overflow (`INT64_MAX`) to `UINT64_MAX` instead of rejecting with `ERR invalid expire time` -> fixed in `type_generic.cpp` and `type_string.cpp`.
  7. Adversarial replication protocol audit: `+FULLRESYNC` parsed via `std::stoull` silently accepted negative (`"-1"`) and trailing-junk (`"10abc"`) numbers, and `RecvWalOpFrameBody` accepted inverted `seq_end < seq_start` -> fixed with strict unsigned `ParseStrictU64` (`std::from_chars`) and `seq_end < seq_start` guard.
- **Rationale**: Maximizes bug-finding yield per line of verification code by combining formal protocol invariant proofs (Lean 4), exhaustive weak-memory exploration (GenMC), coverage-guided parser fuzzing (libFuzzer), and a real external oracle (Docker Redis), while avoiding heavy build/runtime coupling in default `make test`.
- **Alternatives Considered**:
  - Keeping the full initial 3.8k-line formal/fuzz suite (duplicate GenMC models, RocksDB reference-model fuzzer, extra chaos scripts): added maintenance overhead and build latency without finding additional defects beyond the retained four targets.
  - Relying solely on in-repo C++ unit/E2E tests: shares implementation assumptions and misses weak-memory interleavings, parser fuzzing edge cases, and subtle Redis 6.0 semantic discrepancies.
- **Reversal Cost**: Low (`spec/lean/`, `tests/formal/`, and the 4 optional `Makefile` targets are completely decoupled from `src/` and `CMakeLists.txt`).
- **Revisit Conditions**: Whenever new lock-free handshakes, wire parsers, or Redis command families are added.
- **Revisions**:
  - **2026-12-31**: Cross-referenced [D009](#d009-deepened-module-boundaries-raii-checkpointstaging-commandpipeline-decoupling-and-split-replication-wire-codecs) — expanded zero-RocksDB `make spec-fuzz` to cover `KVOS` compact-SET reconstruction (`wal_op.cpp`) and replication handshake/binary-frame parsers (`repl_codec.cpp`).
  - **2026-12-31**: Cross-referenced [D010](#d010-raii-shardproducer-slot-ownership-unified-walopview-encoding-and-centralized-storage-write-commit-gateway) — expanded `make spec-fuzz` to check `EncodeWalOp(WalOpView)` vs `EncodeWalOp(WalOp)` equivalence across all 14 `WalOpType`s.

---

## D009: Deepened Module Boundaries (RAII Checkpoint/Staging, `CommandPipeline` Decoupling, and Split Replication Wire Codecs)

- **Date**: 2026-12-31
- **Status**: Accepted
- **Context / Boundary**: Architecture health review at `ad59d4f` identified three cross-module boundary leaks across the highest-churn co-change clusters (`src/storage/`, `src/command/`, `src/server/`, `src/replication/`): (1) transient checkpoint/staging directory naming was split between `StorageEngine` (normalization and startup cleanup) and `ReplicationManager` (manual `config.db_path + ".staging_*"` construction), causing full sync to fail with `ENOENT` when `--db-path` carried a trailing slash; (2) `CommandDispatcher` exposed 17 internal DTOs/static methods, forcing `server.cpp`'s `IoWorker` to own admin execution (`INFO`/`ROLE`/`REPLICAOF`), duplicated `-READONLY` checks, key-index assumptions, and a per-command `std::map` for multi-key commands; (3) replication handshake formatting/parsing (`+FULLRESYNC`/`+CONTINUE`) lived inline inside `ReplicationManager`, binary frame decoding was coupled to POSIX sockets (`repl_protocol`), and `KVOS` compact-SET WAL codecs lived behind `<rocksdb/db.h>` in `rocksdb_store`, preventing direct in-memory unit testing and zero-RocksDB `make spec-fuzz` coverage.
- **Choice**:
  - **C1 — Exclusive `StorageEngine` Transient Directory RAII**: Replace `CreateCheckpoint(dir, out)` / `SwapFromCheckpoint(dir, ...)` with move-only RAII handles `CheckpointSnapshot` (`Dir()`, `Info()`, `Reset()`) and `CheckpointStaging` (`Dir()`, `CommitSwap(...)`) rooted strictly under `StorageEngine`'s normalized `db_path`, and remove `ReplicationConfig::db_path` and `ScopedDirCleanup` from `src/replication/`.
  - **C2 — Deep Per-Connection `CommandPipeline` with Narrow Inversion-of-Control Interfaces**: Encapsulate command classification, `CommandOp`, single/multi-key reusable shard buckets (eliminating per-`MGET`/`DEL`/`EXISTS` `std::map`), single-point `-READONLY` gating, and all 30-command RESP2 formatting (including `ROLE` via structured `RoleInfo`/`RoleSnapshot`) inside `CommandPipeline`. Keep `kvstore_command` decoupled from both `libco` and `kvstore_replication` by introducing narrow `ShardRunner` (preserving D007's 8-byte SBO stack-pointer tasks and single `CoCond` wait) and `ReplicationControl` interfaces bridged by thin adapters in `src/server/server.cpp`.
  - **C3 — Pure `repl_codec` / `repl_transport` Split and `KVOS` Consolidation in `wal_op`**: Split `repl_protocol` into RocksDB/socket-free `src/replication/repl_codec.{h,cpp}` (owning `PSYNC`/`+FULLRESYNC`/`+CONTINUE` handshake codecs and all binary frame codecs/validators) and `src/replication/repl_transport.{h,cpp}` (owning POSIX socket utilities, unified `RecvReplFrame`, and 64 KiB CRC32 checkpoint file streaming). Move `KVOS` compact-SET WAL LogData codecs from `rocksdb_store` into `src/storage/wal_op.{h,cpp}` alongside `KVOP` v1, and wire both `KVOS` and `repl_codec.cpp` into zero-RocksDB `make spec-fuzz`.
- **Rationale**: Fixes the trailing-slash full-sync bug structurally by giving transient disk layout a single owner, shrinks `src/command/dispatcher.h`'s public surface by ~80% while removing Redis command semantics from `src/server/server.cpp`, and makes every untrusted replication/WAL parser directly unit-testable and fuzzable without altering any D001/D005/D006 on-disk or wire formats.
- **Alternatives Considered**:
  - Retaining legacy `CreateCheckpoint(dir)` / `SwapFromCheckpoint(dir)` overloads alongside RAII handles: adds duplicate API surface for an internal server codebase with only 2 test callers.
  - Linking `kvstore_command` directly to `kvstore_replication`: removes the 25-line adapter in `server.cpp`, but pulls replication threads/runtime into command unit tests.
  - Keeping `repl_protocol` as a single file: avoids splitting files, but leaves POSIX socket helpers linked into pure parser fuzz targets.
- **Reversal Cost**: Low to Medium (confined strictly to internal C++ module boundaries across `src/storage/`, `src/command/`, `src/server/`, and `src/replication/`; external RESP2, CLI, RocksDB, and replication wire contracts are completely unchanged).
- **Revisit Conditions**: If a future public C++ embedding SDK requires caller-supplied checkpoint directories, or if control-plane `REPLICAOF` offloading (D005 TODO) introduces an asynchronous admin runner between `CommandPipeline` and `ReplicationControl`.

---

## D010: RAII `ShardProducer` Slot Ownership, Unified `WalOpView` Encoding, and Centralized Storage Write-Commit Gateway

- **Date**: 2026-12-31
- **Status**: Accepted
- **Context / Boundary**: Post-D009 architecture audit at `a037507` identified two remaining high-leverage structural fractures across the highest-churn modules (`src/runtime/`, `src/server/`, `src/replication/`, `src/storage/`): (1) `MpscBlockQueue::Enqueue(producer_id, ...)` relies on a strict non-atomic single-producer-per-slot invariant, yet `ShardExecutor` exposed raw `size_t producer_id`, `KvStoreServer` implicitly claimed `[0, io_threads - 1]`, and `ReplicationConfig::replica_producer_id` defaulted to `0` without bounds or collision validation — risking silent UB if callers miscalculated `io_threads + 1`; (2) `src/storage/` accumulated three divergent write-commit paths (single writes deep-copying owning `WalOp` vectors even on replica apply where `WriteBatchWithOp` discards them; `HSet`/`SAdd` hand-rolling `is_replica_apply` branches and maintaining duplicate `EncodeHSetWalOp`/`EncodeSAddWalOp` wire encoders; and `SetBatch`/`HSetBatch`/`SAddBatch` bypassing `CommitWriteBatch` to invoke raw `db->Write` + `NotifyWriteCommitted()`, with `HSetBatch`/`SAddBatch` missing closed-DB and null-slice guards).
- **Choice**:
  - **C1 — Exclusive Move-Only RAII `ShardProducer` Ownership**: Add `ShardProducer` (`Valid()`, `Id()`, `Submit(shard_id, task)`, `Reset()`, RAII slot release on destruction) issued exclusively via `ShardExecutor::AcquireProducer(ShardProducer* out)`, make raw integer `SubmitFromProducer` private to `ShardExecutor`, and delete `ReplicationConfig::replica_producer_id`. `KvStoreServer::Start()` and `ReplicationManager::Start()` each acquire their own producer handles and fail closed cleanly if slots are exhausted (returning any partially acquired slots on error and releasing handles after thread joins in `Stop()`).
  - **C2 — Unified Zero-Alloc `WalOpView` Encoder and Centralized `WriteAndNotifyUnlocked` Gateway**: Introduce non-owning `WalOpView` in `src/storage/wal_op.{h,cpp}` backed by a single private template core (`EncodeWalOpCore`) shared by `EncodeWalOp(const WalOpView&)` and `EncodeWalOp(const WalOp&)` with zero temporary heap allocations, deleting duplicate `EncodeHSetWalOp` and `EncodeSAddWalOp`. Route all non-`SET` single-op writes through `WriteBatchWithOp(batch, WalOpView, ctx)` (`SET` retains `WriteBatchWithCompactSet` for compact 13B `KVOS` records; zero `WalOp` heap copies on both master writes and replica apply), route all normal/batch/maintenance writes through `StorageEngine::Impl::WriteAndNotifyUnlocked(batch)` (centralizing `!db` guard, `db->Write`, and `NotifyWriteCommitted()`; DB bootstrap in `OpenDbUnlocked` and post-reopen metadata commit in `SwapFromStaging` remain direct `db->Write` calls), deduplicate `Set`/`SetBatch` TTL validation (`ResolveSetExpireAtMs`), and add closed-DB and null-slice guards to `HSetBatch`/`SAddBatch` without changing `StorageEngine`'s public API surface.
- **Rationale**: Turns silent producer-slot data races into compile-time/fail-fast ownership with zero hot-path overhead (preserving `MpscBlockQueue`'s dense slot layout and RC11/Dekker memory ordering), collapses three conflicting storage write-commit patterns and duplicate `KVOP` encoders into one zero-allocation source of truth, and closes batch null-pointer crashes without adding raw-pointer surface to non-hot-path APIs or altering D001/D005/D006 on-disk or wire formats.
- **Alternatives Considered**:
  - Keeping raw `ShardExecutor::Submit(size_t producer_id, ...)` with runtime integer reservation: leaves forged/unreleased IDs representable and retains `ReplicationConfig::replica_producer_id`.
  - Migrating the 6 non-hot-path write APIs (`HDel`/`LPush`/`RPush`/`SRem`/`ZRem`/`ZAdd`) from `const std::vector<...>&` to C++17 raw `(const View*, size_t)` slices: rejected after complexity review because it traded type safety (non-nullability) and added ~180–220 lines of `dispatcher.cpp`/`ApplyReplicatedOp`/test adapters plus extra replica-apply view-vector allocations for unmeasured non-hot-path copy savings.
  - Merging `HSetBatch` and `SAddBatch` into one generic template: rejected because hash field overwrites and set existing-member skips have distinct mutation semantics; unifying only their write-commit gateway and input guards preserves readability.
- **Reversal Cost**: Low to Medium (confined to internal C++ boundaries across `src/runtime/`, `src/storage/`, `src/replication/`, and `src/server/`; `StorageEngine` public write signatures, `dispatcher.cpp`, and external RESP2, CLI, RocksDB, and replication wire contracts are unchanged).
- **Revisit Conditions**: If a dynamic producer pool (growing beyond fixed `max_producers` at runtime) is needed, or if profiling proves `HDel`/`LPush`/`RPush`/`SRem`/`ZAdd`/`ZRem` argument copying is a real bottleneck (or C++20 `std::span` becomes available).
