# Repository Architecture Overview

`kvstore_server` is a C++17 Redis-compatible (RESP2, Redis 6.0 semantics) persistent KV server backed by **RocksDB** (vendored v11.12 source tree at `third_party/rocksdb`) and **libco** (external local source at `LIBCO_DIR`, default `/Users/ginobili/code/self/libco`), with asynchronous master-slave replication (full Checkpoint sync + WAL logical-op incremental sync).

- Interactive layered architecture diagram: [architecture.html](architecture.html)
- Architectural decisions and deferred work: [DECISIONS.md](DECISIONS.md)
- Build, CLI, and verification usage (public): [README.md](README.md)
- Historical v1 implementation baseline: [docs/v1-implementation-plan.md](docs/v1-implementation-plan.md)
- Dual-platform benchmark report (D007 snapshot): [docs/benchmark-report.md](docs/benchmark-report.md)
- Replication protocol formal proof (Lean 4): [spec/lean/ReplSpec.lean](spec/lean/ReplSpec.lean)

## Repository Map

| Path | Role | Audience / Ownership |
| --- | --- | --- |
| `src/` | Production C++17 server (`protocol`, `storage`, `runtime`, `command`, `replication`, `server`, `main.cpp`) | Core implementation |
| `tests/` | Unit/E2E CTest suites (`test_*.cpp`), black-box replication chaos verifier (`verify_replication_consistency.py`), Redis 6.0 Tcl suite (`tests/redis/`), and D008 formal/fuzz/diff suites (`tests/formal/`) | Automated verification |
| `spec/lean/` | Single-file Lean 4 replication protocol proof (`ReplSpec.lean`, `lean-toolchain`) | Formal contract verification (not a task/issue store) |
| `docs/` | Historical v1 baseline (`v1-implementation-plan.md`) and empirical benchmark records (`benchmark-report.md`) | Internal engineering records |
| `third_party/rocksdb/` | Vendored RocksDB v11.12 source tree (built statically with C++20 scoped to RocksDB) | Third-party read-only dependency (do not edit) |
| `LIBCO_DIR` (external) | Local `libco` coroutine/kqueue/epoll runtime (compiled without `co_hook_sys_call.cpp`) | External read-only dependency (do not edit) |
| `README.md` | Build, CLI configuration, supported commands, and verification commands | Public / user-facing doc |
| `AGENTS.md`, `architecture.html`, `DECISIONS.md` | Current architecture overview, layered diagram, and architectural decision / deferral ledger | Internal engineering context |

## Goals and Explicit Non-Goals

- **Goals**:
  - Persistent Redis 6.0-compatible (RESP2) storage for `String`, `Hash`, `List`, `Set`, and `ZSet` with O(1) versioned `DEL`/overwrite and passive TTL expiration ([D001](DECISIONS.md#d001-kvrocks-style-three-column-family-rocksdb-layout-and-versioned-metadata)).
  - Non-blocking `libco` I/O isolated from RocksDB disk/compaction latency via deterministic key-sharded MPSC queues ([D002](DECISIONS.md#d002-dual-thread-pool-execution-with-per-key-moodycamel-style-mpsc-queues-and-libco-wakeup-pipes), [D007](DECISIONS.md#d007-striped-db-lock-waiter-counted-write-notification-pipeline-batch-scatter-gather-and-in-shard-batch-storage-apis)).
  - 1-to-N asynchronous master-slave replication with exact Checkpoint full sync, WAL logical-op incremental sync, and eventual consistency across disconnects and replica crashes ([D005](DECISIONS.md#d005-asynchronous-master-slave-replication-via-rocksdb-checkpoint-full-sync-and-wal-logical-op-incremental-sync)).
- **Explicit Non-Goals**:
  - Commands or options outside the 26 core data commands + 4 replication/control commands (`REPLICAOF`/`SLAVEOF`, `INFO`, `ROLE`, internal `PSYNC`) — e.g. `MULTI`/`EXEC`, Lua, Pub/Sub, `SELECT`, `SCAN`, `RENAME`, atomic `MSET`, and extended `SET` flags (`NX`/`XX`/`KEEPTTL`/`EXAT`/`PXAT`) (see [D003](DECISIONS.md#d003-deferred-background-compaction-gc-and-scoped-v1-command-surface) and [tests/redis/unit/manifest.json](tests/redis/unit/manifest.json)).
  - Background `CompactionFilter` GC of orphaned old-version subkeys and expired keys (deferred in [D003](DECISIONS.md#d003-deferred-background-compaction-gc-and-scoped-v1-command-surface)).
  - Cascading replication (slave-of-slave), semi-synchronous `WAIT`, and automatic failover / Sentinel / Raft (out of scope in [D005](DECISIONS.md#d005-asynchronous-master-slave-replication-via-rocksdb-checkpoint-full-sync-and-wal-logical-op-incremental-sync)).
  - Modifying `third_party/rocksdb` or external `libco` sources, or adding external runtime/compression libraries ([D004](DECISIONS.md#d004-rocksdb-as-git-submodule-and-external-local-libco-linkage), [D006](DECISIONS.md#d006-compact-set-wal-reference-post-flush-archived-wal-trimming-shared-block-cache-and-geometric-resp2-encoding)).

## Red Lines

These project-specific outcomes are unacceptable. They may raise verification requirements for affected changes; they never lower global verification gates.

1. **Data Loss, Corruption, or Replication Divergence**: Never break single-`WriteBatch` atomicity (`metadata` + subkeys, or replica mutation + `replica_state` + `min_version`), omit `PutLogData` (`KVOS`/`KVOP`) on master writes, accept bad CRC32 or path-traversal replication frames, or continue incremental sync across a `WalStream` sequence gap instead of falling back to full sync.
2. **Module & Runtime Boundary Leaks**: Never include `<rocksdb/...>` in public headers or outside `src/storage/`; never include `libco` headers in `src/server/server.h` or outside `src/server/`; never link `libco`'s `co_hook_sys_call.cpp` (its `::fcntl()` hook breaks RocksDB `F_FULLFSYNC` on macOS); never call `co::CoCond`, `co::FdWatcher`, or `co::ThreadEnv` off their owning `IoWorker` thread.
3. **Key-Ownership & Memory-Ordering Regressions**: Never execute key reads/writes or replicated `WalOp` replays outside `ShardExecutor`'s owning shard (`Fnv1a64(key) % M`); never weaken `seq_cst` Dekker fences in `MpscBlockQueue`, `IoWorker` wakeup pipe, or `NotifyWriteCommitted` without re-verifying under `make test-tsan` (and `make spec-genmc` for the `IoWorker` wakeup-pipe handshake).
4. **Untrusted-Input Crashes or Unbounded Allocation**: Wire parsers (`RespParser`, `WalOp`, replication frames) must enforce size and format bounds (`max_inline_bytes`, canonical int64 / strict unsigned parsing, `NaN` score rejection, `seq_end >= seq_start`) without crashing or unbounded allocation.

## Document Write Zones and Spec Store

- **Routine Updates (keep in sync with relevant code changes)**:
  - `AGENTS.md`: update when architecture facts, module boundaries, red lines, or verification entrypoints change.
  - `architecture.html`: update alongside `AGENTS.md` whenever architecture facts change.
  - `DECISIONS.md`: record significant architectural decisions and deferrals before implementation; update replacement status (`Partially Superseded` / `Superseded`) when superseded; preserve history and stable heading anchors.
  - `README.md`: update when build prerequisites, CLI options, supported commands, or verification commands change.
- **Milestone / Explicit-Request Only (do not silently rewrite)**:
  - `docs/v1-implementation-plan.md`: frozen historical v1 baseline (only annotate drift pointers; do not rewrite historical scope).
  - `docs/benchmark-report.md`: empirical benchmark record tied to a specific milestone run (currently D007); update only after executing new verified benchmarks.
  - `spec/lean/ReplSpec.lean`: update only when D005 replication protocol contracts change; must remain 0 `sorry` and pass `make spec-proof`.
- **Spec / Issue Store**: None declared in this repository. Do not create a spec store or handover file without user approval; place cross-session handover notes in the final reply.

## Component Responsibilities and Boundaries

| Module | Directory / Entry Points | Owns | Must NOT Depend On / Leak |
| --- | --- | --- | --- |
| **Protocol** | `src/protocol/resp.h`, `src/protocol/resp.cpp` | Incremental RESP2 parsing (multibulk, inline, pipelining, binary-safe limits) and geometrically-buffered RESP2 wire encoding | Sockets, `libco`, RocksDB, command semantics |
| **Storage** | `src/storage/storage_engine.*`, `encoding.*`, `status.h`, `wal_op.*`, `rocksdb_store.*`, `replication_storage.cpp`, `type_*.cpp` | RocksDB 4-CF lifecycle (`default`, `metadata`, `zset_score`, `replication`), `atomic_flush = true`, shared LRU block cache (`--block-cache-mb`), 16 KiB blocks + Bloom filters, `iterate_upper_bound` prefix scans, `max_total_wal_size` cap + post-flush `ArchivedWalTrimmer`, Kvrocks binary codecs, order-preserving IEEE-754 double encoding, IEEE CRC32, monotonic `version` generator, passive TTL expiration, 64-stripe `StripedSharedMutex` + Dekker waiter-counted `NotifyWriteCommitted`, `PinnableSlice` probes, in-shard batch APIs (`GetBatch`/`SetBatch`/`HGetBatch`/`HSetBatch`/`SIsMemberBatch`/`SAddBatch` via `MultiGet` + merged `WriteBatch`), centralized `WriteAndNotifyUnlocked` / `WriteBatchWithOp` commit gateway + single-source `WalOpView` (`KVOP` v1) and compact `KVOS` codecs owned by `wal_op.*`, `WalStream` group-commit extraction & continuity check, move-only RAII `CheckpointSnapshot` (`OpenForReadOnly` exact seq) & `CheckpointStaging::CommitSwap` under normalized `db_path` and striped unique lock ([D009](DECISIONS.md#d009-deepened-module-boundaries-raii-checkpointstaging-commandpipeline-decoupling-and-split-replication-wire-codecs), [D010](DECISIONS.md#d010-raii-shardproducer-slot-ownership-unified-walopview-encoding-and-centralized-storage-write-commit-gateway)) | `libco`, networking, thread pools; public headers must never include `<rocksdb/...>` |
| **Runtime** | `src/runtime/mpsc_block_queue.h`, `src/runtime/shard_executor.h/.cpp` | Lock-free Moodycamel-style per-producer block MPSC queues (`acquire` consumer fast path + `seq_cst` sleep/wake Dekker fence + runtime block reclamation), FNV-1a 64-bit key sharding, 1:1 RocksDB worker thread pool with exclusive move-only RAII `ShardProducer` slot ownership (`AcquireProducer`, replacing raw integer producer IDs; [D010](DECISIONS.md#d010-raii-shardproducer-slot-ownership-unified-walopview-encoding-and-centralized-storage-write-commit-gateway)) | `libco`, RESP2, RocksDB |
| **Command** | `src/command/dispatcher.h`, `src/command/dispatcher.cpp` | Deep per-connection `CommandPipeline` owning Redis 6.0 command table (26 core data commands + `REPLICAOF`/`SLAVEOF`, `INFO`, `ROLE`, `PSYNC`), arity/type/option validation, replica `-READONLY` gating, admin execution & all 30-command RESP2 reply formatting (including `ROLE` via `RoleSnapshot`), reusable single/multi-key shard bucketing, and in-shard batch execution over narrow `ShardRunner` + `ReplicationControl` seams ([D009](DECISIONS.md#d009-deepened-module-boundaries-raii-checkpointstaging-commandpipeline-decoupling-and-split-replication-wire-codecs)) | Sockets, `libco`, `kvstore_replication`, RocksDB internals |
| **Replication** | `src/replication/replication_manager.h/.cpp`, `repl_codec.h/.cpp`, `repl_transport.h/.cpp` | Async master-slave state machine (1-to-N `FeedSession` sender threads, single `ReplicaClient` sync/reconnect thread), pure zero-socket/zero-RocksDB wire codecs (`repl_codec` for PSYNC handshake & binary frames with CRC32 & path-traversal validation), POSIX framing & 64 KiB CRC32 checkpoint file streaming (`repl_transport`), WAL-gap auto-fallback to full sync, structured `RoleInfo` (`GetRoleInfo()`) & `INFO replication` formatting ([D009](DECISIONS.md#d009-deepened-module-boundaries-raii-checkpointstaging-commandpipeline-decoupling-and-split-replication-wire-codecs)) | `libco`, RocksDB internals, checkpoint/staging directory lifecycle |
| **Server** | `src/server/server.h`, `src/server/server.cpp`, `src/server/libco_nohook_stub.cpp` | TCP listener, `Accept` loop, `libco` `IoWorker` thread pool (`co::FdWatcher` without global syscall hooks), wakeup pipes + completion `MpscBlockQueue`, per-connection coroutines with reusable `co::CoCond` + `CommandPipeline`, thin `IoWorkerShardRunner` (8-byte SBO stack-pointer tasks) & `ReplicationControlAdapter`, `PSYNC` socket `detach` handoff to `ReplicationManager`, nested graceful shutdown | RocksDB internals, binary encoding; `server.h` must never include `libco` headers |
| **Entrypoint** | `src/main.cpp` | CLI option parsing (including `--replicaof`/`--slaveof`, `--wal-ttl-seconds`, `--wal-size-limit-mb`, `--block-cache-mb`), `SIGPIPE`/`SIGINT`/`SIGTERM` handling, startup & teardown ordering | Internal module details |

## Main Request and Replication Flow

```text
Client Request Path:
  TCP Client
    -> Accept thread (POSIX poll on listen_fd + wakeup pipe, round-robin fd dispatch)
    -> IoWorker i (libco ThreadEnv, per-connection coroutine + RespParser + CommandPipeline)
    -> CommandPipeline::Process(parser, IoWorkerShardRunner, &out_buf)
         - PING / REPLICAOF / SLAVEOF / INFO / ROLE: handled inside CommandPipeline (via ReplicationControlAdapter)
         - PSYNC: stop before binary stream, flush prior replies, detach fd -> ReplicationManager::FeedSession
         - write while ReplicationControl::IsReplica(): reject immediately (-READONLY)
         - single-key pipeline window (up to 256 cmds) & multi-key commands (MGET uses GetBatch):
           grouped into reusable per-shard buckets -> IoWorkerShardRunner::RunShards (<= M 8B SBO tasks, 1 CoCond wait)
    -> Shard s MpscBlockQueue -> RocksDB Worker s -> CommandPipeline shard batch callback / StorageEngine
       (StripedSharedMutex + MultiGet / merged WriteBatch + PutLogData(WalOp) + waiter-counted Notify)
    -> IoWorker i completion MpscBlockQueue(producer=s) + coalesced wakeup pipe -> CoCond::Signal()
    -> Connection coroutine flushes ordered pipeline RESP2 replies via non-blocking write + FdWatcher

Async Master-Slave Replication Path (D005 / D009):
  ReplicaClient -> TCP connect to Master RESP port -> PSYNC <repl_id> <next_seq> <port>
    -> Master FeedSession (dedicated thread, 1 per replica):
         - Full Sync (+FULLRESYNC): CreateCheckpoint(&CheckpointSnapshot) -> OpenForReadOnly(exact_seq)
           -> SendCheckpointFile / RecvCheckpointFile (64 KiB streaming CRC32) into BeginCheckpointStaging(&CheckpointStaging)
           -> CheckpointStaging::CommitSwap (StripedSharedMutex::LockUnique)
           -> ACK(exact_seq) -> resume WAL at exact_seq + 1
         - Incremental Sync (+CONTINUE / post-fullsync): WalStream (GetUpdatesSince + group-commit
           PutLogData extraction via wal_op + unconditional seq continuity check)
           -> stream WalOp frames (repl_codec / repl_transport, CRC32) -> Replica ShardProducer::Submit(ShardForKey(key))
           -> ApplyReplicatedOp (deterministic write_ts_ms TTL + atomic WriteBatch with
              replica_state & min_version) -> ACK(seq_end)
         - WAL gap / repl_id mismatch -> automatic fallback to Full Sync
```

## Key Invariants, Ownership, and Known Gaps

1. **Single-Owner Per Key**: Every key deterministically maps to one shard (`Fnv1a64(key) % M`). All client reads/writes and replicated `WalOp` replays for a given key execute sequentially on that shard's dedicated worker thread, requiring no key-level mutexes.
2. **O(1) Deletion & Passive Expiry Isolation**: Every compound key carries a strictly monotonic 64-bit `version` embedded in all subkey and `zset_score` prefixes (`[key_len:4B][key][version:8B]`). `DEL` or overwrite deletes/replaces only the `metadata` CF entry; expired keys are treated as absent on read and receive a fresh `version` on recreate.
3. **Exactly-Once Replication & Deterministic TTL**: Each `StorageEngine` write captures `now_ms` once and embeds `write_ts_ms` + absolute `expire_at_ms` in `PutLogData(WalOp)`. Replicas evaluate passive expiration against `write_ts_ms` and commit data mutations atomically with `replica_state` and `min_version` in the `replication` CF, preventing non-idempotent replay duplication across crashes and compound-key version collisions across clock skew or promotion.
4. **libco Thread Confinement**: `co::CoCond`, `co::FdWatcher`, and `co::ThreadEnv` operations stay strictly on their owning `IoWorker` thread. Replication file transfers and WAL tailing run on `ReplicationManager` worker threads after `FdWatcher::detach()`.
5. **Nested Lifecycle & Shutdown Order**: Startup order is `StorageEngine::Open -> ShardExecutor::Start -> KvStoreServer::Start -> ReplicationManager::Start`. Shutdown strictly reverses dependencies: `KvStoreServer::Stop -> ReplicationManager::Stop -> ShardExecutor::Stop -> StorageEngine close`.
6. **Known Deferrals & Implementation Gaps**:
   - Deferred compaction GC ([D003](DECISIONS.md#d003-deferred-background-compaction-gc-and-scoped-v1-command-surface)): orphaned subkeys and expired keys remain on disk until a future `CompactionFilter` is added (see Explicit Non-Goals above for D003/D005 scope boundaries).
   - Build coupling ([D004](DECISIONS.md#d004-rocksdb-as-git-submodule-and-external-local-libco-linkage)): `libco` is linked from external local path `LIBCO_DIR` (default `/Users/ginobili/code/self/libco`) rather than vendored in-repo.
   - Admin control-plane blocking TODO ([D005](DECISIONS.md#d005-asynchronous-master-slave-replication-via-rocksdb-checkpoint-full-sync-and-wal-logical-op-incremental-sync)): `REPLICAOF`/`SLAVEOF` and `REPLICAOF NO ONE` currently execute synchronously on the connection's `IoWorker` thread (joining active replication threads and calling `ResetReplId`); offloading them onto a dedicated control thread is deferred as a TODO until live topology switching under strict sibling-connection latency SLAs is required.
   - Benchmark freshness: [docs/benchmark-report.md](docs/benchmark-report.md) reflects the D007 snapshot prior to D008 correctness hardening and D009–D010 module deepening.

## Verification Entrypoints

- **Pre-commit Gate**: Before committing code, run `make test` from the repository root and confirm all tests pass. `make test` builds the project and executes all test cases via CTest (`test_encoding`, `test_mpsc_queue`, `test_resp`, `test_storage`, `test_wal_op`, `test_repl_protocol`, `test_shard_executor`, `test_server_e2e`, `test_replication_e2e`, and `redis_unit_tests`; excludes `make lint`).
- Standalone Redis 6.0 Tcl compatibility suite: `make test-redis` (or `bash tests/redis/run_unit_tests.sh <host> <port>`)
- Black-box differential & SIGKILL chaos replication consistency verifier: `make verify-repl`
- Sanitizer suites: `make test-asan` (ASan + UBSan), `make test-ubsan`, `make test-tsan`
- Format & static analysis: `make format`, `make lint`
- Optional formal & black-box verification suites ([D008](DECISIONS.md#d008-lean-implementation-independent-verification-targets-lean-4-genmc-libfuzzer-real-redis-differential), [D009](DECISIONS.md#d009-deepened-module-boundaries-raii-checkpointstaging-commandpipeline-decoupling-and-split-replication-wire-codecs), [D010](DECISIONS.md#d010-raii-shardproducer-slot-ownership-unified-walopview-encoding-and-centralized-storage-write-commit-gateway)): `make spec-proof` (Lean 4.33.1), `make spec-genmc` (Docker GenMC RC11/ARMv8), `make spec-fuzz` (LLVM libFuzzer + ASan/UBSan covering `RespParser`, `WalOp`/`WalOpView` & `KVOS` in `wal_op.cpp`, and replication handshake/binary codecs in `repl_codec.cpp`), `make spec-diff-redis` (black-box RESP2 differential vs Docker Redis)
