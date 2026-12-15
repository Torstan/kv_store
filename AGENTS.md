# Repository Architecture Overview

`kvstore_server` is a C++17 Redis-compatible (RESP2, Redis 6.0 semantics) persistent KV server backed by **RocksDB** (`third_party/rocksdb` git submodule) and **libco** (`/Users/ginobili/code/self/libco`), with asynchronous master-slave replication (full Checkpoint sync + WAL logical-op incremental sync).

- Interactive layered architecture diagram: [architecture.html](architecture.html)
- Architectural decisions and deferred work: [DECISIONS.md](DECISIONS.md)
- v1 implementation baseline: [docs/v1-implementation-plan.md](docs/v1-implementation-plan.md)
- Build, CLI, and verification usage: [README.md](README.md)

## Component Responsibilities and Boundaries

| Module | Directory / Entry Points | Owns | Must NOT Depend On / Leak |
| --- | --- | --- | --- |
| **Protocol** | `src/protocol/resp.h`, `src/protocol/resp.cpp` | Incremental RESP2 parsing (multibulk, inline, pipelining, binary-safe limits) and geometrically-buffered RESP2 wire encoding | Sockets, `libco`, RocksDB, command semantics |
| **Storage** | `src/storage/storage_engine.h`, `encoding.*`, `status.h`, `wal_op.*`, `rocksdb_store.*`, `replication_storage.cpp`, `type_*.cpp` | RocksDB 4-CF lifecycle (`default`, `metadata`, `zset_score`, `replication`), `atomic_flush = true`, shared LRU block cache (`--block-cache-mb`), 16 KiB blocks + Bloom filters, `iterate_upper_bound` prefix scans, `max_total_wal_size` cap + post-flush `ArchivedWalTrimmer`, Kvrocks binary codecs, order-preserving IEEE-754 double encoding, IEEE CRC32, monotonic `version` generator, passive TTL expiration, 64-stripe `StripedSharedMutex` + Dekker waiter-counted `NotifyWriteCommitted`, `PinnableSlice` probes, in-shard batch APIs (`GetBatch`/`SetBatch`/`HGetBatch`/`HSetBatch`/`SIsMemberBatch`/`SAddBatch` via `MultiGet` + merged `WriteBatch`), atomic `WriteBatch` + `PutLogData` (compact `KVOS` for `SET`, `KVOP` for other ops), `WalStream` group-commit extraction & continuity check, `Checkpoint` (`OpenForReadOnly` exact seq) & `SwapFromCheckpoint` under striped unique lock | `libco`, networking, thread pools; public headers must never include `<rocksdb/...>` |
| **Runtime** | `src/runtime/mpsc_block_queue.h`, `src/runtime/shard_executor.h/.cpp` | Lock-free Moodycamel-style per-producer block MPSC queues (`acquire` consumer fast path + `seq_cst` sleep/wake Dekker fence + runtime block reclamation), FNV-1a 64-bit key sharding, 1:1 RocksDB worker thread pool (`io_threads` client producers + 1 dedicated replica applier producer) | `libco`, RESP2, RocksDB |
| **Command** | `src/command/dispatcher.h`, `src/command/dispatcher.cpp` | Redis 6.0 command table (26 core data commands + `REPLICAOF`/`SLAVEOF`, `INFO`, `ROLE`, `PSYNC`), zero-alloc `CommandOp` dispatch, arity/type/option validation, `is_write` classification, `StorageStatus` -> RESP2 mapping, in-shard batch execution (`ExecuteSingleKeyShardBatch`) and multi-key scatter-gather merge | Sockets, `libco`, RocksDB internals |
| **Replication** | `src/replication/replication_manager.h/.cpp`, `repl_protocol.h/.cpp` | Async master-slave state machine (1-to-N `FeedSession` sender threads, single `ReplicaClient` sync/reconnect thread), binary replication framing with CRC32 & path-traversal validation, Checkpoint transfer + WAL logical-op streaming, WAL-gap auto-fallback to full sync, `INFO replication` & `ROLE` formatting | `libco`, RocksDB internals |
| **Server** | `src/server/server.h`, `src/server/server.cpp` | TCP listener, `Accept` loop, `libco` `IoWorker` thread pool (`co::FdWatcher` without global syscall hooks), wakeup pipes + completion `MpscBlockQueue`, per-connection coroutines with reusable `co::CoCond`, pipeline batch scatter-gather (up to 256 commands grouped per shard with 8-byte SBO stack-pointer tasks), replica read-only gating (`-READONLY`), `PSYNC` socket `detach` handoff to `ReplicationManager`, nested graceful shutdown | RocksDB internals, binary encoding; `server.h` must never include `libco` headers |
| **Entrypoint** | `src/main.cpp` | CLI option parsing (including `--replicaof`, `--wal-ttl-seconds`, `--wal-size-limit-mb`, `--block-cache-mb`), `SIGPIPE`/`SIGINT`/`SIGTERM` handling, startup & teardown ordering | Internal module details |

## Main Request and Replication Flow

```text
Client Request Path:
  TCP Client
    -> Accept thread (libco FdWatcher, round-robin fd dispatch)
    -> IoWorker i (libco ThreadEnv, per-connection coroutine + RespParser)
    -> CommandDispatcher::Classify (zero-alloc CommandOp)
         - kLocal (PING) / kAdmin (REPLICAOF, SLAVEOF, INFO, ROLE): handled on IoWorker
         - kPsync: detach fd from FdWatcher -> hand off to ReplicationManager::FeedSession
         - is_write && ReplicationManager::IsReplica(): reject immediately (-READONLY)
         - kSingleKey pipeline window (up to 256 cmds): grouped by shard (<= M SBO tasks, 1 CoCond wait)
         - kMultiKey: scatter-gather grouped by shard (MGET uses GetBatch)
    -> Shard s MpscBlockQueue -> RocksDB Worker s -> ExecuteSingleKeyShardBatch / StorageEngine
       (StripedSharedMutex + MultiGet / merged WriteBatch + PutLogData(WalOp) + waiter-counted Notify)
    -> IoWorker i completion MpscBlockQueue(producer=s) + coalesced wakeup pipe -> CoCond::Signal()
    -> Connection coroutine flushes ordered pipeline RESP2 replies via non-blocking write + FdWatcher

Async Master-Slave Replication Path (D005):
  ReplicaClient -> TCP connect to Master RESP port -> PSYNC <repl_id> <next_seq> <port>
    -> Master FeedSession (dedicated thread, 1 per replica):
         - Full Sync (+FULLRESYNC): CreateCheckpoint -> OpenForReadOnly(exact_seq)
           -> stream SST/MANIFEST files (CRC32) -> Replica SwapFromCheckpoint (unique_lock<db_mu>)
           -> ACK(exact_seq) -> resume WAL at exact_seq + 1
         - Incremental Sync (+CONTINUE / post-fullsync): WalStream (GetUpdatesSince + group-commit
           PutLogData extraction + unconditional seq continuity check)
           -> stream WalOp frames (CRC32) -> Replica Submit(producer=io_threads, ShardForKey(key))
           -> ApplyReplicatedOp (deterministic write_ts_ms TTL + atomic WriteBatch with
              replica_state & min_version) -> ACK(seq_end)
         - WAL gap / repl_id mismatch -> automatic fallback to Full Sync
```

## Key Invariants and Ownership Rules

1. **Single-Owner Per Key**: Every key deterministically maps to one shard (`Fnv1a64(key) % M`). All client reads/writes and replicated `WalOp` replays for a given key execute sequentially on that shard's dedicated worker thread, requiring no key-level mutexes.
2. **O(1) Deletion & Passive Expiry Isolation**: Every compound key carries a strictly monotonic 64-bit `version` embedded in all subkey and `zset_score` prefixes (`[key_len:4B][key][version:8B]`). `DEL` or overwrite deletes/replaces only the `metadata` CF entry; expired keys are treated as absent on read and receive a fresh `version` on recreate.
3. **Exactly-Once Replication & Deterministic TTL**: Each `StorageEngine` write captures `now_ms` once and embeds `write_ts_ms` + absolute `expire_at_ms` in `PutLogData(WalOp)`. Replicas evaluate passive expiration against `write_ts_ms` and commit data mutations atomically with `replica_state` and `min_version` in the `replication` CF, preventing non-idempotent replay duplication across crashes and compound-key version collisions across clock skew or promotion.
4. **libco Thread Confinement**: `co::CoCond`, `co::FdWatcher`, and `co::ThreadEnv` operations stay strictly on their owning `IoWorker` thread. Replication file transfers and WAL tailing run on `ReplicationManager` worker threads after `FdWatcher::detach()`.
5. **Nested Lifecycle & Shutdown Order**: Startup order is `StorageEngine::Open -> ShardExecutor::Start -> KvStoreServer::Start -> ReplicationManager::Start`. Shutdown strictly reverses dependencies: `KvStoreServer::Stop -> ReplicationManager::Stop -> ShardExecutor::Stop -> StorageEngine close`.
6. **Known Deferrals**: Background `CompactionFilter` GC of orphaned old-version subkeys and expired keys is deferred (see [DECISIONS.md#d003](DECISIONS.md#d003-deferred-background-compaction-gc-and-scoped-v1-command-surface)); cascading replication (slave-of-slave) and automatic failover/sentinel are out of scope for D005.

## Verification Entrypoints

- **Pre-commit Gate**: Before committing code, run `make test` from the repository root and confirm all tests pass. `make test` builds the project and executes all test cases via CTest (`test_encoding`, `test_mpsc_queue`, `test_resp`, `test_storage`, `test_wal_op`, `test_shard_executor`, `test_server_e2e`, `test_replication_e2e`, and `redis_unit_tests`; excludes `make lint`).
- Standalone Redis 6.0 Tcl compatibility suite: `make test-redis` (or `bash tests/redis/run_unit_tests.sh <host> <port>`)
- Sanitizer suites: `make test-asan`, `make test-ubsan`, `make test-tsan`
- Format & static analysis: `make lint`
- Optional formal & black-box verification suites (D008): `make spec-proof` (Lean 4.33.1), `make spec-genmc` (Docker GenMC RC11/ARMv8), `make spec-fuzz` (LLVM libFuzzer + ASan/UBSan), `make spec-diff-redis` (black-box RESP2 differential vs Docker Redis)
