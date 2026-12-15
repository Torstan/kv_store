# Repository Architecture Overview

`kvstore_server` is a C++17 Redis-compatible (RESP2, Redis 6.0 semantics) persistent KV server backed by **RocksDB** (`third_party/rocksdb` git submodule) and **libco** (`/Users/ginobili/code/self/libco`).

- Interactive layered architecture diagram: [architecture.html](architecture.html)
- Architectural decisions and deferred work: [DECISIONS.md](DECISIONS.md)
- v1 implementation baseline: [docs/v1-implementation-plan.md](docs/v1-implementation-plan.md)
- Build, CLI, and verification usage: [README.md](README.md)

## Component Responsibilities and Boundaries

| Module | Directory / Entry Points | Owns | Must NOT Depend On / Leak |
| --- | --- | --- | --- |
| **Protocol** | `src/protocol/resp.h`, `src/protocol/resp.cpp` | Incremental RESP2 parsing (multibulk, inline, pipelining, binary-safe limits) and RESP2 wire encoding | Sockets, `libco`, RocksDB, command semantics |
| **Storage** | `src/storage/storage_engine.h`, `encoding.h`, `status.h`, `rocksdb_store.*`, `type_*.cpp` | RocksDB 3-CF lifecycle (`default`, `metadata`, `zset_score`), Kvrocks binary codecs, order-preserving IEEE-754 double encoding, monotonic `version` generator, passive TTL expiration, atomic `WriteBatch` mutations for `String`/`Hash`/`List`/`Set`/`ZSet` | `libco`, networking, thread pools; public headers must never include `<rocksdb/...>` |
| **Runtime** | `src/runtime/mpsc_block_queue.h`, `src/runtime/shard_executor.h/.cpp` | Lock-free Moodycamel-style per-producer block MPSC queues with single-consumer runtime block reclamation, FNV-1a 64-bit key sharding, 1:1 RocksDB worker thread pool | `libco`, RESP2, RocksDB |
| **Command** | `src/command/dispatcher.h`, `src/command/dispatcher.cpp` | Redis 6.0 command table (26 v1 commands), arity/type/option validation, `StorageStatus` -> RESP2 mapping, multi-key scatter-gather merge | Sockets, `libco`, RocksDB internals |
| **Server** | `src/server/server.h`, `src/server/server.cpp` | TCP listener, `Accept` loop, `libco` `IoWorker` thread pool (`co::FdWatcher` without global syscall hooks), wakeup pipes + completion `MpscBlockQueue`, per-connection coroutines with reusable `co::CoCond`, nested graceful shutdown | RocksDB internals, binary encoding; `server.h` must never include `libco` headers |
| **Entrypoint** | `src/main.cpp` | CLI option parsing, `SIGPIPE`/`SIGINT`/`SIGTERM` handling, startup & teardown ordering | Internal module details |

## Main Request Flow

```text
TCP Client
  -> Accept thread (libco FdWatcher, round-robin fd dispatch)
  -> IoWorker i (libco ThreadEnv, per-connection coroutine + RespParser)
  -> CommandDispatcher::Classify
       - kLocal (PING): reply directly on IoWorker i
       - kSingleKey: ShardExecutor::Submit(producer=i, shard=Fnv1a64(key)%M)
       - kMultiKey (MGET/DEL/EXISTS): group keys by shard -> scatter to touched shards
  -> Shard s MpscBlockQueue -> RocksDB Worker s -> StorageEngine (RocksDB WriteBatch / Iterator)
  -> IoWorker i completion MpscBlockQueue(producer=s) + coalesced wakeup pipe
  -> IoWorker i DispatcherCoroutine -> connection CoCond::Signal()
  -> Connection coroutine flushes batched RESP2 replies via non-blocking write + FdWatcher
```

## Key Invariants and Ownership Rules

1. **Single-Owner Per Key**: Every key deterministically maps to one shard (`Fnv1a64(key) % M`). All reads and read-modify-write commands for a given key execute sequentially on that shard's dedicated worker thread, requiring no key-level mutexes.
2. **O(1) Deletion & Passive Expiry Isolation**: Every compound key carries a strictly monotonic 64-bit `version` embedded in all subkey and `zset_score` prefixes (`[key_len:4B][key][version:8B]`). `DEL` or overwrite deletes/replaces only the `metadata` CF entry; expired keys are treated as absent on read and receive a fresh `version` on recreate.
3. **libco Thread Confinement**: `co::CoCond`, `co::FdWatcher`, and `co::ThreadEnv` operations stay strictly on their owning `IoWorker` thread. Cross-thread completion uses a lock-free `MpscBlockQueue` + non-blocking wakeup pipe.
4. **Nested Lifecycle & Shutdown Order**: Startup order is `StorageEngine::Open -> ShardExecutor::Start -> KvStoreServer::Start`. Shutdown strictly reverses it: `Accept stop -> IoWorkers drain in-flight RocksDB replies & join -> ShardExecutor::Stop -> StorageEngine close`.
5. **Known v1 Deferrals**: Background `CompactionFilter` GC of orphaned old-version subkeys and expired keys is deferred to v2 (see [DECISIONS.md#d003](DECISIONS.md#d003-deferred-background-compaction-gc-and-scoped-v1-command-surface)).

## Verification Entrypoints

- **Pre-commit Gate**: Before committing code, run `make test` from the repository root and confirm all tests pass. `make test` builds the project and executes all test cases via CTest (`test_encoding`, `test_mpsc_queue`, `test_resp`, `test_storage`, `test_shard_executor`, `test_server_e2e`, and `redis_unit_tests`; excludes `make lint`).
- Standalone Redis 6.0 Tcl compatibility suite: `make test-redis` (or `bash tests/redis/run_unit_tests.sh <host> <port>`)
- Sanitizer suites: `make test-asan`, `make test-ubsan`, `make test-tsan`
- Format & static analysis: `make lint`
