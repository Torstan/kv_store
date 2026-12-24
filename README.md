# kvstore_server

A C++17 persistent Redis-protocol (RESP2, Redis 6.0 semantics) KV server backed by **RocksDB** (Kvrocks-style data structure encoding) and **libco** (coroutine network I/O), with asynchronous master-slave replication.

See [AGENTS.md](AGENTS.md) for architecture boundaries, [architecture.html](architecture.html) for the interactive diagram, [DECISIONS.md](DECISIONS.md) for key design decisions, and [docs/benchmark-report.md](docs/benchmark-report.md) for dual-platform benchmark methodology and results.

## Architecture Highlights

- **Kvrocks-Style RocksDB Mapping**: Four Column Families (`default`, `metadata`, `zset_score`, `replication`) mapping `String`, `Hash`, `List`, `Set`, and `ZSet` onto RocksDB with versioned metadata (O(1) `DEL`, passive TTL expiration), `atomic_flush = true`, and order-preserving IEEE-754 double score keys.
- **Dual Thread-Pool Execution**:
  - `libco` I/O worker pool (`--io-threads`) handles client TCP connections using per-connection coroutines and persistent `co::FdWatcher`.
  - Dedicated RocksDB worker pool (`--rocksdb-threads`) paired 1:1 with lock-free Moodycamel-style per-producer block MPSC queues (`MpscBlockQueue`).
  - Deterministic key-hash routing (`Fnv1a64(key) % rocksdb_threads`) serializes per-key operations with zero key-level mutexes; multi-key commands (`MGET`, `DEL`, `EXISTS`) scatter-gather by shard.
- **Asynchronous Master-Slave Replication** ([DECISIONS.md#D005](DECISIONS.md#d005-asynchronous-master-slave-replication-via-rocksdb-checkpoint-full-sync-and-wal-logical-op-incremental-sync)):
  - **Full Sync**: RocksDB `Checkpoint` physical file transfer (CRC32 verified) with exact recovered `SequenceNumber` boundary and atomic DB swap on the replica.
  - **Incremental Sync**: Logical `WalOp` records embedded via `WriteBatch::PutLogData`, extracted from RocksDB WAL via `GetUpdatesSince()` (including multi-op WriteThread group commits), and replayed atomically with `replica_state` and deterministic `write_ts_ms` TTL evaluation.
  - **Eventual Consistency**: 1-to-N replicas, automatic reconnect with backoff, automatic WAL-gap fallback to full sync, read-only replica enforcement (`-READONLY`), and dynamic promotion via `REPLICAOF NO ONE`.

## Supported Commands (Redis 6.0 Semantics)

| Group | Commands |
| --- | --- |
| **Generic (6)** | `PING [msg]`, `DEL key [...]`, `EXISTS key [...]`, `TYPE key`, `EXPIRE key seconds`, `TTL key` |
| **String (4)** | `GET`, `SET key val [EX sec \| PX ms]`, `MGET key [...]`, `INCRBY key delta` |
| **Hash (4)** | `HSET key f v [f v ...]`, `HGET key f`, `HDEL key f [...]`, `HGETALL key` |
| **List (4)** | `LPUSH key e [...]`, `RPUSH key e [...]`, `LPOP key`, `LRANGE key start stop` |
| **Set (4)** | `SADD key m [...]`, `SREM key m [...]`, `SISMEMBER key m`, `SMEMBERS key` |
| **ZSet (4)** | `ZADD key s m [s m ...]`, `ZREM key m [...]`, `ZSCORE key m`, `ZRANGE key start stop [WITHSCORES]` |
| **Replication (4)** | `REPLICAOF <host> <port> \| NO ONE`, `SLAVEOF <host> <port> \| NO ONE`, `INFO [replication]`, `ROLE` |

## Prerequisites & Build

- CMake >= 3.16 and a C++20-capable compiler (RocksDB v11.12 is compiled with C++20 scoped strictly to `third_party/rocksdb`; all `kvstore` targets build as C++17).
- RocksDB v11.12 source is vendored directly in `third_party/rocksdb/` (no `git submodule update` required).
- Local `libco` source directory (default `LIBCO_DIR=/Users/ginobili/code/self/libco`; override via `-DLIBCO_DIR=...` if located elsewhere).

Build `kvstore_server` and all test binaries:
```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=RelWithDebInfo -DLIBCO_DIR=/Users/ginobili/code/self/libco
cmake --build build -j
```
Or using `Makefile`:
```bash
make all
```

## Running the Server

### Standalone / Master
```bash
./build/kvstore_server \
  --host 127.0.0.1 \
  --port 6379 \
  --db-path ./data_master \
  --io-threads 4 \
  --rocksdb-threads 4 \
  --wal-ttl-seconds 3600 \
  --wal-size-limit-mb 512 \
  --block-cache-mb 256
```

### Replica (Async Master-Slave)
```bash
./build/kvstore_server \
  --host 127.0.0.1 \
  --port 6380 \
  --db-path ./data_replica \
  --replicaof 127.0.0.1 6379
```

Dynamic control via `redis-cli`:
```bash
redis-cli -p 6379 INFO replication
redis-cli -p 6380 INFO replication
redis-cli -p 6380 ROLE
redis-cli -p 6380 REPLICAOF NO ONE   # Promote replica to writable master
```

## Verification & Benchmarking

Full CTest runs require `bash` and `tclsh` in addition to the C++ build toolchain; `make verify-repl` and `make spec-diff-redis` require `python3`; `make format` and `make lint` require `clang-format` and `clang-tidy`.

```bash
# Run full CTest suite (encoding, MPSC queue, RESP2, RocksDB storage, WAL op/checkpoint,
# shard executor, E2E server, E2E replication, Redis Tcl unit tests)
make test

# Run Redis 6.0 Tcl compatibility unit tests standalone against an ephemeral kvstore_server instance
make test-redis

# Or run Redis Tcl unit tests against an already-running kvstore_server instance (test inventory: tests/redis/unit/manifest.json)
bash tests/redis/run_unit_tests.sh 127.0.0.1 6379

# Run black-box differential & SIGKILL chaos replication consistency verifier
make verify-repl

# Run AddressSanitizer + UBSan, standalone UBSan, and ThreadSanitizer suites
make test-asan
make test-ubsan
make test-tsan

# Format sources and run clang-format / clang-tidy checks
make format
make lint

# Optional implementation-independent verification suites (D008)
make spec-proof       # Single-file Lean 4.33.1 replication protocol proof (0 sorry, no Lake)
make spec-genmc       # Docker GenMC RC11 & ARMv8 weak-memory check (IoWorker wakeup-pipe handshake)
make spec-fuzz        # LLVM libFuzzer + ASan/UBSan black-box parser fuzzer (RespParser & WalOp)
make spec-diff-redis  # Black-box RESP2 TCP differential test against Docker Redis (redis:7.0-alpine)

# Smoke-test with redis-cli and redis-benchmark
redis-cli -p 6379 PING
redis-benchmark -p 6379 -t set,get,lpush,hset,sadd,zadd -n 20000 -c 32 -P 8
```

`make spec-proof` requires `lean` (`spec/lean/lean-toolchain`); `make spec-fuzz` requires LLVM `clang++` with `-fsanitize=fuzzer` (override via `FUZZ_CXX=... FUZZ_TIME=20`); `make spec-genmc` and `make spec-diff-redis` require local Docker (`REDIS_DIFF_IMAGE=... REDIS_DIFF_STEPS=3000`).
