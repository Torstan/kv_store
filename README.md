# kvstore_server

A C++17 persistent Redis-protocol (RESP2, Redis 6.0 semantics) KV server backed by **RocksDB** (Kvrocks-style data structure encoding) and **libco** (coroutine network I/O), with asynchronous master-slave replication.

See [AGENTS.md](AGENTS.md) for architecture boundaries, [architecture.html](architecture.html) for the interactive diagram, [DECISIONS.md](DECISIONS.md) for key design decisions, and [docs/benchmark-report.md](docs/benchmark-report.md) for dual-platform benchmark methodology and results.

## Architecture Highlights

- **Kvrocks-Style RocksDB Mapping**: Four Column Families (`default`, `metadata`, `zset_score`, `replication`) mapping `String`, `Hash`, `List`, `Set`, and `ZSet` onto RocksDB with versioned metadata (O(1) `DEL`, passive TTL expiration), `atomic_flush = true`, and order-preserving IEEE-754 double score keys.
- **Dual Thread-Pool Execution**:
  - `libco` I/O worker pool (`--io-threads`) handles client TCP connections using per-connection coroutines and persistent `co::FdWatcher`.
  - Dedicated RocksDB worker pool (`--rocksdb-threads`) paired 1:1 with lock-free Moodycamel-style per-producer block MPSC queues (`MpscBlockQueue`).
  - Deterministic key-hash routing (`Fnv1a64(key) % rocksdb_threads`) serializes per-key operations with zero key-level mutexes; multi-key commands (`MGET`, `DEL`, `EXISTS`) scatter-gather by shard.
- **Asynchronous Master-Slave Replication** ([DECISIONS.md#D005](DECISIONS.md)):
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

1. Initialize the RocksDB submodule (if cloning fresh):
   ```bash
   git submodule update --init --recursive
   ```
2. Build `kvstore_server` and all test binaries (override `LIBCO_DIR` if `libco` lives elsewhere):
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

Full test runs require `bash` and `tclsh` in addition to the C++17 build toolchain.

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

# Run AddressSanitizer + UBSan and ThreadSanitizer suites (including replication & redis_unit_tests)
make test-asan
make test-tsan

# Run clang-format and clang-tidy checks
make lint

# Smoke-test with redis-cli and redis-benchmark
redis-cli -p 6379 PING
redis-benchmark -p 6379 -t set,get,lpush,hset,sadd,zadd -n 20000 -c 32 -P 8
```
