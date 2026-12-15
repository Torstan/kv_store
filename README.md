# kvstore_server

A C++17 persistent Redis-protocol (RESP2, Redis 6.0 semantics) KV server backed by **RocksDB** (Kvrocks-style data structure encoding) and **libco** (coroutine network I/O).

See [AGENTS.md](AGENTS.md) for architecture boundaries, [architecture.html](architecture.html) for the interactive diagram, and [DECISIONS.md](DECISIONS.md) for key design decisions.

## Architecture Highlights

- **Kvrocks-Style RocksDB Mapping**: Three Column Families (`default`, `metadata`, `zset_score`) mapping `String`, `Hash`, `List`, `Set`, and `ZSet` onto RocksDB with versioned metadata (O(1) `DEL`, passive TTL expiration) and order-preserving IEEE-754 double score keys.
- **Dual Thread-Pool Execution**:
  - `libco` I/O worker pool (`--io-threads`) handles client TCP connections using per-connection coroutines and persistent `co::FdWatcher`.
  - Dedicated RocksDB worker pool (`--rocksdb-threads`) paired 1:1 with lock-free Moodycamel-style per-producer block MPSC queues (`MpscBlockQueue`).
  - Deterministic key-hash routing (`Fnv1a64(key) % rocksdb_threads`) serializes per-key operations with zero key-level mutexes; multi-key commands (`MGET`, `DEL`, `EXISTS`) scatter-gather by shard.

## Supported Commands (v1, Redis 6.0 Semantics)

| Group | Commands |
| --- | --- |
| **Generic (6)** | `PING [msg]`, `DEL key [...]`, `EXISTS key [...]`, `TYPE key`, `EXPIRE key seconds`, `TTL key` |
| **String (4)** | `GET`, `SET key val [EX sec \| PX ms]`, `MGET key [...]`, `INCRBY key delta` |
| **Hash (4)** | `HSET key f v [f v ...]`, `HGET key f`, `HDEL key f [...]`, `HGETALL key` |
| **List (4)** | `LPUSH key e [...]`, `RPUSH key e [...]`, `LPOP key`, `LRANGE key start stop` |
| **Set (4)** | `SADD key m [...]`, `SREM key m [...]`, `SISMEMBER key m`, `SMEMBERS key` |
| **ZSet (4)** | `ZADD key s m [s m ...]`, `ZREM key m [...]`, `ZSCORE key m`, `ZRANGE key start stop [WITHSCORES]` |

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

```bash
./build/kvstore_server \
  --host 127.0.0.1 \
  --port 6379 \
  --db-path ./data \
  --io-threads 2 \
  --rocksdb-threads 4
```

## Verification & Benchmarking

Full test runs require `bash` and `tclsh` in addition to the C++17 build toolchain.

```bash
# Run full CTest suite (encoding, MPSC queue, RESP2, RocksDB storage, shard executor, E2E server, Redis Tcl unit tests)
make test

# Run Redis 6.0 Tcl compatibility unit tests standalone against an ephemeral kvstore_server instance
make test-redis

# Or run Redis Tcl unit tests against an already-running kvstore_server instance (test inventory: tests/redis/unit/manifest.json)
bash tests/redis/run_unit_tests.sh 127.0.0.1 6379

# Run AddressSanitizer + UBSan and ThreadSanitizer suites (including redis_unit_tests)
make test-asan
make test-tsan

# Run clang-format and clang-tidy checks
make lint

# Smoke-test with redis-cli and redis-benchmark
redis-cli -p 6379 PING
redis-benchmark -p 6379 -t set,get,lpush,hset,sadd,zadd -n 20000 -c 32 -P 8
```
