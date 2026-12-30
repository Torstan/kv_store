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

## Performance (macOS ARM64 Snapshot)

Measured on **Apple M5 Max** (18 cores, 48 GiB RAM, macOS ARM64) at commit `cf82fd6` (`Release -O3 -DNDEBUG`, system `libc`, `--block-cache-mb 256 --wal-size-limit-mb 512`, RocksDB WAL and `PutLogData` replication logging enabled) using `proxy-benchmark` (verified `PING d64` client/server ceiling: `14.25M QPS`, `failed = 0` on all runs; 2s warmup discarded and full 1.000s steady ticks averaged; write commits verified via `INFO replication` `master_repl_offset`).

### Workload Profile (`kv_4_4` default vs `kv_2_4` read-tuned, live-prefilled single-run snapshot)

| Workload | Dataset | `kv_4_4` QPS (`p99`, `µs/op`) | `kv_2_4` QPS (`p99`, `µs/op`) | Observed Throughput / Profiled Limiter |
| --- | --- | ---: | ---: | --- |
| **B1 `GET d1`** | 200K String (16B/16B) | `245.9k` (`0.648 ms`, `16.98`) | **`282.3k`** (`0.518 ms`, `10.70`) | `sample`: dual-pool IPC & `kevent`/`read`/`write` (`sys` ~78% of CPU) |
| **B2 `GET d64`** | 200K String (16B/16B) | `4.54M` (`0.999 ms`, `1.28`) | **`4.85M`** (`0.942 ms`, `1.07`) | `sample`: 4-thread `BlockBasedTable::MultiGet` & `LRUCacheShard::Lookup` |
| **B3 `SET d1`** | 200K String (16B/16B) | `124.9k` (`2.445 ms`, `30.77`) | — | `offDelta = 750,943` over 6s (`sys` ~73% of CPU) |
| **B4 `SET d64`** | 200K String (16B/16B) | `1.06M` (`4.440 ms`, `2.71`) | **`1.10M`** (`4.420 ms`, `2.57`) | `sample`: RocksDB `WriteThread` (`InlineSkipList::Insert`, WAL `write`, `swtch_pri`) |
| **B5 / B7 `40k d1`** | Fixed-rate GET / SET | `40.0k` (`0.071 ms`) / `40.0k` (`0.370 ms`) | — | Fixed-rate (`dropped = 0`; `SET` `offDelta = 240,000` over 6s) |
| **B6 `500k GET d64`** | Fixed-rate 200K String | `500.0k` (`0.363 ms`, `10.44`) | — | Fixed-rate (`dropped = 0`) |
| **S2 `4 KiB GET d16`** | 10K String (16B/4 KiB) | `1.65M` (`0.496 ms`, `3.72`) | **`1.72M`** (`0.481 ms`, `2.80`) | `~6.77 GB/s` (`4_4`) / `~7.06 GB/s` (`2_4`) payload |
| **S2 `4 KiB SET d16`** | 10K String (16B/4 KiB) | `127.3k` (`13.07 ms`, `20.91`) | — | `~522 MB/s` sustained WAL+MemTable writes (`offDelta = 755,549`, disk `791.4 MiB`) |
| **C1 `HGET 8 d64`** | 100K Hash × 8 (16B/16B) | `1.77M` (`2.458 ms`, `2.67`) | **`1.91M`** (`2.183 ms`, `2.42`) | `client CPU = 37–39%` |
| **C1 `HGETALL 8 d64`** | 100K Hash × 8 (16B/16B) | `870.2k` (`4.428 ms`, `4.92`) | — | `~325 MB/s` RESP2 reply payload |
| **C1 `HSET 8 d64`** | 100K Hash × 8 (16B/16B) | `801.7k` (`6.767 ms`, `5.15`) | — | `offDelta = 4,862,723` over 6s (`d1` `sample`: IPC + `WriteThread` `swtch_pri`) |
| **D1 `SISMEMBER 8 d64`** | 100K Set × 8 (16B) | **`1.90M`** (`2.136 ms`, `2.52`) | `1.77M` (`2.576 ms`, `2.60`) | `client CPU = 37%` |
| **D1 `SADD 8 d64`** | 100K Set × 8 (16B) | `613.2k` (`11.13 ms`, `6.50`) | — | `offDelta = 7,511,428` over 6s (2 RocksDB writes/op: subkey + metadata) |

### Multi-Round A/B Verification (`cf82fd6` vs `bb64136`, `kv_4_4`)

- **Throughput & latency** (5 alternating rounds on identical cloned SST DBs, `failed = 0`): **`no measurable difference`** across all 6 core scenarios (`B1 GET d1`: `246.4k → 250.2k`, range `246.3k–257.8k`; `B2 GET d64` SST: `3.648M → 3.616M`, range `3.588M–3.716M`; `B4 SET d64`: `1.085M → 1.077M`, range `1.058M–1.127M`; `C1 HGET 8 d64`: `1.834M → 1.849M`; `C1 HSET 8 d1`: `114.9k → 115.4k`; `T1 TTL d1`: `244.7k → 249.1k`).
- **Idle footprint & CPU** (`A0`, 0 connections, 3 rounds): physical memory **`10.95 → 9.52 MiB` (`-13.1%`, range `9.50–9.67 MiB`)** and idle CPU **`12.39 → 10.05 ms/s` (`-18.9%`, range `9.71–10.38 ms/s`)**, with non-overlapping ranges after replacing the Accept thread's `libco` coroutine loop with blocking POSIX `poll`.

See [docs/benchmark-report.md](docs/benchmark-report.md) for the historical dual-platform (macOS ARM64 + Linux ARM64 container) comparison against `redis-server`, `cache_server`, and `cbtree`.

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
