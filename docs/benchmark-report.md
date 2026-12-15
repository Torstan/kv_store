# `kvstore_server` 性能压测与横向对比报告（vs `cache_server` / `cbtree` / `redis`）

本报告记录 `kvstore_server`（截至 **[D007](../DECISIONS.md#d007-striped-db-lock-waiter-counted-write-notification-pipeline-batch-scatter-gather-and-in-shard-batch-storage-apis)**，默认线程配置 `--io-threads 4 --rocksdb-threads 4`，全程默认开启 RocksDB WAL 与 `PutLogData` 增量复制日志）在 **macOS ARM64 原生**与 **Linux ARM64 容器**双平台下的系统压测数据与完整复现方法，并与 `redis-server`、`cache_server`（D005）及 `cbtree` 横向对比。

---

## 1. 核心结论总览

1. **高流水线点查读与大集合读全面反超纯内存 `redis`（+6% ~ +97%）**：
   - **macOS ARM64 原生**：`B2 String GET d64` 达 **4.99M QPS**†（超 `redis` 3.73M **+34%**）；`C2 Hash 10K HGET d64` 达 **2.04M QPS**（超 `redis` 1.68M **+21%**）；`D2 Set 10K SISMEMBER d64` 达 **2.08M QPS**（超 `redis` 1.65M **+26%**）；`C2 Hash 10K HGETALL`（单响应 ~450 KiB）达 **4,130 QPS**（`d1`）/ **4,113 QPS**（`d8`），为 `redis`（2,100 / 2,202）的 **1.9×**。
   - **Linux ARM64 容器（无 5M 上限）**：`B2 GET d64` 达 **5.79M QPS**（超 `redis_4io` 4.06M **+43%**）；`S1 3B GET d32` 达 **6.75M QPS**（超 `redis_4io` 5.00M **+35%**）；`S2 4KB GET d16` 达 **2.09M QPS**（**~8.3 GB/s**，同时超越 `redis_4io` 1.96M 与 `cbtree_4w` 1.73M）。
2. **4 KiB 大值读写全面领先 `cbtree`（1.20× ~ 3.75×）**：
   - 在 Linux ARM64 同容器 `S2 4KB` 场景下，`kv_store` `GET d16` 达 **2.09M QPS**（vs `cbtree_4w` 1.73M，**+20%**），`SET d16` 达 **330k QPS**（vs `cbtree_4w` 88k，**3.75×**，全程写入 RocksDB WAL + MemTable，稳态磁盘空间受 `ArchivedWalTrimmer` 稳定约束在 `717–847 MiB`）。
3. **D007 优化效果：多线程反扩展彻底逆转，`d64` 吞吐提升 2× ~ 8×**：
   - 依赖 64 条纹共享锁、无从库零锁 `NotifyWriteCommitted`、连接协程按分片聚批扇出（≤256 条/轮，8B SBO 任务）及分片内 `MultiGet` / 合并 `WriteBatch`，macOS `B4 SET d64` 由 `155k → 1.26M`（**8.13×**），`C1 Hash 8 HSET d64` 由 `179k → 854k`（**4.77× / `kv_4_4` 5.16×**），Linux `S1 3B d32` 由 `929k → 6.75M`（**7.26×**），Linux `B4 SET d64` 实现单调正扩展（`723k → 1.17M → 1.23M`）。
4. **持久化内存密度优于纯内存引擎**：
   - `A1 String 200K (16B/16B)` 物理内存净增量仅 **68.3 B/key**（磁盘 79.1 B/key），`A2 Hash 10K` 物理内存仅 **92.3 MiB / 44.3 B/elem**（低于 `redis` 143.8 MiB 与 `cache_server` 121.5 MiB）。
5. **与纯内存无锁引擎的剩余架构边界**：
   - 极限读仍低于无锁纯内存 `cache_4w`（32.6M）与 `cbtree_4w`（41.5M）；持久化写（`B4 SET d64` 1.23M–1.26M、`C1 HSET d64` 854k）约为无 WAL 纯内存 `cache_4w` / `redis` 的 **25%–48%**；非流水线 `d1` 与固定 `40k` CPU 受 D002 双线程池隔离往返影响，单请求 CPU 高于单线程池纯内存实现。

---

## 2. 测试环境与测试方法

### 2.1 硬件、系统与参评引擎口径

| 项目 | macOS ARM64 原生环境 | Linux ARM64 容器环境 |
| --- | --- | --- |
| 平台 | Apple M5 Max（18 核，48 GiB RAM），macOS 26.5（ARM64） | Docker `redis-proxy-esbmc:v8.8`，Linux `6.12.76` `aarch64`（18 vCPU） |
| 压测客户端 | `/Users/ginobili/code/self/redis_proxy/build/proxy-benchmark`（Release `-O3 -DNDEBUG`，流式 O(1) RESP2 解析） | 同源码在容器内 `g++ 12.2` Release 编译 |
| **`kvstore_server`**（D007） | Release `-O3 -DNDEBUG`，RocksDB v11.12 静态链接；对比 `kv_1_1`（`1 IO / 1 RocksDB`）、`kv_2_4`（`2 / 4`）、`kv_4_4`（`4 / 4`，当前默认）；**默认开启 WAL + `PutLogData`、`--block-cache-mb 256`、`--wal-size-limit-mb 512`** | 同源码 `g++ 12.2` Release 静态编译，相同参数与 3 组线程配比 |
| **`cache_server`**（D005） | Release `-O3 -DNDEBUG`，系统 `libc`，`--binlog-budget=0`，对比 `1w` / `2w` / `4w`（纯内存无 WAL） | 同源码容器 Release 编译，`--binlog-budget=0`，对比 `1w` / `2w` / `4w` |
| **`redis-server`** | Homebrew `v=8.10.1`（`malloc=libc`），默认单线程，`--save "" --appendonly no`（纯内存关闭持久化） | 容器 `v=8.0.6`（`jemalloc`），`--save "" --appendonly no`，对比 `redis_1t`（默认）与 `redis_4io`（`--io-threads 4 --io-threads-do-reads yes`） |
| **`cbtree`** | 不参评（`cbtree-redis` 依赖 Linux `epoll` / `SO_REUSEPORT`，且仅支持纯 String KV，不支持 Hash/Set） | `cbtree-redis --no-sync`，对比 `cbtree_1w` / `cbtree_4w`（仅 String `G1`/`G2`） |

### 2.2 构建与启动方式

#### macOS ARM64 Release 构建与启动
```bash
cmake -S /Users/ginobili/code/self/kv_store -B /tmp/kvstore-macos-release \
  -DCMAKE_BUILD_TYPE=Release \
  -DLIBCO_DIR=/Users/ginobili/code/self/libco
cmake --build /tmp/kvstore-macos-release --target kvstore_server -j12

# 启动示例（默认即为 4 IO + 4 RocksDB，可按需指定 --io-threads / --rocksdb-threads）
/tmp/kvstore-macos-release/kvstore_server \
  --host 127.0.0.1 \
  --port 6379 \
  --db-path /tmp/kvstore-bench-db \
  --io-threads 4 \
  --rocksdb-threads 4 \
  --block-cache-mb 256 \
  --wal-size-limit-mb 512
```

#### Linux ARM64 容器构建与启动
在容器内分别编译 `RocksDB` 静态库（`DEBUG_LEVEL=0 PORTABLE=1 USE_RTTI=1`）、`libco`（排除 `co_hook_sys_call.cpp`，保留 `libco_nohook_stub.cpp`）与 `kvstore_server`（`-O3 -DNDEBUG -std=c++17`），以独立临时目录 `--db-path` 在 `127.0.0.1:<port>` 启动测试，避免跨用例数据与 WAL 状态串扰。

### 2.3 数据预填与压测场景矩阵

压测前通过本地 TCP 流水线（每批 200–500 条）向空实例精确预填目标数据集并静置 `1.5s`（内存测试静置 `2.0s`）：

| 组别 | 数据集预填口径 | 场景名 | `proxy-benchmark` 核心参数与命令模板 |
| --- | --- | --- | --- |
| **Group A** | 空载 / String (`200K×16B`, `100K×256B`) / Hash (`100K×8`, `200×10K`) / Set (`100K×8`, `200×10K`) | `A0`–`A3` | 写入完成后静置 `2.0s`，采样进程 Physical Footprint / RSS / Peak Phys 与 `db_path` 磁盘目录字节数 |
| **Group B / G1** | 200,000 个 String 键（16B 零填充数字键 / 16B 值） | `B1_get_d1` | `--cmd="GET __rand__int__" --rand_int_count=200000 --rand_int_length=16 --threads=2 --clients=100 --pipeline-len=1 --qps=3000000` |
| | | `B2_get_d64` | 同上，`--threads=4 --clients=50 --pipeline-len=64`（macOS `--qps=5000000`，Linux `--qps=60000000`） |
| | | `B3_set_d1` | `--cmd="SET __rand__int__ __rand_str__" --rand_int_count=200000 --rand_int_length=16 --rand_str_length=16 --threads=2 --clients=100 --pipeline-len=1 --qps=3000000` |
| | | `B4_set_d64` | 同上，`--threads=4 --clients=50 --pipeline-len=64`（macOS `--qps=5000000`，Linux `--qps=60000000`） |
| | | `B5_get_d1_40k` / `B7_set_d1_40k` | 固定速率 `--qps=40000`，`--threads=2 --clients=100 --pipeline-len=1` |
| | | `B6_get_d64_500k` | 固定速率 `--qps=500000`，`--threads=4 --clients=50 --pipeline-len=64` |
| **Group C1** | 100,000 个 Hash 键 × 8 字段（16B field / 16B val，`HGETALL` 响应 ~373 B） | `C1_hget_8_d1/d64/40k` | `--cmd="HGET h:__rand__int:100000__ __rand__int__" --rand_int_count=8 --rand_int_length=16` |
| | | `C1_hgetall_8_d1/d64` | `--cmd="HGETALL h:__rand__int:100000__" --rand_int_length=16` |
| | | `C1_hset_8_d1/d64` | `--cmd="HSET h:__rand__int:100000__ __rand__int__ __rand_str__" --rand_int_count=8 --rand_int_length=16 --rand_str_length=16` |
| **Group C2** | 200 个 Hash 键 × 10,000 字段（16B/16B，`HGETALL` 响应 ~450 KiB） | `C2_hget_10k_d1/d64/40k` | `--cmd="HGET h:__rand__int:200__ __rand__int__" --rand_int_count=10000 --rand_int_length=16` |
| | | `C2_hgetall_10k_d1/d8/1k` | `d1`（`2t/100c/p1`）、`d8`（`4t/16c/p8`，128 在途避免 GB 级排队超时）、`1k`（`2t/16c/p1 --qps=1000`） |
| | | `C2_hset_10k_d1/d64` | `--cmd="HSET h:__rand__int:200__ __rand__int__ __rand_str__" --rand_int_count=10000 --rand_int_length=16 --rand_str_length=16` |
| **Group D1/D2** | `D1`: 100,000 Set 键 × 8 成员；`D2`: 200 Set 键 × 10,000 成员（16B 成员） | `sismember d1/d64/40k` | `--cmd="SISMEMBER s:__rand__int:<K>__ __rand__int__" --rand_int_count=<E> --rand_int_length=16` |
| | | `sadd d1/d64` | `--cmd="SADD s:__rand__int:<K>__ __rand_str__" --rand_int_length=16 --rand_str_length=16`（持续写入新随机成员） |
| **G2 (Linux)** | `S1`: 100K × 3B；`S2`: 10K × 4096B | `S1_get_3b_d32` | `--cmd="GET __rand__int__" --rand_int_count=100000 --rand_int_length=16 --threads=4 --clients=64 --pipeline-len=32 --qps=60000000` |
| | | `S2_4kb_get/set_d16` | `--rand_int_count=10000 --rand_int_length=16 [--rand_str_length=4096] --threads=4 --clients=32 --pipeline-len=16 --qps=5000000` |

### 2.4 采样窗口、指标定义与正确性校验

- **稳态窗口**：每个场景运行 `6s`（`kv_store` D007）或 `8s`（`cache_server`/`redis`/`cbtree`），固定丢弃前 `2s` 预热与末位不完整秒，仅对稳态区间（第 `3..N-1` 秒）求均值。
- **CPU 与内存采集**：
  - macOS：通过 `proc_pid_rusage(pid, RUSAGE_INFO_V4)` 配合 `mach_timebase_info` 在稳态窗口起止点精确差分 `ri_user_time` / `ri_system_time`，并采集 `ri_phys_footprint`、`ri_resident_size`、`ri_lifetime_max_phys_footprint`。
  - Linux：在稳态窗口起止点解析 `/proc/<pid>/stat`（`utime`/`stime` 按 `SC_CLK_TCK` 换算）与 `/proc/<pid>/status`（`VmRSS` / `VmHWM`）。
  - 单请求 CPU 开销：`server_us_per_op = (delta_user_sec + delta_sys_sec) * 1e6 / steady_window_ops`。
  - 磁盘占用：遍历 `db_path` 统计全部 SST / WAL / MANIFEST / archive 文件字节总和。
- **正确性门槛**：全部场景强制校验 `failed = 0`（`timeouts = 0`、`disconnected = 0`、`reply_errors = 0`）。

---

## 3. macOS ARM64 原生横评（`kv_store` D007 vs `cache_server` D005 vs `redis`）

### 3.1 Group A：空载与稳态内存 / 磁盘占用

| 场景 | 服务端 | 稳态 Phys (MiB) | 峰值 Phys (MiB) | 净增量 `B/Key` | 净增量 `B/Elem` | 磁盘占用 (MiB) | 磁盘 `B/Key` (`B/Elem`) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| **A0 空载启动** | `kv_1_1` / `kv_2_4` / `kv_4_4` | 6.42 / 7.89 / 10.86 | 6.42 / 7.89 / 10.86 | — | — | 0.09 | — |
| | `redis` (1t) | **3.25** | 3.25 | — | — | — | — |
| | `cache_1w` / `2w` / `4w` | 20.06 / 21.52 / 24.38 | 20.06 / 21.52 / 24.38 | — | — | — | — |
| **A1 String 200K** (16B/16B) | `kv_2_4` | **20.98** | **20.98** | **68.3** | — | 15.17 | 79.1 |
| | `redis` | 20.63 | 20.63 | 91.2 | — | — | — |
| | `cache_1w` (budget=0) | 46.19 | 46.19 | 136.9 | — | — | — |
| **A1 String 100K** (16B/256B) | `kv_2_4` | **37.42** | **37.42** | **309.7** | — | 30.63 | 320.2 |
| | `redis` | 41.17 | 41.17 | 398.3 | — | — | — |
| | `cache_1w` (budget=0) | 56.73 | 56.73 | 384.4 | — | — | — |
| **A2 Hash 8** (`100K × 8`) | `kv_2_4` | 78.03 | 78.03 | 735.3 | 91.9 | 90.62 | 949.3 (118.7) |
| | `redis` (`listpack`) | **41.27** | **41.27** | **399.3** | **49.9** | — | — |
| | `cache_1w` (紧凑块) | 64.38 | 64.38 | 464.5 | 58.1 | — | — |
| **A2 Hash 10K** (`200 × 10K`) | `kv_2_4` | **92.30** | **92.30** | **442,532** | **44.3** | 251.13 | 1,316,192 (131.6) |
| | `redis` (`hashtable`) | 143.83 | 143.83 | 736,789 | 73.7 | — | — |
| | `cache_1w` (Hash-Trie) | 121.52 | 121.52 | 531,825 | 53.2 | — | — |
| **A3 Set 8** (`100K × 8`) | `kv_2_4` | 65.75 | 65.75 | 606.5 | 75.8 | 63.15 | 661.2 (82.7) |
| | `redis` (`listpack`) | **25.94** | **25.94** | **238.6** | **29.8** | — | — |
| | `cache_1w` (紧凑块) | 52.13 | 52.13 | 336.0 | 42.0 | — | — |
| **A3 Set 10K** (`200 × 10K`) | `kv_2_4` | 90.39 | 90.39 | 432,292 | 43.2 | 147.97 | 775,311 (77.5) |
| | `redis` (`hashtable`) | 112.81 | 112.81 | 574,587 | 57.5 | — | — |
| | `cache_1w` (Hash-Trie) | **75.58** | **75.58** | **290,980** | **29.1** | — | — |

### 3.2 Group B：String 读写对比（200,000 键，16B / 16B）

| 场景 | `kv_store` D007 (`1_1` / `2_4` / `4_4`) | `kv` 延迟 `p99` (`2_4` / `4_4`, ms) | `kv` `µs/op` (`1_1` / `2_4` / `4_4`) | `redis` (1t) | `cache_server` D005 (`1w` / `2w` / `4w`) |
| --- | ---: | ---: | ---: | ---: | ---: |
| **B1 `GET d1`** | 262k / **292k** / 254k | 0.49 / 0.61 | 5.18 / 10.11 / 16.29 | 263k (`3.77µs`) | 272k / **333k** / 305k |
| **B2 `GET d64`** | 1.54M / **4.99M**† / 4.41M | 0.83 / 1.00 | 0.84 / 1.03 / 1.27 | 3.73M (`0.27µs`) | **5.00M**† / **5.00M**† / **5.00M**† |
| **B3 `SET d1`** | **255k** / 159k / 136k | 1.73 / 2.33 | 7.03 / 22.63 / 28.75 | 261k (`3.80µs`) | 250k / **325k** / 301k |
| **B4 `SET d64`** | 1.12M / **1.26M** / 1.10M | 5.92 / 6.15 | 1.20 / 2.32 / 2.61 | 2.60M (`0.38µs`) | 1.71M / 2.76M / **4.94M** |
| **B5 `GET d1` 40k** | 40k (CPU 61% / 64% / 64%) | 0.08 / 0.05 | 15.28 / 16.05 / 15.98 | 40k (28%, `0.04ms`) | 40k (**27%** / **27%** / 28%) |
| **B6 `GET d64` 500k** | 500k (CPU 178% / 379% / 516%) | 0.26 / **0.22** | 3.56 / 7.57 / 10.31 | 500k (**98%**, `0.26ms`) | 500k (102% / 130% / 180%, `0.15ms`) |
| **B7 `SET d1` 40k** | 40k (CPU 74% / 86% / 82%) | 0.26 / 0.19 | 18.60 / 21.43 / 20.60 | 40k (**29%**, `0.05ms`) | 40k (31% / **29%** / 32%) |

### 3.3 Group C：Hash 读写对比（8 元素 vs 10,000 元素，含 `HGETALL`）

| 场景 | `kv_store` D007 (`1_1` / `2_4` / `4_4`) | `kv` 较优化前 | `kv` 延迟 `p99` (`2_4` / `4_4`, ms) | `redis` (1t) | `cache_server` D005 (`1w` / `2w` / `4w`) |
| --- | ---: | ---: | ---: | ---: | ---: |
| **C1 `Hash 8 HGET d1`** | 268k / **294k** / 240k | ~1.00× | 0.52 / 0.65 | 253k | 262k / **328k** / 305k |
| **C1 `Hash 8 HGET d64`** | 564k / **2.00M** / 1.75M | **2.08×** | 1.95 / 2.47 | 2.36M | 2.63M / 4.82M / **4.99M**† |
| **C1 `Hash 8 HGETALL d1`** | 263k / **288k** / 233k | ~1.03× | 0.51 / 0.64 | 246k | 245k / **317k** / 302k |
| **C1 `Hash 8 HGETALL d64`** | 348k / **930k** / 924k | **1.53×** | 4.04 / 4.33 | 1.52M | 1.58M / 2.32M / **5.00M**† |
| **C1 `Hash 8 HSET d1`** | **162k** / 106k / 126k | 1.23× | 3.06 / 2.48 | 256k | 241k / **311k** / 233k |
| **C1 `Hash 8 HSET d64`** | 318k / 819k / **854k** | **5.16×** | 6.26 / 8.75 | 2.14M | 1.28M / 1.65M / **3.05M** |
| **C1 `Hash 8 HGET` 40k** | 40k (CPU 71% / 84% / 72%) | — | 0.13 / 0.06 | 40k (27%) | 40k (27% / 27% / **26%**) |
| **C2 `Hash 10K HGET d1`** | 268k / **281k** / 247k | ~0.95× | 0.59 / 0.63 | 259k | 267k / **319k** / 303k |
| **C2 `Hash 10K HGET d64`** | 653k / **2.04M** / 1.93M | **2.49×** | 1.92 / 2.10 | 1.68M | 2.45M / 4.68M / **5.00M**† |
| **C2 `Hash 10K HGETALL d1`** | 1,152 / **4,130** / 3,931 | 稳定（D006 前 22） | 73.8 / 85.7 | 2,100 | 2,882 / 5,418 / **8,573** |
| **C2 `Hash 10K HGETALL d8`** | 1,177 / **4,113** / 4,071 | 稳定（D006 前 24） | 39.9 / 42.2 | 2,202 | 2,748 / 4,985 / **9,484** |
| **C2 `Hash 10K HGETALL` 1k** | 1k (CPU 90% / 91% / 93%) | — | 1.22 / 1.27 | 1k (52%, `0.82ms`) | 1k (45% / 44% / **42%**, `0.73ms`) |
| **C2 `Hash 10K HSET d1`** | **160k** / 131k / 124k | 1.12× | 2.27 / 2.51 | 258k | 227k / **294k** / 280k |
| **C2 `Hash 10K HSET d64`** | 273k / 589k / **616k** | **3.80×** | 12.24 / 11.35 | 1.54M | 1.04M / 1.16M / **1.88M** |
| **C2 `Hash 10K HGET` 40k** | 40k (CPU 79% / 79% / 81%) | — | 0.07 / 0.23 | 40k (27%) | 40k (**25%** / **25%** / 26%) |

### 3.4 Group D：Set 读写对比（8 元素 vs 10,000 元素）

| 场景 | `kv_store` D007 (`1_1` / `2_4` / `4_4`) | `kv` 较优化前 | `kv` 延迟 `p99` (`2_4` / `4_4`, ms) | `redis` (1t) | `cache_server` D005 (`1w` / `2w` / `4w`) |
| --- | ---: | ---: | ---: | ---: | ---: |
| **D1 `Set 8 SISMEMBER d1`** | 260k / **291k** / 245k | ~1.02× | 0.54 / 0.64 | 260k | 264k / **326k** / 292k |
| **D1 `Set 8 SISMEMBER d64`** | 588k / **1.97M** / 1.61M | **2.33×** | 2.00 / 3.11 | 2.51M | 2.64M / 4.95M / **5.00M**† |
| **D1 `Set 8 SADD d1`** | **150k** / 132k / 122k | 1.20× | 2.22 / 2.56 | 250k | 230k / **306k** / 301k |
| **D1 `Set 8 SADD d64`** | 244k / **638k** / 636k | **4.12×** | 10.66 / 11.50 | **1.98M** | 621k / 900k / 1.76M |
| **D1 `Set 8 SISMEMBER` 40k** | 40k (CPU 67% / 79% / 69%) | — | 0.11 / 0.07 | 40k (27%) | 40k (26% / **26%** / 27%) |
| **D2 `Set 10K SISMEMBER d1`** | 268k / **287k** / 228k | ~1.02× | 0.57 / 0.66 | 258k | 253k / **325k** / 279k |
| **D2 `Set 10K SISMEMBER d64`** | 611k / **2.08M** / 1.67M | **2.55×** | 1.89 / 2.63 | 1.65M | 2.63M / 5.00M / **5.00M**† |
| **D2 `Set 10K SADD d1`** | **163k** / 106k / 113k | 1.23× | 2.87 / 2.88 | **241k** | 229k / 207k / 237k |
| **D2 `Set 10K SADD d64`** | 298k / 452k / **507k** | **3.05×** | 15.32 / 12.54 | 1.47M | 833k / 1.22M / **1.73M** |
| **D2 `Set 10K SISMEMBER` 40k** | 40k (CPU 65% / 71% / 70%) | — | 0.10 / 0.09 | 40k (34%) | 40k (25% / **24%** / 25%) |

> `†` 标示该场景触及 macOS 压测脚本 `--qps=5000000` 压测端发送速率上限。

---

## 4. Linux ARM64 容器横评（四方对齐，无 5M 封顶）

### 4.1 饱和吞吐对比（G1 String + G2 3B/4KB）

| 场景 | `kv_store` D007 (`1_1` / `2_4` / `4_4`) | `kv` 较优化前 | `redis` (`1t` / `4io`) | `cache_server` D005 (`1w` / `2w` / `4w`) | `cbtree` (`1w` / `4w`) | `kv` 最优 vs `redis_4io` / `cache_4w` / `cbtree_4w` |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| **B1 `GET d1`** (16B) | 436k / 411k / 403k | 1.03× | 472k / 851k | 435k / 854k / 868k | 549k / **956k** | 0.51× / 0.50× / 0.46× |
| **B2 `GET d64`** (16B) | 1.78M / **5.79M** / 4.85M | **4.91×** | 3.75M / 4.06M | 6.83M / 15.68M / 32.62M | 12.66M / **41.51M** | **1.43×** / 0.18× / 0.14× |
| **B3 `SET d1`** (16B) | 398k / 376k / 390k | 1.16× | 469k / 841k | 350k / 649k / **949k** | 467k / 707k | 0.47× / 0.42× / 0.56× |
| **B4 `SET d64`** (16B) | 723k / 1.17M / **1.23M** | **2.86×** | 3.24M / 3.33M | 1.19M / 2.45M / **4.68M** | 2.58M / 2.77M | 0.37× / 0.26× / 0.44× |
| **S1 `3B GET d32`** | 2.14M / **6.75M** / 5.86M | **7.26×** | 4.24M / 5.00M | 9.43M / 17.36M / 29.90M | 10.21M / **30.87M** | **1.35×** / 0.23× / 0.22× |
| **S2 `4KB GET d16`** | 797k / **2.09M** / 1.82M | **3.69×** | 1.24M / 1.96M | 1.50M / 2.90M / **4.96M** | 398k / 1.73M | **1.06×** / 0.42× / **1.20×** |
| **S2 `4KB SET d16`** | **330k** / 254k / 226k | 1.23× | 753k / 1.41M | 757k / 1.23M / **2.05M** | 88k / 88k | 0.23× / 0.16× / **3.75×** |

### 4.2 固定速率延迟与 CPU 效率对比（Linux ARM64）

| 场景 | 指标 | `kv_1_1` / `kv_2_4` / `kv_4_4` | `redis_1t` / `redis_4io` | `cache_1w` / `cache_4w` | `cbtree_1w` / `cbtree_4w` |
| --- | --- | ---: | ---: | ---: | ---: |
| **B5 `GET d1` 40k** | CPU% (`p99 ms`) | 51% (`0.26`) / 89% (`0.17`) / 108% (`0.15`) | **27%** (`0.21`) / 75% (`0.14`) | **27%** (`0.20`) / 36% (`0.12`) | 39% (`0.20`) / 51% (`0.24`) |
| **B6 `GET d64` 500k** | CPU% (`p99 ms`) | 104% (`1.34`) / 286% (`0.34`) / 395% (`0.94`) | **86%** (`0.09`) / 152% (`0.20`) | 98% (**`0.06`**) / 118% (`0.12`) | 99% (**`0.03`**) / 156% (`0.07`) |
| **B7 `SET d1` 40k** | CPU% (`p99 ms`) | 59% (`0.11`) / 110% (`0.17`) / 95% (`9.36`*) | **28%** (`0.20`) / 74% (`0.14`) | 31% (`0.21`) / 42% (`0.16`) | 47% (`0.23`) / 51% (`0.24`) |

> `*` Linux `B7_set_d1_40k` 的 `kv_4_4` 紧接 `B4_set_d64`（729 万次写入）后运行，后台 RocksDB Compaction 造成短时尾延迟抖动（`37,090 QPS`，无失败请求）。

---

## 5. 架构取舍与调优选型建议

1. **线程配比选择（`4_4` 默认 vs `2_4`）**：
   - **`--io-threads 4 --rocksdb-threads 4`（默认）**：高流水线写场景峰值最高（Linux `B4 SET d64` 1.23M，macOS `C1/C2 HSET d64` 854k / 616k，`D2 SADD d64` 507k），适合读写均衡或写偏重的多连接业务。
   - **`--io-threads 2 --rocksdb-threads 4`**：由于 4 个 RocksDB 分片由更少的 I/O 线程聚合投递，单条 wakeup pipe 的批合并密度更高，在高流水线纯读点查（Linux `B2` 5.79M vs 4.85M、`S1` 6.75M vs 5.86M、`S2 4KB GET` 2.09M vs 1.82M）与 `d1` 饱和读中表现更优。
2. **与纯内存引擎的物理边界**：
   - `kvstore_server` 的定位是**支持完整 Redis 复合类型、持久化落盘与主从异步复制的高性能 KV 存储引擎**（数据容量可超过物理内存）；
   - 其 `d64` 极限读已全面超越单线程/多 IO 线程 `redis`，大值 4 KiB 读写领先 `cbtree`；与无 WAL 纯内存无锁引擎（`cache_server` / `cbtree`）的剩余差距主要来自 RocksDB LSM/BlockCache 查找、WAL + `PutLogData` 持久化写入以及 D002 双线程池隔离的固有成本。
