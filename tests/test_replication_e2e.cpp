#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "replication/replication_manager.h"
#include "runtime/shard_executor.h"
#include "server/server.h"
#include "storage/storage_engine.h"
#include "tcp_resp_client.h"
#include "test_util.h"

using namespace kvstore::replication;
using namespace kvstore::runtime;
using namespace kvstore::server;
using namespace kvstore::storage;
using kvstore::test::TcpRespClient;

namespace {

// Extracts payload from a RESP2 bulk string ($<len>\r\n<payload>\r\n).
std::string UnwrapBulk(const std::string& resp) {
  if (resp.size() < 5 || resp[0] != '$') return {};
  size_t crlf = resp.find("\r\n");
  if (crlf == std::string::npos) return {};
  long long len = std::stoll(resp.substr(1, crlf - 1));
  if (len < 0 || crlf + 2 + static_cast<size_t>(len) > resp.size()) return {};
  return resp.substr(crlf + 2, static_cast<size_t>(len));
}

std::string ExtractInfoField(const std::string& info_body, const std::string& key) {
  const std::string prefix = key + ":";
  size_t pos = info_body.find(prefix);
  if (pos == std::string::npos) return {};
  pos += prefix.size();
  size_t end = info_body.find_first_of("\r\n", pos);
  return (end == std::string::npos) ? info_body.substr(pos) : info_body.substr(pos, end - pos);
}

bool WaitUntil(const std::function<bool()>& pred, int timeout_ms = 5000) {
  auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
  while (std::chrono::steady_clock::now() < deadline) {
    if (pred()) return true;
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
  }
  return pred();
}

struct ServerNode {
  std::unique_ptr<StorageEngine> storage;
  std::unique_ptr<ShardExecutor> executor;
  std::unique_ptr<ReplicationManager> repl;
  std::unique_ptr<KvStoreServer> server;
  uint16_t port{0};

  ~ServerNode() { Stop(); }

  bool Start(const std::string& db_path, const std::string& master_host = "",
             uint16_t master_port = 0, uint64_t wal_ttl_sec = 3600, uint64_t wal_size_mb = 512) {
    StorageOptions sopts;
    sopts.db_path = db_path;
    sopts.wal_ttl_seconds = wal_ttl_sec;
    sopts.wal_size_limit_mb = wal_size_mb;
    if (!StorageEngine::Open(sopts, &storage).ok()) return false;

    constexpr size_t kIoThreads = 2;
    constexpr size_t kShards = 4;
    executor = std::make_unique<ShardExecutor>(kShards, kIoThreads + 1);
    executor->Start();

    ReplicationConfig rcfg;
    rcfg.db_path = db_path;
    rcfg.replica_producer_id = kIoThreads;
    rcfg.initial_master_host = master_host;
    rcfg.initial_master_port = master_port;
    repl = std::make_unique<ReplicationManager>(rcfg, *storage, *executor);

    ServerConfig scfg;
    scfg.host = "127.0.0.1";
    scfg.port = 0;
    scfg.io_threads = kIoThreads;
    server = std::make_unique<KvStoreServer>(scfg, *storage, *executor, repl.get());
    std::string err;
    if (!server->Start(&err)) {
      Stop();
      return false;
    }
    port = server->BoundPort();
    repl->SetListeningPort(port);
    if (!repl->Start()) {
      Stop();
      return false;
    }
    return true;
  }

  void Stop() {
    if (server) server->Stop();
    if (repl) repl->Stop();
    if (executor) executor->Stop();
    server.reset();
    repl.reset();
    executor.reset();
    storage.reset();
    port = 0;
  }
};

bool WaitReplicaCaughtUp(uint16_t master_port, uint16_t slave_port, int timeout_ms = 5000) {
  return WaitUntil(
      [master_port, slave_port]() {
        TcpRespClient mc, sc;
        if (!mc.Connect(master_port) || !sc.Connect(slave_port)) return false;
        std::string m_info = UnwrapBulk(mc.Command({"INFO", "replication"}));
        std::string s_info = UnwrapBulk(sc.Command({"INFO", "replication"}));
        if (ExtractInfoField(s_info, "role") != "slave") return false;
        if (ExtractInfoField(s_info, "master_link_status") != "up") return false;
        if (ExtractInfoField(s_info, "master_sync_in_progress") != "0") return false;
        std::string m_off_s = ExtractInfoField(m_info, "master_repl_offset");
        std::string s_off_s = ExtractInfoField(s_info, "slave_repl_offset");
        if (m_off_s.empty() || s_off_s.empty()) return false;
        return std::stoull(s_off_s) >= std::stoull(m_off_s);
      },
      timeout_ms);
}

}  // namespace

KV_TEST(FullSyncAndIncrementalEventualConsistencyAllTypes) {
  kvstore::test::TempDir m_dir("repl_full_m");
  kvstore::test::TempDir s_dir("repl_full_s");

  ServerNode master;
  ASSERT_TRUE(master.Start(m_dir.Path()));
  TcpRespClient mc;
  ASSERT_TRUE(mc.Connect(master.port));

  // Pre-populate all 5 data structures + TTL + binary key/value before slave joins (Full Sync).
  EXPECT_EQ(mc.Command({"SET", "str1", "val1"}), "+OK\r\n");
  EXPECT_EQ(mc.Command({"SET", "str_ttl", "100", "EX", "120"}), "+OK\r\n");
  EXPECT_EQ(mc.Command({"HSET", "h1", "f1", "v1", "f2", "v2"}), ":2\r\n");
  EXPECT_EQ(mc.Command({"LPUSH", "l1", "a", "b"}), ":2\r\n");
  EXPECT_EQ(mc.Command({"SADD", "set1", "x", "y"}), ":2\r\n");
  EXPECT_EQ(mc.Command({"ZADD", "z1", "1.5", "m1", "2.5", "m2"}), ":2\r\n");

  // Start slave pointing to master.
  ServerNode slave;
  ASSERT_TRUE(slave.Start(s_dir.Path(), "127.0.0.1", master.port));
  ASSERT_TRUE(WaitReplicaCaughtUp(master.port, slave.port));

  // Verify full sync state on slave.
  TcpRespClient sc;
  ASSERT_TRUE(sc.Connect(slave.port));
  EXPECT_EQ(sc.Command({"GET", "str1"}), "$4\r\nval1\r\n");
  EXPECT_EQ(sc.Command({"GET", "str_ttl"}), "$3\r\n100\r\n");
  EXPECT_EQ(sc.Command({"HGET", "h1", "f1"}), "$2\r\nv1\r\n");
  EXPECT_EQ(sc.Command({"LRANGE", "l1", "0", "-1"}), "*2\r\n$1\r\nb\r\n$1\r\na\r\n");
  EXPECT_EQ(sc.Command({"SISMEMBER", "set1", "x"}), ":1\r\n");
  EXPECT_EQ(sc.Command({"ZRANGE", "z1", "0", "-1", "WITHSCORES"}),
            "*4\r\n$2\r\nm1\r\n$3\r\n1.5\r\n$2\r\nm2\r\n$3\r\n2.5\r\n");

  // Perform incremental mutations across all data structures on master.
  EXPECT_EQ(mc.Command({"INCRBY", "str_ttl", "25"}), ":125\r\n");
  EXPECT_EQ(mc.Command({"DEL", "str1"}), ":1\r\n");
  EXPECT_EQ(mc.Command({"SET", "inc_bin", std::string("a\0b\nc", 5)}), "+OK\r\n");
  EXPECT_EQ(mc.Command({"EXPIRE", "h1", "300"}), ":1\r\n");
  EXPECT_EQ(mc.Command({"HDEL", "h1", "f2"}), ":1\r\n");
  EXPECT_EQ(mc.Command({"RPUSH", "l1", "c"}), ":3\r\n");
  EXPECT_EQ(mc.Command({"LPOP", "l1"}), "$1\r\nb\r\n");
  EXPECT_EQ(mc.Command({"SREM", "set1", "y"}), ":1\r\n");
  EXPECT_EQ(mc.Command({"SADD", "set1", "z"}), ":1\r\n");
  EXPECT_EQ(mc.Command({"ZREM", "z1", "m1"}), ":1\r\n");
  EXPECT_EQ(mc.Command({"ZADD", "z1", "-3.5", "m0"}), ":1\r\n");

  ASSERT_TRUE(WaitReplicaCaughtUp(master.port, slave.port));

  // Verify slave matches master on every key.
  EXPECT_EQ(sc.Command({"GET", "str1"}), mc.Command({"GET", "str1"}));
  EXPECT_EQ(sc.Command({"GET", "str_ttl"}), mc.Command({"GET", "str_ttl"}));
  EXPECT_EQ(sc.Command({"GET", "inc_bin"}), mc.Command({"GET", "inc_bin"}));
  EXPECT_EQ(sc.Command({"HGETALL", "h1"}), mc.Command({"HGETALL", "h1"}));
  std::string s_ttl = sc.Command({"TTL", "h1"});
  ASSERT_TRUE(s_ttl.size() >= 4);
  EXPECT_EQ(s_ttl[0], ':');
  EXPECT_TRUE(std::stoll(s_ttl.substr(1)) > 200);
  EXPECT_EQ(sc.Command({"LRANGE", "l1", "0", "-1"}), mc.Command({"LRANGE", "l1", "0", "-1"}));
  EXPECT_EQ(sc.Command({"SMEMBERS", "set1"}), mc.Command({"SMEMBERS", "set1"}));
  EXPECT_EQ(sc.Command({"ZRANGE", "z1", "0", "-1", "WITHSCORES"}),
            mc.Command({"ZRANGE", "z1", "0", "-1", "WITHSCORES"}));
}

KV_TEST(ConcurrentNonIdempotentWritesDuringFullSyncConvergeExactly) {
  kvstore::test::TempDir m_dir("repl_conc_m");
  kvstore::test::TempDir s_dir("repl_conc_s");

  ServerNode master;
  ASSERT_TRUE(master.Start(m_dir.Path()));
  ServerNode slave;
  ASSERT_TRUE(slave.Start(s_dir.Path()));

  TcpRespClient mc;
  ASSERT_TRUE(mc.Connect(master.port));
  for (int i = 0; i < 30; ++i) {
    EXPECT_EQ(mc.Command({"SET", "seed_" + std::to_string(i), std::string(512, 'a')}), "+OK\r\n");
  }

  // Continuously execute non-idempotent commands on master while slave performs full sync.
  constexpr int kOps = 150;
  std::atomic<bool> writer_ok{true};
  std::thread w1([&]() {
    TcpRespClient c;
    if (!c.Connect(master.port)) {
      writer_ok.store(false);
      return;
    }
    for (int i = 0; i < kOps; ++i) {
      std::string r = c.Command({"INCRBY", "cnt_a", "1"});
      if (r.empty() || r[0] != ':') writer_ok.store(false);
    }
  });
  std::thread w2([&]() {
    TcpRespClient c;
    if (!c.Connect(master.port)) {
      writer_ok.store(false);
      return;
    }
    for (int i = 0; i < kOps; ++i) {
      std::string r = c.Command({"RPUSH", "seq_list", std::to_string(i)});
      if (r.empty() || r[0] != ':') writer_ok.store(false);
    }
  });

  // Trigger REPLICAOF right in the middle of active writes.
  TcpRespClient sc;
  ASSERT_TRUE(sc.Connect(slave.port));
  EXPECT_EQ(sc.Command({"REPLICAOF", "127.0.0.1", std::to_string(master.port)}), "+OK\r\n");

  w1.join();
  w2.join();
  EXPECT_TRUE(writer_ok.load());

  ASSERT_TRUE(WaitReplicaCaughtUp(master.port, slave.port, 8000));
  EXPECT_EQ(sc.Command({"GET", "cnt_a"}), mc.Command({"GET", "cnt_a"}));
  EXPECT_EQ(UnwrapBulk(sc.Command({"GET", "cnt_a"})), std::to_string(kOps));
  EXPECT_EQ(sc.Command({"LRANGE", "seq_list", "0", "-1"}),
            mc.Command({"LRANGE", "seq_list", "0", "-1"}));
}

KV_TEST(RestartSlaveResumesIncrementallyAndWalEvictionFallsBackToFullSync) {
  // Part 1: Slave crash/restart on same DB resumes incrementally without duplicating INCRBY.
  {
    kvstore::test::TempDir m_dir("repl_inc_m");
    kvstore::test::TempDir s_dir("repl_inc_s");

    ServerNode master;
    ASSERT_TRUE(master.Start(m_dir.Path()));
    TcpRespClient mc;
    ASSERT_TRUE(mc.Connect(master.port));
    EXPECT_EQ(mc.Command({"INCRBY", "c", "10"}), ":10\r\n");

    {
      ServerNode slave;
      ASSERT_TRUE(slave.Start(s_dir.Path(), "127.0.0.1", master.port));
      ASSERT_TRUE(WaitReplicaCaughtUp(master.port, slave.port));
      TcpRespClient sc;
      ASSERT_TRUE(sc.Connect(slave.port));
      EXPECT_EQ(sc.Command({"GET", "c"}), "$2\r\n10\r\n");
    }

    // Slave is now stopped. Perform 25 increments on master.
    for (int i = 0; i < 25; ++i) {
      std::string r = mc.Command({"INCRBY", "c", "1"});
      ASSERT_TRUE(!r.empty());
      EXPECT_EQ(r[0], ':');
    }

    // Restart slave on the same db_path -> must resume incrementally and reach exactly 35.
    ServerNode slave2;
    ASSERT_TRUE(slave2.Start(s_dir.Path(), "127.0.0.1", master.port));
    ASSERT_TRUE(WaitReplicaCaughtUp(master.port, slave2.port));
    TcpRespClient sc2;
    ASSERT_TRUE(sc2.Connect(slave2.port));
    EXPECT_EQ(sc2.Command({"GET", "c"}), "$2\r\n35\r\n");

    // Verify Master served reconnect via incremental CONTINUE (not a second full sync).
    std::string m_info_after_inc = UnwrapBulk(mc.Command({"INFO", "replication"}));
    EXPECT_EQ(ExtractInfoField(m_info_after_inc, "sync_full"), std::string("1"));
    EXPECT_EQ(ExtractInfoField(m_info_after_inc, "sync_partial_ok"), std::string("1"));

    // Verify ROLE output shape on both master and slave.
    std::string m_role = mc.Command({"ROLE"});
    std::string s_role = sc2.Command({"ROLE"});
    EXPECT_TRUE(m_role.find("master") != std::string::npos);
    EXPECT_TRUE(s_role.find("slave") != std::string::npos);
    EXPECT_TRUE(s_role.find("connected") != std::string::npos);
  }

  // Part 2: Master WAL eviction forces automatic fallback to FULLRESYNC and full convergence.
  {
    kvstore::test::TempDir m_dir("repl_fb_m");
    kvstore::test::TempDir s_dir("repl_fb_s");

    ServerNode master;
    ASSERT_TRUE(master.Start(m_dir.Path(), "", 0, /*wal_ttl_sec=*/0, /*wal_size_mb=*/0));
    TcpRespClient mc;
    ASSERT_TRUE(mc.Connect(master.port));
    EXPECT_EQ(mc.Command({"SET", "before_gap", "v0"}), "+OK\r\n");

    {
      ServerNode slave;
      ASSERT_TRUE(slave.Start(s_dir.Path(), "127.0.0.1", master.port));
      ASSERT_TRUE(WaitReplicaCaughtUp(master.port, slave.port));
    }

    // While slave is offline, write keys and flush master so archived WAL is purged.
    for (int i = 0; i < 40; ++i) {
      EXPECT_EQ(mc.Command({"SET", "gap_k_" + std::to_string(i), std::string(1024, 'g')}),
                "+OK\r\n");
    }
    ASSERT_TRUE(master.storage->FlushAll().ok());
    EXPECT_EQ(mc.Command({"SET", "after_gap", "v2"}), "+OK\r\n");
    ASSERT_TRUE(master.storage->FlushAll().ok());

    // Reconnect slave -> WAL covering old offset is gone -> must fall back to full sync and
    // converge.
    ServerNode slave2;
    ASSERT_TRUE(slave2.Start(s_dir.Path(), "127.0.0.1", master.port));
    ASSERT_TRUE(WaitReplicaCaughtUp(master.port, slave2.port, 8000));

    // Verify Master fell back to a second FULLRESYNC (sync_full == 2, sync_partial_ok == 0).
    std::string m_info_fb = UnwrapBulk(mc.Command({"INFO", "replication"}));
    EXPECT_EQ(ExtractInfoField(m_info_fb, "sync_full"), std::string("2"));
    EXPECT_EQ(ExtractInfoField(m_info_fb, "sync_partial_ok"), std::string("0"));

    TcpRespClient sc2;
    ASSERT_TRUE(sc2.Connect(slave2.port));
    EXPECT_EQ(sc2.Command({"GET", "before_gap"}), "$2\r\nv0\r\n");
    EXPECT_EQ(sc2.Command({"GET", "gap_k_0"}), mc.Command({"GET", "gap_k_0"}));
    EXPECT_EQ(sc2.Command({"GET", "gap_k_39"}), mc.Command({"GET", "gap_k_39"}));
    EXPECT_EQ(sc2.Command({"GET", "after_gap"}), "$2\r\nv2\r\n");
  }
}

KV_TEST(OneMasterMultipleSlavesReadOnlyAndPromotion) {
  kvstore::test::TempDir m_dir("repl_multi_m");
  kvstore::test::TempDir s1_dir("repl_multi_s1");
  kvstore::test::TempDir s2_dir("repl_multi_s2");

  ServerNode master;
  ASSERT_TRUE(master.Start(m_dir.Path()));
  TcpRespClient mc;
  ASSERT_TRUE(mc.Connect(master.port));
  EXPECT_EQ(mc.Command({"SET", "shared", "init"}), "+OK\r\n");

  ServerNode slave1;
  ASSERT_TRUE(slave1.Start(s1_dir.Path(), "127.0.0.1", master.port));
  ASSERT_TRUE(WaitReplicaCaughtUp(master.port, slave1.port));

  // Add second slave while master continues writing.
  ServerNode slave2;
  ASSERT_TRUE(slave2.Start(s2_dir.Path(), "127.0.0.1", master.port));
  EXPECT_EQ(mc.Command({"HSET", "mh", "a", "1", "b", "2"}), ":2\r\n");
  EXPECT_EQ(mc.Command({"INCRBY", "mcnt", "7"}), ":7\r\n");

  ASSERT_TRUE(WaitReplicaCaughtUp(master.port, slave1.port));
  ASSERT_TRUE(WaitReplicaCaughtUp(master.port, slave2.port));

  // Master INFO replication must report 2 connected slaves.
  ASSERT_TRUE(WaitUntil([&]() {
    std::string info = UnwrapBulk(mc.Command({"INFO", "replication"}));
    return ExtractInfoField(info, "connected_slaves") == "2";
  }));

  TcpRespClient sc1, sc2;
  ASSERT_TRUE(sc1.Connect(slave1.port));
  ASSERT_TRUE(sc2.Connect(slave2.port));
  EXPECT_EQ(sc1.Command({"GET", "mcnt"}), "$1\r\n7\r\n");
  EXPECT_EQ(sc2.Command({"GET", "mcnt"}), "$1\r\n7\r\n");
  EXPECT_EQ(sc1.Command({"HGETALL", "mh"}), mc.Command({"HGETALL", "mh"}));
  EXPECT_EQ(sc2.Command({"HGETALL", "mh"}), mc.Command({"HGETALL", "mh"}));

  // Verify read-only enforcement on replica across write commands.
  EXPECT_TRUE(sc1.Command({"SET", "ro_test", "1"}).rfind("-READONLY ", 0) == 0);
  EXPECT_TRUE(sc1.Command({"DEL", "shared"}).rfind("-READONLY ", 0) == 0);
  EXPECT_TRUE(sc1.Command({"INCRBY", "mcnt", "1"}).rfind("-READONLY ", 0) == 0);
  EXPECT_TRUE(sc1.Command({"HSET", "mh", "c", "3"}).rfind("-READONLY ", 0) == 0);
  EXPECT_TRUE(sc1.Command({"LPUSH", "rl", "x"}).rfind("-READONLY ", 0) == 0);
  EXPECT_TRUE(sc1.Command({"SADD", "rs", "x"}).rfind("-READONLY ", 0) == 0);
  EXPECT_TRUE(sc1.Command({"ZADD", "rz", "1", "x"}).rfind("-READONLY ", 0) == 0);
  EXPECT_TRUE(sc1.Command({"EXPIRE", "shared", "10"}).rfind("-READONLY ", 0) == 0);

  // Calling REPLICAOF NO ONE on an active master with connected replicas must be a safe no-op
  // (no deadlock, preserves master_replid and active replica streams).
  std::string old_master_id =
      ExtractInfoField(UnwrapBulk(mc.Command({"INFO", "replication"})), "master_replid");
  EXPECT_EQ(mc.Command({"REPLICAOF", "NO", "ONE"}), "+OK\r\n");
  EXPECT_EQ(ExtractInfoField(UnwrapBulk(mc.Command({"INFO", "replication"})), "master_replid"),
            old_master_id);
  EXPECT_EQ(mc.Command({"SET", "still_streaming", "ok"}), "+OK\r\n");
  ASSERT_TRUE(WaitReplicaCaughtUp(master.port, slave1.port));
  EXPECT_EQ(sc1.Command({"GET", "still_streaming"}), "$2\r\nok\r\n");

  // Promote slave1 to master via REPLICAOF NO ONE.
  EXPECT_EQ(sc1.Command({"REPLICAOF", "NO", "ONE"}), "+OK\r\n");
  std::string promoted_info = UnwrapBulk(sc1.Command({"INFO", "replication"}));
  EXPECT_EQ(ExtractInfoField(promoted_info, "role"), std::string("master"));
  EXPECT_NE(ExtractInfoField(promoted_info, "master_replid"), old_master_id);

  // Promoted node now accepts writes and can serve slave2 via SLAVEOF alias.
  EXPECT_EQ(sc1.Command({"SET", "after_promote", "yes"}), "+OK\r\n");
  EXPECT_EQ(sc2.Command({"SLAVEOF", "127.0.0.1", std::to_string(slave1.port)}), "+OK\r\n");
  ASSERT_TRUE(WaitReplicaCaughtUp(slave1.port, slave2.port));
  EXPECT_EQ(sc2.Command({"GET", "after_promote"}), "$3\r\nyes\r\n");
}

KV_TEST(HighThroughputIncrementalReplay) {
  kvstore::test::TempDir m_dir("repl_burst_m");
  kvstore::test::TempDir s_dir("repl_burst_s");

  ServerNode master;
  ASSERT_TRUE(master.Start(m_dir.Path()));
  ServerNode slave;
  ASSERT_TRUE(slave.Start(s_dir.Path(), "127.0.0.1", master.port));
  ASSERT_TRUE(WaitReplicaCaughtUp(master.port, slave.port));

  constexpr int kWriters = 2;
  constexpr int kBatchesPerWriter = 80;
  constexpr int kBatchSize = 64;
  constexpr int kCounterKeys = 16;

  std::atomic<bool> write_ok{true};
  std::atomic<bool> stop_reader{false};
  std::thread reader([&]() {
    TcpRespClient rc;
    if (!rc.Connect(slave.port)) return;
    int i = 0;
    while (!stop_reader.load(std::memory_order_acquire)) {
      (void)rc.Command({"GET", "cnt_" + std::to_string(i++ % kCounterKeys)});
    }
  });

  std::vector<std::thread> writers;
  writers.reserve(kWriters);
  for (int w = 0; w < kWriters; ++w) {
    writers.emplace_back([&, w]() {
      TcpRespClient wc;
      if (!wc.Connect(master.port)) {
        write_ok.store(false, std::memory_order_release);
        return;
      }
      for (int b = 0; b < kBatchesPerWriter; ++b) {
        std::string pipe;
        for (int j = 0; j < kBatchSize; ++j) {
          const int idx = (w * kBatchSize + b * kBatchSize + j) % kCounterKeys;
          pipe += TcpRespClient::EncodeCmd({"INCRBY", "cnt_" + std::to_string(idx), "1"});
        }
        if (!wc.SendRaw(pipe)) {
          write_ok.store(false, std::memory_order_release);
          return;
        }
        std::string reply;
        for (int j = 0; j < kBatchSize; ++j) {
          if (!wc.ReadReply(&reply) || reply.empty() || reply[0] != ':') {
            write_ok.store(false, std::memory_order_release);
            return;
          }
        }
      }
    });
  }
  for (auto& t : writers) t.join();
  stop_reader.store(true, std::memory_order_release);
  reader.join();
  ASSERT_TRUE(write_ok.load(std::memory_order_acquire));

  ASSERT_TRUE(WaitReplicaCaughtUp(master.port, slave.port, 10000));

  TcpRespClient mc, sc;
  ASSERT_TRUE(mc.Connect(master.port));
  ASSERT_TRUE(sc.Connect(slave.port));
  int64_t total = 0;
  for (int i = 0; i < kCounterKeys; ++i) {
    std::string k = "cnt_" + std::to_string(i);
    std::string mv = mc.Command({"GET", k});
    std::string sv = sc.Command({"GET", k});
    EXPECT_EQ(sv, mv);
    std::string val = UnwrapBulk(sv);
    ASSERT_TRUE(!val.empty());
    total += std::stoll(val);
  }
  EXPECT_EQ(total, static_cast<int64_t>(kWriters * kBatchesPerWriter * kBatchSize));
}

KV_TEST_MAIN()
