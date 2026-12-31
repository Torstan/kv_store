#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <functional>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "protocol/resp.h"
#include "replication/repl_codec.h"
#include "replication/repl_transport.h"
#include "replication/replication_manager.h"
#include "runtime/shard_executor.h"
#include "server/server.h"
#include "storage/storage_engine.h"
#include "storage/wal_op.h"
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

struct MockMasterListener {
  int listen_fd{-1};
  uint16_t port{0};

  ~MockMasterListener() { Close(); }

  bool Open() {
    listen_fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd < 0) return false;
    int reuse = 1;
    ::setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = 0;
    if (::bind(listen_fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0 ||
        ::listen(listen_fd, 8) != 0) {
      Close();
      return false;
    }
    socklen_t addr_len = sizeof(addr);
    if (::getsockname(listen_fd, reinterpret_cast<sockaddr*>(&addr), &addr_len) != 0) {
      Close();
      return false;
    }
    port = ntohs(addr.sin_port);
    return port > 0;
  }

  int AcceptOne(int timeout_ms, const std::atomic<bool>& stop) const {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    while (!stop.load(std::memory_order_acquire) && std::chrono::steady_clock::now() < deadline) {
      const int pr = PollReadable(listen_fd, 50, stop);
      if (pr < 0) return -1;
      if (pr == 0) continue;
      const int cfd = ::accept(listen_fd, nullptr, nullptr);
      if (cfd >= 0) {
        ConfigureReplicationSocket(cfd);
        return cfd;
      }
    }
    return -1;
  }

  static bool ReadPsync(int cfd, std::vector<std::string>* args_out, const std::atomic<bool>& stop,
                        int byte_timeout_ms = 3000) {
    kvstore::protocol::RespParser parser;
    kvstore::protocol::CommandArgs cmd;
    char ch = 0;
    for (int i = 0; i < 512; ++i) {
      if (!RecvExact(cfd, &ch, 1, stop, byte_timeout_ms)) return false;
      parser.Feed(std::string_view(&ch, 1));
      const auto st = parser.TryPop(&cmd);
      if (st == kvstore::protocol::ParseStatus::kOk) {
        if (args_out) *args_out = std::move(cmd.args);
        return true;
      }
      if (st == kvstore::protocol::ParseStatus::kProtocolError) return false;
    }
    return false;
  }

  void Close() {
    if (listen_fd >= 0) {
      ::close(listen_fd);
      listen_fd = -1;
    }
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

KV_TEST(ReplicaRejectsWalSequenceGapAndPartialOverlapAndResyncs) {
  kvstore::test::TempDir seed_dir("repl_seq_seed");
  kvstore::test::TempDir slave_dir("repl_seq_slave");

  CheckpointSnapshot seed_ckpt;
  std::string mock_master_id;
  {
    StorageOptions sopts;
    sopts.db_path = seed_dir.Path();
    std::unique_ptr<StorageEngine> seed_db;
    ASSERT_TRUE(StorageEngine::Open(sopts, &seed_db).ok());
    ASSERT_TRUE(seed_db->Set("seed_k", "seed_v").ok());
    ASSERT_TRUE(seed_db->CreateCheckpoint(&seed_ckpt).ok());
    mock_master_id = seed_db->ReplId();
  }
  const std::string& ckpt_dir = seed_ckpt.Dir();
  const CheckpointInfo& ckpt_info = seed_ckpt.Info();
  ASSERT_TRUE(ckpt_info.exact_seq >= 2);
  ASSERT_TRUE(!ckpt_info.files.empty());

  MockMasterListener mock_listener;
  ASSERT_TRUE(mock_listener.Open());
  const uint16_t mock_port = mock_listener.port;

  std::atomic<bool> stop_mock{false};
  std::atomic<bool> mock_ready_done{false};
  std::atomic<bool> conn1_acked_gap{false};
  std::atomic<bool> conn2_acked_overlap{false};
  std::atomic<bool> conn3_acked_dup{false};
  std::atomic<bool> conn3_acked_good{false};
  std::string conn2_psync_id;
  std::string conn2_psync_seq;
  std::string conn3_psync_id;
  std::string conn3_psync_seq;

  auto accept_one = [&](int timeout_ms) { return mock_listener.AcceptOne(timeout_ms, stop_mock); };
  auto read_psync = [&](int cfd, std::vector<std::string>* args_out) {
    return MockMasterListener::ReadPsync(cfd, args_out, stop_mock, 3000);
  };

  auto send_full_sync = [&](int cfd) -> bool {
    const std::string hdr = FormatFullResyncReply(mock_master_id, ckpt_info.exact_seq,
                                                  ckpt_info.max_version, ckpt_info.files.size());
    if (!SendAll(cfd, hdr.data(), hdr.size(), stop_mock)) return false;
    for (const auto& cf : ckpt_info.files) {
      FileHeaderFrame fh{cf.relative_name, cf.size_bytes, cf.crc32};
      if (!SendCheckpointFile(cfd, std::filesystem::path(ckpt_dir) / cf.relative_name, fh,
                              stop_mock)) {
        return false;
      }
    }
    if (!SendU64Frame(cfd, FrameType::kFullSyncEnd, ckpt_info.exact_seq, stop_mock)) return false;
    ReplFrame ack;
    return RecvReplFrame(cfd, &ack, stop_mock, 5000) && ack.type == FrameType::kAck &&
           ack.u64_value == ckpt_info.exact_seq;
  };

  auto wait_ack_or_eof = [&](int cfd, uint64_t* ack_out) -> bool {
    ReplFrame ack;
    if (!RecvReplFrame(cfd, &ack, stop_mock, 2000) || ack.type != FrameType::kAck) return false;
    *ack_out = ack.u64_value;
    return true;
  };

  std::thread mock_master([&]() {
    // Round 1: deliver a valid-CRC WalOp frame with a sequence gap (seq_start = exact_seq + 2).
    {
      int cfd = accept_one(5000);
      if (cfd < 0) return;
      std::vector<std::string> psync;
      if (!read_psync(cfd, &psync) || psync.size() < 3 || !send_full_sync(cfd)) {
        ::close(cfd);
        return;
      }
      WalOp gap_op;
      gap_op.type = WalOpType::kSet;
      gap_op.write_ts_ms = 1000;
      gap_op.key = "gap_key";
      gap_op.value = "bad_gap_val";
      std::string payload;
      EncodeWalOp(gap_op, &payload);
      if (!SendWalOpFrame(cfd, ckpt_info.exact_seq + 2, ckpt_info.exact_seq + 2, payload,
                          stop_mock)) {
        ::close(cfd);
        return;
      }
      uint64_t ack_seq = 0;
      if (wait_ack_or_eof(cfd, &ack_seq)) {
        conn1_acked_gap.store(true, std::memory_order_release);
      }
      ::close(cfd);
    }

    // Round 2: replica must reconnect requesting full sync (PSYNC ? 0), then reject partial
    // overlap (seq_start = exact_seq, seq_end = exact_seq + 1).
    {
      int cfd = accept_one(5000);
      if (cfd < 0) return;
      std::vector<std::string> psync;
      if (!read_psync(cfd, &psync) || psync.size() < 3) {
        ::close(cfd);
        return;
      }
      conn2_psync_id = psync[1];
      conn2_psync_seq = psync[2];
      if (!send_full_sync(cfd)) {
        ::close(cfd);
        return;
      }
      WalOp overlap_op;
      overlap_op.type = WalOpType::kIncrBy;
      overlap_op.write_ts_ms = 1001;
      overlap_op.key = "overlap_cnt";
      overlap_op.delta = 1;
      std::string payload;
      EncodeWalOp(overlap_op, &payload);
      if (!SendWalOpFrame(cfd, ckpt_info.exact_seq, ckpt_info.exact_seq + 1, payload, stop_mock)) {
        ::close(cfd);
        return;
      }
      uint64_t ack_seq = 0;
      if (wait_ack_or_eof(cfd, &ack_seq)) {
        conn2_acked_overlap.store(true, std::memory_order_release);
      }
      ::close(cfd);
    }

    // Round 3: replica reconnects requesting full sync (PSYNC ? 0), skips idempotent duplicate
    // (seq_end == exact_seq), and applies contiguous (exact_seq + 1, exact_seq + 1).
    {
      int cfd = accept_one(5000);
      if (cfd < 0) return;
      std::vector<std::string> psync;
      if (!read_psync(cfd, &psync) || psync.size() < 3) {
        ::close(cfd);
        return;
      }
      conn3_psync_id = psync[1];
      conn3_psync_seq = psync[2];
      if (!send_full_sync(cfd)) {
        ::close(cfd);
        return;
      }

      WalOp dup_op;
      dup_op.type = WalOpType::kIncrBy;
      dup_op.write_ts_ms = 1002;
      dup_op.key = "dup_cnt";
      dup_op.delta = 1;
      std::string dup_payload;
      EncodeWalOp(dup_op, &dup_payload);
      if (SendWalOpFrame(cfd, ckpt_info.exact_seq, ckpt_info.exact_seq, dup_payload, stop_mock)) {
        uint64_t ack_seq = 0;
        if (wait_ack_or_eof(cfd, &ack_seq) && ack_seq == ckpt_info.exact_seq) {
          conn3_acked_dup.store(true, std::memory_order_release);
        }
      }

      WalOp good_op;
      good_op.type = WalOpType::kSet;
      good_op.write_ts_ms = 1003;
      good_op.key = "good_key";
      good_op.value = "good_val";
      std::string good_payload;
      EncodeWalOp(good_op, &good_payload);
      if (SendWalOpFrame(cfd, ckpt_info.exact_seq + 1, ckpt_info.exact_seq + 1, good_payload,
                         stop_mock)) {
        uint64_t ack_seq = 0;
        if (wait_ack_or_eof(cfd, &ack_seq) && ack_seq == ckpt_info.exact_seq + 1) {
          conn3_acked_good.store(true, std::memory_order_release);
        }
      }

      mock_ready_done.store(true, std::memory_order_release);
      while (!stop_mock.load(std::memory_order_acquire)) {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
      }
      ::close(cfd);
    }
  });

  ServerNode slave;
  struct MockCleanup {
    std::atomic<bool>& stop;
    ServerNode& node;
    std::thread& th;
    MockMasterListener& listener;
    void StopNow() {
      stop.store(true, std::memory_order_release);
      node.Stop();
      if (th.joinable()) th.join();
      listener.Close();
    }
    ~MockCleanup() { StopNow(); }
  } cleanup{stop_mock, slave, mock_master, mock_listener};

  ASSERT_TRUE(slave.Start(slave_dir.Path(), "127.0.0.1", mock_port));

  bool completed =
      WaitUntil([&]() { return mock_ready_done.load(std::memory_order_acquire); }, 8000);

  TcpRespClient sc;
  ASSERT_TRUE(sc.Connect(slave.port));
  const std::string seed_reply = sc.Command({"GET", "seed_k"});
  const std::string gap_reply = sc.Command({"GET", "gap_key"});
  const std::string overlap_reply = sc.Command({"GET", "overlap_cnt"});
  const std::string dup_reply = sc.Command({"GET", "dup_cnt"});
  const std::string good_reply = sc.Command({"GET", "good_key"});
  const std::string info_body = UnwrapBulk(sc.Command({"INFO", "replication"}));

  cleanup.StopNow();

  EXPECT_TRUE(completed);
  EXPECT_FALSE(conn1_acked_gap.load(std::memory_order_acquire));
  EXPECT_EQ(conn2_psync_id, std::string("?"));
  EXPECT_EQ(conn2_psync_seq, std::string("0"));
  EXPECT_FALSE(conn2_acked_overlap.load(std::memory_order_acquire));
  EXPECT_EQ(conn3_psync_id, std::string("?"));
  EXPECT_EQ(conn3_psync_seq, std::string("0"));
  EXPECT_TRUE(conn3_acked_dup.load(std::memory_order_acquire));
  EXPECT_TRUE(conn3_acked_good.load(std::memory_order_acquire));
  EXPECT_EQ(seed_reply, std::string("$6\r\nseed_v\r\n"));
  EXPECT_EQ(gap_reply, std::string("$-1\r\n"));
  EXPECT_EQ(overlap_reply, std::string("$-1\r\n"));
  EXPECT_EQ(dup_reply, std::string("$-1\r\n"));
  EXPECT_EQ(good_reply, std::string("$8\r\ngood_val\r\n"));
  EXPECT_EQ(ExtractInfoField(info_body, "slave_repl_offset"),
            std::to_string(ckpt_info.exact_seq + 1));
}

KV_TEST(MasterFeedSessionClosesSocketImmediatelyOnExit) {
  kvstore::test::TempDir m_dir("repl_fd_close_m");
  ServerNode master;
  ASSERT_TRUE(master.Start(m_dir.Path()));

  TcpRespClient mc;
  ASSERT_TRUE(mc.Connect(master.port));
  EXPECT_EQ(mc.Command({"SET", "k", "v"}), "+OK\r\n");
  const std::string master_id =
      ExtractInfoField(UnwrapBulk(mc.Command({"INFO", "replication"})), "master_replid");
  ASSERT_TRUE(!master_id.empty());

  std::atomic<bool> cancel{false};
  int fd = ConnectTcpWithCancel("127.0.0.1", master.port, 3000, cancel);
  ASSERT_TRUE(fd >= 0);
  struct FdCloser {
    int& f;
    ~FdCloser() {
      if (f >= 0) ::close(f);
    }
  } fd_closer{fd};

  // Perform +CONTINUE PSYNC so master hands off fd to a FeedSession thread.
  const std::string psync = TcpRespClient::EncodeCmd({"PSYNC", master_id, "1", "0"});
  ASSERT_TRUE(SendAll(fd, psync.data(), psync.size(), cancel));
  std::string line;
  ASSERT_TRUE(RecvLineCrlf(fd, &line, 256, cancel, 3000));
  ASSERT_TRUE(line.rfind("+CONTINUE ", 0) == 0);

  // Send an invalid client frame byte (not kAck) so DrainSlaveAcks fails and RunFeedSession exits,
  // while master remains running with NO subsequent replica connection to trigger reaping.
  const uint8_t bad_frame_type = 0xFF;
  ASSERT_TRUE(SendAll(fd, &bad_frame_type, 1, cancel));

  // Wait until master reports connected_slaves == 0 (FeedSession thread has exited).
  ASSERT_TRUE(WaitUntil([&]() {
    return ExtractInfoField(UnwrapBulk(mc.Command({"INFO", "replication"})), "connected_slaves") ==
           "0";
  }));

  // Master must have closed its peer socket immediately upon FeedSession exit (EOF observed).
  bool peer_closed = false;
  auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(1000);
  while (std::chrono::steady_clock::now() < deadline) {
    int pr = PollReadable(fd, 50, cancel);
    if (pr < 0) {
      peer_closed = true;
      break;
    }
    if (pr == 0) continue;
    char buf[64];
    ssize_t n = ::recv(fd, buf, sizeof(buf), 0);
    if (n == 0) {
      peer_closed = true;
      break;
    }
    if (n < 0 && errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) {
      peer_closed = true;
      break;
    }
  }
  EXPECT_TRUE(peer_closed);
}

KV_TEST(ReplicaRejectsMalformedFullResyncHeadersAndReconnectsCleanly) {
  kvstore::test::TempDir slave_dir("repl_bad_hdr_slave");

  MockMasterListener mock_listener;
  ASSERT_TRUE(mock_listener.Open());

  std::atomic<bool> stop_mock{false};
  std::atomic<int> bad_rounds_served{0};
  std::atomic<bool> clean_reconnect_after_all_bad{false};
  std::string final_psync_id;
  std::string final_psync_seq;
  const std::vector<std::string> malformed_replies = {
      "+FULLRESYNC mid -1 1 0\r\n",
      "+FULLRESYNC mid 10abc 1 0\r\n",
      "+FULLRESYNC mid 1 2\r\n",
  };

  std::thread mock_master([&]() {
    for (const auto& reply : malformed_replies) {
      int cfd = mock_listener.AcceptOne(5000, stop_mock);
      if (cfd < 0) return;
      std::vector<std::string> psync;
      if (MockMasterListener::ReadPsync(cfd, &psync, stop_mock, 2000)) {
        (void)SendAll(cfd, reply.data(), reply.size(), stop_mock);
        bad_rounds_served.fetch_add(1, std::memory_order_release);
      }
      ::close(cfd);
    }

    // Wait for a 4th PSYNC reconnect to prove the replica processed and rejected the 3rd malformed
    // header as well, and still requests a fresh full sync ("?" "0").
    int cfd = mock_listener.AcceptOne(5000, stop_mock);
    if (cfd >= 0) {
      std::vector<std::string> psync;
      if (MockMasterListener::ReadPsync(cfd, &psync, stop_mock, 2000) && psync.size() >= 3) {
        final_psync_id = psync[1];
        final_psync_seq = psync[2];
        clean_reconnect_after_all_bad.store(true, std::memory_order_release);
      }
      ::close(cfd);
    }
  });

  ServerNode slave;
  struct Cleanup {
    std::atomic<bool>& stop;
    ServerNode& node;
    std::thread& th;
    MockMasterListener& listener;
    void StopNow() {
      stop.store(true, std::memory_order_release);
      node.Stop();
      if (th.joinable()) th.join();
      listener.Close();
    }
    ~Cleanup() { StopNow(); }
  } cleanup{stop_mock, slave, mock_master, mock_listener};

  ASSERT_TRUE(slave.Start(slave_dir.Path(), "127.0.0.1", mock_listener.port));
  ASSERT_TRUE(
      WaitUntil([&]() { return clean_reconnect_after_all_bad.load(std::memory_order_acquire); }));

  TcpRespClient sc;
  ASSERT_TRUE(sc.Connect(slave.port));
  const std::string info = UnwrapBulk(sc.Command({"INFO", "replication"}));
  cleanup.StopNow();

  EXPECT_EQ(bad_rounds_served.load(std::memory_order_acquire),
            static_cast<int>(malformed_replies.size()));
  EXPECT_EQ(final_psync_id, std::string("?"));
  EXPECT_EQ(final_psync_seq, std::string("0"));
  EXPECT_EQ(ExtractInfoField(info, "master_link_status"), std::string("down"));
  EXPECT_EQ(ExtractInfoField(info, "master_sync_in_progress"), std::string("0"));
  EXPECT_EQ(ExtractInfoField(info, "slave_repl_offset"), std::string("0"));
}

KV_TEST(FullSyncSucceedsWithTrailingSlashDbPaths) {
  kvstore::test::TempDir m_dir("repl_slash_m");
  kvstore::test::TempDir s_dir("repl_slash_s");

  const std::string master_db_path = m_dir.Path() + "///";
  const std::string slave_db_path = s_dir.Path() + "/";

  ServerNode master;
  ASSERT_TRUE(master.Start(master_db_path));
  TcpRespClient mc;
  ASSERT_TRUE(mc.Connect(master.port));
  EXPECT_EQ(mc.Command({"SET", "slash_k", "slash_v"}), "+OK\r\n");

  ServerNode slave;
  ASSERT_TRUE(slave.Start(slave_db_path, "127.0.0.1", master.port));
  ASSERT_TRUE(WaitReplicaCaughtUp(master.port, slave.port, 2500));

  TcpRespClient sc;
  ASSERT_TRUE(sc.Connect(slave.port));
  EXPECT_EQ(sc.Command({"GET", "slash_k"}), "$7\r\nslash_v\r\n");

  // Verify no transient .checkpoints or .staging_* directory was created inside live DB dirs.
  EXPECT_FALSE(std::filesystem::exists(m_dir.Path() + "/.checkpoints"));
  EXPECT_FALSE(std::filesystem::exists(s_dir.Path() + "/.staging_1"));
}

KV_TEST(ReplicationStartFailsClosedWhenShardExecutorProducerSlotsExhausted) {
  kvstore::test::TempDir dir("repl_no_slot");
  StorageOptions sopts;
  sopts.db_path = dir.Path();
  std::unique_ptr<StorageEngine> storage;
  ASSERT_TRUE(StorageEngine::Open(sopts, &storage).ok());

  constexpr size_t kIoThreads = 2;
  // Intentionally allocate only `kIoThreads` producer slots (forgetting the +1 slot for
  // ReplicationManager): KvStoreServer consumes all slots and ReplicationManager::Start() must fail
  // cleanly instead of silently sharing slot 0 with IoWorker 0.
  ShardExecutor executor(/*shard_count=*/2, /*max_producers=*/kIoThreads);
  executor.Start();

  ReplicationConfig rcfg;
  ReplicationManager repl(rcfg, *storage, executor);

  ServerConfig scfg;
  scfg.host = "127.0.0.1";
  scfg.port = 0;
  scfg.io_threads = kIoThreads;
  KvStoreServer server(scfg, *storage, executor, &repl);
  std::string err;
  ASSERT_TRUE(server.Start(&err));
  repl.SetListeningPort(server.BoundPort());
  EXPECT_FALSE(repl.Start());

  // Stopping the server returns its producer slots so ReplicationManager can subsequently start.
  server.Stop();
  EXPECT_TRUE(repl.Start());
  repl.Stop();
  executor.Stop();
}

KV_TEST_MAIN()
