#include <atomic>
#include <chrono>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "runtime/shard_executor.h"
#include "server/server.h"
#include "storage/storage_engine.h"
#include "tcp_resp_client.h"
#include "test_util.h"

using namespace kvstore::runtime;
using namespace kvstore::server;
using namespace kvstore::storage;
using kvstore::test::TcpRespClient;

KV_TEST(EndToEndAllCommandsPipelineConcurrencyAndRestartPersistence) {
  kvstore::test::TempDir dir("kv_e2e");

  // Phase 1: Start server, run all 26 commands, pipelining, fragmented writes, and concurrency.
  {
    StorageOptions sopts;
    sopts.db_path = dir.Path();
    std::unique_ptr<StorageEngine> storage;
    ASSERT_TRUE(StorageEngine::Open(sopts, &storage).ok());

    ShardExecutor executor(/*shard_count=*/4, /*max_producers=*/2);
    executor.Start();

    ServerConfig cfg;
    cfg.host = "127.0.0.1";
    cfg.port = 0;  // Ephemeral port.
    cfg.io_threads = 2;
    KvStoreServer server(cfg, *storage, executor);
    std::string err;
    ASSERT_TRUE(server.Start(&err));
    const uint16_t port = server.BoundPort();
    ASSERT_TRUE(port > 0);

    TcpRespClient cli;
    ASSERT_TRUE(cli.Connect(port));

    // Generic & String.
    EXPECT_EQ(cli.Command({"PING"}), "+PONG\r\n");
    EXPECT_EQ(cli.Command({"PING", "hello"}), "$5\r\nhello\r\n");
    EXPECT_EQ(cli.Command({"SET", "s1", "val1"}), "+OK\r\n");
    EXPECT_EQ(cli.Command({"GET", "s1"}), "$4\r\nval1\r\n");
    EXPECT_EQ(cli.Command({"SET", "num", "10", "EX", "60"}), "+OK\r\n");
    EXPECT_EQ(cli.Command({"INCRBY", "num", "5"}), ":15\r\n");
    EXPECT_EQ(cli.Command({"MGET", "s1", "num", "nope"}),
              "*3\r\n$4\r\nval1\r\n$2\r\n15\r\n$-1\r\n");
    EXPECT_EQ(cli.Command({"TYPE", "s1"}), "+string\r\n");
    EXPECT_EQ(cli.Command({"EXISTS", "s1", "nope"}), ":1\r\n");
    EXPECT_EQ(cli.Command({"EXPIRE", "s1", "120"}), ":1\r\n");
    std::string ttl_reply = cli.Command({"TTL", "s1"});
    ASSERT_TRUE(ttl_reply.size() >= 4);
    ASSERT_TRUE(ttl_reply[0] == ':');
    ASSERT_TRUE(ttl_reply.substr(ttl_reply.size() - 2) == "\r\n");
    const long long ttl_val = std::stoll(ttl_reply.substr(1, ttl_reply.size() - 3));
    EXPECT_GE(ttl_val, 100LL);

    // Hash.
    EXPECT_EQ(cli.Command({"HSET", "h1", "f1", "v1", "f2", "v2"}), ":2\r\n");
    EXPECT_EQ(cli.Command({"HGET", "h1", "f1"}), "$2\r\nv1\r\n");
    EXPECT_EQ(cli.Command({"HDEL", "h1", "f2"}), ":1\r\n");
    EXPECT_EQ(cli.Command({"HGETALL", "h1"}), "*2\r\n$2\r\nf1\r\n$2\r\nv1\r\n");

    // List.
    EXPECT_EQ(cli.Command({"LPUSH", "l1", "a", "b"}), ":2\r\n");
    EXPECT_EQ(cli.Command({"RPUSH", "l1", "c"}), ":3\r\n");
    EXPECT_EQ(cli.Command({"LRANGE", "l1", "0", "-1"}), "*3\r\n$1\r\nb\r\n$1\r\na\r\n$1\r\nc\r\n");
    EXPECT_EQ(cli.Command({"LPOP", "l1"}), "$1\r\nb\r\n");

    // Set.
    EXPECT_EQ(cli.Command({"SADD", "set1", "x", "y", "x"}), ":2\r\n");
    EXPECT_EQ(cli.Command({"SISMEMBER", "set1", "x"}), ":1\r\n");
    EXPECT_EQ(cli.Command({"SREM", "set1", "y"}), ":1\r\n");
    EXPECT_EQ(cli.Command({"SMEMBERS", "set1"}), "*1\r\n$1\r\nx\r\n");

    // ZSet.
    EXPECT_EQ(cli.Command({"ZADD", "z1", "2.5", "m2", "1", "m1"}), ":2\r\n");
    EXPECT_EQ(cli.Command({"ZSCORE", "z1", "m2"}), "$3\r\n2.5\r\n");
    EXPECT_EQ(cli.Command({"ZRANGE", "z1", "0", "-1", "WITHSCORES"}),
              "*4\r\n$2\r\nm1\r\n$1\r\n1\r\n$2\r\nm2\r\n$3\r\n2.5\r\n");
    EXPECT_EQ(cli.Command({"ZREM", "z1", "m1"}), ":1\r\n");

    // DEL.
    EXPECT_EQ(cli.Command({"SET", "to_del", "x"}), "+OK\r\n");
    EXPECT_EQ(cli.Command({"DEL", "to_del", "missing"}), ":1\r\n");

    // Pipelined + fragmented TCP send.
    std::string pipe_wire = TcpRespClient::EncodeCmd({"SET", "p1", "one"}) +
                            TcpRespClient::EncodeCmd({"SET", "p2", "two"}) +
                            TcpRespClient::EncodeCmd({"MGET", "p1", "p2"});
    ASSERT_TRUE(cli.SendRaw(pipe_wire.substr(0, 7)));
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    ASSERT_TRUE(cli.SendRaw(pipe_wire.substr(7)));
    std::string r1, r2, r3;
    ASSERT_TRUE(cli.ReadReply(&r1));
    ASSERT_TRUE(cli.ReadReply(&r2));
    ASSERT_TRUE(cli.ReadReply(&r3));
    EXPECT_EQ(r1, "+OK\r\n");
    EXPECT_EQ(r2, "+OK\r\n");
    EXPECT_EQ(r3, "*2\r\n$3\r\none\r\n$3\r\ntwo\r\n");

    // Multi-client concurrency against shared counter key.
    constexpr int kClients = 6;
    constexpr int kIncrPerClient = 50;
    std::atomic<bool> all_ok{true};
    std::vector<std::thread> clients;
    clients.reserve(kClients);
    for (int c = 0; c < kClients; ++c) {
      clients.emplace_back([&, port]() {
        TcpRespClient cc;
        if (!cc.Connect(port)) {
          all_ok.store(false);
          return;
        }
        for (int i = 0; i < kIncrPerClient; ++i) {
          std::string rep = cc.Command({"INCRBY", "shared_cnt", "1"});
          if (rep.empty() || rep[0] != ':') {
            all_ok.store(false);
            return;
          }
        }
      });
    }
    for (auto& t : clients) t.join();
    EXPECT_TRUE(all_ok.load());
    EXPECT_EQ(cli.Command({"GET", "shared_cnt"}),
              "$3\r\n" + std::to_string(kClients * kIncrPerClient) + "\r\n");

    // Verify CRLF in unknown command name does not corrupt RESP framing on the connection.
    std::string bad_cmd_reply = cli.Command({"BAD\r\nCMD"});
    EXPECT_TRUE(bad_cmd_reply.rfind("-ERR ", 0) == 0);
    EXPECT_EQ(cli.Command({"PING"}), "+PONG\r\n");

    // Leave an idle active client open across server.Stop() to exercise live FdWatcher
    // cancellation.
    TcpRespClient idle_cli;
    ASSERT_TRUE(idle_cli.Connect(port));
    EXPECT_EQ(idle_cli.Command({"PING"}), "+PONG\r\n");

    cli.Close();
    server.Stop();
    idle_cli.Close();
    executor.Stop();
  }

  // Phase 2: Restart server on the same RocksDB directory and verify persistence.
  {
    StorageOptions sopts;
    sopts.db_path = dir.Path();
    std::unique_ptr<StorageEngine> storage;
    ASSERT_TRUE(StorageEngine::Open(sopts, &storage).ok());

    ShardExecutor executor(2, 2);
    executor.Start();

    ServerConfig cfg;
    cfg.host = "127.0.0.1";
    cfg.port = 0;
    cfg.io_threads = 2;
    KvStoreServer server(cfg, *storage, executor);
    ASSERT_TRUE(server.Start());

    TcpRespClient cli;
    ASSERT_TRUE(cli.Connect(server.BoundPort()));
    EXPECT_EQ(cli.Command({"GET", "s1"}), "$4\r\nval1\r\n");
    EXPECT_EQ(cli.Command({"HGET", "h1", "f1"}), "$2\r\nv1\r\n");
    EXPECT_EQ(cli.Command({"LRANGE", "l1", "0", "-1"}), "*2\r\n$1\r\na\r\n$1\r\nc\r\n");
    EXPECT_EQ(cli.Command({"SMEMBERS", "set1"}), "*1\r\n$1\r\nx\r\n");
    EXPECT_EQ(cli.Command({"ZSCORE", "z1", "m2"}), "$3\r\n2.5\r\n");

    cli.Close();
    server.Stop();
    executor.Stop();
  }
}

KV_TEST(DeepPipelineCrossShardParallelismAndSameKeyOrdering) {
  kvstore::test::TempDir dir("kv_pipe_e2e");
  StorageOptions sopts;
  sopts.db_path = dir.Path();
  std::unique_ptr<StorageEngine> storage;
  ASSERT_TRUE(StorageEngine::Open(sopts, &storage).ok());

  ShardExecutor executor(4, 2);
  executor.Start();

  ServerConfig cfg;
  cfg.host = "127.0.0.1";
  cfg.port = 0;
  cfg.io_threads = 2;
  KvStoreServer server(cfg, *storage, executor);
  ASSERT_TRUE(server.Start());

  TcpRespClient cli;
  ASSERT_TRUE(cli.Connect(server.BoundPort()));

  // Build a single 100+ command pipeline mixing:
  // - 64 cross-shard SETs + 64 cross-shard GETs
  // - same-key read-your-own-writes (SET -> GET -> SET -> GET)
  // - batched HSET (including overwrite) + HGET + SADD + SISMEMBER + inline PING + barrier MGET
  std::string wire;
  std::vector<std::string> expected;
  for (int i = 0; i < 64; ++i) {
    wire += TcpRespClient::EncodeCmd({"SET", "pk_" + std::to_string(i), "pv_" + std::to_string(i)});
    expected.push_back("+OK\r\n");
  }
  for (int i = 0; i < 64; ++i) {
    wire += TcpRespClient::EncodeCmd({"GET", "pk_" + std::to_string(i)});
    std::string val = "pv_" + std::to_string(i);
    expected.push_back("$" + std::to_string(val.size()) + "\r\n" + val + "\r\n");
  }
  // Same-key strict ordering inside one pipeline window:
  wire += TcpRespClient::EncodeCmd({"SET", "same_k", "first"});
  expected.push_back("+OK\r\n");
  wire += TcpRespClient::EncodeCmd({"GET", "same_k"});
  expected.push_back("$5\r\nfirst\r\n");
  wire += TcpRespClient::EncodeCmd({"SET", "same_k", "second"});
  expected.push_back("+OK\r\n");
  wire += TcpRespClient::EncodeCmd({"GET", "same_k"});
  expected.push_back("$6\r\nsecond\r\n");

  // Batched HSET / HGET / SADD / SISMEMBER / PING / MGET barrier:
  wire += TcpRespClient::EncodeCmd({"HSET", "ph", "f1", "a"});
  expected.push_back(":1\r\n");
  wire += TcpRespClient::EncodeCmd({"HSET", "ph", "f1", "b"});
  expected.push_back(":0\r\n");
  wire += TcpRespClient::EncodeCmd({"HSET", "ph", "f2", "c"});
  expected.push_back(":1\r\n");
  wire += TcpRespClient::EncodeCmd({"PING"});
  expected.push_back("+PONG\r\n");
  wire += TcpRespClient::EncodeCmd({"HGET", "ph", "f1"});
  expected.push_back("$1\r\nb\r\n");
  wire += TcpRespClient::EncodeCmd({"HGET", "ph", "f2"});
  expected.push_back("$1\r\nc\r\n");
  wire += TcpRespClient::EncodeCmd({"SADD", "ps", "m1"});
  expected.push_back(":1\r\n");
  wire += TcpRespClient::EncodeCmd({"SADD", "ps", "m1"});
  expected.push_back(":0\r\n");
  wire += TcpRespClient::EncodeCmd({"SISMEMBER", "ps", "m1"});
  expected.push_back(":1\r\n");
  wire += TcpRespClient::EncodeCmd({"MGET", "pk_0", "same_k", "ph"});
  expected.push_back("*3\r\n$4\r\npv_0\r\n$6\r\nsecond\r\n$-1\r\n");

  ASSERT_TRUE(cli.SendRaw(wire));
  for (size_t i = 0; i < expected.size(); ++i) {
    std::string reply;
    ASSERT_TRUE(cli.ReadReply(&reply));
    EXPECT_EQ(reply, expected[i]);
  }

  cli.Close();
  server.Stop();
  executor.Stop();
}

KV_TEST(CanonicalIntFloatAndExpireOverflowValidation) {
  kvstore::test::TempDir dir("kv_parse_e2e");
  StorageOptions sopts;
  sopts.db_path = dir.Path();
  std::unique_ptr<StorageEngine> storage;
  ASSERT_TRUE(StorageEngine::Open(sopts, &storage).ok());

  ShardExecutor executor(2, 2);
  executor.Start();

  ServerConfig cfg;
  cfg.host = "127.0.0.1";
  cfg.port = 0;
  cfg.io_threads = 2;
  KvStoreServer server(cfg, *storage, executor);
  ASSERT_TRUE(server.Start());

  TcpRespClient cli;
  ASSERT_TRUE(cli.Connect(server.BoundPort()));

  // Regression: canonical base-10 integers & ZADD float zero-underflow vs subnormal.
  EXPECT_EQ(cli.Command({"SET", "neg0_k", "-0"}), std::string("+OK\r\n"));
  EXPECT_TRUE(cli.Command({"INCRBY", "neg0_k", "1"}).rfind("-ERR", 0) == 0);
  EXPECT_EQ(cli.Command({"SET", "lead0_k", "007"}), std::string("+OK\r\n"));
  EXPECT_TRUE(cli.Command({"INCRBY", "lead0_k", "1"}).rfind("-ERR", 0) == 0);
  EXPECT_TRUE(cli.Command({"INCRBY", "delta_k", "-0"}).rfind("-ERR", 0) == 0);
  EXPECT_TRUE(cli.Command({"SET", "ex_k", "v", "EX", "007"}).rfind("-ERR", 0) == 0);
  EXPECT_TRUE(cli.Command({"EXPIRE", "neg0_k", "-0"}).rfind("-ERR", 0) == 0);
  EXPECT_EQ(cli.Command({"EXISTS", "neg0_k"}), std::string(":1\r\n"));
  EXPECT_EQ(cli.Command({"RPUSH", "rng_l", "a", "b"}), std::string(":2\r\n"));
  EXPECT_TRUE(cli.Command({"LRANGE", "rng_l", "-0", "1"}).rfind("-ERR", 0) == 0);
  EXPECT_TRUE(cli.Command({"ZADD", "zf_k", "1e-400", "u"}).rfind("-ERR", 0) == 0);
  EXPECT_EQ(cli.Command({"ZADD", "zf_k", "1e-320", "s"}), std::string(":1\r\n"));
  EXPECT_TRUE(cli.Command({"ZRANGE", "zf_k", "00", "1"}).rfind("-ERR", 0) == 0);
  EXPECT_TRUE(cli.Command({"EXPIRE", "neg0_k", "9223372036854775807"}).rfind("-ERR", 0) == 0);
  EXPECT_TRUE(cli.Command({"EXPIRE", "missing_k", "9223372036854775807"}).rfind("-ERR", 0) == 0);
  EXPECT_TRUE(cli.Command({"SET", "px_k", "v", "PX", "9223372036854775807"}).rfind("-ERR", 0) == 0);

  cli.Close();
  server.Stop();
  executor.Stop();
}

KV_TEST_MAIN()
