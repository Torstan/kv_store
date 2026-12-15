#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstring>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "runtime/shard_executor.h"
#include "server/server.h"
#include "storage/storage_engine.h"
#include "test_util.h"

using namespace kvstore::runtime;
using namespace kvstore::server;
using namespace kvstore::storage;

namespace {

class TcpRespClient {
 public:
  TcpRespClient() = default;
  ~TcpRespClient() { Close(); }

  bool Connect(uint16_t port) {
    fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd_ < 0) return false;
    struct timeval tv{};
    tv.tv_sec = 5;
    tv.tv_usec = 0;
    ::setsockopt(fd_, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    ::setsockopt(fd_, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    ::inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
    if (::connect(fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
      Close();
      return false;
    }
    return true;
  }

  void Close() {
    if (fd_ >= 0) {
      ::close(fd_);
      fd_ = -1;
    }
  }

  static std::string EncodeCmd(const std::vector<std::string>& args) {
    std::string out = "*" + std::to_string(args.size()) + "\r\n";
    for (const auto& a : args) {
      out += "$" + std::to_string(a.size()) + "\r\n";
      out += a;
      out += "\r\n";
    }
    return out;
  }

  bool SendRaw(const std::string& data) {
    size_t sent = 0;
    while (sent < data.size()) {
      ssize_t n = ::send(fd_, data.data() + sent, data.size() - sent, 0);
      if (n <= 0) return false;
      sent += static_cast<size_t>(n);
    }
    return true;
  }

  // Reads one complete RESP2 reply frame (simple string, error, integer, bulk, or array).
  bool ReadReply(std::string* out) {
    out->clear();
    return ReadElement(out);
  }

  std::string Command(const std::vector<std::string>& args) {
    if (!SendRaw(EncodeCmd(args))) return "<SEND_ERR>";
    std::string reply;
    if (!ReadReply(&reply)) return "<RECV_ERR>";
    return reply;
  }

 private:
  bool ReadExact(size_t n, std::string* dst) {
    while (rbuf_.size() < n) {
      char tmp[4096];
      ssize_t r = ::recv(fd_, tmp, sizeof(tmp), 0);
      if (r <= 0) return false;
      rbuf_.append(tmp, static_cast<size_t>(r));
    }
    dst->append(rbuf_, 0, n);
    rbuf_.erase(0, n);
    return true;
  }

  bool ReadLine(std::string* line) {
    for (;;) {
      size_t pos = rbuf_.find("\r\n");
      if (pos != std::string::npos) {
        line->assign(rbuf_, 0, pos + 2);
        rbuf_.erase(0, pos + 2);
        return true;
      }
      char tmp[4096];
      ssize_t r = ::recv(fd_, tmp, sizeof(tmp), 0);
      if (r <= 0) return false;
      rbuf_.append(tmp, static_cast<size_t>(r));
    }
  }

  bool ReadElement(std::string* out) {
    std::string line;
    if (!ReadLine(&line) || line.empty()) return false;
    out->append(line);
    char prefix = line[0];
    if (prefix == '+' || prefix == '-' || prefix == ':') {
      return true;
    }
    if (prefix == '$') {
      long long len = std::stoll(line.substr(1, line.size() - 3));
      if (len < 0) return true;
      return ReadExact(static_cast<size_t>(len) + 2, out);
    }
    if (prefix == '*') {
      long long count = std::stoll(line.substr(1, line.size() - 3));
      if (count < 0) return true;
      for (long long i = 0; i < count; ++i) {
        if (!ReadElement(out)) return false;
      }
      return true;
    }
    return false;
  }

  int fd_{-1};
  std::string rbuf_;
};

}  // namespace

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
    EXPECT_TRUE(ttl_reply.size() >= 4 && ttl_reply[0] == ':');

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

KV_TEST_MAIN()
