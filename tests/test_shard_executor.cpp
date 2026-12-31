#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "command/dispatcher.h"
#include "protocol/resp.h"
#include "runtime/shard_executor.h"
#include "storage/storage_engine.h"
#include "test_util.h"

using namespace kvstore::command;
using namespace kvstore::protocol;
using namespace kvstore::runtime;
using namespace kvstore::storage;

namespace {

class ExecutorShardRunner final : public ShardRunner {
 public:
  explicit ExecutorShardRunner(ShardExecutor& exec) : exec_(exec) {
    (void)exec_.AcquireProducer(&producer_);
  }

  size_t ShardCount() const noexcept override { return exec_.ShardCount(); }
  size_t ShardForKey(std::string_view key) const noexcept override {
    return exec_.ShardForKey(key);
  }

  void RunShards(const size_t* shard_ids, size_t count, ShardFn fn, void* ctx,
                 uint8_t* executed_flags) override {
    if (count == 0) return;
    std::atomic<size_t> remaining{count};
    std::mutex mu;
    std::condition_variable cv;
    for (size_t i = 0; i < count; ++i) {
      const size_t shard = shard_ids[i];
      if (producer_.Submit(shard, [&, shard, fn, ctx]() {
            fn(ctx, shard);
            if (remaining.fetch_sub(1, std::memory_order_acq_rel) == 1) {
              std::lock_guard<std::mutex> lk(mu);
              cv.notify_one();
            }
          })) {
        executed_flags[i] = 1;
      } else {
        executed_flags[i] = 0;
        if (remaining.fetch_sub(1, std::memory_order_acq_rel) == 1) {
          std::lock_guard<std::mutex> lk(mu);
          cv.notify_one();
        }
      }
    }
    std::unique_lock<std::mutex> lk(mu);
    cv.wait_for(lk, std::chrono::seconds(2),
                [&]() { return remaining.load(std::memory_order_acquire) == 0; });
  }

 private:
  ShardExecutor& exec_;
  ShardProducer producer_;
};

class FakeReplicationControl final : public ReplicationControl {
 public:
  bool replica{false};
  std::string info_body{"# Replication\r\nrole:master\r\n"};
  RoleSnapshot role_snap;
  std::string last_replicaof_host;
  uint16_t last_replicaof_port{0};
  int promote_calls{0};
  StorageStatus next_status{StorageStatus::Ok()};

  bool IsReplica() const noexcept override { return replica; }
  std::string FormatInfoReplication() const override { return info_body; }
  RoleSnapshot GetRoleSnapshot() const override { return role_snap; }

  StorageStatus ReplicaOf(std::string_view host, uint16_t port) override {
    last_replicaof_host.assign(host.data(), host.size());
    last_replicaof_port = port;
    if (next_status.ok()) replica = true;
    return next_status;
  }

  StorageStatus PromoteToMaster() override {
    ++promote_calls;
    if (next_status.ok()) replica = false;
    return next_status;
  }
};

std::string EncodeRespCmd(const std::vector<std::string>& args) {
  std::string out;
  RespEncoder::AppendArrayHeader(&out, args.size());
  for (const auto& a : args) {
    RespEncoder::AppendBulkString(&out, a);
  }
  return out;
}

}  // namespace

KV_TEST(ShardExecutorSameKeySerializedUnderConcurrency) {
  constexpr size_t kShards = 4;
  constexpr size_t kProducers = 4;
  constexpr int kOpsPerProducer = 2500;

  ShardExecutor exec(kShards, kProducers);
  exec.Start();

  // Deterministic key routing.
  size_t s1 = exec.ShardForKey("hot_key");
  size_t s2 = exec.ShardForKey("hot_key");
  EXPECT_EQ(s1, s2);
  EXPECT_LT(s1, kShards);

  // Non-atomic counter mutated ONLY from hot_key's shard worker:
  // under TSan, any concurrent execution on two threads would immediately race.
  int64_t non_atomic_counter = 0;
  std::atomic<int> completed{0};
  std::mutex done_mu;
  std::condition_variable done_cv;

  std::vector<ShardProducer> handles(kProducers);
  for (size_t p = 0; p < kProducers; ++p) {
    ASSERT_TRUE(exec.AcquireProducer(&handles[p]));
    EXPECT_TRUE(handles[p].Valid());
    EXPECT_EQ(handles[p].Id(), p);
  }
  ShardProducer overflow;
  EXPECT_FALSE(exec.AcquireProducer(&overflow));
  EXPECT_FALSE(overflow.Valid());

  std::vector<std::thread> producers;
  producers.reserve(kProducers);
  for (size_t p = 0; p < kProducers; ++p) {
    producers.emplace_back([&, p]() {
      for (int i = 0; i < kOpsPerProducer; ++i) {
        ASSERT_TRUE(handles[p].Submit(exec.ShardForKey("hot_key"), [&]() {
          ++non_atomic_counter;
          if (completed.fetch_add(1, std::memory_order_acq_rel) + 1 ==
              static_cast<int>(kProducers) * kOpsPerProducer) {
            std::lock_guard<std::mutex> lk(done_mu);
            done_cv.notify_one();
          }
        }));
      }
    });
  }
  for (auto& t : producers) t.join();

  {
    std::unique_lock<std::mutex> lk(done_mu);
    bool finished = done_cv.wait_for(lk, std::chrono::seconds(2), [&]() {
      return completed.load(std::memory_order_acquire) ==
             static_cast<int>(kProducers) * kOpsPerProducer;
    });
    ASSERT_TRUE(finished);
  }

  // Releasing a producer handle returns its slot for reuse and invalidates moved-from handles.
  handles[1].Reset();
  EXPECT_FALSE(handles[1].Valid());
  EXPECT_FALSE(handles[1].Submit(0, []() {}));

  ShardProducer recycled;
  ASSERT_TRUE(exec.AcquireProducer(&recycled));
  EXPECT_EQ(recycled.Id(), size_t{1});

  ShardProducer moved = std::move(recycled);
  EXPECT_FALSE(recycled.Valid());  // NOLINT(bugprone-use-after-move) -- verify moved-from state
  EXPECT_TRUE(moved.Valid());
  EXPECT_EQ(moved.Id(), size_t{1});

  std::atomic<bool> recycled_ran{false};
  {
    std::mutex mu;
    std::condition_variable cv;
    ASSERT_TRUE(moved.Submit(0, [&]() {
      std::lock_guard<std::mutex> lk(mu);
      recycled_ran.store(true, std::memory_order_release);
      cv.notify_one();
    }));
    std::unique_lock<std::mutex> lk(mu);
    ASSERT_TRUE(cv.wait_for(lk, std::chrono::seconds(2),
                            [&]() { return recycled_ran.load(std::memory_order_acquire); }));
  }

  moved.Reset();
  handles.clear();
  exec.Stop();
  EXPECT_EQ(non_atomic_counter, static_cast<int64_t>(kProducers) * kOpsPerProducer);
}

KV_TEST(CommandPipelineRoutingAdminReadOnlyPsyncAndMultiKeyScatterGather) {
  kvstore::test::TempDir dir("kv_disp");
  StorageOptions opts;
  opts.db_path = dir.Path();
  std::unique_ptr<StorageEngine> db;
  ASSERT_TRUE(StorageEngine::Open(opts, &db).ok());

  ShardExecutor exec(4, 1);
  exec.Start();
  ExecutorShardRunner runner(exec);
  FakeReplicationControl repl;
  repl.role_snap.is_replica = false;
  repl.role_snap.master_repl_offset = 99;
  repl.role_snap.replicas.push_back({"127.0.0.1", 6380, 95});

  CommandPipeline pipeline(*db, exec.ShardCount(), &repl);

  auto run_one = [&](const std::vector<std::string>& args) {
    RespParser parser;
    parser.Feed(EncodeRespCmd(args));
    std::string resp;
    pipeline.Process(parser, runner, &resp);
    return resp;
  };

  // Local, unknown, and arity error checks (case-insensitive).
  EXPECT_EQ(run_one({"ping"}), std::string("+PONG\r\n"));
  EXPECT_EQ(run_one({"PING", "hi"}), std::string("$2\r\nhi\r\n"));
  EXPECT_TRUE(run_one({"unknowncmd", "a"}).rfind("-ERR ", 0) == 0);
  EXPECT_TRUE(run_one({"GET"}).rfind("-ERR ", 0) == 0);

  // Admin commands owned directly by CommandPipeline (INFO, ROLE, REPLICAOF).
  EXPECT_EQ(run_one({"INFO"}), std::string("$28\r\n# Replication\r\nrole:master\r\n\r\n"));
  EXPECT_EQ(run_one({"INFO", "Replication"}),
            std::string("$28\r\n# Replication\r\nrole:master\r\n\r\n"));
  EXPECT_EQ(run_one({"INFO", "ALL"}), std::string("$28\r\n# Replication\r\nrole:master\r\n\r\n"));
  EXPECT_EQ(run_one({"INFO", "default"}),
            std::string("$28\r\n# Replication\r\nrole:master\r\n\r\n"));
  EXPECT_EQ(run_one({"INFO", "memory"}), std::string("$0\r\n\r\n"));

  EXPECT_EQ(run_one({"ROLE"}),
            std::string("*3\r\n$6\r\nmaster\r\n:99\r\n*1\r\n*3\r\n$9\r\n127.0.0.1\r\n$4\r\n6380\r\n"
                        "$2\r\n95\r\n"));

  // REPLICAOF argument validation + state transitions + single-point -READONLY gating.
  EXPECT_TRUE(run_one({"REPLICAOF", "127.0.0.1", "0"}).rfind("-ERR ", 0) == 0);
  EXPECT_TRUE(run_one({"REPLICAOF", "127.0.0.1", "70000"}).rfind("-ERR ", 0) == 0);
  EXPECT_EQ(run_one({"REPLICAOF", "127.0.0.1", "6379"}), std::string("+OK\r\n"));
  EXPECT_EQ(repl.last_replicaof_host, std::string("127.0.0.1"));
  EXPECT_EQ(repl.last_replicaof_port, uint16_t{6379});
  EXPECT_TRUE(repl.IsReplica());

  // Replica ROLE reply & read-only enforcement on both single-key and multi-key writes.
  repl.role_snap = RoleSnapshot{};
  repl.role_snap.is_replica = true;
  repl.role_snap.master_host = "127.0.0.1";
  repl.role_snap.master_port = 6379;
  repl.role_snap.link_state = "connected";
  repl.role_snap.slave_repl_offset = 42;
  EXPECT_EQ(
      run_one({"ROLE"}),
      std::string("*5\r\n$5\r\nslave\r\n$9\r\n127.0.0.1\r\n:6379\r\n$9\r\nconnected\r\n:42\r\n"));
  EXPECT_TRUE(run_one({"SET", "ro_k", "v"}).rfind("-READONLY ", 0) == 0);
  EXPECT_TRUE(run_one({"DEL", "ro_k"}).rfind("-READONLY ", 0) == 0);
  EXPECT_EQ(run_one({"GET", "ro_k"}), std::string("$-1\r\n"));

  EXPECT_EQ(run_one({"REPLICAOF", "no", "ONE"}), std::string("+OK\r\n"));
  EXPECT_EQ(repl.promote_calls, 1);
  EXPECT_FALSE(repl.IsReplica());

  // PSYNC parsing & stop-before-binary-stream handoff via RespParser::Process.
  {
    RespParser parser;
    parser.Feed(EncodeRespCmd({"PING"}) + EncodeRespCmd({"PSYNC", "abc", "42", "6380"}) +
                std::string("\x10RAW_BINARY", 11));
    std::string out;
    PipelineResult pr = pipeline.Process(parser, runner, &out);
    EXPECT_TRUE(pr.has_psync);
    EXPECT_FALSE(pr.protocol_error);
    EXPECT_EQ(out, std::string("+PONG\r\n"));
    EXPECT_EQ(pr.psync.repl_id, std::string("abc"));
    EXPECT_EQ(pr.psync.next_seq, uint64_t{42});
    EXPECT_EQ(pr.psync.slave_port, uint16_t{6380});
    // Bytes following PSYNC must remain untouched in parser (not consumed past handoff).
    EXPECT_EQ(parser.BufferedBytes(), size_t{11});
  }
  {
    RespParser parser;
    parser.Feed(EncodeRespCmd({"PSYNC", "?", "0"}));
    std::string out;
    PipelineResult pr = pipeline.Process(parser, runner, &out);
    EXPECT_TRUE(pr.has_psync);
    EXPECT_EQ(pr.psync.repl_id, std::string("?"));
    EXPECT_EQ(pr.psync.next_seq, uint64_t{0});
    EXPECT_EQ(pr.psync.slave_port, uint16_t{0});
  }
  EXPECT_TRUE(run_one({"PSYNC", "abc", "-1"}).rfind("-ERR ", 0) == 0);
  EXPECT_TRUE(run_one({"PSYNC", "abc", "1", "65536"}).rfind("-ERR ", 0) == 0);

  // Single-key pipeline batching (SetBatch / HSetBatch / GetBatch) + multi-key scatter-gather.
  {
    RespParser parser;
    parser.Feed(EncodeRespCmd({"SET", "alpha", "1"}) + EncodeRespCmd({"SET", "beta", "2"}) +
                EncodeRespCmd({"HSET", "hkey", "f", "v"}));
    std::string out;
    pipeline.Process(parser, runner, &out);
    EXPECT_EQ(out, std::string("+OK\r\n+OK\r\n:1\r\n"));
  }

  // MGET returns original order, nil for missing and non-string keys, supports duplicates.
  EXPECT_EQ(run_one({"MGET", "beta", "missing", "hkey", "alpha", "beta"}),
            std::string("*5\r\n$1\r\n2\r\n$-1\r\n$-1\r\n$1\r\n1\r\n$1\r\n2\r\n"));

  // EXISTS counts duplicate existing keys.
  EXPECT_EQ(run_one({"EXISTS", "alpha", "alpha", "missing", "hkey"}), std::string(":3\r\n"));

  // DEL deletes duplicate key only once.
  EXPECT_EQ(run_one({"DEL", "alpha", "alpha", "missing", "beta"}), std::string(":2\r\n"));

  // Stopped executor rejects shard dispatch cleanly with shutdown error.
  exec.Stop();
  EXPECT_EQ(run_one({"GET", "alpha"}), std::string("-ERR server is shutting down\r\n"));
  EXPECT_EQ(run_one({"MGET", "alpha", "beta"}), std::string("-ERR server is shutting down\r\n"));
}

KV_TEST_MAIN()
