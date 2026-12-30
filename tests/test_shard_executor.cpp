#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <string>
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

  std::vector<std::thread> producers;
  producers.reserve(kProducers);
  for (size_t p = 0; p < kProducers; ++p) {
    producers.emplace_back([&, p]() {
      for (int i = 0; i < kOpsPerProducer; ++i) {
        ASSERT_TRUE(exec.Submit(p, exec.ShardForKey("hot_key"), [&]() {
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

  exec.Stop();
  EXPECT_EQ(non_atomic_counter, static_cast<int64_t>(kProducers) * kOpsPerProducer);
}

KV_TEST(CommandDispatcherClassificationAndMultiKeyScatterGather) {
  kvstore::test::TempDir dir("kv_disp");
  StorageOptions opts;
  opts.db_path = dir.Path();
  std::unique_ptr<StorageEngine> db;
  ASSERT_TRUE(StorageEngine::Open(opts, &db).ok());

  // Classification checks (case-insensitive).
  {
    auto r = CommandDispatcher::Classify({{"ping"}});
    EXPECT_EQ(r.kind, RouteKind::kLocal);
    std::string resp;
    CommandDispatcher::ExecuteLocal({{"ping"}}, &resp);
    EXPECT_EQ(resp, std::string("+PONG\r\n"));

    resp.clear();
    CommandDispatcher::ExecuteLocal({{"PING", "hi"}}, &resp);
    EXPECT_EQ(resp, std::string("$2\r\nhi\r\n"));
  }
  {
    auto r = CommandDispatcher::Classify({{"unknowncmd", "a"}});
    EXPECT_EQ(r.kind, RouteKind::kError);
    EXPECT_TRUE(r.error_resp.rfind("-ERR ", 0) == 0);
  }
  {
    auto r = CommandDispatcher::Classify({{"GET"}});  // Wrong arity.
    EXPECT_EQ(r.kind, RouteKind::kError);
    EXPECT_TRUE(r.error_resp.rfind("-ERR ", 0) == 0);
  }
  {
    auto r = CommandDispatcher::Classify({{"set", "k1", "v1"}});
    EXPECT_EQ(r.kind, RouteKind::kSingleKey);
  }
  {
    auto r = CommandDispatcher::Classify({{"mget", "k1", "k2"}});
    EXPECT_EQ(r.kind, RouteKind::kMultiKey);
    EXPECT_EQ(r.op, CommandOp::kMGet);
  }
  {
    // Control-plane argument parsers owned by CommandDispatcher.
    EXPECT_TRUE(CommandDispatcher::WantsInfoReplication({{"INFO"}}));
    EXPECT_TRUE(CommandDispatcher::WantsInfoReplication({{"INFO", "Replication"}}));
    EXPECT_TRUE(CommandDispatcher::WantsInfoReplication({{"INFO", "ALL"}}));
    EXPECT_TRUE(CommandDispatcher::WantsInfoReplication({{"INFO", "default"}}));
    EXPECT_FALSE(CommandDispatcher::WantsInfoReplication({{"INFO", "memory"}}));

    ReplicaOfTarget target;
    std::string err;
    ASSERT_TRUE(CommandDispatcher::ParseReplicaOfArgs({{"REPLICAOF", "no", "ONE"}}, &target, &err));
    EXPECT_TRUE(target.promote_to_master);
    ASSERT_TRUE(
        CommandDispatcher::ParseReplicaOfArgs({{"REPLICAOF", "127.0.0.1", "6379"}}, &target, &err));
    EXPECT_FALSE(target.promote_to_master);
    EXPECT_EQ(target.host, std::string("127.0.0.1"));
    EXPECT_EQ(target.port, uint16_t{6379});
    err.clear();
    EXPECT_FALSE(
        CommandDispatcher::ParseReplicaOfArgs({{"REPLICAOF", "127.0.0.1", "0"}}, &target, &err));
    EXPECT_TRUE(err.rfind("-ERR ", 0) == 0);
    err.clear();
    EXPECT_FALSE(CommandDispatcher::ParseReplicaOfArgs({{"REPLICAOF", "127.0.0.1", "70000"}},
                                                       &target, &err));
    EXPECT_TRUE(err.rfind("-ERR ", 0) == 0);

    PsyncArgs psync;
    ASSERT_TRUE(CommandDispatcher::ParsePsyncArgs({{"PSYNC", "?", "0"}}, &psync, &err));
    EXPECT_EQ(psync.repl_id, std::string("?"));
    EXPECT_EQ(psync.next_seq, uint64_t{0});
    EXPECT_EQ(psync.slave_port, uint16_t{0});
    ASSERT_TRUE(CommandDispatcher::ParsePsyncArgs({{"PSYNC", "abc", "42", "6380"}}, &psync, &err));
    EXPECT_EQ(psync.repl_id, std::string("abc"));
    EXPECT_EQ(psync.next_seq, uint64_t{42});
    EXPECT_EQ(psync.slave_port, uint16_t{6380});
    err.clear();
    EXPECT_FALSE(CommandDispatcher::ParsePsyncArgs({{"PSYNC", "abc", "-1"}}, &psync, &err));
    EXPECT_TRUE(err.rfind("-ERR ", 0) == 0);
    err.clear();
    EXPECT_FALSE(CommandDispatcher::ParsePsyncArgs({{"PSYNC", "abc", "1", "65536"}}, &psync, &err));
    EXPECT_TRUE(err.rfind("-ERR ", 0) == 0);
  }

  // Multi-key scatter-gather across ShardExecutor preserving order & duplicate semantics.
  ShardExecutor exec(4, 1);
  exec.Start();

  auto run_single = [&](const CommandArgs& cmd) {
    std::string resp;
    std::mutex mu;
    std::condition_variable cv;
    bool done = false;
    const auto route = CommandDispatcher::Classify(cmd);
    exec.Submit(0, exec.ShardForKey(cmd.args[1]), [&]() {
      CommandDispatcher::ExecuteSingleKey(*db, cmd, route.op, &resp);
      std::lock_guard<std::mutex> lk(mu);
      done = true;
      cv.notify_one();
    });
    std::unique_lock<std::mutex> lk(mu);
    cv.wait(lk, [&]() { return done; });
    return resp;
  };

  EXPECT_EQ(run_single({{"SET", "alpha", "1"}}), std::string("+OK\r\n"));
  EXPECT_EQ(run_single({{"SET", "beta", "2"}}), std::string("+OK\r\n"));
  EXPECT_EQ(run_single({{"HSET", "hkey", "f", "v"}}), std::string(":1\r\n"));

  auto run_multi = [&](const CommandArgs& cmd) {
    auto route = CommandDispatcher::Classify(cmd);
    std::map<size_t, MultiKeyShardInput> grouped;
    for (size_t i = 1; i < cmd.args.size(); ++i) {
      size_t shard = exec.ShardForKey(cmd.args[i]);
      grouped[shard].arg_indices.push_back(i - 1);
      grouped[shard].keys.push_back(cmd.args[i]);
    }
    std::vector<MultiKeyShardOutput> outputs(grouped.size());
    std::atomic<size_t> remaining{grouped.size()};
    std::mutex mu;
    std::condition_variable cv;
    size_t idx = 0;
    for (const auto& entry : grouped) {
      const size_t shard = entry.first;
      const MultiKeyShardInput* shard_input_ptr = &entry.second;
      const size_t out_idx = idx++;
      if (!exec.Submit(0, shard, [&, out_idx, shard_input_ptr]() {
            CommandDispatcher::ExecuteMultiKeyShard(*db, route.op, *shard_input_ptr,
                                                    &outputs[out_idx]);
            if (remaining.fetch_sub(1, std::memory_order_acq_rel) == 1) {
              std::lock_guard<std::mutex> lk(mu);
              cv.notify_one();
            }
          })) {
        EXPECT_TRUE(false);
        return std::string("<SUBMIT_ERR>");
      }
    }
    std::unique_lock<std::mutex> lk(mu);
    if (!cv.wait_for(lk, std::chrono::seconds(2),
                     [&]() { return remaining.load(std::memory_order_acquire) == 0; })) {
      EXPECT_TRUE(false);
      return std::string("<TIMEOUT>");
    }

    std::string resp;
    CommandDispatcher::MergeMultiKeyResults(route.op, cmd.args.size() - 1, outputs, &resp);
    return resp;
  };

  // MGET returns original order, nil for missing and non-string keys, supports duplicates.
  EXPECT_EQ(run_multi({{"MGET", "beta", "missing", "hkey", "alpha", "beta"}}),
            std::string("*5\r\n$1\r\n2\r\n$-1\r\n$-1\r\n$1\r\n1\r\n$1\r\n2\r\n"));

  // EXISTS counts duplicate existing keys.
  EXPECT_EQ(run_multi({{"EXISTS", "alpha", "alpha", "missing", "hkey"}}), std::string(":3\r\n"));

  // DEL deletes duplicate key only once.
  EXPECT_EQ(run_multi({{"DEL", "alpha", "alpha", "missing", "beta"}}), std::string(":2\r\n"));

  exec.Stop();
}

KV_TEST_MAIN()
