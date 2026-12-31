#include <atomic>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <initializer_list>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "storage/encoding.h"
#include "storage/storage_engine.h"
#include "storage/wal_op.h"
#include "test_util.h"

using namespace kvstore::storage;

namespace {

struct FakeClock {
  std::atomic<uint64_t> now_ms{1000000ULL};
  uint64_t operator()() const { return now_ms.load(std::memory_order_relaxed); }
  void Set(uint64_t v) { now_ms.store(v, std::memory_order_relaxed); }
  void AdvanceMs(uint64_t delta) { now_ms.fetch_add(delta, std::memory_order_relaxed); }
};

std::unique_ptr<StorageEngine> OpenDb(const std::string& path, FakeClock* clock = nullptr,
                                      uint64_t wal_ttl_sec = 3600, uint64_t wal_size_mb = 512) {
  StorageOptions opts;
  opts.db_path = path;
  opts.wal_ttl_seconds = wal_ttl_sec;
  opts.wal_size_limit_mb = wal_size_mb;
  if (clock) {
    opts.clock_ms = [clock]() { return (*clock)(); };
  }
  std::unique_ptr<StorageEngine> db;
  if (!StorageEngine::Open(opts, &db).ok()) return nullptr;
  return db;
}

bool CopyDirectoryFiles(const std::string& src_dir, const std::string& dst_dir) {
  std::error_code ec;
  std::filesystem::create_directories(dst_dir, ec);
  if (ec) return false;
  for (const auto& entry : std::filesystem::directory_iterator(src_dir, ec)) {
    if (ec) return false;
    if (!entry.is_regular_file()) continue;
    auto dst = std::filesystem::path(dst_dir) / entry.path().filename();
    std::filesystem::copy_file(entry.path(), dst, std::filesystem::copy_options::overwrite_existing,
                               ec);
    if (ec) return false;
  }
  return true;
}

bool ReplayWalToSlave(StorageEngine& master, StorageEngine& slave, uint64_t start_seq,
                      uint64_t* last_seq_out = nullptr, size_t* count_out = nullptr) {
  std::unique_ptr<WalStream> stream;
  bool gap = false;
  if (!master.OpenWalStream(start_seq, &stream, &gap).ok() || gap || !stream) return false;
  size_t count = 0;
  uint64_t last_seq = 0;
  for (;;) {
    WalEntry entry;
    bool has_entry = false;
    if (!stream->NextBatch(&entry, &has_entry, &gap).ok() || gap) return false;
    if (!has_entry) break;
    if (!slave.ApplyReplicatedOp(entry.op, master.ReplId(), entry.seq_end).ok()) return false;
    last_seq = entry.seq_end;
    ++count;
  }
  if (last_seq_out) *last_seq_out = last_seq;
  if (count_out) *count_out = count;
  return true;
}

StorageStatus HSetViews(StorageEngine& db, std::string_view key,
                        std::initializer_list<FieldValueView> fields, int64_t* added) {
  return db.HSet(key, fields.begin(), fields.size(), added);
}

StorageStatus SAddViews(StorageEngine& db, std::string_view key,
                        std::initializer_list<std::string_view> members, int64_t* added) {
  return db.SAdd(key, members.begin(), members.size(), added);
}

}  // namespace

KV_TEST(WalOpCodecRoundTripAllTypesAndRejectsCorruption) {
  const std::string bin_key("k\0key\r\n", 7);
  const std::string bin_val("v\0al\xff\x01", 6);

  std::vector<WalOp> samples;

  {
    WalOp op;
    op.type = WalOpType::kSet;
    op.write_ts_ms = 123456789ULL;
    op.key = bin_key;
    op.value = bin_val;
    op.expire_at_ms = 999999999ULL;
    samples.push_back(op);
  }
  {
    WalOp op;
    op.type = WalOpType::kDel;
    op.write_ts_ms = 100;
    op.key = "del_me";
    samples.push_back(op);
  }
  {
    WalOp op;
    op.type = WalOpType::kPExpireAt;
    op.write_ts_ms = 200;
    op.key = "exp_key";
    op.expire_at_ms = 555555ULL;
    samples.push_back(op);
  }
  {
    WalOp op;
    op.type = WalOpType::kIncrBy;
    op.write_ts_ms = 300;
    op.key = "cnt";
    op.delta = -42;
    samples.push_back(op);
  }
  {
    WalOp op;
    op.type = WalOpType::kHSet;
    op.write_ts_ms = 400;
    op.key = "hash";
    op.fields = {{"f1", "v1"}, {bin_key, bin_val}, {"empty", ""}};
    samples.push_back(op);
  }
  {
    WalOp op;
    op.type = WalOpType::kHDel;
    op.write_ts_ms = 401;
    op.key = "hash";
    op.items = {"f1", bin_key};
    samples.push_back(op);
  }
  {
    WalOp op;
    op.type = WalOpType::kLPush;
    op.write_ts_ms = 500;
    op.key = "list";
    op.items = {"a", bin_val, ""};
    samples.push_back(op);
  }
  {
    WalOp op;
    op.type = WalOpType::kRPush;
    op.write_ts_ms = 501;
    op.key = "list";
    op.items = {"x", "y"};
    samples.push_back(op);
  }
  {
    WalOp op;
    op.type = WalOpType::kLPop;
    op.write_ts_ms = 502;
    op.key = "list";
    samples.push_back(op);
  }
  {
    WalOp op;
    op.type = WalOpType::kSAdd;
    op.write_ts_ms = 600;
    op.key = "set";
    op.items = {"m1", "m2"};
    samples.push_back(op);
  }
  {
    WalOp op;
    op.type = WalOpType::kSRem;
    op.write_ts_ms = 601;
    op.key = "set";
    op.items = {"m1"};
    samples.push_back(op);
  }
  {
    WalOp op;
    op.type = WalOpType::kZAdd;
    op.write_ts_ms = 700;
    op.key = "zset";
    op.score_members = {
        {-std::numeric_limits<double>::infinity(), "neg_inf"},
        {-1.5, "neg"},
        {0.0, "zero"},
        {3.141592653589793, "pi"},
        {std::numeric_limits<double>::infinity(), "pos_inf"},
    };
    samples.push_back(op);
  }
  {
    WalOp op;
    op.type = WalOpType::kZRem;
    op.write_ts_ms = 701;
    op.key = "zset";
    op.items = {"neg"};
    samples.push_back(op);
  }
  {
    WalOp op;
    op.type = WalOpType::kNoOp;
    op.write_ts_ms = 800;
    samples.push_back(op);
  }

  for (const auto& expected : samples) {
    std::string encoded;
    EncodeWalOp(expected, &encoded);
    ASSERT_TRUE(!encoded.empty());

    // Verify direct WalOpView encoding (both view-slice and owned-vector paths) is bit-for-bit
    // identical to EncodeWalOp(WalOp) across all 14 WalOpTypes.
    std::vector<FieldValueView> fvs;
    fvs.reserve(expected.fields.size());
    for (const auto& fv : expected.fields) fvs.push_back({fv.field, fv.value});
    std::vector<std::string_view> ivs;
    ivs.reserve(expected.items.size());
    for (const auto& it : expected.items) ivs.emplace_back(it);

    WalOpView view;
    view.type = expected.type;
    view.write_ts_ms = expected.write_ts_ms;
    view.key = expected.key;
    view.value = expected.value;
    view.expire_at_ms = expected.expire_at_ms;
    view.delta = expected.delta;
    view.fields = fvs.data();
    view.field_count = fvs.size();
    view.items = ivs.data();
    view.item_count = ivs.size();
    view.score_members = &expected.score_members;
    std::string encoded_view;
    EncodeWalOp(view, &encoded_view);
    EXPECT_EQ(encoded_view, encoded);
    if (!expected.items.empty()) {
      view.items = nullptr;
      view.item_count = 0;
      view.owned_items = &expected.items;
      EncodeWalOp(view, &encoded_view);
      EXPECT_EQ(encoded_view, encoded);
    }

    WalOp decoded;
    ASSERT_TRUE(DecodeWalOp(encoded, &decoded));
    EXPECT_EQ(decoded.type, expected.type);
    EXPECT_EQ(decoded.write_ts_ms, expected.write_ts_ms);
    EXPECT_EQ(decoded.key, expected.key);
    EXPECT_EQ(decoded.value, expected.value);
    EXPECT_EQ(decoded.expire_at_ms, expected.expire_at_ms);
    EXPECT_EQ(decoded.delta, expected.delta);
    ASSERT_TRUE(decoded.fields.size() == expected.fields.size());
    for (size_t i = 0; i < expected.fields.size(); ++i) {
      EXPECT_EQ(decoded.fields[i].field, expected.fields[i].field);
      EXPECT_EQ(decoded.fields[i].value, expected.fields[i].value);
    }
    EXPECT_EQ(decoded.items, expected.items);
    ASSERT_TRUE(decoded.score_members.size() == expected.score_members.size());
    for (size_t i = 0; i < expected.score_members.size(); ++i) {
      EXPECT_EQ(decoded.score_members[i].score, expected.score_members[i].score);
      EXPECT_EQ(decoded.score_members[i].member, expected.score_members[i].member);
    }

    // Truncating any prefix of a valid frame must fail decoding cleanly.
    for (size_t len = 0; len < encoded.size(); ++len) {
      WalOp bad;
      EXPECT_FALSE(DecodeWalOp(std::string_view(encoded.data(), len), &bad));
    }
  }

  // Garbage / trailing bytes must fail cleanly.
  WalOp garbage;
  EXPECT_FALSE(DecodeWalOp("", &garbage));
  EXPECT_FALSE(DecodeWalOp("NOT_A_VALID_WAL_OP", &garbage));
}

KV_TEST(WalStreamReplayAllTypesAndDeterministicTtlUnderClockSkew) {
  kvstore::test::TempDir master_dir("wal_master");
  kvstore::test::TempDir slave_dir("wal_slave");

  FakeClock master_clock;
  master_clock.Set(2000000ULL);
  // Deliberately skew slave clock 10 seconds behind master to verify deterministic TTL replay.
  FakeClock slave_clock;
  slave_clock.Set(1990000ULL);

  auto master = OpenDb(master_dir.Path(), &master_clock);
  auto slave = OpenDb(slave_dir.Path(), &slave_clock);
  ASSERT_TRUE(master != nullptr && slave != nullptr);
  ASSERT_TRUE(!master->ReplId().empty());
  EXPECT_NE(master->ReplId(), slave->ReplId());

  const uint64_t start_seq = master->LatestSequenceNumber() + 1;

  // Execute all 13 write operations on master.
  ASSERT_TRUE(master->Set("s_plain", "hello").ok());
  SetOptions ttl_opts;
  ttl_opts.ttl_ms = 5000;
  ASSERT_TRUE(master->Set("s_ttl", "10", ttl_opts).ok());
  int64_t int_out = 0;
  ASSERT_TRUE(master->IncrBy("s_ttl", 7, &int_out).ok());
  EXPECT_EQ(int_out, int64_t{17});

  ASSERT_TRUE(master->Set("s_del", "bye").ok());
  bool bool_out = false;
  ASSERT_TRUE(master->Delete("s_del", &bool_out).ok());
  EXPECT_TRUE(bool_out);

  int64_t count_out = 0;
  ASSERT_TRUE(
      HSetViews(*master, "h1", {{"f1", "v1"}, {"f2", "v2"}, {"f3", "v3"}}, &count_out).ok());
  ASSERT_TRUE(master->HDel("h1", {"f2"}, &count_out).ok());
  ASSERT_TRUE(master->Expire("h1", 60, &bool_out).ok());
  EXPECT_TRUE(bool_out);

  // Create a hash with short TTL, let it expire on master, then recreate the SAME key as a list.
  // Because slave clock lags 10s behind, naive replay would fail with WRONGTYPE unless write_ts_ms
  // is honored deterministically.
  ASSERT_TRUE(HSetViews(*master, "reuse_key", {{"old", "hash"}}, &count_out).ok());
  ASSERT_TRUE(master->Expire("reuse_key", 2, &bool_out).ok());
  master_clock.AdvanceMs(3000);  // Now expired on master (2003000 >= 2002000), still live on slave!
  ASSERT_TRUE(master->LPush("reuse_key", {"e1", "e2"}, &count_out).ok());
  ASSERT_TRUE(master->RPush("reuse_key", {"e3"}, &count_out).ok());
  std::optional<std::string> pop_val;
  ASSERT_TRUE(master->LPop("reuse_key", &pop_val).ok());

  ASSERT_TRUE(SAddViews(*master, "set1", {"a", "b", "c"}, &count_out).ok());
  ASSERT_TRUE(master->SRem("set1", {"b"}, &count_out).ok());

  ASSERT_TRUE(master->ZAdd("z1", {{1.5, "m1"}, {-2.25, "m2"}, {3.0, "m3"}}, &count_out).ok());
  ASSERT_TRUE(master->ZRem("z1", {"m1"}, &count_out).ok());

  // Expire with <= 0 must delete the key on both master and slave.
  ASSERT_TRUE(master->Set("s_exp_del", "gone").ok());
  ASSERT_TRUE(master->Expire("s_exp_del", 0, &bool_out).ok());
  EXPECT_TRUE(bool_out);

  // Read logical WAL stream from master and apply every op to slave.
  size_t replayed_ops = 0;
  uint64_t last_seq_end = 0;
  ASSERT_TRUE(ReplayWalToSlave(*master, *slave, start_seq, &last_seq_end, &replayed_ops));
  EXPECT_GE(replayed_ops, size_t{13});
  EXPECT_EQ(last_seq_end, master->LatestSequenceNumber());

  // Align slave clock to master clock for read-time TTL comparison.
  slave_clock.Set(master_clock());

  std::optional<std::string> mv, sv;
  ASSERT_TRUE(master->Get("s_plain", &mv).ok() && slave->Get("s_plain", &sv).ok());
  EXPECT_EQ(sv, mv);

  ASSERT_TRUE(master->Get("s_ttl", &mv).ok() && slave->Get("s_ttl", &sv).ok());
  EXPECT_EQ(sv, mv);
  int64_t m_ttl = 0, s_ttl = 0;
  ASSERT_TRUE(master->Ttl("s_ttl", &m_ttl).ok() && slave->Ttl("s_ttl", &s_ttl).ok());
  EXPECT_EQ(s_ttl, m_ttl);

  ASSERT_TRUE(slave->Get("s_del", &sv).ok());
  EXPECT_FALSE(sv.has_value());
  ASSERT_TRUE(slave->Get("s_exp_del", &sv).ok());
  EXPECT_FALSE(sv.has_value());

  std::vector<FieldValue> mh, sh;
  ASSERT_TRUE(master->HGetAll("h1", &mh).ok() && slave->HGetAll("h1", &sh).ok());
  ASSERT_TRUE(mh.size() == sh.size());
  for (size_t i = 0; i < mh.size(); ++i) {
    EXPECT_EQ(sh[i].field, mh[i].field);
    EXPECT_EQ(sh[i].value, mh[i].value);
  }
  ASSERT_TRUE(master->Ttl("h1", &m_ttl).ok() && slave->Ttl("h1", &s_ttl).ok());
  EXPECT_EQ(s_ttl, m_ttl);

  KeyType reuse_type = KeyType::kNone;
  ASSERT_TRUE(slave->Type("reuse_key", &reuse_type).ok());
  EXPECT_EQ(reuse_type, KeyType::kList);
  std::vector<std::string> ml, sl;
  ASSERT_TRUE(master->LRange("reuse_key", 0, -1, &ml).ok() &&
              slave->LRange("reuse_key", 0, -1, &sl).ok());
  EXPECT_EQ(sl, ml);

  std::vector<std::string> ms, ss;
  ASSERT_TRUE(master->SMembers("set1", &ms).ok() && slave->SMembers("set1", &ss).ok());
  EXPECT_EQ(ss, ms);

  std::vector<ScoreMember> mz, sz;
  ASSERT_TRUE(master->ZRange("z1", 0, -1, &mz).ok() && slave->ZRange("z1", 0, -1, &sz).ok());
  ASSERT_TRUE(mz.size() == sz.size());
  for (size_t i = 0; i < mz.size(); ++i) {
    EXPECT_EQ(sz[i].member, mz[i].member);
    EXPECT_EQ(sz[i].score, mz[i].score);
  }

  // Reopen slave DB and verify durable replica_state matches last_seq_end.
  const std::string expected_master_id = master->ReplId();
  slave.reset();
  slave = OpenDb(slave_dir.Path(), &slave_clock);
  ASSERT_TRUE(slave != nullptr);
  ReplicaPersistState persisted;
  ASSERT_TRUE(slave->GetReplicaState(&persisted).ok());
  EXPECT_EQ(persisted.master_repl_id, expected_master_id);
  EXPECT_EQ(persisted.applied_master_seq, last_seq_end);
}

KV_TEST(CheckpointConcurrentNonIdempotentWritesExactHandoff) {
  kvstore::test::TempDir master_dir("ckpt_master");
  kvstore::test::TempDir slave_dir("ckpt_slave");

  auto master = OpenDb(master_dir.Path());
  auto slave = OpenDb(slave_dir.Path());
  ASSERT_TRUE(master != nullptr && slave != nullptr);

  // Seed initial state before concurrent writes start.
  int64_t out = 0;
  for (int i = 0; i < 20; ++i) {
    ASSERT_TRUE(master->IncrBy("counter", 1, &out).ok());
    ASSERT_TRUE(master->RPush("mylist", {"seed_" + std::to_string(i)}, &out).ok());
  }

  // Run concurrent non-idempotent writers on distinct keys (respecting single-owner per key)
  // while creating a Checkpoint on master.
  std::atomic<int> counter_writes{0};
  std::thread t_counter([&]() {
    int64_t v = 0;
    for (int i = 0; i < 200; ++i) {
      if (master->IncrBy("counter", 1, &v).ok()) {
        counter_writes.fetch_add(1, std::memory_order_relaxed);
      }
    }
  });
  std::thread t_list([&]() {
    int64_t len = 0;
    for (int i = 0; i < 200; ++i) {
      (void)master->RPush("mylist", {"item_" + std::to_string(i)}, &len);
      if ((i % 5) == 0) {
        std::optional<std::string> popped;
        (void)master->LPop("mylist", &popped);
      }
    }
  });

  std::this_thread::sleep_for(std::chrono::milliseconds(2));
  CheckpointSnapshot ckpt;
  StorageStatus ckpt_status = master->CreateCheckpoint(&ckpt);

  t_counter.join();
  t_list.join();

  ASSERT_TRUE(ckpt_status.ok());
  ASSERT_TRUE(ckpt.Valid());
  const CheckpointInfo ckpt_info = ckpt.Info();
  ASSERT_TRUE(!ckpt_info.files.empty());
  const std::string ckpt_dir_path = ckpt.Dir();
  EXPECT_TRUE(std::filesystem::exists(ckpt_dir_path));

  // Copy checkpoint files into a StorageEngine-owned staging handle and commit swap into slave.
  CheckpointStaging staging;
  ASSERT_TRUE(slave->BeginCheckpointStaging(&staging).ok());
  ASSERT_TRUE(staging.Valid());
  ASSERT_TRUE(CopyDirectoryFiles(ckpt.Dir(), staging.Dir()));
  ASSERT_TRUE(
      staging.CommitSwap(master->ReplId(), ckpt_info.exact_seq, ckpt_info.max_version).ok());
  EXPECT_FALSE(staging.Valid());

  // Releasing the CheckpointSnapshot cleans up its temporary checkpoint directory immediately.
  ckpt.Reset();
  EXPECT_FALSE(ckpt.Valid());
  EXPECT_FALSE(std::filesystem::exists(ckpt_dir_path));

  // Stream incremental WAL strictly from exact_seq + 1 and apply to slave.
  ASSERT_TRUE(ReplayWalToSlave(*master, *slave, ckpt_info.exact_seq + 1));

  // Exact match proves zero duplicate application and zero missed writes across the Checkpoint
  // seam.
  std::optional<std::string> mc, sc;
  ASSERT_TRUE(master->Get("counter", &mc).ok() && slave->Get("counter", &sc).ok());
  ASSERT_TRUE(mc.has_value() && sc.has_value());
  EXPECT_EQ(*sc, *mc);
  EXPECT_EQ(*sc, std::to_string(20 + counter_writes.load()));

  std::vector<std::string> ml, sl;
  ASSERT_TRUE(master->LRange("mylist", 0, -1, &ml).ok() &&
              slave->LRange("mylist", 0, -1, &sl).ok());
  EXPECT_EQ(sl, ml);
}

KV_TEST(WalGapDetectionAfterWalEvictionAndCorruptedSwapProtection) {
  // Part 1: WAL eviction must report gap_detected == true rather than silently skipping writes.
  {
    kvstore::test::TempDir dir("wal_gap");
    auto db = OpenDb(dir.Path(), nullptr, /*wal_ttl_sec=*/0, /*wal_size_mb=*/0);
    ASSERT_TRUE(db != nullptr);

    const uint64_t first_seq = db->LatestSequenceNumber() + 1;
    for (int i = 0; i < 50; ++i) {
      ASSERT_TRUE(db->Set("k_" + std::to_string(i), std::string(1024, 'x')).ok());
    }
    ASSERT_TRUE(db->FlushAll().ok());
    for (int i = 50; i < 100; ++i) {
      ASSERT_TRUE(db->Set("k_" + std::to_string(i), std::string(1024, 'y')).ok());
    }
    ASSERT_TRUE(db->FlushAll().ok());

    std::unique_ptr<WalStream> stream;
    bool gap = false;
    StorageStatus s = db->OpenWalStream(first_seq, &stream, &gap);
    ASSERT_TRUE(s.ok());
    if (!gap && stream) {
      WalEntry entry;
      bool has_entry = false;
      ASSERT_TRUE(stream->NextBatch(&entry, &has_entry, &gap).ok());
    }
    EXPECT_TRUE(gap);
  }

  // Part 2: Corrupted staging directory must be rejected without damaging existing slave DB, and
  // uncommitted CheckpointStaging must auto-clean on scope exit.
  {
    kvstore::test::TempDir dir("swap_corrupt");
    auto db = OpenDb(dir.Path() + "///");
    ASSERT_TRUE(db != nullptr);
    ASSERT_TRUE(db->Set("keep_me", "intact").ok());

    std::string stage_path;
    {
      CheckpointStaging bad_stage;
      ASSERT_TRUE(db->BeginCheckpointStaging(&bad_stage).ok());
      stage_path = bad_stage.Dir();
      EXPECT_TRUE(std::filesystem::exists(stage_path));
      {
        std::ofstream ofs(stage_path + "/CURRENT");
        ofs << "CORRUPTED_MANIFEST\n";
      }
      StorageStatus s = bad_stage.CommitSwap("fake_repl_id", 999, 1);
      EXPECT_FALSE(s.ok());
    }
    EXPECT_FALSE(std::filesystem::exists(stage_path));

    std::optional<std::string> val;
    ASSERT_TRUE(db->Get("keep_me", &val).ok());
    ASSERT_TRUE(val.has_value());
    EXPECT_EQ(*val, std::string("intact"));
  }
}

KV_TEST(GroupCommitConcurrentWalOpsAndReplicaRestartVersionIsolation) {
  // Part 1: Concurrent writes across threads trigger RocksDB WriteThread group commits;
  // every logical WalOp in a merged WriteBatch must be preserved without loss.
  {
    kvstore::test::TempDir m_dir("wal_gc_m");
    kvstore::test::TempDir s_dir("wal_gc_s");
    auto master = OpenDb(m_dir.Path());
    auto slave = OpenDb(s_dir.Path());
    ASSERT_TRUE(master != nullptr && slave != nullptr);

    const uint64_t start_seq = master->LatestSequenceNumber() + 1;
    constexpr int kOpsPerThread = 120;
    std::vector<std::thread> writers;
    writers.emplace_back([&]() {
      int64_t out = 0;
      for (int i = 0; i < kOpsPerThread; ++i) (void)master->IncrBy("gc_c1", 1, &out);
    });
    writers.emplace_back([&]() {
      int64_t out = 0;
      for (int i = 0; i < kOpsPerThread; ++i) (void)master->IncrBy("gc_c2", 1, &out);
    });
    writers.emplace_back([&]() {
      int64_t len = 0;
      for (int i = 0; i < kOpsPerThread; ++i)
        (void)master->RPush("gc_l1", {std::to_string(i)}, &len);
    });
    writers.emplace_back([&]() {
      int64_t len = 0;
      for (int i = 0; i < kOpsPerThread; ++i)
        (void)master->RPush("gc_l2", {std::to_string(i)}, &len);
    });
    for (auto& t : writers) t.join();

    ASSERT_TRUE(ReplayWalToSlave(*master, *slave, start_seq));

    std::optional<std::string> v1, v2;
    ASSERT_TRUE(slave->Get("gc_c1", &v1).ok() && slave->Get("gc_c2", &v2).ok());
    ASSERT_TRUE(v1.has_value() && v2.has_value());
    EXPECT_EQ(*v1, std::to_string(kOpsPerThread));
    EXPECT_EQ(*v2, std::to_string(kOpsPerThread));

    std::vector<std::string> ml1, sl1, ml2, sl2;
    ASSERT_TRUE(master->LRange("gc_l1", 0, -1, &ml1).ok() &&
                slave->LRange("gc_l1", 0, -1, &sl1).ok());
    ASSERT_TRUE(master->LRange("gc_l2", 0, -1, &ml2).ok() &&
                slave->LRange("gc_l2", 0, -1, &sl2).ok());
    EXPECT_EQ(sl1, ml1);
    EXPECT_EQ(sl2, ml2);
  }

  // Part 2: Replica restart under a lagging clock must never collide on compound-key versions
  // or resurrect orphaned subkeys after DEL + recreate.
  {
    kvstore::test::TempDir m_dir("wal_ver_m");
    kvstore::test::TempDir s_dir("wal_ver_s");
    FakeClock m_clock;
    m_clock.Set(5000000ULL);
    FakeClock s_clock;
    s_clock.Set(1000000ULL);  // 4000s behind master.

    auto master = OpenDb(m_dir.Path(), &m_clock);
    auto slave = OpenDb(s_dir.Path(), &s_clock);
    ASSERT_TRUE(master != nullptr && slave != nullptr);

    const uint64_t seq1 = master->LatestSequenceNumber() + 1;
    int64_t added = 0;
    bool deleted = false;
    ASSERT_TRUE(HSetViews(*master, "hk", {{"stale_field", "stale_val"}}, &added).ok());
    ASSERT_TRUE(master->Delete("hk", &deleted).ok());

    uint64_t applied = 0;
    ASSERT_TRUE(ReplayWalToSlave(*master, *slave, seq1, &applied));

    // Reopen slave with lagging clock, then recreate "hk" on master and replay incrementally.
    slave.reset();
    slave = OpenDb(s_dir.Path(), &s_clock);
    ASSERT_TRUE(slave != nullptr);

    ASSERT_TRUE(HSetViews(*master, "hk", {{"fresh_field", "fresh_val"}}, &added).ok());
    ASSERT_TRUE(ReplayWalToSlave(*master, *slave, applied + 1));

    std::vector<FieldValue> fields;
    ASSERT_TRUE(slave->HGetAll("hk", &fields).ok());
    ASSERT_TRUE(fields.size() == 1);
    EXPECT_EQ(fields[0].field, std::string("fresh_field"));
    EXPECT_EQ(fields[0].value, std::string("fresh_val"));
  }
}

KV_TEST(CompactSetWalEliminatesDoublePayloadAndReplaysFaithfully) {
  kvstore::test::TempDir m_dir("wal_compact_set_m");
  kvstore::test::TempDir s_dir("wal_compact_set_s");
  FakeClock clock;
  clock.Set(2000000ULL);

  auto master = OpenDb(m_dir.Path(), &clock);
  auto slave = OpenDb(s_dir.Path(), &clock);
  ASSERT_TRUE(master != nullptr && slave != nullptr);

  const uint64_t start_seq = master->LatestSequenceNumber() + 1;

  // Write 200 x 4 KiB SETs (~800 KiB raw payload). Without WAL deduplication, Put + PutLogData
  // writes >1.6 MiB into the live WAL; compact SET LogData must keep live WAL under 1.05 MiB.
  const std::string val_4k(4096, 'Z');
  for (int i = 0; i < 200; ++i) {
    ASSERT_TRUE(master->Set("big_" + std::to_string(i), val_4k).ok());
  }

  uint64_t live_wal_bytes = 0;
  for (const auto& entry : std::filesystem::directory_iterator(m_dir.Path())) {
    if (entry.is_regular_file() && entry.path().extension() == ".log") {
      live_wal_bytes += entry.file_size();
    }
  }
  EXPECT_GE(live_wal_bytes, uint64_t{800 * 1024});
  EXPECT_LT(live_wal_bytes, uint64_t{1050 * 1024});

  // Also test edge cases (empty value, binary value, TTL) + concurrent group commit with other ops.
  const std::string bin_key("bk\0\r\n", 5);
  const std::string bin_val("bv\0\xff\x01\r\n", 7);
  ASSERT_TRUE(master->Set("empty_k", "").ok());
  ASSERT_TRUE(master->Set(bin_key, bin_val).ok());
  SetOptions ttl_opts;
  ttl_opts.ttl_ms = 60000;
  ASSERT_TRUE(master->Set("ttl_k", "alive", ttl_opts).ok());

  std::vector<std::thread> writers;
  writers.emplace_back([&]() {
    for (int i = 0; i < 60; ++i) {
      (void)master->Set("conc_set_" + std::to_string(i), "v_" + std::to_string(i));
    }
  });
  writers.emplace_back([&]() {
    int64_t out = 0;
    for (int i = 0; i < 60; ++i) {
      (void)master->IncrBy("conc_cnt", 1, &out);
    }
  });
  writers.emplace_back([&]() {
    int64_t added = 0;
    for (int i = 0; i < 60; ++i) {
      const std::string f = "f" + std::to_string(i);
      const std::string v = "hv" + std::to_string(i);
      const FieldValueView fv{f, v};
      (void)master->HSet("conc_h", &fv, 1, &added);
    }
  });
  for (auto& t : writers) t.join();

  // Replay everything from WAL onto slave and verify bit-for-bit convergence.
  ASSERT_TRUE(ReplayWalToSlave(*master, *slave, start_seq));

  std::optional<std::string> v;
  ASSERT_TRUE(slave->Get("big_0", &v).ok() && v.has_value());
  EXPECT_EQ(*v, val_4k);
  ASSERT_TRUE(slave->Get("big_199", &v).ok() && v.has_value());
  EXPECT_EQ(*v, val_4k);
  ASSERT_TRUE(slave->Get("empty_k", &v).ok() && v.has_value());
  EXPECT_EQ(*v, std::string(""));
  ASSERT_TRUE(slave->Get(bin_key, &v).ok() && v.has_value());
  EXPECT_EQ(*v, bin_val);
  ASSERT_TRUE(slave->Get("ttl_k", &v).ok() && v.has_value());
  EXPECT_EQ(*v, std::string("alive"));
  int64_t ttl_sec = 0;
  ASSERT_TRUE(slave->Ttl("ttl_k", &ttl_sec).ok());
  EXPECT_EQ(ttl_sec, int64_t{60});

  ASSERT_TRUE(slave->Get("conc_cnt", &v).ok() && v.has_value());
  EXPECT_EQ(*v, std::string("60"));
  ASSERT_TRUE(slave->Get("conc_set_59", &v).ok() && v.has_value());
  EXPECT_EQ(*v, std::string("v_59"));
  std::vector<FieldValue> hfields;
  ASSERT_TRUE(slave->HGetAll("conc_h", &hfields).ok());
  EXPECT_EQ(hfields.size(), size_t{60});
}

KV_TEST(ArchivedWalSizeLimitEnforcedPromptlyOnFlush) {
  kvstore::test::TempDir dir("wal_trim_prompt");
  // Default-style long TTL (3600s) + tight 1 MiB size limit: RocksDB's built-in 600s purge
  // throttle would skip trimming completely for 10 minutes without active post-flush enforcement.
  auto db = OpenDb(dir.Path(), nullptr, /*wal_ttl_sec=*/3600, /*wal_size_mb=*/1);
  ASSERT_TRUE(db != nullptr);

  const uint64_t first_seq = db->LatestSequenceNumber() + 1;
  const std::string payload(4096, 'W');

  // 12 flushes x 64 x 4 KiB = ~3 MiB archived WAL across 12 files (~260 KiB each).
  for (int batch = 0; batch < 12; ++batch) {
    for (int i = 0; i < 64; ++i) {
      ASSERT_TRUE(db->Set("k_" + std::to_string(i), payload).ok());
    }
    ASSERT_TRUE(db->FlushAll().ok());
  }

  uint64_t archived_bytes = 0;
  const std::filesystem::path archive_dir = std::filesystem::path(dir.Path()) / "archive";
  if (std::filesystem::exists(archive_dir)) {
    for (const auto& entry : std::filesystem::directory_iterator(archive_dir)) {
      if (entry.is_regular_file() && entry.path().extension() == ".log") {
        archived_bytes += entry.file_size();
      }
    }
  }
  // Archived WAL must be promptly bounded to <= 1 MiB (allowing at most 1 just-flushed WAL file
  // ~300 KiB in flight if OnFlushCompleted runs before RocksDB archives the latest file).
  EXPECT_LT(archived_bytes, uint64_t{1400 * 1024});

  // Oldest evicted sequence must cleanly report gap_detected == true.
  std::unique_ptr<WalStream> stream;
  bool gap = false;
  ASSERT_TRUE(db->OpenWalStream(first_seq, &stream, &gap).ok());
  if (!gap && stream) {
    WalEntry entry;
    bool has_entry = false;
    ASSERT_TRUE(stream->NextBatch(&entry, &has_entry, &gap).ok());
  }
  EXPECT_TRUE(gap);
}

KV_TEST(BatchedWriteWalReplayAndWaitForWriteAfterDekkerWakeup) {
  kvstore::test::TempDir m_dir("wal_batch_m");
  kvstore::test::TempDir s_dir("wal_batch_s");
  FakeClock clock;
  clock.Set(3000000ULL);

  auto master = OpenDb(m_dir.Path(), &clock);
  auto slave = OpenDb(s_dir.Path(), &clock);
  ASSERT_TRUE(master != nullptr && slave != nullptr);

  const uint64_t start_seq = master->LatestSequenceNumber() + 1;

  // Execute batched SetBatch, HSetBatch (including added==0 overwrite), and SAddBatch.
  std::vector<StorageStatus> sts;
  master->SetBatch({{"bs1", "v1", {}}, {"bs2", "v2", {}}, {"bs1", "v1_final", {}}}, &sts);
  for (const auto& st : sts) ASSERT_TRUE(st.ok());

  std::vector<FieldValueView> hf = {{"f1", "a"}, {"f2", "b"}, {"f1", "a_overwritten"}};
  std::vector<int64_t> added;
  master->HSetBatch({{"bh1", &hf[0], 1}, {"bh1", &hf[1], 1}, {"bh1", &hf[2], 1}}, &added, &sts);
  ASSERT_TRUE(added.size() == 3);
  EXPECT_EQ(added[0], int64_t{1});
  EXPECT_EQ(added[1], int64_t{1});
  EXPECT_EQ(added[2], int64_t{0});

  std::vector<std::string_view> sm = {"m1", "m2", "m1"};
  master->SAddBatch({{"bset", &sm[0], 1}, {"bset", &sm[1], 1}, {"bset", &sm[2], 1}}, &added, &sts);
  EXPECT_EQ(added[0], int64_t{1});
  EXPECT_EQ(added[1], int64_t{1});
  EXPECT_EQ(added[2], int64_t{0});

  // Replay all batched ops onto slave and verify exact match.
  ASSERT_TRUE(ReplayWalToSlave(*master, *slave, start_seq));

  std::optional<std::string> v;
  ASSERT_TRUE(slave->Get("bs1", &v).ok() && v.has_value());
  EXPECT_EQ(*v, std::string("v1_final"));
  ASSERT_TRUE(slave->Get("bs2", &v).ok() && v.has_value());
  EXPECT_EQ(*v, std::string("v2"));
  ASSERT_TRUE(slave->HGet("bh1", "f1", &v).ok() && v.has_value());
  EXPECT_EQ(*v, std::string("a_overwritten"));
  ASSERT_TRUE(slave->HGet("bh1", "f2", &v).ok() && v.has_value());
  EXPECT_EQ(*v, std::string("b"));
  bool is_mem = false;
  ASSERT_TRUE(slave->SIsMember("bset", "m1", &is_mem).ok() && is_mem);
  ASSERT_TRUE(slave->SIsMember("bset", "m2", &is_mem).ok() && is_mem);

  // Dekker wakeup stress: concurrent WaitForWriteAfter must never miss a write notification.
  for (int round = 0; round < 30; ++round) {
    const uint64_t cur = master->LatestSequenceNumber();
    std::atomic<bool> woke{false};
    std::thread waiter([&]() { woke.store(master->WaitForWriteAfter(cur, 2000)); });
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
    ASSERT_TRUE(master->Set("wake_" + std::to_string(round), "ok").ok());
    waiter.join();
    EXPECT_TRUE(woke.load());
  }
}

KV_TEST(DecodeWalOpRejectsNaNScoreInZAdd) {
  std::string raw;
  raw.append("KVOP", 4);
  raw.push_back(static_cast<char>(1));
  raw.push_back(static_cast<char>(WalOpType::kZAdd));
  kvstore::storage::EncodeFixed64BE(1000ULL, &raw);
  kvstore::storage::EncodeFixed32BE(2U, &raw);
  raw.append("zk");
  kvstore::storage::EncodeFixed32BE(1U, &raw);
  // IEEE-754 quiet NaN bit pattern.
  kvstore::storage::EncodeFixed64BE(0x7FF8000000000000ULL, &raw);
  kvstore::storage::EncodeFixed32BE(1U, &raw);
  raw.append("m");

  WalOp decoded;
  EXPECT_FALSE(DecodeWalOp(raw, &decoded));
}

KV_TEST(CompactSetWalOpCodecRoundTripAndValidation) {
  char marker[kCompactSetLogBytes];
  EncodeCompactSetLogData(1700001234567ULL, marker);

  uint64_t ts = 0;
  ASSERT_TRUE(DecodeCompactSetLogData(std::string_view(marker, sizeof(marker)), &ts));
  EXPECT_EQ(ts, uint64_t{1700001234567ULL});

  // Reject bad magic, bad version, and wrong length.
  EXPECT_FALSE(DecodeCompactSetLogData("KVOP\x01\0\0\0\0\0\0\0\0", &ts));
  std::string bad_ver(marker, sizeof(marker));
  bad_ver[4] = 2;
  EXPECT_FALSE(DecodeCompactSetLogData(bad_ver, &ts));
  EXPECT_FALSE(DecodeCompactSetLogData(std::string_view(marker, sizeof(marker) - 1), &ts));

  // Reconstruct full WalOp::kSet from KVOS marker + metadata_cf inline String value.
  std::string encoded_str;
  EncodeStringValue(1700009999000ULL, std::string_view("bin\0val", 7), &encoded_str);
  WalOp op;
  ASSERT_TRUE(
      DecodeCompactSetWalOp(std::string_view(marker, sizeof(marker)), "my_key", encoded_str, &op));
  EXPECT_EQ(op.type, WalOpType::kSet);
  EXPECT_EQ(op.write_ts_ms, uint64_t{1700001234567ULL});
  EXPECT_EQ(op.key, std::string("my_key"));
  EXPECT_EQ(op.value, std::string("bin\0val", 7));
  EXPECT_EQ(op.expire_at_ms, uint64_t{1700009999000ULL});

  // Reject non-String metadata value (e.g. Hash metadata).
  Metadata hash_meta;
  hash_meta.type = KeyType::kHash;
  hash_meta.version = 1;
  hash_meta.size = 1;
  std::string encoded_hash;
  hash_meta.Encode(&encoded_hash);
  EXPECT_FALSE(
      DecodeCompactSetWalOp(std::string_view(marker, sizeof(marker)), "my_key", encoded_hash, &op));
}

KV_TEST_MAIN()
