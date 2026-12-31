#include <algorithm>
#include <atomic>
#include <cstdint>
#include <initializer_list>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "storage/storage_engine.h"
#include "test_util.h"

using namespace kvstore::storage;

namespace {

struct FakeClock {
  std::atomic<uint64_t> now_ms{1000000ULL};
  mutable std::atomic<uint64_t> calls{0};
  uint64_t operator()() const {
    calls.fetch_add(1, std::memory_order_relaxed);
    return now_ms.load(std::memory_order_relaxed);
  }
  void AdvanceMs(uint64_t delta) { now_ms.fetch_add(delta, std::memory_order_relaxed); }
};

std::unique_ptr<StorageEngine> OpenTestDb(const std::string& path, FakeClock* clock = nullptr) {
  StorageOptions opts;
  opts.db_path = path;
  if (clock) {
    opts.clock_ms = [clock]() { return (*clock)(); };
  }
  std::unique_ptr<StorageEngine> engine;
  auto s = StorageEngine::Open(opts, &engine);
  if (!s.ok()) return nullptr;
  return engine;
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

KV_TEST(StringGetSetIncrByAndMGetWrongType) {
  kvstore::test::TempDir dir("kv_str");
  FakeClock clock;
  auto db = OpenTestDb(dir.Path(), &clock);
  ASSERT_TRUE(db != nullptr);

  // Missing key.
  std::optional<std::string> val;
  ASSERT_TRUE(db->Get("missing", &val).ok());
  EXPECT_FALSE(val.has_value());

  // Basic SET / GET including binary data.
  std::string bin("a\0b\r\nc", 6);
  ASSERT_TRUE(db->Set("k1", bin).ok());
  ASSERT_TRUE(db->Get("k1", &val).ok());
  ASSERT_TRUE(val.has_value());
  EXPECT_EQ(*val, bin);

  // SET with invalid TTL (<= 0) must fail and not mutate.
  SetOptions bad_ttl;
  bad_ttl.ttl_ms = 0;
  EXPECT_EQ(db->Set("k1", "new", bad_ttl).code, StatusCode::kInvalidArgument);
  bad_ttl.ttl_ms = -500;
  EXPECT_EQ(db->Set("k1", "new", bad_ttl).code, StatusCode::kInvalidArgument);
  ASSERT_TRUE(db->Get("k1", &val).ok());
  EXPECT_EQ(*val, bin);

  // SET with PX TTL and passive expiration (single clock sample per Set/Ttl; 0 on persistent Ttl).
  SetOptions ttl_opt;
  ttl_opt.ttl_ms = 2500;
  clock.calls.store(0, std::memory_order_relaxed);
  ASSERT_TRUE(db->Set("ephem", "10", ttl_opt).ok());
  EXPECT_EQ(clock.calls.load(std::memory_order_relaxed), uint64_t{1});

  int64_t ttl_sec = 0;
  clock.calls.store(0, std::memory_order_relaxed);
  ASSERT_TRUE(db->Ttl("k1", &ttl_sec).ok());
  EXPECT_EQ(ttl_sec, int64_t{-1});
  EXPECT_EQ(clock.calls.load(std::memory_order_relaxed), uint64_t{0});

  clock.calls.store(0, std::memory_order_relaxed);
  ASSERT_TRUE(db->Ttl("ephem", &ttl_sec).ok());
  EXPECT_GE(ttl_sec, int64_t{2});
  EXPECT_EQ(clock.calls.load(std::memory_order_relaxed), uint64_t{1});

  // INCRBY must preserve existing TTL (Redis 6.0 contract).
  int64_t inc_out = 0;
  ASSERT_TRUE(db->IncrBy("ephem", 5, &inc_out).ok());
  EXPECT_EQ(inc_out, int64_t{15});
  ASSERT_TRUE(db->Ttl("ephem", &ttl_sec).ok());
  EXPECT_GE(ttl_sec, int64_t{2});

  // Advance past expiry -> Get returns nullopt, Ttl returns -2.
  clock.AdvanceMs(2500);
  ASSERT_TRUE(db->Get("ephem", &val).ok());
  EXPECT_FALSE(val.has_value());
  ASSERT_TRUE(db->Ttl("ephem", &ttl_sec).ok());
  EXPECT_EQ(ttl_sec, int64_t{-2});

  // INCRBY on missing/expired key starts from 0; overflow detection.
  ASSERT_TRUE(db->IncrBy("counter", -7, &inc_out).ok());
  EXPECT_EQ(inc_out, int64_t{-7});
  ASSERT_TRUE(db->Set("maxint", std::to_string(std::numeric_limits<int64_t>::max())).ok());
  EXPECT_EQ(db->IncrBy("maxint", 1, &inc_out).code, StatusCode::kOverflow);
  ASSERT_TRUE(db->Set("notint", "12abc").ok());
  EXPECT_EQ(db->IncrBy("notint", 1, &inc_out).code, StatusCode::kInvalidArgument);

  // GET returns WRONGTYPE for non-string keys (MGET nil_on_wrongtype is covered in GetBatch).
  int64_t added = 0;
  ASSERT_TRUE(HSetViews(*db, "myhash", {{"f", "v"}}, &added).ok());
  EXPECT_EQ(db->Get("myhash", &val).code, StatusCode::kWrongType);

  // SET overwrites any existing compound type cleanly.
  ASSERT_TRUE(db->Set("myhash", "now_string").ok());
  KeyType kt = KeyType::kNone;
  ASSERT_TRUE(db->Type("myhash", &kt).ok());
  EXPECT_EQ(kt, KeyType::kString);
  ASSERT_TRUE(db->Get("myhash", &val).ok());
  ASSERT_TRUE(val.has_value());
  EXPECT_EQ(*val, std::string("now_string"));
}

KV_TEST(HashCrudDuplicateFieldsAndEmptyAutoDelete) {
  kvstore::test::TempDir dir("kv_hash");
  auto db = OpenTestDb(dir.Path());
  ASSERT_TRUE(db != nullptr);

  int64_t added = 0;
  // Duplicate field in one HSET: last value wins, counted once.
  ASSERT_TRUE(HSetViews(*db, "h", {{"f1", "v1"}, {"f2", "v2"}, {"f1", "v1_new"}}, &added).ok());
  EXPECT_EQ(added, int64_t{2});

  std::optional<std::string> v;
  ASSERT_TRUE(db->HGet("h", "f1", &v).ok());
  ASSERT_TRUE(v.has_value());
  EXPECT_EQ(*v, std::string("v1_new"));
  ASSERT_TRUE(db->HGet("h", "absent", &v).ok());
  EXPECT_FALSE(v.has_value());

  // Updating existing + adding one new field -> added == 1.
  ASSERT_TRUE(HSetViews(*db, "h", {{"f2", "v2_new"}, {"f3", "v3"}}, &added).ok());
  EXPECT_EQ(added, int64_t{1});

  std::vector<FieldValue> all;
  ASSERT_TRUE(db->HGetAll("h", &all).ok());
  ASSERT_TRUE(all.size() == 3);
  std::map<std::string, std::string> kv;
  for (const auto& fv : all) kv[fv.field] = fv.value;
  EXPECT_EQ(kv["f1"], std::string("v1_new"));
  EXPECT_EQ(kv["f2"], std::string("v2_new"));
  EXPECT_EQ(kv["f3"], std::string("v3"));

  // HDEL with duplicate field names and absent fields.
  int64_t removed = 0;
  ASSERT_TRUE(db->HDel("h", {"f1", "f1", "missing"}, &removed).ok());
  EXPECT_EQ(removed, int64_t{1});

  // Delete remaining fields -> metadata must be auto-deleted (EXISTS=false, TYPE=none).
  ASSERT_TRUE(db->HDel("h", {"f2", "f3"}, &removed).ok());
  EXPECT_EQ(removed, int64_t{2});
  bool exists = true;
  ASSERT_TRUE(db->Exists("h", &exists).ok());
  EXPECT_FALSE(exists);
  KeyType kt = KeyType::kHash;
  ASSERT_TRUE(db->Type("h", &kt).ok());
  EXPECT_EQ(kt, KeyType::kNone);
}

KV_TEST(ListPushPopRangeNegativeIndicesAndEmptyAutoDelete) {
  kvstore::test::TempDir dir("kv_list");
  auto db = OpenTestDb(dir.Path());
  ASSERT_TRUE(db != nullptr);

  // LPUSH a b c yields [c, b, a].
  int64_t len = 0;
  ASSERT_TRUE(db->LPush("l", {"a", "b", "c"}, &len).ok());
  EXPECT_EQ(len, int64_t{3});

  // RPUSH d e yields [c, b, a, d, e].
  ASSERT_TRUE(db->RPush("l", {"d", "e"}, &len).ok());
  EXPECT_EQ(len, int64_t{5});

  std::vector<std::string> range;
  ASSERT_TRUE(db->LRange("l", 0, -1, &range).ok());
  EXPECT_EQ(range, (std::vector<std::string>{"c", "b", "a", "d", "e"}));

  ASSERT_TRUE(db->LRange("l", 1, 3, &range).ok());
  EXPECT_EQ(range, (std::vector<std::string>{"b", "a", "d"}));

  ASSERT_TRUE(db->LRange("l", -2, -1, &range).ok());
  EXPECT_EQ(range, (std::vector<std::string>{"d", "e"}));

  // Out-of-range clamping and empty slices.
  ASSERT_TRUE(db->LRange("l", -100, 100, &range).ok());
  EXPECT_EQ(range.size(), size_t{5});
  ASSERT_TRUE(db->LRange("l", 3, 1, &range).ok());
  EXPECT_TRUE(range.empty());
  ASSERT_TRUE(db->LRange("l", 10, 20, &range).ok());
  EXPECT_TRUE(range.empty());

  // LPOP drains in order and deletes key when empty.
  std::optional<std::string> elem;
  const std::vector<std::string> expected = {"c", "b", "a", "d", "e"};
  for (const auto& exp : expected) {
    ASSERT_TRUE(db->LPop("l", &elem).ok());
    ASSERT_TRUE(elem.has_value());
    EXPECT_EQ(*elem, exp);
  }
  ASSERT_TRUE(db->LPop("l", &elem).ok());
  EXPECT_FALSE(elem.has_value());

  bool exists = true;
  ASSERT_TRUE(db->Exists("l", &exists).ok());
  EXPECT_FALSE(exists);
}

KV_TEST(SetAddRemIsMemberMembersAndEmptyAutoDelete) {
  kvstore::test::TempDir dir("kv_set");
  auto db = OpenTestDb(dir.Path());
  ASSERT_TRUE(db != nullptr);

  int64_t added = 0;
  ASSERT_TRUE(SAddViews(*db, "s", {"m1", "m2", "m1", "m3"}, &added).ok());
  EXPECT_EQ(added, int64_t{3});

  bool is_mem = false;
  ASSERT_TRUE(db->SIsMember("s", "m2", &is_mem).ok());
  EXPECT_TRUE(is_mem);
  ASSERT_TRUE(db->SIsMember("s", "m9", &is_mem).ok());
  EXPECT_FALSE(is_mem);

  std::vector<std::string> members;
  ASSERT_TRUE(db->SMembers("s", &members).ok());
  std::sort(members.begin(), members.end());
  EXPECT_EQ(members, (std::vector<std::string>{"m1", "m2", "m3"}));

  int64_t removed = 0;
  ASSERT_TRUE(db->SRem("s", {"m2", "m2", "absent"}, &removed).ok());
  EXPECT_EQ(removed, int64_t{1});

  ASSERT_TRUE(db->SRem("s", {"m1", "m3"}, &removed).ok());
  EXPECT_EQ(removed, int64_t{2});
  bool exists = true;
  ASSERT_TRUE(db->Exists("s", &exists).ok());
  EXPECT_FALSE(exists);
}

KV_TEST(ZSetAddUpdateRemScoreRangeAndOrdering) {
  kvstore::test::TempDir dir("kv_zset");
  auto db = OpenTestDb(dir.Path());
  ASSERT_TRUE(db != nullptr);

  // NaN must be rejected cleanly.
  int64_t added = 0;
  EXPECT_EQ(db->ZAdd("z", {{std::numeric_limits<double>::quiet_NaN(), "bad"}}, &added).code,
            StatusCode::kInvalidArgument);

  // Duplicate member in single ZADD uses last score, counted once.
  ASSERT_TRUE(
      db->ZAdd("z",
               {{2.5, "b"}, {-1.0, "neg"}, {1.0, "aa"}, {1.0, "a"}, {9.0, "b"}, {-0.0, "zero"}},
               &added)
          .ok());
  EXPECT_EQ(added, int64_t{5});

  std::optional<double> score;
  ASSERT_TRUE(db->ZScore("z", "b", &score).ok());
  ASSERT_TRUE(score.has_value());
  EXPECT_EQ(*score, 9.0);
  ASSERT_TRUE(db->ZScore("z", "missing", &score).ok());
  EXPECT_FALSE(score.has_value());

  // Ascending score order with lexicographical tie-breaking on equal scores.
  std::vector<ScoreMember> out;
  ASSERT_TRUE(db->ZRange("z", 0, -1, &out).ok());
  ASSERT_TRUE(out.size() == 5);
  EXPECT_EQ(out[0].member, std::string("neg"));
  EXPECT_EQ(out[0].score, -1.0);
  EXPECT_EQ(out[1].member, std::string("zero"));
  EXPECT_EQ(out[1].score, 0.0);
  EXPECT_EQ(out[2].member, std::string("a"));
  EXPECT_EQ(out[2].score, 1.0);
  EXPECT_EQ(out[3].member, std::string("aa"));
  EXPECT_EQ(out[3].score, 1.0);
  EXPECT_EQ(out[4].member, std::string("b"));
  EXPECT_EQ(out[4].score, 9.0);

  // Update existing member's score: must replace old zset_score entry cleanly, added == 0.
  ASSERT_TRUE(db->ZAdd("z", {{-5.0, "b"}}, &added).ok());
  EXPECT_EQ(added, int64_t{0});
  ASSERT_TRUE(db->ZRange("z", 0, -1, &out).ok());
  ASSERT_TRUE(out.size() == 5);
  EXPECT_EQ(out[0].member, std::string("b"));
  EXPECT_EQ(out[0].score, -5.0);

  // Negative slice.
  ASSERT_TRUE(db->ZRange("z", -2, -1, &out).ok());
  ASSERT_TRUE(out.size() == 2);
  EXPECT_EQ(out[0].member, std::string("a"));
  EXPECT_EQ(out[1].member, std::string("aa"));

  // ZREM removes from both CFs and deletes metadata when empty.
  int64_t removed = 0;
  ASSERT_TRUE(db->ZRem("z", {"b", "b", "none"}, &removed).ok());
  EXPECT_EQ(removed, int64_t{1});
  ASSERT_TRUE(db->ZScore("z", "b", &score).ok());
  EXPECT_FALSE(score.has_value());

  ASSERT_TRUE(db->ZRem("z", {"neg", "zero", "a", "aa"}, &removed).ok());
  EXPECT_EQ(removed, int64_t{4});
  bool exists = true;
  ASSERT_TRUE(db->Exists("z", &exists).ok());
  EXPECT_FALSE(exists);
}

KV_TEST(GenericDelVersionIsolationExpireTtlWrongTypeAndReopenPersistence) {
  kvstore::test::TempDir dir("kv_generic");
  FakeClock clock;

  {
    auto db = OpenTestDb(dir.Path(), &clock);
    ASSERT_TRUE(db != nullptr);

    // Populate compound key, then DEL (O(1)), then recreate same key with new fields:
    // old fields must NEVER leak into the new version.
    int64_t cnt = 0;
    ASSERT_TRUE(HSetViews(*db, "k", {{"old_f", "old_v"}}, &cnt).ok());
    bool deleted = false;
    ASSERT_TRUE(db->Delete("k", &deleted).ok());
    EXPECT_TRUE(deleted);
    ASSERT_TRUE(db->Delete("k", &deleted).ok());
    EXPECT_FALSE(deleted);

    ASSERT_TRUE(HSetViews(*db, "k", {{"new_f", "new_v"}}, &cnt).ok());
    std::vector<FieldValue> fields;
    ASSERT_TRUE(db->HGetAll("k", &fields).ok());
    ASSERT_TRUE(fields.size() == 1);
    EXPECT_EQ(fields[0].field, std::string("new_f"));
    EXPECT_EQ(fields[0].value, std::string("new_v"));

    // EXPIRE + TTL + passive expiration + recreate version isolation.
    bool updated = false;
    ASSERT_TRUE(db->Expire("k", 10, &updated).ok());
    EXPECT_TRUE(updated);
    int64_t ttl = 0;
    ASSERT_TRUE(db->Ttl("k", &ttl).ok());
    EXPECT_EQ(ttl, int64_t{10});

    clock.AdvanceMs(10000);
    ASSERT_TRUE(db->Ttl("k", &ttl).ok());
    EXPECT_EQ(ttl, int64_t{-2});
    ASSERT_TRUE(db->HGetAll("k", &fields).ok());
    EXPECT_TRUE(fields.empty());

    // EXPIRE <= 0 immediately deletes existing key.
    ASSERT_TRUE(db->Set("ephem2", "v").ok());
    ASSERT_TRUE(db->Expire("ephem2", 0, &updated).ok());
    EXPECT_TRUE(updated);
    bool exists = true;
    ASSERT_TRUE(db->Exists("ephem2", &exists).ok());
    EXPECT_FALSE(exists);

    // WRONGTYPE matrix check.
    ASSERT_TRUE(db->Set("s_key", "val").ok());
    std::optional<std::string> tmp;
    EXPECT_EQ(db->HGet("s_key", "f", &tmp).code, StatusCode::kWrongType);
    EXPECT_EQ(db->LPop("s_key", &tmp).code, StatusCode::kWrongType);
    bool is_mem = false;
    EXPECT_EQ(db->SIsMember("s_key", "m", &is_mem).code, StatusCode::kWrongType);
    std::optional<double> sc;
    EXPECT_EQ(db->ZScore("s_key", "m", &sc).code, StatusCode::kWrongType);

    // Persist one key of each type to verify reopen durability.
    ASSERT_TRUE(db->Set("p_str", "hello").ok());
    ASSERT_TRUE(HSetViews(*db, "p_hash", {{"hf", "hv"}}, &cnt).ok());
    ASSERT_TRUE(db->RPush("p_list", {"le1", "le2"}, &cnt).ok());
    ASSERT_TRUE(SAddViews(*db, "p_set", {"sm1"}, &cnt).ok());
    ASSERT_TRUE(db->ZAdd("p_zset", {{3.5, "zm1"}}, &cnt).ok());
  }

  // Reopen the same RocksDB directory and verify all 5 types survived.
  {
    auto db = OpenTestDb(dir.Path(), &clock);
    ASSERT_TRUE(db != nullptr);

    std::optional<std::string> sv;
    ASSERT_TRUE(db->Get("p_str", &sv).ok());
    ASSERT_TRUE(sv.has_value());
    EXPECT_EQ(*sv, std::string("hello"));

    ASSERT_TRUE(db->HGet("p_hash", "hf", &sv).ok());
    ASSERT_TRUE(sv.has_value());
    EXPECT_EQ(*sv, std::string("hv"));

    std::vector<std::string> lout;
    ASSERT_TRUE(db->LRange("p_list", 0, -1, &lout).ok());
    EXPECT_EQ(lout, (std::vector<std::string>{"le1", "le2"}));

    bool is_mem = false;
    ASSERT_TRUE(db->SIsMember("p_set", "sm1", &is_mem).ok());
    EXPECT_TRUE(is_mem);

    std::optional<double> sc;
    ASSERT_TRUE(db->ZScore("p_zset", "zm1", &sc).ok());
    ASSERT_TRUE(sc.has_value());
    EXPECT_EQ(*sc, 3.5);
  }
}

KV_TEST(CompoundPrefixScanBoundariesAndLargeHashGetAll) {
  kvstore::test::TempDir dir("kv_scan_bounds");
  auto db = OpenTestDb(dir.Path());
  ASSERT_TRUE(db != nullptr);

  // Neighboring keys (including binary 0xFF bytes) must not leak across iterate_upper_bound.
  const std::string k_ff("\xff\xff", 2);
  const std::string k_ff_next("\xff\xff\x01", 3);
  int64_t added = 0;

  std::vector<FieldValue> large_fields;
  std::vector<FieldValueView> large_views;
  large_fields.reserve(2000);
  large_views.reserve(2000);
  for (int i = 0; i < 2000; ++i) {
    large_fields.push_back({"f_" + std::to_string(i), "v_" + std::to_string(i)});
    large_views.push_back({large_fields.back().field, large_fields.back().value});
  }
  ASSERT_TRUE(db->HSet("h_a", large_views.data(), large_views.size(), &added).ok());
  EXPECT_EQ(added, int64_t{2000});
  ASSERT_TRUE(HSetViews(*db, "h_b", {{"other_f", "other_v"}}, &added).ok());
  ASSERT_TRUE(HSetViews(*db, k_ff, {{"ff_f", "ff_v"}}, &added).ok());
  ASSERT_TRUE(HSetViews(*db, k_ff_next, {{"ff2_f", "ff2_v"}}, &added).ok());

  std::vector<FieldValue> h_out;
  ASSERT_TRUE(db->HGetAll("h_a", &h_out).ok());
  EXPECT_EQ(h_out.size(), size_t{2000});
  ASSERT_TRUE(db->HGetAll(k_ff, &h_out).ok());
  ASSERT_TRUE(h_out.size() == 1);
  EXPECT_EQ(h_out[0].field, std::string("ff_f"));
  EXPECT_EQ(h_out[0].value, std::string("ff_v"));

  // Set, List, ZSet with adjacent keys verify upper-bound isolation as well.
  const std::string k_ff_set("\xff\xff_s", 4);
  ASSERT_TRUE(SAddViews(*db, k_ff_set, {"m1", "m2"}, &added).ok());
  ASSERT_TRUE(SAddViews(*db, "s_a", {"sa1"}, &added).ok());
  ASSERT_TRUE(SAddViews(*db, "s_b", {"sb1"}, &added).ok());
  std::vector<std::string> sm_out;
  ASSERT_TRUE(db->SMembers("s_a", &sm_out).ok());
  EXPECT_EQ(sm_out, (std::vector<std::string>{"sa1"}));
  ASSERT_TRUE(db->SMembers(k_ff_set, &sm_out).ok());
  EXPECT_EQ(sm_out.size(), size_t{2});

  int64_t len = 0;
  ASSERT_TRUE(db->RPush("l_a", {"la1", "la2"}, &len).ok());
  ASSERT_TRUE(db->RPush("l_b", {"lb1"}, &len).ok());
  std::vector<std::string> lr_out;
  ASSERT_TRUE(db->LRange("l_a", 0, -1, &lr_out).ok());
  EXPECT_EQ(lr_out, (std::vector<std::string>{"la1", "la2"}));

  ASSERT_TRUE(db->ZAdd("z_a", {{1.0, "za1"}, {2.0, "za2"}}, &added).ok());
  ASSERT_TRUE(db->ZAdd("z_b", {{0.5, "zb1"}}, &added).ok());
  std::vector<ScoreMember> zr_out;
  ASSERT_TRUE(db->ZRange("z_a", 0, -1, &zr_out).ok());
  ASSERT_TRUE(zr_out.size() == 2);
  EXPECT_EQ(zr_out[0].member, std::string("za1"));
  EXPECT_EQ(zr_out[1].member, std::string("za2"));
}

KV_TEST(BatchReadWriteApisDuplicateKeysWrongTypeAndHSetOverwritePersistence) {
  kvstore::test::TempDir dir("kv_batch_apis");
  FakeClock clock;
  clock.AdvanceMs(5000000ULL);

  {
    auto db = OpenTestDb(dir.Path(), &clock);
    ASSERT_TRUE(db != nullptr);

    // 1. SetBatch with distinct keys, repeated key (last write wins), valid TTL, and invalid TTL.
    SetOptions valid_ttl;
    valid_ttl.ttl_ms = 5000;
    SetOptions bad_ttl;
    bad_ttl.ttl_ms = 0;
    std::vector<SetBatchItem> set_items = {
        {"k1", "v1", {}},
        {"k2", "v2_old", {}},
        {"k2", "v2_new", {}},
        {"k_ttl", "alive", valid_ttl},
        {"k_bad", "ignored", bad_ttl},
    };
    std::vector<StorageStatus> statuses;
    db->SetBatch(set_items, &statuses);
    ASSERT_TRUE(statuses.size() == 5);
    EXPECT_TRUE(statuses[0].ok());
    EXPECT_TRUE(statuses[1].ok());
    EXPECT_TRUE(statuses[2].ok());
    EXPECT_TRUE(statuses[3].ok());
    EXPECT_EQ(statuses[4].code, StatusCode::kInvalidArgument);

    // 2. GetBatch (plain vs nil_on_wrongtype) + expiration check.
    int64_t added = 0;
    const FieldValueView single_fv{"f1", "hv1"};
    ASSERT_TRUE(db->HSet("hash_k", &single_fv, 1, &added).ok());
    EXPECT_EQ(added, int64_t{1});

    std::vector<std::optional<std::string>> vals;
    db->GetBatch({"k1", "k2", "k_ttl", "k_bad", "hash_k"}, &vals, &statuses, false);
    ASSERT_TRUE(vals.size() == 5);
    ASSERT_TRUE(statuses.size() == 5);
    EXPECT_EQ(*vals[0], std::string("v1"));
    EXPECT_EQ(*vals[1], std::string("v2_new"));
    EXPECT_EQ(*vals[2], std::string("alive"));
    EXPECT_FALSE(vals[3].has_value());
    EXPECT_EQ(statuses[4].code, StatusCode::kWrongType);

    db->GetBatch({"k1", "hash_k"}, &vals, &statuses, /*nil_on_wrongtype=*/true);
    EXPECT_TRUE(statuses[1].ok());
    EXPECT_FALSE(vals[1].has_value());

    // Advance past k_ttl's 5000 ms TTL and verify GetBatch hides expired keys passively.
    clock.AdvanceMs(5000);
    db->GetBatch({"k1", "k_ttl"}, &vals, &statuses, /*nil_on_wrongtype=*/false);
    ASSERT_TRUE(vals.size() == 2);
    ASSERT_TRUE(statuses.size() == 2);
    EXPECT_TRUE(statuses[0].ok());
    ASSERT_TRUE(vals[0].has_value());
    EXPECT_EQ(*vals[0], std::string("v1"));
    EXPECT_TRUE(statuses[1].ok());
    EXPECT_FALSE(vals[1].has_value());

    // 3. HSetBatch with repeated keys in the same batch, WrongType, and existing-field overwrite
    // (which skips metadata_cf rewrite when added == 0).
    std::vector<FieldValueView> fvs = {
        {"f1", "hv1_updated"},  // overwrite existing field on hash_k -> added 0
        {"f2", "hv2"},          // add new field on hash_k (repeated key!) -> added 1
        {"f2", "hv2_final"},    // overwrite just-added field on hash_k (repeated key!) -> added 0
        {"a", "1"},             // new hash h_new
        {"x", "y"},             // WrongType on k1 (String)
    };
    std::vector<HSetBatchItem> hitems = {
        {"hash_k", &fvs[0], 1}, {"hash_k", &fvs[1], 1}, {"hash_k", &fvs[2], 1},
        {"h_new", &fvs[3], 1},  {"k1", &fvs[4], 1},
    };
    std::vector<int64_t> added_counts;
    db->HSetBatch(hitems, &added_counts, &statuses);
    ASSERT_TRUE(added_counts.size() == 5);
    ASSERT_TRUE(statuses.size() == 5);
    EXPECT_TRUE(statuses[0].ok());
    EXPECT_EQ(added_counts[0], int64_t{0});
    EXPECT_TRUE(statuses[1].ok());
    EXPECT_EQ(added_counts[1], int64_t{1});
    EXPECT_TRUE(statuses[2].ok());
    EXPECT_EQ(added_counts[2], int64_t{0});
    EXPECT_TRUE(statuses[3].ok());
    EXPECT_EQ(added_counts[3], int64_t{1});
    EXPECT_EQ(statuses[4].code, StatusCode::kWrongType);

    // 4. HGetBatch across hit, miss, and WrongType.
    db->HGetBatch({{"hash_k", "f1"}, {"hash_k", "f2"}, {"hash_k", "missing"}, {"k1", "f1"}}, &vals,
                  &statuses);
    ASSERT_TRUE(vals.size() == 4);
    EXPECT_EQ(*vals[0], std::string("hv1_updated"));
    EXPECT_EQ(*vals[1], std::string("hv2_final"));
    EXPECT_FALSE(vals[2].has_value());
    EXPECT_EQ(statuses[3].code, StatusCode::kWrongType);

    // 5. SAddBatch with repeated keys & SIsMemberBatch.
    std::vector<std::string_view> mems = {"m1", "m1", "m2", "m3"};
    std::vector<SAddBatchItem> sitems = {
        {"s1", &mems[0], 1},
        {"s1", &mems[1], 1},  // duplicate member on repeated key -> added 0
        {"s1", &mems[2], 1},  // new member on repeated key -> added 1
        {"k1", &mems[3], 1},  // WrongType
    };
    db->SAddBatch(sitems, &added_counts, &statuses);
    EXPECT_EQ(added_counts[0], int64_t{1});
    EXPECT_EQ(added_counts[1], int64_t{0});
    EXPECT_EQ(added_counts[2], int64_t{1});
    EXPECT_EQ(statuses[3].code, StatusCode::kWrongType);

    std::vector<bool> members_out;
    db->SIsMemberBatch({{"s1", "m1"}, {"s1", "m2"}, {"s1", "nope"}, {"k1", "m1"}}, &members_out,
                       &statuses);
    EXPECT_TRUE(members_out[0]);
    EXPECT_TRUE(members_out[1]);
    EXPECT_FALSE(members_out[2]);
    EXPECT_EQ(statuses[3].code, StatusCode::kWrongType);
  }

  // Reopen DB and confirm metadata size + overwritten hash fields survived cleanly.
  {
    auto db = OpenTestDb(dir.Path(), &clock);
    ASSERT_TRUE(db != nullptr);
    std::vector<FieldValue> all;
    ASSERT_TRUE(db->HGetAll("hash_k", &all).ok());
    EXPECT_EQ(all.size(), size_t{2});
    std::optional<std::string> v;
    ASSERT_TRUE(db->HGet("hash_k", "f1", &v).ok() && v.has_value());
    EXPECT_EQ(*v, std::string("hv1_updated"));
    ASSERT_TRUE(db->HGet("hash_k", "f2", &v).ok() && v.has_value());
    EXPECT_EQ(*v, std::string("hv2_final"));
  }
}

KV_TEST(BatchWriteNullSliceInputsReturnInvalidArgumentWithoutCrashing) {
  kvstore::test::TempDir dir("kv_batch_null");
  auto db = OpenTestDb(dir.Path());
  ASSERT_TRUE(db != nullptr);

  const FieldValueView valid_fv{"f1", "v1"};
  std::vector<HSetBatchItem> hitems = {
      {"good_h1", &valid_fv, 1},
      {"bad_h", nullptr, 1},
      {"good_h2", &valid_fv, 1},
  };
  std::vector<int64_t> added_counts;
  std::vector<StorageStatus> statuses;
  db->HSetBatch(hitems, &added_counts, &statuses);
  ASSERT_TRUE(statuses.size() == 3);
  EXPECT_TRUE(statuses[0].ok());
  EXPECT_EQ(added_counts[0], int64_t{1});
  EXPECT_EQ(statuses[1].code, StatusCode::kInvalidArgument);
  EXPECT_EQ(added_counts[1], int64_t{0});
  EXPECT_TRUE(statuses[2].ok());
  EXPECT_EQ(added_counts[2], int64_t{1});

  const std::string_view valid_mem = "m1";
  std::vector<SAddBatchItem> sitems = {
      {"good_s1", &valid_mem, 1},
      {"bad_s", nullptr, 1},
      {"good_s2", &valid_mem, 1},
  };
  db->SAddBatch(sitems, &added_counts, &statuses);
  ASSERT_TRUE(statuses.size() == 3);
  EXPECT_TRUE(statuses[0].ok());
  EXPECT_EQ(added_counts[0], int64_t{1});
  EXPECT_EQ(statuses[1].code, StatusCode::kInvalidArgument);
  EXPECT_EQ(added_counts[1], int64_t{0});
  EXPECT_TRUE(statuses[2].ok());
  EXPECT_EQ(added_counts[2], int64_t{1});

  std::optional<std::string> hv;
  ASSERT_TRUE(db->HGet("good_h1", "f1", &hv).ok() && hv.has_value());
  EXPECT_EQ(*hv, std::string("v1"));
  ASSERT_TRUE(db->HGet("good_h2", "f1", &hv).ok() && hv.has_value());
  EXPECT_EQ(*hv, std::string("v1"));
  bool is_mem = false;
  ASSERT_TRUE(db->SIsMember("good_s1", "m1", &is_mem).ok() && is_mem);
  ASSERT_TRUE(db->SIsMember("good_s2", "m1", &is_mem).ok() && is_mem);

  int64_t cnt = 0;
  EXPECT_EQ(db->HSet("good_h1", nullptr, 1, &cnt).code, StatusCode::kInvalidArgument);
  EXPECT_EQ(db->SAdd("good_s1", nullptr, 1, &cnt).code, StatusCode::kInvalidArgument);
}

KV_TEST_MAIN()
