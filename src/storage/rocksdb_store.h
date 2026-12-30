#pragma once

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <vector>

#include "rocksdb/db.h"
#include "storage/encoding.h"
#include "storage/storage_engine.h"
#include "storage/wal_op.h"

namespace kvstore::storage {

#if defined(__aarch64__) || defined(__arm64__)
inline constexpr size_t kStorageCacheLine = 128;
#else
inline constexpr size_t kStorageCacheLine = 64;
#endif

inline constexpr const char* kMetadataColumnFamily = "metadata";
inline constexpr const char* kZSetScoreColumnFamily = "zset_score";
inline constexpr const char* kReplicationColumnFamily = "replication";

inline constexpr std::string_view kReplSelfIdKey = "self_repl_id";
inline constexpr std::string_view kReplReplicaStateKey = "replica_state";
inline constexpr std::string_view kReplMinVersionKey = "min_version";

// Compact WAL-internal LogData marker for master SET operations (reconstructed from the
// immediately preceding PutCF on metadata_cf, avoiding double-storing large string values in WAL).
inline constexpr std::string_view kCompactSetLogMagic = "KVOS";
inline constexpr uint8_t kCompactSetLogVersion = 1;
inline constexpr size_t kCompactSetLogBytes = 4 + 1 + 8;

class ArchivedWalTrimmer;

// Cache-line-striped read-write lock: normal read/write ops acquire only their thread's own
// cache-line-aligned stripe (zero cross-core cacheline bouncing), while rare DB-wide swap /
// repl_id resets acquire all stripes in fixed ascending order.
class StripedSharedMutex {
 public:
  static constexpr size_t kNumStripes = 64;

  std::shared_lock<std::shared_mutex> LockShared() const {
    return std::shared_lock<std::shared_mutex>(stripes_[ThreadSlot()].mu);
  }

  class UniqueGuard {
   public:
    explicit UniqueGuard(StripedSharedMutex& owner) {
      locks_.reserve(kNumStripes);
      for (auto& stripe : owner.stripes_) {
        locks_.emplace_back(stripe.mu);
      }
    }
    UniqueGuard(const UniqueGuard&) = delete;
    UniqueGuard& operator=(const UniqueGuard&) = delete;

   private:
    std::vector<std::unique_lock<std::shared_mutex>> locks_;
  };

  UniqueGuard LockUnique() { return UniqueGuard(*this); }

 private:
  struct alignas(kStorageCacheLine) Stripe {
    mutable std::shared_mutex mu;
  };

  static size_t ThreadSlot() noexcept {
    static std::atomic<size_t> next_slot{0};
    thread_local const size_t slot =
        next_slot.fetch_add(1, std::memory_order_relaxed) % kNumStripes;
    return slot;
  }

  Stripe stripes_[kNumStripes];
};

struct WriteContext {
  bool is_replica_apply{false};
  uint64_t override_now_ms{0};
  std::string_view replica_master_repl_id;
  uint64_t replica_seq_end{0};
  bool batch_committed{false};
};

struct CompoundWriteMeta {
  Metadata meta;
  bool existed_before{false};
  bool ok{true};
};

// Finds the maximal contiguous run starting at `pos` of items satisfying `has_work` with distinct
// `.key` values, preserving duplicate-key execution order across consecutive runs.
template <typename Item, typename Pred>
size_t FindDistinctKeyRunEnd(const std::vector<Item>& items, size_t pos, Pred has_work) {
  const size_t n = items.size();
  size_t run_end = pos + 1;
  while (run_end < n && has_work(items[run_end])) {
    bool dup = false;
    for (size_t j = pos; j < run_end; ++j) {
      if (items[j].key == items[run_end].key) {
        dup = true;
        break;
      }
    }
    if (dup) break;
    ++run_end;
  }
  return run_end;
}

// Private RocksDB state owned by StorageEngine::Impl.
// Never included by public headers or modules outside src/storage/.
struct StorageEngine::Impl {  // NOLINT(clang-analyzer-optin.performance.Padding) -- cache-line
                              // isolation
  // Striped lock table is kStorageCacheLine-aligned; place first to avoid leading padding.
  mutable StripedSharedMutex db_mu;
  StorageOptions options;
  std::unique_ptr<rocksdb::DB> db;
  rocksdb::ColumnFamilyHandle* default_cf{nullptr};
  rocksdb::ColumnFamilyHandle* metadata_cf{nullptr};
  rocksdb::ColumnFamilyHandle* zset_score_cf{nullptr};
  rocksdb::ColumnFamilyHandle* repl_cf{nullptr};
  std::shared_ptr<ArchivedWalTrimmer> wal_trimmer;
  std::string self_repl_id;
  std::function<uint64_t()> clock_ms;
  uint32_t metadata_cf_id{0};

  // Monotonic compound-key version generator isolated from read-mostly fields.
  alignas(kStorageCacheLine) VersionGenerator version_gen;

  // Monotonic sequence tracker + CV for lock-order-safe WAL waiter wakeup (never acquires db_mu
  // under write_mu). write_waiters avoids touching write_mu/CV when no replica is waiting.
  alignas(kStorageCacheLine) mutable std::atomic<uint32_t> write_waiters{0};
  mutable std::mutex write_mu;
  mutable std::condition_variable write_cv;
  std::atomic<uint64_t> last_committed_seq{0};

  ~Impl();

  StorageStatus OpenDbUnlocked();
  void CloseDbUnlocked();
  void NotifyWriteCommitted();

  uint64_t NowMs(const WriteContext* ctx = nullptr) const;
  uint64_t NextVersion();

  bool IsExpiredLazy(const Metadata& meta, uint64_t* cached_now_ms, bool* has_now) const {
    if (meta.expire_ms == 0) return false;
    if (!*has_now) {
      *cached_now_ms = NowMs();
      *has_now = true;
    }
    return meta.expire_ms <= *cached_now_ms;
  }

  StorageStatus ReadMetadata(std::string_view key, Metadata* out,
                             const uint64_t* fixed_now_ms = nullptr, std::string* raw_out = nullptr,
                             uint64_t* used_now_ms = nullptr) const;
  StorageStatus ReadCompoundForRead(std::string_view key, KeyType expected_type, Metadata* out,
                                    const uint64_t* fixed_now_ms = nullptr) const;
  StorageStatus ReadCompoundForWriteAt(std::string_view key, KeyType expected_type, uint64_t now_ms,
                                       Metadata* out);
  void MultiGetCompoundSubkeys(
      KeyType expected_type,
      const std::vector<std::pair<std::string_view, std::string_view>>& key_subkeys,
      std::vector<size_t>* sub_indices, std::vector<rocksdb::PinnableSlice>* sub_vals,
      std::vector<rocksdb::Status>* sub_rs, std::vector<StorageStatus>* statuses) const;
  void MultiGetCompoundMetaForWrite(KeyType expected_type, uint64_t now_ms,
                                    const std::vector<rocksdb::Slice>& meta_slices,
                                    const std::vector<size_t>& item_indices,
                                    std::vector<CompoundWriteMeta>* out_metas,
                                    std::vector<StorageStatus>* statuses);
  std::unique_ptr<rocksdb::Iterator> NewCompoundPrefixIterator(rocksdb::ColumnFamilyHandle* cf,
                                                               std::string_view prefix,
                                                               std::string* upper_bound,
                                                               rocksdb::Slice* upper_slice) const;

  StorageStatus CommitWriteBatch(rocksdb::WriteBatch* batch, std::string_view log_data,
                                 WriteContext* ctx = nullptr);
  StorageStatus WriteBatchWithOp(rocksdb::WriteBatch* batch, const WalOp& op,
                                 WriteContext* ctx = nullptr);
  StorageStatus WriteBatchWithCompactSet(rocksdb::WriteBatch* batch, uint64_t write_ts_ms,
                                         WriteContext* ctx = nullptr);
  StorageStatus PersistReplicaStateOnlyUnlocked(std::string_view master_repl_id,
                                                uint64_t applied_master_seq);

  // Internal unlocked write implementations (caller holds shared_lock<db_mu>).
  StorageStatus DeleteInternal(std::string_view key, bool* deleted, WriteContext* ctx);
  StorageStatus PExpireAtInternal(std::string_view key, uint64_t expire_at_ms, bool* updated,
                                  WriteContext* ctx);
  StorageStatus SetWithExpireAtInternal(std::string_view key, std::string_view value,
                                        uint64_t expire_at_ms, uint64_t write_ts_ms,
                                        WriteContext* ctx);
  StorageStatus IncrByInternal(std::string_view key, int64_t delta, int64_t* new_value,
                               WriteContext* ctx);
  StorageStatus HSetInternal(std::string_view key, const FieldValueView* fields, size_t field_count,
                             int64_t* added_count, WriteContext* ctx);
  StorageStatus RemoveCompoundSubkeysInternal(std::string_view key, KeyType expected_type,
                                              WalOpType wal_op_type,
                                              const std::vector<std::string>& subkeys,
                                              int64_t* removed_count, WriteContext* ctx);
  StorageStatus LPushInternal(std::string_view key, const std::vector<std::string>& elements,
                              int64_t* new_len, WriteContext* ctx);
  StorageStatus RPushInternal(std::string_view key, const std::vector<std::string>& elements,
                              int64_t* new_len, WriteContext* ctx);
  StorageStatus LPopInternal(std::string_view key, std::optional<std::string>* value,
                             WriteContext* ctx);
  StorageStatus SAddInternal(std::string_view key, const std::string_view* members,
                             size_t member_count, int64_t* added_count, WriteContext* ctx);
  StorageStatus ZAddInternal(std::string_view key, const std::vector<ScoreMember>& members,
                             int64_t* added_count, WriteContext* ctx);
  StorageStatus ZRemInternal(std::string_view key, const std::vector<std::string>& members,
                             int64_t* removed_count, WriteContext* ctx);
};

std::string EncodeReplicaPersistState(const ReplicaPersistState& state);
bool DecodeReplicaPersistState(std::string_view raw, ReplicaPersistState* out);
std::string GenerateReplId();
std::string NormalizeDbPath(std::string path);
void CleanupTransientDirsOnOpen(const std::string& db_path);
void EncodeCompactSetLogData(uint64_t write_ts_ms, char out[kCompactSetLogBytes]);
bool DecodeCompactSetLogData(std::string_view blob, uint64_t* write_ts_ms);

}  // namespace kvstore::storage
