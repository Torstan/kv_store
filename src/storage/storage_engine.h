#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "storage/status.h"
#include "storage/wal_op.h"

namespace kvstore::storage {

struct StorageOptions {
  std::string db_path;
  // Optional wall-clock source in milliseconds (primarily for deterministic TTL tests).
  // When empty, StorageEngine uses system_clock.
  std::function<uint64_t()> clock_ms;
  // RocksDB WAL archive retention settings for incremental replication.
  uint64_t wal_ttl_seconds{3600};
  uint64_t wal_size_limit_mb{512};
  // Shared RocksDB LRU block cache size in MiB (0 uses RocksDB's small default cache).
  uint64_t block_cache_mb{256};
};

struct SetOptions {
  // std::nullopt = persist (clear any existing TTL).
  // When set, must be > 0 ms; values <= 0 fail with InvalidArgument.
  std::optional<int64_t> ttl_ms;
};

struct SetBatchItem {
  std::string_view key;
  std::string_view value;
  SetOptions opts;
};

struct HSetBatchItem {
  std::string_view key;
  const FieldValueView* fields{nullptr};
  size_t field_count{0};
};

struct SAddBatchItem {
  std::string_view key;
  const std::string_view* members{nullptr};
  size_t member_count{0};
};

struct WalEntry {
  uint64_t seq_start{0};
  uint64_t seq_end{0};
  WalOp op;
};

struct ReplicaPersistState {
  std::string master_repl_id;
  uint64_t applied_master_seq{0};
};

struct CheckpointFile {
  std::string relative_name;
  uint64_t size_bytes{0};
  uint32_t crc32{0};
};

struct CheckpointInfo {
  uint64_t exact_seq{0};
  uint64_t max_version{0};
  std::vector<CheckpointFile> files;
};

class StorageEngine;

// Move-only RAII handle owning a temporary RocksDB checkpoint directory created under
// StorageEngine's normalized db_path. May safely outlive StorageEngine; cleans up on destruction
// or Reset().
class CheckpointSnapshot {
 public:
  CheckpointSnapshot() = default;
  ~CheckpointSnapshot() noexcept;
  CheckpointSnapshot(const CheckpointSnapshot&) = delete;
  CheckpointSnapshot& operator=(const CheckpointSnapshot&) = delete;
  CheckpointSnapshot(CheckpointSnapshot&& other) noexcept;
  CheckpointSnapshot& operator=(CheckpointSnapshot&& other) noexcept;

  const std::string& Dir() const noexcept { return dir_; }
  const CheckpointInfo& Info() const noexcept { return info_; }
  bool Valid() const noexcept { return !dir_.empty(); }
  void Reset() noexcept;

 private:
  friend class StorageEngine;
  CheckpointSnapshot(std::string dir, CheckpointInfo info) noexcept
      : dir_(std::move(dir)), info_(std::move(info)) {}

  std::string dir_;
  CheckpointInfo info_;
};

// Move-only RAII handle owning a temporary replica staging directory created under StorageEngine's
// normalized db_path. Automatically removes uncommitted staging files on destruction or Reset().
// Lifetime contract: owning StorageEngine must outlive CheckpointStaging.
class CheckpointStaging {
 public:
  CheckpointStaging() = default;
  ~CheckpointStaging() noexcept;
  CheckpointStaging(const CheckpointStaging&) = delete;
  CheckpointStaging& operator=(const CheckpointStaging&) = delete;
  CheckpointStaging(CheckpointStaging&& other) noexcept;
  CheckpointStaging& operator=(CheckpointStaging&& other) noexcept;

  const std::string& Dir() const noexcept { return dir_; }
  bool Valid() const noexcept { return owner_ != nullptr && !dir_.empty(); }
  StorageStatus CommitSwap(std::string_view master_repl_id, uint64_t expected_seq,
                           uint64_t master_max_version);
  void Reset() noexcept;

 private:
  friend class StorageEngine;
  CheckpointStaging(StorageEngine* owner, std::string dir) noexcept
      : owner_(owner), dir_(std::move(dir)) {}

  StorageEngine* owner_{nullptr};
  std::string dir_;
};

// Opaque forward iterator over RocksDB WAL batches decoded into logical WalOps.
class WalStream {
 public:
  struct Impl;
  explicit WalStream(std::unique_ptr<Impl> impl);
  ~WalStream();
  WalStream(const WalStream&) = delete;
  WalStream& operator=(const WalStream&) = delete;

  // Polls the next contiguous WAL batch.
  // - has_entry == true: `out` is populated with the next WalEntry.
  // - gap_detected == true: WAL continuity broke (purged/gapped); caller must fall back to full
  //   sync.
  // - both false with Ok(): caught up to the latest committed sequence number.
  StorageStatus NextBatch(WalEntry* out, bool* has_entry, bool* gap_detected);

 private:
  std::unique_ptr<Impl> impl_;
};

// Deep facade owning RocksDB and Kvrocks-style data structure mappings.
// Contract: concurrent calls touching the same key must be externally serialized
// (guaranteed by ShardExecutor's per-key sharding); concurrent calls on distinct
// keys are thread-safe.
class StorageEngine {
 public:
  static StorageStatus Open(const StorageOptions& options, std::unique_ptr<StorageEngine>* out);

  ~StorageEngine();
  StorageEngine(const StorageEngine&) = delete;
  StorageEngine& operator=(const StorageEngine&) = delete;

  // --- Generic ---
  StorageStatus Delete(std::string_view key, bool* deleted);
  StorageStatus Exists(std::string_view key, bool* exists);
  StorageStatus Type(std::string_view key, KeyType* type);
  StorageStatus Expire(std::string_view key, int64_t ttl_seconds, bool* updated);
  // Returns -2 if key does not exist or is expired, -1 if persistent, or >= 0 seconds.
  StorageStatus Ttl(std::string_view key, int64_t* ttl_seconds);

  // --- String (4 core ops; GetBatch supports MGET's nil-on-wrongtype rule) ---
  StorageStatus Get(std::string_view key, std::optional<std::string>* value);
  void GetBatch(const std::vector<std::string_view>& keys,
                std::vector<std::optional<std::string>>* values,
                std::vector<StorageStatus>* statuses, bool nil_on_wrongtype = false);
  StorageStatus Set(std::string_view key, std::string_view value, const SetOptions& opts = {});
  void SetBatch(const std::vector<SetBatchItem>& items, std::vector<StorageStatus>* statuses);
  StorageStatus IncrBy(std::string_view key, int64_t delta, int64_t* new_value);

  // --- Hash (4 core ops) ---
  StorageStatus HSet(std::string_view key, const FieldValueView* fields, size_t field_count,
                     int64_t* added_count);
  void HSetBatch(const std::vector<HSetBatchItem>& items, std::vector<int64_t>* added_counts,
                 std::vector<StorageStatus>* statuses);
  StorageStatus HGet(std::string_view key, std::string_view field,
                     std::optional<std::string>* value);
  void HGetBatch(const std::vector<std::pair<std::string_view, std::string_view>>& key_fields,
                 std::vector<std::optional<std::string>>* values,
                 std::vector<StorageStatus>* statuses);
  StorageStatus HDel(std::string_view key, const std::vector<std::string>& fields,
                     int64_t* removed_count);
  StorageStatus HGetAll(std::string_view key, std::vector<FieldValue>* out);

  // --- List (4 core ops) ---
  StorageStatus LPush(std::string_view key, const std::vector<std::string>& elements,
                      int64_t* new_len);
  StorageStatus RPush(std::string_view key, const std::vector<std::string>& elements,
                      int64_t* new_len);
  StorageStatus LPop(std::string_view key, std::optional<std::string>* value);
  StorageStatus LRange(std::string_view key, int64_t start, int64_t stop,
                       std::vector<std::string>* out);

  // --- Set (4 core ops) ---
  StorageStatus SAdd(std::string_view key, const std::string_view* members, size_t member_count,
                     int64_t* added_count);
  void SAddBatch(const std::vector<SAddBatchItem>& items, std::vector<int64_t>* added_counts,
                 std::vector<StorageStatus>* statuses);
  StorageStatus SRem(std::string_view key, const std::vector<std::string>& members,
                     int64_t* removed_count);
  StorageStatus SIsMember(std::string_view key, std::string_view member, bool* is_member);
  void SIsMemberBatch(const std::vector<std::pair<std::string_view, std::string_view>>& key_members,
                      std::vector<bool>* is_members, std::vector<StorageStatus>* statuses);
  StorageStatus SMembers(std::string_view key, std::vector<std::string>* out);

  // --- ZSet (4 core ops) ---
  StorageStatus ZAdd(std::string_view key, const std::vector<ScoreMember>& members,
                     int64_t* added_count);
  StorageStatus ZRem(std::string_view key, const std::vector<std::string>& members,
                     int64_t* removed_count);
  StorageStatus ZScore(std::string_view key, std::string_view member, std::optional<double>* score);
  StorageStatus ZRange(std::string_view key, int64_t start, int64_t stop,
                       std::vector<ScoreMember>* out);

  // --- Replication & Maintenance ---
  std::string ReplId() const;
  StorageStatus ResetReplId();
  uint64_t LatestSequenceNumber() const;
  StorageStatus GetReplicaState(ReplicaPersistState* out) const;
  StorageStatus ApplyReplicatedOp(const WalOp& op, std::string_view master_repl_id,
                                  uint64_t master_seq_end);
  StorageStatus CreateCheckpoint(CheckpointSnapshot* out) const;
  StorageStatus BeginCheckpointStaging(CheckpointStaging* out);
  StorageStatus OpenWalStream(uint64_t start_seq, std::unique_ptr<WalStream>* out,
                              bool* gap_detected) const;
  bool WaitForWriteAfter(uint64_t seq, uint32_t timeout_ms) const;
  StorageStatus FlushAll();

 private:
  friend class CheckpointStaging;
  friend class WalStream;
  struct Impl;
  explicit StorageEngine(std::unique_ptr<Impl> impl);
  StorageStatus SwapFromStaging(const std::string& staging_dir, std::string_view master_repl_id,
                                uint64_t expected_seq, uint64_t master_max_version);
  std::unique_ptr<Impl> impl_;
};

}  // namespace kvstore::storage
