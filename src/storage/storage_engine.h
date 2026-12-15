#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "storage/status.h"

namespace kvstore::storage {

struct StorageOptions {
  std::string db_path;
  bool create_if_missing{true};
  // Optional wall-clock source in milliseconds (primarily for deterministic TTL tests).
  // When empty, StorageEngine uses system_clock.
  std::function<uint64_t()> clock_ms;
};

struct SetOptions {
  // std::nullopt = persist (clear any existing TTL).
  // When set, must be > 0 ms; values <= 0 fail with InvalidArgument.
  std::optional<int64_t> ttl_ms;
};

struct FieldValue {
  std::string field;
  std::string value;
};

struct ScoreMember {
  double score{0.0};
  std::string member;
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

  // --- String (4 core ops; GetForMGet supports MGET's nil-on-wrongtype rule) ---
  StorageStatus Get(std::string_view key, std::optional<std::string>* value);
  StorageStatus GetForMGet(std::string_view key, std::optional<std::string>* value);
  StorageStatus Set(std::string_view key, std::string_view value, const SetOptions& opts = {});
  StorageStatus IncrBy(std::string_view key, int64_t delta, int64_t* new_value);

  // --- Hash (4 core ops) ---
  StorageStatus HSet(std::string_view key, const std::vector<FieldValue>& fields,
                     int64_t* added_count);
  StorageStatus HGet(std::string_view key, std::string_view field,
                     std::optional<std::string>* value);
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
  StorageStatus SAdd(std::string_view key, const std::vector<std::string>& members,
                     int64_t* added_count);
  StorageStatus SRem(std::string_view key, const std::vector<std::string>& members,
                     int64_t* removed_count);
  StorageStatus SIsMember(std::string_view key, std::string_view member, bool* is_member);
  StorageStatus SMembers(std::string_view key, std::vector<std::string>* out);

  // --- ZSet (4 core ops) ---
  StorageStatus ZAdd(std::string_view key, const std::vector<ScoreMember>& members,
                     int64_t* added_count);
  StorageStatus ZRem(std::string_view key, const std::vector<std::string>& members,
                     int64_t* removed_count);
  StorageStatus ZScore(std::string_view key, std::string_view member, std::optional<double>* score);
  StorageStatus ZRange(std::string_view key, int64_t start, int64_t stop,
                       std::vector<ScoreMember>* out);

 private:
  struct Impl;
  explicit StorageEngine(std::unique_ptr<Impl> impl);
  std::unique_ptr<Impl> impl_;
};

}  // namespace kvstore::storage
