#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>

#include "rocksdb/db.h"
#include "storage/encoding.h"
#include "storage/storage_engine.h"

namespace kvstore::storage {

inline constexpr const char* kMetadataColumnFamily = "metadata";
inline constexpr const char* kZSetScoreColumnFamily = "zset_score";

// Private RocksDB state owned by StorageEngine::Impl.
// Never included by public headers or modules outside src/storage/.
struct StorageEngine::Impl {
  std::unique_ptr<rocksdb::DB> db;
  rocksdb::ColumnFamilyHandle* default_cf{nullptr};
  rocksdb::ColumnFamilyHandle* metadata_cf{nullptr};
  rocksdb::ColumnFamilyHandle* zset_score_cf{nullptr};
  VersionGenerator version_gen;
  std::function<uint64_t()> clock_ms;

  ~Impl();

  uint64_t NowMs() const;
  uint64_t NextVersion();

  StorageStatus ReadMetadata(std::string_view key, Metadata* out,
                             std::string* raw_out = nullptr) const;
  StorageStatus ReadCompoundForRead(std::string_view key, KeyType expected_type,
                                    Metadata* out) const;
  StorageStatus ReadCompoundForWrite(std::string_view key, KeyType expected_type, Metadata* out);

  StorageStatus WriteBatch(rocksdb::WriteBatch* batch);
};

}  // namespace kvstore::storage
