#include "storage/storage_engine.h"

#include <memory>
#include <vector>

#include "rocksdb/db.h"
#include "rocksdb/options.h"
#include "storage/rocksdb_store.h"

namespace kvstore::storage {

StorageEngine::StorageEngine(std::unique_ptr<Impl> impl) : impl_(std::move(impl)) {}

StorageEngine::~StorageEngine() = default;

StorageStatus StorageEngine::Open(const StorageOptions& options,
                                  std::unique_ptr<StorageEngine>* out) {
  if (!out || options.db_path.empty()) {
    return StorageStatus::InvalidArgument("db_path must not be empty");
  }

  rocksdb::DBOptions db_opts;
  db_opts.create_if_missing = options.create_if_missing;
  db_opts.create_missing_column_families = true;

  rocksdb::ColumnFamilyOptions cf_opts;
  std::vector<rocksdb::ColumnFamilyDescriptor> cf_descs = {
      {rocksdb::kDefaultColumnFamilyName, cf_opts},
      {kMetadataColumnFamily, cf_opts},
      {kZSetScoreColumnFamily, cf_opts},
  };

  std::vector<rocksdb::ColumnFamilyHandle*> handles;
  std::unique_ptr<rocksdb::DB> opened_db;
  rocksdb::Status s = rocksdb::DB::Open(db_opts, options.db_path, cf_descs, &handles, &opened_db);
  if (!s.ok()) {
    return StorageStatus::IoError(s.ToString());
  }

  auto impl = std::make_unique<Impl>();
  impl->db = std::move(opened_db);
  impl->default_cf = handles[0];
  impl->metadata_cf = handles[1];
  impl->zset_score_cf = handles[2];
  impl->clock_ms = options.clock_ms;

  out->reset(new StorageEngine(std::move(impl)));
  return StorageStatus::Ok();
}

}  // namespace kvstore::storage
