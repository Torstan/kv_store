#include "storage/storage_engine.h"

#include <memory>

#include "storage/rocksdb_store.h"

namespace kvstore::storage {

StorageEngine::StorageEngine(std::unique_ptr<Impl> impl) : impl_(std::move(impl)) {}

StorageEngine::~StorageEngine() = default;

StorageStatus StorageEngine::Open(const StorageOptions& options,
                                  std::unique_ptr<StorageEngine>* out) {
  if (!out || options.db_path.empty()) {
    return StorageStatus::InvalidArgument("db_path must not be empty");
  }

  StorageOptions normalized = options;
  normalized.db_path = NormalizeDbPath(options.db_path);
  CleanupTransientDirsOnOpen(normalized.db_path);

  auto impl = std::make_unique<Impl>();
  impl->options = std::move(normalized);
  impl->clock_ms = options.clock_ms;

  StorageStatus s = impl->OpenDbUnlocked();
  if (!s.ok()) return s;

  out->reset(new StorageEngine(std::move(impl)));
  return StorageStatus::Ok();
}

}  // namespace kvstore::storage
