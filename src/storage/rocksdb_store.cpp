#include "storage/rocksdb_store.h"

#include <chrono>

#include "rocksdb/options.h"
#include "rocksdb/write_batch.h"

namespace kvstore::storage {

StorageEngine::Impl::~Impl() {
  if (db) {
    if (zset_score_cf) {
      db->DestroyColumnFamilyHandle(zset_score_cf);
      zset_score_cf = nullptr;
    }
    if (metadata_cf) {
      db->DestroyColumnFamilyHandle(metadata_cf);
      metadata_cf = nullptr;
    }
    if (default_cf) {
      db->DestroyColumnFamilyHandle(default_cf);
      default_cf = nullptr;
    }
    db.reset();
  }
}

uint64_t StorageEngine::Impl::NowMs() const {
  if (clock_ms) return clock_ms();
  auto now = std::chrono::system_clock::now().time_since_epoch();
  return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(now).count());
}

uint64_t StorageEngine::Impl::NextVersion() {
  auto now = std::chrono::system_clock::now().time_since_epoch();
  uint64_t now_us =
      static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(now).count());
  return version_gen.Next(now_us);
}

StorageStatus StorageEngine::Impl::ReadMetadata(std::string_view key, Metadata* out,
                                                std::string* raw_out) const {
  std::string raw;
  rocksdb::Status s =
      db->Get(rocksdb::ReadOptions(), metadata_cf, rocksdb::Slice(key.data(), key.size()), &raw);
  if (s.IsNotFound()) return StorageStatus::NotFound();
  if (!s.ok()) return StorageStatus::IoError(s.ToString());

  Metadata meta;
  if (!Metadata::Decode(raw, &meta)) {
    return StorageStatus::IoError("corrupted metadata record");
  }
  if (meta.IsExpired(NowMs())) {
    return StorageStatus::NotFound();
  }
  if (out) *out = meta;
  if (raw_out) *raw_out = std::move(raw);
  return StorageStatus::Ok();
}

StorageStatus StorageEngine::Impl::ReadCompoundForRead(std::string_view key, KeyType expected_type,
                                                       Metadata* out) const {
  StorageStatus s = ReadMetadata(key, out);
  if (!s.ok()) return s;
  if (out->type != expected_type) return StorageStatus::WrongType();
  return StorageStatus::Ok();
}

StorageStatus StorageEngine::Impl::ReadCompoundForWrite(std::string_view key, KeyType expected_type,
                                                        Metadata* out) {
  StorageStatus s = ReadMetadata(key, out);
  if (s.is_not_found()) {
    *out = Metadata{};
    out->type = expected_type;
    out->expire_ms = 0;
    out->version = NextVersion();
    out->size = 0;
    out->head = kListInitialIndex;
    out->tail = kListInitialIndex;
    return StorageStatus::Ok();
  }
  if (!s.ok()) return s;
  if (out->type != expected_type) return StorageStatus::WrongType();
  return StorageStatus::Ok();
}

StorageStatus StorageEngine::Impl::WriteBatch(rocksdb::WriteBatch* batch) {
  rocksdb::Status s = db->Write(rocksdb::WriteOptions(), batch);
  if (!s.ok()) return StorageStatus::IoError(s.ToString());
  return StorageStatus::Ok();
}

}  // namespace kvstore::storage
