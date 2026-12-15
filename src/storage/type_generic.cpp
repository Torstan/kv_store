#include <limits>
#include <string>

#include "rocksdb/write_batch.h"
#include "storage/encoding.h"
#include "storage/rocksdb_store.h"
#include "storage/storage_engine.h"

namespace kvstore::storage {

StorageStatus StorageEngine::Delete(std::string_view key, bool* deleted) {
  if (!deleted) return StorageStatus::InvalidArgument("deleted output is null");
  *deleted = false;

  Metadata meta;
  StorageStatus s = impl_->ReadMetadata(key, &meta);
  if (s.is_not_found()) return StorageStatus::Ok();
  if (!s.ok()) return s;

  rocksdb::WriteBatch batch;
  batch.Delete(impl_->metadata_cf, rocksdb::Slice(key.data(), key.size()));
  s = impl_->WriteBatch(&batch);
  if (!s.ok()) return s;

  *deleted = true;
  return StorageStatus::Ok();
}

StorageStatus StorageEngine::Exists(std::string_view key, bool* exists) {
  if (!exists) return StorageStatus::InvalidArgument("exists output is null");
  *exists = false;

  Metadata meta;
  StorageStatus s = impl_->ReadMetadata(key, &meta);
  if (s.is_not_found()) return StorageStatus::Ok();
  if (!s.ok()) return s;

  *exists = true;
  return StorageStatus::Ok();
}

StorageStatus StorageEngine::Type(std::string_view key, KeyType* type) {
  if (!type) return StorageStatus::InvalidArgument("type output is null");
  *type = KeyType::kNone;

  Metadata meta;
  StorageStatus s = impl_->ReadMetadata(key, &meta);
  if (s.is_not_found()) return StorageStatus::Ok();
  if (!s.ok()) return s;

  *type = meta.type;
  return StorageStatus::Ok();
}

StorageStatus StorageEngine::Expire(std::string_view key, int64_t ttl_seconds, bool* updated) {
  if (!updated) return StorageStatus::InvalidArgument("updated output is null");
  *updated = false;

  Metadata meta;
  std::string raw;
  StorageStatus s = impl_->ReadMetadata(key, &meta, &raw);
  if (s.is_not_found()) return StorageStatus::Ok();
  if (!s.ok()) return s;

  rocksdb::WriteBatch batch;
  if (ttl_seconds <= 0) {
    batch.Delete(impl_->metadata_cf, rocksdb::Slice(key.data(), key.size()));
  } else {
    const uint64_t now_ms = impl_->NowMs();
    constexpr uint64_t kMaxDeltaSec = (std::numeric_limits<uint64_t>::max() - 1) / 1000ULL;
    const uint64_t sec_u = static_cast<uint64_t>(ttl_seconds);
    uint64_t expire_ms = std::numeric_limits<uint64_t>::max();
    if (sec_u <= kMaxDeltaSec) {
      const uint64_t delta_ms = sec_u * 1000ULL;
      if (now_ms <= std::numeric_limits<uint64_t>::max() - delta_ms) {
        expire_ms = now_ms + delta_ms;
      }
    }

    std::string encoded;
    if (meta.type == KeyType::kString) {
      uint64_t old_expire = 0;
      std::string_view payload;
      if (!DecodeStringValue(raw, &old_expire, &payload)) {
        return StorageStatus::IoError("corrupted string metadata");
      }
      EncodeStringValue(expire_ms, payload, &encoded);
    } else {
      meta.expire_ms = expire_ms;
      meta.Encode(&encoded);
    }
    batch.Put(impl_->metadata_cf, rocksdb::Slice(key.data(), key.size()), encoded);
  }

  s = impl_->WriteBatch(&batch);
  if (!s.ok()) return s;
  *updated = true;
  return StorageStatus::Ok();
}

StorageStatus StorageEngine::Ttl(std::string_view key, int64_t* ttl_seconds) {
  if (!ttl_seconds) return StorageStatus::InvalidArgument("ttl output is null");
  *ttl_seconds = -2;

  Metadata meta;
  StorageStatus s = impl_->ReadMetadata(key, &meta);
  if (s.is_not_found()) {
    *ttl_seconds = -2;
    return StorageStatus::Ok();
  }
  if (!s.ok()) return s;

  if (meta.expire_ms == 0) {
    *ttl_seconds = -1;
    return StorageStatus::Ok();
  }

  const uint64_t now_ms = impl_->NowMs();
  if (meta.expire_ms <= now_ms) {
    *ttl_seconds = -2;
    return StorageStatus::Ok();
  }

  const uint64_t remaining_ms = meta.expire_ms - now_ms;
  const uint64_t rounded =
      remaining_ms / 1000ULL + ((remaining_ms % 1000ULL) >= 500ULL ? 1ULL : 0ULL);
  *ttl_seconds = static_cast<int64_t>(rounded);
  return StorageStatus::Ok();
}

}  // namespace kvstore::storage
