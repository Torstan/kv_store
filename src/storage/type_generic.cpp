#include <limits>
#include <shared_mutex>
#include <string>

#include "rocksdb/write_batch.h"
#include "storage/encoding.h"
#include "storage/rocksdb_store.h"
#include "storage/storage_engine.h"

namespace kvstore::storage {

StorageStatus StorageEngine::Impl::DeleteInternal(std::string_view key, bool* deleted,
                                                  WriteContext* ctx) {
  if (!deleted) return StorageStatus::InvalidArgument("deleted output is null");
  *deleted = false;

  const uint64_t now_ms = NowMs(ctx);
  Metadata meta;
  StorageStatus s = ReadMetadataAt(key, now_ms, &meta);
  if (s.is_not_found()) return StorageStatus::Ok();
  if (!s.ok()) return s;

  rocksdb::WriteBatch batch;
  batch.Delete(metadata_cf, rocksdb::Slice(key.data(), key.size()));

  WalOp op;
  op.type = WalOpType::kDel;
  op.write_ts_ms = now_ms;
  op.key.assign(key.data(), key.size());
  s = WriteBatchWithOp(&batch, op, ctx);
  if (!s.ok()) return s;

  *deleted = true;
  return StorageStatus::Ok();
}

StorageStatus StorageEngine::Impl::PExpireAtInternal(std::string_view key, uint64_t expire_at_ms,
                                                     bool* updated, WriteContext* ctx) {
  if (!updated) return StorageStatus::InvalidArgument("updated output is null");
  *updated = false;

  const uint64_t now_ms = NowMs(ctx);
  Metadata meta;
  std::string raw;
  StorageStatus s = ReadMetadataAt(key, now_ms, &meta, &raw);
  if (s.is_not_found()) return StorageStatus::Ok();
  if (!s.ok()) return s;

  rocksdb::WriteBatch batch;
  WalOp op;
  op.write_ts_ms = now_ms;
  op.key.assign(key.data(), key.size());

  if (expire_at_ms == 0 || expire_at_ms <= now_ms) {
    batch.Delete(metadata_cf, rocksdb::Slice(key.data(), key.size()));
    op.type = WalOpType::kDel;
  } else {
    std::string encoded;
    if (meta.type == KeyType::kString) {
      uint64_t old_expire = 0;
      std::string_view payload;
      if (!DecodeStringValue(raw, &old_expire, &payload)) {
        return StorageStatus::IoError("corrupted string metadata");
      }
      EncodeStringValue(expire_at_ms, payload, &encoded);
    } else {
      meta.expire_ms = expire_at_ms;
      meta.Encode(&encoded);
    }
    batch.Put(metadata_cf, rocksdb::Slice(key.data(), key.size()), encoded);
    op.type = WalOpType::kPExpireAt;
    op.expire_at_ms = expire_at_ms;
  }

  s = WriteBatchWithOp(&batch, op, ctx);
  if (!s.ok()) return s;
  *updated = true;
  return StorageStatus::Ok();
}

StorageStatus StorageEngine::Delete(std::string_view key, bool* deleted) {
  auto lk = impl_->db_mu.LockShared();
  return impl_->DeleteInternal(key, deleted, nullptr);
}

StorageStatus StorageEngine::Exists(std::string_view key, bool* exists) {
  if (!exists) return StorageStatus::InvalidArgument("exists output is null");
  *exists = false;

  auto lk = impl_->db_mu.LockShared();
  Metadata meta;
  StorageStatus s = impl_->ReadMetadataAt(key, impl_->NowMs(), &meta);
  if (s.is_not_found()) return StorageStatus::Ok();
  if (!s.ok()) return s;

  *exists = true;
  return StorageStatus::Ok();
}

StorageStatus StorageEngine::Type(std::string_view key, KeyType* type) {
  if (!type) return StorageStatus::InvalidArgument("type output is null");
  *type = KeyType::kNone;

  auto lk = impl_->db_mu.LockShared();
  Metadata meta;
  StorageStatus s = impl_->ReadMetadataAt(key, impl_->NowMs(), &meta);
  if (s.is_not_found()) return StorageStatus::Ok();
  if (!s.ok()) return s;

  *type = meta.type;
  return StorageStatus::Ok();
}

StorageStatus StorageEngine::Expire(std::string_view key, int64_t ttl_seconds, bool* updated) {
  if (!updated) return StorageStatus::InvalidArgument("updated output is null");
  *updated = false;

  auto lk = impl_->db_mu.LockShared();
  if (ttl_seconds <= 0) {
    return impl_->DeleteInternal(key, updated, nullptr);
  }

  constexpr int64_t kMaxInt64 = std::numeric_limits<int64_t>::max();
  if (ttl_seconds > kMaxInt64 / 1000) {
    return StorageStatus::InvalidArgument("ERR invalid expire time in expire");
  }
  const uint64_t now_ms = impl_->NowMs();
  const uint64_t delta_ms = static_cast<uint64_t>(ttl_seconds) * 1000ULL;
  if (now_ms >= static_cast<uint64_t>(kMaxInt64) ||
      delta_ms > static_cast<uint64_t>(kMaxInt64) - now_ms) {
    return StorageStatus::InvalidArgument("ERR invalid expire time in expire");
  }
  return impl_->PExpireAtInternal(key, now_ms + delta_ms, updated, nullptr);
}

StorageStatus StorageEngine::Ttl(std::string_view key, int64_t* ttl_seconds) {
  if (!ttl_seconds) return StorageStatus::InvalidArgument("ttl output is null");
  *ttl_seconds = -2;

  auto lk = impl_->db_mu.LockShared();
  Metadata meta;
  StorageStatus s = impl_->ReadMetadataAt(key, impl_->NowMs(), &meta);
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
