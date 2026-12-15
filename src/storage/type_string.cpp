#include <charconv>
#include <limits>
#include <shared_mutex>
#include <string>

#include "rocksdb/write_batch.h"
#include "storage/encoding.h"
#include "storage/rocksdb_store.h"
#include "storage/storage_engine.h"

namespace kvstore::storage {

namespace {

bool ParseStrictInt64(std::string_view s, int64_t* out) {
  if (s.empty() || !out) return false;
  int64_t v = 0;
  const char* begin = s.data();
  const char* end = begin + s.size();
  auto res = std::from_chars(begin, end, v);
  if (res.ec != std::errc{} || res.ptr != end) return false;
  *out = v;
  return true;
}

}  // namespace

StorageStatus StorageEngine::Impl::SetWithExpireAtInternal(std::string_view key,
                                                           std::string_view value,
                                                           uint64_t expire_at_ms,
                                                           WriteContext* ctx) {
  std::string encoded;
  EncodeStringValue(expire_at_ms, value, &encoded);

  rocksdb::WriteBatch batch;
  batch.Put(metadata_cf, rocksdb::Slice(key.data(), key.size()), encoded);

  WalOp op;
  op.type = WalOpType::kSet;
  op.write_ts_ms = NowMs(ctx);
  op.key.assign(key.data(), key.size());
  op.value.assign(value.data(), value.size());
  op.expire_at_ms = expire_at_ms;
  return WriteBatchWithOp(&batch, op, ctx);
}

StorageStatus StorageEngine::Impl::IncrByInternal(std::string_view key, int64_t delta,
                                                  int64_t* new_value, WriteContext* ctx) {
  if (!new_value) return StorageStatus::InvalidArgument("new_value output is null");

  const uint64_t now_ms = NowMs(ctx);
  int64_t current = 0;
  uint64_t expire_ms = 0;

  Metadata meta;
  std::string raw;
  StorageStatus s = ReadMetadataAt(key, now_ms, &meta, &raw);
  if (s.ok()) {
    if (meta.type != KeyType::kString) return StorageStatus::WrongType();
    std::string_view payload;
    if (!DecodeStringValue(raw, &expire_ms, &payload)) {
      return StorageStatus::IoError("corrupted string record");
    }
    if (!ParseStrictInt64(payload, &current)) {
      return StorageStatus::InvalidArgument("ERR value is not an integer or out of range");
    }
  } else if (!s.is_not_found()) {
    return s;
  }

  if ((delta > 0 && current > std::numeric_limits<int64_t>::max() - delta) ||
      (delta < 0 && current < std::numeric_limits<int64_t>::min() - delta)) {
    return StorageStatus::Overflow("ERR increment or decrement would overflow");
  }

  const int64_t next = current + delta;
  std::string next_str = std::to_string(next);
  std::string encoded;
  EncodeStringValue(expire_ms, next_str, &encoded);

  rocksdb::WriteBatch batch;
  batch.Put(metadata_cf, rocksdb::Slice(key.data(), key.size()), encoded);

  WalOp op;
  op.type = WalOpType::kIncrBy;
  op.write_ts_ms = now_ms;
  op.key.assign(key.data(), key.size());
  op.delta = delta;
  s = WriteBatchWithOp(&batch, op, ctx);
  if (!s.ok()) return s;

  *new_value = next;
  return StorageStatus::Ok();
}

StorageStatus StorageEngine::Get(std::string_view key, std::optional<std::string>* value) {
  if (!value) return StorageStatus::InvalidArgument("value output is null");
  value->reset();

  std::shared_lock<std::shared_mutex> lk(impl_->db_mu);
  Metadata meta;
  std::string raw;
  StorageStatus s = impl_->ReadMetadataAt(key, impl_->NowMs(), &meta, &raw);
  if (s.is_not_found()) return StorageStatus::Ok();
  if (!s.ok()) return s;
  if (meta.type != KeyType::kString) return StorageStatus::WrongType();

  uint64_t expire_ms = 0;
  std::string_view payload;
  if (!DecodeStringValue(raw, &expire_ms, &payload)) {
    return StorageStatus::IoError("corrupted string record");
  }
  *value = std::string(payload);
  return StorageStatus::Ok();
}

StorageStatus StorageEngine::GetForMGet(std::string_view key, std::optional<std::string>* value) {
  // Delegates to Get() which acquires db_mu shared_lock (no nested locking).
  StorageStatus s = Get(key, value);
  if (s.is_wrong_type()) {
    value->reset();
    return StorageStatus::Ok();
  }
  return s;
}

StorageStatus StorageEngine::Set(std::string_view key, std::string_view value,
                                 const SetOptions& opts) {
  std::shared_lock<std::shared_mutex> lk(impl_->db_mu);
  uint64_t expire_ms = 0;
  if (opts.ttl_ms.has_value()) {
    if (*opts.ttl_ms <= 0) {
      return StorageStatus::InvalidArgument("ERR invalid expire time in set");
    }
    const uint64_t now_ms = impl_->NowMs();
    const uint64_t delta = static_cast<uint64_t>(*opts.ttl_ms);
    expire_ms = (now_ms <= std::numeric_limits<uint64_t>::max() - delta)
                    ? (now_ms + delta)
                    : std::numeric_limits<uint64_t>::max();
  }
  return impl_->SetWithExpireAtInternal(key, value, expire_ms, nullptr);
}

StorageStatus StorageEngine::IncrBy(std::string_view key, int64_t delta, int64_t* new_value) {
  std::shared_lock<std::shared_mutex> lk(impl_->db_mu);
  return impl_->IncrByInternal(key, delta, new_value, nullptr);
}

}  // namespace kvstore::storage
