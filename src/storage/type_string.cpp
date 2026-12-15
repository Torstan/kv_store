#include <charconv>
#include <limits>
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

StorageStatus StorageEngine::Get(std::string_view key, std::optional<std::string>* value) {
  if (!value) return StorageStatus::InvalidArgument("value output is null");
  value->reset();

  Metadata meta;
  std::string raw;
  StorageStatus s = impl_->ReadMetadata(key, &meta, &raw);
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
  StorageStatus s = Get(key, value);
  if (s.is_wrong_type()) {
    value->reset();
    return StorageStatus::Ok();
  }
  return s;
}

StorageStatus StorageEngine::Set(std::string_view key, std::string_view value,
                                 const SetOptions& opts) {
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

  std::string encoded;
  EncodeStringValue(expire_ms, value, &encoded);

  rocksdb::WriteBatch batch;
  batch.Put(impl_->metadata_cf, rocksdb::Slice(key.data(), key.size()), encoded);
  return impl_->WriteBatch(&batch);
}

StorageStatus StorageEngine::IncrBy(std::string_view key, int64_t delta, int64_t* new_value) {
  if (!new_value) return StorageStatus::InvalidArgument("new_value output is null");

  int64_t current = 0;
  uint64_t expire_ms = 0;

  Metadata meta;
  std::string raw;
  StorageStatus s = impl_->ReadMetadata(key, &meta, &raw);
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
  batch.Put(impl_->metadata_cf, rocksdb::Slice(key.data(), key.size()), encoded);
  s = impl_->WriteBatch(&batch);
  if (!s.ok()) return s;

  *new_value = next;
  return StorageStatus::Ok();
}

}  // namespace kvstore::storage
