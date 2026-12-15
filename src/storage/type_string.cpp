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
  return WriteBatchWithCompactSet(&batch, NowMs(ctx), ctx);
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

  auto lk = impl_->db_mu.LockShared();
  rocksdb::PinnableSlice pinned;
  rocksdb::Status rs = impl_->db->Get(rocksdb::ReadOptions(), impl_->metadata_cf,
                                      rocksdb::Slice(key.data(), key.size()), &pinned);
  if (rs.IsNotFound()) return StorageStatus::Ok();
  if (!rs.ok()) return StorageStatus::IoError(rs.ToString());

  const std::string_view raw(pinned.data(), pinned.size());
  Metadata meta;
  if (!Metadata::Decode(raw, &meta)) {
    return StorageStatus::IoError("corrupted metadata record");
  }
  if (meta.IsExpired(impl_->NowMs())) return StorageStatus::Ok();
  if (meta.type != KeyType::kString) return StorageStatus::WrongType();

  uint64_t expire_ms = 0;
  std::string_view payload;
  if (!DecodeStringValue(raw, &expire_ms, &payload)) {
    return StorageStatus::IoError("corrupted string record");
  }
  value->emplace(payload.data(), payload.size());
  return StorageStatus::Ok();
}

StorageStatus StorageEngine::GetForMGet(std::string_view key, std::optional<std::string>* value) {
  // Delegates to Get() which acquires db_mu LockShared (no nested locking).
  StorageStatus s = Get(key, value);
  if (s.is_wrong_type()) {
    value->reset();
    return StorageStatus::Ok();
  }
  return s;
}

void StorageEngine::GetBatch(const std::vector<std::string_view>& keys,
                             std::vector<std::optional<std::string>>* values,
                             std::vector<StorageStatus>* statuses, bool nil_on_wrongtype) {
  if (!values || !statuses) return;
  const size_t n = keys.size();
  values->assign(n, std::nullopt);
  statuses->assign(n, StorageStatus::Ok());
  if (n == 0) return;

  auto lk = impl_->db_mu.LockShared();
  const uint64_t now_ms = impl_->NowMs();

  std::vector<rocksdb::Slice> slices;
  slices.reserve(n);
  for (std::string_view k : keys) {
    slices.emplace_back(k.data(), k.size());
  }
  std::vector<rocksdb::PinnableSlice> pinnables(n);
  std::vector<rocksdb::Status> rs(n);
  impl_->db->MultiGet(rocksdb::ReadOptions(), impl_->metadata_cf, n, slices.data(),
                      pinnables.data(), rs.data(), /*sorted_input=*/false);

  for (size_t i = 0; i < n; ++i) {
    if (rs[i].IsNotFound()) continue;
    if (!rs[i].ok()) {
      (*statuses)[i] = StorageStatus::IoError(rs[i].ToString());
      continue;
    }
    const std::string_view raw(pinnables[i].data(), pinnables[i].size());
    Metadata meta;
    if (!Metadata::Decode(raw, &meta)) {
      (*statuses)[i] = StorageStatus::IoError("corrupted metadata record");
      continue;
    }
    if (meta.IsExpired(now_ms)) continue;
    if (meta.type != KeyType::kString) {
      if (!nil_on_wrongtype) {
        (*statuses)[i] = StorageStatus::WrongType();
      }
      continue;
    }
    uint64_t expire_ms = 0;
    std::string_view payload;
    if (!DecodeStringValue(raw, &expire_ms, &payload)) {
      (*statuses)[i] = StorageStatus::IoError("corrupted string record");
      continue;
    }
    (*values)[i].emplace(payload.data(), payload.size());
  }
}

StorageStatus StorageEngine::Set(std::string_view key, std::string_view value,
                                 const SetOptions& opts) {
  auto lk = impl_->db_mu.LockShared();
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

void StorageEngine::SetBatch(const std::vector<SetBatchItem>& items,
                             std::vector<StorageStatus>* statuses) {
  if (!statuses) return;
  const size_t n = items.size();
  statuses->assign(n, StorageStatus::Ok());
  if (n == 0) return;

  auto lk = impl_->db_mu.LockShared();
  const uint64_t now_ms = impl_->NowMs();

  rocksdb::WriteBatch batch;
  std::string encoded;
  char marker[kCompactSetLogBytes];
  EncodeCompactSetLogData(now_ms, marker);
  const rocksdb::Slice marker_slice(marker, sizeof(marker));
  bool has_writes = false;

  for (size_t i = 0; i < n; ++i) {
    const auto& item = items[i];
    uint64_t expire_ms = 0;
    if (item.opts.ttl_ms.has_value()) {
      if (*item.opts.ttl_ms <= 0) {
        (*statuses)[i] = StorageStatus::InvalidArgument("ERR invalid expire time in set");
        continue;
      }
      const uint64_t delta = static_cast<uint64_t>(*item.opts.ttl_ms);
      expire_ms = (now_ms <= std::numeric_limits<uint64_t>::max() - delta)
                      ? (now_ms + delta)
                      : std::numeric_limits<uint64_t>::max();
    }
    encoded.clear();
    EncodeStringValue(expire_ms, item.value, &encoded);
    batch.Put(impl_->metadata_cf, rocksdb::Slice(item.key.data(), item.key.size()), encoded);
    batch.PutLogData(marker_slice);
    has_writes = true;
  }

  if (!has_writes) return;
  rocksdb::Status ws = impl_->db->Write(rocksdb::WriteOptions(), &batch);
  if (!ws.ok()) {
    const StorageStatus io_err = StorageStatus::IoError(ws.ToString());
    for (size_t i = 0; i < n; ++i) {
      if ((*statuses)[i].ok()) {
        (*statuses)[i] = io_err;
      }
    }
    return;
  }
  impl_->NotifyWriteCommitted();
}

StorageStatus StorageEngine::IncrBy(std::string_view key, int64_t delta, int64_t* new_value) {
  auto lk = impl_->db_mu.LockShared();
  return impl_->IncrByInternal(key, delta, new_value, nullptr);
}

}  // namespace kvstore::storage
