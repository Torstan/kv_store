#include <memory>
#include <shared_mutex>
#include <string>

#include "rocksdb/iterator.h"
#include "rocksdb/write_batch.h"
#include "storage/encoding.h"
#include "storage/rocksdb_store.h"
#include "storage/storage_engine.h"

namespace kvstore::storage {

StorageStatus StorageEngine::Impl::LPushInternal(std::string_view key,
                                                 const std::vector<std::string>& elements,
                                                 int64_t* new_len, WriteContext* ctx) {
  if (!new_len) return StorageStatus::InvalidArgument("new_len output is null");
  if (elements.empty()) return StorageStatus::InvalidArgument("elements must not be empty");

  const uint64_t now_ms = NowMs(ctx);
  Metadata meta;
  StorageStatus s = ReadCompoundForWriteAt(key, KeyType::kList, now_ms, &meta);
  if (!s.ok()) return s;

  rocksdb::WriteBatch batch;
  for (const auto& elem : elements) {
    --meta.head;
    std::string subkey = EncodeSubKey(key, meta.version, EncodeListIndex(meta.head));
    batch.Put(default_cf, subkey, elem);
    ++meta.size;
  }

  std::string encoded_meta;
  meta.Encode(&encoded_meta);
  batch.Put(metadata_cf, rocksdb::Slice(key.data(), key.size()), encoded_meta);

  WalOp op;
  op.type = WalOpType::kLPush;
  op.write_ts_ms = now_ms;
  op.key.assign(key.data(), key.size());
  op.items = elements;
  s = WriteBatchWithOp(&batch, op, ctx);
  if (!s.ok()) return s;
  *new_len = static_cast<int64_t>(meta.size);
  return StorageStatus::Ok();
}

StorageStatus StorageEngine::Impl::RPushInternal(std::string_view key,
                                                 const std::vector<std::string>& elements,
                                                 int64_t* new_len, WriteContext* ctx) {
  if (!new_len) return StorageStatus::InvalidArgument("new_len output is null");
  if (elements.empty()) return StorageStatus::InvalidArgument("elements must not be empty");

  const uint64_t now_ms = NowMs(ctx);
  Metadata meta;
  StorageStatus s = ReadCompoundForWriteAt(key, KeyType::kList, now_ms, &meta);
  if (!s.ok()) return s;

  rocksdb::WriteBatch batch;
  for (const auto& elem : elements) {
    std::string subkey = EncodeSubKey(key, meta.version, EncodeListIndex(meta.tail));
    batch.Put(default_cf, subkey, elem);
    ++meta.tail;
    ++meta.size;
  }

  std::string encoded_meta;
  meta.Encode(&encoded_meta);
  batch.Put(metadata_cf, rocksdb::Slice(key.data(), key.size()), encoded_meta);

  WalOp op;
  op.type = WalOpType::kRPush;
  op.write_ts_ms = now_ms;
  op.key.assign(key.data(), key.size());
  op.items = elements;
  s = WriteBatchWithOp(&batch, op, ctx);
  if (!s.ok()) return s;
  *new_len = static_cast<int64_t>(meta.size);
  return StorageStatus::Ok();
}

StorageStatus StorageEngine::Impl::LPopInternal(std::string_view key,
                                                std::optional<std::string>* value,
                                                WriteContext* ctx) {
  if (!value) return StorageStatus::InvalidArgument("value output is null");
  value->reset();

  const uint64_t now_ms = NowMs(ctx);
  Metadata meta;
  StorageStatus s = ReadCompoundForReadAt(key, KeyType::kList, now_ms, &meta);
  if (s.is_not_found()) return StorageStatus::Ok();
  if (!s.ok()) return s;
  if (meta.size == 0) return StorageStatus::Ok();

  std::string subkey = EncodeSubKey(key, meta.version, EncodeListIndex(meta.head));
  std::string elem;
  rocksdb::Status rs = db->Get(rocksdb::ReadOptions(), default_cf, subkey, &elem);
  if (rs.IsNotFound()) return StorageStatus::Ok();
  if (!rs.ok()) return StorageStatus::IoError(rs.ToString());

  rocksdb::WriteBatch batch;
  batch.Delete(default_cf, subkey);
  ++meta.head;
  --meta.size;
  if (meta.size == 0) {
    batch.Delete(metadata_cf, rocksdb::Slice(key.data(), key.size()));
  } else {
    std::string encoded_meta;
    meta.Encode(&encoded_meta);
    batch.Put(metadata_cf, rocksdb::Slice(key.data(), key.size()), encoded_meta);
  }

  WalOp op;
  op.type = WalOpType::kLPop;
  op.write_ts_ms = now_ms;
  op.key.assign(key.data(), key.size());
  s = WriteBatchWithOp(&batch, op, ctx);
  if (!s.ok()) return s;
  *value = std::move(elem);
  return StorageStatus::Ok();
}

StorageStatus StorageEngine::LPush(std::string_view key, const std::vector<std::string>& elements,
                                   int64_t* new_len) {
  std::shared_lock<std::shared_mutex> lk(impl_->db_mu);
  return impl_->LPushInternal(key, elements, new_len, nullptr);
}

StorageStatus StorageEngine::RPush(std::string_view key, const std::vector<std::string>& elements,
                                   int64_t* new_len) {
  std::shared_lock<std::shared_mutex> lk(impl_->db_mu);
  return impl_->RPushInternal(key, elements, new_len, nullptr);
}

StorageStatus StorageEngine::LPop(std::string_view key, std::optional<std::string>* value) {
  std::shared_lock<std::shared_mutex> lk(impl_->db_mu);
  return impl_->LPopInternal(key, value, nullptr);
}

StorageStatus StorageEngine::LRange(std::string_view key, int64_t start, int64_t stop,
                                    std::vector<std::string>* out) {
  if (!out) return StorageStatus::InvalidArgument("out is null");
  out->clear();

  std::shared_lock<std::shared_mutex> lk(impl_->db_mu);
  Metadata meta;
  StorageStatus s = impl_->ReadCompoundForReadAt(key, KeyType::kList, impl_->NowMs(), &meta);
  if (s.is_not_found()) return StorageStatus::Ok();
  if (!s.ok()) return s;
  if (meta.size == 0) return StorageStatus::Ok();

  const int64_t len = static_cast<int64_t>(meta.size);
  if (start < 0) start += len;
  if (stop < 0) stop += len;
  if (start < 0) start = 0;
  if (stop >= len) stop = len - 1;
  if (start > stop || start >= len) return StorageStatus::Ok();

  const std::string prefix = EncodeSubKeyPrefix(key, meta.version);
  const std::string start_key =
      EncodeSubKey(key, meta.version, EncodeListIndex(meta.head + static_cast<uint64_t>(start)));
  const int64_t count = stop - start + 1;
  out->reserve(static_cast<size_t>(count));

  std::string upper_bound;
  rocksdb::Slice upper_slice;
  rocksdb::ReadOptions read_opts;
  if (ComputePrefixUpperBound(prefix, &upper_bound)) {
    upper_slice = rocksdb::Slice(upper_bound);
    read_opts.iterate_upper_bound = &upper_slice;
  }
  std::unique_ptr<rocksdb::Iterator> it(impl_->db->NewIterator(read_opts, impl_->default_cf));
  int64_t taken = 0;
  for (it->Seek(start_key); it->Valid() && taken < count; it->Next()) {
    if (!it->key().starts_with(prefix)) break;
    rocksdb::Slice v = it->value();
    out->emplace_back(v.data(), v.size());
    ++taken;
  }
  if (!it->status().ok()) {
    return StorageStatus::IoError(it->status().ToString());
  }
  return StorageStatus::Ok();
}

}  // namespace kvstore::storage
