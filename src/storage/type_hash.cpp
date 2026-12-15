#include <memory>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "rocksdb/iterator.h"
#include "rocksdb/write_batch.h"
#include "storage/encoding.h"
#include "storage/rocksdb_store.h"
#include "storage/storage_engine.h"

namespace kvstore::storage {

StorageStatus StorageEngine::Impl::HSetInternal(std::string_view key,
                                                const std::vector<FieldValue>& fields,
                                                int64_t* added_count, WriteContext* ctx) {
  if (!added_count) return StorageStatus::InvalidArgument("added_count output is null");
  *added_count = 0;
  if (fields.empty()) return StorageStatus::Ok();

  const uint64_t now_ms = NowMs(ctx);
  Metadata meta;
  StorageStatus s = ReadCompoundForWriteAt(key, KeyType::kHash, now_ms, &meta);
  if (!s.ok()) return s;

  // Deduplicate repeated fields within a single HSET (last value wins).
  std::unordered_map<std::string_view, std::string_view> unique_fields;
  unique_fields.reserve(fields.size());
  for (const auto& fv : fields) {
    unique_fields[fv.field] = fv.value;
  }

  rocksdb::WriteBatch batch;
  int64_t added = 0;
  const bool existed_before = meta.size > 0;
  for (const auto& entry : unique_fields) {
    std::string subkey = EncodeSubKey(key, meta.version, entry.first);
    if (existed_before) {
      std::string existing;
      rocksdb::Status rs = db->Get(rocksdb::ReadOptions(), default_cf, subkey, &existing);
      if (rs.IsNotFound()) {
        ++added;
      } else if (!rs.ok()) {
        return StorageStatus::IoError(rs.ToString());
      }
    } else {
      ++added;
    }
    batch.Put(default_cf, subkey, rocksdb::Slice(entry.second.data(), entry.second.size()));
  }

  meta.size += static_cast<uint64_t>(added);
  std::string encoded_meta;
  meta.Encode(&encoded_meta);
  batch.Put(metadata_cf, rocksdb::Slice(key.data(), key.size()), encoded_meta);

  WalOp op;
  op.type = WalOpType::kHSet;
  op.write_ts_ms = now_ms;
  op.key.assign(key.data(), key.size());
  op.fields = fields;
  s = WriteBatchWithOp(&batch, op, ctx);
  if (!s.ok()) return s;
  *added_count = added;
  return StorageStatus::Ok();
}

StorageStatus StorageEngine::Impl::HDelInternal(std::string_view key,
                                                const std::vector<std::string>& fields,
                                                int64_t* removed_count, WriteContext* ctx) {
  if (!removed_count) return StorageStatus::InvalidArgument("removed_count output is null");
  *removed_count = 0;
  if (fields.empty()) return StorageStatus::Ok();

  const uint64_t now_ms = NowMs(ctx);
  Metadata meta;
  StorageStatus s = ReadCompoundForReadAt(key, KeyType::kHash, now_ms, &meta);
  if (s.is_not_found()) return StorageStatus::Ok();
  if (!s.ok()) return s;

  std::unordered_set<std::string_view> unique_fields;
  unique_fields.reserve(fields.size());
  for (const auto& f : fields) unique_fields.insert(f);

  rocksdb::WriteBatch batch;
  int64_t removed = 0;
  for (std::string_view field : unique_fields) {
    std::string subkey = EncodeSubKey(key, meta.version, field);
    std::string existing;
    rocksdb::Status rs = db->Get(rocksdb::ReadOptions(), default_cf, subkey, &existing);
    if (rs.ok()) {
      batch.Delete(default_cf, subkey);
      ++removed;
    } else if (!rs.IsNotFound()) {
      return StorageStatus::IoError(rs.ToString());
    }
  }

  if (removed == 0) return StorageStatus::Ok();

  meta.size = (meta.size > static_cast<uint64_t>(removed))
                  ? (meta.size - static_cast<uint64_t>(removed))
                  : 0;
  if (meta.size == 0) {
    batch.Delete(metadata_cf, rocksdb::Slice(key.data(), key.size()));
  } else {
    std::string encoded_meta;
    meta.Encode(&encoded_meta);
    batch.Put(metadata_cf, rocksdb::Slice(key.data(), key.size()), encoded_meta);
  }

  WalOp op;
  op.type = WalOpType::kHDel;
  op.write_ts_ms = now_ms;
  op.key.assign(key.data(), key.size());
  op.items = fields;
  s = WriteBatchWithOp(&batch, op, ctx);
  if (!s.ok()) return s;
  *removed_count = removed;
  return StorageStatus::Ok();
}

StorageStatus StorageEngine::HSet(std::string_view key, const std::vector<FieldValue>& fields,
                                  int64_t* added_count) {
  std::shared_lock<std::shared_mutex> lk(impl_->db_mu);
  return impl_->HSetInternal(key, fields, added_count, nullptr);
}

StorageStatus StorageEngine::HGet(std::string_view key, std::string_view field,
                                  std::optional<std::string>* value) {
  if (!value) return StorageStatus::InvalidArgument("value output is null");
  value->reset();

  std::shared_lock<std::shared_mutex> lk(impl_->db_mu);
  Metadata meta;
  StorageStatus s = impl_->ReadCompoundForReadAt(key, KeyType::kHash, impl_->NowMs(), &meta);
  if (s.is_not_found()) return StorageStatus::Ok();
  if (!s.ok()) return s;

  std::string subkey = EncodeSubKey(key, meta.version, field);
  std::string out;
  rocksdb::Status rs = impl_->db->Get(rocksdb::ReadOptions(), impl_->default_cf, subkey, &out);
  if (rs.IsNotFound()) return StorageStatus::Ok();
  if (!rs.ok()) return StorageStatus::IoError(rs.ToString());

  *value = std::move(out);
  return StorageStatus::Ok();
}

StorageStatus StorageEngine::HDel(std::string_view key, const std::vector<std::string>& fields,
                                  int64_t* removed_count) {
  std::shared_lock<std::shared_mutex> lk(impl_->db_mu);
  return impl_->HDelInternal(key, fields, removed_count, nullptr);
}

StorageStatus StorageEngine::HGetAll(std::string_view key, std::vector<FieldValue>* out) {
  if (!out) return StorageStatus::InvalidArgument("out is null");
  out->clear();

  std::shared_lock<std::shared_mutex> lk(impl_->db_mu);
  Metadata meta;
  StorageStatus s = impl_->ReadCompoundForReadAt(key, KeyType::kHash, impl_->NowMs(), &meta);
  if (s.is_not_found()) return StorageStatus::Ok();
  if (!s.ok()) return s;
  if (meta.size == 0) return StorageStatus::Ok();

  out->reserve(static_cast<size_t>(meta.size));
  const std::string prefix = EncodeSubKeyPrefix(key, meta.version);
  std::string upper_bound;
  rocksdb::Slice upper_slice;
  rocksdb::ReadOptions read_opts;
  if (ComputePrefixUpperBound(prefix, &upper_bound)) {
    upper_slice = rocksdb::Slice(upper_bound);
    read_opts.iterate_upper_bound = &upper_slice;
  }
  std::unique_ptr<rocksdb::Iterator> it(impl_->db->NewIterator(read_opts, impl_->default_cf));
  for (it->Seek(prefix); it->Valid(); it->Next()) {
    rocksdb::Slice k = it->key();
    if (!k.starts_with(prefix)) break;
    rocksdb::Slice v = it->value();
    out->push_back({std::string(k.data() + prefix.size(), k.size() - prefix.size()),
                    std::string(v.data(), v.size())});
  }
  if (!it->status().ok()) {
    return StorageStatus::IoError(it->status().ToString());
  }
  return StorageStatus::Ok();
}

}  // namespace kvstore::storage
