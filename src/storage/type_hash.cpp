#include <memory>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "rocksdb/iterator.h"
#include "rocksdb/write_batch.h"
#include "storage/encoding.h"
#include "storage/rocksdb_store.h"
#include "storage/storage_engine.h"

namespace kvstore::storage {

StorageStatus StorageEngine::Impl::HSetInternal(std::string_view key, const FieldValueView* fields,
                                                size_t field_count, int64_t* added_count,
                                                WriteContext* ctx) {
  if (!added_count) return StorageStatus::InvalidArgument("added_count output is null");
  *added_count = 0;
  if (field_count == 0) return StorageStatus::Ok();
  if (!fields) return StorageStatus::InvalidArgument("fields input is null");

  const uint64_t now_ms = NowMs(ctx);
  Metadata meta;
  StorageStatus s = ReadCompoundForWriteAt(key, KeyType::kHash, now_ms, &meta);
  if (!s.ok()) return s;

  rocksdb::WriteBatch batch;
  int64_t added = 0;
  const bool existed_before = meta.size > 0;

  if (field_count == 1) {
    const std::string subkey = EncodeSubKey(key, meta.version, fields[0].field);
    if (existed_before) {
      rocksdb::PinnableSlice existing;
      rocksdb::Status rs = db->Get(rocksdb::ReadOptions(), default_cf, subkey, &existing);
      if (rs.IsNotFound()) {
        ++added;
      } else if (!rs.ok()) {
        return StorageStatus::IoError(rs.ToString());
      }
    } else {
      ++added;
    }
    batch.Put(default_cf, subkey, rocksdb::Slice(fields[0].value.data(), fields[0].value.size()));
  } else {
    // Deduplicate repeated fields within a single HSET (last value wins).
    std::unordered_map<std::string_view, std::string_view> unique_fields;
    unique_fields.reserve(field_count);
    for (size_t i = 0; i < field_count; ++i) {
      unique_fields[fields[i].field] = fields[i].value;
    }

    for (const auto& entry : unique_fields) {
      std::string subkey = EncodeSubKey(key, meta.version, entry.first);
      if (existed_before) {
        rocksdb::PinnableSlice existing;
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
  }

  if (!existed_before || added > 0) {
    meta.size += static_cast<uint64_t>(added);
    std::string encoded_meta;
    meta.Encode(&encoded_meta);
    batch.Put(metadata_cf, rocksdb::Slice(key.data(), key.size()), encoded_meta);
  }

  WalOpView op;
  op.type = WalOpType::kHSet;
  op.write_ts_ms = now_ms;
  op.key = key;
  op.fields = fields;
  op.field_count = field_count;
  s = WriteBatchWithOp(&batch, op, ctx);
  if (!s.ok()) return s;
  *added_count = added;
  return StorageStatus::Ok();
}

StorageStatus StorageEngine::HSet(std::string_view key, const FieldValueView* fields,
                                  size_t field_count, int64_t* added_count) {
  auto lk = impl_->db_mu.LockShared();
  return impl_->HSetInternal(key, fields, field_count, added_count, nullptr);
}

void StorageEngine::HSetBatch(const std::vector<HSetBatchItem>& items,
                              std::vector<int64_t>* added_counts,
                              std::vector<StorageStatus>* statuses) {
  if (!added_counts || !statuses) return;
  const size_t n = items.size();
  added_counts->assign(n, 0);
  statuses->assign(n, StorageStatus::Ok());
  if (n == 0) return;

  auto lk = impl_->db_mu.LockShared();
  if (!impl_->db) {
    statuses->assign(n, StorageStatus::IoError("storage engine is closed"));
    return;
  }
  const uint64_t now_ms = impl_->NowMs();

  struct RunEntry {
    size_t item_idx{0};
    Metadata meta;
    bool existed_before{false};
    bool ok{true};
    int64_t added{0};
    std::vector<FieldValueView> dedup_fields;
    std::vector<std::string> subkeys;
  };

  size_t pos = 0;
  std::string encoded_meta;
  std::string encoded_op;

  while (pos < n) {
    if (items[pos].field_count == 0) {
      ++pos;
      continue;
    }
    if (!items[pos].fields) {
      (*statuses)[pos] = StorageStatus::InvalidArgument("fields input is null");
      ++pos;
      continue;
    }

    const size_t run_end = FindDistinctKeyRunEnd(items, pos, [](const HSetBatchItem& it) {
      return it.field_count > 0 && it.fields != nullptr;
    });
    const size_t m = run_end - pos;
    std::vector<rocksdb::Slice> meta_slices;
    std::vector<size_t> item_indices;
    meta_slices.reserve(m);
    item_indices.reserve(m);
    for (size_t i = 0; i < m; ++i) {
      const auto k = items[pos + i].key;
      meta_slices.emplace_back(k.data(), k.size());
      item_indices.push_back(pos + i);
    }

    std::vector<CompoundWriteMeta> write_metas;
    impl_->MultiGetCompoundMetaForWrite(KeyType::kHash, now_ms, meta_slices, item_indices,
                                        &write_metas, statuses);

    std::vector<RunEntry> entries(m);
    std::vector<rocksdb::Slice> probe_slices;
    std::vector<size_t> probe_entry_idx;
    probe_slices.reserve(m);
    probe_entry_idx.reserve(m);

    for (size_t i = 0; i < m; ++i) {
      RunEntry& e = entries[i];
      e.item_idx = item_indices[i];
      e.meta = write_metas[i].meta;
      e.existed_before = write_metas[i].existed_before;
      e.ok = write_metas[i].ok;
      if (!e.ok) continue;
      const auto& item = items[e.item_idx];

      if (item.field_count == 1) {
        e.dedup_fields.push_back(item.fields[0]);
      } else {
        std::unordered_map<std::string_view, std::string_view> uniq;
        uniq.reserve(item.field_count);
        for (size_t f = 0; f < item.field_count; ++f) {
          uniq[item.fields[f].field] = item.fields[f].value;
        }
        e.dedup_fields.reserve(uniq.size());
        for (const auto& kv : uniq) {
          e.dedup_fields.push_back(FieldValueView{kv.first, kv.second});
        }
      }

      e.subkeys.reserve(e.dedup_fields.size());
      for (const auto& fv : e.dedup_fields) {
        e.subkeys.push_back(EncodeSubKey(item.key, e.meta.version, fv.field));
        if (e.existed_before) {
          probe_slices.emplace_back(e.subkeys.back());
          probe_entry_idx.push_back(i);
        } else {
          ++e.added;
        }
      }
    }

    if (!probe_slices.empty()) {
      const size_t pn = probe_slices.size();
      std::vector<rocksdb::PinnableSlice> probe_vals(pn);
      std::vector<rocksdb::Status> probe_rs(pn);
      impl_->db->MultiGet(rocksdb::ReadOptions(), impl_->default_cf, pn, probe_slices.data(),
                          probe_vals.data(), probe_rs.data(), /*sorted_input=*/false);
      for (size_t j = 0; j < pn; ++j) {
        RunEntry& e = entries[probe_entry_idx[j]];
        if (!e.ok) continue;
        if (probe_rs[j].IsNotFound()) {
          ++e.added;
        } else if (!probe_rs[j].ok()) {
          (*statuses)[e.item_idx] = StorageStatus::IoError(probe_rs[j].ToString());
          e.ok = false;
        }
      }
    }

    rocksdb::WriteBatch batch;
    bool has_writes = false;
    for (size_t i = 0; i < m; ++i) {
      RunEntry& e = entries[i];
      if (!e.ok) continue;
      const auto& item = items[e.item_idx];
      for (size_t f = 0; f < e.dedup_fields.size(); ++f) {
        const auto val = e.dedup_fields[f].value;
        batch.Put(impl_->default_cf, e.subkeys[f], rocksdb::Slice(val.data(), val.size()));
      }
      if (!e.existed_before || e.added > 0) {
        e.meta.size += static_cast<uint64_t>(e.added);
        encoded_meta.clear();
        e.meta.Encode(&encoded_meta);
        batch.Put(impl_->metadata_cf, rocksdb::Slice(item.key.data(), item.key.size()),
                  encoded_meta);
      }
      WalOpView op;
      op.type = WalOpType::kHSet;
      op.write_ts_ms = now_ms;
      op.key = item.key;
      op.fields = item.fields;
      op.field_count = item.field_count;
      EncodeWalOp(op, &encoded_op);
      batch.PutLogData(encoded_op);
      (*added_counts)[e.item_idx] = e.added;
      has_writes = true;
    }

    if (has_writes) {
      StorageStatus ws = impl_->WriteAndNotifyUnlocked(&batch);
      if (!ws.ok()) {
        for (size_t i = 0; i < m; ++i) {
          if (entries[i].ok) {
            (*statuses)[entries[i].item_idx] = ws;
            (*added_counts)[entries[i].item_idx] = 0;
          }
        }
      }
    }

    pos = run_end;
  }
}

StorageStatus StorageEngine::HGet(std::string_view key, std::string_view field,
                                  std::optional<std::string>* value) {
  if (!value) return StorageStatus::InvalidArgument("value output is null");
  value->reset();

  auto lk = impl_->db_mu.LockShared();
  Metadata meta;
  StorageStatus s = impl_->ReadCompoundForRead(key, KeyType::kHash, &meta);
  if (s.is_not_found()) return StorageStatus::Ok();
  if (!s.ok()) return s;

  std::string subkey = EncodeSubKey(key, meta.version, field);
  rocksdb::PinnableSlice pinned;
  rocksdb::Status rs = impl_->db->Get(rocksdb::ReadOptions(), impl_->default_cf, subkey, &pinned);
  if (rs.IsNotFound()) return StorageStatus::Ok();
  if (!rs.ok()) return StorageStatus::IoError(rs.ToString());

  value->emplace(pinned.data(), pinned.size());
  return StorageStatus::Ok();
}

void StorageEngine::HGetBatch(
    const std::vector<std::pair<std::string_view, std::string_view>>& key_fields,
    std::vector<std::optional<std::string>>* values, std::vector<StorageStatus>* statuses) {
  if (!values || !statuses) return;
  const size_t n = key_fields.size();
  values->assign(n, std::nullopt);
  statuses->assign(n, StorageStatus::Ok());
  if (n == 0) return;

  auto lk = impl_->db_mu.LockShared();
  std::vector<size_t> sub_indices;
  std::vector<rocksdb::PinnableSlice> sub_vals;
  std::vector<rocksdb::Status> sub_rs;
  impl_->MultiGetCompoundSubkeys(KeyType::kHash, key_fields, &sub_indices, &sub_vals, &sub_rs,
                                 statuses);

  for (size_t j = 0; j < sub_indices.size(); ++j) {
    const size_t idx = sub_indices[j];
    if (sub_rs[j].IsNotFound()) continue;
    if (!sub_rs[j].ok()) {
      (*statuses)[idx] = StorageStatus::IoError(sub_rs[j].ToString());
      continue;
    }
    (*values)[idx].emplace(sub_vals[j].data(), sub_vals[j].size());
  }
}

StorageStatus StorageEngine::HDel(std::string_view key, const std::vector<std::string>& fields,
                                  int64_t* removed_count) {
  auto lk = impl_->db_mu.LockShared();
  return impl_->RemoveCompoundSubkeysInternal(key, KeyType::kHash, WalOpType::kHDel, fields,
                                              removed_count, nullptr);
}

StorageStatus StorageEngine::HGetAll(std::string_view key, std::vector<FieldValue>* out) {
  if (!out) return StorageStatus::InvalidArgument("out is null");
  out->clear();

  auto lk = impl_->db_mu.LockShared();
  Metadata meta;
  StorageStatus s = impl_->ReadCompoundForRead(key, KeyType::kHash, &meta);
  if (s.is_not_found()) return StorageStatus::Ok();
  if (!s.ok()) return s;
  if (meta.size == 0) return StorageStatus::Ok();

  out->reserve(static_cast<size_t>(meta.size));
  const std::string prefix = EncodeSubKeyPrefix(key, meta.version);
  std::string upper_bound;
  rocksdb::Slice upper_slice;
  auto it = impl_->NewCompoundPrefixIterator(impl_->default_cf, prefix, &upper_bound, &upper_slice);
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
