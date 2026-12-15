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

  rocksdb::WriteBatch batch;
  int64_t added = 0;
  const bool existed_before = meta.size > 0;

  if (fields.size() == 1) {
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
    unique_fields.reserve(fields.size());
    for (const auto& fv : fields) {
      unique_fields[fv.field] = fv.value;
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

  if (ctx && ctx->is_replica_apply) {
    s = CommitWriteBatch(&batch, {}, ctx);
  } else {
    WalOp op;
    op.type = WalOpType::kHSet;
    op.write_ts_ms = now_ms;
    op.key.assign(key.data(), key.size());
    op.fields = fields;
    s = WriteBatchWithOp(&batch, op, ctx);
  }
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
  auto lk = impl_->db_mu.LockShared();
  return impl_->HSetInternal(key, fields, added_count, nullptr);
}

StorageStatus StorageEngine::HSetSingle(std::string_view key, std::string_view field,
                                        std::string_view value, int64_t* added_count) {
  if (!added_count) return StorageStatus::InvalidArgument("added_count output is null");
  *added_count = 0;

  auto lk = impl_->db_mu.LockShared();
  const uint64_t now_ms = impl_->NowMs();
  Metadata meta;
  StorageStatus s = impl_->ReadCompoundForWriteAt(key, KeyType::kHash, now_ms, &meta);
  if (!s.ok()) return s;

  const bool existed_before = meta.size > 0;
  const std::string subkey = EncodeSubKey(key, meta.version, field);
  int64_t added = 0;
  if (existed_before) {
    rocksdb::PinnableSlice existing;
    rocksdb::Status rs =
        impl_->db->Get(rocksdb::ReadOptions(), impl_->default_cf, subkey, &existing);
    if (rs.IsNotFound()) {
      added = 1;
    } else if (!rs.ok()) {
      return StorageStatus::IoError(rs.ToString());
    }
  } else {
    added = 1;
  }

  rocksdb::WriteBatch batch;
  batch.Put(impl_->default_cf, subkey, rocksdb::Slice(value.data(), value.size()));
  if (!existed_before || added > 0) {
    meta.size += static_cast<uint64_t>(added);
    std::string encoded_meta;
    meta.Encode(&encoded_meta);
    batch.Put(impl_->metadata_cf, rocksdb::Slice(key.data(), key.size()), encoded_meta);
  }

  const FieldValueView fv{field, value};
  std::string encoded_op;
  EncodeHSetWalOp(now_ms, key, &fv, 1, &encoded_op);
  s = impl_->CommitWriteBatch(&batch, encoded_op, nullptr);
  if (!s.ok()) return s;
  *added_count = added;
  return StorageStatus::Ok();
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

    // Build maximal contiguous run of distinct non-empty-field keys.
    size_t run_end = pos + 1;
    while (run_end < n && items[run_end].field_count > 0) {
      bool dup = false;
      for (size_t j = pos; j < run_end; ++j) {
        if (items[j].key == items[run_end].key) {
          dup = true;
          break;
        }
      }
      if (dup) break;
      ++run_end;
    }

    const size_t m = run_end - pos;
    std::vector<rocksdb::Slice> meta_slices;
    meta_slices.reserve(m);
    for (size_t i = 0; i < m; ++i) {
      const auto k = items[pos + i].key;
      meta_slices.emplace_back(k.data(), k.size());
    }
    std::vector<rocksdb::PinnableSlice> meta_vals(m);
    std::vector<rocksdb::Status> meta_rs(m);
    impl_->db->MultiGet(rocksdb::ReadOptions(), impl_->metadata_cf, m, meta_slices.data(),
                        meta_vals.data(), meta_rs.data(), /*sorted_input=*/false);

    std::vector<RunEntry> entries(m);
    std::vector<rocksdb::Slice> probe_slices;
    std::vector<size_t> probe_entry_idx;
    probe_slices.reserve(m);
    probe_entry_idx.reserve(m);

    for (size_t i = 0; i < m; ++i) {
      RunEntry& e = entries[i];
      e.item_idx = pos + i;
      const auto& item = items[e.item_idx];

      if (meta_rs[i].IsNotFound()) {
        e.meta.type = KeyType::kHash;
        e.meta.version = impl_->NextVersion();
        e.existed_before = false;
      } else if (!meta_rs[i].ok()) {
        (*statuses)[e.item_idx] = StorageStatus::IoError(meta_rs[i].ToString());
        e.ok = false;
        continue;
      } else {
        if (!Metadata::Decode(std::string_view(meta_vals[i].data(), meta_vals[i].size()),
                              &e.meta)) {
          (*statuses)[e.item_idx] = StorageStatus::IoError("corrupted metadata record");
          e.ok = false;
          continue;
        }
        if (e.meta.IsExpired(now_ms)) {
          e.meta = Metadata{};
          e.meta.type = KeyType::kHash;
          e.meta.version = impl_->NextVersion();
          e.existed_before = false;
        } else if (e.meta.type != KeyType::kHash) {
          (*statuses)[e.item_idx] = StorageStatus::WrongType();
          e.ok = false;
          continue;
        } else {
          e.existed_before = e.meta.size > 0;
        }
      }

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
      EncodeHSetWalOp(now_ms, item.key, item.fields, item.field_count, &encoded_op);
      batch.PutLogData(encoded_op);
      (*added_counts)[e.item_idx] = e.added;
      has_writes = true;
    }

    if (has_writes) {
      rocksdb::Status ws = impl_->db->Write(rocksdb::WriteOptions(), &batch);
      if (!ws.ok()) {
        const StorageStatus io_err = StorageStatus::IoError(ws.ToString());
        for (size_t i = 0; i < m; ++i) {
          if (entries[i].ok) {
            (*statuses)[entries[i].item_idx] = io_err;
            (*added_counts)[entries[i].item_idx] = 0;
          }
        }
      } else {
        impl_->NotifyWriteCommitted();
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
  StorageStatus s = impl_->ReadCompoundForReadAt(key, KeyType::kHash, impl_->NowMs(), &meta);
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
  const uint64_t now_ms = impl_->NowMs();

  std::vector<rocksdb::Slice> meta_slices;
  meta_slices.reserve(n);
  for (const auto& kf : key_fields) {
    meta_slices.emplace_back(kf.first.data(), kf.first.size());
  }
  std::vector<rocksdb::PinnableSlice> meta_vals(n);
  std::vector<rocksdb::Status> meta_rs(n);
  impl_->db->MultiGet(rocksdb::ReadOptions(), impl_->metadata_cf, n, meta_slices.data(),
                      meta_vals.data(), meta_rs.data(), /*sorted_input=*/false);

  std::vector<std::string> subkeys;
  std::vector<size_t> sub_indices;
  subkeys.reserve(n);
  sub_indices.reserve(n);

  for (size_t i = 0; i < n; ++i) {
    if (meta_rs[i].IsNotFound()) continue;
    if (!meta_rs[i].ok()) {
      (*statuses)[i] = StorageStatus::IoError(meta_rs[i].ToString());
      continue;
    }
    Metadata meta;
    if (!Metadata::Decode(std::string_view(meta_vals[i].data(), meta_vals[i].size()), &meta)) {
      (*statuses)[i] = StorageStatus::IoError("corrupted metadata record");
      continue;
    }
    if (meta.IsExpired(now_ms)) continue;
    if (meta.type != KeyType::kHash) {
      (*statuses)[i] = StorageStatus::WrongType();
      continue;
    }
    subkeys.push_back(EncodeSubKey(key_fields[i].first, meta.version, key_fields[i].second));
    sub_indices.push_back(i);
  }

  if (subkeys.empty()) return;
  const size_t m = subkeys.size();
  std::vector<rocksdb::Slice> sub_slices;
  sub_slices.reserve(m);
  for (const auto& sk : subkeys) {
    sub_slices.emplace_back(sk);
  }
  std::vector<rocksdb::PinnableSlice> sub_vals(m);
  std::vector<rocksdb::Status> sub_rs(m);
  impl_->db->MultiGet(rocksdb::ReadOptions(), impl_->default_cf, m, sub_slices.data(),
                      sub_vals.data(), sub_rs.data(), /*sorted_input=*/false);

  for (size_t j = 0; j < m; ++j) {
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
  return impl_->HDelInternal(key, fields, removed_count, nullptr);
}

StorageStatus StorageEngine::HGetAll(std::string_view key, std::vector<FieldValue>* out) {
  if (!out) return StorageStatus::InvalidArgument("out is null");
  out->clear();

  auto lk = impl_->db_mu.LockShared();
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
