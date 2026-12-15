#include <memory>
#include <string>
#include <string_view>
#include <unordered_set>

#include "rocksdb/iterator.h"
#include "rocksdb/write_batch.h"
#include "storage/encoding.h"
#include "storage/rocksdb_store.h"
#include "storage/storage_engine.h"

namespace kvstore::storage {

StorageStatus StorageEngine::SAdd(std::string_view key, const std::vector<std::string>& members,
                                  int64_t* added_count) {
  if (!added_count) return StorageStatus::InvalidArgument("added_count output is null");
  *added_count = 0;
  if (members.empty()) return StorageStatus::Ok();

  Metadata meta;
  StorageStatus s = impl_->ReadCompoundForWrite(key, KeyType::kSet, &meta);
  if (!s.ok()) return s;

  std::unordered_set<std::string_view> unique_members;
  unique_members.reserve(members.size());
  for (const auto& m : members) unique_members.insert(m);

  rocksdb::WriteBatch batch;
  int64_t added = 0;
  const bool existed_before = meta.size > 0;
  for (std::string_view member : unique_members) {
    std::string subkey = EncodeSubKey(key, meta.version, member);
    if (existed_before) {
      std::string existing;
      rocksdb::Status rs =
          impl_->db->Get(rocksdb::ReadOptions(), impl_->default_cf, subkey, &existing);
      if (rs.ok()) continue;
      if (!rs.IsNotFound()) return StorageStatus::IoError(rs.ToString());
    }
    batch.Put(impl_->default_cf, subkey, rocksdb::Slice());
    ++added;
  }

  if (added == 0) return StorageStatus::Ok();

  meta.size += static_cast<uint64_t>(added);
  std::string encoded_meta;
  meta.Encode(&encoded_meta);
  batch.Put(impl_->metadata_cf, rocksdb::Slice(key.data(), key.size()), encoded_meta);

  s = impl_->WriteBatch(&batch);
  if (!s.ok()) return s;
  *added_count = added;
  return StorageStatus::Ok();
}

StorageStatus StorageEngine::SRem(std::string_view key, const std::vector<std::string>& members,
                                  int64_t* removed_count) {
  if (!removed_count) return StorageStatus::InvalidArgument("removed_count output is null");
  *removed_count = 0;
  if (members.empty()) return StorageStatus::Ok();

  Metadata meta;
  StorageStatus s = impl_->ReadCompoundForRead(key, KeyType::kSet, &meta);
  if (s.is_not_found()) return StorageStatus::Ok();
  if (!s.ok()) return s;

  std::unordered_set<std::string_view> unique_members;
  unique_members.reserve(members.size());
  for (const auto& m : members) unique_members.insert(m);

  rocksdb::WriteBatch batch;
  int64_t removed = 0;
  for (std::string_view member : unique_members) {
    std::string subkey = EncodeSubKey(key, meta.version, member);
    std::string existing;
    rocksdb::Status rs =
        impl_->db->Get(rocksdb::ReadOptions(), impl_->default_cf, subkey, &existing);
    if (rs.ok()) {
      batch.Delete(impl_->default_cf, subkey);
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
    batch.Delete(impl_->metadata_cf, rocksdb::Slice(key.data(), key.size()));
  } else {
    std::string encoded_meta;
    meta.Encode(&encoded_meta);
    batch.Put(impl_->metadata_cf, rocksdb::Slice(key.data(), key.size()), encoded_meta);
  }

  s = impl_->WriteBatch(&batch);
  if (!s.ok()) return s;
  *removed_count = removed;
  return StorageStatus::Ok();
}

StorageStatus StorageEngine::SIsMember(std::string_view key, std::string_view member,
                                       bool* is_member) {
  if (!is_member) return StorageStatus::InvalidArgument("is_member output is null");
  *is_member = false;

  Metadata meta;
  StorageStatus s = impl_->ReadCompoundForRead(key, KeyType::kSet, &meta);
  if (s.is_not_found()) return StorageStatus::Ok();
  if (!s.ok()) return s;

  std::string subkey = EncodeSubKey(key, meta.version, member);
  std::string existing;
  rocksdb::Status rs = impl_->db->Get(rocksdb::ReadOptions(), impl_->default_cf, subkey, &existing);
  if (rs.IsNotFound()) return StorageStatus::Ok();
  if (!rs.ok()) return StorageStatus::IoError(rs.ToString());

  *is_member = true;
  return StorageStatus::Ok();
}

StorageStatus StorageEngine::SMembers(std::string_view key, std::vector<std::string>* out) {
  if (!out) return StorageStatus::InvalidArgument("out is null");
  out->clear();

  Metadata meta;
  StorageStatus s = impl_->ReadCompoundForRead(key, KeyType::kSet, &meta);
  if (s.is_not_found()) return StorageStatus::Ok();
  if (!s.ok()) return s;

  const std::string prefix = EncodeSubKeyPrefix(key, meta.version);
  std::unique_ptr<rocksdb::Iterator> it(
      impl_->db->NewIterator(rocksdb::ReadOptions(), impl_->default_cf));
  for (it->Seek(prefix); it->Valid(); it->Next()) {
    rocksdb::Slice k = it->key();
    if (!k.starts_with(prefix)) break;
    std::string_view member;
    if (!DecodeSubKey(std::string_view(k.data(), k.size()), nullptr, nullptr, &member)) {
      return StorageStatus::IoError("corrupted set subkey");
    }
    out->emplace_back(member);
  }
  if (!it->status().ok()) {
    return StorageStatus::IoError(it->status().ToString());
  }
  return StorageStatus::Ok();
}

}  // namespace kvstore::storage
