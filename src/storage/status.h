#pragma once

#include <cstdint>
#include <string>
#include <utility>

namespace kvstore::storage {

enum class KeyType : uint8_t {
  kNone = 0,
  kString = 1,
  kHash = 2,
  kList = 3,
  kSet = 4,
  kZSet = 5,
};

inline const char* KeyTypeName(KeyType type) noexcept {
  switch (type) {
    case KeyType::kNone:
      return "none";
    case KeyType::kString:
      return "string";
    case KeyType::kHash:
      return "hash";
    case KeyType::kList:
      return "list";
    case KeyType::kSet:
      return "set";
    case KeyType::kZSet:
      return "zset";
  }
  return "none";
}

enum class StatusCode : uint8_t {
  kOk = 0,
  kNotFound = 1,
  kWrongType = 2,
  kInvalidArgument = 3,
  kOverflow = 4,
  kIoError = 5,
};

struct StorageStatus {
  StatusCode code{StatusCode::kOk};
  std::string message;

  bool ok() const noexcept { return code == StatusCode::kOk; }
  bool is_not_found() const noexcept { return code == StatusCode::kNotFound; }
  bool is_wrong_type() const noexcept { return code == StatusCode::kWrongType; }

  static StorageStatus Ok() { return {StatusCode::kOk, {}}; }
  static StorageStatus NotFound() { return {StatusCode::kNotFound, {}}; }
  static StorageStatus WrongType() {
    return {StatusCode::kWrongType,
            "WRONGTYPE Operation against a key holding the wrong kind of value"};
  }
  static StorageStatus InvalidArgument(std::string msg) {
    return {StatusCode::kInvalidArgument, std::move(msg)};
  }
  static StorageStatus Overflow(std::string msg) { return {StatusCode::kOverflow, std::move(msg)}; }
  static StorageStatus IoError(std::string msg) { return {StatusCode::kIoError, std::move(msg)}; }
};

}  // namespace kvstore::storage
