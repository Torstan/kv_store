#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace kvstore::storage {

struct FieldValue {
  std::string field;
  std::string value;
};

struct ScoreMember {
  double score{0.0};
  std::string member;
};

enum class WalOpType : uint8_t {
  kSet = 1,
  kDel = 2,
  kPExpireAt = 3,
  kIncrBy = 4,
  kHSet = 5,
  kHDel = 6,
  kLPush = 7,
  kRPush = 8,
  kLPop = 9,
  kSAdd = 10,
  kSRem = 11,
  kZAdd = 12,
  kZRem = 13,
  kNoOp = 14,
};

struct WalOp {
  WalOpType type{WalOpType::kNoOp};
  uint64_t write_ts_ms{0};
  std::string key;
  std::string value;
  uint64_t expire_at_ms{0};
  int64_t delta{0};
  std::vector<FieldValue> fields;
  std::vector<std::string> items;
  std::vector<ScoreMember> score_members;
};

struct FieldValueView {
  std::string_view field;
  std::string_view value;
};

// Non-owning view over a logical WAL op, used by master storage writes to encode KVOP v1 records
// with zero heap copies while sharing the same wire encoder as owning WalOp.
struct WalOpView {
  WalOpType type{WalOpType::kNoOp};
  uint64_t write_ts_ms{0};
  std::string_view key;
  std::string_view value;
  uint64_t expire_at_ms{0};
  int64_t delta{0};
  const FieldValueView* fields{nullptr};
  size_t field_count{0};
  const std::string_view* items{nullptr};
  size_t item_count{0};
  const std::vector<std::string>* owned_items{nullptr};
  const std::vector<ScoreMember>* score_members{nullptr};
};

// Compact WAL-internal LogData marker for master SET operations (reconstructed from the
// immediately preceding PutCF on metadata_cf, avoiding double-storing large string values in WAL).
inline constexpr std::string_view kCompactSetLogMagic = "KVOS";
inline constexpr uint8_t kCompactSetLogVersion = 1;
inline constexpr size_t kCompactSetLogBytes = 4 + 1 + 8;

void EncodeWalOp(const WalOpView& op, std::string* out);
void EncodeWalOp(const WalOp& op, std::string* out);
bool DecodeWalOp(std::string_view bytes, WalOp* out);

void EncodeCompactSetLogData(uint64_t write_ts_ms, char out[kCompactSetLogBytes]);
bool DecodeCompactSetLogData(std::string_view blob, uint64_t* write_ts_ms);
bool DecodeCompactSetWalOp(std::string_view log_blob, std::string_view meta_key,
                           std::string_view meta_val, WalOp* out);

}  // namespace kvstore::storage
