#pragma once

#include <atomic>
#include <cstdint>
#include <string>
#include <string_view>

#include "storage/status.h"

namespace kvstore::storage {

inline constexpr uint64_t kListInitialIndex = uint64_t{1} << 63U;

// Big-endian fixed-width integer codecs.
void EncodeFixed32BE(uint32_t value, std::string* out);
bool DecodeFixed32BE(std::string_view bytes, uint32_t* out);

void EncodeFixed64BE(uint64_t value, std::string* out);
bool DecodeFixed64BE(std::string_view bytes, uint64_t* out);

// Order-preserving IEEE-754 double codec for zset_score CF.
// Rejects NaN (returns false) and normalizes -0.0 to +0.0 so bytewise memcmp
// order matches numeric ascending order across all finite values and +/-inf.
bool EncodeDoubleOrderPreserving(double value, std::string* out);
bool DecodeDoubleOrderPreserving(std::string_view bytes, double* out);

// Raw IEEE-754 double codec (big-endian bit pattern) for default CF zset member->score.
bool EncodeRawDouble(double value, std::string* out);
bool DecodeRawDouble(std::string_view bytes, double* out);

// Kvrocks-style metadata stored in the `metadata` column family.
struct Metadata {
  KeyType type{KeyType::kNone};
  uint64_t expire_ms{0};  // 0 means no expiration.
  uint64_t version{0};    // Unused (0) for String; strictly > 0 for compound types.
  uint64_t size{0};       // Element/field/member count for compound types.
  uint64_t head{kListInitialIndex};
  uint64_t tail{kListInitialIndex};

  bool IsExpired(uint64_t now_ms) const noexcept { return expire_ms > 0 && expire_ms <= now_ms; }

  void Encode(std::string* out) const;
  static bool Decode(std::string_view bytes, Metadata* out);
};

// Inline String encoding in `metadata` CF: [flags:1B][expire_ms:8B][payload].
void EncodeStringValue(uint64_t expire_ms, std::string_view payload, std::string* out);
bool DecodeStringValue(std::string_view raw, uint64_t* expire_ms, std::string_view* payload);

// Prefix-safe internal subkey encoding in `default` CF:
// [key_len:4B BE][user_key][version:8B BE][subkey]
std::string EncodeSubKeyPrefix(std::string_view user_key, uint64_t version);
// Computes the lexicographically smallest exclusive upper bound for keys starting with `prefix`.
// Returns false only if `prefix` is empty or consists solely of 0xFF bytes.
bool ComputePrefixUpperBound(std::string_view prefix, std::string* out);
std::string EncodeSubKey(std::string_view user_key, uint64_t version, std::string_view subkey);
bool DecodeSubKey(std::string_view internal_key, std::string_view* user_key, uint64_t* version,
                  std::string_view* subkey);

// List element subkey encoding (8-byte big-endian index).
std::string EncodeListIndex(uint64_t index);

// ZSet score-ordered key encoding in `zset_score` CF:
// [key_len:4B BE][user_key][version:8B BE][order_preserving_score:8B][member]
bool EncodeZSetScoreKey(std::string_view user_key, uint64_t version, double score,
                        std::string_view member, std::string* out);
bool DecodeZSetScoreKey(std::string_view internal_key, std::string_view* user_key,
                        uint64_t* version, double* score, std::string_view* member);

// Thread-safe strictly monotonic non-zero 64-bit version generator.
class VersionGenerator {
 public:
  VersionGenerator() = default;
  uint64_t Next(uint64_t now_us) noexcept;
  uint64_t Current() const noexcept;
  void AdvanceAtLeast(uint64_t min_version) noexcept;

 private:
  std::atomic<uint64_t> last_{0};
};

// Incremental IEEE 802.3 CRC32 checksum (pass 0 for initial call).
uint32_t Crc32(std::string_view data, uint32_t init = 0) noexcept;

// Canonical Redis base-10 int64 parser (matches Redis string2ll: rejects "-0", leading zeros,
// leading '+', whitespace, and out-of-range values).
bool ParseCanonicalInt64(std::string_view s, int64_t* out) noexcept;

// Strict base-10 uint64 parser (rejects signs, whitespace, trailing characters, and overflow).
bool ParseStrictUint64(std::string_view s, uint64_t* out) noexcept;

}  // namespace kvstore::storage
