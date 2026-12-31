#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>

namespace kvstore::replication {

inline constexpr size_t kMaxWalOpPayloadBytes = 128U * 1024U * 1024U;
inline constexpr size_t kMaxReplNameBytes = 4096U;

enum class FrameType : uint8_t {
  kFileHeader = 0x01,
  kFullSyncEnd = 0x02,
  kWalOp = 0x03,
  kHeartbeat = 0x04,
  kResyncRequired = 0x05,
  kAck = 0x10,
};

struct FileHeaderFrame {
  std::string relative_name;
  uint64_t file_size{0};
  uint32_t crc32{0};
};

struct WalOpFrame {
  uint64_t seq_start{0};
  uint64_t seq_end{0};
  std::string payload;
};

struct PsyncReply {
  enum class Kind : uint8_t {
    kFullResync = 0,
    kContinue = 1,
  };

  Kind kind{Kind::kContinue};
  std::string master_repl_id;
  uint64_t checkpoint_seq{0};
  uint64_t master_max_version{0};
  size_t file_count{0};
};

struct ReplFrame {
  FrameType type{FrameType::kHeartbeat};
  uint64_t u64_value{0};  // kFullSyncEnd, kHeartbeat, kAck
  FileHeaderFrame file_header;
  WalOpFrame wal_op;
  std::string message;  // kResyncRequired
};

// Validates single-segment filename (prevents path traversal on replica staging).
bool IsSafeCheckpointFilename(std::string_view name);

// Handshake wire codecs (zero socket / zero RocksDB dependency).
std::string EncodePsyncCommand(std::string_view repl_id, uint64_t next_seq,
                               uint16_t listening_port);
std::string FormatContinueReply(std::string_view master_repl_id);
std::string FormatFullResyncReply(std::string_view master_repl_id, uint64_t exact_seq,
                                  uint64_t max_version, size_t file_count);
bool ParsePsyncReply(std::string_view line, PsyncReply* out);

// Binary frame encoders (include leading 1-byte FrameType tag).
bool EncodeFileHeaderFrame(const FileHeaderFrame& hdr, std::string* out);
void EncodeU64Frame(FrameType type, uint64_t value, std::string* out);
bool EncodeWalOpFrameHeaderAndCrc(uint64_t seq_start, uint64_t seq_end, std::string_view payload,
                                  std::string* hdr_out, std::string* crc_out);
bool EncodeWalOpFrame(uint64_t seq_start, uint64_t seq_end, std::string_view payload,
                      std::string* out);
void EncodeResyncRequiredFrame(std::string_view msg, std::string* out);

// Single streaming/in-memory binary frame decoder (shared by repl_transport and fuzz/unit tests).
using ReadExactFn = bool (*)(void* ctx, void* dst, size_t len);
bool DecodeReplFrameFrom(ReadExactFn read_exact, void* ctx, ReplFrame* out);

// Pure in-memory frame decoder (consumes exact frame with no trailing bytes).
bool DecodeReplFrame(std::string_view wire, ReplFrame* out);

}  // namespace kvstore::replication
