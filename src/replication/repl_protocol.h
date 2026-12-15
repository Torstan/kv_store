#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>

namespace kvstore::replication {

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

// Socket utilities with poll-based cancellation and SIGPIPE protection.
void ConfigureReplicationSocket(int fd);
int ConnectTcpWithCancel(const std::string& host, uint16_t port, int timeout_ms,
                         const std::atomic<bool>& cancel);

bool SendAll(int fd, const void* data, size_t len, const std::atomic<bool>& cancel,
             int timeout_ms = 5000);
bool RecvExact(int fd, void* dst, size_t len, const std::atomic<bool>& cancel,
               int timeout_ms = 5000);
// Reads a single CRLF-terminated line byte-by-byte (no over-reading into binary frames).
bool RecvLineCrlf(int fd, std::string* line_out, size_t max_len, const std::atomic<bool>& cancel,
                  int timeout_ms = 5000);

// Checks if fd has readable data (returns 1 readable, 0 timeout/cancelled, -1 error).
int PollReadable(int fd, int timeout_ms, const std::atomic<bool>& cancel);

// Validates single-segment filename (prevents path traversal on replica staging).
bool IsSafeCheckpointFilename(std::string_view name);

// Binary frame encoders/senders and decoders/receivers.
bool SendFileHeader(int fd, const FileHeaderFrame& hdr, const std::atomic<bool>& cancel);
bool RecvFileHeaderBody(int fd, FileHeaderFrame* hdr, const std::atomic<bool>& cancel);

// Fixed-width [FrameType:1B][uint64_t BE:8B] frames (kFullSyncEnd, kHeartbeat, kAck).
bool SendU64Frame(int fd, FrameType type, uint64_t value, const std::atomic<bool>& cancel);
bool RecvU64FrameBody(int fd, uint64_t* value, const std::atomic<bool>& cancel);

bool SendWalOpFrame(int fd, uint64_t seq_start, uint64_t seq_end, std::string_view payload,
                    const std::atomic<bool>& cancel);
bool RecvWalOpFrameBody(int fd, WalOpFrame* frame, const std::atomic<bool>& cancel);

bool SendResyncRequiredFrame(int fd, std::string_view msg, const std::atomic<bool>& cancel);
bool RecvResyncRequiredBody(int fd, std::string* msg, const std::atomic<bool>& cancel);

}  // namespace kvstore::replication
