#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <string>
#include <string_view>

#include "replication/repl_codec.h"

namespace kvstore::replication {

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

// Typed replication frame transport built on repl_codec.
bool SendFileHeader(int fd, const FileHeaderFrame& hdr, const std::atomic<bool>& cancel);
bool SendU64Frame(int fd, FrameType type, uint64_t value, const std::atomic<bool>& cancel);
bool SendWalOpFrame(int fd, uint64_t seq_start, uint64_t seq_end, std::string_view payload,
                    const std::atomic<bool>& cancel);
bool SendResyncRequiredFrame(int fd, std::string_view msg, const std::atomic<bool>& cancel);

// Receives and validates one complete framed replication message (1-byte tag + body).
bool RecvReplFrame(int fd, ReplFrame* frame, const std::atomic<bool>& cancel,
                   int timeout_ms = 5000);

// Streams a single checkpoint file with header and incremental CRC32 verification.
bool SendCheckpointFile(int fd, const std::filesystem::path& file_path, const FileHeaderFrame& hdr,
                        const std::atomic<bool>& cancel);
bool RecvCheckpointFile(int fd, const std::filesystem::path& dst_path, const FileHeaderFrame& hdr,
                        const std::atomic<bool>& cancel, int timeout_ms = 15000);

}  // namespace kvstore::replication
