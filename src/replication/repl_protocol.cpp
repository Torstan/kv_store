#include "replication/repl_protocol.h"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <string>

#include "storage/encoding.h"

namespace kvstore::replication {

namespace {

constexpr size_t kMaxWalOpPayloadBytes = 128U * 1024U * 1024U;
constexpr size_t kMaxNameBytes = 4096U;
constexpr int kPollSliceMs = 50;

int SendFlags() noexcept {
#ifdef MSG_NOSIGNAL
  return MSG_NOSIGNAL;
#else
  return 0;
#endif
}

bool SetNonBlocking(int fd) {
  int fl = ::fcntl(fd, F_GETFL, 0);
  if (fl < 0) return false;
  unsigned int ufl = static_cast<unsigned int>(fl) | static_cast<unsigned int>(O_NONBLOCK);
  return ::fcntl(fd, F_SETFL, static_cast<int>(ufl)) >= 0;
}

uint16_t DecodeU16BE(const uint8_t* p) {
  return static_cast<uint16_t>((static_cast<unsigned int>(p[0]) << 8U) |
                               static_cast<unsigned int>(p[1]));
}

void EncodeU16BE(uint16_t v, std::string* out) {
  const unsigned int uv = static_cast<unsigned int>(v);
  out->push_back(static_cast<char>((uv >> 8U) & 0xFFU));
  out->push_back(static_cast<char>(uv & 0xFFU));
}

}  // namespace

void ConfigureReplicationSocket(int fd) {
  if (fd < 0) return;
  int nodelay = 1;
  ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &nodelay, sizeof(nodelay));
#ifdef SO_NOSIGPIPE
  int nosigpipe = 1;
  ::setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &nosigpipe, sizeof(nosigpipe));
#endif
  (void)SetNonBlocking(fd);
}

int ConnectTcpWithCancel(const std::string& host, uint16_t port, int timeout_ms,
                         const std::atomic<bool>& cancel) {
  struct addrinfo hints{};
  hints.ai_family = AF_INET;
  hints.ai_socktype = SOCK_STREAM;
  struct addrinfo* res = nullptr;
  const std::string port_str = std::to_string(port);
  if (::getaddrinfo(host.c_str(), port_str.c_str(), &hints, &res) != 0 || !res) {
    return -1;
  }

  int fd = ::socket(res->ai_family, res->ai_socktype, res->ai_protocol);
  if (fd < 0) {
    ::freeaddrinfo(res);
    return -1;
  }
  ConfigureReplicationSocket(fd);

  int rc = ::connect(fd, res->ai_addr, res->ai_addrlen);
  ::freeaddrinfo(res);
  if (rc == 0) {
    return fd;
  }
  if (errno != EINPROGRESS) {
    ::close(fd);
    return -1;
  }

  const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
  while (!cancel.load(std::memory_order_acquire)) {
    auto now = std::chrono::steady_clock::now();
    if (now >= deadline) break;
    int remain = static_cast<int>(
        std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now).count());
    struct pollfd pfd{};
    pfd.fd = fd;
    pfd.events = POLLOUT;
    int pr = ::poll(&pfd, 1, std::min(remain, kPollSliceMs));
    if (pr < 0) {
      if (errno == EINTR) continue;
      break;
    }
    if (pr == 0) continue;
    int so_err = 0;
    socklen_t err_len = sizeof(so_err);
    if (::getsockopt(fd, SOL_SOCKET, SO_ERROR, &so_err, &err_len) == 0 && so_err == 0) {
      return fd;
    }
    break;
  }

  ::close(fd);
  return -1;
}

bool SendAll(int fd, const void* data, size_t len, const std::atomic<bool>& cancel,
             int timeout_ms) {
  const auto* ptr = static_cast<const char*>(data);
  size_t sent = 0;
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
  while (sent < len) {
    if (cancel.load(std::memory_order_acquire)) return false;
    ssize_t n = ::send(fd, ptr + sent, len - sent, SendFlags());
    if (n > 0) {
      sent += static_cast<size_t>(n);
      continue;
    }
    if (n < 0 && errno == EINTR) continue;
    if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
      auto now = std::chrono::steady_clock::now();
      if (now >= deadline) return false;
      int remain = static_cast<int>(
          std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now).count());
      struct pollfd pfd{};
      pfd.fd = fd;
      pfd.events = POLLOUT;
      int pr = ::poll(&pfd, 1, std::min(remain, kPollSliceMs));
      if (pr < 0) {
        if (errno == EINTR) continue;
        return false;
      }
      if (pr > 0 && (static_cast<unsigned int>(pfd.revents) &
                     (static_cast<unsigned int>(POLLERR) | static_cast<unsigned int>(POLLHUP) |
                      static_cast<unsigned int>(POLLNVAL))) != 0U) {
        return false;
      }
      continue;
    }
    return false;
  }
  return true;
}

bool RecvExact(int fd, void* dst, size_t len, const std::atomic<bool>& cancel, int timeout_ms) {
  auto* ptr = static_cast<char*>(dst);
  size_t got = 0;
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
  while (got < len) {
    if (cancel.load(std::memory_order_acquire)) return false;
    ssize_t n = ::recv(fd, ptr + got, len - got, 0);
    if (n > 0) {
      got += static_cast<size_t>(n);
      continue;
    }
    if (n == 0) return false;
    if (errno == EINTR) continue;
    if (errno == EAGAIN || errno == EWOULDBLOCK) {
      auto now = std::chrono::steady_clock::now();
      if (now >= deadline) return false;
      int remain = static_cast<int>(
          std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now).count());
      struct pollfd pfd{};
      pfd.fd = fd;
      pfd.events = POLLIN;
      int pr = ::poll(&pfd, 1, std::min(remain, kPollSliceMs));
      if (pr < 0) {
        if (errno == EINTR) continue;
        return false;
      }
      if (pr > 0 &&
          (static_cast<unsigned int>(pfd.revents) &
           (static_cast<unsigned int>(POLLERR) | static_cast<unsigned int>(POLLNVAL))) != 0U) {
        return false;
      }
      continue;
    }
    return false;
  }
  return true;
}

bool RecvLineCrlf(int fd, std::string* line_out, size_t max_len, const std::atomic<bool>& cancel,
                  int timeout_ms) {
  if (!line_out) return false;
  line_out->clear();
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
  while (line_out->size() < max_len) {
    const auto now = std::chrono::steady_clock::now();
    if (now >= deadline) return false;
    const int remain_ms = static_cast<int>(std::max<int64_t>(
        1, std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now).count()));
    char c = 0;
    if (!RecvExact(fd, &c, 1, cancel, remain_ms)) return false;
    line_out->push_back(c);
    if (line_out->size() >= 2 && (*line_out)[line_out->size() - 2] == '\r' &&
        (*line_out)[line_out->size() - 1] == '\n') {
      line_out->resize(line_out->size() - 2);
      return true;
    }
  }
  return false;
}

int PollReadable(int fd, int timeout_ms, const std::atomic<bool>& cancel) {
  if (cancel.load(std::memory_order_acquire)) return 0;
  struct pollfd pfd{};
  pfd.fd = fd;
  pfd.events = POLLIN;
  int pr = ::poll(&pfd, 1, timeout_ms);
  if (pr < 0) {
    return (errno == EINTR) ? 0 : -1;
  }
  if (pr == 0) return 0;
  if ((static_cast<unsigned int>(pfd.revents) &
       (static_cast<unsigned int>(POLLERR) | static_cast<unsigned int>(POLLNVAL))) != 0U) {
    return -1;
  }
  return 1;
}

bool IsSafeCheckpointFilename(std::string_view name) {
  if (name.empty() || name.size() > kMaxNameBytes) return false;
  if (name == "." || name == "..") return false;
  for (char c : name) {
    if (c == '/' || c == '\\' || c == '\0') return false;
  }
  return true;
}

bool SendFileHeader(int fd, const FileHeaderFrame& hdr, const std::atomic<bool>& cancel) {
  if (!IsSafeCheckpointFilename(hdr.relative_name)) return false;
  std::string buf;
  buf.reserve(1 + 2 + hdr.relative_name.size() + 8 + 4);
  buf.push_back(static_cast<char>(FrameType::kFileHeader));
  EncodeU16BE(static_cast<uint16_t>(hdr.relative_name.size()), &buf);
  buf.append(hdr.relative_name);
  storage::EncodeFixed64BE(hdr.file_size, &buf);
  storage::EncodeFixed32BE(hdr.crc32, &buf);
  return SendAll(fd, buf.data(), buf.size(), cancel);
}

bool RecvFileHeaderBody(int fd, FileHeaderFrame* hdr, const std::atomic<bool>& cancel) {
  if (!hdr) return false;
  uint8_t len_buf[2];
  if (!RecvExact(fd, len_buf, 2, cancel)) return false;
  const uint16_t name_len = DecodeU16BE(len_buf);
  if (name_len == 0 || name_len > kMaxNameBytes) return false;

  std::string name(name_len, '\0');
  if (!RecvExact(fd, name.data(), name_len, cancel)) return false;
  if (!IsSafeCheckpointFilename(name)) return false;

  char meta[12];
  if (!RecvExact(fd, meta, 12, cancel)) return false;
  uint64_t fsize = 0;
  uint32_t crc = 0;
  if (!storage::DecodeFixed64BE(std::string_view(meta, 8), &fsize) ||
      !storage::DecodeFixed32BE(std::string_view(meta + 8, 4), &crc)) {
    return false;
  }

  hdr->relative_name = std::move(name);
  hdr->file_size = fsize;
  hdr->crc32 = crc;
  return true;
}

bool SendU64Frame(int fd, FrameType type, uint64_t value, const std::atomic<bool>& cancel) {
  std::string buf;
  buf.reserve(9);
  buf.push_back(static_cast<char>(type));
  storage::EncodeFixed64BE(value, &buf);
  return SendAll(fd, buf.data(), buf.size(), cancel);
}

bool RecvU64FrameBody(int fd, uint64_t* value, const std::atomic<bool>& cancel) {
  if (!value) return false;
  char buf[8];
  if (!RecvExact(fd, buf, 8, cancel)) return false;
  return storage::DecodeFixed64BE(std::string_view(buf, 8), value);
}

bool SendWalOpFrame(int fd, uint64_t seq_start, uint64_t seq_end, std::string_view payload,
                    const std::atomic<bool>& cancel) {
  if (payload.size() > kMaxWalOpPayloadBytes) return false;
  std::string hdr;
  hdr.reserve(1 + 8 + 8 + 4);
  hdr.push_back(static_cast<char>(FrameType::kWalOp));
  storage::EncodeFixed64BE(seq_start, &hdr);
  storage::EncodeFixed64BE(seq_end, &hdr);
  storage::EncodeFixed32BE(static_cast<uint32_t>(payload.size()), &hdr);

  uint32_t crc = storage::Crc32(std::string_view(hdr.data() + 1, hdr.size() - 1), 0);
  crc = storage::Crc32(payload, crc);
  std::string crc_buf;
  storage::EncodeFixed32BE(crc, &crc_buf);

  if (!SendAll(fd, hdr.data(), hdr.size(), cancel)) return false;
  if (!payload.empty() && !SendAll(fd, payload.data(), payload.size(), cancel)) return false;
  return SendAll(fd, crc_buf.data(), crc_buf.size(), cancel);
}

bool RecvWalOpFrameBody(int fd, WalOpFrame* frame, const std::atomic<bool>& cancel) {
  if (!frame) return false;
  char hdr[20];
  if (!RecvExact(fd, hdr, 20, cancel)) return false;
  uint64_t seq_start = 0;
  uint64_t seq_end = 0;
  uint32_t payload_len = 0;
  if (!storage::DecodeFixed64BE(std::string_view(hdr, 8), &seq_start) ||
      !storage::DecodeFixed64BE(std::string_view(hdr + 8, 8), &seq_end) ||
      !storage::DecodeFixed32BE(std::string_view(hdr + 16, 4), &payload_len)) {
    return false;
  }
  if (seq_end < seq_start || payload_len > kMaxWalOpPayloadBytes) return false;

  std::string payload(payload_len, '\0');
  if (payload_len > 0 && !RecvExact(fd, payload.data(), payload_len, cancel)) return false;

  char crc_raw[4];
  if (!RecvExact(fd, crc_raw, 4, cancel)) return false;
  uint32_t expected_crc = 0;
  if (!storage::DecodeFixed32BE(std::string_view(crc_raw, 4), &expected_crc)) return false;

  uint32_t actual_crc = storage::Crc32(std::string_view(hdr, 20), 0);
  actual_crc = storage::Crc32(payload, actual_crc);
  if (actual_crc != expected_crc) return false;

  frame->seq_start = seq_start;
  frame->seq_end = seq_end;
  frame->payload = std::move(payload);
  return true;
}

bool SendResyncRequiredFrame(int fd, std::string_view msg, const std::atomic<bool>& cancel) {
  const uint16_t len = static_cast<uint16_t>(std::min(msg.size(), kMaxNameBytes));
  std::string buf;
  buf.reserve(3 + len);
  buf.push_back(static_cast<char>(FrameType::kResyncRequired));
  EncodeU16BE(len, &buf);
  buf.append(msg.substr(0, len));
  return SendAll(fd, buf.data(), buf.size(), cancel);
}

bool RecvResyncRequiredBody(int fd, std::string* msg, const std::atomic<bool>& cancel) {
  if (!msg) return false;
  uint8_t len_buf[2];
  if (!RecvExact(fd, len_buf, 2, cancel)) return false;
  const uint16_t len = DecodeU16BE(len_buf);
  if (len > kMaxNameBytes) return false;
  msg->assign(len, '\0');
  return len == 0 || RecvExact(fd, msg->data(), len, cancel);
}

}  // namespace kvstore::replication
