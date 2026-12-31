#include "replication/repl_transport.h"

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
#include <fstream>
#include <string>
#include <string_view>

#include "storage/encoding.h"

namespace kvstore::replication {

namespace {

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

bool SendFileHeader(int fd, const FileHeaderFrame& hdr, const std::atomic<bool>& cancel) {
  std::string buf;
  if (!EncodeFileHeaderFrame(hdr, &buf)) return false;
  return SendAll(fd, buf.data(), buf.size(), cancel);
}

bool SendU64Frame(int fd, FrameType type, uint64_t value, const std::atomic<bool>& cancel) {
  std::string buf;
  EncodeU64Frame(type, value, &buf);
  return SendAll(fd, buf.data(), buf.size(), cancel);
}

bool SendWalOpFrame(int fd, uint64_t seq_start, uint64_t seq_end, std::string_view payload,
                    const std::atomic<bool>& cancel) {
  std::string hdr;
  std::string crc_buf;
  if (!EncodeWalOpFrameHeaderAndCrc(seq_start, seq_end, payload, &hdr, &crc_buf)) return false;
  if (!SendAll(fd, hdr.data(), hdr.size(), cancel)) return false;
  if (!payload.empty() && !SendAll(fd, payload.data(), payload.size(), cancel)) return false;
  return SendAll(fd, crc_buf.data(), crc_buf.size(), cancel);
}

bool SendResyncRequiredFrame(int fd, std::string_view msg, const std::atomic<bool>& cancel) {
  std::string buf;
  EncodeResyncRequiredFrame(msg, &buf);
  return SendAll(fd, buf.data(), buf.size(), cancel);
}

bool RecvReplFrame(int fd, ReplFrame* frame, const std::atomic<bool>& cancel, int timeout_ms) {
  struct SocketReadCtx {
    int fd;
    const std::atomic<bool>& cancel;
    int timeout_ms;
  };
  SocketReadCtx ctx{fd, cancel, timeout_ms};
  return DecodeReplFrameFrom(
      [](void* raw_ctx, void* dst, size_t len) -> bool {
        const auto* c = static_cast<const SocketReadCtx*>(raw_ctx);
        return RecvExact(c->fd, dst, len, c->cancel, c->timeout_ms);
      },
      &ctx, frame);
}

bool SendCheckpointFile(int fd, const std::filesystem::path& file_path, const FileHeaderFrame& hdr,
                        const std::atomic<bool>& cancel) {
  if (!SendFileHeader(fd, hdr, cancel)) return false;
  std::ifstream ifs(file_path, std::ios::binary);
  if (!ifs.is_open()) return false;

  char buf[64 * 1024];
  uint64_t sent = 0;
  while (sent < hdr.file_size) {
    if (cancel.load(std::memory_order_acquire)) return false;
    const size_t want = static_cast<size_t>(std::min<uint64_t>(sizeof(buf), hdr.file_size - sent));
    ifs.read(buf, static_cast<std::streamsize>(want));
    const std::streamsize got = ifs.gcount();
    if (got <= 0) return false;
    if (!SendAll(fd, buf, static_cast<size_t>(got), cancel, 10000)) return false;
    sent += static_cast<uint64_t>(got);
  }
  return true;
}

bool RecvCheckpointFile(int fd, const std::filesystem::path& dst_path, const FileHeaderFrame& hdr,
                        const std::atomic<bool>& cancel, int timeout_ms) {
  std::ofstream ofs(dst_path, std::ios::binary | std::ios::trunc);
  if (!ofs.is_open()) return false;

  char buf[64 * 1024];
  uint64_t remaining = hdr.file_size;
  uint32_t crc = 0;
  while (remaining > 0) {
    const size_t chunk = static_cast<size_t>(std::min<uint64_t>(sizeof(buf), remaining));
    if (!RecvExact(fd, buf, chunk, cancel, timeout_ms)) return false;
    ofs.write(buf, static_cast<std::streamsize>(chunk));
    if (!ofs.good()) return false;
    crc = storage::Crc32(std::string_view(buf, chunk), crc);
    remaining -= chunk;
  }
  ofs.flush();
  if (!ofs.good()) return false;
  ofs.close();
  return crc == hdr.crc32;
}

}  // namespace kvstore::replication
