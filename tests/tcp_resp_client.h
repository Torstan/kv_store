#pragma once

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

namespace kvstore::test {

// Minimal synchronous TCP RESP2 client shared by end-to-end test suites.
class TcpRespClient {
 public:
  TcpRespClient() = default;
  ~TcpRespClient() { Close(); }

  TcpRespClient(const TcpRespClient&) = delete;
  TcpRespClient& operator=(const TcpRespClient&) = delete;

  bool Connect(uint16_t port) {
    Close();
    fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd_ < 0) return false;
    struct timeval tv{};
    tv.tv_sec = 5;
    tv.tv_usec = 0;
    ::setsockopt(fd_, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    ::setsockopt(fd_, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    ::inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
    if (::connect(fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
      Close();
      return false;
    }
    return true;
  }

  void Close() {
    if (fd_ >= 0) {
      ::close(fd_);
      fd_ = -1;
    }
    rbuf_.clear();
  }

  static std::string EncodeCmd(const std::vector<std::string>& args) {
    std::string out = "*" + std::to_string(args.size()) + "\r\n";
    for (const auto& a : args) {
      out += "$" + std::to_string(a.size()) + "\r\n";
      out += a;
      out += "\r\n";
    }
    return out;
  }

  bool SendRaw(const std::string& data) {
    size_t sent = 0;
    while (sent < data.size()) {
      ssize_t n = ::send(fd_, data.data() + sent, data.size() - sent, 0);
      if (n <= 0) return false;
      sent += static_cast<size_t>(n);
    }
    return true;
  }

  // Reads one complete RESP2 reply frame (simple string, error, integer, bulk, or array).
  bool ReadReply(std::string* out) {
    out->clear();
    return ReadElement(out);
  }

  std::string Command(const std::vector<std::string>& args) {
    if (!SendRaw(EncodeCmd(args))) return "<SEND_ERR>";
    std::string reply;
    if (!ReadReply(&reply)) return "<RECV_ERR>";
    return reply;
  }

 private:
  bool ReadExact(size_t n, std::string* dst) {
    while (rbuf_.size() < n) {
      char tmp[4096];
      ssize_t r = ::recv(fd_, tmp, sizeof(tmp), 0);
      if (r <= 0) return false;
      rbuf_.append(tmp, static_cast<size_t>(r));
    }
    dst->append(rbuf_, 0, n);
    rbuf_.erase(0, n);
    return true;
  }

  bool ReadLine(std::string* line) {
    for (;;) {
      size_t pos = rbuf_.find("\r\n");
      if (pos != std::string::npos) {
        line->assign(rbuf_, 0, pos + 2);
        rbuf_.erase(0, pos + 2);
        return true;
      }
      char tmp[4096];
      ssize_t r = ::recv(fd_, tmp, sizeof(tmp), 0);
      if (r <= 0) return false;
      rbuf_.append(tmp, static_cast<size_t>(r));
    }
  }

  bool ReadElement(std::string* out) {
    std::string line;
    if (!ReadLine(&line) || line.empty()) return false;
    out->append(line);
    char prefix = line[0];
    if (prefix == '+' || prefix == '-' || prefix == ':') return true;
    if (prefix == '$') {
      long long len = std::stoll(line.substr(1, line.size() - 3));
      if (len < 0) return true;
      return ReadExact(static_cast<size_t>(len) + 2, out);
    }
    if (prefix == '*') {
      long long count = std::stoll(line.substr(1, line.size() - 3));
      if (count < 0) return true;
      for (long long i = 0; i < count; ++i) {
        if (!ReadElement(out)) return false;
      }
      return true;
    }
    return false;
  }

  int fd_{-1};
  std::string rbuf_;
};

}  // namespace kvstore::test
