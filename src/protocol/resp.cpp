#include "protocol/resp.h"

#include <algorithm>
#include <charconv>
#include <cstdint>
#include <limits>

namespace kvstore::protocol {

namespace {

bool ParseStrictInt64(std::string_view s, int64_t* out) {
  if (s.empty() || !out) return false;
  int64_t v = 0;
  const char* begin = s.data();
  const char* end = begin + s.size();
  auto res = std::from_chars(begin, end, v);
  if (res.ec != std::errc{} || res.ptr != end) return false;
  *out = v;
  return true;
}

bool FindCrlf(std::string_view buf, size_t pos, size_t* crlf_pos) {
  size_t idx = buf.find("\r\n", pos);
  if (idx == std::string_view::npos) return false;
  *crlf_pos = idx;
  return true;
}

// A line of length <= limit bytes without CRLF yet may hold at most `limit` bytes, or `limit + 1`
// bytes if the final buffered byte is '\r' (awaiting '\n' in the next TCP chunk).
bool ExceedsPendingLineLimit(std::string_view view, size_t pos, size_t limit) noexcept {
  const size_t avail = view.size() - pos;
  const bool trailing_cr = (!view.empty() && view.back() == '\r');
  if (trailing_cr && limit < std::numeric_limits<size_t>::max()) {
    return avail > limit + 1;
  }
  return avail > limit;
}

}  // namespace

RespParser::RespParser(RespLimits limits) : limits_(limits) {}

void RespParser::Feed(std::string_view data) {
  if (data.empty()) return;
  if (read_offset_ > 0 && (read_offset_ == buffer_.size() || read_offset_ >= 4096)) {
    buffer_.erase(0, read_offset_);
    read_offset_ = 0;
  }
  buffer_.append(data.data(), data.size());
}

size_t RespParser::BufferedBytes() const noexcept { return buffer_.size() - read_offset_; }

void RespParser::Reset() {
  buffer_.clear();
  read_offset_ = 0;
}

ParseStatus RespParser::TryPop(CommandArgs* out, std::string* error_msg) {
  if (!out) return ParseStatus::kProtocolError;
  out->args.clear();

  for (;;) {
    const std::string_view view(buffer_);
    // Skip empty CRLF lines between inline commands (Redis behavior).
    while (read_offset_ + 1 < view.size() && view[read_offset_] == '\r' &&
           view[read_offset_ + 1] == '\n') {
      read_offset_ += 2;
    }
    if (read_offset_ >= view.size()) {
      Reset();
      return ParseStatus::kIncomplete;
    }

    size_t pos = read_offset_;
    if (view[pos] == '*') {
      // Multibulk RESP2 command frame: *<count>\r\n$<len>\r\n<bytes>\r\n...
      size_t line_end = 0;
      if (!FindCrlf(view, pos + 1, &line_end)) {
        if (ExceedsPendingLineLimit(view, pos, limits_.max_inline_bytes)) {
          if (error_msg) *error_msg = "Protocol error: too big multibulk header line";
          return ParseStatus::kProtocolError;
        }
        return ParseStatus::kIncomplete;
      }
      if (line_end - pos > limits_.max_inline_bytes) {
        if (error_msg) *error_msg = "Protocol error: too big multibulk header line";
        return ParseStatus::kProtocolError;
      }

      int64_t array_len = 0;
      if (!ParseStrictInt64(view.substr(pos + 1, line_end - (pos + 1)), &array_len) ||
          array_len < 0) {
        if (error_msg) *error_msg = "Protocol error: invalid multibulk length";
        return ParseStatus::kProtocolError;
      }
      if (static_cast<size_t>(array_len) > limits_.max_array_len) {
        if (error_msg) *error_msg = "Protocol error: invalid multibulk length";
        return ParseStatus::kProtocolError;
      }

      pos = line_end + 2;
      // Bound initial reservation by buffered bytes (min 6 bytes per "$0\r\n\r\n" element)
      // to prevent memory amplification on incomplete oversized array headers.
      const size_t max_possible = (view.size() - pos) / 6;
      std::vector<std::string> parsed;
      parsed.reserve(std::min(static_cast<size_t>(array_len), max_possible));

      for (int64_t i = 0; i < array_len; ++i) {
        if (pos >= view.size()) return ParseStatus::kIncomplete;
        if (view[pos] != '$') {
          if (error_msg) *error_msg = "Protocol error: expected '$'";
          return ParseStatus::kProtocolError;
        }

        size_t bulk_line_end = 0;
        if (!FindCrlf(view, pos + 1, &bulk_line_end)) {
          if (ExceedsPendingLineLimit(view, pos, limits_.max_inline_bytes)) {
            if (error_msg) *error_msg = "Protocol error: too big bulk length line";
            return ParseStatus::kProtocolError;
          }
          return ParseStatus::kIncomplete;
        }
        if (bulk_line_end - pos > limits_.max_inline_bytes) {
          if (error_msg) *error_msg = "Protocol error: too big bulk length line";
          return ParseStatus::kProtocolError;
        }

        int64_t bulk_len = 0;
        if (!ParseStrictInt64(view.substr(pos + 1, bulk_line_end - (pos + 1)), &bulk_len) ||
            bulk_len < 0) {
          if (error_msg) *error_msg = "Protocol error: invalid bulk length";
          return ParseStatus::kProtocolError;
        }
        if (static_cast<size_t>(bulk_len) > limits_.max_bulk_bytes) {
          if (error_msg) *error_msg = "Protocol error: bulk length exceeds limit";
          return ParseStatus::kProtocolError;
        }

        const size_t data_start = bulk_line_end + 2;
        const size_t bulk_sz = static_cast<size_t>(bulk_len);
        const size_t remaining = view.size() - data_start;
        if (remaining < 2 || remaining - 2 < bulk_sz) {
          return ParseStatus::kIncomplete;
        }
        if (view[data_start + bulk_sz] != '\r' || view[data_start + bulk_sz + 1] != '\n') {
          if (error_msg) *error_msg = "Protocol error: expected CRLF after bulk payload";
          return ParseStatus::kProtocolError;
        }

        parsed.emplace_back(view.substr(data_start, bulk_sz));
        pos = data_start + bulk_sz + 2;
      }

      read_offset_ = pos;
      if (read_offset_ == buffer_.size()) {
        Reset();
      }
      if (parsed.empty()) {
        continue;
      }
      out->args = std::move(parsed);
      return ParseStatus::kOk;
    }

    // Inline command (e.g. "PING\r\n" or "SET k v\r\n").
    size_t line_end = 0;
    if (!FindCrlf(view, pos, &line_end)) {
      if (ExceedsPendingLineLimit(view, pos, limits_.max_inline_bytes)) {
        if (error_msg) *error_msg = "Protocol error: too big inline request";
        return ParseStatus::kProtocolError;
      }
      return ParseStatus::kIncomplete;
    }
    if (line_end - pos > limits_.max_inline_bytes) {
      if (error_msg) *error_msg = "Protocol error: too big inline request";
      return ParseStatus::kProtocolError;
    }

    std::string_view line = view.substr(pos, line_end - pos);
    std::vector<std::string> tokens;
    size_t i = 0;
    while (i < line.size()) {
      while (i < line.size() && (line[i] == ' ' || line[i] == '\t')) ++i;
      if (i >= line.size()) break;
      size_t start = i;
      while (i < line.size() && line[i] != ' ' && line[i] != '\t') ++i;
      tokens.emplace_back(line.substr(start, i - start));
    }

    read_offset_ = line_end + 2;
    if (read_offset_ == buffer_.size()) {
      Reset();
    }
    if (tokens.empty()) {
      continue;
    }
    out->args = std::move(tokens);
    return ParseStatus::kOk;
  }
}

namespace RespEncoder {

void AppendSimpleString(std::string* out, std::string_view value) {
  out->push_back('+');
  out->append(value.data(), value.size());
  out->append("\r\n", 2);
}

void AppendError(std::string* out, std::string_view message) {
  out->push_back('-');
  out->append(message.data(), message.size());
  out->append("\r\n", 2);
}

void AppendInteger(std::string* out, int64_t value) {
  char buf[32];
  auto res = std::to_chars(buf, buf + sizeof(buf), value);
  out->push_back(':');
  out->append(buf, static_cast<size_t>(res.ptr - buf));
  out->append("\r\n", 2);
}

void AppendBulkString(std::string* out, std::string_view value) {
  char hdr[36];
  hdr[0] = '$';
  auto res = std::to_chars(hdr + 1, hdr + sizeof(hdr) - 2, value.size());
  *res.ptr++ = '\r';
  *res.ptr++ = '\n';
  const size_t hdr_len = static_cast<size_t>(res.ptr - hdr);
  const size_t needed = out->size() + hdr_len + value.size() + 2;
  if (needed > out->capacity()) {
    const size_t grown = out->capacity() * 2;
    out->reserve(needed > grown ? needed : grown);
  }
  out->append(hdr, hdr_len);
  out->append(value.data(), value.size());
  out->append("\r\n", 2);
}

void AppendNullBulk(std::string* out) { out->append("$-1\r\n", 5); }

void AppendArrayHeader(std::string* out, size_t count) {
  char len_buf[32];
  auto res = std::to_chars(len_buf, len_buf + sizeof(len_buf), count);
  out->push_back('*');
  out->append(len_buf, static_cast<size_t>(res.ptr - len_buf));
  out->append("\r\n", 2);
}

}  // namespace RespEncoder

}  // namespace kvstore::protocol
