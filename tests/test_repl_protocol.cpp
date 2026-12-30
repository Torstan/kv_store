#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <string>
#include <string_view>
#include <thread>

#include "replication/repl_protocol.h"
#include "storage/encoding.h"
#include "test_util.h"

using namespace kvstore::replication;
using namespace kvstore::storage;

namespace {

struct SocketPair {
  int fds[2]{-1, -1};

  bool Open() {
    if (::socketpair(AF_UNIX, SOCK_STREAM, 0, fds) != 0) return false;
    ConfigureReplicationSocket(fds[0]);
    ConfigureReplicationSocket(fds[1]);
    return true;
  }

  void CloseWrite() {
    if (fds[0] >= 0) {
      ::close(fds[0]);
      fds[0] = -1;
    }
  }

  ~SocketPair() {
    if (fds[0] >= 0) ::close(fds[0]);
    if (fds[1] >= 0) ::close(fds[1]);
  }
};

void AppendU16BE(uint16_t v, std::string* out) {
  const auto u = static_cast<uint32_t>(v);
  out->push_back(static_cast<char>((u >> 8U) & 0xFFU));
  out->push_back(static_cast<char>(u & 0xFFU));
}

}  // namespace

KV_TEST(Crc32StandardVectorAndIncrementalInvariance) {
  // Standard IEEE 802.3 CRC32 check value for ASCII "123456789".
  EXPECT_EQ(Crc32("123456789"), uint32_t{0xCBF43926U});
  const uint32_t part1 = Crc32("1234", 0);
  const uint32_t full = Crc32("56789", part1);
  EXPECT_EQ(full, uint32_t{0xCBF43926U});
  EXPECT_EQ(Crc32(""), uint32_t{0U});
}

KV_TEST(IsSafeCheckpointFilenameRejectsPathTraversalAndMalformedNames) {
  EXPECT_TRUE(IsSafeCheckpointFilename("CURRENT"));
  EXPECT_TRUE(IsSafeCheckpointFilename("MANIFEST-000001"));
  EXPECT_TRUE(IsSafeCheckpointFilename("000042.sst"));
  EXPECT_TRUE(IsSafeCheckpointFilename("OPTIONS-000007"));

  EXPECT_FALSE(IsSafeCheckpointFilename(""));
  EXPECT_FALSE(IsSafeCheckpointFilename("."));
  EXPECT_FALSE(IsSafeCheckpointFilename(".."));
  EXPECT_FALSE(IsSafeCheckpointFilename("../escape"));
  EXPECT_FALSE(IsSafeCheckpointFilename("dir/file.sst"));
  EXPECT_FALSE(IsSafeCheckpointFilename("dir\\file.sst"));
  EXPECT_FALSE(IsSafeCheckpointFilename(std::string_view("bad\0name", 8)));
  EXPECT_FALSE(IsSafeCheckpointFilename(std::string(4097, 'a')));
}

KV_TEST(FileHeaderFrameRoundTripAndRejectsUnsafeOrOversizedNames) {
  std::atomic<bool> cancel{false};

  // Valid round-trip.
  {
    SocketPair sp;
    ASSERT_TRUE(sp.Open());
    FileHeaderFrame sent{"000012.sst", 123456ULL, 0xDEADBEEFU};
    ASSERT_TRUE(SendFileHeader(sp.fds[0], sent, cancel));
    uint8_t ftype = 0;
    ASSERT_TRUE(RecvExact(sp.fds[1], &ftype, 1, cancel));
    EXPECT_EQ(ftype, static_cast<uint8_t>(FrameType::kFileHeader));
    FileHeaderFrame got;
    ASSERT_TRUE(RecvFileHeaderBody(sp.fds[1], &got, cancel));
    EXPECT_EQ(got.relative_name, sent.relative_name);
    EXPECT_EQ(got.file_size, sent.file_size);
    EXPECT_EQ(got.crc32, sent.crc32);
  }

  // Sender refuses unsafe path traversal filename.
  {
    SocketPair sp;
    ASSERT_TRUE(sp.Open());
    EXPECT_FALSE(SendFileHeader(sp.fds[0], FileHeaderFrame{"../pwn", 10, 0}, cancel));
    EXPECT_FALSE(SendFileHeader(sp.fds[0], FileHeaderFrame{"a/b.sst", 10, 0}, cancel));
  }

  // Receiver rejects raw-injected path traversal, zero-length, and oversized filenames.
  for (const std::string& bad_name : {std::string(".."), std::string("../pwn"),
                                      std::string("sub/file"), std::string("a\0b", 3)}) {
    SocketPair sp;
    ASSERT_TRUE(sp.Open());
    std::string raw;
    AppendU16BE(static_cast<uint16_t>(bad_name.size()), &raw);
    raw.append(bad_name);
    EncodeFixed64BE(10, &raw);
    EncodeFixed32BE(0, &raw);
    ASSERT_TRUE(SendAll(sp.fds[0], raw.data(), raw.size(), cancel));
    FileHeaderFrame got;
    EXPECT_FALSE(RecvFileHeaderBody(sp.fds[1], &got, cancel));
  }

  // Zero-length and >4096-byte filename lengths rejected immediately before body read.
  for (uint16_t bad_len : {uint16_t{0}, uint16_t{4097}}) {
    SocketPair sp;
    ASSERT_TRUE(sp.Open());
    std::string raw;
    AppendU16BE(bad_len, &raw);
    ASSERT_TRUE(SendAll(sp.fds[0], raw.data(), raw.size(), cancel));
    FileHeaderFrame got;
    EXPECT_FALSE(RecvFileHeaderBody(sp.fds[1], &got, cancel));
  }
}

KV_TEST(WalOpFrameRoundTripAndRejectsBadCrcInvertedSeqOversizeAndTruncation) {
  std::atomic<bool> cancel{false};
  const std::string bin_payload("KVOP\x01\x01\0\xff\r\npayload", 17);

  // Valid round-trip.
  {
    SocketPair sp;
    ASSERT_TRUE(sp.Open());
    ASSERT_TRUE(SendWalOpFrame(sp.fds[0], 10, 12, bin_payload, cancel));
    uint8_t ftype = 0;
    ASSERT_TRUE(RecvExact(sp.fds[1], &ftype, 1, cancel));
    EXPECT_EQ(ftype, static_cast<uint8_t>(FrameType::kWalOp));
    WalOpFrame got;
    ASSERT_TRUE(RecvWalOpFrameBody(sp.fds[1], &got, cancel));
    EXPECT_EQ(got.seq_start, uint64_t{10});
    EXPECT_EQ(got.seq_end, uint64_t{12});
    EXPECT_EQ(got.payload, bin_payload);
  }

  // Reject inverted seq_end < seq_start even with valid CRC32 (D008 fix #7).
  {
    SocketPair sp;
    ASSERT_TRUE(sp.Open());
    ASSERT_TRUE(SendWalOpFrame(sp.fds[0], 20, 19, bin_payload, cancel));
    uint8_t ftype = 0;
    ASSERT_TRUE(RecvExact(sp.fds[1], &ftype, 1, cancel));
    WalOpFrame got;
    EXPECT_FALSE(RecvWalOpFrameBody(sp.fds[1], &got, cancel));
  }

  // Reject corrupted payload bit (CRC32 mismatch).
  {
    SocketPair sp;
    ASSERT_TRUE(sp.Open());
    std::string hdr;
    EncodeFixed64BE(5, &hdr);
    EncodeFixed64BE(6, &hdr);
    EncodeFixed32BE(static_cast<uint32_t>(bin_payload.size()), &hdr);
    uint32_t crc = Crc32(hdr, 0);
    crc = Crc32(bin_payload, crc);
    std::string corrupted = bin_payload;
    corrupted[0] = static_cast<char>(static_cast<unsigned char>(corrupted[0]) ^ 0x01U);
    std::string frame = hdr + corrupted;
    EncodeFixed32BE(crc, &frame);
    ASSERT_TRUE(SendAll(sp.fds[0], frame.data(), frame.size(), cancel));
    WalOpFrame got;
    EXPECT_FALSE(RecvWalOpFrameBody(sp.fds[1], &got, cancel));
  }

  // Reject corrupted CRC32 field itself.
  {
    SocketPair sp;
    ASSERT_TRUE(sp.Open());
    std::string hdr;
    EncodeFixed64BE(5, &hdr);
    EncodeFixed64BE(6, &hdr);
    EncodeFixed32BE(static_cast<uint32_t>(bin_payload.size()), &hdr);
    uint32_t crc = Crc32(hdr, 0);
    crc = Crc32(bin_payload, crc) ^ 0x80000000U;
    std::string frame = hdr + bin_payload;
    EncodeFixed32BE(crc, &frame);
    ASSERT_TRUE(SendAll(sp.fds[0], frame.data(), frame.size(), cancel));
    WalOpFrame got;
    EXPECT_FALSE(RecvWalOpFrameBody(sp.fds[1], &got, cancel));
  }

  // Reject oversized payload_len (> 128 MiB) immediately without large allocation.
  {
    SocketPair sp;
    ASSERT_TRUE(sp.Open());
    std::string hdr;
    EncodeFixed64BE(1, &hdr);
    EncodeFixed64BE(1, &hdr);
    EncodeFixed32BE(128U * 1024U * 1024U + 1U, &hdr);
    ASSERT_TRUE(SendAll(sp.fds[0], hdr.data(), hdr.size(), cancel));
    WalOpFrame got;
    EXPECT_FALSE(RecvWalOpFrameBody(sp.fds[1], &got, cancel));
  }

  // Reject truncated frame on peer EOF.
  {
    SocketPair sp;
    ASSERT_TRUE(sp.Open());
    std::string partial;
    EncodeFixed64BE(1, &partial);
    EncodeFixed64BE(1, &partial);
    EncodeFixed32BE(10, &partial);
    partial.append("short");
    ASSERT_TRUE(SendAll(sp.fds[0], partial.data(), partial.size(), cancel));
    sp.CloseWrite();
    WalOpFrame got;
    EXPECT_FALSE(RecvWalOpFrameBody(sp.fds[1], &got, cancel));
  }
}

KV_TEST(U64ResyncAndCrlfLineFrameBoundaries) {
  std::atomic<bool> cancel{false};

  // U64 frame round-trip.
  {
    SocketPair sp;
    ASSERT_TRUE(sp.Open());
    ASSERT_TRUE(SendU64Frame(sp.fds[0], FrameType::kAck, 0x0102030405060708ULL, cancel));
    uint8_t ftype = 0;
    uint64_t val = 0;
    ASSERT_TRUE(RecvExact(sp.fds[1], &ftype, 1, cancel));
    EXPECT_EQ(ftype, static_cast<uint8_t>(FrameType::kAck));
    ASSERT_TRUE(RecvU64FrameBody(sp.fds[1], &val, cancel));
    EXPECT_EQ(val, uint64_t{0x0102030405060708ULL});
  }

  // ResyncRequired round-trip & oversized length rejection.
  {
    SocketPair sp;
    ASSERT_TRUE(sp.Open());
    ASSERT_TRUE(SendResyncRequiredFrame(sp.fds[0], "WAL gap detected", cancel));
    uint8_t ftype = 0;
    std::string msg;
    ASSERT_TRUE(RecvExact(sp.fds[1], &ftype, 1, cancel));
    EXPECT_EQ(ftype, static_cast<uint8_t>(FrameType::kResyncRequired));
    ASSERT_TRUE(RecvResyncRequiredBody(sp.fds[1], &msg, cancel));
    EXPECT_EQ(msg, std::string("WAL gap detected"));
  }
  {
    SocketPair sp;
    ASSERT_TRUE(sp.Open());
    std::string raw;
    AppendU16BE(4097, &raw);
    ASSERT_TRUE(SendAll(sp.fds[0], raw.data(), raw.size(), cancel));
    std::string msg;
    EXPECT_FALSE(RecvResyncRequiredBody(sp.fds[1], &msg, cancel));
  }

  // RecvLineCrlf exact parsing without over-reading trailing binary frame, plus max_len
  // enforcement.
  {
    SocketPair sp;
    ASSERT_TRUE(sp.Open());
    const std::string wire = "+CONTINUE abc\r\nX";
    ASSERT_TRUE(SendAll(sp.fds[0], wire.data(), wire.size(), cancel));
    std::string line;
    ASSERT_TRUE(RecvLineCrlf(sp.fds[1], &line, 64, cancel));
    EXPECT_EQ(line, std::string("+CONTINUE abc"));
    char trailing = 0;
    ASSERT_TRUE(RecvExact(sp.fds[1], &trailing, 1, cancel));
    EXPECT_EQ(trailing, 'X');
  }
  {
    SocketPair sp;
    ASSERT_TRUE(sp.Open());
    const std::string over = "0123456789\r\n";
    ASSERT_TRUE(SendAll(sp.fds[0], over.data(), over.size(), cancel));
    std::string line;
    EXPECT_FALSE(RecvLineCrlf(sp.fds[1], &line, 8, cancel));
  }

  // RecvLineCrlf enforces a single total deadline rather than resetting timeout_ms per byte.
  {
    SocketPair sp;
    ASSERT_TRUE(sp.Open());
    std::atomic<bool> stop_writer{false};
    const std::string slow_line = "+SLOW_DRIP\r\n";
    std::thread writer([&]() {
      for (char ch : slow_line) {
        if (stop_writer.load(std::memory_order_acquire)) break;
        if (!SendAll(sp.fds[0], &ch, 1, stop_writer, 200)) break;
        std::this_thread::sleep_for(std::chrono::milliseconds(35));
      }
    });
    std::string line;
    const bool ok = RecvLineCrlf(sp.fds[1], &line, 64, cancel, /*timeout_ms=*/120);
    stop_writer.store(true, std::memory_order_release);
    writer.join();
    EXPECT_FALSE(ok);
  }
}

KV_TEST_MAIN()
