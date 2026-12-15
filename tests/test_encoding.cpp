#include <cmath>
#include <cstdint>
#include <limits>
#include <string>
#include <string_view>
#include <vector>

#include "storage/encoding.h"
#include "test_util.h"

using namespace kvstore::storage;

KV_TEST(FixedIntegerBigEndianRoundTripAndOrder) {
  std::vector<uint32_t> vals32 = {0, 1, 255, 256, 0x01020304U, 0x7FFFFFFFU, 0xFFFFFFFFU};
  std::vector<std::string> enc32;
  for (uint32_t v : vals32) {
    std::string buf;
    EncodeFixed32BE(v, &buf);
    ASSERT_TRUE(buf.size() == 4);
    uint32_t decoded = 0;
    ASSERT_TRUE(DecodeFixed32BE(buf, &decoded));
    EXPECT_EQ(decoded, v);
    enc32.push_back(buf);
  }
  for (size_t i = 1; i < enc32.size(); ++i) {
    EXPECT_LT(enc32[i - 1], enc32[i]);
  }
  uint32_t dummy32 = 0;
  EXPECT_FALSE(DecodeFixed32BE("abc", &dummy32));

  std::vector<uint64_t> vals64 = {0,
                                  1,
                                  0x0102030405060708ULL,
                                  (uint64_t{1} << 63U) - 1U,
                                  uint64_t{1} << 63U,
                                  std::numeric_limits<uint64_t>::max()};
  std::vector<std::string> enc64;
  for (uint64_t v : vals64) {
    std::string buf;
    EncodeFixed64BE(v, &buf);
    ASSERT_TRUE(buf.size() == 8);
    uint64_t decoded = 0;
    ASSERT_TRUE(DecodeFixed64BE(buf, &decoded));
    EXPECT_EQ(decoded, v);
    enc64.push_back(buf);
  }
  for (size_t i = 1; i < enc64.size(); ++i) {
    EXPECT_LT(enc64[i - 1], enc64[i]);
  }
  uint64_t dummy64 = 0;
  EXPECT_FALSE(DecodeFixed64BE("1234567", &dummy64));
}

KV_TEST(OrderPreservingDoubleCodec) {
  const double inf = std::numeric_limits<double>::infinity();
  const double denorm = std::numeric_limits<double>::denorm_min();
  const double lowest = std::numeric_limits<double>::lowest();
  const double max_v = std::numeric_limits<double>::max();

  // Strictly ascending numeric values must produce strictly ascending byte strings.
  std::vector<double> sorted_vals = {-inf,   lowest, -1e100, -10.5, -1.0,  -denorm, 0.0,
                                     denorm, 1e-9,   1.0,    10.5,  1e100, max_v,   inf};
  std::vector<std::string> encoded;
  for (double v : sorted_vals) {
    std::string buf;
    ASSERT_TRUE(EncodeDoubleOrderPreserving(v, &buf));
    ASSERT_TRUE(buf.size() == 8);
    double out = 0.0;
    ASSERT_TRUE(DecodeDoubleOrderPreserving(buf, &out));
    EXPECT_EQ(out, v);
    encoded.push_back(buf);
  }
  for (size_t i = 1; i < encoded.size(); ++i) {
    EXPECT_LT(encoded[i - 1], encoded[i]);
  }

  // -0.0 must normalize to identical encoding as +0.0.
  std::string neg_zero;
  std::string pos_zero;
  ASSERT_TRUE(EncodeDoubleOrderPreserving(-0.0, &neg_zero));
  ASSERT_TRUE(EncodeDoubleOrderPreserving(+0.0, &pos_zero));
  EXPECT_EQ(neg_zero, pos_zero);

  // NaN must be rejected.
  std::string nan_buf;
  EXPECT_FALSE(EncodeDoubleOrderPreserving(std::numeric_limits<double>::quiet_NaN(), &nan_buf));
  EXPECT_FALSE(EncodeRawDouble(std::numeric_limits<double>::quiet_NaN(), &nan_buf));
}

KV_TEST(MetadataAndStringEncodingRoundTrip) {
  // String inline value.
  std::string raw_str;
  std::string binary_payload("hello\0world\r\n", 13);
  EncodeStringValue(123456789ULL, binary_payload, &raw_str);
  uint64_t expire_ms = 0;
  std::string_view payload;
  ASSERT_TRUE(DecodeStringValue(raw_str, &expire_ms, &payload));
  EXPECT_EQ(expire_ms, 123456789ULL);
  EXPECT_EQ(payload, std::string_view(binary_payload));

  // Metadata::Decode on string value should also identify kString and expire_ms.
  Metadata str_meta;
  ASSERT_TRUE(Metadata::Decode(raw_str, &str_meta));
  EXPECT_EQ(str_meta.type, KeyType::kString);
  EXPECT_EQ(str_meta.expire_ms, 123456789ULL);
  EXPECT_FALSE(str_meta.IsExpired(123456788ULL));
  EXPECT_TRUE(str_meta.IsExpired(123456789ULL));

  // Hash / Set / ZSet metadata (25 bytes).
  for (KeyType t : {KeyType::kHash, KeyType::kSet, KeyType::kZSet}) {
    Metadata m;
    m.type = t;
    m.expire_ms = 0;
    m.version = 42;
    m.size = 7;
    std::string enc;
    m.Encode(&enc);
    EXPECT_EQ(enc.size(), size_t{25});
    Metadata dec;
    ASSERT_TRUE(Metadata::Decode(enc, &dec));
    EXPECT_EQ(dec.type, t);
    EXPECT_EQ(dec.expire_ms, uint64_t{0});
    EXPECT_EQ(dec.version, uint64_t{42});
    EXPECT_EQ(dec.size, uint64_t{7});
    EXPECT_FALSE(dec.IsExpired(999999999ULL));
  }

  // List metadata (41 bytes with head and tail).
  Metadata list_meta;
  list_meta.type = KeyType::kList;
  list_meta.expire_ms = 5000;
  list_meta.version = 99;
  list_meta.size = 3;
  list_meta.head = kListInitialIndex - 2;
  list_meta.tail = kListInitialIndex + 1;
  std::string list_enc;
  list_meta.Encode(&list_enc);
  EXPECT_EQ(list_enc.size(), size_t{41});
  Metadata list_dec;
  ASSERT_TRUE(Metadata::Decode(list_enc, &list_dec));
  EXPECT_EQ(list_dec.type, KeyType::kList);
  EXPECT_EQ(list_dec.expire_ms, uint64_t{5000});
  EXPECT_EQ(list_dec.version, uint64_t{99});
  EXPECT_EQ(list_dec.size, uint64_t{3});
  EXPECT_EQ(list_dec.head, kListInitialIndex - 2);
  EXPECT_EQ(list_dec.tail, kListInitialIndex + 1);
}

KV_TEST(SubKeyPrefixIsolationAndZSetScoreKey) {
  // Keys that are prefixes of one another must have disjoint subkey prefixes.
  std::string p_a = EncodeSubKeyPrefix("a", 1);
  std::string p_ab = EncodeSubKeyPrefix("ab", 1);
  std::string k_a = EncodeSubKey("a", 1, "b");
  std::string k_ab = EncodeSubKey("ab", 1, "");
  EXPECT_FALSE(k_ab.rfind(p_a, 0) == 0);
  EXPECT_FALSE(k_a.rfind(p_ab, 0) == 0);

  std::string_view out_key;
  uint64_t out_ver = 0;
  std::string_view out_sub;
  ASSERT_TRUE(DecodeSubKey(k_a, &out_key, &out_ver, &out_sub));
  EXPECT_EQ(out_key, std::string_view("a"));
  EXPECT_EQ(out_ver, uint64_t{1});
  EXPECT_EQ(out_sub, std::string_view("b"));

  // Different versions of same key have disjoint prefixes (O(1) DEL isolation).
  std::string p_v1 = EncodeSubKeyPrefix("mykey", 1);
  std::string k_v2 = EncodeSubKey("mykey", 2, "f1");
  EXPECT_FALSE(k_v2.rfind(p_v1, 0) == 0);

  // Prefix upper bound handles normal prefixes, trailing 0xFF bytes, and all-0xFF overflow.
  std::string upper;
  ASSERT_TRUE(ComputePrefixUpperBound("abc", &upper));
  EXPECT_EQ(upper, std::string("abd"));
  ASSERT_TRUE(ComputePrefixUpperBound(std::string("a\xff\xff", 3), &upper));
  EXPECT_EQ(upper, std::string("b"));
  EXPECT_FALSE(ComputePrefixUpperBound(std::string("\xff\xff", 2), &upper));
  EXPECT_FALSE(ComputePrefixUpperBound("", &upper));

  // ZSet score key orders by (score asc, member lex asc).
  std::string z1, z2, z3;
  ASSERT_TRUE(EncodeZSetScoreKey("zs", 10, -2.5, "z", &z1));
  ASSERT_TRUE(EncodeZSetScoreKey("zs", 10, 1.0, "a", &z2));
  ASSERT_TRUE(EncodeZSetScoreKey("zs", 10, 1.0, "b", &z3));
  EXPECT_LT(z1, z2);
  EXPECT_LT(z2, z3);

  double dec_score = 0.0;
  std::string_view dec_member;
  ASSERT_TRUE(DecodeZSetScoreKey(z1, &out_key, &out_ver, &dec_score, &dec_member));
  EXPECT_EQ(out_key, std::string_view("zs"));
  EXPECT_EQ(out_ver, uint64_t{10});
  EXPECT_EQ(dec_score, -2.5);
  EXPECT_EQ(dec_member, std::string_view("z"));
}

KV_TEST(VersionGeneratorStrictlyMonotonic) {
  VersionGenerator gen;
  uint64_t prev = 0;
  // Even with identical timestamp (same microsecond), versions must strictly increase.
  for (int i = 0; i < 5000; ++i) {
    uint64_t v = gen.Next(1000000ULL);
    EXPECT_LT(prev, v);
    prev = v;
  }
  // Jumping timestamp forward increases version further.
  uint64_t later = gen.Next(2000000ULL);
  EXPECT_LT(prev, later);
  // Clock skew backward must still stay strictly monotonic.
  uint64_t skewed = gen.Next(500ULL);
  EXPECT_LT(later, skewed);
}

KV_TEST(CanonicalInt64RejectsNonCanonicalForms) {
  int64_t out = 0;
  ASSERT_TRUE(ParseCanonicalInt64("0", &out));
  EXPECT_EQ(out, int64_t{0});
  ASSERT_TRUE(ParseCanonicalInt64("9223372036854775807", &out));
  EXPECT_EQ(out, std::numeric_limits<int64_t>::max());
  ASSERT_TRUE(ParseCanonicalInt64("-9223372036854775808", &out));
  EXPECT_EQ(out, std::numeric_limits<int64_t>::min());

  for (std::string_view bad : {"", "-0", "00", "007", "-07", "+1", " 1", "1 ",
                               "9223372036854775808", "-9223372036854775809"}) {
    EXPECT_FALSE(ParseCanonicalInt64(bad, &out));
  }
}

KV_TEST_MAIN()
