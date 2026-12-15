#pragma once

#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <sstream>
#include <string>
#include <vector>

namespace kvstore::test {

struct TestRegistry {
  struct CaseNode {
    const char* name;
    void (*fn)();
    CaseNode* next;
  };

  static CaseNode*& Head() noexcept {
    static CaseNode* head = nullptr;
    return head;
  }

  static CaseNode*& Tail() noexcept {
    static CaseNode* tail = nullptr;
    return tail;
  }

  static std::atomic<int>& Failures() noexcept {
    static std::atomic<int> failures{0};
    return failures;
  }

  static void Register(CaseNode* node) noexcept {
    node->next = nullptr;
    if (!Head()) {
      Head() = node;
      Tail() = node;
    } else {
      Tail()->next = node;
      Tail() = node;
    }
  }

  static int RunAll() {
    int passed = 0;
    int total = 0;
    for (CaseNode* tc = Head(); tc != nullptr; tc = tc->next) {
      ++total;
      int before = Failures().load(std::memory_order_relaxed);
      tc->fn();
      if (Failures().load(std::memory_order_relaxed) == before) {
        ++passed;
        std::cout << "[PASS] " << tc->name << "\n";
      } else {
        std::cerr << "[FAIL] " << tc->name << "\n";
      }
    }
    std::cout << "Summary: " << passed << "/" << total << " passed\n";
    return Failures().load(std::memory_order_relaxed) == 0 ? 0 : 1;
  }
};

struct TestRegistrar {
  TestRegistry::CaseNode node;
  TestRegistrar(const char* name, void (*fn)()) noexcept : node{name, fn, nullptr} {
    TestRegistry::Register(&node);
  }
};

class TempDir {
 public:
  explicit TempDir(const std::string& prefix) {
    static std::atomic<uint64_t> seq{0};
    auto now = std::chrono::steady_clock::now().time_since_epoch().count();
    auto id = seq.fetch_add(1, std::memory_order_relaxed);
    std::ostringstream oss;
    oss << prefix << "_" << static_cast<long>(getpid()) << "_" << now << "_" << id;
    path_ = std::filesystem::temp_directory_path() / oss.str();
    std::filesystem::create_directories(path_);
  }

  ~TempDir() {
    std::error_code ec;
    std::filesystem::remove_all(path_, ec);
  }

  TempDir(const TempDir&) = delete;
  TempDir& operator=(const TempDir&) = delete;

  std::string Path() const { return path_.string(); }

 private:
  std::filesystem::path path_;
};

inline void RecordFailure(const char* file, int line, const std::string& msg) {
  TestRegistry::Failures().fetch_add(1, std::memory_order_relaxed);
  std::cerr << "  " << file << ":" << line << ": " << msg << "\n";
}

}  // namespace kvstore::test

#define KV_TEST(name)                                                             \
  static void TestFn_##name();                                                    \
  static ::kvstore::test::TestRegistrar kRegistrar_##name(#name, &TestFn_##name); \
  static void TestFn_##name()

#define EXPECT_TRUE(cond)                                                           \
  do {                                                                              \
    if (!(cond)) {                                                                  \
      ::kvstore::test::RecordFailure(__FILE__, __LINE__, "EXPECT_TRUE(" #cond ")"); \
    }                                                                               \
  } while (0)

#define EXPECT_FALSE(cond) EXPECT_TRUE(!(cond))

#define EXPECT_EQ(a, b)                                                  \
  do {                                                                   \
    const auto& kv_a_ = (a);                                             \
    const auto& kv_b_ = (b);                                             \
    if (!(kv_a_ == kv_b_)) {                                             \
      std::ostringstream kv_oss_;                                        \
      kv_oss_ << "EXPECT_EQ(" #a ", " #b ") failed: actual != expected"; \
      ::kvstore::test::RecordFailure(__FILE__, __LINE__, kv_oss_.str()); \
    }                                                                    \
  } while (0)

#define EXPECT_NE(a, b)                                                                       \
  do {                                                                                        \
    const auto& kv_a_ = (a);                                                                  \
    const auto& kv_b_ = (b);                                                                  \
    if (kv_a_ == kv_b_) {                                                                     \
      ::kvstore::test::RecordFailure(__FILE__, __LINE__, "EXPECT_NE(" #a ", " #b ") failed"); \
    }                                                                                         \
  } while (0)

#define EXPECT_LT(a, b)                                                                       \
  do {                                                                                        \
    const auto& kv_a_ = (a);                                                                  \
    const auto& kv_b_ = (b);                                                                  \
    if (!(kv_a_ < kv_b_)) {                                                                   \
      ::kvstore::test::RecordFailure(__FILE__, __LINE__, "EXPECT_LT(" #a ", " #b ") failed"); \
    }                                                                                         \
  } while (0)

#define EXPECT_GE(a, b)                                                                       \
  do {                                                                                        \
    const auto& kv_a_ = (a);                                                                  \
    const auto& kv_b_ = (b);                                                                  \
    if (!(kv_a_ >= kv_b_)) {                                                                  \
      ::kvstore::test::RecordFailure(__FILE__, __LINE__, "EXPECT_GE(" #a ", " #b ") failed"); \
    }                                                                                         \
  } while (0)

#define ASSERT_TRUE(cond)                                                           \
  do {                                                                              \
    if (!(cond)) {                                                                  \
      ::kvstore::test::RecordFailure(__FILE__, __LINE__, "ASSERT_TRUE(" #cond ")"); \
      return;                                                                       \
    }                                                                               \
  } while (0)

#define KV_TEST_MAIN() \
  int main() { return ::kvstore::test::TestRegistry::RunAll(); }
