#pragma once

#include "domain/order_book.hpp"

#include <cstddef>
#include <iostream>
#include <ostream>
#include <sstream>
#include <string>

namespace test_harness {

inline int g_passed = 0;
inline int g_failed = 0;

inline void check(bool cond, const char* name, const std::string& detail = "") {
    if (cond) {
        ++g_passed;
        std::cout << "[PASS] " << name << '\n';
    } else {
        ++g_failed;
        std::cout << "[FAIL] " << name;
        if (!detail.empty()) {
            std::cout << " -- " << detail;
        }
        std::cout << '\n';
    }
}

template <typename T>
inline void check_eq(T actual, T expected, const char* name) {
    if (actual == expected) {
        check(true, name);
    } else {
        std::ostringstream oss;
        oss << "expected=" << expected << ", actual=" << actual;
        check(false, name, oss.str());
    }
}

inline int summarize(const char* label = "Summary") {
    std::cout << "\n========================================\n"
              << label << ": " << g_passed << " passed, " << g_failed << " failed\n"
              << "========================================\n";
    return (g_failed == 0) ? 0 : 1;
}

class StreamRedirect {
public:
    explicit StreamRedirect(std::ostream& target)
        : target_(target), prev_(target_.rdbuf(capture_.rdbuf())) {}

    StreamRedirect(std::ostream& target, std::ostream& sink)
        : target_(target), prev_(target_.rdbuf(sink.rdbuf())) {}

    StreamRedirect(const StreamRedirect&) = delete;
    StreamRedirect& operator=(const StreamRedirect&) = delete;
    StreamRedirect(StreamRedirect&&) = delete;
    StreamRedirect& operator=(StreamRedirect&&) = delete;

    ~StreamRedirect() {
        target_.rdbuf(prev_);
    }

    [[nodiscard]] std::string str() const {
        return capture_.str();
    }

private:
    std::ostream& target_;
    std::ostringstream capture_{};
    std::streambuf* prev_{nullptr};
};

struct CountingSignalSink {
    std::size_t count{0};

    [[nodiscard]] bool on_signal(const domain::ArbitrageSignal&) noexcept {
        ++count;
        return true;
    }
};

} // namespace test_harness
