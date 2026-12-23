#pragma once

#include "common/spsc_ring.hpp"
#include "domain/order_book.hpp"
#include "domain/ports.hpp"
#include "domain/types.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <charconv>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <memory>
#include <ostream>
#include <string_view>
#include <system_error>
#include <thread>

namespace adapters::console {

    namespace detail {

        struct LineBuilder {
            std::array<char, 512> buf{};
            std::size_t pos{0};

            // Reserve 1 byte so finish_line() always guarantees a trailing '\n' even on truncation.
            static constexpr std::size_t MAX_CONTENT = 511;

            void append(char c) noexcept {
                if (pos < MAX_CONTENT) {
                    buf[pos++] = c;
                }
            }

            void append(std::string_view sv) noexcept {
                const std::size_t avail = MAX_CONTENT - pos;
                const std::size_t n = std::min(avail, sv.size());
                if (n > 0) {
                    std::memcpy(buf.data() + pos, sv.data(), n);
                    pos += n;
                }
            }

            void append_int(int64_t value) noexcept {
                if (pos >= MAX_CONTENT) return;
                const auto [ptr, ec] =
                    std::to_chars(buf.data() + pos, buf.data() + MAX_CONTENT, value);
                if (ec == std::errc{}) {
                    pos = static_cast<std::size_t>(ptr - buf.data());
                }
            }

            void append_uint_padded(uint64_t value, std::size_t width) noexcept {
                char tmp[20]{};
                std::size_t len = 0;
                do {
                    tmp[len++] = static_cast<char>('0' + (value % 10ULL));
                    value /= 10ULL;
                } while (value > 0);
                for (std::size_t i = len; i < width; ++i) {
                    append('0');
                }
                for (std::size_t i = len; i > 0; --i) {
                    append(tmp[i - 1]);
                }
            }

            void append_utc_timestamp(std::chrono::system_clock::time_point tp) noexcept {
                const auto ms_tp = std::chrono::floor<std::chrono::milliseconds>(tp);
                const auto day_tp = std::chrono::floor<std::chrono::days>(ms_tp);
                const std::chrono::year_month_day ymd{day_tp};
                const std::chrono::hh_mm_ss<std::chrono::milliseconds> hms{ms_tp - day_tp};

                int64_t year = static_cast<int>(ymd.year());
                if (year < 0) {
                    append('-');
                    year = -year;
                }
                append_uint_padded(static_cast<uint64_t>(year), 4);
                append('-');
                append_uint_padded(static_cast<unsigned>(ymd.month()), 2);
                append('-');
                append_uint_padded(static_cast<unsigned>(ymd.day()), 2);
                append('T');
                append_uint_padded(static_cast<uint64_t>(hms.hours().count()), 2);
                append(':');
                append_uint_padded(static_cast<uint64_t>(hms.minutes().count()), 2);
                append(':');
                append_uint_padded(static_cast<uint64_t>(hms.seconds().count()), 2);
                append('.');
                append_uint_padded(static_cast<uint64_t>(hms.subseconds().count()), 3);
                append('Z');
            }

            void finish_line() noexcept {
                buf[pos++] = '\n';
            }

            void append_fixed_1e8(int64_t value, std::size_t min_decimals) noexcept {
                static_assert(domain::PRICE_SCALE == 100'000'000 &&
                              domain::QTY_SCALE == 100'000'000,
                              "append_fixed_1e8 assumes 10^8 scale");
                constexpr uint64_t scale = static_cast<uint64_t>(domain::PRICE_SCALE);

                const bool neg = (value < 0);
                const uint64_t abs_val = neg
                    ? (uint64_t{0} - static_cast<uint64_t>(value))
                    : static_cast<uint64_t>(value);

                const uint64_t whole = abs_val / scale;
                uint64_t frac = abs_val % scale;

                char frac_buf[8]{};
                for (std::size_t i = 8; i > 0; --i) {
                    frac_buf[i - 1] = static_cast<char>('0' + (frac % 10ULL));
                    frac /= 10ULL;
                }

                const std::size_t clamped_min = std::min<std::size_t>(min_decimals, 8);
                std::size_t frac_len = 8;
                while (frac_len > clamped_min && frac_buf[frac_len - 1] == '0') {
                    --frac_len;
                }

                if (neg) append('-');

                char whole_buf[20]{};
                std::size_t whole_len = 0;
                uint64_t w = whole;
                do {
                    whole_buf[whole_len++] = static_cast<char>('0' + (w % 10ULL));
                    w /= 10ULL;
                } while (w > 0);

                for (std::size_t i = whole_len; i > 0; --i) {
                    append(whole_buf[i - 1]);
                }
                if (frac_len > 0) {
                    append('.');
                    append(std::string_view{frac_buf, frac_len});
                }
            }

            [[nodiscard]] std::string_view view() const noexcept {
                return std::string_view{buf.data(), pos};
            }
        };

        inline void format_signal(
            LineBuilder& line,
            const domain::ArbitrageSignal& sig,
            std::chrono::system_clock::time_point wall_time = std::chrono::system_clock::now()) noexcept {
            line.append_utc_timestamp(wall_time);
            line.append(" [ARB] ");
            line.append(domain::symbol_to_string(sig.symbol));
            line.append(" BUY ");
            line.append(domain::exchange_to_string(sig.buy_exchange));
            line.append(" -> SELL ");
            line.append(domain::exchange_to_string(sig.sell_exchange));
            line.append(" | qty=");
            line.append_fixed_1e8(sig.target_qty, 0);
            line.append(" (L");
            line.append_int(static_cast<int64_t>(sig.buy_levels_used));
            line.append("/L");
            line.append_int(static_cast<int64_t>(sig.sell_levels_used));
            line.append(") | top=");
            line.append_fixed_1e8(sig.top_ask_price, 2);
            line.append('/');
            line.append_fixed_1e8(sig.top_bid_price, 2);
            line.append(" vwap=");
            line.append_fixed_1e8(sig.vwap_buy_price, 2);
            line.append('/');
            line.append_fixed_1e8(sig.vwap_sell_price, 2);
            line.append(" eff=");
            line.append_fixed_1e8(sig.effective_buy_price, 2);
            line.append('/');
            line.append_fixed_1e8(sig.effective_sell_price, 2);
            line.append(" | gross_bps=");
            line.append_int(sig.gross_spread_bps);
            line.append(" net_bps=");
            line.append_int(sig.net_spread_bps);
            line.append(" | notional=");
            line.append_fixed_1e8(sig.buy_notional_quote, 2);
            line.append(" net_profit=");
            line.append_fixed_1e8(sig.net_profit_quote, 2);
            line.append(" | stale_ms=");
            line.append_int(sig.book_staleness_ns / 1'000'000);
            line.append(" ex_ts_diff_ms=");
            line.append_int(sig.exchange_ts_diff_ms);
            line.finish_line();
        }

    } // namespace detail

    // Non-blocking async signal sink backed by a lock-free SPSC ring and a single
    // background consumer thread. Hot-path on_signal() performs zero formatting,
    // zero allocation, and zero syscalls.
    template <std::size_t RingCapacity = 1024>
    class AsyncConsoleSignalSink {
        using Ring = common::SpscRing<domain::ArbitrageSignal, RingCapacity>;

    public:
        explicit AsyncConsoleSignalSink(std::ostream& out = std::cout,
                                        std::ostream& err = std::cerr)
            : out_(out)
            , err_(err)
            , ring_(std::make_unique<Ring>()) {
            worker_ = std::thread([this]() { consumer_loop(); });
        }

        AsyncConsoleSignalSink(const AsyncConsoleSignalSink&) = delete;
        AsyncConsoleSignalSink& operator=(const AsyncConsoleSignalSink&) = delete;
        AsyncConsoleSignalSink(AsyncConsoleSignalSink&&) = delete;
        AsyncConsoleSignalSink& operator=(AsyncConsoleSignalSink&&) = delete;

        ~AsyncConsoleSignalSink() noexcept {
            stop();
        }

        [[nodiscard]] bool on_signal(const domain::ArbitrageSignal& sig) noexcept {
            if (stop_requested_.load(std::memory_order_relaxed)) {
                return false;
            }
            if (!ring_->try_push(sig)) {
                dropped_signals_.fetch_add(1, std::memory_order_relaxed);
                return false;
            }
            wake_consumer();
            return true;
        }

        void flush() noexcept {
            flush_req_.fetch_add(1, std::memory_order_release);
            wake_consumer();
        }

        void stop() noexcept {
            stop_requested_.store(true, std::memory_order_release);
            wake_consumer();
            if (worker_.joinable()) {
                worker_.join();
            }
            if (!dropped_logged_) {
                dropped_logged_ = true;
                const uint64_t dropped = dropped_signals_.load(std::memory_order_relaxed);
                if (dropped > 0) {
                    try {
                        err_ << "[arb logger] dropped " << dropped
                             << " signal(s) due to full ring\n";
                    } catch (...) {
                    }
                }
            }
        }

        [[nodiscard]] uint64_t dropped_signals() const noexcept {
            return dropped_signals_.load(std::memory_order_relaxed);
        }

    private:
        void wake_consumer() noexcept {
            // Dekker seq_cst fence pairs with consumer_loop()'s fence before parking.
            std::atomic_thread_fence(std::memory_order_seq_cst);
            if (consumer_sleeping_.load(std::memory_order_relaxed) != 0U) {
                if (consumer_sleeping_.exchange(0U, std::memory_order_acq_rel) != 0U) {
                    consumer_sleeping_.notify_one();
                }
            }
        }

        void write_signal(const domain::ArbitrageSignal& sig) noexcept {
            try {
                detail::LineBuilder line;
                detail::format_signal(line, sig, std::chrono::system_clock::now());
                const std::string_view sv = line.view();
                out_.write(sv.data(), static_cast<std::streamsize>(sv.size()));
            } catch (...) {
                // Consumer thread must never terminate on stream exceptions
            }
        }

        void safe_flush() noexcept {
            try {
                out_.flush();
            } catch (...) {
            }
        }

        void consumer_loop() noexcept {
            uint64_t last_flush_seen = 0;
            int idle_spins = 0;
            domain::ArbitrageSignal sig{};

            for (;;) {
                bool drained_any = false;
                while (ring_->try_pop(sig)) {
                    write_signal(sig);
                    drained_any = true;
                }

                const uint64_t req = flush_req_.load(std::memory_order_acquire);
                if (drained_any || req != last_flush_seen) {
                    safe_flush();
                    last_flush_seen = req;
                }

                if (stop_requested_.load(std::memory_order_acquire)) {
                    while (ring_->try_pop(sig)) {
                        write_signal(sig);
                    }
                    safe_flush();
                    break;
                }

                if (drained_any) {
                    idle_spins = 0;
                } else if (idle_spins < 64) {
                    ++idle_spins;
                } else if (idle_spins < 72) {
                    ++idle_spins;
                    std::this_thread::yield();
                } else {
                    consumer_sleeping_.store(1U, std::memory_order_relaxed);
                    std::atomic_thread_fence(std::memory_order_seq_cst);

                    const bool has_work =
                        !ring_->empty() ||
                        flush_req_.load(std::memory_order_acquire) != last_flush_seen ||
                        stop_requested_.load(std::memory_order_acquire);
                    if (has_work) {
                        consumer_sleeping_.store(0U, std::memory_order_relaxed);
                        idle_spins = 0;
                        continue;
                    }

                    consumer_sleeping_.wait(1U, std::memory_order_acquire);
                    idle_spins = 0;
                }
            }
        }

        // Strict declaration order: worker_ is declared LAST so it is stopped and
        // joined (or already stopped before destruction) while all members remain alive.
        std::ostream& out_;
        std::ostream& err_;
        std::unique_ptr<Ring> ring_;
        std::atomic<uint64_t> dropped_signals_{0};
        std::atomic<uint64_t> flush_req_{0};
        std::atomic<bool> stop_requested_{false};
        alignas(64) std::atomic<uint32_t> consumer_sleeping_{0};
        bool dropped_logged_{false};
        std::thread worker_;
    };

    using ConsoleSignalSink = AsyncConsoleSignalSink<1024>;

    static_assert(domain::SignalSink<ConsoleSignalSink>);

} // namespace adapters::console
