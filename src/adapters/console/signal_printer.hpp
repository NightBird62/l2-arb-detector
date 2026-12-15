#pragma once

#include "domain/order_book.hpp"
#include "domain/ports.hpp"
#include "domain/types.hpp"

#include <algorithm>
#include <array>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <ostream>
#include <string_view>

namespace adapters::console {

    namespace detail {

        struct LineBuilder {
            std::array<char, 512> buf{};
            std::size_t pos{0};

            void append(char c) noexcept {
                if (pos < buf.size()) {
                    buf[pos++] = c;
                }
            }

            void append(std::string_view sv) noexcept {
                const std::size_t avail = buf.size() - pos;
                const std::size_t n = std::min(avail, sv.size());
                if (n > 0) {
                    std::memcpy(buf.data() + pos, sv.data(), n);
                    pos += n;
                }
            }

            void append_int(int64_t value) noexcept {
                if (pos >= buf.size()) return;
                const auto [ptr, ec] = std::to_chars(buf.data() + pos, buf.data() + buf.size(), value);
                if (ec == std::errc{}) {
                    pos = static_cast<std::size_t>(ptr - buf.data());
                }
            }

            void append_fixed_1e8(int64_t value, std::size_t min_decimals) noexcept {
                static_assert(domain::PRICE_SCALE == 100'000'000 &&
                              domain::QTY_SCALE == 100'000'000,
                              "append_fixed_1e8 assumes 10^8 scale");

                const bool neg = (value < 0);
                const uint64_t abs_val = neg
                    ? (uint64_t{0} - static_cast<uint64_t>(value))
                    : static_cast<uint64_t>(value);

                const uint64_t whole = abs_val / 100'000'000ULL;
                uint64_t frac = abs_val % 100'000'000ULL;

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

    } // namespace detail

    class ConsoleSignalSink {
    public:
        explicit ConsoleSignalSink(std::ostream& out = std::cout) noexcept
            : out_(out) {}

        [[nodiscard]] bool on_signal(const domain::ArbitrageSignal& sig) noexcept {
            try {
                detail::LineBuilder line;
                line.append("[ARB] ");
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
                line.append('\n');

                const std::string_view sv = line.view();
                out_.write(sv.data(), static_cast<std::streamsize>(sv.size()));
                return !out_.fail();
            } catch (...) {
                // Sink is noexcept; treat stream failures as backpressure/drop rather than terminating
                return false;
            }
        }

    private:
        std::ostream& out_;
    };

    static_assert(domain::SignalSink<ConsoleSignalSink>);

} // namespace adapters::console
