#pragma once

#include "domain/types.hpp"
#include <charconv>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <string>
#include <string_view>

namespace adapters::exchanges {

    // Parses a decimal string into int64_t scaled by 10^8 with conservative rounding:
    // Ask -> ceil, Bid -> floor. Rejects zero/underflow unless allow_zero is true.
    [[nodiscard]] inline std::optional<int64_t> parse_scaled_decimal(
        std::string_view text, domain::OrderType type, bool allow_zero) noexcept {
        if (text.empty()) return std::nullopt;

        // Max integer part that can safely multiply by PRICE_SCALE and still allow +1 ceil
        constexpr int64_t MAX_INT_PART =
            (std::numeric_limits<int64_t>::max() - domain::PRICE_SCALE) / domain::PRICE_SCALE;

        int64_t integer_part = 0;
        int64_t frac_part = 0;
        int frac_digits = 0;
        bool seen_dot = false;
        bool seen_digit = false;
        bool has_extra_nonzero = false;

        for (char c : text) {
            if (c == '.') {
                if (seen_dot) return std::nullopt;
                seen_dot = true;
                continue;
            }
            if (c < '0' || c > '9') return std::nullopt;
            seen_digit = true;

            const int digit = c - '0';
            if (!seen_dot) {
                if (integer_part > (MAX_INT_PART - digit) / 10) return std::nullopt;
                integer_part = integer_part * 10 + digit;
            } else if (frac_digits < 8) {
                frac_part = frac_part * 10 + digit;
                ++frac_digits;
            } else if (digit > 0) {
                has_extra_nonzero = true;
            }
        }

        if (!seen_digit) return std::nullopt; // Reject bare "." even when allow_zero is true

        while (frac_digits < 8) {
            frac_part *= 10;
            ++frac_digits;
        }

        int64_t result = integer_part * domain::PRICE_SCALE + frac_part;
        if (type == domain::OrderType::Ask && has_extra_nonzero) result += 1;
        if (!allow_zero && result <= 0) return std::nullopt;
        return result;
    }

    [[nodiscard]] inline std::optional<int64_t> parse_scaled_price(
        std::string_view text, domain::OrderType type) noexcept {
        return parse_scaled_decimal(text, type, false);
    }

    [[nodiscard]] inline std::optional<int64_t> parse_scaled_qty(std::string_view text) noexcept {
        return parse_scaled_decimal(text, domain::OrderType::Bid, false);
    }

    [[nodiscard]] inline std::optional<int64_t> parse_scaled_qty_allow_zero(
        std::string_view text) noexcept {
        return parse_scaled_decimal(text, domain::OrderType::Bid, true);
    }

    [[nodiscard]] constexpr bool is_json_ws(char c) noexcept {
        return c == ' ' || c == '\t' || c == '\n' || c == '\r';
    }

    [[nodiscard]] constexpr bool has_exponent(std::string_view sv) noexcept {
        return sv.find_first_of("eE") != std::string_view::npos;
    }

    // Distinguishes an explicit zero deletion ("0", "0.0", "0e0") from positive sub-1e-8 dust ("0.000000001", "1e-9").
    [[nodiscard]] constexpr bool is_literal_zero_token(std::string_view num_tok) noexcept {
        if (num_tok.empty()) return false;
        const std::size_t exp_pos = num_tok.find_first_of("eE");
        const std::string_view mantissa = num_tok.substr(0, exp_pos);
        bool seen_zero = false;
        bool seen_dot = false;
        for (const char c : mantissa) {
            if (c == '0') {
                seen_zero = true;
            } else if (c == '.' && !seen_dot) {
                seen_dot = true;
            } else {
                return false;
            }
        }
        return seen_zero;
    }

    // Extracts a raw JSON number token and rejects trailing non-delimiter garbage.
    [[nodiscard]] constexpr std::string_view trim_json_number(std::string_view raw) noexcept {
        std::size_t start = 0;
        while (start < raw.size() && is_json_ws(raw[start])) ++start;

        std::size_t end = start;
        while (end < raw.size()) {
            const char c = raw[end];
            if (!((c >= '0' && c <= '9') || c == '.' || c == '+' || c == '-' || c == 'e' || c == 'E')) {
                break;
            }
            ++end;
        }

        std::size_t tail = end;
        while (tail < raw.size() && is_json_ws(raw[tail])) ++tail;
        if (tail < raw.size() && raw[tail] != ',' && raw[tail] != '}' && raw[tail] != ']') {
            return {};
        }
        return raw.substr(start, end - start);
    }

    // Parses a JSON number token (fixed decimal or scientific notation) into a positive fixed-point price.
    [[nodiscard]] inline std::optional<int64_t> parse_numeric_price(
        std::string_view num_tok, domain::OrderType type) noexcept {
        if (num_tok.empty()) return std::nullopt;
        if (!has_exponent(num_tok)) return parse_scaled_price(num_tok, type);

        double val = 0.0;
        const auto [ptr, ec] = std::from_chars(num_tok.data(), num_tok.data() + num_tok.size(), val);
        if (ec != std::errc{} || ptr != num_tok.data() + num_tok.size() || !std::isfinite(val) || val <= 0.0) {
            return std::nullopt;
        }
        const int64_t fixed = domain::to_fixed_price(val, type);
        return (fixed > 0) ? std::optional<int64_t>{fixed} : std::nullopt;
    }

    // Parses a JSON number token (fixed decimal or scientific notation) into a non-negative fixed-point qty.
    [[nodiscard]] inline std::optional<int64_t> parse_numeric_qty(std::string_view num_tok) noexcept {
        if (num_tok.empty()) return std::nullopt;
        if (!has_exponent(num_tok)) return parse_scaled_qty_allow_zero(num_tok);

        double val = 0.0;
        const auto [ptr, ec] = std::from_chars(num_tok.data(), num_tok.data() + num_tok.size(), val);
        if (ec != std::errc{} || ptr != num_tok.data() + num_tok.size() || !std::isfinite(val) || val < 0.0) {
            return std::nullopt;
        }
        if (val == 0.0) return int64_t{0};
        const int64_t fixed = domain::to_fixed_qty(val);
        // Distinguish overflow sentinel (0 for >= 1 satoshi) from sub-1e-8 dust underflow
        if (fixed == 0 && val * static_cast<double>(domain::QTY_SCALE) >= 1.0) return std::nullopt;
        return fixed;
    }

    // Howard Hinnant's civil-from-days inverse algorithm (days since 1970-01-01).
    [[nodiscard]] constexpr int64_t days_from_civil(int y, unsigned m, unsigned d) noexcept {
        y -= (m <= 2U) ? 1 : 0;
        const int era = (y >= 0 ? y : y - 399) / 400;
        const auto yoe = static_cast<unsigned>(y - era * 400);
        const unsigned m_adj = (m > 2U) ? (m - 3U) : (m + 9U);
        const unsigned doy = (153U * m_adj + 2U) / 5U + d - 1U;
        const unsigned doe = yoe * 365U + yoe / 4U - yoe / 100U + doy;
        return static_cast<int64_t>(era) * 146097 + static_cast<int64_t>(doe) - 719468;
    }

    // Parses RFC3339 UTC timestamps like "2026-12-12T08:49:12.789123Z" into epoch ms.
    [[nodiscard]] inline std::optional<int64_t> parse_iso8601_ms(std::string_view ts) noexcept {
        if (ts.size() < 20 || ts[4] != '-' || ts[7] != '-' ||
            ts[10] != 'T' || ts[13] != ':' || ts[16] != ':') {
            return std::nullopt;
        }

        auto parse_uint = [](std::string_view s) noexcept -> std::optional<unsigned> {
            unsigned v = 0;
            const auto [ptr, ec] = std::from_chars(s.data(), s.data() + s.size(), v);
            if (ec != std::errc{} || ptr != s.data() + s.size()) return std::nullopt;
            return v;
        };

        const auto year  = parse_uint(ts.substr(0, 4));
        const auto month = parse_uint(ts.substr(5, 2));
        const auto day   = parse_uint(ts.substr(8, 2));
        const auto hour  = parse_uint(ts.substr(11, 2));
        const auto min   = parse_uint(ts.substr(14, 2));
        const auto sec   = parse_uint(ts.substr(17, 2));
        if (!year || !month || !day || !hour || !min || !sec) return std::nullopt;
        if (*month < 1 || *month > 12 || *day < 1 || *day > 31 || *hour > 23 || *min > 59 || *sec > 60) {
            return std::nullopt;
        }

        unsigned ms = 0;
        std::size_t pos = 19;
        if (pos < ts.size() && ts[pos] == '.') {
            ++pos;
            const std::size_t frac_start = pos;
            unsigned weight = 100;
            while (pos < ts.size() && ts[pos] >= '0' && ts[pos] <= '9') {
                if (weight > 0) {
                    ms += static_cast<unsigned>(ts[pos] - '0') * weight;
                    weight /= 10;
                }
                ++pos;
            }
            if (pos == frac_start) return std::nullopt;
        }

        if (pos + 1 != ts.size() || ts[pos] != 'Z') return std::nullopt;

        const int64_t total_sec =
            days_from_civil(static_cast<int>(*year), *month, *day) * 86'400 +
            static_cast<int64_t>(*hour) * 3'600 +
            static_cast<int64_t>(*min) * 60 +
            static_cast<int64_t>(*sec);
        return total_sec * 1'000 + static_cast<int64_t>(ms);
    }

    inline void fill_padded_buffer(std::string& buf, std::string_view raw, std::size_t padding) {
        if (const std::size_t req = raw.size() + padding; buf.capacity() < req) {
            buf.reserve(req * 2);
        }
        buf.assign(raw.data(), raw.size());
        buf.append(padding, '\0');
    }

} // namespace adapters::exchanges
