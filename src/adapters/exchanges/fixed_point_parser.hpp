#pragma once

#include "domain/types.hpp"
#include <cstdint>
#include <limits>
#include <optional>
#include <string_view>

namespace adapters::exchanges {

    // parses a decimal string directly into int64_t scaled by 10^8
    // applies conservative rounding: ask -> ceil, bid -> floor
    inline std::optional<int64_t> parse_scaled_price(std::string_view text, domain::OrderType type) {
        if (text.empty()) return std::nullopt;

        // max integer part that can safely be multiplied by PRICE_SCALE and still allow +1 ceil
        constexpr int64_t MAX_INT_PART = (std::numeric_limits<int64_t>::max() - domain::PRICE_SCALE) / domain::PRICE_SCALE;

        int64_t integer_part = 0;
        int64_t frac_part = 0;
        int frac_digits = 0;
        bool seen_dot = false;
        bool has_extra_nonzero = false;

        for (char c : text) {
            if (c == '.') {
                if (seen_dot) return std::nullopt;
                seen_dot = true;
                continue;
            }
            if (c < '0' || c > '9') return std::nullopt;

            const int digit = c - '0';
            if (!seen_dot) {
                // prevent signed int64_t overflow before multiplying
                if (integer_part > (MAX_INT_PART - digit) / 10) {
                    return std::nullopt;
                }
                integer_part = integer_part * 10 + digit;
            } else if (frac_digits < 8) {
                frac_part = frac_part * 10 + digit;
                ++frac_digits;
            } else if (digit > 0) {
                has_extra_nonzero = true;
            }
        }

        while (frac_digits < 8) {
            frac_part *= 10;
            ++frac_digits;
        }

        int64_t result = integer_part * domain::PRICE_SCALE + frac_part;
        if (type == domain::OrderType::Ask && has_extra_nonzero) {
            result += 1; // conservative ceil on buy side
        }

        // reject zero prices/quantities (also catches sub-1e-8 underflow on bids)
        if (result <= 0) return std::nullopt;

        return result;
    }

    // parses quantity string with conservative floor rounding
    inline std::optional<int64_t> parse_scaled_qty(std::string_view text) {
        return parse_scaled_price(text, domain::OrderType::Bid);
    }

} // namespace adapters::exchanges