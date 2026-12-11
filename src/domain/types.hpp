#pragma once

#include <cstdint>
#include <limits>

namespace domain {

    constexpr int64_t PRICE_SCALE = 100'000'000; // price
    constexpr int64_t QTY_SCALE   = 100'000'000; // quantity
    constexpr int64_t FEE_SCALE   = 100'000'000; // fees

    static_assert(PRICE_SCALE == 100'000'000 && QTY_SCALE == 100'000'000,
                  "PRICE_SCALE and QTY_SCALE must both equal 10^8");

    enum class ExchangeID : uint8_t {
        Bitvavo = 0,
        OKX     = 1,
        Bybit   = 2,
        Kraken  = 3,
        Count   = 4 // how many trading platforms
    };

    enum class SymbolID : uint16_t {
        BTCEUR  = 0,
        ETHEUR  = 1,
        SOLEUR  = 2,
        BTCUSDC = 3,
        SOLUSDC = 4,
        Count   = 5 // how many coins we are working on
    };

    enum class OrderType : uint8_t {
        Ask = 0,
        Bid = 1
    };

    namespace detail {

        [[nodiscard]] constexpr bool is_valid_non_negative(double val) noexcept {
            // NaN fails (val == val); infinities are rejected by the upper-bound check
            return (val == val) && (val >= 0.0);
        }

        // Subtract 1024 (1 ULP at 2^62) so double representation stays strictly below INT64_MAX
        constexpr double MAX_SAFE_SCALED =
            static_cast<double>(std::numeric_limits<int64_t>::max() - 1024);

        // Scales tolerance to ~4 ULPs of IEEE 754 double precision so binary drift at
        // BTC-scale prices (e.g. 87654.29 * 10^8) is absorbed while remaining << 0.5 satoshi
        [[nodiscard]] constexpr double snap_epsilon(double scaled) noexcept {
            constexpr double min_eps = 1e-7;
            constexpr double rel_scale = 4.0 * std::numeric_limits<double>::epsilon();
            const double rel_eps = scaled * rel_scale;
            const double eps = (rel_eps > min_eps) ? rel_eps : min_eps;
            return (eps < 0.25) ? eps : 0.0;
        }

        [[nodiscard]] constexpr int64_t floor_scaled(double scaled) noexcept {
            if (!is_valid_non_negative(scaled) || scaled >= MAX_SAFE_SCALED) {
                return 0;
            }
            return static_cast<int64_t>(scaled + snap_epsilon(scaled));
        }

        [[nodiscard]] constexpr int64_t ceil_scaled(double scaled) noexcept {
            if (!is_valid_non_negative(scaled) || scaled <= 0.0 || scaled >= MAX_SAFE_SCALED) {
                return 0;
            }
            const double adjusted = scaled - snap_epsilon(scaled);
            if (adjusted <= 0.0) {
                return 1;
            }
            const auto truncated = static_cast<int64_t>(adjusted);
            return (adjusted > static_cast<double>(truncated)) ? (truncated + 1) : truncated;
        }

    } // namespace detail

    // Conservative price conversion: Ask rounds up (ceil), Bid rounds down (floor)
    [[nodiscard]] constexpr int64_t to_fixed_price(double raw_price, OrderType type) noexcept {
        const double scaled = raw_price * static_cast<double>(PRICE_SCALE);
        return (type == OrderType::Ask) ? detail::ceil_scaled(scaled)
                                        : detail::floor_scaled(scaled);
    }

    // Always floor: avoid overestimating available order quantity
    [[nodiscard]] constexpr int64_t to_fixed_qty(double raw_qty) noexcept {
        return detail::floor_scaled(raw_qty * static_cast<double>(QTY_SCALE));
    }

    // Conservative fee conversion (always rounds up / ceil to avoid underestimating costs)
    [[nodiscard]] constexpr int64_t to_fixed_fee_pct(double fee_percent) noexcept {
        return detail::ceil_scaled((fee_percent / 100.0) * static_cast<double>(FEE_SCALE));
    }

    // Exact integer fee conversion from basis points (1 bps = 0.01% = 10,000 at FEE_SCALE = 10^8)
    [[nodiscard]] constexpr int64_t bps_to_fixed_fee(int64_t bps) noexcept {
        constexpr int64_t fee_per_bps = FEE_SCALE / 10'000;
        constexpr int64_t max_safe_bps = std::numeric_limits<int64_t>::max() / fee_per_bps;
        if (bps <= 0) {
            return 0;
        }
        if (bps > max_safe_bps) {
            return std::numeric_limits<int64_t>::max();
        }
        return bps * fee_per_bps;
    }

} // namespace domain