#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <string_view>

// Single source of truth for canonical trading pairs (exchange-agnostic):
// X(EnumName, CanonicalName)
#define DOMAIN_SYMBOL_LIST(X) \
    X(BTCEUR,   "BTC-EUR")    \
    X(ETHEUR,   "ETH-EUR")    \
    X(SOLEUR,   "SOL-EUR")    \
    X(BTCUSDC,  "BTC-USDC")   \
    X(ETHUSDC,  "ETH-USDC")   \
    X(SOLUSDC,  "SOL-USDC")   \
    X(XRPEUR,   "XRP-EUR")    \
    X(XRPUSDC,  "XRP-USDC")   \
    X(LINKEUR,  "LINK-EUR")   \
    X(LINKUSDC, "LINK-USDC")  \
    X(ADAEUR,   "ADA-EUR")    \
    X(ADAUSDC,  "ADA-USDC")   \
    X(SUIEUR,   "SUI-EUR")    \
    X(ARBEUR,   "ARB-EUR")

namespace domain {

    constexpr int64_t PRICE_SCALE = 100'000'000;
    constexpr int64_t QTY_SCALE   = 100'000'000;
    constexpr int64_t FEE_SCALE   = 100'000'000;

    static_assert(PRICE_SCALE == 100'000'000 && QTY_SCALE == 100'000'000,
                  "PRICE_SCALE and QTY_SCALE must both equal 10^8");

    enum class ExchangeID : uint8_t {
        Bitvavo = 0,
        OKX     = 1,
        Bybit   = 2,
        Kraken  = 3,
        Count   = 4
    };

    enum class SymbolID : uint16_t {
#define X(id, name) id,
        DOMAIN_SYMBOL_LIST(X)
#undef X
        Count
    };

    inline constexpr std::size_t EXCHANGE_COUNT = static_cast<std::size_t>(ExchangeID::Count);
    inline constexpr std::size_t SYMBOL_COUNT   = static_cast<std::size_t>(SymbolID::Count);

    __extension__ using int128_t  = __int128;
    __extension__ using uint128_t = unsigned __int128;

    [[nodiscard]] constexpr std::string_view symbol_to_string(SymbolID sym) noexcept {
        constexpr std::array<std::string_view, SYMBOL_COUNT> NAMES{
#define X(id, name) name,
            DOMAIN_SYMBOL_LIST(X)
#undef X
        };
        const auto idx = static_cast<std::size_t>(sym);
        return (idx < NAMES.size()) ? NAMES[idx] : "UNKNOWN";
    }

    [[nodiscard]] constexpr std::string_view exchange_to_string(ExchangeID ex) noexcept {
        constexpr std::array<std::string_view, EXCHANGE_COUNT> NAMES{
            "Bitvavo", "OKX", "Bybit", "Kraken"
        };
        const auto idx = static_cast<std::size_t>(ex);
        return (idx < NAMES.size()) ? NAMES[idx] : "UNKNOWN";
    }

    enum class OrderType : uint8_t {
        Ask = 0,
        Bid = 1
    };

    namespace detail {

        // Subtract 1024 (1 ULP at 2^62) so double representation stays strictly below INT64_MAX
        constexpr double MAX_SAFE_SCALED =
            static_cast<double>(std::numeric_limits<int64_t>::max() - 1024);

        [[nodiscard]] constexpr bool is_valid_non_negative(double val) noexcept {
            // NaN fails (val == val); infinities are rejected by the upper-bound check
            return (val == val) && (val >= 0.0);
        }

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
            if (!is_valid_non_negative(scaled) || scaled >= MAX_SAFE_SCALED) return 0;
            return static_cast<int64_t>(scaled + snap_epsilon(scaled));
        }

        [[nodiscard]] constexpr int64_t ceil_scaled(double scaled) noexcept {
            if (!is_valid_non_negative(scaled) || scaled <= 0.0 || scaled >= MAX_SAFE_SCALED) return 0;
            const double adjusted = scaled - snap_epsilon(scaled);
            if (adjusted <= 0.0) return 1;
            const auto truncated = static_cast<int64_t>(adjusted);
            return (adjusted > static_cast<double>(truncated)) ? (truncated + 1) : truncated;
        }

        // Checked 128-bit (a * b) / denom for non-negative values; guards against int64_t overflow
        template <bool Ceil>
        [[nodiscard]] constexpr std::optional<int64_t> mul_div(
            int64_t a, int64_t b, int64_t denom) noexcept {
            if (a < 0 || b < 0 || denom <= 0) return std::nullopt;
            const int128_t prod = static_cast<int128_t>(a) * static_cast<int128_t>(b);
            const int128_t d = static_cast<int128_t>(denom);
            int128_t quot = prod / d;
            if constexpr (Ceil) {
                if (prod % d != 0) ++quot;
            }
            if (quot > static_cast<int128_t>(std::numeric_limits<int64_t>::max())) return std::nullopt;
            return static_cast<int64_t>(quot);
        }

        // Checked narrowing division of uint128_t by positive int64_t; guards against int64_t overflow
        template <bool Ceil>
        [[nodiscard]] constexpr std::optional<int64_t> div_u128(
            uint128_t num, int64_t denom) noexcept {
            if (denom <= 0) return std::nullopt;
            const uint128_t d = static_cast<uint128_t>(denom);
            uint128_t quot = num / d;
            if constexpr (Ceil) {
                if (num % d != 0) ++quot;
            }
            if (quot > static_cast<uint128_t>(std::numeric_limits<int64_t>::max())) return std::nullopt;
            return static_cast<int64_t>(quot);
        }

    } // namespace detail

    // Conservative price conversion: Ask -> ceil, Bid -> floor
    [[nodiscard]] constexpr int64_t to_fixed_price(double raw_price, OrderType type) noexcept {
        const double scaled = raw_price * static_cast<double>(PRICE_SCALE);
        return (type == OrderType::Ask) ? detail::ceil_scaled(scaled) : detail::floor_scaled(scaled);
    }

    // Always floor: avoid overestimating available order quantity
    [[nodiscard]] constexpr int64_t to_fixed_qty(double raw_qty) noexcept {
        return detail::floor_scaled(raw_qty * static_cast<double>(QTY_SCALE));
    }

    // Always ceil: avoid underestimating fee costs
    [[nodiscard]] constexpr int64_t to_fixed_fee_pct(double fee_percent) noexcept {
        return detail::ceil_scaled((fee_percent / 100.0) * static_cast<double>(FEE_SCALE));
    }

    // Exact integer fee conversion from basis points (1 bps = 0.01% = 10,000 at FEE_SCALE = 10^8)
    [[nodiscard]] constexpr int64_t bps_to_fixed_fee(int64_t bps) noexcept {
        constexpr int64_t fee_per_bps = FEE_SCALE / 10'000;
        constexpr int64_t max_safe_bps = std::numeric_limits<int64_t>::max() / fee_per_bps;
        if (bps <= 0) return 0;
        if (bps > max_safe_bps) return std::numeric_limits<int64_t>::max();
        return bps * fee_per_bps;
    }

    [[nodiscard]] constexpr std::optional<int64_t> mul_div_floor(
        int64_t a, int64_t b, int64_t denom) noexcept {
        return detail::mul_div<false>(a, b, denom);
    }

    [[nodiscard]] constexpr std::optional<int64_t> mul_div_ceil(
        int64_t a, int64_t b, int64_t denom) noexcept {
        return detail::mul_div<true>(a, b, denom);
    }

    [[nodiscard]] constexpr std::optional<int64_t> div_u128_floor(
        uint128_t num, int64_t denom) noexcept {
        return detail::div_u128<false>(num, denom);
    }

    [[nodiscard]] constexpr std::optional<int64_t> div_u128_ceil(
        uint128_t num, int64_t denom) noexcept {
        return detail::div_u128<true>(num, denom);
    }

    // Conservative fee-adjusted prices: buy -> ceil, sell -> floor
    [[nodiscard]] constexpr std::optional<int64_t> apply_taker_fee_buy(
        int64_t price, int64_t fee_rate) noexcept {
        if (price <= 0 || fee_rate < 0 || fee_rate >= FEE_SCALE) return std::nullopt;
        return mul_div_ceil(price, FEE_SCALE + fee_rate, FEE_SCALE);
    }

    [[nodiscard]] constexpr std::optional<int64_t> apply_taker_fee_sell(
        int64_t price, int64_t fee_rate) noexcept {
        if (price <= 0 || fee_rate < 0 || fee_rate >= FEE_SCALE) return std::nullopt;
        return mul_div_floor(price, FEE_SCALE - fee_rate, FEE_SCALE);
    }

} // namespace domain
