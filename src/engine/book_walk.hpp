#pragma once

#include "domain/order_book.hpp"
#include "domain/types.hpp"
#include "engine/config.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>

namespace engine {

    namespace detail {

        [[nodiscard]] constexpr bool checked_add_u128(
            domain::uint128_t& acc, domain::uint128_t addend) noexcept {
            constexpr domain::uint128_t u128_max = ~domain::uint128_t{0};
            if (acc > u128_max - addend) return false;
            acc += addend;
            return true;
        }

        // Signed floor((diff * 10'000) / denom) supporting negative smoke-test spreads
        [[nodiscard]] constexpr std::optional<int64_t> spread_bps_floor(
            int64_t diff, int64_t denom) noexcept {
            if (denom <= 0) return std::nullopt;
            const domain::int128_t num =
                static_cast<domain::int128_t>(diff) * domain::int128_t{10'000};
            const domain::int128_t d = static_cast<domain::int128_t>(denom);
            domain::int128_t quot = num / d;
            if (num % d < 0) --quot;
            if (quot < static_cast<domain::int128_t>(std::numeric_limits<int64_t>::min()) ||
                quot > static_cast<domain::int128_t>(std::numeric_limits<int64_t>::max())) {
                return std::nullopt;
            }
            return static_cast<int64_t>(quot);
        }

        struct WalkAccumulators {
            int64_t total_qty{0};
            domain::uint128_t raw_buy_scaled{0};
            domain::uint128_t raw_sell_scaled{0};
            domain::uint128_t eff_buy_scaled{0};
            domain::uint128_t eff_sell_scaled{0};
            uint8_t buy_levels_used{0};
            uint8_t sell_levels_used{0};
        };

        // Conservative finalization: ceil buy prices/notional, floor sell prices/notional
        [[nodiscard]] constexpr std::optional<domain::ArbitrageSignal> finalize_signal(
            const domain::OrderBookTick& buy_book,
            const domain::OrderBookTick& sell_book,
            const WalkAccumulators& acc,
            const EngineConfig& config,
            bool require_positive,
            int64_t detected_ts_ns,
            int64_t book_staleness_ns,
            int64_t exchange_ts_diff_ms) noexcept {
            if (acc.total_qty <= 0) {
                return std::nullopt;
            }

            const auto vwap_buy_opt  = domain::div_u128_ceil(acc.raw_buy_scaled, acc.total_qty);
            const auto vwap_sell_opt = domain::div_u128_floor(acc.raw_sell_scaled, acc.total_qty);
            const auto eff_buy_opt   = domain::div_u128_ceil(acc.eff_buy_scaled, acc.total_qty);
            const auto eff_sell_opt  = domain::div_u128_floor(acc.eff_sell_scaled, acc.total_qty);

            const auto raw_buy_notional_opt = domain::div_u128_floor(acc.raw_buy_scaled, domain::QTY_SCALE);
            const auto buy_notional_opt     = domain::div_u128_ceil(acc.eff_buy_scaled, domain::QTY_SCALE);
            const auto sell_notional_opt    = domain::div_u128_floor(acc.eff_sell_scaled, domain::QTY_SCALE);

            if (!vwap_buy_opt || !vwap_sell_opt || !eff_buy_opt || !eff_sell_opt ||
                !raw_buy_notional_opt || !buy_notional_opt || !sell_notional_opt) {
                return std::nullopt;
            }

            if (*vwap_buy_opt <= 0 || *eff_buy_opt <= 0) {
                return std::nullopt;
            }

            if (*raw_buy_notional_opt < config.min_notional_quote) {
                return std::nullopt;
            }

            const int64_t net_profit_per_unit = *eff_sell_opt - *eff_buy_opt;
            const int64_t net_profit_quote    = *sell_notional_opt - *buy_notional_opt;
            if (require_positive &&
                (net_profit_per_unit <= 0 ||
                 net_profit_quote <= 0 ||
                 net_profit_quote < config.min_profit_quote)) {
                return std::nullopt;
            }

            const auto net_spread_opt =
                spread_bps_floor(net_profit_per_unit, *eff_buy_opt);
            if (!net_spread_opt || *net_spread_opt < config.min_net_spread_bps) {
                return std::nullopt;
            }

            if (require_positive && *vwap_sell_opt <= *vwap_buy_opt) {
                return std::nullopt;
            }
            const auto gross_spread_opt =
                spread_bps_floor(*vwap_sell_opt - *vwap_buy_opt, *vwap_buy_opt);
            if (!gross_spread_opt) {
                return std::nullopt;
            }

            constexpr int64_t i32_min = std::numeric_limits<int32_t>::min();
            constexpr int64_t i32_max = std::numeric_limits<int32_t>::max();
            if (*net_spread_opt < i32_min || *net_spread_opt > i32_max ||
                *gross_spread_opt < i32_min || *gross_spread_opt > i32_max) {
                return std::nullopt;
            }

            const int64_t clamped_ts_diff_ms =
                std::clamp<int64_t>(exchange_ts_diff_ms, 0, i32_max);

            domain::ArbitrageSignal sig{};
            sig.symbol               = buy_book.symbol;
            sig.buy_exchange         = buy_book.exchange;
            sig.sell_exchange        = sell_book.exchange;
            sig.buy_levels_used      = acc.buy_levels_used;
            sig.sell_levels_used     = acc.sell_levels_used;
            sig.reserved_            = 0;
            sig.gross_spread_bps     = static_cast<int32_t>(*gross_spread_opt);
            sig.net_spread_bps       = static_cast<int32_t>(*net_spread_opt);
            sig.exchange_ts_diff_ms  = static_cast<int32_t>(clamped_ts_diff_ms);
            sig.reserved2_           = 0;
            sig.detected_ts_ns       = detected_ts_ns;
            sig.book_staleness_ns    = book_staleness_ns;
            sig.target_qty           = acc.total_qty;
            sig.top_ask_price        = buy_book.asks[0].price;
            sig.top_bid_price        = sell_book.bids[0].price;
            sig.limit_buy_price      = buy_book.asks[acc.buy_levels_used - 1].price;
            sig.limit_sell_price     = sell_book.bids[acc.sell_levels_used - 1].price;
            sig.vwap_buy_price       = *vwap_buy_opt;
            sig.vwap_sell_price      = *vwap_sell_opt;
            sig.effective_buy_price  = *eff_buy_opt;
            sig.effective_sell_price = *eff_sell_opt;
            sig.buy_notional_quote   = *buy_notional_opt;
            sig.net_profit_quote     = net_profit_quote;
            return sig;
        }

    } // namespace detail

    // Stateless, zero-allocation fixed-point two-pointer depth walk across a directional
    // (buy_book asks -> sell_book bids) exchange pair. Uses 128-bit accumulators and
    // conservative rounding (buy ceil, sell floor) so profit is never overestimated.
    [[nodiscard]] constexpr std::optional<domain::ArbitrageSignal> evaluate_pair(
        const domain::OrderBookTick& buy_book,
        const domain::OrderBookTick& sell_book,
        int64_t buy_fee_rate,
        int64_t sell_fee_rate,
        const EngineConfig& config,
        int64_t detected_ts_ns,
        int64_t book_staleness_ns,
        int64_t exchange_ts_diff_ms) noexcept {

        // Structural & config guards
        if (buy_book.symbol != sell_book.symbol) return std::nullopt;
        if (buy_book.exchange == sell_book.exchange) return std::nullopt;
        if (buy_book.ask_count == 0 || buy_book.ask_count > domain::BOOK_DEPTH) return std::nullopt;
        if (sell_book.bid_count == 0 || sell_book.bid_count > domain::BOOK_DEPTH) return std::nullopt;
        if (config.min_notional_quote < 0 ||
            config.max_notional_quote < 0 || config.min_profit_quote < 0) {
            return std::nullopt;
        }
        if (buy_book.asks[0].qty <= 0 || sell_book.bids[0].qty <= 0) return std::nullopt;

        const bool require_positive = (config.min_net_spread_bps >= 0);

        // O(1) L0 fast reject (seed cached L0 fee-adjusted prices for the depth walk)
        const auto eff_ask_0 = domain::apply_taker_fee_buy(buy_book.asks[0].price, buy_fee_rate);
        const auto eff_bid_0 = domain::apply_taker_fee_sell(sell_book.bids[0].price, sell_fee_rate);
        if (!eff_ask_0 || !eff_bid_0 || (require_positive && *eff_bid_0 <= *eff_ask_0)) {
            return std::nullopt;
        }
        const auto l0_spread_bps =
            detail::spread_bps_floor(*eff_bid_0 - *eff_ask_0, *eff_ask_0);
        if (!l0_spread_bps || *l0_spread_bps < config.min_net_spread_bps) {
            return std::nullopt;
        }

        // Two-pointer depth walk in 10^16 (PRICE_SCALE * QTY_SCALE) accumulator units
        std::size_t ai = 0;
        std::size_t bi = 0;
        int64_t ask_price = buy_book.asks[0].price;
        int64_t bid_price = sell_book.bids[0].price;
        int64_t ask_rem = buy_book.asks[0].qty;
        int64_t bid_rem = sell_book.bids[0].qty;
        int64_t eff_ask = *eff_ask_0;
        int64_t eff_bid = *eff_bid_0;

        detail::WalkAccumulators acc{};

        const domain::uint128_t max_raw_buy_scaled =
            (config.max_notional_quote > 0)
                ? static_cast<domain::uint128_t>(config.max_notional_quote) *
                  static_cast<domain::uint128_t>(domain::QTY_SCALE)
                : domain::uint128_t{0};

        for (;;) {
            // Marginal spread stop: never dilute profitable top levels with sub-threshold depth
            if (require_positive && eff_bid <= eff_ask) {
                break;
            }
            const domain::int128_t marginal_lhs =
                static_cast<domain::int128_t>(eff_bid - eff_ask) * domain::int128_t{10'000};
            const domain::int128_t marginal_rhs =
                static_cast<domain::int128_t>(config.min_net_spread_bps) *
                static_cast<domain::int128_t>(eff_ask);
            if (marginal_lhs < marginal_rhs) {
                break;
            }

            int64_t slice_qty = std::min(ask_rem, bid_rem);
            bool notional_capped = false;
            if (config.max_notional_quote > 0) {
                if (acc.raw_buy_scaled >= max_raw_buy_scaled) {
                    break;
                }
                const domain::uint128_t remaining_scaled = max_raw_buy_scaled - acc.raw_buy_scaled;
                const domain::uint128_t max_slice =
                    remaining_scaled / static_cast<domain::uint128_t>(ask_price);
                if (max_slice == 0) {
                    break;
                }
                if (max_slice < static_cast<domain::uint128_t>(slice_qty)) {
                    slice_qty = static_cast<int64_t>(max_slice);
                    notional_capped = true;
                }
            }

            // Fail-closed overflow checks before updating total_qty and 128-bit accumulators
            if (acc.total_qty > std::numeric_limits<int64_t>::max() - slice_qty) {
                return std::nullopt;
            }

            const auto u_slice    = static_cast<domain::uint128_t>(slice_qty);
            const auto raw_buy_d  = static_cast<domain::uint128_t>(ask_price) * u_slice;
            const auto raw_sell_d = static_cast<domain::uint128_t>(bid_price) * u_slice;
            const auto eff_buy_d  = static_cast<domain::uint128_t>(eff_ask) * u_slice;
            const auto eff_sell_d = static_cast<domain::uint128_t>(eff_bid) * u_slice;

            if (!detail::checked_add_u128(acc.raw_buy_scaled, raw_buy_d) ||
                !detail::checked_add_u128(acc.raw_sell_scaled, raw_sell_d) ||
                !detail::checked_add_u128(acc.eff_buy_scaled, eff_buy_d) ||
                !detail::checked_add_u128(acc.eff_sell_scaled, eff_sell_d)) {
                return std::nullopt;
            }

            acc.total_qty += slice_qty;
            acc.buy_levels_used  = static_cast<uint8_t>(ai + 1);
            acc.sell_levels_used = static_cast<uint8_t>(bi + 1);

            if (notional_capped ||
                (config.max_notional_quote > 0 && acc.raw_buy_scaled >= max_raw_buy_scaled)) {
                break;
            }

            ask_rem -= slice_qty;
            bid_rem -= slice_qty;
            const bool advance_ask = (ask_rem == 0);
            const bool advance_bid = (bid_rem == 0);
            if (advance_ask) ++ai;
            if (advance_bid) ++bi;
            if (ai >= buy_book.ask_count || bi >= sell_book.bid_count) {
                break;
            }

            // Recompute fee-adjusted price only for the side that actually advanced
            if (advance_ask) {
                ask_price = buy_book.asks[ai].price;
                ask_rem = buy_book.asks[ai].qty;
                if (ask_price <= 0 || ask_rem <= 0) return std::nullopt;
                const auto next_eff_ask = domain::apply_taker_fee_buy(ask_price, buy_fee_rate);
                if (!next_eff_ask) return std::nullopt;
                eff_ask = *next_eff_ask;
            }
            if (advance_bid) {
                bid_price = sell_book.bids[bi].price;
                bid_rem = sell_book.bids[bi].qty;
                if (bid_price <= 0 || bid_rem <= 0) return std::nullopt;
                const auto next_eff_bid = domain::apply_taker_fee_sell(bid_price, sell_fee_rate);
                if (!next_eff_bid) return std::nullopt;
                eff_bid = *next_eff_bid;
            }
        }

        return detail::finalize_signal(
            buy_book, sell_book, acc, config, require_positive,
            detected_ts_ns, book_staleness_ns, exchange_ts_diff_ms);
    }

} // namespace engine
