#pragma once

#include "domain/types.hpp"

#include <array>
#include <cstddef>
#include <cstdint>

namespace engine {

    [[nodiscard]] constexpr std::array<int64_t, domain::EXCHANGE_COUNT>
    default_taker_fee_bps() noexcept {
        std::array<int64_t, domain::EXCHANGE_COUNT> fees{};
        fees[static_cast<std::size_t>(domain::ExchangeID::OKX)]    = 10; // 0.10%
        fees[static_cast<std::size_t>(domain::ExchangeID::Kraken)] = 25; // 0.25%
        return fees;
    }

    struct EngineConfig {
        std::array<int64_t, domain::EXCHANGE_COUNT> taker_fee_bps = default_taker_fee_bps();
        int64_t min_net_spread_bps{5};
        int64_t min_notional_quote{10 * domain::PRICE_SCALE}; // dust / exchange min-notional filter
        int64_t max_notional_quote{0};                        // 0 = uncapped; > 0 caps raw pre-fee buy notional (same basis as min_notional_quote)
        int64_t min_profit_quote{1};                          // at least 1 quote tick > 0
        int64_t max_exchange_staleness_ns{2'000'000'000};     // primary exchange-level liveness window
        int64_t max_symbol_staleness_ns{0};                   // 0 = disabled; optional loose per-symbol cap
        int64_t max_exchange_ts_skew_ms{0};                   // 0 = disabled; optional exchange ts skew guard
        int64_t signal_cooldown_ns{2'000'000'000};
        int64_t cooldown_reemit_delta_bps{10};
    };

} // namespace engine
