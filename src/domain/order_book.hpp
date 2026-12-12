#pragma once

#include "types.hpp"
#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <type_traits>

namespace domain {

    constexpr std::size_t BOOK_DEPTH = 10;

    static_assert(BOOK_DEPTH <= std::numeric_limits<uint8_t>::max(),
                  "BOOK_DEPTH must fit in uint8_t");

    struct PriceLevel {
        int64_t price{0}; // scaled by PRICE_SCALE
        int64_t qty{0};   // scaled by QTY_SCALE
    };

    struct OrderBookTick {
        ExchangeID exchange{};
        SymbolID   symbol{};
        uint8_t    bid_count{0};
        uint8_t    ask_count{0};

        // Monotonic local arrival timestamp (steady_clock, ns) for cross-exchange staleness checks
        int64_t    local_recv_ts_ns{0};

        // Exchange-reported matching engine timestamp (UTC epoch, ms; 0 if unavailable)
        int64_t    exchange_ts_ms{0};

        // Best to worst: bids descending, asks ascending
        std::array<PriceLevel, BOOK_DEPTH> bids{};
        std::array<PriceLevel, BOOK_DEPTH> asks{};
    };

    struct ArbitrageSignal {
        SymbolID   symbol{};
        ExchangeID buy_exchange{};          // walk asks
        ExchangeID sell_exchange{};         // walk bids
        int64_t    detected_ts_ns{0};       // steady_clock, ns
        int64_t    target_qty{0};           // scaled by QTY_SCALE
        int64_t    effective_buy_price{0};  // conservative fee-adjusted VWAP buy (PRICE_SCALE)
        int64_t    effective_sell_price{0}; // conservative fee-adjusted VWAP sell (PRICE_SCALE)
        int64_t    net_profit_per_unit{0};  // net profit per base unit after fees (PRICE_SCALE)
        int64_t    net_profit_quote{0};     // total estimated net profit in quote currency (PRICE_SCALE)
        int64_t    spread_bps{0};           // conservative floored net spread in basis points
    };

    static_assert(std::is_trivially_copyable_v<OrderBookTick>,
                  "OrderBookTick must remain trivially copyable for lock-free queues");
    static_assert(std::is_trivially_copyable_v<ArbitrageSignal>,
                  "ArbitrageSignal must remain trivially copyable for lock-free queues");
    static_assert(std::is_standard_layout_v<ArbitrageSignal>,
                  "ArbitrageSignal must remain standard layout");
    static_assert(sizeof(ArbitrageSignal) == 64,
                  "ArbitrageSignal should fit cleanly in a single 64-byte cache line");

} // namespace domain
