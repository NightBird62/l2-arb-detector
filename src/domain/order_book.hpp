#pragma once

#include "types.hpp"
#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <span>
#include <type_traits>

namespace domain {

    constexpr std::size_t BOOK_DEPTH = 50;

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

    // Lightweight non-owning view emitted on the hot path to avoid copying/zero-initializing
    // a full 1,624-byte OrderBookTick on every frame.
    struct OrderBookView {
        ExchangeID exchange{};
        SymbolID   symbol{};
        int64_t    local_recv_ts_ns{0};
        int64_t    exchange_ts_ms{0};
        std::span<const PriceLevel> bids{};
        std::span<const PriceLevel> asks{};
    };

    static_assert(sizeof(OrderBookView) <= 64,
                  "OrderBookView should fit in one 64-byte cache line");

    struct alignas(64) ArbitrageSignal {
        // Header (8 bytes)
        SymbolID   symbol{};                 // 2B
        ExchangeID buy_exchange{};           // 1B (walk asks)
        ExchangeID sell_exchange{};          // 1B (walk bids)
        uint8_t    buy_levels_used{0};       // 1B (1..BOOK_DEPTH)
        uint8_t    sell_levels_used{0};      // 1B (1..BOOK_DEPTH)
        uint16_t   reserved_{0};             // 2B explicit padding

        // Spreads & diagnostics (16 bytes; offset 8..23)
        int32_t    gross_spread_bps{0};      // floored VWAP pre-fee spread in bps
        int32_t    net_spread_bps{0};        // floored VWAP post-fee spread in bps
        int32_t    exchange_ts_diff_ms{0};   // |buy.exchange_ts_ms - sell.exchange_ts_ms| (0 if unavailable, clamped to INT32_MAX)
        int32_t    reserved2_{0};            // 4B explicit padding

        // Timing & execution sizing (24 bytes; offset 24..47)
        int64_t    detected_ts_ns{0};        // steady_clock ns of triggering tick
        int64_t    book_staleness_ns{0};     // |buy.local_recv_ts_ns - sell.local_recv_ts_ns|
        int64_t    target_qty{0};            // executable base qty (QTY_SCALE)

        // Top-of-book & IOC limit prices (32 bytes; offset 48..79)
        int64_t    top_ask_price{0};         // best ask on buy_exchange (PRICE_SCALE)
        int64_t    top_bid_price{0};         // best bid on sell_exchange (PRICE_SCALE)
        int64_t    limit_buy_price{0};       // worst walked ask price for IOC buy limit (PRICE_SCALE)
        int64_t    limit_sell_price{0};      // worst walked bid price for IOC sell limit (PRICE_SCALE)

        // VWAP, effective prices & profitability (48 bytes; offset 80..127 -> Total = 128 bytes)
        int64_t    vwap_buy_price{0};        // raw conservative VWAP buy, ceiled (PRICE_SCALE)
        int64_t    vwap_sell_price{0};       // raw conservative VWAP sell, floored (PRICE_SCALE)
        int64_t    effective_buy_price{0};   // fee-adjusted VWAP buy, ceiled (PRICE_SCALE)
        int64_t    effective_sell_price{0};  // fee-adjusted VWAP sell, floored (PRICE_SCALE)
        int64_t    buy_notional_quote{0};    // total buy-side cost incl. fees, ceiled (PRICE_SCALE)
        int64_t    net_profit_quote{0};      // total conservative net profit in quote (PRICE_SCALE)

        [[nodiscard]] constexpr int64_t net_profit_per_unit() const noexcept {
            return effective_sell_price - effective_buy_price;
        }
    };

    static_assert(std::is_trivially_copyable_v<OrderBookTick>,
                  "OrderBookTick must remain trivially copyable for lock-free queues");
    static_assert(std::is_trivially_copyable_v<ArbitrageSignal>,
                  "ArbitrageSignal must remain trivially copyable for lock-free queues");
    static_assert(std::is_standard_layout_v<ArbitrageSignal>,
                  "ArbitrageSignal must remain standard layout");
    static_assert(sizeof(ArbitrageSignal) == 128,
                  "ArbitrageSignal should fit cleanly in two 64-byte cache lines");
    static_assert(alignof(ArbitrageSignal) == 64,
                  "ArbitrageSignal must be 64-byte cache-line aligned");

} // namespace domain
