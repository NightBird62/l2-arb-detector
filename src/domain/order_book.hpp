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

    // top-N L2 order book snapshot from a single exchange
    struct OrderBookTick {
        ExchangeID exchange{};
        SymbolID   symbol{};
        uint8_t    bid_count{0};
        uint8_t    ask_count{0};

        // monotonic local timestamp captured when the WebSocket frame arrives (steady_clock, ns)
        // used for cross-exchange staleness checks and internal latency profiling
        int64_t    local_recv_ts_ns{0};

        // exchange-reported matching engine / event timestamp (UTC epoch, ms; 0 if unavailable)
        // used strictly for intra-exchange ordering and feed-lag detection
        int64_t    exchange_ts_ms{0};

        // sorted from best to worst:
        // bids[0] = highest bid, bids[1] <= bids[0], ...
        std::array<PriceLevel, BOOK_DEPTH> bids{};

        // asks[0] = lowest ask, asks[1] >= asks[0], ...
        std::array<PriceLevel, BOOK_DEPTH> asks{};
    };

    // output signal emitted when an opportunity remains profitable after depth/slippage simulation
    struct ArbitrageSignal {
        SymbolID   symbol{};
        ExchangeID buy_exchange{};          // exchange where we buy (walk asks)
        ExchangeID sell_exchange{};         // exchange where we sell (walk bids)
        int64_t    target_qty{0};           // intended trade size (scaled by QTY_SCALE)
        int64_t    effective_buy_price{0};  // conservative VWAP buy price across book levels
        int64_t    effective_sell_price{0}; // conservative VWAP sell price across book levels
        int64_t    net_profit_per_unit{0};  // net profit per 1 base unit after fees & slippage buffer
    };

    static_assert(std::is_trivially_copyable_v<OrderBookTick>,
                  "OrderBookTick must remain trivially copyable for lock-free queues");
    static_assert(std::is_trivially_copyable_v<ArbitrageSignal>,
                  "ArbitrageSignal must remain trivially copyable for lock-free queues");

} //namespace domain