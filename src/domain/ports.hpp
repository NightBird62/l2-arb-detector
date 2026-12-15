#pragma once

#include "order_book.hpp"
#include <concepts>
#include <optional>
#include <string_view>

namespace domain {

    template <typename T>
    concept MarketDataParser = requires(T parser, std::string_view raw_json, int64_t local_recv_ts_ns) {
        { parser.parse(raw_json, local_recv_ts_ns) } -> std::same_as<std::optional<OrderBookTick>>;
    };

    template <typename T>
    concept SignalSink = requires(T sink, const ArbitrageSignal& signal) {
        { sink.on_signal(signal) } noexcept -> std::same_as<bool>;
    };

    template <typename T>
    concept MarketDataConsumer = requires(T consumer,
                                          const OrderBookTick& tick,
                                          ExchangeID exchange,
                                          SymbolID symbol) {
        { consumer.on_tick(tick) } -> std::same_as<void>;
        { consumer.invalidate_exchange(exchange) } -> std::same_as<void>;
        { consumer.invalidate_symbol(exchange, symbol) } -> std::same_as<void>;
    };

} // namespace domain
