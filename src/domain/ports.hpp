#pragma once

#include "order_book.hpp"
#include <concepts>
#include <optional>
#include <string_view>

namespace domain {

// inbound port: any exchange adapter must parse raw JSON into an optional OrderBookTick
template <typename T>
concept MarketDataParser = requires(T parser, std::string_view raw_json, int64_t local_recv_ts_ns) {
    { parser.parse(raw_json, local_recv_ts_ns) } -> std::same_as<std::optional<OrderBookTick>>;
};

// outbound port: any downstream consumer (console, logger, execution simulator) handles ArbitrageSignal
template <typename T>
concept SignalSink = requires(T sink, const ArbitrageSignal& signal) {
    { sink.on_signal(signal) } -> std::same_as<void>;
};

} // namespace domain