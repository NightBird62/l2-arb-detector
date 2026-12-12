#pragma once

#include "domain/order_book.hpp"
#include <algorithm>
#include <array>
#include <cstddef>
#include <iomanip>
#include <iostream>
#include <string_view>

namespace adapters::console {

    [[nodiscard]] constexpr std::string_view to_string(domain::ExchangeID ex) noexcept {
        constexpr std::array<std::string_view, static_cast<std::size_t>(domain::ExchangeID::Count)>
            NAMES{"Bitvavo", "OKX", "Bybit", "Kraken"};
        const auto idx = static_cast<std::size_t>(ex);
        return (idx < NAMES.size()) ? NAMES[idx] : "Unknown";
    }

    [[nodiscard]] constexpr std::string_view to_string(domain::SymbolID sym) noexcept {
        constexpr std::array<std::string_view, static_cast<std::size_t>(domain::SymbolID::Count)>
            NAMES{"BTC-EUR", "ETH-EUR", "SOL-EUR", "BTC-USDC", "SOL-USDC"};
        const auto idx = static_cast<std::size_t>(sym);
        return (idx < NAMES.size()) ? NAMES[idx] : "UNKNOWN";
    }

    inline void print_tick(const domain::OrderBookTick& tick) {
        auto print_side = [](const char* label, const auto& levels, uint8_t raw_count) {
            const std::size_t limit = std::min<std::size_t>(raw_count, domain::BOOK_DEPTH);
            std::cout << "  " << label << " (" << limit << "):\n";
            for (std::size_t i = 0; i < limit; ++i) {
                const auto& lvl = levels[i];
                std::cout << "    [" << i << "] price_raw=" << lvl.price
                          << " (" << std::fixed << std::setprecision(4)
                          << static_cast<double>(lvl.price) / domain::PRICE_SCALE << ")"
                          << " | qty_raw=" << lvl.qty
                          << " (" << std::setprecision(6)
                          << static_cast<double>(lvl.qty) / domain::QTY_SCALE << ")\n";
            }
        };

        std::cout << "=== OrderBookTick [" << to_string(tick.exchange)
                  << " | " << to_string(tick.symbol) << "] ===\n"
                  << "  exchange_ts_ms:   " << tick.exchange_ts_ms << '\n'
                  << "  local_recv_ts_ns: " << tick.local_recv_ts_ns << '\n';
        print_side("ASKS", tick.asks, tick.ask_count);
        print_side("BIDS", tick.bids, tick.bid_count);
        std::cout << std::defaultfloat;
    }

} // namespace adapters::console
