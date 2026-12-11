#pragma once

#include "domain/order_book.hpp"
#include <iomanip>
#include <iostream>
#include <string_view>

namespace adapters::console {

    constexpr std::string_view to_string(domain::ExchangeID ex) {
        switch (ex) {
            case domain::ExchangeID::Bitvavo: return "Bitvavo";
            case domain::ExchangeID::OKX:     return "OKX";
            case domain::ExchangeID::Bybit:   return "Bybit";
            case domain::ExchangeID::Kraken:  return "Kraken";
            default:                          return "Unknown";
        }
    }

    constexpr std::string_view to_string(domain::SymbolID sym) {
        switch (sym) {
            case domain::SymbolID::BTCEUR:  return "BTC-EUR";
            case domain::SymbolID::ETHEUR:  return "ETH-EUR";
            case domain::SymbolID::SOLEUR:  return "SOL-EUR";
            case domain::SymbolID::BTCUSDC: return "BTC-USDC";
            case domain::SymbolID::SOLUSDC: return "SOL-USDC";
            default:                        return "UNKNOWN";
        }
    }

    // prints the full domain::OrderBookTick exactly as the engine receives it
    inline void print_tick(const domain::OrderBookTick& tick) {
        std::cout << "=== OrderBookTick [" << to_string(tick.exchange)
                << " | " << to_string(tick.symbol) << "] ===\n"
                << "  exchange_ts_ms:   " << tick.exchange_ts_ms << '\n'
                << "  local_recv_ts_ns: " << tick.local_recv_ts_ns << '\n';

        std::cout << "  ASKS (" << tick.ask_count << "):\n";
        for (std::size_t i = 0; i < tick.ask_count; ++i) {
            const auto& lvl = tick.asks[i];
            std::cout << "    [" << i << "] price_raw=" << lvl.price
                    << " (" << std::fixed << std::setprecision(4)
                    << static_cast<double>(lvl.price) / domain::PRICE_SCALE << ")"
                    << " | qty_raw=" << lvl.qty
                    << " (" << std::setprecision(6)
                    << static_cast<double>(lvl.qty) / domain::QTY_SCALE << ")\n";
        }

        std::cout << "  BIDS (" << tick.bid_count << "):\n";
        for (std::size_t i = 0; i < tick.bid_count; ++i) {
            const auto& lvl = tick.bids[i];
            std::cout << "    [" << i << "] price_raw=" << lvl.price
                    << " (" << std::fixed << std::setprecision(4)
                    << static_cast<double>(lvl.price) / domain::PRICE_SCALE << ")"
                    << " | qty_raw=" << lvl.qty
                    << " (" << std::setprecision(6)
                    << static_cast<double>(lvl.qty) / domain::QTY_SCALE << ")\n";
        }
        std::cout << std::defaultfloat;
    }

} // namespace adapters::console