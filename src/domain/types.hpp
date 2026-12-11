#pragma once

#include <cstdint>

namespace domain {

    constexpr int64_t PRICE_SCALE = 100'000'000; //price
    constexpr int64_t QTY_SCALE = 100'000'000; //quantity

    constexpr int64_t FEE_SCALE = 100'000'000; //fees

    enum class ExchangeID : uint8_t {
        Bitvavo = 0,
        OKX     = 1,
        Bybit   = 2,
        Kraken  = 3,
        Count   = 4 // how many trading platorms
    };

    enum class SymbolID : uint16_t {
        BTCEUR  = 0,
        ETHEUR  = 1,
        SOLEUR  = 2,
        BTCUSDC = 3,
        SOLUSDC = 4,
        Count   = 5 // how many coins we are working on
    };

    enum class OrderType : uint8_t {
        Ask = 0,
        Bid = 1
    };

    constexpr int64_t to_fixed_price(double raw_price, OrderType type) {
        const double scaled = raw_price * PRICE_SCALE;
        const auto truncated = static_cast<int64_t>(scaled);

        // OrderType::Ask -> ceil
        if (type == OrderType::Ask) {
            return (scaled - static_cast<double>(truncated) > 1e-9) ? (truncated + 1) : truncated;
        }

        // OrderType::Bid -> floor
        return truncated;
    }


    //always floor, we don't want to buy or sell more than we have
    constexpr int64_t to_fixed_qty(double raw_qty) {
        return static_cast<int64_t>(raw_qty * QTY_SCALE);
    }

    // Conservative fee conversion (always rounds up / ceil to avoid underestimating costs)
    constexpr int64_t to_fixed_fee_pct(double fee_percent) {
        const double scaled = (fee_percent / 100.0) * FEE_SCALE;
        const auto truncated = static_cast<int64_t>(scaled);
        return (scaled - static_cast<double>(truncated) > 1e-9) ? (truncated + 1) : truncated;
    }
} // namespace domain