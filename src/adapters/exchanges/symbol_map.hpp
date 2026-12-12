#pragma once

#include "domain/types.hpp"
#include <array>
#include <cstddef>
#include <optional>
#include <string_view>

namespace adapters::exchanges {

    struct SymbolNames {
        domain::SymbolID id;
        std::string_view dash;  // e.g. "BTC-EUR" (OKX, Bitvavo)
        std::string_view slash; // e.g. "BTC/EUR" (Kraken)
    };

    inline constexpr std::array<SymbolNames, static_cast<std::size_t>(domain::SymbolID::Count)>
        SYMBOL_TABLE{{
            {domain::SymbolID::BTCEUR,  "BTC-EUR",  "BTC/EUR"},
            {domain::SymbolID::ETHEUR,  "ETH-EUR",  "ETH/EUR"},
            {domain::SymbolID::SOLEUR,  "SOL-EUR",  "SOL/EUR"},
            {domain::SymbolID::BTCUSDC, "BTC-USDC", "BTC/USDC"},
            {domain::SymbolID::SOLUSDC, "SOL-USDC", "SOL/USDC"},
        }};

    static_assert([]() constexpr {
        for (std::size_t i = 0; i < SYMBOL_TABLE.size(); ++i) {
            if (static_cast<std::size_t>(SYMBOL_TABLE[i].id) != i) return false;
        }
        return true;
    }(), "SYMBOL_TABLE order must match SymbolID enum values");

    [[nodiscard]] constexpr std::optional<domain::SymbolID> parse_symbol(
        std::string_view name, std::string_view SymbolNames::*field) noexcept {
        for (const auto& entry : SYMBOL_TABLE) {
            if (entry.*field == name) return entry.id;
        }
        return std::nullopt;
    }

    [[nodiscard]] constexpr std::string_view format_symbol(
        domain::SymbolID id, std::string_view SymbolNames::*field) noexcept {
        const auto idx = static_cast<std::size_t>(id);
        return (idx < SYMBOL_TABLE.size()) ? SYMBOL_TABLE[idx].*field : std::string_view{};
    }

} // namespace adapters::exchanges
