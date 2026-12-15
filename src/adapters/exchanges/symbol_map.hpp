#pragma once

#include "domain/types.hpp"
#include <array>
#include <cstddef>
#include <optional>
#include <string>
#include <string_view>

namespace adapters::exchanges {

    struct SymbolNames {
        domain::SymbolID id;
        std::string_view dash;  // e.g. "BTC-EUR" (OKX, Bitvavo)
        std::string_view slash; // e.g. "BTC/EUR" (Kraken)
    };

    inline constexpr auto SYMBOL_TABLE = std::to_array<SymbolNames>({
        { domain::SymbolID::BTCEUR,   "BTC-EUR",   "BTC/EUR"   },
        { domain::SymbolID::ETHEUR,   "ETH-EUR",   "ETH/EUR"   },
        { domain::SymbolID::SOLEUR,   "SOL-EUR",   "SOL/EUR"   },
        { domain::SymbolID::BTCUSDC,  "BTC-USDC",  "BTC/USDC"  },
        { domain::SymbolID::ETHUSDC,  "ETH-USDC",  "ETH/USDC"  },
        { domain::SymbolID::SOLUSDC,  "SOL-USDC",  "SOL/USDC"  },
        { domain::SymbolID::XRPEUR,   "XRP-EUR",   "XRP/EUR"   },
        { domain::SymbolID::XRPUSDC,  "XRP-USDC",  "XRP/USDC"  },
        { domain::SymbolID::LINKEUR,  "LINK-EUR",  "LINK/EUR"  },
        { domain::SymbolID::LINKUSDC, "LINK-USDC", "LINK/USDC" },
        { domain::SymbolID::ADAEUR,   "ADA-EUR",   "ADA/EUR"   },
        { domain::SymbolID::ADAUSDC,  "ADA-USDC",  "ADA/USDC"  },
        { domain::SymbolID::SUIEUR,   "SUI-EUR",   "SUI/EUR"   },
        { domain::SymbolID::ARBEUR,   "ARB-EUR",   "ARB/EUR"   }
    });

    static_assert(SYMBOL_TABLE.size() == domain::SYMBOL_COUNT,
                  "SYMBOL_TABLE must map every domain::SymbolID");
    static_assert([]() constexpr {
        for (std::size_t i = 0; i < SYMBOL_TABLE.size(); ++i) {
            if (static_cast<std::size_t>(SYMBOL_TABLE[i].id) != i) return false;
            if (SYMBOL_TABLE[i].dash.empty() || SYMBOL_TABLE[i].slash.empty()) return false;
            for (std::size_t j = i + 1; j < SYMBOL_TABLE.size(); ++j) {
                if (SYMBOL_TABLE[i].dash == SYMBOL_TABLE[j].dash) return false;
                if (SYMBOL_TABLE[i].slash == SYMBOL_TABLE[j].slash) return false;
            }
        }
        return true;
    }(), "SYMBOL_TABLE must match SymbolID order with unique non-empty exchange symbols");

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

    [[nodiscard]] constexpr std::array<std::string_view, domain::SYMBOL_COUNT> all_symbols(
        std::string_view SymbolNames::*field) noexcept {
        std::array<std::string_view, domain::SYMBOL_COUNT> out{};
        for (std::size_t i = 0; i < SYMBOL_TABLE.size(); ++i) {
            out[i] = SYMBOL_TABLE[i].*field;
        }
        return out;
    }

    namespace detail {

        [[nodiscard]] inline std::string build_okx_symbol_op_json(
            std::string_view op, domain::SymbolID sym, std::string_view channel) {
            const std::string_view inst_id = format_symbol(sym, &SymbolNames::dash);
            if (inst_id.empty()) return {};
            std::string out;
            out.reserve(48 + op.size() + channel.size() + inst_id.size());
            out += R"({"op":")";
            out += op;
            out += R"(","args":[{"channel":")";
            out += channel;
            out += R"(","instId":")";
            out += inst_id;
            out += R"("}]})";
            return out;
        }

        [[nodiscard]] inline std::string build_kraken_symbol_op_json(
            std::string_view method, domain::SymbolID sym, std::size_t depth, bool include_snapshot) {
            const std::string_view pair = format_symbol(sym, &SymbolNames::slash);
            if (pair.empty()) return {};
            std::string out;
            out.reserve(96 + method.size() + pair.size());
            out += R"({"method":")";
            out += method;
            out += R"(","params":{"channel":"book","symbol":[")";
            out += pair;
            out += R"("],"depth":)";
            out += std::to_string(depth);
            if (include_snapshot) out += R"(,"snapshot":true)";
            out += "}}";
            return out;
        }

    } // namespace detail

    [[nodiscard]] inline std::string build_okx_subscribe_json(std::string_view channel = "books") {
        std::string out = R"({"op":"subscribe","args":[)";
        bool first = true;
        for (const std::string_view inst_id : all_symbols(&SymbolNames::dash)) {
            if (inst_id.empty()) continue;
            if (!first) out.push_back(',');
            first = false;
            out += R"({"channel":")";
            out += channel;
            out += R"(","instId":")";
            out += inst_id;
            out += R"("})";
        }
        out += "]}";
        return out;
    }

    [[nodiscard]] inline std::string build_okx_subscribe_json(
        domain::SymbolID sym, std::string_view channel = "books") {
        return detail::build_okx_symbol_op_json("subscribe", sym, channel);
    }

    [[nodiscard]] inline std::string build_okx_unsubscribe_json(
        domain::SymbolID sym, std::string_view channel = "books") {
        return detail::build_okx_symbol_op_json("unsubscribe", sym, channel);
    }

    [[nodiscard]] inline std::string build_kraken_subscribe_json(std::size_t depth) {
        std::string out = R"({"method":"subscribe","params":{"channel":"book","symbol":[)";
        bool first = true;
        for (const std::string_view pair : all_symbols(&SymbolNames::slash)) {
            if (pair.empty()) continue;
            if (!first) out.push_back(',');
            first = false;
            out.push_back('"');
            out += pair;
            out.push_back('"');
        }
        out += R"(],"depth":)";
        out += std::to_string(depth);
        out += R"(,"snapshot":true}})";
        return out;
    }

    [[nodiscard]] inline std::string build_kraken_subscribe_json(
        domain::SymbolID sym, std::size_t depth) {
        return detail::build_kraken_symbol_op_json("subscribe", sym, depth, true);
    }

    [[nodiscard]] inline std::string build_kraken_unsubscribe_json(
        domain::SymbolID sym, std::size_t depth) {
        return detail::build_kraken_symbol_op_json("unsubscribe", sym, depth, false);
    }

} // namespace adapters::exchanges
