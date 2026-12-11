#pragma once

#include "adapters/exchanges/fixed_point_parser.hpp"
#include "domain/order_book.hpp"
#include "domain/ports.hpp"
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <optional>
#include <simdjson.h>
#include <string>
#include <string_view>

namespace adapters::exchanges {

    class OkxBooks5Parser {
    public:
        OkxBooks5Parser() {
            padded_buf_.reserve(4096 + simdjson::SIMDJSON_PADDING);
        }

        [[nodiscard]] std::optional<domain::OrderBookTick> parse(
            std::string_view raw_json,
            int64_t local_recv_ts_ns) {
            const std::size_t required_size = raw_json.size() + simdjson::SIMDJSON_PADDING;
            if (padded_buf_.capacity() < required_size) {
                padded_buf_.reserve(required_size * 2);
            }
            padded_buf_.assign(raw_json.data(), raw_json.size());
            padded_buf_.append(simdjson::SIMDJSON_PADDING, '\0');

            const simdjson::padded_string_view view(
                padded_buf_.data(), raw_json.size(), padded_buf_.size());

            simdjson::ondemand::document doc;
            if (parser_.iterate(view).get(doc) != simdjson::SUCCESS) {
                return std::nullopt;
            }

            simdjson::ondemand::object root;
            if (doc.get_object().get(root) != simdjson::SUCCESS) {
                return std::nullopt;
            }

            // Hot path: look up "arg" first to avoid full-payload wrap-around scans on market ticks
            simdjson::ondemand::object arg_obj;
            const auto arg_err = root["arg"].get_object().get(arg_obj);
            if (arg_err == simdjson::NO_SUCH_FIELD) {
                bool has_fields = false;
                if (root.reset().get(has_fields) != simdjson::SUCCESS || !has_fields) {
                    return std::nullopt;
                }
                // Control / error event frame (e.g., {"event":"error","code":"...","msg":"..."})
                bool is_error = false;
                std::string_view code = "unknown";
                std::string_view msg = "no message";

                for (auto field : root) {
                    std::string_view key;
                    if (field.unescaped_key().get(key) != simdjson::SUCCESS) {
                        return std::nullopt;
                    }
                    if (key == "event") {
                        std::string_view ev;
                        if (field.value().get_string().get(ev) == simdjson::SUCCESS &&
                            ev == "error") {
                            is_error = true;
                        }
                    } else if (key == "code") {
                        std::string_view c;
                        if (field.value().get_string().get(c) == simdjson::SUCCESS) {
                            code = c;
                        }
                    } else if (key == "msg") {
                        std::string_view m;
                        if (field.value().get_string().get(m) == simdjson::SUCCESS) {
                            msg = m;
                        }
                    }
                }

                if (is_error) {
                    std::cerr << "[okx parser] exchange error (code=" << code
                              << "): " << msg << '\n';
                }
                return std::nullopt;
            }

            // Abort immediately on malformed JSON (TAPE_ERROR) or non-object "arg"
            // so we never touch an abandoned simdjson On-Demand iterator
            if (arg_err != simdjson::SUCCESS) {
                return std::nullopt;
            }

            std::string_view channel;
            if (arg_obj["channel"].get_string().get(channel) != simdjson::SUCCESS ||
                channel != "books5") {
                return std::nullopt;
            }

            std::string_view inst_id;
            if (arg_obj["instId"].get_string().get(inst_id) != simdjson::SUCCESS) {
                return std::nullopt;
            }

            const auto symbol = map_symbol(inst_id);
            if (!symbol) return std::nullopt;

            simdjson::ondemand::array data_arr;
            if (root["data"].get_array().get(data_arr) != simdjson::SUCCESS) {
                return std::nullopt;
            }

            // books5 sends a single snapshot object inside "data"
            simdjson::ondemand::object book_obj;
            bool has_entry = false;
            for (auto elem : data_arr) {
                if (elem.get_object().get(book_obj) == simdjson::SUCCESS) {
                    has_entry = true;
                }
                break;
            }
            if (!has_entry) return std::nullopt;

            domain::OrderBookTick tick{};
            tick.exchange         = domain::ExchangeID::OKX;
            tick.symbol           = *symbol;
            tick.local_recv_ts_ns = local_recv_ts_ns;

            // Parse asks (buy side -> conservative ceil)
            simdjson::ondemand::array asks_arr;
            if (book_obj["asks"].get_array().get(asks_arr) == simdjson::SUCCESS) {
                tick.ask_count = parse_levels(asks_arr, tick.asks, domain::OrderType::Ask);
            }

            // Parse bids (sell side -> conservative floor)
            simdjson::ondemand::array bids_arr;
            if (book_obj["bids"].get_array().get(bids_arr) == simdjson::SUCCESS) {
                tick.bid_count = parse_levels(bids_arr, tick.bids, domain::OrderType::Bid);
            }

            // Parse exchange timestamp (ms), rejecting partial parses or negative numbers
            std::string_view ts_str;
            if (book_obj["ts"].get_string().get(ts_str) == simdjson::SUCCESS) {
                int64_t ts_val = 0;
                const auto [ptr, ec] =
                    std::from_chars(ts_str.data(), ts_str.data() + ts_str.size(), ts_val);
                if (ec == std::errc{} &&
                    ptr == ts_str.data() + ts_str.size() &&
                    ts_val >= 0) {
                    tick.exchange_ts_ms = ts_val;
                }
            }

            if (tick.bid_count == 0 || tick.ask_count == 0) {
                return std::nullopt;
            }

            return tick;
        }

    private:
        simdjson::ondemand::parser parser_{};
        std::string padded_buf_{};

        [[nodiscard]] static uint8_t parse_levels(
            simdjson::ondemand::array& arr,
            std::array<domain::PriceLevel, domain::BOOK_DEPTH>& out,
            domain::OrderType type) {
            uint8_t count = 0;
            for (auto level_val : arr) {
                if (static_cast<std::size_t>(count) >= domain::BOOK_DEPTH) break;

                simdjson::ondemand::array level_arr;
                if (level_val.get_array().get(level_arr) != simdjson::SUCCESS) continue;

                std::string_view price_str;
                std::string_view qty_str;
                std::size_t idx = 0;
                for (auto field : level_arr) {
                    if (idx == 0) {
                        if (field.get_string().get(price_str) != simdjson::SUCCESS) break;
                    } else if (idx == 1) {
                        if (field.get_string().get(qty_str) != simdjson::SUCCESS) break;
                    } else {
                        break;
                    }
                    ++idx;
                }

                if (idx < 2) continue;

                const auto price = parse_scaled_price(price_str, type);
                const auto qty   = parse_scaled_qty(qty_str);
                if (!price || !qty || *qty <= 0) continue;

                out[count++] = domain::PriceLevel{.price = *price, .qty = *qty};
            }
            return count;
        }

        [[nodiscard]] static constexpr std::optional<domain::SymbolID> map_symbol(
            std::string_view s) noexcept {
            if (s == "BTC-EUR")  return domain::SymbolID::BTCEUR;
            if (s == "ETH-EUR")  return domain::SymbolID::ETHEUR;
            if (s == "SOL-EUR")  return domain::SymbolID::SOLEUR;
            if (s == "BTC-USDC") return domain::SymbolID::BTCUSDC;
            if (s == "SOL-USDC") return domain::SymbolID::SOLUSDC;
            return std::nullopt;
        }
    };

    // Compile-time verification against our inbound port
    static_assert(domain::MarketDataParser<OkxBooks5Parser>);

} // namespace adapters::exchanges