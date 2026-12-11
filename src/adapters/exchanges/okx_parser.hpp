#pragma once

#include "adapters/exchanges/fixed_point_parser.hpp"
#include "domain/order_book.hpp"
#include "domain/ports.hpp"
#include <charconv>
#include <optional>
#include <simdjson.h>
#include <string_view>

namespace adapters::exchanges {

    class OkxBooks5Parser {
    public:
        std::optional<domain::OrderBookTick> parse(std::string_view raw_json, int64_t local_recv_ts_ns) {
            simdjson::padded_string padded(raw_json);
            simdjson::ondemand::document doc;

            if (parser_.iterate(padded).get(doc) != simdjson::SUCCESS) {
                return std::nullopt;
            }

            // ignore subscription acks or event messages without "arg"
            simdjson::ondemand::object arg_obj;
            if (doc["arg"].get_object().get(arg_obj) != simdjson::SUCCESS) {
                return std::nullopt;
            }

            std::string_view inst_id;
            if (arg_obj["instId"].get_string().get(inst_id) != simdjson::SUCCESS) {
                return std::nullopt;
            }

            auto symbol = map_symbol(inst_id);
            if (!symbol) return std::nullopt;

            simdjson::ondemand::array data_arr;
            if (doc["data"].get_array().get(data_arr) != simdjson::SUCCESS) {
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

            // parse asks (buy side -> conservative ceil)
            simdjson::ondemand::array asks_arr;
            if (book_obj["asks"].get_array().get(asks_arr) == simdjson::SUCCESS) {
                tick.ask_count = parse_levels(asks_arr, tick.asks, domain::OrderType::Ask);
            }

            // parse bids (sell side -> conservative floor)
            simdjson::ondemand::array bids_arr;
            if (book_obj["bids"].get_array().get(bids_arr) == simdjson::SUCCESS) {
                tick.bid_count = parse_levels(bids_arr, tick.bids, domain::OrderType::Bid);
            }

            // parse exchange timestamp (ms)
            std::string_view ts_str;
            if (book_obj["ts"].get_string().get(ts_str) == simdjson::SUCCESS) {
                int64_t ts_val = 0;
                auto [ptr, ec] = std::from_chars(ts_str.data(), ts_str.data() + ts_str.size(), ts_val);
                if (ec == std::errc{}) {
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

        static std::size_t parse_levels(
            simdjson::ondemand::array& arr,
            std::array<domain::PriceLevel, domain::BOOK_DEPTH>& out,
            domain::OrderType type
        ) {
            std::size_t count = 0;
            for (auto level_val : arr) {
                if (count >= domain::BOOK_DEPTH) break;

                simdjson::ondemand::array level_arr;
                if (level_val.get_array().get(level_arr) != simdjson::SUCCESS) continue;

                std::string_view price_str, qty_str;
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

                auto price = parse_scaled_price(price_str, type);
                auto qty   = parse_scaled_qty(qty_str);
                if (!price || !qty) continue;

                out[count++] = domain::PriceLevel{.price = *price, .qty = *qty};
            }
            return count;
        }

        static std::optional<domain::SymbolID> map_symbol(std::string_view s) {
            if (s == "BTC-EUR")  return domain::SymbolID::BTCEUR;
            if (s == "ETH-EUR")  return domain::SymbolID::ETHEUR;
            if (s == "SOL-EUR")  return domain::SymbolID::SOLEUR;
            if (s == "BTC-USDC") return domain::SymbolID::BTCUSDC;
            if (s == "SOL-USDC") return domain::SymbolID::SOLUSDC;
            return std::nullopt;
        }
    };

    // compile-time verification against our inbound port
    static_assert(domain::MarketDataParser<OkxBooks5Parser>);

} // namespace adapters::exchanges