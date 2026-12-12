#pragma once

#include "adapters/exchanges/fixed_point_parser.hpp"
#include "adapters/exchanges/symbol_map.hpp"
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
        OkxBooks5Parser() { padded_buf_.reserve(4096 + simdjson::SIMDJSON_PADDING); }

        [[nodiscard]] std::optional<domain::OrderBookTick> parse(
            std::string_view raw_json, int64_t local_recv_ts_ns) {
            fill_padded_buffer(padded_buf_, raw_json, simdjson::SIMDJSON_PADDING);
            const simdjson::padded_string_view view(
                padded_buf_.data(), raw_json.size(), padded_buf_.size());

            simdjson::ondemand::document doc;
            simdjson::ondemand::object root;
            if (parser_.iterate(view).get(doc) != simdjson::SUCCESS ||
                doc.get_object().get(root) != simdjson::SUCCESS) {
                return std::nullopt;
            }

            // Hot path: look up "arg" first to avoid wrap-around scans on market ticks
            simdjson::ondemand::object arg_obj;
            const auto arg_err = root["arg"].get_object().get(arg_obj);
            if (arg_err == simdjson::NO_SUCH_FIELD) {
                log_error_event(root);
                return std::nullopt;
            }
            if (arg_err != simdjson::SUCCESS) return std::nullopt;

            std::string_view channel;
            std::string_view inst_id;
            if (arg_obj["channel"].get_string().get(channel) != simdjson::SUCCESS ||
                channel != "books5" ||
                arg_obj["instId"].get_string().get(inst_id) != simdjson::SUCCESS) {
                return std::nullopt;
            }

            const auto symbol = parse_symbol(inst_id, &SymbolNames::dash);
            if (!symbol) return std::nullopt;

            simdjson::ondemand::array data_arr;
            if (root["data"].get_array().get(data_arr) != simdjson::SUCCESS) return std::nullopt;

            simdjson::ondemand::object book_obj;
            bool has_entry = false;
            for (auto elem : data_arr) {
                has_entry = (elem.get_object().get(book_obj) == simdjson::SUCCESS);
                break;
            }
            if (!has_entry) return std::nullopt;

            domain::OrderBookTick tick{};
            tick.exchange         = domain::ExchangeID::OKX;
            tick.symbol           = *symbol;
            tick.local_recv_ts_ns = local_recv_ts_ns;

            auto parse_side = [&](const char* key,
                                  std::array<domain::PriceLevel, domain::BOOK_DEPTH>& out,
                                  domain::OrderType side,
                                  uint8_t& count_out) {
                simdjson::ondemand::array arr;
                if (book_obj[key].get_array().get(arr) != simdjson::SUCCESS) return false;
                const auto parsed = parse_levels(arr, out, side);
                if (!parsed) return false;
                count_out = *parsed;
                return true;
            };

            if (!parse_side("asks", tick.asks, domain::OrderType::Ask, tick.ask_count) ||
                !parse_side("bids", tick.bids, domain::OrderType::Bid, tick.bid_count)) {
                return std::nullopt;
            }

            std::string_view ts_str;
            if (book_obj["ts"].get_string().get(ts_str) == simdjson::SUCCESS) {
                int64_t ts_val = 0;
                const auto [ptr, ec] =
                    std::from_chars(ts_str.data(), ts_str.data() + ts_str.size(), ts_val);
                if (ec == std::errc{} && ptr == ts_str.data() + ts_str.size() && ts_val >= 0) {
                    tick.exchange_ts_ms = ts_val;
                }
            }

            if (tick.bid_count == 0 || tick.ask_count == 0 ||
                tick.bids[0].price >= tick.asks[0].price) {
                return std::nullopt;
            }

            return tick;
        }

    private:
        simdjson::ondemand::parser parser_{};
        std::string padded_buf_{};

        static void log_error_event(simdjson::ondemand::object& root) {
            bool has_fields = false;
            if (root.reset().get(has_fields) != simdjson::SUCCESS || !has_fields) return;

            bool is_error = false;
            std::string_view code = "unknown";
            std::string_view msg = "no message";
            for (auto field : root) {
                std::string_view key;
                if (field.unescaped_key().get(key) != simdjson::SUCCESS) return;
                std::string_view val;
                if (key == "event" && field.value().get_string().get(val) == simdjson::SUCCESS &&
                    val == "error") {
                    is_error = true;
                } else if (key == "code" && field.value().get_string().get(val) == simdjson::SUCCESS) {
                    code = val;
                } else if (key == "msg" && field.value().get_string().get(val) == simdjson::SUCCESS) {
                    msg = val;
                }
            }
            if (is_error) {
                std::cerr << "[okx parser] exchange error (code=" << code << "): " << msg << '\n';
            }
        }

        [[nodiscard]] static std::optional<uint8_t> parse_levels(
            simdjson::ondemand::array& arr,
            std::array<domain::PriceLevel, domain::BOOK_DEPTH>& out,
            domain::OrderType type) {
            uint8_t count = 0;
            for (auto level_val : arr) {
                if (static_cast<std::size_t>(count) >= domain::BOOK_DEPTH) break;

                simdjson::ondemand::array level_arr;
                if (level_val.get_array().get(level_arr) != simdjson::SUCCESS) return std::nullopt;

                std::string_view price_str;
                std::string_view qty_str;
                std::size_t idx = 0;
                for (auto field : level_arr) {
                    if (idx == 0) {
                        if (field.get_string().get(price_str) != simdjson::SUCCESS) return std::nullopt;
                    } else if (idx == 1) {
                        if (field.get_string().get(qty_str) != simdjson::SUCCESS) return std::nullopt;
                    } else {
                        break;
                    }
                    ++idx;
                }
                if (idx < 2) return std::nullopt;

                const auto price = parse_scaled_price(price_str, type);
                const auto qty   = parse_scaled_qty_allow_zero(qty_str);
                if (!price || *price <= 0 || !qty || *qty < 0) return std::nullopt;
                if (*qty == 0) continue; // Filter explicit zero / sub-1e-8 dust levels

                if (count > 0) {
                    const int64_t prev = out[count - 1].price;
                    if ((type == domain::OrderType::Ask && *price <= prev) ||
                        (type == domain::OrderType::Bid && *price >= prev)) {
                        return std::nullopt;
                    }
                }

                out[count++] = domain::PriceLevel{.price = *price, .qty = *qty};
            }
            return count;
        }
    };

    static_assert(domain::MarketDataParser<OkxBooks5Parser>);

} // namespace adapters::exchanges
