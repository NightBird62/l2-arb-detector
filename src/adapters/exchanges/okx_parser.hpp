#pragma once

#include "adapters/exchanges/fixed_point_parser.hpp"
#include "adapters/exchanges/symbol_map.hpp"
#include "domain/order_book.hpp"
#include "domain/ports.hpp"
#include "domain/types.hpp"
#include <algorithm>
#include <array>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <iostream>
#include <limits>
#include <optional>
#include <simdjson.h>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace adapters::exchanges {

    // Stateful OKX WS v5 "books" (400-level) parser.
    // Note: OKX deprecated the "checksum" field (now fixed to 0) and uses seqId/prevSeqId for continuity.
    class OkxBookParser {
    public:
        using InvalidatedCallback = std::function<void(domain::SymbolID)>;

        static constexpr std::size_t OKX_BOOK_DEPTH = 400;
        static constexpr std::size_t MAX_TRACKED_LEVELS = 512;

        static_assert(MAX_TRACKED_LEVELS >= OKX_BOOK_DEPTH,
                      "MAX_TRACKED_LEVELS must hold a full 400-level OKX book");
        static_assert(MAX_TRACKED_LEVELS <= std::numeric_limits<uint16_t>::max(),
                      "MAX_TRACKED_LEVELS must fit in uint16_t");

        explicit OkxBookParser(InvalidatedCallback on_invalidated = {})
            : books_(SYMBOL_COUNT)
            , on_invalidated_(std::move(on_invalidated)) {
            padded_buf_.reserve(65536 + simdjson::SIMDJSON_PADDING);
        }

        // Invalidate all local books on disconnect so stale deltas are ignored until fresh snapshots
        void reset() noexcept {
            for (auto& book : books_) book.clear();
        }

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
                channel != "books" ||
                arg_obj["instId"].get_string().get(inst_id) != simdjson::SUCCESS) {
                return std::nullopt;
            }

            const auto symbol = parse_symbol(inst_id, &SymbolNames::dash);
            if (!symbol) return std::nullopt;

            // Subscribe/unsubscribe ack frames have "arg" + "event" but no "action"
            std::string_view action;
            const auto action_err = root["action"].get_string().get(action);
            if (action_err != simdjson::SUCCESS) return std::nullopt;
            const bool is_snapshot = (action == "snapshot");
            if (!is_snapshot && action != "update") return std::nullopt;

            auto& book = books_[static_cast<std::size_t>(*symbol)];
            if (!is_snapshot && !book.has_snapshot) {
                return std::nullopt;
            }

            simdjson::ondemand::array data_arr;
            if (const auto data_err = root["data"].get_array().get(data_arr); data_err != simdjson::SUCCESS) {
                std::cerr << "[okx parser] " << inst_id << " (" << action
                          << "): parse/format error at data (" << data_err << ")\n";
                return invalidate(book, *symbol);
            }

            simdjson::ondemand::object book_obj;
            bool has_entry = false;
            for (auto elem : data_arr) {
                has_entry = (elem.get_object().get(book_obj) == simdjson::SUCCESS);
                break;
            }
            if (!has_entry) {
                std::cerr << "[okx parser] " << inst_id << " (" << action
                          << "): parse/format error at data[0] (empty or non-object)\n";
                return invalidate(book, *symbol);
            }

            if (is_snapshot) book.clear();

            bool has_seq_id = false;
            int64_t seq_id = 0;
            bool has_prev_seq_id = false;
            int64_t prev_seq_id = -1;
            bool seen_asks = false;
            bool seen_bids = false;
            bool applied_any_level = false;
            int64_t exchange_ts_ms = 0;

            for (auto field : book_obj) {
                std::string_view key;
                if (const auto key_err = field.unescaped_key().get(key); key_err != simdjson::SUCCESS) {
                    std::cerr << "[okx parser] " << inst_id << " (" << action
                              << "): parse/format error in data[0] (" << key_err << ")\n";
                    return invalidate(book, *symbol);
                }

                if (key == "asks" || key == "bids") {
                    const bool is_ask = (key == "asks");
                    (is_ask ? seen_asks : seen_bids) = true;
                    simdjson::ondemand::array arr;
                    if (const auto err = field.value().get_array().get(arr); err != simdjson::SUCCESS) {
                        std::cerr << "[okx parser] " << inst_id << " (" << action
                                  << "): parse/format error at " << key << " (" << err << ")\n";
                        return invalidate(book, *symbol);
                    }
                    bool side_applied = false;
                    if (!apply_levels(arr, book, is_ask ? domain::OrderType::Ask : domain::OrderType::Bid,
                                      is_snapshot, side_applied)) {
                        std::cerr << "[okx parser] " << inst_id << " (" << action
                                  << "): parse/format error in " << key << " levels\n";
                        return invalidate(book, *symbol);
                    }
                    applied_any_level = applied_any_level || side_applied;
                } else if (key == "seqId") {
                    if (const auto err = field.value().get_int64().get(seq_id); err != simdjson::SUCCESS) {
                        std::cerr << "[okx parser] " << inst_id << " (" << action
                                  << "): parse/format error at seqId (" << err << ")\n";
                        return invalidate(book, *symbol);
                    }
                    has_seq_id = true;
                } else if (key == "prevSeqId") {
                    if (const auto err = field.value().get_int64().get(prev_seq_id); err != simdjson::SUCCESS) {
                        std::cerr << "[okx parser] " << inst_id << " (" << action
                                  << "): parse/format error at prevSeqId (" << err << ")\n";
                        return invalidate(book, *symbol);
                    }
                    has_prev_seq_id = true;
                } else if (key == "ts") {
                    std::string_view ts_str;
                    if (field.value().get_string().get(ts_str) == simdjson::SUCCESS) {
                        int64_t ts_val = 0;
                        const auto [ptr, ec] =
                            std::from_chars(ts_str.data(), ts_str.data() + ts_str.size(), ts_val);
                        if (ec == std::errc{} && ptr == ts_str.data() + ts_str.size() && ts_val >= 0) {
                            exchange_ts_ms = ts_val;
                        }
                    }
                } else if (key == "checksum") {
                    // Deprecated by OKX (fixed to 0); continuity is validated via seqId/prevSeqId.
                }
            }

            if (!has_seq_id) {
                std::cerr << "[okx parser] " << inst_id << " (" << action
                          << "): parse/format error at seqId (missing)\n";
                return invalidate(book, *symbol);
            }

            if (!is_snapshot) {
                if (!has_prev_seq_id) {
                    std::cerr << "[okx parser] " << inst_id << " (" << action
                              << "): parse/format error at prevSeqId (missing)\n";
                    return invalidate(book, *symbol);
                }
                // OKX no-op keepalive: prevSeqId == seqId == last_seq_id
                if (!applied_any_level && prev_seq_id == seq_id && seq_id == book.last_seq_id) {
                    return std::nullopt;
                }
                if (prev_seq_id != book.last_seq_id || seq_id <= prev_seq_id) {
                    std::cerr << "[okx parser] " << inst_id << " (" << action
                              << "): seqId gap (prev=" << prev_seq_id
                              << ", seq=" << seq_id << ", last=" << book.last_seq_id << ")\n";
                    return invalidate(book, *symbol);
                }
            } else if (!seen_asks || !seen_bids) {
                std::cerr << "[okx parser] " << inst_id << " (" << action
                          << "): parse/format error at " << (!seen_asks ? "asks" : "bids")
                          << " (missing)\n";
                return invalidate(book, *symbol);
            }

            if (book.bid_count == 0 || book.ask_count == 0 ||
                book.bids[0].price >= book.asks[0].price) {
                std::cerr << "[okx parser] " << inst_id << " (" << action
                          << "): crossed/locked or empty book (bids=" << book.bid_count
                          << ", asks=" << book.ask_count;
                if (book.bid_count > 0 && book.ask_count > 0) {
                    std::cerr << ", best_bid=" << book.bids[0].price
                              << ", best_ask=" << book.asks[0].price;
                }
                std::cerr << ")\n";
                return invalidate(book, *symbol);
            }

            book.last_seq_id = seq_id;
            book.has_snapshot = true;

            domain::OrderBookTick tick{};
            tick.exchange         = domain::ExchangeID::OKX;
            tick.symbol           = *symbol;
            tick.bid_count        = static_cast<uint8_t>(std::min<std::size_t>(book.bid_count, domain::BOOK_DEPTH));
            tick.ask_count        = static_cast<uint8_t>(std::min<std::size_t>(book.ask_count, domain::BOOK_DEPTH));
            tick.local_recv_ts_ns = local_recv_ts_ns;
            tick.exchange_ts_ms   = exchange_ts_ms;
            for (uint8_t i = 0; i < tick.bid_count; ++i) tick.bids[i] = book.bids[i];
            for (uint8_t i = 0; i < tick.ask_count; ++i) tick.asks[i] = book.asks[i];
            return tick;
        }

    private:
        static constexpr std::size_t SYMBOL_COUNT = static_cast<std::size_t>(domain::SymbolID::Count);

        struct SymbolBook {
            std::array<domain::PriceLevel, MAX_TRACKED_LEVELS> bids{};
            std::array<domain::PriceLevel, MAX_TRACKED_LEVELS> asks{};
            uint16_t bid_count{0};
            uint16_t ask_count{0};
            int64_t last_seq_id{0};
            bool has_snapshot{false};

            void clear() noexcept {
                has_snapshot = false;
                bid_count = 0;
                ask_count = 0;
                last_seq_id = 0;
            }

            void apply_level(domain::OrderType side, int64_t price, int64_t qty) noexcept {
                const bool is_bid = (side == domain::OrderType::Bid);
                auto& levels = is_bid ? bids : asks;
                uint16_t& count = is_bid ? bid_count : ask_count;

                auto begin = levels.begin();
                auto end = begin + count;
                auto it = is_bid
                    ? std::lower_bound(begin, end, price,
                                       [](const domain::PriceLevel& e, int64_t p) { return e.price > p; })
                    : std::lower_bound(begin, end, price,
                                       [](const domain::PriceLevel& e, int64_t p) { return e.price < p; });
                const auto idx = static_cast<std::size_t>(it - begin);

                if (idx < count && levels[idx].price == price) {
                    if (qty == 0) {
                        for (std::size_t i = idx; i + 1 < count; ++i) levels[i] = levels[i + 1];
                        --count;
                    } else {
                        levels[idx].qty = qty;
                    }
                    return;
                }

                if (qty == 0 || idx >= MAX_TRACKED_LEVELS) return;

                const std::size_t new_count =
                    std::min<std::size_t>(static_cast<std::size_t>(count) + 1, MAX_TRACKED_LEVELS);
                for (std::size_t i = new_count - 1; i > idx; --i) levels[i] = levels[i - 1];
                levels[idx] = domain::PriceLevel{.price = price, .qty = qty};
                count = static_cast<uint16_t>(new_count);
            }
        };

        simdjson::ondemand::parser parser_{};
        std::string padded_buf_{};
        std::vector<SymbolBook> books_;
        InvalidatedCallback on_invalidated_{};

        std::optional<domain::OrderBookTick> invalidate(SymbolBook& book, domain::SymbolID sym) {
            book.clear();
            if (on_invalidated_) on_invalidated_(sym);
            return std::nullopt;
        }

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

        [[nodiscard]] static bool apply_levels(
            simdjson::ondemand::array& arr,
            SymbolBook& book,
            domain::OrderType side,
            bool is_snapshot,
            bool& applied_any) {
            bool has_prev_price = false;
            int64_t prev_price = 0;
            applied_any = false;

            auto is_valid_unsigned_num = [](std::string_view sv) noexcept {
                return !sv.empty() && ((sv[0] >= '0' && sv[0] <= '9') || sv[0] == '.');
            };

            for (auto level_val : arr) {
                applied_any = true;
                simdjson::ondemand::array level_arr;
                if (level_val.get_array().get(level_arr) != simdjson::SUCCESS) return false;

                std::string_view price_str;
                std::string_view qty_str;
                std::size_t idx = 0;
                for (auto field : level_arr) {
                    if (idx == 0) {
                        if (field.get_string().get(price_str) != simdjson::SUCCESS) return false;
                    } else if (idx == 1) {
                        if (field.get_string().get(qty_str) != simdjson::SUCCESS) return false;
                    } else {
                        break;
                    }
                    ++idx;
                }
                if (idx < 2 || !is_valid_unsigned_num(price_str) || !is_valid_unsigned_num(qty_str)) {
                    return false;
                }

                const auto price = parse_numeric_price(price_str, side);
                const auto qty   = parse_numeric_qty(qty_str);
                if (!price || *price <= 0 || !qty || *qty < 0) return false;

                if (is_snapshot && *qty > 0) {
                    if (has_prev_price) {
                        if ((side == domain::OrderType::Ask && *price <= prev_price) ||
                            (side == domain::OrderType::Bid && *price >= prev_price)) {
                            return false;
                        }
                    }
                    has_prev_price = true;
                    prev_price = *price;
                }

                book.apply_level(side, *price, *qty);
            }
            return true;
        }
    };

    static_assert(domain::MarketDataParser<OkxBookParser>);

} // namespace adapters::exchanges
