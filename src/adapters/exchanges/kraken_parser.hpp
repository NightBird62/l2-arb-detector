#pragma once

#include "adapters/exchanges/crc32.hpp"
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

    class KrakenBookParser {
    public:
        using InvalidatedCallback = std::function<void(domain::SymbolID)>;

        static constexpr std::size_t MAX_TRACKED_LEVELS = 128;
        static constexpr std::size_t KRAKEN_CHECKSUM_DEPTH = 10;

        static_assert(MAX_TRACKED_LEVELS <= std::numeric_limits<uint8_t>::max(),
                      "MAX_TRACKED_LEVELS must fit in uint8_t");

        explicit KrakenBookParser(
            InvalidatedCallback on_invalidated = {},
            std::size_t subscribed_depth = domain::BOOK_DEPTH)
            : books_(SYMBOL_COUNT)
            , on_invalidated_(std::move(on_invalidated))
            , subscribed_depth_(std::clamp<std::size_t>(subscribed_depth, 1, MAX_TRACKED_LEVELS)) {
            padded_buf_.reserve(16384 + simdjson::SIMDJSON_PADDING);
        }

        // Invalidate all local books on disconnect so stale deltas are ignored until fresh snapshots
        void reset() noexcept {
            for (auto& book : books_) book.clear();
        }

        [[nodiscard]] static constexpr uint32_t crc32_update(
            uint32_t crc, std::string_view data) noexcept {
            return adapters::exchanges::crc32_update(crc, data);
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

            // Hot path: check "channel" first (present on book updates and heartbeats)
            std::string_view channel;
            const auto ch_err = root["channel"].get_string().get(channel);
            if (ch_err == simdjson::NO_SUCH_FIELD) {
                log_failed_method(root);
                return std::nullopt;
            }
            if (ch_err != simdjson::SUCCESS || channel != "book") return std::nullopt;

            std::string_view msg_type;
            if (root["type"].get_string().get(msg_type) != simdjson::SUCCESS) return std::nullopt;
            const bool is_snapshot = (msg_type == "snapshot");
            if (!is_snapshot && msg_type != "update") return std::nullopt;

            simdjson::ondemand::array data_arr;
            if (root["data"].get_array().get(data_arr) != simdjson::SUCCESS) return std::nullopt;

            simdjson::ondemand::object book_obj;
            bool has_entry = false;
            for (auto elem : data_arr) {
                has_entry = (elem.get_object().get(book_obj) == simdjson::SUCCESS);
                break;
            }
            if (!has_entry) return std::nullopt;

            std::string_view sym_str;
            if (book_obj["symbol"].get_string().get(sym_str) != simdjson::SUCCESS) return std::nullopt;
            const auto symbol = parse_symbol(sym_str, &SymbolNames::slash);
            if (!symbol) return std::nullopt;

            auto& book = books_[static_cast<std::size_t>(*symbol)];
            if (is_snapshot) {
                book.clear();
            } else if (!book.has_snapshot) {
                return std::nullopt;
            }

            auto apply_side = [&](const char* key, domain::OrderType side) {
                simdjson::ondemand::array arr;
                const auto err = book_obj[key].get_array().get(arr);
                if (err == simdjson::NO_SUCH_FIELD) return true;
                if (err != simdjson::SUCCESS) {
                    std::cerr << "[kraken parser] " << sym_str << " (" << msg_type
                              << "): parse/format error at " << key << " (" << err << ")\n";
                    return false;
                }
                if (!apply_levels(arr, book, side)) {
                    std::cerr << "[kraken parser] " << sym_str << " (" << msg_type
                              << "): parse/format error in " << key << " levels\n";
                    return false;
                }
                return true;
            };
            if (!apply_side("bids", domain::OrderType::Bid) ||
                !apply_side("asks", domain::OrderType::Ask)) {
                return invalidate(book, *symbol);
            }

            // Truncate maintained sides to subscribed depth (decoupled from domain::BOOK_DEPTH)
            book.bid_count = static_cast<uint8_t>(std::min<std::size_t>(book.bid_count, subscribed_depth_));
            book.ask_count = static_cast<uint8_t>(std::min<std::size_t>(book.ask_count, subscribed_depth_));

            if (book.bid_count == 0 || book.ask_count == 0 ||
                book.bids[0].level.price >= book.asks[0].level.price) {
                std::cerr << "[kraken parser] " << sym_str << " (" << msg_type
                          << "): crossed/locked or empty book (bids="
                          << static_cast<unsigned>(book.bid_count)
                          << ", asks=" << static_cast<unsigned>(book.ask_count);
                if (book.bid_count > 0 && book.ask_count > 0) {
                    std::cerr << ", best_bid=" << book.bids[0].level.price
                              << ", best_ask=" << book.asks[0].level.price;
                }
                std::cerr << ")\n";
                return invalidate(book, *symbol);
            }

            // Verify Kraken WS v2 IEEE CRC32 checksum over top 10 asks then top 10 bids
            uint64_t expected_crc = 0;
            const auto crc_err = book_obj["checksum"].get_uint64().get(expected_crc);
            if (crc_err != simdjson::SUCCESS || expected_crc > std::numeric_limits<uint32_t>::max()) {
                std::cerr << "[kraken parser] " << sym_str << " (" << msg_type
                          << "): invalid/missing checksum (" << crc_err << ")\n";
                return invalidate(book, *symbol);
            }
            const uint32_t computed_crc = book.compute_checksum();
            if (computed_crc != static_cast<uint32_t>(expected_crc)) {
                std::cerr << "[kraken parser] " << sym_str << " (" << msg_type
                          << "): checksum mismatch (expected=" << expected_crc
                          << ", computed=" << computed_crc << ")\n";
                return invalidate(book, *symbol);
            }

            int64_t exchange_ts_ms = 0;
            std::string_view ts_str;
            const auto ts_err = book_obj["timestamp"].get_string().get(ts_str);
            if (ts_err == simdjson::SUCCESS) {
                const auto parsed_ts = parse_iso8601_ms(ts_str);
                if (!parsed_ts) {
                    std::cerr << "[kraken parser] " << sym_str << " (" << msg_type
                              << "): invalid RFC3339 timestamp (" << ts_str << ")\n";
                    return invalidate(book, *symbol);
                }
                exchange_ts_ms = *parsed_ts;
            } else if (ts_err != simdjson::NO_SUCH_FIELD) {
                std::cerr << "[kraken parser] " << sym_str << " (" << msg_type
                          << "): parse/format error at timestamp (" << ts_err << ")\n";
                return invalidate(book, *symbol);
            }

            book.has_snapshot = true;

            domain::OrderBookTick tick{};
            tick.exchange         = domain::ExchangeID::Kraken;
            tick.symbol           = *symbol;
            tick.local_recv_ts_ns = local_recv_ts_ns;
            tick.exchange_ts_ms   = exchange_ts_ms;
            for (uint8_t i = 0; i < book.bid_count && tick.bid_count < domain::BOOK_DEPTH; ++i) {
                if (book.bids[i].level.qty > 0) {
                    tick.bids[tick.bid_count++] = book.bids[i].level;
                }
            }
            for (uint8_t i = 0; i < book.ask_count && tick.ask_count < domain::BOOK_DEPTH; ++i) {
                if (book.asks[i].level.qty > 0) {
                    tick.asks[tick.ask_count++] = book.asks[i].level;
                }
            }
            if (tick.bid_count == 0 || tick.ask_count == 0) {
                return std::nullopt;
            }
            return tick;
        }

    private:
        static constexpr std::size_t SYMBOL_COUNT = static_cast<std::size_t>(domain::SymbolID::Count);

        struct ChecksumToken {
            std::array<char, 32> chars{};
            uint8_t len{0};

            [[nodiscard]] constexpr std::string_view view() const noexcept {
                return std::string_view{chars.data(), len};
            }
        };

        struct BookEntry {
            domain::PriceLevel level{};
            ChecksumToken price_tok{};
            ChecksumToken qty_tok{};
        };

        struct SymbolBook {
            std::array<BookEntry, MAX_TRACKED_LEVELS> bids{};
            std::array<BookEntry, MAX_TRACKED_LEVELS> asks{};
            uint8_t bid_count{0};
            uint8_t ask_count{0};
            bool has_snapshot{false};

            void clear() noexcept {
                has_snapshot = false;
                bid_count = 0;
                ask_count = 0;
            }

            void apply_level(domain::OrderType side,
                             int64_t price,
                             int64_t qty,
                             const ChecksumToken& price_tok,
                             const ChecksumToken& qty_tok,
                             bool is_delete) noexcept {
                const bool is_bid = (side == domain::OrderType::Bid);
                auto& levels = is_bid ? bids : asks;
                uint8_t& count = is_bid ? bid_count : ask_count;

                auto begin = levels.begin();
                auto end = begin + count;
                auto it = is_bid
                    ? std::lower_bound(begin, end, price,
                                       [](const BookEntry& e, int64_t p) { return e.level.price > p; })
                    : std::lower_bound(begin, end, price,
                                       [](const BookEntry& e, int64_t p) { return e.level.price < p; });
                const auto idx = static_cast<std::size_t>(it - begin);

                if (idx < count && levels[idx].level.price == price) {
                    if (is_delete) {
                        for (std::size_t i = idx; i + 1 < count; ++i) levels[i] = levels[i + 1];
                        --count;
                    } else {
                        levels[idx].level.qty = qty;
                        levels[idx].price_tok = price_tok;
                        levels[idx].qty_tok   = qty_tok;
                    }
                    return;
                }

                if (is_delete || idx >= MAX_TRACKED_LEVELS) return;

                const std::size_t new_count =
                    std::min<std::size_t>(static_cast<std::size_t>(count) + 1, MAX_TRACKED_LEVELS);
                for (std::size_t i = new_count - 1; i > idx; --i) levels[i] = levels[i - 1];
                levels[idx] = {domain::PriceLevel{price, qty}, price_tok, qty_tok};
                count = static_cast<uint8_t>(new_count);
            }

            [[nodiscard]] constexpr uint32_t compute_checksum() const noexcept {
                uint32_t crc = 0xFFFFFFFFU;
                auto feed = [&](const auto& side, uint8_t count) {
                    const std::size_t n = std::min<std::size_t>(count, KRAKEN_CHECKSUM_DEPTH);
                    for (std::size_t i = 0; i < n; ++i) {
                        crc = crc32_update(crc, side[i].price_tok.view());
                        crc = crc32_update(crc, side[i].qty_tok.view());
                    }
                };
                feed(asks, ask_count);
                feed(bids, bid_count);
                return crc ^ 0xFFFFFFFFU;
            }
        };

        simdjson::ondemand::parser parser_{};
        std::string padded_buf_{};
        std::vector<SymbolBook> books_;
        InvalidatedCallback on_invalidated_{};
        std::size_t subscribed_depth_{domain::BOOK_DEPTH};

        std::optional<domain::OrderBookTick> invalidate(SymbolBook& book, domain::SymbolID sym) {
            book.clear();
            if (on_invalidated_) on_invalidated_(sym);
            return std::nullopt;
        }

        static void log_failed_method(simdjson::ondemand::object& root) {
            bool has_fields = false;
            if (root.reset().get(has_fields) != simdjson::SUCCESS || !has_fields) return;

            bool is_failed = false;
            std::string_view method = "unknown";
            std::string_view error_msg = "no message";
            for (auto field : root) {
                std::string_view key;
                if (field.unescaped_key().get(key) != simdjson::SUCCESS) return;
                if (key == "method") {
                    std::string_view m;
                    if (field.value().get_string().get(m) == simdjson::SUCCESS) method = m;
                } else if (key == "success") {
                    bool ok = true;
                    if (field.value().get_bool().get(ok) == simdjson::SUCCESS && !ok) is_failed = true;
                } else if (key == "error") {
                    std::string_view err;
                    if (field.value().get_string().get(err) == simdjson::SUCCESS) error_msg = err;
                }
            }
            if (is_failed) {
                std::cerr << "[kraken parser] request error (method=" << method
                          << "): " << error_msg << '\n';
            }
        }

        // Kraken WS v2 checksum token normalization: expand scientific notation, remove '.', strip leading '0's.
        [[nodiscard]] static constexpr std::optional<ChecksumToken> format_checksum_token(
            std::string_view num_tok) noexcept {
            if (num_tok.empty()) return std::nullopt;

            std::string_view mantissa = num_tok;
            int exp_val = 0;
            if (const std::size_t exp_pos = num_tok.find_first_of("eE"); exp_pos != std::string_view::npos) {
                mantissa = num_tok.substr(0, exp_pos);
                std::string_view exp_sv = num_tok.substr(exp_pos + 1);
                if (exp_sv.empty()) return std::nullopt;
                if (exp_sv[0] == '+') exp_sv.remove_prefix(1);
                const auto [ptr, ec] = std::from_chars(exp_sv.data(), exp_sv.data() + exp_sv.size(), exp_val);
                if (ec != std::errc{} || ptr != exp_sv.data() + exp_sv.size() || exp_val < -32 || exp_val > 32) {
                    return std::nullopt;
                }
            }

            std::array<char, 64> digits{};
            int digit_count = 0;
            int dot_pos = -1;
            for (const char c : mantissa) {
                if (c == '.') {
                    if (dot_pos != -1) return std::nullopt;
                    dot_pos = digit_count;
                    continue;
                }
                if (c < '0' || c > '9' || digit_count >= static_cast<int>(digits.size())) return std::nullopt;
                digits[static_cast<std::size_t>(digit_count++)] = c;
            }
            if (digit_count == 0) return std::nullopt;
            if (dot_pos == -1) dot_pos = digit_count;

            const int extra_zeros = std::max(0, (dot_pos + exp_val) - digit_count);
            int first_nonzero = 0;
            while (first_nonzero < digit_count && digits[static_cast<std::size_t>(first_nonzero)] == '0') {
                ++first_nonzero;
            }

            ChecksumToken out{};
            if (first_nonzero == digit_count) {
                out.chars[0] = '0';
                out.len = 1;
                return out;
            }

            const std::size_t total_len =
                static_cast<std::size_t>(digit_count - first_nonzero) + static_cast<std::size_t>(extra_zeros);
            if (total_len > out.chars.size()) return std::nullopt;

            for (int i = first_nonzero; i < digit_count; ++i) {
                out.chars[out.len++] = digits[static_cast<std::size_t>(i)];
            }
            for (int z = 0; z < extra_zeros; ++z) out.chars[out.len++] = '0';
            return out;
        }

        [[nodiscard]] static bool apply_levels(
            simdjson::ondemand::array& arr, SymbolBook& book, domain::OrderType side) {
            auto read_num_token = [](auto& f, std::string_view& out) {
                simdjson::ondemand::json_type t;
                return f.value().type().get(t) == simdjson::SUCCESS &&
                       t == simdjson::ondemand::json_type::number &&
                       f.value().raw_json_token().get(out) == simdjson::SUCCESS;
            };

            for (auto elem : arr) {
                simdjson::ondemand::object lvl_obj;
                if (elem.get_object().get(lvl_obj) != simdjson::SUCCESS) return false;

                std::string_view raw_price;
                std::string_view raw_qty;
                for (auto field : lvl_obj) {
                    std::string_view key;
                    if (field.unescaped_key().get(key) != simdjson::SUCCESS) return false;
                    if (key == "price" && !read_num_token(field, raw_price)) return false;
                    if (key == "qty" && !read_num_token(field, raw_qty)) return false;
                }

                const std::string_view price_sv = trim_json_number(raw_price);
                const std::string_view qty_sv   = trim_json_number(raw_qty);
                const auto price     = parse_numeric_price(price_sv, side);
                const auto qty       = parse_numeric_qty(qty_sv);
                const auto price_tok = format_checksum_token(price_sv);
                const auto qty_tok   = format_checksum_token(qty_sv);
                if (!price || !qty || !price_tok || !qty_tok || *price <= 0 || *qty < 0) return false;

                const bool is_delete = is_literal_zero_token(qty_sv);
                book.apply_level(side, *price, *qty, *price_tok, *qty_tok, is_delete);
            }
            return true;
        }
    };

    static_assert(domain::MarketDataParser<KrakenBookParser>);

} // namespace adapters::exchanges
