#pragma once

#include "adapters/exchanges/book_utils.hpp"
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
#include <cstring>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <simdjson.h>
#include <span>
#include <string>
#include <string_view>
#include <system_error>
#include <type_traits>
#include <utility>
#include <vector>

namespace adapters::exchanges {

    class KrakenBookParser {
    public:
        using InvalidatedCallback = std::function<void(domain::SymbolID)>;
        using ActivityCallback = std::function<void(int64_t)>;

        static constexpr std::size_t MAX_TRACKED_LEVELS = 128;
        static constexpr std::size_t KRAKEN_CHECKSUM_DEPTH = 10;

        static_assert(MAX_TRACKED_LEVELS <= std::numeric_limits<uint8_t>::max(),
                      "MAX_TRACKED_LEVELS must fit in uint8_t");

        explicit KrakenBookParser(
            InvalidatedCallback on_invalidated = {},
            std::size_t subscribed_depth = domain::BOOK_DEPTH,
            ActivityCallback on_activity = {})
            : books_(SYMBOL_COUNT)
            , emit_scratch_(std::make_unique<EmitScratch>())
            , on_invalidated_(std::move(on_invalidated))
            , on_activity_(std::move(on_activity))
            , subscribed_depth_(std::clamp<std::size_t>(subscribed_depth, 1, MAX_TRACKED_LEVELS)) {
            padded_buf_.reserve(16384 + simdjson::SIMDJSON_PADDING);
        }

        // Invalidate all local books on disconnect so stale deltas are ignored until fresh snapshots
        void reset() noexcept {
            for (auto& book : books_) book.clear();
        }

        [[nodiscard]] const ParserStats& stats() const noexcept {
            return stats_;
        }

        struct ChecksumToken {
            std::array<char, 32> chars{};
            uint8_t len{0};

            [[nodiscard]] constexpr std::string_view view() const noexcept {
                return std::string_view{chars.data(), len};
            }
        };

        [[nodiscard]] static constexpr uint32_t crc32_update(
            uint32_t crc, std::string_view data) noexcept {
            return adapters::exchanges::crc32_update(crc, data);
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
                if (exp_sv[0] == '+') {
                    exp_sv.remove_prefix(1);
                    if (exp_sv.empty() || exp_sv[0] < '0' || exp_sv[0] > '9') return std::nullopt;
                }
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

        [[nodiscard]] std::optional<domain::OrderBookTick> parse(
            std::string_view raw_json, int64_t local_recv_ts_ns) {
            const auto view = parse_view(raw_json, local_recv_ts_ns);
            if (!view) return std::nullopt;
            return book_utils::materialize_tick(*view);
        }

        // Safe fallback for unpadded views (e.g., unit tests); copies into padded_buf_.
        [[nodiscard]] std::optional<domain::OrderBookView> parse_view(
            std::string_view raw_json, int64_t local_recv_ts_ns) {
            fill_padded_buffer(padded_buf_, raw_json, simdjson::SIMDJSON_PADDING);
            const simdjson::padded_string_view view(
                padded_buf_.data(), raw_json.size(), padded_buf_.size());
            return parse_view(view, local_recv_ts_ns);
        }

        // Zero-copy hot-path parse: caller guarantees at least simdjson::SIMDJSON_PADDING
        // readable bytes past raw_json.size(). Returned spans point into SymbolBook
        // (or emit_scratch_ when sub-1e-8 dust levels are filtered out) and remain valid
        // until the next parse()/parse_view()/reset() call on this parser.
        [[nodiscard]] std::optional<domain::OrderBookView> parse_view(
            simdjson::padded_string_view raw_json, int64_t local_recv_ts_ns) {
            simdjson::ondemand::document doc;
            simdjson::ondemand::object root;
            if (parser_.iterate(raw_json).get(doc) != simdjson::SUCCESS ||
                doc.get_object().get(root) != simdjson::SUCCESS) {
                return std::nullopt;
            }

            // Hot path: check "channel" first (present on book updates and heartbeats)
            std::string_view channel;
            const auto ch_err = root["channel"].get_string().get(channel);
            if (ch_err == simdjson::NO_SUCH_FIELD) {
                if (handle_method_response(root) && on_activity_) {
                    on_activity_(local_recv_ts_ns);
                }
                return std::nullopt;
            }
            if (ch_err != simdjson::SUCCESS) return std::nullopt;
            if (channel == "heartbeat") {
                if (on_activity_) on_activity_(local_recv_ts_ns);
                return std::nullopt;
            }
            if (channel != "book") return std::nullopt;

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

            ParsedBookMeta meta{};
            if (!parse_book_fields(book_obj, book, meta)) {
                ++stats_.parse_errors;
                return invalidate(book, *symbol);
            }

            // Truncate maintained sides to subscribed depth (decoupled from domain::BOOK_DEPTH)
            book.bid_count = static_cast<uint8_t>(std::min<std::size_t>(book.bid_count, subscribed_depth_));
            book.ask_count = static_cast<uint8_t>(std::min<std::size_t>(book.ask_count, subscribed_depth_));

            if (!validate_book_and_checksum(book, meta.has_checksum, meta.expected_crc)) {
                return invalidate(book, *symbol);
            }

            book.has_snapshot = true;

            // Valid delta touching only levels beyond BOOK_DEPTH (or empty delta):
            // CRC32 and L0 integrity were verified above, so refresh liveness without
            // emitting a redundant tick to the engine.
            if (!is_snapshot && !meta.touched_top_depth) {
                if (meta.applied_any_level) {
                    ++stats_.deep_updates_skipped;
                }
                if (on_activity_) on_activity_(local_recv_ts_ns);
                return std::nullopt;
            }

            return emit_view(book, *symbol, local_recv_ts_ns, meta.exchange_ts_ms);
        }

    private:
        static constexpr std::size_t SYMBOL_COUNT = static_cast<std::size_t>(domain::SymbolID::Count);

        struct ParsedBookMeta {
            bool has_checksum{false};
            bool applied_any_level{false};
            bool touched_top_depth{false};
            uint64_t expected_crc{0};
            int64_t exchange_ts_ms{0};
        };

        struct ChecksumPair {
            ChecksumToken price_tok{};
            ChecksumToken qty_tok{};
        };

        static_assert(std::is_trivially_copyable_v<domain::PriceLevel>,
                      "PriceLevel must be trivially copyable for memmove");
        static_assert(std::is_trivially_copyable_v<ChecksumPair>,
                      "ChecksumPair must be trivially copyable for memmove");

        // SoA layout keeps std::lower_bound over compact 16-byte PriceLevels separate from
        // checksum tokens (66 bytes/entry).
        struct SymbolBook {
            std::array<domain::PriceLevel, MAX_TRACKED_LEVELS> bids{};
            std::array<domain::PriceLevel, MAX_TRACKED_LEVELS> asks{};
            std::array<ChecksumPair, MAX_TRACKED_LEVELS> bid_tokens{};
            std::array<ChecksumPair, MAX_TRACKED_LEVELS> ask_tokens{};
            uint8_t bid_count{0};
            uint8_t ask_count{0};
            bool has_snapshot{false};

            void clear() noexcept {
                has_snapshot = false;
                bid_count = 0;
                ask_count = 0;
            }

            // Returns true if the mutation changed any level within domain::BOOK_DEPTH.
            [[nodiscard]] bool apply_level(domain::OrderType side,
                                           int64_t price,
                                           int64_t qty,
                                           const ChecksumToken& price_tok,
                                           const ChecksumToken& qty_tok,
                                           bool is_delete) noexcept {
                const bool is_bid = (side == domain::OrderType::Bid);
                auto& levels = is_bid ? bids : asks;
                auto& tokens = is_bid ? bid_tokens : ask_tokens;
                uint8_t& count = is_bid ? bid_count : ask_count;

                const std::size_t idx =
                    book_utils::find_level_index(levels.data(), count, side, price);

                if (idx < count && levels[idx].price == price) {
                    if (is_delete) {
                        book_utils::erase_at(levels.data(), count, idx);
                        book_utils::erase_at(tokens.data(), count, idx);
                        --count;
                    } else {
                        levels[idx].qty = qty;
                        tokens[idx] = ChecksumPair{price_tok, qty_tok};
                    }
                    return idx < domain::BOOK_DEPTH;
                }

                if (is_delete || idx >= MAX_TRACKED_LEVELS) return false;

                const std::size_t new_count =
                    std::min<std::size_t>(static_cast<std::size_t>(count) + 1, MAX_TRACKED_LEVELS);
                book_utils::insert_at(levels.data(), new_count, idx, domain::PriceLevel{price, qty});
                book_utils::insert_at(tokens.data(), new_count, idx, ChecksumPair{price_tok, qty_tok});
                count = static_cast<uint8_t>(new_count);
                return idx < domain::BOOK_DEPTH;
            }

            [[nodiscard]] constexpr uint32_t compute_checksum() const noexcept {
                uint32_t crc = 0xFFFFFFFFU;
                auto feed = [&](const auto& tokens, uint8_t count) {
                    const std::size_t n = std::min<std::size_t>(count, KRAKEN_CHECKSUM_DEPTH);
                    for (std::size_t i = 0; i < n; ++i) {
                        crc = crc32_update(crc, tokens[i].price_tok.view());
                        crc = crc32_update(crc, tokens[i].qty_tok.view());
                    }
                };
                feed(ask_tokens, ask_count);
                feed(bid_tokens, bid_count);
                return crc ^ 0xFFFFFFFFU;
            }
        };

        struct EmitScratch {
            std::array<domain::PriceLevel, domain::BOOK_DEPTH> bids{};
            std::array<domain::PriceLevel, domain::BOOK_DEPTH> asks{};
        };

        simdjson::ondemand::parser parser_{};
        std::string padded_buf_{};
        std::vector<SymbolBook> books_;
        std::unique_ptr<EmitScratch> emit_scratch_;
        InvalidatedCallback on_invalidated_{};
        ActivityCallback on_activity_{};
        std::size_t subscribed_depth_{domain::BOOK_DEPTH};
        ParserStats stats_{};

        std::optional<domain::OrderBookView> invalidate(SymbolBook& book, domain::SymbolID sym) {
            book.clear();
            if (on_invalidated_) on_invalidated_(sym);
            return std::nullopt;
        }

        [[nodiscard]] static bool parse_book_fields(
            simdjson::ondemand::object& book_obj,
            SymbolBook& book,
            ParsedBookMeta& meta) {
            // Single-pass scan over book_obj avoids wrap-around rescans when "timestamp",
            // "bids", or "asks" is omitted or fields arrive out of order.
            bool has_fields = false;
            if (book_obj.reset().get(has_fields) != simdjson::SUCCESS) {
                return false;
            }

            for (auto field : book_obj) {
                std::string_view key;
                if (field.unescaped_key().get(key) != simdjson::SUCCESS) {
                    return false;
                }

                if (key == "bids" || key == "asks") {
                    const domain::OrderType side =
                        (key == "bids") ? domain::OrderType::Bid : domain::OrderType::Ask;
                    simdjson::ondemand::array arr;
                    if (field.value().get_array().get(arr) != simdjson::SUCCESS) {
                        return false;
                    }
                    bool side_applied = false;
                    bool side_touched_top = false;
                    if (!apply_levels(arr, book, side, side_applied, side_touched_top)) {
                        return false;
                    }
                    meta.applied_any_level = meta.applied_any_level || side_applied;
                    meta.touched_top_depth = meta.touched_top_depth || side_touched_top;
                } else if (key == "checksum") {
                    const auto crc_err = field.value().get_uint64().get(meta.expected_crc);
                    if (crc_err != simdjson::SUCCESS ||
                        meta.expected_crc > std::numeric_limits<uint32_t>::max()) {
                        return false;
                    }
                    meta.has_checksum = true;
                } else if (key == "timestamp") {
                    std::string_view ts_str;
                    if (field.value().get_string().get(ts_str) != simdjson::SUCCESS) {
                        return false;
                    }
                    const auto parsed_ts = parse_iso8601_ms(ts_str);
                    if (!parsed_ts) {
                        return false;
                    }
                    meta.exchange_ts_ms = *parsed_ts;
                }
            }
            return true;
        }

        [[nodiscard]] bool validate_book_and_checksum(
            const SymbolBook& book,
            bool has_checksum,
            uint64_t expected_crc) noexcept {
            if (book.bid_count == 0 || book.ask_count == 0 ||
                book.bids[0].price >= book.asks[0].price) {
                ++stats_.integrity_errors;
                return false;
            }

            // Verify Kraken WS v2 IEEE CRC32 checksum over top 10 asks then top 10 bids
            if (!has_checksum) {
                ++stats_.checksum_mismatches;
                return false;
            }
            const uint32_t computed_crc = book.compute_checksum();
            if (computed_crc != static_cast<uint32_t>(expected_crc)) {
                ++stats_.checksum_mismatches;
                return false;
            }
            return true;
        }

        // Keep local CRC32-verified book synchronized (has_snapshot remains true; do not
        // fire on_invalidated_). Still emit a view even if all levels on a side floored
        // to zero (sub-1e-8 dust) so ArbitrageEngine::on_tick fails closed (slot.valid = false)
        // instead of retaining stale pre-dust liquidity.
        [[nodiscard]] std::optional<domain::OrderBookView> emit_view(
            const SymbolBook& book,
            domain::SymbolID sym,
            int64_t local_recv_ts_ns,
            int64_t exchange_ts_ms) noexcept {
            auto build_side = [](const auto& src, uint8_t count,
                                 std::array<domain::PriceLevel, domain::BOOK_DEPTH>& scratch) noexcept
                -> std::span<const domain::PriceLevel> {
                const std::size_t limit = std::min<std::size_t>(count, domain::BOOK_DEPTH);
                bool has_zero = false;
                for (std::size_t i = 0; i < limit; ++i) {
                    if (src[i].qty <= 0) {
                        has_zero = true;
                        break;
                    }
                }
                if (!has_zero) {
                    return std::span<const domain::PriceLevel>{src.data(), limit};
                }
                std::size_t out_n = 0;
                for (std::size_t i = 0; i < limit; ++i) {
                    if (src[i].qty > 0) {
                        scratch[out_n++] = src[i];
                    }
                }
                return std::span<const domain::PriceLevel>{scratch.data(), out_n};
            };

            return domain::OrderBookView{
                domain::ExchangeID::Kraken,
                sym,
                local_recv_ts_ns,
                exchange_ts_ms,
                build_side(book.bids, book.bid_count, emit_scratch_->bids),
                build_side(book.asks, book.ask_count, emit_scratch_->asks)
            };
        }

        // Returns true if the frame is a non-failed "method": "pong" response.
        bool handle_method_response(simdjson::ondemand::object& root) {
            bool has_fields = false;
            if (root.reset().get(has_fields) != simdjson::SUCCESS || !has_fields) return false;

            bool is_failed = false;
            bool is_pong = false;
            for (auto field : root) {
                std::string_view key;
                if (field.unescaped_key().get(key) != simdjson::SUCCESS) return false;
                if (key == "method") {
                    std::string_view m;
                    if (field.value().get_string().get(m) == simdjson::SUCCESS) {
                        is_pong = (m == "pong");
                    }
                } else if (key == "success") {
                    bool ok = true;
                    if (field.value().get_bool().get(ok) == simdjson::SUCCESS && !ok) is_failed = true;
                }
            }
            if (is_failed) {
                ++stats_.exchange_errors;
                return false;
            }
            return is_pong;
        }

        [[nodiscard]] static bool apply_levels(
            simdjson::ondemand::array& arr,
            SymbolBook& book,
            domain::OrderType side,
            bool& applied_any,
            bool& touched_top_depth) {
            auto read_num_token = [](auto& f, std::string_view& out) {
                simdjson::ondemand::json_type t;
                return f.value().type().get(t) == simdjson::SUCCESS &&
                       t == simdjson::ondemand::json_type::number &&
                       f.value().raw_json_token().get(out) == simdjson::SUCCESS;
            };

            applied_any = false;
            touched_top_depth = false;

            for (auto elem : arr) {
                applied_any = true;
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
                if (book.apply_level(side, *price, *qty, *price_tok, *qty_tok, is_delete)) {
                    touched_top_depth = true;
                }
            }
            return true;
        }
    };

    static_assert(domain::MarketDataParser<KrakenBookParser>);

} // namespace adapters::exchanges
