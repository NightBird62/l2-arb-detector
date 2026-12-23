#pragma once

#include "adapters/exchanges/book_utils.hpp"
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

    // Stateful OKX WS v5 "books" (400-level) parser.
    // Note: OKX deprecated the "checksum" field (now fixed to 0) and uses seqId/prevSeqId for continuity.
    class OkxBookParser {
    public:
        using InvalidatedCallback = std::function<void(domain::SymbolID)>;
        using ActivityCallback = std::function<void(int64_t)>;

        static constexpr std::size_t OKX_BOOK_DEPTH = 400;
        static constexpr std::size_t MAX_TRACKED_LEVELS = 512;

        static_assert(MAX_TRACKED_LEVELS >= OKX_BOOK_DEPTH,
                      "MAX_TRACKED_LEVELS must hold a full 400-level OKX book");
        static_assert(MAX_TRACKED_LEVELS <= std::numeric_limits<uint16_t>::max(),
                      "MAX_TRACKED_LEVELS must fit in uint16_t");

        explicit OkxBookParser(InvalidatedCallback on_invalidated = {},
                               ActivityCallback on_activity = {})
            : books_(SYMBOL_COUNT)
            , on_invalidated_(std::move(on_invalidated))
            , on_activity_(std::move(on_activity)) {
            padded_buf_.reserve(65536 + simdjson::SIMDJSON_PADDING);
        }

        // Invalidate all local books on disconnect so stale deltas are ignored until fresh snapshots
        void reset() noexcept {
            for (auto& book : books_) book.clear();
        }

        [[nodiscard]] const ParserStats& stats() const noexcept {
            return stats_;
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
        // readable bytes past raw_json.size(). Returned spans point directly into SymbolBook
        // and remain valid until the next parse()/parse_view()/reset() call on this parser.
        [[nodiscard]] std::optional<domain::OrderBookView> parse_view(
            simdjson::padded_string_view raw_json, int64_t local_recv_ts_ns) {
            simdjson::ondemand::document doc;
            simdjson::ondemand::object root;
            if (parser_.iterate(raw_json).get(doc) != simdjson::SUCCESS ||
                doc.get_object().get(root) != simdjson::SUCCESS) {
                return std::nullopt;
            }

            // Hot path: look up "arg" first to avoid wrap-around scans on market ticks
            simdjson::ondemand::object arg_obj;
            const auto arg_err = root["arg"].get_object().get(arg_obj);
            if (arg_err == simdjson::NO_SUCH_FIELD) {
                handle_error_event(root);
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
            if (root["data"].get_array().get(data_arr) != simdjson::SUCCESS) {
                ++stats_.parse_errors;
                return invalidate(book, *symbol);
            }

            simdjson::ondemand::object book_obj;
            bool has_entry = false;
            for (auto elem : data_arr) {
                has_entry = (elem.get_object().get(book_obj) == simdjson::SUCCESS);
                break;
            }
            if (!has_entry) {
                ++stats_.parse_errors;
                return invalidate(book, *symbol);
            }

            if (is_snapshot) book.clear();

            ParsedBookMeta meta{};
            if (!parse_book_fields(book_obj, book, is_snapshot, meta)) {
                ++stats_.parse_errors;
                return invalidate(book, *symbol);
            }

            if (!meta.has_seq_id) {
                ++stats_.parse_errors;
                return invalidate(book, *symbol);
            }

            if (!is_snapshot) {
                if (!meta.has_prev_seq_id) {
                    ++stats_.parse_errors;
                    return invalidate(book, *symbol);
                }
                // OKX no-op keepalive: prevSeqId == seqId == last_seq_id
                if (!meta.applied_any_level &&
                    meta.prev_seq_id == meta.seq_id &&
                    meta.seq_id == book.last_seq_id) {
                    if (on_activity_) on_activity_(local_recv_ts_ns);
                    return std::nullopt;
                }
                if (meta.prev_seq_id != book.last_seq_id || meta.seq_id <= meta.prev_seq_id) {
                    ++stats_.sequence_gaps;
                    return invalidate(book, *symbol);
                }
            } else if (!meta.seen_asks || !meta.seen_bids) {
                ++stats_.parse_errors;
                return invalidate(book, *symbol);
            }

            if (!validate_book_integrity(book)) {
                ++stats_.integrity_errors;
                return invalidate(book, *symbol);
            }

            book.last_seq_id = meta.seq_id;
            book.has_snapshot = true;

            // Valid delta touching only levels beyond BOOK_DEPTH: advance seqId and refresh
            // liveness without emitting a redundant tick to the engine.
            if (!is_snapshot && !meta.touched_top_depth) {
                ++stats_.deep_updates_skipped;
                if (on_activity_) on_activity_(local_recv_ts_ns);
                return std::nullopt;
            }

            return emit_view(book, *symbol, local_recv_ts_ns, meta.exchange_ts_ms);
        }

    private:
        static constexpr std::size_t SYMBOL_COUNT = static_cast<std::size_t>(domain::SymbolID::Count);

        static_assert(std::is_trivially_copyable_v<domain::PriceLevel>,
                      "PriceLevel must be trivially copyable for memmove");

        struct ParsedBookMeta {
            bool has_seq_id{false};
            int64_t seq_id{0};
            bool has_prev_seq_id{false};
            int64_t prev_seq_id{-1};
            bool seen_asks{false};
            bool seen_bids{false};
            bool applied_any_level{false};
            bool touched_top_depth{false};
            int64_t exchange_ts_ms{0};
        };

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

            // Returns true if the mutation changed any level within domain::BOOK_DEPTH.
            [[nodiscard]] bool apply_level(domain::OrderType side, int64_t price, int64_t qty) noexcept {
                const bool is_bid = (side == domain::OrderType::Bid);
                auto& levels = is_bid ? bids : asks;
                uint16_t& count = is_bid ? bid_count : ask_count;

                const std::size_t idx =
                    book_utils::find_level_index(levels.data(), count, side, price);

                if (idx < count && levels[idx].price == price) {
                    if (qty == 0) {
                        book_utils::erase_at(levels.data(), count, idx);
                        --count;
                    } else {
                        levels[idx].qty = qty;
                    }
                    return idx < domain::BOOK_DEPTH;
                }

                if (qty == 0 || idx >= MAX_TRACKED_LEVELS) return false;

                const std::size_t new_count =
                    std::min<std::size_t>(static_cast<std::size_t>(count) + 1, MAX_TRACKED_LEVELS);
                book_utils::insert_at(levels.data(), new_count, idx, domain::PriceLevel{price, qty});
                count = static_cast<uint16_t>(new_count);
                return idx < domain::BOOK_DEPTH;
            }
        };

        simdjson::ondemand::parser parser_{};
        std::string padded_buf_{};
        std::vector<SymbolBook> books_;
        InvalidatedCallback on_invalidated_{};
        ActivityCallback on_activity_{};
        ParserStats stats_{};

        std::optional<domain::OrderBookView> invalidate(SymbolBook& book, domain::SymbolID sym) {
            book.clear();
            if (on_invalidated_) on_invalidated_(sym);
            return std::nullopt;
        }

        [[nodiscard]] static bool parse_book_fields(
            simdjson::ondemand::object& book_obj,
            SymbolBook& book,
            bool is_snapshot,
            ParsedBookMeta& meta) {
            for (auto field : book_obj) {
                std::string_view key;
                if (field.unescaped_key().get(key) != simdjson::SUCCESS) {
                    return false;
                }

                if (key == "asks" || key == "bids") {
                    const bool is_ask = (key == "asks");
                    (is_ask ? meta.seen_asks : meta.seen_bids) = true;
                    simdjson::ondemand::array arr;
                    if (field.value().get_array().get(arr) != simdjson::SUCCESS) {
                        return false;
                    }
                    bool side_applied = false;
                    bool side_touched_top = false;
                    if (!apply_levels(arr, book,
                                      is_ask ? domain::OrderType::Ask : domain::OrderType::Bid,
                                      is_snapshot, side_applied, side_touched_top)) {
                        return false;
                    }
                    meta.applied_any_level = meta.applied_any_level || side_applied;
                    meta.touched_top_depth = meta.touched_top_depth || side_touched_top;
                } else if (key == "seqId") {
                    if (field.value().get_int64().get(meta.seq_id) != simdjson::SUCCESS) {
                        return false;
                    }
                    meta.has_seq_id = true;
                } else if (key == "prevSeqId") {
                    if (field.value().get_int64().get(meta.prev_seq_id) != simdjson::SUCCESS) {
                        return false;
                    }
                    meta.has_prev_seq_id = true;
                } else if (key == "ts") {
                    std::string_view ts_str;
                    if (field.value().get_string().get(ts_str) == simdjson::SUCCESS) {
                        int64_t ts_val = 0;
                        const auto [ptr, ec] =
                            std::from_chars(ts_str.data(), ts_str.data() + ts_str.size(), ts_val);
                        if (ec == std::errc{} && ptr == ts_str.data() + ts_str.size() && ts_val >= 0) {
                            meta.exchange_ts_ms = ts_val;
                        }
                    }
                } else if (key == "checksum") {
                    // Deprecated by OKX (fixed to 0); continuity is validated via seqId/prevSeqId.
                }
            }
            return true;
        }

        [[nodiscard]] static bool validate_book_integrity(const SymbolBook& book) noexcept {
            return book.bid_count > 0 && book.ask_count > 0 &&
                   book.bids[0].price < book.asks[0].price;
        }

        [[nodiscard]] static std::optional<domain::OrderBookView> emit_view(
            const SymbolBook& book,
            domain::SymbolID sym,
            int64_t local_recv_ts_ns,
            int64_t exchange_ts_ms) noexcept {
            const std::size_t bid_n = std::min<std::size_t>(book.bid_count, domain::BOOK_DEPTH);
            const std::size_t ask_n = std::min<std::size_t>(book.ask_count, domain::BOOK_DEPTH);
            return domain::OrderBookView{
                domain::ExchangeID::OKX,
                sym,
                local_recv_ts_ns,
                exchange_ts_ms,
                std::span<const domain::PriceLevel>{book.bids.data(), bid_n},
                std::span<const domain::PriceLevel>{book.asks.data(), ask_n}
            };
        }

        void handle_error_event(simdjson::ondemand::object& root) {
            bool has_fields = false;
            if (root.reset().get(has_fields) != simdjson::SUCCESS || !has_fields) return;

            for (auto field : root) {
                std::string_view key;
                if (field.unescaped_key().get(key) != simdjson::SUCCESS) return;
                std::string_view val;
                if (key == "event" && field.value().get_string().get(val) == simdjson::SUCCESS &&
                    val == "error") {
                    ++stats_.exchange_errors;
                    return;
                }
            }
        }

        [[nodiscard]] static bool apply_levels(
            simdjson::ondemand::array& arr,
            SymbolBook& book,
            domain::OrderType side,
            bool is_snapshot,
            bool& applied_any,
            bool& touched_top_depth) {
            bool has_prev_price = false;
            int64_t prev_price = 0;
            applied_any = false;
            touched_top_depth = false;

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
                if (idx < 2) return false;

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

                if (book.apply_level(side, *price, *qty)) {
                    touched_top_depth = true;
                }
            }
            return true;
        }
    };

    static_assert(domain::MarketDataParser<OkxBookParser>);

} // namespace adapters::exchanges
