#pragma once

#include "domain/order_book.hpp"
#include "domain/types.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <type_traits>

namespace adapters::exchanges {

    struct ParserStats {
        uint64_t parse_errors{0};
        uint64_t sequence_gaps{0};
        uint64_t checksum_mismatches{0};
        uint64_t integrity_errors{0};
        uint64_t exchange_errors{0};
        uint64_t deep_updates_skipped{0};
    };

} // namespace adapters::exchanges

namespace adapters::exchanges::book_utils {

    // Finds the sorted insertion/lookup index in a contiguous PriceLevel array
    // (bids strictly descending, asks strictly ascending).
    [[nodiscard]] inline std::size_t find_level_index(
        const domain::PriceLevel* levels,
        std::size_t count,
        domain::OrderType side,
        int64_t price) noexcept {
        const domain::PriceLevel* begin = levels;
        const domain::PriceLevel* end = levels + count;
        const domain::PriceLevel* it = (side == domain::OrderType::Bid)
            ? std::lower_bound(begin, end, price,
                               [](const domain::PriceLevel& e, int64_t p) noexcept {
                                   return e.price > p;
                               })
            : std::lower_bound(begin, end, price,
                               [](const domain::PriceLevel& e, int64_t p) noexcept {
                                   return e.price < p;
                               });
        return static_cast<std::size_t>(it - begin);
    }

    // Removes element at idx from a contiguous array of `count` elements (caller decrements count).
    template <typename T>
    inline void erase_at(T* data, std::size_t count, std::size_t idx) noexcept {
        static_assert(std::is_trivially_copyable_v<T>,
                      "book_utils::erase_at requires trivially copyable element type");
        if (idx + 1 < count) {
            std::memmove(data + idx, data + idx + 1, (count - idx - 1) * sizeof(T));
        }
    }

    // Shifts elements right to insert `value` at idx given post-insert clamped size `new_count`
    // (caller updates count = new_count).
    template <typename T>
    inline void insert_at(T* data, std::size_t new_count, std::size_t idx, const T& value) noexcept {
        static_assert(std::is_trivially_copyable_v<T>,
                      "book_utils::insert_at requires trivially copyable element type");
        if (new_count - 1 > idx) {
            std::memmove(data + idx + 1, data + idx, (new_count - 1 - idx) * sizeof(T));
        }
        data[idx] = value;
    }

    // Materializes an owning OrderBookTick from a non-owning OrderBookView (copies active levels only).
    [[nodiscard]] inline domain::OrderBookTick materialize_tick(
        const domain::OrderBookView& view) noexcept {
        domain::OrderBookTick tick{};
        tick.exchange         = view.exchange;
        tick.symbol           = view.symbol;
        tick.bid_count        = static_cast<uint8_t>(std::min<std::size_t>(view.bids.size(), domain::BOOK_DEPTH));
        tick.ask_count        = static_cast<uint8_t>(std::min<std::size_t>(view.asks.size(), domain::BOOK_DEPTH));
        tick.local_recv_ts_ns = view.local_recv_ts_ns;
        tick.exchange_ts_ms   = view.exchange_ts_ms;
        if (tick.bid_count > 0) {
            std::memcpy(tick.bids.data(), view.bids.data(),
                        static_cast<std::size_t>(tick.bid_count) * sizeof(domain::PriceLevel));
        }
        if (tick.ask_count > 0) {
            std::memcpy(tick.asks.data(), view.asks.data(),
                        static_cast<std::size_t>(tick.ask_count) * sizeof(domain::PriceLevel));
        }
        return tick;
    }

} // namespace adapters::exchanges::book_utils
