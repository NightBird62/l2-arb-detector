#pragma once

#include "domain/order_book.hpp"
#include "domain/ports.hpp"
#include "domain/types.hpp"
#include "engine/book_walk.hpp"
#include "engine/config.hpp"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <span>

namespace engine {

    namespace detail {

        [[nodiscard]] constexpr int64_t abs_diff(int64_t a, int64_t b) noexcept {
            return (a >= b) ? (a - b) : (b - a);
        }

    } // namespace detail

    // Stateful, zero-allocation (post-construction) cross-exchange arbitrage engine.
    // Maintains the latest top-of-book depth snapshot per (symbol, exchange) in a
    // symbol-major matrix and evaluates bidirectional opportunities on each tick.
    template <domain::SignalSink Sink>
    class ArbitrageEngine {
    public:
        explicit ArbitrageEngine(Sink& sink, EngineConfig config = {})
            : sink_(sink)
            , config_(config)
            , books_(std::make_unique<BookMatrix>()) {
            for (std::size_t ex = 0; ex < domain::EXCHANGE_COUNT; ++ex) {
                const int64_t bps = config_.taker_fee_bps[ex];
                if (bps < 0) {
                    fee_rates_[ex] = INVALID_FEE_RATE;
                    continue;
                }
                const int64_t rate = domain::bps_to_fixed_fee(bps);
                fee_rates_[ex] = (rate < domain::FEE_SCALE) ? rate : INVALID_FEE_RATE;
            }
        }

        ArbitrageEngine(const ArbitrageEngine&) = delete;
        ArbitrageEngine& operator=(const ArbitrageEngine&) = delete;
        ArbitrageEngine(ArbitrageEngine&&) = delete;
        ArbitrageEngine& operator=(ArbitrageEngine&&) = delete;
        ~ArbitrageEngine() = default;

        void on_tick(const domain::OrderBookTick& tick) noexcept {
            if (tick.bid_count > domain::BOOK_DEPTH || tick.ask_count > domain::BOOK_DEPTH) {
                invalidate_symbol(tick.exchange, tick.symbol);
                return;
            }
            on_tick(domain::OrderBookView{
                tick.exchange,
                tick.symbol,
                tick.local_recv_ts_ns,
                tick.exchange_ts_ms,
                std::span<const domain::PriceLevel>{tick.bids.data(), tick.bid_count},
                std::span<const domain::PriceLevel>{tick.asks.data(), tick.ask_count}
            });
        }

        void on_tick(const domain::OrderBookView& view) noexcept {
            const auto ex_idx = static_cast<std::size_t>(view.exchange);
            const auto sym_idx = static_cast<std::size_t>(view.symbol);
            if (ex_idx >= domain::EXCHANGE_COUNT || sym_idx >= domain::SYMBOL_COUNT) {
                return;
            }

            BookSlot& slot = (*books_)[sym_idx][ex_idx];

            // Fail-closed sanity checks: invalidate slot if tick is malformed, crossed, or unsorted
            const std::size_t bid_n = view.bids.size();
            const std::size_t ask_n = view.asks.size();
            if (bid_n < 1 || bid_n > domain::BOOK_DEPTH ||
                ask_n < 1 || ask_n > domain::BOOK_DEPTH ||
                view.local_recv_ts_ns <= 0 ||
                view.bids[0].price <= 0 || view.asks[0].price <= 0 ||
                view.bids[0].qty <= 0 || view.asks[0].qty <= 0 ||
                view.bids[0].price >= view.asks[0].price) {
                slot.valid = false;
                return;
            }
            for (std::size_t i = 1; i < bid_n; ++i) {
                if (view.bids[i].price <= 0 || view.bids[i].qty <= 0 ||
                    view.bids[i].price >= view.bids[i - 1].price) {
                    slot.valid = false;
                    return;
                }
            }
            for (std::size_t i = 1; i < ask_n; ++i) {
                if (view.asks[i].price <= 0 || view.asks[i].qty <= 0 ||
                    view.asks[i].price <= view.asks[i - 1].price) {
                    slot.valid = false;
                    return;
                }
            }

            // Monotonic timestamp guard: ignore out-of-order ticks without corrupting state
            if (slot.valid && view.local_recv_ts_ns < slot.tick.local_recv_ts_ns) {
                return;
            }

            slot.tick.exchange         = view.exchange;
            slot.tick.symbol           = view.symbol;
            slot.tick.bid_count        = static_cast<uint8_t>(bid_n);
            slot.tick.ask_count        = static_cast<uint8_t>(ask_n);
            slot.tick.local_recv_ts_ns = view.local_recv_ts_ns;
            slot.tick.exchange_ts_ms   = view.exchange_ts_ms;
            std::memcpy(slot.tick.bids.data(), view.bids.data(),
                        bid_n * sizeof(domain::PriceLevel));
            std::memcpy(slot.tick.asks.data(), view.asks.data(),
                        ask_n * sizeof(domain::PriceLevel));
            slot.valid = true;
            last_exchange_ts_ns_[ex_idx] =
                std::max(last_exchange_ts_ns_[ex_idx], view.local_recv_ts_ns);

            for (std::size_t other_ex_idx = 0; other_ex_idx < domain::EXCHANGE_COUNT; ++other_ex_idx) {
                if (other_ex_idx == ex_idx) continue;

                const BookSlot& other_slot = (*books_)[sym_idx][other_ex_idx];
                if (!other_slot.valid) continue;

                // Exchange-level liveness gate (symmetric to handle out-of-order cross-exchange arrival)
                const int64_t peer_ex_ts = last_exchange_ts_ns_[other_ex_idx];
                if (peer_ex_ts <= 0) continue;
                const int64_t ex_staleness_ns =
                    detail::abs_diff(view.local_recv_ts_ns, peer_ex_ts);
                if (config_.max_exchange_staleness_ns > 0 &&
                    ex_staleness_ns > config_.max_exchange_staleness_ns) {
                    continue;
                }

                // Diagnostic book staleness & optional per-symbol cap (symmetric for multi-threaded feeds)
                const int64_t book_staleness_ns =
                    detail::abs_diff(view.local_recv_ts_ns, other_slot.tick.local_recv_ts_ns);
                if (config_.max_symbol_staleness_ns > 0 &&
                    book_staleness_ns > config_.max_symbol_staleness_ns) {
                    continue;
                }

                // Diagnostic exchange timestamp diff & fail-closed skew guard
                int64_t exchange_ts_diff_ms = 0;
                const bool has_both_ex_ts =
                    (view.exchange_ts_ms > 0 && other_slot.tick.exchange_ts_ms > 0);
                if (has_both_ex_ts) {
                    exchange_ts_diff_ms =
                        detail::abs_diff(view.exchange_ts_ms, other_slot.tick.exchange_ts_ms);
                }
                if (config_.max_exchange_ts_skew_ms > 0 &&
                    (!has_both_ex_ts || exchange_ts_diff_ms > config_.max_exchange_ts_skew_ms)) {
                    continue;
                }

                // Direction 1: buy on view.exchange, sell on other_ex
                if (const auto sig = evaluate_pair(
                        slot.tick, other_slot.tick,
                        fee_rates_[ex_idx], fee_rates_[other_ex_idx],
                        config_, view.local_recv_ts_ns,
                        book_staleness_ns, exchange_ts_diff_ms)) {
                    maybe_emit(*sig, sym_idx, ex_idx, other_ex_idx);
                }

                // Direction 2: buy on other_ex, sell on view.exchange
                if (const auto sig = evaluate_pair(
                        other_slot.tick, slot.tick,
                        fee_rates_[other_ex_idx], fee_rates_[ex_idx],
                        config_, view.local_recv_ts_ns,
                        book_staleness_ns, exchange_ts_diff_ms)) {
                    maybe_emit(*sig, sym_idx, other_ex_idx, ex_idx);
                }
            }
        }

        void on_exchange_activity(domain::ExchangeID ex, int64_t local_recv_ts_ns) noexcept {
            const auto ex_idx = static_cast<std::size_t>(ex);
            if (ex_idx >= domain::EXCHANGE_COUNT || local_recv_ts_ns <= 0) {
                return;
            }
            last_exchange_ts_ns_[ex_idx] =
                std::max(last_exchange_ts_ns_[ex_idx], local_recv_ts_ns);
        }

        void invalidate_symbol(domain::ExchangeID ex, domain::SymbolID sym) noexcept {
            const auto ex_idx = static_cast<std::size_t>(ex);
            const auto sym_idx = static_cast<std::size_t>(sym);
            if (ex_idx >= domain::EXCHANGE_COUNT || sym_idx >= domain::SYMBOL_COUNT) {
                return;
            }
            (*books_)[sym_idx][ex_idx].valid = false;
        }

        void invalidate_exchange(domain::ExchangeID ex) noexcept {
            const auto ex_idx = static_cast<std::size_t>(ex);
            if (ex_idx >= domain::EXCHANGE_COUNT) {
                return;
            }
            last_exchange_ts_ns_[ex_idx] = 0;
            for (std::size_t sym_idx = 0; sym_idx < domain::SYMBOL_COUNT; ++sym_idx) {
                (*books_)[sym_idx][ex_idx].valid = false;
            }
        }

    private:
        static constexpr int64_t INVALID_FEE_RATE = -1;

        struct BookSlot {
            domain::OrderBookTick tick{};
            bool valid{false};
        };

        struct CooldownEntry {
            int64_t last_emit_ts_ns{0};
            int64_t last_net_spread_bps{0};
            bool has_emitted{false};
        };

        // Symbol-major layout keeps peer exchanges for the same symbol adjacent in cache
        using BookMatrix = std::array<
            std::array<BookSlot, domain::EXCHANGE_COUNT>,
            domain::SYMBOL_COUNT>;

        using CooldownMatrix = std::array<
            std::array<
                std::array<CooldownEntry, domain::EXCHANGE_COUNT>,
                domain::EXCHANGE_COUNT>,
            domain::SYMBOL_COUNT>;

        [[nodiscard]] bool should_emit(
            const domain::ArbitrageSignal& sig,
            const CooldownEntry& cd) const noexcept {
            if (!cd.has_emitted) return true;
            if (config_.signal_cooldown_ns <= 0) return true;
            if (sig.detected_ts_ns >= cd.last_emit_ts_ns &&
                (sig.detected_ts_ns - cd.last_emit_ts_ns) >= config_.signal_cooldown_ns) {
                return true;
            }
            if (config_.cooldown_reemit_delta_bps > 0 &&
                sig.net_spread_bps > cd.last_net_spread_bps &&
                (static_cast<domain::int128_t>(sig.net_spread_bps) -
                 static_cast<domain::int128_t>(cd.last_net_spread_bps)) >=
                    static_cast<domain::int128_t>(config_.cooldown_reemit_delta_bps)) {
                return true;
            }
            return false;
        }

        void maybe_emit(
            const domain::ArbitrageSignal& sig,
            std::size_t sym_idx,
            std::size_t buy_ex_idx,
            std::size_t sell_ex_idx) noexcept {
            CooldownEntry& cd = cooldowns_[sym_idx][buy_ex_idx][sell_ex_idx];
            if (!should_emit(sig, cd)) return;
            if (!sink_.on_signal(sig)) return;
            cd.has_emitted = true;
            cd.last_emit_ts_ns = std::max(cd.last_emit_ts_ns, sig.detected_ts_ns);
            cd.last_net_spread_bps = sig.net_spread_bps;
        }

        Sink& sink_;
        EngineConfig config_{};
        std::array<int64_t, domain::EXCHANGE_COUNT> fee_rates_{};
        std::unique_ptr<BookMatrix> books_;
        std::array<int64_t, domain::EXCHANGE_COUNT> last_exchange_ts_ns_{};
        CooldownMatrix cooldowns_{};
    };

} // namespace engine
