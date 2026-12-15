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
#include <memory>

namespace engine {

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
            const auto ex_idx = static_cast<std::size_t>(tick.exchange);
            const auto sym_idx = static_cast<std::size_t>(tick.symbol);
            if (ex_idx >= domain::EXCHANGE_COUNT || sym_idx >= domain::SYMBOL_COUNT) {
                return;
            }

            BookSlot& slot = (*books_)[sym_idx][ex_idx];

            // Fail-closed sanity checks: invalidate slot if tick is malformed or crossed
            if (tick.bid_count < 1 || tick.bid_count > domain::BOOK_DEPTH ||
                tick.ask_count < 1 || tick.ask_count > domain::BOOK_DEPTH ||
                tick.local_recv_ts_ns <= 0 ||
                tick.bids[0].price <= 0 || tick.asks[0].price <= 0 ||
                tick.bids[0].qty <= 0 || tick.asks[0].qty <= 0 ||
                tick.bids[0].price >= tick.asks[0].price) {
                slot.valid = false;
                return;
            }

            // Monotonic timestamp guard: ignore out-of-order ticks without corrupting state
            if (slot.valid && tick.local_recv_ts_ns < slot.tick.local_recv_ts_ns) {
                return;
            }

            slot.tick = tick;
            slot.valid = true;
            last_exchange_ts_ns_[ex_idx] =
                std::max(last_exchange_ts_ns_[ex_idx], tick.local_recv_ts_ns);

            for (std::size_t other_ex_idx = 0; other_ex_idx < domain::EXCHANGE_COUNT; ++other_ex_idx) {
                if (other_ex_idx == ex_idx) continue;

                const BookSlot& other_slot = (*books_)[sym_idx][other_ex_idx];
                if (!other_slot.valid) continue;

                // Exchange-level liveness gate (allows quiet symbols to remain tradable while peer feed is live)
                const int64_t peer_ex_ts = last_exchange_ts_ns_[other_ex_idx];
                if (peer_ex_ts <= 0) continue;
                if (config_.max_exchange_staleness_ns > 0 &&
                    tick.local_recv_ts_ns > peer_ex_ts &&
                    (tick.local_recv_ts_ns - peer_ex_ts) > config_.max_exchange_staleness_ns) {
                    continue;
                }

                // Diagnostic book staleness & optional per-symbol cap (symmetric for multi-threaded feeds)
                const int64_t book_staleness_ns =
                    (tick.local_recv_ts_ns >= other_slot.tick.local_recv_ts_ns)
                        ? (tick.local_recv_ts_ns - other_slot.tick.local_recv_ts_ns)
                        : (other_slot.tick.local_recv_ts_ns - tick.local_recv_ts_ns);
                if (config_.max_symbol_staleness_ns > 0 &&
                    book_staleness_ns > config_.max_symbol_staleness_ns) {
                    continue;
                }

                // Diagnostic exchange timestamp diff & optional skew cap
                int64_t exchange_ts_diff_ms = 0;
                if (tick.exchange_ts_ms > 0 && other_slot.tick.exchange_ts_ms > 0) {
                    exchange_ts_diff_ms =
                        (tick.exchange_ts_ms >= other_slot.tick.exchange_ts_ms)
                            ? (tick.exchange_ts_ms - other_slot.tick.exchange_ts_ms)
                            : (other_slot.tick.exchange_ts_ms - tick.exchange_ts_ms);
                }
                if (config_.max_exchange_ts_skew_ms > 0 &&
                    exchange_ts_diff_ms > config_.max_exchange_ts_skew_ms) {
                    continue;
                }

                // Direction 1: buy on tick.exchange, sell on other_ex
                if (const auto sig = evaluate_pair(
                        tick, other_slot.tick,
                        fee_rates_[ex_idx], fee_rates_[other_ex_idx],
                        config_, tick.local_recv_ts_ns,
                        book_staleness_ns, exchange_ts_diff_ms)) {
                    maybe_emit(*sig, sym_idx, ex_idx, other_ex_idx);
                }

                // Direction 2: buy on other_ex, sell on tick.exchange
                if (const auto sig = evaluate_pair(
                        other_slot.tick, tick,
                        fee_rates_[other_ex_idx], fee_rates_[ex_idx],
                        config_, tick.local_recv_ts_ns,
                        book_staleness_ns, exchange_ts_diff_ms)) {
                    maybe_emit(*sig, sym_idx, other_ex_idx, ex_idx);
                }
            }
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
            cd.last_emit_ts_ns = sig.detected_ts_ns;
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
