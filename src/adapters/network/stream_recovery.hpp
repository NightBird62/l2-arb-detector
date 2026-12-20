#pragma once

#include "domain/types.hpp"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <ostream>
#include <string_view>

namespace adapters::network {

    inline constexpr uint32_t MAX_CONSECUTIVE_SYMBOL_FAILURES = 3;
    inline constexpr std::chrono::seconds SYMBOL_QUARANTINE_DURATION{60};
    inline constexpr std::size_t STREAM_WIDE_FAILURE_THRESHOLD = 3;
    inline constexpr std::chrono::seconds STREAM_WIDE_FAILURE_WINDOW{5};
    inline constexpr std::chrono::seconds QUARANTINE_SWEEP_INTERVAL{1};

    enum class RecoveryAction {
        None,
        Resubscribe,
        Quarantine,
        ForceReconnect
    };

    struct SymbolRecoveryState {
        uint32_t consecutive_failures{0};
        std::chrono::steady_clock::time_point last_invalidated_ts{};
        std::chrono::steady_clock::time_point quarantined_until{};
        bool has_invalidated{false};
        bool quarantined{false};
    };

    class ExchangeRecoveryState {
    public:
        explicit ExchangeRecoveryState(
            std::ostream& log = std::cerr,
            std::chrono::milliseconds quarantine_duration = SYMBOL_QUARANTINE_DURATION) noexcept
            : log_(log)
            , quarantine_duration_(std::max(quarantine_duration, std::chrono::milliseconds{1})) {}

        void reset_all() noexcept {
            symbols_.fill({});
        }

        [[nodiscard]] bool is_quarantined(domain::SymbolID sym) const noexcept {
            const auto idx = static_cast<std::size_t>(sym);
            return (idx < symbols_.size()) && symbols_[idx].quarantined;
        }

        void on_valid_tick(domain::SymbolID sym) noexcept {
            const auto idx = static_cast<std::size_t>(sym);
            if (idx < symbols_.size() && !symbols_[idx].quarantined) {
                symbols_[idx].consecutive_failures = 0;
            }
        }

        [[nodiscard]] RecoveryAction on_invalidation(
            domain::ExchangeID exchange,
            domain::SymbolID sym,
            std::chrono::steady_clock::time_point now) {
            const auto idx = static_cast<std::size_t>(sym);
            if (idx >= symbols_.size()) return RecoveryAction::None;

            auto& s = symbols_[idx];
            if (s.quarantined) {
                if (now < s.quarantined_until) {
                    return RecoveryAction::None;
                }
                s.quarantined = false;
                s.consecutive_failures = 0;
            }

            s.last_invalidated_ts = now;
            s.has_invalidated = true;
            ++s.consecutive_failures;

            std::size_t recent_distinct = 0;
            for (const auto& entry : symbols_) {
                if (entry.has_invalidated &&
                    (now - entry.last_invalidated_ts) <= STREAM_WIDE_FAILURE_WINDOW) {
                    ++recent_distinct;
                }
            }

            const std::string_view ex_name = domain::exchange_to_string(exchange);
            const std::string_view sym_name = domain::symbol_to_string(sym);

            if (recent_distinct >= STREAM_WIDE_FAILURE_THRESHOLD) {
                log_ << "[main] " << ex_name << " stream-wide invalidation ("
                     << recent_distinct << " distinct symbols within "
                     << STREAM_WIDE_FAILURE_WINDOW.count() << "s), forcing reconnect...\n";
                reset_all();
                return RecoveryAction::ForceReconnect;
            }

            if (s.consecutive_failures < MAX_CONSECUTIVE_SYMBOL_FAILURES) {
                log_ << "[main] " << ex_name << " book invalidated for " << sym_name
                     << " (attempt " << s.consecutive_failures << '/'
                     << MAX_CONSECUTIVE_SYMBOL_FAILURES << "), requesting fresh snapshot...\n";
                return RecoveryAction::Resubscribe;
            }

            s.quarantined = true;
            s.quarantined_until = now + quarantine_duration_;
            log_ << "[main] Quarantining " << sym_name << " on " << ex_name << " for ";
            if ((quarantine_duration_.count() % 1000) == 0) {
                log_ << (quarantine_duration_.count() / 1000) << "s";
            } else {
                log_ << quarantine_duration_.count() << "ms";
            }
            log_ << " after " << s.consecutive_failures
                 << " consecutive snapshot failures\n";
            return RecoveryAction::Quarantine;
        }

        [[nodiscard]] bool try_release_quarantine(
            domain::SymbolID sym,
            std::chrono::steady_clock::time_point now) noexcept {
            const auto idx = static_cast<std::size_t>(sym);
            if (idx >= symbols_.size()) return false;
            auto& s = symbols_[idx];
            if (s.quarantined && now >= s.quarantined_until) {
                s.quarantined = false;
                s.consecutive_failures = 0;
                s.quarantined_until = {};
                return true;
            }
            return false;
        }

    private:
        std::ostream& log_;
        std::chrono::milliseconds quarantine_duration_{SYMBOL_QUARANTINE_DURATION};
        std::array<SymbolRecoveryState, domain::SYMBOL_COUNT> symbols_{};
    };

} // namespace adapters::network
