#pragma once

#include "domain/types.hpp"
#include "engine/config.hpp"

#include <charconv>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <limits>
#include <optional>
#include <ostream>
#include <string_view>
#include <system_error>

namespace app {

    enum class CliAction {
        Run,
        ExitOk,
        ExitError
    };

    namespace detail {

        [[nodiscard]] inline std::optional<int64_t> parse_int64(std::string_view sv) noexcept {
            if (sv.empty()) return std::nullopt;
            int64_t val = 0;
            const char* begin = sv.data();
            const char* end = sv.data() + sv.size();
            const auto [ptr, ec] = std::from_chars(begin, end, val);
            if (ec != std::errc{} || ptr != end) return std::nullopt;
            return val;
        }

    } // namespace detail

    inline void print_usage(std::ostream& out, std::string_view prog) {
        const engine::EngineConfig defaults{};
        out << "Usage: " << prog << " [OPTIONS]\n"
            << "Options:\n"
            << "  -h, --help                Show this help message and exit\n"
            << "      --zero-fees           Set all exchange taker fees to 0 bps\n"
            << "      --min-spread <bps>    Minimum net spread in bps (default: "
            << defaults.min_net_spread_bps << "; negative allowed for smoke tests)\n"
            << "      --min-notional <q>    Minimum pre-fee buy notional in quote units (default: "
            << (defaults.min_notional_quote / domain::PRICE_SCALE) << ")\n"
            << "      --max-notional <q>    Maximum pre-fee buy notional in quote units (0 = uncapped, default: "
            << (defaults.max_notional_quote / domain::PRICE_SCALE) << ")\n"
            << "      --cooldown-ms <ms>         Per-direction signal cooldown in ms (default: "
            << (defaults.signal_cooldown_ns / 1'000'000) << ")\n"
            << "      --max-symbol-stale-ms <ms> Max per-symbol book age diff in ms (0 = disabled, default: "
            << (defaults.max_symbol_staleness_ns / 1'000'000) << ")\n"
            << "      --max-ex-ts-skew-ms <ms>   Max exchange timestamp skew in ms; fails closed if missing (0 = disabled, default: "
            << defaults.max_exchange_ts_skew_ms << ")\n";
    }

    inline void print_startup_banner(std::ostream& out, const engine::EngineConfig& config) {
        out << "[engine] fees=(OKX:"
            << config.taker_fee_bps[static_cast<std::size_t>(domain::ExchangeID::OKX)]
            << "bps, Kraken:"
            << config.taker_fee_bps[static_cast<std::size_t>(domain::ExchangeID::Kraken)]
            << "bps) min_spread=" << config.min_net_spread_bps
            << "bps min_notional=" << (config.min_notional_quote / domain::PRICE_SCALE)
            << " max_notional=";
        if (config.max_notional_quote == 0) {
            out << "uncapped";
        } else {
            out << (config.max_notional_quote / domain::PRICE_SCALE);
        }
        out << " max_ex_stale_ms=" << (config.max_exchange_staleness_ns / 1'000'000)
            << " cooldown_ms=" << (config.signal_cooldown_ns / 1'000'000)
            << " max_sym_stale_ms=" << (config.max_symbol_staleness_ns / 1'000'000)
            << " max_ex_ts_skew_ms=" << config.max_exchange_ts_skew_ms << '\n';
    }

    [[nodiscard]] inline CliAction parse_cli(
        int argc,
        const char* const argv[],
        engine::EngineConfig& config,
        std::ostream& out = std::cout,
        std::ostream& err = std::cerr) {
        const std::string_view prog =
            (argc > 0 && argv != nullptr && argv[0] != nullptr) ? argv[0] : "bot";

        auto require_int64 = [argc, argv, &err](int& idx, std::string_view flag)
            -> std::optional<int64_t> {
            if (idx + 1 >= argc || argv[idx + 1] == nullptr) {
                err << "[cli] missing value for " << flag << '\n';
                return std::nullopt;
            }
            const std::string_view raw(argv[++idx]);
            const auto parsed = detail::parse_int64(raw);
            if (!parsed) {
                err << "[cli] invalid integer for " << flag << ": '" << raw << "'\n";
                return std::nullopt;
            }
            return parsed;
        };

        auto require_bounded_int64 = [&](int& idx, std::string_view flag,
                                         int64_t min_val, int64_t max_val)
            -> std::optional<int64_t> {
            const auto parsed = require_int64(idx, flag);
            if (!parsed) return std::nullopt;
            if (*parsed < min_val || *parsed > max_val) {
                err << "[cli] " << flag << " out of range ["
                    << min_val << ", " << max_val << "]\n";
                return std::nullopt;
            }
            return parsed;
        };

        constexpr int64_t max_quote =
            std::numeric_limits<int64_t>::max() / domain::PRICE_SCALE;
        constexpr int64_t max_ms = std::numeric_limits<int64_t>::max() / 1'000'000;

        for (int i = 1; i < argc; ++i) {
            if (argv[i] == nullptr) continue;
            const std::string_view arg(argv[i]);
            if (arg == "--help" || arg == "-h") {
                print_usage(out, prog);
                return CliAction::ExitOk;
            }
            if (arg == "--zero-fees") {
                config.taker_fee_bps.fill(0);
                continue;
            }
            if (arg == "--min-spread") {
                const auto val = require_bounded_int64(
                    i, arg,
                    std::numeric_limits<int32_t>::min(),
                    std::numeric_limits<int32_t>::max());
                if (!val) return CliAction::ExitError;
                config.min_net_spread_bps = *val;
                continue;
            }
            if (arg == "--min-notional") {
                const auto val = require_bounded_int64(i, arg, 0, max_quote);
                if (!val) return CliAction::ExitError;
                config.min_notional_quote = *val * domain::PRICE_SCALE;
                continue;
            }
            if (arg == "--max-notional") {
                const auto val = require_bounded_int64(i, arg, 0, max_quote);
                if (!val) return CliAction::ExitError;
                config.max_notional_quote = *val * domain::PRICE_SCALE;
                continue;
            }
            if (arg == "--cooldown-ms") {
                const auto val = require_bounded_int64(i, arg, 0, max_ms);
                if (!val) return CliAction::ExitError;
                config.signal_cooldown_ns = *val * 1'000'000;
                continue;
            }
            if (arg == "--max-symbol-stale-ms") {
                const auto val = require_bounded_int64(i, arg, 0, max_ms);
                if (!val) return CliAction::ExitError;
                config.max_symbol_staleness_ns = *val * 1'000'000;
                continue;
            }
            if (arg == "--max-ex-ts-skew-ms") {
                const auto val = require_bounded_int64(i, arg, 0, max_ms);
                if (!val) return CliAction::ExitError;
                config.max_exchange_ts_skew_ms = *val;
                continue;
            }
            err << "[cli] unknown option: '" << arg << "' (use --help for usage)\n";
            return CliAction::ExitError;
        }

        if (config.max_notional_quote > 0 &&
            config.max_notional_quote < config.min_notional_quote) {
            err << "[cli] --max-notional must be 0 (uncapped) or >= --min-notional\n";
            return CliAction::ExitError;
        }
        return CliAction::Run;
    }

} // namespace app
