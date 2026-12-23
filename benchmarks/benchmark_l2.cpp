#include "adapters/exchanges/book_utils.hpp"
#include "adapters/exchanges/kraken_parser.hpp"
#include "adapters/exchanges/okx_parser.hpp"
#include "common/spsc_ring.hpp"
#include "domain/ports.hpp"
#include "domain/types.hpp"
#include "engine/arbitrage_engine.hpp"
#include "engine/config.hpp"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <memory>
#include <optional>
#include <simdjson.h>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace {

using Clock = std::chrono::steady_clock;

struct BenchSink {
    static constexpr bool NEEDS_DRAIN = false;
    uint64_t signals{0}, total_buy_levels{0}, total_sell_levels{0};

    [[nodiscard]] bool on_signal(const domain::ArbitrageSignal& sig) noexcept {
        ++signals;
        total_buy_levels += sig.buy_levels_used;
        total_sell_levels += sig.sell_levels_used;
        return true;
    }
};
static_assert(domain::SignalSink<BenchSink>);

struct RingBenchSink {
    static constexpr bool NEEDS_DRAIN = true;
    static constexpr std::size_t RING_CAPACITY = 1024;
    static constexpr std::size_t DRAIN_THRESHOLD = 512;
    static_assert(DRAIN_THRESHOLD < RING_CAPACITY);

    using Ring = common::SpscRing<domain::ArbitrageSignal, RING_CAPACITY>;

    std::unique_ptr<Ring> ring{std::make_unique<Ring>()};
    uint64_t signals{0}, dropped{0}, total_buy_levels{0}, total_sell_levels{0};
    std::size_t pending{0};

    [[nodiscard]] bool on_signal(const domain::ArbitrageSignal& sig) noexcept {
        if (!ring->try_push(sig)) {
            ++dropped;
            return false;
        }
        ++pending;
        return true;
    }

    [[nodiscard]] bool should_drain() const noexcept { return pending >= DRAIN_THRESHOLD; }

    void drain() noexcept {
        domain::ArbitrageSignal sig{};
        while (ring->try_pop(sig)) {
            ++signals;
            total_buy_levels += sig.buy_levels_used;
            total_sell_levels += sig.sell_levels_used;
        }
        pending = 0;
    }
};
static_assert(domain::SignalSink<RingBenchSink>);

struct LatencyStats {
    int64_t p50{0}, p95{0}, p99{0}, p999{0};
};

struct ScenarioSpec {
    const char* name;
    const char* label;
    domain::ExchangeID primary;
    domain::ExchangeID peer;
    int64_t shift_bps;
    int64_t cooldown_ns;
};

struct ScenarioResult {
    uint64_t processed_frames{0}, emitted_ticks{0}, skipped_frames{0}, deep_skipped{0};
    uint64_t invalidations{0}, ring_dropped{0}, seeded_symbols{0}, signals{0};
    double avg_buy_levels{0.0}, avg_sell_levels{0.0};
    LatencyStats all_latency{}, emitted_latency{};
    double throughput_msg_s{0.0}, emitted_throughput_s{0.0};
};

[[nodiscard]] int64_t percentile(const std::vector<int64_t>& sorted, double p) noexcept {
    if (sorted.empty()) return 0;
    return sorted[static_cast<std::size_t>(p * static_cast<double>(sorted.size() - 1))];
}

[[nodiscard]] LatencyStats compute_percentiles(std::vector<int64_t>& samples) noexcept {
    std::sort(samples.begin(), samples.end());
    return {
        percentile(samples, 0.50),
        percentile(samples, 0.95),
        percentile(samples, 0.99),
        percentile(samples, 0.999),
    };
}

// Shifts peer prices by shift_bps (128-bit floor) and checks strict monotonicity + uncrossed L0.
[[nodiscard]] std::optional<domain::OrderBookTick> make_dislocated_peer_tick(
    const domain::OrderBookView& view,
    domain::ExchangeID peer_exchange,
    int64_t shift_bps) noexcept {
    domain::OrderBookTick tick = adapters::exchanges::book_utils::materialize_tick(view);
    tick.exchange = peer_exchange;

    if (tick.bid_count < 1 || tick.bid_count > domain::BOOK_DEPTH ||
        tick.ask_count < 1 || tick.ask_count > domain::BOOK_DEPTH ||
        tick.local_recv_ts_ns <= 0 || (shift_bps != 0 && shift_bps <= -10'000)) {
        return std::nullopt;
    }

    const int64_t factor = 10'000 + shift_bps;
    auto scale_and_check = [&](auto& levels, uint8_t count, bool descending) noexcept {
        for (uint8_t i = 0; i < count; ++i) {
            if (levels[i].price <= 0 || levels[i].qty <= 0) return false;
            if (shift_bps != 0) {
                const auto p = domain::mul_div_floor(levels[i].price, factor, 10'000);
                if (!p || *p <= 0) return false;
                levels[i].price = *p;
            }
            if (i > 0 && (descending ? (levels[i].price >= levels[i - 1].price)
                                     : (levels[i].price <= levels[i - 1].price))) {
                return false;
            }
        }
        return true;
    };

    if (!scale_and_check(tick.bids, tick.bid_count, true) ||
        !scale_and_check(tick.asks, tick.ask_count, false) ||
        tick.bids[0].price >= tick.asks[0].price) {
        return std::nullopt;
    }
    return tick;
}

[[nodiscard]] bool needs_peer_seed(
    const domain::OrderBookView& view,
    const ScenarioSpec& spec,
    const std::array<bool, domain::SYMBOL_COUNT>& peer_seeded) noexcept {
    const auto sym_idx = static_cast<std::size_t>(view.symbol);
    return spec.primary != spec.peer && sym_idx < domain::SYMBOL_COUNT &&
           !peer_seeded[sym_idx] && !view.bids.empty() && !view.asks.empty();
}

void print_latency_stats(const char* label, const LatencyStats& s) {
    const std::array<std::pair<const char*, int64_t>, 4> rows{{
        {"p50:  ", s.p50}, {"p95:  ", s.p95}, {"p99:  ", s.p99}, {"p99.9:", s.p999},
    }};
    std::cout << label << '\n';
    for (const auto& [name, ns] : rows) {
        std::cout << "  " << name << "          " << ns << " ns ("
                  << (static_cast<double>(ns) / 1000.0) << " us)\n";
    }
}

void print_scenario_result(
    const char* name, std::size_t warmup, const ScenarioResult& res, bool with_ring) {
    std::cout << "\n=== " << name << " ===\n"
              << std::fixed << std::setprecision(2)
              << "Warmup frames:    " << warmup << '\n'
              << "Processed frames: " << res.processed_frames << '\n'
              << "Emitted ticks:    " << res.emitted_ticks << '\n'
              << "Skipped frames:   " << res.skipped_frames << '\n'
              << "Deep skipped:     " << res.deep_skipped << '\n'
              << "Seeded symbols:   " << res.seeded_symbols << '\n'
              << "Invalidations:    " << res.invalidations << '\n'
              << "Arb signals:      " << res.signals << '\n';
    if (res.signals > 0) {
        std::cout << "Avg walk depth:   L" << res.avg_buy_levels
                  << " / L" << res.avg_sell_levels << '\n';
    }
    if (with_ring || res.ring_dropped > 0) {
        std::cout << "Ring dropped:     " << res.ring_dropped << '\n';
    }
    print_latency_stats("Latency (all processed frames):", res.all_latency);
    print_latency_stats("Latency (emitted ticks only):", res.emitted_latency);
    std::cout << "Throughput (all frames):      "
              << static_cast<uint64_t>(res.throughput_msg_s) << " msg/s\n"
              << "Throughput (emitted ticks):   "
              << static_cast<uint64_t>(res.emitted_throughput_s) << " ticks/s\n";
}

template <bool MeasureLatency, typename Sink, typename Parser>
[[nodiscard]] std::optional<ScenarioResult> run_pass(
    const ScenarioSpec& spec,
    const std::vector<simdjson::padded_string>& frames,
    std::size_t warmup,
    Parser& parser) {
    Sink sink{};
    engine::EngineConfig cfg{};
    cfg.max_exchange_staleness_ns = 0;
    cfg.max_symbol_staleness_ns = 0;
    cfg.max_exchange_ts_skew_ms = 0;
    cfg.signal_cooldown_ns = spec.cooldown_ns;
    engine::ArbitrageEngine<Sink> arb_engine(sink, cfg);

    std::array<bool, domain::SYMBOL_COUNT> peer_seeded{};
    int64_t fake_ts_ns = 1'000'000'000;
    auto seed_peer = [&](const domain::OrderBookView& view) -> bool {
        const auto peer_tick = make_dislocated_peer_tick(view, spec.peer, spec.shift_bps);
        if (!peer_tick) {
            std::cerr << "\n[ERROR] Invalid peer tick for " << domain::symbol_to_string(view.symbol)
                      << " (shift_bps=" << spec.shift_bps << ") in " << spec.name << '\n';
            return false;
        }
        arb_engine.on_tick(*peer_tick);
        peer_seeded[static_cast<std::size_t>(view.symbol)] = true;
        return true;
    };

    for (std::size_t i = 0; i < warmup; ++i) {
        fake_ts_ns += 1'000;
        const auto view = parser.parse_view(
            static_cast<simdjson::padded_string_view>(frames[i]), fake_ts_ns);
        if (!view) continue;
        if (needs_peer_seed(*view, spec, peer_seeded) && !seed_peer(*view)) return std::nullopt;
        arb_engine.on_tick(*view);
        if constexpr (Sink::NEEDS_DRAIN) {
            if (sink.should_drain()) sink.drain();
        }
    }
    if constexpr (Sink::NEEDS_DRAIN) sink.drain();

    const std::size_t processed = frames.size() - warmup;
    const uint64_t deep_before = parser.stats().deep_updates_skipped;
    const uint64_t signals_before = sink.signals;
    const uint64_t buy_before = sink.total_buy_levels;
    const uint64_t sell_before = sink.total_sell_levels;

    ScenarioResult res{};
    res.processed_frames = processed;

    [[maybe_unused]] std::vector<int64_t> all_lat, emitted_lat;
    if constexpr (MeasureLatency) {
        all_lat.reserve(processed);
        emitted_lat.reserve(processed);
    }
    [[maybe_unused]] std::chrono::nanoseconds excluded_ns{0};
    [[maybe_unused]] Clock::time_point wall_start{};
    if constexpr (!MeasureLatency) wall_start = Clock::now();

    for (std::size_t i = warmup; i < frames.size(); ++i) {
        fake_ts_ns += 1'000;
        [[maybe_unused]] Clock::time_point t0{};
        if constexpr (MeasureLatency) t0 = Clock::now();

        const auto view = parser.parse_view(
            static_cast<simdjson::padded_string_view>(frames[i]), fake_ts_ns);
        std::chrono::nanoseconds seed_pause{0};
        if (view) {
            if (needs_peer_seed(*view, spec, peer_seeded)) {
                const auto p0 = Clock::now();
                const bool seeded = seed_peer(*view);
                seed_pause = std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - p0);
                if (!seeded) return std::nullopt;
                if constexpr (!MeasureLatency) excluded_ns += seed_pause;
            }
            arb_engine.on_tick(*view);
            ++res.emitted_ticks;
        } else {
            ++res.skipped_frames;
        }

        if constexpr (MeasureLatency) {
            const auto elapsed = std::max(
                std::chrono::nanoseconds{0},
                std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - t0) - seed_pause);
            const auto ns = static_cast<int64_t>(elapsed.count());
            all_lat.push_back(ns);
            if (view) emitted_lat.push_back(ns);
            if constexpr (Sink::NEEDS_DRAIN) {
                if (sink.should_drain()) sink.drain();
            }
        } else if constexpr (Sink::NEEDS_DRAIN) {
            if (sink.should_drain()) {
                const auto p0 = Clock::now();
                sink.drain();
                excluded_ns += std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - p0);
            }
        }
    }

    [[maybe_unused]] Clock::time_point wall_end{};
    if constexpr (!MeasureLatency) wall_end = Clock::now();
    if constexpr (Sink::NEEDS_DRAIN) {
        sink.drain();
        res.ring_dropped = sink.dropped;
    }

    res.deep_skipped = parser.stats().deep_updates_skipped - deep_before;
    res.signals = sink.signals - signals_before;
    if (res.signals > 0) {
        res.avg_buy_levels = static_cast<double>(sink.total_buy_levels - buy_before) /
                             static_cast<double>(res.signals);
        res.avg_sell_levels = static_cast<double>(sink.total_sell_levels - sell_before) /
                              static_cast<double>(res.signals);
    }
    res.seeded_symbols = static_cast<uint64_t>(
        std::count(peer_seeded.begin(), peer_seeded.end(), true));

    if constexpr (MeasureLatency) {
        res.all_latency = compute_percentiles(all_lat);
        res.emitted_latency = compute_percentiles(emitted_lat);
    } else {
        const auto measured_ns = std::max(
            std::chrono::nanoseconds{0},
            std::chrono::duration_cast<std::chrono::nanoseconds>(wall_end - wall_start) - excluded_ns);
        const double sec = std::chrono::duration<double>(measured_ns).count();
        res.throughput_msg_s = (sec > 0.0) ? (static_cast<double>(processed) / sec) : 0.0;
        res.emitted_throughput_s = (sec > 0.0) ? (static_cast<double>(res.emitted_ticks) / sec) : 0.0;
    }
    return res;
}

template <typename Sink, typename Parser>
[[nodiscard]] std::optional<ScenarioResult> run_scenario_impl(
    const ScenarioSpec& spec,
    const std::vector<simdjson::padded_string>& frames,
    std::size_t warmup,
    Parser& parser,
    uint64_t& invalidations_counter) {
    const uint64_t inv_before = invalidations_counter;

    auto res = run_pass<true, Sink>(spec, frames, warmup, parser);
    if (!res) return std::nullopt;

    parser.reset();
    const auto tp = run_pass<false, Sink>(spec, frames, warmup, parser);
    if (!tp) return std::nullopt;

    if (tp->emitted_ticks != res->emitted_ticks || tp->signals != res->signals) {
        std::cerr << "\n[ERROR] Pass mismatch in " << spec.name
                  << ": emitted=" << res->emitted_ticks << "/" << tp->emitted_ticks
                  << " signals=" << res->signals << "/" << tp->signals << '\n';
        return std::nullopt;
    }

    res->throughput_msg_s = tp->throughput_msg_s;
    res->emitted_throughput_s = tp->emitted_throughput_s;
    res->invalidations = invalidations_counter - inv_before;
    res->ring_dropped += tp->ring_dropped;

    print_scenario_result(spec.name, warmup, *res, Sink::NEEDS_DRAIN);
    return res;
}

template <typename Parser>
[[nodiscard]] std::optional<ScenarioResult> run_scenario(
    const ScenarioSpec& spec,
    const std::vector<simdjson::padded_string>& frames,
    std::size_t warmup,
    Parser& parser,
    uint64_t& invalidations_counter,
    bool with_ring) {
    return with_ring
        ? run_scenario_impl<RingBenchSink>(spec, frames, warmup, parser, invalidations_counter)
        : run_scenario_impl<BenchSink>(spec, frames, warmup, parser, invalidations_counter);
}

constexpr const char* DEFAULT_OKX_PATH = "benchmarks/data/okx.ndjson";
constexpr const char* DEFAULT_KRAKEN_PATH = "benchmarks/data/kraken.ndjson";
constexpr std::size_t KRAKEN_SUBSCRIBED_DEPTH = 100;
constexpr std::size_t MIN_WARMUP = 50, MAX_WARMUP = 5'000, MIN_FRAMES = MIN_WARMUP + 100;

[[nodiscard]] std::optional<std::vector<simdjson::padded_string>> load_frames(const std::string& path) {
    std::ifstream file(path);
    if (!file) {
        std::cerr << "Failed to open file: " << path << '\n';
        return std::nullopt;
    }
    std::vector<simdjson::padded_string> frames;
    frames.reserve(60'000);
    for (std::string line; std::getline(file, line);) {
        if (!line.empty() && line.back() == '\r') line.pop_back();
        if (!line.empty()) frames.emplace_back(line);
    }
    if (frames.size() < MIN_FRAMES) {
        std::cerr << "Too few frames in file " << path << " (" << frames.size()
                  << "), need at least " << MIN_FRAMES << '\n';
        return std::nullopt;
    }
    return frames;
}

struct BenchOptions {
    std::optional<std::string> okx_path, kraken_path;
    bool with_ring{false}, show_help{false};
};

void print_usage(std::ostream& out, std::string_view prog) {
    out << "Usage:\n"
        << "  " << prog << " [--with-ring] [okx_path [kraken_path]]\n"
        << "  " << prog << " [--with-ring] [--okx <path>] [--kraken <path>]\n"
        << "  " << prog << " -h | --help\n\n"
        << "Options:\n"
        << "  --with-ring   Push signals through SpscRing (capacity="
        << RingBenchSink::RING_CAPACITY << ")\n\n"
        << "Defaults when invoked with no path arguments:\n"
        << "  OKX:    " << DEFAULT_OKX_PATH << "\n  Kraken: " << DEFAULT_KRAKEN_PATH << '\n';
}

[[nodiscard]] std::optional<BenchOptions> parse_args(int argc, char** argv) {
    BenchOptions opts{};
    bool used_flags = false, used_pos = false;
    int pos = 0;
    const std::string_view prog = (argc > 0 && argv[0]) ? argv[0] : "benchmark_l2";
    auto fail = [&](std::string_view msg) -> std::nullopt_t {
        std::cerr << msg << '\n';
        print_usage(std::cerr, prog);
        return std::nullopt;
    };

    for (int i = 1; i < argc; ++i) {
        const std::string_view arg(argv[i]);
        if (arg == "-h" || arg == "--help") { opts.show_help = true; return opts; }
        if (arg == "--with-ring") { opts.with_ring = true; continue; }
        if (arg == "--okx" || arg == "--kraken") {
            if (used_pos) return fail("Cannot mix positional arguments with flags.");
            if (i + 1 >= argc) return fail("Missing path value.");
            used_flags = true;
            (arg == "--okx" ? opts.okx_path : opts.kraken_path) = std::string(argv[++i]);
        } else if (!arg.empty() && arg.front() == '-') {
            return fail("Unknown option.");
        } else {
            if (used_flags) return fail("Cannot mix positional arguments with flags.");
            if (pos >= 2) return fail("Too many positional arguments.");
            used_pos = true;
            (pos++ == 0 ? opts.okx_path : opts.kraken_path) = std::string(arg);
        }
    }
    if (!used_flags) {
        if (!opts.okx_path) opts.okx_path = DEFAULT_OKX_PATH;
        if (!opts.kraken_path) opts.kraken_path = DEFAULT_KRAKEN_PATH;
    }
    return opts;
}

[[nodiscard]] bool validate_result(const char* name, const ScenarioResult& res) {
    if (res.invalidations != 0) {
        std::cerr << "\n[ERROR] Unexpected parser invalidations in " << name
                  << ": " << res.invalidations << '\n';
        return false;
    }
    if (res.emitted_ticks == 0) {
        std::cerr << "\n[ERROR] No ticks emitted in " << name << '\n';
        return false;
    }
    if (res.ring_dropped != 0) {
        std::cerr << "\n[ERROR] Ring dropped signals in " << name
                  << ": " << res.ring_dropped << '\n';
        return false;
    }
    return true;
}

} // namespace

int main(int argc, char** argv) {
    const auto opts = parse_args(argc, argv);
    if (!opts) return 1;
    if (opts->show_help) {
        print_usage(std::cout, (argc > 0 && argv[0]) ? argv[0] : "benchmark_l2");
        return 0;
    }

    std::cout << (opts->with_ring
        ? "[Config] Sink: SpscRing (capacity=" + std::to_string(RingBenchSink::RING_CAPACITY) + ")\n"
        : "[Config] Sink: BenchSink (counters)\n");

    auto run_suite = [&](const char* tag,
                         const std::optional<std::string>& path,
                         const std::array<ScenarioSpec, 2>& specs,
                         auto make_parser) -> bool {
        if (!path) return true;
        const auto frames = load_frames(*path);
        if (!frames) return false;
        const std::size_t warmup = std::clamp<std::size_t>(frames->size() / 10, MIN_WARMUP, MAX_WARMUP);
        std::cout << '[' << tag << "] Loaded " << frames->size()
                  << " frames from " << *path << " (warmup: " << warmup << ")\n";
        bool ok = true;
        for (const auto& spec : specs) {
            uint64_t inv = 0;
            auto parser = make_parser(inv);
            const auto r = run_scenario(spec, *frames, warmup, parser, inv, opts->with_ring);
            if (!r || !validate_result(spec.label, *r)) ok = false;
        }
        return ok;
    };

    const bool ok_okx = run_suite("OKX", opts->okx_path, {{
        {"OKX + ArbitrageEngine (cloned peer — L0 fast-reject)", "OKX cloned peer",
         domain::ExchangeID::OKX, domain::ExchangeID::Kraken, 0, 2'000'000'000},
        {"OKX + ArbitrageEngine (dislocated peer +150 bps — multi-level book_walk)",
         "OKX dislocated peer +150 bps",
         domain::ExchangeID::OKX, domain::ExchangeID::Kraken, 150, 0},
    }}, [](uint64_t& inv) {
        return adapters::exchanges::OkxBookParser([&](domain::SymbolID) { ++inv; });
    });

    const bool ok_krk = run_suite("Kraken", opts->kraken_path, {{
        {"Kraken depth=100 CRC32 + ArbitrageEngine (cloned peer — L0 fast-reject)",
         "Kraken cloned peer",
         domain::ExchangeID::Kraken, domain::ExchangeID::OKX, 0, 2'000'000'000},
        {"Kraken depth=100 CRC32 + ArbitrageEngine (dislocated peer +150 bps — multi-level book_walk)",
         "Kraken dislocated peer +150 bps",
         domain::ExchangeID::Kraken, domain::ExchangeID::OKX, 150, 0},
    }}, [](uint64_t& inv) {
        return adapters::exchanges::KrakenBookParser(
            [&](domain::SymbolID) { ++inv; }, KRAKEN_SUBSCRIBED_DEPTH);
    });

    return (ok_okx && ok_krk) ? 0 : 1;
}
