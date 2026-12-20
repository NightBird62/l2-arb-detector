#include "adapters/exchanges/okx_parser.hpp"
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
#include <string>
#include <vector>

namespace {

struct BenchSink {
    uint64_t signals{0};

    bool on_signal(const domain::ArbitrageSignal&) noexcept {
        ++signals;
        return true;
    }
};
static_assert(domain::SignalSink<BenchSink>);

int64_t percentile(const std::vector<int64_t>& sorted, double p) noexcept {
    if (sorted.empty()) return 0;
    const auto idx = static_cast<std::size_t>(p * static_cast<double>(sorted.size() - 1));
    return sorted[idx];
}

} // namespace

int main(int argc, char** argv) {
    const std::string path = (argc > 1) ? argv[1] : "benchmarks/data/frames.ndjson";

    // 1. Load raw frames into RAM (outside measurement)
    std::ifstream file(path);
    if (!file) {
        std::cerr << "Failed to open file: " << path << '\n';
        return 1;
    }

    std::vector<std::string> frames;
    frames.reserve(60000);
    std::string line;
    while (std::getline(file, line)) {
        if (!line.empty()) {
            frames.push_back(std::move(line));
        }
    }

    constexpr std::size_t WARMUP = 5000;
    if (frames.size() <= WARMUP + 1000) {
        std::cerr << "Too few frames in file (" << frames.size()
                  << "), need > " << (WARMUP + 1000) << '\n';
        return 1;
    }

    // 2. Configure parser and engine (staleness limits disabled for static peer book)
    uint64_t invalidations = 0;
    adapters::exchanges::OkxBookParser parser([&](domain::SymbolID) {
        ++invalidations;
    });

    BenchSink sink{};
    engine::EngineConfig cfg{};
    cfg.max_exchange_staleness_ns = 0;
    cfg.max_symbol_staleness_ns = 0;
    cfg.max_exchange_ts_skew_ms = 0;
    engine::ArbitrageEngine<BenchSink> arb_engine(sink, cfg);

    constexpr auto PEER_EXCHANGE = domain::ExchangeID::Kraken;
    static_assert(PEER_EXCHANGE != domain::ExchangeID::OKX,
                  "PEER_EXCHANGE must differ from OKX");
    std::array<bool, domain::SYMBOL_COUNT> peer_seeded{};

    int64_t fake_ts_ns = 1'000'000'000;
    uint64_t skipped_frames = 0;

    // 3. Warm-up (snapshots + cache warm-up + seed peer book)
    for (std::size_t i = 0; i < WARMUP; ++i) {
        fake_ts_ns += 1'000;
        const auto view = parser.parse_view(frames[i], fake_ts_ns);
        if (!view) {
            ++skipped_frames;
            continue;
        }
        const auto sym_idx = static_cast<std::size_t>(view->symbol);
        if (domain::EXCHANGE_COUNT > 1 && sym_idx < domain::SYMBOL_COUNT && !peer_seeded[sym_idx]) {
            domain::OrderBookView peer_view = *view;
            peer_view.exchange = PEER_EXCHANGE;
            arb_engine.on_tick(peer_view);
            peer_seeded[sym_idx] = true;
        }
        arb_engine.on_tick(*view);
    }

    // 4. End-to-end latency measurement (parse + L2 book update + arbitrage evaluation)
    std::vector<int64_t> latencies_ns;
    latencies_ns.reserve(frames.size() - WARMUP);
    uint64_t measured_ticks = 0;

    const auto wall_start = std::chrono::steady_clock::now();
    for (std::size_t i = WARMUP; i < frames.size(); ++i) {
        fake_ts_ns += 1'000;
        const auto t0 = std::chrono::steady_clock::now();

        const auto view = parser.parse_view(frames[i], fake_ts_ns);
        if (view) {
            arb_engine.on_tick(*view);
        }

        const auto t1 = std::chrono::steady_clock::now();
        if (view) {
            latencies_ns.push_back(
                std::chrono::duration_cast<std::chrono::nanoseconds>(t1 - t0).count());
            ++measured_ticks;
        } else {
            ++skipped_frames;
        }
    }
    const auto wall_end = std::chrono::steady_clock::now();

    // 5. Statistics
    if (latencies_ns.empty()) {
        std::cerr << "No ticks measured\n";
        return 1;
    }
    std::sort(latencies_ns.begin(), latencies_ns.end());
    const double wall_sec = std::chrono::duration<double>(wall_end - wall_start).count();
    const double throughput = static_cast<double>(measured_ticks) / wall_sec;

    std::cout << std::fixed << std::setprecision(2)
              << "Total frames:    " << frames.size() << '\n'
              << "Measured ticks:  " << measured_ticks << '\n'
              << "Skipped (noop):  " << skipped_frames << '\n'
              << "Deep skipped:    " << parser.stats().deep_updates_skipped << '\n'
              << "Invalidations:   " << invalidations << '\n'
              << "Arb signals:     " << sink.signals << '\n'
              << "p50:             " << percentile(latencies_ns, 0.50) << " ns ("
              << (static_cast<double>(percentile(latencies_ns, 0.50)) / 1000.0) << " us)\n"
              << "p95:             " << percentile(latencies_ns, 0.95) << " ns ("
              << (static_cast<double>(percentile(latencies_ns, 0.95)) / 1000.0) << " us)\n"
              << "p99:             " << percentile(latencies_ns, 0.99) << " ns ("
              << (static_cast<double>(percentile(latencies_ns, 0.99)) / 1000.0) << " us)\n"
              << "p99.9:           " << percentile(latencies_ns, 0.999) << " ns ("
              << (static_cast<double>(percentile(latencies_ns, 0.999)) / 1000.0) << " us)\n"
              << "Throughput:      " << static_cast<uint64_t>(throughput) << " msg/s\n";

    return 0;
}
