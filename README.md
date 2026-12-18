# crypto_bot

A C++20 cross-exchange spot arbitrage detector that ingests live public order book feeds from OKX (WebSocket v5 `books`, 400-level) and Kraken (WebSocket v2 `book`, 100-level) across 14 EUR and USDC trading pairs. It maintains synchronized local L2 order books with sequence/checksum validation, walks overlapping depth using fixed-point integer arithmetic, and prints fee-adjusted arbitrage signals to stdout.

## Architecture

```
OKX WS v5 / Kraken WS v2 (TLS WebSocket, Boost.Beast)
    |
    v
Exchange Parsers (simdjson On Demand, seqId / CRC32 validation, local L2 book)
    |
    v
OrderBookTick (top 50 bids/asks, int64 fixed-point @ 10^8)
    |
    v
ArbitrageEngine (symbol-major book matrix, staleness/cooldown gates, depth walk)
    |
    v
ConsoleSignalSink (stdout)
```

- `src/adapters/network/`: Async TLS WebSocket client (`ws_client.hpp`) and per-symbol resubscribe, quarantine, and stream-wide reconnect logic (`stream_recovery.hpp`).
- `src/adapters/exchanges/`: Stateful `OkxBookParser` and `KrakenBookParser`, exact decimal string parser, symbol mapping, and IEEE 802.3 CRC32 helper.
- `src/domain/`: Fixed-point math (`types.hpp`), `OrderBookTick` / `ArbitrageSignal` structs (`order_book.hpp`), and C++20 concepts (`ports.hpp`).
- `src/engine/`: `ArbitrageEngine`, two-pointer depth walk (`book_walk.hpp`), and `EngineConfig`.
- `src/app/`: CLI option parsing and `ArbitrageApp` wiring.
- `tests/`: Unit and audit test suites (`audit_tests.cpp`, `engine_tests.cpp`).

## Key Technical Details

- **C++20 with strict warnings**: Compiled with `-Wall -Wextra -Wpedantic` and warnings treated as errors (`COMPILE_WARNING_AS_ERROR ON`), with `CMAKE_CXX_EXTENSIONS OFF`.
- **Single-threaded async I/O**: A single `boost::asio::io_context` drives both `Boost.Beast` TLS WebSocket connections with `OpenSSL` peer certificate and hostname verification, `TCP_NODELAY`, application-level ping/pong watchdogs, and exponential-backoff reconnection.
- **Order book integrity**: `OkxBookParser` enforces `seqId`/`prevSeqId` continuity; `KrakenBookParser` verifies Kraken's top-10 level CRC32 checksum. Both parse frames with `simdjson::ondemand` and invalidate/recover affected symbols on gaps, checksum mismatches, or crossed books.
- **Conservative fixed-point arithmetic**: Prices, quantities, and fee rates are represented as `int64_t` scaled by `10^8`, using 128-bit integer accumulators (`__int128` / `unsigned __int128`) during VWAP and notional calculations. Rounding is always conservative (ceil on buys and fees, floor on sells and quantities).
- **Zero-allocation hot path**: `OrderBookTick` (50 levels per side) and `ArbitrageSignal` (128 bytes, 64-byte cache-line aligned) are trivially copyable. `ArbitrageEngine` stores snapshots in a symbol-major matrix and performs no heap allocations after construction.

## Build & Run

### Dependencies

- CMake >= 3.25
- C++20 compiler with `__int128` support (64-bit GCC or Clang)
- `simdjson` (CMake config package)
- `Boost.Beast` / `Boost.Asio` (`boost_beast` CMake config package)
- `OpenSSL` (`OpenSSL::SSL`, `OpenSSL::Crypto`)

### Build and Test

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
ctest --test-dir build --output-on-failure
```

### Run

```bash
./build/bot
```

Supported CLI flags (`./build/bot --help`):

- `--zero-fees`: Set all exchange taker fees to 0 bps (defaults: OKX 10 bps, Kraken 25 bps).
- `--min-spread <bps>`: Minimum net spread in bps (default: `5`; negative values allowed for smoke tests).
- `--min-notional <q>`: Minimum buy notional in quote units (default: `10`).
- `--max-notional <q>`: Maximum buy notional in quote units (`0` = uncapped, default: `0`).
- `--cooldown-ms <ms>`: Per-direction signal cooldown in milliseconds (default: `2000`).

## Benchmarks

End-to-end hot-path latency (`OkxBookParser::parse` with `simdjson`, 400-level L2 order book maintenance, and `ArbitrageEngine::on_tick` bidirectional fixed-point evaluation against a seeded peer book), measured on 50,000 recorded OKX L2 frames (5,000 warm-up, 45,000 measured, 0 sequence invalidations).

- **CPU**: AMD Ryzen 5 8645HS (single-core pinned via `taskset -c 0`)
- **Build**: Release (`-O3 -march=native -DNDEBUG`)

| Metric | Value |
| --- | --- |
| `p50` | `3.56 µs` |
| `p95` | `9.50 µs` |
| `p99` | `16.62 µs` |
| `p99.9` | `26.12 µs` |
| `Throughput` | `~196,365 msg/s` |

### Reproduce

1. Record live OKX L2 frames for `BTC-USDC`, `ETH-USDC`:

```bash
cd benchmarks && uv run --with websockets python record_frames.py && cd ..
```

2. Build the benchmark target:

```bash
cmake -B build-bench -DCMAKE_BUILD_TYPE=Release -DCMAKE_CXX_FLAGS_RELEASE="-O3 -march=native -DNDEBUG" -DCMAKE_TOOLCHAIN_FILE=./vcpkg/scripts/buildsystems/vcpkg.cmake -DBUILD_BENCHMARKS=ON && cmake --build build-bench --target benchmark_l2 -j
```

3. Run pinned to a single core:

```bash
taskset -c 0 ./build-bench/benchmark_l2 benchmarks/data/frames.ndjson
```

## Current Limitations

- **Detection only**: Signals are formatted and printed to stdout via `ConsoleSignalSink`. There is no live order execution, private exchange API integration, balance/inventory tracking, or risk management.
- **Two active exchanges**: Only OKX and Kraken public feeds are implemented; `Bitvavo` and `Bybit` are defined in `domain::ExchangeID` as placeholders only.
- **Compile-time symbol list**: The 14 tracked EUR/USDC spot pairs are hardcoded in `src/domain/types.hpp` and `src/adapters/exchanges/symbol_map.hpp`.
- **No persistence or telemetry**: Output goes strictly to stdout and stderr, with no tick recording, replay tooling, or metrics export.
