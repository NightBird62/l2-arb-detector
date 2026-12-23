#include "common/spsc_ring.hpp"
#include "exchange_test_fixtures.hpp"
#include "test_harness.hpp"
#include "tick_printer.hpp"
#include "adapters/console/signal_printer.hpp"
#include "adapters/exchanges/crc32.hpp"
#include "adapters/exchanges/fixed_point_parser.hpp"
#include "adapters/exchanges/kraken_parser.hpp"
#include "adapters/exchanges/okx_parser.hpp"
#include "adapters/exchanges/symbol_map.hpp"
#include "adapters/network/stream_recovery.hpp"
#include "domain/order_book.hpp"
#include "domain/ports.hpp"
#include "domain/types.hpp"
#include "engine/arbitrage_engine.hpp"
#include "engine/config.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <limits>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

namespace {

using test_harness::CountingSignalSink;
using test_harness::StreamRedirect;
using test_harness::check;
using test_harness::check_eq;

// 1. domain/order_book.hpp compile-time & runtime layout checks
// ============================================================================
constexpr std::size_t EXPECTED_TICK_SIZE =
    24 + 2 * domain::BOOK_DEPTH * sizeof(domain::PriceLevel);
constexpr std::size_t EXPECTED_ASKS_OFFSET =
    24 + domain::BOOK_DEPTH * sizeof(domain::PriceLevel);
static_assert(sizeof(domain::PriceLevel) == 16, "PriceLevel must be 16 bytes");
static_assert(alignof(domain::PriceLevel) == 8, "PriceLevel alignment must be 8");
static_assert(sizeof(domain::OrderBookTick) == EXPECTED_TICK_SIZE, "OrderBookTick size mismatch");
static_assert(alignof(domain::OrderBookTick) == 8, "OrderBookTick alignment must be 8");
static_assert(std::is_trivially_copyable_v<domain::OrderBookTick>,
              "OrderBookTick must be trivially copyable");
static_assert(std::is_trivially_copyable_v<domain::ArbitrageSignal>,
              "ArbitrageSignal must be trivially copyable");
static_assert(std::is_standard_layout_v<domain::OrderBookTick>,
              "OrderBookTick must be standard layout for offsetof");

void test_order_book_layout() {
    std::cout << "\n--- OrderBookTick Layout Tests ---\n";
    check_eq(sizeof(domain::PriceLevel), std::size_t{16}, "sizeof(PriceLevel) == 16");
    check_eq(sizeof(domain::OrderBookTick), EXPECTED_TICK_SIZE,
             "sizeof(OrderBookTick) == 24 + 2 * BOOK_DEPTH * 16");
    check_eq(alignof(domain::OrderBookTick), std::size_t{8}, "alignof(OrderBookTick) == 8");
    check(std::is_trivially_copyable_v<domain::OrderBookTick>, "OrderBookTick is trivially copyable");
    check(std::is_trivially_copyable_v<domain::ArbitrageSignal>, "ArbitrageSignal is trivially copyable");
    check(std::is_standard_layout_v<domain::ArbitrageSignal>, "ArbitrageSignal is standard layout");
    check_eq(sizeof(domain::ArbitrageSignal), std::size_t{128}, "sizeof(ArbitrageSignal) == 128");
    check_eq(alignof(domain::ArbitrageSignal), std::size_t{64}, "alignof(ArbitrageSignal) == 64");
    check_eq(domain::EXCHANGE_COUNT, std::size_t{4}, "EXCHANGE_COUNT == 4");
    check(domain::exchange_to_string(domain::ExchangeID::Bitvavo) == "Bitvavo", "exchange_to_string(Bitvavo)");
    check(domain::exchange_to_string(domain::ExchangeID::OKX) == "OKX", "exchange_to_string(OKX)");
    check(domain::exchange_to_string(domain::ExchangeID::Bybit) == "Bybit", "exchange_to_string(Bybit)");
    check(domain::exchange_to_string(domain::ExchangeID::Kraken) == "Kraken", "exchange_to_string(Kraken)");
    check(domain::exchange_to_string(domain::ExchangeID::Count) == "UNKNOWN", "exchange_to_string(Count) == UNKNOWN");

    struct DummyConsumer {
        void on_tick(const domain::OrderBookTick&) {}
        void invalidate_exchange(domain::ExchangeID) {}
        void invalidate_symbol(domain::ExchangeID, domain::SymbolID) {}
    };
    static_assert(domain::MarketDataConsumer<DummyConsumer>);
    check(domain::MarketDataConsumer<DummyConsumer>, "MarketDataConsumer concept satisfied");

    check_eq(offsetof(domain::OrderBookTick, exchange), std::size_t{0}, "offsetof(exchange) == 0");
    check_eq(offsetof(domain::OrderBookTick, symbol), std::size_t{2}, "offsetof(symbol) == 2");
    check_eq(offsetof(domain::OrderBookTick, bid_count), std::size_t{4}, "offsetof(bid_count) == 4");
    check_eq(offsetof(domain::OrderBookTick, ask_count), std::size_t{5}, "offsetof(ask_count) == 5");
    check_eq(offsetof(domain::OrderBookTick, local_recv_ts_ns), std::size_t{8}, "offsetof(local_recv_ts_ns) == 8");
    check_eq(offsetof(domain::OrderBookTick, exchange_ts_ms), std::size_t{16}, "offsetof(exchange_ts_ms) == 16");
    check_eq(offsetof(domain::OrderBookTick, bids), std::size_t{24}, "offsetof(bids) == 24");
    check_eq(offsetof(domain::OrderBookTick, asks), EXPECTED_ASKS_OFFSET,
             "offsetof(asks) == 24 + BOOK_DEPTH * 16");
}

// ============================================================================
// 2. domain/types.hpp conversion & edge-case tests
// ============================================================================
void test_types_conversions() {
    using namespace domain;
    std::cout << "\n--- domain/types.hpp Conversion Tests ---\n";

    // bps_to_fixed_fee
    check_eq(bps_to_fixed_fee(0), int64_t{0}, "bps_to_fixed_fee(0) == 0");
    check_eq(bps_to_fixed_fee(1), int64_t{10'000}, "bps_to_fixed_fee(1) == 10000");
    check_eq(bps_to_fixed_fee(10), int64_t{100'000}, "bps_to_fixed_fee(10) == 100000");
    check_eq(bps_to_fixed_fee(25), int64_t{250'000}, "bps_to_fixed_fee(25) == 250000");
    check_eq(bps_to_fixed_fee(-1), int64_t{0}, "bps_to_fixed_fee(-1) == 0");
    check_eq(bps_to_fixed_fee(-100), int64_t{0}, "bps_to_fixed_fee(-100) == 0");
    check_eq(bps_to_fixed_fee(std::numeric_limits<int64_t>::min()), int64_t{0}, "bps_to_fixed_fee(INT64_MIN) == 0");

    // 128-bit mul_div_floor / mul_div_ceil
    check_eq(mul_div_floor(10, 20, 5).value_or(-1), int64_t{40}, "mul_div_floor exact division");
    check_eq(mul_div_ceil(10, 20, 5).value_or(-1), int64_t{40}, "mul_div_ceil exact division");
    check_eq(mul_div_floor(10, 1, 3).value_or(-1), int64_t{3}, "mul_div_floor floors remainder");
    check_eq(mul_div_ceil(10, 1, 3).value_or(-1), int64_t{4}, "mul_div_ceil ceils remainder");
    check_eq(mul_div_floor(0, 12345, 7).value_or(-1), int64_t{0}, "mul_div_floor zero numerator");
    check_eq(mul_div_ceil(0, 12345, 7).value_or(-1), int64_t{0}, "mul_div_ceil zero numerator");

    // 10^8 * 10^8 scale product that overflows int64_t intermediate (84210.12345678 * 12.5)
    constexpr int64_t btc_price = 8'421'012'345'678; // 84210.12345678 * 10^8
    constexpr int64_t btc_qty   = 1'250'000'000;     // 12.5 * 10^8
    // Exact notional: 84210.12345678 * 12.5 = 1052626.54320975 -> 105262654320975
    check_eq(mul_div_floor(btc_price, btc_qty, QTY_SCALE).value_or(-1),
             int64_t{105'262'654'320'975},
             "mul_div_floor handles 10^8 * 10^8 BTC notional without int64 overflow");
    check_eq(mul_div_ceil(btc_price, btc_qty, QTY_SCALE).value_or(-1),
             int64_t{105'262'654'320'975},
             "mul_div_ceil handles 10^8 * 10^8 exact BTC notional without int64 overflow");

    // Non-exact 10^8 * 10^8 product: 84210.12345679 * 0.00000001 = 0.0008421012345679 -> floor 84210, ceil 84211
    check_eq(mul_div_floor(8'421'012'345'679, 1, QTY_SCALE).value_or(-1),
             int64_t{84'210},
             "mul_div_floor 10^8 scale fractional floors");
    check_eq(mul_div_ceil(8'421'012'345'679, 1, QTY_SCALE).value_or(-1),
             int64_t{84'211},
             "mul_div_ceil 10^8 scale fractional ceils");

    // Extreme boundary near INT64_MAX
    constexpr int64_t i64_max = std::numeric_limits<int64_t>::max();
    constexpr int64_t i64_min = std::numeric_limits<int64_t>::min();
    check_eq(mul_div_floor(i64_max, i64_max, i64_max).value_or(-1), i64_max,
             "mul_div_floor(INT64_MAX, INT64_MAX, INT64_MAX) == INT64_MAX");
    check_eq(mul_div_ceil(i64_max, i64_max, i64_max).value_or(-1), i64_max,
             "mul_div_ceil(INT64_MAX, INT64_MAX, INT64_MAX) == INT64_MAX");
    check(!mul_div_floor(i64_max, i64_max, i64_max - 1).has_value(),
          "mul_div_floor overflow beyond INT64_MAX returns nullopt");
    check(!mul_div_ceil(i64_max, i64_max, i64_max - 1).has_value(),
          "mul_div_ceil overflow beyond INT64_MAX returns nullopt");
    // Boundary where floor == INT64_MAX (fits), but ceil == INT64_MAX + 1 (overflows)
    // (i64_max * 2 + 1) / 2 -> write as a = i64_max, b = 3, denom = 3 gives exact i64_max;
    // try a = (i64_max / 2) * 2 + 1 == i64_max (odd), b = 2 -> 2*i64_max; try a = i64_max, b = 3, denom = 2 -> overflows both.
    // Exact boundary: a = i64_max, b = 100000001, denom = 100000000 -> overflows both;
    // For floor == i64_max and ceil == i64_max + 1: prod = i64_max * d + r (0 < r < d).
    // Note i64_max = 2^63 - 1 = 7 * 73 * 127 * 337 * 92737 * 649657.
    // Pick a = i64_max, b = 2, denom = 2 -> exact; pick a = i64_max, b = 2, denom = 3 -> fits.
    // Pick a = 3'037'000'500 (sqrt(INT64_MAX) ~= 3037000499.976): 3037000500^2 > INT64_MAX.
    // Specifically: if d = 2, prod = 2*i64_max + 1 = (2^64 - 1) = 3 * 5 * 17 * 257 * 65537 * 641 * 6700417
    // Factor: a = 4'294'967'295 (2^32 - 1), b = 4'294'967'297 (2^32 + 1) -> prod = 2^64 - 1 = 2 * INT64_MAX + 1!
    constexpr int64_t f1 = 4'294'967'295; // 2^32 - 1
    constexpr int64_t f2 = 4'294'967'297; // 2^32 + 1
    check_eq(mul_div_floor(f1, f2, 2).value_or(-1), i64_max,
             "mul_div_floor((2^64-1)/2) == INT64_MAX");
    check(!mul_div_ceil(f1, f2, 2).has_value(),
          "mul_div_ceil((2^64-1)/2) overflows INT64_MAX and returns nullopt");

    // Invalid inputs to mul_div_*
    check(!mul_div_floor(10, 20, 0).has_value(), "mul_div_floor denom == 0 returns nullopt");
    check(!mul_div_ceil(10, 20, 0).has_value(), "mul_div_ceil denom == 0 returns nullopt");
    check(!mul_div_floor(10, 20, -1).has_value(), "mul_div_floor denom < 0 returns nullopt");
    check(!mul_div_ceil(10, 20, -1).has_value(), "mul_div_ceil denom < 0 returns nullopt");
    check(!mul_div_floor(-1, 20, 5).has_value(), "mul_div_floor negative a returns nullopt");
    check(!mul_div_ceil(10, -1, 5).has_value(), "mul_div_ceil negative b returns nullopt");
    check(!mul_div_floor(i64_min, 1, 1).has_value(), "mul_div_floor INT64_MIN returns nullopt");
    check(!mul_div_ceil(1, i64_min, 1).has_value(), "mul_div_ceil INT64_MIN returns nullopt");

    // 128-bit div_u128_floor / div_u128_ceil
    check_eq(div_u128_floor(uint128_t{100}, 25).value_or(-1), int64_t{4},
             "div_u128_floor exact division");
    check_eq(div_u128_ceil(uint128_t{100}, 25).value_or(-1), int64_t{4},
             "div_u128_ceil exact division");
    check_eq(div_u128_floor(uint128_t{101}, 25).value_or(-1), int64_t{4},
             "div_u128_floor fractional remainder=1 floors");
    check_eq(div_u128_ceil(uint128_t{101}, 25).value_or(-1), int64_t{5},
             "div_u128_ceil fractional remainder=1 ceils");
    check_eq(div_u128_floor(uint128_t{124}, 25).value_or(-1), int64_t{4},
             "div_u128_floor fractional remainder=denom-1 floors");
    check_eq(div_u128_ceil(uint128_t{124}, 25).value_or(-1), int64_t{5},
             "div_u128_ceil fractional remainder=denom-1 ceils");
    check_eq(div_u128_floor(uint128_t{0}, 1).value_or(-1), int64_t{0},
             "div_u128_floor zero numerator == 0");
    check_eq(div_u128_ceil(uint128_t{0}, 1).value_or(-1), int64_t{0},
             "div_u128_ceil zero numerator == 0");
    check_eq(div_u128_floor(uint128_t{0}, i64_max).value_or(-1), int64_t{0},
             "div_u128_floor zero numerator with INT64_MAX denom == 0");
    check_eq(div_u128_ceil(uint128_t{0}, i64_max).value_or(-1), int64_t{0},
             "div_u128_ceil zero numerator with INT64_MAX denom == 0");

    // >64-bit numerator exact and fractional division
    const uint128_t btc_notional_scaled =
        static_cast<uint128_t>(btc_price) * static_cast<uint128_t>(btc_qty);
    check_eq(div_u128_floor(btc_notional_scaled, QTY_SCALE).value_or(-1),
             int64_t{105'262'654'320'975},
             "div_u128_floor handles >64-bit exact BTC notional");
    check_eq(div_u128_ceil(btc_notional_scaled, QTY_SCALE).value_or(-1),
             int64_t{105'262'654'320'975},
             "div_u128_ceil handles >64-bit exact BTC notional");
    check_eq(div_u128_floor(btc_notional_scaled + 1, QTY_SCALE).value_or(-1),
             int64_t{105'262'654'320'975},
             "div_u128_floor handles >64-bit fractional BTC notional");
    check_eq(div_u128_ceil(btc_notional_scaled + 1, QTY_SCALE).value_or(-1),
             int64_t{105'262'654'320'976},
             "div_u128_ceil handles >64-bit fractional BTC notional");

    // Invalid denominators (denom <= 0)
    check(!div_u128_floor(uint128_t{10}, 0).has_value(), "div_u128_floor denom == 0 returns nullopt");
    check(!div_u128_ceil(uint128_t{10}, 0).has_value(), "div_u128_ceil denom == 0 returns nullopt");
    check(!div_u128_floor(uint128_t{0}, 0).has_value(), "div_u128_floor 0/0 returns nullopt");
    check(!div_u128_ceil(uint128_t{0}, 0).has_value(), "div_u128_ceil 0/0 returns nullopt");
    check(!div_u128_floor(uint128_t{10}, -1).has_value(), "div_u128_floor denom == -1 returns nullopt");
    check(!div_u128_ceil(uint128_t{10}, -1).has_value(), "div_u128_ceil denom == -1 returns nullopt");
    check(!div_u128_floor(uint128_t{10}, i64_min).has_value(), "div_u128_floor denom == INT64_MIN returns nullopt");
    check(!div_u128_ceil(uint128_t{10}, i64_min).has_value(), "div_u128_ceil denom == INT64_MIN returns nullopt");

    // INT64_MAX exact boundary and overflow rejection
    const uint128_t u_i64_max = static_cast<uint128_t>(i64_max);
    check_eq(div_u128_floor(u_i64_max, 1).value_or(-1), i64_max,
             "div_u128_floor(INT64_MAX, 1) == INT64_MAX");
    check_eq(div_u128_ceil(u_i64_max, 1).value_or(-1), i64_max,
             "div_u128_ceil(INT64_MAX, 1) == INT64_MAX");
    check(!div_u128_floor(u_i64_max + 1, 1).has_value(),
          "div_u128_floor(INT64_MAX + 1, 1) overflows and returns nullopt");
    check(!div_u128_ceil(u_i64_max + 1, 1).has_value(),
          "div_u128_ceil(INT64_MAX + 1, 1) overflows and returns nullopt");
    check_eq(div_u128_floor(u_i64_max * 1000, 1000).value_or(-1), i64_max,
             "div_u128_floor(INT64_MAX * 1000, 1000) == INT64_MAX");
    check_eq(div_u128_ceil(u_i64_max * 1000, 1000).value_or(-1), i64_max,
             "div_u128_ceil(INT64_MAX * 1000, 1000) == INT64_MAX");
    check_eq(div_u128_floor(u_i64_max * 1000 + 1, 1000).value_or(-1), i64_max,
             "div_u128_floor(INT64_MAX * 1000 + 1, 1000) == INT64_MAX");
    check(!div_u128_ceil(u_i64_max * 1000 + 1, 1000).has_value(),
          "div_u128_ceil(INT64_MAX * 1000 + 1, 1000) overflows INT64_MAX");
    check_eq(div_u128_floor(u_i64_max * 1000 + 999, 1000).value_or(-1), i64_max,
             "div_u128_floor(INT64_MAX * 1000 + 999, 1000) == INT64_MAX");
    check(!div_u128_ceil(u_i64_max * 1000 + 999, 1000).has_value(),
          "div_u128_ceil(INT64_MAX * 1000 + 999, 1000) overflows INT64_MAX");
    check(!div_u128_floor((u_i64_max + 1) * 1000, 1000).has_value(),
          "div_u128_floor((INT64_MAX + 1) * 1000, 1000) returns nullopt");
    check(!div_u128_ceil((u_i64_max + 1) * 1000, 1000).has_value(),
          "div_u128_ceil((INT64_MAX + 1) * 1000, 1000) returns nullopt");
    const uint128_t u128_max = ~uint128_t{0};
    check(!div_u128_floor(u128_max, 1).has_value(),
          "div_u128_floor(UINT128_MAX, 1) returns nullopt");
    check(!div_u128_ceil(u128_max, 1).has_value(),
          "div_u128_ceil(UINT128_MAX, 1) returns nullopt");
    check(!div_u128_floor(u128_max, i64_max).has_value(),
          "div_u128_floor(UINT128_MAX, INT64_MAX) returns nullopt");
    check(!div_u128_ceil(u128_max, i64_max).has_value(),
          "div_u128_ceil(UINT128_MAX, INT64_MAX) returns nullopt");

    // Fee-adjusted effective price helpers
    const int64_t fee_10bps = bps_to_fixed_fee(10); // 100,000 (0.10%)
    const int64_t fee_25bps = bps_to_fixed_fee(25); // 250,000 (0.25%)
    check_eq(apply_taker_fee_buy(100'000'000, 0).value_or(-1), int64_t{100'000'000},
             "apply_taker_fee_buy zero fee leaves price unchanged");
    check_eq(apply_taker_fee_sell(100'000'000, 0).value_or(-1), int64_t{100'000'000},
             "apply_taker_fee_sell zero fee leaves price unchanged");
    check_eq(apply_taker_fee_buy(100'000'000, fee_10bps).value_or(-1), int64_t{100'100'000},
             "apply_taker_fee_buy 10 bps on 1.0 == 1.001");
    check_eq(apply_taker_fee_sell(100'000'000, fee_10bps).value_or(-1), int64_t{99'900'000},
             "apply_taker_fee_sell 10 bps on 1.0 == 0.999");
    check_eq(apply_taker_fee_buy(1, fee_10bps).value_or(-1), int64_t{2},
             "apply_taker_fee_buy conservatively ceils 1 satoshi -> 2");
    check_eq(apply_taker_fee_sell(1, fee_10bps).value_or(-1), int64_t{0},
             "apply_taker_fee_sell conservatively floors 1 satoshi -> 0");
    // BTC-scale price * (FEE_SCALE + fee_25bps) overflows int64_t; verify 128-bit exactness:
    // 84210.12345678 * 1.0025 = 84420.64876542195 -> ceil 8442064876543
    // 84210.12345678 * 0.9975 = 83999.59814813805 -> floor 8399959814813
    check_eq(apply_taker_fee_buy(btc_price, fee_25bps).value_or(-1), int64_t{8'442'064'876'543},
             "apply_taker_fee_buy BTC-scale 25 bps ceils without overflow");
    check_eq(apply_taker_fee_sell(btc_price, fee_25bps).value_or(-1), int64_t{8'399'959'814'813},
             "apply_taker_fee_sell BTC-scale 25 bps floors without overflow");
    check(!apply_taker_fee_buy(0, fee_10bps).has_value(), "apply_taker_fee_buy price <= 0 rejected");
    check(!apply_taker_fee_sell(0, fee_10bps).has_value(), "apply_taker_fee_sell price <= 0 rejected");
    check(!apply_taker_fee_buy(100'000'000, -1).has_value(), "apply_taker_fee_buy negative fee rejected");
    check(!apply_taker_fee_sell(100'000'000, -1).has_value(), "apply_taker_fee_sell negative fee rejected");
    check(!apply_taker_fee_buy(100'000'000, FEE_SCALE).has_value(), "apply_taker_fee_buy fee >= 100% rejected");
    check(!apply_taker_fee_sell(100'000'000, FEE_SCALE).has_value(), "apply_taker_fee_sell fee >= 100% rejected");
    check(!apply_taker_fee_buy(i64_max, fee_10bps).has_value(), "apply_taker_fee_buy overflow rejected");
}

// ============================================================================
// 3. fixed_point_parser.hpp edge-case tests
// ============================================================================
void test_fixed_point_parser() {
    using namespace adapters::exchanges;
    using domain::OrderType;
    std::cout << "\n--- fixed_point_parser.hpp Tests ---\n";

    check_eq(parse_scaled_decimal("12345.67890123", OrderType::Ask, false).value_or(-1), int64_t{1'234'567'890'123},
             "parse_scaled_decimal exact 8 decimals Ask");
    check_eq(parse_scaled_decimal("12345.67890123", OrderType::Bid, false).value_or(-1), int64_t{1'234'567'890'123},
             "parse_scaled_decimal exact 8 decimals Bid");
    check_eq(parse_scaled_decimal("12345.678901231", OrderType::Ask, false).value_or(-1), int64_t{1'234'567'890'124},
             "parse_scaled_decimal 9th nonzero digit Ask ceils");
    check_eq(parse_scaled_decimal("12345.678901239", OrderType::Bid, false).value_or(-1), int64_t{1'234'567'890'123},
             "parse_scaled_decimal 9th nonzero digit Bid floors");
    check_eq(parse_scaled_decimal("100.00000000000000", OrderType::Ask, false).value_or(-1), int64_t{10'000'000'000},
             "parse_scaled_decimal trailing zeros beyond 8 decimals Ask does not ceil");
    check_eq(parse_scaled_decimal("0.000000001", OrderType::Ask, false).value_or(-1), int64_t{1},
             "parse_scaled_decimal sub-1e-8 Ask ceils to 1");
    check(!parse_scaled_decimal("0.000000001", OrderType::Bid, false).has_value(),
          "parse_scaled_decimal sub-1e-8 Bid returns nullopt");

    check_eq(parse_scaled_decimal("0", OrderType::Bid, true).value_or(-1), int64_t{0},
             "parse_scaled_decimal(\"0\", allow_zero=true) == 0");
    check_eq(parse_scaled_decimal("0.0", OrderType::Bid, true).value_or(-1), int64_t{0},
             "parse_scaled_decimal(\"0.0\", allow_zero=true) == 0");
    check_eq(parse_scaled_decimal("0.00000000", OrderType::Bid, true).value_or(-1), int64_t{0},
             "parse_scaled_decimal(\"0.00000000\", allow_zero=true) == 0");
    check_eq(parse_scaled_decimal("0.000000001", OrderType::Bid, true).value_or(-1), int64_t{0},
             "parse_scaled_decimal(\"0.000000001\", allow_zero=true) floors to 0");
    check_eq(parse_scaled_decimal("1.234567899", OrderType::Bid, true).value_or(-1), int64_t{123'456'789},
             "parse_scaled_decimal positive floors 9th decimal");
    check(!parse_scaled_decimal(".", OrderType::Bid, true).has_value(),
          "parse_scaled_decimal(\".\", allow_zero=true) rejects bare dot");
    check(!parse_scaled_decimal("", OrderType::Bid, true).has_value(),
          "parse_scaled_decimal(\"\", allow_zero=true) rejects empty");
    check(!parse_scaled_decimal("abc", OrderType::Bid, true).has_value(),
          "parse_scaled_decimal(\"abc\", allow_zero=true) rejects non-digits");
    check(!parse_scaled_decimal("1.2a", OrderType::Bid, true).has_value(),
          "parse_scaled_decimal(\"1.2a\", allow_zero=true) rejects trailing non-digit");
    check(!parse_scaled_decimal("0..0", OrderType::Bid, true).has_value(),
          "parse_scaled_decimal(\"0..0\", allow_zero=true) rejects multiple dots");
    check(!parse_scaled_decimal("-0", OrderType::Bid, true).has_value(),
          "parse_scaled_decimal(\"-0\", allow_zero=true) rejects negative sign");
    check(!parse_scaled_decimal(" 0", OrderType::Bid, true).has_value(),
          "parse_scaled_decimal(\" 0\", allow_zero=true) rejects whitespace");

    check(!parse_scaled_decimal("", OrderType::Ask, false).has_value(), "parse_scaled_decimal empty returns nullopt");
    check(!parse_scaled_decimal(".", OrderType::Ask, false).has_value(), "parse_scaled_decimal \".\" returns nullopt");
    check(!parse_scaled_decimal("1.2.3", OrderType::Ask, false).has_value(), "parse_scaled_decimal \"1.2.3\" returns nullopt");
    check(!parse_scaled_decimal("-1.5", OrderType::Ask, false).has_value(), "parse_scaled_decimal negative returns nullopt");
    check(!parse_scaled_decimal("1e-5", OrderType::Ask, false).has_value(), "parse_scaled_decimal scientific notation returns nullopt");
    check(!parse_scaled_decimal("92233720368", OrderType::Ask, false).has_value(), "parse_scaled_decimal overflow rejected");
    check_eq(parse_scaled_decimal("92233720367.999999991", OrderType::Ask, false).value_or(-1),
             int64_t{9'223'372'036'800'000'000},
             "parse_scaled_decimal max safe value + ceil does not overflow");

    // Scientific-notation exact integer parsing & conservative rounding (parse_numeric_*)
    check_eq(parse_numeric_qty("9.999999999e-9").value_or(-1), int64_t{0},
             "parse_numeric_qty(\"9.999999999e-9\") floors to 0");
    check(!parse_numeric_price("9.999999999e-9", OrderType::Bid).has_value(),
          "parse_numeric_price(\"9.999999999e-9\", Bid) floors to 0 -> nullopt");
    check_eq(parse_numeric_price("9.999999999e-9", OrderType::Ask).value_or(-1), int64_t{1},
             "parse_numeric_price(\"9.999999999e-9\", Ask) ceils to 1");

    check_eq(parse_numeric_price("1.000000000000001e0", OrderType::Ask).value_or(-1),
             int64_t{100'000'001},
             "parse_numeric_price(\"1.000000000000001e0\", Ask) ceils to 100000001");
    check_eq(parse_numeric_price("1.000000000000001e0", OrderType::Bid).value_or(-1),
             int64_t{100'000'000},
             "parse_numeric_price(\"1.000000000000001e0\", Bid) floors to 100000000");
    check_eq(parse_numeric_qty("1.000000000000001e0").value_or(-1),
             int64_t{100'000'000},
             "parse_numeric_qty(\"1.000000000000001e0\") floors to 100000000");

    check_eq(parse_numeric_price("1e-8", OrderType::Ask).value_or(-1), int64_t{1},
             "parse_numeric_price(\"1e-8\", Ask) == 1");
    check_eq(parse_numeric_price("1e-8", OrderType::Bid).value_or(-1), int64_t{1},
             "parse_numeric_price(\"1e-8\", Bid) == 1");
    check_eq(parse_numeric_qty("1e-8").value_or(-1), int64_t{1},
             "parse_numeric_qty(\"1e-8\") == 1");

    check_eq(parse_numeric_price("1e-9", OrderType::Ask).value_or(-1), int64_t{1},
             "parse_numeric_price(\"1e-9\", Ask) ceils to 1");
    check(!parse_numeric_price("1e-9", OrderType::Bid).has_value(),
          "parse_numeric_price(\"1e-9\", Bid) underflows to nullopt");
    check_eq(parse_numeric_qty("1e-9").value_or(-1), int64_t{0},
             "parse_numeric_qty(\"1e-9\") floors to 0");

    check_eq(parse_numeric_price("1e-500", OrderType::Ask).value_or(-1), int64_t{1},
             "parse_numeric_price(\"1e-500\", Ask) ceils tiny positive to 1");
    check(!parse_numeric_price("1e-500", OrderType::Bid).has_value(),
          "parse_numeric_price(\"1e-500\", Bid) underflows to nullopt");
    check_eq(parse_numeric_qty("1e-500").value_or(-1), int64_t{0},
             "parse_numeric_qty(\"1e-500\") floors tiny positive to 0");

    check_eq(parse_numeric_price("1.5e2", OrderType::Bid).value_or(-1), int64_t{15'000'000'000},
             "parse_numeric_price(\"1.5e2\", Bid) == 150e8");
    check_eq(parse_numeric_price("2.5E-6", OrderType::Ask).value_or(-1), int64_t{250},
             "parse_numeric_price(\"2.5E-6\", Ask) == 250");
    check_eq(parse_numeric_qty("0.00000000000000000000000001e20").value_or(-1), int64_t{100},
             "parse_numeric_qty leading zeros with positive exponent == 100");

    check_eq(parse_numeric_qty("0e0").value_or(-1), int64_t{0}, "parse_numeric_qty(\"0e0\") == 0");
    check_eq(parse_numeric_qty("0.0e5").value_or(-1), int64_t{0}, "parse_numeric_qty(\"0.0e5\") == 0");
    check_eq(parse_numeric_qty("0e999999999").value_or(-1), int64_t{0},
             "parse_numeric_qty(\"0e999999999\") == 0");
    check(!parse_numeric_price("0e0", OrderType::Ask).has_value(),
          "parse_numeric_price(\"0e0\", Ask) returns nullopt");
    check(!parse_numeric_price("0.0e5", OrderType::Bid).has_value(),
          "parse_numeric_price(\"0.0e5\", Bid) returns nullopt");
    check(!parse_numeric_price("0e999999999", OrderType::Ask).has_value(),
          "parse_numeric_price(\"0e999999999\", Ask) returns nullopt");

    // Signed scientific tokens rejected
    for (const std::string_view bad_signed : {"-0e0", "+1e0", "-1e-5", "+0e0", "-1.5", "+1.5"}) {
        check(!parse_numeric_qty(bad_signed).has_value(),
              "parse_numeric_qty rejects signed token");
        check(!parse_numeric_price(bad_signed, OrderType::Ask).has_value(),
              "parse_numeric_price(Ask) rejects signed token");
        check(!parse_numeric_price(bad_signed, OrderType::Bid).has_value(),
              "parse_numeric_price(Bid) rejects signed token");
    }

    // Scientific overflow & exact max-safe ceiling boundary
    check(!parse_numeric_qty("1e20").has_value(), "parse_numeric_qty(\"1e20\") overflows");
    check(!parse_numeric_price("1e20", OrderType::Ask).has_value(),
          "parse_numeric_price(\"1e20\", Ask) overflows");
    check(!parse_numeric_qty("1e99999999999999999999").has_value(),
          "parse_numeric_qty huge exponent overflows");
    check(!parse_numeric_price("1e99999999999999999999", OrderType::Ask).has_value(),
          "parse_numeric_price huge exponent overflows");
    check(!parse_numeric_qty("9.2233720368e10").has_value(),
          "parse_numeric_qty(\"9.2233720368e10\") overflows");
    check(!parse_numeric_price("9.2233720368e10", OrderType::Ask).has_value(),
          "parse_numeric_price(\"9.2233720368e10\", Ask) overflows");
    check_eq(parse_numeric_price("9.2233720367999999991e10", OrderType::Ask).value_or(-1),
             int64_t{9'223'372'036'800'000'000},
             "parse_numeric_price(\"9.2233720367999999991e10\", Ask) ceils safely");

    // Malformed scientific exponents and tokens
    for (const std::string_view bad_sci : {
             "1e", "1E", "1e+", "1e-", "1e+-3", "1e++3", "1e--3",
             "1e3.5", "1e2e3", "1e3abc", "e5", ".e5", " 1e0", "1e0 "}) {
        check(!parse_numeric_qty(bad_sci).has_value(),
              "parse_numeric_qty rejects malformed scientific token");
        check(!parse_numeric_price(bad_sci, OrderType::Ask).has_value(),
              "parse_numeric_price(Ask) rejects malformed scientific token");
    }
}

// ============================================================================

void test_okx_parser() {
    using namespace adapters::exchanges;
    using namespace domain;
    using namespace test_fixtures;
    std::cout << "\n--- OkxBookParser Tests ---\n";

    check(sizeof(OkxBookParser) < 4096,
          "OkxBookParser stays compact on stack (books_ heap-allocated)");

    // 4.1 Full lifecycle: snapshot -> add/update -> delete via "0" & "0.0" -> subsequent update
    {
        int invalidated_calls = 0;
        OkxBookParser parser([&](SymbolID) { ++invalidated_calls; });

        const std::vector<OkxLevelStr> snap_asks = {
            {"84210.1", "0.5"},
            {"84210.25", "1.25"},
            {"84211.000000001", "2.000000009"},
            {"84212", "0.01"},
            {"84215.5", "3.5"}
        };
        const std::vector<OkxLevelStr> snap_bids = {
            {"84209.9", "0.75"},
            {"84209.500000009", "1.5"},
            {"84208", "2.0"},
            {"84207.12345678", "0.12345678"},
            {"84205.0", "5.0"}
        };

        // Update before snapshot is ignored cleanly without firing on_invalidated
        check(!parser.parse(
                   build_okx_book_json("update", "BTC-EUR", {{"84209.9", "1.0"}}, {}, 101, 100),
                   999'888'000)
                   .has_value(),
              "OKX lifecycle: update before snapshot ignored cleanly");
        check_eq(invalidated_calls, 0, "OKX lifecycle: ignored pre-snapshot update does not invalidate");

        auto tick = parser.parse(
            build_okx_book_json("snapshot", "BTC-EUR", snap_bids, snap_asks, 100, -1, "1733952000123"),
            999'888'777);
        check(tick.has_value(), "OKX lifecycle: 5-level snapshot parses");
        if (tick) {
            check(tick->exchange == ExchangeID::OKX, "OKX lifecycle: exchange == OKX");
            check(tick->symbol == SymbolID::BTCEUR, "OKX lifecycle: symbol == BTCEUR");
            check_eq(tick->local_recv_ts_ns, int64_t{999'888'777}, "OKX lifecycle: local_recv_ts_ns");
            check_eq(tick->exchange_ts_ms, int64_t{1'733'952'000'123}, "OKX lifecycle: exchange_ts_ms");
            check_eq(static_cast<int>(tick->ask_count), 5, "OKX lifecycle: snap ask_count == 5");
            check_eq(static_cast<int>(tick->bid_count), 5, "OKX lifecycle: snap bid_count == 5");
            check_eq(tick->asks[0].price, int64_t{8'421'010'000'000}, "OKX lifecycle: asks[0].price exact");
            check_eq(tick->asks[0].qty, int64_t{50'000'000}, "OKX lifecycle: asks[0].qty exact");
            // asks[2] has 9th decimal digit -> price ceils, qty floors
            check_eq(tick->asks[2].price, int64_t{8'421'100'000'001}, "OKX lifecycle: asks[2].price ceils on 9th digit");
            check_eq(tick->asks[2].qty, int64_t{200'000'000}, "OKX lifecycle: asks[2].qty floors on 9th digit");
            // bids[1] has 9th decimal digit -> price floors
            check_eq(tick->bids[1].price, int64_t{8'420'950'000'000}, "OKX lifecycle: bids[1].price floors on 9th digit");
            check_eq(tick->bids[3].price, int64_t{8'420'712'345'678}, "OKX lifecycle: bids[3].price exact 8 decimals");
            check_eq(tick->bids[3].qty, int64_t{12'345'678}, "OKX lifecycle: bids[3].qty exact 8 decimals");

            // Also verify tick_printer formats uint8_t counts, caps levels, and restores stream state
            const auto saved_flags = std::cout.flags();
            const auto saved_prec = std::cout.precision();
            std::cout.precision(9);
            std::string printed;
            {
                StreamRedirect captured(std::cout);
                adapters::console::print_tick(*tick, 2);
                printed = captured.str();
            }
            const bool stream_restored = (std::cout.flags() == saved_flags && std::cout.precision() == 9);
            std::cout.precision(saved_prec);
            check(printed.find("ASKS (5):") != std::string::npos &&
                      printed.find("BIDS (5):") != std::string::npos &&
                      printed.find("... (3 more levels)") != std::string::npos &&
                      printed.find("[2]") == std::string::npos,
                  "tick_printer formats full count while capping displayed levels");
            check(stream_restored, "tick_printer restores std::cout format flags and precision");
        }

        // Incremental add (new best bid & ask) + qty modification
        auto t2 = parser.parse(
            build_okx_book_json(
                "update", "BTC-EUR",
                {{"84209.95", "0.40"}, {"84209.500000009", "2.50"}},
                {{"84210.05", "0.30"}},
                105, 100, "1733952000200"),
            999'888'888);
        check(t2.has_value(), "OKX lifecycle: incremental add/modify update parses");
        if (t2) {
            check_eq(static_cast<int>(t2->bid_count), 6, "OKX lifecycle: add bid_count == 6");
            check_eq(static_cast<int>(t2->ask_count), 6, "OKX lifecycle: add ask_count == 6");
            check_eq(t2->bids[0].price, int64_t{8'420'995'000'000}, "OKX lifecycle: new best bid sorted first");
            check_eq(t2->bids[2].qty, int64_t{250'000'000}, "OKX lifecycle: existing bid qty updated");
            check_eq(t2->asks[0].price, int64_t{8'421'005'000'000}, "OKX lifecycle: new best ask sorted first");
        }

        // Level deletion via qty "0" (bid) and "0.0" (ask)
        auto t3 = parser.parse(
            build_okx_book_json(
                "update", "BTC-EUR",
                {{"84209.9", "0"}},
                {{"84210.1", "0.0"}},
                110, 105, "1733952000300"),
            999'888'999);
        check(t3.has_value(), "OKX lifecycle: delete via qty '0' and '0.0' parses");
        if (t3) {
            check_eq(static_cast<int>(t3->bid_count), 5, "OKX lifecycle: post-delete bid_count == 5");
            check_eq(static_cast<int>(t3->ask_count), 5, "OKX lifecycle: post-delete ask_count == 5");
            check_eq(t3->bids[0].price, int64_t{8'420'995'000'000}, "OKX lifecycle: bids[0] retained");
            check_eq(t3->bids[1].price, int64_t{8'420'950'000'000}, "OKX lifecycle: bids[1] shifted up");
            check_eq(t3->asks[0].price, int64_t{8'421'005'000'000}, "OKX lifecycle: asks[0] retained");
            check_eq(t3->asks[1].price, int64_t{8'421'025'000'000}, "OKX lifecycle: asks[1] shifted up");
        }
        check_eq(invalidated_calls, 0, "OKX lifecycle: zero invalidations");
    }

    // 4.2 seqId / prevSeqId: normal progression, no-op keepalive, gap & non-advancing invalidation, recovery
    {
        int invalidated_calls = 0;
        SymbolID last_inv_sym = SymbolID::Count;
        OkxBookParser parser([&](SymbolID sym) {
            ++invalidated_calls;
            last_inv_sym = sym;
        });

        const std::vector<OkxLevelStr> bids = {{"3100.0", "1.0"}};
        const std::vector<OkxLevelStr> asks = {{"3101.0", "2.0"}};

        check(parser.parse(build_okx_book_json("snapshot", "ETH-EUR", bids, asks, 500, -1), 10)
                  .has_value(),
              "OKX seq: initial snapshot (seqId=500, checksum=0) loaded");

        // No-op keepalive: prevSeqId == seqId == last_seq_id -> returns nullopt without invalidating
        check(!parser.parse(build_okx_book_json("update", "ETH-EUR", {}, {}, 500, 500), 11)
                   .has_value(),
              "OKX seq: no-op keepalive (prevSeqId == seqId == 500) returns nullopt");
        check_eq(invalidated_calls, 0, "OKX seq: no-op keepalive does not invalidate");

        // OKX no-op keepalive refreshes ArbitrageEngine exchange liveness past max_exchange_staleness_ns (2s)
        {
            CountingSignalSink arb_sink;
            engine::EngineConfig arb_cfg{};
            arb_cfg.taker_fee_bps = {};
            arb_cfg.min_net_spread_bps = 10;
            arb_cfg.max_exchange_staleness_ns = 2'000'000'000;
            engine::ArbitrageEngine<CountingSignalSink> arb_engine(arb_sink, arb_cfg);

            int ka_activity_calls = 0;
            int64_t last_ka_ts = 0;
            int ka_inv = 0;
            OkxBookParser ka_parser(
                [&](SymbolID) { ++ka_inv; },
                [&](int64_t ts_ns) {
                    ++ka_activity_calls;
                    last_ka_ts = ts_ns;
                    arb_engine.on_exchange_activity(ExchangeID::OKX, ts_ns);
                });

            const auto okx_snap = ka_parser.parse(
                build_okx_book_json("snapshot", "ETH-EUR", {{"2020.0", "2.0"}}, {{"2021.0", "2.0"}}, 800, -1),
                1'000'000'000);
            check(okx_snap.has_value(), "OKX keepalive liveness: initial snapshot parsed");
            if (okx_snap) arb_engine.on_tick(*okx_snap);

            // At t=4.5s (>2s after snapshot), send OKX no-op keepalive
            const int64_t ka_ts = 4'500'000'000;
            check(!ka_parser.parse(
                       build_okx_book_json("update", "ETH-EUR", {}, {}, 800, 800), ka_ts)
                       .has_value(),
                  "OKX keepalive liveness: no-op keepalive returns nullopt");
            check_eq(ka_activity_calls, 1, "OKX keepalive liveness: activity callback invoked once");
            check_eq(last_ka_ts, ka_ts, "OKX keepalive liveness: activity callback receives exact ts");
            check_eq(ka_inv, 0, "OKX keepalive liveness: no invalidation fired");

            // Peer Kraken tick at t=5.0s (0.5s after keepalive, 4.0s after snapshot) -> must emit
            domain::OrderBookTick krk_tick{};
            krk_tick.exchange = ExchangeID::Kraken;
            krk_tick.symbol = SymbolID::ETHEUR;
            krk_tick.bid_count = 1;
            krk_tick.ask_count = 1;
            krk_tick.local_recv_ts_ns = 5'000'000'000;
            krk_tick.bids[0] = {1999 * PRICE_SCALE, 2 * QTY_SCALE};
            krk_tick.asks[0] = {2000 * PRICE_SCALE, 2 * QTY_SCALE};
            arb_engine.on_tick(krk_tick);
            check_eq(arb_sink.count, std::size_t{1},
                     "OKX keepalive liveness: keeps OKX alive past 2s staleness window");
        }

        // Normal update after keepalive succeeds
        check(parser.parse(
                  build_okx_book_json("update", "ETH-EUR", {{"3100.5", "1.5"}}, {}, 505, 500), 12)
                  .has_value(),
              "OKX seq: normal update after keepalive (500 -> 505) succeeds");

        // Sequence gap: prevSeqId=506 != last_seq_id=505 -> invalidates once
        {
            StreamRedirect silence(std::cerr);
            check(!parser.parse(
                       build_okx_book_json("update", "ETH-EUR", {{"3100.5", "2.0"}}, {}, 510, 506), 13)
                       .has_value(),
                  "OKX seq: sequence gap (expected prev=505, got 506) returns nullopt");
        }
        check_eq(invalidated_calls, 1, "OKX seq: sequence gap fires on_invalidated once");
        check(last_inv_sym == SymbolID::ETHEUR, "OKX seq: invalidated symbol == ETHEUR");

        // Subsequent update while invalidated is ignored without re-firing on_invalidated
        check(!parser.parse(
                   build_okx_book_json("update", "ETH-EUR", {{"3100.5", "3.0"}}, {}, 515, 510), 14)
                   .has_value(),
              "OKX seq: subsequent update ignored while awaiting snapshot");
        check_eq(invalidated_calls, 1, "OKX seq: ignored update does not re-trigger on_invalidated");

        // Recovery on fresh snapshot + subsequent update
        check(parser.parse(build_okx_book_json("snapshot", "ETH-EUR", bids, asks, 600, -1), 15)
                  .has_value(),
              "OKX seq: fresh snapshot (seqId=600) recovers book");
        check(parser.parse(
                  build_okx_book_json("update", "ETH-EUR", {{"3100.5", "1.5"}}, {}, 601, 600), 16)
                  .has_value(),
              "OKX seq: update succeeds after snapshot recovery");

        // Non-advancing seqId (seqId < prevSeqId) invalidates
        {
            StreamRedirect silence(std::cerr);
            check(!parser.parse(
                       build_okx_book_json("update", "ETH-EUR", {{"3100.5", "2.0"}}, {}, 599, 601), 17)
                       .has_value(),
                  "OKX seq: regressive seqId (599 < prev=601) returns nullopt");
        }
        check_eq(invalidated_calls, 2, "OKX seq: regressive seqId fires on_invalidated");
    }

    // 4.3 Deep book (> 50 levels & 400-level snapshot): Top-50 slicing and deep promotion
    {
        int invalidated_calls = 0;
        int deep_activity_calls = 0;
        int64_t deep_activity_ts = 0;
        OkxBookParser parser(
            [&](SymbolID) { ++invalidated_calls; },
            [&](int64_t ts_ns) {
                ++deep_activity_calls;
                deep_activity_ts = ts_ns;
            });

        constexpr std::size_t DEPTH = 65;
        std::vector<OkxLevelStr> bids65;
        std::vector<OkxLevelStr> asks65;
        bids65.reserve(DEPTH);
        asks65.reserve(DEPTH);
        for (int i = 0; i < static_cast<int>(DEPTH); ++i) {
            bids65.push_back({std::to_string(10000 - i) + ".0", "1.0"});
            asks65.push_back({std::to_string(10001 + i) + ".0", "1.0"});
        }

        auto t_snap = parser.parse_view(
            build_okx_book_json("snapshot", "BTC-EUR", bids65, asks65, 1000, -1), 300);
        check(t_snap.has_value(), "OKX deep: 65-level snapshot parse_view succeeds");
        if (t_snap) {
            check_eq(static_cast<int>(t_snap->bids.size()), static_cast<int>(BOOK_DEPTH),
                     "OKX deep: emitted bid_count capped at BOOK_DEPTH (50)");
            check_eq(static_cast<int>(t_snap->asks.size()), static_cast<int>(BOOK_DEPTH),
                     "OKX deep: emitted ask_count capped at BOOK_DEPTH (50)");
            check_eq(t_snap->bids[0].price, int64_t{10000} * PRICE_SCALE, "OKX deep: snap bids[0] == 10000");
            check_eq(t_snap->bids[BOOK_DEPTH - 1].price, int64_t{9951} * PRICE_SCALE,
                     "OKX deep: snap bids[49] == 9951");
            check_eq(t_snap->asks[0].price, int64_t{10001} * PRICE_SCALE, "OKX deep: snap asks[0] == 10001");
            check_eq(t_snap->asks[BOOK_DEPTH - 1].price, int64_t{10050} * PRICE_SCALE,
                     "OKX deep: snap asks[49] == 10050");
        }

        // Deep update at index 55 (outside Top-50): skips redundant tick, advances seqId, refreshes liveness
        auto t_deep = parser.parse_view(
            build_okx_book_json(
                "update", "BTC-EUR",
                {{bids65[55].price, "7.5"}},
                {{asks65[55].price, "8.25"}},
                1001, 1000),
            301);
        check(!t_deep.has_value(), "OKX deep: update beyond top-50 skips emitting redundant tick");
        check_eq(parser.stats().deep_updates_skipped, uint64_t{1},
                 "OKX deep: deep_updates_skipped == 1");
        check_eq(deep_activity_calls, 1, "OKX deep: deep update refreshes activity callback");
        check_eq(deep_activity_ts, int64_t{301}, "OKX deep: activity callback receives exact ts");

        // Deep-only insert and delete (beyond top-50) also skip emitting while advancing seqId
        check(!parser.parse_view(
                   build_okx_book_json("update", "BTC-EUR", {{"9900.0", "3.0"}}, {}, 1002, 1001),
                   302)
                   .has_value(),
              "OKX deep: insert beyond top-50 skips emitting redundant tick");
        check(!parser.parse_view(
                   build_okx_book_json("update", "BTC-EUR", {{"9900.0", "0"}}, {}, 1003, 1002),
                   303)
                   .has_value(),
              "OKX deep: delete beyond top-50 skips emitting redundant tick");
        check_eq(parser.stats().deep_updates_skipped, uint64_t{3},
                 "OKX deep: deep_updates_skipped == 3 after update + insert + delete");

        // Delete top 15 levels (seqId 1004, prevSeqId 1003 proves deep updates advanced last_seq_id)
        std::vector<OkxLevelStr> del15_bids;
        std::vector<OkxLevelStr> del15_asks;
        del15_bids.reserve(15);
        del15_asks.reserve(15);
        for (std::size_t i = 0; i < 15; ++i) {
            del15_bids.push_back({bids65[i].price, "0"});
            del15_asks.push_back({asks65[i].price, "0"});
        }

        auto t_del = parser.parse(
            build_okx_book_json("update", "BTC-EUR", del15_bids, del15_asks, 1004, 1003),
            304);
        check(t_del.has_value(), "OKX deep: deleting top 15 promotes deeper levels cleanly");
        if (t_del) {
            check_eq(static_cast<int>(t_del->bid_count), static_cast<int>(BOOK_DEPTH),
                     "OKX deep: post-del15 bid_count remains BOOK_DEPTH (50)");
            check_eq(static_cast<int>(t_del->ask_count), static_cast<int>(BOOK_DEPTH),
                     "OKX deep: post-del15 ask_count remains BOOK_DEPTH (50)");
            check_eq(t_del->bids[0].price, int64_t{9985} * PRICE_SCALE, "OKX deep: promoted bids[0] == 9985");
            check_eq(t_del->bids[40].price, int64_t{9945} * PRICE_SCALE, "OKX deep: promoted bids[40] == 9945");
            check_eq(t_del->bids[40].qty, int64_t{750'000'000}, "OKX deep: promoted bids[40] retains deep qty 7.5");
            check_eq(t_del->bids[BOOK_DEPTH - 1].price, int64_t{9936} * PRICE_SCALE,
                     "OKX deep: promoted bids[49] == 9936 (from index 64)");
            check_eq(t_del->asks[0].price, int64_t{10016} * PRICE_SCALE, "OKX deep: promoted asks[0] == 10016");
            check_eq(t_del->asks[40].price, int64_t{10056} * PRICE_SCALE, "OKX deep: promoted asks[40] == 10056");
            check_eq(t_del->asks[40].qty, int64_t{825'000'000}, "OKX deep: promoted asks[40] retains deep qty 8.25");
            check_eq(t_del->asks[BOOK_DEPTH - 1].price, int64_t{10065} * PRICE_SCALE,
                     "OKX deep: promoted asks[49] == 10065 (from index 64)");
        }

        // Full 400-level OKX snapshot stress test
        std::vector<OkxLevelStr> bids400;
        std::vector<OkxLevelStr> asks400;
        bids400.reserve(400);
        asks400.reserve(400);
        for (int i = 0; i < 400; ++i) {
            bids400.push_back({std::to_string(50000 - i) + ".5", "1.25"});
            asks400.push_back({std::to_string(50001 + i) + ".5", "2.5"});
        }
        auto t400 = parser.parse(
            build_okx_book_json("snapshot", "SOL-USDC", bids400, asks400, 2000, -1),
            303);
        check(t400.has_value(), "OKX deep: full 400-level snapshot parses cleanly");
        if (t400) {
            check_eq(static_cast<int>(t400->bid_count), static_cast<int>(BOOK_DEPTH),
                     "OKX deep: 400-level snapshot bid_count capped at 50");
            check_eq(static_cast<int>(t400->ask_count), static_cast<int>(BOOK_DEPTH),
                     "OKX deep: 400-level snapshot ask_count capped at 50");
        }
        check_eq(invalidated_calls, 0, "OKX deep: zero invalidations across 65- and 400-level tests");
    }

    // 4.4 Control frames, error logging, reversed JSON field order, and reset()
    {
        int invalidated_calls = 0;
        OkxBookParser parser([&](SymbolID) { ++invalidated_calls; });

        const std::string_view sub_ack = R"({
            "event": "subscribe",
            "arg": {"channel": "books", "instId": "BTC-EUR"},
            "connId": "a4d3ae55"
        })";
        check(!parser.parse(sub_ack, 1).has_value(), "OKX control: subscribe ack ignored cleanly");

        const std::string_view err_frame = R"({
            "event": "error",
            "code": "60012",
            "msg": "Invalid request",
            "connId": "a4d3ae55"
        })";
        std::optional<OrderBookTick> err_res;
        std::string err_text;
        {
            StreamRedirect err_capture(std::cerr);
            err_res = parser.parse(err_frame, 2);
            err_text = err_capture.str();
        }
        check(!err_res.has_value(), "OKX control: error frame returns nullopt");
        check(err_text.empty(), "OKX control: error frame produces zero hot-path stderr");
        check_eq(parser.stats().exchange_errors, uint64_t{1},
                 "OKX control: error frame increments stats().exchange_errors == 1");

        std::optional<OrderBookTick> err_res2;
        std::string err_text2;
        {
            StreamRedirect err_capture2(std::cerr);
            err_res2 = parser.parse(R"({"event":"error"})", 3);
            err_text2 = err_capture2.str();
        }
        check(!err_res2.has_value(), "OKX control: error frame without code/msg returns nullopt");
        check(err_text2.empty(), "OKX control: second error frame produces zero hot-path stderr");
        check_eq(parser.stats().exchange_errors, uint64_t{2},
                 "OKX control: second error frame increments stats().exchange_errors == 2");

        // Reversed key order ("data" before "action" and "arg", fields reversed inside data[0])
        const std::string rev_json =
            R"({"data":[{"ts":"1733952001000","bids":[["99.0","1.0","0","1"]],"asks":[["101.0","2.0","0","1"]],"checksum":0,"seqId":77,"prevSeqId":-1}],"action":"snapshot","arg":{"instId":"BTC-USDC","channel":"books"}})";
        auto t_rev = parser.parse(rev_json, 777);
        check(t_rev.has_value(), "OKX reversed field order snapshot parses");
        if (t_rev) {
            check(t_rev->symbol == SymbolID::BTCUSDC, "OKX reversed frame symbol == BTCUSDC");
            check_eq(t_rev->exchange_ts_ms, int64_t{1'733'952'001'000}, "OKX reversed frame ts parsed");
        }

        // reset() clears local book so subsequent update is ignored without invalidating
        parser.reset();
        check(!parser.parse(
                   build_okx_book_json("update", "BTC-USDC", {{"99.0", "2.0"}}, {}, 78, 77), 778)
                   .has_value(),
              "OKX reset: update ignored after reset()");
        check_eq(invalidated_calls, 0, "OKX control & reset: zero invalidations");
    }

    // 4.5 Malformed JSON, wrong channel, unknown instId, crossed/locked book, dirty inputs
    {
        OkxBookParser parser;
        auto check_parse_nullopt = [&](std::string_view input, int64_t ts, const char* name) {
            std::optional<OrderBookTick> res;
            {
                StreamRedirect silence(std::cerr);
                res = parser.parse(input, ts);
            }
            check(!res.has_value(), name);
        };

        check_parse_nullopt("{not valid json", 10, "OKX malformed JSON ('{not valid json') returns nullopt");
        check_parse_nullopt(R"({"event":"error", bad})", 10, "OKX malformed error frame returns nullopt");
        check_parse_nullopt(
            R"({"arg":{"channel":"books","instId":"BTC-EUR"},"action":"snapshot","data":[{bad}]})", 10,
            "OKX malformed data object returns nullopt");
        check(!parser.parse("", 11).has_value(), "OKX empty string returns nullopt");
        check(!parser.parse("[]", 12).has_value(), "OKX top-level array returns nullopt");
        check(!parser.parse("null", 13).has_value(), "OKX top-level null returns nullopt");
        check(!parser.parse(R"({"event":42,"arg":{"channel":"books","instId":"SOL-EUR"}})", 14).has_value(),
              "OKX non-string event returns nullopt safely");

        check(!parser.parse(
                   build_okx_book_json("snapshot", "BTC-EUR", {{"99.0", "1.0"}}, {{"100.0", "1.0"}},
                                       1, -1, "1", "books5"),
                   15)
                   .has_value(),
              "OKX wrong channel ('books5') returns nullopt");
        check(!parser.parse(
                   build_okx_book_json("snapshot", "DOGE-EUR", {{"0.09", "10"}}, {{"0.1", "10"}}, 1, -1),
                   16)
                   .has_value(),
              "OKX unknown instId returns nullopt");

        // Invalidation checks on malformed / invalid book frames
        auto check_rejects_and_invalidates = [&](std::string_view frame, const char* name) {
            int inv = 0;
            OkxBookParser p([&](SymbolID) { ++inv; });
            std::optional<OrderBookTick> res;
            {
                StreamRedirect silence(std::cerr);
                res = p.parse(frame, 900);
            }
            check(!res.has_value(), name);
            check_eq(inv, 1, (std::string(name) + " (fires on_invalidated)").c_str());
        };

        // Crossed book (best bid > best ask)
        check_rejects_and_invalidates(
            build_okx_book_json("snapshot", "BTC-EUR", {{"101.0", "1.0"}}, {{"100.0", "1.0"}}, 1, -1),
            "OKX rejects crossed book (bid > ask)");

        // Locked book (best bid == best ask)
        check_rejects_and_invalidates(
            build_okx_book_json("snapshot", "BTC-EUR", {{"100.0", "1.0"}}, {{"100.0", "1.0"}}, 1, -1),
            "OKX rejects locked book (bid == ask)");

        // Empty bids / asks / all-zero asks
        check_rejects_and_invalidates(
            build_okx_book_json("snapshot", "BTC-EUR", {}, {{"100.0", "1.0"}}, 1, -1),
            "OKX rejects empty bids array");
        check_rejects_and_invalidates(
            build_okx_book_json("snapshot", "BTC-EUR", {{"99.0", "1.0"}}, {}, 1, -1),
            "OKX rejects empty asks array");
        check_rejects_and_invalidates(
            build_okx_book_json("snapshot", "BTC-EUR", {{"99.0", "1.0"}}, {{"100.0", "0"}}, 1, -1),
            "OKX rejects all-zero-qty asks");

        // Unsorted / duplicate snapshot levels
        check_rejects_and_invalidates(
            build_okx_book_json("snapshot", "BTC-EUR", {{"99.0", "1.0"}},
                                {{"102.0", "1.0"}, {"101.0", "1.0"}}, 1, -1),
            "OKX rejects unsorted snapshot asks");
        check_rejects_and_invalidates(
            build_okx_book_json("snapshot", "BTC-EUR", {{"99.0", "1.0"}},
                                {{"101.0", "1.0"}, {"101.0", "2.0"}}, 1, -1),
            "OKX rejects duplicate snapshot ask prices");
        check_rejects_and_invalidates(
            build_okx_book_json("snapshot", "BTC-EUR", {{"98.0", "1.0"}, {"99.0", "1.0"}},
                                {{"101.0", "1.0"}}, 1, -1),
            "OKX rejects unsorted snapshot bids");
        check_rejects_and_invalidates(
            build_okx_book_json("snapshot", "BTC-EUR", {{"99.0", "1.0"}, {"99.0", "2.0"}},
                                {{"101.0", "1.0"}}, 1, -1),
            "OKX rejects duplicate snapshot bid prices");

        // Malformed price/qty/types & missing seqId
        check_rejects_and_invalidates(
            R"({"arg":{"channel":"books","instId":"BTC-EUR"},"action":"snapshot","data":[{"asks":[["bad","1.0","0","1"]],"bids":[["99.0","1.0","0","1"]],"ts":"1","checksum":0,"seqId":1,"prevSeqId":-1}]})",
            "OKX rejects malformed price string");
        check_rejects_and_invalidates(
            R"({"arg":{"channel":"books","instId":"BTC-EUR"},"action":"snapshot","data":[{"asks":[["101.0","oops","0","1"]],"bids":[["99.0","1.0","0","1"]],"ts":"1","checksum":0,"seqId":1,"prevSeqId":-1}]})",
            "OKX rejects malformed qty string");
        check_rejects_and_invalidates(
            R"({"arg":{"channel":"books","instId":"BTC-EUR"},"action":"snapshot","data":[{"asks":[["101.0","-1.0","0","1"]],"bids":[["99.0","1.0","0","1"]],"ts":"1","checksum":0,"seqId":1,"prevSeqId":-1}]})",
            "OKX rejects negative qty string");
        check_rejects_and_invalidates(
            R"({"arg":{"channel":"books","instId":"BTC-EUR"},"action":"snapshot","data":[{"asks":[["101.0"]],"bids":[["99.0","1.0","0","1"]],"ts":"1","checksum":0,"seqId":1,"prevSeqId":-1}]})",
            "OKX rejects truncated level tuple");
        check_rejects_and_invalidates(
            R"({"arg":{"channel":"books","instId":"BTC-EUR"},"action":"snapshot","data":[{"asks":[[101.0,"1.0","0","1"]],"bids":[["99.0","1.0","0","1"]],"ts":"1","checksum":0,"seqId":1,"prevSeqId":-1}]})",
            "OKX rejects non-string level price");
        check_rejects_and_invalidates(
            R"({"arg":{"channel":"books","instId":"BTC-EUR"},"action":"snapshot","data":[{"asks":"oops","bids":[["99.0","1.0","0","1"]],"ts":"1","checksum":0,"seqId":1,"prevSeqId":-1}]})",
            "OKX rejects non-array asks field");
        check_rejects_and_invalidates(
            R"({"arg":{"channel":"books","instId":"BTC-EUR"},"action":"snapshot","data":[{"asks":[["101.0","1.0","0","1"]],"bids":[["99.0","1.0","0","1"]],"ts":"1","checksum":0}]})",
            "OKX rejects snapshot missing seqId");

        // 4.6 Scientific notation support & strict leading whitespace/sign rejection
        {
            int inv = 0;
            OkxBookParser sci_parser([&](SymbolID) { ++inv; });

            auto t_sci = sci_parser.parse(
                build_okx_book_json(
                    "snapshot", "SOL-EUR",
                    {{"1e-6", "1.5e2"}},
                    {{"2.5E-6", "1e-6"}},
                    10, -1, "1733952002000"),
                950);
            check(t_sci.has_value(), "OKX sci: snapshot with scientific notation parses");
            if (t_sci) {
                check_eq(t_sci->bids[0].price, int64_t{100}, "OKX sci: bid price 1e-6 == 100");
                check_eq(t_sci->bids[0].qty, int64_t{15'000'000'000}, "OKX sci: bid qty 1.5e2 == 150e8");
                check_eq(t_sci->asks[0].price, int64_t{250}, "OKX sci: ask price 2.5E-6 == 250");
                check_eq(t_sci->asks[0].qty, int64_t{100}, "OKX sci: ask qty 1e-6 == 100");
            }
            check_eq(inv, 0, "OKX sci: zero invalidations on valid scientific notation");

            check_rejects_and_invalidates(
                build_okx_book_json("snapshot", "SOL-EUR", {{" 1e-6", "1.0"}}, {{"2e-6", "1.0"}}, 1, -1),
                "OKX sci: rejects leading whitespace on price");
            check_rejects_and_invalidates(
                build_okx_book_json("snapshot", "SOL-EUR", {{"+1e-6", "1.0"}}, {{"2e-6", "1.0"}}, 1, -1),
                "OKX sci: rejects leading '+' sign on price");
            check_rejects_and_invalidates(
                build_okx_book_json("snapshot", "SOL-EUR", {{"1e-6", "-0e0"}}, {{"2e-6", "1.0"}}, 1, -1),
                "OKX sci: rejects leading '-' sign on zero scientific qty");
            check_rejects_and_invalidates(
                build_okx_book_json("snapshot", "SOL-EUR", {{"1e-6", "1e20"}}, {{"2e-6", "1.0"}}, 1, -1),
                "OKX sci: rejects overflowing scientific qty 1e20");
        }
    }
}

// ============================================================================

void test_kraken_parser() {
    using namespace adapters::exchanges;
    using namespace domain;
    using namespace test_fixtures;
    std::cout << "\n--- KrakenBookParser Tests ---\n";

    // 5.1 Independent IEEE 802.3 CRC32 golden vector check (shared helper + Kraken alias)
    {
        const uint32_t shared_vec =
            adapters::exchanges::crc32_update(0xFFFFFFFFU, "123456789") ^ 0xFFFFFFFFU;
        check_eq(shared_vec, uint32_t{0xCBF43926U},
                 "Shared crc32_update matches IEEE 802.3 standard vector ('123456789')");

        const uint32_t check_vec =
            KrakenBookParser::crc32_update(0xFFFFFFFFU, "123456789") ^ 0xFFFFFFFFU;
        check_eq(check_vec, uint32_t{0xCBF43926U},
                 "Kraken CRC32 matches IEEE 802.3 standard vector ('123456789')");
    }

    // 5.2 Full lifecycle: snapshot -> incremental add -> delete via qty 0 & 0.0 -> subsequent update
    {
        int invalidated_calls = 0;
        KrakenBookParser parser([&](SymbolID) { ++invalidated_calls; });

        // Snapshot
        const std::vector<KrakenLevelStr> snap_bids = {
            {"84200.5", "1.25"},
            {"84199.0", "2.0"}
        };
        const std::vector<KrakenLevelStr> snap_asks = {
            {"84201.0", "0.75"},
            {"84202.5", "3.5"}
        };
        const uint32_t snap_crc = compute_kraken_crc_decimal(snap_asks, snap_bids);
        const std::string snap_json = build_kraken_book_json(
            "snapshot", "BTC/EUR", snap_bids, snap_asks, snap_crc,
            "2026-12-12T08:49:12.789123Z");

        auto t1 = parser.parse(snap_json, 111'222'333);
        check(t1.has_value(), "Kraken lifecycle: snapshot parses");
        if (t1) {
            check(t1->exchange == ExchangeID::Kraken, "Kraken lifecycle: exchange == Kraken");
            check(t1->symbol == SymbolID::BTCEUR, "Kraken lifecycle: symbol == BTCEUR");
            check_eq(t1->local_recv_ts_ns, int64_t{111'222'333}, "Kraken lifecycle: local_recv_ts_ns");
            check_eq(t1->exchange_ts_ms, int64_t{1'797'065'352'789},
                     "Kraken lifecycle: RFC3339 exchange_ts_ms exact");
            check_eq(static_cast<int>(t1->bid_count), 2, "Kraken lifecycle: snap bid_count == 2");
            check_eq(static_cast<int>(t1->ask_count), 2, "Kraken lifecycle: snap ask_count == 2");
            check_eq(t1->bids[0].price, int64_t{8'420'050'000'000}, "Kraken lifecycle: snap best bid");
            check_eq(t1->asks[0].price, int64_t{8'420'100'000'000}, "Kraken lifecycle: snap best ask");
        }

        // Incremental update adding a new best bid and new best ask
        const std::vector<KrakenLevelStr> after_add_bids = {
            {"84200.75", "0.5"},
            {"84200.5", "1.25"},
            {"84199.0", "2.0"}
        };
        const std::vector<KrakenLevelStr> after_add_asks = {
            {"84200.90", "0.25"},
            {"84201.0", "0.75"},
            {"84202.5", "3.5"}
        };
        const uint32_t add_crc = compute_kraken_crc_decimal(after_add_asks, after_add_bids);
        const std::string add_json = build_kraken_book_json(
            "update", "BTC/EUR",
            {{"84200.75", "0.5"}},
            {{"84200.90", "0.25"}},
            add_crc);

        auto t2 = parser.parse(add_json, 111'222'444);
        check(t2.has_value(), "Kraken lifecycle: incremental add update parses");
        if (t2) {
            check_eq(static_cast<int>(t2->bid_count), 3, "Kraken lifecycle: add bid_count == 3");
            check_eq(static_cast<int>(t2->ask_count), 3, "Kraken lifecycle: add ask_count == 3");
            check_eq(t2->bids[0].price, int64_t{8'420'075'000'000}, "Kraken lifecycle: new best bid sorted first");
            check_eq(t2->asks[0].price, int64_t{8'420'090'000'000}, "Kraken lifecycle: new best ask sorted first");
        }

        // Level deletion via "qty": 0 (bid) and "qty": 0.0 (ask)
        const std::vector<KrakenLevelStr> after_del_bids = {
            {"84200.75", "0.5"},
            {"84199.0", "2.0"}
        };
        const std::vector<KrakenLevelStr> after_del_asks = {
            {"84200.90", "0.25"},
            {"84202.5", "3.5"}
        };
        const uint32_t del_crc = compute_kraken_crc_decimal(after_del_asks, after_del_bids);
        const std::string del_json = build_kraken_book_json(
            "update", "BTC/EUR",
            {{"84200.5", "0"}},
            {{"84201.0", "0.0"}},
            del_crc);

        auto t3 = parser.parse(del_json, 111'222'555);
        check(t3.has_value(), "Kraken lifecycle: delete via qty 0 and 0.0 parses");
        if (t3) {
            check_eq(static_cast<int>(t3->bid_count), 2, "Kraken lifecycle: post-delete bid_count == 2");
            check_eq(static_cast<int>(t3->ask_count), 2, "Kraken lifecycle: post-delete ask_count == 2");
            check_eq(t3->bids[0].price, int64_t{8'420'075'000'000}, "Kraken lifecycle: bids[0] retained");
            check_eq(t3->bids[1].price, int64_t{8'419'900'000'000}, "Kraken lifecycle: bids[1] shifted up");
            check_eq(t3->asks[0].price, int64_t{8'420'090'000'000}, "Kraken lifecycle: asks[0] retained");
            check_eq(t3->asks[1].price, int64_t{8'420'250'000'000}, "Kraken lifecycle: asks[1] shifted up");
        }

        // Subsequent update after deletions still validly emits an OrderBookTick
        const std::vector<KrakenLevelStr> after_sub_bids = {
            {"84200.75", "1.5"},
            {"84199.0", "2.0"}
        };
        const std::vector<KrakenLevelStr> after_sub_asks = {
            {"84200.90", "0.25"},
            {"84202.5", "3.5"},
            {"84203.0", "4.0"}
        };
        const uint32_t sub_crc = compute_kraken_crc_decimal(after_sub_asks, after_sub_bids);
        const std::string sub_json = build_kraken_book_json(
            "update", "BTC/EUR",
            {{"84200.75", "1.5"}},
            {{"84203.0", "4.0"}},
            sub_crc);

        auto t4 = parser.parse(sub_json, 111'222'666);
        check(t4.has_value(), "Kraken lifecycle: subsequent update after deletions emits tick");
        if (t4) {
            check_eq(t4->bids[0].qty, int64_t{150'000'000}, "Kraken lifecycle: bids[0].qty updated to 1.5");
            check_eq(static_cast<int>(t4->ask_count), 3, "Kraken lifecycle: ask_count == 3");
            check_eq(t4->asks[2].price, int64_t{8'420'300'000'000}, "Kraken lifecycle: asks[2] inserted");
        }
        check_eq(invalidated_calls, 0, "Kraken lifecycle: zero invalidations");
    }

    // 5.3 Scientific notation (1e-5, 1e3) for price/qty parsing and IEEE CRC32 checksum
    {
        int invalidated_calls = 0;
        KrakenBookParser parser([&](SymbolID) { ++invalidated_calls; });

        // Independent golden vector:
        // asks: price=1e3 ("1000"), qty=1e-5 ("1")
        // bids: price=1e-5 ("1"), qty=1e3 ("1000")
        // CRC32("1000111000") == 2703265464
        const uint32_t golden_sci_crc = 2703265464U;
        const std::string sci_snap = build_kraken_book_json(
            "snapshot", "SOL/EUR",
            {{"1e-5", "1e3"}},
            {{"1e3", "1e-5"}},
            golden_sci_crc);

        auto t_sci = parser.parse(sci_snap, 200);
        check(t_sci.has_value(), "Kraken scientific notation (1e-5, 1e3) snapshot + golden CRC32 passes");
        if (t_sci) {
            check(t_sci->symbol == SymbolID::SOLEUR, "Kraken sci: symbol == SOLEUR");
            check_eq(t_sci->bids[0].price, int64_t{1'000}, "Kraken sci: bid price 1e-5 == 1000");
            check_eq(t_sci->bids[0].qty, int64_t{100'000'000'000}, "Kraken sci: bid qty 1e3 == 1e11");
            check_eq(t_sci->asks[0].price, int64_t{100'000'000'000}, "Kraken sci: ask price 1e3 == 1e11");
            check_eq(t_sci->asks[0].qty, int64_t{1'000}, "Kraken sci: ask qty 1e-5 == 1000");
        }

        // Incremental scientific notation update: 1.5e2 / 2.5e-5 on bid, 1.2e+3 / 1E-5 on ask
        const uint32_t sci_upd_crc = compute_kraken_crc_from_tokens(
            {{"1000", "1"}, {"1200", "1"}},
            {{"150", "25"}, {"1", "1000"}});
        const std::string sci_upd = build_kraken_book_json(
            "update", "SOL/EUR",
            {{"1.5e2", "2.5e-5"}},
            {{"1.2e+3", "1E-5"}},
            sci_upd_crc);
        auto t_sci_upd = parser.parse(sci_upd, 201);
        check(t_sci_upd.has_value(), "Kraken scientific notation incremental update passes");
        if (t_sci_upd) {
            check_eq(t_sci_upd->bids[0].price, int64_t{15'000'000'000}, "Kraken sci upd: bid 1.5e2 == 150e8");
            check_eq(t_sci_upd->bids[0].qty, int64_t{2'500}, "Kraken sci upd: bid qty 2.5e-5 == 2500");
            check_eq(t_sci_upd->asks[1].price, int64_t{120'000'000'000}, "Kraken sci upd: ask 1.2e+3 == 1200e8");
            check_eq(t_sci_upd->asks[1].qty, int64_t{1'000}, "Kraken sci upd: ask qty 1E-5 == 1000");
        }
        check_eq(invalidated_calls, 0, "Kraken sci: zero invalidations");
    }

    // 5.4 Sub-1e-8 dust consistency: "0.000000001" and "1e-9" stay in Kraken's CRC32 table
    //     while being excluded from emitted OrderBookTick levels (only literal zero deletes)
    {
        int inv_dec = 0;
        int inv_sci = 0;
        KrakenBookParser p_dec([&](SymbolID) { ++inv_dec; });
        KrakenBookParser p_sci([&](SymbolID) { ++inv_sci; });

        const std::vector<KrakenLevelStr> init_bids = {{"100.0", "1.0"}, {"99.0", "2.0"}};
        const std::vector<KrakenLevelStr> init_asks = {{"101.0", "1.0"}, {"102.0", "2.0"}};
        const uint32_t init_crc = compute_kraken_crc_decimal(init_asks, init_bids);
        const std::string init_snap = build_kraken_book_json(
            "snapshot", "ETH/EUR", init_bids, init_asks, init_crc);

        check(p_dec.parse(init_snap, 300).has_value(), "Kraken dust: decimal parser snapshot loaded");
        check(p_sci.parse(init_snap, 300).has_value(), "Kraken dust: scientific parser snapshot loaded");

        // Dust on a new level (98.5) stays in CRC32 table with qty=0, omitted from emitted OrderBookTick
        const uint32_t crc_with_new_dust = compute_kraken_crc_decimal(
            init_asks, {{"100.0", "1.0"}, {"99.0", "2.0"}, {"98.5", "0.000000001"}});
        const std::string upd_new_dec = build_kraken_book_json(
            "update", "ETH/EUR", {{"98.5", "0.000000001"}}, {}, crc_with_new_dust);
        const std::string upd_new_sci = build_kraken_book_json(
            "update", "ETH/EUR", {{"98.5", "1e-9"}}, {}, crc_with_new_dust);

        auto r_new_dec = p_dec.parse(upd_new_dec, 301);
        auto r_new_sci = p_sci.parse(upd_new_sci, 301);
        check(r_new_dec.has_value() && r_new_sci.has_value(),
              "Kraken dust (new level): both 0.000000001 and 1e-9 keep top-10 CRC32 valid");
        if (r_new_dec && r_new_sci) {
            check_eq(static_cast<int>(r_new_dec->bid_count), 2,
                     "Kraken dust (new level): dust excluded from emitted OrderBookTick");
            check_eq(static_cast<int>(r_new_sci->bid_count), 2,
                     "Kraken dust (new level sci): dust excluded from emitted OrderBookTick");
        }

        // Dust on an existing level (99.0): updates CRC32 token to 0.000000001 without deleting from CRC table,
        // while omitting 0-qty level from emitted OrderBookTick
        const uint32_t crc_existing_dust = compute_kraken_crc_decimal(
            init_asks, {{"100.0", "1.0"}, {"99.0", "0.000000001"}, {"98.5", "0.000000001"}});
        const std::string upd_ex_dec = build_kraken_book_json(
            "update", "ETH/EUR", {{"99.0", "0.000000001"}}, {}, crc_existing_dust);
        const std::string upd_ex_sci = build_kraken_book_json(
            "update", "ETH/EUR", {{"99.0", "1e-9"}}, {}, crc_existing_dust);

        auto r_ex_dec = p_dec.parse(upd_ex_dec, 302);
        auto r_ex_sci = p_sci.parse(upd_ex_sci, 302);
        check(r_ex_dec.has_value() && r_ex_sci.has_value(),
              "Kraken dust (existing level): both 0.000000001 and 1e-9 preserve CRC32");
        if (r_ex_dec && r_ex_sci) {
            check_eq(static_cast<int>(r_ex_dec->bid_count), 1,
                     "Kraken dust (existing level): 0.000000001 omitted from OrderBookTick");
            check_eq(static_cast<int>(r_ex_sci->bid_count), 1,
                     "Kraken dust (existing level): 1e-9 omitted from OrderBookTick");
            check_eq(r_ex_dec->bids[0].price, r_ex_sci->bids[0].price,
                     "Kraken dust (existing level): identical remaining best bid");
        }

        // Literal zero ("0" / "0.0") explicitly deletes levels from CRC32 table
        const uint32_t post_del_crc = compute_kraken_crc_decimal(init_asks, {{"100.0", "1.0"}});
        auto r_del_dec = p_dec.parse(
            build_kraken_book_json("update", "ETH/EUR", {{"99.0", "0"}, {"98.5", "0.0"}}, {}, post_del_crc), 303);
        auto r_del_sci = p_sci.parse(
            build_kraken_book_json("update", "ETH/EUR", {{"99.0", "0.0"}, {"98.5", "0"}}, {}, post_del_crc), 303);
        check(r_del_dec.has_value() && r_del_sci.has_value(),
              "Kraken dust: literal zero deletes levels and validates post_del_crc");
        check_eq(inv_dec, 0, "Kraken dust: decimal parser zero invalidations");
        check_eq(inv_sci, 0, "Kraken dust: scientific parser zero invalidations");
    }

    // 5.4b All-dust bids/asks emit empty-side tick (no WS invalidation) so ArbitrageEngine fails closed
    //      instead of keeping stale pre-dust liquidity; subsequent recovery re-enables cleanly.
    {
        auto make_okx_eth_tick = [](int64_t bid, int64_t ask, int64_t ts_ns) {
            OrderBookTick t{};
            t.exchange = ExchangeID::OKX;
            t.symbol = SymbolID::ETHEUR;
            t.bid_count = 1;
            t.ask_count = 1;
            t.local_recv_ts_ns = ts_ns;
            t.bids[0] = {bid, 2 * QTY_SCALE};
            t.asks[0] = {ask, 2 * QTY_SCALE};
            return t;
        };

        // Case A: all-dust bids ("0.000000001" and "1e-9")
        {
            CountingSignalSink sink;
            engine::EngineConfig cfg{};
            cfg.taker_fee_bps = {};
            cfg.min_net_spread_bps = 10;
            cfg.signal_cooldown_ns = 0;
            engine::ArbitrageEngine<CountingSignalSink> eng(sink, cfg);

            int inv = 0;
            KrakenBookParser p([&](SymbolID) { ++inv; });

            const std::vector<KrakenLevelStr> init_bids = {{"2020.0", "1.0"}, {"2019.0", "1.0"}};
            const std::vector<KrakenLevelStr> init_asks = {{"2021.0", "1.0"}};
            const auto t_snap = p.parse(
                build_kraken_book_json("snapshot", "ETH/EUR", init_bids, init_asks,
                                       compute_kraken_crc_decimal(init_asks, init_bids)),
                1'000'000'000);
            check(t_snap.has_value(), "Kraken all-dust bids: snapshot loaded");
            if (t_snap) eng.on_tick(*t_snap);
            eng.on_tick(make_okx_eth_tick(1999 * PRICE_SCALE, 2000 * PRICE_SCALE, 1'100'000'000));
            check_eq(sink.count, std::size_t{1}, "Kraken all-dust bids: baseline arb emits");

            const std::vector<KrakenLevelStr> dust_bids = {
                {"2020.0", "0.000000001"}, {"2019.0", "1e-9"}};
            const uint32_t dust_crc = compute_kraken_crc_decimal(
                init_asks, {{"2020.0", "0.000000001"}, {"2019.0", "0.000000001"}});
            const auto t_dust = p.parse(
                build_kraken_book_json("update", "ETH/EUR", dust_bids, {}, dust_crc),
                1'200'000'000);
            check(t_dust.has_value(), "Kraken all-dust bids: parser returns tick instead of nullopt");
            if (t_dust) {
                check_eq(static_cast<int>(t_dust->bid_count), 0,
                         "Kraken all-dust bids: tick.bid_count == 0");
                check_eq(static_cast<int>(t_dust->ask_count), 1,
                         "Kraken all-dust bids: tick.ask_count == 1");
                eng.on_tick(*t_dust);
            }
            check_eq(inv, 0, "Kraken all-dust bids: does not trigger parser/WS invalidation");

            // OKX tick must NOT generate phantom signal against stale Kraken bid 2020.0
            eng.on_tick(make_okx_eth_tick(1999 * PRICE_SCALE, 2000 * PRICE_SCALE, 1'300'000'000));
            check_eq(sink.count, std::size_t{1},
                     "Kraken all-dust bids: stale Kraken slot invalidated (no phantom signal)");

            // Restoring bid liquidity re-enables Kraken slot cleanly without a new snapshot
            const uint32_t rec_crc = compute_kraken_crc_decimal(
                init_asks, {{"2020.0", "2.0"}, {"2019.0", "0.000000001"}});
            const auto t_rec = p.parse(
                build_kraken_book_json("update", "ETH/EUR", {{"2020.0", "2.0"}}, {}, rec_crc),
                1'400'000'000);
            check(t_rec.has_value(), "Kraken all-dust bids: recovery update parses");
            if (t_rec) {
                check_eq(static_cast<int>(t_rec->bid_count), 1,
                         "Kraken all-dust bids: recovery tick.bid_count == 1");
                eng.on_tick(*t_rec);
            }
            check_eq(sink.count, std::size_t{2},
                     "Kraken all-dust bids: restored liquidity re-enables signal");
            check_eq(inv, 0, "Kraken all-dust bids: zero invalidations through recovery");
        }

        // Case B: all-dust asks ("1e-9")
        {
            CountingSignalSink sink;
            engine::EngineConfig cfg{};
            cfg.taker_fee_bps = {};
            cfg.min_net_spread_bps = 10;
            cfg.signal_cooldown_ns = 0;
            engine::ArbitrageEngine<CountingSignalSink> eng(sink, cfg);

            int inv = 0;
            KrakenBookParser p([&](SymbolID) { ++inv; });

            const std::vector<KrakenLevelStr> init_bids = {{"1999.0", "1.0"}};
            const std::vector<KrakenLevelStr> init_asks = {{"2000.0", "1.0"}};
            const auto t_snap = p.parse(
                build_kraken_book_json("snapshot", "ETH/EUR", init_bids, init_asks,
                                       compute_kraken_crc_decimal(init_asks, init_bids)),
                2'000'000'000);
            check(t_snap.has_value(), "Kraken all-dust asks: snapshot loaded");
            if (t_snap) eng.on_tick(*t_snap);
            eng.on_tick(make_okx_eth_tick(2020 * PRICE_SCALE, 2021 * PRICE_SCALE, 2'100'000'000));
            check_eq(sink.count, std::size_t{1}, "Kraken all-dust asks: baseline arb emits");

            const uint32_t dust_ask_crc = compute_kraken_crc_decimal(
                {{"2000.0", "0.000000001"}}, init_bids);
            const auto t_dust = p.parse(
                build_kraken_book_json("update", "ETH/EUR", {}, {{"2000.0", "1e-9"}}, dust_ask_crc),
                2'200'000'000);
            check(t_dust.has_value(), "Kraken all-dust asks: parser returns tick instead of nullopt");
            if (t_dust) {
                check_eq(static_cast<int>(t_dust->ask_count), 0,
                         "Kraken all-dust asks: tick.ask_count == 0");
                eng.on_tick(*t_dust);
            }
            check_eq(inv, 0, "Kraken all-dust asks: does not trigger parser/WS invalidation");

            eng.on_tick(make_okx_eth_tick(2020 * PRICE_SCALE, 2021 * PRICE_SCALE, 2'300'000'000));
            check_eq(sink.count, std::size_t{1},
                     "Kraken all-dust asks: stale Kraken slot invalidated (no phantom signal)");

            const uint32_t rec_ask_crc = compute_kraken_crc_decimal(
                {{"2000.0", "2.0"}}, init_bids);
            const auto t_rec = p.parse(
                build_kraken_book_json("update", "ETH/EUR", {}, {{"2000.0", "2.0"}}, rec_ask_crc),
                2'400'000'000);
            check(t_rec.has_value(), "Kraken all-dust asks: recovery update parses");
            if (t_rec) eng.on_tick(*t_rec);
            check_eq(sink.count, std::size_t{2},
                     "Kraken all-dust asks: restored liquidity re-enables signal");
            check_eq(inv, 0, "Kraken all-dust asks: zero invalidations through recovery");
        }

        // Case D: Full 50-level all-dust top-50 book via parse_view invalidates engine slot (fail-closed)
        {
            CountingSignalSink sink;
            engine::EngineConfig cfg{};
            cfg.taker_fee_bps = {};
            cfg.min_net_spread_bps = 10;
            cfg.signal_cooldown_ns = 0;
            engine::ArbitrageEngine<CountingSignalSink> eng(sink, cfg);

            int inv = 0;
            KrakenBookParser p([&](SymbolID) { ++inv; }, domain::BOOK_DEPTH);

            std::vector<KrakenLevelStr> dust50_bids;
            std::vector<KrakenLevelStr> dust50_crc_bids;
            dust50_bids.reserve(domain::BOOK_DEPTH);
            dust50_crc_bids.reserve(domain::BOOK_DEPTH);
            for (int i = 0; i < static_cast<int>(domain::BOOK_DEPTH); ++i) {
                const std::string px = std::to_string(2020 - i) + ".0";
                dust50_bids.push_back({px, "1e-9"});
                dust50_crc_bids.push_back({px, "0.000000001"});
            }
            const std::vector<KrakenLevelStr> ok_asks = {{"2021.0", "1.0"}};
            const std::vector<KrakenLevelStr> good_bids = {{"2020.0", "1.0"}};

            const auto v_snap = p.parse_view(
                build_kraken_book_json("snapshot", "ETH/EUR", good_bids, ok_asks,
                                       compute_kraken_crc_decimal(ok_asks, good_bids)),
                3'000'000'000);
            check(v_snap.has_value(), "Kraken top-50 all-dust: baseline snapshot parses");
            if (v_snap) eng.on_tick(*v_snap);
            eng.on_tick(make_okx_eth_tick(1999 * PRICE_SCALE, 2000 * PRICE_SCALE, 3'100'000'000));
            check_eq(sink.count, std::size_t{1}, "Kraken top-50 all-dust: baseline signal emitted");

            const std::vector<KrakenLevelStr> top10_dust(
                dust50_crc_bids.begin(), dust50_crc_bids.begin() + 10);
            const auto v_dust50 = p.parse_view(
                build_kraken_book_json("snapshot", "ETH/EUR", dust50_bids, ok_asks,
                                       compute_kraken_crc_decimal(ok_asks, top10_dust)),
                3'200'000'000);
            check(v_dust50.has_value(), "Kraken top-50 all-dust: parse_view emits empty-side view");
            if (v_dust50) {
                check_eq(v_dust50->bids.size(), std::size_t{0},
                         "Kraken top-50 all-dust: view.bids is empty");
                check_eq(v_dust50->asks.size(), std::size_t{1},
                         "Kraken top-50 all-dust: view.asks has 1 level");
                eng.on_tick(*v_dust50);
            }
            eng.on_tick(make_okx_eth_tick(1999 * PRICE_SCALE, 2000 * PRICE_SCALE, 3'300'000'000));
            check_eq(sink.count, std::size_t{1},
                     "Kraken top-50 all-dust: slot invalidated (no phantom signal)");
            check_eq(inv, 0, "Kraken top-50 all-dust: zero spurious parser invalidations");
        }

        // Case C: ActivityCallback fires for Kraken heartbeats (compact & whitespace) and pong responses
        {
            int inv = 0;
            std::vector<int64_t> activity_ts;
            KrakenBookParser p(
                [&](SymbolID) { ++inv; },
                domain::BOOK_DEPTH,
                [&](int64_t ts_ns) { activity_ts.push_back(ts_ns); });

            check(!p.parse(R"({"channel":"heartbeat"})", 101).has_value(),
                  "Kraken activity: compact heartbeat returns nullopt");
            check(!p.parse(R"({"channel": "heartbeat"})", 102).has_value(),
                  "Kraken activity: whitespace heartbeat returns nullopt");
            check(!p.parse(R"({"method": "pong", "success": true})", 103).has_value(),
                  "Kraken activity: pong method response returns nullopt");
            {
                StreamRedirect silence(std::cerr);
                check(!p.parse(R"({"method": "pong", "success": false, "error": "bad"})", 104).has_value(),
                      "Kraken activity: failed pong returns nullopt");
            }
            check_eq(activity_ts.size(), std::size_t{3},
                     "Kraken activity: fired for compact heartbeat, spaced heartbeat, and ok pong only");
            if (activity_ts.size() == 3) {
                check_eq(activity_ts[0], int64_t{101}, "Kraken activity: compact heartbeat ts == 101");
                check_eq(activity_ts[1], int64_t{102}, "Kraken activity: spaced heartbeat ts == 102");
                check_eq(activity_ts[2], int64_t{103}, "Kraken activity: pong ts == 103");
            }
            check_eq(inv, 0, "Kraken activity: zero invalidations");
        }
    }

    // 5.5 Scientific-notation quantity overflow ("qty": 1e20) invalidates instead of silently deleting
    {
        int invalidated_calls = 0;
        SymbolID invalidated_sym = SymbolID::Count;
        KrakenBookParser parser([&](SymbolID s) {
            ++invalidated_calls;
            invalidated_sym = s;
        });

        const std::vector<KrakenLevelStr> snap_bids = {{"100.0", "1.0"}, {"99.0", "2.0"}};
        const std::vector<KrakenLevelStr> snap_asks = {{"101.0", "1.0"}};
        const uint32_t snap_crc = compute_kraken_crc_decimal(snap_asks, snap_bids);
        check(parser.parse(
                  build_kraken_book_json("snapshot", "ETH/EUR", snap_bids, snap_asks, snap_crc), 400)
                  .has_value(),
              "Kraken overflow: initial snapshot loaded");

        // Even if checksum matches what the book would be if 100.0 were silently deleted,
        // qty 1e20 must return nullopt and invoke on_invalidated.
        const uint32_t silent_del_crc = compute_kraken_crc_decimal(snap_asks, {{"99.0", "2.0"}});
        const std::string overflow_upd = build_kraken_book_json(
            "update", "ETH/EUR", {{"100.0", "1e20"}}, {}, silent_del_crc);

        std::optional<OrderBookTick> res;
        {
            StreamRedirect silence(std::cerr);
            res = parser.parse(overflow_upd, 401);
        }
        check(!res.has_value(), "Kraken overflow: qty 1e20 returns nullopt");
        check_eq(invalidated_calls, 1, "Kraken overflow: on_invalidated invoked once");
        check(invalidated_sym == SymbolID::ETHEUR, "Kraken overflow: on_invalidated symbol == ETHEUR");

        // Subsequent update is ignored until a fresh snapshot arrives
        const std::string follow_upd = build_kraken_book_json(
            "update", "ETH/EUR", {{"99.0", "3.0"}}, {},
            compute_kraken_crc_decimal(snap_asks, {{"100.0", "1.0"}, {"99.0", "3.0"}}));
        check(!parser.parse(follow_upd, 402).has_value(),
              "Kraken overflow: subsequent update ignored while invalidated");
        check_eq(invalidated_calls, 1,
                 "Kraken overflow: ignored update does not re-trigger on_invalidated");
    }

    // 5.6 Checksum (CRC32) verification: valid passes, mismatch invalidates & ignores updates until new snapshot
    {
        int invalidated_calls = 0;
        SymbolID last_inv_sym = SymbolID::Count;
        KrakenBookParser parser([&](SymbolID s) {
            ++invalidated_calls;
            last_inv_sym = s;
        });

        const std::vector<KrakenLevelStr> bids = {{"50000.0", "1.0"}};
        const std::vector<KrakenLevelStr> asks = {{"50001.0", "1.0"}};
        const uint32_t valid_crc = compute_kraken_crc_decimal(asks, bids);

        check(parser.parse(build_kraken_book_json("snapshot", "BTC/USDC", bids, asks, valid_crc), 500)
                  .has_value(),
              "Kraken checksum: valid snapshot checksum emits tick");
        check_eq(invalidated_calls, 0, "Kraken checksum: valid snapshot zero invalidations");

        // Mismatched checksum on update (also verify diagnostic message is emitted to stderr)
        const std::vector<KrakenLevelStr> upd_bids = {{"50000.5", "2.0"}, {"50000.0", "1.0"}};
        const uint32_t good_upd_crc = compute_kraken_crc_decimal(asks, upd_bids);
        const uint32_t bad_upd_crc = good_upd_crc ^ 0x1U;

        {
            StreamRedirect capture(std::cerr);
            check(!parser.parse(
                       build_kraken_book_json("update", "BTC/USDC", {{"50000.5", "2.0"}}, {}, bad_upd_crc),
                       501)
                       .has_value(),
                  "Kraken checksum: mismatched checksum returns nullopt");
            check(capture.str().empty(),
                  "Kraken checksum: mismatched checksum produces zero hot-path stderr");
            check_eq(parser.stats().checksum_mismatches, uint64_t{1},
                     "Kraken checksum: mismatched checksum increments stats().checksum_mismatches");
        }
        check_eq(invalidated_calls, 1, "Kraken checksum: mismatched checksum fires on_invalidated");
        check(last_inv_sym == SymbolID::BTCUSDC, "Kraken checksum: invalidated symbol == BTCUSDC");

        // Subsequent update (even with valid CRC for previous book) must be ignored until new snapshot
        check(!parser.parse(
                   build_kraken_book_json("update", "BTC/USDC", {{"50000.5", "2.0"}}, {}, good_upd_crc),
                   502)
                   .has_value(),
              "Kraken checksum: subsequent update ignored until new snapshot");
        check_eq(invalidated_calls, 1, "Kraken checksum: ignored update does not refire on_invalidated");

        // New snapshot recovers the book
        check(parser.parse(build_kraken_book_json("snapshot", "BTC/USDC", bids, asks, valid_crc), 503)
                  .has_value(),
              "Kraken checksum: fresh snapshot recovers invalidated book");
        check(parser.parse(
                  build_kraken_book_json("update", "BTC/USDC", {{"50000.5", "2.0"}}, {}, good_upd_crc),
                  504)
                  .has_value(),
              "Kraken checksum: update succeeds again after fresh snapshot");

        // Checksum exceeding uint32_t::max() invalidates
        {
            StreamRedirect silence(std::cerr);
            check(!parser.parse(
                       build_kraken_book_json("snapshot", "BTC/USDC", bids, asks, uint64_t{4294967296ULL}),
                       505)
                       .has_value(),
                  "Kraken checksum: uint32 overflow checksum rejected");
        }
        check_eq(invalidated_calls, 2, "Kraken checksum: uint32 overflow fires on_invalidated");
    }

    // 5.7 Resilience against malformed JSON and dirty inputs
    {
        auto make_loaded_parser = [](int& inv_count) {
            KrakenBookParser p([&](SymbolID) { ++inv_count; });
            const std::vector<KrakenLevelStr> b = {{"3100.0", "1.0"}};
            const std::vector<KrakenLevelStr> a = {{"3101.0", "1.0"}};
            const uint32_t crc = compute_kraken_crc_decimal(a, b);
            auto t = p.parse(build_kraken_book_json("snapshot", "ETH/EUR", b, a, crc), 600);
            check(t.has_value(), "Kraken dirty-input fixture snapshot loaded");
            return p;
        };

        const uint32_t base_crc = compute_kraken_crc_decimal({{"3101.0", "1.0"}}, {{"3100.0", "1.0"}});

        // "bids": "oops"
        {
            int inv = 0;
            auto p = make_loaded_parser(inv);
            const std::string bad_bids =
                R"({"channel":"book","type":"update","data":[{"symbol":"ETH/EUR","bids":"oops","asks":[],"checksum":)" +
                std::to_string(base_crc) + R"(,"timestamp":"2026-12-12T08:49:12.123Z"}]})";
            StreamRedirect silence(std::cerr);
            check(!p.parse(bad_bids, 601).has_value(), "Kraken dirty: \"bids\": \"oops\" returns nullopt");
            check_eq(inv, 1, "Kraken dirty: \"bids\": \"oops\" invalidates book");
        }

        // Nested object "price": {}
        {
            int inv = 0;
            auto p = make_loaded_parser(inv);
            const std::string nested_price =
                R"({"channel":"book","type":"update","data":[{"symbol":"ETH/EUR","bids":[{"price":{},"qty":1.0}],"asks":[],"checksum":)" +
                std::to_string(base_crc) + R"(,"timestamp":"2026-12-12T08:49:12.123Z"}]})";
            StreamRedirect silence(std::cerr);
            check(!p.parse(nested_price, 602).has_value(),
                  "Kraken dirty: nested object \"price\": {} returns nullopt");
            check_eq(inv, 1, "Kraken dirty: nested object \"price\": {} invalidates book");
        }

        // Trailing garbage after numbers (3100.1junk)
        {
            int inv = 0;
            auto p = make_loaded_parser(inv);
            const std::string trailing_junk_price =
                R"({"channel":"book","type":"update","data":[{"symbol":"ETH/EUR","bids":[{"price":3100.1junk,"qty":1.0}],"asks":[],"checksum":)" +
                std::to_string(base_crc) + R"(,"timestamp":"2026-12-12T08:49:12.123Z"}]})";
            StreamRedirect silence(std::cerr);
            check(!p.parse(trailing_junk_price, 603).has_value(),
                  "Kraken dirty: trailing garbage '3100.1junk' returns nullopt");
            check_eq(inv, 1, "Kraken dirty: trailing garbage '3100.1junk' invalidates book");
        }

        // Invalid RFC3339 timestamp: "2026-12-12T08:49:12.Z"
        {
            int inv = 0;
            auto p = make_loaded_parser(inv);
            const std::string bad_ts_dot = build_kraken_book_json(
                "update", "ETH/EUR", {}, {}, base_crc, "2026-12-12T08:49:12.Z");
            StreamRedirect silence(std::cerr);
            check(!p.parse(bad_ts_dot, 604).has_value(),
                  "Kraken dirty: invalid RFC3339 '2026-12-12T08:49:12.Z' returns nullopt");
            check_eq(inv, 1, "Kraken dirty: invalid RFC3339 '.Z' invalidates book");
        }

        // Invalid RFC3339 timestamp: trailing characters after 'Z'
        {
            int inv = 0;
            auto p = make_loaded_parser(inv);
            const std::string bad_ts_tail = build_kraken_book_json(
                "update", "ETH/EUR", {}, {}, base_crc, "2026-12-12T08:49:12.123Zextra");
            StreamRedirect silence(std::cerr);
            check(!p.parse(bad_ts_tail, 605).has_value(),
                  "Kraken dirty: trailing chars after 'Z' returns nullopt");
            check_eq(inv, 1, "Kraken dirty: trailing chars after 'Z' invalidates book");
        }

        // Invalid RFC3339 timestamp without fractional part + trailing chars after 'Z'
        {
            int inv = 0;
            auto p = make_loaded_parser(inv);
            const std::string bad_ts_tail2 = build_kraken_book_json(
                "update", "ETH/EUR", {}, {}, base_crc, "2026-12-12T08:49:12Z+00:00");
            StreamRedirect silence(std::cerr);
            check(!p.parse(bad_ts_tail2, 606).has_value(),
                  "Kraken dirty: trailing chars after 'Z' (no frac) returns nullopt");
            check_eq(inv, 1, "Kraken dirty: trailing chars after 'Z' (no frac) invalidates book");
        }

        // General malformed JSON & control frames & reset()
        {
            KrakenBookParser p;
            check(!p.parse("{not valid json", 607).has_value(), "Kraken dirty: malformed JSON returns nullopt");
            check(!p.parse("", 608).has_value(), "Kraken dirty: empty string returns nullopt");
            check(!p.parse("[]", 609).has_value(), "Kraken dirty: top-level array returns nullopt");
            check(!p.parse(R"({"channel":"heartbeat"})", 610).has_value(), "Kraken heartbeat ignored");

            std::optional<OrderBookTick> err_res;
            std::string err_text;
            {
                StreamRedirect err_capture(std::cerr);
                err_res = p.parse(
                    R"({"method":"subscribe","success":false,"error":"Invalid symbol"})", 611);
                err_text = err_capture.str();
            }
            check(!err_res.has_value(), "Kraken failed method response returns nullopt");
            check(err_text.empty(), "Kraken failed method produces zero hot-path stderr");
            check_eq(p.stats().exchange_errors, uint64_t{1},
                     "Kraken failed method increments stats().exchange_errors");

            // reset() invalidates all books so subsequent updates are ignored
            check(p.parse(build_kraken_book_json("snapshot", "ETH/EUR", {{"3100.0", "1.0"}}, {{"3101.0", "1.0"}}, base_crc), 612)
                      .has_value(),
                  "Kraken reset: snapshot loaded");
            p.reset();
            check(!p.parse(build_kraken_book_json("update", "ETH/EUR", {}, {}, base_crc), 613).has_value(),
                  "Kraken reset: update ignored after reset()");
        }
    }

    // 5.8 Decoupled book depth: subscribed_depth = 25 retains 25 levels internally across top-10 deletions
    //     while OrderBookTick caps output at domain::BOOK_DEPTH
    {
        int invalidated_calls = 0;
        constexpr std::size_t SUB_DEPTH = 25;
        KrakenBookParser parser([&](SymbolID) { ++invalidated_calls; }, SUB_DEPTH);

        std::vector<KrakenLevelStr> bids25;
        std::vector<KrakenLevelStr> asks25;
        for (int i = 0; i < 25; ++i) {
            bids25.push_back({std::to_string(1000 - i) + ".0", "1.0"});
            asks25.push_back({std::to_string(1001 + i) + ".0", "1.0"});
        }

        const uint32_t snap25_crc = compute_kraken_crc_decimal(asks25, bids25);
        auto t_snap = parser.parse(
            build_kraken_book_json("snapshot", "SOL/USDC", bids25, asks25, snap25_crc), 700);
        check(t_snap.has_value(), "Kraken depth=25: snapshot with 25 levels parses");
        if (t_snap) {
            const int expected_snap_count =
                static_cast<int>(std::min<std::size_t>(SUB_DEPTH, BOOK_DEPTH));
            check_eq(static_cast<int>(t_snap->bid_count), expected_snap_count,
                     "Kraken depth=25: tick bid_count == min(25, BOOK_DEPTH)");
            check_eq(static_cast<int>(t_snap->ask_count), expected_snap_count,
                     "Kraken depth=25: tick ask_count == min(25, BOOK_DEPTH)");
            check_eq(t_snap->bids[0].price, int64_t{1000} * PRICE_SCALE, "Kraken depth=25: snap bids[0] == 1000");
            check_eq(t_snap->bids[9].price, int64_t{991} * PRICE_SCALE, "Kraken depth=25: snap bids[9] == 991");
            check_eq(t_snap->asks[0].price, int64_t{1001} * PRICE_SCALE, "Kraken depth=25: snap asks[0] == 1001");
            check_eq(t_snap->asks[9].price, int64_t{1010} * PRICE_SCALE, "Kraken depth=25: snap asks[9] == 1010");
        }

        // Delete top 10 bids (1000..991) and top 10 asks (1001..1010) -> levels 11..20 promoted to top 10
        std::vector<KrakenLevelStr> del_top10_bids;
        std::vector<KrakenLevelStr> del_top10_asks;
        for (int i = 0; i < 10; ++i) {
            del_top10_bids.push_back({bids25[static_cast<std::size_t>(i)].price, "0"});
            del_top10_asks.push_back({asks25[static_cast<std::size_t>(i)].price, "0"});
        }
        std::vector<KrakenLevelStr> rem15_bids(bids25.begin() + 10, bids25.end());
        std::vector<KrakenLevelStr> rem15_asks(asks25.begin() + 10, asks25.end());
        const uint32_t crc_after_del10 = compute_kraken_crc_decimal(rem15_asks, rem15_bids);

        auto t_del1 = parser.parse(
            build_kraken_book_json("update", "SOL/USDC", del_top10_bids, del_top10_asks, crc_after_del10),
            701);
        check(t_del1.has_value(), "Kraken depth=25: deleting top 10 promotes levels 11..20 with valid CRC32");
        if (t_del1) {
            const int expected_del1_count =
                static_cast<int>(std::min<std::size_t>(15, BOOK_DEPTH));
            check_eq(static_cast<int>(t_del1->bid_count), expected_del1_count,
                     "Kraken depth=25: post-del10 bid_count == min(15, BOOK_DEPTH)");
            check_eq(static_cast<int>(t_del1->ask_count), expected_del1_count,
                     "Kraken depth=25: post-del10 ask_count == min(15, BOOK_DEPTH)");
            check_eq(t_del1->bids[0].price, int64_t{990} * PRICE_SCALE, "Kraken depth=25: promoted bids[0] == 990");
            check_eq(t_del1->bids[9].price, int64_t{981} * PRICE_SCALE, "Kraken depth=25: promoted bids[9] == 981");
            check_eq(t_del1->asks[0].price, int64_t{1011} * PRICE_SCALE, "Kraken depth=25: promoted asks[0] == 1011");
            check_eq(t_del1->asks[9].price, int64_t{1020} * PRICE_SCALE, "Kraken depth=25: promoted asks[9] == 1020");
        }

        // Delete next 10 levels (11..20) -> final 5 levels (21..25) promoted
        std::vector<KrakenLevelStr> del_next10_bids;
        std::vector<KrakenLevelStr> del_next10_asks;
        for (int i = 10; i < 20; ++i) {
            del_next10_bids.push_back({bids25[static_cast<std::size_t>(i)].price, "0.0"});
            del_next10_asks.push_back({asks25[static_cast<std::size_t>(i)].price, "0.0"});
        }
        std::vector<KrakenLevelStr> rem5_bids(bids25.begin() + 20, bids25.end());
        std::vector<KrakenLevelStr> rem5_asks(asks25.begin() + 20, asks25.end());
        const uint32_t crc_after_del20 = compute_kraken_crc_decimal(rem5_asks, rem5_bids);

        auto t_del2 = parser.parse(
            build_kraken_book_json("update", "SOL/USDC", del_next10_bids, del_next10_asks, crc_after_del20),
            702);
        check(t_del2.has_value(), "Kraken depth=25: deleting levels 11..20 promotes final 5 levels (21..25)");
        if (t_del2) {
            check_eq(static_cast<int>(t_del2->bid_count), 5, "Kraken depth=25: final bid_count == 5");
            check_eq(static_cast<int>(t_del2->ask_count), 5, "Kraken depth=25: final ask_count == 5");
            check_eq(t_del2->bids[0].price, int64_t{980} * PRICE_SCALE, "Kraken depth=25: final bids[0] == 980");
            check_eq(t_del2->bids[4].price, int64_t{976} * PRICE_SCALE, "Kraken depth=25: final bids[4] == 976");
            check_eq(t_del2->asks[0].price, int64_t{1021} * PRICE_SCALE, "Kraken depth=25: final asks[0] == 1021");
            check_eq(t_del2->asks[4].price, int64_t{1025} * PRICE_SCALE, "Kraken depth=25: final asks[4] == 1025");
        }
        check_eq(invalidated_calls, 0, "Kraken depth=25: zero invalidations across all deletions");
    }

    // 5.9 Depth=100 production mode: heap-backed storage, Top-50 slicing, Top-10 CRC32, deep promotion
    {
        check(sizeof(KrakenBookParser) < 4096,
              "KrakenBookParser stays compact on stack (books_ heap-allocated)");

        int invalidated_calls = 0;
        int activity_calls = 0;
        int64_t last_activity_ts = 0;
        constexpr std::size_t SUB_DEPTH = 100;
        KrakenBookParser parser(
            [&](SymbolID) { ++invalidated_calls; },
            SUB_DEPTH,
            [&](int64_t ts_ns) {
                ++activity_calls;
                last_activity_ts = ts_ns;
            });

        std::vector<KrakenLevelStr> bids100;
        std::vector<KrakenLevelStr> asks100;
        bids100.reserve(SUB_DEPTH);
        asks100.reserve(SUB_DEPTH);
        for (int i = 0; i < static_cast<int>(SUB_DEPTH); ++i) {
            bids100.push_back({std::to_string(10000 - i) + ".0", "1.0"});
            asks100.push_back({std::to_string(10001 + i) + ".0", "1.0"});
        }

        const std::vector<KrakenLevelStr> top10_bids(bids100.begin(), bids100.begin() + 10);
        const std::vector<KrakenLevelStr> top10_asks(asks100.begin(), asks100.begin() + 10);
        const uint32_t snap100_crc = compute_kraken_crc_decimal(top10_asks, top10_bids);

        auto t_snap = parser.parse(
            build_kraken_book_json("snapshot", "BTC/EUR", bids100, asks100, snap100_crc), 800);
        check(t_snap.has_value(), "Kraken depth=100: 100-level snapshot parses with top-10 CRC32");
        if (t_snap) {
            check_eq(static_cast<int>(t_snap->bid_count), static_cast<int>(BOOK_DEPTH),
                     "Kraken depth=100: emitted bid_count capped at BOOK_DEPTH (50)");
            check_eq(static_cast<int>(t_snap->ask_count), static_cast<int>(BOOK_DEPTH),
                     "Kraken depth=100: emitted ask_count capped at BOOK_DEPTH (50)");
            check_eq(t_snap->bids[0].price, int64_t{10000} * PRICE_SCALE, "Kraken depth=100: snap bids[0] == 10000");
            check_eq(t_snap->bids[BOOK_DEPTH - 1].price, int64_t{9951} * PRICE_SCALE,
                     "Kraken depth=100: snap bids[49] == 9951");
            check_eq(t_snap->asks[0].price, int64_t{10001} * PRICE_SCALE, "Kraken depth=100: snap asks[0] == 10001");
            check_eq(t_snap->asks[BOOK_DEPTH - 1].price, int64_t{10050} * PRICE_SCALE,
                     "Kraken depth=100: snap asks[49] == 10050");
        }

        // Mutating a deep level (index 60, outside Top-10 and Top-50) must NOT change CRC32,
        // skips emitting a redundant tick, increments deep_updates_skipped, and refreshes liveness.
        bids100[60].qty = "7.5";
        asks100[60].qty = "8.25";
        auto t_deep = parser.parse_view(
            build_kraken_book_json(
                "update", "BTC/EUR",
                {{bids100[60].price, "7.5"}},
                {{asks100[60].price, "8.25"}},
                snap100_crc),
            801);
        check(!t_deep.has_value(),
              "Kraken depth=100: deep update outside top-50 skips emitting redundant tick");
        check_eq(parser.stats().deep_updates_skipped, uint64_t{1},
                 "Kraken depth=100: deep_updates_skipped == 1 after deep modify");
        check_eq(activity_calls, 1,
                 "Kraken depth=100: deep update invokes activity callback");
        check_eq(last_activity_ts, int64_t{801},
                 "Kraken depth=100: activity callback receives exact ts 801");
        check_eq(invalidated_calls, 0,
                 "Kraken depth=100: valid deep update does not invalidate");

        // Deep-only insert and delete (beyond top-50) also skip emitting while verifying CRC32
        check(!parser.parse_view(
                   build_kraken_book_json("update", "BTC/EUR", {{"9800.0", "2.0"}}, {}, snap100_crc),
                   802)
                   .has_value(),
              "Kraken depth=100: deep-only insert skips emitting");
        check(!parser.parse_view(
                   build_kraken_book_json("update", "BTC/EUR", {{"9800.0", "0"}}, {}, snap100_crc),
                   803)
                   .has_value(),
              "Kraken depth=100: deep-only delete skips emitting");
        check_eq(parser.stats().deep_updates_skipped, uint64_t{3},
                 "Kraken depth=100: deep_updates_skipped == 3 after modify + insert + delete");
        check_eq(activity_calls, 3,
                 "Kraken depth=100: deep insert/delete invoke activity callback");

        // Empty update (no levels applied): refreshes liveness without incrementing deep_updates_skipped
        check(!parser.parse_view(
                   build_kraken_book_json("update", "BTC/EUR", {}, {}, snap100_crc),
                   804)
                   .has_value(),
              "Kraken depth=100: empty update skips emitting");
        check_eq(parser.stats().deep_updates_skipped, uint64_t{3},
                 "Kraken depth=100: empty update does not increment deep_updates_skipped");
        check_eq(activity_calls, 4,
                 "Kraken depth=100: empty update invokes activity callback");

        // Mixed update (deep level index 60 + top-50 level index 20, outside top-10 CRC) emits a view
        bids100[20].qty = "2.5";
        auto t_mixed = parser.parse_view(
            build_kraken_book_json(
                "update", "BTC/EUR",
                {{bids100[60].price, "7.5"}, {bids100[20].price, "2.5"}},
                {},
                snap100_crc),
            805);
        check(t_mixed.has_value(),
              "Kraken depth=100: mixed deep + top-50 update emits view");
        if (t_mixed) {
            check_eq(t_mixed->bids[20].qty, int64_t{250'000'000},
                     "Kraken depth=100: mixed update applied top-50 level qty");
        }
        check_eq(parser.stats().deep_updates_skipped, uint64_t{3},
                 "Kraken depth=100: mixed update does not increment deep_updates_skipped");
        check_eq(activity_calls, 4,
                 "Kraken depth=100: emitted mixed update does not invoke activity callback");

        // Delete top 30 levels -> levels 30..79 (including modified index 60) promote into emitted Top-50 tick
        std::vector<KrakenLevelStr> del30_bids;
        std::vector<KrakenLevelStr> del30_asks;
        del30_bids.reserve(30);
        del30_asks.reserve(30);
        for (std::size_t i = 0; i < 30; ++i) {
            del30_bids.push_back({bids100[i].price, "0"});
            del30_asks.push_back({asks100[i].price, "0.0"});
        }
        const std::vector<KrakenLevelStr> new_top10_bids(bids100.begin() + 30, bids100.begin() + 40);
        const std::vector<KrakenLevelStr> new_top10_asks(asks100.begin() + 30, asks100.begin() + 40);
        const uint32_t post_del30_crc = compute_kraken_crc_decimal(new_top10_asks, new_top10_bids);

        auto t_del = parser.parse(
            build_kraken_book_json("update", "BTC/EUR", del30_bids, del30_asks, post_del30_crc), 806);
        check(t_del.has_value(), "Kraken depth=100: deleting top 30 promotes deeper levels with valid CRC32");
        if (t_del) {
            check_eq(static_cast<int>(t_del->bid_count), static_cast<int>(BOOK_DEPTH),
                     "Kraken depth=100: post-del30 bid_count remains BOOK_DEPTH (50)");
            check_eq(static_cast<int>(t_del->ask_count), static_cast<int>(BOOK_DEPTH),
                     "Kraken depth=100: post-del30 ask_count remains BOOK_DEPTH (50)");
            check_eq(t_del->bids[0].price, int64_t{9970} * PRICE_SCALE, "Kraken depth=100: promoted bids[0] == 9970");
            check_eq(t_del->bids[30].price, int64_t{9940} * PRICE_SCALE, "Kraken depth=100: promoted bids[30] == 9940");
            check_eq(t_del->bids[30].qty, int64_t{750'000'000}, "Kraken depth=100: promoted bids[30] retains deep qty 7.5");
            check_eq(t_del->bids[BOOK_DEPTH - 1].price, int64_t{9921} * PRICE_SCALE,
                     "Kraken depth=100: promoted bids[49] == 9921 (from index 79)");
            check_eq(t_del->asks[0].price, int64_t{10031} * PRICE_SCALE, "Kraken depth=100: promoted asks[0] == 10031");
            check_eq(t_del->asks[30].price, int64_t{10061} * PRICE_SCALE, "Kraken depth=100: promoted asks[30] == 10061");
            check_eq(t_del->asks[30].qty, int64_t{825'000'000}, "Kraken depth=100: promoted asks[30] retains deep qty 8.25");
            check_eq(t_del->asks[BOOK_DEPTH - 1].price, int64_t{10080} * PRICE_SCALE,
                     "Kraken depth=100: promoted asks[49] == 10080 (from index 79)");
        }
        check_eq(invalidated_calls, 0, "Kraken depth=100: zero invalidations across deep update and deletions");

        // Deep-only update (index 60 of remaining 70 levels -> price 9910.0) with INVALID CRC32
        // must fail closed: invalidate, increment checksum_mismatches, and NOT skip/refresh activity.
        const auto bad_deep = parser.parse_view(
            build_kraken_book_json("update", "BTC/EUR", {{bids100[90].price, "3.0"}}, {},
                                   post_del30_crc ^ 0x1U),
            807);
        check(!bad_deep.has_value(),
              "Kraken depth=100: deep-only update with bad CRC32 returns nullopt");
        check_eq(parser.stats().checksum_mismatches, uint64_t{1},
                 "Kraken depth=100: deep-only bad CRC32 increments checksum_mismatches");
        check_eq(parser.stats().deep_updates_skipped, uint64_t{3},
                 "Kraken depth=100: deep-only bad CRC32 does not increment deep_updates_skipped");
        check_eq(activity_calls, 4,
                 "Kraken depth=100: deep-only bad CRC32 does not invoke activity callback");
        check_eq(invalidated_calls, 1,
                 "Kraken depth=100: deep-only bad CRC32 fires on_invalidated");
    }

    // 5.10 Single-pass parsing: omitted timestamp, out-of-order JSON fields, omitted bids/asks on updates
    {
        int inv = 0;
        KrakenBookParser parser([&](SymbolID) { ++inv; });

        const std::vector<KrakenLevelStr> snap_bids = {{"41000.5", "1.5"}, {"41000.0", "2.0"}};
        const std::vector<KrakenLevelStr> snap_asks = {{"41001.0", "0.75"}, {"41002.0", "3.0"}};
        const uint32_t snap_crc = compute_kraken_crc_decimal(snap_asks, snap_bids);

        // Snapshot with omitted "timestamp"
        const auto t_no_ts = parser.parse(
            build_kraken_book_json("snapshot", "BTC/EUR", snap_bids, snap_asks, snap_crc, ""),
            900);
        check(t_no_ts.has_value(), "Kraken single-pass: snapshot without timestamp parses");
        if (t_no_ts) {
            check_eq(t_no_ts->exchange_ts_ms, int64_t{0},
                     "Kraken single-pass: omitted timestamp yields exchange_ts_ms == 0");
            check_eq(static_cast<int>(t_no_ts->bid_count), 2,
                     "Kraken single-pass: no-ts snapshot bid_count == 2");
            check_eq(static_cast<int>(t_no_ts->ask_count), 2,
                     "Kraken single-pass: no-ts snapshot ask_count == 2");
        }

        // Snapshot with out-of-order JSON fields ("timestamp", "checksum", "asks", "bids", "symbol" last)
        const std::string ooo_snap =
            R"({"channel":"book","type":"snapshot","data":[{"timestamp":"2026-12-12T08:49:12.789123Z","checksum":)" +
            std::to_string(snap_crc) +
            R"(,"asks":[{"price":41001.0,"qty":0.75},{"price":41002.0,"qty":3.0}],"bids":[{"price":41000.5,"qty":1.5},{"price":41000.0,"qty":2.0}],"symbol":"BTC/EUR"}]})";
        const auto t_ooo = parser.parse(ooo_snap, 901);
        check(t_ooo.has_value(), "Kraken single-pass: out-of-order snapshot (symbol last) parses");
        if (t_ooo) {
            check_eq(t_ooo->exchange_ts_ms, int64_t{1'797'065'352'789},
                     "Kraken single-pass: out-of-order snapshot exchange_ts_ms exact");
            check_eq(t_ooo->bids[0].price, int64_t{4'100'050'000'000},
                     "Kraken single-pass: out-of-order snapshot best bid exact");
            check_eq(t_ooo->asks[0].price, int64_t{4'100'100'000'000},
                     "Kraken single-pass: out-of-order snapshot best ask exact");
        }

        // Update with out-of-order fields & omitted "bids" and "timestamp"
        const uint32_t upd1_crc = compute_kraken_crc_decimal(
            {{"41001.0", "1.25"}, {"41002.0", "3.0"}}, snap_bids);
        const std::string upd_no_bids =
            R"({"channel":"book","type":"update","data":[{"checksum":)" +
            std::to_string(upd1_crc) +
            R"(,"asks":[{"price":41001.0,"qty":1.25}],"symbol":"BTC/EUR"}]})";
        const auto t_upd1 = parser.parse(upd_no_bids, 902);
        check(t_upd1.has_value(), "Kraken single-pass: out-of-order update omitting bids/timestamp parses");
        if (t_upd1) {
            check_eq(t_upd1->asks[0].qty, int64_t{125'000'000},
                     "Kraken single-pass: update omitting bids updated ask qty");
            check_eq(t_upd1->exchange_ts_ms, int64_t{0},
                     "Kraken single-pass: update omitting timestamp has exchange_ts_ms == 0");
        }

        // Update with out-of-order fields & omitted "asks"
        const uint32_t upd2_crc = compute_kraken_crc_decimal(
            {{"41001.0", "1.25"}, {"41002.0", "3.0"}},
            {{"41000.5", "2.5"}, {"41000.0", "2.0"}});
        const std::string upd_no_asks =
            R"({"channel":"book","type":"update","data":[{"timestamp":"2026-12-12T08:49:13.001Z","bids":[{"price":41000.5,"qty":2.5}],"checksum":)" +
            std::to_string(upd2_crc) + R"(,"symbol":"BTC/EUR"}]})";
        const auto t_upd2 = parser.parse(upd_no_asks, 903);
        check(t_upd2.has_value(), "Kraken single-pass: out-of-order update omitting asks parses");
        if (t_upd2) {
            check_eq(t_upd2->bids[0].qty, int64_t{250'000'000},
                     "Kraken single-pass: update omitting asks updated bid qty");
            check_eq(t_upd2->exchange_ts_ms, int64_t{1'797'065'353'001},
                     "Kraken single-pass: update omitting asks timestamp exact");
        }
        check_eq(inv, 0, "Kraken single-pass: zero invalidations");
    }

    // 5.11 Standalone format_checksum_token validation & crossed/locked book invalidation
    {
        for (const std::string_view bad_tok : {
                 "1e+-3", "1e++3", "1e--3", "1e-+3", "1e+", "1e-", "1e",
                 "", ".", "1e33", "1e-33"}) {
            check(!KrakenBookParser::format_checksum_token(bad_tok).has_value(),
                  "format_checksum_token rejects malformed token");
        }
        const auto t1 = KrakenBookParser::format_checksum_token("1.5e+2");
        const auto t2 = KrakenBookParser::format_checksum_token("1.5e-2");
        const auto t3 = KrakenBookParser::format_checksum_token("0.0010");
        const auto t4 = KrakenBookParser::format_checksum_token("0.0");
        check(t1.has_value() && t1->view() == "150", "format_checksum_token(\"1.5e+2\") == \"150\"");
        check(t2.has_value() && t2->view() == "15", "format_checksum_token(\"1.5e-2\") == \"15\"");
        check(t3.has_value() && t3->view() == "10", "format_checksum_token(\"0.0010\") == \"10\"");
        check(t4.has_value() && t4->view() == "0", "format_checksum_token(\"0.0\") == \"0\"");

        // Crossed snapshot (best_bid > best_ask) invalidates and calls callback
        int inv_cross = 0;
        KrakenBookParser cross_parser([&](SymbolID) { ++inv_cross; });
        {
            StreamRedirect silence(std::cerr);
            const std::vector<KrakenLevelStr> c_bids = {{"2005.0", "1.0"}};
            const std::vector<KrakenLevelStr> c_asks = {{"2000.0", "1.0"}};
            check(!cross_parser.parse(
                       build_kraken_book_json("snapshot", "ETH/EUR", c_bids, c_asks,
                                              compute_kraken_crc_decimal(c_asks, c_bids)),
                       100).has_value(),
                  "Kraken crossed snapshot returns nullopt");
        }
        check_eq(inv_cross, 1, "Kraken crossed snapshot fires invalidation callback");

        // Valid snapshot followed by locked update (best_bid == best_ask) invalidates and drops follow-ups
        const std::vector<KrakenLevelStr> ok_bids = {{"2000.0", "1.0"}};
        const std::vector<KrakenLevelStr> ok_asks = {{"2001.0", "1.0"}};
        check(cross_parser.parse(
                  build_kraken_book_json("snapshot", "ETH/EUR", ok_bids, ok_asks,
                                         compute_kraken_crc_decimal(ok_asks, ok_bids)),
                  101).has_value(),
              "Kraken crossed test: valid snapshot accepted");
        {
            StreamRedirect silence(std::cerr);
            const std::vector<KrakenLevelStr> lock_asks = {{"2000.0", "1.0"}};
            check(!cross_parser.parse(
                       build_kraken_book_json("update", "ETH/EUR", {{"2000.0", "1.0"}},
                                              {{"2000.0", "1.0"}, {"2001.0", "0"}},
                                              compute_kraken_crc_decimal(lock_asks, ok_bids)),
                       102).has_value(),
                  "Kraken locked update (bid == ask) returns nullopt");
        }
        check_eq(inv_cross, 2, "Kraken locked update fires invalidation callback");

        // Subsequent update ignored until a fresh snapshot arrives
        const std::vector<KrakenLevelStr> post_asks = {{"2002.0", "1.0"}};
        check(!cross_parser.parse(
                   build_kraken_book_json("update", "ETH/EUR", {}, post_asks,
                                          compute_kraken_crc_decimal(post_asks, ok_bids)),
                   103).has_value(),
              "Kraken locked update: subsequent update ignored until fresh snapshot");
        check_eq(inv_cross, 2, "Kraken locked update: ignored update does not re-invalidate");
    }
}

// ============================================================================
// 7. Single-Source-of-Truth Symbol Registry & Subscription Builder tests
// ============================================================================
void test_symbol_registry() {
    using namespace adapters::exchanges;
    using namespace domain;
    std::cout << "\n--- Symbol Registry & Subscription Builder Tests ---\n";

    check(SYMBOL_COUNT > 0, "SYMBOL_COUNT > 0");
    check_eq(all_symbols(&SymbolNames::dash).size(), SYMBOL_COUNT, "all_symbols(dash).size() == SYMBOL_COUNT");
    check_eq(all_symbols(&SymbolNames::slash).size(), SYMBOL_COUNT, "all_symbols(slash).size() == SYMBOL_COUNT");

    const auto okx_all = all_symbols(&SymbolNames::dash);
    const auto kraken_all = all_symbols(&SymbolNames::slash);
    const std::string okx_sub = build_okx_subscribe_json("books");
    const std::string kraken_sub = build_kraken_subscribe_json(100);

    for (std::size_t i = 0; i < SYMBOL_COUNT; ++i) {
        const auto sym = static_cast<SymbolID>(i);
        const std::string_view canonical = symbol_to_string(sym);
        const std::string label = "Symbol[" + std::to_string(i) + "] (" + std::string(canonical) + ")";

        check(!canonical.empty() && canonical != "UNKNOWN",
              (label + ": canonical name non-empty").c_str());
        check(adapters::console::to_string(sym) == canonical,
              (label + ": console::to_string matches domain::symbol_to_string").c_str());

        const std::string_view okx_name = format_symbol(sym, &SymbolNames::dash);
        check(!okx_name.empty(), (label + ": OKX forward mapping non-empty").c_str());
        check(parse_symbol(okx_name, &SymbolNames::dash) == sym,
              (label + ": OKX forward/reverse round-trip").c_str());
        check(okx_all[i] == okx_name, (label + ": all_symbols(dash) matches format_symbol").c_str());
        check(okx_sub.find(std::string(R"("instId":")") + std::string(okx_name) + '"') != std::string::npos,
              (label + ": present in OKX subscribe JSON").c_str());

        const std::string_view kraken_name = format_symbol(sym, &SymbolNames::slash);
        check(!kraken_name.empty(), (label + ": Kraken forward mapping non-empty").c_str());
        check(parse_symbol(kraken_name, &SymbolNames::slash) == sym,
              (label + ": Kraken forward/reverse round-trip").c_str());
        check(kraken_all[i] == kraken_name, (label + ": all_symbols(slash) matches format_symbol").c_str());
        check(kraken_sub.find(std::string("\"") + std::string(kraken_name) + '"') != std::string::npos,
              (label + ": present in Kraken subscribe JSON").c_str());
    }

    // Out-of-range / unknown symbol checks
    check(symbol_to_string(SymbolID::Count) == "UNKNOWN", "symbol_to_string(Count) == UNKNOWN");
    check(adapters::console::to_string(SymbolID::Count) == "UNKNOWN", "console::to_string(Count) == UNKNOWN");
    check(format_symbol(SymbolID::Count, &SymbolNames::dash).empty(), "format_symbol(Count, dash) empty");
    check(format_symbol(SymbolID::Count, &SymbolNames::slash).empty(), "format_symbol(Count, slash) empty");
    check(!parse_symbol("INVALID-PAIR", &SymbolNames::dash).has_value(), "parse_symbol unknown dash returns nullopt");
    check(!parse_symbol("INVALID/PAIR", &SymbolNames::slash).has_value(), "parse_symbol unknown slash returns nullopt");

    // Verify generated subscription payloads parse as valid JSON with expected structure
    simdjson::ondemand::parser json_parser;
    {
        simdjson::padded_string padded(okx_sub);
        simdjson::ondemand::document doc;
        simdjson::ondemand::array args;
        std::string_view op;
        bool ok = (json_parser.iterate(padded).get(doc) == simdjson::SUCCESS &&
                   doc["op"].get_string().get(op) == simdjson::SUCCESS &&
                   op == "subscribe" &&
                   doc["args"].get_array().get(args) == simdjson::SUCCESS);
        std::size_t count = 0;
        if (ok) {
            for (auto elem : args) {
                std::string_view ch;
                if (elem["channel"].get_string().get(ch) != simdjson::SUCCESS || ch != "books") {
                    ok = false;
                    break;
                }
                ++count;
            }
        }
        check(ok && count == SYMBOL_COUNT, "OKX subscribe JSON is valid JSON with SYMBOL_COUNT args");
    }
    {
        simdjson::padded_string padded(kraken_sub);
        simdjson::ondemand::document doc;
        simdjson::ondemand::object params;
        simdjson::ondemand::array syms;
        std::string_view method;
        uint64_t depth = 0;
        bool ok = (json_parser.iterate(padded).get(doc) == simdjson::SUCCESS &&
                   doc["method"].get_string().get(method) == simdjson::SUCCESS &&
                   method == "subscribe" &&
                   doc["params"].get_object().get(params) == simdjson::SUCCESS &&
                   params["symbol"].get_array().get(syms) == simdjson::SUCCESS);
        std::size_t count = 0;
        if (ok) {
            for (auto elem : syms) {
                std::string_view s;
                if (elem.get_string().get(s) != simdjson::SUCCESS || s.empty()) {
                    ok = false;
                    break;
                }
                ++count;
            }
        }
        ok = ok && (params["depth"].get_uint64().get(depth) == simdjson::SUCCESS && depth == 100);
        check(ok && count == SYMBOL_COUNT, "Kraken subscribe JSON is valid JSON with SYMBOL_COUNT symbols & depth=100");
    }

    // Single-symbol subscribe / unsubscribe JSON builders
    check(build_okx_unsubscribe_json(SymbolID::BTCEUR) ==
              R"({"op":"unsubscribe","args":[{"channel":"books","instId":"BTC-EUR"}]})",
          "build_okx_unsubscribe_json(BTCEUR) exact JSON");
    check(build_okx_subscribe_json(SymbolID::BTCEUR) ==
              R"({"op":"subscribe","args":[{"channel":"books","instId":"BTC-EUR"}]})",
          "build_okx_subscribe_json(BTCEUR) exact JSON");
    check(build_kraken_unsubscribe_json(SymbolID::BTCEUR, 100) ==
              R"({"method":"unsubscribe","params":{"channel":"book","symbol":["BTC/EUR"],"depth":100}})",
          "build_kraken_unsubscribe_json(BTCEUR, 100) exact JSON");
    check(build_kraken_subscribe_json(SymbolID::BTCEUR, 100) ==
              R"({"method":"subscribe","params":{"channel":"book","symbol":["BTC/EUR"],"depth":100,"snapshot":true}})",
          "build_kraken_subscribe_json(BTCEUR, 100) exact JSON");

    // Out-of-range SymbolID returns empty string
    check(build_okx_unsubscribe_json(SymbolID::Count).empty() &&
              build_okx_subscribe_json(SymbolID::Count).empty() &&
              build_kraken_unsubscribe_json(SymbolID::Count, 100).empty() &&
              build_kraken_subscribe_json(SymbolID::Count, 100).empty(),
          "Single-symbol builders return empty string for SymbolID::Count");
}



// ============================================================================
// 8. Additional Fixed-Point / ISO-8601 / JSON Number Helper Tests
// ============================================================================
void test_time_and_json_number_helpers() {
    using namespace adapters::exchanges;
    std::cout << "\n--- Time & JSON Number Helper Tests ---\n";

    // days_from_civil
    check_eq(days_from_civil(1970, 1, 1), int64_t{0}, "days_from_civil(1970-01-01) == 0");
    check_eq(days_from_civil(1970, 1, 2), int64_t{1}, "days_from_civil(1970-01-02) == 1");
    check_eq(days_from_civil(1969, 12, 31), int64_t{-1}, "days_from_civil(1969-12-31) == -1");
    check_eq(days_from_civil(2000, 2, 29), int64_t{11016}, "days_from_civil(2000-02-29) == 11016");
    check_eq(days_from_civil(2000, 3, 1), int64_t{11017}, "days_from_civil(2000-03-01) == 11017");
    check_eq(days_from_civil(2024, 2, 29), int64_t{19782}, "days_from_civil(2024-02-29) == 19782");
    check_eq(days_from_civil(2024, 3, 1), int64_t{19783}, "days_from_civil(2024-03-01) == 19783");
    check_eq(days_from_civil(2023, 3, 1) - days_from_civil(2023, 2, 28), int64_t{1},
             "days_from_civil: 2023 is not a leap year");
    check_eq(days_from_civil(2100, 3, 1) - days_from_civil(2100, 2, 28), int64_t{1},
             "days_from_civil: 2100 century year is not a leap year");

    // parse_iso8601_ms valid cases
    check_eq(parse_iso8601_ms("1970-01-01T00:00:00Z").value_or(-1), int64_t{0},
             "parse_iso8601_ms epoch == 0");
    check_eq(parse_iso8601_ms("1970-01-01T00:00:00.5Z").value_or(-1), int64_t{500},
             "parse_iso8601_ms 1-digit frac .5 -> 500ms");
    check_eq(parse_iso8601_ms("1970-01-01T00:00:00.05Z").value_or(-1), int64_t{50},
             "parse_iso8601_ms 2-digit frac .05 -> 50ms");
    check_eq(parse_iso8601_ms("1970-01-01T00:00:00.12Z").value_or(-1), int64_t{120},
             "parse_iso8601_ms 2-digit frac .12 -> 120ms");
    check_eq(parse_iso8601_ms("1970-01-01T00:00:00.123456Z").value_or(-1), int64_t{123},
             "parse_iso8601_ms 6-digit frac .123456 -> 123ms");
    check_eq(parse_iso8601_ms("2000-02-29T12:34:56.789Z").value_or(-1),
             int64_t{11016} * 86'400'000 + int64_t{(12 * 3600 + 34 * 60 + 56)} * 1000 + 789,
             "parse_iso8601_ms leap day 2000-02-29");
    check_eq(parse_iso8601_ms("2024-02-29T23:59:59.999Z").value_or(-1),
             int64_t{19782} * 86'400'000 + int64_t{86'399'999},
             "parse_iso8601_ms leap day 2024-02-29");
    check_eq(parse_iso8601_ms("1970-01-01T00:00:60Z").value_or(-1), int64_t{60'000},
             "parse_iso8601_ms leap second :60 accepted");

    // parse_iso8601_ms rejections
    for (const std::string_view bad_ts : {
             "2024-00-01T00:00:00Z",
             "2024-13-01T00:00:00Z",
             "2024-01-00T00:00:00Z",
             "2024-01-32T00:00:00Z",
             "2024-01-01T24:00:00Z",
             "2024-01-01T00:60:00Z",
             "2024-01-01T00:00:61Z",
             "2024-01-01T00:00:00",
             "2024-01-01T00:00:00+00:00",
             "2024-01-01T00:00:00.Z",
             "2024-01-01 00:00:00Z",
             "2024-01-01"}) {
        check(!parse_iso8601_ms(bad_ts).has_value(),
              ("parse_iso8601_ms rejects '" + std::string(bad_ts) + "'").c_str());
    }

    // is_literal_zero_token
    for (const std::string_view z : {
             "0", "0.0", "0.00000000", "00", "0e0", "0.0E-9", "0e+5"}) {
        check(is_literal_zero_token(z),
              ("is_literal_zero_token true for '" + std::string(z) + "'").c_str());
    }
    for (const std::string_view nz : {
             "", ".", "0..0", "0.000000001", "1e-9", "-0", "+0", " 0", "0a"}) {
        check(!is_literal_zero_token(nz),
              ("is_literal_zero_token false for '" + std::string(nz) + "'").c_str());
    }

    // trim_json_number
    check(trim_json_number("123.45") == "123.45", "trim_json_number plain decimal");
    check(trim_json_number("  1.5e-3 ,") == "1.5e-3", "trim_json_number ws + comma");
    check(trim_json_number("\t\n42\r}") == "42", "trim_json_number tabs/newlines + brace");
    check(trim_json_number("0]") == "0", "trim_json_number zero + bracket");
    for (const std::string_view bad_num : {"123abc", "12.3 45,", "123\"}", "", "   "}) {
        check(trim_json_number(bad_num).empty(),
              ("trim_json_number rejects '" + std::string(bad_num) + "'").c_str());
    }
}

// ============================================================================
// 9. KrakenBookParser Depth Clamping & Non-String Timestamp Tests
// ============================================================================
void test_kraken_parser_depth_and_timestamp_edge_cases() {
    using namespace adapters::exchanges;
    using namespace domain;
    using namespace test_fixtures;
    std::cout << "\n--- KrakenBookParser Depth Clamping & Timestamp Edge Cases ---\n";

    // subscribed_depth == 0 clamps to 1
    {
        int inv = 0;
        KrakenBookParser parser([&](SymbolID) { ++inv; }, 0);

        const std::vector<KrakenLevelStr> bids2 = {{"1000.0", "1.0"}, {"999.0", "2.0"}};
        const std::vector<KrakenLevelStr> asks2 = {{"1001.0", "1.5"}, {"1002.0", "2.5"}};
        const uint32_t top1_crc = compute_kraken_crc_decimal({asks2[0]}, {bids2[0]});
        const auto t = parser.parse(
            build_kraken_book_json("snapshot", "ETH/EUR", bids2, asks2, top1_crc), 10);
        check(t.has_value(), "Kraken depth=0 clamp: snapshot parses with top-1 CRC32");
        if (t) {
            check_eq(static_cast<int>(t->bid_count), 1, "Kraken depth=0 clamp: bid_count == 1");
            check_eq(static_cast<int>(t->ask_count), 1, "Kraken depth=0 clamp: ask_count == 1");
        }
        check_eq(inv, 0, "Kraken depth=0 clamp: zero invalidations");
    }

    // subscribed_depth > MAX_TRACKED_LEVELS clamps to MAX_TRACKED_LEVELS (128)
    {
        int inv = 0;
        KrakenBookParser parser([&](SymbolID) { ++inv; }, 500);

        constexpr std::size_t TOTAL = 130;
        std::vector<KrakenLevelStr> bids130;
        std::vector<KrakenLevelStr> asks130;
        bids130.reserve(TOTAL);
        asks130.reserve(TOTAL);
        for (int i = 0; i < static_cast<int>(TOTAL); ++i) {
            bids130.push_back({std::to_string(10000 - i) + ".0", "1.0"});
            asks130.push_back({std::to_string(10001 + i) + ".0", "1.0"});
        }

        const std::vector<KrakenLevelStr> top10_bids(bids130.begin(), bids130.begin() + 10);
        const std::vector<KrakenLevelStr> top10_asks(asks130.begin(), asks130.begin() + 10);
        const uint32_t snap_crc = compute_kraken_crc_decimal(top10_asks, top10_bids);

        const auto t_snap = parser.parse(
            build_kraken_book_json("snapshot", "BTC/EUR", bids130, asks130, snap_crc), 20);
        check(t_snap.has_value(), "Kraken depth=500 clamp: 130-level snapshot parses");
        if (t_snap) {
            check_eq(static_cast<int>(t_snap->bid_count), static_cast<int>(BOOK_DEPTH),
                     "Kraken depth=500 clamp: snap bid_count capped at BOOK_DEPTH (50)");
            check_eq(static_cast<int>(t_snap->ask_count), static_cast<int>(BOOK_DEPTH),
                     "Kraken depth=500 clamp: snap ask_count capped at BOOK_DEPTH (50)");
        }

        // Delete top 80 levels -> 128 - 80 == 48 remaining (not 130 - 80 == 50)
        std::vector<KrakenLevelStr> del80_bids;
        std::vector<KrakenLevelStr> del80_asks;
        del80_bids.reserve(80);
        del80_asks.reserve(80);
        for (std::size_t i = 0; i < 80; ++i) {
            del80_bids.push_back({bids130[i].price, "0"});
            del80_asks.push_back({asks130[i].price, "0"});
        }
        const std::vector<KrakenLevelStr> rem_top10_bids(bids130.begin() + 80, bids130.begin() + 90);
        const std::vector<KrakenLevelStr> rem_top10_asks(asks130.begin() + 80, asks130.begin() + 90);
        const uint32_t del_crc = compute_kraken_crc_decimal(rem_top10_asks, rem_top10_bids);

        const auto t_del = parser.parse(
            build_kraken_book_json("update", "BTC/EUR", del80_bids, del80_asks, del_crc), 21);
        check(t_del.has_value(), "Kraken depth=500 clamp: post-del80 update parses");
        if (t_del) {
            check_eq(static_cast<int>(t_del->bid_count), 48,
                     "Kraken depth=500 clamp: remaining bid_count == 48 (128 - 80)");
            check_eq(static_cast<int>(t_del->ask_count), 48,
                     "Kraken depth=500 clamp: remaining ask_count == 48 (128 - 80)");
        }
        check_eq(inv, 0, "Kraken depth=500 clamp: zero invalidations");
    }

    // Non-string "timestamp" invalidates book and clears snapshot state
    {
        int inv = 0;
        KrakenBookParser parser([&](SymbolID) { ++inv; });

        const std::vector<KrakenLevelStr> ok_bids = {{"2000.0", "1.0"}};
        const std::vector<KrakenLevelStr> ok_asks = {{"2001.0", "1.0"}};
        const uint32_t ok_crc = compute_kraken_crc_decimal(ok_asks, ok_bids);

        const std::string num_ts_snap =
            R"({"channel":"book","type":"snapshot","data":[{"symbol":"ETH/EUR","bids":[{"price":2000.0,"qty":1.0}],"asks":[{"price":2001.0,"qty":1.0}],"checksum":)" +
            std::to_string(ok_crc) + R"(,"timestamp":1700000000}]})";
        {
            StreamRedirect silence(std::cerr);
            check(!parser.parse(num_ts_snap, 30).has_value(),
                  "Kraken non-string timestamp: numeric snapshot timestamp returns nullopt");
        }
        check_eq(inv, 1, "Kraken non-string timestamp: numeric snapshot fires on_invalidated");

        check(parser.parse(
                  build_kraken_book_json("snapshot", "ETH/EUR", ok_bids, ok_asks, ok_crc), 31)
                  .has_value(),
              "Kraken non-string timestamp: valid snapshot accepted");

        const std::string null_ts_upd =
            R"({"channel":"book","type":"update","data":[{"symbol":"ETH/EUR","bids":[{"price":2000.0,"qty":2.0}],"checksum":)" +
            std::to_string(compute_kraken_crc_decimal(ok_asks, {{"2000.0", "2.0"}})) +
            R"(,"timestamp":null}]})";
        {
            StreamRedirect silence(std::cerr);
            check(!parser.parse(null_ts_upd, 32).has_value(),
                  "Kraken non-string timestamp: null update timestamp returns nullopt");
        }
        check_eq(inv, 2, "Kraken non-string timestamp: null update fires on_invalidated");

        // Subsequent update ignored because book was cleared
        check(!parser.parse(
                   build_kraken_book_json("update", "ETH/EUR", {}, ok_asks, ok_crc), 33)
                   .has_value(),
              "Kraken non-string timestamp: subsequent update ignored after invalidation");
        check_eq(inv, 2, "Kraken non-string timestamp: ignored update does not re-invalidate");
    }

    // Zero-copy padded_string_view overloads match string_view fallback and fail closed when unpadded
    {
        OkxBookParser okx_p;
        const std::string okx_raw = build_okx_book_json(
            "snapshot", "BTC-EUR", {{"84000.0", "1.5"}}, {{"84001.0", "2.0"}}, 10, -1);
        const simdjson::padded_string okx_padded(okx_raw);
        const auto okx_zero_copy = okx_p.parse_view(
            static_cast<simdjson::padded_string_view>(okx_padded), 100);
        check(okx_zero_copy.has_value(), "OkxBookParser padded_string_view parses valid snapshot");
        if (okx_zero_copy) {
            check_eq(okx_zero_copy->bids[0].price, int64_t{84000} * PRICE_SCALE,
                     "OkxBookParser padded_string_view best bid exact");
            check_eq(okx_zero_copy->asks[0].price, int64_t{84001} * PRICE_SCALE,
                     "OkxBookParser padded_string_view best ask exact");
        }
        const simdjson::padded_string_view okx_unpadded(okx_raw.data(), okx_raw.size(), okx_raw.size());
        check(!okx_p.parse_view(okx_unpadded, 101).has_value(),
              "OkxBookParser padded_string_view fails closed when unpadded");

        KrakenBookParser krk_p;
        const std::vector<KrakenLevelStr> kb = {{"2000.0", "1.0"}};
        const std::vector<KrakenLevelStr> ka = {{"2001.0", "1.5"}};
        const std::string krk_raw = build_kraken_book_json(
            "snapshot", "ETH/EUR", kb, ka, compute_kraken_crc_decimal(ka, kb));
        const simdjson::padded_string krk_padded(krk_raw);
        const auto krk_zero_copy = krk_p.parse_view(
            static_cast<simdjson::padded_string_view>(krk_padded), 200);
        check(krk_zero_copy.has_value(), "KrakenBookParser padded_string_view parses valid snapshot");
        if (krk_zero_copy) {
            check_eq(krk_zero_copy->bids[0].price, int64_t{2000} * PRICE_SCALE,
                     "KrakenBookParser padded_string_view best bid exact");
            check_eq(krk_zero_copy->asks[0].price, int64_t{2001} * PRICE_SCALE,
                     "KrakenBookParser padded_string_view best ask exact");
        }
        const simdjson::padded_string_view krk_unpadded(krk_raw.data(), krk_raw.size(), krk_raw.size());
        check(!krk_p.parse_view(krk_unpadded, 201).has_value(),
              "KrakenBookParser padded_string_view fails closed when unpadded");
    }
}

// ============================================================================
// 10. ConsoleSignalSink & LineBuilder Formatting Tests
// ============================================================================
void test_console_signal_sink_formatting() {
    using namespace domain;
    std::cout << "\n--- ConsoleSignalSink (Async SPSC) Formatting & Drain ---\n";

    ArbitrageSignal sig{};
    sig.symbol               = SymbolID::ETHEUR;
    sig.buy_exchange         = ExchangeID::OKX;
    sig.sell_exchange        = ExchangeID::Kraken;
    sig.buy_levels_used      = 2;
    sig.sell_levels_used     = 3;
    sig.detected_ts_ns       = 1'000'000'000;
    sig.book_staleness_ns    = 4'500'000; // 4 ms
    sig.target_qty           = 125'000'000; // 1.25
    sig.top_ask_price        = 2000 * PRICE_SCALE;
    sig.top_bid_price        = 2020 * PRICE_SCALE;
    sig.vwap_buy_price       = 200'112'345'678; // 2001.12345678
    sig.vwap_sell_price      = 201'950'000'000; // 2019.50
    sig.effective_buy_price  = 200'312'458'024; // 2003.12458024
    sig.effective_sell_price = 201'445'125'000; // 2014.45125
    sig.buy_notional_quote   = 250'390'572'530; // 2503.9057253
    sig.net_profit_quote     = 1'415'833'720; // 14.1583372
    sig.gross_spread_bps     = 91;
    sig.net_spread_bps       = 56;
    sig.exchange_ts_diff_ms  = 17;

    std::ostringstream oss;
    oss << std::hex << std::showbase << std::setfill('0') << std::setprecision(3);
    const auto saved_flags = oss.flags();
    const auto saved_prec  = oss.precision();
    const auto saved_fill  = oss.fill();

    int64_t before_ms = 0;
    int64_t after_ms = 0;
    {
        adapters::console::ConsoleSignalSink sink(oss);
        static_assert(noexcept(sink.on_signal(sig)), "ConsoleSignalSink::on_signal must be noexcept");
        static_assert(noexcept(sink.flush()), "ConsoleSignalSink::flush must be noexcept");
        static_assert(noexcept(sink.stop()), "ConsoleSignalSink::stop must be noexcept");

        before_ms = std::chrono::floor<std::chrono::milliseconds>(
                        std::chrono::system_clock::now())
                        .time_since_epoch()
                        .count();
        check(sink.on_signal(sig), "ConsoleSignalSink::on_signal enqueues signal cleanly");
        sink.flush();
        sink.stop();
        after_ms = std::chrono::floor<std::chrono::milliseconds>(
                       std::chrono::system_clock::now())
                       .time_since_epoch()
                       .count();
        sink.stop(); // idempotent check
        check_eq(sink.dropped_signals(), uint64_t{0}, "ConsoleSignalSink dropped_signals == 0");
    }

    check(oss.flags() == saved_flags, "ConsoleSignalSink preserves ostream flags");
    check_eq(oss.precision(), saved_prec, "ConsoleSignalSink preserves ostream precision");
    check_eq(oss.fill(), saved_fill, "ConsoleSignalSink preserves ostream fill char");

    const std::string rendered = oss.str();
    const std::string expected =
        "[ARB] ETH-EUR BUY OKX -> SELL Kraken"
        " | qty=1.25 (L2/L3)"
        " | top=2000.00/2020.00 vwap=2001.12345678/2019.50 eff=2003.12458024/2014.45125"
        " | gross_bps=91 net_bps=56"
        " | notional=2503.9057253 net_profit=14.1583372"
        " | stale_ms=4 ex_ts_diff_ms=17\n";
    check(rendered.size() == 25 + expected.size() &&
              rendered[24] == ' ' &&
              rendered.substr(25) == expected,
          "ConsoleSignalSink renders timestamp prefix + exact fixed-point line",
          "got: " + rendered);
    bool ts_in_window = false;
    if (rendered.size() >= 24) {
        const auto parsed_ts =
            adapters::exchanges::parse_iso8601_ms(std::string_view{rendered}.substr(0, 24));
        if (parsed_ts.has_value()) {
            ts_in_window = (*parsed_ts >= before_ms && *parsed_ts <= after_ms);
        }
    }
    check(ts_in_window,
          "ConsoleSignalSink timestamp prefix is valid UTC ISO-8601 within emit window",
          "got: " + rendered);

    // Deterministic timestamp formatting checks (leading zeros and Unix epoch)
    {
        adapters::console::detail::LineBuilder lb;
        const auto fixed_tp =
            std::chrono::sys_days{std::chrono::year{2026} / std::chrono::January / 2} +
            std::chrono::hours{3} + std::chrono::minutes{4} +
            std::chrono::seconds{5} + std::chrono::milliseconds{6};
        adapters::console::detail::format_signal(lb, sig, fixed_tp);
        const std::string fixed_rendered{lb.view()};
        const std::string fixed_expected = "2026-01-02T03:04:05.006Z " + expected;
        check(fixed_rendered == fixed_expected,
              "format_signal formats UTC timestamp with leading zeros accurately",
              "got: " + fixed_rendered);
    }
    {
        adapters::console::detail::LineBuilder lb;
        adapters::console::detail::format_signal(lb, sig, std::chrono::system_clock::time_point{});
        const std::string_view epoch_rendered = lb.view();
        constexpr std::string_view epoch_prefix = "1970-01-01T00:00:00.000Z [ARB] ";
        check(epoch_rendered.substr(0, epoch_prefix.size()) == epoch_prefix,
              "format_signal formats Unix epoch timestamp accurately",
              "got: " + std::string{epoch_rendered});
    }

    // Stream exception safety: enqueue succeeds, consumer swallows stream exceptions without terminating
    {
        std::ofstream failing_stream;
        failing_stream.exceptions(std::ios::badbit | std::ios::failbit);
        adapters::console::ConsoleSignalSink failing_sink(failing_stream);
        check(failing_sink.on_signal(sig),
              "ConsoleSignalSink enqueues even when backend ostream throws");
        failing_sink.flush();
        failing_sink.stop();
        check(true, "ConsoleSignalSink::stop swallows ostream exceptions cleanly");
    }

    // Negative smoke-test signal renders signed net_bps & negative net_profit cleanly
    std::ostringstream neg_oss;
    {
        adapters::console::ConsoleSignalSink neg_sink(neg_oss);
        ArbitrageSignal neg_sig{};
        neg_sig.symbol               = SymbolID::BTCEUR;
        neg_sig.buy_exchange         = ExchangeID::Kraken;
        neg_sig.sell_exchange        = ExchangeID::OKX;
        neg_sig.buy_levels_used      = 1;
        neg_sig.sell_levels_used     = 1;
        neg_sig.target_qty           = 1 * QTY_SCALE;
        neg_sig.top_ask_price        = 1000 * PRICE_SCALE;
        neg_sig.top_bid_price        = 999'80'000'000;
        neg_sig.vwap_buy_price       = 1000 * PRICE_SCALE;
        neg_sig.vwap_sell_price      = 999'80'000'000;
        neg_sig.effective_buy_price  = 1000 * PRICE_SCALE;
        neg_sig.effective_sell_price = 999'80'000'000;
        neg_sig.buy_notional_quote   = 1000 * PRICE_SCALE;
        neg_sig.net_profit_quote     = -20'000'000; // -0.20
        neg_sig.gross_spread_bps     = -2;
        neg_sig.net_spread_bps       = -2;
        check(neg_sink.on_signal(neg_sig), "ConsoleSignalSink accepts negative smoke signal");
    }
    const std::string neg_rendered = neg_oss.str();
    check(neg_rendered.find("gross_bps=-2 net_bps=-2") != std::string::npos &&
              neg_rendered.find("net_profit=-0.20") != std::string::npos,
          "ConsoleSignalSink renders negative smoke-test bps and profit cleanly",
          "got: " + neg_rendered);

    // Extreme INT64_MIN / INT64_MAX formatting (no UB negation overflow)
    std::ostringstream ext_oss;
    {
        adapters::console::ConsoleSignalSink ext_sink(ext_oss);
        ArbitrageSignal ext_sig{};
        ext_sig.symbol               = SymbolID::SOLEUR;
        ext_sig.buy_exchange         = ExchangeID::OKX;
        ext_sig.sell_exchange        = ExchangeID::Kraken;
        ext_sig.buy_levels_used      = 50;
        ext_sig.sell_levels_used     = 50;
        ext_sig.book_staleness_ns    = std::numeric_limits<int64_t>::max();
        ext_sig.target_qty           = std::numeric_limits<int64_t>::max();
        ext_sig.top_ask_price        = std::numeric_limits<int64_t>::min();
        ext_sig.top_bid_price        = std::numeric_limits<int64_t>::max();
        ext_sig.vwap_buy_price       = std::numeric_limits<int64_t>::min();
        ext_sig.vwap_sell_price      = std::numeric_limits<int64_t>::max();
        ext_sig.effective_buy_price  = std::numeric_limits<int64_t>::min();
        ext_sig.effective_sell_price = std::numeric_limits<int64_t>::max();
        ext_sig.buy_notional_quote   = std::numeric_limits<int64_t>::max();
        ext_sig.net_profit_quote     = std::numeric_limits<int64_t>::min();
        ext_sig.gross_spread_bps     = std::numeric_limits<int32_t>::min();
        ext_sig.net_spread_bps       = std::numeric_limits<int32_t>::max();
        ext_sig.exchange_ts_diff_ms  = std::numeric_limits<int32_t>::max();
        check(ext_sink.on_signal(ext_sig), "ConsoleSignalSink accepts INT64_MIN/INT64_MAX signal");
    }
    const std::string ext_rendered = ext_oss.str();
    check(ext_rendered.find("qty=92233720368.54775807") != std::string::npos &&
              ext_rendered.find("top=-92233720368.54775808/92233720368.54775807") != std::string::npos &&
              ext_rendered.find("net_profit=-92233720368.54775808") != std::string::npos &&
              !ext_rendered.empty() && ext_rendered.back() == '\n',
          "ConsoleSignalSink formats INT64_MIN/INT64_MAX accurately and terminates with newline",
          "got: " + ext_rendered);

    // RAII shutdown drain test: enqueue 500 distinct signals and immediately destroy sink
    std::ostringstream drain_oss;
    {
        adapters::console::ConsoleSignalSink drain_sink(drain_oss);
        bool all_pushed = true;
        for (int32_t i = 1; i <= 500; ++i) {
            ArbitrageSignal s = sig;
            s.net_spread_bps = i;
            if (!drain_sink.on_signal(s)) {
                all_pushed = false;
                break;
            }
        }
        check(all_pushed, "ConsoleSignalSink RAII drain: all 500 signals enqueued without drops");
    }
    {
        const std::string drained = drain_oss.str();
        std::size_t lines = 0;
        std::size_t search_pos = 0;
        bool in_order = true;
        for (int32_t i = 1; i <= 500; ++i) {
            const std::string needle = "net_bps=" + std::to_string(i) + " ";
            const std::size_t found = drained.find(needle, search_pos);
            if (found == std::string::npos) {
                in_order = false;
                break;
            }
            search_pos = found + needle.size();
            ++lines;
        }
        check(in_order && lines == 500,
              "ConsoleSignalSink RAII drain: all 500 signals flushed in exact FIFO order");
    }

    // Full-ring drop counter & shutdown diagnostic log (deterministic blocked streambuf)
    {
        struct BlockingBuf final : std::streambuf {
            std::atomic<bool> entered{false};
            std::atomic<bool> release{false};
            std::string data{};

            std::streamsize xsputn(const char* s, std::streamsize n) override {
                if (!entered.exchange(true, std::memory_order_release)) {
                    while (!release.load(std::memory_order_acquire)) {
                        std::this_thread::yield();
                    }
                }
                data.append(s, static_cast<std::size_t>(n));
                return n;
            }

            int_type overflow(int_type ch) override {
                if (ch != traits_type::eof()) {
                    const char c = static_cast<char>(ch);
                    xsputn(&c, 1);
                }
                return ch;
            }
        };

        BlockingBuf bbuf;
        std::ostream blocked_out(&bbuf);
        std::ostringstream err_oss;
        {
            adapters::console::AsyncConsoleSignalSink<4> small_sink(blocked_out, err_oss);
            // Signal #0 wakes consumer and blocks it inside xsputn()
            check(small_sink.on_signal(sig), "Small AsyncSink: initial signal enqueued");
            while (!bbuf.entered.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            // Ring capacity 4: next 4 succeed, following 2 drop deterministically
            int accepted_while_blocked = 0;
            int dropped_while_blocked = 0;
            for (int i = 0; i < 6; ++i) {
                if (small_sink.on_signal(sig)) {
                    ++accepted_while_blocked;
                } else {
                    ++dropped_while_blocked;
                }
            }
            check_eq(accepted_while_blocked, 4, "Small AsyncSink: fills capacity-4 ring cleanly");
            check_eq(dropped_while_blocked, 2, "Small AsyncSink: drops 2 overflow signals");
            check_eq(small_sink.dropped_signals(), uint64_t{2},
                     "Small AsyncSink: dropped_signals() == 2");
            bbuf.release.store(true, std::memory_order_release);
            small_sink.stop();
        }
        check(err_oss.str().find("dropped 2 signal(s)") != std::string::npos,
              "Small AsyncSink: stop() logs dropped signal count", err_oss.str());
        std::size_t written_lines = 0;
        for (const char c : bbuf.data) {
            if (c == '\n') ++written_lines;
        }
        check_eq(written_lines, std::size_t{5},
                 "Small AsyncSink: all 5 accepted signals written cleanly");
    }

    // LineBuilder truncation still guarantees terminating newline
    adapters::console::detail::LineBuilder lb;
    const std::string long_text(600, 'X');
    lb.append(long_text);
    lb.finish_line();
    check_eq(lb.view().size(), std::size_t{512}, "LineBuilder truncated length == 512");
    check(lb.view().back() == '\n', "LineBuilder guarantees trailing newline on truncation");

    // Idle wait/wake & responsive stop() test (exercises futex wait/notify_one path)
    {
        std::ostringstream wake_oss;
        std::chrono::milliseconds stop_elapsed{0};
        {
            adapters::console::ConsoleSignalSink wake_sink(wake_oss);
            for (int32_t i = 1; i <= 5; ++i) {
                std::this_thread::sleep_for(std::chrono::milliseconds{5});
                ArbitrageSignal s = sig;
                s.net_spread_bps = i;
                check(wake_sink.on_signal(s), "Idle wake sink: enqueue after idle park");
                wake_sink.flush();
            }
            std::this_thread::sleep_for(std::chrono::milliseconds{5});
            const auto t0 = std::chrono::steady_clock::now();
            wake_sink.stop();
            stop_elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::steady_clock::now() - t0);
        }
        const std::string out = wake_oss.str();
        std::size_t pos = 0;
        bool in_order = true;
        for (int32_t i = 1; i <= 5; ++i) {
            const std::string needle = "net_bps=" + std::to_string(i) + " ";
            const std::size_t found = out.find(needle, pos);
            if (found == std::string::npos) {
                in_order = false;
                break;
            }
            pos = found + needle.size();
        }
        check(in_order, "Idle wake sink: all 5 signals delivered in order across idle cycles");
        check(stop_elapsed.count() < 500,
              "Idle wake sink: stop() wakes parked consumer promptly",
              "stop_ms=" + std::to_string(stop_elapsed.count()));
    }
}

// ============================================================================
// 11. ExchangeRecoveryState Tests
// ============================================================================
void test_exchange_recovery_state() {
    using namespace adapters::network;
    using namespace domain;
    using Clock = std::chrono::steady_clock;
    std::cout << "\n--- ExchangeRecoveryState ---\n";

    // Single-symbol recovery, valid tick reset, 3rd failure quarantine, and 60s expiry
    {
        std::ostringstream log;
        ExchangeRecoveryState recovery(log);
        const Clock::time_point t0{std::chrono::seconds{100}};

        check(recovery.on_invalidation(ExchangeID::Kraken, SymbolID::BTCEUR, t0) ==
                  RecoveryAction::Resubscribe,
              "attempt 1 returns Resubscribe");
        check(!recovery.is_quarantined(SymbolID::BTCEUR), "not quarantined after attempt 1");

        check(recovery.on_invalidation(ExchangeID::Kraken, SymbolID::BTCEUR, t0 + std::chrono::seconds{1}) ==
                  RecoveryAction::Resubscribe,
              "attempt 2 returns Resubscribe");
        check(!recovery.is_quarantined(SymbolID::BTCEUR), "not quarantined after attempt 2");

        // Valid tick resets consecutive_failures
        recovery.on_valid_tick(SymbolID::BTCEUR);

        check(recovery.on_invalidation(ExchangeID::Kraken, SymbolID::BTCEUR, t0 + std::chrono::seconds{2}) ==
                  RecoveryAction::Resubscribe,
              "attempt 1 after valid tick reset returns Resubscribe");
        check(recovery.on_invalidation(ExchangeID::Kraken, SymbolID::BTCEUR, t0 + std::chrono::seconds{3}) ==
                  RecoveryAction::Resubscribe,
              "attempt 2 after valid tick reset returns Resubscribe");

        // 3rd consecutive invalidation quarantines only BTCEUR for 60s
        const auto t_quar = t0 + std::chrono::seconds{4};
        check(recovery.on_invalidation(ExchangeID::Kraken, SymbolID::BTCEUR, t_quar) ==
                  RecoveryAction::Quarantine,
              "attempt 3 returns Quarantine");
        check(recovery.is_quarantined(SymbolID::BTCEUR), "BTCEUR is quarantined");
        check(!recovery.is_quarantined(SymbolID::ETHEUR), "healthy ETHEUR is not quarantined");
        check(log.str().find("Quarantining BTC-EUR on Kraken for 60s after 3 consecutive snapshot failures") !=
                  std::string::npos,
              "logs quarantine warning");

        // Duplicate invalidation while quarantined returns None; on_valid_tick does not lift quarantine
        check(recovery.on_invalidation(ExchangeID::Kraken, SymbolID::BTCEUR, t_quar + std::chrono::seconds{10}) ==
                  RecoveryAction::None,
              "invalidation while quarantined returns None");
        recovery.on_valid_tick(SymbolID::BTCEUR);
        check(recovery.is_quarantined(SymbolID::BTCEUR), "on_valid_tick does not clear active quarantine");

        // Expiry check: 59s -> false, 60s -> true
        check(!recovery.try_release_quarantine(SymbolID::BTCEUR, t_quar + std::chrono::seconds{59}),
              "try_release_quarantine returns false at 59s");
        check(recovery.is_quarantined(SymbolID::BTCEUR), "still quarantined at 59s");
        check(recovery.try_release_quarantine(SymbolID::BTCEUR, t_quar + std::chrono::seconds{60}),
              "try_release_quarantine returns true at 60s");
        check(!recovery.is_quarantined(SymbolID::BTCEUR), "quarantine cleared after 60s");

        // After release, consecutive_failures was reset to 0 -> next invalidation is Resubscribe
        check(recovery.on_invalidation(ExchangeID::Kraken, SymbolID::BTCEUR, t_quar + std::chrono::seconds{61}) ==
                  RecoveryAction::Resubscribe,
              "post-quarantine invalidation starts fresh at Resubscribe");
    }

    // Custom millisecond quarantine duration logs in ms and releases accurately
    {
        std::ostringstream log;
        ExchangeRecoveryState recovery(log, std::chrono::milliseconds{50});
        const Clock::time_point t0{std::chrono::seconds{200}};

        check(recovery.on_invalidation(ExchangeID::Kraken, SymbolID::ETHEUR, t0) ==
                  RecoveryAction::Resubscribe,
              "custom duration attempt 1");
        check(recovery.on_invalidation(ExchangeID::Kraken, SymbolID::ETHEUR, t0 + std::chrono::milliseconds{1}) ==
                  RecoveryAction::Resubscribe,
              "custom duration attempt 2");
        const auto t_quar = t0 + std::chrono::milliseconds{2};
        check(recovery.on_invalidation(ExchangeID::Kraken, SymbolID::ETHEUR, t_quar) ==
                  RecoveryAction::Quarantine,
              "custom duration attempt 3 quarantines");
        check(log.str().find("for 50ms after 3") != std::string::npos,
              "custom millisecond quarantine duration logs in ms", log.str());
        check(!recovery.try_release_quarantine(SymbolID::ETHEUR, t_quar + std::chrono::milliseconds{49}),
              "custom duration does not release at 49ms");
        check(recovery.try_release_quarantine(SymbolID::ETHEUR, t_quar + std::chrono::milliseconds{50}),
              "custom duration releases at 50ms");
    }

    // Stream-wide failure: >= 3 distinct symbols invalidated within 5s -> ForceReconnect + reset
    {
        std::ostringstream log;
        ExchangeRecoveryState recovery(log);
        const Clock::time_point t0{std::chrono::seconds{500}};

        check(recovery.on_invalidation(ExchangeID::OKX, SymbolID::BTCEUR, t0) ==
                  RecoveryAction::Resubscribe,
              "stream-wide symbol 1 returns Resubscribe");
        check(recovery.on_invalidation(ExchangeID::OKX, SymbolID::ETHEUR, t0 + std::chrono::seconds{2}) ==
                  RecoveryAction::Resubscribe,
              "stream-wide symbol 2 returns Resubscribe");
        check(recovery.on_invalidation(ExchangeID::OKX, SymbolID::SOLEUR, t0 + std::chrono::seconds{5}) ==
                  RecoveryAction::ForceReconnect,
              "3rd distinct symbol within 5s returns ForceReconnect");
        check(!recovery.is_quarantined(SymbolID::BTCEUR) &&
                  !recovery.is_quarantined(SymbolID::ETHEUR) &&
                  !recovery.is_quarantined(SymbolID::SOLEUR),
              "ForceReconnect resets all symbol states");
    }

    // 3 distinct symbols spaced > 5s apart do NOT trigger ForceReconnect
    {
        std::ostringstream log;
        ExchangeRecoveryState recovery(log);
        const Clock::time_point t0{std::chrono::seconds{1000}};

        check(recovery.on_invalidation(ExchangeID::OKX, SymbolID::BTCEUR, t0) ==
                  RecoveryAction::Resubscribe,
              "spaced symbol 1 at 0s returns Resubscribe");
        check(recovery.on_invalidation(ExchangeID::OKX, SymbolID::ETHEUR, t0 + std::chrono::seconds{6}) ==
                  RecoveryAction::Resubscribe,
              "spaced symbol 2 at 6s returns Resubscribe");
        check(recovery.on_invalidation(ExchangeID::OKX, SymbolID::SOLEUR, t0 + std::chrono::seconds{12}) ==
                  RecoveryAction::Resubscribe,
              "spaced symbol 3 at 12s returns Resubscribe (not ForceReconnect)");
    }
}

// ============================================================================
// 12. Lock-Free SpscRing Unit & 2-Thread Stress Tests
// ============================================================================
void test_spsc_ring() {
    std::cout << "\n--- SpscRing Tests ---\n";

    using SmallRing = common::SpscRing<uint64_t, 8>;
    static_assert(SmallRing::capacity() == 8);
    static_assert(alignof(SmallRing) >= 64, "SpscRing must be cache-line aligned");
    static_assert(sizeof(domain::OrderBookView) <= 64, "OrderBookView fits in one cache line");

    // FIFO ordering & full/drop behavior
    {
        SmallRing ring;
        uint64_t val = 0;
        check(ring.empty(), "SpscRing: starts empty");
        check(!ring.try_pop(val), "SpscRing: try_pop returns false when empty");

        for (uint64_t i = 0; i < 8; ++i) {
            check(ring.try_push(100 + i), "SpscRing: push within capacity succeeds");
        }
        check(!ring.try_push(999), "SpscRing: try_push returns false when full");

        for (uint64_t i = 0; i < 8; ++i) {
            check(ring.try_pop(val) && val == 100 + i,
                  "SpscRing: FIFO order preserved and overflow dropped without clobbering");
        }
        check(ring.empty(), "SpscRing: empty after draining all 8 items");
    }

    // Wrap-around across 128x capacity boundary (uneven batches)
    {
        SmallRing ring;
        uint64_t next_push = 0;
        uint64_t next_pop = 0;
        bool ok = true;
        constexpr uint64_t TOTAL = 1024;
        while (next_pop < TOTAL) {
            const uint64_t batch_push = (next_push % 5 == 0) ? 7 : 3;
            for (uint64_t i = 0; i < batch_push && next_push < TOTAL; ++i) {
                if (!ring.try_push(next_push)) break;
                ++next_push;
            }
            const uint64_t batch_pop = (next_pop % 3 == 0) ? 2 : 5;
            for (uint64_t i = 0; i < batch_pop && next_pop < TOTAL; ++i) {
                uint64_t out = 0;
                if (!ring.try_pop(out)) break;
                if (out != next_pop) {
                    ok = false;
                    break;
                }
                ++next_pop;
            }
            if (!ok) break;
        }
        check(ok && next_push == TOTAL && next_pop == TOTAL && ring.empty(),
              "SpscRing: uneven wrap-around across 128x capacity boundary exact");
    }

    // 2-thread producer/consumer stress test (200,000 sequential items)
    {
        constexpr uint64_t COUNT = 200'000;
        common::SpscRing<uint64_t, 1024> ring;
        std::atomic<bool> consumer_ok{true};

        std::thread consumer([&]() {
            uint64_t expected = 0;
            uint64_t out = 0;
            while (expected < COUNT) {
                if (ring.try_pop(out)) {
                    if (out != expected) {
                        consumer_ok.store(false, std::memory_order_relaxed);
                        return;
                    }
                    ++expected;
                } else {
                    std::this_thread::yield();
                }
            }
        });

        std::thread producer([&]() {
            for (uint64_t i = 0; i < COUNT; ++i) {
                while (!ring.try_push(i)) {
                    std::this_thread::yield();
                }
            }
        });

        producer.join();
        consumer.join();
        check(consumer_ok.load(std::memory_order_relaxed) && ring.empty(),
              "SpscRing: 2-thread 200k stress test exact with zero loss/corruption");
    }
}

} // namespace

int main() {
    test_order_book_layout();
    test_types_conversions();
    test_fixed_point_parser();
    test_okx_parser();
    test_kraken_parser();
    test_symbol_registry();
    test_time_and_json_number_helpers();
    test_kraken_parser_depth_and_timestamp_edge_cases();
    test_console_signal_sink_formatting();
    test_exchange_recovery_state();
    test_spsc_ring();
    return test_harness::summarize("Parser unit tests summary");
}
