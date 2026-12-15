#include "adapters/console/tick_printer.hpp"
#include "adapters/exchanges/crc32.hpp"
#include "adapters/exchanges/fixed_point_parser.hpp"
#include "adapters/exchanges/kraken_parser.hpp"
#include "adapters/exchanges/okx_parser.hpp"
#include "adapters/exchanges/symbol_map.hpp"
#include "adapters/network/ws_client.hpp"
#include "domain/order_book.hpp"
#include "domain/ports.hpp"
#include "domain/types.hpp"

#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/ssl/context.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/ssl.hpp>
#include <boost/beast/websocket.hpp>
#include <boost/beast/websocket/ssl.hpp>
#include <openssl/evp.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>

#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <limits>
#include <memory>
#include <sstream>
#include <string>
#include <string_view>
#include <sys/wait.h>
#include <type_traits>
#include <unistd.h>
#include <utility>
#include <vector>

namespace {

int g_passed = 0;
int g_failed = 0;

void check(bool cond, const char* name, const std::string& detail = "") {
    if (cond) {
        ++g_passed;
        std::cout << "[PASS] " << name << '\n';
    } else {
        ++g_failed;
        std::cout << "[FAIL] " << name;
        if (!detail.empty()) {
            std::cout << " -- " << detail;
        }
        std::cout << '\n';
    }
}

template <typename T>
void check_eq(T actual, T expected, const char* name) {
    if (actual == expected) {
        check(true, name);
    } else {
        std::ostringstream oss;
        oss << "expected=" << expected << ", actual=" << actual;
        check(false, name, oss.str());
    }
}

struct CerrSilencer {
    std::ostringstream sink;
    std::streambuf* prev;

    CerrSilencer() : prev(std::cerr.rdbuf(sink.rdbuf())) {}
    ~CerrSilencer() { std::cerr.rdbuf(prev); }
};

// ============================================================================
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

    // IEEE 754 binary drift cases: 0.29, 0.14, 0.07, 12345.67890123
    check_eq(to_fixed_price(0.29, OrderType::Ask), int64_t{29'000'000}, "to_fixed_price(0.29, Ask) == 29000000");
    check_eq(to_fixed_price(0.29, OrderType::Bid), int64_t{29'000'000}, "to_fixed_price(0.29, Bid) == 29000000");
    check_eq(to_fixed_qty(0.29), int64_t{29'000'000}, "to_fixed_qty(0.29) == 29000000");
    check_eq(to_fixed_fee_pct(0.29), int64_t{290'000}, "to_fixed_fee_pct(0.29) == 290000");

    check_eq(to_fixed_price(0.14, OrderType::Ask), int64_t{14'000'000}, "to_fixed_price(0.14, Ask) == 14000000");
    check_eq(to_fixed_price(0.14, OrderType::Bid), int64_t{14'000'000}, "to_fixed_price(0.14, Bid) == 14000000");
    check_eq(to_fixed_qty(0.14), int64_t{14'000'000}, "to_fixed_qty(0.14) == 14000000");
    check_eq(to_fixed_fee_pct(0.14), int64_t{140'000}, "to_fixed_fee_pct(0.14) == 140000");

    check_eq(to_fixed_price(0.07, OrderType::Ask), int64_t{7'000'000}, "to_fixed_price(0.07, Ask) == 7000000");
    check_eq(to_fixed_price(0.07, OrderType::Bid), int64_t{7'000'000}, "to_fixed_price(0.07, Bid) == 7000000");
    check_eq(to_fixed_qty(0.07), int64_t{7'000'000}, "to_fixed_qty(0.07) == 7000000");
    check_eq(to_fixed_fee_pct(0.07), int64_t{70'000}, "to_fixed_fee_pct(0.07) == 70000");

    check_eq(to_fixed_price(12345.67890123, OrderType::Ask), int64_t{1'234'567'890'123},
             "to_fixed_price(12345.67890123, Ask) == 1234567890123");
    check_eq(to_fixed_price(12345.67890123, OrderType::Bid), int64_t{1'234'567'890'123},
             "to_fixed_price(12345.67890123, Bid) == 1234567890123");
    check_eq(to_fixed_qty(12345.67890123), int64_t{1'234'567'890'123},
             "to_fixed_qty(12345.67890123) == 1234567890123");

    // Probe large BTC-scale prices where ULP(scaled) > SNAP_EPSILON (1e-7)
    check_eq(to_fixed_price(100000.29, OrderType::Ask), int64_t{10'000'029'000'000},
             "to_fixed_price(100000.29, Ask) == 10000029000000");
    check_eq(to_fixed_price(100000.29, OrderType::Bid), int64_t{10'000'029'000'000},
             "to_fixed_price(100000.29, Bid) == 10000029000000");
    check_eq(to_fixed_price(87654.29, OrderType::Ask), int64_t{8'765'429'000'000},
             "to_fixed_price(87654.29, Ask) == 8765429000000");
    check_eq(to_fixed_price(87654.29, OrderType::Bid), int64_t{8'765'429'000'000},
             "to_fixed_price(87654.29, Bid) == 8765429000000");
    check_eq(to_fixed_price(19.99, OrderType::Ask), int64_t{1'999'000'000},
             "to_fixed_price(19.99, Ask) == 1999000000");
    check_eq(to_fixed_price(19.99, OrderType::Bid), int64_t{1'999'000'000},
             "to_fixed_price(19.99, Bid) == 1999000000");
    check_eq(to_fixed_price(85432.14, OrderType::Ask), int64_t{8'543'214'000'000},
             "to_fixed_price(85432.14, Ask) == 8543214000000");
    check_eq(to_fixed_price(85432.14, OrderType::Bid), int64_t{8'543'214'000'000},
             "to_fixed_price(85432.14, Bid) == 8543214000000");
    check_eq(to_fixed_price(91234.56789012, OrderType::Ask), int64_t{9'123'456'789'012},
             "to_fixed_price(91234.56789012, Ask) == 9123456789012");
    check_eq(to_fixed_price(91234.56789012, OrderType::Bid), int64_t{9'123'456'789'012},
             "to_fixed_price(91234.56789012, Bid) == 9123456789012");

    // Sweep synthetic large exact 2-decimal values to find ULP > SNAP_EPSILON drift failures
    int large_ask_drift_mismatches = 0;
    int large_bid_drift_mismatches = 0;
    double sample_ask_val = 0.0;
    int64_t sample_ask_got = 0;
    int64_t sample_ask_exp = 0;
    double sample_bid_val = 0.0;
    int64_t sample_bid_got = 0;
    int64_t sample_bid_exp = 0;
    for (int64_t dollars = 10000; dollars < 10100; ++dollars) {
        for (int64_t cents = 1; cents < 100; ++cents) {
            const double val = static_cast<double>(dollars) + static_cast<double>(cents) / 100.0;
            const int64_t expected = dollars * PRICE_SCALE + cents * (PRICE_SCALE / 100);
            const int64_t got_ask = to_fixed_price(val, OrderType::Ask);
            const int64_t got_bid = to_fixed_price(val, OrderType::Bid);
            if (got_ask != expected) {
                if (large_ask_drift_mismatches == 0) {
                    sample_ask_val = val;
                    sample_ask_got = got_ask;
                    sample_ask_exp = expected;
                }
                ++large_ask_drift_mismatches;
            }
            if (got_bid != expected) {
                if (large_bid_drift_mismatches == 0) {
                    sample_bid_val = val;
                    sample_bid_got = got_bid;
                    sample_bid_exp = expected;
                }
                ++large_bid_drift_mismatches;
            }
        }
    }
    if (large_ask_drift_mismatches > 0 || large_bid_drift_mismatches > 0) {
        std::ostringstream oss;
        oss << "ask_mismatches=" << large_ask_drift_mismatches
            << " (e.g. val=" << sample_ask_val << " exp=" << sample_ask_exp << " got=" << sample_ask_got << "), "
            << "bid_mismatches=" << large_bid_drift_mismatches
            << " (e.g. val=" << sample_bid_val << " exp=" << sample_bid_exp << " got=" << sample_bid_got << ")";
        check(false, "large-price (10000..10100) SNAP_EPSILON drift sweep", oss.str());
    } else {
        check(true, "large-price (10000..10100) SNAP_EPSILON drift sweep");
    }

    // Directional rounding for genuine sub-satoshi fractions
    check_eq(to_fixed_price(1.000000004, OrderType::Ask), int64_t{100'000'001},
             "to_fixed_price(1.000000004, Ask) ceils to 100000001");
    check_eq(to_fixed_price(1.000000004, OrderType::Bid), int64_t{100'000'000},
             "to_fixed_price(1.000000004, Bid) floors to 100000000");
    check_eq(to_fixed_qty(1.000000009), int64_t{100'000'000},
             "to_fixed_qty(1.000000009) floors to 100000000");
    check_eq(to_fixed_fee_pct(0.0000001), int64_t{1},
             "to_fixed_fee_pct(0.0000001) ceils to 1");
    check_eq(to_fixed_price(1e-12, OrderType::Ask), int64_t{1},
             "to_fixed_price(1e-12, Ask) ceils tiny positive to 1");
    check_eq(to_fixed_price(1e-12, OrderType::Bid), int64_t{0},
             "to_fixed_price(1e-12, Bid) floors tiny positive to 0");

    // Edge / invalid inputs
    const double nan_v = std::numeric_limits<double>::quiet_NaN();
    const double pinf_v = std::numeric_limits<double>::infinity();
    const double ninf_v = -std::numeric_limits<double>::infinity();
    const double over_max = static_cast<double>(std::numeric_limits<int64_t>::max()) / static_cast<double>(PRICE_SCALE);
    const double way_over = 1e20;

    check_eq(to_fixed_price(0.0, OrderType::Ask), int64_t{0}, "to_fixed_price(0.0, Ask) == 0");
    check_eq(to_fixed_price(0.0, OrderType::Bid), int64_t{0}, "to_fixed_price(0.0, Bid) == 0");
    check_eq(to_fixed_qty(0.0), int64_t{0}, "to_fixed_qty(0.0) == 0");
    check_eq(to_fixed_fee_pct(0.0), int64_t{0}, "to_fixed_fee_pct(0.0) == 0");

    check_eq(to_fixed_price(-0.0, OrderType::Ask), int64_t{0}, "to_fixed_price(-0.0, Ask) == 0");
    check_eq(to_fixed_price(-0.0, OrderType::Bid), int64_t{0}, "to_fixed_price(-0.0, Bid) == 0");
    check_eq(to_fixed_qty(-0.0), int64_t{0}, "to_fixed_qty(-0.0) == 0");
    check_eq(to_fixed_fee_pct(-0.0), int64_t{0}, "to_fixed_fee_pct(-0.0) == 0");

    check_eq(to_fixed_price(-10.5, OrderType::Ask), int64_t{0}, "to_fixed_price(-10.5, Ask) == 0");
    check_eq(to_fixed_price(-10.5, OrderType::Bid), int64_t{0}, "to_fixed_price(-10.5, Bid) == 0");
    check_eq(to_fixed_qty(-10.5), int64_t{0}, "to_fixed_qty(-10.5) == 0");
    check_eq(to_fixed_fee_pct(-10.5), int64_t{0}, "to_fixed_fee_pct(-10.5) == 0");

    check_eq(to_fixed_price(nan_v, OrderType::Ask), int64_t{0}, "to_fixed_price(NaN, Ask) == 0");
    check_eq(to_fixed_price(nan_v, OrderType::Bid), int64_t{0}, "to_fixed_price(NaN, Bid) == 0");
    check_eq(to_fixed_qty(nan_v), int64_t{0}, "to_fixed_qty(NaN) == 0");
    check_eq(to_fixed_fee_pct(nan_v), int64_t{0}, "to_fixed_fee_pct(NaN) == 0");

    check_eq(to_fixed_price(pinf_v, OrderType::Ask), int64_t{0}, "to_fixed_price(+inf, Ask) == 0");
    check_eq(to_fixed_price(pinf_v, OrderType::Bid), int64_t{0}, "to_fixed_price(+inf, Bid) == 0");
    check_eq(to_fixed_qty(pinf_v), int64_t{0}, "to_fixed_qty(+inf) == 0");
    check_eq(to_fixed_fee_pct(pinf_v), int64_t{0}, "to_fixed_fee_pct(+inf) == 0");

    check_eq(to_fixed_price(ninf_v, OrderType::Ask), int64_t{0}, "to_fixed_price(-inf, Ask) == 0");
    check_eq(to_fixed_price(ninf_v, OrderType::Bid), int64_t{0}, "to_fixed_price(-inf, Bid) == 0");
    check_eq(to_fixed_qty(ninf_v), int64_t{0}, "to_fixed_qty(-inf) == 0");
    check_eq(to_fixed_fee_pct(ninf_v), int64_t{0}, "to_fixed_fee_pct(-inf) == 0");

    check_eq(to_fixed_price(over_max, OrderType::Ask), int64_t{0}, "to_fixed_price(INT64_MAX/PRICE_SCALE, Ask) == 0");
    check_eq(to_fixed_price(over_max, OrderType::Bid), int64_t{0}, "to_fixed_price(INT64_MAX/PRICE_SCALE, Bid) == 0");
    check_eq(to_fixed_price(way_over, OrderType::Ask), int64_t{0}, "to_fixed_price(1e20, Ask) == 0");
    check_eq(to_fixed_price(way_over, OrderType::Bid), int64_t{0}, "to_fixed_price(1e20, Bid) == 0");
    check_eq(to_fixed_qty(over_max), int64_t{0}, "to_fixed_qty(INT64_MAX/QTY_SCALE) == 0");
    check_eq(to_fixed_fee_pct(1e20), int64_t{0}, "to_fixed_fee_pct(1e20) == 0");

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

    check_eq(parse_scaled_price("12345.67890123", OrderType::Ask).value_or(-1), int64_t{1'234'567'890'123},
             "parse_scaled_price exact 8 decimals Ask");
    check_eq(parse_scaled_price("12345.67890123", OrderType::Bid).value_or(-1), int64_t{1'234'567'890'123},
             "parse_scaled_price exact 8 decimals Bid");
    check_eq(parse_scaled_price("12345.678901231", OrderType::Ask).value_or(-1), int64_t{1'234'567'890'124},
             "parse_scaled_price 9th nonzero digit Ask ceils");
    check_eq(parse_scaled_price("12345.678901239", OrderType::Bid).value_or(-1), int64_t{1'234'567'890'123},
             "parse_scaled_price 9th nonzero digit Bid floors");
    check_eq(parse_scaled_price("100.00000000000000", OrderType::Ask).value_or(-1), int64_t{10'000'000'000},
             "parse_scaled_price trailing zeros beyond 8 decimals Ask does not ceil");
    check_eq(parse_scaled_price("0.000000001", OrderType::Ask).value_or(-1), int64_t{1},
             "parse_scaled_price sub-1e-8 Ask ceils to 1");
    check(!parse_scaled_price("0.000000001", OrderType::Bid).has_value(),
          "parse_scaled_price sub-1e-8 Bid returns nullopt");
    check(!parse_scaled_qty("0").has_value(), "parse_scaled_qty(\"0\") returns nullopt");
    check(!parse_scaled_qty("0.0").has_value(), "parse_scaled_qty(\"0.0\") returns nullopt");
    check(!parse_scaled_qty("0.00000000").has_value(), "parse_scaled_qty(\"0.00000000\") returns nullopt");
    check(!parse_scaled_qty("0.000000001").has_value(), "parse_scaled_qty(\"0.000000001\") returns nullopt");

    check_eq(parse_scaled_qty_allow_zero("0").value_or(-1), int64_t{0},
             "parse_scaled_qty_allow_zero(\"0\") == 0");
    check_eq(parse_scaled_qty_allow_zero("0.0").value_or(-1), int64_t{0},
             "parse_scaled_qty_allow_zero(\"0.0\") == 0");
    check_eq(parse_scaled_qty_allow_zero("0.00000000").value_or(-1), int64_t{0},
             "parse_scaled_qty_allow_zero(\"0.00000000\") == 0");
    check_eq(parse_scaled_qty_allow_zero("0.000000001").value_or(-1), int64_t{0},
             "parse_scaled_qty_allow_zero(\"0.000000001\") floors to 0");
    check_eq(parse_scaled_qty_allow_zero("1.234567899").value_or(-1), int64_t{123'456'789},
             "parse_scaled_qty_allow_zero positive floors 9th decimal");
    check(!parse_scaled_qty_allow_zero(".").has_value(),
          "parse_scaled_qty_allow_zero(\".\") rejects bare dot");
    check(!parse_scaled_qty_allow_zero("").has_value(),
          "parse_scaled_qty_allow_zero(\"\") rejects empty");
    check(!parse_scaled_qty_allow_zero("abc").has_value(),
          "parse_scaled_qty_allow_zero(\"abc\") rejects non-digits");
    check(!parse_scaled_qty_allow_zero("1.2a").has_value(),
          "parse_scaled_qty_allow_zero(\"1.2a\") rejects trailing non-digit");
    check(!parse_scaled_qty_allow_zero("0..0").has_value(),
          "parse_scaled_qty_allow_zero(\"0..0\") rejects multiple dots");
    check(!parse_scaled_qty_allow_zero("-0").has_value(),
          "parse_scaled_qty_allow_zero(\"-0\") rejects negative sign");
    check(!parse_scaled_qty_allow_zero(" 0").has_value(),
          "parse_scaled_qty_allow_zero(\" 0\") rejects whitespace");

    check(!parse_scaled_price("", OrderType::Ask).has_value(), "parse_scaled_price empty returns nullopt");
    check(!parse_scaled_price(".", OrderType::Ask).has_value(), "parse_scaled_price \".\" returns nullopt");
    check(!parse_scaled_price("1.2.3", OrderType::Ask).has_value(), "parse_scaled_price \"1.2.3\" returns nullopt");
    check(!parse_scaled_price("-1.5", OrderType::Ask).has_value(), "parse_scaled_price negative returns nullopt");
    check(!parse_scaled_price("1e-5", OrderType::Ask).has_value(), "parse_scaled_price scientific notation returns nullopt");
    check(!parse_scaled_price("92233720368", OrderType::Ask).has_value(), "parse_scaled_price overflow rejected");
    check_eq(parse_scaled_price("92233720367.999999991", OrderType::Ask).value_or(-1),
             int64_t{9'223'372'036'800'000'000},
             "parse_scaled_price max safe value + ceil does not overflow");
}

// ============================================================================
// 4. OkxBookParser tests (stateful "books" channel, 400 levels)
// ============================================================================
struct OkxLevelStr {
    std::string price;
    std::string qty;
};

std::string build_okx_book_json(
    std::string_view action,
    std::string_view inst_id,
    const std::vector<OkxLevelStr>& bids,
    const std::vector<OkxLevelStr>& asks,
    int64_t seq_id,
    int64_t prev_seq_id,
    std::string_view ts = "1733952000123",
    std::string_view channel = "books") {
    std::ostringstream oss;
    oss << R"({"arg":{"channel":")" << channel << R"(","instId":")" << inst_id
        << R"("},"action":")" << action << R"(","data":[{"asks":[)";
    for (std::size_t i = 0; i < asks.size(); ++i) {
        if (i > 0) oss << ',';
        oss << R"([")" << asks[i].price << R"(",")" << asks[i].qty << R"(","0","1"])";
    }
    oss << R"(],"bids":[)";
    for (std::size_t i = 0; i < bids.size(); ++i) {
        if (i > 0) oss << ',';
        oss << R"([")" << bids[i].price << R"(",")" << bids[i].qty << R"(","0","1"])";
    }
    oss << R"(],"ts":")" << ts << R"(","checksum":0)"
        << R"(,"prevSeqId":)" << prev_seq_id << R"(,"seqId":)" << seq_id << "}]}";
    return oss.str();
}

void test_okx_parser() {
    using namespace adapters::exchanges;
    using namespace domain;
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
            std::ostringstream captured;
            auto* old_cout = std::cout.rdbuf(captured.rdbuf());
            adapters::console::print_tick(*tick, 2);
            std::cout.rdbuf(old_cout);
            const bool stream_restored = (std::cout.flags() == saved_flags && std::cout.precision() == 9);
            std::cout.precision(saved_prec);
            const std::string printed = captured.str();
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

        // Normal update after keepalive succeeds
        check(parser.parse(
                  build_okx_book_json("update", "ETH-EUR", {{"3100.5", "1.5"}}, {}, 505, 500), 12)
                  .has_value(),
              "OKX seq: normal update after keepalive (500 -> 505) succeeds");

        // Sequence gap: prevSeqId=506 != last_seq_id=505 -> invalidates once
        {
            CerrSilencer silence;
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
            CerrSilencer silence;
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
        OkxBookParser parser([&](SymbolID) { ++invalidated_calls; });

        constexpr std::size_t DEPTH = 65;
        std::vector<OkxLevelStr> bids65;
        std::vector<OkxLevelStr> asks65;
        bids65.reserve(DEPTH);
        asks65.reserve(DEPTH);
        for (int i = 0; i < static_cast<int>(DEPTH); ++i) {
            bids65.push_back({std::to_string(10000 - i) + ".0", "1.0"});
            asks65.push_back({std::to_string(10001 + i) + ".0", "1.0"});
        }

        auto t_snap = parser.parse(
            build_okx_book_json("snapshot", "BTC-EUR", bids65, asks65, 1000, -1), 300);
        check(t_snap.has_value(), "OKX deep: 65-level snapshot parses");
        if (t_snap) {
            check_eq(static_cast<int>(t_snap->bid_count), static_cast<int>(BOOK_DEPTH),
                     "OKX deep: emitted bid_count capped at BOOK_DEPTH (50)");
            check_eq(static_cast<int>(t_snap->ask_count), static_cast<int>(BOOK_DEPTH),
                     "OKX deep: emitted ask_count capped at BOOK_DEPTH (50)");
            check_eq(t_snap->bids[0].price, int64_t{10000} * PRICE_SCALE, "OKX deep: snap bids[0] == 10000");
            check_eq(t_snap->bids[BOOK_DEPTH - 1].price, int64_t{9951} * PRICE_SCALE,
                     "OKX deep: snap bids[49] == 9951");
            check_eq(t_snap->asks[0].price, int64_t{10001} * PRICE_SCALE, "OKX deep: snap asks[0] == 10001");
            check_eq(t_snap->asks[BOOK_DEPTH - 1].price, int64_t{10050} * PRICE_SCALE,
                     "OKX deep: snap asks[49] == 10050");
        }

        // Deep update at index 55 (outside Top-50 tick)
        auto t_deep = parser.parse(
            build_okx_book_json(
                "update", "BTC-EUR",
                {{bids65[55].price, "7.5"}},
                {{asks65[55].price, "8.25"}},
                1001, 1000),
            301);
        check(t_deep.has_value(), "OKX deep: update beyond top-50 parses cleanly");

        // Delete top 15 levels -> levels 15..64 (including modified index 55) promote into Top-50 tick
        std::vector<OkxLevelStr> del15_bids;
        std::vector<OkxLevelStr> del15_asks;
        del15_bids.reserve(15);
        del15_asks.reserve(15);
        for (std::size_t i = 0; i < 15; ++i) {
            del15_bids.push_back({bids65[i].price, "0"});
            del15_asks.push_back({asks65[i].price, "0"});
        }

        auto t_del = parser.parse(
            build_okx_book_json("update", "BTC-EUR", del15_bids, del15_asks, 1002, 1001),
            302);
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
        std::ostringstream err_capture;
        auto* old_cerr = std::cerr.rdbuf(err_capture.rdbuf());
        auto err_res = parser.parse(err_frame, 2);
        std::cerr.rdbuf(old_cerr);
        check(!err_res.has_value(), "OKX control: error frame returns nullopt");
        check(err_capture.str().find("code=60012") != std::string::npos &&
                  err_capture.str().find("Invalid request") != std::string::npos,
              "OKX control: error frame logs code and msg to stderr", err_capture.str());

        std::ostringstream err_capture2;
        old_cerr = std::cerr.rdbuf(err_capture2.rdbuf());
        auto err_res2 = parser.parse(R"({"event":"error"})", 3);
        std::cerr.rdbuf(old_cerr);
        check(!err_res2.has_value(), "OKX control: error frame without code/msg returns nullopt");
        check(err_capture2.str().find("code=unknown") != std::string::npos &&
                  err_capture2.str().find("no message") != std::string::npos,
              "OKX control: error frame without code/msg falls back to unknown/no message", err_capture2.str());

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
        auto check_parse_nullopt_isolated = [&](std::string_view input, int64_t ts, const char* name) {
            std::cout.flush();
            std::cerr.flush();
            const pid_t pid = ::fork();
            if (pid == 0) {
                CerrSilencer silence;
                auto res = parser.parse(input, ts);
                ::_exit(res.has_value() ? 2 : 0);
            }
            int status = 0;
            ::waitpid(pid, &status, 0);
            if (WIFEXITED(status) && WEXITSTATUS(status) == 0) {
                check(true, name);
            } else if (WIFSIGNALED(status)) {
                std::ostringstream oss;
                oss << "process crashed with signal " << WTERMSIG(status);
                check(false, name, oss.str());
            } else {
                std::ostringstream oss;
                oss << "unexpected exit status " << WEXITSTATUS(status);
                check(false, name, oss.str());
            }
        };

        check_parse_nullopt_isolated("{not valid json", 10, "OKX malformed JSON ('{not valid json') returns nullopt");
        check_parse_nullopt_isolated(R"({"event":"error", bad})", 10, "OKX malformed error frame returns nullopt");
        check_parse_nullopt_isolated(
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
                CerrSilencer silence;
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
// 5. KrakenBookParser tests
// ============================================================================
struct KrakenLevelStr {
    std::string price;
    std::string qty;
};

std::string kraken_checksum_token_from_decimal(std::string_view dec) {
    std::string digits;
    digits.reserve(dec.size());
    for (char c : dec) {
        if (c != '.') {
            digits.push_back(c);
        }
    }
    std::size_t pos = 0;
    while (pos < digits.size() && digits[pos] == '0') {
        ++pos;
    }
    if (pos == digits.size()) {
        return "0";
    }
    return digits.substr(pos);
}

uint32_t compute_kraken_crc_from_tokens(
    const std::vector<std::pair<std::string, std::string>>& ask_tokens,
    const std::vector<std::pair<std::string, std::string>>& bid_tokens) {
    uint32_t crc = 0xFFFFFFFFU;
    const std::size_t asks_n = std::min<std::size_t>(ask_tokens.size(), 10);
    for (std::size_t i = 0; i < asks_n; ++i) {
        crc = adapters::exchanges::KrakenBookParser::crc32_update(crc, ask_tokens[i].first);
        crc = adapters::exchanges::KrakenBookParser::crc32_update(crc, ask_tokens[i].second);
    }
    const std::size_t bids_n = std::min<std::size_t>(bid_tokens.size(), 10);
    for (std::size_t i = 0; i < bids_n; ++i) {
        crc = adapters::exchanges::KrakenBookParser::crc32_update(crc, bid_tokens[i].first);
        crc = adapters::exchanges::KrakenBookParser::crc32_update(crc, bid_tokens[i].second);
    }
    return crc ^ 0xFFFFFFFFU;
}

uint32_t compute_kraken_crc_decimal(
    const std::vector<KrakenLevelStr>& asks,
    const std::vector<KrakenLevelStr>& bids) {
    std::vector<std::pair<std::string, std::string>> ask_toks;
    std::vector<std::pair<std::string, std::string>> bid_toks;
    ask_toks.reserve(asks.size());
    bid_toks.reserve(bids.size());
    for (const auto& l : asks) {
        ask_toks.emplace_back(
            kraken_checksum_token_from_decimal(l.price),
            kraken_checksum_token_from_decimal(l.qty));
    }
    for (const auto& l : bids) {
        bid_toks.emplace_back(
            kraken_checksum_token_from_decimal(l.price),
            kraken_checksum_token_from_decimal(l.qty));
    }
    return compute_kraken_crc_from_tokens(ask_toks, bid_toks);
}

std::string build_kraken_book_json(
    std::string_view type,
    std::string_view symbol,
    const std::vector<KrakenLevelStr>& bids,
    const std::vector<KrakenLevelStr>& asks,
    uint64_t checksum,
    std::string_view timestamp = "2026-12-12T08:49:12.789123Z") {
    std::ostringstream oss;
    oss << R"({"channel":"book","type":")" << type << R"(","data":[{"symbol":")" << symbol
        << R"(","bids":[)";
    for (std::size_t i = 0; i < bids.size(); ++i) {
        if (i > 0) oss << ',';
        oss << R"({"price":)" << bids[i].price << R"(,"qty":)" << bids[i].qty << '}';
    }
    oss << R"(],"asks":[)";
    for (std::size_t i = 0; i < asks.size(); ++i) {
        if (i > 0) oss << ',';
        oss << R"({"price":)" << asks[i].price << R"(,"qty":)" << asks[i].qty << '}';
    }
    oss << R"(],"checksum":)" << checksum;
    if (!timestamp.empty()) {
        oss << R"(,"timestamp":")" << timestamp << '"';
    }
    oss << "}]}";
    return oss.str();
}

void test_kraken_parser() {
    using namespace adapters::exchanges;
    using namespace domain;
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
            CerrSilencer silence;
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
            CerrSilencer capture;
            check(!parser.parse(
                       build_kraken_book_json("update", "BTC/USDC", {{"50000.5", "2.0"}}, {}, bad_upd_crc),
                       501)
                       .has_value(),
                  "Kraken checksum: mismatched checksum returns nullopt");
            check(capture.sink.str().find("[kraken parser]") != std::string::npos &&
                      capture.sink.str().find("checksum mismatch") != std::string::npos,
                  "Kraken checksum: mismatched checksum logs diagnostic to stderr");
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
            CerrSilencer silence;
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
            CerrSilencer silence;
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
            CerrSilencer silence;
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
            CerrSilencer silence;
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
            CerrSilencer silence;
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
            CerrSilencer silence;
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
            CerrSilencer silence;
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

            std::ostringstream err_capture;
            auto* old_cerr = std::cerr.rdbuf(err_capture.rdbuf());
            auto err_res = p.parse(
                R"({"method":"subscribe","success":false,"error":"Invalid symbol"})", 611);
            std::cerr.rdbuf(old_cerr);
            check(!err_res.has_value(), "Kraken failed method response returns nullopt");
            check(err_capture.str().find("Invalid symbol") != std::string::npos,
                  "Kraken failed method logs error to stderr");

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
    //     while OrderBookTick caps output at domain::BOOK_DEPTH (10)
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
        constexpr std::size_t SUB_DEPTH = 100;
        KrakenBookParser parser([&](SymbolID) { ++invalidated_calls; }, SUB_DEPTH);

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

        // Mutating a deep level (index 60, outside Top-10 and Top-50) must NOT change CRC32
        bids100[60].qty = "7.5";
        asks100[60].qty = "8.25";
        auto t_deep = parser.parse(
            build_kraken_book_json(
                "update", "BTC/EUR",
                {{bids100[60].price, "7.5"}},
                {{asks100[60].price, "8.25"}},
                snap100_crc),
            801);
        check(t_deep.has_value(), "Kraken depth=100: deep update outside top-10 keeps top-10 CRC32 valid");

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
            build_kraken_book_json("update", "BTC/EUR", del30_bids, del30_asks, post_del30_crc), 802);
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
    }
}

// ============================================================================
// 6. WsClient tests (lifecycle, TLS/WS loopback, control_callback, no ref cycle)
// ============================================================================
bool install_ephemeral_self_signed_cert(boost::asio::ssl::context& server_ctx) {
    struct PkeyDeleter {
        void operator()(EVP_PKEY* p) const noexcept { EVP_PKEY_free(p); }
    };
    struct X509Deleter {
        void operator()(X509* x) const noexcept { X509_free(x); }
    };

    std::unique_ptr<EVP_PKEY, PkeyDeleter> pkey(EVP_EC_gen("P-256"));
    if (!pkey) return false;

    std::unique_ptr<X509, X509Deleter> cert(X509_new());
    if (!cert) return false;

    ASN1_INTEGER_set(X509_get_serialNumber(cert.get()), 1);
    X509_gmtime_adj(X509_get_notBefore(cert.get()), 0);
    X509_gmtime_adj(X509_get_notAfter(cert.get()), 3600);
    if (X509_set_pubkey(cert.get(), pkey.get()) != 1) return false;

    X509_NAME* name = X509_get_subject_name(cert.get());
    X509_NAME_add_entry_by_txt(
        name, "CN", MBSTRING_ASC,
        reinterpret_cast<const unsigned char*>("127.0.0.1"), -1, -1, 0);
    if (X509_set_issuer_name(cert.get(), name) != 1) return false;
    if (X509_sign(cert.get(), pkey.get(), EVP_sha256()) == 0) return false;

    SSL_CTX* raw_ctx = server_ctx.native_handle();
    if (SSL_CTX_use_certificate(raw_ctx, cert.get()) != 1) return false;
    if (SSL_CTX_use_PrivateKey(raw_ctx, pkey.get()) != 1) return false;
    return true;
}

void test_ws_client() {
    namespace net = boost::asio;
    namespace ssl = boost::asio::ssl;
    namespace beast = boost::beast;
    namespace websocket = beast::websocket;
    using tcp = boost::asio::ip::tcp;
    using adapters::network::WsClient;

    std::cout << "\n--- WsClient Tests ---\n";

    // 6.1 Disconnected safety & no reference cycle on reconnect/stop teardown
    {
        std::weak_ptr<WsClient> weak_client;
        {
            net::io_context ioc;
            ssl::context ctx{ssl::context::tls_client};
            auto client = std::make_shared<WsClient>(
                ioc, ctx,
                [](std::string_view, int64_t) {});
            weak_client = client;

            client->set_intervals(std::chrono::seconds{5}, std::chrono::seconds{10});
            client->send_text("ignored while disconnected");

            std::ostringstream err_capture;
            auto* old_cerr = std::cerr.rdbuf(err_capture.rdbuf());
            client->reconnect("unit test reconnect");
            std::cerr.rdbuf(old_cerr);

            check(err_capture.str().find("unit test reconnect") != std::string::npos,
                  "WsClient reconnect() logs reason and schedules timer");

            ioc.stop();
            client.reset();
        }
        check(weak_client.expired(),
              "WsClient destroyed cleanly with no shared_ptr cycle (disconnected teardown)");
    }

    // 6.2 Full loopback TLS + WebSocket session:
    //     handshake -> subscribe -> pong filter -> RFC-6455 ping control_callback ->
    //     message delivery -> send_text -> disconnect -> weak_ptr expires cleanly
    {
        std::weak_ptr<WsClient> weak_client;
        bool server_got_subscribe = false;
        bool server_got_extra_text = false;
        bool client_got_data_msg = false;
        bool client_filtered_pong = true;
        bool client_got_disconnect = false;
        int64_t received_ts_ns = 0;

        {
            net::io_context ioc;
            ssl::context server_ssl{ssl::context::tls_server};
            const bool cert_ok = install_ephemeral_self_signed_cert(server_ssl);
            check(cert_ok, "WsClient loopback: ephemeral self-signed TLS cert generated");

            ssl::context client_ssl{ssl::context::tls_client};
            client_ssl.set_verify_mode(ssl::verify_none);

            tcp::acceptor acceptor(ioc, tcp::endpoint(net::ip::make_address("127.0.0.1"), 0));
            const uint16_t port = acceptor.local_endpoint().port();

            using ServerWs = websocket::stream<beast::ssl_stream<beast::tcp_stream>>;
            auto server_ws = std::make_shared<ServerWs>(ioc, server_ssl);
            auto server_buf = std::make_shared<beast::flat_buffer>();

            // Safety timeout so the test can never hang
            net::steady_timer guard_timer(ioc, std::chrono::seconds{5});
            guard_timer.async_wait([&ioc](beast::error_code ec) {
                if (!ec) {
                    ioc.stop();
                }
            });

            std::shared_ptr<WsClient> client;
            client = std::make_shared<WsClient>(
                ioc,
                client_ssl,
                [&](std::string_view msg, int64_t recv_ts_ns) {
                    if (msg == "pong") {
                        client_filtered_pong = false;
                        return;
                    }
                    if (msg == R"({"channel":"book","ok":true})") {
                        client_got_data_msg = true;
                        received_ts_ns = recv_ts_ns;
                        client->send_text(""); // empty no-op
                        client->send_text(R"({"method":"extra"})");
                    }
                },
                [&]() {
                    client_got_disconnect = true;
                    guard_timer.cancel();
                    ioc.stop();
                },
                [](std::string_view msg) noexcept {
                    return msg == "pong";
                });
            weak_client = client;

            acceptor.async_accept(
                beast::get_lowest_layer(*server_ws).socket(),
                [server_ws, server_buf, &server_got_subscribe, &server_got_extra_text](
                    beast::error_code ec) {
                    if (ec) return;
                    server_ws->next_layer().async_handshake(
                        ssl::stream_base::server,
                        [server_ws, server_buf, &server_got_subscribe, &server_got_extra_text](
                            beast::error_code ssl_ec) {
                            if (ssl_ec) return;
                            server_ws->async_accept(
                                [server_ws, server_buf, &server_got_subscribe, &server_got_extra_text](
                                    beast::error_code ws_ec) {
                                    if (ws_ec) return;
                                    // 1. Read client's subscribe message
                                    server_ws->async_read(
                                        *server_buf,
                                        [server_ws, server_buf, &server_got_subscribe, &server_got_extra_text](
                                            beast::error_code read_ec, std::size_t) {
                                            if (read_ec) return;
                                            const std::string sub = beast::buffers_to_string(server_buf->data());
                                            server_buf->consume(server_buf->size());
                                            server_got_subscribe = (sub == R"({"method":"subscribe"})");

                                            // 2. Send application-level pong (should be filtered by is_pong)
                                            auto pong_msg = std::make_shared<std::string>("pong");
                                            server_ws->async_write(
                                                net::buffer(*pong_msg),
                                                [server_ws, server_buf, pong_msg, &server_got_extra_text](
                                                    beast::error_code w1_ec, std::size_t) {
                                                    if (w1_ec) return;
                                                    // 3. Send RFC-6455 ping control frame (exercises control_callback)
                                                    server_ws->async_ping(
                                                        websocket::ping_data{"hb"},
                                                        [server_ws, server_buf, &server_got_extra_text](
                                                            beast::error_code ping_ec) {
                                                            if (ping_ec) return;
                                                            // 4. Send data payload
                                                            auto data_msg = std::make_shared<std::string>(
                                                                R"({"channel":"book","ok":true})");
                                                            server_ws->async_write(
                                                                net::buffer(*data_msg),
                                                                [server_ws, server_buf, data_msg, &server_got_extra_text](
                                                                    beast::error_code w2_ec, std::size_t) {
                                                                    if (w2_ec) return;
                                                                    // 5. Read client's extra send_text message
                                                                    server_ws->async_read(
                                                                        *server_buf,
                                                                        [server_ws, server_buf, &server_got_extra_text](
                                                                            beast::error_code r2_ec, std::size_t) {
                                                                            if (r2_ec) return;
                                                                            const std::string extra =
                                                                                beast::buffers_to_string(server_buf->data());
                                                                            server_buf->consume(server_buf->size());
                                                                            server_got_extra_text =
                                                                                (extra == R"({"method":"extra"})");
                                                                            // 6. Close transport to trigger on_disconnect
                                                                            beast::error_code close_ec;
                                                                            static_cast<void>(
                                                                                beast::get_lowest_layer(*server_ws)
                                                                                    .socket()
                                                                                    .close(close_ec));
                                                                        });
                                                                });
                                                        });
                                                });
                                        });
                                });
                        });
                });

            client->set_intervals(std::chrono::seconds{10}, std::chrono::seconds{20});
            std::ostringstream log_out;
            std::ostringstream log_err;
            auto* old_cout = std::cout.rdbuf(log_out.rdbuf());
            auto* old_cerr = std::cerr.rdbuf(log_err.rdbuf());
            client->run(
                "127.0.0.1",
                std::to_string(port),
                "/v2",
                R"({"method":"subscribe"})",
                R"({"method":"ping"})");
            ioc.run();
            std::cout.rdbuf(old_cout);
            std::cerr.rdbuf(old_cerr);

            client.reset();
            server_ws.reset();
        }

        check(server_got_subscribe, "WsClient loopback: subscribe payload sent after TLS+WS handshake");
        check(client_filtered_pong, "WsClient loopback: application pong filtered by is_pong");
        check(client_got_data_msg, "WsClient loopback: data frame delivered after RFC-6455 ping");
        check(received_ts_ns > 0, "WsClient loopback: local_recv_ts_ns is positive");
        check(server_got_extra_text, "WsClient loopback: send_text() delivered queued frame");
        check(client_got_disconnect, "WsClient loopback: on_disconnect fired on server close");
        check(weak_client.expired(),
              "WsClient loopback: weak_ptr expired after ioc teardown (no control_callback shared_ptr cycle)");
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

} // namespace

int main() {
    test_order_book_layout();
    test_types_conversions();
    test_fixed_point_parser();
    test_okx_parser();
    test_kraken_parser();
    test_ws_client();
    test_symbol_registry();

    std::cout << "\n========================================\n";
    std::cout << "Summary: " << g_passed << " passed, " << g_failed << " failed\n";
    std::cout << "========================================\n";
    return (g_failed == 0) ? 0 : 1;
}
