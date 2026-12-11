#include "adapters/console/tick_printer.hpp"
#include "adapters/exchanges/fixed_point_parser.hpp"
#include "adapters/exchanges/okx_parser.hpp"
#include "domain/order_book.hpp"
#include "domain/types.hpp"

#include <cmath>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <limits>
#include <sstream>
#include <string>
#include <string_view>
#include <sys/wait.h>
#include <type_traits>
#include <unistd.h>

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

// ============================================================================
// 1. domain/order_book.hpp compile-time & runtime layout checks
// ============================================================================
static_assert(sizeof(domain::PriceLevel) == 16, "PriceLevel must be 16 bytes");
static_assert(alignof(domain::PriceLevel) == 8, "PriceLevel alignment must be 8");
static_assert(sizeof(domain::OrderBookTick) == 344, "OrderBookTick must be 344 bytes");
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
    check_eq(sizeof(domain::OrderBookTick), std::size_t{344}, "sizeof(OrderBookTick) == 344");
    check_eq(alignof(domain::OrderBookTick), std::size_t{8}, "alignof(OrderBookTick) == 8");
    check(std::is_trivially_copyable_v<domain::OrderBookTick>, "OrderBookTick is trivially copyable");
    check(std::is_trivially_copyable_v<domain::ArbitrageSignal>, "ArbitrageSignal is trivially copyable");

    check_eq(offsetof(domain::OrderBookTick, exchange), std::size_t{0}, "offsetof(exchange) == 0");
    check_eq(offsetof(domain::OrderBookTick, symbol), std::size_t{2}, "offsetof(symbol) == 2");
    check_eq(offsetof(domain::OrderBookTick, bid_count), std::size_t{4}, "offsetof(bid_count) == 4");
    check_eq(offsetof(domain::OrderBookTick, ask_count), std::size_t{5}, "offsetof(ask_count) == 5");
    check_eq(offsetof(domain::OrderBookTick, local_recv_ts_ns), std::size_t{8}, "offsetof(local_recv_ts_ns) == 8");
    check_eq(offsetof(domain::OrderBookTick, exchange_ts_ms), std::size_t{16}, "offsetof(exchange_ts_ms) == 16");
    check_eq(offsetof(domain::OrderBookTick, bids), std::size_t{24}, "offsetof(bids) == 24");
    check_eq(offsetof(domain::OrderBookTick, asks), std::size_t{184}, "offsetof(asks) == 184");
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
    check(!parse_scaled_qty("0.00000000").has_value(), "parse_scaled_qty(\"0.00000000\") returns nullopt");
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
// 4. OkxBooks5Parser tests
// ============================================================================
void test_okx_parser() {
    using namespace adapters::exchanges;
    using namespace domain;
    std::cout << "\n--- OkxBooks5Parser Tests ---\n";

    OkxBooks5Parser parser;

    // 4.1 Valid books5 frame with 5 levels
    {
        const std::string_view valid_5 = R"({
            "arg": {"channel": "books5", "instId": "BTC-EUR"},
            "data": [{
                "asks": [
                    ["84210.1", "0.5", "0", "3"],
                    ["84210.25", "1.25", "0", "2"],
                    ["84211.000000001", "2.000000009", "0", "1"],
                    ["84212", "0.01", "0", "1"],
                    ["84215.5", "3.5", "0", "4"]
                ],
                "bids": [
                    ["84209.9", "0.75", "0", "2"],
                    ["84209.500000009", "1.5", "0", "3"],
                    ["84208", "2.0", "0", "1"],
                    ["84207.12345678", "0.12345678", "0", "1"],
                    ["84205.0", "5.0", "0", "5"]
                ],
                "instId": "BTC-EUR",
                "ts": "1733952000123"
            }]
        })";

        auto tick = parser.parse(valid_5, 999'888'777);
        check(tick.has_value(), "valid 5-level books5 parses");
        if (tick) {
            check(tick->exchange == ExchangeID::OKX, "valid 5-level exchange == OKX");
            check(tick->symbol == SymbolID::BTCEUR, "valid 5-level symbol == BTCEUR");
            check_eq(tick->local_recv_ts_ns, int64_t{999'888'777}, "valid 5-level local_recv_ts_ns");
            check_eq(tick->exchange_ts_ms, int64_t{1'733'952'000'123}, "valid 5-level exchange_ts_ms");
            check_eq(static_cast<int>(tick->ask_count), 5, "valid 5-level ask_count == 5");
            check_eq(static_cast<int>(tick->bid_count), 5, "valid 5-level bid_count == 5");

            check_eq(tick->asks[0].price, int64_t{8'421'010'000'000}, "asks[0].price exact");
            check_eq(tick->asks[0].qty, int64_t{50'000'000}, "asks[0].qty exact");
            // asks[2] has 9th decimal digit -> price ceils, qty floors
            check_eq(tick->asks[2].price, int64_t{8'421'100'000'001}, "asks[2].price ceils on 9th digit");
            check_eq(tick->asks[2].qty, int64_t{200'000'000}, "asks[2].qty floors on 9th digit");
            // bids[1] has 9th decimal digit -> price floors
            check_eq(tick->bids[1].price, int64_t{8'420'950'000'000}, "bids[1].price floors on 9th digit");
            check_eq(tick->bids[3].price, int64_t{8'420'712'345'678}, "bids[3].price exact 8 decimals");
            check_eq(tick->bids[3].qty, int64_t{12'345'678}, "bids[3].qty exact 8 decimals");

            // Also verify tick_printer formats uint8_t counts as digits, not raw ASCII bytes
            std::ostringstream captured;
            auto* old_cout = std::cout.rdbuf(captured.rdbuf());
            adapters::console::print_tick(*tick);
            std::cout.rdbuf(old_cout);
            const std::string printed = captured.str();
            check(printed.find("ASKS (5):") != std::string::npos &&
                      printed.find("BIDS (5):") != std::string::npos,
                  "tick_printer formats uint8_t counts as decimal numbers");
        }
    }

    // 4.2 Fewer than 5 levels + zero-qty filtering
    {
        const std::string_view partial = R"({
            "arg": {"channel": "books5", "instId": "ETH-EUR"},
            "data": [{
                "asks": [
                    ["3100.5", "0", "0", "0"],
                    ["3101.0", "1.2", "0", "1"],
                    ["3102.0", "0.00000000", "0", "0"],
                    ["3103.0", "2.5", "0", "2"],
                    ["3104.0", "0.5", "0", "1"]
                ],
                "bids": [
                    ["3099.0", "4.0", "0", "2"],
                    ["3098.0", "0", "0", "0"],
                    ["3097.0", "0.000000001", "0", "1"],
                    ["3096.0", "1.0", "0", "1"]
                ],
                "ts": "1733952000456"
            }]
        })";

        auto tick = parser.parse(partial, 12345);
        check(tick.has_value(), "partial frame with zero-qty levels parses");
        if (tick) {
            check(tick->symbol == SymbolID::ETHEUR, "partial frame symbol == ETHEUR");
            check_eq(static_cast<int>(tick->ask_count), 3, "partial frame ask_count == 3 (zero-qty skipped)");
            check_eq(static_cast<int>(tick->bid_count), 2, "partial frame bid_count == 2 (zero & sub-1e-8 qty skipped)");
            check_eq(tick->asks[0].price, int64_t{310'100'000'000}, "partial frame asks[0] is first non-zero qty level");
            check_eq(tick->bids[1].price, int64_t{309'600'000'000}, "partial frame bids[1] is second non-zero qty level");
        }
    }

    // 4.3 Control frames: subscribe & error
    {
        const std::string_view sub_ack = R"({
            "event": "subscribe",
            "arg": {"channel": "books5", "instId": "BTC-EUR"},
            "connId": "a4d3ae55"
        })";
        check(!parser.parse(sub_ack, 1).has_value(), "subscribe control frame ignored cleanly");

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

        check(!err_res.has_value(), "error control frame returns nullopt");
        const std::string err_log = err_capture.str();
        check(err_log.find("code=60012") != std::string::npos &&
                  err_log.find("Invalid request") != std::string::npos,
              "error control frame logs code and msg to stderr", err_log);

        // Error frame with missing code/msg fields
        std::ostringstream err_capture2;
        old_cerr = std::cerr.rdbuf(err_capture2.rdbuf());
        auto err_res2 = parser.parse(R"({"event":"error"})", 3);
        std::cerr.rdbuf(old_cerr);
        check(!err_res2.has_value(), "error frame without code/msg returns nullopt");
        check(err_capture2.str().find("code=unknown") != std::string::npos &&
                  err_capture2.str().find("no message") != std::string::npos,
              "error frame without code/msg falls back to unknown/no message", err_capture2.str());
    }

    // Helper to run potentially-crashing parser inputs in a forked child so the
    // full test suite completes and reports exact crash signals as failures.
    auto check_parse_nullopt_isolated = [&](std::string_view input, int64_t ts, const char* name) {
        std::cout.flush();
        std::cerr.flush();
        const pid_t pid = ::fork();
        if (pid == 0) {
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

    // 4.4 Malformed JSON, wrong channel, unknown instId, empty bids/asks
    {
        check_parse_nullopt_isolated("{not valid json", 10, "malformed JSON ('{not valid json') returns nullopt");
        check_parse_nullopt_isolated(R"({"event":"error", bad})", 10,
                                     "malformed error frame returns nullopt");
        check_parse_nullopt_isolated(R"({"arg":{"channel":"books5","instId":"BTC-EUR"},"data":[{bad}]})", 10,
                                     "malformed data object returns nullopt");
        check(!parser.parse("", 11).has_value(), "empty string returns nullopt");
        check(!parser.parse("[]", 12).has_value(), "top-level array returns nullopt");
        check(!parser.parse("null", 13).has_value(), "top-level null returns nullopt");

        const std::string_view wrong_channel = R"({
            "arg": {"channel": "books", "instId": "BTC-EUR"},
            "data": [{"asks": [["100", "1", "0", "1"]], "bids": [["99", "1", "0", "1"]], "ts": "1"}]
        })";
        check(!parser.parse(wrong_channel, 14).has_value(), "wrong channel ('books') returns nullopt");

        const std::string_view unknown_inst = R"({
            "arg": {"channel": "books5", "instId": "DOGE-EUR"},
            "data": [{"asks": [["0.1", "10", "0", "1"]], "bids": [["0.09", "10", "0", "1"]], "ts": "1"}]
        })";
        check(!parser.parse(unknown_inst, 15).has_value(), "unknown instId returns nullopt");

        const std::string_view empty_bids = R"({
            "arg": {"channel": "books5", "instId": "BTC-EUR"},
            "data": [{"asks": [["100", "1", "0", "1"]], "bids": [], "ts": "1"}]
        })";
        check(!parser.parse(empty_bids, 16).has_value(), "empty bids array returns nullopt");

        const std::string_view empty_asks = R"({
            "arg": {"channel": "books5", "instId": "BTC-EUR"},
            "data": [{"asks": [], "bids": [["99", "1", "0", "1"]], "ts": "1"}]
        })";
        check(!parser.parse(empty_asks, 17).has_value(), "empty asks array returns nullopt");

        const std::string_view all_zero_qty = R"({
            "arg": {"channel": "books5", "instId": "BTC-EUR"},
            "data": [{"asks": [["100", "0", "0", "0"]], "bids": [["99", "1", "0", "1"]], "ts": "1"}]
        })";
        check(!parser.parse(all_zero_qty, 18).has_value(), "all-zero-qty asks returns nullopt");
    }

    // 4.5 Oversized JSON payload (> 4096 bytes) to verify padded_buf_ dynamic resizing
    {
        std::string huge_json = R"({"arg":{"channel":"books5","instId":"SOL-USDC","padding":")";
        huge_json.append(8192, 'x');
        huge_json += R"("},"data":[{"asks":[["150.25","10.5","0","2"]],"bids":[["150.20","8.25","0","1"]],"ts":"1733952000999"}]})";
        check(huge_json.size() > 8192, "oversized payload size > 8192 bytes");

        auto tick = parser.parse(huge_json, 424242);
        check(tick.has_value(), "oversized payload (>4096B) parses cleanly after buffer resize");
        if (tick) {
            check(tick->symbol == SymbolID::SOLUSDC, "oversized payload symbol == SOLUSDC");
            check_eq(static_cast<int>(tick->ask_count), 1, "oversized payload ask_count == 1");
            check_eq(static_cast<int>(tick->bid_count), 1, "oversized payload bid_count == 1");
            check_eq(tick->asks[0].price, int64_t{15'025'000'000}, "oversized payload asks[0].price");
            check_eq(tick->bids[0].price, int64_t{15'020'000'000}, "oversized payload bids[0].price");
            check_eq(tick->exchange_ts_ms, int64_t{1'733'952'000'999}, "oversized payload ts");
        }
    }

    // 4.6 Extra edge cases: >BOOK_DEPTH levels, reversed key order, trailing-garbage ts, non-string event
    {
        // More than 10 levels (BOOK_DEPTH == 10) + reversed key order ("ts", "bids", "asks")
        const std::string_view over_depth = R"({
            "data": [{
                "ts": "1733952001000",
                "bids": [
                    ["100","1","0","1"],["99","1","0","1"],["98","1","0","1"],
                    ["97","1","0","1"],["96","1","0","1"],["95","1","0","1"],
                    ["94","1","0","1"],["93","1","0","1"],["92","1","0","1"],
                    ["91","1","0","1"],["90","1","0","1"],["89","1","0","1"]
                ],
                "asks": [
                    ["101","1","0","1"],["102","1","0","1"],["103","1","0","1"],
                    ["104","1","0","1"],["105","1","0","1"],["106","1","0","1"],
                    ["107","1","0","1"],["108","1","0","1"],["109","1","0","1"],
                    ["110","1","0","1"],["111","1","0","1"],["112","1","0","1"]
                ]
            }],
            "arg": {"extra": 123, "instId": "BTC-USDC", "channel": "books5"}
        })";
        auto tick = parser.parse(over_depth, 777);
        check(tick.has_value(), "reversed field order + >BOOK_DEPTH levels parses");
        if (tick) {
            check(tick->symbol == SymbolID::BTCUSDC, "reversed frame symbol == BTCUSDC");
            check_eq(static_cast<int>(tick->ask_count), static_cast<int>(BOOK_DEPTH), "ask_count capped at BOOK_DEPTH");
            check_eq(static_cast<int>(tick->bid_count), static_cast<int>(BOOK_DEPTH), "bid_count capped at BOOK_DEPTH");
            check_eq(tick->exchange_ts_ms, int64_t{1'733'952'001'000}, "reversed frame ts parsed");
        }

        // Trailing garbage in ts & negative ts check (diagnostic)
        const std::string_view dirty_ts = R"({
            "arg": {"channel": "books5", "instId": "SOL-EUR"},
            "data": [{"asks": [["100","1","0","1"]], "bids": [["99","1","0","1"]], "ts": "12345abc"}]
        })";
        auto tick_dirty_ts = parser.parse(dirty_ts, 888);
        std::cout << "[INFO] dirty ts '12345abc' parsed exchange_ts_ms="
                  << (tick_dirty_ts ? tick_dirty_ts->exchange_ts_ms : -1) << '\n';

        const std::string_view neg_ts = R"({
            "arg": {"channel": "books5", "instId": "SOL-EUR"},
            "data": [{"asks": [["100","1","0","1"]], "bids": [["99","1","0","1"]], "ts": "-500"}]
        })";
        auto tick_neg_ts = parser.parse(neg_ts, 889);
        std::cout << "[INFO] negative ts '-500' parsed exchange_ts_ms="
                  << (tick_neg_ts ? tick_neg_ts->exchange_ts_ms : -1) << '\n';

        // Non-string "event" field
        const std::string_view non_str_event = R"({"event": 42, "arg": {"channel": "books5", "instId": "SOL-EUR"}})";
        check(!parser.parse(non_str_event, 890).has_value(), "non-string event returns nullopt safely");
    }
}

} // namespace

int main() {
    test_order_book_layout();
    test_types_conversions();
    test_fixed_point_parser();
    test_okx_parser();

    std::cout << "\n========================================\n";
    std::cout << "Summary: " << g_passed << " passed, " << g_failed << " failed\n";
    std::cout << "========================================\n";
    return (g_failed == 0) ? 0 : 1;
}
