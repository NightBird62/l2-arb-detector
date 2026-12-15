#include "adapters/console/signal_printer.hpp"
#include "adapters/network/stream_recovery.hpp"
#include "app/cli.hpp"
#include "domain/order_book.hpp"
#include "domain/ports.hpp"
#include "domain/types.hpp"
#include "engine/arbitrage_engine.hpp"
#include "engine/book_walk.hpp"
#include "engine/config.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <fstream>
#include <initializer_list>
#include <iomanip>
#include <iostream>
#include <limits>
#include <sstream>
#include <string>
#include <type_traits>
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

domain::OrderBookTick make_ask_book(
    domain::ExchangeID exchange,
    domain::SymbolID symbol,
    std::initializer_list<domain::PriceLevel> asks) {
    domain::OrderBookTick tick{};
    tick.exchange = exchange;
    tick.symbol = symbol;
    std::size_t i = 0;
    for (const auto& lvl : asks) {
        if (i >= domain::BOOK_DEPTH) break;
        tick.asks[i++] = lvl;
    }
    tick.ask_count = static_cast<uint8_t>(i);
    return tick;
}

domain::OrderBookTick make_bid_book(
    domain::ExchangeID exchange,
    domain::SymbolID symbol,
    std::initializer_list<domain::PriceLevel> bids) {
    domain::OrderBookTick tick{};
    tick.exchange = exchange;
    tick.symbol = symbol;
    std::size_t i = 0;
    for (const auto& lvl : bids) {
        if (i >= domain::BOOK_DEPTH) break;
        tick.bids[i++] = lvl;
    }
    tick.bid_count = static_cast<uint8_t>(i);
    return tick;
}

void test_engine_config_defaults() {
    std::cout << "\n--- EngineConfig Default Tests ---\n";
    constexpr engine::EngineConfig cfg{};
    check_eq(cfg.taker_fee_bps[static_cast<std::size_t>(domain::ExchangeID::Bitvavo)], int64_t{0},
             "default Bitvavo taker_fee_bps == 0");
    check_eq(cfg.taker_fee_bps[static_cast<std::size_t>(domain::ExchangeID::OKX)], int64_t{10},
             "default OKX taker_fee_bps == 10");
    check_eq(cfg.taker_fee_bps[static_cast<std::size_t>(domain::ExchangeID::Bybit)], int64_t{0},
             "default Bybit taker_fee_bps == 0");
    check_eq(cfg.taker_fee_bps[static_cast<std::size_t>(domain::ExchangeID::Kraken)], int64_t{25},
             "default Kraken taker_fee_bps == 25");
    check_eq(cfg.min_net_spread_bps, int64_t{5}, "default min_net_spread_bps == 5");
    check_eq(cfg.min_notional_quote, int64_t{10} * domain::PRICE_SCALE,
             "default min_notional_quote == 10 quote");
    check_eq(cfg.max_notional_quote, int64_t{0}, "default max_notional_quote == 0");
    check_eq(cfg.min_profit_quote, int64_t{1}, "default min_profit_quote == 1");
    check_eq(cfg.max_exchange_staleness_ns, int64_t{2'000'000'000},
             "default max_exchange_staleness_ns == 2s");
    check_eq(cfg.max_symbol_staleness_ns, int64_t{0}, "default max_symbol_staleness_ns == 0");
    check_eq(cfg.max_exchange_ts_skew_ms, int64_t{0}, "default max_exchange_ts_skew_ms == 0");
    check_eq(cfg.signal_cooldown_ns, int64_t{2'000'000'000}, "default signal_cooldown_ns == 2s");
    check_eq(cfg.cooldown_reemit_delta_bps, int64_t{10}, "default cooldown_reemit_delta_bps == 10");
}

// 1. Single-level exact arbitrage calculation verifying all ArbitrageSignal fields
void test_single_level_exact() {
    using namespace domain;
    std::cout << "\n--- Test 1: Single-Level Exact Arbitrage ---\n";

    const auto buy_book = make_ask_book(
        ExchangeID::OKX, SymbolID::ETHEUR,
        {{2000 * PRICE_SCALE, 3 * QTY_SCALE}});
    const auto sell_book = make_bid_book(
        ExchangeID::Kraken, SymbolID::ETHEUR,
        {{2020 * PRICE_SCALE, 2 * QTY_SCALE}});

    const engine::EngineConfig cfg{};
    const int64_t buy_fee  = bps_to_fixed_fee(10); // 0.10% -> eff_ask = 2002.00
    const int64_t sell_fee = bps_to_fixed_fee(25); // 0.25% -> eff_bid = 2014.95

    const auto sig = engine::evaluate_pair(
        buy_book, sell_book, buy_fee, sell_fee, cfg,
        /*detected_ts_ns=*/123'456'789,
        /*book_staleness_ns=*/4'500'000,
        /*exchange_ts_diff_ms=*/17);

    check(sig.has_value(), "single-level exact arbitrage produces signal");
    if (!sig) return;

    check(sig->symbol == SymbolID::ETHEUR, "symbol == ETHEUR");
    check(sig->buy_exchange == ExchangeID::OKX, "buy_exchange == OKX");
    check(sig->sell_exchange == ExchangeID::Kraken, "sell_exchange == Kraken");
    check_eq(static_cast<int>(sig->buy_levels_used), 1, "buy_levels_used == 1");
    check_eq(static_cast<int>(sig->sell_levels_used), 1, "sell_levels_used == 1");
    check_eq(sig->reserved_, uint16_t{0}, "reserved_ == 0");
    check_eq(sig->detected_ts_ns, int64_t{123'456'789}, "detected_ts_ns propagated");
    check_eq(sig->book_staleness_ns, int64_t{4'500'000}, "book_staleness_ns propagated");
    check_eq(sig->target_qty, int64_t{2} * QTY_SCALE, "target_qty == 2.0");
    check_eq(sig->top_ask_price, int64_t{2000} * PRICE_SCALE, "top_ask_price == 2000");
    check_eq(sig->top_bid_price, int64_t{2020} * PRICE_SCALE, "top_bid_price == 2020");
    check_eq(sig->limit_buy_price, int64_t{2000} * PRICE_SCALE, "limit_buy_price == 2000");
    check_eq(sig->limit_sell_price, int64_t{2020} * PRICE_SCALE, "limit_sell_price == 2020");
    check_eq(sig->vwap_buy_price, int64_t{2000} * PRICE_SCALE, "vwap_buy_price == 2000");
    check_eq(sig->vwap_sell_price, int64_t{2020} * PRICE_SCALE, "vwap_sell_price == 2020");
    check_eq(sig->effective_buy_price, int64_t{2002} * PRICE_SCALE, "effective_buy_price == 2002");
    check_eq(sig->effective_sell_price, int64_t{201'495'000'000}, "effective_sell_price == 2014.95");
    check_eq(sig->buy_notional_quote, int64_t{4004} * PRICE_SCALE, "buy_notional_quote == 4004");
    check_eq(sig->net_profit_per_unit(), int64_t{1'295'000'000}, "net_profit_per_unit() == 12.95");
    check_eq(sig->net_profit_quote, int64_t{2'590'000'000}, "net_profit_quote == 25.90");
    check_eq(sig->gross_spread_bps, int32_t{100}, "gross_spread_bps == 100");
    check_eq(sig->net_spread_bps, int32_t{64}, "net_spread_bps == 64");
    check_eq(sig->exchange_ts_diff_ms, int32_t{17}, "exchange_ts_diff_ms propagated");
}

// 2. Multi-level uneven quantity walk (2 ask levels vs 3 bid levels) + conservative VWAP rounding
void test_multi_level_uneven_walk() {
    using namespace domain;
    std::cout << "\n--- Test 2: Multi-Level Uneven Walk ---\n";

    const auto buy_book = make_ask_book(
        ExchangeID::OKX, SymbolID::SOLEUR,
        {
            {100 * PRICE_SCALE, 1 * QTY_SCALE},
            {101 * PRICE_SCALE, 2 * QTY_SCALE},
        });
    const auto sell_book = make_bid_book(
        ExchangeID::Kraken, SymbolID::SOLEUR,
        {
            {105 * PRICE_SCALE, 50'000'000},  // 0.5
            {104 * PRICE_SCALE, 100'000'000}, // 1.0
            {103 * PRICE_SCALE, 200'000'000}, // 2.0 (1.5 consumed)
        });

    const engine::EngineConfig cfg{};
    const int64_t buy_fee  = bps_to_fixed_fee(10); // 0.10%
    const int64_t sell_fee = bps_to_fixed_fee(20); // 0.20%

    const auto sig = engine::evaluate_pair(
        buy_book, sell_book, buy_fee, sell_fee, cfg, 1000, 200, 3);

    check(sig.has_value(), "multi-level uneven walk produces signal");
    if (!sig) return;

    check_eq(static_cast<int>(sig->buy_levels_used), 2, "multi-level buy_levels_used == 2");
    check_eq(static_cast<int>(sig->sell_levels_used), 3, "multi-level sell_levels_used == 3");
    check_eq(sig->target_qty, int64_t{3} * QTY_SCALE, "multi-level target_qty == 3.0");
    check_eq(sig->top_ask_price, int64_t{100} * PRICE_SCALE, "multi-level top_ask_price == 100");
    check_eq(sig->top_bid_price, int64_t{105} * PRICE_SCALE, "multi-level top_bid_price == 105");
    check_eq(sig->limit_buy_price, int64_t{101} * PRICE_SCALE, "multi-level limit_buy_price == worst walked ask 101");
    check_eq(sig->limit_sell_price, int64_t{103} * PRICE_SCALE, "multi-level limit_sell_price == worst walked bid 103");
    // 302 / 3 = 100.666666666... -> ceiled to 100.66666667
    check_eq(sig->vwap_buy_price, int64_t{10'066'666'667}, "multi-level vwap_buy_price ceils");
    // 311 / 3 = 103.666666666... -> floored to 103.66666666
    check_eq(sig->vwap_sell_price, int64_t{10'366'666'666}, "multi-level vwap_sell_price floors");
    // 302.302 / 3 = 100.767333333... -> ceiled to 100.76733334
    check_eq(sig->effective_buy_price, int64_t{10'076'733'334}, "multi-level effective_buy_price ceils");
    // 310.378 / 3 = 103.459333333... -> floored to 103.45933333
    check_eq(sig->effective_sell_price, int64_t{10'345'933'333}, "multi-level effective_sell_price floors");
    check_eq(sig->buy_notional_quote, int64_t{30'230'200'000}, "multi-level buy_notional_quote exact");
    check_eq(sig->net_profit_per_unit(), int64_t{269'199'999}, "multi-level net_profit_per_unit() exact");
    check_eq(sig->net_profit_quote, int64_t{807'600'000}, "multi-level net_profit_quote exact");
    check_eq(sig->gross_spread_bps, int32_t{298}, "multi-level gross_spread_bps == 298");
    check_eq(sig->net_spread_bps, int32_t{267}, "multi-level net_spread_bps == 267");
}

// 3. Fee-wipes-out-spread rejection and structural guards
void test_fee_wipes_out_spread_and_guards() {
    using namespace domain;
    std::cout << "\n--- Test 3: Fee Rejection & Structural Guards ---\n";

    const engine::EngineConfig cfg{};

    // Positive gross spread (+30 bps: buy 100.00, sell 100.30) wiped out by 10 bps + 25 bps = 35 bps fees
    {
        const auto buy_book = make_ask_book(
            ExchangeID::OKX, SymbolID::ETHEUR, {{100 * PRICE_SCALE, 10 * QTY_SCALE}});
        const auto sell_book = make_bid_book(
            ExchangeID::Kraken, SymbolID::ETHEUR, {{10'030'000'000, 10 * QTY_SCALE}});
        const auto sig = engine::evaluate_pair(
            buy_book, sell_book, bps_to_fixed_fee(10), bps_to_fixed_fee(25), cfg, 1, 0, 0);
        check(!sig.has_value(), "positive gross spread wiped out by fees returns nullopt");
    }

    // Positive net spread (+3 bps) but below min_net_spread_bps (5 bps)
    {
        // Buy 1000 * 1.001 = 1001.00; sell 1003.81 * 0.9975 = 1001.300475 -> ~3 bps net
        const auto buy_book = make_ask_book(
            ExchangeID::OKX, SymbolID::ETHEUR, {{1000 * PRICE_SCALE, 1 * QTY_SCALE}});
        const auto sell_book = make_bid_book(
            ExchangeID::Kraken, SymbolID::ETHEUR, {{100'381'000'000, 1 * QTY_SCALE}});
        const auto sig = engine::evaluate_pair(
            buy_book, sell_book, bps_to_fixed_fee(10), bps_to_fixed_fee(25), cfg, 1, 0, 0);
        check(!sig.has_value(), "positive net spread below min_net_spread_bps rejected");
    }

    // Structural guards
    {
        const auto okx_eth = make_ask_book(
            ExchangeID::OKX, SymbolID::ETHEUR, {{100 * PRICE_SCALE, 1 * QTY_SCALE}});
        const auto krk_btc = make_bid_book(
            ExchangeID::Kraken, SymbolID::BTCEUR, {{110 * PRICE_SCALE, 1 * QTY_SCALE}});
        const auto okx_eth_bid = make_bid_book(
            ExchangeID::OKX, SymbolID::ETHEUR, {{110 * PRICE_SCALE, 1 * QTY_SCALE}});

        check(!engine::evaluate_pair(okx_eth, krk_btc, 0, 0, cfg, 1, 0, 0).has_value(),
              "symbol mismatch rejected");
        check(!engine::evaluate_pair(okx_eth, okx_eth_bid, 0, 0, cfg, 1, 0, 0).has_value(),
              "same exchange rejected");

        auto empty_ask = okx_eth;
        empty_ask.ask_count = 0;
        const auto krk_eth_bid = make_bid_book(
            ExchangeID::Kraken, SymbolID::ETHEUR, {{110 * PRICE_SCALE, 1 * QTY_SCALE}});
        check(!engine::evaluate_pair(empty_ask, krk_eth_bid, 0, 0, cfg, 1, 0, 0).has_value(),
              "ask_count == 0 rejected");

        auto over_depth_ask = okx_eth;
        over_depth_ask.ask_count = static_cast<uint8_t>(BOOK_DEPTH + 1);
        check(!engine::evaluate_pair(over_depth_ask, krk_eth_bid, 0, 0, cfg, 1, 0, 0).has_value(),
              "ask_count > BOOK_DEPTH rejected");

        auto empty_bid = krk_eth_bid;
        empty_bid.bid_count = 0;
        check(!engine::evaluate_pair(okx_eth, empty_bid, 0, 0, cfg, 1, 0, 0).has_value(),
              "bid_count == 0 rejected");

        auto over_depth_bid = krk_eth_bid;
        over_depth_bid.bid_count = static_cast<uint8_t>(BOOK_DEPTH + 1);
        check(!engine::evaluate_pair(okx_eth, over_depth_bid, 0, 0, cfg, 1, 0, 0).has_value(),
              "bid_count > BOOK_DEPTH rejected");

        check(!engine::evaluate_pair(okx_eth, krk_eth_bid, -1, 0, cfg, 1, 0, 0).has_value(),
              "negative buy_fee_rate rejected");
        check(!engine::evaluate_pair(okx_eth, krk_eth_bid, 0, FEE_SCALE, cfg, 1, 0, 0).has_value(),
              "sell_fee_rate >= FEE_SCALE rejected");
    }
}

// 4. Marginal spread dilution protection
void test_marginal_spread_dilution_protection() {
    using namespace domain;
    std::cout << "\n--- Test 4: Marginal Spread Dilution Protection ---\n";

    // Zero fees for clean bps math; min_net_spread_bps = 10
    // L0: buy 100.00 (qty 1), sell 100.20 (qty 100) -> +20 bps (passes)
    // L1: buy 100.19 (qty 100), sell 100.20 (qty 99 rem) -> ~+0.998 bps (< 10 bps!)
    // Without marginal spread stop, walking L1 would dilute blended spread to ~+1.18 bps and drop the signal.
    const auto buy_book = make_ask_book(
        ExchangeID::OKX, SymbolID::SOLEUR,
        {
            {10'000'000'000, 1 * QTY_SCALE},     // 100.00, qty 1
            {10'019'000'000, 100 * QTY_SCALE},   // 100.19, qty 100
        });
    const auto sell_book = make_bid_book(
        ExchangeID::Kraken, SymbolID::SOLEUR,
        {
            {10'020'000'000, 100 * QTY_SCALE},   // 100.20, qty 100
        });

    engine::EngineConfig cfg{};
    cfg.min_net_spread_bps = 10;

    const auto sig = engine::evaluate_pair(buy_book, sell_book, 0, 0, cfg, 500, 0, 0);
    check(sig.has_value(), "marginal spread stop preserves profitable L0 signal");
    if (!sig) return;

    check_eq(static_cast<int>(sig->buy_levels_used), 1, "stopped before diluting L1 ask (buy_levels_used == 1)");
    check_eq(static_cast<int>(sig->sell_levels_used), 1, "sell_levels_used == 1");
    check_eq(sig->target_qty, int64_t{1} * QTY_SCALE, "target_qty restricted to profitable L0 == 1.0");
    check_eq(sig->limit_buy_price, int64_t{10'000'000'000}, "limit_buy_price stays at L0 100.00");
    check_eq(sig->limit_sell_price, int64_t{10'020'000'000}, "limit_sell_price == 100.20");
    check_eq(sig->vwap_buy_price, int64_t{10'000'000'000}, "vwap_buy_price stays at L0 100.00");
    check_eq(sig->net_spread_bps, int32_t{20}, "net_spread_bps preserved at 20 bps");
}

// 5. Dust / min_notional_quote and min_profit_quote filtering
void test_dust_and_min_profit_filtering() {
    using namespace domain;
    std::cout << "\n--- Test 5: Dust / Min Notional & Min Profit Filtering ---\n";

    engine::EngineConfig cfg{};
    cfg.min_net_spread_bps = 5;
    cfg.min_notional_quote = 10 * PRICE_SCALE; // 10 EUR

    // Raw buy notional = 9.99999999 EUR (< 10 EUR) even though eff_buy_notional with 10 bps fee > 10 EUR!
    // Verifies raw_buy_notional (floored) is used for min_notional_quote check.
    {
        // price = 100.00, qty = 0.09999999 -> raw_buy = 9.99999900 (< 10), eff_buy (10 bps) = 10.00999900
        const auto buy_book = make_ask_book(
            ExchangeID::OKX, SymbolID::SOLEUR, {{100 * PRICE_SCALE, 9'999'999}});
        const auto sell_book = make_bid_book(
            ExchangeID::Kraken, SymbolID::SOLEUR, {{105 * PRICE_SCALE, 9'999'999}});
        const auto sig = engine::evaluate_pair(
            buy_book, sell_book, bps_to_fixed_fee(10), 0, cfg, 1, 0, 0);
        check(!sig.has_value(), "raw_buy_notional below min_notional_quote rejected even if fee-incl notional >= min");
    }

    // Exact min_notional_quote boundary (raw_buy_notional == 10.00 EUR) passes
    {
        const auto buy_book = make_ask_book(
            ExchangeID::OKX, SymbolID::SOLEUR, {{100 * PRICE_SCALE, 10'000'000}}); // 0.1 * 100 = 10.00
        const auto sell_book = make_bid_book(
            ExchangeID::Kraken, SymbolID::SOLEUR, {{105 * PRICE_SCALE, 10'000'000}});
        const auto sig = engine::evaluate_pair(
            buy_book, sell_book, 0, 0, cfg, 1, 0, 0);
        check(sig.has_value(), "raw_buy_notional == min_notional_quote passes");
        if (sig) {
            check_eq(sig->net_profit_quote, int64_t{50'000'000}, "profit == 0.50 EUR at 10 EUR notional");
        }
    }

    // min_profit_quote filter: profit == 0.50 EUR, require 0.51 EUR -> rejected; require 0.50 EUR -> passes
    {
        const auto buy_book = make_ask_book(
            ExchangeID::OKX, SymbolID::SOLEUR, {{100 * PRICE_SCALE, 10'000'000}});
        const auto sell_book = make_bid_book(
            ExchangeID::Kraken, SymbolID::SOLEUR, {{105 * PRICE_SCALE, 10'000'000}});

        cfg.min_profit_quote = 50'000'001;
        check(!engine::evaluate_pair(buy_book, sell_book, 0, 0, cfg, 1, 0, 0).has_value(),
              "net_profit_quote < min_profit_quote rejected");

        cfg.min_profit_quote = 50'000'000;
        check(engine::evaluate_pair(buy_book, sell_book, 0, 0, cfg, 1, 0, 0).has_value(),
              "net_profit_quote == min_profit_quote passes");
    }
}

// 6. max_notional_quote partial slice clipping
void test_max_notional_clipping() {
    using namespace domain;
    std::cout << "\n--- Test 6: max_notional_quote Partial Slice Clipping ---\n";

    // Single-level partial clipping with non-exact division
    // eff_ask = 30.00 * 1.00 = 30.00; max_notional_quote = 100.00 EUR
    // max_slice = floor(100 * 10^16 / (30 * 10^8)) = 333'333'333 (3.33333333 base)
    // eff_buy_scaled = 30 * 10^8 * 333'333'333 = 999'999'999 * 10^9
    // buy_notional_quote = ceil(999'999'999 * 10^9 / 10^8) = 9'999'999'990 <= 10'000'000'000
    {
        const auto buy_book = make_ask_book(
            ExchangeID::OKX, SymbolID::SOLEUR, {{30 * PRICE_SCALE, 10 * QTY_SCALE}});
        const auto sell_book = make_bid_book(
            ExchangeID::Kraken, SymbolID::SOLEUR, {{31 * PRICE_SCALE, 10 * QTY_SCALE}});

        engine::EngineConfig cfg{};
        cfg.max_notional_quote = 100 * PRICE_SCALE;

        const auto sig = engine::evaluate_pair(buy_book, sell_book, 0, 0, cfg, 1, 0, 0);
        check(sig.has_value(), "single-level max_notional_quote clipping produces signal");
        if (sig) {
            check_eq(sig->target_qty, int64_t{333'333'333}, "clipped target_qty == 3.33333333");
            check_eq(sig->buy_notional_quote, int64_t{9'999'999'990},
                     "clipped buy_notional_quote == 99.99999990 <= 100.00");
            check(sig->buy_notional_quote <= cfg.max_notional_quote,
                  "buy_notional_quote never exceeds max_notional_quote");
        }
    }

    // Multi-level clipping: L0 takes 1.0 @ 100.10 eff (= 100.10), L1 @ 101.101 eff clipped to remaining 49.90
    {
        const auto buy_book = make_ask_book(
            ExchangeID::OKX, SymbolID::SOLEUR,
            {
                {100 * PRICE_SCALE, 1 * QTY_SCALE},
                {101 * PRICE_SCALE, 5 * QTY_SCALE},
            });
        const auto sell_book = make_bid_book(
            ExchangeID::Kraken, SymbolID::SOLEUR,
            {
                {105 * PRICE_SCALE, 10 * QTY_SCALE},
            });

        engine::EngineConfig cfg{};
        cfg.max_notional_quote = 150 * PRICE_SCALE; // 150 EUR cap
        const int64_t buy_fee = bps_to_fixed_fee(10); // 100->100.10, 101->101.101

        const auto sig = engine::evaluate_pair(buy_book, sell_book, buy_fee, 0, cfg, 1, 0, 0);
        check(sig.has_value(), "multi-level max_notional_quote clipping produces signal");
        if (sig) {
            // Remaining after L0: (150 - 100.10) * 10^16 = 49.90 * 10^16
            // max_slice on L1 = floor(49.90 * 10^16 / 10'110'100'000) = 49'356'584
            check_eq(static_cast<int>(sig->buy_levels_used), 2, "multi-level clip buy_levels_used == 2");
            check_eq(static_cast<int>(sig->sell_levels_used), 1, "multi-level clip sell_levels_used == 1");
            check_eq(sig->target_qty, int64_t{149'356'584}, "multi-level clipped target_qty exact");
            check(sig->buy_notional_quote <= cfg.max_notional_quote,
                  "multi-level clipped buy_notional_quote <= max_notional_quote");
            check(sig->buy_notional_quote >= cfg.max_notional_quote - 102,
                  "multi-level clipped buy_notional_quote tightly approaches cap");
        }
    }

    // max_notional_quote so small that max_slice == 0 -> returns nullopt cleanly
    {
        const auto buy_book = make_ask_book(
            ExchangeID::OKX, SymbolID::BTCEUR, {{90'000 * PRICE_SCALE, 1 * QTY_SCALE}});
        const auto sell_book = make_bid_book(
            ExchangeID::Kraken, SymbolID::BTCEUR, {{91'000 * PRICE_SCALE, 1 * QTY_SCALE}});

        engine::EngineConfig cfg{};
        cfg.min_notional_quote = 0;
        cfg.max_notional_quote = 1; // 1e-8 quote < 90000 * 1e-8 -> max_slice == 0
        check(!engine::evaluate_pair(buy_book, sell_book, 0, 0, cfg, 1, 0, 0).has_value(),
              "max_notional_quote clipping slice to 0 rejects cleanly");
    }
}

// 7. High-value BTC-scale (10^13 price scale) precision without overflow
void test_btc_scale_precision() {
    using namespace domain;
    std::cout << "\n--- Test 7: BTC-Scale (10^13) Precision ---\n";

    const auto buy_book = make_ask_book(
        ExchangeID::OKX, SymbolID::BTCEUR,
        {{9'000'012'345'678, 5 * QTY_SCALE}});
    const auto sell_book = make_bid_book(
        ExchangeID::Kraken, SymbolID::BTCEUR,
        {{9'050'087'654'321, 5 * QTY_SCALE}});

    const engine::EngineConfig cfg{};
    const auto sig = engine::evaluate_pair(
        buy_book, sell_book,
        bps_to_fixed_fee(10),
        bps_to_fixed_fee(25),
        cfg, 999, 1234, 5);

    check(sig.has_value(), "BTC-scale 5 BTC depth walk succeeds without overflow");
    if (!sig) return;

    check_eq(sig->target_qty, int64_t{5} * QTY_SCALE, "BTC target_qty == 5.0");
    check_eq(sig->vwap_buy_price, int64_t{9'000'012'345'678}, "BTC vwap_buy_price exact");
    check_eq(sig->vwap_sell_price, int64_t{9'050'087'654'321}, "BTC vwap_sell_price exact");
    check_eq(sig->effective_buy_price, int64_t{9'009'012'358'024}, "BTC effective_buy_price ceiled exact");
    check_eq(sig->effective_sell_price, int64_t{9'027'462'435'185}, "BTC effective_sell_price floored exact");
    check_eq(sig->buy_notional_quote, int64_t{45'045'061'790'120}, "BTC buy_notional_quote exact");
    check_eq(sig->net_profit_per_unit(), int64_t{18'450'077'161}, "BTC net_profit_per_unit() exact");
    check_eq(sig->net_profit_quote, int64_t{92'250'385'805}, "BTC net_profit_quote exact");
    check_eq(sig->gross_spread_bps, int32_t{55}, "BTC gross_spread_bps == 55");
    check_eq(sig->net_spread_bps, int32_t{20}, "BTC net_spread_bps == 20");
}

// 8. Adversarial INT64_MAX overflow inputs failing closed cleanly
void test_adversarial_overflow_fail_closed() {
    using namespace domain;
    std::cout << "\n--- Test 8: Adversarial INT64_MAX Overflow Inputs ---\n";

    constexpr int64_t i64_max = std::numeric_limits<int64_t>::max();
    engine::EngineConfig cfg{};
    cfg.min_net_spread_bps = 1;
    cfg.min_notional_quote = 0;
    cfg.min_profit_quote = 1;

    // 8a. ask_price == INT64_MAX with positive fee -> apply_taker_fee_buy overflows -> nullopt
    {
        const auto buy_book = make_ask_book(
            ExchangeID::OKX, SymbolID::BTCEUR, {{i64_max, QTY_SCALE}});
        const auto sell_book = make_bid_book(
            ExchangeID::Kraken, SymbolID::BTCEUR, {{i64_max, QTY_SCALE}});
        check(!engine::evaluate_pair(buy_book, sell_book, bps_to_fixed_fee(10), 0, cfg, 1, 0, 0).has_value(),
              "INT64_MAX ask price with fee fails closed");
    }

    // 8b. Extreme spread overflow: ask_price == 1, bid_price == INT64_MAX -> spread_bps overflows int64_t -> nullopt
    {
        const auto buy_book = make_ask_book(
            ExchangeID::OKX, SymbolID::ARBEUR, {{1, QTY_SCALE}});
        const auto sell_book = make_bid_book(
            ExchangeID::Kraken, SymbolID::ARBEUR, {{i64_max, QTY_SCALE}});
        check(!engine::evaluate_pair(buy_book, sell_book, 0, 0, cfg, 1, 0, 0).has_value(),
              "extreme spread_bps overflow (ask=1, bid=INT64_MAX) fails closed");
    }

    // 8c. total_qty overflow across 2 levels: INT64_MAX + 1 -> fails closed
    {
        const auto buy_book = make_ask_book(
            ExchangeID::OKX, SymbolID::ARBEUR,
            {
                {100, i64_max},
                {100, 1},
            });
        const auto sell_book = make_bid_book(
            ExchangeID::Kraken, SymbolID::ARBEUR,
            {
                {200, i64_max},
                {200, 1},
            });
        check(!engine::evaluate_pair(buy_book, sell_book, 0, 0, cfg, 1, 0, 0).has_value(),
              "total_qty overflow across levels fails closed");
    }

    // 8d. Notional overflow on div_u128 narrowing: price = INT64_MAX/2, qty = INT64_MAX/2
    {
        const auto buy_book = make_ask_book(
            ExchangeID::OKX, SymbolID::BTCEUR, {{i64_max / 4, i64_max / 2}});
        const auto sell_book = make_bid_book(
            ExchangeID::Kraken, SymbolID::BTCEUR, {{i64_max / 2, i64_max / 2}});
        check(!engine::evaluate_pair(buy_book, sell_book, 0, 0, cfg, 1, 0, 0).has_value(),
              "notional narrowing beyond INT64_MAX fails closed");
    }

    // 8e. Corrupted deeper level (non-positive price or qty) fails closed
    {
        const auto buy_book = make_ask_book(
            ExchangeID::OKX, SymbolID::ETHEUR,
            {
                {100 * PRICE_SCALE, 1 * QTY_SCALE},
                {0, 1 * QTY_SCALE}, // corrupt price on L1
            });
        const auto sell_book = make_bid_book(
            ExchangeID::Kraken, SymbolID::ETHEUR,
            {{105 * PRICE_SCALE, 2 * QTY_SCALE}});
        check(!engine::evaluate_pair(buy_book, sell_book, 0, 0, cfg, 1, 0, 0).has_value(),
              "corrupt non-positive price on deeper active level fails closed");
    }
    {
        const auto buy_book = make_ask_book(
            ExchangeID::OKX, SymbolID::ETHEUR,
            {
                {100 * PRICE_SCALE, 1 * QTY_SCALE},
                {101 * PRICE_SCALE, -5}, // corrupt negative qty on L1
            });
        const auto sell_book = make_bid_book(
            ExchangeID::Kraken, SymbolID::ETHEUR,
            {{105 * PRICE_SCALE, 2 * QTY_SCALE}});
        check(!engine::evaluate_pair(buy_book, sell_book, 0, 0, cfg, 1, 0, 0).has_value(),
              "corrupt negative qty on deeper active level fails closed");
    }
}

// ============================================================================
// Stateful ArbitrageEngine Unit Tests
// ============================================================================

struct RecordingSink {
    std::vector<domain::ArbitrageSignal> signals;
    bool accept{true};

    bool on_signal(const domain::ArbitrageSignal& sig) noexcept {
        if (!accept) return false;
        try {
            signals.push_back(sig);
            return true;
        } catch (...) {
            return false;
        }
    }
};

static_assert(domain::SignalSink<RecordingSink>);
static_assert(domain::MarketDataConsumer<engine::ArbitrageEngine<RecordingSink>>);
static_assert(!std::is_move_constructible_v<engine::ArbitrageEngine<RecordingSink>>,
              "ArbitrageEngine must not be move-constructible");
static_assert(!std::is_move_assignable_v<engine::ArbitrageEngine<RecordingSink>>,
              "ArbitrageEngine must not be move-assignable");

domain::OrderBookTick make_full_book(
    domain::ExchangeID exchange,
    domain::SymbolID symbol,
    std::initializer_list<domain::PriceLevel> bids,
    std::initializer_list<domain::PriceLevel> asks,
    int64_t local_recv_ts_ns,
    int64_t exchange_ts_ms = 0) {
    domain::OrderBookTick tick{};
    tick.exchange = exchange;
    tick.symbol = symbol;
    tick.local_recv_ts_ns = local_recv_ts_ns;
    tick.exchange_ts_ms = exchange_ts_ms;
    std::size_t bi = 0;
    for (const auto& lvl : bids) {
        if (bi >= domain::BOOK_DEPTH) break;
        tick.bids[bi++] = lvl;
    }
    tick.bid_count = static_cast<uint8_t>(bi);
    std::size_t ai = 0;
    for (const auto& lvl : asks) {
        if (ai >= domain::BOOK_DEPTH) break;
        tick.asks[ai++] = lvl;
    }
    tick.ask_count = static_cast<uint8_t>(ai);
    return tick;
}

// 9. Bidirectional detection (OKX -> Kraken and Kraken -> OKX)
void test_engine_bidirectional_detection() {
    using namespace domain;
    std::cout << "\n--- Stateful Test 1: Bidirectional Detection ---\n";

    RecordingSink sink;
    engine::EngineConfig cfg{};
    cfg.taker_fee_bps = {}; // zero fees for clean directional math
    cfg.min_net_spread_bps = 10;
    cfg.min_notional_quote = 10 * PRICE_SCALE;
    engine::ArbitrageEngine<RecordingSink> eng(sink, cfg);

    // Phase A: OKX ask 2000 < Kraken bid 2010 -> buy OKX, sell Kraken
    eng.on_tick(make_full_book(
        ExchangeID::OKX, SymbolID::ETHEUR,
        {{1999 * PRICE_SCALE, 2 * QTY_SCALE}},
        {{2000 * PRICE_SCALE, 2 * QTY_SCALE}},
        1'000'000'000));
    eng.on_tick(make_full_book(
        ExchangeID::Kraken, SymbolID::ETHEUR,
        {{2010 * PRICE_SCALE, 2 * QTY_SCALE}},
        {{2011 * PRICE_SCALE, 2 * QTY_SCALE}},
        1'100'000'000));

    check_eq(sink.signals.size(), std::size_t{1}, "bidirectional phase A emits 1 signal");
    if (sink.signals.size() == 1) {
        check(sink.signals[0].buy_exchange == ExchangeID::OKX, "phase A buy_exchange == OKX");
        check(sink.signals[0].sell_exchange == ExchangeID::Kraken, "phase A sell_exchange == Kraken");
        check_eq(sink.signals[0].net_spread_bps, int32_t{50}, "phase A net_spread_bps == 50");
    }

    // Phase B: Prices flip within cooldown -> Kraken moves first (neutral vs OKX), then OKX moves up
    // -> Kraken ask 2000 < OKX bid 2020 -> buy Kraken, sell OKX immediately (independent cooldowns)
    eng.on_tick(make_full_book(
        ExchangeID::Kraken, SymbolID::ETHEUR,
        {{1999 * PRICE_SCALE, 2 * QTY_SCALE}},
        {{2000 * PRICE_SCALE, 2 * QTY_SCALE}},
        1'200'000'000));
    eng.on_tick(make_full_book(
        ExchangeID::OKX, SymbolID::ETHEUR,
        {{2020 * PRICE_SCALE, 2 * QTY_SCALE}},
        {{2021 * PRICE_SCALE, 2 * QTY_SCALE}},
        1'300'000'000));

    check_eq(sink.signals.size(), std::size_t{2},
             "bidirectional phase B emits reverse direction immediately (independent cooldowns)");
    if (sink.signals.size() == 2) {
        check(sink.signals[1].buy_exchange == ExchangeID::Kraken, "phase B buy_exchange == Kraken");
        check(sink.signals[1].sell_exchange == ExchangeID::OKX, "phase B sell_exchange == OKX");
        check_eq(sink.signals[1].net_spread_bps, int32_t{100}, "phase B net_spread_bps == 100");
    }
}

// 10. invalidate_symbol suppresses affected symbol only until re-seeded
void test_engine_invalidate_symbol() {
    using namespace domain;
    std::cout << "\n--- Stateful Test 2: invalidate_symbol ---\n";

    RecordingSink sink;
    engine::EngineConfig cfg{};
    cfg.taker_fee_bps = {};
    cfg.min_net_spread_bps = 10;
    cfg.signal_cooldown_ns = 0; // disable cooldown so suppression is purely from invalidation
    engine::ArbitrageEngine<RecordingSink> eng(sink, cfg);

    // Seed Kraken on both ETHEUR and SOLEUR
    eng.on_tick(make_full_book(
        ExchangeID::Kraken, SymbolID::ETHEUR,
        {{2020 * PRICE_SCALE, 2 * QTY_SCALE}},
        {{2021 * PRICE_SCALE, 2 * QTY_SCALE}},
        1'000'000'000));
    eng.on_tick(make_full_book(
        ExchangeID::Kraken, SymbolID::SOLEUR,
        {{105 * PRICE_SCALE, 2 * QTY_SCALE}},
        {{106 * PRICE_SCALE, 2 * QTY_SCALE}},
        1'000'000'000));

    // Invalidate Kraken ETHEUR only
    eng.invalidate_symbol(ExchangeID::Kraken, SymbolID::ETHEUR);

    // Out-of-bounds invalidation should be a safe no-op
    eng.invalidate_symbol(ExchangeID::Count, SymbolID::ETHEUR);
    eng.invalidate_symbol(ExchangeID::Kraken, SymbolID::Count);

    // OKX ETHEUR tick -> suppressed because Kraken ETHEUR was invalidated
    eng.on_tick(make_full_book(
        ExchangeID::OKX, SymbolID::ETHEUR,
        {{1999 * PRICE_SCALE, 2 * QTY_SCALE}},
        {{2000 * PRICE_SCALE, 2 * QTY_SCALE}},
        1'100'000'000));
    check_eq(sink.signals.size(), std::size_t{0},
             "invalidated ETHEUR on Kraken suppresses OKX->Kraken ETHEUR signal");

    // OKX SOLEUR tick -> unaffected, emits
    eng.on_tick(make_full_book(
        ExchangeID::OKX, SymbolID::SOLEUR,
        {{99 * PRICE_SCALE, 2 * QTY_SCALE}},
        {{100 * PRICE_SCALE, 2 * QTY_SCALE}},
        1'150'000'000));
    check_eq(sink.signals.size(), std::size_t{1},
             "SOLEUR remains unaffected when only ETHEUR is invalidated");
    if (sink.signals.size() == 1) {
        check(sink.signals[0].symbol == SymbolID::SOLEUR, "emitted unaffected symbol == SOLEUR");
    }

    // Fresh Kraken ETHEUR tick re-enables ETHEUR and emits
    eng.on_tick(make_full_book(
        ExchangeID::Kraken, SymbolID::ETHEUR,
        {{2020 * PRICE_SCALE, 2 * QTY_SCALE}},
        {{2021 * PRICE_SCALE, 2 * QTY_SCALE}},
        1'200'000'000));
    check_eq(sink.signals.size(), std::size_t{2},
             "fresh valid Kraken ETHEUR tick re-enables and emits ETHEUR signal");
    if (sink.signals.size() == 2) {
        check(sink.signals[1].symbol == SymbolID::ETHEUR, "recovered symbol == ETHEUR");
    }
}

// 11. invalidate_exchange clears all symbols and resets liveness timestamp
void test_engine_invalidate_exchange() {
    using namespace domain;
    std::cout << "\n--- Stateful Test 3: invalidate_exchange ---\n";

    RecordingSink sink;
    engine::EngineConfig cfg{};
    cfg.taker_fee_bps = {};
    cfg.min_net_spread_bps = 10;
    cfg.signal_cooldown_ns = 0;
    engine::ArbitrageEngine<RecordingSink> eng(sink, cfg);

    eng.on_tick(make_full_book(
        ExchangeID::Kraken, SymbolID::ETHEUR,
        {{2020 * PRICE_SCALE, 2 * QTY_SCALE}},
        {{2021 * PRICE_SCALE, 2 * QTY_SCALE}},
        1'000'000'000));
    eng.on_tick(make_full_book(
        ExchangeID::Kraken, SymbolID::SOLEUR,
        {{105 * PRICE_SCALE, 2 * QTY_SCALE}},
        {{106 * PRICE_SCALE, 2 * QTY_SCALE}},
        1'000'000'000));

    eng.invalidate_exchange(ExchangeID::Kraken);
    eng.invalidate_exchange(ExchangeID::Count); // safe no-op

    eng.on_tick(make_full_book(
        ExchangeID::OKX, SymbolID::ETHEUR,
        {{1999 * PRICE_SCALE, 2 * QTY_SCALE}},
        {{2000 * PRICE_SCALE, 2 * QTY_SCALE}},
        1'500'000'000));
    eng.on_tick(make_full_book(
        ExchangeID::OKX, SymbolID::SOLEUR,
        {{99 * PRICE_SCALE, 2 * QTY_SCALE}},
        {{100 * PRICE_SCALE, 2 * QTY_SCALE}},
        1'500'000'000));
    check_eq(sink.signals.size(), std::size_t{0},
             "invalidate_exchange suppresses all symbols for invalidated exchange");

    // Re-seed Kraken ETHEUR only -> ETHEUR emits, SOLEUR stays invalid
    eng.on_tick(make_full_book(
        ExchangeID::Kraken, SymbolID::ETHEUR,
        {{2020 * PRICE_SCALE, 2 * QTY_SCALE}},
        {{2021 * PRICE_SCALE, 2 * QTY_SCALE}},
        1'600'000'000));
    check_eq(sink.signals.size(), std::size_t{1},
             "re-seeding Kraken ETHEUR emits ETHEUR signal");

    eng.on_tick(make_full_book(
        ExchangeID::OKX, SymbolID::SOLEUR,
        {{99 * PRICE_SCALE, 2 * QTY_SCALE}},
        {{100 * PRICE_SCALE, 2 * QTY_SCALE}},
        1'700'000'000));
    check_eq(sink.signals.size(), std::size_t{1},
             "Kraken SOLEUR remains invalid until explicitly refreshed");
}

// 12. Quiet-symbol liveness vs dead-exchange staleness
void test_engine_quiet_symbol_liveness_vs_dead_exchange() {
    using namespace domain;
    std::cout << "\n--- Stateful Test 4: Quiet-Symbol Liveness vs Dead Exchange ---\n";

    engine::EngineConfig cfg{};
    cfg.taker_fee_bps = {};
    cfg.min_net_spread_bps = 10;
    cfg.max_exchange_staleness_ns = 2'000'000'000; // 2s
    cfg.max_symbol_staleness_ns = 0;               // disabled

    // Case A: Quiet ARB-EUR on live Kraken (BTCEUR keeps Kraken alive at t = 9.5s)
    {
        RecordingSink sink;
        engine::ArbitrageEngine<RecordingSink> eng(sink, cfg);

        eng.on_tick(make_full_book(
            ExchangeID::Kraken, SymbolID::ARBEUR,
            {{105 * PRICE_SCALE, 2 * QTY_SCALE}},
            {{106 * PRICE_SCALE, 2 * QTY_SCALE}},
            1'000'000'000));

        // Unrelated BTCEUR tick keeps Kraken exchange feed alive at t = 9.5s
        eng.on_tick(make_full_book(
            ExchangeID::Kraken, SymbolID::BTCEUR,
            {{90'000 * PRICE_SCALE, 1 * QTY_SCALE}},
            {{90'010 * PRICE_SCALE, 1 * QTY_SCALE}},
            9'500'000'000));

        // OKX ARBEUR tick at t = 10s (book_staleness = 9s, exchange_staleness = 0.5s <= 2s)
        eng.on_tick(make_full_book(
            ExchangeID::OKX, SymbolID::ARBEUR,
            {{99 * PRICE_SCALE, 2 * QTY_SCALE}},
            {{100 * PRICE_SCALE, 2 * QTY_SCALE}},
            10'000'000'000));

        check_eq(sink.signals.size(), std::size_t{1},
                 "quiet ARB-EUR emits when peer exchange feed is live via BTCEUR");
        if (sink.signals.size() == 1) {
            check_eq(sink.signals[0].book_staleness_ns, int64_t{9'000'000'000},
                     "quiet ARB-EUR reports book_staleness_ns == 9s");
        }
    }

    // Case B: Dead Kraken (no ticks on any symbol after t = 1s) -> suppressed at t = 10s
    {
        RecordingSink sink;
        engine::ArbitrageEngine<RecordingSink> eng(sink, cfg);

        eng.on_tick(make_full_book(
            ExchangeID::Kraken, SymbolID::ARBEUR,
            {{105 * PRICE_SCALE, 2 * QTY_SCALE}},
            {{106 * PRICE_SCALE, 2 * QTY_SCALE}},
            1'000'000'000));

        eng.on_tick(make_full_book(
            ExchangeID::OKX, SymbolID::ARBEUR,
            {{99 * PRICE_SCALE, 2 * QTY_SCALE}},
            {{100 * PRICE_SCALE, 2 * QTY_SCALE}},
            10'000'000'000));

        check_eq(sink.signals.size(), std::size_t{0},
                 "dead exchange (9s since any Kraken tick > 2s) suppresses ARB-EUR signal");
    }
}

// 13. Optional max_symbol_staleness_ns and max_exchange_ts_skew_ms
void test_engine_optional_symbol_staleness_and_ts_skew() {
    using namespace domain;
    std::cout << "\n--- Stateful Test 5: Optional Symbol Staleness & Exchange TS Skew ---\n";

    RecordingSink sink;
    engine::EngineConfig cfg{};
    cfg.taker_fee_bps = {};
    cfg.min_net_spread_bps = 10;
    cfg.signal_cooldown_ns = 0;
    cfg.max_exchange_staleness_ns = 2'000'000'000;
    cfg.max_symbol_staleness_ns = 3'000'000'000; // 3s
    cfg.max_exchange_ts_skew_ms = 500;           // 500ms
    engine::ArbitrageEngine<RecordingSink> eng(sink, cfg);

    // Quiet ARBEUR at t = 1s + Kraken BTCEUR heartbeat at t = 4.5s -> Kraken live, but ARBEUR age = 4s > 3s
    eng.on_tick(make_full_book(
        ExchangeID::Kraken, SymbolID::ARBEUR,
        {{105 * PRICE_SCALE, 2 * QTY_SCALE}},
        {{106 * PRICE_SCALE, 2 * QTY_SCALE}},
        1'000'000'000, /*exchange_ts_ms=*/100'000));
    eng.on_tick(make_full_book(
        ExchangeID::Kraken, SymbolID::BTCEUR,
        {{90'000 * PRICE_SCALE, 1 * QTY_SCALE}},
        {{90'010 * PRICE_SCALE, 1 * QTY_SCALE}},
        4'500'000'000, /*exchange_ts_ms=*/103'500));
    eng.on_tick(make_full_book(
        ExchangeID::OKX, SymbolID::ARBEUR,
        {{99 * PRICE_SCALE, 2 * QTY_SCALE}},
        {{100 * PRICE_SCALE, 2 * QTY_SCALE}},
        5'000'000'000, /*exchange_ts_ms=*/104'000));
    check_eq(sink.signals.size(), std::size_t{0},
             "max_symbol_staleness_ns suppresses 4s-old ARBEUR book even when exchange is live");

    // Refresh Kraken ETHEUR at t = 5s (within symbol staleness), but exchange_ts_ms skew = 600ms > 500ms
    eng.on_tick(make_full_book(
        ExchangeID::Kraken, SymbolID::ETHEUR,
        {{2020 * PRICE_SCALE, 2 * QTY_SCALE}},
        {{2021 * PRICE_SCALE, 2 * QTY_SCALE}},
        5'000'000'000, /*exchange_ts_ms=*/200'000));
    eng.on_tick(make_full_book(
        ExchangeID::OKX, SymbolID::ETHEUR,
        {{1999 * PRICE_SCALE, 2 * QTY_SCALE}},
        {{2000 * PRICE_SCALE, 2 * QTY_SCALE}},
        5'100'000'000, /*exchange_ts_ms=*/200'600));
    check_eq(sink.signals.size(), std::size_t{0},
             "max_exchange_ts_skew_ms suppresses 600ms skew (> 500ms)");

    // OKX exchange_ts_ms > Kraken exchange_ts_ms by 350ms <= 500ms -> emits with diff == 350
    eng.on_tick(make_full_book(
        ExchangeID::OKX, SymbolID::ETHEUR,
        {{1999 * PRICE_SCALE, 2 * QTY_SCALE}},
        {{2000 * PRICE_SCALE, 2 * QTY_SCALE}},
        5'200'000'000, /*exchange_ts_ms=*/200'350));
    check_eq(sink.signals.size(), std::size_t{1},
             "350ms skew (OKX > Kraken) passes and emits");
    if (sink.signals.size() == 1) {
        check_eq(sink.signals[0].exchange_ts_diff_ms, int32_t{350},
                 "exchange_ts_diff_ms == 350 when OKX ts > Kraken ts");
    }

    // Kraken exchange_ts_ms > OKX exchange_ts_ms by 350ms -> emits with diff == 350
    eng.on_tick(make_full_book(
        ExchangeID::Kraken, SymbolID::ETHEUR,
        {{2020 * PRICE_SCALE, 2 * QTY_SCALE}},
        {{2021 * PRICE_SCALE, 2 * QTY_SCALE}},
        5'300'000'000, /*exchange_ts_ms=*/200'700));
    check_eq(sink.signals.size(), std::size_t{2},
             "350ms skew (Kraken > OKX) passes and emits");
    if (sink.signals.size() == 2) {
        check_eq(sink.signals[1].exchange_ts_diff_ms, int32_t{350},
                 "exchange_ts_diff_ms == 350 when Kraken ts > OKX ts");
    }

    // Unavailable exchange_ts_ms (0) on one side -> exchange_ts_diff_ms == 0, passes skew guard
    eng.on_tick(make_full_book(
        ExchangeID::OKX, SymbolID::ETHEUR,
        {{1999 * PRICE_SCALE, 2 * QTY_SCALE}},
        {{2000 * PRICE_SCALE, 2 * QTY_SCALE}},
        5'400'000'000, /*exchange_ts_ms=*/0));
    check_eq(sink.signals.size(), std::size_t{3},
             "unavailable exchange_ts_ms == 0 passes skew guard");
    if (sink.signals.size() == 3) {
        check_eq(sink.signals[2].exchange_ts_diff_ms, int32_t{0},
                 "exchange_ts_diff_ms == 0 when one timestamp unavailable");
    }
}

// 14. Cooldown, spread-spike early re-emit, and anti-flicker
void test_engine_cooldown_reemit_and_antiflicker() {
    using namespace domain;
    std::cout << "\n--- Stateful Test 6: Cooldown, Spread Spike & Anti-Flicker ---\n";

    RecordingSink sink;
    engine::EngineConfig cfg{};
    cfg.taker_fee_bps = {};
    cfg.min_net_spread_bps = 10;
    cfg.signal_cooldown_ns = 2'000'000'000; // 2s
    cfg.cooldown_reemit_delta_bps = 10;
    cfg.max_exchange_staleness_ns = 10'000'000'000;
    engine::ArbitrageEngine<RecordingSink> eng(sink, cfg);

    // Seed Kraken bid at 100.20 (against OKX ask 100.00 -> +20 bps)
    eng.on_tick(make_full_book(
        ExchangeID::OKX, SymbolID::SOLEUR,
        {{99 * PRICE_SCALE, 2 * QTY_SCALE}},
        {{100 * PRICE_SCALE, 2 * QTY_SCALE}},
        1'000'000'000));
    eng.on_tick(make_full_book(
        ExchangeID::Kraken, SymbolID::SOLEUR,
        {{10'020'000'000, 2 * QTY_SCALE}}, // 100.20
        {{10'025'000'000, 2 * QTY_SCALE}},
        1'000'000'000));
    check_eq(sink.signals.size(), std::size_t{1}, "t=1.0s +20 bps emits signal #1");

    // t=1.5s: identical +20 bps within cooldown -> suppressed
    eng.on_tick(make_full_book(
        ExchangeID::Kraken, SymbolID::SOLEUR,
        {{10'020'000'000, 2 * QTY_SCALE}},
        {{10'025'000'000, 2 * QTY_SCALE}},
        1'500'000'000));
    check_eq(sink.signals.size(), std::size_t{1}, "t=1.5s identical +20 bps suppressed");

    // t=2.0s: +25 bps (+5 bps delta < 10 bps threshold) -> suppressed
    eng.on_tick(make_full_book(
        ExchangeID::Kraken, SymbolID::SOLEUR,
        {{10'025'000'000, 2 * QTY_SCALE}}, // 100.25 -> +25 bps
        {{10'030'000'000, 2 * QTY_SCALE}},
        2'000'000'000));
    check_eq(sink.signals.size(), std::size_t{1}, "t=2.0s +25 bps (+5 delta < 10) suppressed");

    // t=2.5s: +30 bps (+10 bps delta >= 10 bps over last emitted +20 bps) -> early re-emit #2
    eng.on_tick(make_full_book(
        ExchangeID::Kraken, SymbolID::SOLEUR,
        {{10'030'000'000, 2 * QTY_SCALE}}, // 100.30 -> +30 bps
        {{10'035'000'000, 2 * QTY_SCALE}},
        2'500'000'000));
    check_eq(sink.signals.size(), std::size_t{2}, "t=2.5s +30 bps (+10 delta) re-emits early (#2)");

    // Anti-flicker: t=3.0s spread closes (no arb), t=3.5s spread reopens at +30 bps -> still suppressed
    eng.on_tick(make_full_book(
        ExchangeID::Kraken, SymbolID::SOLEUR,
        {{9'990'000'000, 2 * QTY_SCALE}}, // 99.90 -> no arb
        {{10'000'000'000, 2 * QTY_SCALE}},
        3'000'000'000));
    eng.on_tick(make_full_book(
        ExchangeID::Kraken, SymbolID::SOLEUR,
        {{10'030'000'000, 2 * QTY_SCALE}}, // 100.30 -> +30 bps again, 1.0s after 2.5s emit
        {{10'035'000'000, 2 * QTY_SCALE}},
        3'500'000'000));
    check_eq(sink.signals.size(), std::size_t{2},
             "t=3.5s anti-flicker: closing & reopening spread does not reset cooldown");

    // t=4.5s: 2.0s elapsed since t=2.5s emit -> re-emits #3
    eng.on_tick(make_full_book(
        ExchangeID::Kraken, SymbolID::SOLEUR,
        {{10'030'000'000, 2 * QTY_SCALE}},
        {{10'035'000'000, 2 * QTY_SCALE}},
        4'500'000'000));
    check_eq(sink.signals.size(), std::size_t{3}, "t=4.5s after 2s cooldown elapses re-emits (#3)");

    // Backpressure test: when sink.on_signal returns false, cooldown must NOT latch
    sink.accept = false;
    eng.on_tick(make_full_book(
        ExchangeID::Kraken, SymbolID::SOLEUR,
        {{10'030'000'000, 2 * QTY_SCALE}},
        {{10'035'000'000, 2 * QTY_SCALE}},
        6'600'000'000)); // 2.1s after t=4.5s, dropped due to backpressure
    check_eq(sink.signals.size(), std::size_t{3}, "backpressure: rejected signal not recorded");

    sink.accept = true;
    eng.on_tick(make_full_book(
        ExchangeID::Kraken, SymbolID::SOLEUR,
        {{10'030'000'000, 2 * QTY_SCALE}},
        {{10'035'000'000, 2 * QTY_SCALE}},
        6'700'000'000)); // 0.1s later -> must emit immediately since cooldown didn't latch
    check_eq(sink.signals.size(), std::size_t{4},
             "backpressure: cooldown did not latch when sink returned false");

    // Symmetric book_staleness_ns: peer tick newer than incoming tick (e.g. multi-threaded ingestion)
    {
        RecordingSink sym_sink;
        engine::EngineConfig sym_cfg{};
        sym_cfg.taker_fee_bps = {};
        sym_cfg.min_net_spread_bps = 10;
        engine::ArbitrageEngine<RecordingSink> sym_eng(sym_sink, sym_cfg);

        sym_eng.on_tick(make_full_book(
            ExchangeID::Kraken, SymbolID::ETHEUR,
            {{2020 * PRICE_SCALE, 2 * QTY_SCALE}},
            {{2021 * PRICE_SCALE, 2 * QTY_SCALE}},
            5'000'000'000));
        sym_eng.on_tick(make_full_book(
            ExchangeID::OKX, SymbolID::ETHEUR,
            {{1999 * PRICE_SCALE, 2 * QTY_SCALE}},
            {{2000 * PRICE_SCALE, 2 * QTY_SCALE}},
            4'200'000'000)); // 800ms earlier than Kraken tick
        check_eq(sym_sink.signals.size(), std::size_t{1}, "symmetric staleness signal emits");
        if (sym_sink.signals.size() == 1) {
            check_eq(sym_sink.signals[0].book_staleness_ns, int64_t{800'000'000},
                     "book_staleness_ns is symmetric |t1 - t2| == 800ms");
        }
    }
}

// 15. Adversarial malformed, crossed, out-of-order ticks & invalid fee config
void test_engine_adversarial_malformed_and_out_of_order_ticks() {
    using namespace domain;
    std::cout << "\n--- Stateful Test 7: Adversarial Malformed & Out-of-Order Ticks ---\n";

    {
        RecordingSink sink;
        engine::EngineConfig cfg{};
        cfg.taker_fee_bps = {};
        cfg.min_net_spread_bps = 10;
        cfg.signal_cooldown_ns = 1'000'000'000;
        engine::ArbitrageEngine<RecordingSink> eng(sink, cfg);

        // Establish valid profitable OKX & Kraken books at t = 2s -> emits #1
        eng.on_tick(make_full_book(
            ExchangeID::OKX, SymbolID::ETHEUR,
            {{1999 * PRICE_SCALE, 2 * QTY_SCALE}},
            {{2000 * PRICE_SCALE, 2 * QTY_SCALE}},
            2'000'000'000));
        eng.on_tick(make_full_book(
            ExchangeID::Kraken, SymbolID::ETHEUR,
            {{2020 * PRICE_SCALE, 2 * QTY_SCALE}},
            {{2021 * PRICE_SCALE, 2 * QTY_SCALE}},
            2'000'000'000));
        check_eq(sink.signals.size(), std::size_t{1}, "valid books emit signal #1");

        // Out-of-order Kraken tick (t = 1s < 2s) with non-arb bid -> ignored, preserves t=2s Kraken book
        eng.on_tick(make_full_book(
            ExchangeID::Kraken, SymbolID::ETHEUR,
            {{1900 * PRICE_SCALE, 2 * QTY_SCALE}},
            {{1901 * PRICE_SCALE, 2 * QTY_SCALE}},
            1'000'000'000));

        // Fresh OKX tick at t = 3.5s (after cooldown) still sees valid Kraken bid 2020 -> emits #2
        eng.on_tick(make_full_book(
            ExchangeID::OKX, SymbolID::ETHEUR,
            {{1999 * PRICE_SCALE, 2 * QTY_SCALE}},
            {{2000 * PRICE_SCALE, 2 * QTY_SCALE}},
            3'500'000'000));
        check_eq(sink.signals.size(), std::size_t{2},
                 "out-of-order tick ignored without overwriting valid book state");

        // Crossed book (bids[0] == asks[0]) invalidates Kraken slot
        eng.on_tick(make_full_book(
            ExchangeID::Kraken, SymbolID::ETHEUR,
            {{2020 * PRICE_SCALE, 2 * QTY_SCALE}},
            {{2020 * PRICE_SCALE, 2 * QTY_SCALE}},
            4'000'000'000));
        eng.on_tick(make_full_book(
            ExchangeID::OKX, SymbolID::ETHEUR,
            {{1999 * PRICE_SCALE, 2 * QTY_SCALE}},
            {{2000 * PRICE_SCALE, 2 * QTY_SCALE}},
            5'000'000'000));
        check_eq(sink.signals.size(), std::size_t{2},
                 "locked/crossed book (bid == ask) invalidates previously valid slot");

        // Re-seed Kraken at t = 5.1s -> emits #3, then test bid > ask crossed book
        eng.on_tick(make_full_book(
            ExchangeID::Kraken, SymbolID::ETHEUR,
            {{2020 * PRICE_SCALE, 2 * QTY_SCALE}},
            {{2021 * PRICE_SCALE, 2 * QTY_SCALE}},
            5'100'000'000));
        check_eq(sink.signals.size(), std::size_t{3}, "re-seeded valid Kraken book emits #3");

        eng.on_tick(make_full_book(
            ExchangeID::Kraken, SymbolID::ETHEUR,
            {{2025 * PRICE_SCALE, 2 * QTY_SCALE}},
            {{2020 * PRICE_SCALE, 2 * QTY_SCALE}},
            6'200'000'000));
        eng.on_tick(make_full_book(
            ExchangeID::OKX, SymbolID::ETHEUR,
            {{1999 * PRICE_SCALE, 2 * QTY_SCALE}},
            {{2000 * PRICE_SCALE, 2 * QTY_SCALE}},
            6'300'000'000));
        check_eq(sink.signals.size(), std::size_t{3},
                 "crossed book (bid > ask) invalidates previously valid slot");

        // Malformed ticks: bid_count == 0, ask_count == 0, ts <= 0, price <= 0, out-of-range IDs
        eng.on_tick(make_full_book(
            ExchangeID::Kraken, SymbolID::ETHEUR,
            {{2020 * PRICE_SCALE, 2 * QTY_SCALE}},
            {{2021 * PRICE_SCALE, 2 * QTY_SCALE}},
            7'000'000'000)); // #4
        check_eq(sink.signals.size(), std::size_t{4}, "re-seeded Kraken emits #4 before malformed checks");

        auto zero_bids = make_full_book(
            ExchangeID::Kraken, SymbolID::ETHEUR, {}, {{2021 * PRICE_SCALE, 2 * QTY_SCALE}}, 7'500'000'000);
        eng.on_tick(zero_bids);
        eng.on_tick(make_full_book(
            ExchangeID::OKX, SymbolID::ETHEUR,
            {{1999 * PRICE_SCALE, 2 * QTY_SCALE}},
            {{2000 * PRICE_SCALE, 2 * QTY_SCALE}},
            8'500'000'000));
        check_eq(sink.signals.size(), std::size_t{4}, "bid_count == 0 invalidates slot");

        // Re-seed then send local_recv_ts_ns == 0 -> invalidates slot
        eng.on_tick(make_full_book(
            ExchangeID::Kraken, SymbolID::ETHEUR,
            {{2020 * PRICE_SCALE, 2 * QTY_SCALE}},
            {{2021 * PRICE_SCALE, 2 * QTY_SCALE}},
            8'600'000'000)); // #5
        eng.on_tick(make_full_book(
            ExchangeID::Kraken, SymbolID::ETHEUR,
            {{2020 * PRICE_SCALE, 2 * QTY_SCALE}},
            {{2021 * PRICE_SCALE, 2 * QTY_SCALE}},
            0));
        eng.on_tick(make_full_book(
            ExchangeID::OKX, SymbolID::ETHEUR,
            {{1999 * PRICE_SCALE, 2 * QTY_SCALE}},
            {{2000 * PRICE_SCALE, 2 * QTY_SCALE}},
            9'700'000'000));
        check_eq(sink.signals.size(), std::size_t{5}, "local_recv_ts_ns == 0 invalidates slot");

        // Out-of-range exchange / symbol IDs safely ignored
        eng.on_tick(make_full_book(
            ExchangeID::Count, SymbolID::ETHEUR,
            {{2020 * PRICE_SCALE, 2 * QTY_SCALE}},
            {{2021 * PRICE_SCALE, 2 * QTY_SCALE}},
            10'000'000'000));
        eng.on_tick(make_full_book(
            ExchangeID::Kraken, SymbolID::Count,
            {{2020 * PRICE_SCALE, 2 * QTY_SCALE}},
            {{2021 * PRICE_SCALE, 2 * QTY_SCALE}},
            10'000'000'000));
        check_eq(sink.signals.size(), std::size_t{5}, "out-of-range exchange/symbol IDs fail closed");

        // Zero L0 bid/ask qty invalidates previously valid slot
        eng.on_tick(make_full_book(
            ExchangeID::Kraken, SymbolID::ETHEUR,
            {{2020 * PRICE_SCALE, 2 * QTY_SCALE}},
            {{2021 * PRICE_SCALE, 2 * QTY_SCALE}},
            11'500'000'000)); // #6
        check_eq(sink.signals.size(), std::size_t{6}, "re-seeded Kraken emits #6 before zero-qty checks");

        eng.on_tick(make_full_book(
            ExchangeID::Kraken, SymbolID::ETHEUR,
            {{2020 * PRICE_SCALE, 0}},
            {{2021 * PRICE_SCALE, 2 * QTY_SCALE}},
            12'000'000'000));
        eng.on_tick(make_full_book(
            ExchangeID::OKX, SymbolID::ETHEUR,
            {{1999 * PRICE_SCALE, 2 * QTY_SCALE}},
            {{2000 * PRICE_SCALE, 2 * QTY_SCALE}},
            13'000'000'000));
        check_eq(sink.signals.size(), std::size_t{6}, "bids[0].qty <= 0 invalidates previously valid slot");

        eng.on_tick(make_full_book(
            ExchangeID::Kraken, SymbolID::ETHEUR,
            {{2020 * PRICE_SCALE, 2 * QTY_SCALE}},
            {{2021 * PRICE_SCALE, 2 * QTY_SCALE}},
            14'000'000'000)); // #7
        check_eq(sink.signals.size(), std::size_t{7}, "re-seeded Kraken emits #7 before zero-ask check");

        eng.on_tick(make_full_book(
            ExchangeID::Kraken, SymbolID::ETHEUR,
            {{2020 * PRICE_SCALE, 2 * QTY_SCALE}},
            {{2021 * PRICE_SCALE, -1}},
            14'500'000'000));
        eng.on_tick(make_full_book(
            ExchangeID::OKX, SymbolID::ETHEUR,
            {{1999 * PRICE_SCALE, 2 * QTY_SCALE}},
            {{2000 * PRICE_SCALE, 2 * QTY_SCALE}},
            15'500'000'000));
        check_eq(sink.signals.size(), std::size_t{7}, "asks[0].qty <= 0 invalidates previously valid slot");
    }

    // Invalid negative taker_fee_bps in EngineConfig fails closed for affected exchange only
    {
        RecordingSink sink;
        engine::EngineConfig cfg{};
        cfg.taker_fee_bps = {};
        cfg.taker_fee_bps[static_cast<std::size_t>(ExchangeID::Kraken)] = -5; // invalid
        cfg.min_net_spread_bps = 10;
        engine::ArbitrageEngine<RecordingSink> eng(sink, cfg);

        eng.on_tick(make_full_book(
            ExchangeID::OKX, SymbolID::ETHEUR,
            {{1999 * PRICE_SCALE, 2 * QTY_SCALE}},
            {{2000 * PRICE_SCALE, 2 * QTY_SCALE}},
            1'000'000'000));
        eng.on_tick(make_full_book(
            ExchangeID::Kraken, SymbolID::ETHEUR,
            {{2050 * PRICE_SCALE, 2 * QTY_SCALE}},
            {{2051 * PRICE_SCALE, 2 * QTY_SCALE}},
            1'100'000'000));
        check_eq(sink.signals.size(), std::size_t{0},
                 "negative taker_fee_bps marks exchange fee invalid and fails closed");

        // Bitvavo (0 bps valid) <-> OKX (0 bps valid) still works
        eng.on_tick(make_full_book(
            ExchangeID::Bitvavo, SymbolID::ETHEUR,
            {{2050 * PRICE_SCALE, 2 * QTY_SCALE}},
            {{2051 * PRICE_SCALE, 2 * QTY_SCALE}},
            1'200'000'000));
        check_eq(sink.signals.size(), std::size_t{1},
                 "valid peer exchange pair (OKX<->Bitvavo) unaffected by invalid Kraken fee");
    }
}

// 16. Cross-symbol isolation
void test_engine_cross_symbol_isolation() {
    using namespace domain;
    std::cout << "\n--- Stateful Test 8: Cross-Symbol Isolation ---\n";

    RecordingSink sink;
    engine::EngineConfig cfg{};
    cfg.taker_fee_bps = {};
    cfg.min_net_spread_bps = 1;
    engine::ArbitrageEngine<RecordingSink> eng(sink, cfg);

    eng.on_tick(make_full_book(
        ExchangeID::OKX, SymbolID::BTCEUR,
        {{99 * PRICE_SCALE, 5 * QTY_SCALE}},
        {{100 * PRICE_SCALE, 5 * QTY_SCALE}},
        1'000'000'000));
    eng.on_tick(make_full_book(
        ExchangeID::Kraken, SymbolID::ETHEUR,
        {{5000 * PRICE_SCALE, 5 * QTY_SCALE}},
        {{5001 * PRICE_SCALE, 5 * QTY_SCALE}},
        1'100'000'000));
    eng.on_tick(make_full_book(
        ExchangeID::Kraken, SymbolID::BTCEUR,
        {{99 * PRICE_SCALE, 5 * QTY_SCALE}},
        {{100 * PRICE_SCALE, 5 * QTY_SCALE}},
        1'200'000'000));
    eng.on_tick(make_full_book(
        ExchangeID::OKX, SymbolID::ETHEUR,
        {{5000 * PRICE_SCALE, 5 * QTY_SCALE}},
        {{5001 * PRICE_SCALE, 5 * QTY_SCALE}},
        1'300'000'000));

    check_eq(sink.signals.size(), std::size_t{0},
             "cross-symbol ticks (BTCEUR vs ETHEUR) never match across symbols");
}

// 17. ConsoleSignalSink formatting & stream state preservation
void test_console_signal_sink_formatting() {
    using namespace domain;
    std::cout << "\n--- Increment 4: ConsoleSignalSink Formatting ---\n";

    std::ostringstream oss;
    adapters::console::ConsoleSignalSink sink(oss);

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

    static_assert(noexcept(sink.on_signal(sig)), "ConsoleSignalSink::on_signal must be noexcept");

    // Mutate stream format state before on_signal and confirm full restoration
    oss << std::hex << std::showbase << std::setfill('0') << std::setprecision(3);
    const auto saved_flags = oss.flags();
    const auto saved_prec  = oss.precision();
    const auto saved_fill  = oss.fill();

    const bool accepted = sink.on_signal(sig);
    check(accepted, "ConsoleSignalSink::on_signal returns true on success");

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
    check(rendered == expected, "ConsoleSignalSink renders exact fixed-point line",
          "got: " + rendered);

    // Stream exception safety: failbit/badbit throwing returns false cleanly instead of terminating
    {
        std::ofstream failing_stream;
        failing_stream.exceptions(std::ios::badbit | std::ios::failbit);
        adapters::console::ConsoleSignalSink failing_sink(failing_stream);
        check(!failing_sink.on_signal(sig),
              "ConsoleSignalSink returns false cleanly when ostream throws");
    }

    // Negative smoke-test signal renders signed net_bps & negative net_profit cleanly
    std::ostringstream neg_oss;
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

    const std::string neg_rendered = neg_oss.str();
    check(neg_rendered.find("gross_bps=-2 net_bps=-2") != std::string::npos &&
              neg_rendered.find("net_profit=-0.20") != std::string::npos,
          "ConsoleSignalSink renders negative smoke-test bps and profit cleanly",
          "got: " + neg_rendered);
}

// 18. Negative --min-spread smoke-test mode
void test_negative_min_spread_smoke_mode() {
    using namespace domain;
    std::cout << "\n--- Increment 5: Negative min_net_spread_bps Smoke Mode ---\n";

    const auto buy_book = make_ask_book(
        ExchangeID::OKX, SymbolID::ETHEUR, {{1000 * PRICE_SCALE, 1 * QTY_SCALE}});
    // -2 bps: 999.80 vs 1000.00 -> (-0.20 * 10000) / 1000 = -2 bps
    const auto sell_book_m2 = make_bid_book(
        ExchangeID::Kraken, SymbolID::ETHEUR, {{99'980'000'000, 1 * QTY_SCALE}});
    // -6 bps: 999.40 vs 1000.00 -> -6 bps
    const auto sell_book_m6 = make_bid_book(
        ExchangeID::Kraken, SymbolID::ETHEUR, {{99'940'000'000, 1 * QTY_SCALE}});

    engine::EngineConfig smoke_cfg{};
    smoke_cfg.taker_fee_bps = {};
    smoke_cfg.min_net_spread_bps = -5;

    const auto sig_m2 = engine::evaluate_pair(buy_book, sell_book_m2, 0, 0, smoke_cfg, 1, 0, 0);
    check(sig_m2.has_value(), "smoke mode (min_net_spread_bps=-5) emits -2 bps signal");
    if (sig_m2) {
        check_eq(sig_m2->net_spread_bps, int32_t{-2}, "smoke mode reports net_spread_bps == -2");
        check_eq(sig_m2->gross_spread_bps, int32_t{-2}, "smoke mode reports gross_spread_bps == -2");
        check_eq(sig_m2->net_profit_quote, int64_t{-20'000'000}, "smoke mode reports negative profit -0.20");
    }

    check(!engine::evaluate_pair(buy_book, sell_book_m6, 0, 0, smoke_cfg, 1, 0, 0).has_value(),
          "smoke mode (min_net_spread_bps=-5) still rejects -6 bps spread");

    engine::EngineConfig strict_cfg{};
    strict_cfg.taker_fee_bps = {};
    strict_cfg.min_net_spread_bps = 0;
    check(!engine::evaluate_pair(buy_book, sell_book_m2, 0, 0, strict_cfg, 1, 0, 0).has_value(),
          "strict mode (min_net_spread_bps=0) rejects -2 bps spread");
}

// 19. ExchangeRecoveryState per-symbol quarantine & stream-wide reconnect
void test_exchange_recovery_state() {
    using namespace adapters::network;
    using namespace domain;
    using Clock = std::chrono::steady_clock;
    std::cout << "\n--- Extracted Component: ExchangeRecoveryState ---\n";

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

// 20. app::parse_cli & print_startup_banner
void test_cli_parsing() {
    using namespace app;
    std::cout << "\n--- Extracted Component: CLI Parsing ---\n";

    // --help / -h
    {
        engine::EngineConfig cfg{};
        std::ostringstream out;
        std::ostringstream err;
        const char* argv[] = {"bot", "--help"};
        check(parse_cli(2, argv, cfg, out, err) == CliAction::ExitOk, "--help returns ExitOk");
        check(out.str().find("--zero-fees") != std::string::npos &&
                  out.str().find("--min-spread") != std::string::npos,
              "--help prints usage options");
        check(err.str().empty(), "--help writes nothing to stderr");
    }
    {
        engine::EngineConfig cfg{};
        std::ostringstream out;
        std::ostringstream err;
        const char* argv[] = {"bot", "-h"};
        check(parse_cli(2, argv, cfg, out, err) == CliAction::ExitOk, "-h returns ExitOk");
    }

    // Valid flags combination
    {
        engine::EngineConfig cfg{};
        std::ostringstream out;
        std::ostringstream err;
        const char* argv[] = {
            "bot", "--zero-fees", "--min-spread", "-5",
            "--min-notional", "25", "--max-notional", "500", "--cooldown-ms", "750"
        };
        check(parse_cli(10, argv, cfg, out, err) == CliAction::Run, "valid CLI flags return Run");
        for (const int64_t fee : cfg.taker_fee_bps) {
            check_eq(fee, int64_t{0}, "--zero-fees sets taker_fee_bps to 0");
        }
        check_eq(cfg.min_net_spread_bps, int64_t{-5}, "--min-spread -5 sets -5");
        check_eq(cfg.min_notional_quote, int64_t{25} * domain::PRICE_SCALE, "--min-notional 25");
        check_eq(cfg.max_notional_quote, int64_t{500} * domain::PRICE_SCALE, "--max-notional 500");
        check_eq(cfg.signal_cooldown_ns, int64_t{750'000'000}, "--cooldown-ms 750");

        std::ostringstream banner;
        print_startup_banner(banner, cfg);
        check(banner.str().find("fees=(OKX:0bps, Kraken:0bps) min_spread=-5bps min_notional=25 max_notional=500") !=
                  std::string::npos,
              "print_startup_banner formats capped config");

        engine::EngineConfig default_cfg{};
        std::ostringstream default_banner;
        print_startup_banner(default_banner, default_cfg);
        check(default_banner.str().find("max_notional=uncapped") != std::string::npos,
              "print_startup_banner formats uncapped max_notional");
    }

    // Invalid flags return ExitError
    auto expect_error = [](std::initializer_list<const char*> args, const char* label) {
        std::vector<const char*> vec(args);
        engine::EngineConfig cfg{};
        std::ostringstream out;
        std::ostringstream err;
        const auto res = parse_cli(static_cast<int>(vec.size()), vec.data(), cfg, out, err);
        check(res == CliAction::ExitError && !err.str().empty(), label);
    };

    expect_error({"bot", "--bogus"}, "unknown flag returns ExitError");
    expect_error({"bot", "--min-spread"}, "missing --min-spread arg returns ExitError");
    expect_error({"bot", "--min-spread", "abc"}, "non-integer --min-spread returns ExitError");
    expect_error({"bot", "--min-notional", "-1"}, "negative --min-notional returns ExitError");
    expect_error({"bot", "--max-notional", "-1"}, "negative --max-notional returns ExitError");
    expect_error({"bot", "--cooldown-ms", "-1"}, "negative --cooldown-ms returns ExitError");
    expect_error({"bot", "--min-notional", "999999999999"}, "overflowing --min-notional returns ExitError");
    expect_error({"bot", "--min-notional", "100", "--max-notional", "50"},
                 "max_notional < min_notional returns ExitError");
}

} // namespace

int main() {
    test_engine_config_defaults();
    test_single_level_exact();
    test_multi_level_uneven_walk();
    test_fee_wipes_out_spread_and_guards();
    test_marginal_spread_dilution_protection();
    test_dust_and_min_profit_filtering();
    test_max_notional_clipping();
    test_btc_scale_precision();
    test_adversarial_overflow_fail_closed();

    test_engine_bidirectional_detection();
    test_engine_invalidate_symbol();
    test_engine_invalidate_exchange();
    test_engine_quiet_symbol_liveness_vs_dead_exchange();
    test_engine_optional_symbol_staleness_and_ts_skew();
    test_engine_cooldown_reemit_and_antiflicker();
    test_engine_adversarial_malformed_and_out_of_order_ticks();
    test_engine_cross_symbol_isolation();

    test_console_signal_sink_formatting();
    test_negative_min_spread_smoke_mode();
    test_exchange_recovery_state();
    test_cli_parsing();

    std::cout << "\n========================================\n"
              << "Engine tests summary: " << g_passed << " passed, " << g_failed << " failed\n"
              << "========================================\n";
    return (g_failed == 0) ? 0 : 1;
}
