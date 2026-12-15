#pragma once

#include "adapters/console/signal_printer.hpp"
#include "adapters/exchanges/kraken_parser.hpp"
#include "adapters/exchanges/okx_parser.hpp"
#include "adapters/exchanges/symbol_map.hpp"
#include "adapters/network/stream_recovery.hpp"
#include "adapters/network/ws_client.hpp"
#include "app/cli.hpp"
#include "domain/ports.hpp"
#include "domain/types.hpp"
#include "engine/arbitrage_engine.hpp"
#include "engine/config.hpp"

#include <boost/asio/io_context.hpp>
#include <boost/asio/signal_set.hpp>
#include <boost/asio/ssl/context.hpp>
#include <boost/asio/steady_timer.hpp>

#include <chrono>
#include <csignal>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <memory>
#include <string_view>

namespace app {

    class ArbitrageApp {
    public:
        static constexpr std::size_t KRAKEN_BOOK_DEPTH = 100;
        static_assert(KRAKEN_BOOK_DEPTH >= domain::BOOK_DEPTH &&
                      KRAKEN_BOOK_DEPTH <= adapters::exchanges::KrakenBookParser::MAX_TRACKED_LEVELS,
                      "KRAKEN_BOOK_DEPTH must cover domain::BOOK_DEPTH and fit MAX_TRACKED_LEVELS");

        explicit ArbitrageApp(const engine::EngineConfig& config)
            : config_(config)
            , ctx_(boost::asio::ssl::context::tls_client)
            , signal_sink_(std::cout)
            , arb_engine_(signal_sink_, config_)
            , okx_parser_([this](domain::SymbolID sym) {
                handle_symbol_invalidation(
                    domain::ExchangeID::OKX, sym, okx_recovery_, okx_client_weak_,
                    [](domain::SymbolID s) {
                        return adapters::exchanges::build_okx_unsubscribe_json(s);
                    },
                    [](domain::SymbolID s) {
                        return adapters::exchanges::build_okx_subscribe_json(s);
                    },
                    "stream-wide OKX book invalidation");
            })
            , kraken_parser_(
                [this](domain::SymbolID sym) {
                    handle_symbol_invalidation(
                        domain::ExchangeID::Kraken, sym, kraken_recovery_, kraken_client_weak_,
                        [](domain::SymbolID s) {
                            return adapters::exchanges::build_kraken_unsubscribe_json(s, KRAKEN_BOOK_DEPTH);
                        },
                        [](domain::SymbolID s) {
                            return adapters::exchanges::build_kraken_subscribe_json(s, KRAKEN_BOOK_DEPTH);
                        },
                        "stream-wide Kraken book invalidation");
                },
                KRAKEN_BOOK_DEPTH)
            , signals_(ioc_, SIGINT, SIGTERM)
            , quarantine_timer_(ioc_) {
            static_assert(domain::MarketDataConsumer<decltype(arb_engine_)>);

            ctx_.set_options(
                boost::asio::ssl::context::default_workarounds |
                boost::asio::ssl::context::no_sslv2 |
                boost::asio::ssl::context::no_sslv3 |
                boost::asio::ssl::context::no_tlsv1 |
                boost::asio::ssl::context::no_tlsv1_1);
            ctx_.set_default_verify_paths();
            ctx_.set_verify_mode(boost::asio::ssl::verify_peer);

            okx_client_ = std::make_shared<adapters::network::WsClient>(
                ioc_, ctx_,
                [this](std::string_view raw_json, int64_t recv_ts_ns) {
                    if (const auto tick = okx_parser_.parse(raw_json, recv_ts_ns)) {
                        if (!okx_recovery_.is_quarantined(tick->symbol)) {
                            okx_recovery_.on_valid_tick(tick->symbol);
                            arb_engine_.on_tick(*tick);
                        }
                    }
                },
                [this]() {
                    okx_parser_.reset();
                    okx_recovery_.reset_all();
                    arb_engine_.invalidate_exchange(domain::ExchangeID::OKX);
                    std::cerr << "[main] OKX disconnected, local book invalidated\n";
                },
                [](std::string_view msg) noexcept { return msg == "pong"; });
            okx_client_weak_ = okx_client_;
            okx_client_->set_intervals(std::chrono::seconds{15}, std::chrono::seconds{25});

            kraken_client_ = std::make_shared<adapters::network::WsClient>(
                ioc_, ctx_,
                [this](std::string_view raw_json, int64_t recv_ts_ns) {
                    if (const auto tick = kraken_parser_.parse(raw_json, recv_ts_ns)) {
                        if (!kraken_recovery_.is_quarantined(tick->symbol)) {
                            kraken_recovery_.on_valid_tick(tick->symbol);
                            arb_engine_.on_tick(*tick);
                        }
                    }
                },
                [this]() {
                    kraken_parser_.reset();
                    kraken_recovery_.reset_all();
                    arb_engine_.invalidate_exchange(domain::ExchangeID::Kraken);
                    std::cerr << "[main] Kraken disconnected, local book invalidated\n";
                },
                [](std::string_view msg) noexcept {
                    return msg.size() < 256 &&
                           (msg.find("\"method\":\"pong\"") != std::string_view::npos ||
                            msg.find("\"channel\":\"heartbeat\"") != std::string_view::npos);
                });
            kraken_client_weak_ = kraken_client_;
            kraken_client_->set_intervals(std::chrono::seconds{10}, std::chrono::seconds{20});
        }

        ArbitrageApp(const ArbitrageApp&) = delete;
        ArbitrageApp& operator=(const ArbitrageApp&) = delete;
        ArbitrageApp(ArbitrageApp&&) = delete;
        ArbitrageApp& operator=(ArbitrageApp&&) = delete;
        ~ArbitrageApp() = default;

        int run() {
            signals_.async_wait([this](const boost::system::error_code& ec, int sig) {
                if (!ec) {
                    std::cout << "\n[main] signal " << sig << " received, shutting down...\n";
                    ioc_.stop();
                }
            });

            schedule_quarantine_sweep();

            okx_client_->run(
                "ws.okx.com", "8443", "/ws/v5/public",
                adapters::exchanges::build_okx_subscribe_json("books"),
                "ping");

            kraken_client_->run(
                "ws.kraken.com", "443", "/v2",
                adapters::exchanges::build_kraken_subscribe_json(KRAKEN_BOOK_DEPTH),
                R"({"method":"ping"})");

            print_startup_banner(std::cout, config_);
            std::cout << "connecting to OKX and Kraken...\n";
            ioc_.run();
            return 0;
        }

    private:
        template <typename UnsubscribeFn, typename SubscribeFn>
        void handle_symbol_invalidation(
            domain::ExchangeID exchange,
            domain::SymbolID sym,
            adapters::network::ExchangeRecoveryState& recovery,
            const std::weak_ptr<adapters::network::WsClient>& client_weak,
            UnsubscribeFn&& unsubscribe_fn,
            SubscribeFn&& subscribe_fn,
            const char* reconnect_reason) {
            arb_engine_.invalidate_symbol(exchange, sym);
            auto client = client_weak.lock();
            if (!client) return;

            const auto action = recovery.on_invalidation(
                exchange, sym, std::chrono::steady_clock::now());
            switch (action) {
                case adapters::network::RecoveryAction::None:
                    break;
                case adapters::network::RecoveryAction::Resubscribe:
                    client->send_text(unsubscribe_fn(sym));
                    client->send_text(subscribe_fn(sym));
                    break;
                case adapters::network::RecoveryAction::Quarantine:
                    client->send_text(unsubscribe_fn(sym));
                    break;
                case adapters::network::RecoveryAction::ForceReconnect:
                    client->reconnect(reconnect_reason);
                    break;
            }
        }

        void schedule_quarantine_sweep() {
            quarantine_timer_.expires_after(adapters::network::QUARANTINE_SWEEP_INTERVAL);
            quarantine_timer_.async_wait([this](const boost::system::error_code& ec) {
                if (ec) return;

                const auto now = std::chrono::steady_clock::now();
                if (auto okx_client = okx_client_weak_.lock()) {
                    for (std::size_t i = 0; i < domain::SYMBOL_COUNT; ++i) {
                        const auto sym = static_cast<domain::SymbolID>(i);
                        if (okx_recovery_.try_release_quarantine(sym, now)) {
                            std::cerr << "[main] Quarantine expired for "
                                      << domain::symbol_to_string(sym)
                                      << " on OKX, attempting resubscribe...\n";
                            okx_client->send_text(
                                adapters::exchanges::build_okx_subscribe_json(sym));
                        }
                    }
                }

                if (auto kraken_client = kraken_client_weak_.lock()) {
                    for (std::size_t i = 0; i < domain::SYMBOL_COUNT; ++i) {
                        const auto sym = static_cast<domain::SymbolID>(i);
                        if (kraken_recovery_.try_release_quarantine(sym, now)) {
                            std::cerr << "[main] Quarantine expired for "
                                      << domain::symbol_to_string(sym)
                                      << " on Kraken, attempting resubscribe...\n";
                            kraken_client->send_text(
                                adapters::exchanges::build_kraken_subscribe_json(
                                    sym, KRAKEN_BOOK_DEPTH));
                        }
                    }
                }

                schedule_quarantine_sweep();
            });
        }

        // Strict declaration order: dependencies are declared BEFORE io_context and clients
        // so io_context, timers, and WsClients are destroyed first in reverse order.
        engine::EngineConfig config_;
        boost::asio::ssl::context ctx_;
        adapters::console::ConsoleSignalSink signal_sink_;
        engine::ArbitrageEngine<adapters::console::ConsoleSignalSink> arb_engine_;

        adapters::network::ExchangeRecoveryState okx_recovery_;
        std::weak_ptr<adapters::network::WsClient> okx_client_weak_;
        adapters::exchanges::OkxBookParser okx_parser_;

        adapters::network::ExchangeRecoveryState kraken_recovery_;
        std::weak_ptr<adapters::network::WsClient> kraken_client_weak_;
        adapters::exchanges::KrakenBookParser kraken_parser_;

        boost::asio::io_context ioc_;
        boost::asio::signal_set signals_;
        boost::asio::steady_timer quarantine_timer_;
        std::shared_ptr<adapters::network::WsClient> okx_client_;
        std::shared_ptr<adapters::network::WsClient> kraken_client_;
    };

} // namespace app
