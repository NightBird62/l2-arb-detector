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

#include <algorithm>
#include <chrono>
#include <csignal>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <memory>
#include <ostream>
#include <simdjson.h>
#include <string>
#include <string_view>
#include <utility>

namespace app {

    struct EndpointConfig {
        std::string host;
        std::string port;
        std::string target;
    };

    struct ArbitrageAppOptions {
        EndpointConfig okx_endpoint{"ws.okx.com", "443", "/ws/v5/public"};
        EndpointConfig kraken_endpoint{"ws.kraken.com", "443", "/v2"};
        std::chrono::seconds okx_ping_interval{15};
        std::chrono::seconds okx_watchdog_timeout{25};
        std::chrono::seconds kraken_ping_interval{10};
        std::chrono::seconds kraken_watchdog_timeout{20};
        std::chrono::milliseconds close_timeout{std::chrono::seconds{2}};
        std::chrono::milliseconds quarantine_duration{
            adapters::network::SYMBOL_QUARANTINE_DURATION};
        std::chrono::milliseconds quarantine_sweep_interval{
            adapters::network::QUARANTINE_SWEEP_INTERVAL};
        bool verify_peer_tls{true};
        std::ostream* signal_out{&std::cout};
    };

    class ArbitrageApp {
    public:
        static constexpr std::size_t KRAKEN_BOOK_DEPTH = 100;
        static_assert(KRAKEN_BOOK_DEPTH >= domain::BOOK_DEPTH &&
                      KRAKEN_BOOK_DEPTH <= adapters::exchanges::KrakenBookParser::MAX_TRACKED_LEVELS,
                      "KRAKEN_BOOK_DEPTH must cover domain::BOOK_DEPTH and fit MAX_TRACKED_LEVELS");

        explicit ArbitrageApp(const engine::EngineConfig& config,
                              ArbitrageAppOptions options = {})
            : config_(config)
            , options_(std::move(options))
            , ctx_(boost::asio::ssl::context::tls_client)
            , signal_sink_(options_.signal_out != nullptr ? *options_.signal_out : std::cout)
            , arb_engine_(signal_sink_, config_)
            , okx_recovery_(std::cerr, options_.quarantine_duration)
            , okx_parser_(
                [this](domain::SymbolID sym) {
                    handle_symbol_invalidation(
                        domain::ExchangeID::OKX, sym, okx_recovery_, okx_client_weak_,
                        [](domain::SymbolID s) {
                            return adapters::exchanges::build_okx_unsubscribe_json(s);
                        },
                        [](domain::SymbolID s) {
                            return adapters::exchanges::build_okx_subscribe_json(s);
                        },
                        "stream-wide OKX book invalidation");
                },
                [this](int64_t recv_ts_ns) {
                    arb_engine_.on_exchange_activity(domain::ExchangeID::OKX, recv_ts_ns);
                })
            , kraken_recovery_(std::cerr, options_.quarantine_duration)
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
                KRAKEN_BOOK_DEPTH,
                [this](int64_t recv_ts_ns) {
                    arb_engine_.on_exchange_activity(domain::ExchangeID::Kraken, recv_ts_ns);
                })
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
            ctx_.set_verify_mode(options_.verify_peer_tls
                                     ? boost::asio::ssl::verify_peer
                                     : boost::asio::ssl::verify_none);

            okx_client_ = std::make_shared<adapters::network::WsClient>(
                ioc_, ctx_,
                [this](simdjson::padded_string_view raw_json, int64_t recv_ts_ns) {
                    if (const auto view = okx_parser_.parse_view(raw_json, recv_ts_ns)) {
                        if (!okx_recovery_.is_quarantined(view->symbol)) {
                            okx_recovery_.on_valid_tick(view->symbol);
                            arb_engine_.on_tick(*view);
                        }
                    }
                },
                [this]() {
                    okx_parser_.reset();
                    okx_recovery_.reset_all();
                    arb_engine_.invalidate_exchange(domain::ExchangeID::OKX);
                    std::cerr << "[main] OKX disconnected, local book invalidated\n";
                },
                [](std::string_view msg) noexcept { return msg == "pong"; },
                [this](int64_t recv_ts_ns) {
                    arb_engine_.on_exchange_activity(domain::ExchangeID::OKX, recv_ts_ns);
                });
            okx_client_weak_ = okx_client_;
            okx_client_->set_intervals(options_.okx_ping_interval, options_.okx_watchdog_timeout);
            okx_client_->set_close_timeout(options_.close_timeout);

            // Route all Kraken text frames through KrakenBookParser (whitespace-agnostic JSON
            // handling for heartbeats and pong responses, keeping on_exchange_activity intact).
            kraken_client_ = std::make_shared<adapters::network::WsClient>(
                ioc_, ctx_,
                [this](simdjson::padded_string_view raw_json, int64_t recv_ts_ns) {
                    if (const auto view = kraken_parser_.parse_view(raw_json, recv_ts_ns)) {
                        if (!kraken_recovery_.is_quarantined(view->symbol)) {
                            kraken_recovery_.on_valid_tick(view->symbol);
                            arb_engine_.on_tick(*view);
                            if (view->bids.empty() || view->asks.empty()) {
                                arb_engine_.on_exchange_activity(
                                    domain::ExchangeID::Kraken, recv_ts_ns);
                            }
                        }
                    }
                },
                [this]() {
                    kraken_parser_.reset();
                    kraken_recovery_.reset_all();
                    arb_engine_.invalidate_exchange(domain::ExchangeID::Kraken);
                    std::cerr << "[main] Kraken disconnected, local book invalidated\n";
                },
                adapters::network::WsClient::PongMatcher{},
                [this](int64_t recv_ts_ns) {
                    arb_engine_.on_exchange_activity(domain::ExchangeID::Kraken, recv_ts_ns);
                });
            kraken_client_weak_ = kraken_client_;
            kraken_client_->set_intervals(options_.kraken_ping_interval, options_.kraken_watchdog_timeout);
            kraken_client_->set_close_timeout(options_.close_timeout);
        }

        ArbitrageApp(const ArbitrageApp&) = delete;
        ArbitrageApp& operator=(const ArbitrageApp&) = delete;
        ArbitrageApp(ArbitrageApp&&) = delete;
        ArbitrageApp& operator=(ArbitrageApp&&) = delete;
        ~ArbitrageApp() = default;

        [[nodiscard]] boost::asio::io_context& io_context() noexcept {
            return ioc_;
        }

        void set_endpoints(EndpointConfig okx_endpoint, EndpointConfig kraken_endpoint) {
            options_.okx_endpoint = std::move(okx_endpoint);
            options_.kraken_endpoint = std::move(kraken_endpoint);
        }

        void request_shutdown() {
            if (shutting_down_) return;
            shutting_down_ = true;
            boost::system::error_code cancel_ec;
            static_cast<void>(signals_.cancel(cancel_ec));
            quarantine_timer_.cancel();
            if (okx_client_) okx_client_->close();
            if (kraken_client_) kraken_client_->close();
        }

        int run() {
            signals_.async_wait([this](const boost::system::error_code& ec, int sig) {
                if (!ec) {
                    std::cout << "\n[main] signal " << sig << " received, shutting down...\n"
                              << std::flush;
                    request_shutdown();
                }
            });

            schedule_quarantine_sweep();

            okx_client_->run(
                options_.okx_endpoint.host,
                options_.okx_endpoint.port,
                options_.okx_endpoint.target,
                adapters::exchanges::build_okx_subscribe_json("books"),
                "ping");

            kraken_client_->run(
                options_.kraken_endpoint.host,
                options_.kraken_endpoint.port,
                options_.kraken_endpoint.target,
                adapters::exchanges::build_kraken_subscribe_json(KRAKEN_BOOK_DEPTH),
                R"({"method":"ping"})");

            print_startup_banner(std::cout, config_);
            std::cout << "connecting to OKX and Kraken...\n" << std::flush;
            ioc_.run();
            signal_sink_.stop();
            log_parser_stats("okx parser", okx_parser_.stats());
            log_parser_stats("kraken parser", kraken_parser_.stats());
            std::cout.flush();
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
            if (shutting_down_) return;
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

        template <typename SubscribeFn>
        static void sweep_exchange_quarantine(
            const char* exchange_label,
            adapters::network::ExchangeRecoveryState& recovery,
            const std::weak_ptr<adapters::network::WsClient>& client_weak,
            std::chrono::steady_clock::time_point now,
            SubscribeFn&& subscribe_fn) {
            auto client = client_weak.lock();
            if (!client) return;
            for (std::size_t i = 0; i < domain::SYMBOL_COUNT; ++i) {
                const auto sym = static_cast<domain::SymbolID>(i);
                if (recovery.try_release_quarantine(sym, now)) {
                    std::cerr << "[main] Quarantine expired for "
                              << domain::symbol_to_string(sym)
                              << " on " << exchange_label << ", attempting resubscribe...\n";
                    client->send_text(subscribe_fn(sym));
                }
            }
        }

        void schedule_quarantine_sweep() {
            if (shutting_down_) return;
            quarantine_timer_.expires_after(
                std::max(options_.quarantine_sweep_interval, std::chrono::milliseconds{1}));
            quarantine_timer_.async_wait([this](const boost::system::error_code& ec) {
                if (ec || shutting_down_) return;

                const auto now = std::chrono::steady_clock::now();
                sweep_exchange_quarantine(
                    "OKX", okx_recovery_, okx_client_weak_, now,
                    [](domain::SymbolID sym) {
                        return adapters::exchanges::build_okx_subscribe_json(sym);
                    });
                sweep_exchange_quarantine(
                    "Kraken", kraken_recovery_, kraken_client_weak_, now,
                    [](domain::SymbolID sym) {
                        return adapters::exchanges::build_kraken_subscribe_json(
                            sym, KRAKEN_BOOK_DEPTH);
                    });

                signal_sink_.flush();
                schedule_quarantine_sweep();
            });
        }

        static void log_parser_stats(const char* label,
                                     const adapters::exchanges::ParserStats& st) {
            if (st.parse_errors == 0 && st.sequence_gaps == 0 &&
                st.checksum_mismatches == 0 && st.integrity_errors == 0 &&
                st.exchange_errors == 0) {
                return;
            }
            std::cerr << '[' << label << " stats] parse_errors=" << st.parse_errors
                      << " seq_gaps=" << st.sequence_gaps
                      << " crc_mismatches=" << st.checksum_mismatches
                      << " integrity_errors=" << st.integrity_errors
                      << " exchange_errors=" << st.exchange_errors
                      << " deep_skipped=" << st.deep_updates_skipped << '\n';
        }

        // Strict declaration order: dependencies are declared BEFORE io_context and clients
        // so io_context, timers, and WsClients are destroyed first in reverse order.
        engine::EngineConfig config_;
        ArbitrageAppOptions options_;
        boost::asio::ssl::context ctx_;
        adapters::console::ConsoleSignalSink signal_sink_;
        engine::ArbitrageEngine<adapters::console::ConsoleSignalSink> arb_engine_;

        adapters::network::ExchangeRecoveryState okx_recovery_;
        std::weak_ptr<adapters::network::WsClient> okx_client_weak_;
        adapters::exchanges::OkxBookParser okx_parser_;

        adapters::network::ExchangeRecoveryState kraken_recovery_;
        std::weak_ptr<adapters::network::WsClient> kraken_client_weak_;
        adapters::exchanges::KrakenBookParser kraken_parser_;

        bool shutting_down_{false};
        boost::asio::io_context ioc_{1};
        boost::asio::signal_set signals_;
        boost::asio::steady_timer quarantine_timer_;
        std::shared_ptr<adapters::network::WsClient> okx_client_;
        std::shared_ptr<adapters::network::WsClient> kraken_client_;
    };

} // namespace app
