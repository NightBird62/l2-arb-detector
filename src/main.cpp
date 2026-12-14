#include "adapters/console/tick_printer.hpp"
#include "adapters/exchanges/kraken_parser.hpp"
#include "adapters/exchanges/okx_parser.hpp"
#include "adapters/exchanges/symbol_map.hpp"
#include "adapters/network/ws_client.hpp"
#include "domain/ports.hpp"
#include <array>
#include <boost/asio/io_context.hpp>
#include <boost/asio/signal_set.hpp>
#include <boost/asio/ssl/context.hpp>
#include <chrono>
#include <csignal>
#include <cstddef>
#include <exception>
#include <iostream>
#include <memory>
#include <string>
#include <string_view>

namespace net = boost::asio;
namespace ssl = boost::asio::ssl;

namespace {

    constexpr std::size_t SYMBOL_COUNT = domain::SYMBOL_COUNT;
    constexpr std::chrono::seconds OKX_RESYNC_COOLDOWN{3};
    constexpr std::chrono::seconds KRAKEN_RESYNC_COOLDOWN{3};

    struct ResyncCooldown {
        std::chrono::steady_clock::time_point last_resync{};
        bool has_resynced{false};
    };

    [[nodiscard]] std::shared_ptr<adapters::network::WsClient> try_schedule_resync(
        domain::ExchangeID exchange,
        domain::SymbolID sym,
        const std::weak_ptr<adapters::network::WsClient>& client_weak,
        std::array<ResyncCooldown, SYMBOL_COUNT>& resync_state,
        std::chrono::seconds cooldown_window,
        const char* reconnect_reason) {
        auto client = client_weak.lock();
        const auto idx = static_cast<std::size_t>(sym);
        if (!client || idx >= resync_state.size()) return nullptr;

        const std::string_view ex_name = adapters::console::to_string(exchange);
        const std::string_view sym_name = adapters::console::to_string(sym);
        const auto now = std::chrono::steady_clock::now();
        auto& cooldown = resync_state[idx];
        if (cooldown.has_resynced && (now - cooldown.last_resync) < cooldown_window) {
            std::cerr << "[main] " << ex_name << " book invalidated repeatedly for " << sym_name
                      << " within " << cooldown_window.count()
                      << "s cooldown, forcing reconnect...\n";
            resync_state.fill({});
            client->reconnect(reconnect_reason);
            return nullptr;
        }

        cooldown = {now, true};
        std::cerr << "[main] " << ex_name << " book invalidated for " << sym_name
                  << ", requesting fresh snapshot...\n";
        return client;
    }

    // Placeholder consumer until the arbitrage engine is plugged in
    class ConsoleMarketDataConsumer {
    public:
        void on_tick(const domain::OrderBookTick& tick) const {
            adapters::console::print_tick(tick);
        }

        void invalidate_exchange(domain::ExchangeID exchange) const {
            std::cerr << "[engine] invalidated all books for "
                      << adapters::console::to_string(exchange) << '\n';
        }

        void invalidate_symbol(domain::ExchangeID exchange, domain::SymbolID symbol) const {
            std::cerr << "[engine] invalidated book for "
                      << adapters::console::to_string(exchange) << " | "
                      << adapters::console::to_string(symbol) << '\n';
        }
    };

    static_assert(domain::MarketDataConsumer<ConsoleMarketDataConsumer>);

} // namespace

int main() {
    try {
        // Declare SSL context, consumer/engine, parsers, and resync state BEFORE io_context
        // so io_context (and all pending async handlers referencing them) is destroyed first.
        ssl::context ctx{ssl::context::tls_client};
        ctx.set_options(
            ssl::context::default_workarounds | ssl::context::no_sslv2 |
            ssl::context::no_sslv3 | ssl::context::no_tlsv1 | ssl::context::no_tlsv1_1);
        ctx.set_default_verify_paths();
        ctx.set_verify_mode(ssl::verify_peer);

        ConsoleMarketDataConsumer consumer;
        std::array<ResyncCooldown, SYMBOL_COUNT> okx_resync_state{};
        std::weak_ptr<adapters::network::WsClient> okx_client_weak;

        adapters::exchanges::OkxBookParser okx_parser(
            [&consumer, &okx_resync_state, &okx_client_weak](domain::SymbolID sym) {
                consumer.invalidate_symbol(domain::ExchangeID::OKX, sym);
                if (auto client = try_schedule_resync(
                        domain::ExchangeID::OKX, sym, okx_client_weak, okx_resync_state,
                        OKX_RESYNC_COOLDOWN, "repeated OKX book invalidation")) {
                    client->send_text(adapters::exchanges::build_okx_unsubscribe_json(sym));
                    client->send_text(adapters::exchanges::build_okx_subscribe_json(sym));
                }
            });

        constexpr std::size_t KRAKEN_BOOK_DEPTH = 100;
        static_assert(KRAKEN_BOOK_DEPTH >= domain::BOOK_DEPTH &&
                      KRAKEN_BOOK_DEPTH <= adapters::exchanges::KrakenBookParser::MAX_TRACKED_LEVELS,
                      "KRAKEN_BOOK_DEPTH must cover domain::BOOK_DEPTH and fit MAX_TRACKED_LEVELS");
        std::array<ResyncCooldown, SYMBOL_COUNT> kraken_resync_state{};
        std::weak_ptr<adapters::network::WsClient> kraken_client_weak;

        adapters::exchanges::KrakenBookParser kraken_parser(
            [&consumer, &kraken_resync_state, &kraken_client_weak](domain::SymbolID sym) {
                consumer.invalidate_symbol(domain::ExchangeID::Kraken, sym);
                if (auto client = try_schedule_resync(
                        domain::ExchangeID::Kraken, sym, kraken_client_weak, kraken_resync_state,
                        KRAKEN_RESYNC_COOLDOWN, "repeated Kraken book invalidation")) {
                    client->send_text(
                        adapters::exchanges::build_kraken_unsubscribe_json(sym, KRAKEN_BOOK_DEPTH));
                    client->send_text(
                        adapters::exchanges::build_kraken_subscribe_json(sym, KRAKEN_BOOK_DEPTH));
                }
            },
            KRAKEN_BOOK_DEPTH);

        net::io_context ioc;
        net::signal_set signals(ioc, SIGINT, SIGTERM);
        signals.async_wait([&ioc](const boost::system::error_code& ec, int sig) {
            if (!ec) {
                std::cout << "\n[main] signal " << sig << " received, shutting down...\n";
                ioc.stop();
            }
        });

        auto okx_client = std::make_shared<adapters::network::WsClient>(
            ioc, ctx,
            [&okx_parser, &consumer](std::string_view raw_json, int64_t recv_ts_ns) {
                if (const auto tick = okx_parser.parse(raw_json, recv_ts_ns)) consumer.on_tick(*tick);
            },
            [&okx_parser, &okx_resync_state, &consumer]() {
                okx_parser.reset();
                okx_resync_state.fill({});
                consumer.invalidate_exchange(domain::ExchangeID::OKX);
                std::cerr << "[main] OKX disconnected, local book invalidated\n";
            },
            [](std::string_view msg) noexcept { return msg == "pong"; });
        okx_client_weak = okx_client;

        okx_client->set_intervals(std::chrono::seconds{15}, std::chrono::seconds{25});
        okx_client->run(
            "ws.okx.com", "8443", "/ws/v5/public",
            adapters::exchanges::build_okx_subscribe_json("books"),
            "ping");

        auto kraken_client = std::make_shared<adapters::network::WsClient>(
            ioc, ctx,
            [&kraken_parser, &consumer](std::string_view raw_json, int64_t recv_ts_ns) {
                if (const auto tick = kraken_parser.parse(raw_json, recv_ts_ns)) consumer.on_tick(*tick);
            },
            [&kraken_parser, &kraken_resync_state, &consumer]() {
                kraken_parser.reset();
                kraken_resync_state.fill({});
                consumer.invalidate_exchange(domain::ExchangeID::Kraken);
                std::cerr << "[main] Kraken disconnected, local book invalidated\n";
            },
            [](std::string_view msg) noexcept {
                return msg.find("\"method\":\"pong\"") != std::string_view::npos ||
                       msg.find("\"channel\":\"heartbeat\"") != std::string_view::npos;
            });
        kraken_client_weak = kraken_client;

        kraken_client->set_intervals(std::chrono::seconds{10}, std::chrono::seconds{20});
        kraken_client->run(
            "ws.kraken.com", "443", "/v2",
            adapters::exchanges::build_kraken_subscribe_json(KRAKEN_BOOK_DEPTH),
            R"({"method":"ping"})");

        std::cout << "connecting to OKX and Kraken...\n";
        ioc.run();
    } catch (const std::exception& ex) {
        std::cerr << "[fatal] " << ex.what() << '\n';
        return 1;
    }
    return 0;
}
