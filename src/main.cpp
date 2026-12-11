#include "adapters/console/tick_printer.hpp"
#include "adapters/exchanges/okx_parser.hpp"
#include "adapters/network/ws_client.hpp"
#include <boost/asio/io_context.hpp>
#include <boost/asio/signal_set.hpp>
#include <boost/asio/ssl/context.hpp>
#include <csignal>
#include <exception>
#include <iostream>
#include <memory>
#include <string>
#include <string_view>

namespace net = boost::asio;
namespace ssl = boost::asio::ssl;

int main() {
    try {
        // Declared before io_context so they outlive pending completion handlers during teardown
        ssl::context ctx{ssl::context::tls_client};
        ctx.set_options(
            ssl::context::default_workarounds |
            ssl::context::no_sslv2 |
            ssl::context::no_sslv3 |
            ssl::context::no_tlsv1 |
            ssl::context::no_tlsv1_1);
        ctx.set_default_verify_paths();
        ctx.set_verify_mode(ssl::verify_peer);

        adapters::exchanges::OkxBooks5Parser parser;

        net::io_context ioc;

        net::signal_set signals(ioc, SIGINT, SIGTERM);
        signals.async_wait([&ioc](const boost::system::error_code& ec, int sig) {
            if (!ec) {
                std::cout << "\n[main] signal " << sig << " received, shutting down...\n";
                ioc.stop();
            }
        });

        auto on_message = [&parser](std::string_view raw_json, int64_t local_recv_ts_ns) {
            if (auto tick = parser.parse(raw_json, local_recv_ts_ns)) {
                adapters::console::print_tick(*tick);
            }
        };

        auto on_disconnect = []() {
            std::cerr << "[main] OKX disconnected, invalidating book state\n";
        };

        const std::string sub_msg =
            R"({"op":"subscribe","args":[{"channel":"books5","instId":"BTC-EUR"},{"channel":"books5","instId":"ETH-EUR"}]})";

        auto client = std::make_shared<adapters::network::WsClient>(
            ioc, ctx, on_message, on_disconnect);
        client->run("ws.okx.com", "8443", "/ws/v5/public", sub_msg, "ping");

        std::cout << "connecting to OKX books5...\n";
        ioc.run();
    } catch (const std::exception& ex) {
        std::cerr << "[fatal] " << ex.what() << '\n';
        return 1;
    }

    return 0;
}