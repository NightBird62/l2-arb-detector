#include "adapters/console/tick_printer.hpp"
#include "adapters/exchanges/okx_parser.hpp"
#include "adapters/network/ws_client.hpp"
#include <boost/asio/io_context.hpp>
#include <boost/asio/ssl/context.hpp>
#include <iostream>
#include <memory>

namespace net = boost::asio;
namespace ssl = boost::asio::ssl;

int main() {
    net::io_context ioc;

    ssl::context ctx{ssl::context::tlsv12_client};
    ctx.set_default_verify_paths();
    ctx.set_verify_mode(ssl::verify_peer);

    adapters::exchanges::OkxBooks5Parser parser;

    auto on_message = [&parser](std::string_view raw_json, int64_t local_recv_ts_ns) {
        if (auto tick = parser.parse(raw_json, local_recv_ts_ns)) {
            adapters::console::print_tick(*tick);
        }
    };

    const std::string sub_msg =
        R"({"op":"subscribe","args":[{"channel":"books5","instId":"BTC-EUR"},{"channel":"books5","instId":"ETH-EUR"}]})";

    auto client = std::make_shared<adapters::network::WsClient>(ioc, ctx, on_message);
    client->run("ws.okx.com", "8443", "/ws/v5/public", sub_msg, "ping");

    std::cout << "connecting to OKX books5...\n";
    ioc.run();

    return 0;
}