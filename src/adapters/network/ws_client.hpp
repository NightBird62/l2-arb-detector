#pragma once

#include <boost/asio/connect.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/ssl/context.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/ssl.hpp>
#include <boost/beast/websocket.hpp>
#include <boost/beast/websocket/ssl.hpp>
#include <boost/asio/steady_timer.hpp>
#include <chrono>
#include <cstdint>
#include <functional>
#include <iostream>
#include <memory>
#include <string>
#include <string_view>
#include <deque>

namespace adapters::network {

namespace beast = boost::beast;
namespace websocket = beast::websocket;
namespace net = boost::asio;
namespace ssl = boost::asio::ssl;
using tcp = boost::asio::ip::tcp;

class WsClient : public std::enable_shared_from_this<WsClient> {
    public:
        using MessageCallback = std::function<void(std::string_view, int64_t)>;

        WsClient(net::io_context& ioc, ssl::context& ctx, MessageCallback on_message)
            : resolver_(ioc)
            , ws_(ioc, ctx)
            , ping_timer_(ioc)
            , on_message_(std::move(on_message)) {}

        void run(std::string host, std::string port, std::string target, std::string subscribe_msg, std::string ping_payload = "") {
            host_ = std::move(host);
            port_ = std::move(port);
            target_ = std::move(target);
            subscribe_msg_ = std::move(subscribe_msg);
            ping_payload_ = std::move(ping_payload);

            // step 1: async DNS resolve
            resolver_.async_resolve(
                host_, port_,
                beast::bind_front_handler(&WsClient::on_resolve, shared_from_this()));
        }

    private:
        tcp::resolver resolver_;
        websocket::stream<beast::ssl_stream<beast::tcp_stream>> ws_;
        beast::flat_buffer buffer_; // contiguous memory -> allows zero-copy string_view
        std::string host_;
        std::string port_;
        std::string target_;
        std::string subscribe_msg_;
        MessageCallback on_message_;
        net::steady_timer ping_timer_;
        std::deque<std::string> write_queue_;
        std::string ping_payload_;
        std::chrono::seconds ping_interval_{20};

        void on_resolve(beast::error_code ec, tcp::resolver::results_type results) {
            if (ec) return fail(ec, "resolve");

            // step 2: async TCP connect
            beast::get_lowest_layer(ws_).async_connect(
                results,
                beast::bind_front_handler(&WsClient::on_connect, shared_from_this()));
        }

        void on_connect(beast::error_code ec, tcp::resolver::results_type::endpoint_type ep) {
            if (ec) return fail(ec, "connect");

            // set SNI hostname (required by Cloudflare / exchange TLS gateways)
            if (!SSL_set_tlsext_host_name(ws_.next_layer().native_handle(), host_.c_str())) {
                ec = beast::error_code(static_cast<int>(::ERR_get_error()), net::error::get_ssl_category());
                return fail(ec, "sni");
            }

            host_ += ':' + std::to_string(ep.port());

            // step 3: async TLS handshake
            ws_.next_layer().async_handshake(
                ssl::stream_base::client,
                beast::bind_front_handler(&WsClient::on_ssl_handshake, shared_from_this()));
        }

        void on_ssl_handshake(beast::error_code ec) {
            if (ec) return fail(ec, "ssl_handshake");

            // disable TCP timeout (websocket stream manages its own timeouts)
            beast::get_lowest_layer(ws_).expires_never();
            ws_.set_option(websocket::stream_base::timeout::suggested(beast::role_type::client));

            // step 4: async WebSocket upgrade handshake
            ws_.async_handshake(
                host_, target_,
                beast::bind_front_handler(&WsClient::on_handshake, shared_from_this()));
        }

        void on_handshake(beast::error_code ec) {
            if (ec) return fail(ec, "ws_handshake");

            // step 5: send subscription payload
            send(subscribe_msg_);
            do_read();
            schedule_ping();
        }

        void send(std::string msg) {
            const bool write_in_progress = !write_queue_.empty();
            write_queue_.push_back(std::move(msg));
            if (!write_in_progress) {
                do_write();
            }
        }

        void do_write() {
            ws_.async_write(
                net::buffer(write_queue_.front()),
                beast::bind_front_handler(&WsClient::on_write, shared_from_this()));
        }

        void on_write(beast::error_code ec, std::size_t) {
            if (ec) return fail(ec, "write");

            write_queue_.pop_front();
            if (!write_queue_.empty()) {
                do_write();
            }
        }

        void schedule_ping() {
            if (ping_payload_.empty()) return;

            ping_timer_.expires_after(ping_interval_);
            ping_timer_.async_wait(
                beast::bind_front_handler(&WsClient::on_ping_timer, shared_from_this()));
        }

        void on_ping_timer(beast::error_code ec) {
            // ec == net::error::operation_aborted oznacza, że sami anulowaliśmy timer
            if (ec) return;

            send(ping_payload_);
            schedule_ping();
        }

        void do_read() {
            ws_.async_read(
                buffer_,
                beast::bind_front_handler(&WsClient::on_read, shared_from_this()));
        }

        void on_read(beast::error_code ec, std::size_t) {
            if (ec) return fail(ec, "read");

            // capture monotonic timestamp immediately on frame arrival
            const auto now_ns = std::chrono::steady_clock::now().time_since_epoch().count();

            const auto data = buffer_.data();
            const std::string_view msg(static_cast<const char*>(data.data()), data.size());

            if (msg == "pong") {
                std::cout << "[ws] pong received\n";
            } else {
                on_message_(msg, now_ns);
            }

            // clear buffer and schedule next read
            buffer_.consume(buffer_.size());
            do_read();
        }

        static void fail(beast::error_code ec, const char* what) {
            std::cerr << "[ws error] " << what << ": " << ec.message() << '\n';
        }
    };

} // namespace adapters::network