#pragma once

#include <algorithm>
#include <boost/asio/connect.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/ssl/context.hpp>
#include <boost/asio/ssl/host_name_verification.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/ssl.hpp>
#include <boost/beast/websocket.hpp>
#include <boost/beast/websocket/ssl.hpp>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <iostream>
#include <memory>
#include <string>
#include <string_view>
#include <utility>

namespace adapters::network {

namespace beast = boost::beast;
namespace websocket = beast::websocket;
namespace net = boost::asio;
namespace ssl = boost::asio::ssl;
using tcp = boost::asio::ip::tcp;

class WsClient : public std::enable_shared_from_this<WsClient> {
public:
    using MessageCallback = std::function<void(std::string_view, int64_t)>;
    using DisconnectCallback = std::function<void()>;

    WsClient(net::io_context& ioc,
             ssl::context& ctx,
             MessageCallback on_message,
             DisconnectCallback on_disconnect = {})
        : ioc_(ioc)
        , ctx_(ctx)
        , resolver_(ioc)
        , ping_timer_(ioc)
        , watchdog_timer_(ioc)
        , reconnect_timer_(ioc)
        , on_message_(std::move(on_message))
        , on_disconnect_(std::move(on_disconnect)) {}

    void run(std::string host,
             std::string port,
             std::string target,
             std::string subscribe_msg,
             std::string ping_payload = "") {
        const uint64_t gen = ++generation_;
        reset_session();
        reconnect_timer_.cancel();
        reconnecting_ = false;
        reconnect_delay_ = std::chrono::seconds{1};

        host_ = std::move(host);
        port_ = std::move(port);
        target_ = std::move(target);
        subscribe_msg_ = std::move(subscribe_msg);
        ping_payload_ = std::move(ping_payload);

        connect(gen);
    }

private:
    using WsStream = websocket::stream<beast::ssl_stream<beast::tcp_stream>>;

    net::io_context& ioc_;
    ssl::context& ctx_;
    tcp::resolver resolver_;
    std::shared_ptr<WsStream> ws_;
    net::steady_timer ping_timer_;
    net::steady_timer watchdog_timer_;
    net::steady_timer reconnect_timer_;
    std::shared_ptr<beast::flat_buffer> buffer_;
    std::deque<std::shared_ptr<const std::string>> write_queue_;
    std::string host_;
    std::string port_;
    std::string target_;
    std::string subscribe_msg_;
    std::string ping_payload_;
    std::chrono::seconds ping_interval_{20};
    std::chrono::seconds watchdog_timeout_{30};
    std::chrono::seconds reconnect_delay_{1};
    static constexpr std::chrono::seconds max_reconnect_delay_{30};
    uint64_t generation_{0};
    bool reconnecting_{false};
    bool connected_{false};
    MessageCallback on_message_;
    DisconnectCallback on_disconnect_;

    void reset_session() {
        resolver_.cancel();
        ping_timer_.cancel();
        watchdog_timer_.cancel();
        if (ws_) {
            beast::get_lowest_layer(*ws_).close();
            ws_.reset();
        }
        write_queue_.clear();
        buffer_.reset();
        connected_ = false;
    }

    void connect(uint64_t gen) {
        reconnecting_ = false;
        write_queue_.clear();

        // Fresh per-session stream and buffer so draining handlers keep theirs alive
        ws_ = std::make_shared<WsStream>(ioc_, ctx_);
        buffer_ = std::make_shared<beast::flat_buffer>();
        buffer_->reserve(4096);

        resolver_.async_resolve(
            host_, port_,
            [self = shared_from_this(), gen](beast::error_code ec,
                                             tcp::resolver::results_type results) {
                self->on_resolve(gen, ec, std::move(results));
            });
    }

    void on_resolve(uint64_t gen, beast::error_code ec, tcp::resolver::results_type results) {
        if (gen != generation_) return;
        if (ec) return fail(gen, ec, "resolve");

        beast::get_lowest_layer(*ws_).expires_after(std::chrono::seconds(10));
        beast::get_lowest_layer(*ws_).async_connect(
            results,
            [self = shared_from_this(), gen, ws = ws_](
                beast::error_code connect_ec,
                tcp::resolver::results_type::endpoint_type ep) {
                self->on_connect(gen, connect_ec, ep);
            });
    }

    void on_connect(uint64_t gen,
                    beast::error_code ec,
                    tcp::resolver::results_type::endpoint_type ep) {
        if (gen != generation_) return;
        if (ec) return fail(gen, ec, "connect");

        beast::error_code nodelay_ec;
        static_cast<void>(
            beast::get_lowest_layer(*ws_).socket().set_option(tcp::no_delay(true), nodelay_ec));

        if (!SSL_set_tlsext_host_name(ws_->next_layer().native_handle(), host_.c_str())) {
            ec = beast::error_code(static_cast<int>(::ERR_get_error()),
                                   net::error::get_ssl_category());
            return fail(gen, ec, "sni");
        }

        ws_->next_layer().set_verify_callback(ssl::host_name_verification(host_));
        const std::string ws_host = host_ + ':' + std::to_string(ep.port());

        beast::get_lowest_layer(*ws_).expires_after(std::chrono::seconds(10));
        ws_->next_layer().async_handshake(
            ssl::stream_base::client,
            [self = shared_from_this(), gen, ws = ws_, ws_host](beast::error_code ssl_ec) {
                self->on_ssl_handshake(gen, ssl_ec, ws_host);
            });
    }

    void on_ssl_handshake(uint64_t gen, beast::error_code ec, const std::string& ws_host) {
        if (gen != generation_) return;
        if (ec) return fail(gen, ec, "ssl_handshake");

        beast::get_lowest_layer(*ws_).expires_never();
        ws_->set_option(websocket::stream_base::timeout::suggested(beast::role_type::client));

        ws_->async_handshake(
            ws_host, target_,
            [self = shared_from_this(), gen, ws = ws_](beast::error_code ws_ec) {
                self->on_handshake(gen, ws_ec);
            });
    }

    void on_handshake(uint64_t gen, beast::error_code ec) {
        if (gen != generation_) return;
        if (ec) return fail(gen, ec, "ws_handshake");

        connected_ = true;
        reconnect_delay_ = std::chrono::seconds{1};
        std::cout << "[ws] connected to " << host_ << '\n';

        send(subscribe_msg_);
        do_read(gen);
        schedule_ping(gen);
        reset_watchdog(gen);
    }

    void send(std::string msg) {
        if (!connected_ || !ws_) return;

        const bool write_in_progress = !write_queue_.empty();
        write_queue_.push_back(std::make_shared<const std::string>(std::move(msg)));
        if (!write_in_progress) {
            do_write(generation_);
        }
    }

    void do_write(uint64_t gen) {
        if (!connected_ || !ws_ || write_queue_.empty()) return;

        auto payload = write_queue_.front();
        ws_->async_write(
            net::buffer(*payload),
            [self = shared_from_this(), gen, ws = ws_, payload](beast::error_code ec,
                                                                std::size_t) {
                self->on_write(gen, ec);
            });
    }

    void on_write(uint64_t gen, beast::error_code ec) {
        if (gen != generation_ || !connected_) return;
        if (ec) return fail(gen, ec, "write");
        if (write_queue_.empty()) return;

        write_queue_.pop_front();
        if (!write_queue_.empty()) {
            do_write(gen);
        }
    }

    void schedule_ping(uint64_t gen) {
        if (ping_payload_.empty() || !connected_) return;

        ping_timer_.expires_after(ping_interval_);
        ping_timer_.async_wait(
            [self = shared_from_this(), gen](beast::error_code ec) {
                self->on_ping_timer(gen, ec);
            });
    }

    void on_ping_timer(uint64_t gen, beast::error_code ec) {
        if (ec || gen != generation_ || !connected_) return;

        send(ping_payload_);
        schedule_ping(gen);
    }

    void reset_watchdog(uint64_t gen) {
        if (!connected_) return;

        watchdog_timer_.expires_after(watchdog_timeout_);
        watchdog_timer_.async_wait(
            [self = shared_from_this(), gen](beast::error_code ec) {
                self->on_watchdog_timer(gen, ec);
            });
    }

    void on_watchdog_timer(uint64_t gen, beast::error_code ec) {
        if (ec || gen != generation_ || !connected_) return;
        if (watchdog_timer_.expiry() > net::steady_timer::clock_type::now()) return;
        if (!ws_ || !beast::get_lowest_layer(*ws_).socket().is_open()) return;

        std::cerr << "[ws error] watchdog timeout: no data for "
                  << watchdog_timeout_.count() << "s\n";

        ping_timer_.cancel();
        beast::get_lowest_layer(*ws_).close();
    }

    void do_read(uint64_t gen) {
        if (!connected_ || !ws_ || !buffer_) return;

        ws_->async_read(
            *buffer_,
            [self = shared_from_this(), gen, ws = ws_, buf = buffer_](beast::error_code ec,
                                                                     std::size_t) {
                self->on_read(gen, ec);
            });
    }

    void on_read(uint64_t gen, beast::error_code ec) {
        if (gen != generation_ || !connected_) return;
        if (ec) return fail(gen, ec, "read");

        const auto now_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now().time_since_epoch()).count();

        reset_watchdog(gen);

        const auto data = buffer_->data();
        const std::string_view msg(static_cast<const char*>(data.data()), data.size());

        if (msg == "pong") {
            std::cout << "[ws] pong received\n";
        } else {
            on_message_(msg, now_ns);
        }

        if (gen != generation_ || !connected_) return;

        buffer_->consume(buffer_->size());
        do_read(gen);
    }

    void fail(uint64_t gen, beast::error_code ec, const char* what) {
        if (gen != generation_) return;

        const uint64_t next_gen = ++generation_;
        const bool was_connected = connected_;
        reset_session();

        if (reconnecting_) return;
        reconnecting_ = true;

        std::cerr << "[ws error] " << what << ": " << ec.message()
                  << " | reconnecting in " << reconnect_delay_.count() << "s...\n";

        if (was_connected && on_disconnect_) {
            on_disconnect_();
        }

        schedule_reconnect(next_gen);
    }

    void schedule_reconnect(uint64_t gen) {
        reconnect_timer_.expires_after(reconnect_delay_);
        reconnect_delay_ = std::min(reconnect_delay_ * 2, max_reconnect_delay_);

        reconnect_timer_.async_wait(
            [self = shared_from_this(), gen](beast::error_code ec) {
                self->on_reconnect_timer(gen, ec);
            });
    }

    void on_reconnect_timer(uint64_t gen, beast::error_code ec) {
        if (ec || gen != generation_) return;
        connect(gen);
    }
};

} // namespace adapters::network