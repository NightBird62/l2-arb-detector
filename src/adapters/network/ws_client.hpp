#pragma once

#include <algorithm>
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
    using PongMatcher = std::function<bool(std::string_view)>;

    static constexpr std::size_t DEFAULT_MAX_FRAME_BYTES = std::size_t{1024} * 1024;

    WsClient(net::io_context& ioc,
             ssl::context& ctx,
             MessageCallback on_message,
             DisconnectCallback on_disconnect = {},
             PongMatcher is_pong = {})
        : ioc_(ioc)
        , ctx_(ctx)
        , resolver_(ioc)
        , ping_timer_(ioc)
        , watchdog_timer_(ioc)
        , reconnect_timer_(ioc)
        , on_message_(std::move(on_message))
        , on_disconnect_(std::move(on_disconnect))
        , is_pong_(std::move(is_pong)) {}

    void set_intervals(std::chrono::seconds ping_interval,
                       std::chrono::seconds watchdog_timeout) noexcept {
        ping_interval_ = ping_interval;
        watchdog_timeout_ = watchdog_timeout;
    }

    void run(std::string host,
             std::string port,
             std::string target,
             std::string subscribe_msg,
             std::string ping_payload = "") {
        const uint64_t gen = ++generation_;
        reset_session();
        reconnect_delay_ = std::chrono::seconds{1};

        host_ = std::move(host);
        port_ = std::move(port);
        target_ = std::move(target);
        subscribe_msg_ = std::move(subscribe_msg);
        ping_payload_ = std::move(ping_payload);

        connect(gen);
    }

    void send_text(std::string msg) {
        if (!connected_ || !ws_ || msg.empty()) return;
        const bool write_in_progress = !write_queue_.empty();
        write_queue_.push_back(std::make_shared<const std::string>(std::move(msg)));
        if (!write_in_progress) do_write(generation_);
    }

    void reconnect(const char* reason = "forced reconnect") {
        fail(generation_, beast::error_code{}, reason);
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
    static constexpr std::chrono::seconds min_stable_uptime_{10};
    std::chrono::steady_clock::time_point connected_since_{};
    uint64_t generation_{0};
    bool connected_{false};
    MessageCallback on_message_;
    DisconnectCallback on_disconnect_;
    PongMatcher is_pong_;

    [[nodiscard]] bool is_active(uint64_t gen) const noexcept {
        return connected_ && gen == generation_;
    }

    void reset_session() {
        resolver_.cancel();
        ping_timer_.cancel();
        watchdog_timer_.cancel();
        reconnect_timer_.cancel();
        if (ws_) {
            beast::get_lowest_layer(*ws_).close();
            ws_.reset();
        }
        write_queue_.clear();
        buffer_.reset();
        connected_ = false;
    }

    void connect(uint64_t gen) {
        write_queue_.clear();
        ws_ = std::make_shared<WsStream>(ioc_, ctx_);
        buffer_ = std::make_shared<beast::flat_buffer>();
        buffer_->reserve(65536);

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

        auto& lowest = beast::get_lowest_layer(*ws_);
        lowest.expires_after(std::chrono::seconds(10));
        lowest.async_connect(
            results,
            [self = shared_from_this(), gen, ws = ws_](
                beast::error_code connect_ec, tcp::resolver::results_type::endpoint_type ep) {
                self->on_connect(gen, connect_ec, ep);
            });
    }

    void on_connect(uint64_t gen,
                    beast::error_code ec,
                    tcp::resolver::results_type::endpoint_type ep) {
        if (gen != generation_) return;
        if (ec) return fail(gen, ec, "connect");

        auto& lowest = beast::get_lowest_layer(*ws_);
        beast::error_code nodelay_ec;
        static_cast<void>(lowest.socket().set_option(tcp::no_delay(true), nodelay_ec));

        if (!SSL_set_tlsext_host_name(ws_->next_layer().native_handle(), host_.c_str())) {
            return fail(gen,
                        beast::error_code(static_cast<int>(::ERR_get_error()),
                                          net::error::get_ssl_category()),
                        "sni");
        }

        ws_->next_layer().set_verify_callback(ssl::host_name_verification(host_));
        const std::string ws_host = host_ + ':' + std::to_string(ep.port());

        lowest.expires_after(std::chrono::seconds(10));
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
        ws_->read_message_max(DEFAULT_MAX_FRAME_BYTES);
        ws_->set_option(websocket::stream_base::timeout::suggested(beast::role_type::client));

        // Capture weak_from_this() to avoid a WsClient -> ws_ -> control_callback -> WsClient cycle
        ws_->control_callback(
            [weak = weak_from_this(), gen](websocket::frame_type kind, beast::string_view) {
                if (auto self = weak.lock()) {
                    if ((kind == websocket::frame_type::pong || kind == websocket::frame_type::ping) &&
                        self->is_active(gen)) {
                        self->reset_watchdog(gen);
                    }
                }
            });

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
        connected_since_ = std::chrono::steady_clock::now();
        std::cout << "[ws] connected to " << host_ << '\n';

        send_text(subscribe_msg_);
        do_read(gen);
        schedule_ping(gen);
        reset_watchdog(gen);
    }

    void do_write(uint64_t gen) {
        if (!connected_ || !ws_ || write_queue_.empty()) return;
        auto payload = write_queue_.front();
        ws_->async_write(
            net::buffer(*payload),
            [self = shared_from_this(), gen, ws = ws_, payload](beast::error_code ec, std::size_t) {
                self->on_write(gen, ec);
            });
    }

    void on_write(uint64_t gen, beast::error_code ec) {
        if (!is_active(gen)) return;
        if (ec) return fail(gen, ec, "write");
        if (write_queue_.empty()) return;

        write_queue_.pop_front();
        if (!write_queue_.empty()) do_write(gen);
    }

    void schedule_ping(uint64_t gen) {
        if (ping_payload_.empty() || !connected_) return;
        ping_timer_.expires_after(ping_interval_);
        ping_timer_.async_wait([self = shared_from_this(), gen](beast::error_code ec) {
            if (ec || !self->is_active(gen)) return;
            self->send_text(self->ping_payload_);
            self->schedule_ping(gen);
        });
    }

    void reset_watchdog(uint64_t gen) {
        if (!connected_) return;
        watchdog_timer_.expires_after(watchdog_timeout_);
        watchdog_timer_.async_wait([self = shared_from_this(), gen](beast::error_code ec) {
            if (ec || !self->is_active(gen)) return;
            if (self->watchdog_timer_.expiry() > net::steady_timer::clock_type::now()) return;
            if (!self->ws_ || !beast::get_lowest_layer(*self->ws_).socket().is_open()) return;

            std::cerr << "[ws error] watchdog timeout: no data for "
                      << self->watchdog_timeout_.count() << "s\n";
            self->ping_timer_.cancel();
            beast::get_lowest_layer(*self->ws_).close();
        });
    }

    void do_read(uint64_t gen) {
        if (!connected_ || !ws_ || !buffer_) return;
        ws_->async_read(
            *buffer_,
            [self = shared_from_this(), gen, ws = ws_, buf = buffer_](beast::error_code ec, std::size_t) {
                self->on_read(gen, ec);
            });
    }

    void on_read(uint64_t gen, beast::error_code ec) {
        if (!is_active(gen)) return;
        if (ec) return fail(gen, ec, "read");

        const auto now = std::chrono::steady_clock::now();
        const auto now_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
            now.time_since_epoch()).count();

        reset_watchdog(gen);

        const auto data = buffer_->data();
        const std::string_view msg(static_cast<const char*>(data.data()), data.size());
        if (!(is_pong_ && is_pong_(msg))) on_message_(msg, now_ns);
        if (!is_active(gen)) return;

        if ((now - connected_since_) >= min_stable_uptime_) {
            reconnect_delay_ = std::chrono::seconds{1};
        }

        buffer_->consume(buffer_->size());
        do_read(gen);
    }

    void fail(uint64_t gen, beast::error_code ec, const char* what) {
        if (gen != generation_) return;

        // Advancing generation_ invalidates all other in-flight handlers from this session
        const uint64_t next_gen = ++generation_;
        const bool was_connected = connected_;
        reset_session();

        std::cerr << "[ws error] " << what << ": " << ec.message()
                  << " | reconnecting in " << reconnect_delay_.count() << "s...\n";

        if (was_connected && on_disconnect_) on_disconnect_();

        reconnect_timer_.expires_after(reconnect_delay_);
        reconnect_delay_ = std::min(reconnect_delay_ * 2, max_reconnect_delay_);
        reconnect_timer_.async_wait([self = shared_from_this(), next_gen](beast::error_code timer_ec) {
            if (!timer_ec && next_gen == self->generation_) self->connect(next_gen);
        });
    }
};

} // namespace adapters::network
