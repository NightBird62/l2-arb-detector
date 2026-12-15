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
#include <vector>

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
        if (!connected_ || !session_ || msg.empty()) return;
        const bool write_in_progress = !write_queue_.empty();
        write_queue_.push_back(std::make_shared<const std::string>(std::move(msg)));
        if (!write_in_progress) do_write(generation_);
    }

    void reconnect(const char* reason = "forced reconnect") {
        fail(generation_, beast::error_code{}, reason);
    }

private:
    using WsStream = websocket::stream<beast::ssl_stream<beast::tcp_stream>>;

    struct Session {
        WsStream ws;
        beast::flat_buffer buffer;
        uint64_t gen;
        uint32_t in_flight{0};

        Session(net::io_context& ioc, ssl::context& ctx, uint64_t g)
            : ws(ioc, ctx), gen(g) {
            buffer.reserve(65536);
        }
    };

    struct SessionOpGuard {
        WsClient& owner;
        uint64_t gen;
        bool active{true};

        SessionOpGuard(WsClient& o, uint64_t g) noexcept : owner(o), gen(g) {}
        ~SessionOpGuard() {
            if (active) owner.release_session_op(gen);
        }
    };

    net::io_context& ioc_;
    ssl::context& ctx_;
    tcp::resolver resolver_;
    std::unique_ptr<Session> session_;
    std::vector<std::unique_ptr<Session>> retiring_sessions_;
    net::steady_timer ping_timer_;
    net::steady_timer watchdog_timer_;
    net::steady_timer reconnect_timer_;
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
    std::chrono::steady_clock::time_point last_rx_ts_{};
    uint64_t generation_{0};
    bool connected_{false};
    MessageCallback on_message_;
    DisconnectCallback on_disconnect_;
    PongMatcher is_pong_;

    [[nodiscard]] bool is_active(uint64_t gen) const noexcept {
        return connected_ && gen == generation_ && session_ && session_->gen == gen;
    }

    void release_session_op(uint64_t gen) noexcept {
        if (session_ && session_->gen == gen) {
            if (session_->in_flight > 0) --session_->in_flight;
            return;
        }
        for (auto it = retiring_sessions_.begin(); it != retiring_sessions_.end(); ++it) {
            if ((*it)->gen == gen) {
                if ((*it)->in_flight > 0) --(*it)->in_flight;
                if ((*it)->in_flight == 0) retiring_sessions_.erase(it);
                return;
            }
        }
    }

    void reset_session() {
        resolver_.cancel();
        ping_timer_.cancel();
        watchdog_timer_.cancel();
        reconnect_timer_.cancel();
        if (session_) {
            beast::get_lowest_layer(session_->ws).close();
            if (session_->in_flight > 0) {
                retiring_sessions_.push_back(std::move(session_));
            } else {
                session_.reset();
            }
        }
        write_queue_.clear();
        connected_ = false;
    }

    void connect(uint64_t gen) {
        write_queue_.clear();
        session_ = std::make_unique<Session>(ioc_, ctx_, gen);

        resolver_.async_resolve(
            host_, port_,
            [self = shared_from_this(), gen](beast::error_code ec,
                                             tcp::resolver::results_type results) {
                self->on_resolve(gen, ec, std::move(results));
            });
    }

    void on_resolve(uint64_t gen, beast::error_code ec, tcp::resolver::results_type results) {
        if (gen != generation_ || !session_ || session_->gen != gen) return;
        if (ec) return fail(gen, ec, "resolve");

        auto& lowest = beast::get_lowest_layer(session_->ws);
        lowest.expires_after(std::chrono::seconds(10));
        ++session_->in_flight;
        lowest.async_connect(
            results,
            [self = shared_from_this(), gen](
                beast::error_code connect_ec, tcp::resolver::results_type::endpoint_type ep) {
                self->on_connect(gen, connect_ec, ep);
            });
    }

    void on_connect(uint64_t gen,
                    beast::error_code ec,
                    tcp::resolver::results_type::endpoint_type ep) {
        SessionOpGuard op_guard(*this, gen);
        if (gen != generation_ || !session_ || session_->gen != gen) return;
        if (ec) return fail(gen, ec, "connect");

        auto& lowest = beast::get_lowest_layer(session_->ws);
        beast::error_code nodelay_ec;
        static_cast<void>(lowest.socket().set_option(tcp::no_delay(true), nodelay_ec));

        if (!SSL_set_tlsext_host_name(session_->ws.next_layer().native_handle(), host_.c_str())) {
            return fail(gen,
                        beast::error_code(static_cast<int>(::ERR_get_error()),
                                          net::error::get_ssl_category()),
                        "sni");
        }

        session_->ws.next_layer().set_verify_callback(ssl::host_name_verification(host_));
        const std::string ws_host = host_ + ':' + std::to_string(ep.port());

        lowest.expires_after(std::chrono::seconds(10));
        ++session_->in_flight;
        session_->ws.next_layer().async_handshake(
            ssl::stream_base::client,
            [self = shared_from_this(), gen, ws_host](beast::error_code ssl_ec) {
                self->on_ssl_handshake(gen, ssl_ec, ws_host);
            });
    }

    void on_ssl_handshake(uint64_t gen, beast::error_code ec, const std::string& ws_host) {
        SessionOpGuard op_guard(*this, gen);
        if (gen != generation_ || !session_ || session_->gen != gen) return;
        if (ec) return fail(gen, ec, "ssl_handshake");

        beast::get_lowest_layer(session_->ws).expires_never();
        session_->ws.read_message_max(DEFAULT_MAX_FRAME_BYTES);
        session_->ws.set_option(
            websocket::stream_base::timeout::suggested(beast::role_type::client));

        // Capture weak_from_this() to avoid any shared_ptr cycle
        session_->ws.control_callback(
            [weak = weak_from_this(), gen](websocket::frame_type kind, beast::string_view) {
                if (auto self = weak.lock()) {
                    if ((kind == websocket::frame_type::pong || kind == websocket::frame_type::ping) &&
                        self->is_active(gen)) {
                        self->last_rx_ts_ = std::chrono::steady_clock::now();
                    }
                }
            });

        ++session_->in_flight;
        session_->ws.async_handshake(
            ws_host, target_,
            [self = shared_from_this(), gen](beast::error_code ws_ec) {
                self->on_handshake(gen, ws_ec);
            });
    }

    void on_handshake(uint64_t gen, beast::error_code ec) {
        SessionOpGuard op_guard(*this, gen);
        if (gen != generation_ || !session_ || session_->gen != gen) return;
        if (ec) return fail(gen, ec, "ws_handshake");

        const auto now = std::chrono::steady_clock::now();
        connected_ = true;
        connected_since_ = now;
        last_rx_ts_ = now;
        std::cout << "[ws] connected to " << host_ << '\n';

        send_text(subscribe_msg_);
        do_read(gen);
        schedule_ping(gen);
        schedule_watchdog(gen);
    }

    void do_write(uint64_t gen) {
        if (!is_active(gen) || write_queue_.empty()) return;
        auto payload = write_queue_.front();
        ++session_->in_flight;
        session_->ws.async_write(
            net::buffer(*payload),
            [self = shared_from_this(), gen, payload](beast::error_code ec, std::size_t) {
                self->on_write(gen, ec);
            });
    }

    void on_write(uint64_t gen, beast::error_code ec) {
        SessionOpGuard op_guard(*this, gen);
        if (!is_active(gen)) return;
        if (ec) return fail(gen, ec, "write");
        if (write_queue_.empty()) return;

        write_queue_.pop_front();
        if (!write_queue_.empty()) do_write(gen);
    }

    void schedule_ping(uint64_t gen) {
        if (ping_payload_.empty() || !is_active(gen)) return;
        ping_timer_.expires_after(ping_interval_);
        ping_timer_.async_wait([self = shared_from_this(), gen](beast::error_code ec) {
            if (ec || !self->is_active(gen)) return;
            self->send_text(self->ping_payload_);
            self->schedule_ping(gen);
        });
    }

    void schedule_watchdog(uint64_t gen) {
        if (!is_active(gen)) return;
        const auto check_interval = std::max(std::chrono::seconds{1}, watchdog_timeout_ / 2);
        watchdog_timer_.expires_after(check_interval);
        watchdog_timer_.async_wait([self = shared_from_this(), gen](beast::error_code ec) {
            if (ec || !self->is_active(gen)) return;
            const auto now = std::chrono::steady_clock::now();
            if ((now - self->last_rx_ts_) >= self->watchdog_timeout_) {
                std::cerr << "[ws error] watchdog timeout: no data for "
                          << self->watchdog_timeout_.count() << "s\n";
                self->fail(gen, net::error::timed_out, "watchdog timeout");
                return;
            }
            self->schedule_watchdog(gen);
        });
    }

    void do_read(uint64_t gen) {
        if (!is_active(gen)) return;
        ++session_->in_flight;
        session_->ws.async_read(
            session_->buffer,
            [self = shared_from_this(), gen](beast::error_code ec, std::size_t) {
                self->on_read(gen, ec);
            });
    }

    void on_read(uint64_t gen, beast::error_code ec) {
        SessionOpGuard op_guard(*this, gen);
        if (!is_active(gen)) return;
        if (ec) return fail(gen, ec, "read");

        const auto now = std::chrono::steady_clock::now();
        const auto now_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
            now.time_since_epoch()).count();

        last_rx_ts_ = now;

        const auto data = session_->buffer.data();
        const std::string_view msg(static_cast<const char*>(data.data()), data.size());
        if (!(is_pong_ && is_pong_(msg))) on_message_(msg, now_ns);
        if (!is_active(gen)) return;

        if ((now - connected_since_) >= min_stable_uptime_) {
            reconnect_delay_ = std::chrono::seconds{1};
        }

        session_->buffer.consume(session_->buffer.size());
        op_guard.active = false;
        release_session_op(gen);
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
