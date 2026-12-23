#include "exchange_test_fixtures.hpp"
#include "test_harness.hpp"
#include "adapters/network/ws_client.hpp"
#include "app/arbitrage_app.hpp"
#include "domain/types.hpp"
#include "engine/config.hpp"

#include <boost/asio/buffer.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/read_until.hpp>
#include <boost/asio/ssl/context.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/write.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/ssl.hpp>
#include <boost/beast/websocket.hpp>
#include <boost/beast/websocket/ssl.hpp>
#include <openssl/evp.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <iostream>
#include <memory>
#include <simdjson.h>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace adapters::network {

struct WsClientTestAccess {
    static void set_intervals_ms(WsClient& c,
                                 std::chrono::milliseconds ping_interval,
                                 std::chrono::milliseconds watchdog_timeout) noexcept {
        c.ping_interval_ = std::max(ping_interval, std::chrono::milliseconds{1});
        c.watchdog_timeout_ = std::max(watchdog_timeout, std::chrono::milliseconds{1});
    }

    static void set_reconnect_delays(WsClient& c,
                                     std::chrono::milliseconds initial_delay,
                                     std::chrono::milliseconds max_delay) noexcept {
        c.initial_reconnect_delay_ = std::max(initial_delay, std::chrono::milliseconds{1});
        c.max_reconnect_delay_ = std::max(max_delay, c.initial_reconnect_delay_);
        c.reconnect_delay_ = c.initial_reconnect_delay_;
    }

    [[nodiscard]] static std::chrono::milliseconds ping_interval(const WsClient& c) noexcept {
        return c.ping_interval_;
    }

    [[nodiscard]] static std::chrono::milliseconds watchdog_timeout(const WsClient& c) noexcept {
        return c.watchdog_timeout_;
    }

    [[nodiscard]] static std::size_t retiring_session_count(const WsClient& c) noexcept {
        return c.retiring_sessions_.size();
    }

    [[nodiscard]] static uint32_t max_retiring_in_flight(const WsClient& c) noexcept {
        uint32_t max_in_flight = 0;
        for (const auto& retiring : c.retiring_sessions_) {
            max_in_flight = std::max(max_in_flight, retiring->in_flight);
        }
        return max_in_flight;
    }
};

} // namespace adapters::network

namespace {

using test_harness::StreamRedirect;
using test_harness::check;
using test_harness::check_eq;

bool install_ephemeral_self_signed_cert(boost::asio::ssl::context& server_ctx) {
    struct PkeyDeleter {
        void operator()(EVP_PKEY* p) const noexcept { EVP_PKEY_free(p); }
    };
    struct X509Deleter {
        void operator()(X509* x) const noexcept { X509_free(x); }
    };

    std::unique_ptr<EVP_PKEY, PkeyDeleter> pkey(EVP_EC_gen("P-256"));
    if (!pkey) return false;

    std::unique_ptr<X509, X509Deleter> cert(X509_new());
    if (!cert) return false;

    ASN1_INTEGER_set(X509_get_serialNumber(cert.get()), 1);
    X509_gmtime_adj(X509_get_notBefore(cert.get()), 0);
    X509_gmtime_adj(X509_get_notAfter(cert.get()), 3600);
    if (X509_set_pubkey(cert.get(), pkey.get()) != 1) return false;

    X509_NAME* name = X509_get_subject_name(cert.get());
    X509_NAME_add_entry_by_txt(
        name, "CN", MBSTRING_ASC,
        reinterpret_cast<const unsigned char*>("127.0.0.1"), -1, -1, 0);
    if (X509_set_issuer_name(cert.get(), name) != 1) return false;
    if (X509_sign(cert.get(), pkey.get(), EVP_sha256()) == 0) return false;

    SSL_CTX* raw_ctx = server_ctx.native_handle();
    if (SSL_CTX_use_certificate(raw_ctx, cert.get()) != 1) return false;
    if (SSL_CTX_use_PrivateKey(raw_ctx, pkey.get()) != 1) return false;
    return true;
}

class LoopbackWsServer : public std::enable_shared_from_this<LoopbackWsServer> {
public:
    using net_ioc = boost::asio::io_context;
    using ssl_ctx = boost::asio::ssl::context;
    using tcp = boost::asio::ip::tcp;
    using error_code = boost::beast::error_code;
    using ServerWs =
        boost::beast::websocket::stream<boost::beast::ssl_stream<boost::beast::tcp_stream>>;

    LoopbackWsServer(net_ioc& ioc, ssl_ctx& ctx) : ws_(ioc, ctx) {}

    void set_pong_handler(std::function<void()> cb) {
        on_pong_ = std::move(cb);
        ws_.control_callback(
            [weak = weak_from_this()](boost::beast::websocket::frame_type kind,
                                      boost::beast::string_view) {
                if (kind == boost::beast::websocket::frame_type::pong) {
                    if (auto self = weak.lock()) {
                        if (self->on_pong_) {
                            self->on_pong_();
                        }
                    }
                }
            });
    }

    void start(tcp::acceptor& acceptor, std::function<void(error_code)> on_open) {
        acceptor.async_accept(
            boost::beast::get_lowest_layer(ws_).socket(),
            [self = shared_from_this(), on_open = std::move(on_open)](error_code ec) mutable {
                if (ec) {
                    on_open(ec);
                    return;
                }
                self->ws_.next_layer().async_handshake(
                    boost::asio::ssl::stream_base::server,
                    [self, on_open = std::move(on_open)](error_code ssl_ec) mutable {
                        if (ssl_ec) {
                            on_open(ssl_ec);
                            return;
                        }
                        self->ws_.async_accept(
                            [self, on_open = std::move(on_open)](error_code ws_ec) mutable {
                                on_open(ws_ec);
                            });
                    });
            });
    }

    void read_next(std::function<void(error_code, std::string)> cb) {
        ws_.async_read(
            buf_,
            [self = shared_from_this(), cb = std::move(cb)](error_code ec, std::size_t) mutable {
                std::string msg;
                if (!ec) {
                    msg = boost::beast::buffers_to_string(self->buf_.data());
                    self->buf_.consume(self->buf_.size());
                }
                cb(ec, std::move(msg));
            });
    }

    void write_text(std::string msg, std::function<void(error_code)> cb) {
        auto payload = std::make_shared<std::string>(std::move(msg));
        ws_.async_write(
            boost::asio::buffer(*payload),
            [self = shared_from_this(), payload, cb = std::move(cb)](
                error_code ec, std::size_t) mutable {
                cb(ec);
            });
    }

    void send_ping(std::string payload, std::function<void(error_code)> cb) {
        ws_.async_ping(
            boost::beast::websocket::ping_data{payload},
            [self = shared_from_this(), cb = std::move(cb)](error_code ec) mutable {
                cb(ec);
            });
    }

    void close_ws(std::function<void(error_code)> cb) {
        ws_.async_close(
            boost::beast::websocket::close_code::normal,
            [self = shared_from_this(), cb = std::move(cb)](error_code ec) mutable {
                cb(ec);
            });
    }

    void close_socket() noexcept {
        error_code close_ec;
        static_cast<void>(boost::beast::get_lowest_layer(ws_).socket().close(close_ec));
    }

private:
    ServerWs ws_;
    boost::beast::flat_buffer buf_;
    std::function<void()> on_pong_{};
};

std::size_t count_substring(std::string_view text, std::string_view needle) noexcept {
    std::size_t count = 0;
    std::size_t pos = 0;
    while ((pos = text.find(needle, pos)) != std::string_view::npos) {
        ++count;
        pos += needle.size();
    }
    return count;
}

// Helper: poll a predicate on ioc every 10ms until true (or guard timer fires).
void poll_until(
    std::shared_ptr<boost::asio::steady_timer> timer,
    std::function<bool()> pred,
    std::function<void()> on_ready) {
    if (pred()) {
        on_ready();
        return;
    }
    timer->expires_after(std::chrono::milliseconds{10});
    timer->async_wait([timer, pred = std::move(pred), on_ready = std::move(on_ready)](
                          boost::beast::error_code ec) mutable {
        if (ec) return;
        poll_until(timer, std::move(pred), std::move(on_ready));
    });
}

// ============================================================================
// 1. WsClient tests (lifecycle, TLS/WS loopback, control_callback, errors)
// ============================================================================
void test_ws_client(boost::asio::ssl::context& server_ssl) {
    namespace net = boost::asio;
    namespace ssl = boost::asio::ssl;
    namespace beast = boost::beast;
    namespace websocket = beast::websocket;
    using tcp = boost::asio::ip::tcp;
    using adapters::network::WsClient;
    using TestAccess = adapters::network::WsClientTestAccess;

    std::cout << "\n--- WsClient Tests ---\n";

    // 6.1 Disconnected safety & no reference cycle on reconnect/stop teardown
    {
        std::weak_ptr<WsClient> weak_client;
        {
            net::io_context ioc;
            ssl::context ctx{ssl::context::tls_client};
            auto client = std::make_shared<WsClient>(
                ioc, ctx, [](std::string_view, int64_t) {});
            weak_client = client;

            client->set_intervals(std::chrono::seconds{5}, std::chrono::seconds{10});
            client->send_text("ignored while disconnected");

            std::string err_text;
            {
                StreamRedirect err_capture(std::cerr);
                client->reconnect("unit test reconnect");
                err_text = err_capture.str();
            }

            check(err_text.find("unit test reconnect") != std::string::npos,
                  "WsClient reconnect() logs reason and schedules timer");

            ioc.stop();
            client.reset();
        }
        check(weak_client.expired(),
              "WsClient destroyed cleanly with no shared_ptr cycle (disconnected teardown)");
    }

    // 6.2 Full loopback TLS + WebSocket session:
    //     handshake -> subscribe -> pong filter -> RFC-6455 ping control_callback ->
    //     message delivery -> send_text -> disconnect -> weak_ptr expires cleanly
    {
        std::weak_ptr<WsClient> weak_client;
        bool server_got_subscribe = false;
        bool server_got_extra_text = false;
        bool client_got_data_msg = false;
        bool client_filtered_pong = true;
        bool client_got_disconnect = false;
        int64_t received_ts_ns = 0;
        int activity_calls = 0;
        int64_t last_activity_ts_ns = 0;

        {
            net::io_context ioc;
            ssl::context client_ssl{ssl::context::tls_client};
            client_ssl.set_verify_mode(ssl::verify_none);

            tcp::acceptor acceptor(ioc, tcp::endpoint(net::ip::make_address("127.0.0.1"), 0));
            const uint16_t port = acceptor.local_endpoint().port();

            auto server = std::make_shared<LoopbackWsServer>(ioc, server_ssl);

            net::steady_timer guard_timer(ioc, std::chrono::seconds{5});
            guard_timer.async_wait([&ioc](beast::error_code ec) {
                if (!ec) ioc.stop();
            });

            std::shared_ptr<WsClient> client;
            client = std::make_shared<WsClient>(
                ioc, client_ssl,
                [&](std::string_view msg, int64_t recv_ts_ns) {
                    if (msg == "pong") {
                        client_filtered_pong = false;
                        return;
                    }
                    if (msg == R"({"channel":"book","ok":true})") {
                        client_got_data_msg = true;
                        received_ts_ns = recv_ts_ns;
                        client->send_text(""); // empty no-op
                        client->send_text(R"({"method":"extra"})");
                    }
                },
                [&]() {
                    client_got_disconnect = true;
                    guard_timer.cancel();
                    ioc.stop();
                },
                [](std::string_view msg) noexcept { return msg == "pong"; },
                [&](int64_t ts_ns) {
                    ++activity_calls;
                    last_activity_ts_ns = ts_ns;
                });
            weak_client = client;

            server->start(acceptor, [server, &server_got_subscribe, &server_got_extra_text](
                                        beast::error_code ec) {
                if (ec) return;
                server->read_next([server, &server_got_subscribe, &server_got_extra_text](
                                      beast::error_code read_ec, std::string sub) {
                    if (read_ec) return;
                    server_got_subscribe = (sub == R"({"method":"subscribe"})");
                    server->write_text("pong", [server, &server_got_extra_text](
                                                   beast::error_code w1_ec) {
                        if (w1_ec) return;
                        server->send_ping("hb", [server, &server_got_extra_text](
                                                    beast::error_code ping_ec) {
                            if (ping_ec) return;
                            server->write_text(
                                R"({"channel":"book","ok":true})",
                                [server, &server_got_extra_text](beast::error_code w2_ec) {
                                    if (w2_ec) return;
                                    server->read_next([server, &server_got_extra_text](
                                                          beast::error_code r2_ec,
                                                          std::string extra) {
                                        if (r2_ec) return;
                                        server_got_extra_text =
                                            (extra == R"({"method":"extra"})");
                                        server->close_socket();
                                    });
                                });
                        });
                    });
                });
            });

            client->set_intervals(std::chrono::seconds{10}, std::chrono::seconds{20});
            {
                StreamRedirect log_out(std::cout);
                StreamRedirect log_err(std::cerr);
                client->run(
                    "127.0.0.1", std::to_string(port), "/v2",
                    R"({"method":"subscribe"})", R"({"method":"ping"})");
                ioc.run();
            }

            client.reset();
            server.reset();
        }

        check(server_got_subscribe,
              "WsClient loopback: subscribe payload sent after TLS+WS handshake");
        check(client_filtered_pong, "WsClient loopback: application pong filtered by is_pong");
        check(activity_calls >= 2 && last_activity_ts_ns > 0,
              "WsClient loopback: on_activity fired for app pong and RFC-6455 ping control frame");
        check(client_got_data_msg, "WsClient loopback: data frame delivered after RFC-6455 ping");
        check(received_ts_ns > 0, "WsClient loopback: local_recv_ts_ns is positive");
        check(server_got_extra_text, "WsClient loopback: send_text() delivered queued frame");
        check(client_got_disconnect, "WsClient loopback: on_disconnect fired on server close");
        check(weak_client.expired(),
              "WsClient loopback: weak_ptr expired after ioc teardown (no control_callback shared_ptr cycle)");
    }

    // 6.3 DNS resolve timeout via stalled resolver hook
    {
        struct StalledResolveWsClient final : WsClient {
            using WsClient::WsClient;
        protected:
            void start_resolve(uint64_t) override {
                // Intentionally never invoke on_resolve to simulate stalled DNS
            }
        };

        std::weak_ptr<WsClient> weak_client;
        std::string err_text;
        std::chrono::milliseconds elapsed{0};
        {
            net::io_context ioc;
            ssl::context ctx{ssl::context::tls_client};
            auto client = std::make_shared<StalledResolveWsClient>(
                ioc, ctx, [](std::string_view, int64_t) {});
            weak_client = client;

            client->set_resolve_timeout(std::chrono::milliseconds{50});

            net::steady_timer close_timer(ioc, std::chrono::milliseconds{120});
            close_timer.async_wait([&client](beast::error_code ec) {
                if (!ec) client->close();
            });

            {
                StreamRedirect err_capture(std::cerr);
                const auto t0 = std::chrono::steady_clock::now();
                client->run("stalled.invalid", "443", "/ws", "{}");
                ioc.run();
                elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                    std::chrono::steady_clock::now() - t0);
                err_text = err_capture.str();
            }

            client.reset();
        }
        check(err_text.find("resolve timeout") != std::string::npos,
              "WsClient resolve timeout: logs 'resolve timeout' and schedules reconnect");
        check(elapsed.count() >= 40 && elapsed.count() < 1000,
              "WsClient resolve timeout: fired promptly and close() drained ioc naturally",
              "elapsed_ms=" + std::to_string(elapsed.count()));
        check(weak_client.expired(), "WsClient resolve timeout: weak_ptr expired cleanly");
    }

    // 6.4 Exact-deadline watchdog expiry (re-arms on message, fires near exact timeout)
    {
        std::weak_ptr<WsClient> weak_client;
        std::chrono::steady_clock::time_point msg_ts{};
        std::chrono::steady_clock::time_point disc_ts{};
        bool got_msg = false;
        bool got_disconnect = false;
        std::string err_text;
        {
            net::io_context ioc;
            ssl::context client_ssl{ssl::context::tls_client};
            client_ssl.set_verify_mode(ssl::verify_none);

            tcp::acceptor acceptor(ioc, tcp::endpoint(net::ip::make_address("127.0.0.1"), 0));
            const uint16_t port = acceptor.local_endpoint().port();

            auto server = std::make_shared<LoopbackWsServer>(ioc, server_ssl);
            auto delay_timer = std::make_shared<net::steady_timer>(ioc);
            auto keep_timer = std::make_shared<net::steady_timer>(ioc);

            std::shared_ptr<WsClient> client;
            client = std::make_shared<WsClient>(
                ioc, client_ssl,
                [&](std::string_view, int64_t) {
                    got_msg = true;
                    msg_ts = std::chrono::steady_clock::now();
                },
                [&]() {
                    got_disconnect = true;
                    disc_ts = std::chrono::steady_clock::now();
                    keep_timer->cancel();
                    client->close();
                });
            weak_client = client;
            TestAccess::set_intervals_ms(
                *client, std::chrono::milliseconds{5000}, std::chrono::milliseconds{120});

            server->start(acceptor, [server, delay_timer, keep_timer](beast::error_code ec) {
                if (ec) return;
                server->read_next([server, delay_timer, keep_timer](
                                      beast::error_code r_ec, std::string) {
                    if (r_ec) return;
                    delay_timer->expires_after(std::chrono::milliseconds{60});
                    delay_timer->async_wait([server, keep_timer](beast::error_code t_ec) {
                        if (t_ec) return;
                        server->write_text(R"({"ok":1})", [server, keep_timer](beast::error_code) {
                            keep_timer->expires_after(std::chrono::seconds{2});
                            keep_timer->async_wait([server](beast::error_code) {});
                        });
                    });
                });
            });

            {
                StreamRedirect log_out(std::cout);
                StreamRedirect log_err(std::cerr);
                client->run("127.0.0.1", std::to_string(port), "/ws", R"({"sub":1})");
                ioc.run();
                err_text = log_err.str();
            }

            client.reset();
            server.reset();
        }
        const auto after_msg_ms =
            std::chrono::duration_cast<std::chrono::milliseconds>(disc_ts - msg_ts).count();
        check(got_msg && got_disconnect, "WsClient watchdog: received message then disconnected");
        check(err_text.find("watchdog timeout") != std::string::npos,
              "WsClient watchdog: logged 'watchdog timeout'");
        check(after_msg_ms >= 100 && after_msg_ms <= 600,
              "WsClient watchdog: expired near exact 120ms deadline after last message",
              "after_msg_ms=" + std::to_string(after_msg_ms));
        check(weak_client.expired(), "WsClient watchdog: weak_ptr expired cleanly");
    }

    // 6.5 Graceful close() draining io_context naturally (responsive, unresponsive, in-flight read)
    {
        // 6.5a Responsive peer receives RFC-6455 Close frame
        std::weak_ptr<WsClient> weak_client;
        bool server_saw_close = false;
        bool got_disconnect = false;
        {
            net::io_context ioc;
            ssl::context client_ssl{ssl::context::tls_client};
            client_ssl.set_verify_mode(ssl::verify_none);

            tcp::acceptor acceptor(ioc, tcp::endpoint(net::ip::make_address("127.0.0.1"), 0));
            const uint16_t port = acceptor.local_endpoint().port();

            auto server = std::make_shared<LoopbackWsServer>(ioc, server_ssl);

            std::shared_ptr<WsClient> client;
            client = std::make_shared<WsClient>(
                ioc, client_ssl,
                [&](std::string_view, int64_t) {
                    client->close();
                    client->close(); // idempotent check
                },
                [&]() { got_disconnect = true; });
            weak_client = client;
            client->set_close_timeout(std::chrono::milliseconds{500});

            server->start(acceptor, [server, &server_saw_close](beast::error_code ec) {
                if (ec) return;
                server->read_next([server, &server_saw_close](beast::error_code r_ec, std::string) {
                    if (r_ec) return;
                    server->write_text(R"({"go":1})",
                                       [server, &server_saw_close](beast::error_code w_ec) {
                                           if (w_ec) return;
                                           server->read_next([server, &server_saw_close](
                                                                 beast::error_code c_ec,
                                                                 std::string) {
                                               server_saw_close =
                                                   (c_ec == websocket::error::closed);
                                           });
                                       });
                });
            });

            {
                StreamRedirect log_out(std::cout);
                client->run("127.0.0.1", std::to_string(port), "/ws", R"({"sub":1})");
                ioc.run();
            }

            client.reset();
            server.reset();
        }
        check(server_saw_close, "WsClient close(): responsive peer received RFC-6455 close frame");
        check(!got_disconnect,
              "WsClient close(): graceful close does not trigger reconnect/on_disconnect");
        check(weak_client.expired(), "WsClient close(): responsive weak_ptr expired cleanly");

        // 6.5b Unresponsive peer triggers close_timeout_ fallback and drains ioc naturally
        std::weak_ptr<WsClient> weak_unresp;
        std::chrono::milliseconds close_elapsed{0};
        {
            net::io_context ioc;
            ssl::context client_ssl{ssl::context::tls_client};
            client_ssl.set_verify_mode(ssl::verify_none);

            tcp::acceptor acceptor(ioc, tcp::endpoint(net::ip::make_address("127.0.0.1"), 0));
            const uint16_t port = acceptor.local_endpoint().port();

            auto server = std::make_shared<LoopbackWsServer>(ioc, server_ssl);
            auto close_start = std::chrono::steady_clock::time_point{};

            std::shared_ptr<WsClient> client;
            client = std::make_shared<WsClient>(
                ioc, client_ssl, [&](std::string_view, int64_t) {
                    close_start = std::chrono::steady_clock::now();
                    client->close();
                });
            weak_unresp = client;
            client->set_close_timeout(std::chrono::milliseconds{80});

            server->start(acceptor, [server](beast::error_code ec) {
                if (ec) return;
                server->read_next([server](beast::error_code r_ec, std::string) {
                    if (r_ec) return;
                    server->write_text(R"({"go":1})", [server](beast::error_code) {});
                });
            });

            {
                StreamRedirect log_out(std::cout);
                client->run("127.0.0.1", std::to_string(port), "/ws", R"({"sub":1})");
                ioc.run();
                close_elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                    std::chrono::steady_clock::now() - close_start);
            }

            client.reset();
            server.reset();
        }
        check(close_elapsed.count() >= 60 && close_elapsed.count() < 1000,
              "WsClient close(): unresponsive peer drained cleanly via close_timeout_ fallback",
              "elapsed_ms=" + std::to_string(close_elapsed.count()));
        check(weak_unresp.expired(), "WsClient close(): unresponsive weak_ptr expired cleanly");

        // 6.5c External timer close() while do_read is actively in flight (matches SIGINT/SIGTERM path)
        std::weak_ptr<WsClient> weak_ext;
        bool ext_server_saw_close = false;
        bool ext_got_disconnect = false;
        {
            net::io_context ioc;
            ssl::context client_ssl{ssl::context::tls_client};
            client_ssl.set_verify_mode(ssl::verify_none);

            tcp::acceptor acceptor(ioc, tcp::endpoint(net::ip::make_address("127.0.0.1"), 0));
            const uint16_t port = acceptor.local_endpoint().port();

            auto server = std::make_shared<LoopbackWsServer>(ioc, server_ssl);
            auto close_timer = std::make_shared<net::steady_timer>(ioc);

            std::shared_ptr<WsClient> client;
            client = std::make_shared<WsClient>(
                ioc, client_ssl,
                [&](std::string_view, int64_t) {
                    close_timer->expires_after(std::chrono::milliseconds{25});
                    close_timer->async_wait([&client](beast::error_code ec) {
                        if (!ec) client->close();
                    });
                },
                [&]() { ext_got_disconnect = true; });
            weak_ext = client;
            client->set_close_timeout(std::chrono::milliseconds{500});

            server->start(acceptor, [server, &ext_server_saw_close](beast::error_code ec) {
                if (ec) return;
                server->read_next([server, &ext_server_saw_close](beast::error_code r_ec, std::string) {
                    if (r_ec) return;
                    server->write_text(
                        R"({"go":1})", [server, &ext_server_saw_close](beast::error_code w_ec) {
                            if (w_ec) return;
                            server->read_next([server, &ext_server_saw_close](
                                                  beast::error_code c_ec, std::string) {
                                ext_server_saw_close = (c_ec == websocket::error::closed);
                            });
                        });
                });
            });

            {
                StreamRedirect log_out(std::cout);
                client->run("127.0.0.1", std::to_string(port), "/ws", R"({"sub":1})");
                ioc.run();
            }

            client.reset();
            server.reset();
        }
        check(ext_server_saw_close,
              "WsClient close() [in-flight read]: responsive peer received RFC-6455 close frame");
        check(!ext_got_disconnect,
              "WsClient close() [in-flight read]: graceful close does not trigger reconnect/on_disconnect");
        check(weak_ext.expired(), "WsClient close() [in-flight read]: weak_ptr expired cleanly");
    }

    // 6.6 set_intervals clamps non-positive values strictly to >= 1s
    {
        net::io_context ioc;
        ssl::context ctx{ssl::context::tls_client};
        auto client = std::make_shared<WsClient>(ioc, ctx, [](std::string_view, int64_t) {});
        client->set_intervals(std::chrono::seconds{0}, std::chrono::seconds{-5});
        check_eq(TestAccess::ping_interval(*client).count(), int64_t{1000},
                 "WsClient set_intervals clamps ping_interval 0s -> 1000ms");
        check_eq(TestAccess::watchdog_timeout(*client).count(), int64_t{1000},
                 "WsClient set_intervals clamps watchdog_timeout -5s -> 1000ms");
    }

    // 6.7 Periodic ping timer sends multiple pings cleanly
    {
        std::weak_ptr<WsClient> weak_ping;
        int ping_count = 0;
        {
            net::io_context ioc;
            ssl::context client_ssl{ssl::context::tls_client};
            client_ssl.set_verify_mode(ssl::verify_none);

            tcp::acceptor acceptor(ioc, tcp::endpoint(net::ip::make_address("127.0.0.1"), 0));
            const uint16_t port = acceptor.local_endpoint().port();

            auto server = std::make_shared<LoopbackWsServer>(ioc, server_ssl);
            auto client = std::make_shared<WsClient>(
                ioc, client_ssl, [](std::string_view, int64_t) {});
            weak_ping = client;
            TestAccess::set_intervals_ms(
                *client, std::chrono::milliseconds{40}, std::chrono::milliseconds{5000});

            net::steady_timer guard(ioc, std::chrono::seconds{5});
            guard.async_wait([&client](beast::error_code ec) {
                if (!ec) client->close();
            });

            server->start(acceptor, [server, &client, &guard, &ping_count](beast::error_code ec) {
                if (ec) return;
                server->read_next([server, &client, &guard, &ping_count](
                                      beast::error_code r_ec, std::string) {
                    if (r_ec) return;
                    server->read_next([server, &client, &guard, &ping_count](
                                          beast::error_code p1_ec, std::string p1) {
                        if (p1_ec || p1 != "ping") return;
                        ++ping_count;
                        server->read_next([server, &client, &guard, &ping_count](
                                              beast::error_code p2_ec, std::string p2) {
                            if (!p2_ec && p2 == "ping") ++ping_count;
                            guard.cancel();
                            client->close();
                        });
                    });
                });
            });

            {
                StreamRedirect log_out(std::cout);
                client->run("127.0.0.1", std::to_string(port), "/ws", R"({"sub":1})", "ping");
                ioc.run();
            }
            client.reset();
            server.reset();
        }
        check_eq(ping_count, 2, "WsClient periodic ping timer delivered 2 consecutive pings");
        check(weak_ping.expired(), "WsClient periodic ping timer: weak_ptr expired cleanly");
    }

    // 6.8 Watchdog expiry + exponential backoff across reconnects
    {
        std::weak_ptr<WsClient> weak_backoff;
        int accepts = 0;
        std::string err_str;
        {
            net::io_context ioc;
            ssl::context client_ssl{ssl::context::tls_client};
            client_ssl.set_verify_mode(ssl::verify_none);

            tcp::acceptor acceptor(ioc, tcp::endpoint(net::ip::make_address("127.0.0.1"), 0));
            const uint16_t port = acceptor.local_endpoint().port();

            auto client = std::make_shared<WsClient>(
                ioc, client_ssl, [](std::string_view, int64_t) {});
            weak_backoff = client;
            TestAccess::set_intervals_ms(
                *client, std::chrono::milliseconds{5000}, std::chrono::milliseconds{60});
            TestAccess::set_reconnect_delays(
                *client, std::chrono::milliseconds{30}, std::chrono::milliseconds{90});

            std::vector<std::shared_ptr<LoopbackWsServer>> held_servers;
            net::steady_timer guard(ioc, std::chrono::seconds{5});
            guard.async_wait([&acceptor, &client](beast::error_code ec) {
                if (!ec) {
                    beast::error_code close_ec;
                    static_cast<void>(acceptor.close(close_ec));
                    client->close();
                }
            });

            std::function<void()> accept_next;
            accept_next = [&]() {
                auto srv = std::make_shared<LoopbackWsServer>(ioc, server_ssl);
                held_servers.push_back(srv);
                srv->start(acceptor, [srv, &accepts, &accept_next, &acceptor, &client, &guard](
                                         beast::error_code ec) {
                    if (ec) return;
                    ++accepts;
                    if (accepts < 3) {
                        accept_next();
                    } else {
                        guard.cancel();
                        beast::error_code close_ec;
                        static_cast<void>(acceptor.close(close_ec));
                        client->close();
                    }
                });
            };
            accept_next();

            {
                StreamRedirect log_out(std::cout);
                StreamRedirect log_err(std::cerr);
                client->run("127.0.0.1", std::to_string(port), "/ws", R"({"sub":1})");
                ioc.run();
                err_str = log_err.str();
            }

            held_servers.clear();
            client.reset();
        }
        check_eq(accepts, 3, "WsClient watchdog backoff: accepted 3 sequential connections");
        check(err_str.find("reconnecting in 30ms...") != std::string::npos &&
                  err_str.find("reconnecting in 60ms...") != std::string::npos,
              "WsClient watchdog backoff: delay doubled from 30ms to 60ms", err_str);
        check(weak_backoff.expired(), "WsClient watchdog backoff: weak_ptr expired cleanly");
    }

    // 6.9 Oversized frame (> 1 MiB) rejected without delivering payload
    {
        std::weak_ptr<WsClient> weak_big;
        bool got_msg = false;
        bool got_disconnect = false;
        std::string err_str;
        {
            net::io_context ioc;
            ssl::context client_ssl{ssl::context::tls_client};
            client_ssl.set_verify_mode(ssl::verify_none);

            tcp::acceptor acceptor(ioc, tcp::endpoint(net::ip::make_address("127.0.0.1"), 0));
            const uint16_t port = acceptor.local_endpoint().port();

            auto server = std::make_shared<LoopbackWsServer>(ioc, server_ssl);
            std::shared_ptr<WsClient> client;
            client = std::make_shared<WsClient>(
                ioc, client_ssl,
                [&](std::string_view, int64_t) { got_msg = true; },
                [&]() {
                    got_disconnect = true;
                    client->close();
                });
            weak_big = client;

            net::steady_timer guard(ioc, std::chrono::seconds{5});
            guard.async_wait([&client](beast::error_code ec) {
                if (!ec) client->close();
            });

            server->start(acceptor, [server, &guard](beast::error_code ec) {
                if (ec) return;
                server->read_next([server, &guard](beast::error_code r_ec, std::string) {
                    if (r_ec) return;
                    std::string oversized(WsClient::DEFAULT_MAX_FRAME_BYTES + 1, 'X');
                    server->write_text(std::move(oversized), [server, &guard](beast::error_code) {
                        guard.cancel();
                        server->read_next([server](beast::error_code, std::string) {});
                    });
                });
            });

            {
                StreamRedirect log_out(std::cout);
                StreamRedirect log_err(std::cerr);
                client->run("127.0.0.1", std::to_string(port), "/ws", R"({"sub":1})");
                ioc.run();
                err_str = log_err.str();
            }

            client.reset();
            server.reset();
        }
        check(!got_msg, "WsClient oversized frame (>1 MiB): payload not delivered");
        check(got_disconnect, "WsClient oversized frame (>1 MiB): triggers disconnect");
        check(err_str.find("[ws error] read:") != std::string::npos,
              "WsClient oversized frame (>1 MiB): logs read error", err_str);
        check(weak_big.expired(), "WsClient oversized frame (>1 MiB): weak_ptr expired cleanly");
    }

    // 6.10 write_queue_ overflow bound & concurrent read+write fail() retiring_sessions_
    {
        // 6.10a write_queue_ overflow bound with read+write in flight
        std::weak_ptr<WsClient> weak_wq;
        bool got_disconnect = false;
        std::size_t retiring_count_seen = 0;
        uint32_t max_in_flight_seen = 0;
        std::size_t retiring_count_after = 999;
        std::string err_str;
        {
            net::io_context ioc;
            ssl::context client_ssl{ssl::context::tls_client};
            client_ssl.set_verify_mode(ssl::verify_none);

            tcp::acceptor acceptor(ioc, tcp::endpoint(net::ip::make_address("127.0.0.1"), 0));
            const uint16_t port = acceptor.local_endpoint().port();

            auto server = std::make_shared<LoopbackWsServer>(ioc, server_ssl);
            auto fire_timer = std::make_shared<net::steady_timer>(ioc);

            std::shared_ptr<WsClient> client;
            client = std::make_shared<WsClient>(
                ioc, client_ssl,
                [&](std::string_view, int64_t) {
                    fire_timer->expires_after(std::chrono::milliseconds{10});
                    fire_timer->async_wait([&client](beast::error_code ec) {
                        if (ec) return;
                        client->send_text("m1");
                        client->send_text("m2");
                        client->send_text("m3");
                        client->send_text("m4");
                        client->send_text("m5"); // exceeds max_write_queue(4) -> fail()
                    });
                },
                [&]() {
                    got_disconnect = true;
                    retiring_count_seen = TestAccess::retiring_session_count(*client);
                    max_in_flight_seen = TestAccess::max_retiring_in_flight(*client);
                    client->close();
                });
            weak_wq = client;
            client->set_max_write_queue(4);

            server->start(acceptor, [server](beast::error_code ec) {
                if (ec) return;
                server->read_next([server](beast::error_code r_ec, std::string) {
                    if (r_ec) return;
                    server->write_text(R"({"ready":1})", [server](beast::error_code) {});
                });
            });

            {
                StreamRedirect log_out(std::cout);
                StreamRedirect log_err(std::cerr);
                client->run("127.0.0.1", std::to_string(port), "/ws", R"({"sub":1})");
                ioc.run();
                err_str = log_err.str();
            }

            retiring_count_after = TestAccess::retiring_session_count(*client);
            client.reset();
            server.reset();
        }
        check(got_disconnect, "WsClient write_queue_ overflow: triggers disconnect");
        check(err_str.find("write queue overflow") != std::string::npos,
              "WsClient write_queue_ overflow: logs 'write queue overflow'", err_str);
        check(retiring_count_seen >= 1 && max_in_flight_seen >= 2,
              "WsClient write_queue_ overflow: retiring_sessions_ tracks concurrent read+write (in_flight >= 2)",
              "retiring=" + std::to_string(retiring_count_seen) +
                  ", max_in_flight=" + std::to_string(max_in_flight_seen));
        check_eq(retiring_count_after, std::size_t{0},
                 "WsClient write_queue_ overflow: retiring_sessions_ drained to 0");
        check(weak_wq.expired(), "WsClient write_queue_ overflow: weak_ptr expired cleanly");

        // 6.10b Explicit fail()/reconnect() with concurrent read + write in flight
        std::weak_ptr<WsClient> weak_rw;
        bool rw_disconnect = false;
        std::size_t rw_retiring_seen = 0;
        uint32_t rw_in_flight_seen = 0;
        std::size_t rw_retiring_after = 999;
        {
            net::io_context ioc;
            ssl::context client_ssl{ssl::context::tls_client};
            client_ssl.set_verify_mode(ssl::verify_none);

            tcp::acceptor acceptor(ioc, tcp::endpoint(net::ip::make_address("127.0.0.1"), 0));
            const uint16_t port = acceptor.local_endpoint().port();

            auto server = std::make_shared<LoopbackWsServer>(ioc, server_ssl);
            auto fire_timer = std::make_shared<net::steady_timer>(ioc);

            std::shared_ptr<WsClient> client;
            client = std::make_shared<WsClient>(
                ioc, client_ssl,
                [&](std::string_view, int64_t) {
                    fire_timer->expires_after(std::chrono::milliseconds{10});
                    fire_timer->async_wait([&client](beast::error_code ec) {
                        if (ec) return;
                        client->send_text("inflight");
                        client->reconnect("concurrent rw");
                    });
                },
                [&]() {
                    rw_disconnect = true;
                    rw_retiring_seen = TestAccess::retiring_session_count(*client);
                    rw_in_flight_seen = TestAccess::max_retiring_in_flight(*client);
                    client->close();
                });
            weak_rw = client;

            server->start(acceptor, [server](beast::error_code ec) {
                if (ec) return;
                server->read_next([server](beast::error_code r_ec, std::string) {
                    if (r_ec) return;
                    server->write_text(R"({"ready":1})", [server](beast::error_code) {});
                });
            });

            {
                StreamRedirect log_out(std::cout);
                StreamRedirect log_err(std::cerr);
                client->run("127.0.0.1", std::to_string(port), "/ws", R"({"sub":1})");
                ioc.run();
            }

            rw_retiring_after = TestAccess::retiring_session_count(*client);
            client.reset();
            server.reset();
        }
        check(rw_disconnect, "WsClient concurrent rw fail(): triggers disconnect");
        check(rw_retiring_seen >= 1 && rw_in_flight_seen >= 2,
              "WsClient concurrent rw fail(): retiring_sessions_ tracks in_flight >= 2",
              "retiring=" + std::to_string(rw_retiring_seen) +
                  ", max_in_flight=" + std::to_string(rw_in_flight_seen));
        check_eq(rw_retiring_after, std::size_t{0},
                 "WsClient concurrent rw fail(): retiring_sessions_ drained to 0");
        check(weak_rw.expired(), "WsClient concurrent rw fail(): weak_ptr expired cleanly");
    }

    // 6.11 TLS ssl::verify_peer failure against untrusted self-signed cert
    {
        std::weak_ptr<WsClient> weak_tls;
        bool got_disconnect = false;
        std::string err_str;
        {
            net::io_context ioc;
            ssl::context client_ssl{ssl::context::tls_client};
            client_ssl.set_verify_mode(ssl::verify_peer);

            tcp::acceptor acceptor(ioc, tcp::endpoint(net::ip::make_address("127.0.0.1"), 0));
            const uint16_t port = acceptor.local_endpoint().port();

            auto server = std::make_shared<LoopbackWsServer>(ioc, server_ssl);
            auto client = std::make_shared<WsClient>(
                ioc, client_ssl, [](std::string_view, int64_t) {},
                [&]() { got_disconnect = true; });
            weak_tls = client;

            auto guard = std::make_shared<net::steady_timer>(ioc, std::chrono::seconds{2});
            guard->async_wait([&client](beast::error_code ec) {
                if (!ec) client->close();
            });
            auto close_delay = std::make_shared<net::steady_timer>(ioc);

            StreamRedirect log_out(std::cout);
            StreamRedirect log_err(std::cerr);
            server->start(acceptor, [server, close_delay, guard, &client](beast::error_code) {
                close_delay->expires_after(std::chrono::milliseconds{30});
                close_delay->async_wait([guard, &client](beast::error_code t_ec) {
                    if (t_ec) return;
                    guard->cancel();
                    client->close();
                });
            });

            client->run("127.0.0.1", std::to_string(port), "/ws", R"({"sub":1})");
            ioc.run();
            err_str = log_err.str();

            client.reset();
            server.reset();
        }
        check(err_str.find("[ws error] ssl_handshake:") != std::string::npos,
              "WsClient verify_peer: self-signed cert routed through ssl_handshake failure",
              err_str);
        check(!got_disconnect, "WsClient verify_peer: never transitioned to connected");
        check(weak_tls.expired(), "WsClient verify_peer: weak_ptr expired cleanly");
    }

    // 6.12 TCP on_connect refusal against closed loopback port
    {
        std::weak_ptr<WsClient> weak_refused;
        std::string err_str;
        {
            net::io_context ioc;
            ssl::context client_ssl{ssl::context::tls_client};
            client_ssl.set_verify_mode(ssl::verify_none);

            uint16_t closed_port = 0;
            {
                tcp::acceptor probe(ioc, tcp::endpoint(net::ip::make_address("127.0.0.1"), 0));
                closed_port = probe.local_endpoint().port();
            }

            auto client = std::make_shared<WsClient>(
                ioc, client_ssl, [](std::string_view, int64_t) {});
            weak_refused = client;

            auto guard = std::make_shared<net::steady_timer>(ioc, std::chrono::seconds{2});
            auto poll = std::make_shared<net::steady_timer>(ioc);
            guard->async_wait([poll, &client](beast::error_code ec) {
                if (!ec) {
                    poll->cancel();
                    client->close();
                }
            });

            StreamRedirect log_out(std::cout);
            StreamRedirect log_err(std::cerr);
            poll_until(
                poll,
                [&log_err]() {
                    return log_err.str().find("[ws error] connect:") != std::string::npos;
                },
                [guard, &client]() {
                    guard->cancel();
                    client->close();
                });

            client->run("127.0.0.1", std::to_string(closed_port), "/ws", R"({"sub":1})");
            ioc.run();
            err_str = log_err.str();

            client.reset();
        }
        check(err_str.find("[ws error] connect:") != std::string::npos,
              "WsClient connect refusal: routes through on_connect failure", err_str);
        check(weak_refused.expired(), "WsClient connect refusal: weak_ptr expired cleanly");
    }

    // 6.13 Non-WS HTTP 404 on_handshake failure (raw ssl_stream responder, no beast/http.hpp)
    {
        std::weak_ptr<WsClient> weak_404;
        std::string err_str;
        {
            net::io_context ioc;
            ssl::context client_ssl{ssl::context::tls_client};
            client_ssl.set_verify_mode(ssl::verify_none);

            tcp::acceptor acceptor(ioc, tcp::endpoint(net::ip::make_address("127.0.0.1"), 0));
            const uint16_t port = acceptor.local_endpoint().port();

            auto client = std::make_shared<WsClient>(
                ioc, client_ssl, [](std::string_view, int64_t) {});
            weak_404 = client;

            auto raw_stream = std::make_shared<beast::ssl_stream<beast::tcp_stream>>(ioc, server_ssl);
            auto req_buf = std::make_shared<beast::flat_buffer>();
            auto resp = std::make_shared<const std::string>(
                "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");

            auto guard = std::make_shared<net::steady_timer>(ioc, std::chrono::seconds{2});
            auto poll = std::make_shared<net::steady_timer>(ioc);
            guard->async_wait([poll, &client](beast::error_code ec) {
                if (!ec) {
                    poll->cancel();
                    client->close();
                }
            });

            StreamRedirect log_out(std::cout);
            StreamRedirect log_err(std::cerr);

            acceptor.async_accept(
                beast::get_lowest_layer(*raw_stream).socket(),
                [raw_stream, req_buf, resp, poll, guard, &client, &log_err](beast::error_code ec) {
                    if (ec) return;
                    raw_stream->async_handshake(
                        ssl::stream_base::server,
                        [raw_stream, req_buf, resp, poll, guard, &client, &log_err](
                            beast::error_code ssl_ec) {
                            if (ssl_ec) return;
                            net::async_read_until(
                                *raw_stream, *req_buf, "\r\n\r\n",
                                [raw_stream, req_buf, resp, poll, guard, &client, &log_err](
                                    beast::error_code r_ec, std::size_t) {
                                    if (r_ec) return;
                                    net::async_write(
                                        *raw_stream, net::buffer(*resp),
                                        [raw_stream, poll, guard, &client, &log_err](
                                            beast::error_code, std::size_t) {
                                            poll_until(
                                                poll,
                                                [&log_err]() {
                                                    return log_err.str().find(
                                                               "[ws error] ws_handshake:") !=
                                                           std::string::npos;
                                                },
                                                [guard, &client]() {
                                                    guard->cancel();
                                                    client->close();
                                                });
                                        });
                                });
                        });
                });

            client->run("127.0.0.1", std::to_string(port), "/missing", R"({"sub":1})");
            ioc.run();
            err_str = log_err.str();

            client.reset();
        }
        check(err_str.find("[ws error] ws_handshake:") != std::string::npos,
              "WsClient HTTP 404: routes through on_handshake failure", err_str);
        check(weak_404.expired(), "WsClient HTTP 404: weak_ptr expired cleanly");
    }

    // 6.14 Multi-message write_queue_ ordered draining (>= 3 frames)
    {
        std::weak_ptr<WsClient> weak_ord;
        std::vector<std::string> frames;
        {
            net::io_context ioc;
            ssl::context client_ssl{ssl::context::tls_client};
            client_ssl.set_verify_mode(ssl::verify_none);

            tcp::acceptor acceptor(ioc, tcp::endpoint(net::ip::make_address("127.0.0.1"), 0));
            const uint16_t port = acceptor.local_endpoint().port();

            auto server = std::make_shared<LoopbackWsServer>(ioc, server_ssl);
            std::shared_ptr<WsClient> client;
            client = std::make_shared<WsClient>(
                ioc, client_ssl, [&](std::string_view, int64_t) {
                    client->send_text("frame-1");
                    client->send_text("frame-2");
                    client->send_text("frame-3");
                    client->send_text("frame-4");
                });
            weak_ord = client;

            net::steady_timer guard(ioc, std::chrono::seconds{5});
            guard.async_wait([&client](beast::error_code ec) {
                if (!ec) client->close();
            });

            std::function<void()> read_frames;
            read_frames = [&]() {
                server->read_next([server, &frames, &read_frames, &guard, &client](
                                      beast::error_code r_ec, std::string msg) {
                    if (r_ec) return;
                    frames.push_back(std::move(msg));
                    if (frames.size() < 4) {
                        read_frames();
                    } else {
                        guard.cancel();
                        client->close();
                        server->read_next([server](beast::error_code, std::string) {});
                    }
                });
            };

            server->start(acceptor, [server, &read_frames](beast::error_code ec) {
                if (ec) return;
                server->read_next([server, &read_frames](beast::error_code r_ec, std::string) {
                    if (r_ec) return;
                    server->write_text(R"({"go":1})", [server, &read_frames](beast::error_code w_ec) {
                        if (!w_ec) read_frames();
                    });
                });
            });

            {
                StreamRedirect log_out(std::cout);
                client->run("127.0.0.1", std::to_string(port), "/ws", R"({"sub":1})");
                ioc.run();
            }

            client.reset();
            server.reset();
        }
        const std::vector<std::string> expected{"frame-1", "frame-2", "frame-3", "frame-4"};
        check(frames == expected, "WsClient write_queue_: delivers 4 queued frames in FIFO order");
        check(weak_ord.expired(), "WsClient write_queue_ ordering: weak_ptr expired cleanly");
    }

    // 6.15 close() when peer already initiated RFC-6455 close
    {
        std::weak_ptr<WsClient> weak_peer_close;
        bool got_disconnect = false;
        beast::error_code server_close_ec{};
        int accept_count = 0;
        std::string err_str;
        {
            net::io_context ioc;
            ssl::context client_ssl{ssl::context::tls_client};
            client_ssl.set_verify_mode(ssl::verify_none);

            tcp::acceptor acceptor(ioc, tcp::endpoint(net::ip::make_address("127.0.0.1"), 0));
            const uint16_t port = acceptor.local_endpoint().port();

            auto server = std::make_shared<LoopbackWsServer>(ioc, server_ssl);
            std::shared_ptr<WsClient> client;
            client = std::make_shared<WsClient>(
                ioc, client_ssl,
                [](std::string_view, int64_t) {},
                [&]() {
                    got_disconnect = true;
                    client->close();
                });
            weak_peer_close = client;

            net::steady_timer guard(ioc, std::chrono::seconds{5});
            guard.async_wait([&client](beast::error_code ec) {
                if (!ec) client->close();
            });

            server->start(acceptor, [server, &accept_count, &server_close_ec, &guard](
                                        beast::error_code ec) {
                if (ec) return;
                ++accept_count;
                server->read_next([server, &server_close_ec, &guard](
                                      beast::error_code r_ec, std::string) {
                    if (r_ec) return;
                    server->close_ws([server, &server_close_ec, &guard](beast::error_code c_ec) {
                        server_close_ec = c_ec;
                        guard.cancel();
                    });
                });
            });

            {
                StreamRedirect log_out(std::cout);
                StreamRedirect log_err(std::cerr);
                client->run("127.0.0.1", std::to_string(port), "/ws", R"({"sub":1})");
                ioc.run();
                err_str = log_err.str();
            }

            client.reset();
            server.reset();
        }
        check(got_disconnect, "WsClient peer-initiated close: fires on_disconnect");
        check(!server_close_ec, "WsClient peer-initiated close: clean RFC-6455 close handshake",
              server_close_ec.message());
        check(err_str.find("[ws error] read:") != std::string::npos,
              "WsClient peer-initiated close: logs read close", err_str);
        check_eq(accept_count, 1, "WsClient peer-initiated close: zero reconnects after close()");
        check(weak_peer_close.expired(),
              "WsClient peer-initiated close: weak_ptr expired cleanly");
    }

    // 6.16 Zero-copy simdjson::padded_string_view delivery (small & >64 KiB reallocating frames)
    {
        std::weak_ptr<WsClient> weak_pad;
        std::size_t frames_checked = 0;
        bool all_padded_ok = true;
        bool all_parsed_ok = true;
        std::size_t large_len_seen = 0;
        {
            net::io_context ioc;
            ssl::context client_ssl{ssl::context::tls_client};
            client_ssl.set_verify_mode(ssl::verify_none);

            tcp::acceptor acceptor(ioc, tcp::endpoint(net::ip::make_address("127.0.0.1"), 0));
            const uint16_t port = acceptor.local_endpoint().port();

            auto server = std::make_shared<LoopbackWsServer>(ioc, server_ssl);
            simdjson::ondemand::parser json_parser;

            std::shared_ptr<WsClient> client;
            client = std::make_shared<WsClient>(
                ioc, client_ssl,
                [&](simdjson::padded_string_view msg, int64_t) {
                    ++frames_checked;
                    bool padded = msg.has_sufficient_padding() &&
                                  msg.padding() >= simdjson::SIMDJSON_PADDING;
                    if (padded) {
                        for (std::size_t i = 0; i < simdjson::SIMDJSON_PADDING; ++i) {
                            if (msg.data()[msg.size() + i] != '\0') {
                                padded = false;
                                break;
                            }
                        }
                    }
                    all_padded_ok = all_padded_ok && padded;

                    simdjson::ondemand::document doc;
                    std::string_view tag;
                    const bool parsed =
                        (json_parser.iterate(msg).get(doc) == simdjson::SUCCESS &&
                         doc["tag"].get_string().get(tag) == simdjson::SUCCESS &&
                         tag == (frames_checked == 1 ? "small" : "large"));
                    all_parsed_ok = all_parsed_ok && parsed;

                    if (frames_checked == 2) {
                        large_len_seen = msg.size();
                        client->close();
                    }
                });
            weak_pad = client;

            net::steady_timer guard(ioc, std::chrono::seconds{5});
            guard.async_wait([&client](beast::error_code ec) {
                if (!ec) client->close();
            });

            server->start(acceptor, [server, &guard](beast::error_code ec) {
                if (ec) return;
                server->read_next([server, &guard](beast::error_code r_ec, std::string) {
                    if (r_ec) return;
                    const std::string small_json = R"({"tag":"small","n":1})";
                    std::string large_json = R"({"tag":"large","blob":")";
                    large_json.append(WsClient::DEFAULT_READ_BUFFER_RESERVE + 4096, 'a');
                    large_json += R"("})";
                    server->write_text(
                        small_json, [server, large_json = std::move(large_json), &guard](
                                        beast::error_code w1_ec) mutable {
                            if (w1_ec) return;
                            server->write_text(
                                std::move(large_json), [server, &guard](beast::error_code) {
                                    guard.cancel();
                                    server->read_next([server](beast::error_code, std::string) {});
                                });
                        });
                });
            });

            {
                StreamRedirect log_out(std::cout);
                client->run("127.0.0.1", std::to_string(port), "/ws", R"({"sub":1})");
                ioc.run();
            }

            client.reset();
            server.reset();
        }
        check_eq(frames_checked, std::size_t{2},
                 "WsClient padded_string_view: received small and large frames");
        check(large_len_seen > WsClient::DEFAULT_READ_BUFFER_RESERVE,
              "WsClient padded_string_view: large frame exceeded initial reserve",
              "large_len=" + std::to_string(large_len_seen));
        check(all_padded_ok,
              "WsClient padded_string_view: sufficient zero-filled SIMDJSON_PADDING on both frames");
        check(all_parsed_ok,
              "WsClient padded_string_view: direct simdjson::ondemand::parser::iterate succeeded");
        check(weak_pad.expired(),
              "WsClient padded_string_view: weak_ptr expired cleanly");
    }
}

// ============================================================================
// 2. ArbitrageApp Lifecycle, Quarantine & Disconnect Integration Tests
// ============================================================================
void test_arbitrage_app_lifecycle(boost::asio::ssl::context& server_ssl) {
    namespace net = boost::asio;
    namespace beast = boost::beast;
    namespace websocket = beast::websocket;
    using tcp = boost::asio::ip::tcp;
    using namespace test_fixtures;

    std::cout << "\n--- ArbitrageApp Lifecycle Tests (event-driven) ---\n";

    std::ostringstream sig_oss;
    bool okx_saw_close = false;
    bool kraken_saw_close = false;
    std::string okx_close_ec = "none";
    std::string krk_close_ec = "none";
    bool kraken_saw_unsub = false;
    bool kraken_saw_resub = false;
    int app_rc = -1;

    {
        engine::EngineConfig cfg{};
        cfg.taker_fee_bps = {};
        cfg.min_net_spread_bps = 10;
        cfg.signal_cooldown_ns = 0;
        cfg.max_exchange_staleness_ns = 240'000'000; // 240ms

        app::ArbitrageAppOptions opts{};
        opts.verify_peer_tls = false;
        opts.signal_out = &sig_oss;
        opts.close_timeout = std::chrono::milliseconds{300};
        opts.okx_ping_interval = std::chrono::seconds{5};
        opts.okx_watchdog_timeout = std::chrono::seconds{10};
        opts.kraken_ping_interval = std::chrono::seconds{5};
        opts.kraken_watchdog_timeout = std::chrono::seconds{10};

        app::ArbitrageApp application{cfg, std::move(opts)};
        auto& ioc = application.io_context();

        tcp::acceptor okx_acceptor(ioc, tcp::endpoint(net::ip::make_address("127.0.0.1"), 0));
        tcp::acceptor krk_acceptor(ioc, tcp::endpoint(net::ip::make_address("127.0.0.1"), 0));
        application.set_endpoints(
            {"127.0.0.1", std::to_string(okx_acceptor.local_endpoint().port()), "/ws/v5/public"},
            {"127.0.0.1", std::to_string(krk_acceptor.local_endpoint().port()), "/v2"});

        auto okx_srv = std::make_shared<LoopbackWsServer>(ioc, server_ssl);
        auto krk_srv = std::make_shared<LoopbackWsServer>(ioc, server_ssl);

        struct PhaseState {
            bool okx_ready{false};
            bool krk_ready{false};
            bool phase1_started{false};
            bool phase3_sent{false};
        };
        auto st = std::make_shared<PhaseState>();
        auto seq_timer = std::make_shared<net::steady_timer>(ioc);
        auto t_guard = std::make_shared<net::steady_timer>(ioc, std::chrono::seconds{5});

        t_guard->async_wait([&application](beast::error_code ec) {
            if (!ec) application.request_shutdown();
        });

        // On OKX pong after upd3: both sides have processed all events -> shut down cleanly
        okx_srv->set_pong_handler([t_guard, &application]() {
            t_guard->cancel();
            application.request_shutdown();
        });

        // Sequential event-driven progression:
        // 1) Both subscribed -> Kraken snap -> OKX snap (signal #1)
        // 2) Wait 130ms -> Kraken whitespace heartbeat
        // 3) Wait 130ms (~260ms > 240ms staleness gate) -> OKX upd2 (signal #2)
        // 4) Immediately send Kraken bad-CRC update -> triggers unsub + resub
        // 5) Once both unsub and resub arrive -> OKX upd3 (uncrossed, suppressed) -> ping -> shutdown
        auto maybe_start_phase1 = [st, okx_srv, krk_srv, seq_timer]() {
            if (!st->okx_ready || !st->krk_ready || st->phase1_started) return;
            st->phase1_started = true;

            const std::vector<KrakenLevelStr> bids = {{"2020.0", "2.0"}};
            const std::vector<KrakenLevelStr> asks = {{"2021.0", "2.0"}};
            const std::string k_snap = build_kraken_book_json(
                "snapshot", "ETH/EUR", bids, asks, compute_kraken_crc_decimal(asks, bids));
            krk_srv->write_text(k_snap, [okx_srv, krk_srv, seq_timer](beast::error_code w1_ec) {
                if (w1_ec) return;
                const std::string o_snap = build_okx_book_json(
                    "snapshot", "ETH-EUR", {{"1999.0", "2.0"}}, {{"2000.0", "2.0"}}, 1, -1);
                okx_srv->write_text(o_snap, [okx_srv, krk_srv, seq_timer](beast::error_code w2_ec) {
                    if (w2_ec) return;
                    seq_timer->expires_after(std::chrono::milliseconds{130});
                    seq_timer->async_wait([okx_srv, krk_srv, seq_timer](beast::error_code t1_ec) {
                        if (t1_ec) return;
                        krk_srv->write_text(
                            R"({"channel": "heartbeat"})",
                            [okx_srv, krk_srv, seq_timer](beast::error_code hb_ec) {
                                if (hb_ec) return;
                                seq_timer->expires_after(std::chrono::milliseconds{130});
                                seq_timer->async_wait(
                                    [okx_srv, krk_srv](beast::error_code t2_ec) {
                                        if (t2_ec) return;
                                        const std::string upd2 = build_okx_book_json(
                                            "update", "ETH-EUR", {}, {{"1999.5", "2.0"}}, 2, 1);
                                        okx_srv->write_text(
                                            upd2, [krk_srv](beast::error_code u2_ec) {
                                                if (u2_ec) return;
                                                const std::string bad_upd = build_kraken_book_json(
                                                    "update", "ETH/EUR", {{"2025.0", "2.0"}}, {},
                                                    12345U);
                                                krk_srv->write_text(
                                                    bad_upd, [](beast::error_code) {});
                                            });
                                    });
                            });
                    });
                });
            });
        };

        okx_srv->start(okx_acceptor, [okx_srv, st, maybe_start_phase1, &okx_saw_close,
                                      &okx_close_ec](beast::error_code ec) {
            if (ec) return;
            okx_srv->read_next([okx_srv, st, maybe_start_phase1, &okx_saw_close, &okx_close_ec](
                                   beast::error_code r_ec, std::string) {
                if (r_ec) return;
                st->okx_ready = true;
                maybe_start_phase1();
                okx_srv->read_next([okx_srv, &okx_saw_close, &okx_close_ec](
                                       beast::error_code c_ec, std::string) {
                    okx_saw_close = (c_ec == websocket::error::closed);
                    okx_close_ec = c_ec.message();
                });
            });
        });

        std::function<void()> krk_read_loop;
        krk_read_loop = [krk_srv, okx_srv, st, &krk_read_loop, &kraken_saw_close, &krk_close_ec,
                         &kraken_saw_unsub, &kraken_saw_resub]() {
            krk_srv->read_next([krk_srv, okx_srv, st, &krk_read_loop, &kraken_saw_close,
                                &krk_close_ec, &kraken_saw_unsub, &kraken_saw_resub](
                                   beast::error_code r_ec, std::string msg) {
                if (r_ec == websocket::error::closed) {
                    kraken_saw_close = true;
                    krk_close_ec = r_ec.message();
                    return;
                }
                if (r_ec) {
                    krk_close_ec = r_ec.message();
                    return;
                }
                if (msg.find("\"method\":\"unsubscribe\"") != std::string::npos &&
                    msg.find("ETH/EUR") != std::string::npos) {
                    kraken_saw_unsub = true;
                } else if (msg.find("\"method\":\"subscribe\"") != std::string::npos &&
                           msg.find("ETH/EUR") != std::string::npos) {
                    kraken_saw_resub = true;
                }
                if (kraken_saw_unsub && kraken_saw_resub && !st->phase3_sent) {
                    st->phase3_sent = true;
                    const std::string upd3 = build_okx_book_json(
                        "update", "ETH-EUR", {}, {{"1999.25", "2.0"}}, 3, 2);
                    okx_srv->write_text(upd3, [okx_srv](beast::error_code u3_ec) {
                        if (!u3_ec) {
                            okx_srv->send_ping("sync", [](beast::error_code) {});
                        }
                    });
                }
                krk_read_loop();
            });
        };

        krk_srv->start(krk_acceptor, [krk_srv, st, maybe_start_phase1, &krk_read_loop](
                                         beast::error_code ec) {
            if (ec) return;
            krk_srv->read_next([st, maybe_start_phase1, &krk_read_loop](
                                   beast::error_code r_ec, std::string) {
                if (r_ec) return;
                st->krk_ready = true;
                maybe_start_phase1();
                krk_read_loop();
            });
        });

        {
            StreamRedirect log_out(std::cout);
            StreamRedirect log_err(std::cerr);
            app_rc = application.run();
        }

        okx_srv.reset();
        krk_srv.reset();
    }

    const std::string sig_text = sig_oss.str();
    const std::size_t arb_lines =
        count_substring(sig_text, "[ARB] ETH-EUR BUY OKX -> SELL Kraken");

    check_eq(app_rc, 0, "ArbitrageApp lifecycle: run() returns 0 naturally");
    check(arb_lines == std::size_t{2},
          "ArbitrageApp lifecycle: emits baseline (#1) + post-heartbeat (#2), suppresses post-invalidation",
          "arb_lines=" + std::to_string(arb_lines) + "\n" + sig_text);
    check(kraken_saw_unsub && kraken_saw_resub,
          "ArbitrageApp lifecycle: bad CRC32 triggers Kraken unsubscribe + resubscribe");
    check(okx_saw_close && kraken_saw_close,
          "ArbitrageApp lifecycle: graceful shutdown sends RFC-6455 Close to both exchanges",
          "okx=" + std::to_string(okx_saw_close) + " (" + okx_close_ec + "), krk=" +
              std::to_string(kraken_saw_close) + " (" + krk_close_ec + ")");
}

void test_arbitrage_app_quarantine(boost::asio::ssl::context& server_ssl) {
    namespace net = boost::asio;
    namespace beast = boost::beast;
    namespace websocket = beast::websocket;
    using tcp = boost::asio::ip::tcp;
    using namespace test_fixtures;

    std::cout << "\n--- ArbitrageApp Quarantine Recovery Test ---\n";

    std::ostringstream sig_oss;
    std::string err_str;
    bool okx_saw_close = false;
    bool kraken_saw_close = false;
    int unsub_count = 0;
    int resub_count = 0;
    std::chrono::steady_clock::time_point unsub3_ts{};
    std::chrono::steady_clock::time_point resub3_ts{};
    int app_rc = -1;

    {
        engine::EngineConfig cfg{};
        cfg.taker_fee_bps = {};
        cfg.min_net_spread_bps = 10;
        cfg.signal_cooldown_ns = 0;
        cfg.max_exchange_staleness_ns = 5'000'000'000;

        app::ArbitrageAppOptions opts{};
        opts.verify_peer_tls = false;
        opts.signal_out = &sig_oss;
        opts.close_timeout = std::chrono::milliseconds{300};
        opts.quarantine_duration = std::chrono::milliseconds{200};
        opts.quarantine_sweep_interval = std::chrono::milliseconds{25};
        opts.okx_ping_interval = std::chrono::seconds{5};
        opts.okx_watchdog_timeout = std::chrono::seconds{10};
        opts.kraken_ping_interval = std::chrono::seconds{5};
        opts.kraken_watchdog_timeout = std::chrono::seconds{10};

        app::ArbitrageApp application{cfg, std::move(opts)};
        auto& ioc = application.io_context();

        tcp::acceptor okx_acceptor(ioc, tcp::endpoint(net::ip::make_address("127.0.0.1"), 0));
        tcp::acceptor krk_acceptor(ioc, tcp::endpoint(net::ip::make_address("127.0.0.1"), 0));
        application.set_endpoints(
            {"127.0.0.1", std::to_string(okx_acceptor.local_endpoint().port()), "/ws/v5/public"},
            {"127.0.0.1", std::to_string(krk_acceptor.local_endpoint().port()), "/v2"});

        auto okx_srv = std::make_shared<LoopbackWsServer>(ioc, server_ssl);
        auto krk_srv = std::make_shared<LoopbackWsServer>(ioc, server_ssl);

        const std::vector<KrakenLevelStr> bids = {{"2020.0", "2.0"}};
        const std::vector<KrakenLevelStr> asks = {{"2021.0", "2.0"}};
        const std::string valid_k_snap = build_kraken_book_json(
            "snapshot", "ETH/EUR", bids, asks, compute_kraken_crc_decimal(asks, bids));
        const std::string bad_k_snap =
            build_kraken_book_json("snapshot", "ETH/EUR", bids, asks, 12345U);

        struct QState {
            bool okx_ready{false};
            bool krk_ready{false};
            bool started{false};
        };
        auto st = std::make_shared<QState>();
        auto t_guard = std::make_shared<net::steady_timer>(ioc, std::chrono::seconds{5});
        t_guard->async_wait([&application](beast::error_code ec) {
            if (!ec) application.request_shutdown();
        });

        std::weak_ptr<LoopbackWsServer> krk_weak = krk_srv;
        okx_srv->set_pong_handler([krk_weak, valid_k_snap, bad_k_snap]() {
            auto krk = krk_weak.lock();
            if (!krk) return;
            // OKX snapshot is now processed; send valid Kraken snapshot (signal #1),
            // immediately followed by bad-CRC failure #1.
            krk->write_text(valid_k_snap, [krk, bad_k_snap](beast::error_code w1_ec) {
                if (!w1_ec) {
                    krk->write_text(bad_k_snap, [](beast::error_code) {});
                }
            });
        });

        krk_srv->set_pong_handler([t_guard, &application]() {
            t_guard->cancel();
            application.request_shutdown();
        });

        auto maybe_start = [st, okx_srv]() {
            if (!st->okx_ready || !st->krk_ready || st->started) return;
            st->started = true;
            const std::string o_snap = build_okx_book_json(
                "snapshot", "ETH-EUR", {{"1999.0", "2.0"}}, {{"2000.0", "2.0"}}, 1, -1);
            okx_srv->write_text(o_snap, [okx_srv](beast::error_code w_ec) {
                if (!w_ec) {
                    okx_srv->send_ping("ready", [](beast::error_code) {});
                }
            });
        };

        okx_srv->start(okx_acceptor, [okx_srv, st, maybe_start, &okx_saw_close](
                                         beast::error_code ec) {
            if (ec) return;
            okx_srv->read_next([okx_srv, st, maybe_start, &okx_saw_close](
                                   beast::error_code r_ec, std::string) {
                if (r_ec) return;
                st->okx_ready = true;
                maybe_start();
                okx_srv->read_next([okx_srv, &okx_saw_close](beast::error_code c_ec, std::string) {
                    okx_saw_close = (c_ec == websocket::error::closed);
                });
            });
        });

        std::function<void()> krk_read_loop;
        krk_read_loop = [krk_srv, valid_k_snap, bad_k_snap, &krk_read_loop,
                         &kraken_saw_close, &unsub_count, &resub_count,
                         &unsub3_ts, &resub3_ts]() {
            krk_srv->read_next([krk_srv, valid_k_snap, bad_k_snap, &krk_read_loop,
                                &kraken_saw_close, &unsub_count, &resub_count,
                                &unsub3_ts, &resub3_ts](beast::error_code r_ec, std::string msg) {
                if (r_ec == websocket::error::closed) {
                    kraken_saw_close = true;
                    return;
                }
                if (r_ec) return;

                if (msg.find("\"method\":\"unsubscribe\"") != std::string::npos &&
                    msg.find("ETH/EUR") != std::string::npos) {
                    ++unsub_count;
                    if (unsub_count == 3) {
                        unsub3_ts = std::chrono::steady_clock::now();
                        // Send a valid snapshot while quarantined: ArbitrageApp must drop it!
                        krk_srv->write_text(valid_k_snap, [](beast::error_code) {});
                    }
                } else if (msg.find("\"method\":\"subscribe\"") != std::string::npos &&
                           msg.find("ETH/EUR") != std::string::npos) {
                    ++resub_count;
                    if (resub_count == 1 || resub_count == 2) {
                        // Drive consecutive failures #2 and #3
                        krk_srv->write_text(bad_k_snap, [](beast::error_code) {});
                    } else if (resub_count == 3) {
                        resub3_ts = std::chrono::steady_clock::now();
                        krk_srv->write_text(valid_k_snap, [krk_srv](beast::error_code w_ec) {
                            if (!w_ec) {
                                krk_srv->send_ping("done", [](beast::error_code) {});
                            }
                        });
                    }
                }
                krk_read_loop();
            });
        };

        krk_srv->start(krk_acceptor, [krk_srv, st, maybe_start, &krk_read_loop](
                                         beast::error_code ec) {
            if (ec) return;
            krk_srv->read_next([st, maybe_start, &krk_read_loop](
                                   beast::error_code r_ec, std::string) {
                if (r_ec) return;
                st->krk_ready = true;
                maybe_start();
                krk_read_loop();
            });
        });

        {
            StreamRedirect log_out(std::cout);
            StreamRedirect log_err(std::cerr);
            app_rc = application.run();
            err_str = log_err.str();
        }

        okx_srv.reset();
        krk_srv.reset();
    }

    const std::string sig_text = sig_oss.str();
    const std::size_t arb_lines =
        count_substring(sig_text, "[ARB] ETH-EUR BUY OKX -> SELL Kraken");
    const auto quarantine_wait_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(resub3_ts - unsub3_ts).count();

    check_eq(app_rc, 0, "ArbitrageApp quarantine: run() returns 0 naturally");
    check_eq(unsub_count, 3, "ArbitrageApp quarantine: sent 3 unsubscribes");
    check_eq(resub_count, 3, "ArbitrageApp quarantine: sent 3 resubscribes (3rd after expiry)");
    check(quarantine_wait_ms >= 150,
          "ArbitrageApp quarantine: 3rd resubscribe waited for quarantine timer",
          "wait_ms=" + std::to_string(quarantine_wait_ms));
    check(err_str.find("Quarantining ETH-EUR on Kraken") != std::string::npos &&
              err_str.find("Quarantine expired for ETH-EUR on Kraken") != std::string::npos,
          "ArbitrageApp quarantine: logs quarantine start and expiry", err_str);
    check(arb_lines == std::size_t{2},
          "ArbitrageApp quarantine: dropped valid tick during quarantine; emitted baseline + post-release",
          "arb_lines=" + std::to_string(arb_lines) + "\n" + sig_text);
    check(okx_saw_close && kraken_saw_close,
          "ArbitrageApp quarantine: graceful shutdown closed both exchanges");
}

void test_arbitrage_app_okx_disconnect(boost::asio::ssl::context& server_ssl) {
    namespace net = boost::asio;
    namespace beast = boost::beast;
    namespace websocket = beast::websocket;
    using tcp = boost::asio::ip::tcp;
    using namespace test_fixtures;

    std::cout << "\n--- ArbitrageApp OKX Disconnect Invalidation Test ---\n";

    std::ostringstream sig_oss;
    std::string err_str;
    bool kraken_saw_close = false;
    std::string krk_close_ec = "none";
    int app_rc = -1;

    {
        engine::EngineConfig cfg{};
        cfg.taker_fee_bps = {};
        cfg.min_net_spread_bps = 10;
        cfg.signal_cooldown_ns = 0;
        cfg.max_exchange_staleness_ns = 5'000'000'000;

        app::ArbitrageAppOptions opts{};
        opts.verify_peer_tls = false;
        opts.signal_out = &sig_oss;
        opts.close_timeout = std::chrono::milliseconds{300};
        opts.okx_ping_interval = std::chrono::seconds{5};
        opts.okx_watchdog_timeout = std::chrono::seconds{10};
        opts.kraken_ping_interval = std::chrono::seconds{5};
        opts.kraken_watchdog_timeout = std::chrono::seconds{10};

        app::ArbitrageApp application{cfg, std::move(opts)};
        auto& ioc = application.io_context();

        tcp::acceptor okx_acceptor(ioc, tcp::endpoint(net::ip::make_address("127.0.0.1"), 0));
        tcp::acceptor krk_acceptor(ioc, tcp::endpoint(net::ip::make_address("127.0.0.1"), 0));
        application.set_endpoints(
            {"127.0.0.1", std::to_string(okx_acceptor.local_endpoint().port()), "/ws/v5/public"},
            {"127.0.0.1", std::to_string(krk_acceptor.local_endpoint().port()), "/v2"});

        auto okx_srv = std::make_shared<LoopbackWsServer>(ioc, server_ssl);
        auto krk_srv = std::make_shared<LoopbackWsServer>(ioc, server_ssl);

        struct DState {
            bool okx_ready{false};
            bool krk_ready{false};
            bool started{false};
            int krk_pong_stage{0};
        };
        auto st = std::make_shared<DState>();
        auto poll = std::make_shared<net::steady_timer>(ioc);
        auto t_guard = std::make_shared<net::steady_timer>(ioc, std::chrono::seconds{5});
        t_guard->async_wait([poll, &application](beast::error_code ec) {
            if (!ec) {
                poll->cancel();
                application.request_shutdown();
            }
        });

        StreamRedirect log_out(std::cout);
        StreamRedirect log_err(std::cerr);

        const std::vector<KrakenLevelStr> bids = {{"2020.0", "2.0"}};
        const std::vector<KrakenLevelStr> asks = {{"2021.0", "2.0"}};
        const std::string k_snap = build_kraken_book_json(
            "snapshot", "ETH/EUR", bids, asks, compute_kraken_crc_decimal(asks, bids));
        const std::vector<KrakenLevelStr> bids2 = {{"2020.5", "2.0"}, {"2020.0", "2.0"}};
        const std::string k_upd = build_kraken_book_json(
            "update", "ETH/EUR", {{"2020.5", "2.0"}}, {},
            compute_kraken_crc_decimal(asks, bids2));

        std::weak_ptr<LoopbackWsServer> okx_weak = okx_srv;
        std::weak_ptr<LoopbackWsServer> krk_weak = krk_srv;
        okx_srv->set_pong_handler([krk_weak, k_snap]() {
            auto krk = krk_weak.lock();
            if (!krk) return;
            krk->write_text(k_snap, [krk](beast::error_code w_ec) {
                if (!w_ec) {
                    krk->send_ping("snap1", [](beast::error_code) {});
                }
            });
        });

        krk_srv->set_pong_handler([st, okx_weak, krk_weak, &okx_acceptor, poll, t_guard,
                                   &application, &log_err, k_upd]() {
            ++st->krk_pong_stage;
            if (st->krk_pong_stage == 1) {
                beast::error_code close_ec;
                static_cast<void>(okx_acceptor.close(close_ec));
                if (auto okx = okx_weak.lock()) {
                    okx->close_socket();
                }
                poll_until(
                    poll,
                    [&log_err]() {
                        return log_err.str().find("OKX disconnected, local book invalidated") !=
                               std::string::npos;
                    },
                    [krk_weak, k_upd]() {
                        auto krk = krk_weak.lock();
                        if (!krk) return;
                        krk->write_text(k_upd, [krk](beast::error_code w_ec) {
                            if (!w_ec) {
                                krk->send_ping("after_disc", [](beast::error_code) {});
                            }
                        });
                    });
            } else {
                t_guard->cancel();
                application.request_shutdown();
            }
        });

        auto maybe_start = [st, okx_srv]() {
            if (!st->okx_ready || !st->krk_ready || st->started) return;
            st->started = true;
            const std::string o_snap = build_okx_book_json(
                "snapshot", "ETH-EUR", {{"1999.0", "2.0"}}, {{"2000.0", "2.0"}}, 1, -1);
            okx_srv->write_text(o_snap, [okx_srv](beast::error_code w_ec) {
                if (!w_ec) {
                    okx_srv->send_ping("ready", [](beast::error_code) {});
                }
            });
        };

        okx_srv->start(okx_acceptor, [okx_srv, st, maybe_start](beast::error_code ec) {
            if (ec) return;
            okx_srv->read_next([okx_srv, st, maybe_start](beast::error_code r_ec, std::string) {
                if (r_ec) return;
                st->okx_ready = true;
                maybe_start();
                okx_srv->read_next([okx_srv](beast::error_code, std::string) {});
            });
        });

        krk_srv->start(krk_acceptor, [krk_srv, st, maybe_start, &kraken_saw_close, &krk_close_ec](
                                         beast::error_code ec) {
            if (ec) return;
            krk_srv->read_next([krk_srv, st, maybe_start, &kraken_saw_close, &krk_close_ec](
                                   beast::error_code r_ec, std::string) {
                if (r_ec) return;
                st->krk_ready = true;
                maybe_start();
                krk_srv->read_next([krk_srv, &kraken_saw_close, &krk_close_ec](
                                       beast::error_code c_ec, std::string) {
                    kraken_saw_close = (c_ec == websocket::error::closed);
                    krk_close_ec = c_ec.message();
                });
            });
        });

        app_rc = application.run();
        err_str = log_err.str();

        okx_srv.reset();
        krk_srv.reset();
    }

    const std::string sig_text = sig_oss.str();
    const std::size_t arb_lines =
        count_substring(sig_text, "[ARB] ETH-EUR BUY OKX -> SELL Kraken");

    check_eq(app_rc, 0, "ArbitrageApp OKX disconnect: run() returns 0 naturally");
    check(err_str.find("OKX disconnected, local book invalidated") != std::string::npos,
          "ArbitrageApp OKX disconnect: logs OKX invalidation", err_str);
    check(arb_lines == std::size_t{1},
          "ArbitrageApp OKX disconnect: emits only baseline signal; no phantom post-disconnect signal",
          "arb_lines=" + std::to_string(arb_lines) + "\n" + sig_text);
    check(kraken_saw_close, "ArbitrageApp OKX disconnect: Kraken closed gracefully",
          "krk_ec=" + krk_close_ec);
}

} // namespace

int main() {
    boost::asio::ssl::context shared_server_ssl{boost::asio::ssl::context::tls_server};
    if (!install_ephemeral_self_signed_cert(shared_server_ssl)) {
        std::cerr << "[FAIL] Failed to generate shared ephemeral self-signed TLS cert\n";
        return 1;
    }
    check(true, "Generated single shared ephemeral self-signed TLS cert for test run");

    test_ws_client(shared_server_ssl);
    test_arbitrage_app_lifecycle(shared_server_ssl);
    test_arbitrage_app_quarantine(shared_server_ssl);
    test_arbitrage_app_okx_disconnect(shared_server_ssl);
    return test_harness::summarize("Network & app tests summary");
}
