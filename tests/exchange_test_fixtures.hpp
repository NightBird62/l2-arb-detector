#pragma once

#include "adapters/exchanges/crc32.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace test_fixtures {

struct OkxLevelStr {
    std::string price;
    std::string qty;
};

inline std::string build_okx_book_json(
    std::string_view action,
    std::string_view inst_id,
    const std::vector<OkxLevelStr>& bids,
    const std::vector<OkxLevelStr>& asks,
    int64_t seq_id,
    int64_t prev_seq_id,
    std::string_view ts = "1733952000123",
    std::string_view channel = "books") {
    std::ostringstream oss;
    oss << R"({"arg":{"channel":")" << channel << R"(","instId":")" << inst_id
        << R"("},"action":")" << action << R"(","data":[{"asks":[)";
    for (std::size_t i = 0; i < asks.size(); ++i) {
        if (i > 0) oss << ',';
        oss << R"([")" << asks[i].price << R"(",")" << asks[i].qty << R"(","0","1"])";
    }
    oss << R"(],"bids":[)";
    for (std::size_t i = 0; i < bids.size(); ++i) {
        if (i > 0) oss << ',';
        oss << R"([")" << bids[i].price << R"(",")" << bids[i].qty << R"(","0","1"])";
    }
    oss << R"(],"ts":")" << ts << R"(","checksum":0)"
        << R"(,"prevSeqId":)" << prev_seq_id << R"(,"seqId":)" << seq_id << "}]}";
    return oss.str();
}

struct KrakenLevelStr {
    std::string price;
    std::string qty;
};

inline std::string kraken_checksum_token_from_decimal(std::string_view dec) {
    std::string digits;
    digits.reserve(dec.size());
    for (const char c : dec) {
        if (c != '.') {
            digits.push_back(c);
        }
    }
    std::size_t pos = 0;
    while (pos < digits.size() && digits[pos] == '0') {
        ++pos;
    }
    if (pos == digits.size()) {
        return "0";
    }
    return digits.substr(pos);
}

inline uint32_t compute_kraken_crc_from_tokens(
    const std::vector<std::pair<std::string, std::string>>& ask_tokens,
    const std::vector<std::pair<std::string, std::string>>& bid_tokens) {
    uint32_t crc = 0xFFFFFFFFU;
    const std::size_t asks_n = std::min<std::size_t>(ask_tokens.size(), 10);
    for (std::size_t i = 0; i < asks_n; ++i) {
        crc = adapters::exchanges::crc32_update(crc, ask_tokens[i].first);
        crc = adapters::exchanges::crc32_update(crc, ask_tokens[i].second);
    }
    const std::size_t bids_n = std::min<std::size_t>(bid_tokens.size(), 10);
    for (std::size_t i = 0; i < bids_n; ++i) {
        crc = adapters::exchanges::crc32_update(crc, bid_tokens[i].first);
        crc = adapters::exchanges::crc32_update(crc, bid_tokens[i].second);
    }
    return crc ^ 0xFFFFFFFFU;
}

inline uint32_t compute_kraken_crc_decimal(
    const std::vector<KrakenLevelStr>& asks,
    const std::vector<KrakenLevelStr>& bids) {
    std::vector<std::pair<std::string, std::string>> ask_toks;
    std::vector<std::pair<std::string, std::string>> bid_toks;
    ask_toks.reserve(asks.size());
    bid_toks.reserve(bids.size());
    for (const auto& l : asks) {
        ask_toks.emplace_back(
            kraken_checksum_token_from_decimal(l.price),
            kraken_checksum_token_from_decimal(l.qty));
    }
    for (const auto& l : bids) {
        bid_toks.emplace_back(
            kraken_checksum_token_from_decimal(l.price),
            kraken_checksum_token_from_decimal(l.qty));
    }
    return compute_kraken_crc_from_tokens(ask_toks, bid_toks);
}

inline std::string build_kraken_book_json(
    std::string_view type,
    std::string_view symbol,
    const std::vector<KrakenLevelStr>& bids,
    const std::vector<KrakenLevelStr>& asks,
    uint64_t checksum,
    std::string_view timestamp = "2026-12-12T08:49:12.789123Z") {
    std::ostringstream oss;
    oss << R"({"channel":"book","type":")" << type << R"(","data":[{"symbol":")" << symbol
        << R"(","bids":[)";
    for (std::size_t i = 0; i < bids.size(); ++i) {
        if (i > 0) oss << ',';
        oss << R"({"price":)" << bids[i].price << R"(,"qty":)" << bids[i].qty << '}';
    }
    oss << R"(],"asks":[)";
    for (std::size_t i = 0; i < asks.size(); ++i) {
        if (i > 0) oss << ',';
        oss << R"({"price":)" << asks[i].price << R"(,"qty":)" << asks[i].qty << '}';
    }
    oss << R"(],"checksum":)" << checksum;
    if (!timestamp.empty()) {
        oss << R"(,"timestamp":")" << timestamp << '"';
    }
    oss << "}]}";
    return oss.str();
}

} // namespace test_fixtures
