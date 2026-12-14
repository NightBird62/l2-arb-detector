#pragma once

#include <array>
#include <cstdint>
#include <string_view>

namespace adapters::exchanges {

    namespace detail {

        inline constexpr std::array<uint32_t, 256> CRC32_TABLE = []() constexpr {
            std::array<uint32_t, 256> table{};
            for (uint32_t i = 0; i < 256; ++i) {
                uint32_t c = i;
                for (int k = 0; k < 8; ++k) {
                    c = (c & 1U) ? (0xEDB88320U ^ (c >> 1U)) : (c >> 1U);
                }
                table[i] = c;
            }
            return table;
        }();

    } // namespace detail

    // Incremental IEEE 802.3 CRC32 update (caller initializes with 0xFFFFFFFFU and finalizes with ^ 0xFFFFFFFFU)
    [[nodiscard]] constexpr uint32_t crc32_update(
        uint32_t crc, std::string_view data) noexcept {
        for (const char c : data) {
            const auto idx = static_cast<uint8_t>((crc ^ static_cast<uint8_t>(c)) & 0xFFU);
            crc = (crc >> 8U) ^ detail::CRC32_TABLE[idx];
        }
        return crc;
    }

} // namespace adapters::exchanges
