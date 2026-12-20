#pragma once

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <type_traits>

namespace common {

    // Wait-free single-producer, single-consumer ring buffer with cache-line
    // separated indices and cached peer indices to avoid cross-core bouncing.
    template <typename T, std::size_t Capacity>
    class SpscRing {
        static_assert(Capacity >= 2 && (Capacity & (Capacity - 1)) == 0,
                      "SpscRing Capacity must be a power of two >= 2");
        static_assert(std::is_trivially_copyable_v<T>,
                      "SpscRing T must be trivially copyable");

    public:
        SpscRing() = default;
        SpscRing(const SpscRing&) = delete;
        SpscRing& operator=(const SpscRing&) = delete;
        SpscRing(SpscRing&&) = delete;
        SpscRing& operator=(SpscRing&&) = delete;
        ~SpscRing() = default;

        [[nodiscard]] bool try_push(const T& item) noexcept {
            const uint64_t w = write_idx_.load(std::memory_order_relaxed);
            if ((w - cached_read_idx_) >= Capacity) {
                cached_read_idx_ = read_idx_.load(std::memory_order_acquire);
                if ((w - cached_read_idx_) >= Capacity) {
                    return false;
                }
            }
            buffer_[static_cast<std::size_t>(w & MASK)] = item;
            write_idx_.store(w + 1, std::memory_order_release);
            return true;
        }

        [[nodiscard]] bool try_pop(T& out) noexcept {
            const uint64_t r = read_idx_.load(std::memory_order_relaxed);
            if (r == cached_write_idx_) {
                cached_write_idx_ = write_idx_.load(std::memory_order_acquire);
                if (r == cached_write_idx_) {
                    return false;
                }
            }
            out = buffer_[static_cast<std::size_t>(r & MASK)];
            read_idx_.store(r + 1, std::memory_order_release);
            return true;
        }

        [[nodiscard]] bool empty() const noexcept {
            return read_idx_.load(std::memory_order_acquire) ==
                   write_idx_.load(std::memory_order_acquire);
        }

        [[nodiscard]] static constexpr std::size_t capacity() noexcept {
            return Capacity;
        }

    private:
        static constexpr uint64_t MASK = static_cast<uint64_t>(Capacity - 1);

        alignas(64) std::atomic<uint64_t> write_idx_{0};
        uint64_t cached_read_idx_{0};

        alignas(64) std::atomic<uint64_t> read_idx_{0};
        uint64_t cached_write_idx_{0};

        alignas(64) std::array<T, Capacity> buffer_{};
    };

} // namespace common
