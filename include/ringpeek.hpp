#ifndef RINGPEEK_HPP
#define RINGPEEK_HPP

#include "ringpeek.h"

#include <cstddef>
#include <new>
#include <optional>
#include <span>
#include <utility>

namespace ringpeek {

/// Zero-overhead C++23 RAII wrapper around the lock-free `RingPeekF32_1024` C23 ABI.
/// Move-only ownership guarantees deterministic cleanup via `ringpeek_f32_1024_free()`.
class RingBufferF32_1024 final {
public:
    static constexpr std::size_t kCapacity = 1024;

    RingBufferF32_1024() : handle_(ringpeek_f32_1024_new()) {
        if (!handle_) {
            throw std::bad_alloc();
        }
    }

    ~RingBufferF32_1024() noexcept {
        if (handle_) {
            ringpeek_f32_1024_free(handle_);
        }
    }

    RingBufferF32_1024(const RingBufferF32_1024&) = delete;
    RingBufferF32_1024& operator=(const RingBufferF32_1024&) = delete;

    RingBufferF32_1024(RingBufferF32_1024&& other) noexcept
        : handle_(std::exchange(other.handle_, nullptr)) {}

    RingBufferF32_1024& operator=(RingBufferF32_1024&& other) noexcept {
        if (this != &other) {
            if (handle_) {
                ringpeek_f32_1024_free(handle_);
            }
            handle_ = std::exchange(other.handle_, nullptr);
        }
        return *this;
    }

    /// Single-Producer hot path: pushes one f32 sample. Returns false if full.
    [[nodiscard]] bool try_push(float sample) noexcept {
        return ringpeek_f32_1024_push(handle_, sample);
    }

    /// Pushes as many samples from `samples` as fit without blocking; returns count pushed.
    [[nodiscard]] std::size_t push_span(std::span<const float> samples) noexcept {
        std::size_t pushed = 0;
        for (float s : samples) {
            if (!ringpeek_f32_1024_push(handle_, s)) {
                break;
            }
            ++pushed;
        }
        return pushed;
    }

    /// Single-Consumer hot path: pops one f32 sample, or `std::nullopt` if empty.
    [[nodiscard]] std::optional<float> try_pop() noexcept {
        float out = 0.0f;
        if (ringpeek_f32_1024_pop(handle_, &out)) {
            return out;
        }
        return std::nullopt;
    }

    /// Pops up to `dst.size()` samples into `dst`; returns count popped.
    [[nodiscard]] std::size_t pop_span(std::span<float> dst) noexcept {
        std::size_t popped = 0;
        for (float& slot : dst) {
            if (!ringpeek_f32_1024_pop(handle_, &slot)) {
                break;
            }
            ++popped;
        }
        return popped;
    }

    [[nodiscard]] std::size_t size() const noexcept {
        return ringpeek_f32_1024_len(handle_);
    }

    [[nodiscard]] bool empty() const noexcept {
        return size() == 0;
    }

    [[nodiscard]] RingPeekF32_1024* native_handle() noexcept { return handle_; }
    [[nodiscard]] const RingPeekF32_1024* native_handle() const noexcept { return handle_; }

private:
    RingPeekF32_1024* handle_{nullptr};
};

} // namespace ringpeek

#endif // RINGPEEK_HPP
