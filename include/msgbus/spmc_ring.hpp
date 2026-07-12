// include/msgbus/spmc_ring.hpp
#pragma once
#include <cstdint>
#include <cstddef>
#include <type_traits>
#include <bit>       // std::bit_ceil (C++20)
#include <cassert>
#include <concepts>

namespace msgbus {

enum class PollResult { Ok, Empty, Dropped };

template <typename T>
requires std::copyable<T>
class SpmcRing {
private:

    struct Slot {
        std::uint64_t seq_num{UINT64_MAX};
        T data;
    };

    std::size_t capacity;
    std::size_t mask;
    std::uint64_t seq_num;
    Slot* buffer;

public:

    SpmcRing(std::size_t cap) {
        capacity = std::bit_ceil(cap);
        mask = capacity - 1;
        seq_num = 0;
        buffer = new Slot[capacity];
    }

    ~SpmcRing() {
        delete[] buffer;
    }

    void publish(const T& value) {
        std::size_t index = static_cast<std::size_t>(seq_num) & mask;
        buffer[index] = Slot{seq_num, value};
        ++seq_num;
    }

    PollResult try_next(std::uint64_t& cursor, T& out) {
        // not written yet
        if (cursor >= seq_num) {
            return PollResult::Empty;
        }
        // overwritten
        std::uint64_t oldest_seq_num = seq_num <= capacity ? 0 : seq_num - capacity;
        if (cursor < oldest_seq_num) {
            cursor = oldest_seq_num;
            return PollResult::Dropped;
        }
        // valid
        std::size_t index = static_cast<std::size_t>(cursor) & mask;
        out = buffer[index].data;
        ++cursor;
        return PollResult::Ok;
    }
};

} // namespace msgbus