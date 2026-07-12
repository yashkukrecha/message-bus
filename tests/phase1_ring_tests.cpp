// tests/phase1_ring_tests.cpp
#include "msgbus/spmc_ring.hpp"
#include <cassert>
#include <cstdio>
#include <cstdint>

void test_fifo_within_capacity() {
    msgbus::SpmcRing<int> ring(8);
    for (int i = 0; i < 5; ++i) ring.publish(i);

    std::uint64_t cursor = 0;
    int v;
    for (int i = 0; i < 5; ++i) {
        assert(ring.try_next(cursor, v) == msgbus::PollResult::Ok);
        assert(v == i);
    }
    assert(ring.try_next(cursor, v) == msgbus::PollResult::Empty);
    std::puts("test_fifo_within_capacity OK");
}

void test_overwrite_oldest() {
    msgbus::SpmcRing<int> ring(8);
    for (int i = 0; i < 13; ++i) ring.publish(i); // capacity(8) + 5

    std::uint64_t cursor = 0;
    int v;
    int reads = 0;
    bool saw_drop = false;
    while (true) {
        auto r = ring.try_next(cursor, v);
        if (r == msgbus::PollResult::Empty) break;
        if (r == msgbus::PollResult::Dropped) { saw_drop = true; continue; }
        assert(v >= 5); // the first 5 messages (0-4) should be gone
        ++reads;
    }
    assert(saw_drop);
    assert(reads == 8);
    std::puts("test_overwrite_oldest OK");
}

void test_capacity_rounds_up_to_power_of_two() {
    msgbus::SpmcRing<int> ring(10); // should round up to 16 internally
    for (int i = 0; i < 16; ++i) ring.publish(i);
    // if capacity silently stayed at 10, this would overwrite messages
    // that a capacity-16 ring should still have.
    std::uint64_t cursor = 0;
    int v;
    int reads = 0;
    while (ring.try_next(cursor, v) == msgbus::PollResult::Ok) ++reads;
    assert(reads == 16);
    std::puts("test_capacity_rounds_up_to_power_of_two OK");
}

int main() {
    test_fifo_within_capacity();
    test_overwrite_oldest();
    test_capacity_rounds_up_to_power_of_two();
    std::puts("Phase 1: all tests passed");
}