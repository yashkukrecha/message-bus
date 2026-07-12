# Building an In-Process SPMC Overwriting Message Bus — TDD Build Plan

Got it — this version gives you the reasoning and the **target interface**
for each phase in prose (so you know exactly what names/signatures your
code needs to expose), plus the **imports/boilerplate** and **test files**
as real code you can drop in. The actual logic — the ring buffer, the
seqlock, the histogram bucketing, the topic registry — is entirely on you
to write. Run the tests against your implementation; when they pass, the
phase is done.

**Vocabulary, up front:**

- **SPMC** — Single Producer, Multiple Consumer. One thread calls
  `publish()`. Any number of threads call `try_next()`.
- **Ring buffer** — fixed-size array, write position wraps to 0 at the end.
- **Overwrite-oldest** — when full, the producer never blocks; it clobbers
  the oldest unread message instead.
- **Sequence number (`seq`)** — a monotonically increasing counter, one per
  message, that never wraps the way the array index does. It's how a reader
  tells "slot has message #5012" apart from "slot has message #4988 that
  happens to land on the same array cell."
- **Seqlock** — the concurrency pattern used here. The writer stamps a
  version number before and after writing; the reader checks the version
  didn't change during its read, and retries if it did.

---

## Phase 0 — Scaffold

**Goal:** prove the toolchain works before any real logic exists.

```
msgbus/
├── include/
│   └── msgbus/
│       ├── spmc_ring.hpp
│       ├── metrics.hpp
│       └── bus.hpp
├── examples/
│   └── basic_pubsub.cpp
├── tests/
│   └── ring_tests.cpp
├── benchmarks/
│   └── latency_bench.cpp
├── CMakeLists.txt
└── README.md
```

Create each header with just:

```cpp
#pragma once

namespace msgbus {
}
```

Smoke test:

```cpp
// smoke.cpp (repo root, delete after this phase)
#include "msgbus/spmc_ring.hpp"
#include "msgbus/metrics.hpp"
#include "msgbus/bus.hpp"
int main() { return 0; }
```

```bash
g++ -std=c++20 -Iinclude smoke.cpp -o /tmp/smoke && /tmp/smoke && echo OK
```

**Checkpoint:** prints `OK`. Delete `smoke.cpp`.

---

## Phase 1 — `SpmcRing<T>`, single-threaded

**Goal:** get the index math and overwrite semantics right with zero
concurrency in the picture.

### Design constraints to build against

- `T` must be trivially copyable — add a `static_assert` enforcing this.
  Reasoning: v1 copies payloads with no lock and no destructor calls, so
  anything with owning pointers or custom dtors isn't safe here.
- Capacity gets rounded up to the next power of two in the constructor, so
  that slot indexing can use a bitmask (`index & mask`) instead of `%`.
  `std::bit_ceil` (C++20, `<bit>`) does the rounding for you.
- Every slot needs to store the **absolute sequence number** of the message
  it currently holds, not just an "occupied" flag — that's what lets a
  reader distinguish a real message from a stale/overwritten one at the
  same array index across wraps.
- Before anything is published, every slot's stored sequence number should
  be a sentinel value that can never equal a real sequence number (e.g.
  `UINT64_MAX`), so an untouched slot reads back as "empty," not garbage.

### Required interface

You'll need a class, something like `msgbus::SpmcRing<T>`, exposing:

- A constructor taking a requested capacity (rounds up to a power of two
  internally).
- `void publish(const T& value)` — writes the next message.
- Some way for a reader to track its position — a cursor, most naturally a
  `uint64_t` — plus a way to advance it, `PollResult try_next(cursor, T& out)`,
  where `PollResult` is an enum with at least `Ok`, `Empty`, and `Dropped`
  states:
  - `Empty` — the producer hasn't written this far yet.
  - `Ok` — a valid message was copied into `out`; cursor advances by 1.
  - `Dropped` — the message at the old cursor position was overwritten
    before/while being read; cursor should jump forward to the oldest
    still-available message.
- A way to compute "oldest available sequence number" from the current
  write position and capacity — you'll need this both for reader resync and
  for a fresh reader's starting position.

### Imports

```cpp
// include/msgbus/spmc_ring.hpp
#pragma once
#include <cstdint>
#include <cstddef>
#include <type_traits>
#include <bit>       // std::bit_ceil (C++20)
#include <cassert>

namespace msgbus {

enum class PollResult { Ok, Empty, Dropped };

// TODO: your SpmcRing<T> goes here.

} // namespace msgbus
```

### Test cases

```cpp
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
```

```bash
g++ -std=c++20 -Iinclude tests/phase1_ring_tests.cpp -o /tmp/p1 && /tmp/p1
```

---

## Phase 2 — Make it concurrent

**Goal:** the genuinely hard part. Go slow.

### Why release/acquire, specifically

A CPU and compiler are both allowed to reorder memory operations as long as
the reordering isn't observable within a single thread. Across threads,
that freedom is a bug generator: without ordering constraints, a reader
could see an updated `seq` before it sees the updated `payload` that goes
with it.

- **`memory_order_release`** on a store: nothing before it, in program
  order, may be reordered to after it. The producer uses this right after
  writing `payload`, so that once another thread observes the new `seq`,
  it's guaranteed to also observe the new `payload`.
- **`memory_order_acquire`** on a load: nothing after it may be reordered to
  before it. The reader uses this when loading `seq`, so everything it does
  afterward (including reading `payload`) is guaranteed to see the
  producer's writes.
- Release-then-acquire on the same atomic creates a **happens-before**
  edge: everything the producer did before its release-store is visible to
  everything the consumer does after the matching acquire-load. That's the
  entire concurrency contract of this structure. You don't need
  `memory_order_seq_cst` here — release/acquire is sufficient and cheaper.

### The seqlock protocol, as steps

**Producer, per message:**
1. Write `payload` into the slot (plain, non-atomic).
2. Atomically store the message's sequence number into the slot's `seq`
   with `release` ordering — this is the publish moment.
3. Advance the global write position (also `release`).

**Reader, per attempted read:**
1. Atomically load the slot's `seq` with `acquire` → `s1`.
2. If `s1` is the empty sentinel or less than the reader's cursor → `Empty`.
3. Copy `payload` out speculatively.
4. Atomically load `seq` again with `acquire` → `s2`.
5. If `s1 == cursor && s2 == cursor`, the copy is valid — advance cursor,
   return `Ok`.
6. Otherwise the producer lapped the reader mid-copy — resync the cursor to
   the oldest available sequence number, tally the loss, return `Dropped`.

The double-read of `seq` is the crux of the pattern: it's what catches the
producer overwriting this exact slot with a newer message while the reader
was mid-copy of the old one.

### Additional interface for this phase

- `SpmcRing<T>` needs a `Reader` type bundling a cursor and a per-reader
  dropped-count, since cursors can no longer be bare local variables safely
  shared across calls in a multi-threaded context in the same way.
- A `make_reader()` convenience that starts a fresh reader at the oldest
  currently-available message (not at 0) — otherwise a subscriber attaching
  late immediately reports a wall of `Dropped` results.
- Cache-line padding on the slot array and on the write-position counter to
  avoid **false sharing** — two threads touching logically unrelated data
  that happens to sit on the same CPU cache line, causing needless
  cross-core invalidation traffic. `alignas(std::hardware_destructive_interference_size)` (fall back to `alignas(64)` if that constant isn't available) is the tool for this.

### Imports

```cpp
// add to include/msgbus/spmc_ring.hpp
#include <atomic>
#include <new> // std::hardware_destructive_interference_size, if available
```

### Test cases

```cpp
// tests/phase2_concurrency_tests.cpp
#include "msgbus/spmc_ring.hpp"
#include <cassert>
#include <cstdio>
#include <thread>
#include <atomic>
#include <vector>

// Single producer, several readers, run under both a plain build and
// -fsanitize=thread. A TSan warning here means the seqlock has a bug,
// even if the program "looks" like it worked.
void test_multi_reader_no_torn_reads() {
    msgbus::SpmcRing<std::uint64_t> ring(1024);
    constexpr int kReaders = 4;
    constexpr int kMessages = 500'000;

    std::atomic<bool> start{false};
    std::vector<std::thread> readers;
    std::atomic<int> torn_or_out_of_range{0};

    for (int i = 0; i < kReaders; ++i) {
        readers.emplace_back([&] {
            auto r = ring.make_reader();
            while (!start.load(std::memory_order_acquire)) {}
            std::uint64_t v;
            std::uint64_t last = 0;
            bool have_last = false;
            int seen = 0;
            while (seen < 1000) { // sample a chunk; don't need every message
                auto res = ring.try_next(r, v);
                if (res == msgbus::PollResult::Ok) {
                    // the payload here IS the sequence number we published,
                    // so it must never be outside the valid published range.
                    if (v >= kMessages) ++torn_or_out_of_range;
                    if (have_last && v < last) ++torn_or_out_of_range;
                    last = v; have_last = true;
                    ++seen;
                } else if (res == msgbus::PollResult::Empty) {
                    std::this_thread::yield();
                }
                // Dropped is fine; it just means we resynced.
            }
        });
    }

    std::thread producer([&] {
        start.store(true, std::memory_order_release);
        for (std::uint64_t i = 0; i < kMessages; ++i) ring.publish(i);
    });

    producer.join();
    for (auto& t : readers) t.join();

    assert(torn_or_out_of_range.load() == 0);
    std::puts("test_multi_reader_no_torn_reads OK");
}

int main() {
    test_multi_reader_no_torn_reads();
    std::puts("Phase 2: all tests passed");
}
```

```bash
# plain build
g++ -std=c++20 -Iinclude -O2 -pthread tests/phase2_concurrency_tests.cpp -o /tmp/p2 && /tmp/p2

# TSan build — this is the one that actually matters
g++ -std=c++20 -Iinclude -fsanitize=thread -g -pthread tests/phase2_concurrency_tests.cpp -o /tmp/p2_tsan && /tmp/p2_tsan
```

**Milestone:** clean run under both, especially TSan.

---

## Phase 3 — Metrics

**Goal:** throughput, per-consumer loss, and latency visibility without the
metrics themselves becoming a source of contention.

### Design notes

- A shared `published` counter (relaxed atomic — no ordering dependency
  needed on a pure counter that nothing downstream synchronizes against).
- Per-reader counters (`consumed`, `dropped`, `resyncs`) belong **inside**
  each reader/subscriber object, not in one shared struct — a shared atomic
  counter incremented by every reader thread manufactures the exact false
  sharing / contention problem Phase 2 just worked around.
- A log-spaced latency histogram: bucket `i` covers nanoseconds in
  `[2^i, 2^(i+1))`. ~64 buckets covers nanoseconds through several seconds.
  `bucket = floor(log2(ns))`, computed cheaply with a leading-zero-count
  intrinsic (`__builtin_clzll` on GCC/Clang) rather than `std::log2` per
  message.
- `snapshot()` should return a small POD (`p50`, `p99`, `max`, `count`)
  computed by walking the bucket array and accumulating until you cross the
  relevant percentile threshold.

### Required interface

- `msgbus::ChannelMetrics` — holds at least an atomic `published` counter.
- `msgbus::LatencyHistogram` — `void record(uint64_t nanos)`, and
  `Snapshot snapshot() const` returning `{p50, p99, max, count}` (all
  `uint64_t`), plus a `print(const char* label)` convenience.

### Imports

```cpp
// include/msgbus/metrics.hpp
#pragma once
#include <atomic>
#include <array>
#include <cstdint>
#include <cstdio>
#include <algorithm>
```

### Test cases

```cpp
// tests/phase3_metrics_tests.cpp
#include "msgbus/metrics.hpp"
#include <cassert>
#include <cstdio>

void test_histogram_known_percentiles() {
    msgbus::LatencyHistogram h;
    // Feed a known distribution: 100 samples clustered so p50 and p99
    // land in predictable, well-separated buckets.
    for (int i = 0; i < 98; ++i) h.record(1000);       // ~1us
    h.record(500'000);                                  // ~0.5ms
    h.record(10'000'000);                                // ~10ms, the max

    auto snap = h.snapshot();
    assert(snap.count == 100);
    // p50 should fall in the dominant ~1000ns bucket range
    assert(snap.p50 < 4096);
    // p99 should be pulled up by the tail into a much higher bucket
    assert(snap.p99 >= 500'000);
    // max should reflect the single largest sample's bucket
    assert(snap.max >= 10'000'000);
    std::puts("test_histogram_known_percentiles OK");
}

void test_histogram_empty_is_well_defined() {
    msgbus::LatencyHistogram h;
    auto snap = h.snapshot();
    assert(snap.count == 0);
    std::puts("test_histogram_empty_is_well_defined OK");
}

int main() {
    test_histogram_known_percentiles();
    test_histogram_empty_is_well_defined();
    std::puts("Phase 3: all tests passed");
}
```

```bash
g++ -std=c++20 -Iinclude tests/phase3_metrics_tests.cpp -o /tmp/p3 && /tmp/p3
```

---

## Phase 4 — Bus / topic layer

**Goal:** a clean subscribe/publish API over the raw ring, and multiple
independent named topics.

### Design notes

- `Channel<T>` bundles an `SpmcRing<T>` with its `ChannelMetrics`.
- `Bus<T>::topic(name, default_capacity)` creates-or-gets a
  `shared_ptr<Channel<T>>`, keyed by name in an `unordered_map`.
- The registry map needs a `std::mutex`, but that mutex must be scoped
  **only** to `topic()` — never anywhere near `publish()` or `try_next()`.
  Topic lookup happens once at subscriber startup, not once per message; if
  you find yourself wanting to lock inside the hot path, that's a sign
  something upstream in the design got violated.

### Required interface

- `msgbus::Channel<T>` — has a `.ring` (`SpmcRing<T>`) and `.metrics`
  (`ChannelMetrics`).
- `msgbus::Bus<T>` — `std::shared_ptr<Channel<T>> topic(const std::string& name, std::size_t default_capacity = 1024)`.

### Imports

```cpp
// include/msgbus/bus.hpp
#pragma once
#include "spmc_ring.hpp"
#include "metrics.hpp"
#include <memory>
#include <unordered_map>
#include <string>
#include <mutex>
```

### Test cases

```cpp
// tests/phase4_bus_tests.cpp
#include "msgbus/bus.hpp"
#include <cassert>
#include <cstdio>
#include <cstdint>

void test_topics_do_not_cross_contaminate() {
    msgbus::Bus<int> bus;
    auto a = bus.topic("topic_a", 64);
    auto b = bus.topic("topic_b", 64);

    auto ra = a->ring.make_reader();
    auto rb = b->ring.make_reader();

    a->ring.publish(111);
    b->ring.publish(222);

    int v;
    assert(a->ring.try_next(ra, v) == msgbus::PollResult::Ok);
    assert(v == 111);
    assert(b->ring.try_next(rb, v) == msgbus::PollResult::Ok);
    assert(v == 222);

    // no more messages should be waiting on either topic
    assert(a->ring.try_next(ra, v) == msgbus::PollResult::Empty);
    assert(b->ring.try_next(rb, v) == msgbus::PollResult::Empty);
    std::puts("test_topics_do_not_cross_contaminate OK");
}

void test_topic_lookup_returns_same_channel() {
    msgbus::Bus<int> bus;
    auto first = bus.topic("shared", 32);
    auto second = bus.topic("shared", 32); // should return the SAME channel
    first->ring.publish(42);

    auto r = second->ring.make_reader();
    int v;
    assert(second->ring.try_next(r, v) == msgbus::PollResult::Ok);
    assert(v == 42);
    std::puts("test_topic_lookup_returns_same_channel OK");
}

int main() {
    test_topics_do_not_cross_contaminate();
    test_topic_lookup_returns_same_channel();
    std::puts("Phase 4: all tests passed");
}
```

```bash
g++ -std=c++20 -Iinclude tests/phase4_bus_tests.cpp -o /tmp/p4 && /tmp/p4
```

---

## Phase 5 — Example program (no test file — manual verification)

**Goal:** an end-to-end smoke of the real API: one producer thread, N
consumer threads sharing a topic, printing a metrics snapshot at the end.

This one's a demo, not a correctness test, so there's no test file for it —
build `examples/basic_pubsub.cpp` yourself against the `Bus`/`Channel`
interface from Phase 4, wire up a `Tick`-like payload struct with an
embedded timestamp, and confirm by eye that every consumer's `consumed`
count is in the same ballpark and the latency snapshot prints plausible
nanosecond numbers.

**Imports** you'll need: `<thread>`, `<chrono>`, `<vector>`, `<atomic>`,
plus `"msgbus/bus.hpp"`.

---

## Phase 6 — Full test suite assembly

**Goal:** lock in every invariant from Phases 1–4 in one runner, plus a
combined multi-consumer stress test, so future refactors can't silently
regress any of them.

### Test cases

```cpp
// tests/ring_tests.cpp
// Pull in every test function you wrote for Phases 1-4 (either by
// #include-ing those files or copying the functions in), then add:

#include "msgbus/bus.hpp"
#include <cassert>
#include <cstdio>
#include <thread>
#include <vector>
#include <atomic>

void test_multi_consumer_stress() {
    msgbus::Bus<std::uint64_t> bus;
    auto ch = bus.topic("stress", 256);
    constexpr int kConsumers = 8;
    constexpr std::uint64_t kMessages = 2'000'000;

    std::vector<std::thread> consumers;
    std::vector<std::uint64_t> consumed_counts(kConsumers, 0);
    std::atomic<bool> stop{false};

    for (int i = 0; i < kConsumers; ++i) {
        consumers.emplace_back([&, i] {
            auto r = ch->ring.make_reader();
            std::uint64_t v;
            while (!stop.load(std::memory_order_acquire)) {
                auto res = ch->ring.try_next(r, v);
                if (res == msgbus::PollResult::Ok) ++consumed_counts[i];
            }
        });
    }

    for (std::uint64_t i = 0; i < kMessages; ++i) ch->ring.publish(i);
    stop.store(true, std::memory_order_release);
    for (auto& t : consumers) t.join();

    for (int i = 0; i < kConsumers; ++i) {
        assert(consumed_counts[i] > 0); // every consumer got SOMETHING
    }
    std::puts("test_multi_consumer_stress OK");
}

int main() {
    // ... call every Phase 1-4 test function here too ...
    test_multi_consumer_stress();
    std::puts("Phase 6: all tests passed");
}
```

```bash
g++ -std=c++20 -Iinclude -pthread tests/ring_tests.cpp -o /tmp/p6 && /tmp/p6
g++ -std=c++20 -Iinclude -fsanitize=thread -g -pthread tests/ring_tests.cpp -o /tmp/p6_tsan && /tmp/p6_tsan
```

**Milestone:** all asserts pass, in both a plain build and under TSan.

---

## Phase 7 — Benchmark (no test file — this measures, it doesn't assert)

**Goal:** quantify throughput and latency percentiles, sweeping consumer
count (1, 2, 4, 8...), so you have real numbers backing the "low-latency"
claim and a baseline to catch regressions against later.

Structure it around a fixed wall-clock duration (e.g. 2 seconds) rather
than a fixed message count, so results are comparable across different
consumer counts. Report `published / elapsed_seconds` for throughput, and
print the `LatencyHistogram` snapshot per consumer count — watch how p99
shifts as you add readers; that's your direct readout of contention.

**Imports** you'll need: `<chrono>`, `<thread>`, `<vector>`, `<cstdio>`,
plus `"msgbus/bus.hpp"`.

---

## Phase 8 — Build wrapper + docs

```cmake
# CMakeLists.txt
cmake_minimum_required(VERSION 3.20)
project(msgbus LANGUAGES CXX)

add_library(msgbus INTERFACE)
target_include_directories(msgbus INTERFACE ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_compile_features(msgbus INTERFACE cxx_std_20)

option(MSGBUS_BUILD_TESTS "Build tests" OFF)
option(MSGBUS_BUILD_BENCH "Build benchmarks" OFF)
option(MSGBUS_SANITIZE "Build with -fsanitize=thread" OFF)

if(MSGBUS_SANITIZE)
    add_compile_options(-fsanitize=thread -g)
    add_link_options(-fsanitize=thread)
else()
    add_compile_options(-O3 -march=native)
endif()

if(MSGBUS_BUILD_TESTS)
    add_executable(ring_tests tests/ring_tests.cpp)
    target_link_libraries(ring_tests msgbus)
endif()

if(MSGBUS_BUILD_BENCH)
    add_executable(latency_bench benchmarks/latency_bench.cpp)
    target_link_libraries(latency_bench msgbus)
endif()

add_executable(basic_pubsub examples/basic_pubsub.cpp)
target_link_libraries(basic_pubsub msgbus)
```

`INTERFACE` because this is header-only — there's no `.cpp` compiled into
the library itself, only usage requirements handed to whatever links
against it.

README should cover: the design (SPMC, overwrite-oldest, seqlock), the
lapping/resync semantics in plain English, both build paths, and a short
metrics reference.

**Milestone:**

```bash
cmake -B build -DMSGBUS_BUILD_TESTS=ON -DMSGBUS_BUILD_BENCH=ON
cmake --build build -j
```

builds cleanly, and a `-DMSGBUS_SANITIZE=ON` build of the tests also runs
clean under TSan.

---

## Common pitfalls checklist (keep this open while coding)

- **Signed/unsigned mixing** — every counter here (`seq`, cursor,
  write-position) should be `uint64_t`. A signed `int` loop counter near
  any of these will eventually underflow into a huge positive number
  instead of going negative.
- **Reading `payload` before checking the first `seq` load** — always
  check `s1` first, or you might read a slot still in its sentinel state.
- **Forgetting the second `seq` load** — without it, the seqlock provides
  no real concurrency guarantee.
- **`relaxed` in the wrong place** — the producer's own read of its last
  write position can be relaxed (single writer, reading its own value).
  Every load a *reader* thread does of anything the producer touched needs
  `acquire`, paired with the producer's `release` stores.
- **Skipping the TSan build** — this class of bug runs fine 999 times and
  corrupts data on the 1000th, on a machine with a different memory model
  than yours. "Compiles and seems to work" is not evidence for this phase.

Good luck — Phase 2 is the hard part; everything after it is comparatively
mechanical.
