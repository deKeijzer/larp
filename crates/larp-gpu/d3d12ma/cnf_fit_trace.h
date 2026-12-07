#pragma once

// CNF observes TLSF searches only while its texture shim is allocating from
// a custom pool. This private interface does not change the D3D12MA API.
#include <atomic>
#include <windows.h>

namespace cnf_fit_trace {
struct Totals {
    UINT64 full = 0;
    UINT64 repeats = 0;
    UINT64 ticks = 0;
};

extern std::atomic<bool> enabled;
extern thread_local Totals* active;
void publish(const Totals& local);

inline UINT64 now() {
    LARGE_INTEGER time;
    QueryPerformanceCounter(&time);
    return static_cast<UINT64>(time.QuadPart);
}

class Scope {
    Totals local;
    Totals* previous;
    bool observing;
public:
    Scope() : previous(nullptr), observing(enabled.load(std::memory_order_relaxed)) {
        if (observing) {
            previous = active;
            active = &local;
        }
    }
    ~Scope() {
        if (observing) {
            active = previous;
            // AllocateMemory has returned and released its allocator locks.
            if (local.full) publish(local);
        }
    }
    Scope(const Scope&) = delete;
    Scope& operator=(const Scope&) = delete;
};
}
