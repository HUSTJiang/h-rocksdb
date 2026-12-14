// Probe-only counters. One writer per slot, printed after the worker join.
#pragma once
#include <chrono>
#include <cstdint>
#include <cstdio>

struct alignas(64) Trace {
  uint64_t txn[2]{}, call[2]{}, tail[2]{}, max_ns[2]{};
  uint64_t collision = 0, retry = 0, joins = 0, join_ns = 0, leaders = 0;
  uint64_t single = 0, grouped = 0, complete = 0, complete_ns = 0;
  uint64_t wal = 0, mem = 0, delay = 0, negative = 0, maybe = 0;
  void print(int id) const {
    std::printf("trace worker=%d txread=%lu txwrite=%lu get=%lu put=%lu "
                "read_tail=%lu write_tail=%lu read_max=%lu write_max=%lu "
                "collisions=%lu retry=%lu joins=%lu join_ns=%lu leaders=%lu "
                "single=%lu grouped=%lu complete=%lu complete_ns=%lu "
                "wal=%lu mem=%lu delay=%lu negative=%lu maybe=%lu\n",
                id, txn[0],txn[1],call[0],call[1],tail[0],tail[1],max_ns[0],max_ns[1],
                collision,retry,joins,join_ns,leaders,single,grouped,complete,complete_ns,
                wal,mem,delay,negative,maybe);
  }
};
inline thread_local Trace local_trace;
inline uint64_t mark_ns() {
  using namespace std::chrono;
  return duration_cast<nanoseconds>(steady_clock::now().time_since_epoch()).count();
}
#ifdef ROUTE_PROBE
void monitor_start();
void monitor_end();
void enable_put_timing();
void disable_put_timing();
#else
inline void monitor_start() {}
inline void monitor_end() {}
#endif
