#pragma once

// Linux experiment on new, non-recycled WALs only. One database per process.
// The helper never accesses records. Linux populates writable page table
// entries in a shared mapping. Unmapping must wait for the helper to finish.
#include <sys/mman.h>
#include <time.h>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <map>
#include <mutex>
#include <string>
#include <thread>

namespace log_pages {

inline bool Active() {
  static const bool active = [] {
    auto* flag = std::getenv("LOG_PREFAULT");
    if (!flag || (std::strcmp(flag, "0") && std::strcmp(flag, "1"))) std::abort();
    return *flag == '1';
  }();
  return active;
}

struct Region {
  std::thread helper;
  uint64_t cpu = 0;
  bool success = false;
};
struct Totals {
  std::mutex lock;
  std::map<void*,Region> pending;
  uint64_t regions = 0, bytes = 0, cpu = 0;
};
inline Totals& Shared() {
  static Totals stats;
  return stats;
}

inline uint64_t Cpu() {
  timespec t;
  if (::clock_gettime(CLOCK_THREAD_CPUTIME_ID, &t)) std::abort();
  return uint64_t(t.tv_sec)*1000000000ULL + t.tv_nsec;
}

inline void Mapped(const std::string& path, void* base, size_t bytes, size_t page) {
  if (!Active()) return;
  if (path.size() < 5 || path.compare(path.size()-4, 4, ".log") || bytes % page)
    std::abort();
  if (bytes <= page) return;
  auto& s = Shared();
  std::lock_guard<std::mutex> guard(s.lock);
  auto ins = s.pending.try_emplace(base);
  if (!ins.second) std::abort();
  auto* r = &ins.first->second;
  // The writer can use the first page immediately. The kernel may materialize
  // subsequent pages before a record reaches them.
  r->helper = std::thread([base, bytes, page, r] {
    const auto start = Cpu();
    r->success = (::madvise(static_cast<char*>(base)+page, bytes-page,
                            MADV_POPULATE_WRITE) == 0);
    r->cpu = Cpu() - start;
  });
  s.bytes += bytes-page;
  ++s.regions;
}

inline void Unmapping(void* base) {
  if (!Active()) return;
  auto& s = Shared();
  std::lock_guard<std::mutex> guard(s.lock);
  const auto it = s.pending.find(base);
  if (it == s.pending.end()) return;  // first page only
  it->second.helper.join();
  if (!it->second.success) std::abort();
  s.cpu += it->second.cpu;
  s.pending.erase(it);
}

// Called after the last file in this DB has closed.
inline void Report() {
  auto& s = Shared();
  std::lock_guard<std::mutex> guard(s.lock);
  if (!s.pending.empty()) std::abort();
  std::fprintf(stderr, "prefault active=%d regions=%llu bytes=%llu cpu_ns=%llu\n",
               int(Active()), (unsigned long long)s.regions,
               (unsigned long long)s.bytes, (unsigned long long)s.cpu);
  s.regions = s.bytes = s.cpu = 0;
}
}  // namespace log_pages
