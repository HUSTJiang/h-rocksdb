#pragma once
#include <sys/resource.h>
#include <array>
#include <cstdint>
#include <cstdio>
#include <cstdlib>

// The original histogram is unchanged. Only observations in its final
// bin incur a second increment. Intervals are in rounded-up microseconds.
namespace long_tail {
using Tail = std::array<uint64_t, 521>;
inline unsigned bin(uint64_t us) {
  if (us < 10000) return (us - 2000) / 50;
  if (us < 100000) return 160 + (us - 10000) / 500;
  if (us < 1000000) return 340 + (us - 100000) / 5000;
  return 520;
}
inline void histogram(const Tail& counts, unsigned type) {
  std::printf("%s overflow", type ? "write" : "read");
  for (size_t i = 0; i < counts.size(); ++i)
    if (counts[i]) std::printf(" %zu:%lu", i, counts[i]);
  std::printf("\n");
}
inline rusage snapshot() {
  rusage counters{};
  if (getrusage(RUSAGE_SELF, &counters) != 0) std::abort();
  return counters;
}
inline uint64_t us(timeval v) {
  return 1000000ULL * v.tv_sec + v.tv_usec;
}
inline void report(const rusage& a) {
  const auto b = snapshot();
  std::printf("through_drain major_faults=%ld input=%ld output=%ld user_us=%lu system_us=%lu\n",
              b.ru_majflt - a.ru_majflt, b.ru_inblock - a.ru_inblock,
              b.ru_oublock - a.ru_oublock, us(b.ru_utime) - us(a.ru_utime),
              us(b.ru_stime) - us(a.ru_stime));
}
}  // namespace long_tail
