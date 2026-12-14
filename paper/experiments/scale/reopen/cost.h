// Linux process counters around one measured request window.
// Construction precedes the start signal. Reporting follows the end timestamp.
#pragma once
#include <sys/resource.h>
#include <cstdio>
#include <cstdlib>
#include <cstring>

struct IntervalCost {
  using Count = unsigned long long;
  Count reads = 0, writes = 0, cpu = 0;
  long major = 0;

  static Count Micros(const timeval& t) {
    return 1000000ULL * static_cast<Count>(t.tv_sec) + t.tv_usec;
  }

  IntervalCost() {
    auto* f = std::fopen("/proc/self/io", "r");
    if (!f) std::abort();
    char field[80];
    Count value;
    int seen = 0;
    while (std::fscanf(f, "%79s %llu", field, &value) == 2) {
      if (!std::strcmp(field, "read_bytes:")) {
        reads = value;
        ++seen;
      }
      if (!std::strcmp(field, "write_bytes:")) {
        writes = value;
        ++seen;
      }
    }
    if (std::fclose(f) != 0 || seen != 2) std::abort();
    rusage u{};
    if (getrusage(RUSAGE_SELF, &u)) std::abort();
    cpu = Micros(u.ru_utime) + Micros(u.ru_stime);
    major = u.ru_majflt;
  }

  void Finish() const {
    const IntervalCost end;
    std::fprintf(stderr, "interval_cost read=%llu,%llu write=%llu,%llu "
                         "cpu_us=%llu,%llu major=%ld,%ld\n",
                 reads, end.reads, writes, end.writes, cpu, end.cpu, major, end.major);
  }
};
