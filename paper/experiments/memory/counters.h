// Bracket a whole db_bench invocation, outside the workers' timers.
#pragma once
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <sys/resource.h>

struct ReadPhase {
  struct rusage usage;
  long long bytes = -1;
  ReadPhase() {
    auto io = std::fopen("/proc/self/io", "r");
    if (io == nullptr) std::abort();
    char buf[160];
    while (std::fgets(buf, sizeof(buf), io)) {
      if (std::sscanf(buf, "read_bytes: %lld", &bytes) == 1) break;
    }
    std::fclose(io);
    if (bytes < 0 || getrusage(RUSAGE_SELF, &usage)) std::abort();
  }
  static long long micros(const timeval& val) {
    return val.tv_sec * 1000000LL + val.tv_usec;
  }
  void report(const char* name) const {
    ReadPhase end;
    std::fprintf(stdout, "phase=%s bytes=%lld major=%ld minor=%ld user_us=%lld sys_us=%lld\n",
                 name, end.bytes - bytes, end.usage.ru_majflt - usage.ru_majflt,
                 end.usage.ru_minflt - usage.ru_minflt,
                 micros(end.usage.ru_utime) - micros(usage.ru_utime),
                 micros(end.usage.ru_stime) - micros(usage.ru_stime));
  }
};
