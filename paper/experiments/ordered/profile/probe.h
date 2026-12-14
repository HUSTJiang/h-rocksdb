// Diagnostic only. Included once in each copy of hash_linklist_rep.cc.
#include <cinttypes>
#include <cstdio>
#include <cstdlib>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>
namespace {
struct IterProbe {
  static uint64_t now(clockid_t which = CLOCK_THREAD_CPUTIME_ID) {
    timespec t;
    if (clock_gettime(which, &t)) std::abort();
    return uint64_t(t.tv_sec)*1000000000ULL + t.tv_nsec;
  }
  const uint64_t start = now();
  size_t entries = 0;
  size_t capacity = 0;
  uint64_t visit = 0;
  uint64_t sort = 0;
  bool vector = false;
  ~IterProbe() {
    const uint64_t total = now() - start;
    const uint64_t stamp = now(CLOCK_REALTIME)/1000;
    std::fprintf(stderr, "ITER us=%" PRIu64 " tid=%ld vec=%d entries=%zu capacity=%zu "
                 "visit_ns=%" PRIu64 " sort_ns=%" PRIu64 " total_ns=%" PRIu64 "\n",
                 stamp, syscall(SYS_gettid), int(vector), entries, capacity, visit, sort, total);
  }
};
static_assert(sizeof(void*) == 8, "pointer size for vector accounting");
}
