// The loader always uses the original asynchronous client. Only the
// transaction process calls these functions. Check the mode and completion
// count before closing the database or terminating the test process.
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>

static const bool per_update = [] {
  const char* s = std::getenv("SYNC_EACH_PUT");
  if (!s || (std::strcmp(s, "0") && std::strcmp(s, "1"))) std::abort();
  return *s == '1';
}();

#ifdef ROCKS_HOST
#include "adapter.cc"
#else
#include "adapter.h"
struct xdb_ref;
extern "C" void remixdb_sync(xdb_ref*);
#endif

static std::atomic<uint64_t> completed{0};

int Commit(void* handle, const unsigned char* key, const unsigned char* value) {
#ifdef ROCKS_HOST
  auto* w = static_cast<Worker*>(handle);
  w->write.sync = per_update;
  if (w->write.disableWAL) std::abort();
#endif
  int result = e2_put(handle, key, value);
  if (result != 1) return result;
#ifndef ROCKS_HOST
  if (per_update) remixdb_sync(static_cast<xdb_ref*>(handle));
#endif
  completed.fetch_add(1, std::memory_order_relaxed);
  return result;
}

void ReportCommits() {
  std::fprintf(stderr, "per_update=%u completions=%llu\n", unsigned(per_update),
               static_cast<unsigned long long>(completed.load(std::memory_order_relaxed)));
}
