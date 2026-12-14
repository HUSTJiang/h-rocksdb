// Linux x86-64 / libstdc++ only. Wrap the global scalar operator new used by
// make_shared, preserving the real allocator. Never pass the interior object
// pointer returned by shared_ptr::get() to malloc_usable_size.
#include <malloc.h>
#include <cstdio>
#include <memory>

#include "table/epoch_slab/read_source_projection.h"

namespace {
bool measuring = false;
size_t calls = 0, requested = 0, usable = 0;
}
extern "C" void* __real__Znwm(size_t);
extern "C" void* __wrap__Znwm(size_t bytes) {
  void* allocation = __real__Znwm(bytes);
  if (measuring) {
    ++calls;
    requested += bytes;
    usable += malloc_usable_size(allocation);
  }
  return allocation;
}
int main() {
  using ROCKSDB_NAMESPACE::epoch::ReadProjectionArena;
  measuring = true;
  auto arena = std::make_shared<ReadProjectionArena>();
  measuring = false;
  if (calls != 1 || requested < sizeof(*arena) || usable < requested || arena->live_bytes()) return 1;
  std::printf("arena_object_bytes,allocations,requested_bytes,usable_bytes\n%zu,%zu,%zu,%zu\n",
              sizeof(*arena), calls, requested, usable);
}
