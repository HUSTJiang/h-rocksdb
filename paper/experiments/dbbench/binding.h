// Shared binding for the readrandom-only builds of db_bench.
#pragma once
#include "adapter.h"
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>

namespace peer_bench {
inline void require(bool condition) {
  if (!condition) {
    std::fprintf(stderr, "Invalid peer fixture or point result\n");
    std::abort();
  }
}

// Independent reconstruction of the complete 80-byte value in point/e2_client.cc.
inline uint64_t mix(uint64_t x) {
  x = (x ^ (x >> 30)) * UINT64_C(0xbf58476d1ce4e5b9);
  x = (x ^ (x >> 27)) * UINT64_C(0x94d049bb133111eb);
  return x ^ (x >> 31);
}
struct Binding {
  void* db = nullptr;
  uint64_t population = 0;
  uint64_t salt = 0;

  int get(void* worker, const char* key, uint64_t id) const {
    unsigned char out[80];
    const int found = e2_get(worker, reinterpret_cast<const unsigned char*>(key), out);
    require(found == static_cast<int>(id < population));
    if (found) {
      const uint64_t x = mix(id ^ salt);
      for (unsigned i = 0; i < 10; ++i) {
        uint64_t word;
        std::memcpy(&word, out + 8 * i, 8);
        require(word == mix(x + i));
      }
    }
    return found;
  }
};
}  // namespace peer_bench
