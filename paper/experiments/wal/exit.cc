// A writer stops after a particular acknowledged Put. A separate process
// reopens the same path using ordinary log I/O, then checks every value.
#include "adapter.h"
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <string>

int main(int argc, char** argv) {
  if (argc != 4) return 1;
  const bool put = std::strcmp(argv[1], "put") == 0;
  if (!put && std::strcmp(argv[1], "read")) return 2;
  const unsigned n = std::strtoul(argv[3], nullptr, 10);
  void* db = e2_open(argv[2], put);
  if (!db || !n) return 3;
  auto* worker = e2_thread(db);
  unsigned ok = 0, missing = 0;
  for (unsigned i = 0; i < n; ++i) {
    unsigned char key[32], want[80], value[80];
    uint64_t state = (i + 1) * UINT64_C(0x9e3779b97f4a7c15);
    std::memcpy(key, &state, 8);
    auto byte = [&] { state ^= state << 13; state ^= state >> 7;
                      state ^= state << 17; return state >> 32; };
    for (unsigned j = 8; j < sizeof(key); ++j) key[j] = byte();
    for (auto& b : want) b = byte();
    if (put) {
      if (e2_put(worker, key, want) != 1) return 4;
    } else {
      const auto rc = e2_get(worker, key, value);
      if (rc < 0 || (rc && std::memcmp(want, value, 80))) return 5;
      if (!rc) ++missing;
      else {
        if (missing) return 6;
        ++ok;
      }
    }
  }
  if (put) {
    std::ifstream maps("/proc/self/maps");
    if (!maps) return 7;
    unsigned shared = 0;
    for (std::string line; std::getline(maps, line);) {
      if (line.find(" rw-s ") != std::string::npos &&
          line.find(std::string(argv[2]) + "/") != std::string::npos &&
          line.find(".log") != std::string::npos) ++shared;
    }
    std::fprintf(stderr, "acked=%u shared=%u\n", n, shared);
    std::fflush(stderr);
    std::_Exit(85);
  }
  e2_unthread(worker);
  e2_close(db);
  std::fprintf(stderr, "recovered=%u missing=%u\n", ok, missing);
}
