#include "scan.h"
#include <cstdint>

extern "C" {
struct xdb_ref;
struct xdb_iter;
xdb_iter* remixdb_iter_create(xdb_ref*);
void remixdb_iter_seek(xdb_iter*, const void*, uint32_t);
bool remixdb_iter_valid(xdb_iter*);
bool remixdb_iter_peek(xdb_iter*, void*, uint32_t*, void*, uint32_t*);
void remixdb_iter_skip1(xdb_iter*);
void remixdb_iter_destroy(xdb_iter*);
}

int ordered_range(void* worker, const unsigned char* key, int n, Row* rows) {
  auto* it = remixdb_iter_create(static_cast<xdb_ref*>(worker));
  if (!it) return -1;
  remixdb_iter_seek(it, key, 32);
  int count = 0;
  while (count < n && remixdb_iter_valid(it)) {
    uint32_t k, v;
    if (!remixdb_iter_peek(it, rows[count].key, &k, rows[count].value, &v) ||
        k != 32 || v != 80) {
      count = -1;
      break;
    }
    if (++count < n) remixdb_iter_skip1(it);
  }
  remixdb_iter_destroy(it);
  return count;
}
