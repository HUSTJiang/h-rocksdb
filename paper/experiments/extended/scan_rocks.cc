// Include the verified point adapter to access the same worker and CF.
#include "rocks_adapter.cc"
#include "scan.h"

int ordered_range(void* worker, const unsigned char* key, int n, Row* rows) {
  auto* w = static_cast<Worker*>(worker);
  std::unique_ptr<rk::Iterator> it(
      w->store->db->NewIterator(w->read, w->store->index()));
  it->Seek(rk::Slice(reinterpret_cast<const char*>(key), 32));
  int count = 0;
  while (count < n && it->Valid()) {
    if (it->key().size() != 32 || it->value().size() != 80) return -1;
    std::memcpy(rows[count].key, it->key().data(), 32);
    std::memcpy(rows[count].value, it->value().data(), 80);
    if (++count < n) it->Next();
  }
  return checked(it->status()) ? count : -1;
}
