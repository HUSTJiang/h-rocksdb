#include "cursor.h"

#ifdef AUTHOR
extern "C" {
struct xdb_ref;
struct xdb_iter;
xdb_iter* remixdb_iter_create(xdb_ref*);
void remixdb_iter_seek(xdb_iter*, const void*, uint32_t);
bool remixdb_iter_valid(xdb_iter*);
bool remixdb_iter_peek(xdb_iter*, void*, uint32_t*, void*, uint32_t*);
void remixdb_iter_skip1(xdb_iter*);
void remixdb_iter_park(xdb_iter*);
void remixdb_iter_destroy(xdb_iter*);
}

void Cursor::release() {
  if (ptr_) remixdb_iter_destroy(static_cast<xdb_iter*>(ptr_));
  ptr_ = nullptr;
}

int Cursor::range(void* worker, const unsigned char* key, int n, Row* rows) {
  if (!ptr_) {
    ptr_ = remixdb_iter_create(static_cast<xdb_ref*>(worker));
    ++opens_;
    if (!ptr_) return -1;
  }
  auto* it = static_cast<xdb_iter*>(ptr_);
  remixdb_iter_seek(it, key, 32);
  int count = 0;
  while (count < n && remixdb_iter_valid(it)) {
    uint32_t k, v;
    if (!remixdb_iter_peek(it, rows[count].key, &k, rows[count].value, &v) ||
        k != 32 || v != 80) {
      release();
      return -1;
    }
    if (++count < n) remixdb_iter_skip1(it);
  }
  if (reuse_) remixdb_iter_park(it);
  else release();
  return count;
}

#else
#include "adapter.cc"

void Cursor::release() {
  delete static_cast<rk::Iterator*>(ptr_);
  ptr_ = nullptr;
}

int Cursor::range(void* worker, const unsigned char* key, int n, Row* rows) {
  auto* w = static_cast<Worker*>(worker);
  if (!ptr_) {
    ptr_ = w->store->db->NewIterator(w->read, w->store->index());
    ++opens_;
    if (!ptr_) return -1;
  }
  auto* it = static_cast<rk::Iterator*>(ptr_);
  it->Seek(rk::Slice(reinterpret_cast<const char*>(key), 32));
  int count = 0;
  while (count < n && it->Valid()) {
    if (it->key().size() != 32 || it->value().size() != 80) {
      release();
      return -1;
    }
    std::memcpy(rows[count].key, it->key().data(), 32);
    std::memcpy(rows[count].value, it->value().data(), 80);
    if (++count < n) it->Next();
  }
  const bool ok = checked(it->status());
  if (!reuse_ || !ok) release();
  return ok ? count : -1;
}
#endif
