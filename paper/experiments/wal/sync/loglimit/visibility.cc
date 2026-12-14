// A single-worker value check on an isolated database. No timing data.
#include "adapter.h"

#include <array>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>

struct xdb_ref;
extern "C" void remixdb_sync(xdb_ref*);

namespace {
constexpr unsigned kBase = 262144, kKeys = 1536, kUpdates = 2304;
using Key = std::array<unsigned char,32>;
using Value = std::array<unsigned char,80>;

void Check(bool ok) {
  if (!ok) std::abort();
}
Key MakeKey(uint64_t id) {
  Key key{};
  const uint64_t word = id * 0x9e3779b97f4a7c15ULL;
  std::memcpy(key.data(),&word,8);
  std::memcpy(key.data()+8,&id,8);
  return key;
}
Value MakeValue(unsigned char byte) {
  Value v;
  v.fill(byte);
  return v;
}
void Put(void* worker, unsigned id, unsigned char byte) {
  Check(e2_put(worker, MakeKey(id).data(), MakeValue(byte).data())==1);
}
void Scan(void* worker, const char* phase, unsigned count, bool changed) {
  unsigned current=0, old=0, other=0;
  for (unsigned i=0;i<count;++i) {
    const unsigned char expected = changed ? (i<kUpdates-kKeys ? 102 : 97) : 65;
    Value v{};
    const int rc=e2_get(worker,MakeKey(i).data(),v.data());
    if (rc==1 && v==MakeValue(expected)) ++current;
    else if (rc==1 && changed && v==MakeValue(65)) ++old;
    else ++other;
  }
  std::printf("phase=%s current=%u initial=%u other=%u\n",phase,current,old,other);
  if (!changed) Check(current==count);
}
}  // namespace

int main(int argc,char** argv) {
  if (argc!=3) return 1;
  const bool each = !std::strcmp(argv[2],"each");
  Check(each || !std::strcmp(argv[2],"end"));
  auto* db=e2_open(argv[1],1);
  Check(db);
  auto* worker=e2_thread(db);
  Check(worker);
  for (unsigned i=0;i<kBase;++i) Put(worker,i,65);
  e2_unthread(worker);
  Check(e2_drain(db)==1);
  e2_close(db);

  db=e2_open(argv[1],0);
  Check(db);
  worker=e2_thread(db);
  Check(worker);
  Scan(worker,"loaded",kBase,false);
  for (unsigned i=0;i<kUpdates;++i) {
    const unsigned id=i%kKeys;
    const unsigned char value = i<kKeys ? 97 : 102;
    Put(worker,id,value);
    if (each) remixdb_sync(static_cast<xdb_ref*>(worker));
  }
  if (!each) remixdb_sync(static_cast<xdb_ref*>(worker));
  std::printf("updates=%u syncs=%u\n",kUpdates,each?kUpdates:1u);
  Scan(worker,"live",kKeys,true);
  e2_unthread(worker);
  Check(e2_drain(db)==1);
  e2_close(db);

  db=e2_open(argv[1],0);
  Check(db);
  worker=e2_thread(db);
  Check(worker);
  Scan(worker,"reopened",kKeys,true);
  e2_unthread(worker);
  e2_close(db);
}
