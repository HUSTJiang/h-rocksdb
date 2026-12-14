// Replay a failed pilot's load and eight request streams without a database.
// Index within a worker is zero based. No inter-thread order is inferred.
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <string>
#include <vector>

#include "core/core_workload.h"

using Pairs = std::vector<ycsbc::DB::KVPair>;

static uint64_t KeyId(const std::string& k) {
  if (k.size()!=32) std::abort();
  uint64_t id;
  std::memcpy(&id,k.data()+8,sizeof(id));
  return id;
}

static unsigned Value(const Pairs& v) {
  if (v.size()!=1 || v[0].second.size()!=80 ||
      v[0].second.find_first_not_of(v[0].second[0])!=std::string::npos) std::abort();
  return static_cast<unsigned char>(v[0].second[0]);
}

int main(int argc, char** argv) {
  if (argc!=7) return 1;
  const uint64_t n=std::stoull(argv[2]), seed=std::stoull(argv[3]);
  const uint64_t requests=std::stoull(argv[4]), ops=std::stoull(argv[5]), id=std::stoull(argv[6]);
  if (ops%8 || id>=n) return 2;
  utils::Properties p;
  std::ifstream spec(argv[1]);
  if (!spec || !p.Load(spec)) return 3;
  p.SetProperty("recordcount",std::to_string(n));
  p.SetProperty("operationcount",std::to_string(ops));
  p.SetProperty("fieldcount","1");
  p.SetProperty("fieldlength","80");
  p.SetProperty("keylength","32");
  p.SetProperty("insertorder","hashed");
  auto load=p;
  load.SetProperty("readproportion","1");
  load.SetProperty("updateproportion","0");
  constexpr uint64_t start=1469598103934665603ULL, mul=1099511628211ULL;
  uint64_t digest=start;
  utils::Seed(seed);
  ycsbc::CoreWorkload w;
  w.Init(load);
  for (uint64_t i=0;i<n;++i) {
    const auto k=w.NextSequenceKey();
    if (KeyId(k)!=i) return 4;
    Pairs v;
    w.BuildValues(v);
    const unsigned byte=Value(v);
    for (unsigned char c : k) digest=(digest^c)*mul;
    digest=(digest^byte)*mul;
    if (id==i) std::printf("initial id=%lu byte=%u\n",id,byte);
  }
  std::printf("oracle=%lu rows=%lu\n",digest,n);
  for (int j=0;j<8;++j) {
    utils::Seed(requests*65537+j);
    ycsbc::CoreWorkload t;
    t.Init(p);
    digest=start;
    uint64_t reads=0,writes=0;
    for (uint64_t i=0;i<ops/8;++i) {
      auto op=t.NextOperation();
      t.NextTable();
      const auto k=KeyId(t.NextTransactionKey());
      unsigned byte=0;
      if (op==ycsbc::UPDATE) {
        Pairs v;
        if (t.write_all_fields()) t.BuildValues(v);
        else t.BuildUpdate(v);
        byte=Value(v);
        ++writes;
      } else if (op==ycsbc::READ && t.read_all_fields()) {
        ++reads;
      } else {
        return 5;
      }
      if (id==k)
        std::printf("request worker=%d position=%lu byte=%u\n",j,i,byte);
      digest=(digest^((k<<8)+byte))*mul;
    }
    std::printf("timed worker=%d reads=%lu writes=%lu digest=%lu\n",j,reads,writes,digest);
  }
}
