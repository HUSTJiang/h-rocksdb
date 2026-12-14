// Exercise two open readers for the same keys with different histories.
// The adapter, reader objects and archives are the measured ones. The
// optional counting build repeats the same checks outside timed trials.
#include "adapter.cc"
#include <algorithm>
#include <array>
#include <atomic>
#include <numeric>
#include <random>
#include <string>

#ifdef RECORD_POSITIONS
std::atomic<uint64_t> hits{0}, conflicts{0}, readers{0};
void ObservePosition(bool hit, bool conflict, bool switched) {
  if (hit) ++hits;
  if (conflict) ++conflicts;
  if (switched) ++readers;
}
#endif

using std::string;
constexpr unsigned N=8192, clients=4;
static std::atomic<uint64_t> checks{0}, absent{0};
static void expect(bool correct) {
  if (!correct) std::abort();
}

static string key_of(unsigned i) {
  if (!i) return "";
  string k;
  const uint64_t scrambled=uint64_t{i}*0x9e3779b97f4a7c15ULL;
  for (int j=0;j<8;++j) k.push_back(char(scrambled>>(j*8)));
  // Repeating prefixes, embedded zeros and keys at the admission boundary.
  k.resize(i%71==0 ? 184 : i%17==0 ? 33 : i%13==0 ? 31 : 32,'\0');
  return k;
}

static string value_of(unsigned file, unsigned round, unsigned i) {
  size_t n=i==511 ? 65536 : i==512 ? 65535 : i%19==0 ? 173 : 80;
  string s=std::to_string(file)+"|"+std::to_string(round)+"|"+std::to_string(i);
  s.resize(n,char(i));
  return s;
}

using Handles=std::array<std::unique_ptr<Store>,2>;
using Snaps=std::array<const rk::Snapshot*,2>;

static void populate(const Handles& dbs, unsigned generation) {
  for (unsigned f=0;f<2;++f) {
    auto& s=*dbs[f];
    for (unsigned i=0;i<N;++i) {
      if (generation && i%3) continue;
      if (generation && i%9==0) {
        expect(checked(s.db->Delete({},s.index(),key_of(i))));
      } else {
        expect(checked(s.db->Put({},s.index(),key_of(i),value_of(f,generation,i))));
      }
    }
    expect(e2_drain(&s)==1);
  }
}

static void verify(const Handles& dbs, const Snaps& snaps, unsigned epoch) {
  std::vector<std::thread> pool;
  for (unsigned t=0;t<clients;++t) {
    pool.emplace_back([&,t] {
      std::vector<unsigned> order(N);
      std::iota(order.begin(),order.end(),0);
      std::mt19937_64 rnd(11711+t);
      std::shuffle(order.begin(),order.end(),rnd);
      for (unsigned i:order) {
        for (unsigned j=0;j<2;++j) {
          const unsigned f=(j+t)%2;
          auto& s=*dbs[f];
          auto get=[&](const rk::ReadOptions& ro, unsigned gen, unsigned x) {
            string value;
            auto status=s.db->Get(ro,s.index(),key_of(x),&value);
            if (x>=N || (gen && x%9==0)) {
              expect(status.IsNotFound());
              ++absent;
            } else {
              expect(checked(status) && value==value_of(f,x%3 ? 0 : gen,x));
            }
            ++checks;
          };
          get({},epoch,i);
          get({},epoch,i);
          if (i%3==0) get({},epoch,N+i);
          if (snaps[f]) {
            rk::ReadOptions ro;
            ro.snapshot=snaps[f];
            get(ro,0,i);
          }
          if (i%5==0) {
            rk::ReadOptions ro;
            ro.fill_cache=false;
            get(ro,epoch,i);
            ro.fill_cache=true;
            ro.verify_checksums=false;
            get(ro,epoch,i);
          }
        }
      }
    });
  }
  for (auto& t:pool) t.join();
}

int main(int argc,char** argv) {
  expect(argc==2);
  Handles dbs;
  Snaps snaps{};
  auto open=[&](int create) {
    for (unsigned f=0;f<2;++f) {
      const string name=string(argv[1])+"/"+std::to_string(f);
      dbs[f].reset(static_cast<Store*>(e2_open(name.c_str(),create)));
    }
  };
  open(1);
  populate(dbs,0);
  verify(dbs,snaps,0);
  for (unsigned f=0;f<2;++f) snaps[f]=dbs[f]->db->GetSnapshot();
  populate(dbs,1);
  verify(dbs,snaps,1);
  for (unsigned f=0;f<2;++f) {
    dbs[f]->db->ReleaseSnapshot(snaps[f]);
    snaps[f]=nullptr;
    dbs[f].reset();
  }
  open(0);
  verify(dbs,snaps,1);
  std::printf("checks=%llu absent=%llu\n",(unsigned long long)checks.load(),
              (unsigned long long)absent.load());
#ifdef RECORD_POSITIONS
  std::printf("hits=%llu conflicts=%llu readers=%llu\n",(unsigned long long)hits.load(),
              (unsigned long long)conflicts.load(),(unsigned long long)readers.load());
#endif
}
