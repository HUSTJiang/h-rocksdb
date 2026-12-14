#include "adapter.h"
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <numeric>
#include <random>
#include <string>
#include <thread>
#include <vector>
using Clock=std::chrono::steady_clock;
using Key=std::array<unsigned char,32>;
using Value=std::array<unsigned char,80>;
using U=uint64_t;
static void check(bool ok,const char* s){if(!ok){std::fprintf(stderr,"FAIL %s\n",s);std::abort();}}
static Key key(U id){Key k; k.fill('0'); for(int i=0;i<8;++i) k[i]=id>>(i*8);return k;}
static U mix(U x){x^=x>>30;x*=0xbf58476d1ce4e5b9ull;x^=x>>27;x*=0x94d049bb133111ebull;return x^(x>>31);}
static Value value(U id,U seed){Value v;U x=mix(id^mix(seed));for(unsigned i=0;i<10;++i){U w=mix(x+i);std::memcpy(v.data()+8*i,&w,8);}return v;}
struct Row{U hit=0,miss=0,hash=0;std::array<U,2001> hist{};};
static void get(void *ref,U id,U count,U seed,Row& r){
  Key k=key(id); Value got;
  int present=e2_get(ref,k.data(),got.data());
  if(id<count){check(present==1,"present");check(got==value(id,seed),"value mismatch");++r.hit;}
  else {check(present==0,"absence");++r.miss;}
  r.hash=r.hash*UINT64_C(11400714819323198485)+id+(present?UINT64_C(1)<<63:0);
}
int main(int argc,char** argv){
  check(argc>=5,"usage: load|run path n load_seed [read_seed domain ops_per_worker]");
  bool load=std::string(argv[1])=="load";check((load&&argc==5)||(!load&&std::string(argv[1])=="run"&&argc==8),"mode");
  U n=std::stoull(argv[3]),seed=std::stoull(argv[4]);
  void* db=e2_open(argv[2],load);check(db,"open");
  if(load){
    std::vector<uint32_t> order(n);std::iota(order.begin(),order.end(),0u);std::mt19937_64 rng(seed);
    std::shuffle(order.begin(),order.end(),rng);void* ref=e2_thread(db);check(ref,"thread");
    for(U id:order){auto k=key(id);auto v=value(id,seed);check(e2_put(ref,k.data(),v.data())==1,"put");}
    e2_unthread(ref);check(e2_drain(db)==1,"drain");e2_close(db);std::printf("load_ok n=%lu seed=%lu\n",n,seed);return 0;
  }
  const U read_seed=std::stoull(argv[5]),domain=std::stoull(argv[6]),per=std::stoull(argv[7]);
  auto warm=e2_thread(db);check(warm,"warm-thread");Row full;
  for(U id=0;id<n;++id)get(warm,id,n,seed,full);
  e2_unthread(warm);std::printf("warm_ok n=%lu hash=%lu\n",full.hit,full.hash);
  constexpr int T=8;std::vector<Row> rows(T);std::vector<std::thread> ts;std::atomic<int> ready{0},done{0};std::atomic<bool> go{false};
  for(int t=0;t<T;++t)ts.emplace_back([&,t]{
    auto ref=e2_thread(db);check(ref,"worker-ref");std::mt19937_64 rng(read_seed+t);Row local;++ready;
    while(!go.load())std::this_thread::yield();
    for(U i=0;i<per;++i){
      rng();U id=rng()%domain;
      if((i%256)==U(t)){
        auto t0=Clock::now();get(ref,id,n,seed,local);auto dt=std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now()-t0).count();
        ++local.hist[std::min<long long>(2000,(dt+999)/1000)];
      }else get(ref,id,n,seed,local);
    }
    ++done; rows[t]=local;e2_unthread(ref);
  });
  while(ready!=T)std::this_thread::yield();
  auto start=Clock::now();go=true;
  // Join instead of spinning on done to avoid competing for a benchmark core.
  for(auto& t:ts)t.join();
  auto dt=std::chrono::duration<double>(Clock::now()-start).count();
  check(done==T,"completion");U hit=0,miss=0;std::array<U,2001> hist{};
  for(int i=0;i<T;++i){auto&r=rows[i];hit+=r.hit;miss+=r.miss;std::printf("worker %d %lu %lu %lu\n",i,r.hit,r.miss,r.hash);for(unsigned j=0;j<hist.size();++j)hist[j]+=r.hist[j];}
  U cnt=std::accumulate(hist.begin(),hist.end(),U{0}),cum=0;unsigned p99=0;for(;p99<hist.size();++p99){cum+=hist[p99];if(cum*100>=99*cnt)break;}
  std::printf("measured ops=%lu hit=%lu miss=%lu seconds=%.9f qps=%.4f samples=%lu p99_us=%u\n",T*per,hit,miss,dt,T*per/dt,cnt,p99);
  e2_close(db);
}
