#include "adapter.h"
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <map>
#include <numeric>
#include <random>
#include <string>
#include <sys/resource.h>
#include <thread>
#include <vector>
using U=uint64_t;
using Clock=std::chrono::steady_clock;
using Key=std::array<unsigned char,32>;
using Value=std::array<unsigned char,VALUE_BYTES>;
static void check(bool ok,const char* reason){if(!ok){std::fprintf(stderr,"FAIL %s\n",reason);std::abort();}}
static Key make_key(U id) {
  Key k;
  k.fill('0');
#if KEY_FORMAT == 1
  for(unsigned i=0;i<8;++i)k[i]=id>>(8*i);
#elif KEY_FORMAT == 2
  for(unsigned i=0;i<8;++i)k[i]=id>>(8*(7-i));
#elif KEY_FORMAT == 3
  constexpr char hex[]="0123456789abcdef";
  const U tenant=id%64;
  k[0]='t';
  k[1]=':';
  k[2]=hex[tenant/16];
  k[3]=hex[tenant%16];
  k[4]=':';
  for(unsigned i=0;i<8;++i)k[5+i]=(id/64)>>(8*(7-i));
#else
#error Specify the key encoding
#endif
  return k;
}
static U mix(U x){x^=x>>30;x*=0xbf58476d1ce4e5b9ull;x^=x>>27;x*=0x94d049bb133111ebull;return x^(x>>31);}
static Value make_value(U id,U seed){Value v;U x=mix(id^mix(seed));for(unsigned i=0;i<v.size()/8;++i){U w=mix(x+i);std::memcpy(v.data()+8*i,&w,8);}return v;}
static void fetch(void* ref,U id,U seed){auto key=make_key(id);Value v;check(e2_get(ref,key.data(),v.data())==1,"missing");check(v==make_value(id,seed),"value mismatch");}
struct Accounting{U read,major,minor,device;};
static Accounting counters(){
  std::ifstream f("/proc/self/io");std::string k;U value,rd=0;bool found=false;
  while(f>>k>>value)if(k=="read_bytes:"){rd=value;found=true;break;}
  U completed,merged,sectors;std::ifstream ds("/sys/class/block/nvme0n1/stat");
  check(bool(ds>>completed>>merged>>sectors),"device read counters");
  rusage r{};check(found&&getrusage(RUSAGE_SELF,&r)==0,"counters");return {rd,(U)r.ru_majflt,(U)r.ru_minflt,sectors*512};
}
static U draw(std::mt19937_64& gen,U n,bool hot){
  U bucket=gen(),v=gen();if(!hot)return v%n;
  U top=std::max<U>(n/100,1);return bucket%100<95?v%top:top+v%(n-top);
}
static void phase(void* db,U n,U load,U read,U per,bool hot,const char* role){
  constexpr int T=8;std::array<U,T> hashes{},hot_counts{};
  std::array<std::array<U,2001>,T> hist{};std::atomic<int> ready{0};
  std::atomic<bool> go{false};std::vector<std::thread> threads;
  for(int t=0;t<T;++t)threads.emplace_back([&,t]{
    auto ref=e2_thread(db);check(ref,"ref");std::mt19937_64 gen(read+t);++ready;
    while(!go.load())std::this_thread::yield();
    U digest=0,hot_count=0;
    for(U i=0;i<per;++i){
      auto id=draw(gen,n,hot);hot_count+=id<n/100;
      if(i%256==U(t)){
        auto start=Clock::now();fetch(ref,id,load);
        auto ns=std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now()-start).count();
        ++hist[t][std::min<long long>(2000,(ns+999)/1000)];
      }else fetch(ref,id,load);
      digest=digest*UINT64_C(11400714819323198485)+id;
    }
    hashes[t]=digest;hot_counts[t]=hot_count;e2_unthread(ref);
  });
  while(ready!=T)std::this_thread::yield();
  auto a=counters();auto beg=Clock::now();go=true;for(auto&th:threads)th.join();
  auto sec=std::chrono::duration<double>(Clock::now()-beg).count();auto b=counters();
  std::array<U,2001> all{};for(auto&h:hist)for(unsigned i=0;i<h.size();++i)all[i]+=h[i];
  U count=std::accumulate(all.begin(),all.end(),U{0}),acc=0;unsigned p99=0;
  for(;p99<all.size();++p99){acc+=all[p99];if(acc*100>=count*99)break;}
  U digest=0;for(auto h:hashes)digest=digest*31+h;
  std::printf("phase=%s ops=%lu seconds=%.9f qps=%.4f read_bytes=%lu major=%lu minor=%lu nvme_read_bytes=%lu p99=%u hist=%lu hash=%lu hot_ids=%lu\n",role,T*per,sec,T*per/sec,b.read-a.read,b.major-a.major,b.minor-a.minor,b.device-a.device,p99,count,digest,std::accumulate(hot_counts.begin(),hot_counts.end(),U{0}));
  std::printf("histogram=%s",role);for(unsigned i=0;i<all.size();++i)if(all[i])std::printf(" %u:%lu",i,all[i]);std::puts("");std::fflush(stdout);
}
int main(int argc,char**av){
  check(argc==5||argc==9,"args");std::string mode(av[1]);bool load=mode=="load";
  check(((load||mode=="geometry")&&argc==5)||(mode=="run"&&argc==9),"mode");
  U n=std::stoull(av[3]),seed=std::stoull(av[4]);void* db=e2_open(av[2],load);check(db,"open");
  if(mode=="geometry"){
    auto w=e2_thread(db);
    std::map<std::array<U,3>,U> groups;
    for(U id=0;id<n;++id){
      auto key=make_key(id);
      Value v;
      std::array<U,3> group;
      check(encoding_geometry(w,key.data(),v.data(),&group[0],&group[1],&group[2])==1,"geometry read");
      check(v==make_value(id,seed),"geometry value");
      ++groups[group];
    }
    for(const auto& [g,count]:groups)std::printf("geometry route=%lu canonical=%lu attempts=%lu keys=%lu\n",g[0],g[1],g[2],count);
    e2_unthread(w);e2_close(db);return 0;
  }
  if(load){
    std::vector<uint32_t> order(n);std::iota(order.begin(),order.end(),0u);std::mt19937_64 gen(seed);std::shuffle(order.begin(),order.end(),gen);
    void* w=e2_thread(db);check(w,"loader");for(auto id:order){auto k=make_key(id);auto v=make_value(id,seed);check(e2_put(w,k.data(),v.data())==1,"put");}
    e2_unthread(w);check(e2_drain(db)==1,"drain");e2_close(db);std::printf("loaded n=%lu seed=%lu\n",n,seed);return 0;
  }
  U read=std::stoull(av[5]),per=std::stoull(av[6]),warm=std::stoull(av[7]);bool hot=std::string(av[8])=="hot";
  phase(db,n,seed,read+1000000,warm,hot,"warm");
  phase(db,n,seed,read,per,hot,"first");phase(db,n,seed,read+10000,per,hot,"second");
  e2_close(db);
}
