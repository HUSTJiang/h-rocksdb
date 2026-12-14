// Each writer uses separate keys to allow a complete independent audit after _Exit.
#include "adapter.h"
#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <thread>
#include <vector>
int main(int argc,char** argv) {
  if (argc!=3) return 1;
  bool put=std::strcmp(argv[1],"put")==0;
  if (!put && std::strcmp(argv[1],"read")) return 2;
  auto* db=e2_open(argv[2],put);
  if (!db) return 3;
  constexpr unsigned n=8, count=16391;
  std::atomic<unsigned> ready{0};
  std::atomic<uint64_t> total{0};
  std::vector<std::thread> threads;
  for (unsigned t=0;t<n;++t) {
    threads.emplace_back([&,t] {
      auto* w=e2_thread(db);
      ++ready;
      while (ready<n) std::this_thread::yield();
      for (unsigned i=0;i<count;++i) {
        uint64_t seed=(1+n*i+t)*UINT64_C(0x9e3779b97f4a7c15);
        unsigned char key[32],want[80],value[80];
        std::memcpy(key,&seed,sizeof(seed));
        auto next=[&] { seed^=seed<<13; seed^=seed>>7; seed^=seed<<17; return seed>>40; };
        for (unsigned k=8;k<32;++k) key[k]=next();
        for (auto& b : want) b=next();
        if (put && e2_put(w,key,want)!=1) std::abort();
        if (e2_get(w,key,value)!=1 || std::memcmp(want,value,80)) std::abort();
        total++;
      }
      e2_unthread(w);
    });
  }
  for (auto& t : threads) t.join();
  if (total!=n*count) return 4;
  if (put) {
    unsigned shared=0;
    std::ifstream maps("/proc/self/maps");
    if (!maps) return 5;
    for (std::string line;std::getline(maps,line);)
      if (line.find(" rw-s ")!=std::string::npos &&
          line.find(std::string(argv[2])+"/")!=std::string::npos &&
          line.find(".log")!=std::string::npos) ++shared;
    std::fprintf(stderr,"acked=%u readback=%u shared=%u\n",n*count,n*count,shared);
    std::fflush(stderr);
    std::_Exit(85);
  }
  std::fprintf(stderr,"recovered=%u\n",n*count);
  e2_close(db);
}
