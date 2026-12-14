// Verify that no request returns early or gets the outcome of another group.
#include "service_queue.h"
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <vector>

static void check(bool x) { if (!x) std::abort(); }
struct Op {
  size_t id;
  std::atomic<unsigned> *status;
};
int main() {
  constexpr size_t count=30000;
  for (unsigned n : {1U, 2U, 4U, 8U, 16U}) {
    ServiceQueue<Op> q;
    std::vector<std::atomic<unsigned>> outcome(n*count);
    for (auto& r : outcome) r.store(0);
    std::atomic<unsigned> writers{0}, ready{0};
    unsigned long calls=0, failures=0;
    std::vector<std::thread> workers;
    for (size_t j=0;j<n;++j) {
      workers.emplace_back([&,j] {
        ++ready;
        while (ready!=n) std::this_thread::yield();
        for (size_t i=0;i<count;++i) {
          size_t id=j*count+i;
          bool ok=q.Put(Op{id, &outcome[id]}, [&](auto visit) {
            check(writers.fetch_add(1)==0);
            bool good=(++calls%13)!=0;
            if (calls%113==0) std::this_thread::yield();
            visit([&](const Op& r) {
              check(r.status==&outcome.at(r.id));
              check(r.status->exchange(good ? 1 : 2)==0);
              if (!good) ++failures;
            });
            check(writers.fetch_sub(1)==1);
            return good;
          });
          check(outcome[id].load()==(ok ? 1 : 2));
        }
      });
    }
    for (auto& t : workers) t.join();
    check(failures>0 && q.Groups()==calls && q.Calls()==n*count);
    std::printf("workers=%u calls=%zu groups=%lu failures=%lu\n",n,n*count,calls,failures);
    q.Stop();
    check(q.CpuNs()>0);
  }
  ServiceQueue<int> q;
  for (int i=0;i<20;++i) {
    std::this_thread::sleep_for(std::chrono::milliseconds(4));
    int count=0;
    check(q.Put(i,[&](auto visit) {
      visit([&](const int& a) { ++count; check(a==i); });
      return true;
    }));
    check(count==1);
  }
  q.Stop();
  check(q.Groups()==20 && q.Calls()==20 && q.CpuNs()>0);
  std::printf("wakeups=20\n");
}
