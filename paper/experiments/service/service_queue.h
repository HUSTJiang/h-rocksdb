#pragma once
// Single-CF, fixed-WriteOptions experiment. A caller owns the request until
// its release/acquire handshake completes. The worker alone submits batches.
#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <mutex>
#include <thread>
#include <ctime>
#include <cstdlib>
#include <type_traits>
#include <utility>
#if defined(__x86_64__) || defined(__i386__)
#include <immintrin.h>
#endif

template <class Pair>
class ServiceQueue {
  struct Request {
    Request* prev = nullptr;
    const Pair* args = nullptr;
    void* closure = nullptr;
    bool (*issue)(Request*) = nullptr;
    std::atomic<int> result{0};
  };
  std::once_flag start_;
  std::thread server_;
  std::mutex mu_;
  std::condition_variable cv_;
  bool stopping_ = false;
  Request asleep_;
  alignas(64) std::atomic<Request*> waiting_{nullptr};
  // Accessed only by the server until callers have joined.
  alignas(64) uint64_t calls_ = 0, groups_ = 0, service_cpu_ns_ = 0;
  static uint64_t ThreadTime() {
    timespec t;
    if (::clock_gettime(CLOCK_THREAD_CPUTIME_ID, &t)!=0) std::abort();
    return static_cast<uint64_t>(t.tv_sec)*1000000000ULL+t.tv_nsec;
  }

  static void Pause() {
#if defined(__x86_64__) || defined(__i386__)
    _mm_pause();
#else
    std::this_thread::yield();
#endif
  }

  Request* Detach() {
    for (int i=0; i<4096; ++i) {
      if (waiting_.load(std::memory_order_relaxed))
        return waiting_.exchange(nullptr,std::memory_order_acquire);
      Pause();
    }
    std::unique_lock<std::mutex> lock(mu_);
    if (stopping_) return nullptr;
    auto* none = static_cast<Request*>(nullptr);
    if (waiting_.compare_exchange_strong(none,&asleep_,std::memory_order_relaxed)) {
      // A producer that sees the sentinel takes mu_ before notifying.
      cv_.wait(lock,[this] {
        return stopping_ || waiting_.load(std::memory_order_acquire)!=&asleep_;
      });
      if (stopping_) return nullptr;
    }
    return waiting_.exchange(nullptr,std::memory_order_acquire);
  }

  void Run() {
    const auto begin=ThreadTime();
    while (auto* batch = Detach()) {
      // At most one request from each synchronous client. Put overlapping
      // requests in enqueue order. No waiting to fill the group.
      Request* first = nullptr;
      while (batch) {
        ++calls_;
        auto* r = batch;
        batch = batch->prev;
        r->prev = first;
        first = r;
      }
      ++groups_;
      const int done = first->issue(first) ? 1 : -1;
      while (first) {
        auto* next = first->prev;
        first->result.store(done,std::memory_order_release);
        first = next;
      }
    }
    service_cpu_ns_=ThreadTime()-begin;
  }

 public:
  uint64_t CpuNs() const { return service_cpu_ns_; }
  // Stop only after all client calls have completed.
  void Stop() {
    if (!server_.joinable()) return;
    {
      std::lock_guard<std::mutex> lock(mu_);
      stopping_ = true;
    }
    cv_.notify_one();
    server_.join();
  }
  ~ServiceQueue() { Stop(); }

  template <class Submit>
  bool Put(const Pair& args, Submit submit) {
    std::call_once(start_,[this] { server_=std::thread([this] { Run(); }); });
    alignas(64) Request r;
    r.args=&args;
    r.closure=&submit;
    r.issue=[](Request* first) {
      auto& call=*static_cast<Submit*>(first->closure);
      return call([&](auto&& visitor) {
        for (auto* p=first; p; p=p->prev) visitor(*p->args);
      });
    };
    auto* old=waiting_.load(std::memory_order_relaxed);
    do {
      r.prev=old==&asleep_ ? nullptr : old;
    } while (!waiting_.compare_exchange_weak(old,&r,std::memory_order_acq_rel,
                                               std::memory_order_relaxed));
    if (old==&asleep_) {
      std::lock_guard<std::mutex> lock(mu_);
      cv_.notify_one();
    }
    for (unsigned i=1; ; ++i) {
      int result=r.result.load(std::memory_order_acquire);
      if (result) return result>0;
      Pause();
      if (i%1024==0) std::this_thread::yield();
    }
  }
  uint64_t Groups() const { return groups_; }
  uint64_t Calls() const { return calls_; }
};
