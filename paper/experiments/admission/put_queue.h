#pragma once
// One queue per (DB, CF, WriteOptions). The caller lends its key and value
// until completion. An owner visits only requests that are already waiting.
// Each nonempty handoff is one atomic WriteBatch. No delay to grow groups.
#include <atomic>
#include <cstdint>
#include <thread>
#include <utility>
#if defined(__x86_64__) || defined(__i386__)
#include <immintrin.h>
#endif

template <class Pair>
class PutQueue {
  enum State : unsigned char { kWaiting, kIssue, kFailed, kDone };
  struct Request {
    Request* prev;
    const Pair* args;
    std::atomic<State> state{kWaiting};
    Request(Request* p, const Pair* a) : prev(p), args(a) {}
  };
  // nullptr denotes idle. The sentinel is the end of the waiting list
  // while an owner holds the right to issue one group.
  Request end_{nullptr, nullptr};
  alignas(64) std::atomic<Request*> inbox_{nullptr};
  alignas(64) uint64_t groups_ = 0;
  uint64_t calls_ = 0;

 public:
  // Owner passes a visitor to submit. The visitor enumerates the group
  // exactly once. The callback returns only upon final success/failure.
  template <class Submit>
  bool Put(const Pair& args, Submit&& submit) {
    Request req(&end_, &args);
    Request* top = inbox_.load(std::memory_order_relaxed);
    do {
      req.prev = top ? top : &end_;
    } while (!inbox_.compare_exchange_weak(top, top ? &req : &end_,
                  std::memory_order_acq_rel, std::memory_order_relaxed));
    if (top) {
      unsigned rounds = 0;
      State s;
      while ((s = req.state.load(std::memory_order_acquire)) == kWaiting) {
#if defined(__x86_64__) || defined(__i386__)
        _mm_pause();
#endif
        if (++rounds == 512) {
          std::this_thread::yield();
          rounds = 0;
        }
      }
      if (s != kIssue) return s == kDone;
    }
    // At this point only this owner can call submit. The preceding owner
    // has detached the whole chain starting at req and published kIssue.
    ++groups_;
    bool ok = submit([&](auto&& visit) {
      for (auto* r = &req; r != &end_; r = r->prev) {
        ++calls_;
        visit(*r->args);
      }
    });
    for (auto* r = req.prev; r != &end_;) {
      auto* prev = r->prev;  // the request storage can disappear after store
      r->state.store(ok ? kDone : kFailed, std::memory_order_release);
      r = prev;
    }
    // Either there is no work left or the next owner gets the entire
    // waiting list. No one can remove items other than the current owner.
    top = &end_;
    if (!inbox_.compare_exchange_strong(top, nullptr,
            std::memory_order_release, std::memory_order_relaxed)) {
      auto* next = inbox_.exchange(&end_, std::memory_order_acq_rel);
      next->state.store(kIssue, std::memory_order_release);
    }
    return ok;
  }
  // For diagnostics only, after the client workers have joined.
  uint64_t Groups() const { return groups_; }
  uint64_t Calls() const { return calls_; }
};
