// Copyright (c) Facebook, Inc. and its affiliates. All Rights Reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).

#pragma once

#include <atomic>
#include <cassert>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <unordered_map>
#include <utility>

#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

// Optional, process-local coordination for the simulation, not a production
// GaussDB transaction/snapshot service. Enable only before starting workers,
// and keep this object alive until all participating workers and guards exit.
//
// Admission and publication deliberately have independent locks. A local
// backup must drain admission BEFORE taking a publication fence or entering
// the backup provider: existing transactions must remain able to publish.
class SimulationBackupCoordinator {
 private:
  using Clock = std::chrono::steady_clock;
  using DepthMap =
      std::unordered_map<const SimulationBackupCoordinator*, size_t>;

  struct Gate {
    std::mutex mutex;
    std::condition_variable cv;
    size_t active = 0;
    bool paused = false;
    std::atomic<uint64_t> wait_us{0};
    std::atomic<uint64_t> wait_count{0};
    std::atomic<uint64_t> held_us{0};
  };

 public:
  class LocalPause {
   public:
    ~LocalPause() {
      if (owner_ != nullptr) {
        owner_->Resume(&owner_->admission_, acquired_at_);
      }
    }
    LocalPause(const LocalPause&) = delete;
    LocalPause& operator=(const LocalPause&) = delete;

   private:
    friend class SimulationBackupCoordinator;
    LocalPause(SimulationBackupCoordinator* owner,
               Clock::time_point acquired_at)
        : owner_(owner), acquired_at_(acquired_at) {}
    SimulationBackupCoordinator* owner_;
    Clock::time_point acquired_at_;
  };

  class PublicationFence {
   public:
    ~PublicationFence() {
      if (owner_ != nullptr) {
        owner_->Resume(&owner_->publication_, acquired_at_);
      }
    }
    PublicationFence(const PublicationFence&) = delete;
    PublicationFence& operator=(const PublicationFence&) = delete;

   private:
    friend class SimulationBackupCoordinator;
    PublicationFence(SimulationBackupCoordinator* owner,
                     Clock::time_point acquired_at)
        : owner_(owner), acquired_at_(acquired_at) {}
    SimulationBackupCoordinator* owner_;
    Clock::time_point acquired_at_;
  };

  explicit SimulationBackupCoordinator(bool enabled = false)
      : enabled_(enabled) {}
  SimulationBackupCoordinator(const SimulationBackupCoordinator&) = delete;
  SimulationBackupCoordinator& operator=(const SimulationBackupCoordinator&) =
      delete;

  // Configuration only: do not change while workers or guards are active.
  void Enable(bool enabled = true) { enabled_ = enabled; }

  // Enter/Leave pairs must run on the same thread. Nested transactions on an
  // already admitted thread may enter during a drain, so a merge transaction
  // can finish its nested late writer instead of deadlocking the pause.
  void EnterTransaction() {
    if (enabled_) Enter(&admission_, &transaction_depth_);
  }
  void LeaveTransaction() {
    if (enabled_) Leave(&admission_, &transaction_depth_);
  }

  // Include CSN allocation, the complete CommitWithCsn call (including GDCT
  // publication), and the simulated committed-status update in this scope.
  // These pairs also support same-thread nesting and must not cross threads.
  void BeginPublication() {
    if (enabled_) Enter(&publication_, &publication_depth_);
  }
  void EndPublication() {
    if (enabled_) Leave(&publication_, &publication_depth_);
  }

  Status AcquireLocalPause(uint64_t timeout_ms,
                           std::unique_ptr<LocalPause>* pause) {
    if (pause == nullptr) {
      return Status::InvalidArgument("simulation local pause output is null");
    }
    pause->reset();
    // Allocate before closing a gate, so allocation failure cannot strand an
    // exclusive pause without its releasing owner.
    std::unique_ptr<LocalPause> acquired(new LocalPause(nullptr, {}));
    Clock::time_point acquired_at;
    if (enabled_) {
      Status s =
          Pause(&admission_, transaction_depth_, timeout_ms, &acquired_at);
      if (!s.ok()) return s;
    }
    acquired->owner_ = enabled_ ? this : nullptr;
    acquired->acquired_at_ = acquired_at;
    *pause = std::move(acquired);
    return Status::OK();
  }

  Status AcquirePublicationFence(uint64_t timeout_ms,
                                 std::unique_ptr<PublicationFence>* fence) {
    if (fence == nullptr) {
      return Status::InvalidArgument(
          "simulation publication fence output is null");
    }
    fence->reset();
    std::unique_ptr<PublicationFence> acquired(
        new PublicationFence(nullptr, {}));
    Clock::time_point acquired_at;
    if (enabled_) {
      Status s =
          Pause(&publication_, publication_depth_, timeout_ms, &acquired_at);
      if (!s.ok()) return s;
    }
    acquired->owner_ = enabled_ ? this : nullptr;
    acquired->acquired_at_ = acquired_at;
    *fence = std::move(acquired);
    return Status::OK();
  }

  // Wait metrics count only entries actually blocked by a closed gate, not
  // ordinary mutex contention. Hold metrics count successful exclusive
  // ownership after the drain, exclude drain time, and update on release.
  uint64_t admission_wait_us() const {
    return admission_.wait_us.load(std::memory_order_relaxed);
  }
  uint64_t admission_wait_count() const {
    return admission_.wait_count.load(std::memory_order_relaxed);
  }
  uint64_t publication_wait_us() const {
    return publication_.wait_us.load(std::memory_order_relaxed);
  }
  uint64_t publication_wait_count() const {
    return publication_.wait_count.load(std::memory_order_relaxed);
  }
  uint64_t local_pause_us() const {
    return admission_.held_us.load(std::memory_order_relaxed);
  }
  uint64_t publication_fence_us() const {
    return publication_.held_us.load(std::memory_order_relaxed);
  }

 private:
  static uint64_t ElapsedUs(Clock::time_point start) {
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() -
                                                              start)
            .count());
  }

  void Enter(Gate* gate, DepthMap* depths) {
    size_t& depth = (*depths)[this];
    std::unique_lock<std::mutex> lock(gate->mutex);
    if (depth == 0 && gate->paused) {
      const auto start = Clock::now();
      gate->wait_count.fetch_add(1, std::memory_order_relaxed);
      gate->cv.wait(lock, [gate] { return !gate->paused; });
      gate->wait_us.fetch_add(ElapsedUs(start), std::memory_order_relaxed);
    }
    ++depth;
    ++gate->active;
  }

  void Leave(Gate* gate, DepthMap* depths) {
    auto it = depths->find(this);
    assert(it != depths->end() && it->second != 0);
    if (--it->second == 0) depths->erase(it);
    {
      std::lock_guard<std::mutex> lock(gate->mutex);
      assert(gate->active != 0);
      --gate->active;
    }
    gate->cv.notify_all();
  }

  Status Pause(Gate* gate, const DepthMap& depths, uint64_t timeout_ms,
               Clock::time_point* acquired_at) {
    const auto it = depths.find(this);
    if (it != depths.end() && it->second != 0) {
      return Status::Busy(
          "cannot pause a simulation gate from its active scope");
    }
    const auto now = Clock::now();
    const auto remaining_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            Clock::time_point::max() - now)
            .count();
    if (remaining_ms < 0 || timeout_ms > static_cast<uint64_t>(remaining_ms)) {
      return Status::InvalidArgument("simulation gate timeout is too large");
    }
    const auto deadline = now + std::chrono::milliseconds(timeout_ms);
    std::unique_lock<std::mutex> lock(gate->mutex);
    if (gate->paused) {
      return Status::Busy("a simulation gate pause is already active");
    }
    // Closing admission before draining gives a waiting backup priority over
    // newly arriving work, without relying on shared_mutex implementation
    // fairness. Existing same-thread nested work can still finish.
    gate->paused = true;
    if (!gate->cv.wait_until(lock, deadline,
                             [gate] { return gate->active == 0; })) {
      gate->paused = false;
      lock.unlock();
      gate->cv.notify_all();
      return Status::TimedOut("timed out draining a simulation gate");
    }
    *acquired_at = Clock::now();
    return Status::OK();
  }

  void Resume(Gate* gate, Clock::time_point acquired_at) {
    {
      std::lock_guard<std::mutex> lock(gate->mutex);
      assert(gate->paused && gate->active == 0);
      gate->held_us.fetch_add(ElapsedUs(acquired_at),
                              std::memory_order_relaxed);
      gate->paused = false;
    }
    gate->cv.notify_all();
  }

  bool enabled_;
  Gate admission_;
  Gate publication_;
  inline static thread_local DepthMap transaction_depth_;
  inline static thread_local DepthMap publication_depth_;
};

}  // namespace ROCKSDB_NAMESPACE
