// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).
//
// Shared route capacity budget (docs/epoch_get_and_cuckoo_capacity_design.md
// sections 7, 8.2 and 10.3).
//
// The unit of capacity is the number of logical entries one Cuckoo table can
// hold - never key counts, bucket counts, memory bytes or file sizes. All
// routes share one budget Q and every resident/reserved/retired table
// generation owns exactly one CapacityToken whose capacity is counted in
// exactly one account:
//
//   AccountedCapacity = ResidentCapacity + BuildReservation + RetiredCapacity
//                     <= Q
//
// All state transitions are linearized by the coordinator mutex, which is a
// leaf lock: callers may hold the DB mutex or the epoch writer gate, but the
// coordinator never acquires anything else.

#pragma once

#include "rocksdb/rocksdb_namespace.h"

#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <limits>

namespace ROCKSDB_NAMESPACE {
namespace epoch {

// Admission class of one build reservation (docs/
// route_cuckoo_collision_and_shrink_design.md section 12). Every class is
// bounded by the hard limit; proactive builds are additionally bounded by
// the rebuild watermark, while a shrink build may use the full hard limit
// because its publication immediately releases the replaced generation's
// capacity (it must still never push the accounted total past 100% Q).
enum class BuildAdmission : uint8_t {
  kForeground = 0,  // correctness-driven first touch / trust rebuild
  kProactive = 1,   // background grow / formal rebuild
  kShrink = 2,      // sink-triggered shrink build
};

// The account a capacity token currently belongs to. A token's capacity
// lives in exactly one account at any time; the account is updated by the
// coordinator's linearized transfer operations.
enum class CapacityAccount : uint8_t {
  // Standalone token created without a coordinator (unit tests, unbounded
  // builds). Its capacity participates in no accounting.
  kUnmanaged = 0,
  // Reserved target capacity of a table build that has not been published
  // yet (first-touch, grow, formal rebuild).
  kBuild = 1,
  // Published route state holding a live Cuckoo generation.
  kResident = 2,
  // Removed from the latest route state but still pinned by old readers.
  // Freed when the token is destroyed.
  kRetired = 3,
};

class CapacityCoordinator;

// One table generation's claim on the shared budget. The token dies with the
// last reference to the generation (old readers exited): its destructor
// subtracts the capacity from its current account, which is what makes the
// conservation law hold without a separate reclamation protocol.
class CapacityToken {
 public:
  ~CapacityToken();

  CapacityToken(const CapacityToken&) = delete;
  CapacityToken& operator=(const CapacityToken&) = delete;

  uint64_t capacity() const { return capacity_; }
  uint64_t route() const { return route_; }
  CapacityAccount account() const {
    return account_.load(std::memory_order_relaxed);
  }

  // Standalone token without coordinator accounting (unit tests, builds
  // without a shared budget). Its capacity participates in no account and
  // its destruction releases nothing.
  static std::shared_ptr<CapacityToken> MakeUnmanaged(uint64_t route,
                                                      uint64_t capacity) {
    return std::shared_ptr<CapacityToken>(
        new CapacityToken(nullptr, route, capacity, CapacityAccount::kUnmanaged));
  }

 private:
  friend class CapacityCoordinator;
  // The token keeps the coordinator alive: route states pinned by old
  // snapshots outlive the engine, and the token destructor must always run
  // against a live coordinator for the conservation law to hold. There is
  // no reference cycle - the coordinator never owns tokens.
  CapacityToken(std::shared_ptr<CapacityCoordinator> coordinator,
                uint64_t route, uint64_t capacity, CapacityAccount account)
      : coordinator_(std::move(coordinator)),
        route_(route),
        capacity_(capacity),
        account_(account) {}

  std::shared_ptr<CapacityCoordinator> coordinator_;
  uint64_t route_;
  uint64_t capacity_;
  std::atomic<CapacityAccount> account_;
};

// Watermarks are percentages of Q (docs section 7.4):
//   hard limit 100%  - nothing may push accounted capacity past this
//   eviction 90%     - wakes the eviction monitor
//   eviction 75%     - eviction continues until accounted drops below this
//   rebuild 80%      - background formal rebuild admission bound
struct CapacityWatermarks {
  uint64_t hard_limit_pct = 100;
  uint64_t eviction_trigger_pct = 90;
  uint64_t eviction_target_pct = 75;
  uint64_t rebuild_limit_pct = 80;
};

class CapacityCoordinator
    : public std::enable_shared_from_this<CapacityCoordinator> {
 public:
  // The coordinator must live in a shared_ptr: every capacity token pins the
  // coordinator through shared_from_this(), so route states held by old
  // snapshots keep the budget alive even after the engine is destroyed.
  static std::shared_ptr<CapacityCoordinator> Create(
      uint64_t limit_q, CapacityWatermarks watermarks = {}) {
    return std::shared_ptr<CapacityCoordinator>(
        new CapacityCoordinator(limit_q, watermarks));
  }

  // Reserve `capacity` for a new table build. Returns nullptr when the
  // shared budget cannot fund it. `proactive_build` must be true for
  // background grow/formal-rebuild reservations, which are additionally
  // bounded by the rebuild limit; foreground correctness-driven reservations
  // (first touch of a route that is receiving writes) are only bounded by
  // the hard limit. Either way the reservation is all-or-nothing.
  std::shared_ptr<CapacityToken> TryReserveBuild(uint64_t route,
                                                 uint64_t capacity,
                                                 bool proactive_build);
  // Admission-classified variant (docs
  // route_cuckoo_collision_and_shrink_design.md section 12): kShrink is
  // bounded by the hard limit only - it releases capacity on publication -
  // but like every class it may never push the accounted total past 100% Q.
  std::shared_ptr<CapacityToken> TryReserveBuild(uint64_t route,
                                                 uint64_t capacity,
                                                 BuildAdmission admission);

  // Directly accounts a published generation. Only valid during DB open
  // recovery: no reader exists yet, so no build/retire window is needed
  // (docs section 10.5).
  std::shared_ptr<CapacityToken> TryReserveResident(uint64_t route,
                                                    uint64_t capacity);

  // Publication-time transfers (docs section 7.3: one linearized operation
  // per account move; the caller performs them inside the publication
  // transaction).
  void PromoteBuildToResident(CapacityToken* token);
  void Retire(CapacityToken* token);
  // Give up a build reservation whose candidate will never publish.
  void ReleaseBuild(CapacityToken* token);

  uint64_t limit_q() const { return limit_q_; }
  uint64_t resident_capacity() const {
    std::lock_guard<std::mutex> lock(mu_);
    return resident_;
  }
  uint64_t build_reservation() const {
    std::lock_guard<std::mutex> lock(mu_);
    return build_;
  }
  uint64_t retired_capacity() const {
    std::lock_guard<std::mutex> lock(mu_);
    return retired_;
  }
  uint64_t accounted_capacity() const {
    std::lock_guard<std::mutex> lock(mu_);
    return resident_ + build_ + retired_;
  }
  const CapacityWatermarks& watermarks() const { return watermarks_; }

  // Watermark predicates (docs section 7.4). Watermark events only wake a
  // monitor; they never mutate route state by themselves.
  bool AtOrAboveEvictionTrigger() const {
    std::lock_guard<std::mutex> lock(mu_);
    return resident_ + build_ + retired_ >=
           LimitAtPercent(watermarks_.eviction_trigger_pct);
  }
  bool BelowEvictionTarget() const {
    std::lock_guard<std::mutex> lock(mu_);
    return resident_ + build_ + retired_ <
           LimitAtPercent(watermarks_.eviction_target_pct);
  }
  // True when a proactive build of `capacity` would keep the accounted total
  // within the rebuild limit (docs section 7.4).
  bool WithinRebuildLimit(uint64_t capacity) const {
    std::lock_guard<std::mutex> lock(mu_);
    const uint64_t accounted = resident_ + build_ + retired_;
    const uint64_t bound = LimitAtPercent(watermarks_.rebuild_limit_pct);
    return accounted <= bound && capacity <= bound - accounted;
  }

 private:
  CapacityCoordinator(uint64_t limit_q, CapacityWatermarks watermarks)
      : limit_q_(limit_q), watermarks_(watermarks) {}

  friend class CapacityToken;
  void OnTokenDestroyed(CapacityToken* token);
  uint64_t LimitAtPercent(uint64_t pct) const {
    if (limit_q_ == std::numeric_limits<uint64_t>::max()) return limit_q_;
    return (limit_q_ / 100) * pct + ((limit_q_ % 100) * pct) / 100;
  }

  mutable std::mutex mu_;
  uint64_t limit_q_;
  CapacityWatermarks watermarks_;
  uint64_t resident_ = 0;
  uint64_t build_ = 0;
  uint64_t retired_ = 0;
};

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
