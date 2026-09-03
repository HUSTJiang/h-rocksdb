// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).

#include "db/epoch/capacity_coordinator.h"

#include <cassert>

namespace ROCKSDB_NAMESPACE {
namespace epoch {

CapacityToken::~CapacityToken() {
  if (coordinator_ != nullptr) {
    coordinator_->OnTokenDestroyed(this);
  }
}

std::shared_ptr<CapacityToken> CapacityCoordinator::TryReserveBuild(
    uint64_t route, uint64_t capacity, bool proactive_build) {
  return TryReserveBuild(route, capacity, proactive_build
                                              ? BuildAdmission::kProactive
                                              : BuildAdmission::kForeground);
}

std::shared_ptr<CapacityToken> CapacityCoordinator::TryReserveBuild(
    uint64_t route, uint64_t capacity, BuildAdmission admission) {
  std::lock_guard<std::mutex> lock(mu_);
  const uint64_t bound = LimitAtPercent(
      admission == BuildAdmission::kProactive
          ? watermarks_.rebuild_limit_pct
          : watermarks_.hard_limit_pct);
  const uint64_t accounted = resident_ + build_ + retired_;
  if (capacity == 0 || accounted > bound || capacity > bound - accounted) {
    return nullptr;
  }
  build_ += capacity;
  return std::shared_ptr<CapacityToken>(new CapacityToken(
      shared_from_this(), route, capacity, CapacityAccount::kBuild));
}

std::shared_ptr<CapacityToken> CapacityCoordinator::TryReserveResident(
    uint64_t route, uint64_t capacity) {
  std::lock_guard<std::mutex> lock(mu_);
  const uint64_t accounted = resident_ + build_ + retired_;
  const uint64_t bound = LimitAtPercent(watermarks_.hard_limit_pct);
  if (capacity == 0 || accounted > bound || capacity > bound - accounted) {
    return nullptr;
  }
  resident_ += capacity;
  return std::shared_ptr<CapacityToken>(new CapacityToken(
      shared_from_this(), route, capacity, CapacityAccount::kResident));
}

void CapacityCoordinator::PromoteBuildToResident(CapacityToken* token) {
  assert(token != nullptr && token->coordinator_.get() == this);
  std::lock_guard<std::mutex> lock(mu_);
  const CapacityAccount expected = CapacityAccount::kBuild;
  if (token->account_.load(std::memory_order_relaxed) != expected) {
    // A promoted token is promoted exactly once by its publication
    // transaction; anything else is an accounting invariant violation.
    assert(false);
    return;
  }
  assert(build_ >= token->capacity_);
  build_ -= token->capacity_;
  resident_ += token->capacity_;
  token->account_.store(CapacityAccount::kResident, std::memory_order_relaxed);
}

void CapacityCoordinator::Retire(CapacityToken* token) {
  assert(token != nullptr && token->coordinator_.get() == this);
  std::lock_guard<std::mutex> lock(mu_);
  if (token->account_.load(std::memory_order_relaxed) !=
      CapacityAccount::kResident) {
    assert(false);
    return;
  }
  assert(resident_ >= token->capacity_);
  resident_ -= token->capacity_;
  retired_ += token->capacity_;
  token->account_.store(CapacityAccount::kRetired, std::memory_order_relaxed);
}

void CapacityCoordinator::ReleaseBuild(CapacityToken* token) {
  assert(token != nullptr && token->coordinator_.get() == this);
  // Keep the coordinator alive until the lock is released: moving the token's
  // reference into a local declared before the lock guard makes the local die
  // after the guard (reverse declaration order) even when this call drops the
  // last reference.
  std::shared_ptr<CapacityCoordinator> keep_alive =
      std::move(token->coordinator_);
  std::lock_guard<std::mutex> lock(mu_);
  if (token->account_.load(std::memory_order_relaxed) !=
      CapacityAccount::kBuild) {
    assert(false);
    return;
  }
  assert(build_ >= token->capacity_);
  build_ -= token->capacity_;
  token->account_.store(CapacityAccount::kUnmanaged, std::memory_order_relaxed);
}

void CapacityCoordinator::OnTokenDestroyed(CapacityToken* token) {
  // See ReleaseBuild: the token's coordinator reference must outlive the
  // mutex guard even when this destruction drops the last reference.
  std::shared_ptr<CapacityCoordinator> keep_alive =
      std::move(token->coordinator_);
  std::lock_guard<std::mutex> lock(mu_);
  switch (token->account_.load(std::memory_order_relaxed)) {
    case CapacityAccount::kBuild:
      // A build candidate that was destroyed without publishing: its
      // reservation is returned (docs section 10.4).
      assert(build_ >= token->capacity_);
      build_ -= token->capacity_;
      break;
    case CapacityAccount::kResident:
      // The last published reference to a live generation disappeared
      // without a replacement publication (engine shutdown).
      assert(resident_ >= token->capacity_);
      resident_ -= token->capacity_;
      break;
    case CapacityAccount::kRetired:
      // All old readers exited: the retired generation's memory is freed
      // and its capacity leaves the account (docs sections 6.5 and 13.3).
      assert(retired_ >= token->capacity_);
      retired_ -= token->capacity_;
      break;
    case CapacityAccount::kUnmanaged:
      break;
  }
}

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
