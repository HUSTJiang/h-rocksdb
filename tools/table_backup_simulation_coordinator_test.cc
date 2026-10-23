// Copyright (c) 2011-present, Facebook, Inc. All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).

#include "tools/table_backup_simulation_coordinator.h"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <future>
#include <memory>
#include <mutex>
#include <thread>
#include <type_traits>

#include "port/stack_trace.h"
#include "test_util/testharness.h"

namespace ROCKSDB_NAMESPACE {
namespace {

using Coordinator = SimulationBackupCoordinator;
using Clock = std::chrono::steady_clock;
constexpr auto kWaitTimeout = std::chrono::seconds(5);

static_assert(!std::is_copy_constructible<Coordinator::LocalPause>::value,
              "local pause must have one releasing owner");
static_assert(!std::is_copy_assignable<Coordinator::PublicationFence>::value,
              "publication fence must have one releasing owner");

class Event {
 public:
  void Set() {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      set_ = true;
    }
    cv_.notify_all();
  }

  bool Wait() {
    std::unique_lock<std::mutex> lock(mutex_);
    return cv_.wait_for(lock, kWaitTimeout, [this] { return set_; });
  }

 private:
  std::mutex mutex_;
  std::condition_variable cv_;
  bool set_ = false;
};

// Gate metrics let these tests observe that admission has actually closed;
// fixed sleeps would only guess at the scheduling order under a loaded host.
template <typename Predicate>
bool WaitUntil(Predicate predicate) {
  const auto deadline = Clock::now() + kWaitTimeout;
  while (!predicate()) {
    if (Clock::now() >= deadline) return false;
    std::this_thread::yield();
  }
  return true;
}

TEST(SimulationBackupCoordinatorTest, DisabledIsNoOp) {
  Coordinator coordinator;
  coordinator.EnterTransaction();
  coordinator.BeginPublication();
  std::unique_ptr<Coordinator::LocalPause> pause;
  std::unique_ptr<Coordinator::PublicationFence> fence;
  ASSERT_OK(coordinator.AcquireLocalPause(0, &pause));
  ASSERT_OK(coordinator.AcquirePublicationFence(0, &fence));
  ASSERT_NE(pause, nullptr);
  ASSERT_NE(fence, nullptr);
  auto other = std::async(std::launch::async, [&] {
    coordinator.EnterTransaction();
    coordinator.BeginPublication();
    coordinator.EndPublication();
    coordinator.LeaveTransaction();
  });
  EXPECT_EQ(other.wait_for(kWaitTimeout), std::future_status::ready);
  other.get();
  fence.reset();
  pause.reset();
  coordinator.EndPublication();
  coordinator.LeaveTransaction();
  EXPECT_EQ(coordinator.admission_wait_count(), 0U);
  EXPECT_EQ(coordinator.admission_wait_us(), 0U);
  EXPECT_EQ(coordinator.publication_wait_count(), 0U);
  EXPECT_EQ(coordinator.publication_wait_us(), 0U);
  EXPECT_EQ(coordinator.local_pause_us(), 0U);
  EXPECT_EQ(coordinator.publication_fence_us(), 0U);
}

TEST(SimulationBackupCoordinatorTest,
     NestedTransactionFinishesWhileLocalPauseDrains) {
  Coordinator coordinator(true);
  Event active, allow_nested, acquired, release_pause;
  std::atomic<bool> stop_contender{false};
  std::atomic<bool> contender_exited{false};
  auto transaction = std::async(std::launch::async, [&] {
    coordinator.EnterTransaction();
    active.Set();
    if (!allow_nested.Wait()) {
      coordinator.LeaveTransaction();
      return Status::TimedOut("test did not permit nested transaction");
    }
    // The outer merge commits before its late writer in the benchmark. Both
    // leaves are valid even though the transaction lifetimes are not a stack.
    coordinator.EnterTransaction();
    coordinator.LeaveTransaction();
    coordinator.LeaveTransaction();
    return Status::OK();
  });
  const bool active_observed = active.Wait();
  auto backup = std::async(std::launch::async, [&] {
    std::unique_ptr<Coordinator::LocalPause> pause;
    Status s = coordinator.AcquireLocalPause(5000, &pause);
    if (!s.ok()) return s;
    acquired.Set();
    return release_pause.Wait() ? Status::OK()
                                : Status::TimedOut("test pause release");
  });
  auto contender = std::async(std::launch::async, [&] {
    // May get admitted before the backup thread starts. Repeating guarantees
    // it eventually observes the closed gate while the first txn is active.
    while (!stop_contender.load(std::memory_order_acquire)) {
      coordinator.EnterTransaction();
      coordinator.LeaveTransaction();
      std::this_thread::yield();
    }
    contender_exited.store(true, std::memory_order_release);
  });
  const bool gate_closed =
      WaitUntil([&] { return coordinator.admission_wait_count() != 0; });
  stop_contender.store(true, std::memory_order_release);
  allow_nested.Set();
  const bool pause_acquired = acquired.Wait();
  const bool contender_blocked =
      !contender_exited.load(std::memory_order_acquire);
  // Release every waiter before assertions, including on a failed event.
  release_pause.Set();
  const Status transaction_status = transaction.get();
  const Status backup_status = backup.get();
  contender.get();

  EXPECT_TRUE(active_observed);
  EXPECT_TRUE(gate_closed);
  EXPECT_TRUE(pause_acquired);
  EXPECT_TRUE(contender_blocked);
  EXPECT_OK(transaction_status);
  EXPECT_OK(backup_status);
  EXPECT_GE(coordinator.admission_wait_count(), 1U);
  EXPECT_EQ(coordinator.publication_wait_count(), 0U);
}

TEST(SimulationBackupCoordinatorTest,
     PublicationFenceDrainsAndBlocksNewCommits) {
  Coordinator coordinator(true);
  Event acquired, release_fence;
  std::atomic<bool> stop_contender{false};
  std::atomic<bool> contender_exited{false};
  coordinator.BeginPublication();
  auto backup = std::async(std::launch::async, [&] {
    std::unique_ptr<Coordinator::PublicationFence> fence;
    Status s = coordinator.AcquirePublicationFence(5000, &fence);
    if (!s.ok()) return s;
    acquired.Set();
    return release_fence.Wait() ? Status::OK()
                                : Status::TimedOut("test fence release");
  });
  auto contender = std::async(std::launch::async, [&] {
    while (!stop_contender.load(std::memory_order_acquire)) {
      coordinator.BeginPublication();
      coordinator.EndPublication();
      std::this_thread::yield();
    }
    contender_exited.store(true, std::memory_order_release);
  });
  const bool gate_closed =
      WaitUntil([&] { return coordinator.publication_wait_count() != 0; });
  stop_contender.store(true, std::memory_order_release);
  // Nested publication must also be able to finish during the drain.
  coordinator.BeginPublication();
  coordinator.EndPublication();
  coordinator.EndPublication();
  const bool fence_acquired = acquired.Wait();
  const bool contender_blocked =
      !contender_exited.load(std::memory_order_acquire);
  release_fence.Set();
  const Status backup_status = backup.get();
  contender.get();

  EXPECT_TRUE(gate_closed);
  EXPECT_TRUE(fence_acquired);
  EXPECT_TRUE(contender_blocked);
  EXPECT_OK(backup_status);
  EXPECT_GE(coordinator.publication_wait_count(), 1U);
  EXPECT_EQ(coordinator.admission_wait_count(), 0U);
}

TEST(SimulationBackupCoordinatorTest, BothTimeoutsRestoreAdmission) {
  Coordinator coordinator(true);
  Event active, release_worker;
  auto worker = std::async(std::launch::async, [&] {
    coordinator.EnterTransaction();
    coordinator.BeginPublication();
    active.Set();
    const bool released = release_worker.Wait();
    coordinator.EndPublication();
    coordinator.LeaveTransaction();
    return released;
  });
  const bool active_observed = active.Wait();
  std::unique_ptr<Coordinator::LocalPause> pause;
  std::unique_ptr<Coordinator::PublicationFence> fence;
  Status local = coordinator.AcquireLocalPause(0, &pause);
  Status publication = coordinator.AcquirePublicationFence(0, &fence);
  const bool outputs_empty = !pause && !fence;
  // Clean up an unexpectedly successful acquisition before reporting a
  // scheduling/test failure, rather than blocking this test on its own guard.
  fence.reset();
  pause.reset();
  // A failed acquisition must not leave either gate closed. The original
  // worker is intentionally still active during these new admissions.
  coordinator.EnterTransaction();
  coordinator.BeginPublication();
  coordinator.EndPublication();
  coordinator.LeaveTransaction();
  release_worker.Set();
  const bool worker_released = worker.get();

  EXPECT_TRUE(active_observed);
  EXPECT_TRUE(local.IsTimedOut()) << local.ToString();
  EXPECT_TRUE(publication.IsTimedOut()) << publication.ToString();
  EXPECT_TRUE(outputs_empty);
  EXPECT_TRUE(worker_released);
  ASSERT_OK(coordinator.AcquireLocalPause(1000, &pause));
  ASSERT_OK(coordinator.AcquirePublicationFence(1000, &fence));
  fence.reset();
  pause.reset();
}

TEST(SimulationBackupCoordinatorTest, OwnActiveScopeAndDuplicateGuardsAreBusy) {
  Coordinator coordinator;
  coordinator.Enable();
  std::unique_ptr<Coordinator::LocalPause> pause;
  std::unique_ptr<Coordinator::PublicationFence> fence;
  coordinator.EnterTransaction();
  EXPECT_TRUE(coordinator.AcquireLocalPause(0, &pause).IsBusy());
  coordinator.LeaveTransaction();
  coordinator.BeginPublication();
  EXPECT_TRUE(coordinator.AcquirePublicationFence(0, &fence).IsBusy());
  coordinator.EndPublication();

  ASSERT_OK(coordinator.AcquireLocalPause(1000, &pause));
  ASSERT_OK(coordinator.AcquirePublicationFence(1000, &fence));
  std::unique_ptr<Coordinator::LocalPause> other_pause;
  std::unique_ptr<Coordinator::PublicationFence> other_fence;
  EXPECT_TRUE(coordinator.AcquireLocalPause(0, &other_pause).IsBusy());
  EXPECT_TRUE(coordinator.AcquirePublicationFence(0, &other_fence).IsBusy());
  EXPECT_EQ(other_pause, nullptr);
  EXPECT_EQ(other_fence, nullptr);
  fence.reset();
  pause.reset();
}

TEST(SimulationBackupCoordinatorTest, GuardsReleaseOnFailureAndException) {
  Coordinator coordinator(true);
  const auto fail_with_guards = [&]() {
    std::unique_ptr<Coordinator::LocalPause> pause;
    std::unique_ptr<Coordinator::PublicationFence> fence;
    Status s = coordinator.AcquireLocalPause(1000, &pause);
    if (!s.ok()) return s;
    s = coordinator.AcquirePublicationFence(1000, &fence);
    return s.ok() ? Status::Aborted("injected source acquisition failure") : s;
  };
  EXPECT_TRUE(fail_with_guards().IsAborted());
  coordinator.EnterTransaction();
  coordinator.BeginPublication();
  coordinator.EndPublication();
  coordinator.LeaveTransaction();

  struct InjectedException {};
  bool caught = false;
  try {
    std::unique_ptr<Coordinator::LocalPause> pause;
    std::unique_ptr<Coordinator::PublicationFence> fence;
    ASSERT_OK(coordinator.AcquireLocalPause(1000, &pause));
    ASSERT_OK(coordinator.AcquirePublicationFence(1000, &fence));
    throw InjectedException();
  } catch (const InjectedException&) {
    caught = true;
  }
  EXPECT_TRUE(caught);
  std::unique_ptr<Coordinator::LocalPause> pause;
  std::unique_ptr<Coordinator::PublicationFence> fence;
  ASSERT_OK(coordinator.AcquireLocalPause(1000, &pause));
  ASSERT_OK(coordinator.AcquirePublicationFence(1000, &fence));
  fence.reset();
  pause.reset();
  coordinator.EnterTransaction();
  coordinator.BeginPublication();
  coordinator.EndPublication();
  coordinator.LeaveTransaction();
}

}  // namespace
}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
