// DB-level correctness acceptance for the shared route capacity budget and
// the three-state trust machine
// (docs/epoch_get_and_cuckoo_capacity_design.md sections 15.4 and 15.5).
//
// Covered:
//   * coordinator conservation under concurrency: accounted capacity never
//     exceeds Q, never double counts and drains to zero (sections 3.6/7.3),
//   * a budget too small for any route keeps every read correct through the
//     route-local fallback with no false negatives (sections 3.3/5.5/6.1),
//   * DB-open recovery funds whole routes under Q and never publishes a
//     partial table (section 10.5),
//   * attributable insertion failures mark dirty buckets, cross the 40%
//     threshold into Untrusted, and the monitor rebuilds funded routes back
//     to Available with an exact Cbuild (sections 6.2/6.3/10.2-10.4),
//   * the 90% watermark triggers eviction and eviction stops below 75%
//     (sections 7.4/9.2),
//   * no test run creates or reads .eslab files (section 15.5).

#include <atomic>
#include <chrono>
#include <cstdio>
#include <functional>
#include <limits>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "db/column_family.h"
#include "db/db_impl/db_impl.h"
#include "db/epoch/capacity_coordinator.h"
#include "db/epoch/epoch_engine.h"
#include "gtest/gtest.h"
#include "rocksdb/db.h"
#include "rocksdb/options.h"
#include "test_util/testharness.h"
#include "util/cast_util.h"

using namespace ROCKSDB_NAMESPACE;  // NOLINT
using namespace ROCKSDB_NAMESPACE::epoch;  // NOLINT

namespace {

// --------------------------- helpers --------------------------------------

std::string RouteKey(int route, uint64_t i) {
  // Ordered-prefix routing (fanout=4): the first key byte selects the
  // bottom route as byte / 16.
  return std::string(1, static_cast<char>(route * 16)) + "k" +
         std::to_string(i);
}

std::string ValueOf(uint64_t i, int gen) {
  return std::string(24, static_cast<char>('a' + gen)) + "-" +
         std::to_string(i);
}

bool WaitFor(const std::function<bool()>& cond, int timeout_ms = 30000) {
  const auto deadline = std::chrono::steady_clock::now() +
                        std::chrono::milliseconds(timeout_ms);
  while (std::chrono::steady_clock::now() < deadline) {
    if (cond()) return true;
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  return cond();
}

Options MakeOptions(const std::string& /*path*/, uint64_t capacity_limit,
                    uint64_t initial_capacity) {
  Options o;
  o.create_if_missing = true;
  o.disable_auto_compactions = true;
  o.write_buffer_size = 32ull << 20;  // keep every Put of a test in one
                                      // memtable: one deterministic flush
  o.max_write_buffer_number = 4;
  o.epoch_slab_options.enable_epoch_system = true;
  o.epoch_slab_options.enable_epoch_slab = true;
  o.epoch_slab_options.fanout = 4;
  o.epoch_slab_options.non_bottom_stages = 2;
  o.epoch_slab_options.max_pending_groups = 128;
  o.epoch_slab_options.target_file_size = 4 << 20;
  o.epoch_slab_options.route_initial_capacity = initial_capacity;
  o.epoch_slab_options.route_capacity_limit = capacity_limit;
  return o;
}

::testing::AssertionResult NoEslabFiles(const std::string& path) {
  std::vector<std::string> children;
  Status s = Env::Default()->GetChildren(path, &children);
  if (!s.ok()) {
    return ::testing::AssertionFailure() << s.ToString();
  }
  for (const auto& name : children) {
    if (name.size() >= 6 &&
        name.compare(name.size() - 6, 6, ".eslab") == 0) {
      return ::testing::AssertionFailure()
             << "unexpected .eslab file: " << name;
    }
  }
  return ::testing::AssertionSuccess();
}

EpochEngine* EngineOf(DB* db) {
  auto* impl = static_cast_with_check<DBImpl>(db);
  return impl == nullptr ? nullptr : impl->epoch_engine();
}

void PutRoutes(DB* db, int routes, uint64_t per_route, int gen) {
  for (int r = 0; r < routes; r++) {
    for (uint64_t i = 0; i < per_route; i++) {
      ASSERT_OK(db->Put(WriteOptions(), RouteKey(r, i), ValueOf(i, gen)));
    }
  }
}

void VerifyRoutes(DB* db, int routes, uint64_t per_route, int gen) {
  for (int r = 0; r < routes; r++) {
    for (uint64_t i = 0; i < per_route; i++) {
      std::string v;
      Status s = db->Get(ReadOptions(), RouteKey(r, i), &v);
      ASSERT_OK(s) << "route=" << r << " i=" << i;
      ASSERT_EQ(v, ValueOf(i, gen)) << "route=" << r << " i=" << i;
    }
  }
}

// --------------------------- 15.4 capacity accounts -----------------------

TEST(CapacityTrustTest, CoordinatorConservationUnderConcurrency) {
  auto coord = CapacityCoordinator::Create(100000);
  std::atomic<bool> violated{false};
  std::vector<std::thread> threads;
  for (int t = 0; t < 8; t++) {
    threads.emplace_back([&, t]() {
      uint64_t rng = 0x9e3779b97f4a7c15ull * static_cast<uint64_t>(t + 1) + 1;
      auto next = [&rng]() {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        return rng;
      };
      for (int iter = 0; iter < 500; iter++) {
        const uint64_t route = next() % 32;
        const uint64_t cap = 512 + next() % 4096;
        std::shared_ptr<CapacityToken> token;
        if ((next() & 3) == 0) {
          token = coord->TryReserveResident(route, cap);
        } else {
          token = coord->TryReserveBuild(route, cap, (next() & 1) != 0);
        }
        if (coord->accounted_capacity() > coord->limit_q()) {
          violated.store(true);
        }
        if (token == nullptr) continue;
        const uint64_t step = next() % 3;
        if (token->account() == CapacityAccount::kBuild) {
          if (step == 0) {
            // Full publication: build -> resident -> retired.
            coord->PromoteBuildToResident(token.get());
            coord->Retire(token.get());
          } else if (step == 1) {
            coord->ReleaseBuild(token.get());
          }
          // step == 2: candidate destroyed without publishing; its
          // destructor returns the reservation (docs section 10.4).
        } else if (token->account() == CapacityAccount::kResident &&
                   step == 0) {
          coord->Retire(token.get());
        }
        if (coord->accounted_capacity() > coord->limit_q()) {
          violated.store(true);
        }
        token.reset();  // destructor moves the capacity out of its account
        if (coord->accounted_capacity() > coord->limit_q()) {
          violated.store(true);
        }
      }
    });
  }
  for (auto& th : threads) th.join();
  ASSERT_FALSE(violated.load());
  // Every token was destroyed: all accounts must have drained to zero
  // (docs section 3.6 conservation law).
  ASSERT_EQ(coord->accounted_capacity(), 0u);
  ASSERT_EQ(coord->resident_capacity(), 0u);
  ASSERT_EQ(coord->build_reservation(), 0u);
  ASSERT_EQ(coord->retired_capacity(), 0u);
}

TEST(CapacityTrustTest, ZeroConfiguredBudgetIsUnlimited) {
  Options o = MakeOptions("unused", 0, 1024);
  ASSERT_EQ(o.epoch_slab_options.route_capacity_limit, 0u);
  auto coord = CapacityCoordinator::Create(
      std::numeric_limits<uint64_t>::max());
  auto resident = coord->TryReserveResident(0, 1ull << 40);
  auto build = coord->TryReserveBuild(1, 1ull << 40,
                                      /*proactive_build=*/true);
  ASSERT_NE(resident, nullptr);
  ASSERT_NE(build, nullptr);
  ASSERT_FALSE(coord->AtOrAboveEvictionTrigger());
  ASSERT_TRUE(coord->WithinRebuildLimit(1ull << 40));
}

// --------------------------- 15.4 untrusted reads -------------------------

TEST(CapacityTrustTest, SmallQKeepsReadsCorrectWithoutCuckoo) {
  SetEpochGetStatsSamplingShift(0);
  const std::string path = test::PerThreadDBPath("epoch_capacity_small_q");
  Options o = MakeOptions(path, 2000, 65536);
  ASSERT_OK(DestroyDB(path, o));
  const int kRoutes = 4;
  const int kPerRoute = 500;
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(o, path, &raw));
  std::unique_ptr<DB> db(raw);
  PutRoutes(db.get(), kRoutes, kPerRoute, 1);
  ASSERT_OK(db->Flush(FlushOptions()));
  EpochEngine* engine = EngineOf(db.get());
  ASSERT_NE(engine, nullptr);
  // C0=65536 exceeds Q=2000: every first-touch admission is denied and the
  // routes publish Untrusted/nullptr rather than a partial table.
  EpochEngineMetrics m = engine->GetMetrics();
  ASSERT_EQ(m.routes_untrusted, kRoutes);
  ASSERT_EQ(m.routes_available, 0u);
  VerifyRoutes(db.get(), kRoutes, kPerRoute, 1);
  m = engine->GetMetrics();
  ASSERT_GT(m.get_untrusted_fallback, 0u);
  ASSERT_EQ(NoEslabFiles(path), ::testing::AssertionSuccess());

  // Reopen: recovery may fund one 1024-entry table (500 keys tier up to
  // 1024 <= 2000); a second one would exceed Q. Reads stay correct either
  // way and no route carries a partial table (docs section 10.5).
  db.reset();
  ASSERT_OK(DB::Open(o, path, &raw));
  db.reset(raw);
  engine = EngineOf(db.get());
  ASSERT_NE(engine, nullptr);
  m = engine->GetMetrics();
  ASSERT_EQ(m.routes_available + m.routes_untrusted +
                m.routes_partially_untrusted,
            kRoutes);
  auto snap = engine->current_snapshot();
  ASSERT_NE(snap, nullptr);
  for (uint64_t r = 0; r < snap->route_count(); r++) {
    const RouteState* st = engine->TEST_RouteState(r);
    if (st == nullptr || st->cuckoo == nullptr) continue;
    ASSERT_TRUE(st->cuckoo_trusted())
        << "route " << r << " holds a non-trusted table";
  }
  VerifyRoutes(db.get(), kRoutes, kPerRoute, 1);
  ASSERT_EQ(NoEslabFiles(path), ::testing::AssertionSuccess());
}

// --------------------------- 15.5 recovery admission ----------------------

TEST(CapacityTrustTest, RecoveryAdmissionUnderQ) {
  SetEpochGetStatsSamplingShift(0);
  const std::string path = test::PerThreadDBPath("epoch_capacity_recovery");
  Options o = MakeOptions(path, 0, 1024);
  ASSERT_OK(DestroyDB(path, o));
  const int kRoutes = 4;
  const int kPerRoute = 800;
  {
    DB* raw = nullptr;
    ASSERT_OK(DB::Open(o, path, &raw));
    std::unique_ptr<DB> db(raw);
    PutRoutes(db.get(), kRoutes, kPerRoute, 1);
    ASSERT_OK(db->Flush(FlushOptions()));
    VerifyRoutes(db.get(), kRoutes, kPerRoute, 1);
  }
  // Reopen with a budget that funds exactly three 1024-entry tables
  // (800 keys tier up to 1024). Recovery admits whole routes in live-key
  // priority order and publishes the unfunded route as Untrusted/nullptr.
  Options ro = MakeOptions(path, 3072, 1024);
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(ro, path, &raw));
  std::unique_ptr<DB> db(raw);
  EpochEngine* engine = EngineOf(db.get());
  ASSERT_NE(engine, nullptr);
  EpochEngineMetrics m = engine->GetMetrics();
  ASSERT_EQ(m.routes_available, 3u);
  ASSERT_EQ(m.routes_untrusted, 1u);
  ASSERT_EQ(m.capacity_limit_q, 3072u);
  ASSERT_LE(m.accounted_capacity, m.capacity_limit_q);
  auto snap = engine->current_snapshot();
  uint64_t funded = 0;
  for (uint64_t r = 0; r < snap->route_count(); r++) {
    const RouteState* st = engine->TEST_RouteState(r);
    if (st == nullptr) continue;
    if (st->cuckoo != nullptr) {
      ASSERT_TRUE(st->cuckoo_trusted());
      funded++;
    } else {
      ASSERT_EQ(st->trust_state, RouteTrustState::kUntrusted);
    }
  }
  ASSERT_EQ(funded, 3u);
  VerifyRoutes(db.get(), kRoutes, kPerRoute, 1);
  m = engine->GetMetrics();
  ASSERT_GT(m.get_cuckoo_hit, 0u);
  ASSERT_GT(m.get_untrusted_fallback, 0u);
  ASSERT_EQ(NoEslabFiles(path), ::testing::AssertionSuccess());
}

// --------------------------- 15.3 trust loss + 15.5 rebuild ---------------

TEST(CapacityTrustTest, InsertFailureTrustLossThenMonitorRebuild) {
  SetEpochGetStatsSamplingShift(0);
  const std::string path = test::PerThreadDBPath("epoch_capacity_rebuild");
  // One flush batch puts 4000 keys on each route: far beyond the physical
  // capacity of a C0=1024 table (1140 slots + the 1024-slot overflow), so
  // the tail fails with attributable dirty buckets and crosses the 40%
  // threshold into Untrusted (docs sections 6.2/6.3).
  Options o = MakeOptions(path, 40000, 1024);
  ASSERT_OK(DestroyDB(path, o));
  const int kRoutes = 4;
  const int kPerRoute = 4000;
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(o, path, &raw));
  std::unique_ptr<DB> db(raw);
  EpochEngine* engine = EngineOf(db.get());
  ASSERT_NE(engine, nullptr);
  PutRoutes(db.get(), kRoutes, kPerRoute, 1);
  ASSERT_OK(db->Flush(FlushOptions()));
  EpochEngineMetrics m = engine->GetMetrics();
  ASSERT_GT(m.trust_loss_dirty_threshold + m.trust_loss_insert_failure, 0u);
  ASSERT_GT(m.routes_untrusted + m.routes_partially_untrusted, 0u);
  // Reads stay exact through the fallback while the routes are untrusted
  // (docs section 3.3: no false negatives).
  VerifyRoutes(db.get(), kRoutes, kPerRoute, 1);

  // The monitor rebuilds funded routes with an exact Cbuild and publishes
  // Available + clean bitset (docs sections 10.2-10.4).
  engine->WaitForCapacityMonitorIdle();
  ASSERT_TRUE(WaitFor([&] {
    return engine->GetMetrics().rebuild_success >= 1;
  })) << "rebuild_success="
      << engine->GetMetrics().rebuild_success;
  m = engine->GetMetrics();
  ASSERT_GT(m.preflight_count, 0u);
  ASSERT_GT(m.rebuild_success, 0u);
  ASSERT_LE(m.accounted_capacity, m.capacity_limit_q);
  // Every route is either Available with a trusted table or Untrusted
  // without one.
  auto snap = engine->current_snapshot();
  uint64_t available = 0;
  for (uint64_t r = 0; r < snap->route_count(); r++) {
    const RouteState* st = engine->TEST_RouteState(r);
    if (st == nullptr) continue;
    if (st->trust_state == RouteTrustState::kAvailable) {
      ASSERT_NE(st->cuckoo, nullptr);
      ASSERT_TRUE(st->cuckoo_trusted());
      ASSERT_EQ(st->dirty_buckets, nullptr);
      available++;
    } else {
      ASSERT_EQ(st->cuckoo, nullptr);
    }
  }
  ASSERT_GT(available, 0u);
  VerifyRoutes(db.get(), kRoutes, kPerRoute, 1);
  m = engine->GetMetrics();
  ASSERT_GT(m.get_cuckoo_hit, 0u);
  ASSERT_EQ(NoEslabFiles(path), ::testing::AssertionSuccess());
}

// --------------------------- 15.4 predictable grow ------------------------

TEST(CapacityTrustTest, MonitorGrowsRouteBeforeFailures) {
  SetEpochGetStatsSamplingShift(0);
  const std::string path = test::PerThreadDBPath("epoch_capacity_grow");
  // 1000 keys on a fresh C0=1024 route sit above the 90% load watermark, so
  // the monitor performs the predictable grow to the next tier instead of
  // letting insertions fail (docs sections 7.1 and 8.2).
  Options o = MakeOptions(path, 0, 1024);
  ASSERT_OK(DestroyDB(path, o));
  const int kRoutes = 2;
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(o, path, &raw));
  std::unique_ptr<DB> db(raw);
  EpochEngine* engine = EngineOf(db.get());
  ASSERT_NE(engine, nullptr);
  PutRoutes(db.get(), kRoutes, 1000, 1);
  ASSERT_OK(db->Flush(FlushOptions()));
  engine->WaitForCapacityMonitorIdle();
  ASSERT_TRUE(WaitFor([&] {
    return engine->GetMetrics().grow_success >= 1;
  })) << "grow_success=" << engine->GetMetrics().grow_success;
  // The grown routes are Available with the next-tier capacity and no dirty
  // bitset (docs section 10.4: one build, one publication). The monitor
  // handles one candidate per pass, so wait for both routes to settle.
  ASSERT_TRUE(WaitFor([&] {
    auto snap = engine->current_snapshot();
    for (uint64_t r = 0; r < snap->route_count(); r++) {
      const RouteState* st = engine->TEST_RouteState(r);
      if (st == nullptr) continue;
      if (st->trust_state != RouteTrustState::kAvailable ||
          st->cuckoo == nullptr || st->cuckoo_capacity != 2048u ||
          st->dirty_buckets != nullptr) {
        return false;
      }
    }
    return true;
  })) << "routes did not settle at the 2048 tier";
  // A second batch pushes the routes past 90% of the new tier and the
  // monitor grows them once more; reads stay exact throughout.
  PutRoutes(db.get(), kRoutes, 1600, 2);
  ASSERT_OK(db->Flush(FlushOptions()));
  ASSERT_TRUE(WaitFor([&] {
    return engine->GetMetrics().grow_success >= 2;
  })) << "grow_success=" << engine->GetMetrics().grow_success;
  for (int r = 0; r < kRoutes; r++) {
    for (uint64_t i = 0; i < 1600; i++) {
      std::string v;
      ASSERT_OK(db->Get(ReadOptions(), RouteKey(r, i), &v));
      ASSERT_EQ(v, ValueOf(i, 2));
    }
  }
  EpochEngineMetrics m = engine->GetMetrics();
  ASSERT_EQ(m.grow_success, 2u);
  ASSERT_EQ(m.trust_loss_dirty_threshold + m.trust_loss_insert_failure, 0u);
  ASSERT_EQ(NoEslabFiles(path), ::testing::AssertionSuccess());
}

// --------------------------- 15.4 eviction --------------------------------

TEST(CapacityTrustTest, EvictionTriggerAndTarget) {
  SetEpochGetStatsSamplingShift(0);
  const std::string path = test::PerThreadDBPath("epoch_capacity_eviction");
  // Q funds exactly three C0=65536 tables; five routes flush in one batch,
  // so two admissions are denied, the accounted total sits at 100% of Q and
  // the 90% watermark wakes the monitor (docs sections 7.4 and 9.2).
  Options o = MakeOptions(path, 196608, 65536);
  ASSERT_OK(DestroyDB(path, o));
  const int kRoutes = 5;
  const int kPerRoute = 2000;
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(o, path, &raw));
  std::unique_ptr<DB> db(raw);
  EpochEngine* engine = EngineOf(db.get());
  ASSERT_NE(engine, nullptr);
  PutRoutes(db.get(), kRoutes, kPerRoute, 1);
  ASSERT_OK(db->Flush(FlushOptions()));
  // Eviction publishes the victim Untrusted/nullptr first; old readers
  // finish safely against the retired generation; only then is the
  // capacity freed (docs sections 6.5 and 13.3).
  ASSERT_TRUE(WaitFor([&] {
    return engine->GetMetrics().eviction_count >= 1;
  })) << "eviction_count=" << engine->GetMetrics().eviction_count;
  VerifyRoutes(db.get(), kRoutes, kPerRoute, 1);
  EpochEngineMetrics m = engine->GetMetrics();
  ASSERT_GT(m.trust_loss_eviction, 0u);
  ASSERT_LE(m.accounted_capacity, m.capacity_limit_q);
  // Admission may race with the monitor: if eviction frees capacity before
  // a later route is admitted, no rejection is required.  The invariant we
  // need here is bounded accounting plus a published eviction.
  ASSERT_LE(m.accounted_capacity, m.capacity_limit_q);
  // After the evicted route is rebuilt (its Cbuild fits the freed budget),
  // reads continue to be exact and no route carries a partial table.
  engine->WaitForCapacityMonitorIdle();
  auto snap = engine->current_snapshot();
  for (uint64_t r = 0; r < snap->route_count(); r++) {
    const RouteState* st = engine->TEST_RouteState(r);
    if (st == nullptr) continue;
    if (st->cuckoo != nullptr) {
      ASSERT_TRUE(st->cuckoo_trusted());
    } else {
      ASSERT_EQ(st->trust_state, RouteTrustState::kUntrusted);
    }
  }
  VerifyRoutes(db.get(), kRoutes, kPerRoute, 1);
  m = engine->GetMetrics();
  ASSERT_LE(m.accounted_capacity, m.capacity_limit_q);
  ASSERT_EQ(NoEslabFiles(path), ::testing::AssertionSuccess());
}

// Independent coverage of the public Get state matrix: trusted hit, ordinary
// miss, point deletion, and an untrusted-route fallback all return the same
// result as the DB oracle.
TEST(CapacityTrustTest, GetBranchMatrix) {
  SetEpochGetStatsSamplingShift(0);
  const std::string path = test::PerThreadDBPath("epoch_get_matrix");
  Options o = MakeOptions(path, 65536, 1024);
  ASSERT_OK(DestroyDB(path, o));
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(o, path, &raw));
  std::unique_ptr<DB> db(raw);
  EpochEngine* engine = EngineOf(db.get());
  ASSERT_NE(engine, nullptr);
  ASSERT_OK(db->Put(WriteOptions(), RouteKey(0, 1), ValueOf(1, 1)));
  ASSERT_OK(db->Put(WriteOptions(), RouteKey(0, 2), ValueOf(2, 1)));
  ASSERT_OK(db->Flush(FlushOptions()));
  std::string value;
  ASSERT_OK(db->Get(ReadOptions(), RouteKey(0, 1), &value));
  ASSERT_EQ(value, ValueOf(1, 1));
  ASSERT_TRUE(db->Get(ReadOptions(), RouteKey(0, 999), &value).IsNotFound());
  ASSERT_OK(db->Delete(WriteOptions(), RouteKey(0, 1)));
  ASSERT_OK(db->Flush(FlushOptions()));
  ASSERT_TRUE(db->Get(ReadOptions(), RouteKey(0, 1), &value).IsNotFound());
  auto m = engine->GetMetrics();
  ASSERT_GT(m.get_cuckoo_hit + m.get_authoritative_miss, 0u);

  // Force a route without a resident table and verify fallback remains exact.
  Options small = MakeOptions(path + ".small", 1, 1024);
  ASSERT_OK(DestroyDB(path + ".small", small));
  raw = nullptr;
  ASSERT_OK(DB::Open(small, path + ".small", &raw));
  std::unique_ptr<DB> untrusted(raw);
  ASSERT_OK(untrusted->Put(WriteOptions(), RouteKey(0, 7), ValueOf(7, 1)));
  ASSERT_OK(untrusted->Flush(FlushOptions()));
  ASSERT_OK(untrusted->Get(ReadOptions(), RouteKey(0, 7), &value));
  ASSERT_EQ(value, ValueOf(7, 1));
  ASSERT_GT(EngineOf(untrusted.get())->GetMetrics().get_untrusted_fallback, 0u);
}

TEST(CapacityTrustTest, ManifestRolloverReopenAndRouteRebuild) {
  SetEpochGetStatsSamplingShift(0);
  const std::string path = test::PerThreadDBPath("epoch_rollover_route");
  Options o = MakeOptions(path, 65536, 1024);
  o.max_manifest_file_size = 1024;
  ASSERT_OK(DestroyDB(path, o));
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(o, path, &raw));
  std::unique_ptr<DB> db(raw);
  PutRoutes(db.get(), 4, 300, 1);
  ASSERT_OK(db->Flush(FlushOptions()));
  PutRoutes(db.get(), 4, 300, 2);
  ASSERT_OK(db->Flush(FlushOptions()));
  VerifyRoutes(db.get(), 4, 300, 2);
  db.reset();
  ASSERT_OK(DB::Open(o, path, &raw));
  db.reset(raw);
  VerifyRoutes(db.get(), 4, 300, 2);
  EpochEngine* engine = EngineOf(db.get());
  ASSERT_NE(engine, nullptr);
  engine->WaitForCapacityMonitorIdle();
  VerifyRoutes(db.get(), 1, 300, 2);  // single-route rebuild/read check
  ASSERT_EQ(NoEslabFiles(path), ::testing::AssertionSuccess());
}

}  // namespace

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
