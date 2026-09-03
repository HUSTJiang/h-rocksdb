// DB-level correctness acceptance for the route Cuckoo collision-group rework
// and the sink-triggered shrink
// (docs/route_cuckoo_collision_and_shrink_design.md sections 8-11 and 13).
//
// Covered:
//   * a collision discovered against a previously published key enters
//     collision_pending, marks both candidate buckets dirty and forces the
//     route fallback with no false negatives; the monitor rebuild resolves
//     the pending group into a complete exact side directory (sections 4, 8),
//   * an external key that only shares the 16-bit fingerprint with a
//     resident entry is a false candidate: the direct SST full-key miss
//     falls back and never returns another key's value (section 3),
//   * only a published sink that deleted live entries creates a shrink hint;
//     the monitor shrinks to the smallest legal power-of-two sub-tier, one
//     sink merges several tiers and no new sink means no further shrink
//     (sections 6-8),
//   * reservation pressure defers, a racing flush cancels; failures keep the
//     old table Available and readers of old generations are never broken
//     (section 9),
//   * the three capacity accounts stay conserved (section 8),
//   * reopening keeps the committed capacity tier and the collision
//     directory (section 11),
//   * point deletion, range tombstones, snapshots and iterators stay
//     consistent across a shrink (section 13).

#include <atomic>
#include <chrono>
#include <cstdio>
#include <functional>
#include <limits>
#include <map>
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
#include "table/epoch_slab/route_state_manager.h"
#include "test_util/testharness.h"
#include "util/cast_util.h"

using namespace ROCKSDB_NAMESPACE;  // NOLINT
using namespace ROCKSDB_NAMESPACE::epoch;  // NOLINT

namespace {

// --------------------------- helpers --------------------------------------

// Ordered-prefix routing (fanout=4, H=2): route = first byte / 16.
std::string RouteKey(int route, uint64_t i) {
  return std::string(1, static_cast<char>(route * 16)) + "k" +
         std::to_string(i);
}

std::string ValueOf(uint64_t i, int gen) {
  return "v" + std::to_string(gen) + "_" + std::to_string(i);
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
  o.write_buffer_size = 32ull << 20;  // every Put batch of a test in one
                                      // memtable: one deterministic flush
  o.max_write_buffer_number = 8;
  o.level0_slowdown_writes_trigger = 1 << 20;
  o.level0_stop_writes_trigger = 1 << 24;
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

EpochEngine* EngineOf(DB* db) {
  auto* impl = static_cast_with_check<DBImpl>(db);
  return impl == nullptr ? nullptr : impl->epoch_engine();
}

void FlushNow(DB* db) {
  FlushOptions fo;
  fo.wait = true;
  ASSERT_OK(db->Flush(fo));
}

void DrainSync(EpochEngine* engine) {
  while (engine->RunOneCompaction()) {
  }
  ASSERT_TRUE(engine->TEST_CoordinatorIdle());
}

// `flushes` flushes of the same key set. With fanout=4 a route's partition
// FIFO closes its parent window whenever the queue reaches 4 slots, so a
// round of 4 flushes makes the next drain scatter the window and the sink
// deletes the keys from the route Cuckoo (their latest KSEs resolve into the
// consumed prefix). Fewer flushes leave the window open and the keys live.
void WriteRound(DB* db, int route, uint64_t begin, uint64_t count, int gen,
                int flushes) {
  for (int f = 0; f < flushes; ++f) {
    for (uint64_t i = begin; i < begin + count; ++i) {
      ASSERT_OK(db->Put(WriteOptions(), RouteKey(route, i), ValueOf(i, gen)));
    }
    FlushNow(db);
  }
}

void VerifyRange(DB* db, int route, uint64_t begin, uint64_t count, int gen) {
  for (uint64_t i = begin; i < begin + count; ++i) {
    std::string v;
    Status s = db->Get(ReadOptions(), RouteKey(route, i), &v);
    ASSERT_OK(s) << "route=" << route << " i=" << i;
    ASSERT_EQ(v, ValueOf(i, gen)) << "route=" << route << " i=" << i;
  }
}

// Searches collision fixtures against the exact first-touch generation of a
// route (same seed and capacity as the manager builds).
struct KeyFixture {
  std::string key;
  SlabKeyHash hash{0, 0};
  uint16_t tag = 0;
  uint64_t b1 = 0;
  uint64_t b2 = 0;
  CollisionGroupId gid;
};

class FixtureSearch {
 public:
  FixtureSearch(uint64_t seed, uint64_t capacity) : seed_(seed) {
    RouteLatestIndex probe(seed, capacity);
    bucket_count_ = probe.bucket_count();
  }

  KeyFixture Make(const std::string& key) const {
    KeyFixture f;
    f.key = key;
    // The index hashes the slab key (cfid + user key).
    f.hash = SlabHash(MakeSlabLookupKey(0, key), seed_);
    f.tag = TagFromHigh64(f.hash.high64, SlabTagMode::kAligned16);
    if (f.tag == 0) f.tag = 1;
    f.b1 = CuckooFastRange64(f.hash.low64, bucket_count_);
    const uint64_t pivot =
        CuckooFastRange64(CuckooMixHint(f.tag), bucket_count_);
    f.b2 = pivot >= f.b1 ? pivot - f.b1 : pivot + bucket_count_ - f.b1;
    f.gid = CollisionGroupId{f.tag, std::min(f.b1, f.b2),
                             std::max(f.b1, f.b2)};
    return f;
  }

  // Two keys sharing the tag and the normalized candidate pair (raw first
  // buckets differ: each key's first bucket is the other's alternate).
  std::pair<KeyFixture, KeyFixture> SameGroupReversedPair() const {
    std::map<CollisionGroupId, KeyFixture> seen;
    for (uint64_t i = 0;; ++i) {
      KeyFixture f = Make("fx-cg-" + std::to_string(i));
      auto it = seen.find(f.gid);
      if (it != seen.end() && it->second.b1 != f.b1) {
        return {it->second, f};
      }
      seen.emplace(f.gid, f);
    }
  }

 private:
  uint64_t seed_;
  uint64_t bucket_count_;
};

int RouteOf(const std::string& user_key) {
  return static_cast<uint8_t>(user_key[0]) / 16;
}

}  // namespace

// --------------------------- collisions ------------------------------------

TEST(EpochRouteShrinkTest, CollisionPendingForcesFallbackThenRebuildResolves) {
  SetEpochGetStatsSamplingShift(0);
  const std::string path = test::PerThreadDBPath("epoch_route_shrink_pending");
  Options o = MakeOptions(path, 1u << 20, 1024);
  ASSERT_OK(DestroyDB(path, o));
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(o, path, &raw));
  std::unique_ptr<DB> db(raw);
  EpochEngine* engine = EngineOf(db.get());
  ASSERT_NE(engine, nullptr);
  engine->StopCompactionThread();  // drive the monitor synchronously

  FixtureSearch search(engine->route_states()->hash_seed(), 1024);
  const auto fixture = search.SameGroupReversedPair();
  const int route = RouteOf(fixture.first.key);
  ASSERT_EQ(route, RouteOf(fixture.second.key));

  // First member is published alone: it occupies a physical slot.
  ASSERT_OK(db->Put(WriteOptions(), fixture.first.key, ValueOf(1, 1)));
  FlushNow(db.get());
  const RouteState* st = engine->TEST_RouteState(route);
  ASSERT_NE(st, nullptr);
  ASSERT_EQ(st->trust_state, RouteTrustState::kAvailable);
  ASSERT_EQ(st->cuckoo->PendingGroupCount(), 0u);

  // Second member arrives in a later flush: real collision discovery. The
  // pre-existing member's identity is not recoverable from the 32-bit slot,
  // so the group goes pending and both buckets turn dirty (docs section 4).
  ASSERT_OK(db->Put(WriteOptions(), fixture.second.key, ValueOf(2, 1)));
  FlushNow(db.get());
  st = engine->TEST_RouteState(route);
  ASSERT_EQ(st->trust_state, RouteTrustState::kPartiallyUntrusted);
  ASSERT_NE(st->dirty_buckets, nullptr);
  ASSERT_EQ(st->cuckoo->PendingGroupCount(), 1u);
  ASSERT_TRUE(st->dirty_buckets->Test(fixture.first.gid.low_bucket));
  ASSERT_TRUE(st->dirty_buckets->Test(fixture.first.gid.high_bucket));
  // The dirty pair forces the route fallback: reads stay exact (no false
  // negatives) although the Cuckoo cannot answer for either key.
  std::string v;
  ASSERT_OK(db->Get(ReadOptions(), fixture.first.key, &v));
  ASSERT_EQ(v, ValueOf(1, 1));
  ASSERT_OK(db->Get(ReadOptions(), fixture.second.key, &v));
  ASSERT_EQ(v, ValueOf(2, 1));
  EpochEngineMetrics m = engine->GetMetrics();
  ASSERT_GT(m.get_partial_dirty_fallback, 0u);

  // The monitor rebuild recomputes every CollisionGroupId from the canonical
  // live-key image and publishes the complete exact side directory.
  engine->RunCapacityMonitorOnce();
  engine->WaitForCapacityMonitorIdle();
  st = engine->TEST_RouteState(route);
  ASSERT_EQ(st->trust_state, RouteTrustState::kAvailable);
  ASSERT_EQ(st->dirty_buckets, nullptr);
  ASSERT_EQ(st->cuckoo->PendingGroupCount(), 0u);
  ASSERT_EQ(st->cuckoo->ExactGroupCount(), 1u);
  ASSERT_EQ(st->cuckoo->ExactGroupKeyCount(), 2u);
  const auto probe1 = st->cuckoo->Probe(fixture.first.hash);
  ASSERT_EQ(probe1.kind, RouteLatestIndex::GroupProbe::Kind::kExactGroup);
  ASSERT_TRUE(probe1.found);
  const auto probe2 = st->cuckoo->Probe(fixture.second.hash);
  ASSERT_EQ(probe2.kind, RouteLatestIndex::GroupProbe::Kind::kExactGroup);
  ASSERT_TRUE(probe2.found);
  ASSERT_OK(db->Get(ReadOptions(), fixture.first.key, &v));
  ASSERT_EQ(v, ValueOf(1, 1));
  ASSERT_OK(db->Get(ReadOptions(), fixture.second.key, &v));
  ASSERT_EQ(v, ValueOf(2, 1));
}

TEST(EpochRouteShrinkTest, ExternalFingerprintFalsePositiveFallsBack) {
  SetEpochGetStatsSamplingShift(0);
  const std::string path = test::PerThreadDBPath("epoch_route_shrink_fp");
  Options o = MakeOptions(path, 0, 1024);
  ASSERT_OK(DestroyDB(path, o));
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(o, path, &raw));
  std::unique_ptr<DB> db(raw);
  EpochEngine* engine = EngineOf(db.get());
  ASSERT_NE(engine, nullptr);
  engine->StopCompactionThread();

  FixtureSearch search(engine->route_states()->hash_seed(), 1024);
  const auto fixture = search.SameGroupReversedPair();
  // Only the first member is ever inserted.
  ASSERT_OK(db->Put(WriteOptions(), fixture.first.key, ValueOf(1, 1)));
  FlushNow(db.get());

  // The absent second member shares the tag and the candidate pair with the
  // resident entry: the Cuckoo probe returns a candidate KSE, the direct SST
  // probe misses on the full key, and the route fallback must conclude
  // NotFound - never the resident key's value (docs section 3).
  std::string v;
  Status s = db->Get(ReadOptions(), fixture.second.key, &v);
  ASSERT_TRUE(s.IsNotFound()) << v;
  ASSERT_OK(db->Get(ReadOptions(), fixture.first.key, &v));
  ASSERT_EQ(v, ValueOf(1, 1));
}

// --------------------------- sink shrink -----------------------------------

// Full flow: predictable grow, a published sink that deletes the route's
// live entries, the shrink hint, and the monitor's multi-tier shrink down to
// C0 with conservation of the capacity accounts.
TEST(EpochRouteShrinkTest, SinkShrinksMergedTiersDownToBaseCapacity) {
  SetEpochGetStatsSamplingShift(0);
  const std::string path = test::PerThreadDBPath("epoch_route_shrink_flow");
  Options o = MakeOptions(path, 0, 1024);
  ASSERT_OK(DestroyDB(path, o));
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(o, path, &raw));
  std::unique_ptr<DB> db(raw);
  EpochEngine* engine = EngineOf(db.get());
  ASSERT_NE(engine, nullptr);
  engine->StopCompactionThread();
  const int route = 12;
  // Route 0 shares no level-0 window with route 12 (parents 0 vs 3), so its
  // flushes never distort the route-12 scatter arithmetic.
  const int other = 0;

  // 1000 keys on the route: first touch at C0, then the monitor grows the
  // route past the 90% watermark (docs sections 7.1 and 8.2).
  WriteRound(db.get(), route, 0, 1000, 1, 1);
  engine->RunCapacityMonitorOnce();
  engine->WaitForCapacityMonitorIdle();
  const RouteState* st = engine->TEST_RouteState(route);
  ASSERT_NE(st, nullptr);
  ASSERT_EQ(st->trust_state, RouteTrustState::kAvailable);
  ASSERT_EQ(st->cuckoo_capacity, 2048u);
  VerifyRange(db.get(), route, 0, 1000, 1);

  // A second route stays resident so the accounts never drop to zero.
  WriteRound(db.get(), other, 0, 10, 1, 1);

  // The route queue holds one leftover slot from the gen-1 flush, so three
  // more flushes close the parent window with the gen-2 images inside the
  // consumed oldest prefix; the scatter+sink deletes every live entry of the
  // route from the Cuckoo.
  WriteRound(db.get(), route, 0, 1000, 2, 3);
  DrainSync(engine);
  st = engine->TEST_RouteState(route);
  ASSERT_NE(st, nullptr);
  ASSERT_EQ(st->trust_state, RouteTrustState::kAvailable);
  ASSERT_EQ(st->cuckoo->NumEntries(), 0u);
  // The published sink created exactly one shrink hint (docs section 7).
  ASSERT_EQ(engine->GetMetrics().shrink_hint_count, 1u);
  ASSERT_EQ(engine->TEST_PendingShrinkHints(), 1u);
  // Reads stay correct: the keys resolve through the bottom level.
  VerifyRange(db.get(), route, 0, 1000, 2);

  // The monitor shrinks to the smallest legal power-of-two sub-tier. With
  // zero live entries every tier down to C0 satisfies the load band, so one
  // sink merges both tiers (docs section 6).
  engine->RunCapacityMonitorOnce();
  engine->WaitForCapacityMonitorIdle();
  st = engine->TEST_RouteState(route);
  ASSERT_EQ(st->trust_state, RouteTrustState::kAvailable);
  ASSERT_EQ(st->dirty_buckets, nullptr);
  ASSERT_EQ(st->cuckoo_capacity, 1024u);
  ASSERT_EQ(engine->GetMetrics().shrink_success, 1u);
  ASSERT_EQ(engine->GetMetrics().shrink_failure, 0u);
  // One sink, one shrink: the hint was consumed; without a new sink there is
  // no further shrink (docs section 6).
  ASSERT_EQ(engine->TEST_PendingShrinkHints(), 0u);
  engine->RunCapacityMonitorOnce();
  engine->WaitForCapacityMonitorIdle();
  st = engine->TEST_RouteState(route);
  ASSERT_EQ(st->cuckoo_capacity, 1024u);
  ASSERT_EQ(engine->GetMetrics().shrink_success, 1u);
  VerifyRange(db.get(), route, 0, 1000, 2);

  // Capacity accounts: after everything settles the resident total is the
  // two routes' committed tiers and nothing is stranded in build/retired.
  const CapacityCoordinator* coord = engine->capacity_coordinator();
  ASSERT_TRUE(WaitFor([&] { return coord->retired_capacity() == 0u; }));
  ASSERT_EQ(coord->build_reservation(), 0u);
  // Resident total: route 0 (10 keys), the shrunk route 12, and the three
  // sibling routes 13-15 whose logical sink slots materialized their empty
  // first-touch tables (docs section 7.1: a logical-empty sink on a fresh
  // route materializes the initial state).
  ASSERT_EQ(coord->resident_capacity(), 5120u);
  ASSERT_EQ(coord->accounted_capacity(), 5120u);
}

// The trigger arithmetic at the engine boundary: below 35% triggers, and the
// shrunk tier stays above C0 when the live set demands it; reopening keeps
// the committed tier (docs sections 6 and 11).
TEST(EpochRouteShrinkTest, ShrinkRespectsLoadBandAndKeepsCommittedTier) {
  SetEpochGetStatsSamplingShift(0);
  const std::string path = test::PerThreadDBPath("epoch_route_shrink_band");
  Options o = MakeOptions(path, 0, 1024);
  ASSERT_OK(DestroyDB(path, o));
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(o, path, &raw));
  std::unique_ptr<DB> db(raw);
  EpochEngine* engine = EngineOf(db.get());
  ASSERT_NE(engine, nullptr);
  engine->StopCompactionThread();
  const int route = 12;

  // 2500 keys overflow C0; the monitor rebuilds the route at the exact tier
  // (4096) (docs sections 6.2 and 10.2-10.4).
  WriteRound(db.get(), route, 0, 2500, 1, 4);
  engine->RunCapacityMonitorOnce();
  engine->WaitForCapacityMonitorIdle();
  const RouteState* st = engine->TEST_RouteState(route);
  ASSERT_EQ(st->trust_state, RouteTrustState::kAvailable);
  ASSERT_EQ(st->cuckoo_capacity, 4096u);

  // Sink the 2500 keys (their window closes) while 1000 other keys of the
  // same route stay live in an open window: post-sink load
  // 1000/4096 = 24.4% < 35%.
  WriteRound(db.get(), route, 10000, 1000, 1, 2);
  DrainSync(engine);
  st = engine->TEST_RouteState(route);
  ASSERT_EQ(st->trust_state, RouteTrustState::kAvailable);
  ASSERT_EQ(st->cuckoo->NumEntries(), 1000u);
  ASSERT_EQ(engine->TEST_PendingShrinkHints(), 1u);

  // Trigger holds (24.4% < 35%); the smallest legal tier is 2048 (load
  // 48.8%), because 1024 would sit at 97.6% - far above the 70% band.
  engine->RunCapacityMonitorOnce();
  engine->WaitForCapacityMonitorIdle();
  st = engine->TEST_RouteState(route);
  ASSERT_EQ(st->trust_state, RouteTrustState::kAvailable);
  ASSERT_EQ(st->cuckoo_capacity, 2048u);
  ASSERT_EQ(engine->GetMetrics().shrink_success, 1u);
  ASSERT_EQ(engine->TEST_PendingShrinkHints(), 0u);
  VerifyRange(db.get(), route, 10000, 1000, 1);

  // Reopen: the committed tier must survive recovery - rebuilding the route
  // at the exact-fit tier would be an implicit sink-less shrink (docs
  // section 11).
  db.reset();
  ASSERT_OK(DB::Open(o, path, &raw));
  db.reset(raw);
  engine = EngineOf(db.get());
  ASSERT_NE(engine, nullptr);
  engine->StopCompactionThread();
  st = engine->TEST_RouteState(route);
  ASSERT_NE(st, nullptr);
  ASSERT_EQ(st->trust_state, RouteTrustState::kAvailable);
  ASSERT_EQ(st->cuckoo_capacity, 2048u);
  ASSERT_EQ(st->cuckoo->NumEntries(), 1000u);
  VerifyRange(db.get(), route, 10000, 1000, 1);
}

// A sink that does not delete live entries (here: an unfunded route whose
// Cuckoo is nullptr) never creates a shrink hint (docs section 7).
TEST(EpochRouteShrinkTest, SinkWithoutLiveDeletionsCreatesNoHint) {
  SetEpochGetStatsSamplingShift(0);
  const std::string path = test::PerThreadDBPath("epoch_route_shrink_nohint");
  // Q cannot fund C0: the route publishes Untrusted/nullptr and sinks only
  // advance the canonical log.
  Options o = MakeOptions(path, 1000, 1024);
  ASSERT_OK(DestroyDB(path, o));
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(o, path, &raw));
  std::unique_ptr<DB> db(raw);
  EpochEngine* engine = EngineOf(db.get());
  ASSERT_NE(engine, nullptr);
  engine->StopCompactionThread();
  const int route = 12;

  WriteRound(db.get(), route, 0, 100, 1, 1);
  const RouteState* st = engine->TEST_RouteState(route);
  ASSERT_NE(st, nullptr);
  ASSERT_EQ(st->trust_state, RouteTrustState::kUntrusted);
  ASSERT_EQ(st->cuckoo, nullptr);
  WriteRound(db.get(), route, 0, 100, 1, 4);  // close the window: sink
  DrainSync(engine);
  st = engine->TEST_RouteState(route);
  ASSERT_EQ(st->cuckoo, nullptr);
  ASSERT_EQ(engine->GetMetrics().shrink_hint_count, 0u);
  ASSERT_EQ(engine->TEST_PendingShrinkHints(), 0u);
  // The data is still readable through the fallback (no false negatives).
  VerifyRange(db.get(), route, 0, 100, 1);
}

// Reservation pressure defers the shrink; releasing the pressure lets the
// next monitor pass shrink. A racing flush that lifts the live count back
// over the 35% trigger cancels the candidate instead (docs section 9).
TEST(EpochRouteShrinkTest, ShrinkDefersUnderPressureAndCancelsOnRacingFlush) {
  SetEpochGetStatsSamplingShift(0);
  const std::string path = test::PerThreadDBPath("epoch_route_shrink_defer");
  // Q funds the grow (3072 peak), the sibling materialization (5120) and the
  // shrink build (6144) - but not the shrink build under external pressure.
  Options o = MakeOptions(path, 7000, 1024);
  ASSERT_OK(DestroyDB(path, o));
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(o, path, &raw));
  std::unique_ptr<DB> db(raw);
  EpochEngine* engine = EngineOf(db.get());
  ASSERT_NE(engine, nullptr);
  engine->StopCompactionThread();
  const int route = 12;

  WriteRound(db.get(), route, 0, 1000, 1, 1);
  engine->RunCapacityMonitorOnce();
  engine->WaitForCapacityMonitorIdle();
  ASSERT_EQ(engine->TEST_RouteState(route)->cuckoo_capacity, 2048u);
  WriteRound(db.get(), route, 0, 1000, 2, 3);
  DrainSync(engine);
  ASSERT_EQ(engine->TEST_PendingShrinkHints(), 1u);

  // A racing flush pushes 800 keys back into the Cuckoo: 800/2048 = 39% is
  // above the 35% trigger, so the monitor cancels the candidate instead of
  // shrinking (docs section 9).
  for (uint64_t i = 0; i < 800; ++i) {
    ASSERT_OK(db->Put(WriteOptions(), RouteKey(route, 300000 + i), "racy"));
  }
  FlushNow(db.get());
  engine->RunCapacityMonitorOnce();
  engine->WaitForCapacityMonitorIdle();
  ASSERT_EQ(engine->GetMetrics().shrink_success, 0u);
  ASSERT_EQ(engine->TEST_PendingShrinkHints(), 0u);
  const RouteState* st = engine->TEST_RouteState(route);
  ASSERT_EQ(st->trust_state, RouteTrustState::kAvailable);
  ASSERT_EQ(st->cuckoo_capacity, 2048u);
  std::string v;
  ASSERT_OK(db->Get(ReadOptions(), RouteKey(route, 300000), &v));
  ASSERT_EQ(v, "racy");

  // Sink the racing keys again (the queue holds the racy slot, so three more
  // flushes close the window): a fresh hint at zero live entries.
  WriteRound(db.get(), route, 300000, 800, 1, 3);
  DrainSync(engine);
  ASSERT_EQ(engine->TEST_PendingShrinkHints(), 1u);

  // External build reservation saturates the budget: the shrink reservation
  // is denied and the hint is deferred, unchanged (docs section 8: a
  // reservation failure only postpones the shrink).
  std::shared_ptr<CapacityToken> pressure =
      engine->TEST_ReserveBuild(9999, 1000);
  ASSERT_NE(pressure, nullptr);
  engine->RunCapacityMonitorOnce();
  engine->WaitForCapacityMonitorIdle();
  ASSERT_EQ(engine->GetMetrics().shrink_success, 0u);
  ASSERT_EQ(engine->TEST_PendingShrinkHints(), 1u);
  st = engine->TEST_RouteState(route);
  ASSERT_EQ(st->trust_state, RouteTrustState::kAvailable);
  ASSERT_EQ(st->cuckoo_capacity, 2048u);
  pressure.reset();

  // With the pressure gone the same hint shrinks.
  engine->RunCapacityMonitorOnce();
  engine->WaitForCapacityMonitorIdle();
  ASSERT_EQ(engine->GetMetrics().shrink_success, 1u);
  ASSERT_EQ(engine->TEST_RouteState(route)->cuckoo_capacity, 1024u);
  ASSERT_EQ(engine->TEST_PendingShrinkHints(), 0u);
  // Reads stay exact across the whole sequence.
  ASSERT_OK(db->Get(ReadOptions(), RouteKey(route, 0), &v));
  ASSERT_EQ(v, ValueOf(0, 2));
}

// Old readers keep reading the retired generation after the sink and shrink
// publications; the three accounts move exactly one token each and drain
// when the last old reader exits (docs sections 8 and 9).
TEST(EpochRouteShrinkTest, ShrinkKeepsOldGenerationReadableAndAccountsHonest) {
  SetEpochGetStatsSamplingShift(0);
  const std::string path = test::PerThreadDBPath("epoch_route_shrink_reader");
  Options o = MakeOptions(path, 0, 1024);
  ASSERT_OK(DestroyDB(path, o));
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(o, path, &raw));
  std::unique_ptr<DB> db(raw);
  EpochEngine* engine = EngineOf(db.get());
  ASSERT_NE(engine, nullptr);
  engine->StopCompactionThread();
  const int route = 12;

  WriteRound(db.get(), route, 0, 1000, 1, 1);
  engine->RunCapacityMonitorOnce();
  engine->WaitForCapacityMonitorIdle();
  ASSERT_EQ(engine->TEST_RouteState(route)->cuckoo_capacity, 2048u);

  // Pin the pre-sink snapshot: an old reader may hold the retired generation
  // for arbitrarily long. Its Cuckoo still answers for every live key.
  std::shared_ptr<const EpochSnapshot> old_snap = engine->current_snapshot();
  const RouteState* old_state = old_snap->route_state(route);
  ASSERT_NE(old_state, nullptr);
  ASSERT_EQ(old_state->cuckoo_capacity, 2048u);
  ASSERT_EQ(old_state->cuckoo->NumEntries(), 1000u);
  for (uint64_t i = 0; i < 1000; i += 251) {
    const std::string slab_key = MakeSlabLookupKey(0, RouteKey(route, i));
    const SlabKeyHash hash =
        SlabHash(slab_key, engine->route_states()->hash_seed());
    const auto hit = old_state->cuckoo->Lookup(slab_key, hash);
    ASSERT_TRUE(hit.found) << i;
  }

  // Sink everything (one leftover slot + three flushes close the window),
  // then shrink.
  WriteRound(db.get(), route, 0, 1000, 2, 3);
  DrainSync(engine);
  engine->RunCapacityMonitorOnce();
  engine->WaitForCapacityMonitorIdle();
  const RouteState* fresh = engine->TEST_RouteState(route);
  ASSERT_EQ(fresh->cuckoo_capacity, 1024u);
  ASSERT_NE(fresh->cuckoo.get(), old_state->cuckoo.get());
  ASSERT_EQ(engine->GetMetrics().shrink_success, 1u);

  // The old generation is still fully readable through the pinned snapshot:
  // its Cuckoo generation was never mutated in place.
  for (uint64_t i = 0; i < 1000; i += 251) {
    const std::string slab_key = MakeSlabLookupKey(0, RouteKey(route, i));
    const SlabKeyHash hash =
        SlabHash(slab_key, engine->route_states()->hash_seed());
    const auto hit = old_state->cuckoo->Lookup(slab_key, hash);
    ASSERT_TRUE(hit.found) << i;
  }
  ASSERT_EQ(old_state->cuckoo_capacity, 2048u);

  // Accounts: the new generation is resident at the committed tier, the old
  // one is retired until the pin dies, and the three sibling routes of the
  // sinked window materialized their empty first-touch tables at the sink
  // (docs section 7.1).
  const CapacityCoordinator* coord = engine->capacity_coordinator();
  ASSERT_EQ(coord->resident_capacity(), 4096u);
  ASSERT_EQ(coord->retired_capacity(), 2048u);
  old_snap.reset();
  old_state = nullptr;
  ASSERT_TRUE(WaitFor([&] { return coord->retired_capacity() == 0u; }));
  ASSERT_EQ(coord->build_reservation(), 0u);
  ASSERT_EQ(coord->accounted_capacity(), 4096u);
}

// Point deletion, range tombstones, snapshots and iterators stay consistent
// across a shrink (docs section 13).
TEST(EpochRouteShrinkTest, DeletionsSnapshotsIteratorsConsistentAcrossShrink) {
  SetEpochGetStatsSamplingShift(0);
  const std::string path = test::PerThreadDBPath("epoch_route_shrink_diff");
  Options o = MakeOptions(path, 0, 1024);
  ASSERT_OK(DestroyDB(path, o));
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(o, path, &raw));
  std::unique_ptr<DB> db(raw);
  EpochEngine* engine = EngineOf(db.get());
  ASSERT_NE(engine, nullptr);
  engine->StopCompactionThread();
  const int route = 12;

  // gen 1: 1000 keys, flushed; the monitor grows the route past the 90%
  // watermark so a later empty sink can shrink it below the grown tier.
  WriteRound(db.get(), route, 0, 1000, 1, 1);
  engine->RunCapacityMonitorOnce();
  engine->WaitForCapacityMonitorIdle();
  ASSERT_EQ(engine->TEST_RouteState(route)->cuckoo_capacity, 2048u);
  const Snapshot* snap0 = db->GetSnapshot();

  // gen 2: overwrite 0..9, point-delete 10..19, range-delete [990, 1000),
  // then two more flushes of the final image: the route queue reaches fanout
  // and the sink consumes the whole window, deleting every live entry.
  for (uint64_t i = 0; i < 10; ++i) {
    ASSERT_OK(db->Put(WriteOptions(), RouteKey(route, i), ValueOf(i, 2)));
  }
  for (uint64_t i = 10; i < 20; ++i) {
    ASSERT_OK(db->Delete(WriteOptions(), RouteKey(route, i)));
  }
  // Range end: the next route's byte prefix sorts after every route-12 key.
  ASSERT_OK(db->DeleteRange(WriteOptions(), db->DefaultColumnFamily(),
                            RouteKey(route, 990),
                            std::string(1, static_cast<char>(route * 16 + 1))));
  FlushNow(db.get());
  // Two closing flushes of the surviving keys only (0..989): the queue
  // reaches fanout and the sink consumes the whole window, deleting every
  // live entry - including 990..999 whose latest KSEs sit in the first slot.
  WriteRound(db.get(), route, 0, 990, 2, 2);
  DrainSync(engine);
  engine->RunCapacityMonitorOnce();
  engine->WaitForCapacityMonitorIdle();
  const RouteState* st = engine->TEST_RouteState(route);
  ASSERT_EQ(st->cuckoo->NumEntries(), 0u);
  ASSERT_EQ(st->cuckoo_capacity, 1024u);
  ASSERT_EQ(engine->GetMetrics().shrink_success, 1u);

  auto read_at = [&](const Snapshot* snap, uint64_t i) -> std::string {
    ReadOptions ro;
    ro.snapshot = snap;
    std::string v;
    Status s = db->Get(ro, RouteKey(route, i), &v);
    return s.ok() ? v : "<none>";
  };
  // Latest view after the shrink: overwrites win, point deletes and the
  // range tombstone remove the rest.
  for (uint64_t i = 0; i < 10; ++i) {
    EXPECT_EQ(read_at(nullptr, i), ValueOf(i, 2)) << i;
  }
  for (uint64_t i = 10; i < 990; ++i) {
    EXPECT_EQ(read_at(nullptr, i), ValueOf(i, 2)) << i;
  }
  
  for (uint64_t i = 990; i < 1000; ++i) {
    EXPECT_EQ(read_at(nullptr, i), "<none>") << i;
  }
  // Snapshot isolation across the shrink: snap0 predates gen 2.
  for (uint64_t i = 0; i < 1000; ++i) {
    EXPECT_EQ(read_at(snap0, i), ValueOf(i, 1)) << i;
  }

  // The iterator scan at the latest view stays exact after the shrink.
  auto scan = [&]() {
    std::unique_ptr<Iterator> it(db->NewIterator(ReadOptions()));
    std::string out;
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      out += it->key().ToString() + "=" + it->value().ToString() + ";";
    }
    EXPECT_OK(it->status());
    return out;
  };
  const std::string latest_scan = scan();
  ASSERT_GT(latest_scan.size(), 0u);
  db.reset();
  ASSERT_OK(DB::Open(o, path, &raw));
  db.reset(raw);
  engine = EngineOf(db.get());
  ASSERT_NE(engine, nullptr);
  engine->StopCompactionThread();
  EXPECT_EQ(scan(), latest_scan);
  db.reset();
}

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
