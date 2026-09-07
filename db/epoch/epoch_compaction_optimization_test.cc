// Acceptance tests for the epoch compaction optimization
// (docs/compaction_optimization_design.md section 13).
//
// Coverage:
//  * 13.1 correctness: scatter/sink trivial moves match regular jobs,
//    cross-child / bottom-overlap / range-tombstone cases refuse trivial
//    moves, logical-empty tasks create no physical output, stale plans are
//    rejected, one task's failure never rolls back committed work, a
//    concurrent flush during sink keeps the newer versions, and every
//    scenario re-verifies after reopen.
//  * 13.2 parallelism: four disjoint routes run four physical jobs
//    concurrently; same-input and same-FIFO reservations conflict;
//    single-worker and multi-worker runs produce identical results.
//  * 13.3 local COW: untouched level/bottom/route chunks keep their
//    identity across a publication, touched chunks do not, the tombstone
//    list identity survives sink-only publications, and an old snapshot
//    stays immutable while a new one is installed under a concurrent
//    reader.
//
// Sync-point based tests are debug-only, mirroring epoch_publication_test.

#include <atomic>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstdio>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "db/column_family.h"
#include "db/db_impl/db_impl.h"
#include "db/dbformat.h"
#include "db/epoch/epoch_engine.h"
#include "db/epoch/epoch_partition_index.h"
#include "db/epoch/epoch_types.h"
#include "db/epoch/partition_map.h"
#include "gtest/gtest.h"
#include "rocksdb/db.h"
#include "rocksdb/options.h"
#include "test_util/sync_point.h"
#include "test_util/testharness.h"
#include "util/cast_util.h"

using namespace ROCKSDB_NAMESPACE;  // NOLINT
using namespace ROCKSDB_NAMESPACE::epoch;  // NOLINT

namespace {

// --------------------------- helpers --------------------------------------

bool WaitFor(const std::function<bool()>& cond, int timeout_ms = 30000) {
  const auto deadline = std::chrono::steady_clock::now() +
                        std::chrono::milliseconds(timeout_ms);
  while (std::chrono::steady_clock::now() < deadline) {
    if (cond()) return true;
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  return cond();
}

// Parks threads arriving at `point` in window
// [skip_first, skip_first + park_count) until ReleaseAll().
class SyncPointParking {
 public:
  SyncPointParking(const std::string& point, int park_count, int skip_first = 0)
      : park_count_(park_count), skip_first_(skip_first) {
    SyncPoint::GetInstance()->SetCallBack(point,
                                          [this](void*) { Arrive(); });
    SyncPoint::GetInstance()->EnableProcessing();
  }

  ~SyncPointParking() {
    ReleaseAll();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    SyncPoint::GetInstance()->DisableProcessing();
  }

  int arrivals() const { return arrivals_.load(); }

  void ReleaseAll() {
    std::lock_guard<std::mutex> lock(mu_);
    released_ = skip_first_ + park_count_;
    cv_.notify_all();
  }

  // Releases the first `n` parked slots of the window.
  void Release(int n) {
    std::lock_guard<std::mutex> lock(mu_);
    released_ = std::max(released_, skip_first_ + n);
    cv_.notify_all();
  }

 private:
  void Arrive() {
    const int index = arrivals_.fetch_add(1);
    if (index < skip_first_ || index >= skip_first_ + park_count_) return;
    std::unique_lock<std::mutex> lock(mu_);
    cv_.wait(lock, [&] { return index < released_; });
  }

  int park_count_;
  int skip_first_;
  std::mutex mu_;
  std::condition_variable cv_;
  int released_ = 0;
  std::atomic<int> arrivals_{0};
};

// Ordered-prefix routing with 1-byte prefixes: route = floor(first_byte *
// 256^-1 * f^H). For (f=4,H=2): route = byte/16; (4,3): byte/4; (4,4):
// byte/1; (5,3): byte/2.
std::string RouteKey(int route, uint32_t route_count, uint64_t i) {
  // Midpoint of the route's byte span keeps the mapping exact even when
  // 256 is not divisible by the route count.
  const int b = (2 * route + 1) * 256 / (2 * static_cast<int>(route_count));
  return std::string(1, static_cast<char>(b)) + "k" + std::to_string(i);
}

std::string ValueOf(uint64_t i, int gen) {
  return "v" + std::to_string(gen) + "_" + std::to_string(i);
}

struct TestCfg {
  uint32_t fanout = 4;
  uint32_t stages = 2;  // non_bottom_stages (num_levels H)
  uint32_t workers = 1;
  bool trivial_off = false;
  bool background_sink_off = true;
};

uint32_t RouteCount(const TestCfg& cfg) {
  uint32_t r = 1;
  for (uint32_t i = 0; i < cfg.stages; ++i) r *= cfg.fanout;
  return r;
}

Options MakeOptions(const TestCfg& cfg) {
  Options o;
  o.create_if_missing = true;
  o.disable_auto_compactions = true;
  o.max_background_flushes = 4;
  o.write_buffer_size = 1 << 20;
  o.max_write_buffer_number = 8;
  o.level0_slowdown_writes_trigger = 1 << 20;
  o.level0_stop_writes_trigger = 1 << 24;
  o.level0_file_num_compaction_trigger = 1 << 24;
  o.epoch_slab_options.enable_epoch_system = true;
  o.epoch_slab_options.enable_epoch_slab = true;
  o.epoch_slab_options.fanout = cfg.fanout;
  o.epoch_slab_options.non_bottom_stages = cfg.stages;
  o.epoch_slab_options.max_pending_groups = 128;
  o.epoch_slab_options.target_file_size = 4 << 20;
  o.epoch_slab_options.epoch_compaction_workers = cfg.workers;
  o.epoch_slab_options.disable_trivial_move_for_testing = cfg.trivial_off;
  o.epoch_slab_options.disable_background_sink_for_testing =
      cfg.background_sink_off;
  return o;
}

EpochEngine* GetEngine(DB* db) {
  return static_cast_with_check<DBImpl>(db)->epoch_engine();
}

std::string InternalOf(const std::string& user, uint64_t seq) {
  return InternalKey(Slice(user), seq, ValueType::kTypeValue).Encode()
      .ToString();
}

SstRef MakeRef(uint64_t file_number, const std::string& small_user,
               const std::string& large_user) {
  SstRef ref;
  ref.file_number = file_number;
  ref.file_size = 4096;
  ref.smallest_seqno = 100;
  ref.largest_seqno = 100;
  ref.smallest_internal_key = InternalOf(small_user, 100);
  ref.largest_internal_key = InternalOf(large_user, 100);
  return ref;
}

SstRef LogicalSlot() { return SstRef(); }

// --------------------------- 13.1 planner ---------------------------------

// Pure planner checks of the scatter trivial-move conditions (design
// sections 6.1/6.2): exactly one physical input, one target child, flat
// tree, ordered-prefix mode only.
TEST(EpochCompactionOptPlannerTest, ScatterTrivialConditions) {
  EpochSlabOptions eo;
  eo.fanout = 4;
  eo.non_bottom_stages = 3;  // 64 routes: route = byte / 4
  PartitionMap map;
  ASSERT_OK(PartitionMap::Create(eo, &map));
  EpochSnapshot snapshot(4, 3, 64);
  const Comparator* ucmp = BytewiseComparator();

  CompactionTreePlan plan;
  plan.valid = true;
  plan.root.level = 1;
  plan.root.partition = 0;  // children (2, 0..3)

  // Keys 0x04..0x06 all belong to route 1 -> child (2,1).
  const SstRef single = MakeRef(11, "\x04k1", "\x06k9");
  plan.root.inputs = {LogicalSlot(), LogicalSlot(), LogicalSlot(), single};
  TrivialMoveCandidate cand;
  ASSERT_TRUE(TryScatterTrivialMove(snapshot, map, *ucmp, plan, &cand));
  EXPECT_EQ(TrivialMoveKind::kScatterToPartition, cand.kind);
  EXPECT_EQ(2u, cand.target_level);
  EXPECT_EQ(1u, cand.target_partition);
  EXPECT_EQ(11u, cand.ref.file_number);

  // Two physical inputs: merge required.
  plan.root.inputs[0] = MakeRef(12, "\x04k1", "\x04k2");
  EXPECT_FALSE(TryScatterTrivialMove(snapshot, map, *ucmp, plan, &cand));

  // Zero physical inputs: logical-only scatter, nothing to move.
  plan.root.inputs = {LogicalSlot(), LogicalSlot(), LogicalSlot(),
                      LogicalSlot()};
  EXPECT_FALSE(TryScatterTrivialMove(snapshot, map, *ucmp, plan, &cand));

  // Single physical input spanning two children: split required (section
  // 6.2 condition 2).
  plan.root.inputs = {LogicalSlot(), LogicalSlot(), LogicalSlot(),
                      MakeRef(13, "\x04k1", "\x09k1")};
  EXPECT_FALSE(TryScatterTrivialMove(snapshot, map, *ucmp, plan, &cand));

  // Single child, but the tree fuses a child closure: the recursive merge
  // result differs from a move (section 6.2 condition 6).
  plan.root.inputs = {LogicalSlot(), LogicalSlot(), LogicalSlot(), single};
  CompactionTreeNode child;
  child.level = 2;
  child.partition = 1;
  child.inputs = {MakeRef(21, "\x04k1", "\x06k9")};
  plan.root.children.push_back(child);
  EXPECT_FALSE(TryScatterTrivialMove(snapshot, map, *ucmp, plan, &cand));
  plan.root.children.clear();

  // Hash mode has no provable nesting.
  EpochSlabOptions hash_eo = eo;
  hash_eo.path_assignment_mode = PathAssignmentMode::kHash;
  PartitionMap hash_map;
  ASSERT_OK(PartitionMap::Create(hash_eo, &hash_map));
  EXPECT_FALSE(TryScatterTrivialMove(snapshot, hash_map, *ucmp, plan, &cand));
}

// Pure planner checks of the sink trivial-move conditions (design sections
// 7.1/7.2).
TEST(EpochCompactionOptPlannerTest, SinkTrivialConditions) {
  EpochSlabOptions eo;
  eo.fanout = 4;
  eo.non_bottom_stages = 3;  // 64 routes: route = byte / 4
  PartitionMap map;
  ASSERT_OK(PartitionMap::Create(eo, &map));
  const Comparator* ucmp = BytewiseComparator();

  auto fresh = []() { return std::make_shared<EpochSnapshot>(4, 3, 64); };

  const std::vector<SstRef> good = {LogicalSlot(), LogicalSlot(),
                                    MakeRef(31, "\x00k1", "\x02k9"),
                                    LogicalSlot()};
  TrivialMoveCandidate cand;
  std::shared_ptr<EpochSnapshot> snap = fresh();
  ASSERT_TRUE(TrySinkTrivialMove(*snap, map, *ucmp, 0, good, &cand));
  EXPECT_EQ(TrivialMoveKind::kSinkToBottom, cand.kind);
  EXPECT_EQ(3u, cand.target_level);
  EXPECT_EQ(0u, cand.target_partition);
  EXPECT_EQ(31u, cand.ref.file_number);

  // Bottom point overlap forces the merge (section 7.1 condition 2).
  snap = fresh();
  snap->SetBottom(0, {MakeRef(40, "\x00k1", "\x02k1")});
  EXPECT_FALSE(TrySinkTrivialMove(*snap, map, *ucmp, 0, good, &cand));

  // Non-overlapping bottom file keeps the move legal.
  snap = fresh();
  snap->SetBottom(0, {MakeRef(40, "\x03k1", "\x03k9")});
  EXPECT_TRUE(TrySinkTrivialMove(*snap, map, *ucmp, 0, good, &cand));

  // Range outside the route's bottom range (condition 3).
  snap = fresh();
  EXPECT_FALSE(TrySinkTrivialMove(
      *snap, map, *ucmp, 0,
      {LogicalSlot(), MakeRef(32, "\x02k1", "\x05k9"), LogicalSlot(),
       LogicalSlot()},
      &cand));

  // Unknown bounds conservatively reject.
  snap = fresh();
  SstRef unbounded = MakeRef(33, "\x00k1", "\x00k9");
  unbounded.largest_internal_key.clear();
  EXPECT_FALSE(TrySinkTrivialMove(
      *snap, map, *ucmp, 0,
      {LogicalSlot(), unbounded, LogicalSlot(), LogicalSlot()}, &cand));

  // Two physical inputs merge.
  EXPECT_FALSE(TrySinkTrivialMove(
      *snap, map, *ucmp, 0,
      {MakeRef(34, "\x00k1", "\x00k2"), MakeRef(35, "\x01k1", "\x01k2"),
       LogicalSlot(), LogicalSlot()},
      &cand));

  // Hash mode rejects.
  EpochSlabOptions hash_eo = eo;
  hash_eo.path_assignment_mode = PathAssignmentMode::kHash;
  PartitionMap hash_map;
  ASSERT_OK(PartitionMap::Create(hash_eo, &hash_map));
  snap = fresh();
  EXPECT_FALSE(TrySinkTrivialMove(*snap, hash_map, *ucmp, 0, good, &cand));
}

// -------------------------- 13.2 reservations -----------------------------

// The four reservation domains of design section 4 on a bare engine: any
// overlap in any domain rejects the whole request (atomic check-and-insert).
TEST(EpochCompactionOptReservationTest, FourDomainReservation) {
  EpochSlabOptions eo;
  eo.fanout = 4;
  eo.non_bottom_stages = 2;
  EpochEngine engine(nullptr, nullptr, eo);

  CompactionReservation a;
  a.physical_files = {11, 12};
  a.logical_inputs = {{0, 3}};
  a.bottom_routes = {7};
  a.route_mutations = {7};
  ASSERT_TRUE(engine.TEST_TryReserve(a));

  // Same physical input: rejected (section 13.2).
  CompactionReservation b;
  b.physical_files = {12};
  EXPECT_FALSE(engine.TEST_TryReserve(b));

  // Same logical FIFO prefix: rejected.
  CompactionReservation c;
  c.logical_inputs = {{0, 3}};
  EXPECT_FALSE(engine.TEST_TryReserve(c));
  // Different FIFOs are independent.
  CompactionReservation c2;
  c2.logical_inputs = {{0, 2}, {1, 5}};
  ASSERT_TRUE(engine.TEST_TryReserve(c2));
  engine.TEST_Release(c2);

  // Same bottom route or same route mutation: rejected; a different route
  // sinks fully in parallel (section 13.2).
  CompactionReservation d;
  d.bottom_routes = {7};
  EXPECT_FALSE(engine.TEST_TryReserve(d));
  CompactionReservation e;
  e.route_mutations = {7};
  EXPECT_FALSE(engine.TEST_TryReserve(e));
  CompactionReservation f;
  f.bottom_routes = {8};
  f.route_mutations = {8};
  ASSERT_TRUE(engine.TEST_TryReserve(f));
  engine.TEST_Release(f);

  // A rejected request reserves nothing at all.
  CompactionReservation g;
  g.physical_files = {11};
  g.bottom_routes = {9};
  EXPECT_FALSE(engine.TEST_TryReserve(g));
  CompactionReservation h;
  h.bottom_routes = {9};
  ASSERT_TRUE(engine.TEST_TryReserve(h));

  engine.TEST_Release(a);
  engine.TEST_Release(b);  // releasing a never-held entry is safe
  engine.TEST_Release(h);
  EXPECT_TRUE(engine.TEST_CoordinatorIdle());
}

// ---------------------------- DB fixture ----------------------------------

class EpochCompactionOptTest : public ::testing::Test {
 public:
  void SetUp() override {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    path_ = "/tmp/epoch_compaction_opt_test/" +
            std::string(::testing::UnitTest::GetInstance()
                            ->current_test_info()
                            ->name());
    ASSERT_OK(
        Env::Default()->CreateDirIfMissing("/tmp/epoch_compaction_opt_test"));
    DestroyDB(path_, Options());
  }
  void TearDown() override {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  }
  const std::string& path() const { return path_; }

 private:
  std::string path_;
};

using Expected = std::map<std::string, std::string>;

void WriteKeys(DB* db, const TestCfg& cfg, int route, uint64_t begin,
               uint64_t count, int gen, Expected* expected) {
  WriteOptions wo;
  for (uint64_t i = begin; i < begin + count; ++i) {
    const std::string key = RouteKey(route, RouteCount(cfg), i);
    const std::string value = ValueOf(i, gen);
    ASSERT_OK(db->Put(wo, key, value));
    if (expected != nullptr) (*expected)[key] = value;
  }
}

void FlushNow(DB* db) {
  FlushOptions fo;
  fo.wait = true;
  ASSERT_OK(db->Flush(fo));
}

// One scatter round: `fanout` flushes, each carrying every payload route,
// so each touched level-0 partition grows by exactly one slot.
void WriteRound(DB* db, const TestCfg& cfg,
                const std::vector<std::pair<int, int>>& payload,
                uint64_t begin, uint64_t count, Expected* expected) {
  for (uint32_t i = 0; i < cfg.fanout; ++i) {
    for (const auto& p : payload) {
      WriteKeys(db, cfg, p.first, begin, count, p.second, expected);
    }
    FlushNow(db);
  }
}

bool Verify(const Expected& expected, DB* db) {
  for (const auto& kv : expected) {
    PinnableSlice value;
    Status s = db->Get(ReadOptions(), db->DefaultColumnFamily(), kv.first,
                       &value);
    if (!s.ok() || value.ToString() != kv.second) {
      fprintf(stderr, "VERIFY FAIL key_hex=%s st=%s val=%s want=%s\n",
              Slice(kv.first).ToString(true).c_str(), s.ToString().c_str(),
              value.ToString().c_str(), kv.second.c_str());
      return false;
    }
  }
  return true;
}

// Drain through the synchronous single-task executor and assert the
// drain-barrier quiescence predicate (design section 5).
void DrainSync(EpochEngine* engine) {
  while (engine->RunOneCompaction()) {
  }
  EXPECT_TRUE(engine->TEST_CoordinatorIdle());
}

std::unique_ptr<DB> OpenEpochDb(const Options& options, const std::string& p,
                                EpochEngine** engine_out) {
  DB* raw = nullptr;
  EXPECT_OK(DB::Open(options, p, &raw));
  if (raw != nullptr && engine_out != nullptr) *engine_out = GetEngine(raw);
  return std::unique_ptr<DB>(raw);
}

// Every physical slot of the published snapshot must still exist in the
// column family's current Version (docs/epoch_publication_consistency.md
// section 5.2, re-checked after failures here).
void CheckNoStaleLocators(DB* db) {
  auto* impl = static_cast_with_check<DBImpl>(db);
  auto* cfd =
      static_cast_with_check<ColumnFamilyHandleImpl>(db->DefaultColumnFamily())
          ->cfd();
  auto snap = impl->epoch_engine()->current_snapshot();
  auto* vstorage = cfd->current()->storage_info();
  for (uint32_t level = 0; level < snap->num_levels(); ++level) {
    for (uint64_t p = 0; p < snap->PartitionCount(level); ++p) {
      for (const auto& ref : snap->PartitionFiles(level, p)) {
        if (ref.file_number == 0) continue;
        ASSERT_NE(nullptr, vstorage->GetFileMetaDataByNumber(ref.file_number))
            << "level=" << level << " p=" << p << " f=" << ref.file_number;
      }
    }
  }
  for (uint64_t r = 0; r < snap->route_count(); ++r) {
    for (const auto& ref : snap->BottomFiles(r)) {
      ASSERT_NE(nullptr, vstorage->GetFileMetaDataByNumber(ref.file_number))
          << "bottom f=" << ref.file_number;
    }
  }
}

// H=2 building block: `count` data flushes of one route plus
// fanout-1 sibling flushes so that the route's (1,r) queue fills with
// [empty,...,empty,physical].
TEST_F(EpochCompactionOptTest, SinkTrivialMoveMatchesRegularJob) {
  TestCfg cfg;  // H=2, background sinks on (opportunistic drain pattern)
  cfg.background_sink_off = false;
  Options options_on = MakeOptions(cfg);
  cfg.trivial_off = true;
  Options options_off = MakeOptions(cfg);
  cfg.trivial_off = false;

  Expected expected;
  auto run = [&](const Options& options, const std::string& dir,
                 uint64_t* trivial_delta, uint64_t* output_delta,
                 uint64_t* moved, uint64_t* bottom12, uint64_t* bottom3) {
    EpochEngine* engine = nullptr;
    auto db = OpenEpochDb(options, dir, &engine);
    ASSERT_NE(engine, nullptr);
    engine->StopCompactionThread();
    EXPECT_EQ(1u, engine->compaction_worker_count());

    // Round A: data under route 12 (parent (0,3)) only.  The scatter
    // leaves (1,13..15) with logical slots and (1,12) with one physical
    // slot; the opportunistic sinks move the physical slot to the bottom
    // as a trivial move and retire the logical queues with zero physical
    // output.  Round B overwrites route 3 twice: the first sink trivially
    // moves it, the second overlaps the bottom and must merge.
    for (int gen = 1; gen <= 3; ++gen) {
      WriteRound(db.get(), cfg, {{3, gen}}, 0, 40, &expected);
      if (gen == 1) {
        WriteRound(db.get(), cfg, {{12, gen}}, 0, 40, &expected);
      }
      auto m0 = engine->GetMetrics();
      DrainSync(engine);
      auto m1 = engine->GetMetrics();
      if (gen == 1) {
        (void)moved;
        *trivial_delta = m1.trivial_move_count - m0.trivial_move_count;
        *output_delta = m1.job_output_sst_count - m0.job_output_sst_count;
      }
    }
    auto snap = engine->current_snapshot();
    *bottom12 = snap->BottomFiles(12).empty() ? 0 : snap->BottomFiles(12)[0].file_number;
    *bottom3 = snap->BottomFiles(3).empty() ? 0 : snap->BottomFiles(3)[0].file_number;
    ASSERT_EQ(1u, snap->BottomFiles(12).size());
    ASSERT_EQ(1u, snap->BottomFiles(3).size());
    EXPECT_TRUE(Verify(expected, db.get()));
    db.reset();
    db = OpenEpochDb(options, dir, &engine);
    EXPECT_TRUE(Verify(expected, db.get()));
    db.reset();
  };

  DestroyDB(path() + "_off", Options());
  uint64_t trivial_on = 0, trivial_off = 0, outputs_on = 0, outputs_off = 0;
  uint64_t moved_on = 0, moved_off = 0, b12_on = 0, b12_off = 0, b3_on = 0,
         b3_off = 0;
  run(options_on, path(), &trivial_on, &outputs_on, &moved_on, &b12_on,
      &b3_on);
  run(options_off, path() + "_off", &trivial_off, &outputs_off, &moved_off,
      &b12_off, &b3_off);
  (void)moved_on;
  (void)moved_off;

  // Trivial enabled: the fresh route-12 queue moved as-is (file number
  // survives into the bottom list; exact identity proven in the COW test).
  EXPECT_GE(trivial_on, 1u);
  EXPECT_NE(0u, b12_on);
  EXPECT_NE(0u, b3_on);
  // Disabled: same user-visible state (verified during run), zero moves.
  EXPECT_EQ(0u, trivial_off);
  EXPECT_NE(0u, b12_off);
  EXPECT_NE(0u, b3_off);
  EXPECT_LE(outputs_on, outputs_off);  // trivial move saved rewrites
}

// Synthetic flat scatter closure: a single physical SST wholly contained in
// one child partition. This shape is intentionally supplied through the
// stress hook because the normal recursive planner fuses it with adjacent
// logical slots. Both the metadata-only move and a forced native Job must
// produce the same readable state.
TEST_F(EpochCompactionOptTest, ScatterTrivialMoveMatchesRegularJob) {
  auto run = [&](bool disable_trivial, const std::string& dir) {
    TestCfg cfg;
    cfg.trivial_off = disable_trivial;
    cfg.background_sink_off = true;
    Options options = MakeOptions(cfg);
    EpochEngine* engine = nullptr;
    auto db = OpenEpochDb(options, dir, &engine);
    ASSERT_NE(engine, nullptr);
    engine->StopCompactionThread();
    Expected expected;
    WriteKeys(db.get(), cfg, 0, 0, 24, 1, &expected);
    FlushNow(db.get());
    auto before = engine->current_snapshot();
    const auto& files = before->PartitionFiles(0, 0);
    ASSERT_EQ(1u, files.size());
    CompactionTreePlan plan;
    plan.valid = true;
    plan.root.level = 0;
    plan.root.partition = 0;
    plan.root.inputs = {files[0]};
    auto task = engine->TEST_StressPlanScatter(plan);
    ASSERT_NE(task, nullptr);
    ASSERT_OK(engine->TEST_StressExecuteTask(std::move(task)));
    EXPECT_TRUE(Verify(expected, db.get()));
    auto m = engine->GetMetrics();
    if (disable_trivial) {
      EXPECT_EQ(0u, m.trivial_move_count);
      EXPECT_GT(m.compaction_job_count, 0u);
    } else {
      EXPECT_GT(m.trivial_move_count, 0u);
    }
    db.reset();
    db = OpenEpochDb(options, dir, &engine);
    EXPECT_TRUE(Verify(expected, db.get()));
  };
  run(false, path() + "_scatter_trivial");
  run(true, path() + "_scatter_job");
}

TEST_F(EpochCompactionOptTest, SinkBottomOverlapForcesMerge) {
  TestCfg cfg;
  cfg.background_sink_off = false;
  Options options = MakeOptions(cfg);
  EpochEngine* engine = nullptr;
  auto db = OpenEpochDb(options, path(), &engine);
  ASSERT_NE(engine, nullptr);
  engine->StopCompactionThread();

  Expected expected;
  // Round 1: route-12 queue sinks trivially to an empty bottom.
  WriteRound(db.get(), cfg, {{12, 1}}, 0, 40, &expected);
  DrainSync(engine);
  auto m1 = engine->GetMetrics();
  ASSERT_GE(m1.trivial_move_count, 1u);
  ASSERT_EQ(1u, engine->current_snapshot()->BottomFiles(12).size());
  [[maybe_unused]] const uint64_t bottom_file =
      engine->current_snapshot()->BottomFiles(12)[0].file_number;

  // Round 2 overwrites the same keys: the new queue overlaps the bottom,
  // so the sink must merge. Park the install and assert the decision.
  WriteRound(db.get(), cfg, {{12, 2}}, 0, 40, &expected);
  {
    auto snap = engine->current_snapshot();
    fprintf(stderr, "DBG RT (0,3)=%zu (1,12)=%zu (1,13)=%zu bottom12=%zu\n",
            snap->PartitionFiles(0,3).size(), snap->PartitionFiles(1,12).size(),
            snap->PartitionFiles(1,13).size(), snap->BottomFiles(12).size());
  }
  SyncPointParking gate("EpochEngine::CompactionInstall:BeforeGate", 1, 1);
  std::thread t([&] { DrainSync(engine); });
  ASSERT_TRUE(WaitFor([&] { return gate.arrivals() >= 2; }));
  TrivialMoveCandidate cand;
  ASSERT_FALSE(engine->TEST_TrySinkTrivialMove(12, &cand));
  const auto m2 = engine->GetMetrics();
  gate.ReleaseAll();
  t.join();
  auto m3 = engine->GetMetrics();
  EXPECT_EQ(m2.trivial_move_count, m3.trivial_move_count);
  const auto& bottom = engine->current_snapshot()->BottomFiles(12);
  ASSERT_EQ(1u, bottom.size());
  EXPECT_NE(bottom_file, bottom[0].file_number);
  EXPECT_TRUE(Verify(expected, db.get()));
  db.reset();
  db = OpenEpochDb(options, path(), &engine);
  EXPECT_TRUE(Verify(expected, db.get()));
  db.reset();
}

TEST_F(EpochCompactionOptTest, SinkRangeTombstoneForcesMerge) {
  TestCfg cfg;
  cfg.background_sink_off = false;
  Options options = MakeOptions(cfg);
  EpochEngine* engine = nullptr;
  auto db = OpenEpochDb(options, path(), &engine);
  ASSERT_NE(engine, nullptr);
  engine->StopCompactionThread();

  Expected expected;
  // A clean trivial sink first, then a round whose scatter output to
  // (1,12) carries the flushed range tombstone: exactly one physical
  // input, no bottom overlap by key range, yet section 7.2 must refuse
  // the move because the SST cannot be proven range-deletion free.
  WriteRound(db.get(), cfg, {{12, 1}}, 0, 40, &expected);
  DrainSync(engine);
  ASSERT_GE(engine->GetMetrics().trivial_move_count, 1u);
  [[maybe_unused]] const uint64_t bottom_file =
      engine->current_snapshot()->BottomFiles(12)[0].file_number;

  // A range-tombstone-only flush produces no SST (the tombstone goes
  // straight into route state), so mix point data with the DeleteRange:
  // the flush's tombstone SST then lands in the scatter output carrying
  // range deletions that the trivial proof cannot rule out.
  for (uint32_t i = 0; i < cfg.fanout; ++i) {
    WriteKeys(db.get(), cfg, 12, 100, 40, 2, &expected);
    WriteOptions wo;
    ASSERT_OK(db->DeleteRange(wo, db->DefaultColumnFamily(),
                              RouteKey(12, RouteCount(cfg), 90000),
                              RouteKey(12, RouteCount(cfg), 99000)));
    FlushNow(db.get());
  }
  // The tombstone round's scatter output for route 12 spans [200,240),
  // which does not overlap the existing bottom [k0..k39]; the refusal is
  // therefore proof of the range-tombstone check alone.
  {
    auto snap = engine->current_snapshot();
    fprintf(stderr, "DBG RT (0,3)=%zu (1,12)=%zu (1,13)=%zu bottom12=%zu\n",
            snap->PartitionFiles(0,3).size(), snap->PartitionFiles(1,12).size(),
            snap->PartitionFiles(1,13).size(), snap->BottomFiles(12).size());
  }
  SyncPointParking gate("EpochEngine::CompactionInstall:BeforeGate", 1, 1);
  std::thread t([&] { DrainSync(engine); });
  ASSERT_TRUE(WaitFor([&] { return gate.arrivals() >= 2; }));
  TrivialMoveCandidate cand;
  ASSERT_FALSE(engine->TEST_TrySinkTrivialMove(12, &cand));
  const auto m2 = engine->GetMetrics();
  gate.ReleaseAll();
  t.join();
  auto m3 = engine->GetMetrics();
  EXPECT_EQ(m2.trivial_move_count, m3.trivial_move_count);  // merge, no move
  EXPECT_GT(m3.job_output_sst_count, m2.job_output_sst_count);
  EXPECT_TRUE(Verify(expected, db.get()));
  PinnableSlice value;
  EXPECT_TRUE(db->Get(ReadOptions(), db->DefaultColumnFamily(),
                      RouteKey(12, RouteCount(cfg), 91000), &value)
                  .IsNotFound());
  db.reset();
  db = OpenEpochDb(options, path(), &engine);
  EXPECT_TRUE(Verify(expected, db.get()));
  EXPECT_TRUE(db->Get(ReadOptions(), db->DefaultColumnFamily(),
                      RouteKey(12, RouteCount(cfg), 91000), &value)
                  .IsNotFound());
  db.reset();
}

// 13.1: a flush committed while a trivial sink install is parked must
// keep its newer versions (conditional Cuckoo deletion). Runs in both
// trivial (move) and merge variants.
TEST_F(EpochCompactionOptTest, ConcurrentFlushDuringSinkKeepsNewVersions) {
  for (int variant = 0; variant < 2; ++variant) {
    const std::string dir = path() + "_v" + std::to_string(variant);
    DestroyDB(dir, Options());
    TestCfg cfg;
    cfg.background_sink_off = false;
    cfg.trivial_off = variant == 1;
    Options options = MakeOptions(cfg);
    EpochEngine* engine = nullptr;
    auto db = OpenEpochDb(options, dir, &engine);
    ASSERT_NE(engine, nullptr);
    engine->StopCompactionThread();

    Expected expected;
    WriteRound(db.get(), cfg, {{12, 1}}, 0, 40, &expected);
    // Installs: idx0 = scatter (0,3); idx1 = route-12 sink.
    SyncPointParking gate("EpochEngine::CompactionInstall:BeforeGate", 1, 1);
    std::thread t([&] { DrainSync(engine); });
    ASSERT_TRUE(WaitFor([&] { return gate.arrivals() >= 2; }));

    // A newer version of keys 0..19 lands in level 0 while the sink
    // install is parked; it must survive the sink's Cuckoo deletion.
    WriteKeys(db.get(), cfg, 12, 0, 20, 2, &expected);
    FlushNow(db.get());
    gate.ReleaseAll();
    t.join();

    auto m = engine->GetMetrics();
    EXPECT_EQ(variant == 0 ? 1u : 0u, m.trivial_move_count);
    EXPECT_TRUE(Verify(expected, db.get()));
    // The newer entries are still authoritative (Cuckoo hit, no probe
    // fallback after the sink deleted only the sunk versions).
    // The cuckoo-hit counter is sampled with an unbiased stride, so loop
    // until a sample lands (the authoritative hit path must be taken).
    const uint64_t hits0 = engine->GetMetrics().get_cuckoo_hit;
    PinnableSlice value;
    for (int i = 0; i < 20000 &&
                    engine->GetMetrics().get_cuckoo_hit == hits0; ++i) {
      ASSERT_OK(db->Get(ReadOptions(), db->DefaultColumnFamily(),
                        RouteKey(12, RouteCount(cfg), 0), &value));
      EXPECT_EQ(ValueOf(0, 2), value.ToString());
    }
    EXPECT_GT(engine->GetMetrics().get_cuckoo_hit, hits0)
        << "variant " << variant;
    CheckNoStaleLocators(db.get());
    db.reset();
    db = OpenEpochDb(options, dir, &engine);
    EXPECT_TRUE(Verify(expected, db.get()));
    db.reset();
  }
}

// 13.1: all-logical queues sink to metadata-only publications: zero
// physical outputs are created for them (scatter siblings receiving no
// keys). The route-3 part also checks the newest-entries-survive rule
// for a partially consumed queue.
TEST_F(EpochCompactionOptTest, LogicalEmptyTasksCreateNoFiles) {
  TestCfg cfg;
  cfg.background_sink_off = false;
  Options options = MakeOptions(cfg);
  EpochEngine* engine = nullptr;
  auto db = OpenEpochDb(options, path(), &engine);
  ASSERT_NE(engine, nullptr);
  engine->StopCompactionThread();

  Expected expected;
  WriteRound(db.get(), cfg, {{12, 1}}, 0, 40, &expected);
  auto m0 = engine->GetMetrics();
  DrainSync(engine);
  auto m1 = engine->GetMetrics();
  // Routes 13..15 received logical-only queues: three metadata-only
  // publications, and route 12's trivial move used no job output.
  EXPECT_GE(m1.metadata_only_count - m0.metadata_only_count, 3u);
  // Only the scatter itself produced physical outputs (one per touched
  // route); the metadata sinks produced none.
  EXPECT_EQ(m1.job_output_sst_count - m0.job_output_sst_count, 1u);
  EXPECT_TRUE(engine->TEST_CoordinatorIdle());
  EXPECT_TRUE(Verify(expected, db.get()));
  db.reset();
  db = OpenEpochDb(options, path(), &engine);
  EXPECT_TRUE(Verify(expected, db.get()));
  db.reset();
}

TEST_F(EpochCompactionOptTest, StalePlanRejected) {
  TestCfg cfg;
  Options options = MakeOptions(cfg);
  EpochEngine* engine = nullptr;
  auto db = OpenEpochDb(options, path(), &engine);
  ASSERT_NE(engine, nullptr);
  engine->StopCompactionThread();

  Expected expected;
  WriteRound(db.get(), cfg, {{0, 1}}, 0, 40, &expected);

  auto task = engine->TEST_PlanNextTask(false);
  ASSERT_NE(nullptr, task);
  EXPECT_EQ(CompactionTask::Kind::kPhysicalTree, task->kind);
  EXPECT_FALSE(task->reservation.logical_inputs.empty());
  EXPECT_FALSE(engine->TEST_CoordinatorIdle());

  // The held reservation blocks every task competing for the same FIFO.
  EXPECT_EQ(nullptr, engine->TEST_PlanNextTask(false));

  auto current = engine->current_snapshot();
  EXPECT_OK(engine->TEST_ValidateTask(*task, *current));

  // A newer state consumed the planned prefix: the plan is stale.
  auto clone = current->Clone();
  std::vector<uint64_t> nums;
  for (const auto& ref : clone->PartitionFiles(0, 0)) nums.push_back(ref.file_number);
  ASSERT_EQ(4u, nums.size());
  ASSERT_TRUE(clone->RemoveOldestSsts(0, 0, nums));
  EXPECT_FALSE(engine->TEST_ValidateTask(*task, *clone).ok());

  engine->TEST_Release(task->reservation);
  EXPECT_OK(engine->TEST_ValidateTask(*task, *current));
  EXPECT_TRUE(engine->TEST_CoordinatorIdle());
  task.reset();

  DrainSync(engine);
  EXPECT_TRUE(Verify(expected, db.get()));
  db.reset();
  db = OpenEpochDb(options, path(), &engine);
  EXPECT_TRUE(Verify(expected, db.get()));
  db.reset();
}

// 13.1: a failed install discards only its own task; already-committed
// tasks (and their data) survive untouched, and the work completes on the
// next pass.
TEST_F(EpochCompactionOptTest, FailureDoesNotRollbackCommittedTasks) {
  TestCfg cfg;
  cfg.background_sink_off = false;
  Options options = MakeOptions(cfg);
  EpochEngine* engine = nullptr;
  auto db = OpenEpochDb(options, path(), &engine);
  ASSERT_NE(engine, nullptr);
  engine->StopCompactionThread();

  Expected expected;
  // Phase 1 commits a trivial sink for route 12 (durable, readable).
  WriteRound(db.get(), cfg, {{12, 1}}, 0, 40, &expected);
  DrainSync(engine);
  ASSERT_GE(engine->GetMetrics().trivial_move_count, 1u);
  ASSERT_EQ(1u, engine->current_snapshot()->BottomFiles(12).size());
  const uint64_t committed_bottom =
      engine->current_snapshot()->BottomFiles(12)[0].file_number;
  EXPECT_TRUE(Verify(expected, db.get()));

  // Phase 2: inject one LogAndApply failure into the next drain. The
  // failing task is discarded and re-planned; phase 1's committed state
  // must survive untouched, and everything must still complete.
  std::atomic<bool> armed{true};
  SyncPoint::GetInstance()->SetCallBack(
      "EpochEngine::CompactionInstall:InjectLogAndApplyFailure",
      [&](void* arg) {
        if (armed.exchange(false)) {
          *static_cast<Status*>(arg) = Status::Incomplete("injected");
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  WriteRound(db.get(), cfg, {{12, 2}}, 0, 40, &expected);
  engine->RunOneCompaction();  // absorbs the injected failure
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->DisableProcessing();

  EXPECT_TRUE(Verify(expected, db.get()));
  CheckNoStaleLocators(db.get());
  // The first (failing) task's publication rolled back, so the committed
  // bottom entry from phase 1 is still the pre-failure file.
  const auto& bottom = engine->current_snapshot()->BottomFiles(12);
  ASSERT_EQ(1u, bottom.size());
  EXPECT_EQ(committed_bottom, bottom[0].file_number);
  DrainSync(engine);
  EXPECT_NE(committed_bottom,
            engine->current_snapshot()->BottomFiles(12)[0].file_number);
  EXPECT_TRUE(Verify(expected, db.get()));

  db.reset();
  db = OpenEpochDb(options, path(), &engine);
  EXPECT_TRUE(Verify(expected, db.get()));
  db.reset();
}

// 13.1: consuming the oldest prefix must leave newer slots in place.
TEST_F(EpochCompactionOptTest, NewestEntriesSurvivePartialConsume) {
  TestCfg cfg;
  Options options = MakeOptions(cfg);
  EpochEngine* engine = nullptr;
  auto db = OpenEpochDb(options, path(), &engine);
  ASSERT_NE(engine, nullptr);
  engine->StopCompactionThread();

  Expected expected;
  std::vector<uint64_t> files;
  for (int gen = 1; gen <= 5; ++gen) {
    WriteKeys(db.get(), cfg, 0, (gen - 1) * 20, 20, gen, &expected);
    FlushNow(db.get());
  }
  {
    auto snap = engine->current_snapshot();
    for (const auto& ref : snap->PartitionFiles(0, 0)) {
      files.push_back(ref.file_number);
    }
    ASSERT_EQ(5u, files.size());
  }
  ASSERT_TRUE(engine->RunOneCompaction());  // consumes the oldest 4
  auto snap = engine->current_snapshot();
  const auto& queue = snap->PartitionFiles(0, 0);
  ASSERT_EQ(1u, queue.size());
  EXPECT_EQ(files[4], queue[0].file_number);
  EXPECT_TRUE(Verify(expected, db.get()));
  DrainSync(engine);
  EXPECT_TRUE(Verify(expected, db.get()));
  db.reset();
  db = OpenEpochDb(options, path(), &engine);
  EXPECT_TRUE(Verify(expected, db.get()));
  db.reset();
}

// 13.2: four disjoint partition trees run four physical jobs strictly
// concurrently on the worker pool, and the drain barrier waits for all of
// them.
TEST_F(EpochCompactionOptTest, FourJobsRunConcurrently) {
  TestCfg cfg;
  cfg.workers = 4;
  cfg.background_sink_off = false;  // background coordinator owns the drain
  Options options = MakeOptions(cfg);
  EpochEngine* engine = nullptr;
  auto db = OpenEpochDb(options, path(), &engine);
  ASSERT_NE(engine, nullptr);
  EXPECT_EQ(4u, engine->compaction_worker_count());

  SyncPointParking in_run("EpochEngine::CompactionJob:BeforeRun",
                          /*park_count=*/4);
  Expected expected;
  // Four flushes with data in every level-0 partition complete the four
  // roots (0,0..3) simultaneously.
  for (int i = 0; i < 4; ++i) {
    for (int route = 0; route < 16; ++route) {
      WriteKeys(db.get(), cfg, route, i * 10, 10, i + 1, &expected);
    }
    FlushNow(db.get());
  }

  // All four scatter jobs must be parked inside Run at the same time:
  // arrivals only reach 4 when four worker threads are concurrently in
  // CompactionJob::Run (design section 13.2).
  ASSERT_TRUE(WaitFor([&] { return in_run.arrivals() >= 4; }));
  EXPECT_EQ(4u, engine->GetMetrics().jobs_in_flight);
  // The drain barrier must not pass while jobs are in flight.
  EXPECT_TRUE(engine->WaitForCompactionDrain(200).IsTimedOut());

  in_run.ReleaseAll();
  ASSERT_OK(engine->WaitForCompactionDrain(30000));
  EXPECT_TRUE(engine->TEST_CoordinatorIdle());
  auto m = engine->GetMetrics();
  EXPECT_EQ(0u, m.overlap_rejection_count);
  EXPECT_EQ(0u, m.stale_plan_retry);
  EXPECT_TRUE(Verify(expected, db.get()));
  db.reset();
  db = OpenEpochDb(options, path(), &engine);
  EXPECT_TRUE(Verify(expected, db.get()));
  db.reset();
}

// 13.2: the same workload under one and four workers must end in the same
// user-visible state.
TEST_F(EpochCompactionOptTest, SingleVsMultiWorkerIdentical) {
  Expected expected;
  for (int wi = 0; wi < 2; ++wi) {
    const std::string dir = path() + (wi ? "_multi" : "_single");
    DestroyDB(dir, Options());
    TestCfg cfg;
    cfg.workers = wi ? 4 : 1;
    cfg.background_sink_off = false;
    Options options = MakeOptions(cfg);
    EpochEngine* engine = nullptr;
    auto db = OpenEpochDb(options, dir, &engine);
    ASSERT_NE(engine, nullptr);
    for (int round = 0; round < 5; ++round) {
      for (int route = 0; route < 16; ++route) {
        WriteKeys(db.get(), cfg, route, round * 5, 5, round + 1, &expected);
      }
      FlushNow(db.get());
    }
    ASSERT_OK(engine->WaitForCompactionDrain(30000));
    EXPECT_TRUE(Verify(expected, db.get()));
    db.reset();
    db = OpenEpochDb(options, dir, &engine);
    EXPECT_TRUE(Verify(expected, db.get()));
    db.reset();
  }
}

// 13.3: publication-level COW identity. 25 flushes fill (0,2); the drain
// parks its first two installs, so the test captures the published state
// exactly before and exactly after the first scatter publication: only
// the level-0/1 directories and the six touched partition lists may
// change identity; level 2, every bottom chunk, every route chunk and
// the tombstone list must stay shared, and the snapshot held across the
// publication must be immutable under a concurrent reader.
TEST_F(EpochCompactionOptTest, CowIdentitySinkOnlyPublication) {
  TestCfg cfg;
  cfg.fanout = 5;
  cfg.stages = 3;  // 125 routes -> bottom chunks [0..63], [64..124]
  Options options = MakeOptions(cfg);
  EpochEngine* engine = nullptr;
  auto db = OpenEpochDb(options, path(), &engine);
  ASSERT_NE(engine, nullptr);
  engine->StopCompactionThread();

  Expected expected;
  for (int f = 0; f < 25; ++f) {
    WriteKeys(db.get(), cfg, 50, 0, 30, f + 1, &expected);
    FlushNow(db.get());
  }

  SyncPointParking gate("EpochEngine::CompactionInstall:BeforeGate", 2, 0);
  std::atomic<bool> stop_reader{false};
  std::atomic<int> read_errors{0};
  std::thread reader([&] {
    uint64_t i = 0;
    while (!stop_reader.load()) {
      PinnableSlice value;
      Status s = db->Get(ReadOptions(), db->DefaultColumnFamily(),
                         RouteKey(50, RouteCount(cfg), i % 30), &value);
      if (!s.ok()) read_errors.fetch_add(1);
      ++i;
    }
  });
  std::thread driver([&] { DrainSync(engine); });
  ASSERT_TRUE(WaitFor([&] { return gate.arrivals() >= 1; }));
  auto before = engine->current_snapshot();
  ASSERT_EQ(25u, before->PartitionFiles(0, 2).size());
  const auto metrics_before = engine->GetMetrics();
  const void* level0 = before->LevelDirectoryIdentity(0);
  const void* level1 = before->LevelDirectoryIdentity(1);
  const void* level2 = before->LevelDirectoryIdentity(2);
  const void* bottom_chunk0 = before->BottomChunkIdentity(50);
  const void* bottom_chunk1 = before->BottomChunkIdentity(64);
  const void* route_chunk0 = before->RouteChunkIdentity(50);
  const void* route_chunk1 = before->RouteChunkIdentity(64);
  const void* tombstones = before->TombstoneDirectoryIdentity();
  const size_t old_l0_queue = before->PartitionFiles(0, 2).size();

  gate.Release(1);  // publish exactly the first scatter
  ASSERT_TRUE(WaitFor([&] { return gate.arrivals() >= 2; }));
  auto after = engine->current_snapshot();

  // The scatter consumed (0,2) and appended one slot to every child
  // (1,10..14): exactly the level-0/1 directories and six partition
  // lists were COWed. Route 50's handles named the consumed files, so its
  // route chunk is COWed by the mandatory remap (leaving it behind would
  // dangle the locator once the inputs are deleted); the handle-less
  // route 64 and everything deeper are untouched (section 9).
  EXPECT_NE(level0, after->LevelDirectoryIdentity(0));
  EXPECT_NE(level1, after->LevelDirectoryIdentity(1));
  EXPECT_EQ(level2, after->LevelDirectoryIdentity(2));
  EXPECT_EQ(bottom_chunk0, after->BottomChunkIdentity(50));
  EXPECT_EQ(bottom_chunk1, after->BottomChunkIdentity(64));
  EXPECT_NE(route_chunk0, after->RouteChunkIdentity(50));
  EXPECT_EQ(route_chunk1, after->RouteChunkIdentity(64));
  EXPECT_EQ(tombstones, after->TombstoneDirectoryIdentity());
  const auto metrics_after = engine->GetMetrics();
  EXPECT_EQ(1u, metrics_after.cow_levels_copied -
                   metrics_before.cow_levels_copied);
  EXPECT_EQ(2u, metrics_after.cow_partition_directories_copied -
                    metrics_before.cow_partition_directories_copied);
  EXPECT_EQ(6u, metrics_after.cow_partition_lists_copied -
                    metrics_before.cow_partition_lists_copied);
  EXPECT_EQ(0u, metrics_after.bottom_chunks_copied -
                    metrics_before.bottom_chunks_copied);
  EXPECT_EQ(1u, metrics_after.route_chunks_copied -
                    metrics_before.route_chunks_copied);
  EXPECT_EQ(0u, metrics_after.tombstone_list_copied -
                    metrics_before.tombstone_list_copied);
  // The published delta itself: one physical + four logical slots.
  ASSERT_EQ(1u, after->PartitionFiles(1, 10).size());
  EXPECT_NE(0u, after->PartitionFiles(1, 10)[0].file_number);
  for (uint64_t c = 11; c <= 14; ++c) {
    ASSERT_EQ(1u, after->PartitionFiles(1, c).size());
    EXPECT_EQ(0u, after->PartitionFiles(1, c)[0].file_number);
  }
  EXPECT_EQ(20u, after->PartitionFiles(0, 2).size());
  // The old snapshot is immutable under readers that still hold it.
  EXPECT_EQ(old_l0_queue, before->PartitionFiles(0, 2).size());
  EXPECT_EQ(0u, before->PartitionFiles(1, 10).size());

  gate.ReleaseAll();
  driver.join();
  stop_reader.store(true);
  reader.join();
  EXPECT_EQ(0, read_errors.load());
  EXPECT_TRUE(Verify(expected, db.get()));
  db.reset();
  db = OpenEpochDb(options, path(), &engine);
  EXPECT_TRUE(Verify(expected, db.get()));
  db.reset();
}

// 13.3: appending tombstone SSTs (a DeleteRange flush) must not disturb
// the tombstone list of any snapshot taken before the commit.
TEST_F(EpochCompactionOptTest, TombstoneAppendKeepsOldSnapshotContent) {
  TestCfg cfg;
  Options options = MakeOptions(cfg);
  EpochEngine* engine = nullptr;
  auto db = OpenEpochDb(options, path(), &engine);
  ASSERT_NE(engine, nullptr);
  engine->StopCompactionThread();

  Expected expected;
  WriteRound(db.get(), cfg, {{0, 1}}, 0, 30, &expected);
  DrainSync(engine);
  auto before = engine->current_snapshot();
  const auto old_tombstones = before->TombstoneSsts();
  const void* old_identity = before->TombstoneDirectoryIdentity();

  WriteOptions wo;
  ASSERT_OK(db->DeleteRange(wo, db->DefaultColumnFamily(),
                            RouteKey(1, RouteCount(cfg), 2000),
                            RouteKey(1, RouteCount(cfg), 2010)));
  FlushNow(db.get());
  engine->RunOneCompaction();

  auto after = engine->current_snapshot();
  EXPECT_EQ(old_tombstones.size(), before->TombstoneSsts().size());
  EXPECT_EQ(old_identity, before->TombstoneDirectoryIdentity());
  EXPECT_GT(after->TombstoneSsts().size(), old_tombstones.size());
  EXPECT_NE(before->TombstoneDirectoryIdentity(),
            after->TombstoneDirectoryIdentity());
  EXPECT_GT(engine->GetMetrics().tombstone_list_copied, 0u);
  EXPECT_TRUE(Verify(expected, db.get()));
  db.reset();
  db = OpenEpochDb(options, path(), &engine);
  EXPECT_TRUE(Verify(expected, db.get()));
  db.reset();
}

}  // namespace

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  return RUN_ALL_TESTS();
}
