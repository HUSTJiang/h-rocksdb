// Deterministic concurrency tests for the epoch publication transaction
// (docs/epoch_publication_consistency.md sections 11 phase A and 12).
//
// These tests park flush builds and compaction installs at TEST_SYNC_POINTs
// and drive the other publisher explicitly, forcing the exact interleavings
// that used to lose updates:
//   * flush candidates built before another flush/compaction publishes, and
//     committed after it (the lost-update window),
//   * one thread committing a batch of several flush edits in memtable
//     order with a single finalize + single publication,
//   * a compaction planned over state S0 installing inside the writer gate
//     on top of a newer committed state S1.
//
// The sync points are no-ops in NDEBUG builds, so this target is only
// created for debug builds.

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <functional>
#include <map>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "db/column_family.h"
#include "db/db_impl/db_impl.h"
#include "db/epoch/epoch_engine.h"
#include "db/dbformat.h"
#include "gtest/gtest.h"
#include "rocksdb/db.h"
#include "rocksdb/options.h"
#include "table/epoch_slab/slab_types.h"
#include "test_util/sync_point.h"
#include "test_util/testharness.h"
#include "util/cast_util.h"

using namespace ROCKSDB_NAMESPACE;  // NOLINT
using namespace ROCKSDB_NAMESPACE::epoch;  // NOLINT

namespace {

// --------------------------- helpers --------------------------------------

std::string RouteKey(int route, uint64_t i) {
  // Ordered-prefix routing: with f=4, H=2 the first key byte selects the
  // bottom route as byte / 16.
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

// Parks the first `park_count` threads that reach `point` until enough
// ReleaseOne() calls have been made. Extra arrivals pass through.
class SyncPointParking {
 public:
  SyncPointParking(const std::string& point, int park_count)
      : park_count_(park_count) {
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

  void ReleaseOne() {
    std::lock_guard<std::mutex> lock(mu_);
    released_ += 1;
    cv_.notify_all();
  }

  void ReleaseAll() {
    std::lock_guard<std::mutex> lock(mu_);
    released_ = park_count_;
    cv_.notify_all();
  }

 private:
  void Arrive() {
    const int index = arrivals_.fetch_add(1);
    if (index >= park_count_) return;  // not one of the parking slots
    std::unique_lock<std::mutex> lock(mu_);
    cv_.wait(lock, [&] { return index < released_; });
  }

  int park_count_;
  std::mutex mu_;
  std::condition_variable cv_;
  int released_ = 0;
  std::atomic<int> arrivals_{0};
};

Options MakeTestOptions(bool oracle) {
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
  o.epoch_slab_options.fanout = 4;
  o.epoch_slab_options.non_bottom_stages = 2;
  o.epoch_slab_options.max_pending_groups = 128;
  o.epoch_slab_options.target_file_size = 4 << 20;
  o.epoch_slab_options.verify_against_full_l0_oracle = oracle;
  return o;
}

// Physical/logical publication invariant of docs/
// epoch_publication_consistency.md section 5.2: every non-zero SST
// referenced by the published snapshot must exist in the same column
// family's current Version, bottom ranges must be ordered and mutually
// non-overlapping, and logical slots must never carry a file.
::testing::AssertionResult CheckPublicationInvariants(DB* db) {
  auto* impl = static_cast_with_check<DBImpl>(db);
  if (impl == nullptr) {
    return ::testing::AssertionFailure() << "not a DBImpl";
  }
  EpochEngine* engine = impl->epoch_engine();
  if (engine == nullptr) {
    return ::testing::AssertionFailure() << "no epoch engine";
  }
  auto* cfd =
      static_cast_with_check<ColumnFamilyHandleImpl>(db->DefaultColumnFamily())
          ->cfd();
  auto snap = engine->current_snapshot();
  if (snap == nullptr) {
    return ::testing::AssertionFailure() << "no published snapshot";
  }
  if (cfd->current() == nullptr) {
    return ::testing::AssertionFailure() << "no current Version";
  }
  auto* vstorage = cfd->current()->storage_info();
  auto exists = [&](uint64_t file_number) {
    return vstorage->GetFileMetaDataByNumber(file_number) != nullptr;
  };
  for (uint32_t level = 0; level < snap->num_levels(); ++level) {
    for (uint64_t p = 0; p < snap->PartitionCount(level); ++p) {
      for (const auto& ref : snap->PartitionFiles(level, p)) {
        if (ref.file_number == 0) continue;
        if (!exists(ref.file_number)) {
          return ::testing::AssertionFailure()
                 << "stale locator: level=" << level << " partition=" << p
                 << " file=" << ref.file_number << " missing from Version";
        }
      }
    }
  }
  for (const auto& ref : snap->TombstoneSsts()) {
    if (ref.file_number != 0 && !exists(ref.file_number)) {
      return ::testing::AssertionFailure()
             << "tombstone SST " << ref.file_number << " missing from Version";
    }
  }
  for (uint64_t route = 0; route < snap->route_count(); ++route) {
    const auto& bottom = snap->BottomFiles(route);
    for (const auto& ref : bottom) {
      if (ref.file_number == 0) {
        return ::testing::AssertionFailure()
               << "logical slot in bottom index route=" << route;
      }
      if (!exists(ref.file_number)) {
        return ::testing::AssertionFailure()
               << "stale bottom locator: route=" << route
               << " file=" << ref.file_number << " missing from Version";
      }
    }
    for (size_t i = 1; i < bottom.size(); ++i) {
      if (bottom[i - 1].smallest_internal_key.empty() ||
          bottom[i - 1].largest_internal_key.empty() ||
          bottom[i].smallest_internal_key.empty()) {
        return ::testing::AssertionFailure()
               << "bottom entry without bounds route=" << route;
      }
      if (cfd->user_comparator()->Compare(
              ROCKSDB_NAMESPACE::ExtractUserKey(Slice(
                  bottom[i - 1].largest_internal_key)),
              ROCKSDB_NAMESPACE::ExtractUserKey(
                  Slice(bottom[i].smallest_internal_key))) >= 0) {
        return ::testing::AssertionFailure()
               << "bottom ranges overlap route=" << route;
      }
    }
  }
  return ::testing::AssertionSuccess();
}

::testing::AssertionResult CheckAllValues(
    DB* db, const std::map<std::string, std::string>& expected) {
  for (const auto& kv : expected) {
    PinnableSlice value;
    Status s = db->Get(ReadOptions(), db->DefaultColumnFamily(),
                          kv.first, &value);
    if (!s.ok() || value.ToString() != kv.second) {
      return ::testing::AssertionFailure()
             << "key=" << kv.first << " status=" << s.ToString()
             << " value=" << value.ToString() << " want=" << kv.second;
    }
  }
  return ::testing::AssertionSuccess();
}

EpochEngine* GetEngine(DB* db) {
  return static_cast_with_check<DBImpl>(db)->epoch_engine();
}

void WriteBatch(DB* db, int route, uint64_t begin, uint64_t count, int gen,
                std::map<std::string, std::string>* expected) {
  WriteOptions wo;
  for (uint64_t i = begin; i < begin + count; ++i) {
    const std::string key = RouteKey(route, i);
    const std::string value = ValueOf(i, gen);
    EXPECT_OK(db->Put(wo, key, value));
    (*expected)[key] = value;
  }
}

void FlushAsync(DB* db) {
  FlushOptions fo;
  fo.wait = false;
  EXPECT_OK(db->Flush(fo));
}

void FlushAndWait(DB* db) {
  FlushOptions fo;
  fo.wait = true;
  EXPECT_OK(db->Flush(fo));
}

// --------------------------- tests -----------------------------------------

class EpochPublicationTest : public ::testing::Test {
 public:
  void SetUp() override {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    path_ = "/tmp/epoch_publication_test/" +
            std::string(::testing::UnitTest::GetInstance()
                            ->current_test_info()
                            ->name());
    ASSERT_OK(Env::Default()->CreateDirIfMissing("/tmp/epoch_publication_test"));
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

// One thread commits a batch of several completed flushes: the parked flush
// builds first, two younger flushes complete afterwards, and the parked
// thread's commit then finalizes all three deltas in memtable order inside
// the writer gate with a single LogAndApply and a single publication
// (docs/epoch_publication_consistency.md sections 6.4 and 11 phase A).
TEST_F(EpochPublicationTest, FlushBatchFinalizesInMemtableOrder) {
  Options options = MakeTestOptions(/*oracle=*/true);
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path(), &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = GetEngine(db.get());
  ASSERT_NE(engine, nullptr);
  engine->StopCompactionThread();

  // Declared before `hold` so it outlives every callback registration.
  std::atomic<int> done_count{0};
  std::atomic<int> marked_count{0};
  std::atomic<int> committed_count{0};
  SyncPointParking hold("EpochFlushContext::BuildAndStage:Hold",
                        /*park_count=*/1);
  SyncPoint::GetInstance()->SetCallBack(
      "EpochFlushContext::BuildAndStage:Marked",
      [&](void*) { marked_count.fetch_add(1); });
  SyncPoint::GetInstance()->SetCallBack(
      "MemTableList::TryInstallMemtableFlushResults:Done",
      [&](void*) { done_count.fetch_add(1); });
  SyncPoint::GetInstance()->SetCallBack(
      "EpochEngine::FlushBatchFinalize:Committed",
      [&](void*) { committed_count.fetch_add(1); });

  std::map<std::string, std::string> expected;
  WriteBatch(db.get(), /*route=*/6, 0, 300, 1, &expected);

  const uint64_t seq_before = engine->current_snapshot()->record_seq();
  FlushAsync(db.get());
  // The first flush parks after building its candidate.
  ASSERT_TRUE(WaitFor([&] { return hold.arrivals() >= 1; }));

  // Two younger flushes build their candidates and then return from their
  // install attempt without committing: the oldest memtable gates the commit
  // order, so neither commits (and nothing is published) until the parked
  // flush is released. The parked flush's commit thread then picks up all
  // three edits in memtable order and finalizes them in one transaction.
  WriteBatch(db.get(), /*route=*/9, 0, 200, 1, &expected);
  FlushAsync(db.get());
  WriteBatch(db.get(), /*route=*/12, 0, 200, 1, &expected);
  FlushAsync(db.get());
  ASSERT_TRUE(WaitFor([&] { return marked_count.load() >= 3; }));
  // Both younger install attempts must have completed (they return without
  // committing while the oldest memtable is unfinished) so that the released
  // commit thread picks up all three edits in ONE batch.
  ASSERT_TRUE(WaitFor([&] { return done_count.load() >= 2; }));
  EXPECT_EQ(committed_count.load(), 0);

  hold.ReleaseOne();
  ASSERT_OK(static_cast_with_check<DBImpl>(db.get())
                ->TEST_WaitForFlushMemTable());
  // The committing job (and any younger job that did not take the
  // :InProgress early return) finished its install attempt.
  ASSERT_TRUE(WaitFor([&] { return committed_count.load() >= 1; }));
  EXPECT_GE(done_count.load(), 1);

  // Exactly one publication for the whole batch: one record_seq per edit,
  // none for the parked wait.
  const uint64_t seq_after = engine->current_snapshot()->record_seq();
  EXPECT_EQ(seq_after, seq_before + 3);
  EXPECT_EQ(committed_count.load(), 1);

  auto result = CheckAllValues(db.get(), expected);
  EXPECT_TRUE(result) << result.message();
  auto inv = CheckPublicationInvariants(db.get());
  EXPECT_TRUE(inv) << inv.message();

  // Recovery: the manifest carries the 3-edit batch; replay must reproduce
  // the same published state.
  ASSERT_OK(db->Close());
  db.reset();
  ASSERT_OK(DB::Open(options, path(), &raw));
  db.reset(raw);
  auto* engine2 = GetEngine(db.get());
  ASSERT_NE(engine2, nullptr);
  EXPECT_EQ(engine2->current_snapshot()->record_seq(), seq_after);
  result = CheckAllValues(db.get(), expected);
  EXPECT_TRUE(result) << result.message();
  inv = CheckPublicationInvariants(db.get());
  EXPECT_TRUE(inv) << inv.message();
  ASSERT_OK(db->Close());
}

// A flush candidate is built, parked, and a compaction that planned over the
// older state completes its physical work meanwhile. The flush commits
// first (fresh KSE against the latest state), and the parked compaction
// then installs inside the writer gate on top of the flush's publication
// without losing either side (docs/epoch_publication_consistency.md
// sections 4.1, 6.1 and 6.5).
TEST_F(EpochPublicationTest, FlushCommitsBetweenCompactionPlanAndInstall) {
  Options options = MakeTestOptions(/*oracle=*/true);
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path(), &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = GetEngine(db.get());
  ASSERT_NE(engine, nullptr);
  engine->StopCompactionThread();

  // Route 8: fill its L0 partition (2) to exactly one full fanout.
  std::map<std::string, std::string> expected;
  for (int round = 0; round < 4; ++round) {
    WriteBatch(db.get(), /*route=*/8, round * 200, 200, 1, &expected);
    FlushAndWait(db.get());
  }
  auto inv = CheckPublicationInvariants(db.get());
  ASSERT_TRUE(inv) << inv.message();

  // Park the next flush after its candidate is built...
  SyncPointParking flush_hold("EpochFlushContext::BuildAndStage:Hold",
                              /*park_count=*/1);
  // ...and park the compaction after its physical work, before install.
  SyncPointParking compact_hold("EpochEngine::CompactionInstall:BeforeGate",
                                /*park_count=*/1);

  WriteBatch(db.get(), /*route=*/12, 0, 100, 1, &expected);
  FlushAsync(db.get());
  ASSERT_TRUE(WaitFor([&] { return flush_hold.arrivals() >= 1; }));

  // Drive the scatter compaction of partition 2 in a separate thread; it
  // plans over the published state (4 slots) and parks before install.
  std::thread compaction_thread([&] { engine->RunOneCompaction(); });
  ASSERT_TRUE(WaitFor([&] { return compact_hold.arrivals() >= 1; }));

  // The flush commits while the compaction is parked: its delta is
  // finalized inside the gate against the latest committed snapshot and
  // published.
  flush_hold.ReleaseOne();
  ASSERT_OK(static_cast_with_check<DBImpl>(db.get())
                ->TEST_WaitForFlushMemTable());

  // Now let the compaction install. The gate re-validates the physical
  // inputs against the latest state and installs on top of the flush.
  compact_hold.ReleaseOne();
  compaction_thread.join();

  auto result = CheckAllValues(db.get(), expected);
  EXPECT_TRUE(result) << result.message();
  inv = CheckPublicationInvariants(db.get());
  EXPECT_TRUE(inv) << inv.message();

  auto snap = engine->current_snapshot();
  // The scatter consumed the four slots of route 8's L0 partition (2). Its
  // children are sink leaves at H=2; only the route-8 leaf holds surviving
  // keys (the inputs contain route-8 keys only), so exactly one bottom
  // output exists - for route 8 itself. Route 12's flush output sits in its
  // L0 partition (3).
  EXPECT_EQ(snap->PartitionFiles(0, 2).size(), 0u);
  EXPECT_EQ(snap->PartitionFiles(0, 3).size(), 1u);
  EXPECT_EQ(snap->BottomFiles(8).size(), 1u);
  for (uint64_t child = 9; child < 12; ++child) {
    EXPECT_TRUE(snap->BottomFiles(child).empty())
        << "bottom of route " << child;
  }

  ASSERT_OK(engine->WaitForCompactionDrain(120000));
  result = CheckAllValues(db.get(), expected);
  EXPECT_TRUE(result) << result.message();
  inv = CheckPublicationInvariants(db.get());
  EXPECT_TRUE(inv) << inv.message();
  ASSERT_OK(db->Close());
}

// Same as above, but the flush appends to the very partition the parked
// compaction consumes, including newer versions of keys that the
// compaction is merging. The consumed prefix is unchanged, so the install
// succeeds and the flushed slot must remain the newest end of the route's
// slot space (fresh KSE finalized at commit time).
TEST_F(EpochPublicationTest, FlushAppendsToParkedCompactionPartition) {
  Options options = MakeTestOptions(/*oracle=*/true);
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path(), &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = GetEngine(db.get());
  ASSERT_NE(engine, nullptr);
  engine->StopCompactionThread();

  std::map<std::string, std::string> expected;
  for (int round = 0; round < 4; ++round) {
    WriteBatch(db.get(), /*route=*/8, round * 200, 200, 1, &expected);
    FlushAndWait(db.get());
  }

  SyncPointParking flush_hold("EpochFlushContext::BuildAndStage:Hold",
                              /*park_count=*/1);
  SyncPointParking compact_hold("EpochEngine::CompactionInstall:BeforeGate",
                                /*park_count=*/1);

  // Newer generation of route-8 keys: same partition, newer versions of a
  // few existing keys plus brand-new keys.
  WriteBatch(db.get(), /*route=*/8, 0, 50, 2, &expected);
  WriteBatch(db.get(), /*route=*/8, 800, 50, 2, &expected);
  FlushAsync(db.get());
  ASSERT_TRUE(WaitFor([&] { return flush_hold.arrivals() >= 1; }));

  std::thread compaction_thread([&] { engine->RunOneCompaction(); });
  ASSERT_TRUE(WaitFor([&] { return compact_hold.arrivals() >= 1; }));

  flush_hold.ReleaseOne();
  ASSERT_OK(static_cast_with_check<DBImpl>(db.get())
                ->TEST_WaitForFlushMemTable());

  compact_hold.ReleaseOne();
  compaction_thread.join();

  auto result = CheckAllValues(db.get(), expected);
  EXPECT_TRUE(result) << result.message();
  auto inv = CheckPublicationInvariants(db.get());
  EXPECT_TRUE(inv) << inv.message();

  ASSERT_OK(engine->WaitForCompactionDrain(120000));
  result = CheckAllValues(db.get(), expected);
  EXPECT_TRUE(result) << result.message();
  inv = CheckPublicationInvariants(db.get());
  EXPECT_TRUE(inv) << inv.message();
  ASSERT_OK(db->Close());
}

// The published snapshot must never move backwards when a compaction
// aborts/retries while a flush publishes into the same partition, and a
// full drain must restore the fanout invariant on every non-bottom
// partition (docs/epoch_publication_consistency.md sections 6.5 and 12.2).
TEST_F(EpochPublicationTest, SnapshotNeverRollsBackAcrossFlushAndCompaction) {
  Options options = MakeTestOptions(/*oracle=*/true);
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path(), &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = GetEngine(db.get());
  ASSERT_NE(engine, nullptr);
  engine->StopCompactionThread();

  std::map<std::string, std::string> expected;
  for (int round = 0; round < 4; ++round) {
    WriteBatch(db.get(), /*route=*/8, round * 200, 200, 1, &expected);
    FlushAndWait(db.get());
  }
  const uint64_t seq_before = engine->current_snapshot()->record_seq();

  SyncPointParking flush_hold("EpochFlushContext::BuildAndStage:Hold",
                              /*park_count=*/1);
  SyncPointParking compact_hold("EpochEngine::CompactionInstall:BeforeGate",
                                /*park_count=*/1);

  WriteBatch(db.get(), /*route=*/8, 800, 200, 1, &expected);
  FlushAsync(db.get());
  ASSERT_TRUE(WaitFor([&] { return flush_hold.arrivals() >= 1; }));

  std::thread compaction_thread([&] { engine->RunOneCompaction(); });
  ASSERT_TRUE(WaitFor([&] { return compact_hold.arrivals() >= 1; }));

  flush_hold.ReleaseOne();
  ASSERT_OK(static_cast_with_check<DBImpl>(db.get())
                ->TEST_WaitForFlushMemTable());

  compact_hold.ReleaseOne();
  compaction_thread.join();

  // The snapshot never rolled back to the pre-flush state.
  EXPECT_GE(engine->current_snapshot()->record_seq(), seq_before + 1);
  auto result = CheckAllValues(db.get(), expected);
  EXPECT_TRUE(result) << result.message();
  auto inv = CheckPublicationInvariants(db.get());
  EXPECT_TRUE(inv) << inv.message();

  ASSERT_OK(engine->WaitForCompactionDrain(120000));
  result = CheckAllValues(db.get(), expected);
  EXPECT_TRUE(result) << result.message();
  inv = CheckPublicationInvariants(db.get());
  EXPECT_TRUE(inv) << inv.message();

  // After a full drain every non-bottom partition must be below fanout.
  auto snap = engine->current_snapshot();
  for (uint32_t level = 0; level + 1 < snap->num_levels(); ++level) {
    for (uint64_t p = 0; p < snap->PartitionCount(level); ++p) {
      EXPECT_LT(snap->PartitionFiles(level, p).size(), snap->fanout())
          << "level=" << level << " partition=" << p;
    }
  }
  ASSERT_OK(db->Close());
}

// Fault injection (docs/epoch_publication_consistency.md section 12.5): the
// flush SST build succeeds but the epoch finalize aborts the batch before
// the Manifest write. The uncommitted candidate must stay invisible, nothing
// may be published, and the retried flush must commit cleanly.
TEST_F(EpochPublicationTest, FlushFinalizeFailureRetries) {
  Options options = MakeTestOptions(/*oracle=*/true);
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path(), &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = GetEngine(db.get());
  ASSERT_NE(engine, nullptr);
  engine->StopCompactionThread();

  std::map<std::string, std::string> expected;
  WriteBatch(db.get(), /*route=*/6, 0, 200, 1, &expected);
  const uint64_t seq_before = engine->current_snapshot()->record_seq();

  // Inject exactly one finalize failure.
  std::atomic<int> injections{0};
  SyncPoint::GetInstance()->SetCallBack(
      "EpochEngine::FlushBatchFinalize:InjectFailure", [&](void* arg) {
        if (injections.fetch_add(1) == 0) {
          *static_cast<Status*>(arg) =
              Status::Incomplete("epoch publication test: injected");
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  // The injected attempt fails inside the gate, before the Manifest write.
  FlushAsync(db.get());
  ASSERT_TRUE(WaitFor([&] { return injections.load() >= 1; }));
  // The failed attempt must not have published anything.
  EXPECT_EQ(engine->current_snapshot()->record_seq(), seq_before);
  // The data stayed in the (restored) memtable: reads keep returning it.
  auto result = CheckAllValues(db.get(), expected);
  EXPECT_TRUE(result) << result.message();

  // The explicit retry commits one publication. The aborted attempt burned
  // one record_seq inside the gate.
  FlushAndWait(db.get());
  EXPECT_EQ(engine->current_snapshot()->record_seq(), seq_before + 2);
  result = CheckAllValues(db.get(), expected);
  EXPECT_TRUE(result) << result.message();
  auto inv = CheckPublicationInvariants(db.get());
  EXPECT_TRUE(inv) << inv.message();

  // Recovery sees exactly the committed state.
  ASSERT_OK(db->Close());
  ASSERT_OK(DB::Open(options, path(), &raw));
  db.reset(raw);
  result = CheckAllValues(db.get(), expected);
  EXPECT_TRUE(result) << result.message();
  EXPECT_EQ(GetEngine(db.get())->current_snapshot()->record_seq(),
            seq_before + 2);
  ASSERT_OK(db->Close());
}

// Fault injection (docs/epoch_publication_consistency.md section 12.5): the
// compaction's native job succeeds but its Manifest install fails. The
// candidate snapshot is never published, the physical outputs are rolled
// back with the native job, and the replanned compaction succeeds.
TEST_F(EpochPublicationTest, CompactionInstallLogAndApplyFailureRecovers) {
  Options options = MakeTestOptions(/*oracle=*/true);
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path(), &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = GetEngine(db.get());
  ASSERT_NE(engine, nullptr);
  engine->StopCompactionThread();

  std::map<std::string, std::string> expected;
  for (int round = 0; round < 4; ++round) {
    WriteBatch(db.get(), /*route=*/8, round * 200, 200, 1, &expected);
    FlushAndWait(db.get());
  }
  const uint64_t seq_before = engine->current_snapshot()->record_seq();
  const uint64_t compactions_before = engine->compaction_count();

  // Inject exactly one LogAndApply failure.
  std::atomic<int> injections{0};
  SyncPoint::GetInstance()->SetCallBack(
      "EpochEngine::CompactionInstall:InjectLogAndApplyFailure",
      [&](void* arg) {
        if (injections.fetch_add(1) == 0) {
          *static_cast<Status*>(arg) =
              Status::Incomplete("epoch publication test: injected");
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  // The parked compaction fails to install.
  ASSERT_FALSE(engine->RunOneCompaction());
  ASSERT_GE(injections.load(), 1);

  // Nothing published, nothing compacted; the L0 partition is untouched.
  EXPECT_EQ(engine->current_snapshot()->record_seq(), seq_before);
  EXPECT_EQ(engine->compaction_count(), compactions_before);
  EXPECT_EQ(engine->current_snapshot()->PartitionFiles(0, 2).size(), 4u);
  auto result = CheckAllValues(db.get(), expected);
  EXPECT_TRUE(result) << result.message();
  auto inv = CheckPublicationInvariants(db.get());
  EXPECT_TRUE(inv) << inv.message();

  // The replanned compaction succeeds and restores the fanout invariant.
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(engine->RunOneCompaction());
  EXPECT_EQ(engine->current_snapshot()->PartitionFiles(0, 2).size(), 0u);
  EXPECT_GT(engine->compaction_count(), compactions_before);
  result = CheckAllValues(db.get(), expected);
  EXPECT_TRUE(result) << result.message();
  inv = CheckPublicationInvariants(db.get());
  EXPECT_TRUE(inv) << inv.message();
  ASSERT_OK(db->Close());
}

// Concurrent flushes plus the engine's own background compaction thread,
// with a concurrent reader: a randomized mini-stress whose publication
// invariants are checked inline and across reopen.
TEST_F(EpochPublicationTest, ConcurrentFlushAndCompactionStress) {
  Options options = MakeTestOptions(/*oracle=*/false);
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path(), &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = GetEngine(db.get());
  ASSERT_NE(engine, nullptr);

  constexpr int kRoutes = 16;
  constexpr uint64_t kKeysPerRoute = 400;
  constexpr int kGenerations = 6;

  std::atomic<bool> stop{false};
  std::atomic<int> writer_gen{1};
  // Only fully completed generations are safe for the reader to expect.
  std::atomic<int> completed_gen{0};
  std::thread writer([&] {
    for (int gen = 1; gen <= kGenerations && !stop.load(); ++gen) {
      writer_gen.store(gen);
      for (int route = 0; route < kRoutes; ++route) {
        for (uint64_t i = 0; i < kKeysPerRoute; ++i) {
          if (!db->Put(WriteOptions(), RouteKey(route, i), ValueOf(i, gen))
                   .ok()) {
            stop.store(true);
            return;
          }
        }
      }
      completed_gen.store(gen);
    }
  });

  std::thread flusher([&] {
    for (int i = 0; i < 24 && !stop.load(); ++i) {
      FlushOptions fo;
      fo.wait = false;
      db->Flush(fo);
      std::this_thread::sleep_for(std::chrono::milliseconds(25));
    }
  });

  // Readers verify snapshot reads while writes and background compactions
  // proceed. A snapshot may be taken mid-generation, so every visible value
  // must be from a generation >= the last fully completed one and carry the
  // index of its key.
  std::thread reader([&] {
    for (int i = 0; i < 200 && !stop.load(); ++i) {
      const int gen = completed_gen.load();
      if (gen == 0) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        continue;
      }
      ReadOptions ro;
      ro.snapshot = db->GetSnapshot();
      for (int route = 0; route < kRoutes && !stop.load(); route += 5) {
        for (uint64_t k = 0; k < 10; ++k) {
          PinnableSlice value;
          Status s = db->Get(ro, db->DefaultColumnFamily(),
                             RouteKey(route, k * 7), &value);
          const std::string v = value.ToString();
          int seen_gen = 0;
          long long seen_idx = -1;
          if (s.ok() && v.size() > 1 && v[0] == 'v') {
            std::sscanf(v.c_str(), "v%d_%lld", &seen_gen, &seen_idx);
          }
          if (!s.ok() || seen_gen < gen || seen_idx != (long long)(k * 7)) {
            std::fprintf(stderr,
                         "READER FAIL route=%d key_idx=%lld status=%s "
                         "value=%s want_gen>=%d\n",
                         route, (long long)(k * 7), s.ToString().c_str(),
                         v.c_str(), gen);
            stop.store(true);
          }
        }
      }
      db->ReleaseSnapshot(ro.snapshot);
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
  });

  writer.join();
  flusher.join();
  reader.join();
  ASSERT_FALSE(stop.load());

  // Wait for the last flushes and let the engine drain.
  FlushAndWait(db.get());
  ASSERT_OK(engine->WaitForCompactionDrain(300000));

  // Final expected state: the last generation everywhere.
  std::map<std::string, std::string> final_expected;
  for (int route = 0; route < kRoutes; ++route) {
    for (uint64_t i = 0; i < kKeysPerRoute; ++i) {
      final_expected.emplace(RouteKey(route, i), ValueOf(i, kGenerations));
    }
  }
  auto result = CheckAllValues(db.get(), final_expected);
  EXPECT_TRUE(result) << result.message();
  auto inv = CheckPublicationInvariants(db.get());
  EXPECT_TRUE(inv) << inv.message();

  // Reopen: the manifest replay must reproduce the same readable state.
  ASSERT_OK(db->Close());
  db.reset();
  ASSERT_OK(DB::Open(options, path(), &raw));
  db.reset(raw);
  ASSERT_OK(GetEngine(db.get())->WaitForCompactionDrain(300000));
  result = CheckAllValues(db.get(), final_expected);
  EXPECT_TRUE(result) << result.message();
  inv = CheckPublicationInvariants(db.get());
  EXPECT_TRUE(inv) << inv.message();
  ASSERT_OK(db->Close());
}

}  // namespace

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
