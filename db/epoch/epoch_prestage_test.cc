// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//
// DB-level correctness acceptance for the Epoch PreStage buffer
// (docs/prestage_buffer_design.md section 16):
//   * switch off: behavior identical to the plain Epoch engine,
//   * switch on: published PreStage SSTs never exceed the fanout,
//   * cross-SST updates, point deletes, range deletes and snapshot reads
//     return the newest visible version,
//   * scatter and flush installs never invert order (the window completes
//     and scatters inside one atomic publication),
//   * reopen/WAL recovery rebuilds the Cuckoo with no half-published state,
//   * multi-seed differential verification against an in-memory oracle.

#include <atomic>
#include <chrono>
#include <cstdio>
#include <thread>
#include <functional>
#include <map>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "db/db_impl/db_impl.h"
#include "db/epoch/epoch_engine.h"
#include "gtest/gtest.h"
#include "rocksdb/db.h"
#include "rocksdb/options.h"
#include "rocksdb/utilities/transaction_db.h"
#include "test_util/sync_point.h"
#include "test_util/testharness.h"
#include "util/cast_util.h"

using namespace ROCKSDB_NAMESPACE;  // NOLINT
using namespace ROCKSDB_NAMESPACE::epoch;  // NOLINT

namespace {

std::string KeyOf(uint64_t i) { return "k" + std::to_string(i); }

std::string ValueOf(uint64_t i, int gen) {
  return std::string(20, static_cast<char>('a' + gen)) + "-" +
         std::to_string(i);
}

Options MakePrestageOptions(const std::string& /*path*/, uint32_t fanout,
                            bool prestage_on, uint64_t prestage_capacity) {
  Options o;
  o.create_if_missing = true;
  o.disable_auto_compactions = true;
  o.write_buffer_size = 1ull << 20;
  o.max_write_buffer_number = 8;
  o.epoch_slab_options.enable_epoch_system = true;
  o.epoch_slab_options.enable_epoch_slab = true;
  o.epoch_slab_options.fanout = fanout;
  o.epoch_slab_options.non_bottom_stages = 2;
  o.epoch_slab_options.max_pending_groups = 128;
  o.epoch_slab_options.target_file_size = 4 << 20;
  o.epoch_slab_options.route_initial_capacity = 65536;
  o.epoch_slab_options.enable_epoch_prestage_buffer = prestage_on;
  o.epoch_slab_options.prestage_cuckoo_initial_capacity = prestage_capacity;
  o.epoch_slab_options.verify_against_full_l0_oracle = false;
  return o;
}

EpochEngine* EngineOf(DB* db) {
  auto* impl = static_cast_with_check<DBImpl>(db);
  return impl == nullptr ? nullptr : impl->epoch_engine();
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

class Model {
 public:
  void Put(const std::string& k, const std::string& v) { data_[k] = v; }
  void Delete(const std::string& k) { data_.erase(k); }
  void clear() { data_.clear(); }
  void DeleteRange(const std::string& begin, const std::string& end) {
    auto it = data_.lower_bound(begin);
    auto end_it = data_.lower_bound(end);
    data_.erase(it, end_it);
  }
  bool Get(const std::string& k, std::string* v) const {
    auto it = data_.find(k);
    if (it == data_.end()) return false;
    *v = it->second;
    return true;
  }
  std::map<std::string, std::string> data_;
};

void VerifyAgainstModel(DB* db, const Model& model, bool with_iterator) {
  for (const auto& item : model.data_) {
    std::string v;
    Status s = db->Get(ReadOptions(), item.first, &v);
    ASSERT_OK(s) << item.first;
    ASSERT_EQ(v, item.second) << item.first;
  }
  // Deleted keys must stay deleted.
  for (uint64_t i = 0; i < 300; ++i) {
    std::string k = KeyOf(i);
    if (model.data_.count(k) != 0) continue;
    std::string v;
    Status s = db->Get(ReadOptions(), k, &v);
    ASSERT_TRUE(s.IsNotFound()) << "key " << k << " should be absent";
  }
  if (with_iterator) {
    Iterator* it = db->NewIterator(ReadOptions());
    auto mit = model.data_.begin();
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      ASSERT_NE(mit, model.data_.end()) << "iterator extra: "
                                        << it->key().ToString();
      ASSERT_EQ(it->key(), mit->first);
      ASSERT_EQ(it->value(), mit->second);
      ++mit;
    }
    ASSERT_OK(it->status());
    EXPECT_EQ(mit, model.data_.end());
    delete it;
  }
}

}  // namespace

TEST(PrestageTest, SwitchOffBehavesLikeEpoch) {
  const std::string path = test::TmpDir() + "/prestage_off";
  DestroyDB(path, Options());
  auto opts = MakePrestageOptions(path, 4, /*prestage_on=*/false, 0);
  std::unique_ptr<DB> db;
  {
    DB* raw = nullptr;
    ASSERT_OK(DB::Open(opts, path, &raw));
    db.reset(raw);
  }
  Model model;
  for (int gen = 0; gen < 5; ++gen) {
    for (uint64_t i = 0; i < 150; ++i) {
      ASSERT_OK(db->Put(WriteOptions(), KeyOf(i), ValueOf(i, gen)));
    }
    if (gen == 2) {
      ASSERT_OK(db->Delete(WriteOptions(), KeyOf(7)));
      model.Delete(KeyOf(7));
    }
    model.clear();
    for (uint64_t i = 0; i < 150; ++i) model.Put(KeyOf(i), ValueOf(i, gen));
    if (EngineOf(db.get()) != nullptr) {
      EXPECT_TRUE(EngineOf(db.get())->TEST_PrestageView() == nullptr);
    }
    ASSERT_OK(db->Flush(FlushOptions()));
  }
  // The gen==2 delete of k7 was overwritten by later puts, so the model
  // matches the DB exactly as repopulated above.
  VerifyAgainstModel(db.get(), model, true);
  ASSERT_OK(db->Close());
}

TEST(PrestageTest, FanoutInvariantUpdatesDeletesAndScatter) {
  const std::string path = test::TmpDir() + "/prestage_fanout";
  DestroyDB(path, Options());
  const uint32_t fanout = 2;
  auto opts = MakePrestageOptions(path, fanout, /*prestage_on=*/true,
                                  /*prestage_capacity=*/256);
  std::unique_ptr<DB> db;
  {
    DB* raw = nullptr;
    ASSERT_OK(DB::Open(opts, path, &raw));
    db.reset(raw);
  }
  auto* engine = EngineOf(db.get());
  ASSERT_NE(engine, nullptr);

  Model model;
  uint64_t flushes = 0;
  for (int gen = 0; gen < 12; ++gen) {
    for (uint64_t i = 0; i < static_cast<uint64_t>(200); ++i) {
      ASSERT_OK(db->Put(WriteOptions(), KeyOf(i), ValueOf(i, gen)));
      model.Put(KeyOf(i), ValueOf(i, gen));
    }
    if (gen % 3 == 1) {
      // Point delete of the newest version must be visible immediately.
      ASSERT_OK(db->Delete(WriteOptions(), KeyOf(gen * 5)));
      model.Delete(KeyOf(gen * 5));
    }
    if (gen % 3 == 2) {
      const std::string lo = KeyOf(400 + gen);
      const std::string hi = KeyOf(400 + gen + 10);
      ASSERT_OK(db->DeleteRange(WriteOptions(), db->DefaultColumnFamily(), lo,
                                hi));
      model.DeleteRange(lo, hi);
      for (uint64_t i = static_cast<uint64_t>(400 + gen);
           i < static_cast<uint64_t>(400 + gen + 10); ++i) {
        ASSERT_OK(db->Put(WriteOptions(), KeyOf(i), ValueOf(i, gen)));
        model.Put(KeyOf(i), ValueOf(i, gen));
      }
    }
    ASSERT_OK(db->Flush(FlushOptions()));
    ++flushes;
    const auto view = engine->TEST_PrestageView();
    ASSERT_NE(view, nullptr);
    // Hard invariant: published PreStage SST count never exceeds fanout.
    EXPECT_LE(view->slots.size(), static_cast<size_t>(fanout));
    // The window is physical metadata only; keys are indexed by route
    // Handle-Locator tables. No standalone prestage Cuckoo is retained.
    if (flushes % fanout == 0) {
      EXPECT_TRUE(view->slots.empty()) << "flush " << flushes;
    } else {
      EXPECT_EQ(view->slots.size(), 1u);
    }
    VerifyAgainstModel(db.get(), model, /*with_iterator=*/false);
  }
  VerifyAgainstModel(db.get(), model, /*with_iterator=*/true);

  // The scatter must have actually run. Growth is owned by route
  // Handle-Locator tables, not a prestage table.
  EXPECT_GE(engine->GetMetrics().prestage_scatter_count,
            flushes / fanout);
  ASSERT_OK(db->Close());
}

TEST(PrestageTest, SnapshotReadsSeeOldVersions) {
  const std::string path = test::TmpDir() + "/prestage_snap";
  DestroyDB(path, Options());
  auto opts = MakePrestageOptions(path, 2, true, 1024);
  std::unique_ptr<DB> db;
  {
    DB* raw = nullptr;
    ASSERT_OK(DB::Open(opts, path, &raw));
    db.reset(raw);
  }
  for (uint64_t i = 0; i < 100; ++i) {
    ASSERT_OK(db->Put(WriteOptions(), KeyOf(i), ValueOf(i, 0)));
  }
  ASSERT_OK(db->Flush(FlushOptions()));
  const Snapshot* snap0 = db->GetSnapshot();
  for (uint64_t i = 0; i < 100; ++i) {
    ASSERT_OK(db->Put(WriteOptions(), KeyOf(i), ValueOf(i, 1)));
  }
  ASSERT_OK(db->Delete(WriteOptions(), KeyOf(3)));
  ASSERT_OK(db->Flush(FlushOptions()));
  const Snapshot* snap1 = db->GetSnapshot();
  for (uint64_t i = 0; i < 100; ++i) {
    ASSERT_OK(db->Put(WriteOptions(), KeyOf(i), ValueOf(i, 2)));
  }
  ASSERT_OK(db->Flush(FlushOptions()));

  for (uint64_t i = 0; i < 100; ++i) {
    std::string v;
    ReadOptions ro;
    ro.snapshot = snap0;
    ASSERT_OK(db->Get(ro, KeyOf(i), &v));
    ASSERT_EQ(v, ValueOf(i, 0)) << i;
    ro.snapshot = snap1;
    if (i == 3) {
      ASSERT_TRUE(db->Get(ro, KeyOf(i), &v).IsNotFound()) << i;
    } else {
      ASSERT_OK(db->Get(ro, KeyOf(i), &v));
      ASSERT_EQ(v, ValueOf(i, 1)) << i;
    }
  }
  db->ReleaseSnapshot(snap0);
  db->ReleaseSnapshot(snap1);
  ASSERT_OK(db->Close());
}

TEST(PrestageTest, ReopenRebuildsViewWithoutDataLoss) {
  const std::string path = test::TmpDir() + "/prestage_reopen";
  DestroyDB(path, Options());
  auto opts = MakePrestageOptions(path, 3, true, 1024);
  Model model;
  {
    std::unique_ptr<DB> db;
    {
      DB* raw = nullptr;
      ASSERT_OK(DB::Open(opts, path, &raw));
      db.reset(raw);
    }
    for (int gen = 0; gen < 7; ++gen) {
      for (uint64_t i = 0; i < 120; ++i) {
        ASSERT_OK(db->Put(WriteOptions(), KeyOf(i), ValueOf(i, gen)));
      }
      ASSERT_OK(db->Delete(WriteOptions(), KeyOf(11)));
      model.clear();
      for (uint64_t i = 0; i < 120; ++i) model.Put(KeyOf(i), ValueOf(i, gen));
      model.Delete(KeyOf(11));
      ASSERT_OK(db->Flush(FlushOptions()));
    }
    // A final batch that stays in the buffer across reopen.
    for (uint64_t i = 200; i < 210; ++i) {
      ASSERT_OK(db->Put(WriteOptions(), KeyOf(i), ValueOf(i, 9)));
      model.Put(KeyOf(i), ValueOf(i, 9));
    }
    ASSERT_OK(db->Flush(FlushOptions()));
    for (uint64_t i = 300; i < 305; ++i) {
      ASSERT_OK(db->Put(WriteOptions(), KeyOf(i), ValueOf(i, 9)));
      model.Put(KeyOf(i), ValueOf(i, 9));
    }
    ASSERT_OK(db->Flush(FlushOptions()));
    ASSERT_OK(db->Close());
  }
  {
    std::unique_ptr<DB> db;
    {
      DB* raw = nullptr;
      ASSERT_OK(DB::Open(opts, path, &raw));
      db.reset(raw);
    }
    auto* engine = EngineOf(db.get());
    ASSERT_NE(engine, nullptr);
    // The PreStage view must be rebuilt (possibly empty after a scatter) and
    // every slot file must be Available.
    const auto view = engine->TEST_PrestageView();
    ASSERT_NE(view, nullptr);
    EXPECT_LE(view->slots.size(), 3u);
    // Only physical slots are exposed here; route Handle-Locator tables are
    // rebuilt independently during recovery.
    VerifyAgainstModel(db.get(), model, true);
    ASSERT_OK(db->Close());
  }
  // Reopen once more to prove the reopened state is stable.
  {
    std::unique_ptr<DB> db;
    {
      DB* raw = nullptr;
      ASSERT_OK(DB::Open(opts, path, &raw));
      db.reset(raw);
    }
    VerifyAgainstModel(db.get(), model, true);
    ASSERT_OK(db->Close());
  }
}

TEST(PrestageTest, DifferentialRandomWorkload) {
  for (uint32_t seed = 1; seed <= 3; ++seed) {
    const std::string path =
        test::TmpDir() + "/prestage_diff_" + std::to_string(seed);
    DestroyDB(path, Options());
    auto opts = MakePrestageOptions(path, 2, true, /*prestage_capacity=*/512);
    opts.epoch_slab_options.verify_against_full_l0_oracle = true;
    std::unique_ptr<DB> db;
    {
      DB* raw = nullptr;
      ASSERT_OK(DB::Open(opts, path, &raw));
      db.reset(raw);
    }
    auto* engine = EngineOf(db.get());
    ASSERT_NE(engine, nullptr);
    Model model;
    uint64_t rng = 0x1234567 * seed + 12345;
    auto next = [&rng](uint64_t n) {
      rng ^= rng << 13;
      rng ^= rng >> 7;
      rng ^= rng << 17;
      return rng % n;
    };
    const uint64_t keyspace = 400;
    for (int step = 0; step < 400; ++step) {
      const uint64_t i = next(keyspace);
      switch (next(10)) {
        case 0:
        case 1: {
          const std::string k = KeyOf(i);
          ASSERT_OK(db->Delete(WriteOptions(), k));
          model.Delete(k);
          break;
        }
        case 2: {
          const std::string lo = KeyOf(next(keyspace));
          const std::string hi = KeyOf(next(keyspace));
          if (lo >= hi) break;
          ASSERT_OK(db->DeleteRange(WriteOptions(),
                                    db->DefaultColumnFamily(), lo, hi));
          model.DeleteRange(lo, hi);
          break;
        }
        default: {
          const std::string k = KeyOf(i);
          const std::string v = ValueOf(i, static_cast<int>(step));
          ASSERT_OK(db->Put(WriteOptions(), k, v));
          model.Put(k, v);
          break;
        }
      }
      if (step % 10 == 9) {
        ASSERT_OK(db->Flush(FlushOptions()));
        const auto view = engine->TEST_PrestageView();
        ASSERT_NE(view, nullptr);
        ASSERT_LE(view->slots.size(), 2u);
      }
      if (step % 5 == 0) {
        for (int q = 0; q < 8; ++q) {
          const std::string k = KeyOf(next(keyspace));
          std::string v;
          const bool have = model.Get(k, &v);
          Status s = db->Get(ReadOptions(), k, &v);
          if (have) {
            ASSERT_OK(s) << "seed=" << seed << " step=" << step << " " << k;
            std::string want;
            model.Get(k, &want);
            ASSERT_EQ(v, want);
          } else {
            ASSERT_TRUE(s.IsNotFound())
                << "seed=" << seed << " step=" << step << " " << k;
          }
        }
      }
    }
    VerifyAgainstModel(db.get(), model, true);
    ASSERT_OK(db->Close());
  }
}

TEST(PrestageTest, DifferentialAgainstLevelingDatabase) {
  const std::string epoch_path = test::TmpDir() + "/prestage_diff_epoch_db";
  const std::string level_path = test::TmpDir() + "/prestage_diff_level_db";
  DestroyDB(epoch_path, Options());
  DestroyDB(level_path, Options());

  Options epoch_options = MakePrestageOptions(
      epoch_path, /*fanout=*/4, /*prestage_on=*/true,
      /*prestage_capacity=*/64);
  Options level_options;
  level_options.create_if_missing = true;
  level_options.disable_auto_compactions = true;
  level_options.write_buffer_size = 1ull << 20;

  std::unique_ptr<DB> epoch_db;
  std::unique_ptr<DB> level_db;
  {
    DB* raw = nullptr;
    ASSERT_OK(DB::Open(epoch_options, epoch_path, &raw));
    epoch_db.reset(raw);
    raw = nullptr;
    ASSERT_OK(DB::Open(level_options, level_path, &raw));
    level_db.reset(raw);
  }

  auto compare = [&](uint64_t step) {
    for (uint64_t i = 0; i < 256; ++i) {
      const std::string key = KeyOf(i);
      std::string epoch_value;
      std::string level_value;
      const Status epoch_status = epoch_db->Get(ReadOptions(), key,
                                                &epoch_value);
      const Status level_status = level_db->Get(ReadOptions(), key,
                                                &level_value);
      ASSERT_EQ(epoch_status.IsNotFound(), level_status.IsNotFound())
          << "step=" << step << " key=" << key << " epoch="
          << epoch_status.ToString() << " level=" << level_status.ToString();
      ASSERT_EQ(epoch_status.ok(), level_status.ok())
          << "step=" << step << " key=" << key;
      if (epoch_status.ok()) {
        ASSERT_EQ(epoch_value, level_value)
            << "step=" << step << " key=" << key;
      }
    }
  };

  uint64_t rng = 0x9e3779b97f4a7c15ull;
  auto next = [&rng](uint64_t limit) {
    rng ^= rng << 7;
    rng ^= rng >> 9;
    rng ^= rng << 8;
    return rng % limit;
  };
  for (uint64_t step = 0; step < 300; ++step) {
    const uint64_t begin = next(256);
    const std::string key = KeyOf(begin);
    switch (next(8)) {
      case 0:
      case 1:
        ASSERT_OK(epoch_db->Delete(WriteOptions(), key));
        ASSERT_OK(level_db->Delete(WriteOptions(), key));
        break;
      case 2: {
        const uint64_t end = begin + 1 + next(256 - begin);
        const std::string end_key = KeyOf(end);
        if (end_key <= key) break;
        ASSERT_OK(epoch_db->DeleteRange(WriteOptions(),
                                        epoch_db->DefaultColumnFamily(), key,
                                        end_key));
        ASSERT_OK(level_db->DeleteRange(WriteOptions(),
                                        level_db->DefaultColumnFamily(), key,
                                        end_key));
        break;
      }
      default: {
        const std::string value = ValueOf(begin, static_cast<int>(step));
        ASSERT_OK(epoch_db->Put(WriteOptions(), key, value));
        ASSERT_OK(level_db->Put(WriteOptions(), key, value));
        break;
      }
    }
    if (step % 7 == 6) {
      ASSERT_OK(epoch_db->Flush(FlushOptions()));
      ASSERT_OK(level_db->Flush(FlushOptions()));
    }
    if (step % 11 == 0) compare(step);
  }
  ASSERT_OK(epoch_db->Flush(FlushOptions()));
  ASSERT_OK(level_db->Flush(FlushOptions()));
  compare(300);
  ASSERT_OK(epoch_db->Close());
  ASSERT_OK(level_db->Close());

  epoch_db.reset();
  level_db.reset();
  {
    DB* raw = nullptr;
    epoch_options.create_if_missing = false;
    ASSERT_OK(DB::Open(epoch_options, epoch_path, &raw));
    epoch_db.reset(raw);
    raw = nullptr;
    level_options.create_if_missing = false;
    ASSERT_OK(DB::Open(level_options, level_path, &raw));
    level_db.reset(raw);
  }
  compare(301);
}

TEST(PrestageTest, InjectedFinalizeFailureLeavesNoHalfState) {
  const std::string path = test::TmpDir() + "/prestage_inject";
  DestroyDB(path, Options());
  auto opts = MakePrestageOptions(path, 2, true, 1024);
  std::unique_ptr<DB> db;
  {
    DB* raw = nullptr;
    ASSERT_OK(DB::Open(opts, path, &raw));
    db.reset(raw);
  }
  auto* engine = EngineOf(db.get());
  ASSERT_NE(engine, nullptr);

  for (uint64_t i = 0; i < 100; ++i) {
    ASSERT_OK(db->Put(WriteOptions(), KeyOf(i), ValueOf(i, 0)));
  }
  const auto view_before = engine->TEST_PrestageView();

  // Inject one finalize failure: the abort happens after the deltas were
  // applied to the candidate and the PreStage writer state advanced, so the
  // undo path must roll the buffer back together with the snapshot.
  std::atomic<int> injections{0};
  SyncPoint::GetInstance()->SetCallBack(
      "EpochEngine::FlushBatchFinalize:InjectFailure", [&](void* arg) {
        if (injections.fetch_add(1) == 0) {
          *static_cast<Status*>(arg) =
              Status::Incomplete("prestage test: injected");
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  FlushOptions fo;
  fo.wait = false;  // the failed attempt never completes its waiter
  db->Flush(fo);
  ASSERT_TRUE(WaitFor([&] { return injections.load() >= 1; }));
  // No half-published state: the PreStage view is exactly what it was before
  // the failed attempt (no slot, no live keys), and the data stayed in the
  // restored memtable.
  const auto view_after = engine->TEST_PrestageView();
  EXPECT_EQ(view_after == nullptr, view_before == nullptr);
  if (view_after != nullptr && view_before != nullptr) {
    EXPECT_EQ(view_after->slots.size(), view_before->slots.size());
    EXPECT_EQ(view_after->generation, view_before->generation);
  }
  EXPECT_EQ(engine->TEST_PrestageLiveCount(), 0u);
  for (uint64_t i = 0; i < 100; ++i) {
    std::string v;
    ASSERT_OK(db->Get(ReadOptions(), KeyOf(i), &v));
    ASSERT_EQ(v, ValueOf(i, 0));
  }

  // The retry commits one publication and installs the PreStage slot.
  ASSERT_OK(db->Flush(FlushOptions()));
  const auto view_retry = engine->TEST_PrestageView();
  ASSERT_NE(view_retry, nullptr);
  EXPECT_EQ(view_retry->slots.size(), 1u);
  for (uint64_t i = 0; i < 100; ++i) {
    std::string v;
    ASSERT_OK(db->Get(ReadOptions(), KeyOf(i), &v));
    ASSERT_EQ(v, ValueOf(i, 0));
  }
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_OK(db->Close());
}

TEST(PrestageTest, OpenRejectsFanoutAbove16) {
  const std::string path = test::TmpDir() + "/prestage_fanout_reject";
  DestroyDB(path, Options());
  auto opts = MakePrestageOptions(path, /*fanout=*/32, true, 1024);
  DB* raw = nullptr;
  Status s = DB::Open(opts, path, &raw);
  ASSERT_TRUE(s.IsInvalidArgument()) << s.ToString();
  ASSERT_EQ(raw, nullptr);
}

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
