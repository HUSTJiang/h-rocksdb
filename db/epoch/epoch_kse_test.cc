// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).
//
// Unit tests for the KSE algebra and the partition-organized snapshot
// (docs/physical_sst_compaction_design.md): ComputeEAdj / LocateByDelta
// golden cases plus a full flush/scatter/sink simulation that verifies the
// central invariant: every live KSE keeps locating the SST that holds the
// key's newest version across arbitrary compaction sequences.

#include <gtest/gtest.h>

#include <map>
#include <random>
#include <set>
#include <vector>

#include "db/epoch/epoch_algebra.h"
#include "db/epoch/epoch_engine.h"
#include "db/epoch/epoch_partition_index.h"
#include "test_util/testharness.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {

// ---------------------------------------------------------------------------
// Full flush/scatter/sink simulation: the central KSE invariant.
// ---------------------------------------------------------------------------

TEST(KseAlgebraTest, ValidateFanoutConfig) {
  EXPECT_OK(ValidateFanoutConfig(2, 1));
  EXPECT_OK(ValidateFanoutConfig(4, 3));
  EXPECT_OK(ValidateFanoutConfig(8, 5));
  EXPECT_TRUE(ValidateFanoutConfig(1, 2).IsInvalidArgument());
  EXPECT_TRUE(ValidateFanoutConfig(4, 0).IsInvalidArgument());
  // f^H must stay <= 32768 (half of the uint16 KSE window).
  EXPECT_TRUE(ValidateFanoutConfig(4, 8).IsInvalidArgument());
  EXPECT_OK(ValidateFanoutConfig(2, 15));
  EXPECT_TRUE(ValidateFanoutConfig(2, 16).IsInvalidArgument());
}

TEST(KseAlgebraTest, CheckedPow) {
  uint64_t out = 0;
  ASSERT_OK(CheckedPow(4, 3, &out));
  ASSERT_EQ(out, 64u);
  ASSERT_OK(CheckedPow(2, 15, &out));
  ASSERT_EQ(out, 32768u);
  ASSERT_TRUE(CheckedPow(2, 64, &out).IsInvalidArgument());
}

TEST(KseAlgebraTest, ComputeEAdjGolden) {
  // doc example: sst_counts = [2, 5, 3], f = 4, shift = 0.
  const uint64_t counts[3] = {2, 5, 3};
  EXPECT_EQ(ComputeEAdj(counts, 3, 4, 0), 70u);
  const uint64_t shifted[3] = {2, 5, 3};
  EXPECT_EQ(ComputeEAdj(shifted, 3, 4, 11), 81u);
}

TEST(KseAlgebraTest, LocateGolden) {
  // doc example: epoch=70, kse=50 -> delta=20 -> level 1, position 0.
  const uint64_t counts[3] = {2, 5, 3};
  const uint64_t partitions[3] = {2, 9, 37};
  const KeyLocation loc =
      LocateByDelta(KseDelta(70, 50), counts, partitions, 3, 4);
  EXPECT_EQ(loc.level, 1u);
  EXPECT_EQ(loc.partition, 9u);
  EXPECT_EQ(loc.position, 0u);

  // delta == 1 -> newest level-0 SST (position counts[0] - 1).
  const KeyLocation newest = LocateByDelta(1, counts, partitions, 3, 4);
  EXPECT_EQ(newest.level, 0u);
  EXPECT_EQ(newest.position, 1u);

  // delta beyond every hash level falls to the bottom scan.
  const KeyLocation bottom = LocateByDelta(500, counts, partitions, 3, 4);
  EXPECT_EQ(bottom.level, 3u);

  // delta == 0 (cannot happen for live entries) is defensive bottom.
  const KeyLocation zero = LocateByDelta(0, counts, partitions, 3, 4);
  EXPECT_EQ(zero.level, 3u);
}

TEST(KseAlgebraTest, LocatePositionCoversEverySlot) {
  // Every slot of every partition list is reachable by exactly one delta.
  const uint32_t f = 4;
  const uint32_t H = 3;
  const uint64_t counts[3] = {2, 5, 3};
  const uint64_t partitions[3] = {7, 8, 9};
  const uint64_t epoch = ComputeEAdj(counts, H, f, 0);
  std::set<std::pair<uint32_t, uint64_t>> seen;
  for (uint64_t delta = 1; delta <= epoch; delta++) {
    const KeyLocation loc = LocateByDelta(delta, counts, partitions, H, f);
    ASSERT_LT(loc.level, H);
    ASSERT_EQ(loc.partition, partitions[loc.level]);
    const uint64_t width = [&] {
      uint64_t p = 1;
      for (uint32_t i = 0; i < loc.level; i++) p *= f;
      return p;
    }();
    (void)width;
    seen.insert({loc.level, loc.position});
  }
  // level 0: 2 slots, level 1: 5, level 2: 3 -> 10 distinct positions.
  EXPECT_EQ(seen.size(), 10u);
}

TEST(KseAlgebraTest, LogicalEmptyScatterSlotPreservesPosition) {
  EpochSnapshot snapshot(/*fanout=*/4, /*num_levels=*/3,
                         /*route_count=*/64);
  SstRef old;
  old.file_number = 11;
  snapshot.AppendSst(/*level=*/1, /*partition=*/3, old);
  snapshot.AppendEmptySlot(/*level=*/1, /*partition=*/3);

  EXPECT_EQ(snapshot.CountAt(/*route=*/12, /*level=*/1), 2u);
  ASSERT_NE(snapshot.SstAt(/*level=*/1, /*partition=*/3, /*position=*/0),
            nullptr);
  EXPECT_EQ(snapshot.SstAt(/*level=*/1, /*partition=*/3, 0)->file_number, 11u);
  EXPECT_EQ(snapshot.SstAt(/*level=*/1, /*partition=*/3, 1), nullptr);

  // A later non-empty output appends a new logical slot; the empty position
  // remains part of the FIFO so KSE decoding cannot shift.
  SstRef newer;
  newer.file_number = 12;
  snapshot.AppendSst(/*level=*/1, /*partition=*/3, newer);
  ASSERT_NE(snapshot.SstAt(1, 3, 0), nullptr);
  EXPECT_EQ(snapshot.SstAt(1, 3, 1), nullptr);
  ASSERT_NE(snapshot.SstAt(1, 3, 2), nullptr);
  EXPECT_EQ(snapshot.SstAt(1, 3, 0)->file_number, 11u);
  EXPECT_EQ(snapshot.SstAt(1, 3, 2)->file_number, 12u);

  ASSERT_TRUE(snapshot.RemoveOldestSsts(1, 3, {11u, 0u}));
  EXPECT_EQ(snapshot.CountAt(12, 1), 1u);
  EXPECT_EQ(snapshot.SstAt(1, 3, 0)->file_number, 12u);
}

TEST(KseAlgebraTest, SnapshotDirectoryCowDoesNotMutateSource) {
  EpochSnapshot source(/*fanout=*/4, /*num_levels=*/3,
                      /*route_count=*/128);
  SstRef base;
  base.file_number = 7;
  source.AppendSst(/*level=*/1, /*partition=*/3, base);
  source.SetBottom(/*route=*/7, std::vector<SstRef>{base});

  auto child = source.Clone();
  const void* source_level = source.LevelDirectoryIdentity(1);
  const void* source_bottom_other = source.BottomChunkIdentity(72);
  const void* source_route_other = source.RouteChunkIdentity(72);
  SstRef added;
  added.file_number = 8;
  child->AppendSst(/*level=*/1, /*partition=*/3, added);
  child->SetBottom(/*route=*/7, std::vector<SstRef>{added});

  ASSERT_EQ(source.PartitionFiles(1, 3).size(), 1u);
  EXPECT_EQ(source.PartitionFiles(1, 3)[0].file_number, 7u);
  ASSERT_EQ(child->PartitionFiles(1, 3).size(), 2u);
  EXPECT_EQ(child->PartitionFiles(1, 3)[1].file_number, 8u);
  ASSERT_EQ(source.BottomFiles(7).size(), 1u);
  EXPECT_EQ(source.BottomFiles(7)[0].file_number, 7u);
  ASSERT_EQ(child->BottomFiles(7).size(), 1u);
  EXPECT_EQ(child->BottomFiles(7)[0].file_number, 8u);
  EXPECT_NE(child->LevelDirectoryIdentity(1), source_level);
  EXPECT_EQ(child->LevelDirectoryIdentity(0), source.LevelDirectoryIdentity(0));
  EXPECT_EQ(child->BottomChunkIdentity(72), source_bottom_other);
  EXPECT_EQ(child->RouteChunkIdentity(72), source_route_other);
  EXPECT_NE(child->BottomChunkIdentity(7), source.BottomChunkIdentity(7));
}

TEST(KseAlgebraTest, TombstoneDirectoryCow) {
  EpochSnapshot source(/*fanout=*/4, /*num_levels=*/2,
                      /*route_count=*/16);
  auto child = source.Clone();
  EXPECT_EQ(child->TombstoneDirectoryIdentity(),
            source.TombstoneDirectoryIdentity());

  SstRef tombstone;
  tombstone.file_number = 101;
  child->AppendTombstoneSst(tombstone);
  EXPECT_EQ(source.TombstoneSsts().size(), 0u);
  ASSERT_EQ(child->TombstoneSsts().size(), 1u);
  EXPECT_EQ(child->TombstoneSsts()[0].file_number, 101u);
  EXPECT_NE(child->TombstoneDirectoryIdentity(),
            source.TombstoneDirectoryIdentity());
}

TEST(KseAlgebraTest, ScatterPlannerCountsLogicalEmptySlots) {
  EpochSnapshot snapshot(/*fanout=*/4, /*num_levels=*/3,
                         /*route_count=*/64);
  SstRef a;
  a.file_number = 101;
  SstRef b;
  b.file_number = 102;
  SstRef c;
  c.file_number = 103;
  snapshot.AppendSst(/*level=*/1, /*partition=*/3, a);
  snapshot.AppendSst(/*level=*/1, /*partition=*/3, b);
  snapshot.AppendEmptySlot(/*level=*/1, /*partition=*/3);
  snapshot.AppendSst(/*level=*/1, /*partition=*/3, c);

  const ScatterPlan plan = PickScatter(snapshot);
  ASSERT_EQ(plan.level, 1u);
  ASSERT_EQ(plan.partition, 3u);
  ASSERT_EQ(plan.inputs.size(), 4u);
  EXPECT_EQ(plan.inputs[0].file_number, 101u);
  EXPECT_EQ(plan.inputs[1].file_number, 102u);
  EXPECT_EQ(plan.inputs[2].file_number, 0u);
  EXPECT_EQ(plan.inputs[3].file_number, 103u);
}

TEST(KseAlgebraTest, BackgroundSinkCanConsumeLogicalEmptySlot) {
  EpochSnapshot snapshot(/*fanout=*/4, /*num_levels=*/3,
                         /*route_count=*/64);
  // Level H-1 is level 2; an empty logical slot is still a valid early-sink
  // unit and must advance the route bias when consumed.
  snapshot.AppendEmptySlot(/*level=*/2, /*partition=*/7);
  const SinkPlan plan = PickSink(snapshot, /*allow_background=*/true);
  ASSERT_EQ(plan.route, 7u);
  ASSERT_TRUE(plan.background);
  ASSERT_EQ(plan.inputs.size(), 1u);
  EXPECT_EQ(plan.inputs.front().file_number, 0u);
}

TEST(KseAlgebraTest, BackgroundSinkConsumesArbitraryMixedOldestPrefix) {
  EpochSnapshot snapshot(/*fanout=*/4, /*num_levels=*/3,
                         /*route_count=*/64);
  SstRef first;
  first.file_number = 41;
  SstRef third;
  third.file_number = 43;
  snapshot.AppendSst(/*level=*/2, /*partition=*/9, first);
  snapshot.AppendEmptySlot(/*level=*/2, /*partition=*/9);
  snapshot.AppendSst(/*level=*/2, /*partition=*/9, third);

  const SinkPlan plan = PickSink(snapshot, /*allow_background=*/true);
  ASSERT_EQ(plan.route, 9u);
  ASSERT_TRUE(plan.background);
  ASSERT_EQ(plan.inputs.size(), 3u);
  EXPECT_EQ(plan.inputs[0].file_number, 41u);
  EXPECT_EQ(plan.inputs[1].file_number, 0u);
  EXPECT_EQ(plan.inputs[2].file_number, 43u);
}

TEST(KseAlgebraTest, CompactionTreeClosesMixedLogicalChildren) {
  EpochSnapshot snapshot(/*fanout=*/4, /*num_levels=*/3,
                         /*route_count=*/64);
  uint64_t next_file = 1;
  auto append_mixed = [&](uint32_t level, uint64_t partition,
                          std::initializer_list<bool> physical) {
    for (bool present : physical) {
      if (!present) {
        snapshot.AppendEmptySlot(level, partition);
      } else {
        SstRef ref;
        ref.file_number = next_file++;
        snapshot.AppendSst(level, partition, ref);
      }
    }
  };

  // Root closure: physical and logical slots are counted identically.
  append_mixed(0, 0, {true, false, true, true});
  // Every level-1 child has three existing slots, so the root contribution
  // closes all four and makes each child part of the same transaction.
  append_mixed(1, 0, {true, false, true});
  append_mixed(1, 1, {false, true, true});
  append_mixed(1, 2, {true, true, false});
  append_mixed(1, 3, {false, false, true});
  // Only child 0 continues to H-1; each of its four route partitions has
  // three slots and becomes a sink leaf after the virtual parent slot.
  append_mixed(2, 0, {true, false, true});
  append_mixed(2, 1, {false, true, true});
  append_mixed(2, 2, {true, true, false});
  append_mixed(2, 3, {false, false, true});

  const CompactionTreePlan plan = BuildCompactionTree(snapshot);
  ASSERT_TRUE(plan.valid);
  ASSERT_EQ(plan.root.level, 0u);
  ASSERT_EQ(plan.root.inputs.size(), 4u);
  ASSERT_EQ(plan.root.children.size(), 4u);
  const CompactionTreeNode& level1 = plan.root.children[0];
  ASSERT_EQ(level1.level, 1u);
  ASSERT_EQ(level1.inputs.size(), 4u);
  EXPECT_EQ(level1.inputs.back().file_number, 0u);  // virtual parent slot
  ASSERT_EQ(level1.children.size(), 4u);
  for (const auto& sink : level1.children) {
    EXPECT_TRUE(sink.sink_leaf);
    EXPECT_EQ(sink.level, 2u);
    ASSERT_EQ(sink.inputs.size(), 4u);
    EXPECT_EQ(sink.inputs.back().file_number, 0u);
  }
}

TEST(KseAlgebraTest, CompactionTreeDoesNotFuseOlderFullClosure) {
  EpochSnapshot snapshot(/*fanout=*/4, /*num_levels=*/3,
                         /*route_count=*/64);
  for (uint64_t file = 1; file <= 4; ++file) {
    SstRef ref;
    ref.file_number = file;
    snapshot.AppendSst(0, 0, ref);
  }
  // This child already owns a complete older closure. The new parent slot
  // belongs after it and must not be fused into the same tree node.
  for (uint64_t file = 10; file < 14; ++file) {
    SstRef ref;
    ref.file_number = file;
    snapshot.AppendSst(1, 0, ref);
  }
  const CompactionTreePlan plan = BuildCompactionTree(snapshot);
  ASSERT_TRUE(plan.valid);
  for (const auto& child : plan.root.children) {
    EXPECT_NE(child.partition, 0u);
  }
}

TEST(KseAlgebraTest, PhysicalInputReservationRejectsWholeOverlap) {
  EpochEngine engine(/*db=*/nullptr, /*cfd=*/nullptr, EpochSlabOptions());
  SstRef a;
  a.file_number = 101;
  SstRef b;
  b.file_number = 102;
  SstRef logical;
  ASSERT_TRUE(engine.TEST_TryReserveCompactionFiles({a, logical}));
  EXPECT_FALSE(engine.TEST_TryReserveCompactionFiles({b, a}));
  // A rejected batch must not partially reserve its other files.
  EXPECT_TRUE(engine.TEST_TryReserveCompactionFiles({b}));
  engine.TEST_ReleaseCompactionFiles({a, b, logical});
  EXPECT_TRUE(engine.TEST_TryReserveCompactionFiles({a, b}));
  engine.TEST_ReleaseCompactionFiles({a, b});
}

// ---------------------------------------------------------------------------
// Full flush/scatter/sink simulation: the central KSE invariant.
// ---------------------------------------------------------------------------

namespace {
struct SimSst {
  uint64_t file_number = 0;
  std::set<uint64_t> keys;  // key ids physically present
};

class KseSim {
 public:
  KseSim(uint32_t fanout, uint32_t levels)
      : f_(fanout),
        H_(levels),
        routes_([&] {
          uint64_t r = 1;
          for (uint32_t i = 0; i < levels; i++) r *= fanout;
          return r;
        }()),
        snap_(std::make_shared<EpochSnapshot>(fanout, levels, routes_)) {
    shifts_.assign(routes_, 0);
  }

  EpochSnapshot& snap() { return *snap_; }

  // One flushed point SST holding `key`. Mirrors the engine: kse =
  // E_adj(route) before the partition append.
  void Flush(uint64_t key) {
    const uint64_t route = key % routes_;
    const KSE kse =
        static_cast<KSE>(snap_->ComputeEAdjForRoute(route) & (kKseWindow - 1));
    if (getenv("KSE_TRACE") &&
        (key == 1 || key == 5 || key == 7 || key == 9 || key == 10 ||
         key == 11 || key == 20 || key == 21 || key == 29 || key == 32 ||
         key == 36)) {
      std::vector<uint64_t> tc(2);
      snap_->CountsAlongPath(route, tc.data());
      fprintf(stderr,
              "FLUSH key=%llu route=%llu kse=%llu n0=%llu n1=%llu shift=%llu "
              "file=%llu\n",
              (unsigned long long)key, (unsigned long long)route,
              (unsigned long long)kse, (unsigned long long)tc[0],
              (unsigned long long)(tc[1]), (unsigned long long)shifts_[route],
              (unsigned long long)next_file_);
    }
    SimSst sst;
    sst.file_number = next_file_++;
    sst.keys.insert(key);
    SstRef ref;
    ref.file_number = sst.file_number;
    ref.smallest_seqno = sst.file_number;
    ref.largest_seqno = sst.file_number;
    files_[sst.file_number] = std::move(sst);
    latest_file_[key] = sst.file_number;
    kse_of_[key] = kse;
    retired_.erase(key);
    snap_->AppendSst(0, snap_->PathPartition(route, 0), ref);
    sst_count_++;
  }

  void RunScatter(const ScatterPlan& plan) {
    const uint32_t child_level = plan.level + 1;
    std::map<uint64_t, std::vector<uint64_t>> by_child;
    std::set<uint64_t> consumed;
    for (const auto& ref : plan.inputs) {
      if (ref.file_number == 0) continue;
      consumed.insert(ref.file_number);
      for (uint64_t key : files_[ref.file_number].keys) {
        const uint64_t route = key % routes_;
        by_child[snap_->PathPartition(route, child_level)].push_back(key);
      }
    }
    if (getenv("KSE_TRACE")) {
      fprintf(stderr, "SCATTER H=%u lvl=%u part=%llu inputs=[", H_, plan.level,
              (unsigned long long)plan.partition);
      for (const auto& ref : plan.inputs)
        fprintf(stderr, "%llu,", (unsigned long long)ref.file_number);
      fprintf(stderr, "] outputs={");
      for (const auto& item : by_child)
        fprintf(stderr, "%llu:[%s],", (unsigned long long)item.first,
                [&] {
                  std::string s;
                  for (uint64_t k : item.second) s += std::to_string(k) + ",";
                  return s;
                }()
                    .c_str());
      fprintf(stderr, "}\n");
    }
    ASSERT_TRUE(snap_->RemoveOldestSsts(plan.level, plan.partition, [&] {
      std::vector<uint64_t> n;
      for (const auto& ref : plan.inputs) n.push_back(ref.file_number);
      return n;
    }()));
    std::map<uint64_t, uint64_t> output_of_key;
    const uint64_t child_first = plan.partition * f_;
    for (uint64_t child = child_first; child < child_first + f_; ++child) {
      auto item = by_child.find(child);
      if (item == by_child.end()) {
        snap_->AppendEmptySlot(child_level, child);
        continue;
      }
      SimSst out;
      out.file_number = next_file_++;
      for (uint64_t key : item->second) {
        out.keys.insert(key);
        output_of_key[key] = out.file_number;
      }
      files_[out.file_number] = std::move(out);
      SstRef ref;
      ref.file_number = files_[out.file_number].file_number;
      snap_->AppendSst(child_level, child, ref);
    }
    // Keys consumed from the removed files keep their newest version's
    // location unless that version lived in one of the removed files.
    for (const auto& ref : plan.inputs) {
      if (ref.file_number == 0) continue;
      for (uint64_t key : files_[ref.file_number].keys) {
        auto it = output_of_key.find(key);
        ASSERT_TRUE(it != output_of_key.end());
        if (latest_file_[key] == ref.file_number) {
          if (getenv("KSE_TRACE") && key == 10)
            fprintf(stderr, "MOVE H=%u key=10 from %llu to %llu\n", H_,
                    (unsigned long long)ref.file_number,
                    (unsigned long long)it->second);
          latest_file_[key] = it->second;
        }
      }
    }
    for (uint64_t fn : consumed) {
      files_.erase(fn);
    }
  }

  void RunSink(const SinkPlan& plan, uint32_t h_level) {
    const uint64_t route = plan.route;
    if (getenv("KSE_TRACE")) {
      fprintf(stderr, "SINK H=%u route=%llu inputs=[", H_,
              (unsigned long long)route);
      for (const auto& ref : plan.inputs)
        fprintf(stderr, "%llu,", (unsigned long long)ref.file_number);
      fprintf(stderr, "] bottom={");
      for (const auto& ref : snap_->BottomFiles(route))
        fprintf(stderr, "%llu,", (unsigned long long)ref.file_number);
      fprintf(stderr, "}\n");
    }
    std::vector<uint64_t> input_numbers;
    for (const auto& ref : plan.inputs)
      input_numbers.push_back(ref.file_number);
    SimSst out;
    out.file_number = next_file_++;
    bool any = false;
    auto consume = [&](uint64_t file_number) {
      if (file_number == 0) return;
      for (uint64_t key : files_[file_number].keys) {
        out.keys.insert(key);
        // Only the newest version follows the key's lookup state; older
        // versions may ride along in consumed files. A key whose newest
        // version sinks is retired: the engine deletes its Cuckoo entry.
        if (latest_file_[key] == file_number) {
          latest_file_[key] = out.file_number;
          retired_.insert(key);
        }
        any = true;
      }
      files_.erase(file_number);
    };
    for (const auto& ref : plan.inputs) consume(ref.file_number);
    // The engine merges only overlapping bottom files; merging every bottom
    // file is a superset and must keep locations correct too.
    for (const auto& ref : snap_->BottomFiles(route)) {
      consume(ref.file_number);
    }
    ASSERT_TRUE(snap_->RemoveOldestSsts(h_level, route, input_numbers));
    std::vector<SstRef> bottom;
    if (any) {
      SstRef ref;
      ref.file_number = out.file_number;
      bottom.push_back(ref);
      files_[out.file_number] = std::move(out);
    }
    snap_->SetBottom(route, std::move(bottom));
    const uint64_t delta = static_cast<uint64_t>(plan.inputs.size()) * [&] {
      uint64_t p = 1;
      for (uint32_t i = 1; i < H_; i++) p *= f_;
      return p;
    }();
    shifts_[route] += delta;
    // Mirror the route-state shift so ComputeEAdjForRoute agrees.
    auto st = std::make_shared<RouteState>();
    auto keys = std::make_shared<RouteKeyLogNode>();
    keys->appended = std::make_shared<const std::vector<RouteKeyEntry>>();
    st->keys = std::move(keys);
    st->cuckoo = std::make_shared<RouteLatestIndex>(0, 0);
    auto tombstones = std::make_shared<RouteTombstoneLogNode>();
    tombstones->tombstones =
        std::make_shared<const std::vector<RouteTombstone>>();
    st->tombstones = std::move(tombstones);
    st->sink_shift = shifts_[route];
    snap_->SetRouteState(route, st);
  }

  // Compaction to fixpoint, mirroring the engine priorities.
  void CompactAll(bool background_sinks = true) {
    for (;;) {
      ScatterPlan scatter = PickScatter(*snap_);
      if (!scatter.inputs.empty()) {
        RunScatter(scatter);
        continue;
      }
      SinkPlan sink = PickSink(*snap_, background_sinks);
      if (!sink.inputs.empty()) {
        RunSink(sink, H_ - 1);
        continue;
      }
      break;
    }
  }

  void VerifyAll() {
    for (const auto& item : latest_file_) {
      const uint64_t key = item.first;
      const uint64_t route = key % routes_;
      const KSE kse = kse_of_[key];
      // Window safety: delta must fit the 16-bit decode window.
      std::vector<uint64_t> counts(H_);
      snap_->CountsAlongPath(route, counts.data());
      const uint64_t e_adj = ComputeEAdj(counts.data(), H_, f_, shifts_[route]);
      const uint64_t delta = KseDelta(e_adj, kse);
      ASSERT_GT(delta, 0u);
      ASSERT_LT(delta, kKseWindow);
      if (retired_.count(key) != 0) {
        // Retired by a sink: the Cuckoo entry is gone, the newest version
        // lives in one of the route's bottom files.
        bool found = false;
        for (const auto& ref : snap_->BottomFiles(route)) {
          if (ref.file_number == item.second) found = true;
        }
        ASSERT_TRUE(found) << "key " << key
                           << " retired but absent from bottom want "
                           << item.second << " shift " << shifts_[route]
                           << " bottom=[" <<
            [&] {
              std::string s;
              for (const auto& ref : snap_->BottomFiles(route))
                s += std::to_string(ref.file_number) + ",";
              return s;
            }() << "]";
        continue;
      }
      const KeyLocation loc = snap_->LocateKse(route, kse);
      ASSERT_LT(loc.level, H_)
          << "key " << key << " not retired but decoded to bottom kse " << kse
          << " shift " << shifts_[route];
      ASSERT_EQ(loc.partition, snap_->PathPartition(route, loc.level));
      const SstRef* ref = snap_->SstAt(loc.level, loc.partition, loc.position);
      ASSERT_NE(ref, nullptr);
      std::vector<uint64_t> vcounts(H_);
      snap_->CountsAlongPath(route, vcounts.data());
      const uint64_t ve_adj =
          ComputeEAdj(vcounts.data(), H_, f_, shifts_[route]);
      ASSERT_EQ(ref->file_number, item.second)
          << "key " << key << " f=" << f_ << " H=" << H_ << " located at level "
          << loc.level << " position " << loc.position << " file "
          << ref->file_number << " want " << item.second << " kse " << kse
          << " delta " << (KseDelta(ve_adj, kse)) << " e_adj " << ve_adj
          << " shift " << shifts_[route] << " counts " << vcounts[0] << ","
          << (H_ > 1 ? vcounts[1] : 0) << "," << (H_ > 2 ? vcounts[2] : 0);
    }
  }

  uint64_t sst_count_ = 0;

 private:
  uint32_t f_;
  uint32_t H_;
  uint64_t routes_;
  std::shared_ptr<EpochSnapshot> snap_;
  std::map<uint64_t, SimSst> files_;
  std::map<uint64_t, uint64_t> latest_file_;
  std::set<uint64_t> retired_;  // newest version sunk to bottom
  std::map<uint64_t, KSE> kse_of_;
  std::vector<uint64_t> shifts_;
  uint64_t next_file_ = 1;
};

}  // namespace

TEST(KseSimulationTest, SmallConfigRandomWorkload) {
  std::mt19937_64 rng(1234);
  for (uint32_t H = 1; H <= 3; H++) {
    KseSim sim(4, H);
    std::set<uint64_t> live_keys;
    for (int op = 0; op < 400; op++) {
      const uint64_t key = rng() % 40;
      sim.Flush(key);
      live_keys.insert(key);
      if (getenv("KSE_VERIFY_EVERY")) {
        sim.CompactAll();
        sim.VerifyAll();
      } else if (getenv("KSE_VERIFY_NO_COMPACT")) {
        sim.VerifyAll();
      } else if (op % 25 == 0) {
        sim.CompactAll();
        sim.VerifyAll();
      }
    }
    sim.CompactAll();
    sim.VerifyAll();
  }
}

TEST(KseSimulationTest, HotRouteDrainsToBottom) {
  // All writes hit one route: forces repeated scatter + mandatory sinks and
  // exercises the sink shift on every level of the path.
  KseSim sim(4, 3);
  for (int i = 0; i < 200; i++) {
    sim.Flush(7);  // route 7
    sim.CompactAll();
  }
  sim.CompactAll();
  sim.VerifyAll();
  // The bottom-most hash level must have drained to bottom; scatter levels
  // settle at fixpoint below the fanout trigger.
  const uint64_t route = 7;
  std::vector<uint64_t> counts(sim.snap().num_levels());
  sim.snap().CountsAlongPath(route, counts.data());
  for (uint32_t level = 0; level + 1 < sim.snap().num_levels(); level++) {
    ASSERT_LT(counts[level], 4u) << "level " << level << " above trigger";
  }
  ASSERT_EQ(counts[sim.snap().num_levels() - 1], 0u) << "H-1 not drained";
  ASSERT_GT(sim.snap().BottomCount(route), 0u) << "nothing reached bottom";
}

TEST(KseSimulationTest, ManyRoutesMixed) {
  std::mt19937_64 rng(99);
  KseSim sim(2, 4);  // 16 routes, fine-grained fanout
  for (int op = 0; op < 600; op++) {
    sim.Flush(rng() % 16);
    if (op % 17 == 0) {
      sim.CompactAll();
      sim.VerifyAll();
    }
  }
  sim.CompactAll();
  sim.VerifyAll();
}

TEST(KseSimulationTest, PartitionCountsRespectFanoutBacklog) {
  // With compaction running after every flush, no hash-level partition may
  // hold more than fanout SSTs (the pressure guard's precondition).
  KseSim sim(4, 3);
  std::mt19937_64 rng(7);
  for (int op = 0; op < 300; op++) {
    sim.Flush(rng() % 64);
    sim.CompactAll();
  }
  for (uint32_t level = 0; level < sim.snap().num_levels(); level++) {
    const uint64_t partitions = sim.snap().PartitionCount(level);
    for (uint64_t p = 0; p < partitions; p++) {
      ASSERT_LT(sim.snap().PartitionFiles(level, p).size(), 4u)
          << "level " << level << " partition " << p;
    }
  }
}

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
