// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <map>
#include <mutex>
#include <random>
#include <set>
#include <thread>

#include "db/column_family.h"
#include "db/db_impl/db_impl.h"
#include "db/delta_consume_projection.h"
#include "db/delta_memtable_reclaim.h"
#include "db/delta_persistent_reclaim.h"
#include "db/delta_read_lease.h"
#include "db/delta_file_role.h"
#include "db/kv_checksum.h"
#include "db/memtable.h"
#include "file/filename.h"
#include "file/writable_file_writer.h"
#include "memory/concurrent_arena.h"
#include "memtable/delta_cu_consume_index.h"
#include "options/cf_options.h"
#include "rocksdb/advanced_cache.h"
#include "rocksdb/convenience.h"
#include "rocksdb/db.h"
#include "rocksdb/filter_policy.h"
#include "rocksdb/options.h"
#include "rocksdb/sst_file_writer.h"
#include "rocksdb/table.h"
#include "rocksdb/utilities/delta_cu_memtable.h"
#include "rocksdb/utilities/checkpoint.h"
#include "rocksdb/utilities/transaction_db.h"
#include "table/block_based/block_based_table_builder.h"
#include "table/block_based/delta_cu_consume.h"
#include "test_util/sync_point.h"
#include "test_util/testharness.h"
#include "test_util/testutil.h"
#include "util/compression.h"
#include "util/random.h"
#include "utilities/transactions/gaussdb/gaussdb_txn_db.h"
#include "utilities/merge_operators.h"

namespace ROCKSDB_NAMESPACE {
namespace {
TEST(DeltaMemtableReclaimTest, UnknownDataBlocksOnlyItsExactRun) {
  class Checker : public SnapshotChecker {
   public:
    bool resolved = false;
    bool HasStableTerminalKeyStates() const override { return true; }
    bool UseCustomJobSnapshot() const override { return true; }
    KeyState GetKeyState(SequenceNumber sequence,
                         SequenceNumber) const override {
      return sequence == 5 && !resolved
                 ? KeyState::kUnknown
                 : KeyState::kCommittedAndInJobSnapshot;
    }
    SnapshotCheckerResult CheckInSnapshot(SequenceNumber,
                                          SequenceNumber) const override {
      return SnapshotCheckerResult::kInSnapshot;
    }
  } checker;
  using Run = MemTableRep::ConsumeRun;
  std::vector<Run> runs(3);
  for (size_t n = 0; n < runs.size(); ++n) {
    runs[n].cu[15] = n == 2 ? 2 : 1;
    runs[n].event[7] = char(n + 10);
    runs[n].first = uint32_t(n * 20);
    runs[n].last = runs[n].first + 9;
    runs[n].sequence = 20;
  }
  ASSERT_TRUE(OrderDeltaConsumeSpans(&runs));
  const std::vector<SequenceNumber> snapshots;
  for (bool bytewise : {true, false}) {
    checker.resolved = false;
    DeltaMemtableReclaimFilter filter(&runs, snapshots, &checker, 30, bytewise);
    std::string key(28, '\0');
    memcpy(&key[0], runs[0].cu.data(), 16);
    key[19] = 1;
    memcpy(&key[20], runs[0].event.data(), 8);
    ASSERT_FALSE(filter.Drop(key, 5));
    // The authority can resolve later, but the earlier retained DATA still
    // needs its original consumption in this job's immutable output.
    checker.resolved = true;
    ASSERT_FALSE(filter.CanElide(runs[0]));
    ASSERT_TRUE(filter.CanElide(runs[1]));
    ASSERT_TRUE(filter.CanElide(runs[2]));
    filter.RetainNonValue(key);
    ASSERT_FALSE(filter.CanElide(runs[1]));
    ASSERT_TRUE(filter.CanElide(runs[2]));
  }
}

TEST(DeltaMemtableReclaimTest, SnapshotAndUnsafeInputsKeepTheirConsumes) {
  using Run = MemTableRep::ConsumeRun;
  std::vector<Run> runs(2);
  runs[0].cu[15] = 1;
  runs[0].sequence = 20;
  runs[1].cu[15] = 2;
  runs[1].sequence = 40;
  const std::vector<SequenceNumber> snapshots{30};
  DeltaMemtableReclaimFilter filter(&runs, snapshots, nullptr, 50, true);
  ASSERT_TRUE(filter.CanElide(runs[0]));
  ASSERT_FALSE(filter.CanElide(runs[1]));
  filter.RetainNonValue("unsupported key");
  ASSERT_FALSE(filter.CanElide(runs[0]));
}

TEST(DeltaMemtableReclaimTest, UnpublishedNativeConsumeKeepsData) {
  const std::vector<SequenceNumber> snapshots;
  ASSERT_FALSE(DeltaConsumeSafeForReclaim(20, snapshots, nullptr, 19));
  ASSERT_FALSE(DeltaCanReclaimSequence(20, 10, snapshots, nullptr, 19));
  ASSERT_TRUE(DeltaCanReclaimSequence(20, 10, snapshots, nullptr, 20));
  ASSERT_FALSE(DeltaCanReclaimSequence(20, 20, snapshots, nullptr, 20));
  ASSERT_FALSE(DeltaCanReclaimSequence(20, 10, {15}, nullptr, 20));
}

TEST(DeltaPersistentReclaimTest, RoutesOnlyOverlappingEligibleSources) {
  auto make_file = [](uint64_t number, const char* lo, const char* hi,
                      SequenceNumber first, SequenceNumber last) {
    FileMetaData file;
    file.fd = FileDescriptor(number, 0, 1, first, last);
    file.smallest = InternalKey(lo, first, kTypeValue);
    file.largest = InternalKey(hi, last, kTypeValue);
    return file;
  };
  auto data = make_file(6, "c", "g", 25, 30);
  auto adjacent = make_file(90, "a", "b", 35, 40);
  auto too_old = make_file(80, "a", "f", 10, 25);
  auto too_new = make_file(70, "e", "g", 51, 60);
  auto spanning = make_file(60, "a", "h", 35, 40);
  auto exact_fence = make_file(50, "g", "k", 45, 55);
  auto later_install = make_file(40, "g", "k", 45, 55);
  std::vector<DeltaPersistentReclaim::SourceFile> sources{
      {0, &exact_fence}, {0, &too_new}, {0, &spanning},
      {0, &adjacent}, {0, &too_old}};
  const auto collect = [&] {
    const FileOptions file_options;
    const MutableCFOptions options;
    const std::vector<SequenceNumber> snapshots{51};
    DeltaPersistentReclaim index(nullptr, file_options, options, snapshots,
                                 nullptr, 60, &sources);
    std::vector<uint64_t> found;
    EXPECT_TRUE(index.FindFileSources(data, &found));
    return found;
  };
  ASSERT_EQ((std::vector<uint64_t>{60, 50}), collect());
  sources.push_back({0, &later_install});
  ASSERT_EQ((std::vector<uint64_t>{60, 40, 50}), collect());
}

TEST(DeltaConsumeProjectionTest, AffineTransportFoldAndNativeEnvelopeBarriers) {
  using Run = MemTableRep::ConsumeRun;
  Run run;
  run.cu.fill(0);
  run.event.fill(0);
  run.event[6] = 3;
  run.event[7] = char(232);  // intercept 1000
  run.affine = true;
  run.sequence = 10;
  run.first = 10;
  run.last = 99;
  auto newer = run;
  newer.sequence = 20;
  newer.first = 30;
  newer.last = 39;
  std::vector<Run> runs{run, newer};
  ASSERT_EQ(10U,
            FoldDeltaConsumeHistory(&runs, {}, nullptr, kMaxSequenceNumber));
  ASSERT_EQ(3U, runs.size());
  ASSERT_TRUE(OrderDeltaConsumeSpans(&runs));
  ASSERT_EQ(1030U, runs[1].EventAt(runs[1].first));
  ASSERT_EQ(20U, runs[1].sequence);
  runs = {run, newer};
  ASSERT_EQ(0U,
            FoldDeltaConsumeHistory(&runs, {15}, nullptr, kMaxSequenceNumber));
  ASSERT_FALSE(OrderDeltaConsumeSpans(&runs));  // Retained historical overlap.
  Run point = run;
  point.affine = false;
  point.first = point.last = 32;
  point.event[6] = 4;
  point.event[7] = 8;  // actual event 1032
  runs = {run, point};
  ASSERT_FALSE(OrderDeltaConsumeSpans(&runs));  // Cross-kind intersection.
  run.event.fill(char(0xff));
  run.first = 0;
  run.last = 1;
  runs = {run};
  ASSERT_FALSE(OrderDeltaConsumeSpans(&runs));  // No event wrap within a run.
}

TEST(DeltaConsumeProjectionTest, AffineTransportProjectionMatchesPointOracle) {
  using Run = MemTableRep::ConsumeRun;
  std::mt19937 random(0xaff1e);
  auto visible = [](const std::vector<Run>& runs, SequenceNumber bound) {
    std::map<std::string, SequenceNumber> points;
    for (const auto& run : runs) {
      if (run.sequence > bound) continue;
      for (uint64_t off = run.first; off <= run.last; ++off) {
        std::string key(run.cu.data(), 16);
        for (unsigned n = 0; n < 4; ++n)
          key.push_back(char(off >> (24 - n * 8)));
        char event[8];
        run.EncodeEventAt(event, uint32_t(off));
        key.append(event, 8);
        points[key] = std::max(points[key], run.sequence);
      }
    }
    return points;
  };
  for (unsigned trial = 0; trial < 100; ++trial) {
    std::vector<Run> original;
    for (unsigned n = 0; n < 30; ++n) {
      Run run;
      run.cu.fill(0);
      run.cu[15] = char(random() % 2);
      run.event.fill(0);
      run.event[7] = char(100 + random() % 4);
      run.affine = random() % 2;
      run.sequence = 5 + random() % 30;
      run.first = random() % 50;
      run.last = run.first + random() % 12;
      original.push_back(run);
    }
    for (const std::vector<SequenceNumber>& snapshots :
         {std::vector<SequenceNumber>{}, std::vector<SequenceNumber>{15}}) {
      auto projected = original;
      FoldDeltaConsumeHistory(&projected, snapshots, nullptr,
                              kMaxSequenceNumber);
      ASSERT_EQ(visible(original, kMaxSequenceNumber),
                visible(projected, kMaxSequenceNumber));
      if (!snapshots.empty()) {
        ASSERT_EQ(visible(original, 15), visible(projected, 15));
      }
    }
  }
}

TEST(DeltaConsumeProjectionTest, ExactEventHolesAndOffsetLimit) {
  using Span = MemTableRep::ConsumeSpan;
  std::vector<Span> spans(4);
  spans[0].sequence = 10;
  spans[0].first = UINT32_MAX - 4;
  spans[0].last = UINT32_MAX;
  spans[1] = spans[0];
  spans[1].sequence = 20;
  spans[1].first = UINT32_MAX - 3;
  spans[1].last = UINT32_MAX - 2;
  spans[2] = spans[0];
  spans[2].sequence = 30;
  spans[2].first = UINT32_MAX;
  spans[3] = spans[1];
  spans[3].event[7] = 1;
  ASSERT_EQ(3U,
            FoldDeltaConsumeHistory(&spans, {}, nullptr, kMaxSequenceNumber));
  uint64_t count = 0;
  for (const auto& span : spans) count += uint64_t(span.last) - span.first + 1;
  ASSERT_EQ(7U, count);
  for (uint32_t row = UINT32_MAX - 4;; ++row) {
    SequenceNumber maximum = 0;
    unsigned found = 0;
    for (const auto& span : spans) {
      if (span.event[7] == 0 && row >= span.first && row <= span.last) {
        maximum = span.sequence;
        ++found;
      }
    }
    ASSERT_EQ(1U, found);
    ASSERT_EQ(
        row == UINT32_MAX
            ? 30U
            : (row == UINT32_MAX - 3 || row == UINT32_MAX - 2 ? 20U : 10U),
        maximum);
    if (row == UINT32_MAX) break;
  }
}

TEST(DeltaConsumeProjectionTest, DisjointMonotoneHistoryRemainsVerbatim) {
  std::vector<MemTableRep::ConsumeSpan> spans;
  for (unsigned direction = 0; direction < 2; ++direction) {
    for (unsigned n = 0; n < 16; ++n) {
      MemTableRep::ConsumeSpan span;
      span.cu[15] = static_cast<char>(direction);
      span.sequence = 100 + n;
      span.first = (direction ? 15 - n : n) * 2;
      span.last = span.first + 1;
      span.exact_coverage = true;
      spans.push_back(span);
    }
  }
  ASSERT_EQ(0U,
            FoldDeltaConsumeHistory(&spans, {}, nullptr, kMaxSequenceNumber));
  ASSERT_EQ(32U, spans.size());
  for (const auto& span : spans) {
    const auto n = static_cast<uint32_t>(span.sequence - 100);
    ASSERT_EQ((span.cu[15] ? 15 - n : n) * 2, span.first);
    ASSERT_EQ(span.first + 1, span.last);
    ASSERT_TRUE(span.exact_coverage);
  }
}

TEST(DeltaConsumeProjectionTest, SnapshotAndUnknownStatesRetainHistory) {
  class Checker : public SnapshotChecker {
    SnapshotCheckerResult CheckInSnapshot(SequenceNumber,
                                          SequenceNumber) const override {
      return SnapshotCheckerResult::kNotInSnapshot;
    }
    bool HasStableTerminalKeyStates() const override { return true; }
    bool UseCustomJobSnapshot() const override { return true; }
  } checker;
  std::vector<MemTableRep::ConsumeSpan> spans(2);
  spans[0].sequence = 10;
  spans[1].sequence = 20;
  ASSERT_EQ(0U,
            FoldDeltaConsumeHistory(&spans, {15}, nullptr, kMaxSequenceNumber));
  ASSERT_EQ(2U, spans.size());
  ASSERT_EQ(0U, FoldDeltaConsumeHistory(&spans, {}, &checker, 30));
  ASSERT_EQ(2U, spans.size());
}

TEST(DeltaConsumeProjectionTest, RandomEnvelopeMatchesExactKeyOracle) {
  std::mt19937 random(7919);
  for (unsigned trial = 0; trial < 200; ++trial) {
    std::vector<MemTableRep::ConsumeSpan> spans;
    std::map<std::pair<unsigned, unsigned>, SequenceNumber> oracle;
    for (SequenceNumber seq = 1; seq <= 100; ++seq) {
      MemTableRep::ConsumeSpan span;
      const unsigned event = random() % 4;
      span.event[7] = static_cast<char>(event);
      span.sequence = seq;
      span.first = random() % 128;
      span.last = span.first + random() % (128 - span.first);
      for (unsigned row = span.first; row <= span.last; ++row)
        oracle[{event, row}] = seq;
      spans.push_back(span);
    }
    FoldDeltaConsumeHistory(&spans, {}, nullptr, kMaxSequenceNumber);
    std::map<std::pair<unsigned, unsigned>, SequenceNumber> actual;
    for (const auto& span : spans)
      for (unsigned row = span.first; row <= span.last; ++row) {
        auto inserted =
            actual.emplace(std::make_pair(span.event[7], row), span.sequence);
        ASSERT_TRUE(inserted.second);
      }
    ASSERT_EQ(oracle, actual);
  }
}

TEST(DeltaConsumeProjectionTest, SnapshotFrontiersPreserveEveryObservableView) {
  std::mt19937 random(1847);
  for (unsigned trial = 0; trial < 100; ++trial) {
    std::vector<MemTableRep::ConsumeSpan> spans;
    for (SequenceNumber seq = 1; seq <= 100; ++seq) {
      MemTableRep::ConsumeSpan span;
      span.event[7] = static_cast<char>(random() % 3);
      span.sequence = seq;
      span.first = random() % 32;
      span.last = span.first + random() % (32 - span.first);
      spans.push_back(span);
    }
    const auto original = spans;
    FoldDeltaConsumeHistory(&spans, {75, 15, 35}, nullptr, kMaxSequenceNumber);
    // Include the strict custom-checker boundary as well as native inclusive
    // snapshot views. Histories at/above the oldest snapshot remain verbatim.
    for (SequenceNumber snapshot : {14U, 15U, 34U, 35U, 74U, 75U, 100U}) {
      auto view = [&](const auto& source) {
        std::map<std::pair<unsigned, unsigned>, SequenceNumber> result;
        for (const auto& span : source) {
          if (span.sequence > snapshot) continue;
          for (unsigned row = span.first; row <= span.last; ++row) {
            auto& latest = result[{unsigned(span.event[7]), row}];
            latest = std::max(latest, span.sequence);
          }
        }
        return result;
      };
      ASSERT_EQ(view(original), view(spans));
    }
    for (const auto& before : original) {
      if (before.sequence < 15) continue;
      ASSERT_TRUE(
          std::any_of(spans.begin(), spans.end(), [&](const auto& after) {
            return before.sequence == after.sequence &&
                   before.event == after.event && before.first == after.first &&
                   before.last == after.last;
          }));
    }
  }
}

TEST(DeltaConsumeProjectionTest, CheckerMustApproveEveryRetainedSnapshot) {
  class Checker : public SnapshotChecker {
   public:
    bool UseCustomJobSnapshot() const override { return true; }
    bool HasStableTerminalKeyStates() const override { return true; }
    KeyState GetKeyState(SequenceNumber, SequenceNumber) const override {
      return KeyState::kCommittedAndInJobSnapshot;
    }
    SnapshotCheckerResult CheckInSnapshot(
        SequenceNumber sequence, SequenceNumber snapshot) const override {
      return sequence == 20 && snapshot == 50
                 ? SnapshotCheckerResult::kNotInSnapshot
                 : SnapshotCheckerResult::kInSnapshot;
    }
  } checker;
  std::vector<MemTableRep::ConsumeSpan> spans(2);
  spans[0].sequence = 10;
  spans[1].sequence = 20;
  ASSERT_EQ(0U, FoldDeltaConsumeHistory(&spans, {50, 100}, &checker, 100));
  ASSERT_EQ(2U, spans.size());
  ASSERT_FALSE(DeltaConsumeVisibleInSnapshots(20, {50, 100}, &checker));
  ASSERT_TRUE(DeltaConsumeVisibleInSnapshots(20, {100}, &checker));
}

class CommittedConsumeCohortChecker : public SnapshotChecker {
 public:
  std::map<SequenceNumber, uint64_t> tokens;
  SequenceNumber released = 0;
  bool UseCustomJobSnapshot() const override { return true; }
  bool HasStableTerminalKeyStates() const override { return true; }
  uint64_t GetStableDeletionVisibilityToken(
      SequenceNumber sequence) const override {
    const auto found = tokens.find(sequence);
    return found == tokens.end() ? 0 : found->second;
  }
  KeyState GetKeyState(SequenceNumber sequence, SequenceNumber) const override {
    return GetStableDeletionVisibilityToken(sequence) ? KeyState::kCommitted
                                                      : KeyState::kUnknown;
  }
  SnapshotCheckerResult CheckInSnapshot(
      SequenceNumber sequence, SequenceNumber snapshot) const override {
    if (sequence == released) return SnapshotCheckerResult::kSnapshotReleased;
    return sequence < snapshot ? SnapshotCheckerResult::kInSnapshot
                               : SnapshotCheckerResult::kNotInSnapshot;
  }
};

TEST(DeltaConsumeProjectionTest, SameCommittedCsnFoldsAboveOldestLsn) {
  CommittedConsumeCohortChecker checker;
  std::vector<MemTableRep::ConsumeSpan> spans(3);
  for (unsigned n = 0; n < spans.size(); ++n) {
    spans[n].sequence = (n + 1) * 10;
    spans[n].last = 7;
    checker.tokens[spans[n].sequence] = 42;
  }
  ASSERT_EQ(16U, FoldDeltaConsumeHistory(&spans, {1, 40}, &checker, 1));
  ASSERT_EQ(1U, spans.size());
  ASSERT_EQ(30U, spans.front().sequence);
  ASSERT_EQ(7U, spans.front().last);
}

TEST(DeltaConsumeProjectionTest, CsnSnapshotUnknownAndRangeBarriersRemain) {
  CommittedConsumeCohortChecker checker;
  std::vector<MemTableRep::ConsumeSpan> spans(5);
  for (unsigned n = 0; n < spans.size(); ++n) {
    spans[n].sequence = (n + 1) * 10;
    checker.tokens[spans[n].sequence] = n == 1 ? 0 : (n == 3 ? 99 : 42);
  }
  // The middle different-CSN and Unknown Deletes are barriers, even though
  // matching CSNs exist on either side. AllVersions needs the nearest xmax.
  ASSERT_EQ(0U, FoldDeltaConsumeHistory(&spans, {1}, &checker, 1));
  ASSERT_EQ(5U, spans.size());
  spans.resize(2);
  spans[0].sequence = 20;
  spans[1].sequence = 10;
  checker.tokens[10] = checker.tokens[20] = 42;
  ASSERT_EQ(0U, FoldDeltaConsumeHistory(&spans, {1, 15}, &checker, 1));
  checker.released = 10;
  ASSERT_EQ(0U, FoldDeltaConsumeHistory(&spans, {1}, &checker, 1));
  checker.released = 0;
  spans[1].last = 1;
  ASSERT_EQ(0U, FoldDeltaConsumeHistory(&spans, {1}, &checker, 1));
  spans[1].last = 0;
  spans[1].event[0] = static_cast<char>(0x80);
  ASSERT_EQ(0U, FoldDeltaConsumeHistory(&spans, {1}, &checker, 1));
}

TEST(DeltaConsumeProjectionTest,
     CsnCohortsPreserveSnapshotAndNearestXmaxOracle) {
  std::mt19937 random(0x43534e);
  uint64_t total_removed = 0;
  for (unsigned trial = 0; trial < 50; ++trial) {
    CommittedConsumeCohortChecker checker;
    std::vector<MemTableRep::ConsumeSpan> spans;
    struct Put {
      unsigned event, offset;
      SequenceNumber sequence;
      uint64_t csn;
    };
    std::vector<Put> puts;
    for (unsigned n = 0; n < 60; ++n) {
      MemTableRep::ConsumeSpan span{};
      span.event[7] = static_cast<char>(random() % 2);
      span.sequence = 3 * n + 2;
      span.first = random() % 8;
      span.last = span.first + random() % 2;
      spans.push_back(span);
      checker.tokens[span.sequence] = (random() % 3) * 10;
      puts.push_back({unsigned(span.event[7]), span.first, 3 * n + 1,
                      10 + (random() % 2) * 10});
    }
    const auto original = spans;
    const std::vector<SequenceNumber> snapshots{1, 25, 85, 145, 200};
    total_removed += FoldDeltaConsumeHistory(&spans, snapshots, &checker, 1);
    for (const auto& put : puts) {
      auto xmax = [&](const auto& source) {
        SequenceNumber nearest = kMaxSequenceNumber;
        for (const auto& span : source)
          if (unsigned(span.event[7]) == put.event &&
              span.first <= put.offset && put.offset <= span.last &&
              span.sequence > put.sequence)
            nearest = std::min(nearest, span.sequence);
        if (nearest == kMaxSequenceNumber) return uint64_t{0};
        const auto token = checker.GetStableDeletionVisibilityToken(nearest);
        return token ? token : 10000 + nearest;
      };
      ASSERT_EQ(xmax(original), xmax(spans));
    }
    for (auto snapshot : snapshots)
      for (uint64_t csn : {10U, 20U, 30U})
        for (unsigned event = 0; event < 2; ++event)
          for (unsigned offset = 0; offset < 9; ++offset) {
            auto view = [&](const auto& source) {
              SequenceNumber latest = 0, result = 0;
              for (const auto& put : puts)
                if (put.event == event && put.offset == offset &&
                    put.sequence < snapshot && put.csn <= csn &&
                    put.sequence > latest)
                  result = latest = put.sequence;
              for (const auto& span : source) {
                const auto token =
                    checker.GetStableDeletionVisibilityToken(span.sequence);
                if (unsigned(span.event[7]) == event && span.first <= offset &&
                    offset <= span.last && span.sequence < snapshot &&
                    (!token || token <= csn) && span.sequence > latest) {
                  latest = span.sequence;
                  result = kMaxSequenceNumber;
                }
              }
              return result;
            };
            ASSERT_EQ(view(original), view(spans));
          }
  }
  ASSERT_GT(total_removed, 0U);
}

std::string CuKey(uint64_t cu, uint32_t offset, uint64_t event = 1) {
  std::string key(28, '\0');
  key[3] = 1;
  key[7] = 2;
  for (unsigned i = 0; i < 8; ++i) key[8 + i] = char(cu >> (56 - i * 8));
  for (unsigned i = 0; i < 4; ++i) key[16 + i] = char(offset >> (24 - i * 8));
  for (unsigned i = 0; i < 8; ++i) key[20 + i] = char(event >> (56 - i * 8));
  return key;
}

// Keep a submitted read incomplete until Poll. This verifies dependency order
// deterministically, without relying on io_uring availability or wall time.
class DeferredConsumeReadFS : public FileSystemWrapper {
 public:
  explicit DeferredConsumeReadFS(std::shared_ptr<FileSystem> base)
      : FileSystemWrapper(std::move(base)) {}
  const char* Name() const override { return "DeferredConsumeReadFS"; }
  bool use_async_io() override { return true; }
  struct Request {
    FSReadRequest read;
    std::function<void(const FSReadRequest&, void*)> callback;
    void* arg;
    bool done = false;
  };
  class File : public FSRandomAccessFileWrapper {
   public:
    File(std::unique_ptr<FSRandomAccessFile> file, DeferredConsumeReadFS* fs)
        : FSRandomAccessFileWrapper(file.get()),
          file_(std::move(file)),
          fs_(fs) {}
    IOStatus ReadAsync(
        FSReadRequest& req, const IOOptions& options,
        std::function<void(const FSReadRequest&, void*)> callback, void* arg,
        void** handle, IOHandleDeleter* deleter,
        IODebugContext* debug) override {
      ++fs_->attempts;
      if (fs_->reject_async)
        return IOStatus::NotSupported("test async backend");
      if (fs_->fail_async) return IOStatus::IOError("test async data read");
      auto* pending = new Request{req, std::move(callback), arg};
      pending->read.status =
          file_->Read(req.offset, req.len, options, &pending->read.result,
                      req.scratch, debug);
      if (fs_->inline_async) {
        pending->callback(pending->read, pending->arg);
        delete pending;
        *handle = nullptr;
        *deleter = nullptr;
        return IOStatus::OK();
      }
      ++fs_->outstanding;
      *handle = pending;
      *deleter = [fs = fs_](void* value) {
        auto* request = static_cast<Request*>(value);
        assert(request->done);
        (void)fs;
        delete request;
      };
      return IOStatus::OK();
    }

   private:
    std::unique_ptr<FSRandomAccessFile> file_;
    DeferredConsumeReadFS* fs_;
  };
  IOStatus NewRandomAccessFile(const std::string& path, const FileOptions& opts,
                               std::unique_ptr<FSRandomAccessFile>* result,
                               IODebugContext* debug) override {
    std::unique_ptr<FSRandomAccessFile> file;
    auto status = target()->NewRandomAccessFile(path, opts, &file, debug);
    if (status.ok()) result->reset(new File(std::move(file), this));
    return status;
  }
  IOStatus Poll(std::vector<void*>& handles, size_t) override {
    for (auto* handle : handles) {
      auto* request = static_cast<Request*>(handle);
      if (!request || request->done) continue;
      request->done = true;
      --outstanding;
      ++polls;
      request->callback(request->read, request->arg);
    }
    return IOStatus::OK();
  }
  IOStatus AbortIO(std::vector<void*>& handles) override {
    for (auto* handle : handles) {
      auto* request = static_cast<Request*>(handle);
      if (request && !request->done) {
        request->done = true;
        --outstanding;
        // Like Posix AbortIO, complete cancelled reads before releasing the
        // handle, including RandomAccessFileReader's callback-owned state.
        request->read.status = IOStatus::Aborted();
        request->read.result.clear();
        request->callback(request->read, request->arg);
      }
    }
    return IOStatus::OK();
  }
  bool reject_async = false, fail_async = false, inline_async = false;
  std::atomic<unsigned> outstanding{0}, attempts{0}, polls{0};
};

class DeltaCuRepTest : public testing::Test {
 public:
  DeltaCuRepTest()
      : cmp_(InternalKeyComparator(BytewiseComparator())),
        rep_(factory_.CreateMemTableRep(cmp_, &arena_, nullptr, nullptr)) {}
  const char* Add(uint64_t cu, uint32_t off, uint64_t event, SequenceNumber seq,
                  ValueType type = kTypeValue, size_t value_size = 200,
                  bool expected = true, void* batch_context = nullptr) {
    if (type == kTypeDeletion) value_size = 0;
    auto key = CuKey(cu, off, event);
    InternalKey ikey(key, seq, type);
    std::string entry;
    PutLengthPrefixedSlice(&entry, ikey.Encode());
    PutLengthPrefixedSlice(&entry, std::string(value_size, 'v'));
    char* buf;
    MemTableRep::AllocationContext context;
    auto handle = rep_->EncodeEntry(
        entry.size(), key, std::string(value_size, 'v'),
        PackSequenceAndType(seq, type), &buf, &context, batch_context);
    EXPECT_EQ(expected, rep_->InsertKeyConcurrently(handle));
    if (type == kTypeDeletion) {
      std::lock_guard<std::mutex> lock(oracle_mutex_);
      oracle_.push_back(entry);
      return oracle_.back().data();
    }
    return buf;
  }
  void CheckOrder(std::vector<const char*> entries) {
    std::sort(entries.begin(), entries.end(),
              [&](const char* a, const char* b) { return cmp_(a, b) < 0; });
    std::unique_ptr<MemTableRep::Iterator> i(rep_->GetIterator());
    i->SeekToFirst();
    for (auto* entry : entries) {
      ASSERT_TRUE(i->Valid());
      ASSERT_EQ(0, cmp_(entry, i->key()));
      i->Next();
    }
    ASSERT_FALSE(i->Valid());
    i->SeekToLast();
    for (auto it = entries.rbegin(); it != entries.rend(); ++it) {
      ASSERT_TRUE(i->Valid());
      ASSERT_EQ(0, cmp_(*it, i->key()));
      i->Prev();
    }
    ASSERT_FALSE(i->Valid());
    for (auto* entry : entries) {
      i->Seek(Slice(), entry);
      ASSERT_TRUE(i->Valid());
      ASSERT_EQ(0, cmp_(entry, i->key()));
      i->SeekForPrev(Slice(), entry);
      ASSERT_TRUE(i->Valid());
      ASSERT_EQ(0, cmp_(entry, i->key()));
    }
  }
  std::mutex oracle_mutex_;
  std::deque<std::string> oracle_;
  MemTable::KeyComparator cmp_;
  ConcurrentArena arena_;
  DeltaCuMemTableFactory factory_;
  std::unique_ptr<MemTableRep> rep_;
};

TEST_F(DeltaCuRepTest, DenseAndSparseDirectoriesMatchNativeOrdering) {
  std::vector<const char*> entries;
  for (uint32_t row = 0; row < 60000; ++row)
    entries.push_back(Add(1, row, 1, row + 1));
  std::vector<uint32_t> sparse{0,     1,     255,      256,
                               65535, 65536, 0xffffff, 0xffffffff};
  std::shuffle(sparse.begin(), sparse.end(), std::mt19937(17));
  for (uint64_t cu : {0ULL, 9ULL, 1000000ULL, ~0ULL})
    for (auto off : sparse) entries.push_back(Add(cu, off, 17, 100000 + off));
  CheckOrder(entries);
}

TEST_F(DeltaCuRepTest, InlineCuEntriesMergeWithPagesAcrossSeeks) {
  std::vector<const char*> entries;
  entries.push_back(Add(17, 40, 1, 4));
  entries.push_back(Add(17, 10, 1, 1));
  entries.push_back(Add(17, 30, 1, 3));
  entries.push_back(Add(17, 20, 1, 2));
  // The first four records use the CU inline representation. Later records
  // must join the ordered page stream and remain seekable in the same CU.
  entries.push_back(Add(17, 700, 1, 5));
  entries.push_back(Add(18, 5, 1, 6));
  // Exact duplicate checks must cover both inline and page-backed entries.
  Add(17, 10, 1, 1, kTypeValue, 200, false);
  Add(17, 700, 1, 5, kTypeValue, 200, false);
  CheckOrder(entries);

  std::unique_ptr<MemTableRep::Iterator> i(rep_->GetIterator());
  auto make_seek = [](uint32_t offset) {
    InternalKey key(CuKey(17, offset), kMaxSequenceNumber, kValueTypeForSeek);
    return key.Encode().ToString();
  };
  const std::string between = make_seek(15);
  i->Seek(Slice(between), nullptr);
  ASSERT_TRUE(i->Valid());
  ASSERT_EQ(0, cmp_(entries[3], i->key()));
  i->SeekForPrev(Slice(between), nullptr);
  ASSERT_TRUE(i->Valid());
  ASSERT_EQ(0, cmp_(entries[1], i->key()));
}

TEST_F(DeltaCuRepTest, ReadIndexBlocksAppendAndMergeOutOfOrderFallback) {
  std::vector<const char*> entries;
  for (uint32_t row = 0; row < 192; ++row)
    entries.push_back(Add(19, row, 1, row + 1, kTypeDeletion));
  // Insert behind the block tail, then resume ordered appends in a new leaf.
  entries.push_back(Add(19, 64, 2, 1000, kTypeDeletion));
  entries.push_back(Add(19, 192, 1, 1001, kTypeDeletion));
  CheckOrder(entries);
}

TEST_F(DeltaCuRepTest, OrderedReadLeavesTrackPublishedMiddleAndTailInserts) {
  Add(19, 10, 1, 1, kTypeDeletion);
  Add(19, 30, 1, 2, kTypeDeletion);
  std::unique_ptr<MemTableRep::Iterator> forward(rep_->GetIterator());
  forward->SeekToFirst();
  ASSERT_TRUE(forward->Valid());
  ASSERT_EQ(CuKey(19, 10), ExtractUserKey(forward->GetInternalKey()).ToString());
  Add(19, 20, 1, 3, kTypeDeletion);
  forward->Next();
  ASSERT_TRUE(forward->Valid());
  ASSERT_EQ(CuKey(19, 20), ExtractUserKey(forward->GetInternalKey()).ToString());
  forward->Next();
  ASSERT_EQ(CuKey(19, 30), ExtractUserKey(forward->GetInternalKey()).ToString());
  Add(19, 40, 1, 4, kTypeDeletion);
  forward->Next();
  ASSERT_TRUE(forward->Valid());
  ASSERT_EQ(CuKey(19, 40), ExtractUserKey(forward->GetInternalKey()).ToString());

  Add(20, 10, 1, 5, kTypeDeletion);
  Add(20, 50, 1, 6, kTypeDeletion);
  std::unique_ptr<MemTableRep::Iterator> reverse(rep_->GetIterator());
  reverse->SeekToLast();
  Add(20, 40, 1, 7, kTypeDeletion);
  reverse->Prev();
  ASSERT_TRUE(reverse->Valid());
  ASSERT_EQ(CuKey(20, 40), ExtractUserKey(reverse->GetInternalKey()).ToString());
  reverse->Prev();
  ASSERT_EQ(CuKey(20, 10), ExtractUserKey(reverse->GetInternalKey()).ToString());
  reverse->Next();
  ASSERT_EQ(CuKey(20, 40), ExtractUserKey(reverse->GetInternalKey()).ToString());
}

TEST_F(DeltaCuRepTest, ReadLeafDirectoryGrowthKeepsActiveIterators) {
  for (uint32_t row = 0; row < 512; ++row)
    Add(19, row, 1, row + 1, kTypeDeletion);
  std::unique_ptr<MemTableRep::Iterator> it(rep_->GetIterator());
  it->SeekToLast();
  ASSERT_TRUE(it->Valid());
  const char* pinned = it->key();
  const std::string saved = it->GetInternalKey().ToString();
  // Grow through three directory roots while the cursor holds the old last
  // leaf. Crossing that boundary must reload the published directory root.
  for (uint32_t row = 512; row < 4096; ++row)
    Add(19, row, 1, row + 1, kTypeDeletion);
  for (uint32_t row = 511; row < 4096; ++row, it->Next()) {
    ASSERT_TRUE(it->Valid());
    ASSERT_EQ(CuKey(19, row), ExtractUserKey(it->GetInternalKey()).ToString());
  }
  ASSERT_FALSE(it->Valid());
  ASSERT_EQ(saved, GetLengthPrefixedSlice(pinned).ToString());
  it->SeekToLast();
  for (int row = 4095; row >= 0; --row, it->Prev()) {
    ASSERT_TRUE(it->Valid());
    ASSERT_EQ(CuKey(19, row), ExtractUserKey(it->GetInternalKey()).ToString());
  }
  ASSERT_FALSE(it->Valid());
}

TEST_F(DeltaCuRepTest, DataAndConsumeStreamsMergeAcrossDirectionChanges) {
  std::vector<const char*> entries;
  entries.push_back(Add(27, 10, 1, 10));
  entries.push_back(Add(27, 20, 1, 20, kTypeDeletion));
  entries.push_back(Add(27, 30, 1, 30));
  entries.push_back(Add(27, 40, 1, 40, kTypeDeletion));
  entries.push_back(Add(27, 50, 1, 50));
  std::sort(entries.begin(), entries.end(),
            [&](const char* a, const char* b) { return cmp_(a, b) < 0; });

  std::unique_ptr<MemTableRep::Iterator> iter(rep_->GetIterator());
  iter->SeekToFirst();
  for (size_t n = 0; n < entries.size(); ++n) {
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(0, cmp_(entries[n], iter->key()));
    if (n + 1 < entries.size()) {
      iter->Next();
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ(0, cmp_(entries[n + 1], iter->key()));
      iter->Prev();
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ(0, cmp_(entries[n], iter->key()));
      iter->Next();
    }
  }
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(0, cmp_(entries.back(), iter->key()));
  iter->Prev();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(0, cmp_(entries[entries.size() - 2], iter->key()));
  iter->Next();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(0, cmp_(entries.back(), iter->key()));
}

TEST_F(DeltaCuRepTest, SealedSingleSourceCursorsPreserveOrderingAndSpans) {
  for (ValueType type : {kTypeValue, kTypeDeletion}) {
    rep_.reset(factory_.CreateMemTableRep(cmp_, &arena_, nullptr, nullptr));
    std::vector<const char*> entries;
    for (uint64_t cu : {3U, 7U}) {
      for (uint32_t off : {300U, 0U, 255U, 1U, 256U, 40U}) {
        entries.push_back(Add(cu, off, 1, 20, type));
        entries.push_back(Add(cu, off, 2, 21, type));
      }
    }
    std::unique_ptr<MemTableRep::Iterator> older(rep_->GetIterator());
    older->SeekToFirst();
    rep_->MarkReadOnly();
    CheckOrder(entries);
    std::unique_ptr<MemTableRep::Iterator> sealed(rep_->GetIterator());
    std::sort(entries.begin(), entries.end(),
              [&](const char* a, const char* b) { return cmp_(a, b) < 0; });
    for (auto* expected : entries) {
      for (auto* it : {older.get(), sealed.get()}) {
        it->Seek(Slice(), expected);
        ASSERT_TRUE(it->Valid());
        ASSERT_EQ(0, cmp_(expected, it->key()));
        MemTableRep::ConsumeSpan span;
        ASSERT_EQ(type == kTypeDeletion, it->GetCurrentConsumeSpan(&span));
      }
    }
    Arena cursor_arena;
    auto* arena_cursor = rep_->GetIterator(&cursor_arena);
    arena_cursor->SeekToLast();
    ASSERT_TRUE(arena_cursor->Valid());
    ASSERT_EQ(0, cmp_(entries.back(), arena_cursor->key()));
    arena_cursor->~Iterator();
  }
}

TEST_F(DeltaCuRepTest, SealedMixedCursorsRepositionAcrossDirectionChanges) {
  std::vector<const char*> entries;
  for (uint64_t cu : {3U, 7U}) {
    for (uint32_t off : {300U, 0U, 255U, 1U, 256U, 40U}) {
      entries.push_back(Add(cu, off, 1, 20));
      entries.push_back(Add(cu, off, 1, 21, kTypeDeletion));
    }
  }
  std::unique_ptr<MemTableRep::Iterator> older(rep_->GetIterator());
  rep_->MarkReadOnly();
  CheckOrder(entries);
  std::sort(entries.begin(), entries.end(),
            [&](const char* a, const char* b) { return cmp_(a, b) < 0; });
  std::unique_ptr<MemTableRep::Iterator> sealed(rep_->GetIterator());
  for (auto* it : {older.get(), sealed.get()}) {
    it->SeekToFirst();
    for (size_t n = 0; n + 1 < entries.size(); ++n) {
      ASSERT_EQ(0, cmp_(entries[n], it->key()));
      it->Next();
      ASSERT_TRUE(it->Valid());
      ASSERT_EQ(0, cmp_(entries[n + 1], it->key()));
      it->Prev();
      ASSERT_TRUE(it->Valid());
      ASSERT_EQ(0, cmp_(entries[n], it->key()));
      it->Next();
    }
    it->SeekForPrev(Slice(), entries.back());
    ASSERT_EQ(0, cmp_(entries.back(), it->key()));
    it->Prev();
    ASSERT_EQ(0, cmp_(entries[entries.size() - 2], it->key()));
    it->Next();
    ASSERT_EQ(0, cmp_(entries.back(), it->key()));
  }
}

TEST_F(DeltaCuRepTest, MutableDataCursorStillObservesFirstConsume) {
  const char* first = Add(3, 10, 1, 1);
  const char* last = Add(3, 30, 1, 2);
  std::unique_ptr<MemTableRep::Iterator> cursor(rep_->GetIterator());
  cursor->Seek(Slice(), first);
  const char* middle = Add(3, 20, 1, 3, kTypeDeletion);
  cursor->Next();
  ASSERT_TRUE(cursor->Valid());
  ASSERT_EQ(0, cmp_(middle, cursor->key()));
  cursor->Next();
  ASSERT_TRUE(cursor->Valid());
  ASSERT_EQ(0, cmp_(last, cursor->key()));
}

TEST_F(DeltaCuRepTest, ConsumeOnlyFastPathTracksPerCuPresence) {
  ASSERT_FALSE(rep_->IsConsumeOnly());
  Add(19, 10, 1, 1, kTypeDeletion);
  ASSERT_TRUE(rep_->IsConsumeOnly());
  // Sticky rep-level presence flags must distinguish the first later DATA
  // record without losing the existing consume-only state prematurely.
  Add(19, 11, 2, 2, kTypeValue);
  ASSERT_FALSE(rep_->IsConsumeOnly());
  Add(20, 10, 1, 3, kTypeDeletion);
  ASSERT_FALSE(rep_->IsConsumeOnly());
}

TEST_F(DeltaCuRepTest, InlineOrderingKeepsDuplicateAndVersionChecks) {
  std::vector<const char*> entries;
  // Tail must follow sorted order, not insertion order. Later keys above it
  // take the one-comparison absence path; out-of-order duplicates still scan.
  for (uint32_t offset : {30U, 10U, 40U, 20U})
    entries.push_back(Add(25, offset, 1, 7));
  entries.push_back(Add(25, 80, 1, 8));
  for (uint32_t offset : {10U, 20U, 30U, 40U, 80U})
    Add(25, offset, 1, offset == 80 ? 8 : 7, kTypeValue, 200, false);
  // Different sequences/events remain distinct. The memtable comparator
  // deliberately ignores type for an otherwise identical key/sequence.
  entries.push_back(Add(25, 40, 1, 9));
  entries.push_back(Add(25, 40, 2, 9));
  Add(25, 40, 1, 7, kTypeDeletion, 0, false);
  entries.push_back(Add(25, 40, 1, 11, kTypeDeletion));
  Add(25, 40, 1, 11, kTypeDeletion, 0, false);
  entries.push_back(Add(25, 100, 1, 10, kTypeDeletion));
  entries.push_back(Add(25, 100, 1, 9));
  CheckOrder(entries);
}

TEST_F(DeltaCuRepTest, SixteenthBitSlabBoundaryPromotesBeforeReferenceWrap) {
  std::vector<const char*> entries;
  for (uint32_t row = 0; row < 128; ++row)
    entries.push_back(Add(19, row, 1, row + 1, kTypeValue, 512));
  CheckOrder(entries);
}

TEST_F(DeltaCuRepTest, EventVersionsDuplicatesAndLargeValues) {
  std::vector<const char*> entries;
  std::mt19937 random(31);
  for (uint32_t n = 0; n < 5000; ++n) {
    const uint32_t offset = random() % 300;
    entries.push_back(Add(n % 3, offset, n % 7, n + 1,
                          n % 4 ? kTypeValue : kTypeDeletion,
                          n % 111 ? 7 : 70000));
  }
  Add(500, 0, 1, 10000);
  Add(500, 0, 1, 10000, kTypeValue, 200, false);
  // Keep the first duplicate's logical entry in the ordering oracle.
  InternalKey target(CuKey(500, 0), 10000, kTypeValue);
  std::unique_ptr<MemTableRep::Iterator> i(rep_->GetIterator());
  i->Seek(target.Encode(), nullptr);
  ASSERT_TRUE(i->Valid());
  entries.push_back(i->key());
  CheckOrder(entries);
}

TEST_F(DeltaCuRepTest, IteratorSurvivesComplexPagePublication) {
  Add(1, 1, 1, 1);
  Add(1, 2, 1, 2);
  std::unique_ptr<MemTableRep::Iterator> i(rep_->GetIterator());
  i->SeekToFirst();
  ASSERT_TRUE(i->Valid());
  Add(1, 1, 2, 3);
  i->Next();
  ASSERT_TRUE(i->Valid());
  ASSERT_EQ(CuKey(1, 1, 2),
            ExtractUserKey(GetLengthPrefixedSlice(i->key())).ToString());
  i->Next();
  ASSERT_TRUE(i->Valid());
  ASSERT_EQ(CuKey(1, 2),
            ExtractUserKey(GetLengthPrefixedSlice(i->key())).ToString());
  i->Next();
  ASSERT_FALSE(i->Valid());
}

TEST_F(DeltaCuRepTest,
       OverflowMergesDirectEntriesWithVersionsAndDirectionChanges) {
  std::vector<const char*> entries;
  for (unsigned row = 0; row < 512; ++row)
    entries.push_back(Add(1, row, 1, row + 1));
  for (unsigned row = 0; row < 512; row += 3) {
    entries.push_back(Add(1, row, 1, 2000 + row, kTypeDeletion, 0));
    entries.push_back(Add(1, row, 0, 3000 + row));
    entries.push_back(Add(1, row, 2, 4000 + row));
  }
  // Reject exact duplicates from either stream without rebuilding the base.
  Add(1, 0, 1, 1, kTypeValue, 200, false);
  Add(1, 0, 1, 2000, kTypeDeletion, 0, false);
  CheckOrder(entries);
  std::sort(entries.begin(), entries.end(),
            [&](const char* a, const char* b) { return cmp_(a, b) < 0; });
  std::unique_ptr<MemTableRep::Iterator> it(rep_->GetIterator());
  for (size_t n = 1; n + 1 < entries.size(); ++n) {
    it->Seek(Slice(), entries[n]);
    it->Prev();
    ASSERT_TRUE(it->Valid());
    ASSERT_EQ(cmp_(it->key(), entries[n - 1]), 0);
    it->Next();
    ASSERT_TRUE(it->Valid());
    ASSERT_EQ(cmp_(it->key(), entries[n]), 0);
    it->Next();
    ASSERT_TRUE(it->Valid());
    ASSERT_EQ(cmp_(it->key(), entries[n + 1]), 0);
    it->Prev();
    ASSERT_TRUE(it->Valid());
    ASSERT_EQ(cmp_(it->key(), entries[n]), 0);
  }
}

TEST_F(DeltaCuRepTest, ComplexPageKeepsUnusedSlotsInDirectStorage) {
  size_t overflow_attempts = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "DeltaCuRep::PageOverflow:Insert", [&](void*) { ++overflow_attempts; });
  SyncPoint::GetInstance()->EnableProcessing();

  std::vector<const char*> entries;
  // Fill the CU's inline entries, then add two versions at one paged offset
  // to promote that page to its overflow skiplist.
  entries.push_back(Add(55, 0, 1, 1));
  entries.push_back(Add(55, 0, 2, 2));
  entries.push_back(Add(55, 1, 1, 3));
  entries.push_back(Add(55, 2, 1, 4));
  entries.push_back(Add(55, 0, 3, 5));
  entries.push_back(Add(55, 0, 4, 6));
  ASSERT_EQ(1U, overflow_attempts);

  // Once a page is complex, its previously unused offsets still occupy the
  // direct page slots. Only the second value for an offset needs a skiplist
  // node, avoiding page-wide promotion of all later inserts.
  for (uint32_t row = 1; row < 100; ++row)
    entries.push_back(Add(55, row, 10 + row, 100 + row));
  ASSERT_EQ(1U, overflow_attempts);
  entries.push_back(Add(55, 1, 1001, 10000));
  ASSERT_EQ(2U, overflow_attempts);

  // Both a direct base value and an overflow version retain exact duplicate
  // rejection after the storage split.
  Add(55, 1, 10 + 1, 100 + 1, kTypeValue, 200, false);
  Add(55, 1, 1001, 10000, kTypeValue, 200, false);
  EXPECT_EQ(3U, overflow_attempts);

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  CheckOrder(entries);
}

TEST_F(DeltaCuRepTest, RandomSeekContinuesAlongTheExactOrderedSuffix) {
  std::vector<const char*> entries;
  for (unsigned row = 0; row < 512; ++row) {
    entries.push_back(Add(1, row, 1, row + 1));
    if (row % 5 == 0)
      entries.push_back(Add(1, row, 1, row + 1000, kTypeDeletion, 0));
  }
  std::sort(entries.begin(), entries.end(),
            [&](const char* a, const char* b) { return cmp_(a, b) < 0; });
  std::unique_ptr<MemTableRep::Iterator> it(rep_->GetIterator());
  for (unsigned sample = 0; sample < 500; ++sample) {
    it->RandomSeek();
    ASSERT_TRUE(it->Valid());
    auto expected = std::lower_bound(
        entries.begin(), entries.end(), it->key(),
        [&](const char* a, const char* b) { return cmp_(a, b) < 0; });
    for (; expected != entries.end(); ++expected, it->Next()) {
      ASSERT_TRUE(it->Valid());
      ASSERT_EQ(cmp_(it->key(), *expected), 0);
    }
    ASSERT_FALSE(it->Valid());
  }
}

TEST_F(DeltaCuRepTest, FirstExtraVersionHasBoundedAllocationWorkForAFullPage) {
  class AllocationProbe : public Allocator {
   public:
    explicit AllocationProbe(Allocator* target) : target_(target) {}
    char* Allocate(size_t bytes) override {
      ++calls;
      requested += bytes;
      return target_->Allocate(bytes);
    }
    char* AllocateAligned(size_t bytes, size_t huge_page_size = 0,
                          Logger* logger = nullptr) override {
      ++calls;
      requested += bytes;
      return target_->AllocateAligned(bytes, huge_page_size, logger);
    }
    size_t BlockSize() const override { return target_->BlockSize(); }
    size_t calls = 0, requested = 0;

   private:
    Allocator* target_;
  } probe(&arena_);
  rep_.reset(factory_.CreateMemTableRep(cmp_, &probe, nullptr, nullptr));
  std::vector<const char*> entries;
  entries.push_back(Add(2, 0, 1, 1));
  // A small CU starts with a bounded payload slab instead of reserving the
  // full 4 KiB page buffer before its occupancy is known.
  ASSERT_LT(probe.requested, 3072U);
  for (unsigned row = 0; row < 256; ++row)
    entries.push_back(Add(1, row, 1, row + 1));
  const auto calls = probe.calls, bytes = probe.requested;
  entries.push_back(Add(1, 127, 1, 2000, kTypeDeletion, 0));
  // Budget includes the new record, ordered-stream header/head/splice and
  // its first node, even at maximum random height. Reindexing 256 old
  // entries would exceed both bounds. No counters exist in production.
  ASSERT_LE(probe.calls - calls, 6U);
  ASSERT_LE(probe.requested - bytes, 1024U);
  CheckOrder(entries);
  rep_.reset();
}

TEST_F(DeltaCuRepTest, AbortedAllocationDoesNotBlockTheNextWriter) {
  auto key = CuKey(1, 1);
  char* buf;
  MemTableRep::AllocationContext context;
  auto handle =
      rep_->EncodeEntry(247, key, std::string(200, 'v'),
                        PackSequenceAndType(1, kTypeValue), &buf, &context);
  rep_->AbortAllocation(handle);
  CheckOrder({Add(1, 1, 1, 1)});
}

TEST_F(DeltaCuRepTest, ConcurrentWritersAndReader) {
  std::atomic<unsigned> finished{0};
  std::vector<std::thread> writers;
  for (unsigned thread = 0; thread < 4; ++thread) {
    writers.emplace_back([&, thread] {
      for (unsigned n = 0; n < 4000; ++n)
        Add(n % 2, n % 700, thread, uint64_t(thread) * 10000 + n + 1);
      ++finished;
    });
  }
  std::unique_ptr<MemTableRep::Iterator> i(rep_->GetIterator());
  while (finished.load() != 4) {
    i->SeekToFirst();
    std::string previous;
    while (i->Valid()) {
      auto current = GetLengthPrefixedSlice(i->key()).ToString();
      if (!previous.empty()) {
        EXPECT_LT(cmp_.comparator.Compare(previous, current), 0);
      }
      previous = current;
      i->Next();
    }
  }
  for (auto& w : writers) w.join();
  size_t count = 0;
  for (i->SeekToFirst(); i->Valid(); i->Next()) ++count;
  ASSERT_EQ(16000, count);
}

TEST_F(DeltaCuRepTest, ReverseFromInlineOnlyLastCuCrossesEarlierPagedCus) {
  std::vector<std::string> keys;
  for (uint64_t cu : {1ULL, 3ULL, 5ULL}) {
    for (uint32_t offset = 0; offset < (cu == 5 ? 1U : 64U); ++offset) {
      keys.push_back(GetLengthPrefixedSlice(Add(cu, offset, 1, 7)).ToString());
    }
  }
  std::unique_ptr<MemTableRep::Iterator> it(rep_->GetIterator());
  it->SeekToFirst();
  while (it->Valid()) it->Next();
  it->SeekToLast();
  for (auto key = keys.rbegin(); key != keys.rend(); ++key) {
    ASSERT_TRUE(it->Valid()) << "remaining=" << std::distance(key, keys.rend());
    ASSERT_EQ(*key, GetLengthPrefixedSlice(it->key()).ToString());
    it->Prev();
  }
  ASSERT_FALSE(it->Valid());
  auto upper = CuKey(6, 0);
  upper.resize(8);
  upper[7] = char(uint8_t(upper[7]) + 1);
  InternalKey boundary(upper, 0, kTypeValue);
  it->SeekForPrev(boundary.Encode(), nullptr);
  for (auto key = keys.rbegin(); key != keys.rend(); ++key) {
    ASSERT_TRUE(it->Valid())
        << "remaining-from-prefix=" << std::distance(key, keys.rend());
    ASSERT_EQ(*key, GetLengthPrefixedSlice(it->key()).ToString());
    it->Prev();
  }
  ASSERT_FALSE(it->Valid());
}

TEST_F(DeltaCuRepTest, MissingAndPrefixSeeksMatchSortedOracle) {
  std::vector<std::string> sorted;
  for (uint64_t cu : {1ULL, 4ULL, 200ULL})
    for (uint32_t off : {1U, 255U, 256U, 65537U, 0xffffffffU}) {
      auto* entry = Add(cu, off, 2, 7);
      sorted.push_back(GetLengthPrefixedSlice(entry).ToString());
    }
  std::sort(sorted.begin(), sorted.end(), [&](const auto& a, const auto& b) {
    return cmp_.comparator.Compare(a, b) < 0;
  });
  std::unique_ptr<MemTableRep::Iterator> i(rep_->GetIterator());
  for (uint64_t cu : {0ULL, 1ULL, 2ULL, 4ULL, 200ULL, 201ULL})
    for (uint32_t off : {0U, 1U, 100U, 255U, 256U, 300U, 0xffffffffU})
      for (size_t length : {size_t{8}, size_t{16}, size_t{20}, size_t{28}}) {
        auto user = CuKey(cu, off);
        user.resize(length);
        InternalKey key(user, 8, kTypeValue);
        auto lower =
            std::lower_bound(sorted.begin(), sorted.end(), key.Encode(),
                             [&](const auto& a, const Slice& b) {
                               return cmp_.comparator.Compare(a, b) < 0;
                             });
        i->Seek(key.Encode(), nullptr);
        ASSERT_EQ(lower != sorted.end(), i->Valid());
        if (i->Valid()) {
          ASSERT_EQ(*lower, GetLengthPrefixedSlice(i->key()).ToString());
        }
        auto upper =
            std::upper_bound(sorted.begin(), sorted.end(), key.Encode(),
                             [&](const Slice& a, const auto& b) {
                               return cmp_.comparator.Compare(a, b) < 0;
                             });
        i->SeekForPrev(key.Encode(), nullptr);
        ASSERT_EQ(upper != sorted.begin(), i->Valid());
        if (i->Valid()) {
          ASSERT_EQ(*std::prev(upper),
                    GetLengthPrefixedSlice(i->key()).ToString());
        }
      }
}

TEST_F(DeltaCuRepTest, OriginalBatchBoundSkipsOnlyImpossibleDataDuplicates) {
  std::vector<const char*> expected;
  for (uint32_t off = 0; off < 2048; ++off)
    expected.push_back(Add(1, off, 1, 10));
  uint64_t original_sequence = 11;
  MemTableRep::BatchContext storage;
  void* batch = rep_->BeginBatchContext(&storage, &original_sequence);
  size_t probes = 0, windows = 0;
  SyncPoint::GetInstance()->SetCallBack("DeltaCuRep::Data:DuplicateProbe",
                                        [&](void*) { ++probes; });
  SyncPoint::GetInstance()->SetCallBack("DeltaCuRep::Data:WindowLookup",
                                        [&](void*) { ++windows; });
  SyncPoint::GetInstance()->EnableProcessing();
  for (uint32_t off = 0; off < 2048; ++off)
    expected.push_back(Add(1, off, 1, 11, kTypeDeletion, 0, true, batch));
  Add(1, 100, 1, 11, kTypeDeletion, 0, false, batch);
  EXPECT_EQ(0U, probes);
  EXPECT_EQ(0U, windows);
  // Once this scope writes data, same-sequence Put/Delete must be probed.
  expected.push_back(Add(1, 2050, 1, 11, kTypeValue, 200, true, batch));
  Add(1, 2050, 1, 11, kTypeDeletion, 0, false, batch);
  EXPECT_EQ(2U, probes);
  rep_->EndBatchContext(batch);
  original_sequence = 12;
  batch = rep_->BeginBatchContext(&storage, &original_sequence);
  expected.push_back(Add(1, 100, 1, 12, kTypeDeletion, 0, true, batch));
  EXPECT_EQ(2U, probes);
  // A replayed identity at or below the previous bound still probes data,
  // and the consume index still rejects an existing Delete identity.
  Add(1, 100, 1, 11, kTypeDeletion, 0, false, batch);
  Add(1, 101, 1, 10, kTypeDeletion, 0, false, batch);
  EXPECT_EQ(4U, probes);
  EXPECT_EQ(1U, windows);
  rep_->EndBatchContext(batch);
  // An aborted standalone encoding can only overestimate the bound.
  char* encoded;
  MemTableRep::AllocationContext context;
  auto handle = rep_->EncodeEntry(247, CuKey(1, 2051), std::string(200, 'v'),
                                  PackSequenceAndType(100, kTypeValue),
                                  &encoded, &context, nullptr);
  rep_->AbortAllocation(handle);
  original_sequence = 50;
  batch = rep_->BeginBatchContext(&storage, &original_sequence);
  expected.push_back(Add(1, 102, 1, 50, kTypeDeletion, 0, true, batch));
  EXPECT_EQ(5U, probes);
  EXPECT_EQ(2U, windows);
  rep_->EndBatchContext(batch);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  CheckOrder(expected);
}

TEST_F(DeltaCuRepTest, FreshDataSkipsOnlyOlderSequenceDuplicateProbes) {
  std::vector<const char*> expected;
  for (uint32_t off = 0; off < 5; ++off)
    expected.push_back(Add(1, off, 100 + off, 10));
  expected.push_back(Add(1, 7, 107, 10, kTypeDeletion));

  uint64_t original_sequence = 11;
  MemTableRep::BatchContext storage;
  void* batch = rep_->BeginBatchContext(&storage, &original_sequence);
  size_t probes = 0;
  SyncPoint::GetInstance()->SetCallBack("DeltaCuRep::Data:DuplicateProbe",
                                        [&](void*) { ++probes; });
  SyncPoint::GetInstance()->EnableProcessing();

  expected.push_back(Add(1, 5, 105, 11, kTypeValue, 200, true, batch));
  EXPECT_EQ(0U, probes);
  // A repeated internal key at the same sequence is not fresh. This also
  // covers seq_per_batch callers, where multiple operations share a sequence.
  Add(1, 5, 105, 11, kTypeValue, 200, false, batch);
  EXPECT_EQ(1U, probes);
  // A later per-key sequence is beyond every entry already installed in this
  // CU during the batch and can take the duplicate-free path again.
  expected.push_back(Add(1, 6, 106, 12, kTypeValue, 200, true, batch));
  EXPECT_EQ(1U, probes);

  rep_->EndBatchContext(batch);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  CheckOrder(expected);
}

TEST_F(DeltaCuRepTest, PageWindowCopiesCompactFactsWithoutWaitingForWriter) {
  const auto cu = CuKey(17, 0);
  SpinMutex writer;
  DeltaCuConsumeIndex index(&arena_, cu.data(), 0, &writer);
  for (unsigned row = 0; row < 1024; ++row) {
    if (row % 2 == 0) {
      ASSERT_TRUE(index.Add(CuKey(17, row, 3), 7, nullptr));
    }
    ASSERT_TRUE(index.Add(CuKey(17, row, 5), 9, nullptr));
  }
  std::vector<DeltaCuConsumeIndex::Span> spans;
  bool captured = false;
  writer.lock();
  ASSERT_OK(index.TrySnapshotWindow(256, 511, &spans, &captured));
  writer.unlock();
  ASSERT_FALSE(captured);
  ASSERT_OK(index.TrySnapshotWindow(256, 511, &spans, &captured));
  ASSERT_TRUE(captured);
  for (unsigned row = 256; row < 512; ++row) {
    for (unsigned event : {3U, 5U}) {
      bool found = false;
      for (const auto& span : spans)
        if (span.EventAt(row) == event && span.first <= row && row <= span.last)
          found = true;
      ASSERT_EQ(event == 5 || row % 2 == 0, found);
    }
  }
  // A protected window keeps full original endpoints for checksum validation,
  // rather than constructing a partial span with invented checksums.
  DeltaCuConsumeIndex protected_index(&arena_, cu.data(), 8);
  for (unsigned row = 0; row < 512; ++row) {
    const auto key = CuKey(17, row);
    char checksum[8];
    EncodeFixed64(checksum, ProtectionInfo64()
                                .ProtectKVO(key, Slice(), kTypeDeletion)
                                .ProtectS(11)
                                .GetVal());
    ASSERT_TRUE(protected_index.Add(key, 11, checksum));
  }
  ASSERT_OK(protected_index.TrySnapshotWindow(256, 511, &spans, &captured));
  ASSERT_TRUE(captured);
  ASSERT_EQ(1U, spans.size());
  ASSERT_EQ(0U, spans[0].first);
  ASSERT_EQ(511U, spans[0].last);
}

TEST_F(DeltaCuRepTest, ExactRamHistorySkipsUnrelatedEventsAndRunFragments) {
  const auto prefix = CuKey(7, 0);
  DeltaCuConsumeIndex index(&arena_, prefix.data(), 0);
  // Many fragments, but only three publication histories for this event.
  for (SequenceNumber seq : {3U, 7U, 11U})
    for (uint32_t off = 0; off < 8192; off += 2)
      ASSERT_TRUE(index.Add(CuKey(7, off, 9), seq, nullptr));
  for (uint64_t event = 10; event < 100; ++event)
    ASSERT_TRUE(index.Add(CuKey(7, 100, event), 13, nullptr));
  size_t groups = 0;
  SyncPoint::GetInstance()->SetCallBack("DeltaCuConsumeIndex::History:Group",
                                        [&](void*) { ++groups; });
  SyncPoint::GetInstance()->EnableProcessing();
  std::vector<DeltaCuConsumeIndex::Span> history;
  ASSERT_OK(index.SnapshotHistory(CuKey(7, 100, 9), 10, &history));
  EXPECT_EQ(2U, groups);
  ASSERT_EQ(2U, history.size());
  EXPECT_EQ(7U, history[0].sequence);
  EXPECT_EQ(3U, history[1].sequence);
  EXPECT_EQ(100U, history[0].first);
  EXPECT_EQ(100U, history[0].last);
  ASSERT_OK(index.SnapshotHistory(CuKey(7, 101, 9), 10, &history));
  EXPECT_TRUE(history.empty());
  EXPECT_EQ(4U, groups);
  ASSERT_OK(
      index.SnapshotHistory(CuKey(7, 100, 8), kMaxSequenceNumber, &history));
  EXPECT_TRUE(history.empty());
  EXPECT_EQ(4U, groups);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

TEST_F(DeltaCuRepTest, LatestHistoryStopsAtSequenceLowerBound) {
  const std::string cu = CuKey(8, 0).substr(0, 16);
  DeltaCuConsumeIndex index(&arena_, cu.data(), 0);
  for (SequenceNumber sequence = 1; sequence <= 64; ++sequence)
    ASSERT_TRUE(index.Add(CuKey(8, 7, 3), sequence, nullptr));
  EXPECT_FALSE(index.MayContainSequence(0));
  EXPECT_FALSE(index.Contains(CuKey(8, 7, 3), 0));
  EXPECT_TRUE(index.MayContainSequence(1));
  EXPECT_TRUE(index.MayContainSequence(64));
  EXPECT_FALSE(index.MayContainSequence(65));
  size_t groups = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "DeltaCuConsumeIndex::LatestHistory:Group", [&](void*) { ++groups; });
  SyncPoint::GetInstance()->EnableProcessing();
  SequenceNumber found_sequence = 0;
  bool found = false;
  ASSERT_OK(
      index.LatestHistory(CuKey(8, 7, 3), 60, 64, &found_sequence, &found));
  ASSERT_TRUE(found);
  ASSERT_EQ(64U, found_sequence);
  EXPECT_LE(groups, 5U);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

TEST_F(DeltaCuRepTest, LatestHistorySeeksPastNewerHighEntropyVersions) {
  const std::string cu = CuKey(10, 0).substr(0, 16);
  DeltaCuConsumeIndex index(&arena_, cu.data(), 0);
  for (SequenceNumber sequence = 1; sequence <= 256; ++sequence)
    ASSERT_TRUE(index.Add(CuKey(10, 7, 4), sequence, nullptr));

  size_t visited = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "DeltaCuConsumeIndex::LatestHistory:Visit", [&](void*) { ++visited; });
  SyncPoint::GetInstance()->EnableProcessing();
  SequenceNumber found_sequence = 0;
  bool found = false;
  ASSERT_OK(
      index.LatestHistory(CuKey(10, 7, 4), 0, 8, &found_sequence, &found));
  ASSERT_TRUE(found);
  ASSERT_EQ(8U, found_sequence);
  EXPECT_EQ(8U, visited);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

TEST_F(DeltaCuRepTest, CoverageProofRequiresExactIdentityAndCompleteRange) {
  const std::string cu(16, 'c');
  const std::string event(8, 'e');
  DeltaCuConsumeIndex index(&arena_, cu.data(), 0);
  for (uint32_t offset = 100; offset <= 103; ++offset)
    ASSERT_TRUE(index.Add(CuKey(1, offset, 0x6565656565656565), 42, nullptr));
  ASSERT_TRUE(index.Add(CuKey(1, 99, 0x6565656565656565), 41, nullptr));
  DeltaCuConsumeIndex::CoverageProof proof;
  ASSERT_TRUE(index.BuildCoverageProof(event, 42, 100, 103, 7, 200, &proof));
  EXPECT_EQ(4U, proof.entries());
  EXPECT_TRUE(proof.CanApply(cu, event, 42, 102, 7, 200));
  EXPECT_FALSE(proof.CanApply(cu, event, 42, 102, 8, 200));
  EXPECT_FALSE(proof.CanApply(cu, event, 42, 102, 7, 199));
  EXPECT_FALSE(proof.Covers(cu, event, 43, 102));

  EXPECT_FALSE(index.BuildCoverageProof(event, 42, 99, 103, 7, 200, &proof));
  EXPECT_FALSE(index.BuildCoverageProof(event, 42, 100, 103, 0, 200, &proof));

  ASSERT_TRUE(
      index.Add(CuKey(1, UINT32_MAX - 1, 0x6565656565656565), 43, nullptr));
  ASSERT_TRUE(index.Add(CuKey(1, UINT32_MAX, 0x6565656565656565), 43, nullptr));
  ASSERT_TRUE(index.BuildCoverageProof(event, 43, UINT32_MAX - 1, UINT32_MAX, 7,
                                       200, &proof));
  EXPECT_EQ(2U, proof.entries());
  EXPECT_TRUE(proof.Covers(cu, event, 43, UINT32_MAX));

  // Dense, holey groups use the bitmap representation. Coverage checks must
  // validate only the requested bit range, including ranges crossing words.
  DeltaCuConsumeIndex bitmap_index(&arena_, cu.data(), 0);
  for (uint32_t offset = 0; offset <= 126; offset += 2) {
    ASSERT_TRUE(
        bitmap_index.Add(CuKey(1, offset, 0x6565656565656565), 44, nullptr));
  }
  for (uint32_t offset = 129; offset <= 135; ++offset) {
    ASSERT_TRUE(
        bitmap_index.Add(CuKey(1, offset, 0x6565656565656565), 44, nullptr));
  }
  ASSERT_TRUE(
      bitmap_index.BuildCoverageProof(event, 44, 129, 135, 9, 300, &proof));
  EXPECT_EQ(7U, proof.entries());
  EXPECT_FALSE(
      bitmap_index.BuildCoverageProof(event, 44, 127, 130, 9, 300, &proof));
}

TEST_F(DeltaCuRepTest, ConsumeBitmapExpandsLeftAcrossWordBoundaries) {
  const auto cu = CuKey(11, 0);
  constexpr uint64_t kEvent = 0x6565656565656565;
  constexpr SequenceNumber kSequence = 44;
  DeltaCuConsumeIndex index(&arena_, cu.data(), 0);

  // The first few separated points promote this dense group to a bitmap.
  // Extending it left then shifts existing bits across multiple bitmap words.
  for (uint32_t offset = 100; offset <= 226; offset += 2) {
    ASSERT_TRUE(index.Add(CuKey(11, offset, kEvent), kSequence, nullptr));
  }
  for (uint32_t offset = 98;; offset -= 2) {
    ASSERT_TRUE(index.Add(CuKey(11, offset, kEvent), kSequence, nullptr));
    if (offset == 0) break;
  }

  for (uint32_t offset = 0; offset <= 226; ++offset) {
    EXPECT_EQ((offset & 1) == 0,
              index.Contains(CuKey(11, offset, kEvent), kSequence));
  }
  EXPECT_EQ(114U, index.NumEntries());
  std::vector<DeltaCuConsumeIndex::Span> spans;
  ASSERT_OK(index.Snapshot(&spans));
  EXPECT_EQ(114U, spans.size());
}

TEST_F(DeltaCuRepTest, ConsumeBitmapChecksAndSetsLongSpansByWord) {
  const auto cu = CuKey(12, 0);
  constexpr uint64_t kEvent = 0x6565656565656565;
  constexpr SequenceNumber kSequence = 45;
  DeltaCuConsumeIndex index(&arena_, cu.data(), 0);
  for (uint32_t offset = 0; offset <= 126; offset += 2) {
    ASSERT_TRUE(index.Add(CuKey(12, offset, kEvent), kSequence, nullptr));
  }

  DeltaCuConsumeIndex::Span run{};
  const auto event_key = CuKey(12, 0, kEvent);
  memcpy(run.event.data(), event_key.data() + 20, 8);
  run.sequence = kSequence;
  run.first = 129;
  run.last = 255;
  ASSERT_TRUE(index.AddSpanLocked(run));
  EXPECT_FALSE(index.AddSpanLocked(
      DeltaCuConsumeIndex::Span{run.event, kSequence, 126, 130, 0, 0}));

  for (uint32_t offset = 0; offset <= 255; ++offset) {
    EXPECT_EQ((offset <= 126 && (offset & 1) == 0) ||
                  (offset >= 129 && offset <= 255),
              index.Contains(CuKey(12, offset, kEvent), kSequence));
  }
  EXPECT_EQ(191U, index.NumEntries());
  std::vector<DeltaCuConsumeIndex::Span> spans;
  ASSERT_OK(index.Snapshot(&spans));
  EXPECT_EQ(65U, spans.size());
}

TEST_F(DeltaCuRepTest, ConsumeStatsSeparateStoredEntriesFromRuns) {
  const auto cu = CuKey(14, 0);
  constexpr uint64_t kEvent = 0x6565656565656565;
  constexpr SequenceNumber kSequence = 66;
  DeltaCuConsumeIndex index(&arena_, cu.data(), 0);
  DeltaCuConsumeIndex::Span run{};
  memcpy(run.event.data(), CuKey(14, 0, kEvent).data() + 20, 8);
  run.sequence = kSequence;
  run.first = 10;
  run.last = 19;
  ASSERT_TRUE(index.AddSpanLocked(run));
  run.first = 1000;
  run.last = 1009;
  ASSERT_TRUE(index.AddSpanLocked(run));

  auto stats = index.GetStats();
  EXPECT_EQ(1U, stats.groups);
  EXPECT_EQ(20U, stats.entries);
  EXPECT_EQ(2U, stats.runs);
  EXPECT_EQ(0U, stats.bitmap_groups);

  // A second event/sequence group: one contiguous run plus a dense holey
  // suffix that promotes to a bitmap. Bitmap groups store no RunSpan units.
  DeltaCuConsumeIndex::Span second = run;
  second.sequence = kSequence + 1;
  second.first = 400;
  second.last = 409;
  ASSERT_TRUE(index.AddSpanLocked(second));
  for (uint32_t offset = 410; offset <= 472; offset += 2) {
    DeltaCuConsumeIndex::Span point = second;
    point.first = point.last = offset;
    ASSERT_TRUE(index.AddSpanLocked(point));
  }

  stats = index.GetStats();
  EXPECT_EQ(2U, stats.groups);
  EXPECT_EQ(62U, stats.entries);
  EXPECT_EQ(2U, stats.runs);
  EXPECT_EQ(1U, stats.bitmap_groups);
}

TEST_F(DeltaCuRepTest, ConsumeSparseRunsSeekOutOfOrderInsertions) {
  const auto cu = CuKey(13, 0);
  constexpr uint64_t kEvent = 0x6565656565656565;
  constexpr SequenceNumber kSequence = 55;
  DeltaCuConsumeIndex index(&arena_, cu.data(), 8);
  auto add = [&](uint32_t offset) {
    const auto key = CuKey(13, offset, kEvent);
    char checksum[8];
    EncodeFixed64(checksum, ProtectionInfo64()
                                .ProtectKVO(key, Slice(), kTypeDeletion)
                                .ProtectS(kSequence)
                                .GetVal());
    return index.Add(key, kSequence, checksum);
  };

  // Checksum protection keeps this sparse group as sorted runs instead of a
  // bitmap. The second pass inserts between many existing runs in reverse.
  for (uint32_t offset = 0; offset < 256; offset += 4) {
    ASSERT_TRUE(add(offset));
  }
  for (uint32_t offset = 255;; --offset) {
    if (offset % 4 != 0) {
      ASSERT_TRUE(add(offset));
    }
    if (offset == 0) break;
  }
  EXPECT_FALSE(add(252));

  for (uint32_t offset = 0; offset < 256; ++offset) {
    EXPECT_TRUE(index.Contains(CuKey(13, offset, kEvent), kSequence));
  }
  EXPECT_EQ(256U, index.NumEntries());
  std::vector<DeltaCuConsumeIndex::Span> spans;
  ASSERT_OK(index.Snapshot(&spans));
  ASSERT_EQ(1U, spans.size());
  EXPECT_EQ(0U, spans.front().first);
  EXPECT_EQ(255U, spans.front().last);
}

TEST_F(DeltaCuRepTest, ExactRamGetMergesOnlyRequestedKeyHistory) {
  const auto user = CuKey(1, 100, 4);
  std::vector<const char*> entries;
  for (SequenceNumber seq : {1U, 6U, 13U})
    entries.push_back(Add(1, 100, 4, seq, kTypeValue, 200));
  for (SequenceNumber seq : {0U, 3U, 9U, 15U}) {
    for (uint32_t off = 0; off < 200; ++off) {
      auto* entry = Add(1, off, 4, seq, kTypeDeletion);
      if (off == 100) entries.push_back(entry);
    }
  }
  Add(1, 100, 3, 17, kTypeDeletion);
  Add(1, 100, 5, 18, kTypeDeletion);
  Add(2, 100, 4, 19, kTypeDeletion);
  std::sort(entries.begin(), entries.end(),
            [&](auto* a, auto* b) { return cmp_(a, b) < 0; });
  auto callback = [](void* p, const char* entry) -> bool {
    static_cast<std::vector<std::string>*>(p)->push_back(
        GetLengthPrefixedSlice(entry).ToString());
    return true;
  };
  for (SequenceNumber seq : {0U, 1U, 2U, 3U, 6U, 8U, 9U, 14U, 20U}) {
    LookupKey lookup(user, seq);
    std::vector<std::string> got, expected;
    for (auto* entry : entries)
      if (GetInternalKeySeqno(GetLengthPrefixedSlice(entry)) <= seq)
        expected.push_back(GetLengthPrefixedSlice(entry).ToString());
    Status status;
    rep_->Get(lookup, &got, callback, &status);
    ASSERT_OK(status);
    ASSERT_EQ(expected, got);
  }
  for (const auto& absent : {CuKey(0, 100, 4), CuKey(1, 100, 6),
                             CuKey(1, std::numeric_limits<uint32_t>::max(),
                                   std::numeric_limits<uint64_t>::max()),
                             CuKey(3, 100, 4)}) {
    LookupKey lookup(absent, 30);
    std::vector<std::string> got;
    Status status;
    rep_->Get(lookup, &got, callback, &status);
    ASSERT_OK(status);
    ASSERT_TRUE(got.empty());
  }
}

TEST_F(DeltaCuRepTest, PrivateBatchInstallsOnlyActualConsumeRuns) {
  MemTableRep::BatchContext storage;
  void* batch = rep_->BeginBatchContext(&storage);
  size_t installed = 0;
  SyncPoint::GetInstance()->SetCallBack("DeltaCuConsumeIndex::Span:Installed",
                                        [&](void*) { ++installed; });
  SyncPoint::GetInstance()->EnableProcessing();
  std::vector<const char*> expected;
  for (uint32_t off = 0; off < 60000; ++off)
    expected.push_back(Add(1, off, 1, 5, kTypeDeletion, 0, true, batch));
  EXPECT_EQ(0U, installed);
  // A duplicate in the still-private interval must not install anything.
  Add(1, 123, 1, 5, kTypeDeletion, 0, false, batch);
  EXPECT_EQ(0U, installed);
  // A Put closes the pending span before its cross-channel duplicate check.
  Add(1, 123, 1, 5, kTypeValue, 200, false, batch);
  EXPECT_EQ(1U, installed);
  expected.push_back(Add(1, 123, 1, 6, kTypeValue, 200, true, batch));
  for (uint32_t off = 0xfffffffeU;; ++off) {
    expected.push_back(Add(1, off, 2, 8, kTypeDeletion, 0, true, batch));
    if (off == UINT32_MAX) break;
  }
  EXPECT_EQ(1U, installed);
  rep_->EndBatchContext(batch);
  EXPECT_EQ(2U, installed);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  CheckOrder(expected);
}

TEST_F(DeltaCuRepTest, RunTransportExportsOneRunWithoutChangingLegacySpans) {
  MemTableRep::BatchContext storage;
  uint64_t original = 7;
  void* batch = rep_->BeginBatchContext(&storage, &original);
  for (uint32_t off = 100; off < 400; ++off)
    Add(7, off, 1000 + off, 7, kTypeDeletion, 0, true, batch);
  rep_->EndBatchContext(batch);
  std::vector<MemTableRep::ConsumeRun> runs;
  ASSERT_TRUE(rep_->GetConsumeRuns(&runs));
  ASSERT_EQ(1U, runs.size());
  ASSERT_TRUE(runs[0].affine);
  ASSERT_FALSE(runs[0].exact_coverage);
  ASSERT_EQ(100U, runs[0].first);
  ASSERT_EQ(399U, runs[0].last);
  ASSERT_EQ(7U, runs[0].sequence);
  std::vector<MemTableRep::ConsumeSpan> points;
  ASSERT_TRUE(rep_->GetConsumeSpans(&points));
  ASSERT_EQ(300U, points.size());
  for (size_t n = 0; n < points.size(); ++n) {
    char event[8];
    runs[0].EncodeEventAt(event, points[n].first);
    ASSERT_EQ(std::string(event, 8), std::string(points[n].event.data(), 8));
    ASSERT_EQ(points[n].first, points[n].last);
    ASSERT_FALSE(points[n].exact_coverage);
  }
}

TEST_F(DeltaCuRepTest, DirectAffinePageTransportMatchesExpandedDeletes) {
  DeltaCuConsume run, points;
  const auto key = CuKey(70, 0, 1000);
  ASSERT_TRUE(run.AddAffineSpan(Slice(key.data(), 16),
                                Slice(key.data() + 20, 8), 17, 100, 399));
  for (uint32_t off = 100; off < 400; ++off) {
    InternalKey point(CuKey(70, off, 1000 + off), 17, kTypeDeletion);
    ASSERT_TRUE(points.Add(point.Encode()));
  }
  std::string a, b;
  run.EncodeTo(&a);
  points.EncodeTo(&b);
  ASSERT_EQ(a, b);
  ASSERT_FALSE(run.HasExactCoverage());
  ASSERT_FALSE(run.AddSpan(Slice(key.data(), 16), Slice(key.data() + 20, 8), 17,
                           400, 400));  // Distinct page domains.
  ASSERT_FALSE(run.AddAffineSpan(Slice(key.data(), 16),
                                 Slice(key.data() + 20, 8), 18, 200, 299));
  DeltaCuConsume decoded;
  ASSERT_OK(decoded.DecodeFrom(a));
  ASSERT_EQ(300U, decoded.NumEntries());
  InternalKeyComparator cmp(BytewiseComparator());
  std::unique_ptr<InternalIterator> it(decoded.NewIterator(
      cmp, ReadOptions(), nullptr, kDisableGlobalSequenceNumber));
  for (uint32_t off : {100U, 101U, 250U, 399U}) {
    InternalKey point(CuKey(70, off, 1000 + off), 17, kTypeDeletion);
    it->Seek(point.Encode());
    ASSERT_TRUE(it->Valid());
    ASSERT_EQ(point.Encode(), it->key());
    it->SeekForPrev(point.Encode());
    ASSERT_TRUE(it->Valid());
    ASSERT_EQ(point.Encode(), it->key());
  }
  char first[36], last[36];
  run.FirstInternalKey(first);
  run.LastInternalKey(last);
  InternalKey expected_first(CuKey(70, 100, 1100), 17, kTypeDeletion);
  InternalKey expected_last(CuKey(70, 399, 1399), 17, kTypeDeletion);
  ASSERT_EQ(expected_first.Encode(), Slice(first, 36));
  ASSERT_EQ(expected_last.Encode(), Slice(last, 36));
  DeltaCuConsumePagesBuilder pages;
  ASSERT_TRUE(
      pages.AddSpan(Slice(key.data(), 16), Slice(key.data() + 20, 8), 5, 0, 9));
  ASSERT_TRUE(pages.AddAffineSpan(Slice(key.data(), 16),
                                  Slice(key.data() + 20, 8), 17, 100, 399));
  ASSERT_TRUE(pages.AddSpan(Slice(key.data(), 16), Slice(key.data() + 20, 8),
                            19, 500, 599));
  pages.FinishPage();
  ASSERT_EQ(3U, pages.buffers().size());
  ASSERT_EQ(410U, pages.NumEntries());
  ASSERT_FALSE(pages.buffers()[1].page.coverage_hint);
  ASSERT_EQ(expected_first.Encode(),
            Slice(pages.buffers()[1].page.first.data(), 36));
  ASSERT_EQ(expected_last.Encode(),
            Slice(pages.buffers()[1].page.last.data(), 36));
  DeltaCuConsume edge;
  const auto wrap = CuKey(71, 0, UINT64_MAX - 1);
  const Slice cu(wrap.data(), 16), label(wrap.data() + 20, 8);
  ASSERT_TRUE(edge.AddAffineSpan(cu, label, 7, 0, 1));
  ASSERT_TRUE(edge.AddAffineSpan(cu, label, 7, 2, 3));
  ASSERT_FALSE(edge.AddAffineSpan(cu, label, 8, 0, 2));
  edge.EncodeTo(&a);
  ASSERT_OK(decoded.DecodeFrom(a));
  ASSERT_EQ(4U, decoded.NumEntries());
}

TEST_F(DeltaCuRepTest, MemAffineBatchStoresOneExactRunAndExportsPoints) {
  MemTableRep::BatchContext storage;
  uint64_t original = 7;
  void* batch = rep_->BeginBatchContext(&storage, &original);
  size_t installed = 0, affine = 0;
  SyncPoint::GetInstance()->SetCallBack("DeltaCuConsumeIndex::Span:Installed",
                                        [&](void*) { ++installed; });
  SyncPoint::GetInstance()->SetCallBack("DeltaCuConsumeIndex::Affine:Installed",
                                        [&](void*) { ++affine; });
  SyncPoint::GetInstance()->EnableProcessing();
  std::vector<const char*> expected;
  for (uint32_t off = 100; off < 400; ++off)
    expected.push_back(
        Add(7, off, 1000 + off, 7, kTypeDeletion, 0, true, batch));
  EXPECT_EQ(0U, installed);
  Add(7, 250, 1250, 7, kTypeDeletion, 0, false, batch);
  EXPECT_EQ(0U, installed);
  rep_->EndBatchContext(batch);
  ASSERT_EQ(1U, installed);
  ASSERT_EQ(1U, affine);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  std::vector<MemTableRep::ConsumeSpan> spans;
  ASSERT_TRUE(rep_->GetConsumeSpans(&spans));
  ASSERT_EQ(300U, spans.size());
  for (uint32_t n = 0; n < 300; ++n) {
    ASSERT_EQ(n + 100, spans[n].first);
    ASSERT_EQ(spans[n].first, spans[n].last);
    ASSERT_EQ(CuKey(7, 0, 1100 + n).substr(20),
              std::string(spans[n].event.data(), 8));
    ASSERT_EQ(7U, spans[n].sequence);
    ASSERT_FALSE(spans[n].exact_coverage);
  }
  {
    std::unique_ptr<MemTableRep::Iterator> cursor(rep_->GetIterator());
    cursor->SeekToFirst();
    MemTableRep::ConsumeSpan unit;
    unit.exact_coverage = true;
    ASSERT_TRUE(cursor->GetCurrentConsumeSpan(&unit));
    ASSERT_FALSE(unit.exact_coverage);
    ASSERT_EQ(unit.first, unit.last);
  }
  // Native, replay and data cross-channel duplicates must see the affine run.
  Add(7, 250, 1250, 7, kTypeDeletion, 0, false);
  Add(7, 250, 1250, 7, kTypeValue, 200, false);
  expected.push_back(Add(7, 250, 1250, 8));
  expected.push_back(Add(7, 250, 5, 7));
  CheckOrder(expected);
  for (uint32_t off : {99U, 100U, 250U, 399U, 400U}) {
    const auto key = CuKey(7, off, 1000 + off);
    bool found = false;
    spans.clear();
    ASSERT_OK(rep_->GetConsumeHistory(key, 7, &spans, &found));
    ASSERT_EQ(off >= 100 && off < 400, found);
    if (found) {
      ASSERT_EQ(1U, spans.size());
      ASSERT_EQ(off, spans[0].first);
      ASSERT_EQ(off, spans[0].last);
    }
    SequenceNumber sequence = 999;
    ASSERT_OK(rep_->GetLatestConsumeSequence(key, 0, 7, &sequence, &found));
    ASSERT_EQ(off >= 100 && off < 400, found);
    if (found) {
      ASSERT_EQ(7U, sequence);
    }
    ASSERT_OK(rep_->GetLatestConsumeSequence(key, 7, 8, &sequence, &found));
    ASSERT_FALSE(found);
  }
  // An old sequence in a later batch cannot jump over an affine intersection.
  batch = rep_->BeginBatchContext(&storage, &original);
  for (uint32_t off = 245; off < 256; ++off) {
    const bool unique = off != 250;
    const auto* entry = Add(7, off, 1250, 7, kTypeDeletion, 0, unique, batch);
    if (unique) expected.push_back(entry);
  }
  rep_->EndBatchContext(batch);
  CheckOrder(expected);
}

TEST_F(DeltaCuRepTest, MemAffineKeepsHolesSequencesOrderAndMaximumWindow) {
  MemTableRep::BatchContext storage;
  uint64_t original = 5;
  void* batch = rep_->BeginBatchContext(&storage, &original);
  std::vector<const char*> expected;
  for (uint32_t off : {1U, 2U, 4U, 5U})
    expected.push_back(
        Add(1, off, 1000 + off, 5, kTypeDeletion, 0, true, batch));
  // A native order reversal permanently disables promotion in this scope.
  expected.push_back(Add(1, 0, 1000, 5, kTypeDeletion, 0, true, batch));
  expected.push_back(Add(1, 6, 1006, 5, kTypeDeletion, 0, true, batch));
  expected.push_back(Add(1, 7, 1007, 5, kTypeDeletion, 0, true, batch));
  rep_->EndBatchContext(batch);
  original = 6;
  batch = rep_->BeginBatchContext(&storage, &original);
  expected.push_back(
      Add(1, 100, UINT64_MAX - 1, 6, kTypeDeletion, 0, true, batch));
  expected.push_back(Add(1, 101, UINT64_MAX, 6, kTypeDeletion, 0, true, batch));
  expected.push_back(Add(1, 102, 0, 6, kTypeDeletion, 0, true, batch));
  expected.push_back(Add(1, 103, 1, 6, kTypeDeletion, 0, true, batch));
  expected.push_back(
      Add(1, UINT32_MAX - 1, 1, 6, kTypeDeletion, 0, true, batch));
  expected.push_back(Add(1, UINT32_MAX, 2, 6, kTypeDeletion, 0, true, batch));
  // A CU change releases the original writer and ends the previous proof.
  expected.push_back(
      Add(2, UINT32_MAX - 1, 1, 6, kTypeDeletion, 0, true, batch));
  expected.push_back(Add(2, UINT32_MAX, 2, 6, kTypeDeletion, 0, true, batch));
  rep_->EndBatchContext(batch);
  expected.push_back(Add(3, UINT32_MAX, 1, 6));
  batch = rep_->BeginBatchContext(&storage, &original);
  // Max valid window must differ from the packed scratch sentinel.
  Add(3, UINT32_MAX, 1, 6, kTypeDeletion, 0, false, batch);
  rep_->EndBatchContext(batch);
  CheckOrder(expected);
  std::vector<MemTableRep::ConsumeSpan> spans;
  ASSERT_TRUE(rep_->GetConsumeSpans(&spans));
  bool found = false;
  ASSERT_OK(rep_->GetConsumeHistory(CuKey(1, 3, 1003), 6, &spans, &found));
  ASSERT_FALSE(found);
  ASSERT_OK(rep_->GetConsumeHistory(CuKey(1, 102, 0), 6, &spans, &found));
  ASSERT_TRUE(found);
}

TEST_F(DeltaCuRepTest, MemAffineCursorSeeksAndHistoryMatchExpandedOracle) {
  MemTableRep::BatchContext storage;
  std::vector<std::string> keys;
  uint64_t original = 1;
  std::mt19937 random(0xaff1e);
  for (unsigned round = 0; round < 5; ++round) {
    original = 10 + round;
    void* batch = rep_->BeginBatchContext(&storage, &original);
    for (uint32_t off = 0; off < 400; ++off) {
      if (random() % 13 == 0) continue;
      const uint64_t event = off < 200 ? 1000 + off : 5000 + off;
      Add(7, off, event, original, kTypeDeletion, 0, true, batch);
      keys.push_back(InternalKey(CuKey(7, off, event), original, kTypeDeletion)
                         .Encode()
                         .ToString());
    }
    rep_->EndBatchContext(batch);
  }
  std::sort(keys.begin(), keys.end(), [&](const auto& a, const auto& b) {
    return cmp_.comparator.CompareKeySeq(a, b) < 0;
  });
  std::unique_ptr<MemTableRep::Iterator> it(rep_->GetIterator());
  for (uint32_t off : {0U, 1U, 15U, 99U, 199U, 200U, 255U, 399U, 400U}) {
    for (uint64_t event : {uint64_t{0}, uint64_t{1000} + off,
                           uint64_t{5000} + off, UINT64_MAX}) {
      for (size_t length :
           {size_t{8}, size_t{16}, size_t{17}, size_t{20}, size_t{28}}) {
        const auto user = CuKey(7, off, event).substr(0, length);
        for (SequenceNumber seq : {SequenceNumber{0}, SequenceNumber{10},
                                   SequenceNumber{12}, kMaxSequenceNumber}) {
          SCOPED_TRACE("off=" + std::to_string(off) +
                       " event=" + std::to_string(event) + " length=" +
                       std::to_string(length) + " seq=" + std::to_string(seq));
          InternalKey target(user, seq, kTypeValue);
          auto lower =
              std::lower_bound(keys.begin(), keys.end(), target.Encode(),
                               [&](const auto& a, const Slice& b) {
                                 return cmp_.comparator.CompareKeySeq(a, b) < 0;
                               });
          it->Seek(target.Encode(), nullptr);
          ASSERT_EQ(lower != keys.end(), it->Valid());
          if (it->Valid()) {
            ASSERT_EQ(*lower, GetLengthPrefixedSlice(it->key()).ToString());
          }
          auto upper =
              std::upper_bound(keys.begin(), keys.end(), target.Encode(),
                               [&](const Slice& a, const auto& b) {
                                 return cmp_.comparator.CompareKeySeq(a, b) < 0;
                               });
          it->SeekForPrev(target.Encode(), nullptr);
          ASSERT_EQ(upper != keys.begin(), it->Valid());
          if (it->Valid()) {
            ASSERT_EQ(*std::prev(upper),
                      GetLengthPrefixedSlice(it->key()).ToString());
          }
        }
      }
      for (SequenceNumber seq : {SequenceNumber{9}, SequenceNumber{10},
                                 SequenceNumber{12}, SequenceNumber{14}}) {
        const auto user = CuKey(7, off, event);
        std::vector<SequenceNumber> expected;
        for (const auto& key : keys)
          if (ExtractUserKey(key) == user && GetInternalKeySeqno(key) <= seq)
            expected.push_back(GetInternalKeySeqno(key));
        std::vector<MemTableRep::ConsumeSpan> history;
        bool found = false;
        ASSERT_OK(rep_->GetConsumeHistory(user, seq, &history, &found));
        ASSERT_EQ(!expected.empty(), found);
        ASSERT_EQ(expected.size(), history.size());
        for (size_t n = 0; n < history.size(); ++n) {
          ASSERT_EQ(expected[n], history[n].sequence);
          ASSERT_EQ(off, history[n].first);
          ASSERT_EQ(off, history[n].last);
        }
      }
    }
  }
  for (size_t n = 1; n + 1 < keys.size(); n += 17) {
    it->Seek(keys[n], nullptr);
    it->Prev();
    ASSERT_EQ(keys[n - 1], GetLengthPrefixedSlice(it->key()).ToString());
    it->Next();
    ASSERT_EQ(keys[n], GetLengthPrefixedSlice(it->key()).ToString());
    it->Next();
    ASSERT_EQ(keys[n + 1], GetLengthPrefixedSlice(it->key()).ToString());
  }
}

TEST_F(DeltaCuRepTest, MemAffineUsesLessArenaWithoutChangingLogicalKeys) {
  size_t usage[2]{};
  for (unsigned mode = 0; mode < 2; ++mode) {
    ConcurrentArena arena;
    std::unique_ptr<MemTableRep> rep(
        factory_.CreateMemTableRep(cmp_, &arena, nullptr, nullptr));
    for (uint32_t first = 0; first < 60000; first += 300) {
      MemTableRep::BatchContext storage;
      uint64_t sequence = first / 300 + 1;
      void* batch =
          rep->BeginBatchContext(&storage, mode ? &sequence : nullptr);
      for (uint32_t off = first; off < first + 300; ++off) {
        const auto user = CuKey(7, off, 1000 + off);
        char* encoded;
        MemTableRep::AllocationContext context;
        auto handle = rep->EncodeEntry(
            38, user, Slice(), PackSequenceAndType(sequence, kTypeDeletion),
            &encoded, &context, batch);
        ASSERT_TRUE(rep->InsertKeyConcurrently(handle));
      }
      rep->EndBatchContext(batch);
    }
    usage[mode] = arena.ApproximateMemoryUsage();
    std::vector<MemTableRep::ConsumeSpan> spans;
    ASSERT_TRUE(rep->GetConsumeSpans(&spans));
    ASSERT_EQ(60000U, spans.size());
    std::unique_ptr<MemTableRep::Iterator> cursor(rep->GetIterator());
    cursor->SeekToFirst();
    for (uint32_t off = 0; off < 60000; ++off) {
      ASSERT_TRUE(cursor->Valid());
      ASSERT_EQ(
          CuKey(7, off, 1000 + off),
          ExtractUserKey(GetLengthPrefixedSlice(cursor->key())).ToString());
      ASSERT_EQ(off / 300 + 1,
                GetInternalKeySeqno(GetLengthPrefixedSlice(cursor->key())));
      cursor->Next();
    }
    ASSERT_FALSE(cursor->Valid());
  }
  ASSERT_LT(usage[1] * 20, usage[0]);
  fprintf(stdout,
          "mem_affine_arena logical_deletes=60000 fallback_bytes=%zu "
          "fresh_bytes=%zu same_keys=1\n",
          usage[0], usage[1]);
}

TEST_F(DeltaCuRepTest, MemAffineIndexProtectsHistoryAndCrossKindDuplicates) {
  const auto cu = CuKey(7, 0);
  auto checksum = [&](uint32_t off, uint64_t event, SequenceNumber seq) {
    return ProtectionInfo64()
        .ProtectKVO(CuKey(7, off, event), Slice(), kTypeDeletion)
        .ProtectS(seq)
        .GetVal();
  };
  for (size_t protection : {0U, 1U, 2U, 4U, 8U}) {
    DeltaCuConsumeIndex index(&arena_, cu.data(), protection);
    DeltaCuConsumeIndex::Span span{};
    const auto identity = CuKey(7, 0, 1000);
    memcpy(span.event.data(), identity.data() + 20, 8);
    span.sequence = 5;
    span.first = 10;
    span.last = 100;
    span.affine = true;
    const uint64_t mask = protection == 8 ? UINT64_MAX
                          : protection == 0
                              ? 0
                              : (uint64_t{1} << (8 * protection)) - 1;
    span.first_checksum = checksum(10, 1010, 5) & mask;
    span.last_checksum = checksum(100, 1100, 5) & mask;
    ASSERT_TRUE(index.AddSpanLocked(span));
    ASSERT_EQ(91U, index.NumEntries());
    std::vector<DeltaCuConsumeIndex::Span> history;
    ASSERT_OK(index.Snapshot(&history));
    ASSERT_EQ(1U, history.size());
    ASSERT_TRUE(history[0].affine);
    ASSERT_EQ(1050U, history[0].EventAt(50));
    ASSERT_TRUE(index.Contains(CuKey(7, 50, 1050), 5));
    ASSERT_FALSE(index.Contains(CuKey(7, 50, 1051), 5));
    char encoded[8];
    EncodeFixed64(encoded, checksum(50, 1050, 5));
    ASSERT_FALSE(index.Add(CuKey(7, 50, 1050), 5, encoded));
    EncodeFixed64(encoded, checksum(50, 1050, 6));
    ASSERT_TRUE(index.Add(CuKey(7, 50, 1050), 6, encoded));
    ASSERT_OK(index.SnapshotHistory(CuKey(7, 50, 1050), 6, &history));
    ASSERT_EQ(2U, history.size());
    ASSERT_EQ(6U, history[0].sequence);
    ASSERT_EQ(5U, history[1].sequence);
    SequenceNumber latest = 0;
    bool found = false;
    ASSERT_OK(index.LatestHistory(CuKey(7, 50, 1050), 0, 6, &latest, &found));
    ASSERT_TRUE(found);
    ASSERT_EQ(6U, latest);
    ASSERT_OK(index.LatestHistory(CuKey(7, 50, 1050), 0, 5, &latest, &found));
    ASSERT_TRUE(found);
    ASSERT_EQ(5U, latest);
    auto conflicting = span;
    conflicting.sequence = 6;
    conflicting.first_checksum = checksum(10, 1010, 6) & mask;
    conflicting.last_checksum = checksum(100, 1100, 6) & mask;
    ASSERT_FALSE(index.AddSpanLocked(conflicting));
    conflicting.sequence = 7;
    conflicting.first_checksum = checksum(10, 1010, 7) & mask;
    conflicting.last_checksum = checksum(100, 1100, 7) & mask;
    ASSERT_TRUE(index.AddSpanLocked(conflicting));
    auto wrap = span;
    const auto label = CuKey(7, 0, UINT64_MAX - 101);
    memcpy(wrap.event.data(), label.data() + 20, 8);
    wrap.sequence = 8;
    wrap.first = 100;
    wrap.last = 101;
    wrap.first_checksum = checksum(100, UINT64_MAX - 1, 8) & mask;
    wrap.last_checksum = checksum(101, UINT64_MAX, 8) & mask;
    ASSERT_TRUE(index.AddSpanLocked(wrap));
    wrap.first = 102;
    wrap.last = 103;
    wrap.first_checksum = checksum(102, 0, 8) & mask;
    wrap.last_checksum = checksum(103, 1, 8) & mask;
    ASSERT_TRUE(index.AddSpanLocked(wrap));
    ASSERT_OK(index.Snapshot(&history));
    unsigned wrap_runs = 0;
    for (const auto& run : history) {
      if (run.sequence != 8) continue;
      ++wrap_runs;
      ASSERT_LE(run.EventAt(run.first),
                UINT64_MAX - (uint64_t(run.last) - run.first));
    }
    ASSERT_EQ(2U, wrap_runs);
    // Corrupted source endpoints are not laundered by synthesized point keys.
    if (protection) {
      DeltaCuConsumeIndex corrupt(&arena_, cu.data(), protection);
      span.first_checksum ^= 1;
      ASSERT_TRUE(corrupt.AddSpanLocked(span));
      ASSERT_TRUE(corrupt.Snapshot(&history).IsCorruption());
      ASSERT_TRUE(corrupt.SnapshotHistory(CuKey(7, 50, 1050), 5, &history)
                      .IsCorruption());
      ASSERT_TRUE(
          corrupt.LatestHistory(CuKey(7, 50, 1050), 0, 5, &latest, &found)
              .IsCorruption());
      ASSERT_FALSE(found);
    }
  }
}

TEST_F(DeltaCuRepTest, PrivateConsumeRespectsExistingRunFencesAndAborts) {
  std::vector<const char*> expected;
  for (uint32_t off = 100; off < 200; ++off)
    expected.push_back(Add(1, off, 1, 5, kTypeDeletion));
  MemTableRep::BatchContext storage;
  void* batch = rep_->BeginBatchContext(&storage);
  for (uint32_t off = 0; off < 100; ++off)
    expected.push_back(Add(1, off, 1, 5, kTypeDeletion, 0, true, batch));
  for (uint32_t off = 100; off < 200; ++off)
    Add(1, off, 1, 5, kTypeDeletion, 0, false, batch);
  // Out-of-order and new event/version boundaries close only existing units.
  for (uint32_t off : {202U, 200U, 201U, 203U})
    expected.push_back(Add(1, off, 1, 5, kTypeDeletion, 0, true, batch));
  expected.push_back(Add(1, 99, 2, 5, kTypeDeletion, 0, true, batch));
  expected.push_back(Add(1, 99, 2, 6, kTypeDeletion, 0, true, batch));
  char* encoded;
  MemTableRep::AllocationContext context;
  const auto key = CuKey(1, 100, 2);
  auto handle =
      rep_->EncodeEntry(38, key, Slice(), PackSequenceAndType(6, kTypeDeletion),
                        &encoded, &context, batch);
  rep_->AbortAllocation(handle);
  // Aborting the next encoded row cannot lose or extend the previous span.
  rep_->EndBatchContext(batch);
  expected.push_back(Add(1, 100, 2, 6, kTypeValue));
  CheckOrder(expected);
}

TEST_F(DeltaCuRepTest, BatchInstallKeepsOneWriterAndReleasesAbortedEncoding) {
  MemTableRep::BatchContext storage;
  void* batch = rep_->BeginBatchContext(&storage);
  ASSERT_NE(nullptr, batch);
  size_t locks = 0;
  SyncPoint::GetInstance()->SetCallBack("DeltaCuRep::Batch:Lock",
                                        [&](void*) { ++locks; });
  SyncPoint::GetInstance()->EnableProcessing();
  std::vector<const char*> expected;
  for (uint32_t off = 0; off < 2048; ++off)
    expected.push_back(Add(1, off, 1, 1, kTypeValue, 200, true, batch));
  rep_->EndBatchContext(batch);
  batch = rep_->BeginBatchContext(&storage);
  for (uint32_t off = 0; off < 2048; ++off)
    expected.push_back(Add(1, off, 1, 2, kTypeDeletion, 0, true, batch));
  // Same key/sequence across Put/Delete is still a duplicate while the
  // original batch owns the writer, then a later original version can insert.
  Add(1, 17, 1, 2, kTypeValue, 200, false, batch);
  expected.push_back(Add(1, 17, 1, 3, kTypeValue, 200, true, batch));
  char* encoded;
  MemTableRep::AllocationContext context;
  const auto abort_key = CuKey(1, 5000);
  auto handle = rep_->EncodeEntry(38, abort_key, Slice(),
                                  PackSequenceAndType(4, kTypeDeletion),
                                  &encoded, &context, batch);
  rep_->AbortAllocation(handle);
  expected.push_back(Add(1, 5001, 1, 4, kTypeDeletion, 0, true, batch));
  rep_->EndBatchContext(batch);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(2U, locks);
  CheckOrder(expected);
  // End-of-batch and error cleanup leave no writer held for the next user API.
  expected.push_back(Add(1, 5002, 1, 5, kTypeValue));
  CheckOrder(expected);
}

TEST_F(DeltaCuRepTest, BatchInstallChangesCuWithoutHoldingTwoWriters) {
  MemTableRep::BatchContext storage;
  void* batch = rep_->BeginBatchContext(&storage);
  std::vector<const char*> expected;
  for (uint64_t cu : {1ULL, 2ULL, 1ULL, ~0ULL}) {
    // Later visits deliberately use a distinct native sequence.
    const SequenceNumber sequence = expected.size() + 1;
    for (uint32_t off = 0; off < 513; ++off)
      expected.push_back(
          Add(cu, off, 1, sequence, kTypeDeletion, 0, true, batch));
  }
  rep_->EndBatchContext(batch);
  CheckOrder(expected);
}

TEST_F(DeltaCuRepTest, BatchDecoderAlternatingCfWritersAndMergeReads) {
  const auto path = test::PerThreadDBPath("cu_batch_cf_switch");
  Options options;
  options.create_if_missing = true;
  options.create_missing_column_families = true;
  options.disable_auto_compactions = true;
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  options.allow_concurrent_memtable_write = true;
  ColumnFamilyOptions cu(options);
  cu.memtable_factory = std::make_shared<DeltaCuMemTableFactory>();
  std::vector<ColumnFamilyDescriptor> descriptors{
      {"default", ColumnFamilyOptions(options)},
      {"delta_a", cu},
      {"delta_b", cu}};
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  std::vector<ColumnFamilyHandle*> handles;
  ASSERT_OK(DB::Open(options, path, descriptors, &handles, &raw));
  std::unique_ptr<DB> db(raw);
  std::atomic<unsigned> errors{0};
  std::vector<std::thread> writers;
  for (uint64_t writer = 0; writer < 4; ++writer)
    writers.emplace_back([&, writer] {
      for (uint32_t round = 0; round < 20; ++round) {
        WriteBatch batch;
        for (unsigned phase = 0; phase < 3; ++phase) {
          auto* cf = handles[1 + ((phase + writer) & 1)];
          for (uint32_t off = 0; off < 128; ++off) {
            const auto key =
                CuKey(1, uint32_t(writer) * 4096 + round * 128 + off);
            if (!batch.Put(cf, key, "v").ok()) ++errors;
            if (!batch.Delete(cf, key).ok()) ++errors;
            if (!batch.Put(cf, key, "new").ok()) ++errors;
          }
        }
        WriteOptions write;
        write.protection_bytes_per_key = 8;
        if (!db->Write(write, &batch).ok()) ++errors;
      }
    });
  for (auto& writer : writers) writer.join();
  ASSERT_EQ(0U, errors.load());
  std::string value;
  for (uint64_t writer = 0; writer < 4; ++writer)
    for (unsigned cf : {1U, 2U})
      for (uint32_t off : {0U, 127U, 128U, 2559U}) {
        ASSERT_OK(db->Get(ReadOptions(), handles[cf],
                          CuKey(1, uint32_t(writer) * 4096 + off), &value));
        ASSERT_EQ("new", value);
      }
  for (auto* handle : handles) {
    ASSERT_OK(db->DestroyColumnFamilyHandle(handle));
  }
  handles.clear();
  db.reset();
  options.allow_concurrent_memtable_write = false;
  for (auto& descriptor : descriptors)
    descriptor.options.max_successive_merges = 1;
  ASSERT_OK(DB::Open(options, path, descriptors, &handles, &raw));
  db.reset(raw);
  // max_successive_merges forces an original read inside the WB decoder.
  // The preceding CU installation scope must be ended before that read.
  WriteBatch mixed;
  ASSERT_OK(mixed.Put(handles[1], CuKey(8, 0), "base"));
  ASSERT_OK(mixed.Delete(handles[1], CuKey(8, 5)));
  ASSERT_OK(mixed.Merge(handles[1], CuKey(8, 0), "a"));
  ASSERT_OK(mixed.Merge(handles[1], CuKey(8, 0), "b"));
  ASSERT_OK(mixed.DeleteRange(handles[1], CuKey(8, 5), CuKey(8, 7)));
  ASSERT_OK(mixed.Put(handles[1], CuKey(8, 6), "after"));
  ASSERT_OK(db->Write(WriteOptions(), &mixed));
  ASSERT_OK(db->Get(ReadOptions(), handles[1], CuKey(8, 0), &value));
  ASSERT_EQ("base,a,b", value);
  ASSERT_OK(db->Get(ReadOptions(), handles[1], CuKey(8, 6), &value));
  ASSERT_EQ("after", value);
  for (auto* handle : handles) {
    ASSERT_OK(db->Flush(FlushOptions(), handle));
    ASSERT_OK(db->DestroyColumnFamilyHandle(handle));
  }
  handles.clear();
  db.reset();
  ASSERT_OK(DB::Open(options, path, descriptors, &handles, &raw));
  db.reset(raw);
  ASSERT_OK(db->Get(ReadOptions(), handles[1], CuKey(8, 0), &value));
  ASSERT_EQ("base,a,b", value);
  for (auto* handle : handles) {
    ASSERT_OK(db->DestroyColumnFamilyHandle(handle));
  }
  db.reset();
  ASSERT_OK(DestroyDB(path, options));
}

TEST_F(DeltaCuRepTest, RamDeleteFullCuKeepsCompressedBudgetAndStableReadKeys) {
  class Probe : public Allocator {
   public:
    explicit Probe(Allocator* target) : target_(target) {}
    char* Allocate(size_t bytes) override {
      ++calls;
      requested += bytes;
      return target_->Allocate(bytes);
    }
    char* AllocateAligned(size_t bytes, size_t huge = 0,
                          Logger* logger = nullptr) override {
      ++calls;
      requested += bytes;
      return target_->AllocateAligned(bytes, huge, logger);
    }
    size_t BlockSize() const override { return target_->BlockSize(); }
    Allocator* target_;
    size_t calls = 0, requested = 0;
  } probe(&arena_);
  rep_.reset(factory_.CreateMemTableRep(cmp_, &probe, nullptr, nullptr));
  size_t indexed = 0, retained_bytes = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "DeltaCuRep::ReadIndex:Inserted", [&](void* p) {
        ++indexed;
        retained_bytes += *static_cast<size_t*>(p);
      });
  SyncPoint::GetInstance()->EnableProcessing();
  for (uint32_t row = 0; row < 60000; ++row)
    Add(1, row, 1, row / 2048 + 1, kTypeDeletion, 0);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(60000U, indexed);
  ASSERT_EQ(60000U * 38, retained_bytes);
  // The compressed write representation stays small. Native key copies and
  // read-index capacity are external and must be included in the total budget.
  ASSERT_LE(probe.calls, 64U);
  ASSERT_LT(probe.requested, 16384U);
  ASSERT_GT(rep_->ApproximateMemoryUsage(), 0U);
  std::unique_ptr<MemTableRep::Iterator> it(rep_->GetIterator());
  it->SeekToFirst();
  for (uint32_t row = 0; row < 60000; ++row, it->Next()) {
    ASSERT_TRUE(it->Valid());
    ASSERT_TRUE(it->IsKeyPinned());
    ASSERT_EQ(CuKey(1, row), ExtractUserKey(it->GetInternalKey()).ToString());
    ASSERT_EQ(row / 2048 + 1, GetInternalKeySeqno(it->GetInternalKey()));
    ASSERT_TRUE(it->GetValue().empty());
  }
  ASSERT_FALSE(it->Valid());
  std::unordered_set<const char*> sampled;
  rep_->UniqueRandomSample(60000, 16, &sampled);
  ASSERT_EQ(16U, sampled.size());
  std::set<std::string> owned;
  for (const char* entry : sampled)
    owned.insert(GetLengthPrefixedSlice(entry).ToString());
  ASSERT_EQ(sampled.size(), owned.size());
  it->SeekToLast();
  for (unsigned n = 0; n < 64; ++n) it->Prev();
  for (const char* entry : sampled)
    ASSERT_TRUE(owned.count(GetLengthPrefixedSlice(entry).ToString()));
  Add(1, 123, 1, 1, kTypeDeletion, 0, false);
  Add(1, 123, 1, 1, kTypeValue, 200, false);
  Add(1, 123, 1, 100, kTypeValue);
  Add(1, 123, 1, 100, kTypeDeletion, 0, false);
  it.reset();
  rep_.reset();
}

TEST_F(DeltaCuRepTest,
       PrefixReadIndexMatchesNativeWithoutCuPreparationOrWriterLock) {
  ConcurrentArena native_arena;
  SkipListFactory native_factory;
  std::unique_ptr<MemTableRep> native(
      native_factory.CreateMemTableRep(cmp_, &native_arena, nullptr, nullptr));
  auto add = [&](uint64_t cu, uint32_t offset, uint64_t event,
                 SequenceNumber sequence, ValueType type,
                 void* batch = nullptr) {
    const char* entry =
        Add(cu, offset, event, sequence, type, 200, true, batch);
    Slice internal = GetLengthPrefixedSlice(entry);
    Slice value = GetLengthPrefixedSlice(internal.data() + internal.size());
    const size_t bytes = (value.data() + value.size()) - entry;
    char* copy;
    auto handle = native->Allocate(bytes, &copy);
    memcpy(copy, entry, bytes);
    ASSERT_TRUE(native->InsertKey(handle));
  };
  add(7, 7, 5, 3, kTypeValue);
  add(7, 7, 5, 9, kTypeDeletion);
  add(7, 7, 6, 5, kTypeValue);
  // Thousands of unrelated histories in the same CU, plus delete-only CUs.
  for (uint32_t n = 0; n < 8192; ++n)
    add(7, 100 + n, 1 + n % 13, 20 + n, kTypeDeletion);
  for (uint64_t cu = 1; cu < 7; ++cu) add(cu, 1, 1, 2, kTypeDeletion);
  add(9, UINT32_MAX, UINT64_MAX, 6, kTypeValue);

  // Hold this CU's writer and keep a span private until after all reads.
  // The old snapshot-based iterator would try to take the same writer lock.
  MemTableRep::BatchContext storage;
  uint64_t original = 9000;
  void* batch = rep_->BeginBatchContext(&storage, &original);
  add(7, 50, 1000, original, kTypeDeletion, batch);
  add(7, 51, 1001, original, kTypeDeletion, batch);
  size_t snapshots = 0, read_allocations = 0;
  SyncPoint::GetInstance()->SetCallBack("DeltaCuConsumeIndex::Snapshot:Begin",
                                        [&](void*) { ++snapshots; });
  SyncPoint::GetInstance()->SetCallBack("DeltaCuRep::ReadIndex:Inserted",
                                        [&](void*) { ++read_allocations; });
  SyncPoint::GetInstance()->EnableProcessing();
  std::unique_ptr<MemTableRep::Iterator> actual(rep_->GetIterator());
  std::unique_ptr<MemTableRep::Iterator> expected(native->GetIterator());
  for (size_t length : {0U, 8U, 16U, 20U, 24U, 28U}) {
    for (auto user : {CuKey(7, 7, 5), CuKey(7, 8), CuKey(7, 51), CuKey(8, 1),
                      CuKey(9, UINT32_MAX, UINT64_MAX)}) {
      user.resize(length);
      InternalKey key(user, kMaxSequenceNumber, kValueTypeForSeek);
      for (bool reverse : {false, true}) {
        if (reverse) {
          actual->SeekForPrev(key.Encode(), nullptr);
          expected->SeekForPrev(key.Encode(), nullptr);
        } else {
          actual->Seek(key.Encode(), nullptr);
          expected->Seek(key.Encode(), nullptr);
        }
        for (unsigned n = 0; n < 8; ++n) {
          ASSERT_EQ(expected->Valid(), actual->Valid());
          if (!actual->Valid()) break;
          ASSERT_EQ(expected->GetInternalKey(), actual->GetInternalKey());
          ASSERT_EQ(expected->GetValue(), actual->GetValue());
          const char* pinned = actual->key();
          const std::string saved = actual->GetInternalKey().ToString();
          ASSERT_TRUE(actual->IsKeyPinned());
          if (reverse) {
            actual->Prev();
            expected->Prev();
          } else {
            actual->Next();
            expected->Next();
          }
          ASSERT_EQ(saved, GetLengthPrefixedSlice(pinned).ToString());
        }
      }
    }
  }
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  rep_->EndBatchContext(batch);
  ASSERT_EQ(0U, snapshots);
  ASSERT_EQ(0U, read_allocations);
}

TEST_F(DeltaCuRepTest, CompactReadNodesRespectReadersAndStablePinnedKeys) {
  size_t reclaimed = 0, bytes = 0, compactions = 0;
  SyncPoint::GetInstance()->SetCallBack("DeltaCuRep::ReadIndex:ReclaimedNodes",
                                        [&](void* p) {
                                          ++reclaimed;
                                          bytes += *static_cast<size_t*>(p);
                                        });
  SyncPoint::GetInstance()->SetCallBack("DeltaCuRep::ReadIndex:Compacted",
                                        [&](void*) { ++compactions; });
  SyncPoint::GetInstance()->EnableProcessing();
  MemTableRep::BatchContext storage;
  uint64_t original = 10;
  void* batch = rep_->BeginBatchContext(&storage, &original);
  // Descending offsets exercise the fragmented-node consolidation path.
  for (uint32_t n = 6000; n-- > 0;)
    Add(1, n, 1, original, kTypeDeletion, 0, true, batch);
  std::unique_ptr<MemTableRep::Iterator> old(rep_->GetIterator());
  old->SeekToFirst();
  const char* pinned = old->key();
  const auto saved = old->GetInternalKey().ToString();
  rep_->EndBatchContext(batch);
  ASSERT_EQ(1U, compactions);
  ASSERT_EQ(0U, reclaimed);  // Still traversable by the old reader.
  size_t rows = 0;
  for (; old->Valid(); old->Next()) ++rows;
  ASSERT_EQ(6000U, rows);
  ASSERT_EQ(0U, reclaimed);  // Reads never perform O(nodes) destruction.
  void* maintenance = rep_->BeginBatchContext(&storage, &original);
  Add(1, 0, 1, original, kTypeDeletion, 0, false, maintenance);
  rep_->EndBatchContext(maintenance);
  ASSERT_EQ(1U, reclaimed);
  // Fragmented nodes and the initial leaf belong to the retired generation.
  ASSERT_GT(bytes, 6000U * sizeof(const char*));
  ASSERT_EQ(saved, GetLengthPrefixedSlice(pinned).ToString());
  // Late writes must merge correctly with the packed base in either direction.
  Add(1, 0, 1, 11, kTypeValue);
  Add(1, 3000, 1, 12, kTypeDeletion);
  Add(2, 0, 1, 13, kTypeValue);
  old->SeekToFirst();
  ASSERT_EQ(11U, GetInternalKeySeqno(old->GetInternalKey()));
  old->Next();
  ASSERT_EQ(10U, GetInternalKeySeqno(old->GetInternalKey()));
  old->Prev();
  ASSERT_EQ(11U, GetInternalKeySeqno(old->GetInternalKey()));
  old->Next();
  old->Next();
  ASSERT_EQ(CuKey(1, 1), ExtractUserKey(old->GetInternalKey()).ToString());
  old->SeekToLast();
  ASSERT_EQ(CuKey(2, 0), ExtractUserKey(old->GetInternalKey()).ToString());
  old->Prev();
  ASSERT_EQ(CuKey(1, 5999), ExtractUserKey(old->GetInternalKey()).ToString());
  old->Next();
  ASSERT_EQ(CuKey(2, 0), ExtractUserKey(old->GetInternalKey()).ToString());
  ASSERT_EQ(saved, GetLengthPrefixedSlice(pinned).ToString());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

TEST_F(DeltaCuRepTest, ManyPinnedReadGenerationsReclaimAfterReadersExit) {
  constexpr uint32_t kRowsPerGeneration = 4097;
  constexpr size_t kPinnedGenerations = 9;
  size_t reclaimed = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "DeltaCuRep::ReadIndex:ReclaimedNodes", [&](void*) { ++reclaimed; });
  SyncPoint::GetInstance()->EnableProcessing();

  // Pin one CU read generation immediately before its first compaction. Using
  // separate CUs creates many retired generations without exponentially
  // growing one CU's packed base.
  std::vector<std::unique_ptr<MemTableRep::Iterator>> readers;
  readers.reserve(kPinnedGenerations);
  for (size_t generation = 0; generation < kPinnedGenerations; ++generation) {
    const uint64_t cu = generation + 1;
    for (uint32_t row = 0; row + 1 < kRowsPerGeneration; ++row)
      Add(cu, kRowsPerGeneration - row - 1, 1, row + 1, kTypeDeletion);
    auto reader = std::unique_ptr<MemTableRep::Iterator>(rep_->GetIterator());
    InternalKey target(CuKey(cu, 0), kMaxSequenceNumber, kValueTypeForSeek);
    reader->Seek(target.Encode(), nullptr);
    ASSERT_TRUE(reader->Valid());
    readers.push_back(std::move(reader));
    Add(cu, 0, 1, kRowsPerGeneration, kTypeDeletion);
  }
  EXPECT_EQ(0U, reclaimed);

  readers.clear();
  MemTableRep::BatchContext storage;
  const uint64_t original = kRowsPerGeneration + 1;
  void* batch = rep_->BeginBatchContext(&storage, &original);
  Add(kPinnedGenerations, kRowsPerGeneration, 1, original, kTypeValue, 200,
      true, batch);
  rep_->EndBatchContext(batch);
  EXPECT_GE(reclaimed, kPinnedGenerations);

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

TEST_F(DeltaCuRepTest, ReadCompactionRechecksPointerBeforeDereference) {
  MemTableRep::BatchContext storage;
  uint64_t original = 10;
  void* batch = rep_->BeginBatchContext(&storage, &original);
  for (uint32_t n = 6000; n-- > 0;)
    Add(1, n, 1, original, kTypeDeletion, 0, true, batch);
  std::mutex mutex;
  std::condition_variable condition;
  bool captured = false, released = false;
  size_t reclaimed = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "DeltaCuRep::ReadIndex:BeforeProtect", [&](void*) {
        std::unique_lock<std::mutex> lock(mutex);
        if (captured) return;
        captured = true;
        condition.notify_all();
        condition.wait(lock, [&] { return released; });
      });
  SyncPoint::GetInstance()->SetCallBack("DeltaCuRep::ReadIndex:ReclaimedNodes",
                                        [&](void*) { ++reclaimed; });
  SyncPoint::GetInstance()->EnableProcessing();
  std::thread reader([&] {
    std::unique_ptr<MemTableRep::Iterator> it(rep_->GetIterator());
    it->SeekToFirst();
    EXPECT_TRUE(it->Valid());
    if (it->Valid()) {
      EXPECT_EQ(CuKey(1, 0), ExtractUserKey(it->GetInternalKey()).ToString());
    }
  });
  {
    std::unique_lock<std::mutex> lock(mutex);
    condition.wait(lock, [&] { return captured; });
  }
  // The reader has loaded the old address but not announced a hazard. Its
  // nodes really are freed; the retry must never dereference that old address.
  rep_->EndBatchContext(batch);
  EXPECT_EQ(1U, reclaimed);
  {
    std::lock_guard<std::mutex> lock(mutex);
    released = true;
  }
  condition.notify_all();
  reader.join();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  std::unique_ptr<MemTableRep::Iterator> it(rep_->GetIterator());
  InternalKey start(CuKey(1, 3000), kMaxSequenceNumber, kValueTypeForSeek);
  it->Seek(start.Encode(), nullptr);
  Add(1, 3001, 2, 11, kTypeValue);
  it->Next();
  ASSERT_EQ(CuKey(1, 3001), ExtractUserKey(it->GetInternalKey()).ToString());
  it->Next();
  ASSERT_EQ(CuKey(1, 3001, 2), ExtractUserKey(it->GetInternalKey()).ToString());
}

TEST_F(DeltaCuRepTest, ReadHazardCacheHandlesRepReuseAndThreadMigration) {
  for (unsigned n = 0; n < 128; ++n) {
    ConcurrentArena arena;
    std::unique_ptr<MemTableRep> rep(
        factory_.CreateMemTableRep(cmp_, &arena, nullptr, nullptr));
    // Exercise bounded TLS cache replacement and iterator destruction on a
    // different thread from construction. Free slots must still be claimed.
    std::unique_ptr<MemTableRep::Iterator> it(rep->GetIterator());
    std::thread worker([&] {
      it->SeekToFirst();
      EXPECT_FALSE(it->Valid());
      it.reset();
      std::unique_ptr<MemTableRep::Iterator> second(rep->GetIterator());
      second->SeekToLast();
      EXPECT_FALSE(second->Valid());
    });
    std::unique_ptr<MemTableRep::Iterator> third(rep->GetIterator());
    third->SeekToFirst();
    ASSERT_FALSE(third->Valid());
    third.reset();
    worker.join();
  }
}

TEST_F(DeltaCuRepTest, ReadHazardCacheBoundsPersistentThreadMigration) {
  std::atomic<size_t> allocated{0};
  SyncPoint::GetInstance()->SetCallBack("DeltaCuRep::ReadIndex:NewHazard",
                                        [&](void*) { ++allocated; });
  SyncPoint::GetInstance()->EnableProcessing();
  std::mutex mutex;
  std::condition_variable condition;
  std::unique_ptr<MemTableRep::Iterator> transferred;
  unsigned consumed = 0;
  std::thread producer([&] {
    for (unsigned n = 0; n < 512; ++n) {
      std::unique_ptr<MemTableRep::Iterator> it(rep_->GetIterator());
      std::unique_lock<std::mutex> lock(mutex);
      transferred = std::move(it);
      condition.notify_all();
      condition.wait(lock, [&] { return consumed > n; });
    }
  });
  std::thread consumer([&] {
    for (unsigned n = 0; n < 512; ++n) {
      std::unique_lock<std::mutex> lock(mutex);
      condition.wait(lock, [&] { return transferred != nullptr; });
      transferred->SeekToFirst();
      EXPECT_FALSE(transferred->Valid());
      transferred.reset();
      ++consumed;
      condition.notify_all();
    }
  });
  producer.join();
  consumer.join();
  // One producer cursor plus the consumer's bounded private cache. Without a
  // cap, this handoff allocates one record for every cursor indefinitely.
  ASSERT_LE(allocated.load(), 66U);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

class DeltaCuFastIndexTest : public testing::Test {
 public:
  DeltaCuFastIndexTest()
      : cmp_(InternalKeyComparator(BytewiseComparator())),
        fast_rep_(
            factory_.CreateMemTableRep(cmp_, &arena_, nullptr, nullptr)) {}

  const char* Add(MemTableRep* rep, uint64_t cu, uint32_t off,
                  uint64_t event, SequenceNumber seq, ValueType type,
                  size_t value_size) {
    auto key = CuKey(cu, off, event);
    InternalKey ikey(key, seq, type);
    std::string entry;
    PutLengthPrefixedSlice(&entry, ikey.Encode());
    PutLengthPrefixedSlice(&entry, std::string(value_size, 'v'));
    char* buf = nullptr;
    MemTableRep::AllocationContext context;
    auto handle = rep->EncodeEntry(
        entry.size(), key, std::string(value_size, 'v'),
        PackSequenceAndType(seq, type), &buf, &context, nullptr);
    EXPECT_TRUE(rep->InsertKeyConcurrently(handle));
    if (type == kTypeDeletion) {
      std::lock_guard<std::mutex> lock(pinned_mutex_);
      pinned_.push_back(entry);
      return pinned_.back().data();
    }
    return buf;
  }

 protected:
  MemTable::KeyComparator cmp_;
  ConcurrentArena arena_;
  DeltaCuMemTableFactory factory_{true};
  std::unique_ptr<MemTableRep> fast_rep_;
  std::mutex pinned_mutex_;
  std::deque<std::string> pinned_;
};

TEST_F(DeltaCuFastIndexTest, MatchesOrderedAuthorityAndReportsIndexUse) {
  constexpr uint64_t kCus = 300;
  DeltaCuMemTableFactory plain_factory(false);
  std::unique_ptr<MemTableRep> plain(
      plain_factory.CreateMemTableRep(cmp_, &arena_, nullptr, nullptr));
  for (uint64_t cu = 1; cu <= kCus; ++cu) {
    Add(fast_rep_.get(), cu, 0, 1, cu + 10, kTypeDeletion, 0);
    Add(plain.get(), cu, 0, 1, cu + 10, kTypeDeletion, 0);
  }

  std::unique_ptr<MemTableRep::Iterator> fast(fast_rep_->GetIterator());
  std::unique_ptr<MemTableRep::Iterator> ordered(plain->GetIterator());
  fast->SeekToFirst();
  ordered->SeekToFirst();
  size_t count = 0;
  while (ordered->Valid()) {
    ASSERT_TRUE(fast->Valid());
    ASSERT_EQ(GetLengthPrefixedSlice(ordered->key()).ToString(),
              GetLengthPrefixedSlice(fast->key()).ToString());
    fast->Next();
    ordered->Next();
    ++count;
  }
  ASSERT_FALSE(fast->Valid());
  ASSERT_EQ(kCus, count);

  // The 16-slot TLS cache cannot hold all CUs, so repeated lookups must use
  // the hash and still return exactly the ordered authority's result.
  for (unsigned round = 0; round < 2; ++round) {
    for (uint64_t cu = 1; cu <= kCus; ++cu) {
      SequenceNumber fast_sequence = 0, ordered_sequence = 0;
      bool fast_found = false, ordered_found = false;
      ASSERT_OK(fast_rep_->GetLatestConsumeSequence(
          CuKey(cu, 0), 0, kMaxSequenceNumber, &fast_sequence, &fast_found));
      ASSERT_OK(plain->GetLatestConsumeSequence(
          CuKey(cu, 0), 0, kMaxSequenceNumber, &ordered_sequence,
          &ordered_found));
      ASSERT_TRUE(fast_found);
      ASSERT_EQ(ordered_found, fast_found);
      ASSERT_EQ(ordered_sequence, fast_sequence);
      ASSERT_EQ(cu + 10, fast_sequence);
    }
  }

  const auto stats = fast_rep_->GetDeltaCuIndexStats();
  EXPECT_GT(stats.hash_lookups, 0U);
  EXPECT_GT(stats.hash_hits, 0U);
  EXPECT_EQ(kCus, stats.hash_inserts);
  EXPECT_EQ(kCus, stats.cu_creates);
  EXPECT_GT(stats.hash_slots, 0U);
  EXPECT_EQ(stats.hash_bytes, stats.hash_slots * sizeof(void*));
  const auto ordered_stats = plain->GetDeltaCuIndexStats();
  EXPECT_EQ(0U, ordered_stats.hash_lookups);
  EXPECT_EQ(0U, ordered_stats.hash_inserts);
  // Statistics are only maintained while the fast index is enabled, so the
  // default/disabled path pays no counter atomics.
  EXPECT_EQ(0U, ordered_stats.skiplist_lookups);

  // A hash miss must not create a CU or fabricate a consume result.
  for (uint64_t cu : {kCus + 1, kCus + 4096}) {
    SequenceNumber sequence = 0;
    bool found = true;
    ASSERT_OK(fast_rep_->GetLatestConsumeSequence(
        CuKey(cu, 0), 0, kMaxSequenceNumber, &sequence, &found));
    ASSERT_FALSE(found);
  }
}

TEST_F(DeltaCuFastIndexTest, PointGetMatchesPlainRepAcrossDataAndConsume) {
  constexpr uint64_t kCus = 64;
  DeltaCuMemTableFactory plain_factory(false);
  std::unique_ptr<MemTableRep> plain(
      plain_factory.CreateMemTableRep(cmp_, &arena_, nullptr, nullptr));
  for (uint64_t cu = 1; cu <= kCus; ++cu) {
    for (MemTableRep* rep : {fast_rep_.get(), plain.get()}) {
      Add(rep, cu, 10, 1, cu + 100, kTypeValue, 8);
      Add(rep, cu, 10, 1, cu + 200, kTypeDeletion, 0);
    }
  }
  auto callback = [](void* target, const char* entry) -> bool {
    static_cast<std::vector<std::string>*>(target)->push_back(
        GetLengthPrefixedSlice(entry).ToString());
    return true;
  };
  for (uint64_t cu = 1; cu <= kCus; ++cu) {
    LookupKey lookup(CuKey(cu, 10, 1), kMaxSequenceNumber);
    std::vector<std::string> fast_values, plain_values;
    Status fast_status, plain_status;
    fast_rep_->Get(lookup, &fast_values, callback, &fast_status);
    plain->Get(lookup, &plain_values, callback, &plain_status);
    ASSERT_OK(fast_status);
    ASSERT_OK(plain_status);
    ASSERT_EQ(plain_values, fast_values);
    ASSERT_FALSE(fast_values.empty());
  }
}

TEST_F(DeltaCuFastIndexTest, SaturatedIndexFallsBackWithoutLosingCus) {
  DeltaCuMemTableFactory small_factory(true, size_t{64} * 4);
  std::unique_ptr<MemTableRep> rep(
      small_factory.CreateMemTableRep(cmp_, &arena_, nullptr, nullptr));
  constexpr uint64_t kCus = 300;
  for (uint64_t cu = 1; cu <= kCus; ++cu)
    Add(rep.get(), cu, 0, 1, cu, kTypeDeletion, 0);
  const auto stats = rep->GetDeltaCuIndexStats();
  EXPECT_GT(stats.hash_insert_rejected, 0U);
  EXPECT_LE(stats.hash_slots, size_t{64} * 4);
  for (uint64_t cu = 1; cu <= kCus; ++cu) {
    SequenceNumber sequence = 0;
    bool found = false;
    ASSERT_OK(rep->GetLatestConsumeSequence(
        CuKey(cu, 0), 0, kMaxSequenceNumber, &sequence, &found));
    ASSERT_TRUE(found) << cu;
    ASSERT_EQ(cu, sequence);
  }
}

TEST_F(DeltaCuFastIndexTest, ConcurrentSaturationStaysWithinBudget) {
  DeltaCuMemTableFactory small_factory(true, size_t{64} * 4);
  std::unique_ptr<MemTableRep> rep(
      small_factory.CreateMemTableRep(cmp_, &arena_, nullptr, nullptr));
  constexpr uint64_t kCus = 512;
  std::vector<std::thread> writers;
  for (unsigned thread = 0; thread < 8; ++thread) {
    writers.emplace_back([&, thread] {
      for (uint64_t cu = thread + 1; cu <= kCus; cu += 8)
        Add(rep.get(), cu, 0, 1, cu, kTypeDeletion, 0);
    });
  }
  for (auto& writer : writers) writer.join();
  const auto stats = rep->GetDeltaCuIndexStats();
  EXPECT_LE(stats.hash_slots, size_t{64} * 4);
  EXPECT_GT(stats.hash_insert_rejected, 0U);
  for (uint64_t cu = 1; cu <= kCus; ++cu) {
    SequenceNumber sequence = 0;
    bool found = false;
    ASSERT_OK(rep->GetLatestConsumeSequence(
        CuKey(cu, 0), 0, kMaxSequenceNumber, &sequence, &found));
    ASSERT_TRUE(found) << cu;
    ASSERT_EQ(cu, sequence);
  }
}

TEST_F(DeltaCuFastIndexTest, ConcurrentCreateAndLookup) {
  constexpr uint64_t kCus = 512;
  std::atomic<bool> start{false};
  std::vector<std::thread> writers;
  for (unsigned thread = 0; thread < 4; ++thread) {
    writers.emplace_back([&, thread] {
      while (!start.load(std::memory_order_acquire)) {
      }
      for (uint64_t cu = thread + 1; cu <= kCus; cu += 4)
        Add(fast_rep_.get(), cu, 0, 1, cu, kTypeDeletion, 0);
    });
  }
  std::atomic<bool> done{false};
  std::vector<std::thread> readers;
  for (unsigned thread = 0; thread < 3; ++thread) {
    readers.emplace_back([&] {
      while (!done.load(std::memory_order_acquire)) {
        for (uint64_t cu = 1; cu <= kCus; ++cu) {
          SequenceNumber sequence = 0;
          bool found = false;
          ASSERT_OK(fast_rep_->GetLatestConsumeSequence(
              CuKey(cu, 0), 0, kMaxSequenceNumber, &sequence, &found));
          if (found) {
            ASSERT_EQ(cu, sequence);
          }
        }
      }
    });
  }
  start.store(true, std::memory_order_release);
  for (auto& writer : writers) writer.join();
  done.store(true, std::memory_order_release);
  for (auto& reader : readers) reader.join();
  for (uint64_t cu = 1; cu <= kCus; ++cu) {
    SequenceNumber sequence = 0;
    bool found = false;
    ASSERT_OK(fast_rep_->GetLatestConsumeSequence(
        CuKey(cu, 0), 0, kMaxSequenceNumber, &sequence, &found));
    ASSERT_TRUE(found) << cu;
    ASSERT_EQ(cu, sequence);
  }
}

TEST_F(DeltaCuRepTest, ConsumeLookupCacheDoesNotOutliveItsRepIdentity) {
  SequenceNumber latest = 0;
  bool found = false;
  Add(7, 0, 1, 1, kTypeDeletion);
  ASSERT_OK(rep_->GetLatestConsumeSequence(CuKey(7, 0), 0, kMaxSequenceNumber,
                                           &latest, &found));
  ASSERT_TRUE(found);
  // Keep the original allocator alive: stale CU pointers can still contain
  // plausible, readable history when the rep's heap address is reused.
  for (unsigned n = 0; n < 128; ++n) {
    rep_.reset();
    rep_.reset(factory_.CreateMemTableRep(cmp_, &arena_, nullptr, nullptr));
    Add(9, 0, 1, n + 2, kTypeDeletion);
    ASSERT_OK(rep_->GetLatestConsumeSequence(CuKey(7, 0), 0, kMaxSequenceNumber,
                                             &latest, &found));
    ASSERT_FALSE(found);
    Add(7, 0, 1, n + 1000, kTypeDeletion);
    ASSERT_OK(rep_->GetLatestConsumeSequence(CuKey(7, 0), 0, kMaxSequenceNumber,
                                             &latest, &found));
    ASSERT_TRUE(found);
    ASSERT_EQ(n + 1000, latest);
  }
}

TEST_F(DeltaCuRepTest, WriteCuCacheDoesNotOutliveItsRepIdentity) {
  Add(7, 0, 1, 1, kTypeDeletion);
  rep_.reset();
  rep_.reset(factory_.CreateMemTableRep(cmp_, &arena_, nullptr, nullptr));
  Add(7, 1, 2, 2, kTypeDeletion);

  SequenceNumber latest = 0;
  bool found = false;
  ASSERT_OK(rep_->GetLatestConsumeSequence(
      CuKey(7, 1, 2), 0, kMaxSequenceNumber, &latest, &found));
  ASSERT_TRUE(found);
  ASSERT_EQ(2U, latest);
}

TEST_F(DeltaCuRepTest, OrderedReadLeavesAvoidRepackingTinyBatches) {
  size_t compactions = 0;
  SyncPoint::GetInstance()->SetCallBack("DeltaCuRep::ReadIndex:Compacted",
                                        [&](void*) { ++compactions; });
  SyncPoint::GetInstance()->EnableProcessing();
  std::atomic<uint32_t> published{0};
  std::atomic<bool> done{false};
  std::thread reader([&] {
    std::unique_ptr<MemTableRep::Iterator> it(rep_->GetIterator());
    while (!done.load(std::memory_order_acquire)) {
      uint32_t n = published.load(std::memory_order_acquire);
      if (!n) continue;
      InternalKey target(CuKey(1, n - 1), kMaxSequenceNumber,
                         kValueTypeForSeek);
      it->Seek(target.Encode(), nullptr);
      EXPECT_TRUE(it->Valid());
      if (it->Valid()) {
        EXPECT_EQ(CuKey(1, n - 1),
                  ExtractUserKey(it->GetInternalKey()).ToString());
      }
    }
  });
  MemTableRep::BatchContext storage;
  for (uint32_t n = 0; n < 32768; ++n) {
    uint64_t original = n + 1;
    void* batch = rep_->BeginBatchContext(&storage, &original);
    Add(1, n, 1, original, kTypeDeletion, 0, true, batch);
    rep_->EndBatchContext(batch);
    published.store(n + 1, std::memory_order_release);
  }
  done.store(true, std::memory_order_release);
  reader.join();
  ASSERT_EQ(0U, compactions);  // Sorted leaves never need a packed rewrite.
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  std::unique_ptr<MemTableRep::Iterator> it(rep_->GetIterator());
  it->SeekToLast();
  for (int n = 32767; n >= 0; --n, it->Prev()) {
    ASSERT_TRUE(it->Valid());
    ASSERT_EQ(CuKey(1, n), ExtractUserKey(it->GetInternalKey()).ToString());
  }
  ASSERT_FALSE(it->Valid());
}

TEST_F(DeltaCuRepTest, AbortedConsumeEncodingDoesNotInstallOrHoldCuWriter) {
  const auto key = CuKey(1, 7);
  char* encoded;
  MemTableRep::AllocationContext context;
  auto handle =
      rep_->EncodeEntry(38, key, Slice(), PackSequenceAndType(1, kTypeDeletion),
                        &encoded, &context);
  rep_->AbortAllocation(handle);
  Add(1, 7, 1, 1);
  std::unique_ptr<MemTableRep::Iterator> it(rep_->GetIterator());
  it->SeekToFirst();
  ASSERT_TRUE(it->Valid());
  ASSERT_EQ(kTypeValue, ExtractValueType(it->GetInternalKey()));
  ASSERT_TRUE(it->IsKeyPinned());
  it->Next();
  ASSERT_FALSE(it->Valid());
}

TEST_F(DeltaCuRepTest, ReadIndexChargesActualCapacityAndReleasesWriteBufferManager) {
  WriteBufferManager manager(64U << 10);
  AllocTracker tracker(&manager);
  {
    ConcurrentArena charged_arena(4096, &tracker);
    std::unique_ptr<MemTableRep> rep(
        factory_.CreateMemTableRep(cmp_, &charged_arena, nullptr, nullptr));
    rep->SetWriteBufferManager(&manager);
    for (uint32_t offset = 0; offset < 60000; ++offset) {
      const auto user = CuKey(7, offset);
      char* encoded;
      MemTableRep::AllocationContext context;
      auto handle = rep->EncodeEntry(
          38, user, Slice(),
          PackSequenceAndType(offset / 2048 + 1, kTypeDeletion),
          &encoded, &context);
      ASSERT_TRUE(rep->InsertKeyConcurrently(handle));
    }
    // The stable key copies, lookup nodes and CU metadata share the same
    // allowance as the native arena, including its reserved unused space.
    const auto external = rep->ApproximateMemoryUsage();
    ASSERT_GT(external, 60000U * 38);
    ASSERT_EQ(charged_arena.MemoryAllocatedBytes() + external,
              manager.memory_usage());
    ASSERT_EQ(manager.memory_usage(), manager.mutable_memtable_memory_usage());
    ASSERT_TRUE(manager.ShouldFlush());
    std::unique_ptr<MemTableRep::Iterator> it(rep->GetIterator());
    const auto before = manager.memory_usage();
    InternalKey target(CuKey(7, 59000).substr(0, 20), kMaxSequenceNumber,
                       kValueTypeForSeek);
    it->Seek(target.Encode(), nullptr);
    ASSERT_TRUE(it->Valid());
    ASSERT_EQ(CuKey(7, 59000), ExtractUserKey(it->GetInternalKey()).ToString());
    ASSERT_EQ(before, manager.memory_usage());
    it.reset();
    rep->MarkReadOnly();
    tracker.DoneAllocating();
    ASSERT_EQ(0U, manager.mutable_memtable_memory_usage());
    ASSERT_EQ(before, manager.memory_usage());
    rep.reset();
    ASSERT_EQ(charged_arena.MemoryAllocatedBytes(), manager.memory_usage());
  }
  tracker.FreeMem();
  ASSERT_EQ(0U, manager.memory_usage());
  ASSERT_EQ(0U, manager.mutable_memtable_memory_usage());
}

TEST_F(DeltaCuRepTest, RamConsumeErrorsReachPointGetIteratorAndFlush) {
  const auto path = test::PerThreadDBPath("cu_ram_consume_corrupt");
  Options options;
  options.create_if_missing = true;
  options.memtable_factory = std::make_shared<DeltaCuMemTableFactory>();
  options.memtable_protection_bytes_per_key = 8;
  options.disable_auto_compactions = true;
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  ASSERT_OK(db->Put(WriteOptions(), CuKey(1, 0), "base"));
  ASSERT_OK(db->Flush(FlushOptions()));
  SyncPoint::GetInstance()->SetCallBack(
      "DeltaCuRep::Consume:Checksum",
      [](void* p) { static_cast<char*>(p)[0] ^= 1; });
  SyncPoint::GetInstance()->EnableProcessing();
  WriteOptions write;
  write.protection_bytes_per_key = 8;
  const auto deleted = db->Delete(write, CuKey(1, 0));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_OK(deleted);
  std::string value;
  ASSERT_TRUE(db->Get(ReadOptions(), CuKey(1, 0), &value).IsCorruption());
  std::unique_ptr<Iterator> it(db->NewIterator(ReadOptions()));
  it->SeekToFirst();
  ASSERT_FALSE(it->Valid());
  ASSERT_TRUE(it->status().IsCorruption());
  it.reset();
  ASSERT_TRUE(db->Flush(FlushOptions()).IsCorruption());
  db.reset();
  ASSERT_OK(DestroyDB(path, options));
}

TEST_F(DeltaCuRepTest,
       RamConsumeSegmentsRetainOriginalProtectionAndBoundaries) {
  const auto prefix = CuKey(9, 0);
  for (size_t protection : {0U, 1U, 2U, 4U, 8U}) {
    DeltaCuConsumeIndex index(&arena_, prefix.data(), protection);
    for (uint32_t row = 0; row < 60000; ++row) {
      const auto key = CuKey(9, row);
      SequenceNumber sequence = row / 2048 + 1;
      char checksum[8];
      EncodeFixed64(checksum, ProtectionInfo64()
                                  .ProtectKVO(key, Slice(), kTypeDeletion)
                                  .ProtectS(sequence)
                                  .GetVal());
      ASSERT_TRUE(index.Add(key, sequence, checksum));
    }
    ASSERT_EQ(60000U, index.NumEntries());
    std::vector<DeltaCuConsumeIndex::Span> spans;
    ASSERT_OK(index.Snapshot(&spans));
    ASSERT_EQ(30U, spans.size());
    uint64_t covered = 0;
    for (const auto& span : spans) {
      ASSERT_EQ((span.sequence - 1) * 2048, span.first);
      ASSERT_EQ(std::min(uint64_t{59999}, span.sequence * 2048 - 1), span.last);
      covered += uint64_t(span.last) - span.first + 1;
    }
    ASSERT_EQ(60000U, covered);
    ASSERT_TRUE(index.Contains(CuKey(9, 2048), 2));
    ASSERT_FALSE(index.Contains(CuKey(9, 2048), 1));
    ASSERT_FALSE(index.Contains(CuKey(9, 2048, 2), 2));
  }
}

TEST_F(DeltaCuRepTest, RamConsumeOutOfOrderDuplicateAndMaximumOffset) {
  const auto prefix = CuKey(9, 0);
  DeltaCuConsumeIndex index(&arena_, prefix.data(), 8);
  auto add = [&](uint32_t row, SequenceNumber sequence = 1) {
    const auto key = CuKey(9, row);
    char checksum[8];
    EncodeFixed64(checksum, ProtectionInfo64()
                                .ProtectKVO(key, Slice(), kTypeDeletion)
                                .ProtectS(sequence)
                                .GetVal());
    return index.Add(key, sequence, checksum);
  };
  ASSERT_TRUE(add(0));
  ASSERT_TRUE(add(100));
  for (uint32_t row = 1; row < 100; ++row) ASSERT_TRUE(add(row));
  // A cached left run must stop before the already-present right run.
  ASSERT_FALSE(add(100));
  ASSERT_TRUE(add(UINT32_MAX - 1));
  ASSERT_TRUE(add(UINT32_MAX));
  ASSERT_FALSE(add(UINT32_MAX));
  ASSERT_TRUE(add(100, 2));
  std::vector<DeltaCuConsumeIndex::Span> spans;
  ASSERT_OK(index.Snapshot(&spans));
  ASSERT_EQ(3U, spans.size());
  ASSERT_EQ(2U, spans[0].sequence);
  ASSERT_EQ(0U, spans[1].first);
  ASSERT_EQ(100U, spans[1].last);
  ASSERT_EQ(UINT32_MAX, spans[2].last);
  ASSERT_EQ(104U, index.NumEntries());
}

TEST_F(DeltaCuRepTest, RamConsumeConcurrentWritersAndUnitSnapshots) {
  const auto prefix = CuKey(9, 0);
  DeltaCuConsumeIndex index(&arena_, prefix.data(), 8);
  std::atomic<unsigned> finished{0};
  std::vector<std::thread> writers;
  for (unsigned worker = 0; worker < 4; ++worker) {
    writers.emplace_back([&, worker] {
      for (uint32_t n = 0; n < 4000; ++n) {
        const auto key = CuKey(9, n * 4 + worker);
        char checksum[8];
        EncodeFixed64(checksum, ProtectionInfo64()
                                    .ProtectKVO(key, Slice(), kTypeDeletion)
                                    .ProtectS(1)
                                    .GetVal());
        EXPECT_TRUE(index.Add(key, 1, checksum));
      }
      ++finished;
    });
  }
  while (finished.load() != 4) {
    std::vector<DeltaCuConsumeIndex::Span> spans;
    ASSERT_OK(index.Snapshot(&spans));
    for (size_t n = 1; n < spans.size(); ++n)
      ASSERT_LT(spans[n - 1].last, spans[n].first);
    std::this_thread::yield();
  }
  for (auto& writer : writers) writer.join();
  std::vector<DeltaCuConsumeIndex::Span> spans;
  ASSERT_OK(index.Snapshot(&spans));
  ASSERT_EQ(1U, spans.size());
  ASSERT_EQ(0U, spans[0].first);
  ASSERT_EQ(15999U, spans[0].last);
  ASSERT_EQ(16000U, index.NumEntries());
}

TEST_F(DeltaCuRepTest, RamConsumeRejectsCorruptUnitEndpoints) {
  const auto prefix = CuKey(9, 0);
  DeltaCuConsumeIndex index(&arena_, prefix.data(), 8);
  char checksum[8] = {};
  ASSERT_TRUE(index.Add(CuKey(9, 0), 1, checksum));
  std::vector<DeltaCuConsumeIndex::Span> spans;
  ASSERT_TRUE(index.Snapshot(&spans).IsCorruption());
}

TEST_F(DeltaCuRepTest,
       MonotoneSpanMaterializationMatchesPointsAndRejectsHiddenOverlap) {
  DeltaCuConsume spans, points;
  std::mt19937 random(0x535354);
  uint32_t cursor = 0;
  for (unsigned n = 0; n < 256; ++n) {
    const uint32_t first = cursor, last = first + random() % 3;
    const SequenceNumber sequence = 1 + n / 4;
    const auto key = CuKey(19, first);
    ASSERT_TRUE(spans.AddSpan(Slice(key.data(), 16), Slice(key.data() + 20, 8),
                              sequence, first, last));
    for (uint32_t offset = first; offset <= last; ++offset) {
      InternalKey point(CuKey(19, offset), sequence, kTypeDeletion);
      ASSERT_TRUE(points.Add(point.Encode()));
    }
    cursor = last + 1 + random() % 3;
  }
  std::string encoded_spans, encoded_points;
  spans.EncodeTo(&encoded_spans);
  points.EncodeTo(&encoded_points);
  ASSERT_EQ(encoded_points, encoded_spans);
  ASSERT_EQ(points.NumEntries(), spans.NumEntries());
  DeltaCuConsume decoded;
  ASSERT_OK(decoded.DecodeFrom(encoded_spans));
  ASSERT_EQ(spans.NumEntries(), decoded.NumEntries());

  DeltaCuConsume overlap;
  const auto key = CuKey(19, 50);
  const Slice cu(key.data(), 16), event(key.data() + 20, 8);
  ASSERT_TRUE(overlap.AddSpan(cu, event, 5, 1, 100));
  ASSERT_TRUE(overlap.AddSpan(cu, event, 6, 10, 10));
  std::string before, after;
  overlap.EncodeTo(&before);
  // The last range ends at 10, but the prefix envelope still reaches 100.
  ASSERT_FALSE(overlap.AddSpan(cu, event, 5, 50, 50));
  overlap.EncodeTo(&after);
  ASSERT_EQ(before, after);
  ASSERT_TRUE(overlap.AddSpan(cu, event, 7, 50, 50));
  ASSERT_TRUE(overlap.AddSpan(cu, event, 8, 0, 0));
  ASSERT_TRUE(overlap.AddSpan(cu, event, 9, 200, 201));
  SequenceNumber latest = 0;
  ASSERT_TRUE(overlap.GetLatestConsumeSequence(
      key, 0, 100, kDisableGlobalSequenceNumber, &latest));
  ASSERT_EQ(7U, latest);
}

TEST_F(DeltaCuRepTest, AffineConsumeMatchesExactExpandedHistory) {
  DeltaCuConsume consume;
  std::vector<std::string> keys;
  auto add = [&](uint64_t cu, uint32_t off, uint64_t event,
                 SequenceNumber seq) {
    keys.push_back(InternalKey(CuKey(cu, off, event), seq, kTypeDeletion)
                       .Encode()
                       .ToString());
  };
  for (uint32_t off = 100; off < 450; ++off) {
    if (off == 420) continue;  // Never infer a missing offset/event.
    add(7, off, 1000 + off, off < 400 ? 40 : 50);
  }
  // The intercept may be negative modulo 2^64, but actual events never wrap.
  for (uint32_t off = 500; off < 510; ++off) add(7, off, off - 499, 60);
  add(7, 200, 1200, 30);  // Exact historical identity stays separate.
  for (uint32_t off = 0; off < 20; ++off) add(7, off, 5, 20);
  add(7, 700, UINT64_MAX - 1, 70);
  add(7, 701, UINT64_MAX, 70);
  add(7, 702, 0, 70);  // No event wrap across an affine range.
  add(8, UINT32_MAX - 1, 1, 80);
  add(8, UINT32_MAX, 2, 80);
  std::sort(keys.begin(), keys.end(), [&](const auto& a, const auto& b) {
    return cmp_.comparator.Compare(a, b) < 0;
  });
  for (const auto& key : keys) ASSERT_TRUE(consume.Add(key));
  std::string encoded;
  uint64_t entries = 0, runs = 0;
  consume.EncodeTo(&encoded, &entries, &runs);
  ASSERT_EQ(4, encoded[0]);
  ASSERT_GT(entries, 300U);
  ASSERT_LT(runs, 12U);
  ASSERT_LT(encoded.size(), consume.EstimatedEncodedSize());
  ASSERT_LT(encoded.size(), 900U);
  DeltaCuConsume decoded;
  ASSERT_OK(decoded.DecodeFrom(encoded));
  ASSERT_EQ(keys.size(), decoded.NumEntries());
  ASSERT_FALSE(decoded.HasExactCoverage());
  std::string encoded_again;
  decoded.EncodeTo(&encoded_again);
  ASSERT_EQ(encoded, encoded_again);
  char endpoint[36];
  decoded.FirstInternalKey(endpoint);
  ASSERT_EQ(keys.front(), std::string(endpoint, 36));
  decoded.LastInternalKey(endpoint);
  ASSERT_EQ(keys.back(), std::string(endpoint, 36));
  ReadOptions ro;
  std::unique_ptr<InternalIterator> it(decoded.NewIterator(
      cmp_.comparator, ro, nullptr, kDisableGlobalSequenceNumber));
  it->SeekToFirst();
  for (const auto& key : keys) {
    ASSERT_TRUE(it->Valid());
    ASSERT_EQ(key, it->key().ToString());
    MemTableRep::ConsumeSpan span;
    ASSERT_TRUE(it->GetCurrentConsumeSpan(&span));
    ASSERT_EQ(Slice(key.data() + 20, 8), Slice(span.event.data(), 8));
    ASSERT_FALSE(span.exact_coverage);
    it->Next();
  }
  ASSERT_FALSE(it->Valid());
  it->SeekToLast();
  for (auto k = keys.rbegin(); k != keys.rend(); ++k, it->Prev()) {
    ASSERT_TRUE(it->Valid());
    ASSERT_EQ(*k, it->key().ToString());
  }
  ASSERT_FALSE(it->Valid());
  for (uint32_t off : {0U, 1U, 99U, 100U, 199U, 200U, 201U, 419U, 420U, 421U,
                       449U, 450U, 500U, 702U, UINT32_MAX}) {
    for (uint64_t event :
         {uint64_t{0}, uint64_t{5}, uint64_t{1000} + off, UINT64_MAX}) {
      auto user = CuKey(7, off, event);
      for (size_t length :
           {size_t{8}, size_t{16}, size_t{17}, size_t{20}, size_t{28}}) {
        InternalKey target(user.substr(0, length), 35, kTypeValue);
        auto lower =
            std::lower_bound(keys.begin(), keys.end(), target.Encode(),
                             [&](const auto& a, const Slice& b) {
                               return cmp_.comparator.Compare(a, b) < 0;
                             });
        it->Seek(target.Encode());
        ASSERT_EQ(lower != keys.end(), it->Valid());
        if (it->Valid()) {
          ASSERT_EQ(*lower, it->key().ToString());
        }
        auto upper =
            std::upper_bound(keys.begin(), keys.end(), target.Encode(),
                             [&](const Slice& a, const auto& b) {
                               return cmp_.comparator.Compare(a, b) < 0;
                             });
        it->SeekForPrev(target.Encode());
        ASSERT_EQ(upper != keys.begin(), it->Valid());
        if (it->Valid()) {
          ASSERT_EQ(*std::prev(upper), it->key().ToString());
        }
      }
      for (SequenceNumber seq : {SequenceNumber{0}, SequenceNumber{30},
                                 SequenceNumber{40}, kMaxSequenceNumber}) {
        std::vector<SequenceNumber> expected;
        for (const auto& k : keys)
          if (ExtractUserKey(k) == user && GetInternalKeySeqno(k) <= seq)
            expected.push_back(GetInternalKeySeqno(k));
        for (auto global : {kDisableGlobalSequenceNumber, SequenceNumber{12}}) {
          std::vector<SequenceNumber> effective = expected;
          if (global != kDisableGlobalSequenceNumber) {
            effective.clear();
            for (const auto& k : keys)
              if (ExtractUserKey(k) == user && global <= seq)
                effective.push_back(global);
          }
          std::vector<MemTableRep::ConsumeSpan> spans;
          ASSERT_EQ(!effective.empty(),
                    decoded.GetConsumeHistory(user, seq, global, &spans));
          ASSERT_EQ(effective.size(), spans.size());
          for (size_t n = 0; n < spans.size(); ++n)
            ASSERT_EQ(effective[n], spans[n].sequence);
          SequenceNumber latest = 999;
          auto expected_latest = std::find_if(
              effective.begin(), effective.end(), [](auto n) { return n > 0; });
          ASSERT_EQ(
              expected_latest != effective.end(),
              decoded.GetLatestConsumeSequence(user, 0, seq, global, &latest));
          if (expected_latest != effective.end()) {
            ASSERT_EQ(*expected_latest, latest);
          }
          InternalKey target(user, seq, kTypeDeletion);
          std::unique_ptr<InternalIterator> point(
              decoded.NewPointIterator(target.Encode(), global));
          ASSERT_EQ(!effective.empty(), point != nullptr);
          if (point) {
            for (const auto value : effective) {
              ASSERT_TRUE(point->Valid());
              ASSERT_EQ(value, GetInternalKeySeqno(point->key()));
              ASSERT_EQ(user, ExtractUserKey(point->key()).ToString());
              point->Next();
            }
            ASSERT_FALSE(point->Valid());
          }
        }
      }
    }
  }
  for (size_t n = 1; n + 1 < keys.size(); ++n) {
    it->Seek(keys[n]);
    it->Prev();
    ASSERT_EQ(keys[n - 1], it->key().ToString());
    it->Next();
    ASSERT_EQ(keys[n], it->key().ToString());
    it->Next();
    ASSERT_EQ(keys[n + 1], it->key().ToString());
  }
}

TEST_F(DeltaCuRepTest, AffineConsumeRejectsMalformedCoverage) {
  const auto cu = CuKey(7, 0, 1000);
  auto page = [&](uint64_t count, uint64_t event, uint8_t mode,
                  const std::vector<std::array<uint64_t, 3>>& ranges) {
    std::string out(1, 4);
    PutVarint64(&out, count);
    PutVarint32(&out, 1);
    out.append(cu.data(), 16);
    for (unsigned n = 0; n < 8; ++n) out.push_back(char(event >> (56 - n * 8)));
    out.push_back(char(mode));
    PutVarint32(&out, static_cast<uint32_t>(ranges.size()));
    for (const auto& r : ranges) {
      PutVarint32(&out, static_cast<uint32_t>(r[0]));
      PutVarint32(&out, static_cast<uint32_t>(r[1]));
      PutVarint64(&out, r[2]);
    }
    return out;
  };
  const auto valid = page(300, 1000, 2, {{0, 299, 40}});
  DeltaCuConsume decoded;
  ASSERT_OK(decoded.DecodeFrom(valid));
  ASSERT_EQ(300U, decoded.NumEntries());
  ASSERT_FALSE(decoded.HasExactCoverage());
  ASSERT_FALSE(decoded.Add(InternalKey(cu, 50, kTypeDeletion).Encode()));
  for (size_t cut = 0; cut < valid.size(); ++cut) {
    ASSERT_TRUE(decoded.DecodeFrom(Slice(valid.data(), cut)).IsCorruption());
    ASSERT_EQ(300U, decoded.NumEntries());
  }
  for (auto bad : {page(299, 1000, 2, {{0, 299, 40}}),
                   page(300, UINT64_MAX, 2, {{0, 299, 40}}),
                   page(300, 1000, 5, {{0, 299, 40}}),
                   page(300, 1000, 2, {{UINT32_MAX, 299, 40}}),
                   page(300, 1000, 2, {{0, 299, kMaxSequenceNumber + 1}}),
                   page(4, 1000, 2, {{0, 1, 40}, {1, 1, 30}})})
    ASSERT_TRUE(decoded.DecodeFrom(bad).IsCorruption());
  auto old = valid;
  old[0] = 3;
  ASSERT_TRUE(decoded.DecodeFrom(old).IsCorruption());
  auto duplicate = valid;
  auto constant = page(1, 1000, 0, {{0, 0, 40}});
  // Construct header independently so count varint width is not assumed.
  duplicate.assign(1, 4);
  PutVarint64(&duplicate, 301);
  PutVarint32(&duplicate, 2);
  duplicate.append(valid.data() + 4, valid.size() - 4);
  duplicate.append(constant.data() + 3, constant.size() - 3);
  ASSERT_TRUE(decoded.DecodeFrom(duplicate).IsCorruption());
  // A distinct sequence at the intersection is legal historical evidence.
  constant = page(1, 1000, 0, {{0, 0, 30}});
  duplicate.assign(1, 4);
  PutVarint64(&duplicate, 301);
  PutVarint32(&duplicate, 2);
  duplicate.append(valid.data() + 4, valid.size() - 4);
  duplicate.append(constant.data() + 3, constant.size() - 3);
  ASSERT_OK(decoded.DecodeFrom(duplicate));
  std::vector<MemTableRep::ConsumeSpan> history;
  ASSERT_TRUE(decoded.GetConsumeHistory(cu, 40, kDisableGlobalSequenceNumber,
                                        &history));
  ASSERT_EQ(2U, history.size());
  ASSERT_EQ(40U, history[0].sequence);
  ASSERT_EQ(30U, history[1].sequence);
}

TEST_F(DeltaCuRepTest, AffineConsumeSstPreservesSnapshotAndCompaction) {
  const auto path = test::PerThreadDBPath("affine_consume_sst");
  Options options;
  options.create_if_missing = true;
  options.memtable_factory = std::make_shared<DeltaCuMemTableFactory>();
  options.compression = kNoCompression;
  options.disable_auto_compactions = true;
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  WriteOptions write;
  write.protection_bytes_per_key = 8;
  for (uint32_t off = 0; off < 300; ++off)
    ASSERT_OK(db->Put(write, CuKey(7, off, 1000 + off), "old"));
  ASSERT_OK(db->Flush(FlushOptions()));
  const auto* snapshot = db->GetSnapshot();
  const auto external = path + "/affine.sst";
  {
    SstFileWriter writer(EnvOptions(), options);
    ASSERT_OK(writer.Open(external));
    for (uint32_t off = 0; off < 300; ++off) {
      if (off != 150) {
        ASSERT_OK(writer.Delete(CuKey(7, off, 1000 + off)));
      }
    }
    ASSERT_OK(writer.Finish());
  }
  IngestExternalFileOptions ingest;
  ASSERT_OK(db->IngestExternalFile({external}, ingest));
  TablePropertiesCollection properties;
  ASSERT_OK(db->GetPropertiesOfAllTables(&properties));
  uint64_t affine = 0;
  for (const auto& entry : properties) {
    auto found = entry.second->user_collected_properties.find(
        "rocksdb.delta.consume.affine.entries");
    if (found != entry.second->user_collected_properties.end())
      affine += std::stoull(found->second);
  }
  ASSERT_EQ(299U, affine);
  auto verify = [&] {
    for (uint32_t off = 0; off < 300; ++off) {
      std::string value;
      const auto status =
          db->Get(ReadOptions(), CuKey(7, off, 1000 + off), &value);
      if (off == 150) {
        ASSERT_OK(status);
        ASSERT_EQ("old", value);
      } else {
        ASSERT_TRUE(status.IsNotFound());
      }
      if (snapshot) {
        ReadOptions ro;
        ro.snapshot = snapshot;
        ASSERT_OK(db->Get(ro, CuKey(7, off, 1000 + off), &value));
        ASSERT_EQ("old", value);
      }
    }
    ASSERT_OK(db->VerifyChecksum());
  };
  verify();
  ASSERT_OK(db->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  verify();
  db->ReleaseSnapshot(snapshot);
  snapshot = nullptr;
  db.reset();
  options.memtable_factory = std::make_shared<SkipListFactory>();
  ASSERT_OK(DB::Open(options, path, &raw));
  db.reset(raw);
  verify();
  ASSERT_OK(db->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  verify();
  ASSERT_OK(db->Put(write, CuKey(7, 100, 1100), "new"));
  ASSERT_OK(db->Flush(FlushOptions()));
  db.reset();
  ASSERT_OK(DB::Open(options, path, &raw));
  db.reset(raw);
  std::string value;
  ASSERT_OK(db->Get(ReadOptions(), CuKey(7, 100, 1100), &value));
  ASSERT_EQ("new", value);
  db.reset();
  ASSERT_OK(DestroyDB(path, options));
}

TEST_F(DeltaCuRepTest, ConsumeRunCodecPreservesExactNativeOrderAndSeeks) {
  DeltaCuConsume consume;
  std::vector<std::string> keys;
  for (uint64_t cu : {0ULL, 7ULL, ~0ULL})
    for (uint32_t row : {0U, 1U, 255U, 256U, 65535U, 0xfffffffeU, 0xffffffffU})
      for (uint64_t event : {0ULL, 3ULL, ~0ULL})
        for (SequenceNumber seq :
             {SequenceNumber{0}, SequenceNumber{17}, kMaxSequenceNumber})
          keys.push_back(InternalKey(CuKey(cu, row, event), seq, kTypeDeletion)
                             .Encode()
                             .ToString());
  std::sort(keys.begin(), keys.end(), [&](const auto& a, const auto& b) {
    return cmp_.comparator.Compare(a, b) < 0;
  });
  for (const auto& key : keys) ASSERT_TRUE(consume.Add(key));
  std::string encoded;
  consume.EncodeTo(&encoded);
  DeltaCuConsume decoded;
  ASSERT_OK(decoded.DecodeFrom(encoded));
  ASSERT_EQ(keys.size(), decoded.NumEntries());
  ReadOptions options;
  std::unique_ptr<InternalIterator> it(decoded.NewIterator(
      cmp_.comparator, options, nullptr, kDisableGlobalSequenceNumber));
  auto forward = [&](size_t start) {
    for (size_t n = start; n < keys.size(); ++n, it->Next()) {
      ASSERT_TRUE(it->Valid());
      ASSERT_EQ(keys[n], it->key().ToString());
      ASSERT_TRUE(it->value().empty());
      ASSERT_FALSE(it->IsKeyPinned());
    }
    ASSERT_FALSE(it->Valid());
  };
  it->SeekToFirst();
  forward(0);
  it->SeekToLast();
  for (auto expected = keys.rbegin(); expected != keys.rend();
       ++expected, it->Prev()) {
    ASSERT_TRUE(it->Valid());
    ASSERT_EQ(*expected, it->key().ToString());
  }
  ASSERT_FALSE(it->Valid());
  for (uint64_t cu : {0ULL, 1ULL, 7ULL, 8ULL, ~0ULL})
    for (uint32_t row : {0U, 2U, 254U, 255U, 256U, 65536U, 0xffffffffU})
      for (size_t length :
           {size_t{8}, size_t{16}, size_t{17}, size_t{20}, size_t{28}}) {
        auto user = CuKey(cu, row, 2);
        user.resize(length);
        InternalKey target(user, 18, kTypeValue);
        const auto lower =
            std::lower_bound(keys.begin(), keys.end(), target.Encode(),
                             [&](const auto& a, const Slice& b) {
                               return cmp_.comparator.Compare(a, b) < 0;
                             });
        it->Seek(target.Encode());
        ASSERT_EQ(lower != keys.end(), it->Valid());
        if (it->Valid()) {
          ASSERT_EQ(*lower, it->key().ToString());
          forward(size_t(lower - keys.begin()));
        }
        const auto upper =
            std::upper_bound(keys.begin(), keys.end(), target.Encode(),
                             [&](const Slice& a, const auto& b) {
                               return cmp_.comparator.Compare(a, b) < 0;
                             });
        it->SeekForPrev(target.Encode());
        ASSERT_EQ(upper != keys.begin(), it->Valid());
        if (it->Valid()) {
          ASSERT_EQ(*std::prev(upper), it->key().ToString());
        }
      }
  for (size_t n = 1; n + 1 < keys.size(); ++n) {
    it->Seek(keys[n]);
    it->Prev();
    ASSERT_EQ(keys[n - 1], it->key().ToString());
    it->Next();
    ASSERT_EQ(keys[n], it->key().ToString());
    it->Next();
    ASSERT_EQ(keys[n + 1], it->key().ToString());
  }
}

TEST_F(DeltaCuRepTest, DecodedConsumeUsesCompactImmutableGroupDirectory) {
  DeltaCuConsume builder;
  constexpr uint32_t kGroups = 512;
  for (uint32_t n = 0; n < kGroups; ++n)
    ASSERT_TRUE(builder.Add(
        InternalKey(CuKey(9, n * 3, n * 2), n + 1, kTypeDeletion).Encode()));
  std::string encoded;
  builder.EncodeTo(&encoded);
  DeltaCuConsume decoded;
  ASSERT_OK(decoded.DecodeFrom(encoded));
  // Same exact history, without retaining one tree node per event in cache.
  ASSERT_LT(decoded.ApproximateMemoryUsage(), builder.ApproximateMemoryUsage());
  std::unique_ptr<InternalIterator> it(decoded.NewIterator(
      cmp_.comparator, ReadOptions(), nullptr, kDisableGlobalSequenceNumber));
  it->SeekToFirst();
  for (uint32_t n = 0; n < kGroups; ++n, it->Next()) {
    ASSERT_TRUE(it->Valid());
    ASSERT_EQ(CuKey(9, n * 3, n * 2), ExtractUserKey(it->key()).ToString());
    ASSERT_EQ(n + 1, GetInternalKeySeqno(it->key()));
    SequenceNumber sequence = 0;
    ASSERT_TRUE(decoded.GetLatestConsumeSequence(
        CuKey(9, n * 3, n * 2), 0, kMaxSequenceNumber,
        kDisableGlobalSequenceNumber, &sequence));
    ASSERT_EQ(n + 1, sequence);
  }
  ASSERT_FALSE(it->Valid());
  std::string reencoded;
  decoded.EncodeTo(&reencoded);
  ASSERT_EQ(encoded, reencoded);
}

TEST_F(DeltaCuRepTest, DecodedConsumeSortsGroupsAndRejectsSeparatedDuplicates) {
  auto group = [&](uint64_t event, uint32_t offset) {
    const auto key = CuKey(9, offset, event);
    std::string output = key.substr(0, 16) + key.substr(20, 8);
    output.push_back(0);  // Native range mode.
    PutVarint32(&output, 1);
    PutVarint32(&output, offset);
    PutVarint32(&output, 0);
    PutVarint64(&output, 17);
    return output;
  };
  std::string header(1, char(3));
  PutVarint64(&header, 3);
  PutVarint32(&header, 3);
  DeltaCuConsume decoded;
  ASSERT_OK(decoded.DecodeFrom(header + group(9, 3) + group(7, 1) + group(8, 2)));
  std::unique_ptr<InternalIterator> it(decoded.NewIterator(
      cmp_.comparator, ReadOptions(), nullptr, kDisableGlobalSequenceNumber));
  it->SeekToFirst();
  for (uint32_t n = 1; n <= 3; ++n, it->Next()) {
    ASSERT_TRUE(it->Valid());
    ASSERT_EQ(CuKey(9, n, n + 6), ExtractUserKey(it->key()).ToString());
  }
  ASSERT_FALSE(it->Valid());
  ASSERT_TRUE(decoded.DecodeFrom(header + group(9, 3) + group(7, 1) + group(9, 4))
                  .IsCorruption());
  ASSERT_EQ(3U, decoded.NumEntries());  // Failed decode preserves old contents.
}

TEST_F(DeltaCuRepTest, ConsumePointCursorUsesOnlyExactUserHistory) {
  DeltaCuConsume consume;
  std::vector<std::string> keys;
  // Interleaved event streams and repeated versions exercise both ends of
  // compressed runs; none of the many other events belong in a point cursor.
  for (uint64_t cu : {0ULL, 9ULL})
    for (uint32_t off : {0U, 1U, 2U, 10U, 11U, UINT32_MAX})
      for (uint64_t event : {0ULL, 1ULL, 3ULL, ~0ULL})
        for (SequenceNumber seq :
             {SequenceNumber{50}, SequenceNumber{25}, SequenceNumber{0}})
          keys.push_back(InternalKey(CuKey(cu, off, event), seq, kTypeDeletion)
                             .Encode()
                             .ToString());
  for (uint32_t off = 100; off < 1000; ++off)
    keys.push_back(
        InternalKey(CuKey(9, off, 5), 17, kTypeDeletion).Encode().ToString());
  std::sort(keys.begin(), keys.end(), [&](const auto& a, const auto& b) {
    return cmp_.comparator.Compare(a, b) < 0;
  });
  for (const auto& key : keys) ASSERT_TRUE(consume.Add(key));
  std::string encoded;
  consume.EncodeTo(&encoded);
  DeltaCuConsume decoded;
  ASSERT_OK(decoded.DecodeFrom(encoded));
  {
    std::vector<MemTableRep::ConsumeSpan> history;
    ASSERT_TRUE(decoded.GetConsumeHistory(
        CuKey(0, 0, 0), 25, kDisableGlobalSequenceNumber, &history));
    ASSERT_EQ(2U, history.size());
    ASSERT_EQ(25U, history[0].sequence);
    ASSERT_EQ(0U, history[1].sequence);
    history.clear();
    ASSERT_TRUE(decoded.GetConsumeHistory(
        CuKey(0, 0, 0), 24, kDisableGlobalSequenceNumber, &history));
    ASSERT_EQ(1U, history.size());
    ASSERT_EQ(0U, history[0].sequence);
    history.clear();
    ASSERT_TRUE(decoded.GetConsumeHistory(CuKey(0, 0, 0), 12, 12, &history));
    ASSERT_EQ(3U, history.size());
    for (const auto& span : history) ASSERT_EQ(12U, span.sequence);
    SequenceNumber latest = 0;
    ASSERT_TRUE(decoded.GetLatestConsumeSequence(
        CuKey(0, 0, 0), 24, 25, kDisableGlobalSequenceNumber, &latest));
    ASSERT_EQ(25U, latest);
    ASSERT_TRUE(decoded.GetLatestConsumeSequence(
        CuKey(0, 0, 0), 25, kMaxSequenceNumber, kDisableGlobalSequenceNumber,
        &latest));
    ASSERT_EQ(50U, latest);
    ASSERT_TRUE(
        decoded.GetLatestConsumeSequence(CuKey(0, 0, 0), 11, 12, 12, &latest));
    ASSERT_EQ(12U, latest);
  }
  for (auto global : {kDisableGlobalSequenceNumber, SequenceNumber{12}})
    for (uint64_t cu : {0ULL, 1ULL, 9ULL})
      for (uint32_t off :
           {0U, 1U, 3U, 10U, 99U, 100U, 101U, 998U, 999U, 1000U, UINT32_MAX})
        for (uint64_t event : {0ULL, 1ULL, 2ULL, 3ULL, 5ULL, ~0ULL}) {
          auto user = CuKey(cu, off, event);
          std::vector<std::string> history;
          for (const auto& key : keys)
            if (ExtractUserKey(key) == user) {
              history.push_back(key);
              if (global != kDisableGlobalSequenceNumber)
                EncodeFixed64(&history.back()[28],
                              PackSequenceAndType(global, kTypeDeletion));
            }
          for (SequenceNumber seq :
               {SequenceNumber{0}, SequenceNumber{11}, SequenceNumber{12},
                SequenceNumber{24}, SequenceNumber{25}, SequenceNumber{49},
                SequenceNumber{50}, kMaxSequenceNumber})
            for (auto type : {kTypeDeletion, kTypeValue}) {
              InternalKey target(user, seq, type);
              auto lower = std::lower_bound(
                  history.begin(), history.end(), target.Encode(),
                  [&](const auto& key, const Slice& seek) {
                    return cmp_.comparator.Compare(key, seek) < 0;
                  });
              std::unique_ptr<InternalIterator> point(
                  decoded.NewPointIterator(target.Encode(), global));
              ASSERT_EQ(lower != history.end(), point != nullptr);
              if (!point) continue;
              for (auto i = lower; i != history.end(); ++i, point->Next()) {
                ASSERT_TRUE(point->Valid());
                ASSERT_EQ(*i, point->key().ToString());
                ASSERT_FALSE(point->IsKeyPinned());
              }
              ASSERT_FALSE(point->Valid());
              point->SeekToLast();
              for (auto i = history.rbegin(); i != history.rend();
                   ++i, point->Prev()) {
                ASSERT_TRUE(point->Valid());
                ASSERT_EQ(*i, point->key().ToString());
              }
              ASSERT_FALSE(point->Valid());
              point->Seek(target.Encode());
              ASSERT_EQ(*lower, point->key().ToString());
              auto upper = std::upper_bound(
                  history.begin(), history.end(), target.Encode(),
                  [&](const Slice& seek, const auto& key) {
                    return cmp_.comparator.Compare(seek, key) < 0;
                  });
              point->SeekForPrev(target.Encode());
              ASSERT_EQ(upper != history.begin(), point->Valid());
              if (point->Valid()) {
                ASSERT_EQ(*std::prev(upper), point->key().ToString());
              }
            }
        }
}

TEST_F(DeltaCuRepTest, ConsumeSstHistorySeeksSparseOffsetRanges) {
  DeltaCuConsume consume;
  const std::string cu = CuKey(21, 0).substr(0, 16);
  const std::string event = CuKey(21, 0, 8).substr(20, 8);
  for (uint32_t offset = 0; offset < 512; offset += 2)
    ASSERT_TRUE(consume.AddSpan(cu, event, offset + 1, offset, offset));

  size_t history_ranges = 0;
  size_t latest_ranges = 0;
  SyncPoint::GetInstance()->SetCallBack("DeltaCuConsume::History:Range",
                                        [&](void*) { ++history_ranges; });
  SyncPoint::GetInstance()->SetCallBack("DeltaCuConsume::LatestHistory:Range",
                                        [&](void*) { ++latest_ranges; });
  SyncPoint::GetInstance()->EnableProcessing();
  std::vector<MemTableRep::ConsumeSpan> spans;
  ASSERT_TRUE(consume.GetConsumeHistory(CuKey(21, 400, 8), 1000,
                                        kDisableGlobalSequenceNumber, &spans));
  ASSERT_EQ(1U, spans.size());
  EXPECT_EQ(1U, history_ranges);
  SequenceNumber latest = 0;
  ASSERT_TRUE(
      consume.GetLatestConsumeSequence(CuKey(21, 400, 8), 0, kMaxSequenceNumber,
                                       kDisableGlobalSequenceNumber, &latest));
  ASSERT_EQ(401U, latest);
  EXPECT_EQ(1U, latest_ranges);

  // Different sequence ranges may share a first offset, so range.last is not
  // globally sorted. The prefix envelope must still retain the older
  // overlapping span while skipping unrelated earlier runs.
  DeltaCuConsume overlap;
  ASSERT_TRUE(overlap.AddSpan(cu, event, 1, 100, 500));
  ASSERT_TRUE(overlap.AddSpan(cu, event, 2, 100, 100));
  spans.clear();
  ASSERT_TRUE(overlap.GetConsumeHistory(CuKey(21, 400, 8), 10,
                                        kDisableGlobalSequenceNumber, &spans));
  ASSERT_EQ(1U, spans.size());
  ASSERT_EQ(1U, spans.front().sequence);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

TEST_F(DeltaCuRepTest, ConsumeRunsCrossAllWindowsAndRejectPartialEncoding) {
  DeltaCuConsume consume;
  for (uint32_t row = 0; row < 60000; ++row)
    ASSERT_TRUE(
        consume.Add(InternalKey(CuKey(9, row), 1000, kTypeDeletion).Encode()));
  std::string encoded;
  consume.EncodeTo(&encoded);
  // One full 60k CU must remain one run, not 235 fixed offset buckets.
  ASSERT_LT(encoded.size(), 64U);
  DeltaCuConsume decoded;
  ASSERT_OK(decoded.DecodeFrom(encoded));
  ASSERT_EQ(60000U, decoded.NumEntries());
  for (size_t cut = 0; cut < encoded.size(); ++cut) {
    ASSERT_TRUE(decoded.DecodeFrom(Slice(encoded.data(), cut)).IsCorruption());
    ASSERT_EQ(60000U, decoded.NumEntries());
  }
  auto extra = encoded + "x";
  ASSERT_TRUE(decoded.DecodeFrom(extra).IsCorruption());
  auto unsupported = encoded;
  unsupported[0] = 0xff;
  ASSERT_TRUE(decoded.DecodeFrom(unsupported).IsCorruption());
  ReadOptions options;
  const auto lower = CuKey(9, 255), upper = CuKey(9, 512);
  Slice low(lower), high(upper);
  options.iterate_lower_bound = &low;
  options.iterate_upper_bound = &high;
  std::unique_ptr<InternalIterator> it(
      decoded.NewIterator(cmp_.comparator, options, nullptr, 1234));
  it->SeekToFirst();
  ASSERT_EQ(CuKey(9, 255), ExtractUserKey(it->key()).ToString());
  ASSERT_EQ(1234U, GetInternalKeySeqno(it->key()));
  it->SeekToLast();
  ASSERT_EQ(CuKey(9, 511), ExtractUserKey(it->key()).ToString());
}

TEST_F(DeltaCuRepTest, ConsumePendingBytesParticipateInFileSizeEstimate) {
  Options options;
  ImmutableOptions immutable(options);
  MutableCFOptions mutable_options(options);
  auto table = *options.table_factory->GetOptions<BlockBasedTableOptions>();
  IntTblPropCollectorFactories collectors;
  const std::string cf_name = "delta";
  const CompressionOptions compression_options;
  for (bool fragmented : {false, true}) {
    auto sink = std::make_unique<test::StringSink>();
    WritableFileWriter writer(std::move(sink), "", FileOptions());
    TableBuilderOptions build_options(
        immutable, mutable_options, cmp_.comparator, &collectors,
        kNoCompression, compression_options, 0, cf_name, 0);
    std::unique_ptr<TableBuilder> builder(
        NewDeltaCuTableBuilder(table, build_options, &writer));
    DeltaCuConsume reference;
    for (uint32_t off = 0; off < 60000; ++off) {
      InternalKey key(CuKey(1, off), fragmented ? off + 1 : 17, kTypeDeletion);
      builder->Add(key.Encode(), Slice());
      ASSERT_TRUE(reference.Add(key.Encode()));
    }
    ASSERT_OK(builder->status());
    std::string encoded;
    reference.EncodeTo(&encoded);
    ASSERT_GE(reference.EstimatedEncodedSize(), encoded.size());
    ASSERT_GE(builder->EstimatedFileSize(), encoded.size());
    ASSERT_EQ(0U, builder->FileSize());
    if (fragmented) {
      ASSERT_GT(builder->EstimatedFileSize(), 60000U);
    } else {
      ASSERT_LT(builder->EstimatedFileSize(), 256U);
    }
    DeltaCuConsume decoded;
    ASSERT_OK(decoded.DecodeFrom(encoded));
    ASSERT_EQ(reference.EstimatedEncodedSize(), decoded.EstimatedEncodedSize());
    ASSERT_OK(builder->Finish());
    ASSERT_EQ(builder->FileSize(), builder->EstimatedFileSize());
    ASSERT_OK(writer.Close());
  }
}

TEST_F(DeltaCuRepTest, ConsumeStreamsKeepFragmentedSequencesInOneDirectory) {
  DeltaCuConsume empty, decoded;
  std::string encoded;
  empty.EncodeTo(&encoded);
  ASSERT_OK(decoded.DecodeFrom(encoded));
  ASSERT_EQ(0U, decoded.NumEntries());
  ReadOptions options;
  std::unique_ptr<InternalIterator> it(decoded.NewIterator(
      cmp_.comparator, options, nullptr, kDisableGlobalSequenceNumber));
  it->SeekToFirst();
  ASSERT_FALSE(it->Valid());

  DeltaCuConsume fragmented;
  for (uint32_t row = 0; row < 8192; ++row)
    ASSERT_TRUE(fragmented.Add(
        InternalKey(CuKey(9, row), row + 1, kTypeDeletion).Encode()));
  // No map node / cursor per publication: one CU/event owns a flat span array.
  ASSERT_LT(fragmented.ApproximateMemoryUsage(), 24U * 8192);
  fragmented.EncodeTo(&encoded);
  ASSERT_LT(encoded.size(), 8U * 8192);
  ASSERT_OK(decoded.DecodeFrom(encoded));
  ASSERT_EQ(8192U, decoded.NumEntries());
  it.reset(decoded.NewIterator(cmp_.comparator, options, nullptr,
                               kDisableGlobalSequenceNumber));
  it->SeekToFirst();
  for (uint32_t row = 0; row < 8192; ++row, it->Next()) {
    ASSERT_TRUE(it->Valid());
    ASSERT_EQ(CuKey(9, row), ExtractUserKey(it->key()).ToString());
    ASSERT_EQ(row + 1, GetInternalKeySeqno(it->key()));
  }
  ASSERT_FALSE(it->Valid());

  DeltaCuConsume history;
  for (SequenceNumber sequence = 4096; sequence; --sequence)
    ASSERT_TRUE(history.Add(
        InternalKey(CuKey(11, 17), sequence, kTypeDeletion).Encode()));
  ASSERT_FALSE(
      history.Add(InternalKey(CuKey(11, 17), 1, kTypeDeletion).Encode()));
  ASSERT_FALSE(
      history.Add(InternalKey(CuKey(11, 16), 1, kTypeDeletion).Encode()));
  history.EncodeTo(&encoded);
  ASSERT_OK(decoded.DecodeFrom(encoded));
  it.reset(decoded.NewIterator(cmp_.comparator, options, nullptr,
                               kDisableGlobalSequenceNumber));
  for (SequenceNumber sequence = 1; sequence <= 4096; sequence += 31) {
    InternalKey target(CuKey(11, 17), sequence, kTypeValue);
    it->Seek(target.Encode());
    ASSERT_TRUE(it->Valid());
    ASSERT_EQ(sequence, GetInternalKeySeqno(it->key()));
    it->SeekForPrev(target.Encode());
    ASSERT_EQ(sequence != 4096, it->Valid());
    if (it->Valid()) {
      ASSERT_EQ(sequence + 1, GetInternalKeySeqno(it->key()));
    }
  }
}

TEST_F(DeltaCuRepTest,
       ConsumeSstHasNoDuplicateDataDeletesAndPreservesSnapshots) {
  const auto path = test::PerThreadDBPath("cu_consume_sst");
  Options options;
  options.create_if_missing = true;
  options.memtable_factory = std::make_shared<DeltaCuMemTableFactory>();
  options.compression = kNoCompression;
  options.disable_auto_compactions = true;
  BlockBasedTableOptions table;
  table.filter_policy.reset(NewBloomFilterPolicy(10, false));
  options.table_factory.reset(NewBlockBasedTableFactory(table));
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  WriteOptions write;
  write.protection_bytes_per_key = 8;
  for (uint32_t row = 0; row < 512; ++row) {
    ASSERT_OK(db->Put(write, CuKey(1, row), "old"));
    ASSERT_OK(db->Put(write, CuKey(2, row), "keep"));
  }
  ASSERT_OK(db->Flush(FlushOptions()));
  const Snapshot* snapshot = db->GetSnapshot();
  for (uint32_t row = 0; row < 512; ++row)
    ASSERT_OK(db->Delete(write, CuKey(1, row)));
  ASSERT_OK(db->Flush(FlushOptions()));
  TablePropertiesCollection properties;
  ASSERT_OK(db->GetPropertiesOfAllTables(&properties));
  unsigned consume_files = 0;
  for (const auto& entry : properties) {
    auto found = entry.second->user_collected_properties.find(
        DeltaCuJointDirectory::kProperty);
    if (found != entry.second->user_collected_properties.end()) {
      DeltaCuJointDirectory consumed;
      ASSERT_OK(consumed.DecodeFrom(found->second, UINT64_MAX));
      if (consumed.consumption.NumEntries() == 0) continue;
      ++consume_files;
      ASSERT_EQ(512U, entry.second->num_deletions);
      ASSERT_EQ(0U, entry.second->num_data_blocks);
      ASSERT_EQ(512U, consumed.consumption.NumEntries());
    }
  }
  ASSERT_EQ(1U, consume_files);
  for (uint32_t row : {0U, 255U, 256U, 511U}) {
    std::string value;
    ASSERT_TRUE(db->Get(ReadOptions(), CuKey(1, row), &value).IsNotFound());
    ReadOptions ro;
    ro.snapshot = snapshot;
    ASSERT_OK(db->Get(ro, CuKey(1, row), &value));
    ASSERT_EQ("old", value);
    ASSERT_OK(db->Get(ReadOptions(), CuKey(2, row), &value));
    ASSERT_EQ("keep", value);
  }
  // A snapshot retains both the consumed Put and its Delete through
  // compaction. The output builder must carry that exact source span into the
  // SST consume region while preserving the snapshot view.
  ASSERT_OK(db->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  std::string compacted_value;
  ASSERT_TRUE(
      db->Get(ReadOptions(), CuKey(1, 255), &compacted_value).IsNotFound());
  ReadOptions retained_snapshot;
  retained_snapshot.snapshot = snapshot;
  ASSERT_OK(db->Get(retained_snapshot, CuKey(1, 255), &compacted_value));
  ASSERT_EQ("old", compacted_value);
  ASSERT_OK(db->Get(ReadOptions(), CuKey(2, 255), &compacted_value));
  ASSERT_EQ("keep", compacted_value);
  properties.clear();
  ASSERT_OK(db->GetPropertiesOfAllTables(&properties));
  consume_files = 0;
  for (const auto& entry : properties) {
    if (entry.second->user_collected_properties.count(
            DeltaCuJointDirectory::kProperty)) {
      ++consume_files;
    }
  }
  ASSERT_GT(consume_files, 0U);
  ASSERT_OK(db->Put(write, CuKey(1, 7), "new"));
  ASSERT_OK(db->Delete(write, CuKey(2, 8)));
  ASSERT_OK(db->Put(write, CuKey(2, 8), "newer"));
  ASSERT_OK(db->Flush(FlushOptions()));
  std::vector<std::string> owned{CuKey(1, 7), CuKey(1, 8), CuKey(2, 8)};
  std::vector<Slice> keys;
  for (const auto& key : owned) keys.emplace_back(key);
  std::vector<std::string> values;
  const auto statuses = db->MultiGet(ReadOptions(), keys, &values);
  ASSERT_OK(statuses[0]);
  ASSERT_EQ("new", values[0]);
  ASSERT_TRUE(statuses[1].IsNotFound());
  ASSERT_OK(statuses[2]);
  ASSERT_EQ("newer", values[2]);
  const auto unrelated = CuKey(99, 0);
  Slice bound(unrelated);
  ReadOptions point;
  point.iterate_lower_bound = &bound;
  point.iterate_upper_bound = &bound;
  std::string point_value;
  ASSERT_OK(db->Get(point, CuKey(2, 8), &point_value));
  ASSERT_EQ("newer", point_value);
  ASSERT_OK(db->VerifyChecksum());
  db->ReleaseSnapshot(snapshot);
  db.reset();
  // File format determines the reader, even when the new memtable is native.
  options.memtable_factory = std::make_shared<SkipListFactory>();
  ASSERT_OK(DB::Open(options, path, &raw));
  db.reset(raw);
  std::string value;
  ASSERT_TRUE(db->Get(ReadOptions(), CuKey(1, 8), &value).IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), CuKey(1, 7), &value));
  ASSERT_EQ("new", value);
  ASSERT_OK(db->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_TRUE(db->Get(ReadOptions(), CuKey(1, 8), &value).IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), CuKey(2, 8), &value));
  ASSERT_EQ("newer", value);
  db.reset();
  ASSERT_OK(DestroyDB(path, options));
}

TEST_F(DeltaCuRepTest, FactSstPreservesEmptyValuesDeletesAndSnapshots) {
  const auto path = test::PerThreadDBPath("cu_fact_sst");
  Options options;
  options.create_if_missing = true;
  options.memtable_factory = std::make_shared<DeltaCuMemTableFactory>();
  options.compression = kNoCompression;
  options.disable_auto_compactions = true;
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, &raw));
  std::unique_ptr<DB> db(raw);

  WriteOptions write;
  write.protection_bytes_per_key = 8;
  const auto empty_key = CuKey(9, 1, 101);
  const auto removed_key = CuKey(9, 2, 102);
  ASSERT_OK(db->Put(write, empty_key, Slice()));
  ASSERT_OK(db->Put(write, removed_key, "old"));
  ASSERT_OK(db->Flush(FlushOptions()));
  const Snapshot* snapshot = db->GetSnapshot();
  ASSERT_NE(nullptr, snapshot);
  ASSERT_OK(db->Delete(write, removed_key));
  ASSERT_OK(db->Flush(FlushOptions()));

  TablePropertiesCollection properties;
  ASSERT_OK(db->GetPropertiesOfAllTables(&properties));
  bool has_fact_sst = false;
  for (const auto& entry : properties) {
    has_fact_sst |= entry.second->user_collected_properties.count(
                        DeltaCuJointDirectory::kProperty) != 0;
  }
  ASSERT_TRUE(has_fact_sst);

  std::string value = "stale";
  ASSERT_OK(db->Get(ReadOptions(), empty_key, &value));
  ASSERT_TRUE(value.empty());
  ASSERT_TRUE(db->Get(ReadOptions(), removed_key, &value).IsNotFound());
  ReadOptions snapshot_read;
  snapshot_read.snapshot = snapshot;
  ASSERT_OK(db->Get(snapshot_read, empty_key, &value));
  ASSERT_TRUE(value.empty());
  ASSERT_OK(db->Get(snapshot_read, removed_key, &value));
  ASSERT_EQ("old", value);

  std::unique_ptr<Iterator> iter(db->NewIterator(ReadOptions()));
  iter->SeekToFirst();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(empty_key, iter->key().ToString());
  ASSERT_TRUE(iter->value().empty());
  iter->Next();
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
  iter.reset();
  ASSERT_OK(db->VerifyChecksum());

  db->ReleaseSnapshot(snapshot);
  db.reset();
  ASSERT_OK(DB::Open(options, path, &raw));
  db.reset(raw);
  ASSERT_OK(db->Get(ReadOptions(), empty_key, &value));
  ASSERT_TRUE(value.empty());
  ASSERT_TRUE(db->Get(ReadOptions(), removed_key, &value).IsNotFound());
  ASSERT_OK(db->VerifyChecksum());
  db.reset();
  ASSERT_OK(DestroyDB(path, options));
}

TEST_F(DeltaCuRepTest, FlushReclaimsCoveredValuesBeforeSstMaterialization) {
  const auto path = test::PerThreadDBPath("cu_memtable_reclaim");
  Options options;
  options.create_if_missing = true;
  options.memtable_factory = std::make_shared<DeltaCuMemTableFactory>();
  options.compression = kNoCompression;
  options.disable_auto_compactions = true;
  options.flush_verify_memtable_count = true;
  BlockBasedTableOptions table;
  table.block_size = 512;
  options.table_factory.reset(NewBlockBasedTableFactory(table));
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, &raw));
  std::unique_ptr<DB> db(raw);

  WriteOptions write;
  for (uint32_t row = 0; row < 512; ++row) {
    ASSERT_OK(db->Put(write, CuKey(9, row), "same-memtable"));
  }
  // Keep the Put and the consuming Delete in one mutable memtable. With no
  // snapshot, the Delta consume span is a complete proof that these old
  // values need not be materialized into the output SST.
  for (uint32_t row = 0; row < 512; ++row) {
    ASSERT_OK(db->Delete(write, CuKey(9, row)));
  }
  size_t reclaimed = 0;
  SyncPoint::GetInstance()->SetCallBack("BuildTable::DeltaMemtableReclaim",
                                        [&](void*) { ++reclaimed; });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(db->Flush(FlushOptions()));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(512U, reclaimed);

  TablePropertiesCollection properties;
  ASSERT_OK(db->GetPropertiesOfAllTables(&properties));
  unsigned consume_files = 0;
  for (const auto& entry : properties) {
    if (entry.second->user_collected_properties.count(
            DeltaCuJointDirectory::kProperty)) {
      ++consume_files;
      ASSERT_EQ(0U, entry.second->num_data_blocks);
      ASSERT_EQ(512U, entry.second->num_deletions);
      // TableProperties counts logical consume offsets as deletions. Equality
      // means no ordinary data key was materialized into the SST.
      ASSERT_EQ(entry.second->num_entries, entry.second->num_deletions);
    }
  }
  ASSERT_EQ(1U, consume_files);
  for (uint32_t row : {0U, 255U, 511U}) {
    std::string value;
    ASSERT_TRUE(db->Get(ReadOptions(), CuKey(9, row), &value).IsNotFound());
  }
  ASSERT_OK(db->VerifyChecksum());
  db.reset();
  ASSERT_OK(DB::Open(options, path, &raw));
  db.reset(raw);
  std::string value;
  ASSERT_TRUE(db->Get(ReadOptions(), CuKey(9, 255), &value).IsNotFound());
  db.reset();
  ASSERT_OK(DestroyDB(path, options));
}

TEST_F(DeltaCuRepTest, MixedEmptyEventsKeepDirectConsumeAndLocalElision) {
  const auto path = test::PerThreadDBPath("cu_mixed_direct_consume");
  Options options;
  options.create_if_missing = true;
  options.memtable_factory = std::make_shared<DeltaCuMemTableFactory>();
  options.enable_delta_local_lifecycle = true;
  options.compression = kNoCompression;
  options.disable_auto_compactions = true;
  options.flush_verify_memtable_count = true;
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  WriteOptions write;
  write.protection_bytes_per_key = 8;
  for (uint32_t row = 0; row < 256; ++row) {
    ASSERT_OK(db->Put(write, CuKey(9, row, 100),
                      row % 2 ? Slice("payload") : Slice()));
  }
  // Empty logical events sort before, within and after the consumed region.
  // Their type must stay Value, independently of the exact Delete stream.
  const std::vector<std::string> survivors{
      CuKey(1, 0, 50), CuKey(9, 127, 101), CuKey(12, 0, 50)};
  for (const auto& key : survivors) ASSERT_OK(db->Put(write, key, Slice()));
  for (uint32_t row = 0; row < 256; ++row)
    ASSERT_OK(db->Delete(write, CuKey(9, row, 100)));
  std::atomic<size_t> reclaimed{0}, elided{0};
  SyncPoint::GetInstance()->SetCallBack(
      "BuildTable::DeltaMemtableReclaim", [&](void*) { ++reclaimed; });
  SyncPoint::GetInstance()->SetCallBack(
      "BuildTable::DeltaConsumeElidedEntries", [&](void* count) {
        elided.fetch_add(*static_cast<uint64_t*>(count));
      });
  SyncPoint::GetInstance()->EnableProcessing();
  const auto status = db->Flush(FlushOptions());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_OK(status);
  ASSERT_EQ(256U, reclaimed.load());
  ASSERT_EQ(256U, elided.load());
  auto verify = [&]() {
    std::unique_ptr<Iterator> it(db->NewIterator(ReadOptions()));
    it->SeekToFirst();
    for (const auto& key : survivors) {
      ASSERT_TRUE(it->Valid());
      ASSERT_EQ(key, it->key().ToString());
      ASSERT_TRUE(it->value().empty());
      it->Next();
    }
    ASSERT_FALSE(it->Valid());
    ASSERT_OK(it->status());
    std::string value;
    for (uint32_t row : {0U, 127U, 255U})
      ASSERT_TRUE(db->Get(ReadOptions(), CuKey(9, row, 100), &value)
                      .IsNotFound());
    ASSERT_OK(db->VerifyChecksum());
  };
  verify();
  db.reset();
  ASSERT_OK(DB::Open(options, path, &raw));
  db.reset(raw);
  verify();
  ASSERT_OK(db->Put(write, CuKey(9, 127, 100), "late"));
  ASSERT_OK(db->Flush(FlushOptions()));
  ASSERT_OK(db->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  std::string value;
  ASSERT_OK(db->Get(ReadOptions(), CuKey(9, 127, 100), &value));
  ASSERT_EQ("late", value);
  for (const auto& key : survivors) {
    ASSERT_OK(db->Get(ReadOptions(), key, &value));
    ASSERT_TRUE(value.empty());
  }
  db.reset();
  ASSERT_OK(DestroyDB(path, options));
}

TEST_F(DeltaCuRepTest, FreshBatchConsumeSkipsImpossibleDataDuplicateProbe) {
  const auto path = test::PerThreadDBPath("cu_memtable_fresh_consume");
  Options options;
  options.create_if_missing = true;
  options.memtable_factory = std::make_shared<DeltaCuMemTableFactory>();
  options.compression = kNoCompression;
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, &raw));
  std::unique_ptr<DB> db(raw);

  const auto key = CuKey(704, 3, 7003);
  const auto second_key = CuKey(704, 4, 7004);
  WriteOptions write;
  ASSERT_OK(db->Put(write, key, "old"));
  ASSERT_OK(db->Put(write, second_key, "old"));

  size_t duplicate_probes = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "DeltaCuRep::Consume:DuplicateProbe", [&](void*) { ++duplicate_probes; });
  SyncPoint::GetInstance()->EnableProcessing();
  WriteBatch deletes;
  ASSERT_OK(deletes.Delete(key));
  ASSERT_OK(deletes.Delete(second_key));
  ASSERT_OK(db->Write(write, &deletes));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  EXPECT_EQ(0U, duplicate_probes);
  std::string value;
  ASSERT_TRUE(db->Get(ReadOptions(), key, &value).IsNotFound());
  ASSERT_TRUE(db->Get(ReadOptions(), second_key, &value).IsNotFound());
  ASSERT_OK(db->VerifyChecksum());
  db.reset();
  ASSERT_OK(DestroyDB(path, options));
}

TEST_F(DeltaCuRepTest, ReclaimCoverageCursorHandlesInterleavedEventsLinearly) {
  const auto path = test::PerThreadDBPath("cu_memtable_reclaim_cursor");
  Options options;
  options.create_if_missing = true;
  options.memtable_factory = std::make_shared<DeltaCuMemTableFactory>();
  options.compression = kNoCompression;
  options.disable_auto_compactions = true;
  options.flush_verify_memtable_count = true;
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, &raw));
  std::unique_ptr<DB> db(raw);

  constexpr uint32_t kRows = 64;
  constexpr uint64_t kFirstEvent = 1000;
  constexpr uint64_t kSecondEvent = 2000;
  WriteOptions write;
  for (uint32_t row = 0; row < kRows; ++row) {
    ASSERT_OK(db->Put(write, CuKey(703, row, kFirstEvent), "first"));
    ASSERT_OK(db->Put(write, CuKey(703, row, kSecondEvent), "second"));
  }
  for (uint32_t row = 0; row < kRows; ++row) {
    ASSERT_OK(db->Delete(write, CuKey(703, row, kFirstEvent)));
    ASSERT_OK(db->Delete(write, CuKey(703, row, kSecondEvent)));
  }

  std::atomic<size_t> index_advances{0};
  std::atomic<size_t> coverage_candidates{0};
  std::atomic<size_t> reclaimed{0};
  SyncPoint::GetInstance()->SetCallBack(
      "DeltaMemtableReclaimFilter::CoverageIndexAdvance",
      [&](void*) { ++index_advances; });
  SyncPoint::GetInstance()->SetCallBack(
      "DeltaMemtableReclaimFilter::CoverageCandidate",
      [&](void*) { ++coverage_candidates; });
  SyncPoint::GetInstance()->SetCallBack("BuildTable::DeltaMemtableReclaim",
                                        [&](void*) { ++reclaimed; });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(db->Flush(FlushOptions()));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  // Internal keys sort by offset before event, interleaving two consume
  // histories. The validated disjoint consume envelopes let the flush sweep
  // advance each span once instead of scanning each history for every value.
  ASSERT_EQ(2U * kRows - 1, index_advances.load());
  ASSERT_EQ(2U * kRows, coverage_candidates.load());
  ASSERT_EQ(2U * kRows, reclaimed.load());
  for (uint32_t row = 0; row < kRows; ++row) {
    for (uint64_t event : {kFirstEvent, kSecondEvent}) {
      std::string value;
      ASSERT_TRUE(
          db->Get(ReadOptions(), CuKey(703, row, event), &value).IsNotFound());
    }
  }
  ASSERT_OK(db->VerifyChecksum());
  db.reset();
  ASSERT_OK(DestroyDB(path, options));
}

TEST_F(DeltaCuRepTest, ConsumeSstDefersFactsUntilTheirOrderedBoundary) {
  auto fs =
      std::make_shared<DeferredConsumeReadFS>(Env::Default()->GetFileSystem());
  auto env = NewCompositeEnv(fs);
  const auto path = test::PerThreadDBPath("cu_deferred_consume_boundary");
  Options options;
  options.env = env.get();
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  options.prefix_extractor.reset(NewCappedPrefixTransform(16));
  options.memtable_factory = std::make_shared<DeltaCuMemTableFactory>();
  BlockBasedTableOptions table;
  table.no_block_cache = true;
  table.block_size = 512;
  options.table_factory.reset(NewBlockBasedTableFactory(table));
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  WriteBatch batch;
  for (uint32_t row = 0; row < 128; ++row)
    ASSERT_OK(batch.Put(CuKey(7, row), "before"));
  for (uint32_t row = 900; row < 912; ++row)
    ASSERT_OK(batch.Delete(CuKey(7, row)));
  for (uint32_t row = 1000; row < 1128; ++row)
    ASSERT_OK(batch.Put(CuKey(7, row), "after"));
  ASSERT_OK(db->Write(WriteOptions(), &batch));
  ASSERT_OK(db->Flush(FlushOptions()));
  unsigned decoded = 0;
  auto* sync = SyncPoint::GetInstance();
  sync->SetCallBack("DeltaCuTableReader::ConsumePage:Decoded",
                    [&](void*) { ++decoded; });
  sync->EnableProcessing();
  struct ResetCallbacks {
    ~ResetCallbacks() {
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->ClearAllCallBacks();
    }
  } reset;
  ReadOptions read;
  read.auto_prefix_mode = true;
  read.prefix_same_as_start = true;
  std::unique_ptr<Iterator> it(db->NewIterator(read));
  it->Seek(CuKey(7, 7).substr(0, 20));
  ASSERT_TRUE(it->Valid());
  ASSERT_EQ(CuKey(7, 7), it->key().ToString());
  ASSERT_EQ(0U, decoded);
  it->Prev();
  ASSERT_TRUE(it->Valid());
  ASSERT_EQ(CuKey(7, 6), it->key().ToString());
  it->Next();
  ASSERT_TRUE(it->Valid());
  ASSERT_EQ(CuKey(7, 7), it->key().ToString());
  ASSERT_EQ(0U, decoded);
  for (uint32_t row = 7; row < 128; ++row, it->Next()) {
    ASSERT_TRUE(it->Valid());
    ASSERT_EQ(CuKey(7, row), it->key().ToString());
    ASSERT_EQ(0U, decoded);
  }
  ASSERT_TRUE(it->Valid());
  ASSERT_EQ(CuKey(7, 1000), it->key().ToString());
  ASSERT_EQ(1U, decoded);
  decoded = 0;
  it->SeekForPrev(CuKey(7, 1100));
  ASSERT_TRUE(it->Valid());
  ASSERT_EQ(0U, decoded);
  for (uint32_t row = 1100; row >= 1000; --row, it->Prev()) {
    SCOPED_TRACE(row);
    ASSERT_TRUE(it->Valid());
    ASSERT_EQ(CuKey(7, row), it->key().ToString());
    // Reverse DBIter reads the preceding internal record to finish grouping
    // this user key. At row 1000 that look-behind reaches the consume range.
    ASSERT_EQ(row == 1000 ? 1U : 0U, decoded);
  }
  ASSERT_TRUE(it->Valid());
  ASSERT_EQ(CuKey(7, 127), it->key().ToString());
  ASSERT_EQ(1U, decoded);
  ASSERT_OK(it->status());
  it.reset();
  sync->DisableProcessing();
  sync->ClearAllCallBacks();
  db.reset();
  ASSERT_OK(DestroyDB(path, options));
}

TEST_F(DeltaCuRepTest, ConsumeSstBloomNegativeDoesNotSpeculateDataRead) {
  auto fs =
      std::make_shared<DeferredConsumeReadFS>(Env::Default()->GetFileSystem());
  auto env = NewCompositeEnv(fs);
  const auto path = test::PerThreadDBPath("cu_consume_native_bloom");
  Options options;
  options.env = env.get();
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  options.memtable_factory = std::make_shared<DeltaCuMemTableFactory>();
  BlockBasedTableOptions table;
  table.no_block_cache = true;
  table.filter_policy.reset(NewBloomFilterPolicy(64));
  options.table_factory.reset(NewBlockBasedTableFactory(table));
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  WriteBatch batch;
  for (uint32_t row = 0; row < 64; ++row)
    ASSERT_OK(batch.Put(CuKey(7, row), "present"));
  for (uint32_t row = 128; row < 192; ++row)
    ASSERT_OK(batch.Delete(CuKey(7, row)));
  ASSERT_OK(db->Write(WriteOptions(), &batch));
  ASSERT_OK(db->Flush(FlushOptions()));
  fs->attempts = 0;
  for (uint32_t row = 128; row < 192; ++row) {
    std::string value;
    ASSERT_TRUE(db->Get(ReadOptions(), CuKey(7, row), &value).IsNotFound());
  }
  ASSERT_EQ(0U, fs->attempts.load());
  ASSERT_EQ(0U, fs->outstanding.load());
  db.reset();
  ASSERT_OK(DestroyDB(path, options));
}

TEST_F(DeltaCuRepTest, ConsumeSstGetAndPrefixOverlapAsyncReadsAndFallback) {
  for (int backend : {0, 1, 2}) {
    SCOPED_TRACE(backend);
    const bool unsupported = backend == 1;
    auto fs = std::make_shared<DeferredConsumeReadFS>(
        Env::Default()->GetFileSystem());
    auto env = NewCompositeEnv(fs);
    fs->inline_async = backend == 2;
    const auto path =
        test::PerThreadDBPath("cu_dual_source_" + std::to_string(backend));
    Options options;
    options.env = env.get();
    options.create_if_missing = true;
    options.disable_auto_compactions = true;
    options.compression = kNoCompression;
    // The deferred-read backend must see every SST open. Tiering would place
    // local SSTs on the default filesystem and bypass this instrumentation.
    options.enable_sst_tiering = false;
    options.sst_local_storage = false;
    options.prefix_extractor.reset(NewCappedPrefixTransform(16));
    options.memtable_factory = std::make_shared<DeltaCuMemTableFactory>();
    BlockBasedTableOptions table;
    table.no_block_cache = true;
    table.block_size = 512;
    options.table_factory.reset(NewBlockBasedTableFactory(table));
    ASSERT_OK(DestroyDB(path, options));
    DB* raw = nullptr;
    ASSERT_OK(DB::Open(options, path, &raw));
    std::unique_ptr<DB> db(raw);
    WriteBatch initial, changes;
    for (uint32_t row = 0; row < 256; ++row) {
      ASSERT_OK(initial.Put(CuKey(7, row), "base"));
      ASSERT_OK(changes.Delete(CuKey(7, row)));
      ASSERT_OK(changes.Put(CuKey(7, row), "new"));
    }
    ASSERT_OK(db->Write(WriteOptions(), &initial));
    const Snapshot* old = db->GetSnapshot();
    ASSERT_OK(db->Write(WriteOptions(), &changes));
    ASSERT_OK(db->Flush(FlushOptions()));
    fs->reject_async = unsupported;
    std::atomic<unsigned> overlapping{0};
    auto* sync = SyncPoint::GetInstance();
    sync->SetCallBack("DeltaCuTableReader::ConsumePage:Decoded", [&](void*) {
      if (fs->outstanding.load() > 0) ++overlapping;
    });
    sync->EnableProcessing();
    struct ResetCallbacks {
      ~ResetCallbacks() {
        SyncPoint::GetInstance()->DisableProcessing();
        SyncPoint::GetInstance()->ClearAllCallBacks();
      }
    } reset;
    std::string value;
    ReadOptions old_read;
    old_read.snapshot = old;
    ASSERT_OK(db->Get(old_read, CuKey(7, 7), &value));
    ASSERT_EQ("base", value);
    ASSERT_EQ(0U, fs->outstanding.load());
    const auto attempts = fs->attempts.load();
    ASSERT_GT(attempts, 0U);
    ASSERT_OK(db->Get(ReadOptions(), CuKey(7, 7), &value));
    ASSERT_EQ("new", value);
    if (unsupported) {
      ASSERT_EQ(attempts, fs->attempts.load());
    }
    for (bool caller_async : {false, true}) {
      if (unsupported && caller_async) continue;
      ReadOptions read;
      read.async_io = caller_async;
      read.auto_prefix_mode = true;
      read.prefix_same_as_start = true;
      read.snapshot = old;
      std::unique_ptr<Iterator> it(db->NewIterator(read));
      const auto prefix = CuKey(7, 7).substr(0, 20);
      it->Seek(prefix);
      ASSERT_OK(it->status());
      ASSERT_TRUE(it->Valid());
      ASSERT_EQ(CuKey(7, 7), it->key().ToString());
      ASSERT_EQ("base", it->value().ToString());
      it->Next();
      ASSERT_OK(it->status());
      ASSERT_TRUE(it->Valid());
      ASSERT_EQ(CuKey(7, 8), it->key().ToString());
    }
    if (!unsupported) {
      if (!fs->inline_async) {
        ASSERT_GT(overlapping.load(), 0U);
        ASSERT_GT(fs->polls.load(), 0U);
      }
      // A real data I/O error propagates; it must not disable the capability
      // or silently fall back to a read that hides the injected error.
      fs->fail_async = true;
      auto failed_get = db->Get(old_read, CuKey(7, 7), &value);
      ASSERT_TRUE(failed_get.IsIOError()) << failed_get.ToString();
      std::unique_ptr<Iterator> failed(db->NewIterator(old_read));
      failed->Seek(CuKey(7, 7).substr(0, 20));
      ASSERT_FALSE(failed->Valid());
      ASSERT_TRUE(failed->status().IsIOError());
      failed.reset();
      fs->fail_async = false;
      ASSERT_OK(db->Get(old_read, CuKey(7, 7), &value));
      ASSERT_EQ("base", value);
    } else {
      ASSERT_EQ(0U, overlapping.load());
    }
    // Exercise the caller's two-pass async protocol across multiple SSTs,
    // including direction changes while an older command snapshot is held.
    WriteBatch newest;
    for (uint32_t row = 0; row < 256; ++row) {
      ASSERT_OK(newest.Delete(CuKey(7, row)));
      ASSERT_OK(newest.Put(CuKey(7, row), "latest"));
    }
    ASSERT_OK(db->Write(WriteOptions(), &newest));
    ASSERT_OK(db->Flush(FlushOptions()));
    ASSERT_OK(db->Get(ReadOptions(), CuKey(7, 7), &value));
    ASSERT_EQ("latest", value);
    for (bool caller_async : {false, true}) {
      if (unsupported && caller_async) continue;
      ReadOptions read = old_read;
      read.async_io = caller_async;
      read.auto_prefix_mode = true;
      read.prefix_same_as_start = true;
      std::unique_ptr<Iterator> it(db->NewIterator(read));
      it->Seek(CuKey(7, 7).substr(0, 20));
      for (uint32_t row = 7; row < 70; ++row, it->Next()) {
        ASSERT_OK(it->status());
        ASSERT_TRUE(it->Valid());
        ASSERT_EQ(CuKey(7, row), it->key().ToString());
        ASSERT_EQ("base", it->value().ToString());
      }
      it->Prev();
      ASSERT_TRUE(it->Valid());
      ASSERT_EQ(CuKey(7, 69), it->key().ToString());
      it->SeekForPrev(CuKey(7, 23));
      ASSERT_OK(it->status());
      ASSERT_TRUE(it->Valid());
      ASSERT_EQ(CuKey(7, 23), it->key().ToString());
      ASSERT_EQ("base", it->value().ToString());
    }
    ASSERT_EQ(0U, fs->outstanding.load());
    sync->DisableProcessing();
    sync->ClearAllCallBacks();
    db->ReleaseSnapshot(old);
    db.reset();
    ASSERT_OK(DestroyDB(path, options));
  }
}

TEST_F(DeltaCuRepTest, FlushDataDictionarySurvivesReopen) {
  if (!LZ4_Supported() || !ZSTD_Supported()) return;
  const auto path = test::PerThreadDBPath("delta_data_dictionary");
  Options options;
  options.create_if_missing = true;
  options.enable_delta_local_lifecycle = true;
  options.memtable_factory = std::make_shared<DeltaCuMemTableFactory>();
  options.disable_auto_compactions = true;
  options.compression = kLZ4HCCompression;
  options.write_buffer_size = 64U << 20;
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, &raw));
  std::unique_ptr<DB> db(raw);

  std::string payload(16U << 10, '\0');
  Random random(301);
  for (char& byte : payload) byte = static_cast<char>(random.Uniform(256));
  constexpr uint32_t kRows = 1280;
  for (uint32_t row = 0; row < kRows; ++row) {
    ASSERT_OK(db->Put(WriteOptions(), CuKey(7, row), payload));
  }
  ASSERT_OK(db->Flush(FlushOptions()));
  TablePropertiesCollection properties;
  ASSERT_OK(db->GetPropertiesOfAllTables(&properties));
  ASSERT_EQ(1U, properties.size());
  const auto& table = *properties.begin()->second;
  ASSERT_EQ(kRows, table.num_entries);
  ASSERT_NE(std::string::npos,
            table.compression_options.find("max_dict_bytes=262144"));
  ASSERT_LT(table.data_size, payload.size() * kRows / 4);

  db.reset();
  ASSERT_OK(DB::Open(options, path, &raw));
  db.reset(raw);
  ASSERT_OK(db->VerifyChecksum());
  std::unique_ptr<Iterator> it(db->NewIterator(ReadOptions()));
  it->Seek(CuKey(7, 0));
  for (uint32_t row = 0; row < kRows; ++row) {
    ASSERT_TRUE(it->Valid());
    ASSERT_EQ(CuKey(7, row), it->key().ToString());
    ASSERT_EQ(Slice(payload), it->value());
    it->Next();
  }
  ASSERT_FALSE(it->Valid());
  ASSERT_OK(it->status());
  it.reset();
  db.reset();
  ASSERT_OK(DestroyDB(path, options));
}

TEST_F(DeltaCuRepTest, ParallelFlushPublishesReadableL0Runs) {
  const auto path = test::PerThreadDBPath("delta_parallel_l0_runs");
  Options options;
  options.create_if_missing = true;
  options.memtable_factory = std::make_shared<DeltaCuMemTableFactory>();
  options.enable_delta_local_lifecycle = true;
  options.prefix_extractor.reset(NewCappedPrefixTransform(16));
  options.disable_auto_compactions = true;
  options.target_file_size_base = 4096;
  options.compression = kNoCompression;
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  static_cast_with_check<DBImpl>(raw)->StopDeltaReclamation();

  auto* sync = SyncPoint::GetInstance();
  struct ResetSyncPoints {
    ~ResetSyncPoints() {
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->ClearAllCallBacks();
    }
  } reset;
  unsigned parallel_batches = 0;
  unsigned run_children = 0;
  unsigned directory_plans = 0;
  unsigned direct_blocks = 0;
  unsigned prefix_gaps = 0;
  sync->SetCallBack("FlushJob::DeltaCuParallelBuild",
                    [&](void*) { ++parallel_batches; });
  sync->SetCallBack("DeltaL0Run::Iterator",
                    [&](void*) { ++run_children; });
  sync->SetCallBack("FlushJob::DeltaCuDirectoryPlan",
                    [&](void*) { ++directory_plans; });
  sync->SetCallBack("MergingIterator::DeltaDataBlock",
                    [&](void*) { ++direct_blocks; });
  sync->SetCallBack("LevelIterator::DeltaPrefixGap",
                    [&](void*) { ++prefix_gaps; });
  sync->EnableProcessing();

  const std::string before(512, 'a');
  const std::string after(512, 'b');
  WriteBatch first;
  for (uint32_t cu = 1; cu <= 6; ++cu) {
    for (uint32_t row = 0; row < 16; ++row) {
      ASSERT_OK(first.Put(CuKey(cu, row), before));
    }
  }
  ASSERT_OK(db->Write(WriteOptions(), &first));
  ASSERT_OK(db->Flush(FlushOptions()));
  const Snapshot* snapshot = db->GetSnapshot();
  WriteBatch second;
  for (uint32_t cu = 1; cu <= 6; ++cu) {
    ASSERT_OK(second.Delete(CuKey(cu, 0)));
    for (uint32_t row = 1; row < 16; ++row) {
      ASSERT_OK(second.Put(CuKey(cu, row), after));
    }
  }
  for (uint32_t row = 0; row < 16; ++row) {
    ASSERT_OK(second.Put(CuKey(7, row), after));
  }
  ASSERT_OK(db->Write(WriteOptions(), &second));
  ASSERT_OK(db->Flush(FlushOptions()));
  ASSERT_GE(parallel_batches, 2U);
  ASSERT_GE(directory_plans, 2U);

  ReadOptions routed_read;
  routed_read.prefix_same_as_start = true;
  routed_read.auto_prefix_mode = true;
  std::unique_ptr<Iterator> routed(db->NewIterator(routed_read));
  routed->Seek(CuKey(0, 0).substr(0, 16));
  ASSERT_FALSE(routed->Valid());
  ASSERT_OK(routed->status());
  ASSERT_GT(prefix_gaps, 0U);
  routed->Seek(CuKey(2, 1).substr(0, 20));
  for (unsigned row = 1; row < 16; ++row, routed->Next()) {
    ASSERT_TRUE(routed->Valid());
    ASSERT_EQ(CuKey(2, row), routed->key());
    ASSERT_EQ(after, routed->value());
  }
  ASSERT_FALSE(routed->Valid());
  ASSERT_OK(routed->status());
  routed->Seek(CuKey(7, 0).substr(0, 16));
  for (unsigned row = 0; row < 16; ++row, routed->Next()) {
    ASSERT_TRUE(routed->Valid());
    ASSERT_EQ(CuKey(7, row), routed->key());
    ASSERT_EQ(after, routed->value());
  }
  ASSERT_FALSE(routed->Valid());
  ASSERT_OK(routed->status());
  ASSERT_GT(direct_blocks, 0U);
  routed.reset();

  const std::string lower_key = CuKey(2, 0);
  const std::string upper_key = CuKey(5, 0);
  const Slice lower(lower_key), upper(upper_key);
  const auto check_scan = [&](const Snapshot* view) {
    ReadOptions read;
    read.snapshot = view;
    read.iterate_lower_bound = &lower;
    read.iterate_upper_bound = &upper;
    std::unique_ptr<Iterator> it(db->NewIterator(read));
    it->Seek(lower);
    for (uint32_t cu = 2; cu < 5; ++cu) {
      for (uint32_t row = view ? 0 : 1; row < 16; ++row, it->Next()) {
        ASSERT_TRUE(it->Valid());
        ASSERT_EQ(CuKey(cu, row), it->key());
        ASSERT_EQ(view ? before : after, it->value());
      }
    }
    ASSERT_FALSE(it->Valid());
    ASSERT_OK(it->status());
    it->SeekForPrev(CuKey(4, 15));
    for (uint32_t cu = 4; cu >= 2; --cu) {
      for (int row = 15; row >= (view ? 0 : 1); --row, it->Prev()) {
        ASSERT_TRUE(it->Valid());
        ASSERT_EQ(CuKey(cu, row), it->key());
      }
    }
    ASSERT_FALSE(it->Valid());
    ASSERT_OK(it->status());
  };
  ASSERT_NO_FATAL_FAILURE(check_scan(snapshot));
  ASSERT_NO_FATAL_FAILURE(check_scan(nullptr));
  ASSERT_GE(run_children, 4U);
  db->ReleaseSnapshot(snapshot);
  ASSERT_OK(db->VerifyChecksum());
  db.reset();
  ASSERT_OK(DB::Open(options, path, &raw));
  db.reset(raw);
  ASSERT_NO_FATAL_FAILURE(check_scan(nullptr));
  db.reset();
  ASSERT_OK(DestroyDB(path, options));
}

TEST_F(DeltaCuRepTest, FlushSeparatesInterleavedConsumeHistories) {
  const auto path = test::PerThreadDBPath("delta_interleaved_flush");
  Options options;
  options.create_if_missing = true;
  options.memtable_factory = std::make_shared<DeltaCuMemTableFactory>();
  options.enable_delta_local_lifecycle = true;
  options.disable_auto_compactions = true;
  options.flush_verify_memtable_count = true;
  options.allow_2pc = true;
  std::vector<ColumnFamilyDescriptor> families{
      {kDefaultColumnFamilyName, options}};
  TransactionDBOptions txn_options;
  txn_options.write_policy = WRITE_PREPARED;
  std::vector<ColumnFamilyHandle*> handles;
  TransactionDB* raw = nullptr;
  ASSERT_OK(DestroyDB(path, options));
  ASSERT_OK(TransactionDB::Open(options, txn_options, path, families, &handles,
                                &raw));
  std::unique_ptr<TransactionDB> db(raw);
  std::unique_ptr<ColumnFamilyHandle> handle(handles[0]);
  auto* impl = static_cast<DBImpl*>(raw->GetRootDB());
  impl->StopDeltaReclamation();
  const auto write = [&](WriteBatch* batch) {
    return db->Write(WriteOptions(), batch);
  };
  WriteBatch setup;
  for (uint32_t row = 0; row < 32; ++row) {
    ASSERT_OK(setup.Put(CuKey(1, row, 100 + row), "first"));
    ASSERT_OK(setup.Put(CuKey(1, row, 200 + row), "second"));
    ASSERT_OK(setup.Put(CuKey(2, row, 300 + row), "other"));
  }
  ASSERT_OK(write(&setup));
  ASSERT_OK(db->Flush(FlushOptions()));
  const auto* snapshot = db->GetSnapshot();
  for (uint64_t event : {100U, 200U, 300U}) {
    auto cu = event == 300 ? 2U : 1U;
    WriteBatch changes;
    for (uint32_t row = 0; row < 32; ++row) {
      ASSERT_OK(changes.Delete(CuKey(cu, row, event + row)));
    }
    ASSERT_OK(write(&changes));
  }
  WriteBatch reinsert;
  ASSERT_OK(reinsert.Put(CuKey(1, 0, 100), "reinserted"));
  ASSERT_OK(reinsert.Put(CuKey(3, 0), "survivor"));
  ASSERT_OK(write(&reinsert));
  unsigned conflicts = 0;
  auto* sync = SyncPoint::GetInstance();
  struct ResetSyncPoints {
    ~ResetSyncPoints() {
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->ClearAllCallBacks();
    }
  } reset_sync;
  sync->SetCallBack("FlushJob::DeltaCuConsumeConflicts",
                    [&](void*) { ++conflicts; });
  sync->EnableProcessing();
  ASSERT_OK(db->Flush(FlushOptions()));
  ASSERT_EQ(conflicts, 1);
  auto* cfd = static_cast<ColumnFamilyHandleImpl*>(handle.get())->cfd();
  unsigned consume_ssts = 0;
  for (const auto* file : cfd->current()->storage_info()->LevelFiles(0)) {
    ASSERT_NE(file->delta_role, DeltaFileRole::kMixed);
    consume_ssts += file->delta_role == DeltaFileRole::kConsume;
  }
  ASSERT_EQ(consume_ssts, 2);
  const auto check_latest = [&]() {
    std::string value;
    ASSERT_OK(db->Get(ReadOptions(), CuKey(1, 0, 100), &value));
    ASSERT_EQ(value, "reinserted");
    ASSERT_TRUE(db->Get(ReadOptions(), CuKey(1, 5, 105), &value).IsNotFound());
    ASSERT_TRUE(db->Get(ReadOptions(), CuKey(1, 5, 205), &value).IsNotFound());
    ASSERT_TRUE(db->Get(ReadOptions(), CuKey(2, 5, 305), &value).IsNotFound());
    ASSERT_OK(db->Get(ReadOptions(), CuKey(3, 0), &value));
    ASSERT_EQ(value, "survivor");
  };
  ReadOptions old;
  old.snapshot = snapshot;
  std::string value;
  ASSERT_OK(db->Get(old, CuKey(1, 5, 105), &value));
  ASSERT_EQ(value, "first");
  ASSERT_OK(db->Get(old, CuKey(1, 0, 100), &value));
  ASSERT_EQ(value, "first");
  ASSERT_NO_FATAL_FAILURE(check_latest());
  db->ReleaseSnapshot(snapshot);
  ASSERT_OK(db->VerifyChecksum());
  handle.reset();
  db.reset();
  handles.clear();
  ASSERT_OK(TransactionDB::Open(options, txn_options, path, families, &handles,
                                &raw));
  db.reset(raw);
  handle.reset(handles[0]);
  ASSERT_NO_FATAL_FAILURE(check_latest());
  handle.reset();
  db.reset();
  ASSERT_OK(DestroyDB(path, options));
}

TEST_F(DeltaCuRepTest, TransactionBatchesCleanupRunsAcrossSavepointsAndRecovery) {
  const auto path = test::PerThreadDBPath("delta_txn_cleanup_run");
  DBOptions db_options;
  db_options.create_if_missing = true;
  db_options.create_missing_column_families = true;
  db_options.allow_2pc = true;
  db_options.avoid_flush_during_shutdown = true;
  db_options.enable_delta_cf_acceleration = true;
  ColumnFamilyOptions delta;
  delta.enable_delta_local_lifecycle = true;
  delta.memtable_factory = std::make_shared<DeltaCuMemTableFactory>();
  delta.disable_auto_compactions = true;
  std::vector<ColumnFamilyDescriptor> families{
      {kDefaultColumnFamilyName, ColumnFamilyOptions()}, {"delta", delta},
      {"cudesc", ColumnFamilyOptions()}};
  TransactionDBOptions txn_db_options;
  txn_db_options.write_policy = GAUSSDB;
  txn_db_options.get_oldest_xid_callback = [] { return 1; };
  txn_db_options.get_dws_csn_callback = [](uint64_t) { return 500; };
  txn_db_options.interrupt_callback = [] { return false; };
  txn_db_options.dws_sync_xid_callback = [](uint64_t) { return false; };
  txn_db_options.transaction_sync_timeout_callback = [](uint64_t, uint64_t) {};
  txn_db_options.rollback_deletion_type_callback =
      [](TransactionDB*, ColumnFamilyHandle*, const Slice&) { return false; };
  std::vector<ColumnFamilyHandle*> handles;
  TransactionDB* raw = nullptr;
  ASSERT_OK(DestroyDB(path, Options(db_options, ColumnFamilyOptions()), families));
  ASSERT_OK(TransactionDB::Open(db_options, txn_db_options, path, families,
                                &handles, &raw));
  std::unique_ptr<TransactionDB> db(raw);
  // A repeated key in either family opens a new sub-batch for both families.
  {
    WriteBatch mixed;
    ASSERT_OK(mixed.Delete(handles[1], CuKey(1, 0)));
    ASSERT_OK(mixed.Put(handles[2], "a", "first"));
    ASSERT_OK(mixed.Delete(handles[1], CuKey(1, 0)));
    ASSERT_OK(mixed.Put(handles[2], "a", "second"));
    ASSERT_OK(mixed.Put(handles[2], "a", "third"));
    ASSERT_OK(mixed.Delete(handles[1], CuKey(1, 0)));
    ASSERT_OK(mixed.Delete(handles[1], CuKey(1, 1)));
    ASSERT_OK(mixed.Put(handles[2], "b", "fourth"));
    auto* gaussdb = static_cast<GaussdbTxnDB*>(db.get());
    size_t count = 0;
    bool ordered = false;
    ASSERT_OK(gaussdb->CountSubBatches(&mixed, &count, &ordered));
    ASSERT_TRUE(ordered);
    ASSERT_EQ(3U, count);
    ASSERT_OK(mixed.Delete(handles[1], CuKey(1, 0)));
    ASSERT_OK(gaussdb->CountSubBatches(&mixed, &count, &ordered));
    ASSERT_FALSE(ordered);
    ASSERT_EQ(4U, count);
  }
  WriteOptions write;
  write.protection_bytes_per_key = 8;
  std::unique_ptr<Transaction> txn(db->BeginTransaction(write));
  ASSERT_OK(txn->SetName("100"));
  txn->DisableIndexing();
  for (uint32_t row = 0; row < 12; ++row) {
    ASSERT_OK(txn->Put(handles[1], CuKey(7, row, 200 + row), "present"));
  }
  constexpr uint32_t kSparseRuns = 70;
  for (uint32_t i = 0; i < kSparseRuns; ++i) {
    for (uint32_t row = 0; row < 3; ++row) {
      ASSERT_OK(txn->Put(handles[1], CuKey(8, 3 * i + row, 300 + i), "kept"));
    }
  }
  ASSERT_OK(txn->CommitWithCsn(500));
  txn.reset();

  std::vector<uint32_t> runs;
  auto* sync = SyncPoint::GetInstance();
  struct ResetSyncPoints {
    ~ResetSyncPoints() {
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->ClearAllCallBacks();
    }
  } reset_sync;
  sync->SetCallBack("GaussdbTxn::DeltaDeleteRun", [&](void* count) {
    runs.push_back(*static_cast<uint32_t*>(count));
  });
  sync->EnableProcessing();
  txn.reset(db->BeginTransaction(write));
  ASSERT_OK(txn->SetName("101"));
  txn->DisableIndexing();
  for (uint32_t row = 0; row < 4; ++row) {
    ASSERT_OK(txn->Delete(handles[1], CuKey(7, row, 200 + row)));
  }
  txn->SetSavePoint();
  for (uint32_t row = 4; row < 8; ++row) {
    ASSERT_OK(txn->Delete(handles[1], CuKey(7, row, 200 + row)));
  }
  ASSERT_OK(txn->RollbackToSavePoint());
  for (uint32_t row = 8; row < 12; ++row) {
    ASSERT_OK(txn->Delete(handles[1], CuKey(7, row, 200 + row)));
  }
  for (uint32_t i = 0; i < kSparseRuns; ++i) {
    for (uint32_t row = 0; row < 2; ++row) {
      ASSERT_OK(txn->Delete(handles[1], CuKey(8, 3 * i + row, 300 + i)));
    }
  }
  ASSERT_OK(txn->CommitWithCsn(501));
  txn.reset();
  std::vector<uint32_t> expected_runs{4, 4, 4};
  expected_runs.insert(expected_runs.end(), kSparseRuns, 2);
  ASSERT_EQ(runs, expected_runs);
  auto verify = [&] {
    std::unique_ptr<Transaction> reader(db->BeginTransaction(write));
    ReadOptions read;
    read.snapshot_csn = 600;
    read.xmin = 1;
    for (uint32_t row = 0; row < 12; ++row) {
      std::string value;
      const Status status =
          reader->Get(read, handles[1], CuKey(7, row, 200 + row), &value);
      if (row >= 4 && row < 8) {
        ASSERT_OK(status);
        ASSERT_EQ(value, "present");
      } else {
        ASSERT_TRUE(status.IsNotFound());
      }
    }
    for (uint32_t i = 0; i < kSparseRuns; ++i) {
      for (uint32_t row = 0; row < 3; ++row) {
        std::string value;
        const Status status =
            reader->Get(read, handles[1], CuKey(8, 3 * i + row, 300 + i), &value);
        if (row == 2) {
          ASSERT_OK(status);
          ASSERT_EQ("kept", value);
        } else {
          ASSERT_TRUE(status.IsNotFound());
        }
      }
    }
  };
  ASSERT_NO_FATAL_FAILURE(verify());
  for (auto* handle : handles) ASSERT_OK(db->DestroyColumnFamilyHandle(handle));
  handles.clear();
  ASSERT_OK(db->Close());
  db.reset();
  ASSERT_OK(TransactionDB::Open(db_options, txn_db_options, path, families,
                                &handles, &raw));
  db.reset(raw);
  ASSERT_NO_FATAL_FAILURE(verify());
  for (auto* handle : handles) ASSERT_OK(db->DestroyColumnFamilyHandle(handle));
  db.reset();
  ASSERT_OK(DestroyDB(path, Options(db_options, ColumnFamilyOptions()), families));
}

TEST_F(DeltaCuRepTest, PersistedDataDirectorySkipsRepeatedIndexSeek) {
  const auto path = test::PerThreadDBPath("cu_data_anchor_cache");
  Options options;
  options.create_if_missing = true;
  options.memtable_factory = std::make_shared<DeltaCuMemTableFactory>();
  options.compression = kNoCompression;
  options.disable_auto_compactions = true;
  BlockBasedTableOptions table;
  table.block_size = 512;
  options.table_factory.reset(NewBlockBasedTableFactory(table));
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  const std::string value(80, 'v');
  for (uint32_t row = 0; row < 128; ++row)
    ASSERT_OK(db->Put(WriteOptions(), CuKey(7, row), value));
  ASSERT_OK(db->Flush(FlushOptions()));
  const Snapshot* snapshot = db->GetSnapshot();
  ASSERT_NE(nullptr, snapshot);
  for (uint32_t row = 20; row <= 80; ++row)
    ASSERT_OK(db->Put(WriteOptions(), CuKey(7, row), "new"));
  ASSERT_OK(db->Delete(WriteOptions(), CuKey(7, 2)));
  ASSERT_OK(db->Delete(WriteOptions(), CuKey(7, 127)));
  ASSERT_OK(db->Flush(FlushOptions()));

  int anchor_hits = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "DeltaCuTableReader::IteratorDataDirectory:Hit",
      [&](void*) { ++anchor_hits; });
  SyncPoint::GetInstance()->EnableProcessing();
  ReadOptions old_read;
  old_read.snapshot = snapshot;
  for (unsigned pass = 0; pass < 2; ++pass) {
    std::unique_ptr<Iterator> iter(db->NewIterator(old_read));
    iter->Seek(CuKey(7, 30));
    for (uint32_t row = 30; row < 128; ++row) {
      ASSERT_TRUE(iter->Valid()) << row << " " << iter->status().ToString();
      ASSERT_EQ(CuKey(7, row), iter->key().ToString());
      ASSERT_EQ(value, iter->value().ToString());
      iter->Next();
    }
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());
  }
  ASSERT_GE(anchor_hits, 1);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  db->ReleaseSnapshot(snapshot);
  db.reset();
  ASSERT_OK(DestroyDB(path, options));
}

TEST_F(DeltaCuRepTest, ConsumeSstMixedMergeOperandsAndBoundedDirectionChanges) {
  const auto path = test::PerThreadDBPath("cu_consume_operands");
  Options options;
  options.create_if_missing = true;
  options.memtable_factory = std::make_shared<DeltaCuMemTableFactory>();
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  options.disable_auto_compactions = true;
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  WriteOptions write;
  for (uint32_t row = 0; row < 4; ++row)
    ASSERT_OK(db->Put(write, CuKey(1, row), "base"));
  ASSERT_OK(db->Flush(FlushOptions()));
  const Snapshot* snapshot = db->GetSnapshot();
  ASSERT_OK(db->Delete(write, CuKey(1, 0)));
  ASSERT_OK(db->Merge(write, CuKey(1, 0), "x"));
  ASSERT_OK(db->Merge(write, CuKey(1, 0), "y"));
  ASSERT_OK(db->Merge(write, CuKey(1, 1), "a"));
  ASSERT_OK(db->Delete(write, CuKey(1, 1)));
  ASSERT_OK(db->Merge(write, CuKey(1, 1), "b"));
  ASSERT_OK(db->Delete(write, CuKey(1, 2)));
  ASSERT_OK(db->Merge(write, CuKey(1, 3), "z"));
  ASSERT_OK(db->Flush(FlushOptions()));
  auto check = [&] {
    const std::array<std::string, 4> expected{{"x,y", "b", "", "base,z"}};
    for (uint32_t row = 0; row < 4; ++row) {
      std::string value;
      auto status = db->Get(ReadOptions(), CuKey(1, row), &value);
      if (row == 2) {
        ASSERT_TRUE(status.IsNotFound());
      } else {
        ASSERT_OK(status);
        ASSERT_EQ(expected[row], value);
      }
    }
    const auto lower_key = CuKey(1, 0), upper_key = CuKey(1, 4);
    Slice lower(lower_key), upper(upper_key);
    ReadOptions read;
    read.iterate_lower_bound = &lower;
    read.iterate_upper_bound = &upper;
    std::unique_ptr<Iterator> it(db->NewIterator(read));
    it->SeekToFirst();
    for (uint32_t row : {0U, 1U, 3U}) {
      ASSERT_TRUE(it->Valid());
      ASSERT_EQ(CuKey(1, row), it->key().ToString());
      ASSERT_EQ(expected[row], it->value().ToString());
      it->Next();
    }
    ASSERT_FALSE(it->Valid());
    ASSERT_OK(it->status());
    it->SeekToLast();
    ASSERT_TRUE(it->Valid());
    ASSERT_EQ(CuKey(1, 3), it->key().ToString());
    it->Prev();
    ASSERT_TRUE(it->Valid());
    ASSERT_EQ(CuKey(1, 1), it->key().ToString());
    it->Next();
    ASSERT_TRUE(it->Valid());
    ASSERT_EQ(CuKey(1, 3), it->key().ToString());
    it->Prev();
    it->Prev();
    ASSERT_TRUE(it->Valid());
    ASSERT_EQ(CuKey(1, 0), it->key().ToString());
    it->Prev();
    ASSERT_FALSE(it->Valid());
    ASSERT_OK(it->status());
  };
  check();
  ReadOptions old;
  old.snapshot = snapshot;
  std::string value;
  ASSERT_OK(db->Get(old, CuKey(1, 0), &value));
  ASSERT_EQ("base", value);
  db->ReleaseSnapshot(snapshot);
  db.reset();
  ASSERT_OK(DB::Open(options, path, &raw));
  db.reset(raw);
  check();
  ASSERT_OK(db->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  check();
  db.reset();
  ASSERT_OK(DestroyDB(path, options));
}

TEST_F(DeltaCuRepTest, ConsumePageCuLookupCrossesPartitionBoundaries) {
  DeltaCuConsumePagesBuilder builder;
  const std::string event = CuKey(1, 0, 1).substr(20, 8);
  for (uint64_t cu = 1; cu <= 100; ++cu) {
    const std::string prefix = CuKey(cu, 0).substr(0, 16);
    for (uint32_t offset = 0; offset < 6; ++offset) {
      ASSERT_TRUE(builder.AddSpan(prefix, event, offset + 1, offset, offset));
      builder.FinishPage();
    }
  }
  uint64_t file_size = 0;
  for (auto& buffer : builder.buffers()) {
    buffer.page.handle.set_offset(file_size);
    buffer.page.handle.set_size(buffer.encoded.size());
    file_size += buffer.encoded.size() + 5;
    builder.Installed(buffer.page);
  }
  std::string encoded;
  builder.root().EncodeTo(&encoded);
  DeltaCuConsumePages root;
  ASSERT_OK(root.DecodeFrom(encoded, file_size));
  ASSERT_EQ(600U, root.pages().size());

  for (uint64_t cu : {1ULL, 43ULL, 44ULL, 100ULL}) {
    size_t begin = 0, end = 0;
    const auto key = CuKey(cu, 0);
    ASSERT_TRUE(root.LocateCU(Slice(key.data(), 16), &begin, &end));
    ASSERT_EQ((cu - 1) * 6, begin);
    ASSERT_EQ(cu * 6, end);
  }
  size_t begin = 0, end = 0;
  const auto absent = CuKey(101, 0);
  ASSERT_FALSE(root.LocateCU(Slice(absent.data(), 16), &begin, &end));
}

TEST_F(DeltaCuRepTest, ConsumePagesBoundResidentFactsAndSeekAcrossHistories) {
  DeltaCuConsumePagesBuilder builder;
  std::vector<std::string> keys;
  for (uint64_t cu : {1ULL, 2ULL, 4ULL})
    for (uint32_t off = 0; off < 3000; ++off)
      for (uint64_t event : {0ULL, 5ULL, ~0ULL})
        keys.push_back(
            InternalKey(CuKey(cu, off, event), off + 17, kTypeDeletion)
                .Encode()
                .ToString());
  // One user key's descending history crosses several pages.
  for (SequenceNumber seq = 8000; seq; --seq)
    keys.push_back(
        InternalKey(CuKey(2, 99, 8), seq, kTypeDeletion).Encode().ToString());
  std::sort(keys.begin(), keys.end(), [&](const auto& a, const auto& b) {
    return cmp_.comparator.Compare(a, b) < 0;
  });
  for (const auto& key : keys) ASSERT_TRUE(builder.Add(key));
  builder.FinishPage();
  ASSERT_GT(builder.buffers().size(), 20U);
  uint64_t file_size = 0;
  for (auto& buffer : builder.buffers()) {
    ASSERT_LE(buffer.encoded.size(), DeltaCuConsumePages::kPageBytes + 48);
    buffer.page.handle.set_offset(file_size);
    buffer.page.handle.set_size(buffer.encoded.size());
    file_size += buffer.encoded.size() + 5;
    builder.Installed(buffer.page);
  }
  std::string encoded;
  builder.root().EncodeTo(&encoded);
  DeltaCuConsumePages root;
  ASSERT_OK(root.DecodeFrom(encoded, file_size));
  ASSERT_EQ(keys.size(), root.NumEntries());
  ASSERT_LT(root.ApproximateMemoryUsage(), keys.size());
  struct Reader : DeltaCuConsumePages::Reader {
    const std::vector<DeltaCuConsumePagesBuilder::Buffer>& buffers;
    mutable size_t reads = 0;
    uint64_t fail_offset = UINT64_MAX;
    explicit Reader(const std::vector<DeltaCuConsumePagesBuilder::Buffer>& b)
        : buffers(b) {}
    Status ReadConsumePage(const ReadOptions&,
                           const DeltaCuConsumePages::Page& page,
                           CachableEntry<DeltaCuConsume>* out) const override {
      ++reads;
      if (page.handle.offset() == fail_offset)
        return Status::IOError("injected consume page read");
      auto i =
          std::lower_bound(buffers.begin(), buffers.end(), page.handle.offset(),
                           [](const auto& buffer, uint64_t offset) {
                             return buffer.page.handle.offset() < offset;
                           });
      if (i == buffers.end() || i->page.handle.offset() != page.handle.offset())
        return Status::Corruption("test missing page");
      auto parsed = std::make_unique<DeltaCuConsume>();
      auto status = parsed->DecodeFrom(i->encoded);
      if (status.ok()) out->SetOwnedValue(std::move(parsed));
      return status;
    }
  } reader(builder.buffers());
  ReadOptions options;
  size_t cu_cache_hits = 0;
  size_t page_range_cursor_hits = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "DeltaCuConsumePagesIterator::Lookup:CuCacheHit",
      [&](void*) { ++cu_cache_hits; });
  SyncPoint::GetInstance()->SetCallBack(
      "DeltaCuConsumePagesIterator::Lookup:PageRangeCursorHit",
      [&](void*) { ++page_range_cursor_hits; });
  SyncPoint::GetInstance()->EnableProcessing();
  {
    std::unique_ptr<InternalIterator> lookup(
        root.NewIterator(&reader, cmp_.comparator, options, nullptr,
                         kDisableGlobalSequenceNumber));
    SequenceNumber cached_sequence = 0;
    bool cached_found = false;
    std::vector<MemTableRep::ConsumeSpan> cached_history, expected_history;
    bool cached_history_found = false, expected_history_found = false;
    const auto history_key = CuKey(2, 99, 8);
    size_t history_cu_begin = 0, history_cu_end = 0;
    ASSERT_TRUE(root.LocateCU(Slice(history_key.data(), 16), &history_cu_begin,
                              &history_cu_end));
    ASSERT_OK(lookup->GetConsumeHistory(history_key, 4011, &cached_history,
                                        &cached_history_found));
    ASSERT_OK(root.GetConsumeHistory(
        &reader, options, history_key, 4011, kDisableGlobalSequenceNumber,
        &expected_history, &expected_history_found));
    ASSERT_TRUE(expected_history_found);
    ASSERT_EQ(expected_history_found, cached_history_found);
    ASSERT_EQ(expected_history.size(), cached_history.size());
    for (size_t n = 0; n < expected_history.size(); ++n) {
      ASSERT_EQ(expected_history[n].cu, cached_history[n].cu);
      ASSERT_EQ(expected_history[n].event, cached_history[n].event);
      ASSERT_EQ(expected_history[n].sequence, cached_history[n].sequence);
      ASSERT_EQ(expected_history[n].first, cached_history[n].first);
      ASSERT_EQ(expected_history[n].last, cached_history[n].last);
    }
    for (uint32_t offset = 0; offset < 128; ++offset) {
      const auto key = CuKey(2, offset, 5);
      ASSERT_OK(lookup->GetLatestConsumeSequence(
          key, 0, 10000, &cached_sequence, &cached_found));
      SequenceNumber expected_sequence = 0;
      bool expected_found = false;
      ASSERT_OK(root.GetLatestConsumeSequence(
          &reader, options, key, 0, 10000, kDisableGlobalSequenceNumber,
          &expected_sequence, &expected_found));
      ASSERT_TRUE(expected_found);
      ASSERT_EQ(expected_found, cached_found);
      ASSERT_EQ(expected_sequence, cached_sequence);
    }
    // Reverse keys must leave the forward page-range cursor and use the exact
    // fence search; advancing across a page and CU boundary must also reset it.
    for (uint32_t offset = 128; offset-- > 0;) {
      const auto key = CuKey(2, offset, 5);
      ASSERT_OK(lookup->GetLatestConsumeSequence(
          key, 0, 10000, &cached_sequence, &cached_found));
      ASSERT_TRUE(cached_found);
      ASSERT_EQ(offset + 17, cached_sequence);
    }
    for (const auto& entry :
         std::array<std::pair<uint64_t, uint32_t>, 2>{{{2, 2999}, {4, 42}}}) {
      const auto key = CuKey(entry.first, entry.second, 5);
      ASSERT_OK(lookup->GetLatestConsumeSequence(
          key, 0, 10000, &cached_sequence, &cached_found));
      ASSERT_TRUE(cached_found);
      ASSERT_EQ(entry.second + 17, cached_sequence);
    }
    // A CU absent from this immutable root is also reusable across the
    // sequential offsets in the same iterator.
    for (uint32_t offset = 0; offset < 32; ++offset) {
      const auto key = CuKey(3, offset, 5);
      ASSERT_OK(lookup->GetLatestConsumeSequence(
          key, 0, 10000, &cached_sequence, &cached_found));
      ASSERT_FALSE(cached_found);
    }
  }
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_GT(cu_cache_hits, 100U);
  ASSERT_GT(page_range_cursor_hits, 100U);
  {
    std::vector<MemTableRep::ConsumeSpan> history;
    bool found = false;
    ASSERT_OK(root.GetConsumeHistory(&reader, options, CuKey(2, 99, 8), 4011,
                                     kDisableGlobalSequenceNumber, &history,
                                     &found));
    ASSERT_TRUE(found);
    ASSERT_FALSE(history.empty());
    for (const auto& span : history) {
      ASSERT_EQ(99U, span.first);
      ASSERT_EQ(99U, span.last);
      ASSERT_LE(span.sequence, 4011U);
    }
    reader.reads = 0;
  }
  std::unique_ptr<InternalIterator> it(
      root.NewIterator(&reader, cmp_.comparator, options, nullptr,
                       kDisableGlobalSequenceNumber));
  it->SeekToFirst();
  for (const auto& key : keys) {
    ASSERT_TRUE(it->Valid());
    ASSERT_EQ(key, it->key().ToString());
    it->Next();
  }
  ASSERT_FALSE(it->Valid());
  ASSERT_OK(it->status());
  ASSERT_EQ(root.pages().size(), reader.reads);
  it->SeekToLast();
  for (auto i = keys.rbegin(); i != keys.rend(); ++i, it->Prev()) {
    ASSERT_TRUE(it->Valid());
    ASSERT_EQ(*i, it->key().ToString());
  }
  ASSERT_FALSE(it->Valid());
  ASSERT_OK(it->status());
  for (size_t n = 1; n + 1 < keys.size(); n += 317) {
    it->Seek(keys[n]);
    ASSERT_TRUE(it->Valid());
    ASSERT_EQ(keys[n], it->key().ToString());
    it->Prev();
    ASSERT_TRUE(it->Valid());
    ASSERT_EQ(keys[n - 1], it->key().ToString());
    it->Next();
    ASSERT_EQ(keys[n], it->key().ToString());
    it->SeekForPrev(keys[n]);
    ASSERT_EQ(keys[n], it->key().ToString());
  }
  for (uint64_t cu : {0ULL, 1ULL, 2ULL, 3ULL, 4ULL, 5ULL})
    for (uint32_t off : {0U, 99U, 500U, 2999U, 3000U})
      for (uint64_t event : {0ULL, 5ULL, 6ULL, 8ULL, ~0ULL}) {
        InternalKey lookup(CuKey(cu, off, event), 4011, kTypeValue);
        Slice target = lookup.Encode();
        std::unique_ptr<InternalIterator> point(
            root.NewIterator(&reader, cmp_.comparator, options, nullptr,
                             kDisableGlobalSequenceNumber, &target));
        size_t before = reader.reads;
        point->Seek(target);
        std::vector<std::string> matches;
        for (const auto& key : keys)
          if (ExtractUserKey(key) == lookup.user_key() &&
              cmp_.comparator.Compare(key, target) >= 0)
            matches.push_back(key);
        for (const auto& key : matches) {
          ASSERT_TRUE(point->Valid());
          ASSERT_EQ(key, point->key().ToString());
          point->Next();
        }
        ASSERT_FALSE(point->Valid());
        ASSERT_OK(point->status());
        // A small point history must not open the rest of the CU's pages.
        if (event != 8) {
          ASSERT_LE(reader.reads - before, 2U);
        }
      }
  reader.fail_offset = root.pages()[1].handle.offset();
  it->SeekToFirst();
  while (it->Valid()) it->Next();
  ASSERT_TRUE(it->status().IsIOError());
  for (size_t size = 0; size < encoded.size(); size += 31)
    ASSERT_TRUE(
        root.DecodeFrom(Slice(encoded.data(), size), file_size).IsCorruption());
  ASSERT_TRUE(root.DecodeFrom(encoded, file_size - 1).IsCorruption());
  // Decode failure keeps the last valid root intact.
  ASSERT_EQ(keys.size(), root.NumEntries());
}

TEST_F(DeltaCuRepTest, ConsumePageRootCarriesOnlyExactCoverageHints) {
  DeltaCuConsumePagesBuilder exact;
  const std::string cu = CuKey(3, 0).substr(0, 16);
  const std::string event(8, 'e');
  ASSERT_TRUE(exact.AddSpan(cu, event, 9, 10, 12));
  exact.FinishPage();
  ASSERT_EQ(1U, exact.buffers().size());
  ASSERT_TRUE(exact.buffers()[0].page.coverage_hint);

  DeltaCuConsumePagesBuilder mixed;
  ASSERT_TRUE(mixed.AddSpan(cu, event, 9, 10, 11));
  ASSERT_TRUE(mixed.AddSpan(cu, event, 10, 12, 12));
  mixed.FinishPage();
  ASSERT_EQ(1U, mixed.buffers().size());
  EXPECT_FALSE(mixed.buffers()[0].page.coverage_hint);

  uint64_t file_size = 0;
  for (auto& buffer : exact.buffers()) {
    buffer.page.handle.set_offset(file_size);
    buffer.page.handle.set_size(buffer.encoded.size());
    file_size += buffer.encoded.size() + 5;
    exact.Installed(buffer.page);
  }
  std::string encoded;
  exact.root().EncodeTo(&encoded);
  DeltaCuConsumePages decoded;
  ASSERT_OK(decoded.DecodeFrom(encoded, file_size));
  ASSERT_EQ(1U, decoded.pages().size());
  EXPECT_TRUE(decoded.pages()[0].coverage_hint);
}

TEST_F(DeltaCuRepTest, DisablingConsumeCoverageInvalidatesBufferedPages) {
  DeltaCuConsumePagesBuilder builder;
  const std::string cu = CuKey(5, 0).substr(0, 16);
  const std::string event(8, 'e');
  ASSERT_TRUE(builder.AddSpan(cu, event, 9, 10, 12));
  builder.FinishPage();
  ASSERT_EQ(1U, builder.buffers().size());
  ASSERT_TRUE(builder.buffers()[0].page.coverage_hint);

  ASSERT_TRUE(builder.AddSpan(cu, event, 8, 20, 22));
  builder.DisableCoverageHints();
  EXPECT_FALSE(builder.buffers()[0].page.coverage_hint);
  builder.FinishPage();
  ASSERT_EQ(2U, builder.buffers().size());
  EXPECT_FALSE(builder.buffers()[1].page.coverage_hint);

  uint64_t file_size = 0;
  for (auto& buffer : builder.buffers()) {
    buffer.page.handle.set_offset(file_size);
    buffer.page.handle.set_size(buffer.encoded.size());
    file_size += buffer.encoded.size() + 5;
    builder.Installed(buffer.page);
  }
  std::string encoded;
  builder.root().EncodeTo(&encoded);
  DeltaCuConsumePages decoded;
  ASSERT_OK(decoded.DecodeFrom(encoded, file_size));
  ASSERT_EQ(2U, decoded.pages().size());
  EXPECT_FALSE(decoded.pages()[0].coverage_hint);
  EXPECT_FALSE(decoded.pages()[1].coverage_hint);
}

TEST_F(DeltaCuRepTest, DataObservationInvalidatesOnlyOverlappingCoverage) {
  DeltaCuConsumePagesBuilder overlapping;
  const std::string cu = CuKey(5, 0).substr(0, 16);
  const std::string event(8, 'e');
  ASSERT_TRUE(overlapping.AddSpan(cu, event, 9, 10, 12));
  overlapping.FinishPage();
  ASSERT_TRUE(overlapping.buffers()[0].page.coverage_hint);
  overlapping.ObserveDataKey(CuKey(5, 11, 7));
  EXPECT_FALSE(overlapping.buffers()[0].page.coverage_hint);

  DeltaCuConsumePagesBuilder unrelated;
  ASSERT_TRUE(unrelated.AddSpan(cu, event, 9, 10, 12));
  unrelated.FinishPage();
  unrelated.ObserveDataKey(CuKey(5, 13, 7));
  EXPECT_TRUE(unrelated.buffers()[0].page.coverage_hint);
}

TEST_F(DeltaCuRepTest, ConsumeSstRejectsCorruptRootWithoutOpeningDataPages) {
  const auto path = test::PerThreadDBPath("cu_consume_bad_root");
  Options options;
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  options.memtable_factory = std::make_shared<DeltaCuMemTableFactory>();
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  ASSERT_OK(db->Put(WriteOptions(), CuKey(1, 0), "old"));
  const Snapshot* snapshot = db->GetSnapshot();
  ASSERT_OK(db->Delete(WriteOptions(), CuKey(1, 0)));
  bool injected = false;
  SyncPoint::GetInstance()->SetCallBack(
      "DeltaCuTableBuilder::JointRoot:Encoded", [&](void* arg) {
        (*static_cast<std::string*>(arg))[0] = 0xff;
        injected = true;
      });
  SyncPoint::GetInstance()->EnableProcessing();
  auto status = db->Flush(FlushOptions());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(injected);
  ASSERT_TRUE(status.IsCorruption()) << status.ToString();
  db->ReleaseSnapshot(snapshot);
  db.reset();
  ASSERT_OK(DestroyDB(path, options));
}

TEST_F(DeltaCuRepTest, ConsumePageCacheOwnershipCacheOnlyAndPhysicalChecksum) {
  for (bool hyper : {false, true}) {
    const auto path =
        test::PerThreadDBPath(hyper ? "cu_page_hyper" : "cu_page_lru");
    Options options;
    options.create_if_missing = true;
    options.disable_auto_compactions = true;
    options.compression = kNoCompression;
    options.memtable_factory = std::make_shared<DeltaCuMemTableFactory>();
    // Exercise consumption writes after the native compression workers stop.
    options.compression_opts.parallel_threads = 4;
    BlockBasedTableOptions table;
    table.block_cache =
        hyper ? HyperClockCacheOptions(64U << 20, 16U << 10).MakeSharedCache()
              : NewLRUCache(64U << 20);
    options.table_factory.reset(NewBlockBasedTableFactory(table));
    ASSERT_OK(DestroyDB(path, options));
    DB* raw = nullptr;
    ASSERT_OK(DB::Open(options, path, &raw));
    std::unique_ptr<DB> db(raw);
    for (uint32_t row = 0; row < 8192; ++row)
      ASSERT_OK(db->Put(WriteOptions(), CuKey(1, row), std::string(200, 'v')));
    ASSERT_OK(db->Flush(FlushOptions()));
    const Snapshot* snapshot = db->GetSnapshot();
    for (uint32_t row = 0; row < 8192; ++row)
      ASSERT_OK(db->Delete(WriteOptions(), CuKey(1, row)));
    ASSERT_OK(db->Flush(FlushOptions()));
    TablePropertiesCollection properties;
    ASSERT_OK(db->GetPropertiesOfAllTables(&properties));
    std::string consume_path;
    DeltaCuJointDirectory joint;
    auto& root = joint.consumption;
    for (const auto& prop : properties) {
      auto found = prop.second->user_collected_properties.find(
          DeltaCuJointDirectory::kProperty);
      if (found == prop.second->user_collected_properties.end()) continue;
      ASSERT_OK(joint.DecodeFrom(found->second, UINT64_MAX));
      consume_path = prop.first;
    }
    ASSERT_FALSE(consume_path.empty());
    ASSERT_GT(root.pages().size(), 1U);
    table.block_cache->EraseUnRefEntries();
    std::atomic<size_t> decoded{0};
    SyncPoint::GetInstance()->SetCallBack(
        "DeltaCuTableReader::ConsumePage:Decoded", [&](void*) { ++decoded; });
    SyncPoint::GetInstance()->EnableProcessing();
    std::string value;
    ASSERT_TRUE(db->Get(ReadOptions(), CuKey(1, 1), &value).IsNotFound());
    ASSERT_EQ(1U, decoded.load());
    ASSERT_TRUE(db->Get(ReadOptions(), CuKey(1, 2), &value).IsNotFound());
    ASSERT_EQ(1U, decoded.load());
    ReadOptions cache_only;
    cache_only.read_tier = kBlockCacheTier;
    ASSERT_TRUE(db->Get(cache_only, CuKey(1, 1), &value).IsNotFound());
    ASSERT_EQ(1U, decoded.load());
    ReadOptions old;
    old.snapshot = snapshot;
    ASSERT_OK(db->Get(old, CuKey(1, 1), &value));
    ASSERT_EQ(std::string(200, 'v'), value);
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    ASSERT_OK(db->VerifyChecksum());
    // A warm parsed page must not hide physical corruption from VerifyChecksum.
    std::unique_ptr<RandomRWFile> file;
    ASSERT_OK(options.env->NewRandomRWFile(consume_path, &file, EnvOptions()));
    char scratch;
    Slice byte;
    const uint64_t offset = root.pages().front().handle.offset();
    ASSERT_OK(file->Read(offset, 1, &byte, &scratch));
    ASSERT_EQ(1U, byte.size());
    char changed = byte[0] ^ 1;
    ASSERT_OK(file->Write(offset, Slice(&changed, 1)));
    ASSERT_OK(file->Flush());
    ASSERT_TRUE(db->VerifyChecksum().IsCorruption());
    table.block_cache->EraseUnRefEntries();
    ASSERT_TRUE(db->Get(cache_only, CuKey(1, 1), &value).IsIncomplete());
    ASSERT_TRUE(db->Get(ReadOptions(), CuKey(1, 1), &value).IsCorruption());
    ASSERT_OK(file->Close());
    db->ReleaseSnapshot(snapshot);
    db.reset();
    ASSERT_OK(DestroyDB(path, options));
  }
}

TEST_F(DeltaCuRepTest, ConsumeSstRejectsCorruptFactsWithValidBlockChecksum) {
  const auto path = test::PerThreadDBPath("cu_consume_corrupt");
  Options options;
  options.create_if_missing = true;
  options.memtable_factory = std::make_shared<DeltaCuMemTableFactory>();
  options.disable_auto_compactions = true;
  options.paranoid_file_checks = true;
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  ASSERT_OK(db->Put(WriteOptions(), CuKey(1, 0), "base"));
  ASSERT_OK(db->Flush(FlushOptions()));
  const Snapshot* snapshot = db->GetSnapshot();
  ASSERT_OK(db->Delete(WriteOptions(), CuKey(1, 0)));
  DeltaCuConsume expected;
  ASSERT_TRUE(
      expected.Add(InternalKey(CuKey(1, 0), 2, kTypeDeletion).Encode()));
  std::string encoded;
  expected.EncodeTo(&encoded);
  bool injected = false;
  SyncPoint::GetInstance()->SetCallBack(
      "DeltaCuTableBuilder::ConsumePage:Encoded", [&](void* arg) {
        auto* page = static_cast<std::string*>(arg);
        ASSERT_EQ(encoded, *page);
        (*page)[0] = 0xff;  // Invalid facts with a valid physical block CRC.
        injected = true;
      });
  SyncPoint::GetInstance()->EnableProcessing();
  const auto status = db->Flush(FlushOptions());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(injected);
  ASSERT_TRUE(status.IsCorruption()) << status.ToString();
  db->ReleaseSnapshot(snapshot);
  db.reset();
  ASSERT_OK(DestroyDB(path, options));
}

TEST_F(DeltaCuRepTest, LifecycleSegmentsTrackPayloadAndConsumeWithoutCoverageProof) {
  Add(7, 0, 1, 1);
  Add(7, 8192, 1, 2);
  Add(7, 4096, 1, 3);
  Add(7, 12288, 1, 4);
  for (uint32_t offset = 4088; offset <= 4104; ++offset)
    Add(7, offset, 1, 10 + offset, kTypeDeletion);
  // Another event is still only a maintenance hint, never unique coverage.
  Add(7, 4096, 2, 9000, kTypeDeletion);
  std::vector<MemTableRep::DeltaLifecycleSegment> segments;
  rep_->AppendDeltaLifecycleSegments(&segments);
  ASSERT_EQ(4U, segments.size());
  for (size_t i = 0; i < segments.size(); ++i) {
    ASSERT_EQ(i, segments[i].segment);
    ASSERT_EQ(CuKey(7, 0).substr(0, 16),
              std::string(segments[i].cu.data(), 16));
    ASSERT_GT(segments[i].allocated_data_bytes, 0U);
  }
  ASSERT_EQ(8U, segments[0].consume_observations);
  ASSERT_EQ(10U, segments[1].consume_observations);
  ASSERT_EQ(0U, segments[2].consume_observations);
  ASSERT_EQ(0U, segments[3].consume_observations);
  ASSERT_GT(rep_->ApproximateMemoryUsage(), 0U);
}

TEST_F(DeltaCuRepTest, JointDirectoryBoundsAndCacheAcrossThreeLevels) {
  struct Reader final : DeltaCuConsumePages::Reader {
    std::map<uint64_t, std::string> blocks;
    mutable size_t reads = 0;
    Status ReadDirectoryNode(const ReadOptions&, const BlockHandle& handle,
        CachableEntry<DeltaCuDirectoryNode>* output) const override {
      ++reads;
      const auto found = blocks.find(handle.offset());
      if (found == blocks.end()) return Status::Corruption("missing test node");
      auto node = std::make_unique<DeltaCuDirectoryNode>();
      auto status = node->DecodeFrom(found->second, UINT64_MAX);
      if (status.ok()) output->SetOwnedValue(std::move(node));
      return status;
    }
    Status ReadConsumePage(const ReadOptions&, const DeltaCuPage&,
        CachableEntry<DeltaCuConsume>*) const override {
      return Status::NotSupported("not used");
    }
  } reader;
  constexpr size_t count = 17001;
  auto persist = [&](const DeltaCuDirectoryNode& node, uint64_t begin) {
    DeltaCuDirectoryNode::Child child;
    child.first = node.First();
    child.last = node.Last();
    child.begin = begin;
    child.count = node.NumPages();
    child.entries = node.entries;
    child.handle.set_offset((reader.blocks.size() + 1) * 20000);
    child.handle.set_size(100);
    node.EncodeTo(&reader.blocks[child.handle.offset()]);
    return child;
  };
  DeltaCuDirectoryNode data_root, consume_root;
  for (bool consumption : {false, true}) {
    std::vector<DeltaCuDirectoryNode::Child> leaves;
    for (size_t first = 0; first < count; first += 128) {
      DeltaCuDirectoryNode leaf;
      leaf.consumption = consumption;
      for (size_t i = first; i < std::min(first + 128, count); ++i) {
        DeltaCuPage page;
        const InternalKey key(CuKey(7, static_cast<uint32_t>(i * 2)), 10,
                               consumption ? kTypeDeletion : kTypeValue);
        memcpy(page.first.data(), key.Encode().data(), 36);
        page.last = page.first;
        page.handle.set_offset(100 + i * 256);
        page.handle.set_size(100);
        page.entries = consumption ? 1 : 0;
        leaf.pages.push_back(page);
        leaf.entries += page.entries;
      }
      leaves.push_back(persist(leaf, first));
    }
    auto& root = consumption ? consume_root : data_root;
    root.consumption = consumption;
    root.height = 2;
    for (size_t first = 0; first < leaves.size(); first += 128) {
      DeltaCuDirectoryNode branch;
      branch.consumption = consumption;
      branch.height = 1;
      branch.children.assign(leaves.begin() + first,
          leaves.begin() + std::min(first + 128, leaves.size()));
      for (const auto& child : branch.children) branch.entries += child.entries;
      root.children.push_back(persist(branch, branch.children.front().begin));
      root.entries += branch.entries;
    }
  }
  std::string encoded;
  DeltaCuJointDirectory::EncodeTo(data_root, consume_root, &encoded);
  ASSERT_LT(encoded.size(), 1024U);
  DeltaCuJointDirectory directory;
  ASSERT_OK(directory.DecodeFrom(encoded, UINT64_MAX));
  for (const auto* channel : {&directory.data, &directory.consumption}) {
    ASSERT_EQ(count, channel->NumPages());
    DeltaCuConsumePages::Lookup lookup;
    for (size_t i : {0U, 127U, 128U, 16383U, 16384U, 17000U}) {
      const auto key = CuKey(7, static_cast<uint32_t>(i * 2));
      size_t index;
      const auto before = reader.reads;
      ASSERT_OK(channel->FindBound(&reader, ReadOptions(), key, false, true,
          kDisableGlobalSequenceNumber, 0, SIZE_MAX, &lookup, &index));
      ASSERT_EQ(i, index);
      ASSERT_LE(reader.reads - before, 2U);
      const DeltaCuPage* page;
      ASSERT_OK(channel->GetPage(&reader, ReadOptions(), index, &lookup, &page));
      ASSERT_EQ(key, std::string(page->first.data(), 28));
      ASSERT_OK(channel->FindBound(&reader, ReadOptions(), key, true, true,
          kDisableGlobalSequenceNumber, 0, SIZE_MAX, &lookup, &index));
      ASSERT_EQ(i + 1, index);
      const auto gap = CuKey(7, static_cast<uint32_t>(i * 2 + 1));
      ASSERT_OK(channel->FindBound(&reader, ReadOptions(), gap, false, true,
          kDisableGlobalSequenceNumber, 0, SIZE_MAX, &lookup, &index));
      ASSERT_EQ(i + 1, index);
    }
  }
  // A physical leaf cannot impersonate another child with valid framing.
  const auto corrupt = data_root.children.front().handle.offset();
  auto& bytes = reader.blocks[corrupt];
  DeltaCuDirectoryNode branch;
  ASSERT_OK(branch.DecodeFrom(bytes, UINT64_MAX));
  ++branch.children.front().begin;
  branch.EncodeTo(&bytes);
  DeltaCuConsumePages::Lookup fresh;
  size_t index;
  ASSERT_TRUE(directory.data.FindBound(&reader, ReadOptions(), CuKey(7, 0),
      false, true, kDisableGlobalSequenceNumber, 0, SIZE_MAX, &fresh, &index)
                  .IsCorruption());
}

TEST_F(DeltaCuRepTest, JointSstDirectoryCrossesLeavesSnapshotsAndReopen) {
  const auto path = test::PerThreadDBPath("cu_joint_multilevel_sst");
  Options options;
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  options.compression = kNoCompression;
  options.memtable_factory = std::make_shared<DeltaCuMemTableFactory>();
  BlockBasedTableOptions table;
  table.block_size = 512;
  table.block_cache = HyperClockCacheOptions(16U << 20, 4096).MakeSharedCache();
  options.table_factory.reset(NewBlockBasedTableFactory(table));
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  const std::string value(200, 'x');
  WriteBatch data;
  for (uint32_t i = 0; i < 2400; ++i) ASSERT_OK(data.Put(CuKey(7, i), value));
  ASSERT_OK(db->Write(WriteOptions(), &data));
  const Snapshot* old = db->GetSnapshot();
  WriteBatch consume;
  for (uint32_t i = 0; i < 2400; i += 3) ASSERT_OK(consume.Delete(CuKey(7, i)));
  ASSERT_OK(db->Write(WriteOptions(), &consume));
  ASSERT_OK(db->Flush(FlushOptions()));
  TablePropertiesCollection properties;
  ASSERT_OK(db->GetPropertiesOfAllTables(&properties));
  ASSERT_EQ(1U, properties.size());
  DeltaCuJointDirectory directory;
  const auto& props = properties.begin()->second->user_collected_properties;
  const auto found = props.find(DeltaCuJointDirectory::kProperty);
  ASSERT_NE(props.end(), found);
  ASSERT_OK(directory.DecodeFrom(found->second, UINT64_MAX));
  ASSERT_GT(directory.data.NumPages(), 128U);
  ASSERT_GT(directory.data.root().height, 0U);
  ASSERT_LE(directory.data.root().children.size(), 128U);
  ASSERT_EQ(0U, props.count(DeltaCuConsumePages::kProperty));
  table.block_cache->EraseUnRefEntries();
  for (uint32_t i : {0U, 1U, 255U, 256U, 1023U, 1024U, 2398U, 2399U}) {
    std::string actual;
    auto status = db->Get(ReadOptions(), CuKey(7, i), &actual);
    if (i % 3 == 0) {
      ASSERT_TRUE(status.IsNotFound());
    } else {
      ASSERT_OK(status);
      ASSERT_EQ(value, actual);
    }
    ReadOptions read;
    read.snapshot = old;
    ASSERT_OK(db->Get(read, CuKey(7, i), &actual));
    ASSERT_EQ(value, actual);
  }
  ReadOptions read;
  read.snapshot = old;
  std::unique_ptr<Iterator> iter(db->NewIterator(read));
  iter->Seek(CuKey(7, 1020).substr(0, 20));
  for (uint32_t i = 1020; i < 1100; ++i, iter->Next()) {
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(CuKey(7, i), iter->key().ToString());
  }
  iter->SeekForPrev(CuKey(7, 1030));
  for (uint32_t i = 1030; i > 1000; --i, iter->Prev()) {
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(CuKey(7, i), iter->key().ToString());
  }
  ASSERT_OK(iter->status());
  iter.reset();
  ASSERT_OK(db->VerifyChecksum());
  db->ReleaseSnapshot(old);
  db.reset();
  ASSERT_OK(DB::Open(options, path, &raw));
  db.reset(raw);
  std::string actual;
  ASSERT_TRUE(db->Get(ReadOptions(), CuKey(7, 1023), &actual).IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), CuKey(7, 1024), &actual));
  ASSERT_EQ(value, actual);
  ASSERT_OK(db->VerifyChecksum());
  db.reset();
  ASSERT_OK(DestroyDB(path, options));
}

TEST_F(DeltaCuRepTest, FactoryRoundTripAndComparatorContract) {
  ConfigOptions config;
  std::shared_ptr<MemTableRepFactory> decoded;
  ASSERT_OK(MemTableRepFactory::CreateFromString(
      config, DeltaCuMemTableFactory::kClassName(), &decoded));
  ASSERT_EQ(std::string(decoded->Name()), factory_.Name());
  Options options;
  ASSERT_OK(decoded->ValidateOptions(options, options));
  options.comparator = ReverseBytewiseComparator();
  ASSERT_TRUE(decoded->ValidateOptions(options, options).IsInvalidArgument());
  options.comparator = BytewiseComparator();
  options.inplace_update_support = true;
  ASSERT_TRUE(decoded->ValidateOptions(options, options).IsInvalidArgument());
}

TEST_F(DeltaCuRepTest, DBOptionEnablesDeltaCuFastIndex) {
  const auto path = test::PerThreadDBPath("cu_fast_index_db_option");
  Options options;
  options.create_if_missing = true;
  options.create_missing_column_families = true;
  options.delta_cf_cu_fast_index = true;
  options.disable_auto_compactions = true;
  std::vector<ColumnFamilyDescriptor> descriptors{
      {kDefaultColumnFamilyName, ColumnFamilyOptions(options)},
      {"delta", ColumnFamilyOptions(options)}};
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  std::vector<ColumnFamilyHandle*> handles;
  ASSERT_OK(DB::Open(options, path, descriptors, &handles, &raw));
  std::unique_ptr<DB> db(raw);
  WriteBatch batch;
  for (uint64_t cu = 1; cu <= 256; ++cu)
    ASSERT_OK(batch.Put(handles[1], CuKey(cu, 0), "v"));
  ASSERT_OK(db->Write(WriteOptions(), &batch));
  auto* handle = static_cast<ColumnFamilyHandleImpl*>(handles[1]);
  const auto stats = handle->cfd()->mem()->GetDeltaCuIndexStats();
  EXPECT_EQ(256U, stats.cu_creates);
  EXPECT_EQ(256U, stats.hash_inserts);
  EXPECT_GT(stats.hash_slots, 0U);

  std::string property;
  ASSERT_TRUE(db->GetProperty(handles[1], DB::Properties::kDeltaCuIndexStats,
                              &property));
  EXPECT_NE(std::string::npos, property.find("\"hash_inserts\":256"));
  EXPECT_NE(std::string::npos, property.find("\"cu_creates\":256"));
  EXPECT_NE(std::string::npos,
            property.find("\"consume_stored_entries\":0"));
  std::string ignored;
  ASSERT_FALSE(db->GetProperty(handles[0],
                               DB::Properties::kDeltaCuIndexStats, &ignored));

  // The property aggregates the active and immutable memtables of the delta
  // CF. Pause flush so the switched memtable remains observable.
  struct BackgroundWorkResume {
    DB* db;
    bool active = true;
    ~BackgroundWorkResume() {
      if (active) {
        (void)db->ContinueBackgroundWork();
      }
    }
    Status Resume() {
      if (!active) return Status::OK();
      active = false;
      return db->ContinueBackgroundWork();
    }
  };
  ASSERT_OK(db->PauseBackgroundWork());
  BackgroundWorkResume resume{db.get()};
  auto* dbimpl = static_cast_with_check<DBImpl>(db.get());
  ASSERT_OK(dbimpl->TEST_SwitchMemtable(handle->cfd()));
  WriteBatch switched;
  ASSERT_OK(switched.Put(handles[1], CuKey(257, 0), "w"));
  ASSERT_OK(db->Write(WriteOptions(), &switched));
  ASSERT_TRUE(db->GetProperty(handles[1], DB::Properties::kDeltaCuIndexStats,
                              &property));
  EXPECT_NE(std::string::npos, property.find("\"cu_creates\":257"));
  ASSERT_OK(resume.Resume());

  // The index is in-memory only. A flush/reopen must preserve the SST path and
  // rebuild the hash for new writes without any persisted dependency.
  ASSERT_OK(db->Flush(FlushOptions()));
  for (auto* cf : handles) ASSERT_OK(db->DestroyColumnFamilyHandle(cf));
  db.reset();
  handles.clear();
  ASSERT_OK(DB::Open(options, path, descriptors, &handles, &raw));
  db.reset(raw);
  std::string value;
  ASSERT_OK(db->Get(ReadOptions(), handles[1], CuKey(1, 0), &value));
  ASSERT_EQ("v", value);
  WriteBatch after;
  ASSERT_OK(after.Put(handles[1], CuKey(300, 0), "w"));
  ASSERT_OK(db->Write(WriteOptions(), &after));
  handle = static_cast<ColumnFamilyHandleImpl*>(handles[1]);
  const auto rebuilt = handle->cfd()->mem()->GetDeltaCuIndexStats();
  EXPECT_EQ(1U, rebuilt.cu_creates);
  EXPECT_EQ(1U, rebuilt.hash_inserts);
  for (auto* cf : handles) ASSERT_OK(db->DestroyColumnFamilyHandle(cf));
}

TEST_F(DeltaCuRepTest,
       AccessStyleOffsetPrefixKeepsSnapshotsAcrossFlushAndReopen) {
  const auto path = test::PerThreadDBPath("cu_offset_prefix_snapshots");
  Options options;
  options.create_if_missing = true;
  options.memtable_factory = std::make_shared<DeltaCuMemTableFactory>();
  options.prefix_extractor.reset(NewCappedPrefixTransform(16));
  options.memtable_protection_bytes_per_key = 8;
  options.disable_auto_compactions = true;
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  WriteOptions write;
  write.protection_bytes_per_key = 8;
  ASSERT_OK(db->Put(write, CuKey(7, 7, 1), "old"));
  ASSERT_OK(db->Put(write, CuKey(7, 9, 1), "outside-offset"));
  const Snapshot* old = db->GetSnapshot();
  WriteBatch update;
  ASSERT_OK(update.Delete(CuKey(7, 7, 1)));
  ASSERT_OK(update.Put(CuKey(7, 7, 2), "middle"));
  ASSERT_OK(db->Write(write, &update));
  const Snapshot* middle = db->GetSnapshot();
  ASSERT_OK(db->Delete(write, CuKey(7, 7, 2)));
  WriteBatch unrelated;
  for (uint32_t n = 0; n < 4096; ++n)
    ASSERT_OK(unrelated.Delete(CuKey(7, 100 + n, n % 17)));
  ASSERT_OK(db->Write(write, &unrelated));
  auto check = [&](const Snapshot* snapshot,
                   const std::vector<std::string>& expected) {
    ReadOptions ro;
    ro.snapshot = snapshot;
    ro.auto_prefix_mode = true;
    ro.prefix_same_as_start = true;
    // As in access: the native extractor is CU/16B, the requested prefix is
    // CU+offset/20B, and no iterate_upper_bound is supplied to RocksDB.
    const auto prefix = CuKey(7, 7).substr(0, 20);
    std::unique_ptr<Iterator> it(db->NewIterator(ro));
    std::vector<std::string> values;
    for (it->Seek(prefix); it->Valid() && it->key().starts_with(prefix);
         it->Next())
      values.push_back(it->value().ToString());
    ASSERT_OK(it->status());
    ASSERT_EQ(expected, values);
  };
  auto check_snapshots = [&] {
    check(old, {"old"});
    check(middle, {"middle"});
    check(nullptr, {});
  };
  check_snapshots();
  ASSERT_OK(db->Flush(FlushOptions()));
  check_snapshots();
  ASSERT_OK(db->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  check_snapshots();
  db->ReleaseSnapshot(old);
  db->ReleaseSnapshot(middle);
  db.reset();
  ASSERT_OK(DB::Open(options, path, &raw));
  db.reset(raw);
  check(nullptr, {});
  db.reset();
  ASSERT_OK(DestroyDB(path, options));
}

TEST_F(DeltaCuRepTest, NativeSnapshotRangeTombstonesFlushAndReopen) {
  const auto path = test::PerThreadDBPath("cu_native_snapshot");
  Options options;
  options.create_if_missing = true;
  options.memtable_factory = std::make_shared<DeltaCuMemTableFactory>();
  options.compression = kNoCompression;
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  WriteOptions write;
  write.protection_bytes_per_key = 8;
  for (uint32_t n = 0; n < 1024; ++n) {
    ASSERT_OK(db->Put(write, CuKey(1, n), std::to_string(n)));
    ASSERT_OK(db->Put(write, CuKey(2, n), "keep"));
  }
  const Snapshot* snapshot = db->GetSnapshot();
  ASSERT_OK(db->DeleteRange(write, db->DefaultColumnFamily(), CuKey(1, 100),
                            CuKey(1, 900)));
  for (unsigned n : {99U, 100U, 899U, 900U}) {
    std::string value;
    ReadOptions ro;
    ro.snapshot = snapshot;
    ASSERT_OK(db->Get(ro, CuKey(1, n), &value));
    ASSERT_EQ(std::to_string(n), value);
    auto status = db->Get(ReadOptions(), CuKey(1, n), &value);
    if (n >= 100 && n < 900) {
      ASSERT_TRUE(status.IsNotFound());
    } else {
      ASSERT_OK(status);
    }
  }
  ASSERT_OK(db->Put(write, CuKey(1, 500), "new"));
  ASSERT_OK(db->Flush(FlushOptions()));
  std::string value;
  ReadOptions ro;
  ro.snapshot = snapshot;
  ASSERT_OK(db->Get(ro, CuKey(1, 500), &value));
  ASSERT_EQ("500", value);
  db->ReleaseSnapshot(snapshot);
  db.reset();
  ASSERT_OK(DB::Open(options, path, &raw));
  db.reset(raw);
  ASSERT_OK(db->Get(ReadOptions(), CuKey(1, 500), &value));
  ASSERT_EQ("new", value);
  ASSERT_TRUE(db->Get(ReadOptions(), CuKey(1, 501), &value).IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), CuKey(2, 501), &value));
  ASSERT_EQ("keep", value);
  db.reset();
  ASSERT_OK(DestroyDB(path, options));
}

TEST(DeltaReadLeaseTest, NestedAndTransferredReadersPreventPublication) {
  std::atomic<bool> gate{false};
  Cleanable returned;
  {
    DeltaReadLease outer(&gate);
    ASSERT_FALSE(DeltaReadLease::TryClose(&gate));
    {
      DeltaReadLease inner(&gate);
      inner.TransferTo(&returned);
    }
    ASSERT_FALSE(DeltaReadLease::TryClose(&gate));
  }
  ASSERT_FALSE(DeltaReadLease::TryClose(&gate));
  returned.Reset();
  ASSERT_TRUE(DeltaReadLease::TryClose(&gate));
  gate.store(false, std::memory_order_seq_cst);
  // Transfer/destruction can happen on a different thread; the empty slot
  // becomes reusable there instead of remaining pinned to its origin thread.
  DeltaReadLease transferred(&gate);
  transferred.TransferTo(&returned);
  std::thread release([&] { returned.Reset(); });
  release.join();
  ASSERT_TRUE(DeltaReadLease::TryClose(&gate));
  gate.store(false, std::memory_order_seq_cst);
}

TEST_F(DeltaCuRepTest, PayloadRetirementPinsReadersAndReusesRealSlabs) {
  for (unsigned row = 0; row < 512; ++row) Add(31, row, 1, 1);
  std::unique_ptr<MemTableRep::Iterator> old(rep_->GetDataIterator());
  old->SeekToFirst();
  ASSERT_TRUE(old->Valid());
  const auto pinned_key = old->GetInternalKey().ToString();
  const auto pinned_value = old->GetValue().ToString();
  for (unsigned row = 0; row < 512; ++row)
    Add(31, row, 1, 2, kTypeDeletion);
  bool safe = true;
  auto reclaim = [&] {
    return rep_->ReclaimDeltaPayload(
        &safe, [](void* input, uint64_t consume, uint64_t data) {
          return *static_cast<bool*>(input) && consume > data;
        }, [](void*) { return true; }, [](void*) {});
  };
  ASSERT_EQ(0U, reclaim().entries);
  ASSERT_EQ(pinned_key, old->GetInternalKey().ToString());
  ASSERT_EQ(pinned_value, old->GetValue().ToString());
  old.reset();
  safe = false;
  ASSERT_EQ(0U, reclaim().entries);
  safe = true;
  const auto retired = reclaim();
  ASSERT_GT(retired.entries, 0U);
  ASSERT_GT(retired.reusable_bytes, 0U);
  ASSERT_EQ(retired.entries, rep_->ReclaimedDeltaEntries());
  const auto pool_before = rep_->ReusableDeltaPayloadBytes();
  const auto arena_before = arena_.MemoryAllocatedBytes();
  // New offsets reuse the CU's pool. Page metadata can grow, but row bodies
  // must consume real previously allocated capacity.
  for (unsigned row = 0; row < 256; ++row) Add(31, row + 1024, 2, 3);
  ASSERT_LT(rep_->ReusableDeltaPayloadBytes(), pool_before);
  ASSERT_LT(arena_.MemoryAllocatedBytes() - arena_before, 256U * 200);
  std::unique_ptr<MemTableRep::Iterator> current(rep_->GetIterator());
  current->SeekToFirst();
  size_t values = 0, deletes = 0;
  for (; current->Valid(); current->Next()) {
    const auto type = ExtractValueType(current->GetInternalKey());
    if (type == kTypeValue) ++values;
    else if (type == kTypeDeletion) ++deletes;
  }
  // Inline payload keeps its original lifetime; only ordinary Page slabs
  // participate in the first ownership scheme.
  ASSERT_EQ(512U - retired.entries + 256, values);
  ASSERT_EQ(512U, deletes);
  current.reset();
  rep_->MarkReadOnly();
  ASSERT_EQ(0U, reclaim().entries);
}

TEST_F(DeltaCuRepTest, PartialPageRetiresOnlyDeadSlabsAndRefillsHoles) {
  for (unsigned row = 0; row < 256; ++row) Add(27, row, 1, 1);
  for (unsigned row = 0; row < 128; ++row)
    Add(27, row, 1, 2, kTypeDeletion);
  const auto result = rep_->ReclaimDeltaPayload(
      nullptr, [](void*, uint64_t consume, uint64_t data) { return consume > data; },
      [](void*) { return true; }, [](void*) {});
  ASSERT_GT(result.entries, 0U);
  ASSERT_LT(result.entries, 128U);
  ASSERT_GT(result.reusable_bytes, 0U);
  std::set<unsigned> present;
  {
    std::unique_ptr<MemTableRep::Iterator> data(rep_->GetDataIterator());
    for (data->SeekToFirst(); data->Valid(); data->Next()) {
      const auto user = ExtractUserKey(data->GetInternalKey());
      const auto row = uint8_t(user[19]);
      present.insert(row);
      ASSERT_EQ(std::string(200, 'v'), data->GetValue().ToString());
    }
  }
  for (unsigned row = 128; row < 256; ++row) ASSERT_EQ(1U, present.count(row));
  ASSERT_EQ(256U - result.entries, present.size());
  const auto pool = rep_->ReusableDeltaPayloadBytes();
  // Refill retired slots in this same page, including interior slab holes.
  // A surviving offset must not be moved or spuriously converted to overflow.
  for (unsigned row = 0; row < 128; ++row)
    if (!present.count(row)) Add(27, row, 2, 3);
  ASSERT_LT(rep_->ReusableDeltaPayloadBytes(), pool);
  std::unique_ptr<MemTableRep::Iterator> data(rep_->GetDataIterator());
  size_t count = 0;
  for (data->SeekToFirst(); data->Valid(); data->Next()) {
    ASSERT_EQ(std::string(200, 'v'), data->GetValue().ToString());
    ++count;
  }
  ASSERT_EQ(256U, count);
}

TEST_F(DeltaCuRepTest, SparsePagePacksSurvivorsWithoutNewPayloadCapacity) {
  for (unsigned row = 0; row < 256; ++row) Add(29, row, 1, 1);
  for (unsigned row = 0; row < 256; ++row)
    if (row % 32 != 0) Add(29, row, 1, 2, kTypeDeletion);
  auto reclaim = [&] {
    return rep_->ReclaimDeltaPayload(
        nullptr,
        [](void*, uint64_t consume, uint64_t data) { return consume > data; },
        [](void*) { return true; }, [](void*) {});
  };
  // A borrowed row body must stay intact until the old reader leaves, even
  // when the page has enough dead bytes to pack all survivors into one slab.
  std::unique_ptr<MemTableRep::Iterator> pinned(rep_->GetDataIterator());
  pinned->SeekToLast();
  ASSERT_TRUE(pinned->Valid());
  const auto old_key = pinned->GetInternalKey().ToString();
  const auto old_value = pinned->GetValue().ToString();
  ASSERT_EQ(0U, reclaim().entries);
  ASSERT_EQ(old_key, pinned->GetInternalKey().ToString());
  ASSERT_EQ(old_value, pinned->GetValue().ToString());
  pinned.reset();
  const auto metadata_before = rep_->ApproximateMemoryUsage();
  const auto payload_before = arena_.MemoryAllocatedBytes();
  const auto retired = reclaim();
  // Four original inline entries retain their native lifetime. Of those,
  // three are consumed; every consumed Page entry can now be retired.
  ASSERT_EQ(245U, retired.entries);
  ASSERT_GT(retired.reusable_bytes, 32U << 10);
  ASSERT_EQ(payload_before, arena_.MemoryAllocatedBytes());
  ASSERT_EQ(metadata_before, rep_->ApproximateMemoryUsage());
  {
    std::unique_ptr<MemTableRep::Iterator> data(rep_->GetDataIterator());
    size_t count = 0;
    for (data->SeekToFirst(); data->Valid(); data->Next()) {
      const auto user = ExtractUserKey(data->GetInternalKey());
      const unsigned row = uint8_t(user[19]);
      ASSERT_TRUE(row < 4 || row % 32 == 0);
      ASSERT_EQ(std::string(200, 'v'), data->GetValue().ToString());
      ++count;
    }
    ASSERT_EQ(11U, count);
  }
  const auto pool_before = rep_->ReusableDeltaPayloadBytes();
  for (unsigned row = 4; row < 256; ++row)
    if (row % 32 != 0) Add(29, row, 2, 3);
  ASSERT_LT(rep_->ReusableDeltaPayloadBytes(), pool_before);
  std::unique_ptr<MemTableRep::Iterator> data(rep_->GetDataIterator());
  size_t count = 0;
  for (data->SeekToLast(); data->Valid(); data->Prev()) {
    ASSERT_EQ(std::string(200, 'v'), data->GetValue().ToString());
    ++count;
  }
  ASSERT_EQ(256U, count);
}

TEST_F(DeltaCuRepTest, SparsePagePlanRejectsConcurrentMutation) {
  for (unsigned row = 0; row < 256; ++row) Add(30, row, 1, 1);
  for (unsigned row = 0; row < 256; ++row)
    if (row % 32 != 0) Add(30, row, 1, 2, kTypeDeletion);
  auto* sync = SyncPoint::GetInstance();
  sync->SetCallBack("DeltaCuRep::Payload:PlanReady", [&](void*) {
    // Change a survivor after staging. Its new version promotes the page,
    // and the staged output must neither overwrite it nor retire any slab.
    Add(30, 32, 2, 3);
  });
  sync->EnableProcessing();
  const auto result = rep_->ReclaimDeltaPayload(
      nullptr,
      [](void*, uint64_t consume, uint64_t data) { return consume > data; },
      [](void*) { return true; }, [](void*) {});
  sync->DisableProcessing();
  sync->ClearAllCallBacks();
  ASSERT_EQ(0U, result.entries);
  ASSERT_EQ(0U, result.reusable_bytes);
  std::unique_ptr<MemTableRep::Iterator> data(rep_->GetDataIterator());
  size_t count = 0;
  for (data->SeekToFirst(); data->Valid(); data->Next()) ++count;
  ASSERT_EQ(257U, count);
}

TEST_F(DeltaCuRepTest, NativePayloadReclaimWaitsForSequencePublication) {
  const auto path = test::PerThreadDBPath("cu_payload_unpublished");
  Options options;
  options.create_if_missing = true;
  options.memtable_factory = std::make_shared<DeltaCuMemTableFactory>();
  options.enable_delta_local_lifecycle = true;
  options.disable_auto_compactions = true;
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  auto* impl = static_cast_with_check<DBImpl>(raw);
  impl->StopDeltaReclamation();
  auto* cfd =
      static_cast<ColumnFamilyHandleImpl*>(db->DefaultColumnFamily())->cfd();
  const std::string payload(200, 'v');
  WriteBatch values, deletes;
  for (unsigned row = 0; row < 256; ++row) {
    ASSERT_OK(values.Put(CuKey(33, row), payload));
    ASSERT_OK(deletes.Delete(CuKey(33, row)));
  }
  ASSERT_OK(db->Write(WriteOptions(), &values));
  auto* sync = SyncPoint::GetInstance();
  size_t callbacks = 0;
  sync->SetCallBack("DBImpl::WriteImpl:BeforePublishSequence", [&](void*) {
    ++callbacks;
    impl->ReclaimDeltaPayload(cfd->GetID());
    ASSERT_EQ(512U, cfd->mem()->num_entries());
    const auto* snapshot = db->GetSnapshot();
    ReadOptions read;
    read.snapshot = snapshot;
    std::string actual;
    const auto status = db->Get(read, CuKey(33, 32), &actual);
    db->ReleaseSnapshot(snapshot);
    ASSERT_OK(status);
    ASSERT_EQ(payload, actual);
  });
  sync->EnableProcessing();
  const auto status = db->Write(WriteOptions(), &deletes);
  sync->DisableProcessing();
  sync->ClearAllCallBacks();
  ASSERT_OK(status);
  ASSERT_EQ(1U, callbacks);
  impl->ReclaimDeltaPayload(cfd->GetID());
  ASSERT_EQ(260U, cfd->mem()->num_entries());
  std::string actual;
  ASSERT_TRUE(db->Get(ReadOptions(), CuKey(33, 32), &actual).IsNotFound());
  db.reset();
  ASSERT_OK(DestroyDB(path, options));
}

TEST_F(DeltaCuRepTest, SplitDataAndConsumptionShareSnapshotsAndRecovery) {
  const auto path = test::PerThreadDBPath("cu_lifecycle_split_recovery");
  const auto checkpoint_path = path + "_checkpoint";
  const auto export_path = path + "_export";
  Options options;
  options.create_if_missing = true;
  options.memtable_factory = std::make_shared<DeltaCuMemTableFactory>();
  options.enable_delta_local_lifecycle = true;
  options.disable_auto_compactions = true;
  options.compression = kNoCompression;
  options.target_file_size_base = 64U << 10;
  options.flush_verify_memtable_count = true;
  options.user_key_has_db_rel_meta = true;
  ASSERT_OK(DestroyDB(path, options));
  ASSERT_OK(DestroyDB(checkpoint_path, options));
  ASSERT_OK(DestroyDB(export_path, options));
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  const std::string payload(1024, 'x');
  for (unsigned cu = 1; cu <= 4; ++cu)
    for (unsigned row = 0; row < 128; ++row)
      ASSERT_OK(db->Put(WriteOptions(), CuKey(cu, row), payload));
  ASSERT_OK(db->Flush(FlushOptions()));
  const Snapshot* snapshot = db->GetSnapshot();
  for (unsigned cu = 1; cu <= 4; ++cu) {
    for (unsigned row = 0; row < 64; ++row)
      ASSERT_OK(db->Delete(WriteOptions(), CuKey(cu, row)));
    // DATA and consume in this generation have interleaved sequence ranges;
    // checking files in flush/epoch order cannot answer all these keys.
    ASSERT_OK(db->Put(WriteOptions(), CuKey(cu, 1), "late"));
    for (unsigned row = 128; row < 256; ++row)
      ASSERT_OK(db->Put(WriteOptions(), CuKey(cu, row), payload));
  }
  ASSERT_OK(db->Flush(FlushOptions()));
  auto* impl = static_cast<DBImpl*>(db->GetRootDB());
  auto* cfd = static_cast<ColumnFamilyHandleImpl*>(db->DefaultColumnFamily())->cfd();
  unsigned data_files = 0, consume_files = 0;
  for (const auto* file : cfd->current()->storage_info()->LevelFiles(0)) {
    data_files += file->delta_role == DeltaFileRole::kData;
    consume_files += file->delta_role == DeltaFileRole::kConsume;
    ASSERT_EQ(1U, file->db_rel_metas.size());
    ASSERT_EQ(1U, file->db_rel_metas[0].db_oid);
    ASSERT_EQ(2U, file->db_rel_metas[0].rel_node);
  }
  ASSERT_GT(data_files, 2U);
  ASSERT_GT(consume_files, 0U);
  ASSERT_EQ(3, cfd->current()->storage_info()->l0_delay_trigger_count());
  auto verify = [&](const ReadOptions& read, bool old) {
    std::vector<std::string> storage;
    for (unsigned cu = 1; cu <= 4; ++cu)
      for (unsigned row : {0U, 1U, 63U, 64U, 127U, 128U, 255U})
        storage.push_back(CuKey(cu, row));
    std::vector<Slice> keys;
    for (const auto& key : storage) keys.emplace_back(key);
    std::vector<PinnableSlice> values(keys.size());
    std::vector<Status> statuses(keys.size());
    db->MultiGet(read, db->DefaultColumnFamily(), keys.size(), keys.data(),
                 values.data(), statuses.data());
    for (size_t n = 0; n < keys.size(); ++n) {
      const unsigned row = uint8_t(storage[n][19]);
      const bool present = old ? row < 128 : row >= 64 || row == 1;
      std::string point;
      const auto status = db->Get(read, keys[n], &point);
      ASSERT_EQ(statuses[n].code(), status.code());
      if (present) {
        ASSERT_OK(status);
        const auto expected = !old && row == 1 ? "late" : payload;
        ASSERT_EQ(expected, point);
        ASSERT_EQ(expected, values[n].ToString());
      } else {
        ASSERT_TRUE(status.IsNotFound());
      }
    }
  };
  ReadOptions old;
  old.snapshot = snapshot;
  verify(old, true);
  verify(ReadOptions(), false);
  ReadOptions cached;
  cached.read_tier = kBlockCacheTier;
  verify(cached, false);
  ASSERT_OK(impl->ReclaimDeltaFiles(cfd->GetID(), true));
  verify(old, true);
  db->ReleaseSnapshot(snapshot);
  std::unique_ptr<Checkpoint> checkpoint;
  Checkpoint* raw_checkpoint = nullptr;
  ASSERT_OK(Checkpoint::Create(db.get(), &raw_checkpoint));
  checkpoint.reset(raw_checkpoint);
  ASSERT_OK(checkpoint->CreateCheckpoint(checkpoint_path));
  ExportImportFilesMetaData* raw_export = nullptr;
  ASSERT_OK(checkpoint->ExportColumnFamily(db->DefaultColumnFamily(), export_path,
                                         &raw_export));
  std::unique_ptr<ExportImportFilesMetaData> exported(raw_export);
  Options imported_options = options;
  imported_options.enable_delta_local_lifecycle = false;
  ColumnFamilyHandle* imported = nullptr;
  ASSERT_OK(db->CreateColumnFamilyWithImport(imported_options, "imported",
      ImportColumnFamilyOptions(), *exported, &imported));
  std::string imported_value;
  ASSERT_TRUE(db->Get(ReadOptions(), imported, CuKey(1, 0), &imported_value).IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), imported, CuKey(1, 1), &imported_value));
  ASSERT_EQ("late", imported_value);
  ASSERT_OK(db->Get(ReadOptions(), imported, CuKey(1, 64), &imported_value));
  ASSERT_EQ(payload, imported_value);
  ASSERT_TRUE(static_cast<ColumnFamilyHandleImpl*>(imported)->cfd()->current()
                  ->storage_info()->HasDeltaConsumeFiles());
  ASSERT_OK(db->DropColumnFamily(imported));
  ASSERT_OK(db->DestroyColumnFamilyHandle(imported));
  checkpoint.reset();
  ASSERT_OK(db->VerifyChecksum());
  db.reset();
  // WAL replay and MANIFEST recovery must not depend on the acceleration
  // toggle used to write the files.
  options.enable_delta_local_lifecycle = false;
  options.memtable_factory = std::make_shared<SkipListFactory>();
  ASSERT_OK(DB::Open(options, path, &raw));
  db.reset(raw);
  verify(ReadOptions(), false);
  // Explicit maintenance while acceleration is disabled must retain the
  // overlay role and encoding even after switching mutable representation.
  impl = static_cast<DBImpl*>(db->GetRootDB());
  cfd = static_cast<ColumnFamilyHandleImpl*>(db->DefaultColumnFamily())->cfd();
  std::vector<std::string> consume_inputs;
  for (auto* file : cfd->current()->storage_info()->LevelFiles(0))
    if (file->delta_role == DeltaFileRole::kConsume)
      consume_inputs.push_back(MakeTableFileName(path, file->fd.GetNumber()));
  ASSERT_FALSE(consume_inputs.empty());
  ASSERT_OK(db->CompactFiles(CompactionOptions(), db->DefaultColumnFamily(),
                             consume_inputs, 0));
  ASSERT_TRUE(cfd->current()->storage_info()->HasDeltaConsumeFiles());
  verify(ReadOptions(), false);
  db.reset();
  ASSERT_OK(RepairDB(checkpoint_path, options));
  ASSERT_OK(DB::Open(options, checkpoint_path, &raw));
  db.reset(raw);
  verify(ReadOptions(), false);
  db.reset();
  ASSERT_OK(DestroyDB(checkpoint_path, options));
  ASSERT_OK(DestroyDB(export_path, options));
  ASSERT_OK(DestroyDB(path, options));
}

TEST_F(DeltaCuRepTest, WholeFileRetirementAvoidsRewritingSurvivingCu) {
  const auto path = test::PerThreadDBPath("cu_lifecycle_file_retirement");
  Options options;
  options.create_if_missing = true;
  options.enable_delta_local_lifecycle = true;
  options.memtable_factory = std::make_shared<DeltaCuMemTableFactory>();
  options.disable_auto_compactions = true;
  options.compression = kNoCompression;
  options.target_file_size_base = 64U << 10;
  options.flush_verify_memtable_count = true;
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  const std::string value(1024, 'v');
  for (unsigned cu : {1U, 2U})
    for (unsigned row = 0; row < 256; ++row)
      ASSERT_OK(db->Put(WriteOptions(), CuKey(cu, row), value));
  ASSERT_OK(db->Flush(FlushOptions()));
  auto* impl = static_cast<DBImpl*>(db->GetRootDB());
  auto* cfd = static_cast<ColumnFamilyHandleImpl*>(db->DefaultColumnFamily())->cfd();
  std::set<uint64_t> surviving;
  for (const auto* file : cfd->current()->storage_info()->LevelFiles(0))
    if (file->smallest.user_key().compare(CuKey(2, 0)) >= 0)
      surviving.insert(file->fd.GetNumber());
  ASSERT_FALSE(surviving.empty());
  for (unsigned row = 0; row < 256; ++row)
    ASSERT_OK(db->Delete(WriteOptions(), CuKey(1, row)));
#ifndef NDEBUG
  std::atomic<unsigned> directory_proofs{0};
  auto* sync = SyncPoint::GetInstance();
  sync->SetCallBack("DBImpl::ReclaimDeltaFiles:DirectoryProof",
                    [&](void*) { ++directory_proofs; });
  sync->EnableProcessing();
#endif
  ASSERT_OK(db->Flush(FlushOptions()));
  ASSERT_OK(impl->ReclaimDeltaFiles(cfd->GetID(), true));
#ifndef NDEBUG
  sync->DisableProcessing();
  sync->ClearAllCallBacks();
  ASSERT_GT(directory_proofs.load(), 0U);
#endif
  std::set<uint64_t> remaining;
  for (const auto* file : cfd->current()->storage_info()->LevelFiles(0)) {
    ASSERT_EQ(DeltaFileRole::kData, file->delta_role);
    remaining.insert(file->fd.GetNumber());
  }
  ASSERT_EQ(surviving, remaining);
  std::string actual;
  ASSERT_TRUE(db->Get(ReadOptions(), CuKey(1, 0), &actual).IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), CuKey(2, 0), &actual));
  ASSERT_EQ(value, actual);
  db.reset();
  ASSERT_OK(DB::Open(options, path, &raw));
  db.reset(raw);
  ASSERT_TRUE(db->Get(ReadOptions(), CuKey(1, 255), &actual).IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), CuKey(2, 255), &actual));
  ASSERT_EQ(value, actual);
  db.reset();
  ASSERT_OK(DestroyDB(path, options));
}

TEST_F(DeltaCuRepTest, InstalledConsumeSchedulesWholeFileRetirement) {
  const auto path = test::PerThreadDBPath("delta_retirement_after_flush");
  DBOptions options;
  options.create_if_missing = true;
  options.create_missing_column_families = true;
  options.allow_2pc = true;
  options.enable_sst_tiering = false;
  options.write_wal_to_xlog = options.write_manifest_to_xlog = false;
  ColumnFamilyOptions delta;
  delta.enable_delta_local_lifecycle = true;
  delta.memtable_factory = std::make_shared<DeltaCuMemTableFactory>();
  delta.level0_file_num_compaction_trigger = 100;
  const std::vector<ColumnFamilyDescriptor> families{
      {kDefaultColumnFamilyName, ColumnFamilyOptions()}, {"delta", delta}};
  std::atomic<uint64_t> oldest{100};
  TransactionDBOptions txn_options;
  txn_options.write_policy = GAUSSDB;
  txn_options.get_oldest_xid_callback = [&] { return oldest.load(); };
  txn_options.get_dws_csn_callback = [](uint64_t) { return 0; };
  txn_options.interrupt_callback = [] { return false; };
  txn_options.rollback_deletion_type_callback =
      [](TransactionDB*, ColumnFamilyHandle*, const Slice&) { return false; };
  TransactionDB* raw = nullptr;
  std::vector<ColumnFamilyHandle*> handles;
  const Options destroy_options(options, ColumnFamilyOptions());
  ASSERT_OK(DestroyDB(path, destroy_options, families));
  ASSERT_OK(TransactionDB::Open(options, txn_options, path, families, &handles,
                                &raw));
  std::unique_ptr<TransactionDB> db(raw);
  std::unique_ptr<ColumnFamilyHandle> base_handle(handles[0]);
  std::unique_ptr<ColumnFamilyHandle> handle(handles[1]);
  auto* impl = static_cast<DBImpl*>(db->GetRootDB());
  impl->StopDeltaReclamation();

  WriteOptions write;
  write.protection_bytes_per_key = 8;
  auto begin = [&] { return std::unique_ptr<Transaction>(db->BeginTransaction(write)); };
  auto txn = begin();
  ASSERT_OK(txn->SetName("100"));
  txn->DisableIndexing();
  for (unsigned row = 0; row < 256; ++row) {
    ASSERT_OK(txn->Put(handle.get(), CuKey(1, row), "old"));
  }
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ASSERT_OK(txn->Prepare());
  ASSERT_OK(txn->CommitWithCsn(500));
  txn.reset();
  oldest.store(101);
  ASSERT_OK(db->Flush(FlushOptions(), handle.get()));
  ColumnFamilyMetaData before;
  db->GetColumnFamilyMetaData(handle.get(), &before);
  ASSERT_EQ(1U, before.file_count);

  txn = begin();
  ASSERT_OK(txn->SetName("101"));
  txn->DisableIndexing();
  const std::string cu = CuKey(1, 0).substr(0, 16);
  const std::string next_cu = CuKey(2, 0).substr(0, 16);
  const Slice lower(cu), upper(next_cu);
  ReadOptions read;
  read.xmin = 101;
  read.iterate_lower_bound = &lower;
  read.iterate_upper_bound = &upper;
  read.prefix_same_as_start = read.auto_prefix_mode = true;
  {
    std::unique_ptr<AllVersionsIterator> scan(
        db->GetAllVersionsForDelta(read, handle.get()));
    txn->RegisterAllversionIterator(scan.get());
    scan->SeekToFirst();
    ASSERT_TRUE(scan->Valid());
    ASSERT_EQ(CuKey(1, 0), scan->Entry().key.ToString());
  }
  ASSERT_OK(impl->ReclaimDeltaFiles(handle->GetID()));
  db->GetColumnFamilyMetaData(handle.get(), &before);
  ASSERT_EQ(1U, before.file_count);

  for (unsigned row = 0; row < 256; ++row) {
    ASSERT_OK(txn->Delete(handle.get(), CuKey(1, row)));
  }
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ASSERT_OK(txn->Prepare());
  ASSERT_OK(txn->CommitWithCsn(501));
  txn.reset();
  oldest.store(102);
  std::atomic<unsigned> preview_candidates{0};
  auto* sync = SyncPoint::GetInstance();
  sync->SetCallBack("DBImpl::ReclaimDeltaFiles:PreviewedCandidate",
                    [&](void*) { ++preview_candidates; });
  sync->EnableProcessing();
  ASSERT_OK(db->Flush(FlushOptions(), handle.get()));
  ASSERT_OK(impl->TEST_WaitForBackgroundWork());
  sync->DisableProcessing();
  sync->ClearAllCallBacks();
  ASSERT_EQ(1U, preview_candidates.load());
  ColumnFamilyMetaData after;
  db->GetColumnFamilyMetaData(handle.get(), &after);
  ASSERT_EQ(0U, after.file_count);
  handle.reset();
  base_handle.reset();
  db.reset();
  ASSERT_OK(DestroyDB(path, destroy_options, families));
}

TEST_F(DeltaCuRepTest, RetirementDirectoryKeepsSnapshotsAndNewVersions) {
  const auto path = test::PerThreadDBPath("delta_retirement_directory_versions");
  Options options;
  options.create_if_missing = true;
  options.enable_delta_local_lifecycle = true;
  options.memtable_factory = std::make_shared<DeltaCuMemTableFactory>();
  options.disable_auto_compactions = true;
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  auto* impl = static_cast<DBImpl*>(db->GetRootDB());
  impl->StopDeltaReclamation();
  const auto first = CuKey(1, 0);
  const auto reinserted = CuKey(1, 4);
  const auto other_event = CuKey(1, 4, 2);
  ASSERT_OK(db->Put(WriteOptions(), first, "old first"));
  ASSERT_OK(db->Put(WriteOptions(), reinserted, "old version"));
  ASSERT_OK(db->Flush(FlushOptions()));
  ReadOptions old;
  old.snapshot = db->GetSnapshot();
  ASSERT_OK(db->Delete(WriteOptions(), first));
  ASSERT_OK(db->Delete(WriteOptions(), reinserted));
  ASSERT_OK(db->Flush(FlushOptions()));
  ASSERT_OK(db->Put(WriteOptions(), reinserted, "new version"));
  ASSERT_OK(db->Put(WriteOptions(), other_event, "other event"));
  ASSERT_OK(db->Flush(FlushOptions()));
  ASSERT_OK(impl->ReclaimDeltaFiles(db->DefaultColumnFamily()->GetID(), true));
  std::string value;
  ASSERT_OK(db->Get(old, first, &value));
  ASSERT_EQ("old first", value);
  ASSERT_OK(db->Get(old, reinserted, &value));
  ASSERT_EQ("old version", value);
  db->ReleaseSnapshot(old.snapshot);
  ASSERT_OK(impl->ReclaimDeltaFiles(db->DefaultColumnFamily()->GetID(), true));
  db.reset();
  ASSERT_OK(DB::Open(options, path, &raw));
  db.reset(raw);
  ASSERT_TRUE(db->Get(ReadOptions(), first, &value).IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), reinserted, &value));
  ASSERT_EQ("new version", value);
  ASSERT_OK(db->Get(ReadOptions(), other_event, &value));
  ASSERT_EQ("other event", value);
  db.reset();
  ASSERT_OK(DestroyDB(path, options));
}

TEST_F(DeltaCuRepTest, GaussdbCopyGroupingUsesDefaultWriteGroupLimit) {
  for (const unsigned rows : {1600U, 2200U}) {
    const bool fits_one_group = rows == 1600;
    const auto path = test::PerThreadDBPath("delta_copy_group");
    DBOptions options;
    options.create_if_missing = options.create_missing_column_families = true;
    options.allow_2pc = true;
    options.enable_sst_tiering = false;
    options.write_wal_to_xlog = options.write_manifest_to_xlog = false;
    ColumnFamilyOptions delta;
    delta.enable_delta_local_lifecycle = true;
    delta.memtable_factory = std::make_shared<DeltaCuMemTableFactory>();
    const std::vector<ColumnFamilyDescriptor> families{
        {kDefaultColumnFamilyName, ColumnFamilyOptions()}, {"delta", delta}};
    TransactionDBOptions txn_options;
    txn_options.write_policy = GAUSSDB;
    txn_options.get_oldest_xid_callback = [] { return 100; };
    txn_options.get_dws_csn_callback = [](uint64_t) { return 0; };
    txn_options.interrupt_callback = [] { return false; };
    txn_options.rollback_deletion_type_callback =
        [](TransactionDB*, ColumnFamilyHandle*, const Slice&) { return false; };
    const Options destroy_options(options, ColumnFamilyOptions());
    ASSERT_OK(DestroyDB(path, destroy_options, families));
    TransactionDB* raw = nullptr;
    std::vector<ColumnFamilyHandle*> handles;
    ASSERT_OK(TransactionDB::Open(options, txn_options, path, families, &handles,
                                  &raw));
    std::unique_ptr<TransactionDB> db(raw);
    std::unique_ptr<ColumnFamilyHandle> base_handle(handles[0]);
    std::unique_ptr<ColumnFamilyHandle> handle(handles[1]);
    auto* impl = static_cast<DBImpl*>(db->GetRootDB());
    impl->StopDeltaReclamation();

    WriteOptions write;
    write.protection_bytes_per_key = 8;
    const std::string value(256, 'v');
    std::array<std::unique_ptr<Transaction>, 2> txns;
    for (size_t i = 0; i < txns.size(); ++i) {
      txns[i].reset(db->BeginTransaction(write));
      ASSERT_OK(txns[i]->SetName(std::to_string(100 + i)));
      txns[i]->DisableIndexing();
      for (unsigned row = 0; row < rows; ++row) {
        ASSERT_OK(txns[i]->Put(handle.get(), CuKey(i + 1, row), value));
      }
    }
    std::mutex mu;
    std::condition_variable ready;
    size_t linked = 0;
    std::atomic<size_t> largest_group{0};
    std::atomic<size_t> decoded_copy_batches{0};
    std::atomic<size_t> parallel_followers{0};
    auto* sync = SyncPoint::GetInstance();
    sync->SetCallBack("WriteBatch::InsertDeltaCopyRecords",
                      [&](void*) { ++decoded_copy_batches; });
    sync->SetCallBack("WriteThread::JoinBatchGroup:Wait", [&](void* arg) {
      auto* writer = static_cast<WriteThread::Writer*>(arg);
      if (!writer->delta_copy_records) return;
      std::unique_lock<std::mutex> lock(mu);
      ++linked;
      ready.notify_all();
      if (writer->state == WriteThread::STATE_GROUP_LEADER) {
        EXPECT_TRUE(ready.wait_for(lock, std::chrono::seconds(10),
                                   [&] { return linked == txns.size(); }));
      }
    });
    sync->SetCallBack("WriteThread::JoinBatchGroup:DoneWaiting", [&](void* arg) {
      auto* writer = static_cast<WriteThread::Writer*>(arg);
      if (writer->delta_copy_records &&
          writer->state == WriteThread::STATE_PARALLEL_MEMTABLE_WRITER) {
        ++parallel_followers;
      }
    });
    sync->SetCallBack("WriteThread::ExitAsBatchGroupLeader:Start", [&](void* arg) {
      auto* group = static_cast<WriteThread::WriteGroup*>(arg);
      if (group->leader->delta_copy_records) {
        largest_group.store(std::max(largest_group.load(), group->size));
      }
    });
    sync->EnableProcessing();
    std::thread first([&] { EXPECT_OK(txns[0]->FlushWriteBufferToDB()); });
    std::thread second([&] { EXPECT_OK(txns[1]->FlushWriteBufferToDB()); });
    first.join();
    second.join();
    sync->DisableProcessing();
    sync->ClearAllCallBacks();
    ASSERT_EQ(txns.size(), linked);
    ASSERT_EQ(txns.size(), decoded_copy_batches.load());
    ASSERT_EQ(fits_one_group ? 2U : 1U, largest_group.load());
    ASSERT_EQ(fits_one_group ? 1U : 0U, parallel_followers.load());
    for (size_t i = 0; i < txns.size(); ++i) {
      ASSERT_OK(txns[i]->Prepare());
      ASSERT_OK(txns[i]->CommitWithCsn(500 + i));
      txns[i].reset();
    }
    ASSERT_OK(db->Flush(FlushOptions(), handle.get()));
    std::unique_ptr<Transaction> reader(db->BeginTransaction(write));
    ReadOptions read;
    read.xmin = 100;
    read.snapshot_csn = 502;
    for (unsigned i = 1; i <= txns.size(); ++i) {
      for (unsigned row : {0U, 255U, 256U, 1023U, rows - 1}) {
        std::string actual;
        ASSERT_OK(reader->Get(read, handle.get(), CuKey(i, row), &actual));
        ASSERT_EQ(value, actual);
      }
    }
    reader.reset();
    handle.reset();
    base_handle.reset();
    db.reset();
    ASSERT_OK(DestroyDB(path, destroy_options, families));
  }
}

TEST_F(DeltaCuRepTest, PartialPageRetirementInstallsVersionExtentMask) {
  const auto path = test::PerThreadDBPath("cu_lifecycle_extent_mask");
  Options options;
  options.create_if_missing = true;
  options.enable_delta_local_lifecycle = true;
  options.memtable_factory = std::make_shared<DeltaCuMemTableFactory>();
  options.disable_auto_compactions = true;
  options.compression = kNoCompression;
  options.target_file_size_base = 1U << 20;
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  const std::string value(128, 'e');
  for (unsigned cu = 7; cu < 12; ++cu)
    for (unsigned row = 0; row < 512; ++row)
      ASSERT_OK(db->Put(WriteOptions(), CuKey(cu, row), value));
  ASSERT_OK(db->Flush(FlushOptions()));
  for (unsigned cu = 7; cu < 11; ++cu)
    for (unsigned row = 0; row < 512; ++row)
      ASSERT_OK(db->Delete(WriteOptions(), CuKey(cu, row)));
  ASSERT_OK(db->Flush(FlushOptions()));
  auto* impl = static_cast<DBImpl*>(db->GetRootDB());
  auto* cfd = static_cast<ColumnFamilyHandleImpl*>(db->DefaultColumnFamily())->cfd();
  ASSERT_OK(impl->ReclaimDeltaFiles(cfd->GetID(), true));
  bool saw_extent = false;
  for (const auto* file : cfd->current()->storage_info()->LevelFiles(0)) {
    if (file->delta_retired_extents) {
      saw_extent = true;
      ASSERT_GT(file->delta_retired_extents->count(), 0U);
      ASSERT_LE(file->delta_retired_extents->retired_bytes,
                file->fd.GetFileSize());
    }
  }
  ASSERT_TRUE(saw_extent);
  for (unsigned row = 0; row < 480; ++row) {
    ASSERT_OK(db->Delete(WriteOptions(), CuKey(11, row)));
  }
  ASSERT_OK(db->Flush(FlushOptions()));
  ASSERT_OK(impl->ReclaimDeltaFiles(cfd->GetID(), true));
  bool saw_accumulated_extent = false;
  for (const auto* file : cfd->current()->storage_info()->LevelFiles(0)) {
    if (file->delta_role != DeltaFileRole::kData ||
        !file->delta_retired_extents) {
      continue;
    }
    const auto& extents = *file->delta_retired_extents;
    ASSERT_NE(nullptr, extents.Find(CuKey(7, 0)));
    ASSERT_NE(nullptr, extents.Find(CuKey(11, 0)));
    ASSERT_EQ(nullptr, extents.Find(CuKey(11, 511)));
    saw_accumulated_extent = true;
  }
  ASSERT_TRUE(saw_accumulated_extent);
  std::string actual;
  ASSERT_TRUE(db->Get(ReadOptions(), CuKey(7, 0), &actual).IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), CuKey(11, 511), &actual));
  ASSERT_EQ(value, actual);
  db.reset();
  ASSERT_OK(DB::Open(options, path, &raw));
  db.reset(raw);
  ASSERT_TRUE(db->Get(ReadOptions(), CuKey(10, 511), &actual).IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), CuKey(11, 511), &actual));
  ASSERT_EQ(value, actual);
  db.reset();
  ASSERT_OK(DestroyDB(path, options));
}
}  // namespace
}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
