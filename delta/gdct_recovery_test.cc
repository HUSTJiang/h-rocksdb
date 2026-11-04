// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).

#include <algorithm>
#include <cstdint>
#include <string>
#include <thread>
#include <vector>

#include "db/column_family.h"
#include "db/db_test_util.h"
#include "db/memtable.h"
#include "delta/gdct_delete_memtable.h"
#include "port/stack_trace.h"
#include "rocksdb/cache.h"
#include "rocksdb/slice_transform.h"
#include "rocksdb/table_properties.h"
#include "rocksdb/write_batch.h"
#include "rocksdb/write_buffer_manager.h"

namespace ROCKSDB_NAMESPACE {
namespace {

std::string RecoveryDeltaKey(uint32_t offset, uint64_t eventseq = 1,
                             uint32_t dbid = 1, uint32_t relid = 2) {
  std::string key;
  const auto append = [&key](uint64_t value, unsigned bytes) {
    for (unsigned i = bytes; i > 0; --i) {
      key.push_back(static_cast<char>(value >> (8 * (i - 1))));
    }
  };
  append(dbid, 4);
  append(relid, 4);
  append(3, 8);
  append(offset, 4);
  append(eventseq, 8);
  return key;
}

// This fork's compaction path requires an explicit commit-state provider even
// for a plain DB. All writes here are native committed sequence-number writes.
class NativeSequenceSnapshotChecker : public SnapshotChecker {
 public:
  SnapshotCheckerResult CheckInSnapshot(
      SequenceNumber sequence, SequenceNumber snapshot) const override {
    return sequence <= snapshot ? SnapshotCheckerResult::kInSnapshot
                                : SnapshotCheckerResult::kNotInSnapshot;
  }

  KeyState GetKeyState(SequenceNumber sequence,
                       SequenceNumber snapshot) const override {
    return sequence <= snapshot ? KeyState::kCommittedAndInJobSnapshot
                                : KeyState::kCommitted;
  }
};

class GDCTRecoveryTest : public DBTestBase {
 public:
  GDCTRecoveryTest() : DBTestBase("/gdct_recovery_test", true) {}

 protected:
  Options RecoveryOptions() const {
    Options options = CurrentOptions();
    options.write_wal_to_xlog = false;
    options.merge_operator.reset();
    options.disable_auto_compactions = true;
    options.write_buffer_size = 8 * 1024 * 1024;
    options.avoid_flush_during_shutdown = true;
    options.avoid_flush_during_recovery = true;
    return options;
  }

  uint64_t CompressedDeleteCount() const {
    return static_cast<ColumnFamilyHandleImpl*>(handles_[1])
        ->cfd()
        ->mem()
        ->GetGDCTDeleteCount();
  }

  uint64_t PersistentDeleteCount() const {
    return static_cast<ColumnFamilyHandleImpl*>(handles_[1])
        ->cfd()
        ->GetPersistentGDCTDeletes()
        ->NumEntries();
  }

  void ExpectNoDeltaSstTombstones() {
    TablePropertiesCollection properties;
    ASSERT_OK(db_->GetPropertiesOfAllTables(handles_[1], &properties));
    for (const auto& entry : properties) {
      SCOPED_TRACE(entry.first);
      EXPECT_EQ(entry.second->num_deletions, 0U);
    }
  }

  void OpenDelta(const Options& options) {
    DestroyAndReopen(options);
    CreateAndReopenWithCF({"delta"}, options);
    dbfull()->SetSnapshotChecker(new NativeSequenceSnapshotChecker());
  }

  void ReopenDelta(const Options& options) {
    ReopenWithColumnFamilies({kDefaultColumnFamilyName, "delta"}, options);
    dbfull()->SetSnapshotChecker(new NativeSequenceSnapshotChecker());
  }
};

TEST_F(GDCTRecoveryTest, WalOnlyReopenReconstructsExactDeletes) {
  const Options options = RecoveryOptions();
  OpenDelta(options);
  const std::string deleted = RecoveryDeltaKey(1);
  const std::string rewritten = RecoveryDeltaKey(2);
  const std::string other_event = RecoveryDeltaKey(1, 2);
  const std::string other_table = RecoveryDeltaKey(1, 1, 1, 9);
  const std::string other_db = RecoveryDeltaKey(1, 1, 9);
  const std::vector<std::string> keys = {deleted, rewritten, other_event,
                                         other_table, other_db};
  for (const auto& key : keys) {
    ASSERT_OK(Put(1, key, "old"));
  }
  ASSERT_OK(Put(0, deleted, "default-cf"));
  ASSERT_OK(Flush(1));
  ASSERT_EQ(NumTableFilesAtLevel(0, 1), 1);
  const Snapshot* before = db_->GetSnapshot();
  WriteBatch batch;
  ASSERT_OK(batch.Delete(handles_[1], deleted));
  ASSERT_OK(batch.Delete(handles_[1], rewritten));
  ASSERT_OK(batch.Put(handles_[1], rewritten, "new"));
  WriteOptions write_options;
  write_options.sync = true;
  ASSERT_OK(db_->Write(write_options, &batch));
  ASSERT_EQ(CompressedDeleteCount(), 2U);
  EXPECT_EQ(Get(1, deleted), "NOT_FOUND");
  EXPECT_EQ(Get(1, rewritten), "new");
  EXPECT_EQ(Get(1, deleted, before), "old");
  EXPECT_EQ(Get(1, rewritten, before), "old");
  for (const auto& key : {other_event, other_table, other_db}) {
    SCOPED_TRACE(Slice(key).ToString(true));
    EXPECT_EQ(Get(1, key), "old");
  }
  db_->ReleaseSnapshot(before);

  // No checkpoint or flush records the deletes: replay must reconstruct them
  // from the unchanged native WAL, and recovery keeps them in the memtable.
  ReopenDelta(options);
  ASSERT_EQ(NumTableFilesAtLevel(0, 1), 1);
  ASSERT_EQ(CompressedDeleteCount(), 2U);
  EXPECT_EQ(Get(1, deleted), "NOT_FOUND");
  EXPECT_EQ(Get(1, rewritten), "new");
  for (const auto& key : {other_event, other_table, other_db}) {
    SCOPED_TRACE(Slice(key).ToString(true));
    EXPECT_EQ(Get(1, key), "old");
  }
  EXPECT_EQ(Get(0, deleted), "default-cf");

  ASSERT_OK(Flush(1));
  ASSERT_EQ(CompressedDeleteCount(), 0U);
  ReopenDelta(options);
  EXPECT_EQ(CompressedDeleteCount(), 0U);
  EXPECT_EQ(Get(1, deleted), "NOT_FOUND");
  EXPECT_EQ(Get(1, rewritten), "new");
  EXPECT_EQ(Get(1, other_event), "old");
}

TEST_F(GDCTRecoveryTest, CompactionMatchesNativeSnapshotStripes) {
  for (bool snapshot_between : {false, true}) {
    SCOPED_TRACE(snapshot_between);
    OpenDelta(RecoveryOptions());
    ASSERT_OK(Put(0, "snapshot-anchor", "anchor"));
    const auto key = RecoveryDeltaKey(1);
    const Snapshot* snapshot = snapshot_between ? nullptr : db_->GetSnapshot();
    ASSERT_OK(Put(1, key, "old"));
    ASSERT_OK(Flush(1));
    if (snapshot_between) snapshot = db_->GetSnapshot();
    ASSERT_OK(Delete(1, key));
    ASSERT_OK(Put(1, RecoveryDeltaKey(2), "survivor"));
    ASSERT_OK(Flush(1));
    CompactRangeOptions compact;
    compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
    ASSERT_OK(db_->CompactRange(compact, handles_[1], nullptr, nullptr));
    EXPECT_EQ(Get(1, key), "NOT_FOUND");
    EXPECT_EQ(Get(1, key, snapshot), snapshot_between ? "old" : "NOT_FOUND");
    TablePropertiesCollection properties;
    ASSERT_OK(db_->GetPropertiesOfAllTables(handles_[1], &properties));
    uint64_t entries = 0;
    for (const auto& item : properties) entries += item.second->num_entries;
    EXPECT_EQ(entries, snapshot_between ? 2U : 1U);
    db_->ReleaseSnapshot(snapshot);
    ASSERT_OK(db_->CompactRange(compact, handles_[1], nullptr, nullptr));
    EXPECT_EQ(Get(1, key), "NOT_FOUND");
  }
}

TEST_F(GDCTRecoveryTest, ConcurrentDeletesKeepSnapshotsThroughFlushCompaction) {
  const Options options = RecoveryOptions();
  OpenDelta(options);
  constexpr uint32_t kThreads = 4;
  constexpr uint32_t kKeysPerThread = 16;
  constexpr uint32_t kCount = kThreads * kKeysPerThread;
  for (uint32_t offset = 0; offset < kCount; ++offset) {
    ASSERT_OK(Put(1, RecoveryDeltaKey(offset), "old"));
  }
  ASSERT_OK(Flush(1));
  const Snapshot* before = db_->GetSnapshot();
  std::vector<Status> statuses(kThreads);
  std::vector<std::thread> writers;
  for (uint32_t thread = 0; thread < kThreads; ++thread) {
    writers.emplace_back([&, thread]() {
      for (uint32_t i = 0; i < kKeysPerThread; ++i) {
        const uint32_t offset = thread * kKeysPerThread + i;
        const std::string key = RecoveryDeltaKey(offset);
        statuses[thread] = db_->Delete(WriteOptions(), handles_[1], key);
        if (!statuses[thread].ok()) {
          return;
        }
        if (offset % 2 == 0) {
          statuses[thread] = db_->Put(WriteOptions(), handles_[1], key, "new");
          if (!statuses[thread].ok()) {
            return;
          }
        }
      }
    });
  }
  for (auto& writer : writers) {
    writer.join();
  }
  for (const auto& status : statuses) {
    ASSERT_OK(status);
  }
  ASSERT_EQ(CompressedDeleteCount(), kCount);
  const Snapshot* after_rewrite = db_->GetSnapshot();
  ASSERT_OK(Delete(1, RecoveryDeltaKey(0)));
  ASSERT_OK(db_->FlushWAL(true));
  ASSERT_OK(Flush(1));
  ASSERT_OK(
      db_->CompactRange(CompactRangeOptions(), handles_[1], nullptr, nullptr));
  for (uint32_t offset = 0; offset < kCount; ++offset) {
    const std::string key = RecoveryDeltaKey(offset);
    EXPECT_EQ(Get(1, key, before), "old");
    EXPECT_EQ(Get(1, key, after_rewrite),
              offset % 2 == 0 ? "new" : "NOT_FOUND");
    EXPECT_EQ(Get(1, key),
              offset != 0 && offset % 2 == 0 ? "new" : "NOT_FOUND");
  }
  db_->ReleaseSnapshot(before);
  db_->ReleaseSnapshot(after_rewrite);
  ASSERT_OK(
      db_->CompactRange(CompactRangeOptions(), handles_[1], nullptr, nullptr));
  ReopenDelta(options);
  for (uint32_t offset = 0; offset < kCount; ++offset) {
    EXPECT_EQ(Get(1, RecoveryDeltaKey(offset)),
              offset != 0 && offset % 2 == 0 ? "new" : "NOT_FOUND");
  }
}

TEST_F(GDCTRecoveryTest,
       LogicalDeletesPersistWithoutDataSstTombstonesAndKeepSnapshots) {
  const Options options = RecoveryOptions();
  OpenDelta(options);
  const std::string deleted = RecoveryDeltaKey(1);
  const std::string rewritten = RecoveryDeltaKey(2);
  const std::string other_event = RecoveryDeltaKey(1, 2);
  const std::string other_table = RecoveryDeltaKey(1, 1, 1, 9);
  const std::string other_db = RecoveryDeltaKey(1, 1, 9);
  const std::vector<std::string> keys = {
      deleted, rewritten, other_event, other_table, other_db};
  for (const auto& key : keys) ASSERT_OK(Put(1, key, "old"));
  ASSERT_OK(Flush(1));
  ASSERT_EQ(NumTableFilesAtLevel(0, 1), 1);
  const Snapshot* before = db_->GetSnapshot();
  WriteBatch deletes;
  ASSERT_OK(deletes.Delete(handles_[1], deleted));
  ASSERT_OK(deletes.Delete(handles_[1], rewritten));
  ASSERT_OK(db_->Write(WriteOptions(), &deletes));
  ASSERT_EQ(CompressedDeleteCount(), 2U);
  ASSERT_OK(Flush(1));
  ASSERT_EQ(CompressedDeleteCount(), 0U);
  ASSERT_EQ(PersistentDeleteCount(), 2U);
  // A delete-only flush persists GDCT metadata and must not manufacture a
  // second data SST containing the intercepted point tombstones.
  EXPECT_EQ(NumTableFilesAtLevel(0, 1), 1);
  ExpectNoDeltaSstTombstones();
  const Snapshot* after_delete = db_->GetSnapshot();

  ASSERT_OK(Put(1, rewritten, "new"));
  ASSERT_OK(Flush(1));
  for (int phase = 0; phase < 2; ++phase) {
    SCOPED_TRACE(phase);
    if (phase == 1) {
      CompactRangeOptions compact_options;
      compact_options.bottommost_level_compaction =
          BottommostLevelCompaction::kForce;
      ASSERT_OK(db_->CompactRange(compact_options, handles_[1], nullptr,
                                  nullptr));
    }
    ExpectNoDeltaSstTombstones();
    EXPECT_EQ(Get(1, deleted), "NOT_FOUND");
    EXPECT_EQ(Get(1, rewritten), "new");
    EXPECT_EQ(Get(1, deleted, before), "old");
    EXPECT_EQ(Get(1, rewritten, before), "old");
    EXPECT_EQ(Get(1, deleted, after_delete), "NOT_FOUND");
    EXPECT_EQ(Get(1, rewritten, after_delete), "NOT_FOUND");
    for (const auto& key : {other_event, other_table, other_db}) {
      EXPECT_EQ(Get(1, key), "old");
    }
    const std::vector<Slice> slices(keys.begin(), keys.end());
    const std::vector<ColumnFamilyHandle*> families(keys.size(), handles_[1]);
    std::vector<std::string> values;
    const auto statuses =
        db_->MultiGet(ReadOptions(), families, slices, &values);
    ASSERT_EQ(statuses.size(), keys.size());
    EXPECT_TRUE(statuses[0].IsNotFound());
    for (size_t i = 1; i < keys.size(); ++i) {
      ASSERT_OK(statuses[i]);
      EXPECT_EQ(values[i], i == 1 ? "new" : "old");
    }
    std::vector<std::string> expected(keys.begin() + 1, keys.end());
    std::sort(expected.begin(), expected.end());
    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions(), handles_[1]));
    std::vector<std::string> forward;
    for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
      forward.push_back(iter->key().ToString());
    }
    ASSERT_OK(iter->status());
    EXPECT_EQ(forward, expected);
    std::vector<std::string> reverse;
    for (iter->SeekToLast(); iter->Valid(); iter->Prev()) {
      reverse.push_back(iter->key().ToString());
    }
    ASSERT_OK(iter->status());
    std::reverse(expected.begin(), expected.end());
    EXPECT_EQ(reverse, expected);
  }
  db_->ReleaseSnapshot(before);
  db_->ReleaseSnapshot(after_delete);

  // The write optimization is optional; persisted deletion semantics are not.
  Options disabled = options;
  disabled.delta_options.enable_gdct_delete_fast_path = false;
  disabled.delta_options.enable_gdct = false;
  ReopenDelta(disabled);
  ASSERT_EQ(CompressedDeleteCount(), 0U);
  ASSERT_GT(PersistentDeleteCount(), 0U);
  ExpectNoDeltaSstTombstones();
  EXPECT_EQ(Get(1, deleted), "NOT_FOUND");
  EXPECT_EQ(Get(1, rewritten), "new");
  for (const auto& key : {other_event, other_table, other_db}) {
    EXPECT_EQ(Get(1, key), "old");
  }
  ASSERT_OK(Put(1, deleted, "after-reopen"));
  ASSERT_OK(Flush(1));
  ReopenDelta(disabled);
  EXPECT_EQ(Get(1, deleted), "after-reopen");
  ExpectNoDeltaSstTombstones();
}

TEST_F(GDCTRecoveryTest, ExistingLogicalDeletesSurviveEnablingMemtableProtection) {
  Options options = RecoveryOptions();
  OpenDelta(options);
  const auto key = RecoveryDeltaKey(1);
  ASSERT_OK(Put(1, key, "old"));
  ASSERT_OK(Flush(1));
  ASSERT_OK(Delete(1, key));
  ASSERT_EQ(CompressedDeleteCount(), 1U);

  ASSERT_OK(db_->SetOptions(handles_[1],
                           {{"memtable_protection_bytes_per_key", "8"}}));
  ASSERT_OK(Flush(1));
  ASSERT_EQ(PersistentDeleteCount(), 1U);
  EXPECT_EQ(Get(1, key), "NOT_FOUND");
  ExpectNoDeltaSstTombstones();

  options.memtable_protection_bytes_per_key = 8;
  ReopenDelta(options);
  EXPECT_EQ(Get(1, key), "NOT_FOUND");
  ASSERT_EQ(PersistentDeleteCount(), 1U);
  ASSERT_OK(Put(1, key, "rewrite"));
  ASSERT_OK(Flush(1));
  EXPECT_EQ(Get(1, key), "rewrite");
  ASSERT_OK(Delete(1, key));
  EXPECT_EQ(CompressedDeleteCount(), 0U);
  EXPECT_EQ(Get(1, key), "NOT_FOUND");
  ASSERT_OK(Flush(1));
  ReopenDelta(options);
  EXPECT_EQ(Get(1, key), "NOT_FOUND");
}

TEST_F(GDCTRecoveryTest, DeleteOnlyDatabasePersistsWithoutAnyDataSst) {
  const Options options = RecoveryOptions();
  OpenDelta(options);
  WriteBatch deletes;
  for (uint32_t offset = 0; offset < 1024; ++offset) {
    ASSERT_OK(deletes.Delete(handles_[1], RecoveryDeltaKey(offset)));
  }
  ASSERT_OK(db_->Write(WriteOptions(), &deletes));
  const SequenceNumber last_delete_seq = db_->GetLatestSequenceNumber();
  ASSERT_OK(Flush(1));
  EXPECT_EQ(NumTableFilesAtLevel(0, 1), 0);
  ASSERT_EQ(CompressedDeleteCount(), 0U);
  ASSERT_EQ(PersistentDeleteCount(), 1024U);
  auto* cfd = static_cast<ColumnFamilyHandleImpl*>(handles_[1])->cfd();
  SequenceNumber latest_seq = kMaxSequenceNumber;
  bool found_record = false;
  bool is_blob = false;
  const Status latest_status = dbfull()->GetLatestSequenceForKey(
      cfd->GetSuperVersion(), RecoveryDeltaKey(1023), true, 0, &latest_seq,
      nullptr, &found_record, &is_blob);
  ASSERT_TRUE(latest_status.ok() || latest_status.IsNotFound())
      << latest_status.ToString();
  EXPECT_TRUE(found_record);
  EXPECT_EQ(latest_seq, last_delete_seq);
  EXPECT_FALSE(is_blob);
  ReopenDelta(options);
  EXPECT_EQ(NumTableFilesAtLevel(0, 1), 0);
  ASSERT_EQ(PersistentDeleteCount(), 1024U);
  EXPECT_EQ(Get(1, RecoveryDeltaKey(0)), "NOT_FOUND");
  EXPECT_EQ(Get(1, RecoveryDeltaKey(1023)), "NOT_FOUND");
  // A later insertion must win even when every previous sequence belongs
  // solely to persistent GDCT metadata rather than a data SST.
  ASSERT_OK(Put(1, RecoveryDeltaKey(0), "new"));
  EXPECT_EQ(Get(1, RecoveryDeltaKey(0)), "new");
  ASSERT_OK(Flush(1));
  ReopenDelta(options);
  EXPECT_EQ(Get(1, RecoveryDeltaKey(0)), "new");
  EXPECT_EQ(Get(1, RecoveryDeltaKey(1023)), "NOT_FOUND");
  ExpectNoDeltaSstTombstones();
}

TEST_F(GDCTRecoveryTest, RowCacheAndMixedMultiGetRespectPersistentDeletes) {
  Options options = RecoveryOptions();
  options.row_cache = NewLRUCache(1024 * 1024);
  OpenDelta(options);
  const std::string untouched = RecoveryDeltaKey(1);
  const std::string deleted = RecoveryDeltaKey(2);
  const std::string rewritten = RecoveryDeltaKey(3);
  for (const auto& key : {untouched, deleted, rewritten}) {
    ASSERT_OK(Put(1, key, "old"));
  }
  ASSERT_OK(Flush(1));
  // Seed the row cache before the persistent overlay exists.
  for (const auto& key : {untouched, deleted, rewritten}) {
    EXPECT_EQ(Get(1, key), "old");
  }
  ASSERT_OK(Delete(1, deleted));
  ASSERT_OK(Delete(1, rewritten));
  ASSERT_OK(Flush(1));
  EXPECT_EQ(Get(1, deleted), "NOT_FOUND");
  EXPECT_EQ(Get(1, rewritten), "NOT_FOUND");
  ASSERT_OK(Put(1, rewritten, "new"));
  ASSERT_OK(Flush(1));
  const std::vector<Slice> keys = {untouched, deleted, rewritten};
  const std::vector<ColumnFamilyHandle*> families(keys.size(), handles_[1]);
  for (int round = 0; round < 3; ++round) {
    SCOPED_TRACE(round);
    // The first key has no logical deletion. Every MultiGet context still
    // needs its own sequence to compare its SST value with a GDCT record.
    std::vector<std::string> values;
    const auto statuses =
        db_->MultiGet(ReadOptions(), families, keys, &values);
    ASSERT_EQ(statuses.size(), 3U);
    ASSERT_OK(statuses[0]);
    EXPECT_EQ(values[0], "old");
    EXPECT_TRUE(statuses[1].IsNotFound());
    ASSERT_OK(statuses[2]);
    EXPECT_EQ(values[2], "new");
    EXPECT_EQ(Get(1, untouched), "old");
    EXPECT_EQ(Get(1, deleted), "NOT_FOUND");
    EXPECT_EQ(Get(1, rewritten), "new");
  }
  ExpectNoDeltaSstTombstones();
}

TEST_F(GDCTRecoveryTest, ManifestRotationRetainsAllLogicalDeleteGenerations) {
  Options options = RecoveryOptions();
  options.max_manifest_file_size = 1;
  OpenDelta(options);
  for (uint32_t offset = 0; offset < 3; ++offset) {
    ASSERT_OK(Put(1, RecoveryDeltaKey(offset), "old"));
  }
  ASSERT_OK(Flush(1));
  uint64_t manifest = dbfull()->TEST_Current_Manifest_FileNo();
  for (uint32_t offset = 0; offset < 3; ++offset) {
    ASSERT_OK(Delete(1, RecoveryDeltaKey(offset)));
    ASSERT_OK(Flush(1));
    EXPECT_EQ(PersistentDeleteCount(), offset + 1U);
    EXPECT_GT(dbfull()->TEST_Current_Manifest_FileNo(), manifest);
    manifest = dbfull()->TEST_Current_Manifest_FileNo();
  }
  // A later edit in another CF forces WriteSnapshot to serialize all existing
  // GDCT generations, independent of the edit that originally installed them.
  ASSERT_OK(Put(0, "force-manifest-snapshot", "value"));
  ASSERT_OK(Flush(0));
  EXPECT_GT(dbfull()->TEST_Current_Manifest_FileNo(), manifest);
  ReopenDelta(options);
  ASSERT_EQ(PersistentDeleteCount(), 3U);
  ASSERT_EQ(CompressedDeleteCount(), 0U);
  for (uint32_t offset = 0; offset < 3; ++offset) {
    EXPECT_EQ(Get(1, RecoveryDeltaKey(offset)), "NOT_FOUND");
  }
  EXPECT_EQ(Get(0, "force-manifest-snapshot"), "value");
  ExpectNoDeltaSstTombstones();
}

TEST_F(GDCTRecoveryTest, RecoveryFlushPersistsLogicalDeletesWithoutDataSst) {
  Options options = RecoveryOptions();
  OpenDelta(options);
  const std::string deleted = RecoveryDeltaKey(1);
  const std::string survivor = RecoveryDeltaKey(2);
  ASSERT_OK(Put(1, deleted, "old"));
  ASSERT_OK(Put(1, survivor, "keep"));
  ASSERT_OK(Flush(1));
  ASSERT_EQ(NumTableFilesAtLevel(0, 1), 1);
  ASSERT_OK(Delete(1, deleted));
  ASSERT_OK(db_->FlushWAL(true));
  ASSERT_EQ(CompressedDeleteCount(), 1U);
  ASSERT_EQ(PersistentDeleteCount(), 0U);
  options.avoid_flush_during_recovery = false;
  ReopenDelta(options);
  EXPECT_EQ(CompressedDeleteCount(), 0U);
  ASSERT_EQ(PersistentDeleteCount(), 1U);
  EXPECT_EQ(NumTableFilesAtLevel(0, 1), 1);
  EXPECT_EQ(Get(1, deleted), "NOT_FOUND");
  EXPECT_EQ(Get(1, survivor), "keep");
  ExpectNoDeltaSstTombstones();
  ReopenDelta(options);
  EXPECT_EQ(Get(1, deleted), "NOT_FOUND");
  EXPECT_EQ(Get(1, survivor), "keep");
  EXPECT_EQ(PersistentDeleteCount(), 1U);
  ExpectNoDeltaSstTombstones();
}

TEST_F(GDCTRecoveryTest,
       MergeOperatorFallbackKeepsNativeDeleteAndWalSemantics) {
  Options options = RecoveryOptions();
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  OpenDelta(options);
  const std::string key = RecoveryDeltaKey(7);
  ASSERT_OK(Put(1, key, "old"));
  ASSERT_OK(Flush(1));
  const Snapshot* before = db_->GetSnapshot();
  ASSERT_OK(Delete(1, key));
  ASSERT_EQ(CompressedDeleteCount(), 0U);
  ASSERT_OK(Merge(1, key, "new"));
  EXPECT_EQ(Get(1, key), "new");
  EXPECT_EQ(Get(1, key, before), "old");
  db_->ReleaseSnapshot(before);
  ASSERT_OK(db_->FlushWAL(true));
  ReopenDelta(options);
  EXPECT_EQ(CompressedDeleteCount(), 0U);
  EXPECT_EQ(Get(1, key), "new");
  ASSERT_OK(Flush(1));
  ReopenDelta(options);
  EXPECT_EQ(Get(1, key), "new");
}

TEST_F(GDCTRecoveryTest, LegacyBarrierWalIsRejectedEvenWithGdctDisabled) {
  Options options = RecoveryOptions();
  options.delta_options.enable_gdct = false;
  options.paranoid_checks = false;
  options.wal_recovery_mode = WALRecoveryMode::kSkipAnyCorruptedRecords;
  for (const std::string magic : {"GDCTBARR1", "GDCTBARR2"}) {
    SCOPED_TRACE(magic);
    OpenDelta(options);
    WriteBatch batch;
    ASSERT_OK(batch.PutLogData(magic));
    ASSERT_OK(batch.Put(handles_[1], RecoveryDeltaKey(1), "unrecoverable"));
    WriteOptions write_options;
    write_options.sync = true;
    const Status write_status = db_->Write(write_options, &batch);
    ASSERT_TRUE(write_status.IsNotSupported()) << write_status.ToString();

    // The WAL was persisted before memtable application rejected the legacy
    // metadata. Recovery must reject it too, even under permissive options.
    const Status reopen_status = TryReopenWithColumnFamilies(
        {kDefaultColumnFamilyName, "delta"}, options);
    ASSERT_TRUE(reopen_status.IsNotSupported()) << reopen_status.ToString();
  }
}

TEST_F(GDCTRecoveryTest, TailingNextObservesDeletesWrittenAfterSeek) {
  const Options options = RecoveryOptions();
  for (bool first_key_in_sst : {false, true}) {
    SCOPED_TRACE(first_key_in_sst);
    OpenDelta(options);
    const std::string first = RecoveryDeltaKey(1);
    const std::string deleted = RecoveryDeltaKey(2);
    const std::string last = RecoveryDeltaKey(3);
    ASSERT_OK(Put(1, first, "first"));
    if (first_key_in_sst) {
      ASSERT_OK(Flush(1));
    }
    ASSERT_OK(Put(1, deleted, "deleted"));
    ASSERT_OK(Put(1, last, "last"));
    ReadOptions read_options;
    read_options.tailing = true;
    std::unique_ptr<Iterator> iter(db_->NewIterator(read_options, handles_[1]));
    iter->Seek(first);
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key().ToString(), first);
    ASSERT_OK(Delete(1, deleted));
    ASSERT_EQ(CompressedDeleteCount(), 1U);
    // Tailing iterators must pick up new point deletions during Next, including
    // when the current entry came from an SST rather than the mutable memtable.
    iter->Next();
    ASSERT_TRUE(iter->Valid());
    EXPECT_EQ(iter->key().ToString(), last);
    EXPECT_EQ(iter->value().ToString(), "last");
    iter->Next();
    EXPECT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());
  }
}

TEST_F(GDCTRecoveryTest, ExistingIteratorsKeepVisibilityAcrossLogicalOnlyFlush) {
  OpenDelta(RecoveryOptions());
  const std::string first = RecoveryDeltaKey(1);
  const std::string deleted = RecoveryDeltaKey(2);
  const std::string last = RecoveryDeltaKey(3);
  for (const auto& key : {first, deleted, last}) {
    ASSERT_OK(Put(1, key, "old"));
  }
  ASSERT_OK(Flush(1));
  ReadOptions tailing_options;
  tailing_options.tailing = true;
  std::unique_ptr<Iterator> tailing(
      db_->NewIterator(tailing_options, handles_[1]));
  std::unique_ptr<Iterator> snapshot(
      db_->NewIterator(ReadOptions(), handles_[1]));
  tailing->Seek(first);
  snapshot->Seek(first);
  ASSERT_TRUE(tailing->Valid());
  ASSERT_TRUE(snapshot->Valid());
  ASSERT_OK(Delete(1, deleted));
  ASSERT_OK(Flush(1));
  ASSERT_EQ(PersistentDeleteCount(), 1U);
  ExpectNoDeltaSstTombstones();
  // Both iterators existed before GDCT publication. The tailing reader sees
  // the new deletion; the ordinary reader retains its original read sequence.
  tailing->Next();
  ASSERT_TRUE(tailing->Valid()) << tailing->status().ToString();
  EXPECT_EQ(tailing->key().ToString(), last);
  snapshot->Next();
  ASSERT_TRUE(snapshot->Valid()) << snapshot->status().ToString();
  EXPECT_EQ(snapshot->key().ToString(), deleted);
  tailing->Seek(deleted);
  ASSERT_TRUE(tailing->Valid()) << tailing->status().ToString();
  EXPECT_EQ(tailing->key().ToString(), last);
  snapshot->Seek(deleted);
  ASSERT_TRUE(snapshot->Valid()) << snapshot->status().ToString();
  EXPECT_EQ(snapshot->key().ToString(), deleted);
}

TEST_F(GDCTRecoveryTest, CompressedOnlyMemtablePopulatesBloomFilters) {
  // Exercise prefix-only, whole-key-only, and combined filtering. Each active
  // memtable contains only compressed deletes; all old values are in an SST.
  for (int filter_mode = 0; filter_mode < 3; ++filter_mode) {
    SCOPED_TRACE(filter_mode);
    Options options = RecoveryOptions();
    options.memtable_prefix_bloom_size_ratio = 0.01;
    options.memtable_whole_key_filtering = filter_mode != 0;
    if (filter_mode != 1) {
      options.prefix_extractor.reset(NewFixedPrefixTransform(16));
    } else {
      options.prefix_extractor.reset();
    }
    OpenDelta(options);
    const std::string first = RecoveryDeltaKey(1);
    const std::string second = RecoveryDeltaKey(2);
    const std::string survivor = RecoveryDeltaKey(3);
    for (const auto& key : {first, second, survivor}) {
      ASSERT_OK(Put(1, key, "old"));
    }
    ASSERT_OK(Flush(1));
    const Snapshot* before = db_->GetSnapshot();
    ASSERT_OK(Delete(1, first));
    ASSERT_OK(Delete(1, second));
    ASSERT_EQ(CompressedDeleteCount(), 2U);
    ASSERT_EQ(static_cast<ColumnFamilyHandleImpl*>(handles_[1])
                  ->cfd()
                  ->mem()
                  ->num_entries(),
              2U);

    EXPECT_EQ(Get(1, first), "NOT_FOUND");
    EXPECT_EQ(Get(1, second), "NOT_FOUND");
    EXPECT_EQ(Get(1, survivor), "old");
    EXPECT_EQ(Get(1, first, before), "old");
    EXPECT_EQ(Get(1, second, before), "old");
    const std::vector<Slice> keys = {first, second, survivor};
    const std::vector<ColumnFamilyHandle*> families(keys.size(), handles_[1]);
    std::vector<std::string> values;
    auto statuses = db_->MultiGet(ReadOptions(), families, keys, &values);
    ASSERT_EQ(statuses.size(), keys.size());
    EXPECT_TRUE(statuses[0].IsNotFound());
    EXPECT_TRUE(statuses[1].IsNotFound());
    ASSERT_OK(statuses[2]);
    EXPECT_EQ(values[2], "old");
    ReadOptions historical;
    historical.snapshot = before;
    statuses = db_->MultiGet(historical, families, keys, &values);
    for (size_t i = 0; i < keys.size(); ++i) {
      ASSERT_OK(statuses[i]);
      EXPECT_EQ(values[i], "old");
    }

    std::unique_ptr<Iterator> iter(
        db_->NewIterator(ReadOptions(), handles_[1]));
    iter->Seek(first);
    ASSERT_TRUE(iter->Valid());
    EXPECT_EQ(iter->key().ToString(), survivor);
    iter->Next();
    EXPECT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());
    iter->SeekForPrev(survivor);
    ASSERT_TRUE(iter->Valid());
    EXPECT_EQ(iter->key().ToString(), survivor);
    iter->Prev();
    EXPECT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());
    iter.reset();
    db_->ReleaseSnapshot(before);
  }
}

TEST_F(GDCTRecoveryTest, PrefixCursorIgnoresDeletesInOtherCuids) {
  Options options = RecoveryOptions();
  options.prefix_extractor.reset(NewCappedPrefixTransform(16));
  OpenDelta(options);
  for (uint32_t offset : {1U, 2U, 3U, 4U}) {
    ASSERT_OK(Put(1, RecoveryDeltaKey(offset), "old"));
  }
  auto other_cu = RecoveryDeltaKey(1);
  ++other_cu[15];
  ASSERT_OK(Put(1, other_cu, "other"));
  ReadOptions read;
  read.tailing = true;
  read.prefix_same_as_start = true;
  std::unique_ptr<Iterator> iter(db_->NewIterator(read, handles_[1]));
  iter->Seek(RecoveryDeltaKey(1).substr(0, 16));
  ASSERT_TRUE(iter->Valid());
  int reseeks = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "GDCTLiveMemTableIterator::RefreshPosition:Reseek",
      [&](void*) { ++reseeks; });
  SyncPoint::GetInstance()->EnableProcessing();
  EXPECT_OK(Delete(1, other_cu));
  iter->Next();
  EXPECT_EQ(reseeks, 0);
  EXPECT_TRUE(iter->Valid());
  if (iter->Valid()) {
    EXPECT_EQ(iter->key().ToString(), RecoveryDeltaKey(2));
  }
  EXPECT_OK(Delete(1, RecoveryDeltaKey(3)));
  if (iter->Valid()) iter->Next();
  EXPECT_GT(reseeks, 0);
  EXPECT_TRUE(iter->Valid());
  if (iter->Valid()) {
    EXPECT_EQ(iter->key().ToString(), RecoveryDeltaKey(4));
  }
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

TEST_F(GDCTRecoveryTest, CompressedDeleteMemoryIsChargedAndReleasedByWbm) {
  Options options = RecoveryOptions();
  options.write_buffer_manager =
      std::make_shared<WriteBufferManager>(64U * 1024U * 1024U);
  OpenDelta(options);
  auto* mem = static_cast<ColumnFamilyHandleImpl*>(handles_[1])->cfd()->mem();
  const size_t empty_storage_bytes = mem->GetGDCTDeleteMemoryUsage();
  ASSERT_GT(empty_storage_bytes, 0U);
  auto& manager = *options.write_buffer_manager;
  const size_t before = manager.memory_usage();
  const size_t active_before = manager.mutable_memtable_memory_usage();
  ASSERT_GE(before, empty_storage_bytes);

  WriteBatch deletes;
  constexpr uint32_t kCount = 4096;
  for (uint32_t offset = 0; offset < kCount; ++offset) {
    ASSERT_OK(deletes.Delete(handles_[1], RecoveryDeltaKey(offset)));
  }
  ASSERT_OK(db_->Write(WriteOptions(), &deletes));
  ASSERT_EQ(CompressedDeleteCount(), kCount);
  const size_t stored_bytes = mem->GetGDCTDeleteMemoryUsage();
  ASSERT_GT(stored_bytes, empty_storage_bytes);
  const size_t growth = stored_bytes - empty_storage_bytes;
  EXPECT_GE(manager.memory_usage(), before + growth);
  EXPECT_GE(manager.mutable_memtable_memory_usage(), active_before + growth);
  EXPECT_GE(mem->MemoryAllocatedBytes(), stored_bytes);

  const size_t active_peak = manager.mutable_memtable_memory_usage();
  ASSERT_OK(Flush(1));
  EXPECT_EQ(CompressedDeleteCount(), 0U);
  // Making the old table immutable must remove its compressed storage from
  // the active budget, even if a referenced old SuperVersion retains it.
  EXPECT_LT(manager.mutable_memtable_memory_usage(), active_peak);
  Close();
  EXPECT_EQ(manager.memory_usage(), 0U);
  EXPECT_EQ(manager.mutable_memtable_memory_usage(), 0U);
}

TEST_F(GDCTRecoveryTest, MemtableRangeStatsIncludeCompressedAndNativeEntries) {
  OpenDelta(RecoveryOptions());
  for (uint32_t offset = 0; offset < 10; ++offset) {
    ASSERT_OK(Delete(1, RecoveryDeltaKey(offset)));
  }
  ASSERT_EQ(CompressedDeleteCount(), 10U);
  const std::string first = RecoveryDeltaKey(0);
  const std::string middle = RecoveryDeltaKey(3);
  const std::string partial_limit = RecoveryDeltaKey(7);
  const std::string limit = RecoveryDeltaKey(20);
  uint64_t count = 0;
  uint64_t bytes = 0;
  db_->GetApproximateMemTableStats(handles_[1], Range(first, limit), &count,
                                   &bytes);
  EXPECT_EQ(count, 10U);
  // These are logical encoded entry bytes, distinct from the compressed
  // allocator usage exposed by rocksdb.gdct-delete-stats.
  EXPECT_EQ(bytes, 10U * 38U);
  db_->GetApproximateMemTableStats(handles_[1], Range(middle, partial_limit),
                                   &count, &bytes);
  EXPECT_EQ(count, 4U);
  EXPECT_EQ(bytes, 4U * 38U);

  const Snapshot* before_rewrite = db_->GetSnapshot();
  ASSERT_OK(Put(1, RecoveryDeltaKey(4), "new"));
  ASSERT_OK(Put(1, RecoveryDeltaKey(11), "new"));
  EXPECT_EQ(Get(1, RecoveryDeltaKey(4), before_rewrite), "NOT_FOUND");
  EXPECT_EQ(Get(1, RecoveryDeltaKey(4)), "new");
  auto* mem = static_cast<ColumnFamilyHandleImpl*>(handles_[1])->cfd()->mem();
  EXPECT_EQ(mem->num_entries(), 12U);
  db_->GetApproximateMemTableStats(handles_[1], Range(first, limit), &count,
                                   &bytes);
  // Native skip-list counts are approximate; require both representations to
  // contribute without allowing the estimate to exceed the total entry count.
  EXPECT_GT(count, 10U);
  EXPECT_LE(count, 12U);
  EXPECT_GT(bytes, 10U * 38U);
  db_->ReleaseSnapshot(before_rewrite);
}

}  // namespace
}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
