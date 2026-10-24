#include <cstdint>

#include "delta/global_delete_count_table.h"
#include "port/stack_trace.h"
#include "test_util/testharness.h"

namespace ROCKSDB_NAMESPACE {
namespace {

GDCTKey MakeGDCTKey(uint64_t cuid) {
  GDCTKey key;
  key.cuid = cuid;
  return key;
}

TEST(GlobalDeleteCountTableTest, StateMachineUsesStrictReadVisibility) {
  GlobalDeleteCountTable table(/*num_shards=*/4);
  EXPECT_FALSE(table.HasCommittedBarriers());
  const GDCTKey key = MakeGDCTKey(3);

  EXPECT_FALSE(table.ShouldHideForRead(key, /*row_csn=*/5,
                                       /*reader_snap_csn=*/100));
  EXPECT_FALSE(table.IsTracked(key));

  table.ApplyFlushChange(key, GDCTFileRef{101});
  EXPECT_FALSE(table.HasCommittedBarriers());
  EXPECT_TRUE(table.IsTracked(key));
  EXPECT_EQ(table.GetRefCount(key), 1);
  EXPECT_FALSE(table.ShouldHideForRead(key, /*row_csn=*/5,
                                       /*reader_snap_csn=*/100));

  ASSERT_TRUE(table.GetAllCommittedBarriers().empty());
  ASSERT_TRUE(table.PublishCommittedRecord(key, /*scan_min_csn=*/15,
                                           /*publish_csn=*/20,
                                           /*publish_lsn=*/10));
  const auto records = table.GetAllCommittedBarriers();
  EXPECT_TRUE(table.HasCommittedBarriers());
  ASSERT_EQ(records.size(), 1U);
  EXPECT_EQ(records[0].key.cuid, key.cuid);
  EXPECT_EQ(records[0].scan_min_csn, 15U);
  EXPECT_EQ(records[0].publish_csn, 20U);
  EXPECT_EQ(records[0].publish_lsn, 10U);

  EXPECT_FALSE(table.ShouldHideForRead(key, /*row_csn=*/5,
                                       /*reader_snap_csn=*/20));
  EXPECT_TRUE(table.ShouldHideForRead(key, /*row_csn=*/5,
                                      /*reader_snap_csn=*/21));
  EXPECT_FALSE(table.ShouldHideForRead(key, /*row_csn=*/15,
                                       /*reader_snap_csn=*/21));
  ASSERT_TRUE(table.EraseCommittedBarrier(key, 15, 20, 10));
  EXPECT_FALSE(table.HasCommittedBarriers());
  ASSERT_TRUE(table.PublishCommittedRecord(key, 15, 20, 10));
  table.Clear();
  EXPECT_FALSE(table.HasCommittedBarriers());
}

TEST(GlobalDeleteCountTableTest, CompactionDropUsesPublishLsnAndScanMinCsn) {
  GlobalDeleteCountTable table(/*num_shards=*/4);
  const GDCTKey key = MakeGDCTKey(30);

  EXPECT_FALSE(table.ShouldDropDuringCompaction(
      key, /*row_csn=*/40, /*oldest_sequence_number=*/UINT64_MAX));

  ASSERT_TRUE(table.PublishCommittedRecord(key, /*scan_min_csn=*/50,
                                           /*publish_csn=*/80,
                                           /*publish_lsn=*/100));
  EXPECT_FALSE(table.ShouldDropDuringCompaction(
      key, /*row_csn=*/40, /*oldest_sequence_number=*/100));
  EXPECT_TRUE(table.ShouldDropDuringCompaction(
      key, /*row_csn=*/40, /*oldest_sequence_number=*/101));
  EXPECT_FALSE(table.ShouldDropDuringCompaction(
      key, /*row_csn=*/51, /*oldest_sequence_number=*/101));
}

TEST(GlobalDeleteCountTableTest, FileRefsAreDeduplicatedAndKeepLowestMinSeq) {
  GlobalDeleteCountTable table(/*num_shards=*/4);
  const GDCTKey key = MakeGDCTKey(9);

  table.ApplyFlushChange(key, GDCTFileRef{/*file_id=*/1, /*min_seq=*/200});
  table.ApplyFlushChange(key, GDCTFileRef{/*file_id=*/1, /*min_seq=*/80});
  table.ApplyFlushChange(key, GDCTFileRef{/*file_id=*/2, /*min_seq=*/300});
  EXPECT_TRUE(table.IsTracked(key));
  EXPECT_EQ(table.GetRefCount(key), 2);

  ASSERT_TRUE(table.PublishCommittedRecord(key, /*scan_min_csn=*/50,
                                           /*publish_csn=*/60,
                                           /*publish_lsn=*/100));
  EXPECT_TRUE(table.GetObsoleteBarrierRecords(/*min_unflushed_seq=*/200)
                  .empty());

  table.UntrackFiles(key, {1});
  EXPECT_TRUE(table.IsTracked(key));
  EXPECT_EQ(table.GetRefCount(key), 1);
  ASSERT_EQ(table.GetObsoleteBarrierRecords(/*min_unflushed_seq=*/200).size(),
            1U);

  table.UntrackFiles(key, {2});
  EXPECT_EQ(table.GetRefCount(key), 0);
  EXPECT_TRUE(table.IsTracked(key));

  const auto erased = table.PruneObsoleteRecords(/*min_unflushed_seq=*/200);
  ASSERT_EQ(erased.size(), 1U);
  EXPECT_FALSE(table.IsTracked(key));
}

TEST(GlobalDeleteCountTableTest, NoBarrierLeavesTrackedFileVisible) {
  GlobalDeleteCountTable table(/*num_shards=*/4);
  const GDCTKey key = MakeGDCTKey(6);

  table.ApplyFlushChange(key, GDCTFileRef{44});
  EXPECT_TRUE(table.IsTracked(key));
  EXPECT_EQ(table.GetRefCount(key), 1);
  EXPECT_TRUE(table.GetAllCommittedBarriers().empty());
  EXPECT_FALSE(table.ShouldHideForRead(key, /*row_csn=*/5,
                                       /*reader_snap_csn=*/100));

  table.UntrackFiles(key, {44});
  EXPECT_FALSE(table.IsTracked(key));
}

TEST(GlobalDeleteCountTableTest, ReadVisibilityUsesStrictCsnBoundaries) {
  GlobalDeleteCountTable table(4);
  const GDCTKey key = MakeGDCTKey(100);
  ASSERT_TRUE(table.PublishCommittedRecord(key, 30, 40, 50));

  EXPECT_FALSE(table.ShouldHideForRead(key, /*row_csn=*/35,
                                       /*reader_snap_csn=*/100));
  EXPECT_TRUE(table.ShouldHideForRead(key, /*row_csn=*/29,
                                      /*reader_snap_csn=*/100));
  EXPECT_FALSE(table.ShouldHideForRead(key, /*row_csn=*/5,
                                       /*reader_snap_csn=*/40));
  EXPECT_TRUE(table.ShouldHideForRead(key, /*row_csn=*/5,
                                      /*reader_snap_csn=*/41));
  EXPECT_FALSE(table.ShouldHideForRead(key, /*row_csn=*/30,
                                       /*reader_snap_csn=*/100));
}

TEST(GlobalDeleteCountTableTest, PublishLsnDoesNotAffectReadVisibility) {
  GlobalDeleteCountTable table(4);
  const GDCTKey key = MakeGDCTKey(103);
  ASSERT_TRUE(table.PublishCommittedRecord(key, 50, 30, 1));

  EXPECT_TRUE(table.ShouldHideForRead(key, 10, 100));
  EXPECT_FALSE(table.ShouldHideForRead(key, 50, 100));
}

TEST(GlobalDeleteCountTableTest,
     MultipleBarriersPreserveReaderSpecificVisibility) {
  GlobalDeleteCountTable table(4);
  const GDCTKey key = MakeGDCTKey(200);
  ASSERT_TRUE(table.PublishCommittedRecord(key, 50, 60, 100));
  ASSERT_TRUE(table.PublishCommittedRecord(key, 400, 450, 500));

  EXPECT_TRUE(table.ShouldHideForRead(key, 40, 200));
  EXPECT_FALSE(table.ShouldHideForRead(key, 100, 200));
  EXPECT_TRUE(table.ShouldHideForRead(key, 40, 500));
  EXPECT_TRUE(table.ShouldHideForRead(key, 100, 500));
  EXPECT_FALSE(table.ShouldHideForRead(key, 400, 500));

  GDCTReadBarrierSummary at_publish = table.GetReadBarrierSummary(key, 60);
  EXPECT_FALSE(at_publish.MayHide());
  GDCTReadBarrierSummary older_reader = table.GetReadBarrierSummary(key, 200);
  EXPECT_EQ(older_reader.hide_before_csn, 50U);
  EXPECT_TRUE(older_reader.ShouldHide(40));
  EXPECT_FALSE(older_reader.ShouldHide(50));
  GDCTReadBarrierSummary newer_reader = table.GetReadBarrierSummary(key, 500);
  EXPECT_EQ(newer_reader.hide_before_csn, 400U);
  EXPECT_TRUE(newer_reader.ShouldHide(100));
  EXPECT_FALSE(newer_reader.ShouldHide(400));
}

TEST(GlobalDeleteCountTableTest, PruningWaitsForMemtableFence) {
  GlobalDeleteCountTable table(4);
  const GDCTKey key = MakeGDCTKey(203);
  ASSERT_TRUE(table.PublishCommittedRecord(key, 100, 50, 100));

  EXPECT_TRUE(table.PruneObsoleteRecords(/*min_unflushed_seq=*/90).empty());
  EXPECT_EQ(table.GetAllCommittedBarriers().size(), 1U);
  ASSERT_EQ(table.PruneObsoleteRecords(/*min_unflushed_seq=*/101).size(), 1U);
  EXPECT_TRUE(table.GetAllCommittedBarriers().empty());
}

TEST(GlobalDeleteCountTableTest, FileRefsBlockOnlyRelevantBarriers) {
  GlobalDeleteCountTable table(4);
  const GDCTKey key = MakeGDCTKey(204);
  ASSERT_TRUE(table.PublishCommittedRecord(key, 50, 80, 100));
  ASSERT_TRUE(table.PublishCommittedRecord(key, 150, 180, 200));
  table.ApplyFlushChange(key, GDCTFileRef{/*file_id=*/1, /*min_seq=*/40});
  table.ApplyFlushChange(key, GDCTFileRef{/*file_id=*/2, /*min_seq=*/150});

  EXPECT_TRUE(table.GetObsoleteBarrierRecords(/*min_unflushed_seq=*/300)
                  .empty());
  table.UntrackFiles(key, {1});
  const auto obsolete =
      table.GetObsoleteBarrierRecords(/*min_unflushed_seq=*/300);
  ASSERT_EQ(obsolete.size(), 1U);
  EXPECT_EQ(obsolete[0].publish_lsn, 100U);
  ASSERT_EQ(table.PruneObsoleteRecords(/*min_unflushed_seq=*/300).size(), 1U);

  const auto remaining = table.GetAllCommittedBarriers();
  ASSERT_EQ(remaining.size(), 1U);
  EXPECT_EQ(remaining[0].publish_lsn, 200U);
  EXPECT_TRUE(table.IsTracked(key));
}

TEST(GlobalDeleteCountTableTest, NewerOnlyFileDoesNotBlockOlderBarrierPrune) {
  GlobalDeleteCountTable table(4);
  const GDCTKey key = MakeGDCTKey(205);
  ASSERT_TRUE(table.PublishCommittedRecord(key, 50, 80, 100));
  ASSERT_TRUE(table.PublishCommittedRecord(key, 150, 180, 200));
  table.ApplyFlushChange(key, GDCTFileRef{/*file_id=*/1001, /*min_seq=*/150});

  const auto obsolete =
      table.GetObsoleteBarrierRecords(/*min_unflushed_seq=*/201);
  ASSERT_EQ(obsolete.size(), 1U);
  EXPECT_EQ(obsolete[0].publish_lsn, 100U);
  ASSERT_EQ(table.PruneObsoleteRecords(/*min_unflushed_seq=*/201).size(), 1U);
  EXPECT_EQ(table.GetAllCommittedBarriers().size(), 1U);
}

TEST(GlobalDeleteCountTableTest, CompactionDropRequiresBothFences) {
  GlobalDeleteCountTable table(4);
  const GDCTKey key = MakeGDCTKey(300);
  ASSERT_TRUE(table.PublishCommittedRecord(key, 100, 50, 100));

  EXPECT_FALSE(table.ShouldDropDuringCompaction(key, 100, UINT64_MAX));
  EXPECT_TRUE(table.ShouldDropDuringCompaction(key, 99, UINT64_MAX));
  EXPECT_FALSE(table.ShouldDropDuringCompaction(key, 30, 100));
  EXPECT_TRUE(table.ShouldDropDuringCompaction(key, 30, 101));
}

}  // namespace
}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
