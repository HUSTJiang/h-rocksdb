#include "db/delta_l0.h"

#include "test_util/testharness.h"

namespace ROCKSDB_NAMESPACE {
namespace {

void AppendBigEndian(std::string* key, uint64_t value, size_t bytes) {
  for (size_t i = bytes; i != 0; --i) {
    key->push_back(static_cast<char>(value >> ((i - 1) * 8)));
  }
}

std::string DeltaL0TestKey(uint32_t dbid, uint32_t relid) {
  std::string key;
  AppendBigEndian(&key, dbid, 4);
  AppendBigEndian(&key, relid, 4);
  AppendBigEndian(&key, 7, 8);
  AppendBigEndian(&key, 3, 4);
  AppendBigEndian(&key, 1, 8);
  return key;
}

void SetBounds(FileMetaData* file, const std::string& smallest,
               const std::string& largest) {
  file->smallest = InternalKey(smallest, 10, kTypeValue);
  file->largest = InternalKey(largest, 10, kTypeValue);
}

TEST(DeltaL0Test, CrossDatabaseFileCannotInferRelidRange) {
  FileMetaData file;
  // A file with these bounds can also contain db1/rel9 between its endpoints.
  SetBounds(&file, DeltaL0TestKey(1, 2), DeltaL0TestKey(9, 2));
  EXPECT_FALSE(BuildDeltaL0FileMetaFromBounds(file).valid);
  MaybePopulateDeltaL0FileMeta("delta", 0, true, &file);
  EXPECT_FALSE(file.delta_l0_meta.valid);
  EXPECT_TRUE(DeltaL0FileMayContainTableId(file, 9));
  EXPECT_TRUE(DeltaL0FileMayOverlapTableIdRange(file, 9, 9));
}

TEST(DeltaL0Test, OldPersistedCrossDatabaseMetadataCannotPrune) {
  FileMetaData file;
  SetBounds(&file, DeltaL0TestKey(1, 2), DeltaL0TestKey(9, 2));
  file.delta_l0_meta = {true, 91, 3, 2, 2};
  EXPECT_TRUE(DeltaL0FileMayContainTableId(file, 9));
  EXPECT_TRUE(DeltaL0FileMayOverlapTableIdRange(file, 9, 9));
  EXPECT_FALSE(DeltaL0FileHasPartitionIdentity(file));
  EXPECT_TRUE(DeltaL0FileIsLegacyWithoutMeta(file));

  DeltaL0PartitionDirectory directory;
  directory.RestoreFromL0Files({&file});
  EXPECT_NE(directory.Lookup(2).partition_id, 91U);
}

TEST(DeltaL0Test, BinaryUnderscoreBytesDoNotBypassOldMetadataCheck) {
  FileMetaData file;
  // 0x5f is an ordinary binary-id byte, although legacy text keys use '_'.
  SetBounds(&file, DeltaL0TestKey(0x5f, 2), DeltaL0TestKey(0x15f, 2));
  file.delta_l0_meta = {true, 91, 3, 2, 2};
  EXPECT_TRUE(DeltaL0FileHasCrossDatabaseBounds(file));
  EXPECT_FALSE(BuildDeltaL0FileMetaFromBounds(file).valid);
  EXPECT_TRUE(DeltaL0FileMayContainTableId(file, 9));
}

TEST(DeltaL0Test, SameDatabaseFilesStillPruneOutsideRelidRange) {
  FileMetaData file;
  SetBounds(&file, DeltaL0TestKey(1, 2), DeltaL0TestKey(1, 9));
  file.delta_l0_meta = BuildDeltaL0FileMetaFromBounds(file);
  ASSERT_TRUE(file.delta_l0_meta.valid);
  EXPECT_EQ(file.delta_l0_meta.tableid_min, 2U);
  EXPECT_EQ(file.delta_l0_meta.tableid_max, 9U);
  EXPECT_TRUE(DeltaL0FileMayContainTableId(file, 7));
  EXPECT_FALSE(DeltaL0FileMayContainTableId(file, 10));
  EXPECT_FALSE(DeltaL0FileMayOverlapTableIdRange(file, 10, 20));
}

TEST(DeltaL0Test, ScanBoundsRequireOneProvableDatabaseNamespace) {
  const std::string lower = DeltaL0TestKey(1, 2);
  const std::string same_db = DeltaL0TestKey(1, 9);
  const std::string other_db = DeltaL0TestKey(9, 2);
  for (size_t prefix_size : {size_t{8}, size_t{16}, size_t{20}, size_t{28}}) {
    EXPECT_TRUE(DeltaL0BoundsShareDatabase(Slice(lower.data(), prefix_size),
                                           Slice(same_db.data(), prefix_size)));
    EXPECT_FALSE(DeltaL0BoundsShareDatabase(
        Slice(lower.data(), prefix_size), Slice(other_db.data(), prefix_size)));
  }
  EXPECT_FALSE(
      DeltaL0BoundsShareDatabase("1_0002_1_0001_1", "1_0009_1_0001_1"));
  EXPECT_FALSE(DeltaL0BoundsShareDatabase("bad", "bounds"));
}

TEST(DeltaL0Test, NonbinarySyntheticMetadataKeepsExistingInterpretation) {
  FileMetaData file;
  SetBounds(&file, "100", "299");
  file.delta_l0_meta = {true, 11, 1, 1, 32};
  EXPECT_FALSE(DeltaL0FileHasCrossDatabaseBounds(file));
  EXPECT_TRUE(DeltaL0FileMayContainTableId(file, 7));
  EXPECT_FALSE(DeltaL0FileMayContainTableId(file, 100));
  EXPECT_TRUE(DeltaL0FileHasPartitionIdentity(file));
  EXPECT_FALSE(DeltaL0FileIsLegacyWithoutMeta(file));
}

}  // namespace
}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
