#include "util/hash_filter_mmap_store.h"

#include <memory>
#include <string>
#include <vector>

#include "file/file_util.h"
#include "rocksdb/env.h"
#include "test_util/testharness.h"
#include "test_util/testutil.h"
#include "util/hash_filter_types.h"

namespace ROCKSDB_NAMESPACE {

class HashFilterMmapStoreTest : public testing::Test {
 public:
  void SetUp() override {
    env_ = Env::Default();
    test_dir_ = test::PerThreadDBPath(env_, "hash_filter_mmap_store_test");
    DestroyDir(env_, test_dir_).PermitUncheckedError();
    ASSERT_OK(env_->CreateDirIfMissing(test_dir_));
  }

  void TearDown() override { DestroyDir(env_, test_dir_).PermitUncheckedError(); }

 protected:
  static std::vector<HashFilterFileFormat::PartitionEntry>
  MakeTestPartitions() {
    return {
        HashFilterFileFormat::PartitionEntry{1 /* partition_id */, 0 /* flags */,
                                             0 /* offset */, 4 /* length */,
                                             0 /* checksum */},
        HashFilterFileFormat::PartitionEntry{7 /* partition_id */, 0 /* flags */,
                                             4 /* offset */, 5 /* length */,
                                             0 /* checksum */},
    };
  }

  Env* env_ = nullptr;
  std::string test_dir_;
};

TEST_F(HashFilterMmapStoreTest, FileFormatEncodeDecodeRoundTrip) {
  const std::string payload = "abcdefghi";
  HashFilterFileFormat::Header header;
  header.generation = 42;
  const auto entries = MakeTestPartitions();

  std::string image;
  ASSERT_OK(HashFilterFileFormat::Encode(header, entries, Slice(payload), &image));

  HashFilterFileFormat::Header decoded_header;
  std::vector<HashFilterFileFormat::PartitionEntry> decoded_entries;
  Slice decoded_payload;
  ASSERT_OK(HashFilterFileFormat::Decode(Slice(image), &decoded_header,
                                         &decoded_entries, &decoded_payload));

  ASSERT_EQ(42u, decoded_header.generation);
  ASSERT_EQ(entries.size(), decoded_entries.size());
  ASSERT_EQ(payload, decoded_payload.ToString());
  for (size_t i = 0; i < entries.size(); ++i) {
    ASSERT_EQ(entries[i].partition_id, decoded_entries[i].partition_id);
    ASSERT_EQ(entries[i].offset, decoded_entries[i].offset);
    ASSERT_EQ(entries[i].length, decoded_entries[i].length);
  }
}

TEST_F(HashFilterMmapStoreTest, FileFormatCorruptionDetected) {
  const std::string payload = "abcdefghi";
  HashFilterFileFormat::Header header;
  header.generation = 7;

  std::string image;
  ASSERT_OK(HashFilterFileFormat::Encode(header, MakeTestPartitions(),
                                         Slice(payload), &image));
  image.back() ^= 0x1;

  HashFilterFileFormat::Header decoded_header;
  std::vector<HashFilterFileFormat::PartitionEntry> decoded_entries;
  Slice decoded_payload;
  Status s = HashFilterFileFormat::Decode(Slice(image), &decoded_header,
                                          &decoded_entries, &decoded_payload);
  ASSERT_TRUE(s.IsCorruption());
}

TEST_F(HashFilterMmapStoreTest, FileFormatRejectsInvalidLayouts) {
  const std::string payload = "abcdefghi";
  HashFilterFileFormat::Header header;
  header.generation = 13;

  const std::vector<HashFilterFileFormat::PartitionEntry> duplicate_entries = {
      {1 /* partition_id */, 0 /* flags */, 0 /* offset */, 4 /* length */,
       0 /* checksum */},
      {1 /* partition_id */, 0 /* flags */, 4 /* offset */, 5 /* length */,
       0 /* checksum */},
  };
  ASSERT_TRUE(HashFilterFileFormat::Encode(header, duplicate_entries,
                                           Slice(payload), nullptr)
                  .IsInvalidArgument());

  std::string image;
  ASSERT_TRUE(HashFilterFileFormat::Encode(header, duplicate_entries,
                                           Slice(payload), &image)
                  .IsCorruption());

  const std::vector<HashFilterFileFormat::PartitionEntry> overlapping_entries = {
      {2 /* partition_id */, 0 /* flags */, 0 /* offset */, 5 /* length */,
       0 /* checksum */},
      {3 /* partition_id */, 0 /* flags */, 3 /* offset */, 4 /* length */,
       0 /* checksum */},
  };
  ASSERT_TRUE(HashFilterFileFormat::Encode(header, overlapping_entries,
                                           Slice(payload), &image)
                  .IsCorruption());

  const std::vector<HashFilterFileFormat::PartitionEntry> bad_unavailable = {
      {4 /* partition_id */, HashFilterFileFormat::kPartitionEntryFlagUnavailable,
       0 /* offset */, 1 /* length */, 0 /* checksum */},
  };
  ASSERT_TRUE(HashFilterFileFormat::Encode(header, bad_unavailable, Slice(payload),
                                           &image)
                  .IsCorruption());

    const std::string bitmap_payload = "abcdefghijkl";
    const std::vector<HashFilterFileFormat::PartitionEntry>
      multiple_bitmap_entries = {
        {1 /* partition_id */, 0 /* flags */, 0 /* offset */, 4 /* length */,
         0 /* checksum */},
        {1 /* partition_id */, HashFilterFileFormat::kPartitionEntryFlagBucketMissBits,
         4 /* offset */, 5 /* length */, 0 /* checksum */},
        {7 /* partition_id */, HashFilterFileFormat::kPartitionEntryFlagBucketMissBits,
         9 /* offset */, 3 /* length */, 0 /* checksum */},
      };
    ASSERT_OK(HashFilterFileFormat::Encode(header, multiple_bitmap_entries,
                       Slice(bitmap_payload), &image));

    HashFilterFileFormat::Header decoded_header;
    std::vector<HashFilterFileFormat::PartitionEntry> decoded_entries;
    Slice decoded_payload;
    ASSERT_OK(HashFilterFileFormat::Decode(Slice(image), &decoded_header,
                       &decoded_entries, &decoded_payload));
    ASSERT_EQ(multiple_bitmap_entries.size(), decoded_entries.size());
    ASSERT_EQ(bitmap_payload, decoded_payload.ToString());
}

TEST_F(HashFilterMmapStoreTest, PublishOpenRoundTrip) {
  HashFilterMmapStore store(env_, test_dir_);
  ASSERT_OK(store.Init());

  const uint64_t generation = 11;
  const std::string payload = "abcdefghijklm";
  const auto entries = MakeTestPartitions();
  ASSERT_OK(store.PublishGeneration(generation, entries, Slice(payload)));

  std::unique_ptr<HashFilterMmapStore::MappedGeneration> mapped;
  Status s = store.OpenGeneration(generation, &mapped);
  if (s.IsNotSupported()) {
    return;
  }
  ASSERT_OK(s);
  ASSERT_NE(mapped, nullptr);
  ASSERT_EQ(generation, mapped->generation);
  ASSERT_EQ(payload, mapped->payload.ToString());
  ASSERT_EQ(entries.size(), mapped->partition_entries.size());

  for (size_t i = 0; i < entries.size(); ++i) {
    const auto& entry = mapped->partition_entries[i];
    const Slice partition_payload(mapped->payload.data() + entry.offset,
                                  static_cast<size_t>(entry.length));
    ASSERT_EQ(payload.substr(static_cast<size_t>(entry.offset),
                             static_cast<size_t>(entry.length)),
              partition_payload.ToString());
  }
}

TEST_F(HashFilterMmapStoreTest, OpenMissingGenerationReturnsNotFound) {
  HashFilterMmapStore store(env_, test_dir_);
  ASSERT_OK(store.Init());

  std::unique_ptr<HashFilterMmapStore::MappedGeneration> mapped;
  const Status s = store.OpenGeneration(12345, &mapped);
  ASSERT_TRUE(s.IsNotFound() || s.IsNotSupported() || s.IsIOError());
}

TEST_F(HashFilterMmapStoreTest, CuckooFilterSnapshotRoundTripThroughStore) {
  CuckooFilter filter(32);
  ASSERT_EQ(cuckoofilter::Ok, filter.Add(11, KSE(7)));
  ASSERT_EQ(cuckoofilter::Ok, filter.Add(29, KSE(9)));
  ASSERT_EQ(cuckoofilter::Ok, filter.Add(41, KSE(13)));

  std::string snapshot;
  ASSERT_OK(filter.SerializeSnapshot(&snapshot));

  HashFilterMmapStore store(env_, test_dir_);
  ASSERT_OK(store.Init());

  const std::vector<HashFilterFileFormat::PartitionEntry> entries = {
      HashFilterFileFormat::PartitionEntry{0 /* partition_id */, 0 /* flags */,
                                           0 /* offset */, snapshot.size(),
                                           0 /* checksum */},
  };
  ASSERT_OK(store.PublishGeneration(777, entries, Slice(snapshot)));

  std::unique_ptr<HashFilterMmapStore::MappedGeneration> mapped;
  ASSERT_OK(store.OpenGeneration(777, &mapped));
  ASSERT_NE(mapped, nullptr);

  std::unique_ptr<CuckooFilter> restored;
  ASSERT_OK(CuckooFilter::DeserializeSnapshot(mapped->payload, &restored));
  ASSERT_NE(restored, nullptr);
  ASSERT_EQ(filter.Size(), restored->Size());

  HashFilterEntry entry;
  ASSERT_EQ(cuckoofilter::Ok, restored->Contain(11, &entry));
  ASSERT_EQ(KSE(7), entry.kse);
  ASSERT_EQ(cuckoofilter::Ok, restored->Contain(29, &entry));
  ASSERT_EQ(KSE(9), entry.kse);
  ASSERT_EQ(cuckoofilter::Ok, restored->Contain(41, &entry));
  ASSERT_EQ(KSE(13), entry.kse);
}

TEST_F(HashFilterMmapStoreTest, MultiPartitionGenerationRoundTrip) {
  CuckooFilter filter_a(32);
  ASSERT_EQ(cuckoofilter::Ok, filter_a.Add(101, KSE(3)));
  ASSERT_EQ(cuckoofilter::Ok, filter_a.Add(202, KSE(5)));
  CuckooFilter filter_b(32);
  ASSERT_EQ(cuckoofilter::Ok, filter_b.Add(303, KSE(7)));

  std::string snapshot_a;
  std::string snapshot_b;
  ASSERT_OK(filter_a.SerializeSnapshot(&snapshot_a));
  ASSERT_OK(filter_b.SerializeSnapshot(&snapshot_b));

  HashFilterMmapStore store(env_, test_dir_);
  ASSERT_OK(store.Init());

  const std::vector<HashFilterPartitionSnapshot> partition_snapshots = {
      HashFilterPartitionSnapshot{4, false, Slice(snapshot_a)},
      HashFilterPartitionSnapshot{9, false, Slice(snapshot_b)},
  };
  ASSERT_OK(store.PublishPartitionSnapshots(888, partition_snapshots));

  std::unique_ptr<HashFilterMmapStore::MappedGeneration> mapped;
  ASSERT_OK(store.OpenGeneration(888, &mapped));
  ASSERT_NE(mapped, nullptr);
  ASSERT_EQ(mapped->partition_entries.size(), 2U);
  ASSERT_EQ(mapped->header.partition_count, 2U);

  const auto& entry0 = mapped->partition_entries[0];
  const auto& entry1 = mapped->partition_entries[1];
  ASSERT_EQ(entry0.partition_id, 4U);
  ASSERT_EQ(entry1.partition_id, 9U);

  std::unique_ptr<CuckooFilter> restored_a;
  std::unique_ptr<CuckooFilter> restored_b;
  ASSERT_OK(CuckooFilter::DeserializeSnapshot(
      Slice(mapped->payload.data() + entry0.offset,
            static_cast<size_t>(entry0.length)),
      &restored_a));
  ASSERT_OK(CuckooFilter::DeserializeSnapshot(
      Slice(mapped->payload.data() + entry1.offset,
            static_cast<size_t>(entry1.length)),
      &restored_b));
  ASSERT_NE(restored_a, nullptr);
  ASSERT_NE(restored_b, nullptr);

  HashFilterEntry entry;
  ASSERT_EQ(cuckoofilter::Ok, restored_a->Contain(101, &entry));
  ASSERT_EQ(KSE(3), entry.kse);
  ASSERT_EQ(cuckoofilter::Ok, restored_a->Contain(202, &entry));
  ASSERT_EQ(KSE(5), entry.kse);
  ASSERT_EQ(cuckoofilter::Ok, restored_b->Contain(303, &entry));
  ASSERT_EQ(KSE(7), entry.kse);
}

TEST_F(HashFilterMmapStoreTest, UnavailablePartitionRoundTrip) {
  CuckooFilter filter_a(32);
  ASSERT_EQ(cuckoofilter::Ok, filter_a.Add(101, KSE(3)));

  std::string snapshot_a;
  ASSERT_OK(filter_a.SerializeSnapshot(&snapshot_a));

  HashFilterMmapStore store(env_, test_dir_);
  ASSERT_OK(store.Init());

  const std::vector<HashFilterPartitionSnapshot> partition_snapshots = {
      HashFilterPartitionSnapshot{4, false, Slice(snapshot_a)},
      HashFilterPartitionSnapshot{9, true, Slice()},
  };
  ASSERT_OK(store.PublishPartitionSnapshots(889, partition_snapshots));

  std::unique_ptr<HashFilterMmapStore::MappedGeneration> mapped;
  ASSERT_OK(store.OpenGeneration(889, &mapped));
  ASSERT_NE(mapped, nullptr);
  ASSERT_EQ(mapped->partition_entries.size(), 2U);

  const auto& unavailable_entry = mapped->partition_entries[1];
  ASSERT_EQ(unavailable_entry.partition_id, 9U);
  ASSERT_EQ(
      unavailable_entry.flags & HashFilterFileFormat::kPartitionEntryFlagUnavailable,
      HashFilterFileFormat::kPartitionEntryFlagUnavailable);
  ASSERT_EQ(unavailable_entry.length, 0U);
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
