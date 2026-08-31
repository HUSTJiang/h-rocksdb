// Integration tests for hash compaction behavior that crosses DB open/reopen,
// read APIs, recovery, and filter lifecycle boundaries.

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstring>
#include <limits>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "db/column_family.h"
#include "db/db_impl/db_impl.h"
#include "db/hash_compaction_comparator.h"
#include "db/hash_compaction_util.h"
#include "db/hash_index_iterator.h"
#include "db/write_callback.h"
#include "rocksdb/cache.h"
#include "rocksdb/db.h"
#include "rocksdb/experimental.h"
#include "rocksdb/gaussdb/all_versions_iterator.h"
#include "rocksdb/options.h"
#include "rocksdb/table.h"
#include "rocksdb/table_properties.h"
#include "rocksdb/utilities/checkpoint.h"
#include "rocksdb/utilities/transaction_db.h"
#include "rocksdb/wide_columns.h"
#include "test_util/testharness.h"
#include "test_util/sync_point.h"
#include "test_util/testutil.h"
#include "util/coding.h"
#include "util/hash_cuckoo_filter_manager.h"
#include "util/hash_key_adapter.h"
#include "util/hash_tree_routing.h"
#include "util/kse_helper.h"
#include "utilities/transactions/gaussdb/gaussdb_txn.h"
#include "utilities/merge_operators.h"

namespace ROCKSDB_NAMESPACE {

namespace {

#if __has_include("delta/hotspot_manager.h")
constexpr bool kHasDeltaGDCTSupport = true;
#else
constexpr bool kHasDeltaGDCTSupport = false;
#endif

struct PressureModelEntry {
  bool present = false;
  std::string value;
};

class KVPackLikeComparator final : public Comparator {
 public:
  static const Comparator* Get() {
    static const KVPackLikeComparator comparator;
    return &comparator;
  }

  const char* Name() const override {
    return "obs.test.KVPackLikeComparator.v1";
  }

  int Compare(const Slice& lhs, const Slice& rhs) const override {
    constexpr size_t kMetaSize = 8;
    constexpr size_t kFixedAttributeSize = sizeof(uint32_t);
    if (lhs.size() < kMetaSize + kFixedAttributeSize ||
        rhs.size() < kMetaSize + kFixedAttributeSize) {
      return BytewiseComparator()->Compare(lhs, rhs);
    }

    const int meta_result = std::memcmp(lhs.data(), rhs.data(), kMetaSize);
    if (meta_result != 0) {
      return meta_result;
    }
    const uint32_t lhs_attribute = DecodeFixed32(lhs.data() + kMetaSize);
    const uint32_t rhs_attribute = DecodeFixed32(rhs.data() + kMetaSize);
    if (lhs_attribute != rhs_attribute) {
      return lhs_attribute < rhs_attribute ? -1 : 1;
    }
    return BytewiseComparator()->Compare(lhs, rhs);
  }

  void FindShortestSeparator(std::string*, const Slice&) const override {}
  void FindShortSuccessor(std::string*) const override {}
};

std::string MakeKVPackLikeKey(uint32_t db_node, uint32_t rel_node,
                              uint32_t attribute) {
  std::string result;
  PutFixed32(&result, db_node);
  PutFixed32(&result, rel_node);
  PutFixed32(&result, attribute);
  return result;
}

class IndexTupleLikeComparator final : public Comparator {
 public:
  static const Comparator* Get() {
    static const IndexTupleLikeComparator comparator;
    return &comparator;
  }

  const char* Name() const override {
    return "obs.test.IndexTupleLikeComparator.v1";
  }

  int Compare(const Slice& lhs, const Slice& rhs) const override {
    constexpr size_t kIndexKeySize = 12;
    if (lhs.size() < kIndexKeySize || rhs.size() < kIndexKeySize) {
      return BytewiseComparator()->Compare(lhs, rhs);
    }
    // Model two raw KVPack encodings of the same indexed attributes. Hash
    // routing must preserve both because their physical hash prefixes differ.
    return Slice(lhs.data(), kIndexKeySize)
        .compare(Slice(rhs.data(), kIndexKeySize));
  }

  void FindShortestSeparator(std::string*, const Slice&) const override {}
  void FindShortSuccessor(std::string*) const override {}
};

std::string MakeIndexTupleLikeKey(uint32_t db_node, uint32_t rel_node,
                                  uint32_t attribute, uint32_t raw_variant) {
  std::string result = MakeKVPackLikeKey(db_node, rel_node, attribute);
  PutFixed32(&result, raw_variant);
  return result;
}

class ReentrantHashWriteCallback : public WriteCallback {
 public:
  explicit ReentrantHashWriteCallback(ColumnFamilyHandle* index_cf)
      : index_cf_(index_cf) {}

  Status Callback(DB* db) override {
    nested_status_ =
        db->Put(WriteOptions(), index_cf_, "callback-key", "callback-value");
    return Status::OK();
  }

  bool AllowWriteBatching() override { return true; }

  Status nested_status() const { return nested_status_; }

 private:
  ColumnFamilyHandle* index_cf_;
  Status nested_status_;
};

std::string MakePressureKey(uint32_t key_index) {
  return "pressure_key_" + std::to_string(key_index);
}

std::string MakePressureMissingKey(uint32_t key_index) {
  return "pressure_missing_" + std::to_string(key_index);
}

std::string MakePressureValue(uint32_t round, uint32_t key_index) {
  return "pressure_value_r" + std::to_string(round) + "_k" +
         std::to_string(key_index);
}

Status VerifyPressureRandomWorkload(DB* db, ColumnFamilyHandle* column_family,
                                    const std::vector<PressureModelEntry>& model,
                                    uint64_t seed,
                                    uint32_t iterations) {
  if (db == nullptr) {
    return Status::InvalidArgument("db is null");
  }
  if (column_family == nullptr) {
    return Status::InvalidArgument("column_family is null");
  }
  if (model.empty()) {
    return Status::InvalidArgument("model is empty");
  }

  uint64_t state = seed;
  ReadOptions read_options;

  for (uint32_t iter = 0; iter < iterations; ++iter) {
    state = state * 2862933555777941757ULL + 3037000493ULL;
    const uint32_t selector = static_cast<uint32_t>(state & 7U);

    if (selector < 3U) {
      const uint32_t key_index = static_cast<uint32_t>(state % model.size());
      std::string value;
      const Status s =
          db->Get(read_options, column_family, MakePressureKey(key_index),
                  &value);
      const auto& expected = model[key_index];
      if (!expected.present) {
        if (!s.IsNotFound()) {
          return Status::Corruption("deleted pressure key should be NotFound");
        }
        continue;
      }
      if (!s.ok()) {
        return Status::Corruption("pressure key Get returned error: " +
                                  s.ToString());
      }
      if (value != expected.value) {
        return Status::Corruption("pressure key Get returned wrong value");
      }
      continue;
    }

    if (selector < 6U) {
      std::string value;
      const uint32_t missing_index = static_cast<uint32_t>(
          (state >> 8) % static_cast<uint64_t>(model.size() * 2));
      const Status s =
          db->Get(read_options, column_family,
                  MakePressureMissingKey(missing_index), &value);
      if (!s.IsNotFound()) {
        return Status::Corruption("missing pressure key should be NotFound");
      }
      continue;
    }

    constexpr size_t kBatchSize = 8;
    std::vector<std::string> key_storage;
    key_storage.reserve(kBatchSize);
    std::vector<Slice> keys;
    keys.reserve(kBatchSize);
    std::vector<PinnableSlice> values(kBatchSize);
    std::vector<Status> statuses(kBatchSize);
    std::vector<int> expected_indices(kBatchSize, -1);

    for (size_t i = 0; i < kBatchSize; ++i) {
      state = state * 2862933555777941757ULL + 3037000493ULL;
      const uint32_t batch_selector = static_cast<uint32_t>(state & 3U);
      if (batch_selector == 0U) {
        const uint32_t missing_index = static_cast<uint32_t>(
            ((state >> 9) + i) % static_cast<uint64_t>(model.size() * 2));
        key_storage.push_back(MakePressureMissingKey(missing_index));
      } else {
        const uint32_t key_index = static_cast<uint32_t>(state % model.size());
        expected_indices[i] = static_cast<int>(key_index);
        key_storage.push_back(MakePressureKey(key_index));
      }
      keys.emplace_back(key_storage.back());
    }

    db->MultiGet(read_options, column_family, keys.size(), keys.data(),
                 values.data(), statuses.data());

    for (size_t i = 0; i < kBatchSize; ++i) {
      if (expected_indices[i] < 0) {
        if (!statuses[i].IsNotFound()) {
          return Status::Corruption(
              "missing pressure key should be NotFound in MultiGet");
        }
        continue;
      }

      const auto& expected = model[static_cast<size_t>(expected_indices[i])];
      if (!expected.present) {
        if (!statuses[i].IsNotFound()) {
          return Status::Corruption(
              "deleted pressure key should be NotFound in MultiGet");
        }
        continue;
      }

      if (!statuses[i].ok()) {
        return Status::Corruption("pressure key MultiGet returned error: " +
                                  statuses[i].ToString());
      }
      if (values[i].ToString() != expected.value) {
        return Status::Corruption("pressure key MultiGet returned wrong value");
      }
    }
  }

  return Status::OK();
}

Status VerifyPressureFullState(DB* db, ColumnFamilyHandle* column_family,
                               const std::vector<PressureModelEntry>& model) {
  if (db == nullptr) {
    return Status::InvalidArgument("db is null");
  }
  if (column_family == nullptr) {
    return Status::InvalidArgument("column_family is null");
  }
  ReadOptions read_options;
  for (uint32_t key_index = 0; key_index < model.size(); ++key_index) {
    std::string value;
    const Status s =
        db->Get(read_options, column_family, MakePressureKey(key_index),
                &value);
    const auto& expected = model[key_index];
    if (!expected.present) {
      if (!s.IsNotFound()) {
        return Status::Corruption("deleted pressure key should be NotFound");
      }
      continue;
    }
    if (!s.ok()) {
      return Status::Corruption("full-state Get returned error: " + s.ToString());
    }
    if (value != expected.value) {
      return Status::Corruption("full-state Get returned wrong value");
    }
  }

  for (uint32_t missing_index = 0; missing_index < model.size(); ++missing_index) {
    std::string value;
    const Status s =
        db->Get(read_options, column_family,
                MakePressureMissingKey(missing_index), &value);
    if (!s.IsNotFound()) {
      return Status::Corruption("missing pressure key should be NotFound");
    }
  }

  return Status::OK();
}

}  // namespace

class HashCompactionIntegrationTest : public testing::Test {
 protected:
  std::string dbname_;

  void SetUp() override {
    dbname_ = test::PerThreadDBPath("hash_compaction_integration_test");
    ASSERT_OK(DestroyDB(dbname_, Options()));
  }

  void TearDown() override { ASSERT_OK(DestroyDB(dbname_, Options())); }

  static Options NewOptions(uint32_t hash_fanout, size_t cache_bytes = 8 << 20,
                            bool enable_filters = false) {
    Options options;
    options.create_if_missing = true;
    options.hash_fanout = hash_fanout;
    options.disable_auto_compactions = true;
    if (enable_filters) {
      options.hash_cuckoo_filter_enabled = true;
      options.hash_cuckoo_filter_capacity_by_level.assign(
          static_cast<size_t>(options.num_levels - 1), 100000);
    }

    BlockBasedTableOptions bbto;
    bbto.block_cache = NewLRUCache(cache_bytes);
    options.table_factory.reset(NewBlockBasedTableFactory(bbto));
    return options;
  }

  Status OpenIndexDB(const Options& options, DB** db_raw) const {
    DBOptions db_options(options);
    ColumnFamilyOptions cf_options(options);
    std::vector<ColumnFamilyDescriptor> column_families;
    column_families.emplace_back(kDefaultColumnFamilyName, ColumnFamilyOptions(options));
    column_families.emplace_back("index", cf_options);

    std::vector<ColumnFamilyHandle*> handles;
    Status s =
        DB::Open(db_options, dbname_, column_families, &handles, db_raw);
    if (s.ok()) {
      for (auto* handle : handles) {
        delete handle;
      }
      return s;
    }

    if (!s.IsInvalidArgument() ||
        s.ToString().find("Column family not found: index") ==
            std::string::npos) {
      return s;
    }

    handles.clear();
    s = DB::Open(options, dbname_, db_raw);
    if (!s.ok()) {
      return s;
    }

    ColumnFamilyHandle* index_cf = nullptr;
    s = (*db_raw)->CreateColumnFamily(cf_options, "index", &index_cf);
    if (index_cf != nullptr) {
      delete index_cf;
    }
    return s;
  }

  static std::unique_ptr<ColumnFamilyHandle> GetIndexColumnFamily(DB* db) {
    auto* db_impl = dynamic_cast<DBImpl*>(db);
    return db_impl->GetColumnFamilyHandleUnlocked(1);
  }

  static ColumnFamilyData* GetDefaultCfd(DB* db) {
    auto* db_impl = dynamic_cast<DBImpl*>(db);
    auto cfh = db_impl->GetColumnFamilyHandleUnlocked(1);
    if (cfh == nullptr) {
      return nullptr;
    }
    return dynamic_cast<ColumnFamilyHandleImpl*>(cfh.get())->cfd();
  }

  static std::vector<size_t> CountFilesByLogicalLevel(DB* db) {
    auto* cfd = GetDefaultCfd(db);
    EXPECT_NE(cfd, nullptr);
    if (cfd == nullptr) {
      return {};
    }

    auto* storage_info = cfd->current()->storage_info();
    EXPECT_NE(storage_info, nullptr);
    if (storage_info == nullptr) {
      return {};
    }

    std::vector<size_t> counts(static_cast<size_t>(cfd->NumberLevels()), 0);
    for (FileMetaData* file : storage_info->LevelFiles(0)) {
      EXPECT_NE(file, nullptr);
      if (file == nullptr || file->logical_level >= counts.size()) {
        continue;
      }
      counts[file->logical_level]++;
    }
    return counts;
  }
};

TEST_F(HashCompactionIntegrationTest, PointReadApisUseHashLookupKeys) {
  Options options = NewOptions(/*hash_fanout=*/4);

  DB* db_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &db_raw));
  std::unique_ptr<DB> db(db_raw);
  auto index_cf = GetIndexColumnFamily(db.get());
  ASSERT_NE(index_cf, nullptr);

  ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), "point_key_1",
                    "point_val_1"));
  ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), "point_key_2",
                    "point_val_2"));
  ASSERT_OK(db->Flush(FlushOptions(), index_cf.get()));

  auto* db_impl = dynamic_cast<DBImpl*>(db.get());
  ASSERT_NE(db_impl, nullptr);
  auto* index_cfd =
      static_cast<ColumnFamilyHandleImpl*>(index_cf.get())->cfd();
  SequenceNumber latest_seq = kMaxSequenceNumber;
  bool found_record_for_key = false;
  ASSERT_OK(db_impl->GetLatestSequenceForKey(
      index_cfd->GetSuperVersion(), "point_key_1", /*cache_only=*/false,
      /*lower_bound_seq=*/0, &latest_seq, /*timestamp=*/nullptr,
      &found_record_for_key, /*is_blob_index=*/nullptr));
  ASSERT_TRUE(found_record_for_key);

  std::string value;
  ASSERT_OK(db->Get(ReadOptions(), index_cf.get(), "point_key_1", &value));
  ASSERT_EQ(value, "point_val_1");

  std::string may_exist_value;
  bool value_found = false;
  ASSERT_TRUE(db->KeyMayExist(ReadOptions(), index_cf.get(), "point_key_1",
                              &may_exist_value,
                              /*timestamp=*/nullptr, &value_found));
  ASSERT_TRUE(value_found);
  ASSERT_EQ(may_exist_value, "point_val_1");

  std::array<Slice, 2> keys{{Slice("point_key_2"), Slice("point_missing")}};
  std::array<PinnableSlice, 2> values;
  std::array<Status, 2> statuses;
  db->MultiGet(ReadOptions(), index_cf.get(), keys.size(), keys.data(),
               values.data(), statuses.data());
  ASSERT_OK(statuses[0]);
  ASSERT_EQ(values[0], "point_val_2");
  ASSERT_TRUE(statuses[1].IsNotFound());

  PinnableWideColumns columns;
  ASSERT_OK(db->GetEntity(ReadOptions(), index_cf.get(), "point_key_1",
                          &columns));
  ASSERT_EQ(columns.columns().size(), 1u);
  ASSERT_EQ(columns.columns()[0].name(), kDefaultWideColumnName);
  ASSERT_EQ(columns.columns()[0].value(), Slice("point_val_1"));
}

TEST_F(HashCompactionIntegrationTest,
       ReopenRejectsNativeAndHashIndexLayoutMismatch) {
  auto create_and_close = [&](const uint32_t fanout) {
    Options options = NewOptions(fanout);
    DB* db_raw = nullptr;
    ASSERT_OK(OpenIndexDB(options, &db_raw));
    std::unique_ptr<DB> db(db_raw);
    auto index_cf = GetIndexColumnFamily(db.get());
    ASSERT_NE(index_cf, nullptr);
    ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), "layout-key", "value"));
    ASSERT_OK(db->Flush(FlushOptions(), index_cf.get()));
  };

  auto reopen = [&](const uint32_t fanout) {
    Options options = NewOptions(fanout);
    options.create_if_missing = false;
    const std::vector<ColumnFamilyDescriptor> descriptors{
        {kDefaultColumnFamilyName, ColumnFamilyOptions(options)},
        {"index", ColumnFamilyOptions(options)}};
    std::vector<ColumnFamilyHandle*> handles;
    DB* db_raw = nullptr;
    Status s = DB::Open(DBOptions(options), dbname_, descriptors, &handles,
                        &db_raw);
    for (auto* handle : handles) {
      delete handle;
    }
    delete db_raw;
    return s;
  };

  create_and_close(/*fanout=*/4);
  ASSERT_TRUE(reopen(/*fanout=*/0).IsInvalidArgument());
  ASSERT_OK(DestroyDB(dbname_, Options()));

  create_and_close(/*fanout=*/0);
  ASSERT_TRUE(reopen(/*fanout=*/4).IsInvalidArgument());
}

TEST_F(HashCompactionIntegrationTest,
       HashIndexAcceptsLogicalComparatorAndKeepsItPublic) {
  Options options = NewOptions(/*hash_fanout=*/4);
  options.comparator = ReverseBytewiseComparator();

  DB* db_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &db_raw));
  std::unique_ptr<DB> db(db_raw);
  auto index_cf = GetIndexColumnFamily(db.get());
  ASSERT_NE(index_cf, nullptr);

  auto* index_cfd =
      static_cast<ColumnFamilyHandleImpl*>(index_cf.get())->cfd();
  ASSERT_NE(index_cfd, nullptr);
  ASSERT_EQ(index_cf->GetComparator(), ReverseBytewiseComparator());
  ASSERT_EQ(index_cfd->logical_user_comparator(),
            ReverseBytewiseComparator());
  ColumnFamilyDescriptor descriptor;
  ASSERT_OK(index_cf->GetDescriptor(&descriptor));
  ASSERT_EQ(descriptor.options.comparator, ReverseBytewiseComparator());
  ASSERT_NE(index_cfd->user_comparator(), ReverseBytewiseComparator());
  ASSERT_NE(index_cfd->user_comparator()->Name(),
            ReverseBytewiseComparator()->Name());

  ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), "kvpack_key_a",
                    "value_a"));
  ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), "kvpack_key_b",
                    "value_b"));
  ASSERT_OK(db->Flush(FlushOptions(), index_cf.get()));

  std::string value;
  ASSERT_OK(db->Get(ReadOptions(), index_cf.get(), "kvpack_key_a", &value));
  ASSERT_EQ(value, "value_a");
  ASSERT_OK(db->Get(ReadOptions(), index_cf.get(), "kvpack_key_b", &value));
  ASSERT_EQ(value, "value_b");

  index_cf.reset();
  db.reset();
  db_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &db_raw));
  db.reset(db_raw);
  index_cf = GetIndexColumnFamily(db.get());
  ASSERT_NE(index_cf, nullptr);
  ASSERT_EQ(index_cf->GetComparator(), ReverseBytewiseComparator());
  ASSERT_OK(db->Get(ReadOptions(), index_cf.get(), "kvpack_key_a", &value));
  ASSERT_EQ(value, "value_a");
}

TEST_F(HashCompactionIntegrationTest,
       HashIndexComparatorsForwardTimestampPresence) {
  const Comparator* logical_comparator =
      test::BytewiseComparatorWithU64TsWrapper();
  auto physical_comparator = NewHashPrefixComparator(logical_comparator);
  auto write_batch_comparator =
      NewHashIndexWriteBatchComparator(logical_comparator);

  std::string key_with_timestamp = "b";
  key_with_timestamp.append(8, static_cast<char>(0xff));
  const std::string key_without_timestamp = "ba";

  // Ignoring the timestamp compares "b" with "ba". If either wrapper drops
  // the presence flag, it instead compares "b<timestamp>" with "ba".
  ASSERT_LT(write_batch_comparator->CompareWithoutTimestamp(
                key_with_timestamp, /*a_has_ts=*/true,
                key_without_timestamp, /*b_has_ts=*/false),
            0);

  std::string stored_with_timestamp(4, '\0');
  stored_with_timestamp.append(key_with_timestamp);
  std::string stored_without_timestamp(4, '\0');
  stored_without_timestamp.append(key_without_timestamp);
  ASSERT_LT(physical_comparator->CompareWithoutTimestamp(
                stored_with_timestamp, /*a_has_ts=*/true,
                stored_without_timestamp, /*b_has_ts=*/false),
            0);
}

TEST_F(HashCompactionIntegrationTest,
       HashIndexIdentityKeepsRawDistinctLogicalEqualsAcrossDeleteRange) {
  Options options = NewOptions(/*hash_fanout=*/4);
  options.comparator = IndexTupleLikeComparator::Get();
  options.prefix_extractor.reset(NewFixedPrefixTransform(8));

  DB* db_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &db_raw));
  std::unique_ptr<DB> db(db_raw);
  auto index_cf = GetIndexColumnFamily(db.get());
  ASSERT_NE(index_cf, nullptr);

  const std::string first = MakeIndexTupleLikeKey(7, 11, 1, 101);
  const std::string second = MakeIndexTupleLikeKey(7, 11, 1, 102);
  const std::string range_limit = MakeIndexTupleLikeKey(7, 11, 2, 0);
  ASSERT_EQ(IndexTupleLikeComparator::Get()->Compare(first, second), 0);
  ASSERT_NE(first, second);
  ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), first, "first"));
  ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), second, "second"));
  ASSERT_OK(db->Flush(FlushOptions(), index_cf.get()));

  auto expect_entries = [&](const std::vector<std::string>& expected) {
    std::unique_ptr<Iterator> iterator(
        db->NewIterator(ReadOptions(), index_cf.get()));
    std::vector<std::string> keys;
    for (iterator->SeekToFirst(); iterator->Valid(); iterator->Next()) {
      keys.push_back(iterator->key().ToString());
    }
    ASSERT_OK(iterator->status());
    ASSERT_EQ(keys, expected);
  };
  expect_entries({first, second});

  index_cf.reset();
  ASSERT_OK(db->Close());
  db.reset();
  db_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &db_raw));
  db.reset(db_raw);
  index_cf = GetIndexColumnFamily(db.get());
  ASSERT_NE(index_cf, nullptr);
  expect_entries({first, second});

  // The logical range begins at attribute 1. Start from the larger raw
  // encoding to ensure DeleteRange expands every logically matching record.
  ASSERT_OK(
      db->DeleteRange(WriteOptions(), index_cf.get(), second, range_limit));
  ASSERT_OK(db->Flush(FlushOptions(), index_cf.get()));
  std::string value;
  ASSERT_TRUE(
      db->Get(ReadOptions(), index_cf.get(), first, &value).IsNotFound());
  ASSERT_TRUE(
      db->Get(ReadOptions(), index_cf.get(), second, &value).IsNotFound());
  expect_entries({});
}

TEST_F(HashCompactionIntegrationTest,
       HashIndexIteratorBoundsKeepLogicalEquivalentIndexTuples) {
  Options options = NewOptions(/*hash_fanout=*/4);
  options.comparator = IndexTupleLikeComparator::Get();
  options.prefix_extractor.reset(NewFixedPrefixTransform(8));

  DB* db_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &db_raw));
  std::unique_ptr<DB> db(db_raw);
  auto index_cf = GetIndexColumnFamily(db.get());
  ASSERT_NE(index_cf, nullptr);

  const std::string first = MakeIndexTupleLikeKey(7, 11, 1, 101);
  const std::string second = MakeIndexTupleLikeKey(7, 11, 1, 102);
  const std::string range_limit = MakeIndexTupleLikeKey(7, 11, 2, 0);
  ASSERT_LT(first, second);
  ASSERT_EQ(IndexTupleLikeComparator::Get()->Compare(first, second), 0);
  ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), first, "first"));
  ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), second, "second"));
  ASSERT_OK(db->Flush(FlushOptions(), index_cf.get()));

  std::unique_ptr<Iterator> iterator(
      db->NewIterator(ReadOptions(), index_cf.get()));
  // Public seek semantics follow the logical comparator, so the lower bound
  // of either raw encoding begins at the first matching IndexTuple.
  iterator->Seek(second);
  ASSERT_TRUE(iterator->Valid());
  EXPECT_EQ(iterator->key(), first);
  iterator->SeekForPrev(first);
  ASSERT_TRUE(iterator->Valid());
  EXPECT_EQ(iterator->key(), second);

  ReadOptions bounded;
  const Slice lower_bound(second);
  const Slice upper_bound(range_limit);
  bounded.iterate_lower_bound = &lower_bound;
  bounded.iterate_upper_bound = &upper_bound;
  std::unique_ptr<Iterator> bounded_iterator(
      db->NewIterator(bounded, index_cf.get()));
  std::vector<std::string> keys;
  for (bounded_iterator->SeekToFirst(); bounded_iterator->Valid();
       bounded_iterator->Next()) {
    keys.push_back(bounded_iterator->key().ToString());
  }
  EXPECT_OK(bounded_iterator->status());
  EXPECT_EQ(keys, std::vector<std::string>({first, second}));
}

TEST_F(HashCompactionIntegrationTest, IteratorAndDeleteRangeWorkInHashMode) {
  Options options = NewOptions(/*hash_fanout=*/2);

  DB* db_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &db_raw));
  std::unique_ptr<DB> db(db_raw);
  auto index_cf = GetIndexColumnFamily(db.get());
  ASSERT_NE(index_cf, nullptr);

  ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), "a", "va"));
  ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), "b", "vb"));
  ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), "c", "vc"));
  ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), "z", "vz"));

  std::unique_ptr<Iterator> iter(db->NewIterator(ReadOptions(), index_cf.get()));
  ASSERT_OK(iter->status());
  iter->SeekToFirst();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key(), "a");
  iter->Next();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key(), "b");
  iter->SeekForPrev("y");
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key(), "c");
  iter->SeekToLast();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key(), "z");

  std::vector<Iterator*> iterators;
  ASSERT_OK(db->NewIterators(ReadOptions(), {index_cf.get()}, &iterators));
  ASSERT_EQ(iterators.size(), 1U);
  ASSERT_OK(iterators[0]->status());
  iterators[0]->Seek("b");
  ASSERT_TRUE(iterators[0]->Valid());
  ASSERT_EQ(iterators[0]->key(), "b");
  delete iterators[0];

  ASSERT_TRUE(db->CompactRange(CompactRangeOptions(), index_cf.get(), nullptr,
                               nullptr)
                  .IsNotSupported());
  ASSERT_OK(db->DeleteRange(WriteOptions(), index_cf.get(), "b", "z"));

  std::string value;
  ASSERT_OK(db->Get(ReadOptions(), index_cf.get(), "a", &value));
  ASSERT_TRUE(db->Get(ReadOptions(), index_cf.get(), "b", &value).IsNotFound());
  ASSERT_TRUE(db->Get(ReadOptions(), index_cf.get(), "c", &value).IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), index_cf.get(), "z", &value));

  WriteBatch explicit_cf_batch;
  ASSERT_OK(explicit_cf_batch.Put(index_cf.get(), "b", "new-b"));
  ASSERT_OK(explicit_cf_batch.DeleteRange(index_cf.get(), "a", "z"));
  ASSERT_OK(explicit_cf_batch.Put(index_cf.get(), "c", "new-c"));
  ASSERT_OK(db->Write(WriteOptions(), &explicit_cf_batch));
  ASSERT_TRUE(db->Get(ReadOptions(), index_cf.get(), "b", &value).IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), index_cf.get(), "c", &value));
  ASSERT_EQ(value, "new-c");

  WriteBatch default_cf_batch;
  ASSERT_OK(default_cf_batch.DeleteRange("a", "z"));
  ASSERT_OK(db->Write(WriteOptions(), &default_cf_batch));
}

TEST_F(HashCompactionIntegrationTest,
       OverlappingDeleteRangesFollowBatchRecordOrder) {
  Options options = NewOptions(/*hash_fanout=*/4);
  options.merge_operator = MergeOperators::CreateStringAppendOperator();

  DB* db_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &db_raw));
  std::unique_ptr<DB> db(db_raw);
  auto index_cf = GetIndexColumnFamily(db.get());
  ASSERT_NE(index_cf, nullptr);
  ASSERT_OK(db->Merge(WriteOptions(), index_cf.get(), "standalone-merge",
                      "standalone-value"));
  std::string value;
  ASSERT_OK(
      db->Get(ReadOptions(), index_cf.get(), "standalone-merge", &value));
  ASSERT_EQ(value, "standalone-value");
  for (const auto& key : {"a", "b", "c", "d"}) {
    ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), key,
                      std::string("initial-") + key));
  }

  WriteBatch batch;
  ASSERT_OK(batch.Put(index_cf.get(), "b", "before-first-range"));
  ASSERT_OK(batch.DeleteRange(index_cf.get(), "a", "c"));
  ASSERT_OK(batch.Put(index_cf.get(), "a", "after-first-range"));
  ASSERT_OK(batch.DeleteRange(index_cf.get(), "b", "d"));
  ASSERT_OK(batch.Put(index_cf.get(), "c", "after-second-range"));
  ASSERT_OK(batch.Merge(index_cf.get(), "m", "before-merge-range"));
  ASSERT_OK(batch.DeleteRange(index_cf.get(), "m", "n"));
  ASSERT_OK(batch.DeleteRange(index_cf.get(), "p", "q"));
  ASSERT_OK(batch.Merge(index_cf.get(), "p", "after-merge-range"));
  ASSERT_OK(db->Write(WriteOptions(), &batch));

  ASSERT_OK(db->Get(ReadOptions(), index_cf.get(), "a", &value));
  ASSERT_EQ(value, "after-first-range");
  ASSERT_TRUE(
      db->Get(ReadOptions(), index_cf.get(), "b", &value).IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), index_cf.get(), "c", &value));
  ASSERT_EQ(value, "after-second-range");
  ASSERT_OK(db->Get(ReadOptions(), index_cf.get(), "d", &value));
  ASSERT_EQ(value, "initial-d");
  ASSERT_TRUE(
      db->Get(ReadOptions(), index_cf.get(), "m", &value).IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), index_cf.get(), "p", &value));
  ASSERT_EQ(value, "after-merge-range");
}

TEST_F(HashCompactionIntegrationTest, MixedColumnFamilyIteratorsAreIsolated) {
  Options options = NewOptions(/*hash_fanout=*/2);

  DB* db_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &db_raw));
  std::unique_ptr<DB> db(db_raw);
  auto index_cf = GetIndexColumnFamily(db.get());
  ASSERT_NE(index_cf, nullptr);

  ColumnFamilyHandle* delta_cf = nullptr;
  ColumnFamilyHandle* cudesc_cf = nullptr;
  ASSERT_OK(db->CreateColumnFamily(ColumnFamilyOptions(options), "delta",
                                    &delta_cf));
  ASSERT_OK(db->CreateColumnFamily(ColumnFamilyOptions(options), "cudesc",
                                    &cudesc_cf));

  ColumnFamilyDescriptor delta_descriptor;
  ASSERT_OK(delta_cf->GetDescriptor(&delta_descriptor));
  ASSERT_EQ(delta_descriptor.options.hash_fanout, 0U);

  ASSERT_OK(db->Put(WriteOptions(), db->DefaultColumnFamily(), "default_key",
                    "default_value"));
  ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), "index_key",
                    "index_value"));
  ASSERT_OK(db->Put(WriteOptions(), delta_cf, "delta_key", "delta_value"));
  ASSERT_OK(
      db->Put(WriteOptions(), cudesc_cf, "cudesc_key", "cudesc_value"));

  std::string value;
  ASSERT_OK(db->Get(ReadOptions(), db->DefaultColumnFamily(), "default_key",
                    &value));
  ASSERT_EQ(value, "default_value");
  ASSERT_OK(db->Get(ReadOptions(), delta_cf, "delta_key", &value));
  ASSERT_EQ(value, "delta_value");
  ASSERT_OK(db->Get(ReadOptions(), cudesc_cf, "cudesc_key", &value));
  ASSERT_EQ(value, "cudesc_value");

  std::vector<ColumnFamilyHandle*> multiget_column_families{
      db->DefaultColumnFamily(), index_cf.get(), delta_cf, cudesc_cf};
  std::vector<Slice> multiget_keys{"default_key", "index_key", "delta_key",
                                   "cudesc_key"};
  std::vector<std::string> multiget_values;
  const std::vector<Status> multiget_statuses = db->MultiGet(
      ReadOptions(), multiget_column_families, multiget_keys,
      &multiget_values);
  ASSERT_EQ(multiget_statuses.size(), multiget_keys.size());
  ASSERT_EQ(multiget_values.size(), multiget_keys.size());
  ASSERT_OK(multiget_statuses[0]);
  ASSERT_OK(multiget_statuses[1]);
  ASSERT_OK(multiget_statuses[2]);
  ASSERT_OK(multiget_statuses[3]);
  ASSERT_EQ(multiget_values[0], "default_value");
  ASSERT_EQ(multiget_values[1], "index_value");
  ASSERT_EQ(multiget_values[2], "delta_value");
  ASSERT_EQ(multiget_values[3], "cudesc_value");

  std::vector<ColumnFamilyHandle*> column_families{
      db->DefaultColumnFamily(), index_cf.get(), delta_cf, cudesc_cf};
  std::vector<Iterator*> iterators;
  ASSERT_OK(db->NewIterators(ReadOptions(), column_families, &iterators));
  ASSERT_EQ(iterators.size(), column_families.size());
  ASSERT_OK(iterators[0]->status());
  ASSERT_OK(iterators[1]->status());
  ASSERT_OK(iterators[2]->status());
  ASSERT_OK(iterators[3]->status());

  for (size_t i = 0; i < iterators.size(); ++i) {
    iterators[i]->SeekToFirst();
    ASSERT_TRUE(iterators[i]->Valid());
    delete iterators[i];
  }

  delete delta_cf;
  delete cudesc_cf;
}

TEST_F(HashCompactionIntegrationTest,
       IteratorUsesLogicalComparatorBoundsPrefixSnapshotAndRefresh) {
  Options options = NewOptions(/*hash_fanout=*/4);
  options.comparator = ReverseBytewiseComparator();

  DB* db_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &db_raw));
  std::unique_ptr<DB> db(db_raw);
  auto index_cf = GetIndexColumnFamily(db.get());
  ASSERT_NE(index_cf, nullptr);

  for (const auto& key : {"aa", "ab", "ba", "bb"}) {
    ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), key,
                      std::string("v-") + key));
  }

  std::unique_ptr<Iterator> iterator(
      db->NewIterator(ReadOptions(), index_cf.get()));
  std::vector<std::string> keys;
  for (iterator->SeekToFirst(); iterator->Valid(); iterator->Next()) {
    keys.push_back(iterator->key().ToString());
  }
  ASSERT_OK(iterator->status());
  ASSERT_EQ(keys, std::vector<std::string>({"bb", "ba", "ab", "aa"}));

  iterator->Seek("az");
  ASSERT_TRUE(iterator->Valid());
  ASSERT_EQ(iterator->key(), "ab");
  iterator->SeekForPrev("az");
  ASSERT_TRUE(iterator->Valid());
  ASSERT_EQ(iterator->key(), "ba");

  const Slice lower = "ba";
  const Slice upper = "aa";
  ReadOptions bounded;
  bounded.iterate_lower_bound = &lower;
  bounded.iterate_upper_bound = &upper;
  std::unique_ptr<Iterator> bounded_iterator(
      db->NewIterator(bounded, index_cf.get()));
  keys.clear();
  for (bounded_iterator->SeekToFirst(); bounded_iterator->Valid();
       bounded_iterator->Next()) {
    keys.push_back(bounded_iterator->key().ToString());
  }
  ASSERT_EQ(keys, std::vector<std::string>({"ba", "ab"}));
  bounded_iterator->SeekToLast();
  ASSERT_TRUE(bounded_iterator->Valid());
  ASSERT_EQ(bounded_iterator->key(), "ab");

  const Snapshot* snapshot = db->GetSnapshot();
  ASSERT_NE(snapshot, nullptr);
  ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), "bc", "new"));
  ReadOptions snapshot_options;
  snapshot_options.snapshot = snapshot;
  std::unique_ptr<Iterator> snapshot_iterator(
      db->NewIterator(snapshot_options, index_cf.get()));
  snapshot_iterator->Seek("bc");
  ASSERT_TRUE(snapshot_iterator->Valid());
  ASSERT_NE(snapshot_iterator->key(), "bc");
  ASSERT_TRUE(snapshot_iterator->Refresh().IsNotSupported());
  db->ReleaseSnapshot(snapshot);

  std::unique_ptr<Iterator> refresh_iterator(
      db->NewIterator(ReadOptions(), index_cf.get()));
  ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), "bd", "after-create"));
  refresh_iterator->Seek("bd");
  ASSERT_TRUE(refresh_iterator->Valid());
  ASSERT_NE(refresh_iterator->key(), "bd");
  ASSERT_OK(refresh_iterator->Refresh());
  refresh_iterator->Seek("bd");
  ASSERT_TRUE(refresh_iterator->Valid());
  ASSERT_EQ(refresh_iterator->key(), "bd");

  ReadOptions tailing;
  tailing.tailing = true;
  std::unique_ptr<Iterator> tailing_iterator(
      db->NewIterator(tailing, index_cf.get()));
  ASSERT_TRUE(tailing_iterator->status().IsNotSupported());
}

TEST_F(HashCompactionIntegrationTest, IteratorPrefixScanUsesLogicalKeys) {
  Options options = NewOptions(/*hash_fanout=*/4);
  options.prefix_extractor.reset(NewFixedPrefixTransform(1));

  DB* db_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &db_raw));
  std::unique_ptr<DB> db(db_raw);
  auto index_cf = GetIndexColumnFamily(db.get());
  ASSERT_NE(index_cf, nullptr);

  for (const auto& key : {"a1", "a2", "b1", "b2"}) {
    ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), key, key));
  }

  ReadOptions read_options;
  read_options.prefix_same_as_start = true;
  std::unique_ptr<Iterator> iterator(
      db->NewIterator(read_options, index_cf.get()));
  std::vector<std::string> keys;
  for (iterator->Seek("a0"); iterator->Valid(); iterator->Next()) {
    keys.push_back(iterator->key().ToString());
  }
  ASSERT_OK(iterator->status());
  ASSERT_EQ(keys, std::vector<std::string>({"a1", "a2"}));

  keys.clear();
  for (iterator->SeekToFirst(); iterator->Valid(); iterator->Next()) {
    keys.push_back(iterator->key().ToString());
  }
  ASSERT_EQ(keys, std::vector<std::string>({"a1", "a2"}));

  iterator->SeekForPrev("b9");
  ASSERT_TRUE(iterator->Valid());
  ASSERT_EQ(iterator->key(), "b2");
  iterator->Prev();
  ASSERT_TRUE(iterator->Valid());
  ASSERT_EQ(iterator->key(), "b1");
  iterator->Prev();
  ASSERT_FALSE(iterator->Valid());

  const Slice upper_bound = "b0";
  read_options.iterate_upper_bound = &upper_bound;
  std::unique_ptr<Iterator> bounded_iterator(
      db->NewIterator(read_options, index_cf.get()));
  bounded_iterator->SeekToLast();
  ASSERT_TRUE(bounded_iterator->Valid());
  ASSERT_EQ(bounded_iterator->key(), "a2");
  bounded_iterator->Prev();
  ASSERT_TRUE(bounded_iterator->Valid());
  ASSERT_EQ(bounded_iterator->key(), "a1");
  bounded_iterator->Prev();
  ASSERT_FALSE(bounded_iterator->Valid());
}

TEST_F(HashCompactionIntegrationTest,
       NativeAndHashIteratorsStayEquivalentAcrossDeleteRangeSequence) {
  Options options = NewOptions(/*hash_fanout=*/4);
  options.prefix_extractor.reset(NewFixedPrefixTransform(1));

  DB* db_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &db_raw));
  std::unique_ptr<DB> db(db_raw);
  auto index_cf = GetIndexColumnFamily(db.get());
  ASSERT_NE(index_cf, nullptr);
  ColumnFamilyHandle* native_cf = db->DefaultColumnFamily();
  std::array<ColumnFamilyHandle*, 2> cfs{native_cf, index_cf.get()};

  struct IteratorPosition {
    bool valid = false;
    std::string key;
    std::string value;

    bool operator==(const IteratorPosition& rhs) const {
      return valid == rhs.valid && key == rhs.key && value == rhs.value;
    }
  };

  auto collect_forward = [&](ColumnFamilyHandle* column_family,
                             const ReadOptions& options_arg = ReadOptions()) {
    std::vector<std::pair<std::string, std::string>> entries;
    std::unique_ptr<Iterator> iterator(
        db->NewIterator(options_arg, column_family));
    EXPECT_OK(iterator->status());
    for (iterator->SeekToFirst(); iterator->Valid(); iterator->Next()) {
      entries.emplace_back(iterator->key().ToString(),
                           iterator->value().ToString());
    }
    EXPECT_OK(iterator->status());
    return entries;
  };

  auto collect_reverse = [&](ColumnFamilyHandle* column_family) {
    std::vector<std::pair<std::string, std::string>> entries;
    std::unique_ptr<Iterator> iterator(
        db->NewIterator(ReadOptions(), column_family));
    EXPECT_OK(iterator->status());
    for (iterator->SeekToLast(); iterator->Valid(); iterator->Prev()) {
      entries.emplace_back(iterator->key().ToString(),
                           iterator->value().ToString());
    }
    EXPECT_OK(iterator->status());
    return entries;
  };

  auto collect_from_seek = [&](ColumnFamilyHandle* column_family,
                               const ReadOptions& options_arg,
                               const Slice& target) {
    std::vector<std::pair<std::string, std::string>> entries;
    std::unique_ptr<Iterator> iterator(
        db->NewIterator(options_arg, column_family));
    EXPECT_OK(iterator->status());
    for (iterator->Seek(target); iterator->Valid(); iterator->Next()) {
      entries.emplace_back(iterator->key().ToString(),
                           iterator->value().ToString());
    }
    EXPECT_OK(iterator->status());
    return entries;
  };

  auto observe_position = [&](ColumnFamilyHandle* column_family,
                              const std::string& target, bool seek_for_prev) {
    IteratorPosition result;
    std::unique_ptr<Iterator> iterator(
        db->NewIterator(ReadOptions(), column_family));
    EXPECT_OK(iterator->status());
    if (seek_for_prev) {
      iterator->SeekForPrev(target);
    } else {
      iterator->Seek(target);
    }
    if (iterator->Valid()) {
      result.valid = true;
      result.key = iterator->key().ToString();
      result.value = iterator->value().ToString();
    }
    EXPECT_OK(iterator->status());
    return result;
  };

  auto expect_get_equivalent = [&](const std::string& key) {
    std::string native_value;
    std::string hash_value;
    const Status native_status =
        db->Get(ReadOptions(), native_cf, key, &native_value);
    const Status hash_status =
        db->Get(ReadOptions(), index_cf.get(), key, &hash_value);
    ASSERT_EQ(native_status.ok(), hash_status.ok()) << key;
    ASSERT_EQ(native_status.IsNotFound(), hash_status.IsNotFound()) << key;
    if (native_status.ok()) {
      ASSERT_EQ(native_value, hash_value) << key;
    } else {
      ASSERT_TRUE(native_status.IsNotFound()) << native_status.ToString();
      ASSERT_TRUE(hash_status.IsNotFound()) << hash_status.ToString();
    }
  };

  auto expect_iterator_equivalent = [&](const std::string& phase) {
    SCOPED_TRACE(phase);

    ASSERT_EQ(collect_forward(native_cf), collect_forward(index_cf.get()));
    ASSERT_EQ(collect_reverse(native_cf), collect_reverse(index_cf.get()));

    const std::string lower = "a1";
    const std::string upper = "e9";
    const Slice lower_bound(lower);
    const Slice upper_bound(upper);
    ReadOptions bounded;
    bounded.iterate_lower_bound = &lower_bound;
    bounded.iterate_upper_bound = &upper_bound;
    ASSERT_EQ(collect_forward(native_cf, bounded),
              collect_forward(index_cf.get(), bounded));

    ReadOptions prefix_options;
    prefix_options.prefix_same_as_start = true;
    ASSERT_EQ(collect_from_seek(native_cf, prefix_options, "b0"),
              collect_from_seek(index_cf.get(), prefix_options, "b0"));
    ASSERT_EQ(collect_from_seek(native_cf, prefix_options, "c0"),
              collect_from_seek(index_cf.get(), prefix_options, "c0"));

    for (const auto& target :
         {"", "a0", "a1", "a2", "b1", "b9", "c0", "c9", "d0", "d1", "z9"}) {
      ASSERT_EQ(observe_position(native_cf, target, /*seek_for_prev=*/false),
                observe_position(index_cf.get(), target,
                                 /*seek_for_prev=*/false))
          << target;
      ASSERT_EQ(observe_position(native_cf, target, /*seek_for_prev=*/true),
                observe_position(index_cf.get(), target,
                                 /*seek_for_prev=*/true))
          << target;
    }

    for (const auto& key :
         {"aa", "a1", "a2", "b1", "b2", "b9", "c1", "c2", "c9", "d0", "d1",
          "e1", "e2"}) {
      expect_get_equivalent(key);
    }
  };

  WriteBatch seed;
  for (auto* column_family : cfs) {
    ASSERT_OK(seed.Put(column_family, "a1", "va1"));
    ASSERT_OK(seed.Put(column_family, "a2", "va2"));
    ASSERT_OK(seed.Put(column_family, "b1", "vb1"));
    ASSERT_OK(seed.Put(column_family, "b2", "vb2"));
    ASSERT_OK(seed.Put(column_family, "c1", "vc1"));
    ASSERT_OK(seed.Put(column_family, "d1", "vd1"));
    ASSERT_OK(seed.Put(column_family, "e1", "ve1"));
  }
  ASSERT_OK(db->Write(WriteOptions(), &seed));
  expect_iterator_equivalent("after seed batch");

  WriteBatch first_delete_range_batch;
  for (auto* column_family : cfs) {
    ASSERT_OK(first_delete_range_batch.Put(column_family, "b1",
                                           "vb1-before-range"));
    ASSERT_OK(
        first_delete_range_batch.DeleteRange(column_family, "b1", "d1"));
    ASSERT_OK(first_delete_range_batch.Put(column_family, "c2",
                                           "vc2-after-range"));
    ASSERT_OK(first_delete_range_batch.Put(column_family, "d0",
                                           "vd0-after-range"));
    ASSERT_OK(first_delete_range_batch.Delete(column_family, "e1"));
  }
  ASSERT_OK(db->Write(WriteOptions(), &first_delete_range_batch));
  expect_iterator_equivalent("after first DeleteRange batch");

  ASSERT_OK(db->DeleteRange(WriteOptions(), native_cf, "a2", "d0"));
  ASSERT_OK(db->DeleteRange(WriteOptions(), index_cf.get(), "a2", "d0"));
  expect_iterator_equivalent("after direct DeleteRange");

  WriteBatch second_delete_range_batch;
  for (auto* column_family : cfs) {
    ASSERT_OK(second_delete_range_batch.Put(column_family, "aa",
                                            "vaa-before-range"));
    ASSERT_OK(
        second_delete_range_batch.DeleteRange(column_family, "a0", "d1"));
    ASSERT_OK(second_delete_range_batch.Put(column_family, "b9",
                                            "vb9-after-range"));
    ASSERT_OK(second_delete_range_batch.Put(column_family, "c9",
                                            "vc9-after-range"));
    ASSERT_OK(second_delete_range_batch.Put(column_family, "d1",
                                            "vd1-updated"));
    ASSERT_OK(second_delete_range_batch.Put(column_family, "e2", "ve2"));
  }
  ASSERT_OK(db->Write(WriteOptions(), &second_delete_range_batch));
  expect_iterator_equivalent("after second DeleteRange batch");

  WriteBatch native_reverse_range;
  ASSERT_OK(native_reverse_range.DeleteRange(native_cf, "z9", "a0"));
  ASSERT_TRUE(db->Write(WriteOptions(), &native_reverse_range).IsInvalidArgument());
  WriteBatch hash_reverse_range;
  ASSERT_OK(hash_reverse_range.DeleteRange(index_cf.get(), "z9", "a0"));
  ASSERT_TRUE(db->Write(WriteOptions(), &hash_reverse_range).IsInvalidArgument());
  expect_iterator_equivalent("after reverse-range rejection");

  const std::vector<std::pair<std::string, std::string>> expected_final{
      {"b9", "vb9-after-range"},
      {"c9", "vc9-after-range"},
      {"d1", "vd1-updated"},
      {"e2", "ve2"}};
  ASSERT_EQ(collect_forward(native_cf), expected_final);
  ASSERT_EQ(collect_forward(index_cf.get()), expected_final);
}

TEST_F(HashCompactionIntegrationTest,
       KVPackBinaryIteratorAndDeleteRangeUseLogicalOrder) {
  Options options = NewOptions(/*hash_fanout=*/4);
  options.comparator = KVPackLikeComparator::Get();
  options.prefix_extractor.reset(NewFixedPrefixTransform(8));

  DB* db_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &db_raw));
  std::unique_ptr<DB> db(db_raw);
  auto index_cf = GetIndexColumnFamily(db.get());
  ASSERT_NE(index_cf, nullptr);

  const std::vector<uint32_t> attributes{1, 2, 255, 256, 257};
  std::vector<std::pair<uint32_t, uint32_t>> physical_order;
  for (uint32_t attribute : attributes) {
    const std::string key = MakeKVPackLikeKey(7, 11, attribute);
    physical_order.emplace_back(HashKeyAdapter::GetHashValue(key), attribute);
    const std::string value("\0index-tuple-", 13);
    ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), key,
                      value + std::to_string(attribute)));
  }
  const std::string other_relation_key = MakeKVPackLikeKey(7, 12, 1);
  ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), other_relation_key,
                    "other-relation"));
  ASSERT_OK(db->Flush(FlushOptions(), index_cf.get()));

  std::vector<LiveFileMetaData> live_files;
  db->GetLiveFilesMetaData(&live_files);
  for (const auto& file : live_files) {
    if (file.column_family_name != "index") {
      continue;
    }
    uint64_t actual_file_size = 0;
    ASSERT_OK(options.env->GetFileSize(dbname_ + file.name, &actual_file_size));
    ASSERT_EQ(actual_file_size, file.size);
  }

  std::sort(physical_order.begin(), physical_order.end());
  std::vector<uint32_t> hash_sorted_attributes;
  for (const auto& entry : physical_order) {
    hash_sorted_attributes.push_back(entry.second);
  }
  ASSERT_NE(hash_sorted_attributes, attributes);

  ReadOptions prefix_options;
  prefix_options.prefix_same_as_start = true;
  std::unique_ptr<Iterator> iterator(
      db->NewIterator(prefix_options, index_cf.get()));
  const std::string prefix_start = MakeKVPackLikeKey(7, 11, 0);
  std::vector<uint32_t> observed_attributes;
  for (iterator->Seek(prefix_start); iterator->Valid(); iterator->Next()) {
    ASSERT_EQ(iterator->key().size(), 12U);
    observed_attributes.push_back(DecodeFixed32(iterator->key().data() + 8));
  }
  ASSERT_OK(iterator->status());
  ASSERT_EQ(observed_attributes, attributes);

  const std::string seek_target = MakeKVPackLikeKey(7, 11, 200);
  iterator->Seek(seek_target);
  ASSERT_TRUE(iterator->Valid());
  ASSERT_EQ(DecodeFixed32(iterator->key().data() + 8), 255U);
  iterator->SeekForPrev(seek_target);
  ASSERT_TRUE(iterator->Valid());
  ASSERT_EQ(DecodeFixed32(iterator->key().data() + 8), 2U);

  iterator->SeekToLast();
  ASSERT_TRUE(iterator->Valid());
  ASSERT_EQ(iterator->key(), other_relation_key);
  iterator->Prev();
  ASSERT_FALSE(iterator->Valid());

  iterator->SeekForPrev(
      MakeKVPackLikeKey(7, 11, std::numeric_limits<uint32_t>::max()));
  ASSERT_TRUE(iterator->Valid());
  ASSERT_EQ(DecodeFixed32(iterator->key().data() + 8), 257U);
  iterator->Prev();
  ASSERT_TRUE(iterator->Valid());
  ASSERT_EQ(DecodeFixed32(iterator->key().data() + 8), 256U);

  std::string property;
  ASSERT_OK(iterator->GetProperty("rocksdb.iterator.is-key-pinned", &property));
  ASSERT_EQ(property, "0");
  ASSERT_OK(iterator->GetProperty("rocksdb.iterator.internal-key", &property));
  ASSERT_EQ(property, iterator->key());

  const std::string lower = MakeKVPackLikeKey(7, 11, 2);
  const std::string upper = MakeKVPackLikeKey(7, 11, 257);
  const Slice lower_bound(lower);
  const Slice upper_bound(upper);
  ReadOptions bounded_options;
  bounded_options.iterate_lower_bound = &lower_bound;
  bounded_options.iterate_upper_bound = &upper_bound;
  std::unique_ptr<Iterator> bounded_iterator(
      db->NewIterator(bounded_options, index_cf.get()));
  observed_attributes.clear();
  for (bounded_iterator->SeekToFirst(); bounded_iterator->Valid();
       bounded_iterator->Next()) {
    observed_attributes.push_back(
        DecodeFixed32(bounded_iterator->key().data() + 8));
  }
  ASSERT_EQ(observed_attributes, std::vector<uint32_t>({2, 255, 256}));
  bounded_iterator->SeekToLast();
  ASSERT_TRUE(bounded_iterator->Valid());
  ASSERT_EQ(DecodeFixed32(bounded_iterator->key().data() + 8), 256U);

  ASSERT_OK(db->DeleteRange(WriteOptions(), index_cf.get(), lower, upper));
  std::string value;
  ASSERT_OK(db->Get(ReadOptions(), index_cf.get(),
                    MakeKVPackLikeKey(7, 11, 1), &value));
  for (uint32_t attribute : {2U, 255U, 256U}) {
    ASSERT_TRUE(db->Get(ReadOptions(), index_cf.get(),
                        MakeKVPackLikeKey(7, 11, attribute), &value)
                    .IsNotFound());
  }
  ASSERT_OK(db->Get(ReadOptions(), index_cf.get(),
                    MakeKVPackLikeKey(7, 11, 257), &value));
  ASSERT_OK(
      db->Get(ReadOptions(), index_cf.get(), other_relation_key, &value));
}

TEST_F(HashCompactionIntegrationTest,
       KVPackRangeScanSurvivesCheckpointAndReopen) {
  Options options = NewOptions(/*hash_fanout=*/4);
  options.comparator = KVPackLikeComparator::Get();
  options.prefix_extractor.reset(NewFixedPrefixTransform(8));

  const std::string checkpoint_path = dbname_ + "-checkpoint";
  ASSERT_OK(DestroyDB(checkpoint_path, options));

  DB* db_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &db_raw));
  std::unique_ptr<DB> db(db_raw);
  auto index_cf = GetIndexColumnFamily(db.get());
  ASSERT_NE(index_cf, nullptr);

  const std::string other_relation_key = MakeKVPackLikeKey(7, 12, 1);
  for (uint32_t attribute : {1U, 2U, 5U, 6U, 7U, 24U}) {
    const std::string key = MakeKVPackLikeKey(7, 11, attribute);
    const std::string index_tuple("\0tuple-", 8);
    ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), key,
                      index_tuple + std::to_string(attribute)));
  }
  ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), other_relation_key,
                    "other-relation"));

  const std::string lower = MakeKVPackLikeKey(7, 11, 5);
  const std::string upper = MakeKVPackLikeKey(7, 11, 24);
  ASSERT_OK(db->DeleteRange(WriteOptions(), index_cf.get(), lower, upper));
  ASSERT_OK(db->Flush(FlushOptions(), index_cf.get()));

  auto collect_attributes = [](DB* database, ColumnFamilyHandle* handle) {
    std::vector<uint32_t> attributes;
    std::unique_ptr<Iterator> iterator(
        database->NewIterator(ReadOptions(), handle));
    for (iterator->SeekToFirst(); iterator->Valid(); iterator->Next()) {
      if (iterator->key().size() == 12 &&
          DecodeFixed32(iterator->key().data()) == 7 &&
          DecodeFixed32(iterator->key().data() + 4) == 11) {
        attributes.push_back(DecodeFixed32(iterator->key().data() + 8));
        EXPECT_EQ(iterator->value().size(),
                  8U + std::to_string(attributes.back()).size());
        EXPECT_EQ(iterator->value()[0], '\0');
      }
    }
    EXPECT_OK(iterator->status());
    return attributes;
  };
  ASSERT_EQ(collect_attributes(db.get(), index_cf.get()),
            std::vector<uint32_t>({1U, 2U, 24U}));

  Checkpoint* checkpoint = nullptr;
  ASSERT_OK(Checkpoint::Create(db.get(), &checkpoint));
  ASSERT_OK(checkpoint->CreateCheckpoint(checkpoint_path));
  delete checkpoint;

  index_cf.reset();
  db.reset();

  const std::vector<ColumnFamilyDescriptor> descriptors{
      {kDefaultColumnFamilyName, ColumnFamilyOptions(options)},
      {"index", ColumnFamilyOptions(options)}};
  std::vector<ColumnFamilyHandle*> handles;
  DB* checkpoint_raw = nullptr;
  ASSERT_OK(DB::Open(DBOptions(options), checkpoint_path, descriptors, &handles,
                     &checkpoint_raw));
  std::unique_ptr<DB> checkpoint_db(checkpoint_raw);
  ASSERT_EQ(handles.size(), 2U);
  ASSERT_EQ(collect_attributes(checkpoint_db.get(), handles[1]),
            std::vector<uint32_t>({1U, 2U, 24U}));

  std::unique_ptr<Iterator> iterator(
      checkpoint_db->NewIterator(ReadOptions(), handles[1]));
  iterator->Seek(lower);
  ASSERT_TRUE(iterator->Valid());
  ASSERT_EQ(DecodeFixed32(iterator->key().data() + 8), 24U);
  ASSERT_OK(iterator->status());
  iterator.reset();

  for (auto* handle : handles) {
    delete handle;
  }
  checkpoint_db.reset();
  ASSERT_OK(DestroyDB(checkpoint_path, options));
}

TEST_F(HashCompactionIntegrationTest,
       DeleteRangePreservesMixedCFsAndBatchOrderingAcrossRecovery) {
  Options options = NewOptions(/*hash_fanout=*/4);

  DB* db_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &db_raw));
  std::unique_ptr<DB> db(db_raw);
  auto index_cf = GetIndexColumnFamily(db.get());
  ASSERT_NE(index_cf, nullptr);

  ColumnFamilyHandle* delta_cf = nullptr;
  ColumnFamilyHandle* cudesc_cf = nullptr;
  ASSERT_OK(db->CreateColumnFamily(ColumnFamilyOptions(options), "delta",
                                    &delta_cf));
  ASSERT_OK(db->CreateColumnFamily(ColumnFamilyOptions(options), "cudesc",
                                    &cudesc_cf));
  for (const auto& key : {"a", "b", "c", "d"}) {
    ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), key,
                      std::string("index-") + key));
    ASSERT_OK(db->Put(WriteOptions(), delta_cf, key,
                      std::string("delta-") + key));
    ASSERT_OK(db->Put(WriteOptions(), cudesc_cf, key,
                      std::string("cudesc-") + key));
  }
  ASSERT_OK(db->Flush(FlushOptions(), index_cf.get()));
  const Snapshot* preserve_range_tombstones = db->GetSnapshot();
  ASSERT_NE(preserve_range_tombstones, nullptr);

  WriteBatch batch;
  ASSERT_OK(batch.Put(index_cf.get(), "b", "index-b-new"));
  ASSERT_OK(batch.DeleteRange(delta_cf, "a", "d"));
  ASSERT_OK(batch.DeleteRange(index_cf.get(), "a", "d"));
  ASSERT_OK(batch.Put(index_cf.get(), "c", "index-c-after-range"));
  ASSERT_OK(batch.DeleteRange(cudesc_cf, "b", "c"));
  const std::string original_batch = batch.Data();

  WriteOptions write_options;
  write_options.protection_bytes_per_key = 8;
  ASSERT_OK(db->Write(write_options, &batch));
  ASSERT_EQ(batch.Data(), original_batch);

  std::string value;
  ASSERT_TRUE(db->Get(ReadOptions(), index_cf.get(), "a", &value).IsNotFound());
  ASSERT_TRUE(db->Get(ReadOptions(), index_cf.get(), "b", &value).IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), index_cf.get(), "c", &value));
  ASSERT_EQ(value, "index-c-after-range");
  ASSERT_OK(db->Get(ReadOptions(), index_cf.get(), "d", &value));

  ASSERT_TRUE(db->Get(ReadOptions(), delta_cf, "a", &value).IsNotFound());
  ASSERT_TRUE(db->Get(ReadOptions(), delta_cf, "b", &value).IsNotFound());
  ASSERT_TRUE(db->Get(ReadOptions(), delta_cf, "c", &value).IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), delta_cf, "d", &value));
  ASSERT_OK(db->Get(ReadOptions(), cudesc_cf, "a", &value));
  ASSERT_TRUE(db->Get(ReadOptions(), cudesc_cf, "b", &value).IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), cudesc_cf, "c", &value));

  ASSERT_OK(db->Flush(FlushOptions(), index_cf.get()));
  ASSERT_OK(db->Flush(FlushOptions(), delta_cf));
  ASSERT_OK(db->Flush(FlushOptions(), cudesc_cf));
  auto count_range_deletions = [&](ColumnFamilyHandle* column_family) {
    TablePropertiesCollection properties;
    EXPECT_OK(db->GetPropertiesOfAllTables(column_family, &properties));
    uint64_t count = 0;
    for (const auto& table : properties) {
      count += table.second->num_range_deletions;
    }
    return count;
  };
  ASSERT_EQ(count_range_deletions(index_cf.get()), 0U);
  ASSERT_GT(count_range_deletions(delta_cf), 0U);
  ASSERT_GT(count_range_deletions(cudesc_cf), 0U);
  db->ReleaseSnapshot(preserve_range_tombstones);

  WriteBatch reverse_range;
  ASSERT_OK(reverse_range.DeleteRange(index_cf.get(), "z", "a"));
  ASSERT_TRUE(db->Write(WriteOptions(), &reverse_range).IsInvalidArgument());
  ASSERT_OK(db->Get(ReadOptions(), index_cf.get(), "c", &value));

  WriteBatch empty_range;
  ASSERT_OK(empty_range.DeleteRange(index_cf.get(), "c", "c"));
  ASSERT_OK(db->Write(WriteOptions(), &empty_range));
  ASSERT_OK(db->Get(ReadOptions(), index_cf.get(), "c", &value));

  delete delta_cf;
  delete cudesc_cf;
  index_cf.reset();
  db.reset();

  std::vector<ColumnFamilyDescriptor> descriptors{
      {kDefaultColumnFamilyName, ColumnFamilyOptions(options)},
      {"index", ColumnFamilyOptions(options)},
      {"delta", ColumnFamilyOptions(options)},
      {"cudesc", ColumnFamilyOptions(options)}};
  std::vector<ColumnFamilyHandle*> handles;
  ASSERT_OK(DB::Open(DBOptions(options), dbname_, descriptors, &handles,
                     &db_raw));
  db.reset(db_raw);
  ASSERT_EQ(handles.size(), 4U);
  ASSERT_TRUE(db->Get(ReadOptions(), handles[1], "a", &value).IsNotFound());
  ASSERT_TRUE(db->Get(ReadOptions(), handles[1], "b", &value).IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), handles[1], "c", &value));
  ASSERT_EQ(value, "index-c-after-range");
  ASSERT_TRUE(db->Get(ReadOptions(), handles[2], "b", &value).IsNotFound());
  ASSERT_TRUE(db->Get(ReadOptions(), handles[3], "b", &value).IsNotFound());
  for (auto* handle : handles) {
    delete handle;
  }
}

TEST_F(HashCompactionIntegrationTest,
       HashPointBatchDoesNotRewriteNonIndexDeleteRange) {
  Options options = NewOptions(/*hash_fanout=*/4);

  DB* db_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &db_raw));
  std::unique_ptr<DB> db(db_raw);
  auto index_cf = GetIndexColumnFamily(db.get());
  ASSERT_NE(index_cf, nullptr);
  ColumnFamilyHandle* delta_cf = nullptr;
  ASSERT_OK(db->CreateColumnFamily(ColumnFamilyOptions(options), "delta",
                                    &delta_cf));

  WriteBatch batch(/*reserved_bytes=*/0, /*max_bytes=*/0,
                   /*protection_bytes_per_key=*/8,
                   /*default_cf_ts_sz=*/0);
  ASSERT_OK(batch.Put(index_cf.get(), "index-point", "index-value"));
  batch.MarkWalTerminationPoint();
  ASSERT_OK(batch.DeleteRange(delta_cf, "delta-a", "delta-z"));
  ASSERT_OK(batch.VerifyChecksum());
  const std::string original_data = batch.Data();
  const SavePoint original_wal_end = batch.GetWalTerminationPoint();

  std::atomic<uint32_t> range_scan_count{0};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::PrepareHashIndexWrite:BeforeRangeScan",
      [&](void*) { range_scan_count.fetch_add(1, std::memory_order_relaxed); });
  SyncPoint::GetInstance()->EnableProcessing();
  const Status write_status = db->Write(WriteOptions(), &batch);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_OK(write_status);
  ASSERT_EQ(range_scan_count.load(std::memory_order_relaxed), 0U);
  ASSERT_EQ(batch.Data().substr(WriteBatchInternal::kHeader),
            original_data.substr(WriteBatchInternal::kHeader));
  ASSERT_OK(batch.VerifyChecksum());
  ASSERT_EQ(batch.GetWalTerminationPoint().size, original_wal_end.size);
  ASSERT_EQ(batch.GetWalTerminationPoint().count, original_wal_end.count);
  ASSERT_EQ(batch.GetWalTerminationPoint().content_flags,
            original_wal_end.content_flags);

  std::string value;
  ASSERT_OK(
      db->Get(ReadOptions(), index_cf.get(), "index-point", &value));
  ASSERT_EQ(value, "index-value");

  delete delta_cf;
}

TEST_F(HashCompactionIntegrationTest,
       DeleteRangeMapsWalTerminationAndRejectsCorruptProtectionInfo) {
  Options options = NewOptions(/*hash_fanout=*/4);

  DB* db_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &db_raw));
  std::unique_ptr<DB> db(db_raw);
  auto index_cf = GetIndexColumnFamily(db.get());
  ASSERT_NE(index_cf, nullptr);

  ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), "a", "va"));
  ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), "b", "vb"));
  ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), "c", "vc"));
  ASSERT_OK(db->Flush(FlushOptions(), index_cf.get()));

  WriteBatch batch;
  ASSERT_OK(batch.DeleteRange(index_cf.get(), "a", "c"));
  batch.MarkWalTerminationPoint();
  ASSERT_OK(batch.Put(index_cf.get(), "memtable-only", "ephemeral"));
  ASSERT_OK(db->Write(WriteOptions(), &batch));

  std::string value;
  ASSERT_TRUE(db->Get(ReadOptions(), index_cf.get(), "a", &value).IsNotFound());
  ASSERT_TRUE(db->Get(ReadOptions(), index_cf.get(), "b", &value).IsNotFound());
  ASSERT_OK(
      db->Get(ReadOptions(), index_cf.get(), "memtable-only", &value));

  index_cf.reset();
  db.reset();
  ASSERT_OK(OpenIndexDB(options, &db_raw));
  db.reset(db_raw);
  index_cf = GetIndexColumnFamily(db.get());
  ASSERT_NE(index_cf, nullptr);
  ASSERT_TRUE(db->Get(ReadOptions(), index_cf.get(), "a", &value).IsNotFound());
  ASSERT_TRUE(db->Get(ReadOptions(), index_cf.get(), "b", &value).IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), index_cf.get(), "c", &value));
  ASSERT_TRUE(db->Get(ReadOptions(), index_cf.get(), "memtable-only", &value)
                  .IsNotFound());

  WriteBatch protected_batch(/*reserved_bytes=*/0, /*max_bytes=*/0,
                             /*protection_bytes_per_key=*/8,
                             /*default_cf_ts_sz=*/0);
  ASSERT_OK(protected_batch.Put(index_cf.get(), "protected-key", "value"));
  ASSERT_OK(
      protected_batch.DeleteRange(index_cf.get(), "protected-a", "protected-z"));
  ASSERT_OK(protected_batch.VerifyChecksum());
  const size_t key_offset = protected_batch.Data().find("protected-key");
  ASSERT_NE(key_offset, std::string::npos);
  std::string& corrupt_data =
      const_cast<std::string&>(protected_batch.Data());
  corrupt_data[key_offset] ^= 1;
  ASSERT_TRUE(protected_batch.VerifyChecksum().IsCorruption());
  ASSERT_TRUE(
      db->Write(WriteOptions(), &protected_batch).IsCorruption());
  ASSERT_TRUE(db->Get(ReadOptions(), index_cf.get(), "protected-key", &value)
                  .IsNotFound());
}

TEST_F(HashCompactionIntegrationTest, ReadOnlyAndSecondaryIterateLogicalKeys) {
  Options options = NewOptions(/*hash_fanout=*/4);
  options.max_open_files = -1;

  DB* primary_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &primary_raw));
  std::unique_ptr<DB> primary(primary_raw);
  auto index_cf = GetIndexColumnFamily(primary.get());
  ASSERT_NE(index_cf, nullptr);
  ASSERT_OK(primary->Put(WriteOptions(), index_cf.get(), "a", "va"));
  ASSERT_OK(primary->Put(WriteOptions(), index_cf.get(), "b", "vb"));
  ASSERT_OK(primary->Flush(FlushOptions(), index_cf.get()));

  const std::vector<ColumnFamilyDescriptor> descriptors{
      {kDefaultColumnFamilyName, ColumnFamilyOptions(options)},
      {"index", ColumnFamilyOptions(options)}};
  std::vector<ColumnFamilyHandle*> readonly_handles;
  DB* readonly_raw = nullptr;
  ASSERT_OK(DB::OpenForReadOnly(DBOptions(options), dbname_, descriptors,
                                &readonly_handles, &readonly_raw));
  std::unique_ptr<DB> readonly(readonly_raw);
  std::unique_ptr<Iterator> readonly_iterator(
      readonly->NewIterator(ReadOptions(), readonly_handles[1]));
  readonly_iterator->SeekToFirst();
  ASSERT_TRUE(readonly_iterator->Valid());
  ASSERT_EQ(readonly_iterator->key(), "a");
  readonly_iterator->Next();
  ASSERT_TRUE(readonly_iterator->Valid());
  ASSERT_EQ(readonly_iterator->key(), "b");
  ASSERT_TRUE(readonly_iterator->Refresh().IsNotSupported());
  std::vector<Iterator*> readonly_iterators;
  ASSERT_OK(readonly->NewIterators(ReadOptions(), readonly_handles,
                                   &readonly_iterators));
  ASSERT_EQ(readonly_iterators.size(), readonly_handles.size());
  readonly_iterators[1]->SeekToFirst();
  ASSERT_TRUE(readonly_iterators[1]->Valid());
  ASSERT_EQ(readonly_iterators[1]->key(), "a");
  for (auto* iterator : readonly_iterators) {
    delete iterator;
  }

  const std::string secondary_path = dbname_ + "-secondary";
  ASSERT_OK(DestroyDB(secondary_path, options));
  std::vector<ColumnFamilyHandle*> secondary_handles;
  DB* secondary_raw = nullptr;
  ASSERT_OK(DB::OpenAsSecondary(DBOptions(options), dbname_, secondary_path,
                                descriptors, &secondary_handles,
                                &secondary_raw));
  std::unique_ptr<DB> secondary(secondary_raw);
  ASSERT_OK(secondary->TryCatchUpWithPrimary());
  std::unique_ptr<Iterator> secondary_iterator(
      secondary->NewIterator(ReadOptions(), secondary_handles[1]));
  secondary_iterator->SeekToLast();
  ASSERT_TRUE(secondary_iterator->Valid());
  ASSERT_EQ(secondary_iterator->key(), "b");
  std::vector<Iterator*> secondary_iterators;
  ASSERT_OK(secondary->NewIterators(ReadOptions(), secondary_handles,
                                    &secondary_iterators));
  ASSERT_EQ(secondary_iterators.size(), secondary_handles.size());
  secondary_iterators[1]->SeekToLast();
  ASSERT_TRUE(secondary_iterators[1]->Valid());
  ASSERT_EQ(secondary_iterators[1]->key(), "b");
  for (auto* iterator : secondary_iterators) {
    delete iterator;
  }

  ASSERT_OK(primary->Put(WriteOptions(), index_cf.get(), "c", "vc"));
  ASSERT_OK(primary->Flush(FlushOptions(), index_cf.get()));
  ASSERT_OK(secondary->TryCatchUpWithPrimary());
  secondary_iterator->Seek("c");
  ASSERT_FALSE(secondary_iterator->Valid());
  ASSERT_OK(secondary_iterator->Refresh());
  secondary_iterator->Seek("c");
  ASSERT_TRUE(secondary_iterator->Valid());
  ASSERT_EQ(secondary_iterator->value(), "vc");

  secondary_iterator.reset();
  readonly_iterator.reset();
  for (auto* handle : secondary_handles) {
    delete handle;
  }
  secondary.reset();
  ASSERT_OK(DestroyDB(secondary_path, options));
  for (auto* handle : readonly_handles) {
    delete handle;
  }
}

TEST_F(HashCompactionIntegrationTest,
       WriteCommittedOptimizedWriteExpandsHashDeleteRange) {
  Options options = NewOptions(/*hash_fanout=*/4);

  DB* bootstrap_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &bootstrap_raw));
  delete bootstrap_raw;

  TransactionDBOptions txn_options;
  txn_options.write_policy = WRITE_COMMITTED;
  const std::vector<ColumnFamilyDescriptor> descriptors{
      {kDefaultColumnFamilyName, ColumnFamilyOptions(options)},
      {"index", ColumnFamilyOptions(options)}};
  std::vector<ColumnFamilyHandle*> handles;
  TransactionDB* txn_raw = nullptr;
  ASSERT_OK(TransactionDB::Open(DBOptions(options), txn_options, dbname_,
                                descriptors, &handles, &txn_raw));
  std::unique_ptr<TransactionDB> txn_db(txn_raw);
  ASSERT_EQ(handles.size(), 2U);

  ASSERT_OK(txn_db->Put(WriteOptions(), handles[1], "a", "va"));
  ASSERT_OK(txn_db->Put(WriteOptions(), handles[1], "b", "vb"));
  ASSERT_OK(txn_db->Put(WriteOptions(), handles[1], "c", "vc"));

  TransactionDBWriteOptimizations optimizations;
  optimizations.skip_concurrency_control = true;
  WriteBatch update;
  ASSERT_OK(update.DeleteRange(handles[1], "a", "c"));
  ASSERT_OK(update.Put(handles[1], "b", "after"));
  ASSERT_OK(txn_db->Write(WriteOptions(), optimizations, &update));

  std::string value;
  ASSERT_TRUE(txn_db->Get(ReadOptions(), handles[1], "a", &value).IsNotFound());
  ASSERT_OK(txn_db->Get(ReadOptions(), handles[1], "b", &value));
  ASSERT_EQ(value, "after");
  ASSERT_OK(txn_db->Get(ReadOptions(), handles[1], "c", &value));

  std::unique_ptr<Iterator> iterator(
      txn_db->NewIterator(ReadOptions(), handles[1]));
  iterator->SeekToFirst();
  ASSERT_TRUE(iterator->Valid());
  ASSERT_EQ(iterator->key(), "b");
  iterator->Next();
  ASSERT_TRUE(iterator->Valid());
  ASSERT_EQ(iterator->key(), "c");

  iterator.reset();
  for (auto* handle : handles) {
    delete handle;
  }
}

TEST_F(HashCompactionIntegrationTest,
       TransactionDBDeleteRangeRemainsUnsupportedInHashMode) {
  Options options = NewOptions(/*hash_fanout=*/4);

  DB* bootstrap_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &bootstrap_raw));
  delete bootstrap_raw;

  TransactionDBOptions txn_options;
  txn_options.write_policy = WRITE_COMMITTED;
  const std::vector<ColumnFamilyDescriptor> descriptors{
      {kDefaultColumnFamilyName, ColumnFamilyOptions(options)},
      {"index", ColumnFamilyOptions(options)}};
  std::vector<ColumnFamilyHandle*> handles;
  TransactionDB* txn_raw = nullptr;
  ASSERT_OK(TransactionDB::Open(DBOptions(options), txn_options, dbname_,
                                descriptors, &handles, &txn_raw));
  std::unique_ptr<TransactionDB> txn_db(txn_raw);
  ASSERT_EQ(handles.size(), 2U);

  ASSERT_TRUE(
      txn_db->DeleteRange(WriteOptions(), handles[1], "a", "z").IsNotSupported());

  for (auto* handle : handles) {
    delete handle;
  }
}

TEST_F(HashCompactionIntegrationTest,
       WritePreparedOptimizedWriteExpandsHashDeleteRange) {
  Options options = NewOptions(/*hash_fanout=*/4);

  DB* bootstrap_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &bootstrap_raw));
  delete bootstrap_raw;

  TransactionDBOptions txn_options;
  txn_options.write_policy = WRITE_PREPARED;
  txn_options.skip_concurrency_control = true;
  const std::vector<ColumnFamilyDescriptor> descriptors{
      {kDefaultColumnFamilyName, ColumnFamilyOptions(options)},
      {"index", ColumnFamilyOptions(options)}};
  std::vector<ColumnFamilyHandle*> handles;
  TransactionDB* txn_raw = nullptr;
  ASSERT_OK(TransactionDB::Open(DBOptions(options), txn_options, dbname_,
                                descriptors, &handles, &txn_raw));
  std::unique_ptr<TransactionDB> txn_db(txn_raw);
  ASSERT_EQ(handles.size(), 2U);

  TransactionDBWriteOptimizations optimizations;
  optimizations.skip_concurrency_control = true;
  optimizations.skip_duplicate_key_check = true;
  WriteBatch initial;
  ASSERT_OK(initial.Put(handles[1], "a", "va"));
  ASSERT_OK(initial.Put(handles[1], "b", "vb"));
  ASSERT_OK(initial.Put(handles[1], "c", "vc"));
  ASSERT_OK(txn_db->Write(WriteOptions(), optimizations, &initial));

  WriteBatch update;
  ASSERT_OK(update.DeleteRange(handles[1], "a", "c"));
  ASSERT_OK(update.Put(handles[1], "b", "after"));
  ASSERT_OK(txn_db->Write(WriteOptions(), optimizations, &update));

  std::string value;
  ASSERT_TRUE(txn_db->Get(ReadOptions(), handles[1], "a", &value).IsNotFound());
  ASSERT_OK(txn_db->Get(ReadOptions(), handles[1], "b", &value));
  ASSERT_EQ(value, "after");
  ASSERT_OK(txn_db->Get(ReadOptions(), handles[1], "c", &value));

  std::unique_ptr<Iterator> iterator(
      txn_db->NewIterator(ReadOptions(), handles[1]));
  iterator->SeekToFirst();
  ASSERT_TRUE(iterator->Valid());
  ASSERT_EQ(iterator->key(), "b");
  iterator->Next();
  ASSERT_TRUE(iterator->Valid());
  ASSERT_EQ(iterator->key(), "c");

  iterator.reset();
  for (auto* handle : handles) {
    delete handle;
  }
}

TEST_F(HashCompactionIntegrationTest,
       DeleteRangeCoversPreparedInvisibleHashIndexKey) {
  Options options = NewOptions(/*hash_fanout=*/4);

  DB* bootstrap_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &bootstrap_raw));
  delete bootstrap_raw;

  TransactionDBOptions txn_db_options;
  txn_db_options.write_policy = WRITE_PREPARED;
  txn_db_options.skip_concurrency_control = true;
  const std::vector<ColumnFamilyDescriptor> descriptors{
      {kDefaultColumnFamilyName, ColumnFamilyOptions(options)},
      {"index", ColumnFamilyOptions(options)}};
  std::vector<ColumnFamilyHandle*> handles;
  TransactionDB* txn_raw = nullptr;
  ASSERT_OK(TransactionDB::Open(DBOptions(options), txn_db_options, dbname_,
                                descriptors, &handles, &txn_raw));
  std::unique_ptr<TransactionDB> txn_db(txn_raw);
  ASSERT_EQ(handles.size(), 2U);

  std::unique_ptr<Transaction> prepared_txn(
      txn_db->BeginTransaction(WriteOptions()));
  ASSERT_NE(prepared_txn, nullptr);
  ASSERT_OK(prepared_txn->SetName("prepared-index-put"));
  ASSERT_OK(prepared_txn->Put(handles[1], "hidden-key", "hidden-value"));
  ASSERT_OK(prepared_txn->Prepare());

  std::string value;
  ASSERT_TRUE(
      txn_db->Get(ReadOptions(), handles[1], "hidden-key", &value).IsNotFound());

  WriteBatch range_batch;
  ASSERT_OK(range_batch.DeleteRange(handles[1], "a", "z"));
  TransactionDBWriteOptimizations optimizations;
  optimizations.skip_concurrency_control = true;
  optimizations.skip_duplicate_key_check = true;
  ASSERT_OK(txn_db->Write(WriteOptions(), optimizations, &range_batch));
  ASSERT_OK(prepared_txn->Commit());
  ASSERT_TRUE(
      txn_db->Get(ReadOptions(), handles[1], "hidden-key", &value).IsNotFound());

  std::unique_ptr<Iterator> iterator(
      txn_db->NewIterator(ReadOptions(), handles[1]));
  iterator->Seek("hidden-key");
  ASSERT_FALSE(iterator->Valid());
  ASSERT_OK(iterator->status());
  iterator.reset();
  prepared_txn.reset();
  for (auto* handle : handles) {
    delete handle;
  }
}

TEST_F(HashCompactionIntegrationTest,
       WriteUnpreparedAndGaussdbOptimizedWritesExpandHashDeleteRange) {
  Options options = NewOptions(/*hash_fanout=*/4);

  for (TxnDBWritePolicy policy : {WRITE_UNPREPARED, GAUSSDB}) {
    ASSERT_OK(DestroyDB(dbname_, options));
    DB* bootstrap_raw = nullptr;
    ASSERT_OK(OpenIndexDB(options, &bootstrap_raw));
    delete bootstrap_raw;

    TransactionDBOptions txn_options;
    txn_options.write_policy = policy;
    txn_options.skip_concurrency_control = true;
    if (policy == GAUSSDB) {
      txn_options.get_oldest_xid_callback = [] { return kInvalidXid; };
    }
    const std::vector<ColumnFamilyDescriptor> descriptors{
        {kDefaultColumnFamilyName, ColumnFamilyOptions(options)},
        {"index", ColumnFamilyOptions(options)}};
    std::vector<ColumnFamilyHandle*> handles;
    TransactionDB* txn_raw = nullptr;
    ASSERT_OK(TransactionDB::Open(DBOptions(options), txn_options, dbname_,
                                  descriptors, &handles, &txn_raw));
    std::unique_ptr<TransactionDB> txn_db(txn_raw);
    ASSERT_EQ(handles.size(), 2U);

    TransactionDBWriteOptimizations optimizations;
    optimizations.skip_concurrency_control = true;
    optimizations.skip_duplicate_key_check = true;
    WriteBatch initial;
    ASSERT_OK(initial.Put(handles[1], "a", "va"));
    ASSERT_OK(initial.Put(handles[1], "b", "vb"));
    ASSERT_OK(initial.Put(handles[1], "c", "vc"));
    ASSERT_OK(txn_db->Write(WriteOptions(), optimizations, &initial));

    WriteBatch update;
    ASSERT_OK(update.DeleteRange(handles[1], "a", "c"));
    ASSERT_OK(update.Put(handles[1], "b", "after"));
    ASSERT_OK(txn_db->Write(WriteOptions(), optimizations, &update));

    std::string value;
    ASSERT_TRUE(
        txn_db->Get(ReadOptions(), handles[1], "a", &value).IsNotFound());
    ASSERT_OK(txn_db->Get(ReadOptions(), handles[1], "b", &value));
    ASSERT_EQ(value, "after");
    ASSERT_OK(txn_db->Get(ReadOptions(), handles[1], "c", &value));

    std::unique_ptr<Transaction> read_txn(
        txn_db->BeginTransaction(WriteOptions()));
    ASSERT_NE(read_txn, nullptr);
    ReadOptions iterator_options;
    if (policy == GAUSSDB) {
      iterator_options.snapshot_csn = 100;
      iterator_options.xmin = 1;
    }
    std::unique_ptr<Iterator> iterator(
        read_txn->GetIterator(iterator_options, handles[1]));
    ASSERT_NE(iterator, nullptr);
    ASSERT_OK(iterator->status());
    iterator->SeekToFirst();
    ASSERT_TRUE(iterator->Valid());
    ASSERT_EQ(iterator->key(), "b");
    iterator->Next();
    ASSERT_TRUE(iterator->Valid());
    ASSERT_EQ(iterator->key(), "c");
    iterator->SeekToLast();
    ASSERT_TRUE(iterator->Valid());
    ASSERT_EQ(iterator->key(), "c");
    ASSERT_TRUE(iterator->Refresh().IsNotSupported());
    iterator.reset();
    read_txn.reset();

    for (auto* handle : handles) {
      delete handle;
    }
    txn_db.reset();
  }
}

TEST_F(HashCompactionIntegrationTest,
       DeleteRangeGateOrdersIndexWritesWithoutBlockingOtherCFs) {
  Options options = NewOptions(/*hash_fanout=*/4);

  DB* db_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &db_raw));
  std::unique_ptr<DB> db(db_raw);
  auto index_cf = GetIndexColumnFamily(db.get());
  ASSERT_NE(index_cf, nullptr);
  ColumnFamilyHandle* delta_cf = nullptr;
  ASSERT_OK(db->CreateColumnFamily(ColumnFamilyOptions(options), "delta",
                                    &delta_cf));
  ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), "before", "old"));

  std::atomic<bool> scan_finished{false};
  std::atomic<bool> release_scan{false};
  std::atomic<bool> index_put_finished{false};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::PrepareHashIndexWrite:AfterRangeScan", [&](void*) {
        scan_finished.store(true, std::memory_order_release);
        while (!release_scan.load(std::memory_order_acquire)) {
          std::this_thread::yield();
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  Status range_status;
  std::thread range_thread([&] {
    range_status =
        db->DeleteRange(WriteOptions(), index_cf.get(), "a", "z");
  });
  for (int attempt = 0;
       attempt < 1000 && !scan_finished.load(std::memory_order_acquire);
       ++attempt) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  if (!scan_finished.load(std::memory_order_acquire)) {
    release_scan.store(true, std::memory_order_release);
    range_thread.join();
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    FAIL() << "hash DeleteRange did not reach its bounded physical scan";
  }

  Status index_put_status;
  std::thread index_put_thread([&] {
    index_put_status =
        db->Put(WriteOptions(), index_cf.get(), "during", "new");
    index_put_finished.store(true, std::memory_order_release);
  });
  const Status delta_put_status =
      db->Put(WriteOptions(), delta_cf, "during", "delta-new");
  const Status flush_status = db->Flush(FlushOptions(), index_cf.get());
  std::this_thread::sleep_for(std::chrono::milliseconds(20));
  ASSERT_FALSE(index_put_finished.load(std::memory_order_acquire));

  release_scan.store(true, std::memory_order_release);
  range_thread.join();
  index_put_thread.join();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_OK(range_status);
  ASSERT_OK(index_put_status);
  ASSERT_OK(delta_put_status);
  ASSERT_OK(flush_status);
  std::string value;
  ASSERT_TRUE(
      db->Get(ReadOptions(), index_cf.get(), "before", &value).IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), index_cf.get(), "during", &value));
  ASSERT_EQ(value, "new");
  ASSERT_OK(db->Get(ReadOptions(), delta_cf, "during", &value));
  ASSERT_EQ(value, "delta-new");

  delete delta_cf;
}

TEST_F(HashCompactionIntegrationTest, ReentrantHashWriteCallbackReturnsBusy) {
  Options options = NewOptions(/*hash_fanout=*/4);

  DB* db_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &db_raw));
  std::unique_ptr<DB> db(db_raw);
  auto index_cf = GetIndexColumnFamily(db.get());
  ASSERT_NE(index_cf, nullptr);

  WriteBatch batch;
  ASSERT_OK(batch.Put(index_cf.get(), "outer", "value"));
  ReentrantHashWriteCallback callback(index_cf.get());
  auto* db_impl = static_cast_with_check<DBImpl>(db.get());
  ASSERT_OK(db_impl->WriteWithCallback(WriteOptions(), &batch, &callback));
  ASSERT_TRUE(callback.nested_status().IsBusy());

  std::string value;
  ASSERT_OK(db->Get(ReadOptions(), index_cf.get(), "outer", &value));
  ASSERT_TRUE(
      db->Get(ReadOptions(), index_cf.get(), "callback-key", &value).IsNotFound());
}

TEST_F(HashCompactionIntegrationTest, HashDisabledUsesNativePathForAllCFs) {
  // NewOptions intentionally leaves the hash-only filter defaults enabled.
  // Setting fanout to zero must still make the complete DB use native paths.
  // Disable Delta features explicitly because they are independent of hash
  // compaction and otherwise remain active for the Delta CF.
  Options options = NewOptions(/*hash_fanout=*/0);
  options.delta_options.enable_l0_partition = false;
  options.delta_options.enable_gdct = false;

  DB* db_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &db_raw));
  std::unique_ptr<DB> db(db_raw);
  auto index_cf = GetIndexColumnFamily(db.get());
  ASSERT_NE(index_cf, nullptr);

  ColumnFamilyHandle* delta_cf = nullptr;
  ColumnFamilyHandle* cudesc_cf = nullptr;
  ASSERT_OK(db->CreateColumnFamily(ColumnFamilyOptions(options), "delta",
                                    &delta_cf));
  ASSERT_OK(db->CreateColumnFamily(ColumnFamilyOptions(options), "cudesc",
                                    &cudesc_cf));

  const std::vector<ColumnFamilyHandle*> column_families{
      db->DefaultColumnFamily(), index_cf.get(), delta_cf, cudesc_cf};
  for (auto* column_family : column_families) {
    ColumnFamilyDescriptor descriptor;
    ASSERT_OK(column_family->GetDescriptor(&descriptor));
    ASSERT_EQ(descriptor.options.hash_fanout, 0U);
    ASSERT_FALSE(descriptor.options.hash_cuckoo_filter_enabled);
    ASSERT_TRUE(descriptor.options.hash_cuckoo_filter_capacity_by_level.empty());
    ASSERT_TRUE(descriptor.options.hash_overflow_bitset_capacity_by_level.empty());
  }

  for (size_t i = 0; i < column_families.size(); ++i) {
    const std::string key = "native_key_" + std::to_string(i);
    const std::string expected_value = "native_value_" + std::to_string(i);
    ASSERT_OK(db->Put(WriteOptions(), column_families[i], key, expected_value));
    ASSERT_OK(db->Flush(FlushOptions(), column_families[i]));

    std::string value;
    ASSERT_OK(db->Get(ReadOptions(), column_families[i], key, &value));
    ASSERT_EQ(value, expected_value);

    std::unique_ptr<Iterator> iterator(
        db->NewIterator(ReadOptions(), column_families[i]));
    ASSERT_OK(iterator->status());
    iterator->SeekToFirst();
    ASSERT_TRUE(iterator->Valid());

    ASSERT_OK(db->Put(WriteOptions(), column_families[i], "range-a", "va"));
    ASSERT_OK(db->Put(WriteOptions(), column_families[i], "range-b", "vb"));
    ASSERT_OK(db->Put(WriteOptions(), column_families[i], "range-c", "vc"));
    ASSERT_OK(db->DeleteRange(WriteOptions(), column_families[i], "range-a",
                              "range-c"));
    ASSERT_OK(db->Flush(FlushOptions(), column_families[i]));
    ASSERT_TRUE(db->Get(ReadOptions(), column_families[i], "range-a", &value)
                    .IsNotFound());
    ASSERT_TRUE(db->Get(ReadOptions(), column_families[i], "range-b", &value)
                    .IsNotFound());
    ASSERT_OK(
        db->Get(ReadOptions(), column_families[i], "range-c", &value));
  }

  TablePropertiesCollection index_table_properties;
  ASSERT_OK(
      db->GetPropertiesOfAllTables(index_cf.get(), &index_table_properties));
  uint64_t native_range_deletions = 0;
  for (const auto& table : index_table_properties) {
    native_range_deletions += table.second->num_range_deletions;
  }
  ASSERT_GT(native_range_deletions, 0U);

  ASSERT_OK(db->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  delete delta_cf;
  delete cudesc_cf;
}

TEST_F(HashCompactionIntegrationTest,
       HashIndexRangeManagementRejectsLogicalRanges) {
  Options options = NewOptions(/*hash_fanout=*/4);

  DB* db_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &db_raw));
  std::unique_ptr<DB> db(db_raw);
  auto index_cf = GetIndexColumnFamily(db.get());
  ASSERT_NE(index_cf, nullptr);

  ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), "range-key", "value"));
  ASSERT_OK(db->Flush(FlushOptions(), index_cf.get()));

  const std::string begin = "a";
  const std::string end = "z";
  const Range range(begin, end);
  SizeApproximationOptions size_options;
  uint64_t size = 0;
  ASSERT_TRUE(db->GetApproximateSizes(size_options, index_cf.get(), &range, 1,
                                      &size)
                  .IsNotSupported());

  TablePropertiesCollection table_properties;
  ASSERT_TRUE(db->GetPropertiesOfTablesInRange(index_cf.get(), &range, 1,
                                                &table_properties)
                  .IsNotSupported());

  const Slice begin_slice(begin);
  const Slice end_slice(end);
  const RangePtr range_ptr(&begin_slice, &end_slice);
  auto* db_impl = static_cast_with_check<DBImpl>(db.get());
  ASSERT_TRUE(db_impl->DeleteFilesInRanges(index_cf.get(), &range_ptr, 1)
                  .IsNotSupported());

  ASSERT_TRUE(db->SuggestCompactRange(index_cf.get(), &begin_slice, &end_slice)
                  .IsNotSupported());

  ASSERT_TRUE(experimental::PromoteL0(db.get(), index_cf.get(), 1)
                  .IsNotSupported());

  ASSERT_TRUE(db->CompactFiles(CompactionOptions(), index_cf.get(), {}, 1)
                  .IsNotSupported());

  std::vector<LiveFileMetaData> live_files;
  db->GetLiveFilesMetaData(&live_files);
  auto index_file = std::find_if(
      live_files.begin(), live_files.end(), [](const LiveFileMetaData& file) {
        return file.column_family_name == "index";
      });
  ASSERT_NE(index_file, live_files.end());
  ASSERT_TRUE(db->DeleteFile(index_file->name).IsNotSupported());

  IngestExternalFileOptions ingest_options;
  ASSERT_TRUE(db->IngestExternalFile(index_cf.get(), {"unused.sst"},
                                     ingest_options)
                  .IsNotSupported());

  ExportImportFilesMetaData import_metadata;
  import_metadata.db_comparator_name = options.comparator->Name();
  ColumnFamilyHandle* imported_handle = nullptr;
  ASSERT_TRUE(db->CreateColumnFamilyWithImport(
                     ColumnFamilyOptions(options), "index",
                     ImportColumnFamilyOptions(), import_metadata,
                     &imported_handle)
                  .IsNotSupported());
  ASSERT_EQ(imported_handle, nullptr);

  DBOptions db_options(options);
  std::vector<ColumnFamilyDescriptor> repair_descriptors;
  repair_descriptors.emplace_back(kDefaultColumnFamilyName,
                                  ColumnFamilyOptions(options));
  repair_descriptors.emplace_back("index", ColumnFamilyOptions(options));
  ASSERT_TRUE(RepairDB(dbname_, db_options, repair_descriptors)
                  .IsNotSupported());

  std::string value;
  ASSERT_OK(db->Get(ReadOptions(), index_cf.get(), "range-key", &value));
  ASSERT_EQ(value, "value");

  // Non-hash column families keep their native range API behavior.
  ASSERT_OK(db->GetApproximateSizes(size_options, db->DefaultColumnFamily(),
                                    &range, 1, &size));
  ASSERT_OK(db->GetPropertiesOfTablesInRange(
      db->DefaultColumnFamily(), &range, 1, &table_properties));
}

TEST_F(HashCompactionIntegrationTest,
       HashIndexApproximateMemTableStatsUseLogicalRange) {
  Options options = NewOptions(/*hash_fanout=*/4);

  DB* db_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &db_raw));
  std::unique_ptr<DB> db(db_raw);
  auto index_cf = GetIndexColumnFamily(db.get());
  ASSERT_NE(index_cf, nullptr);

  ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), "range-a", "va"));
  ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), "range-z", "vz"));

  uint64_t count = 0;
  uint64_t size = 0;
  db->GetApproximateMemTableStats(index_cf.get(), Range("range-a", "range-b"),
                                  &count, &size);
  EXPECT_EQ(count, 1U);
  EXPECT_GT(size, 0U);
}

TEST_F(HashCompactionIntegrationTest, InvalidHashGeometryRejectedAtOpen) {
  auto expect_invalid = [&](uint32_t hash_fanout, int num_levels,
                            const std::string& message_fragment) {
    Options options = NewOptions(hash_fanout);
    options.num_levels = num_levels;

    DB* db_raw = nullptr;
    const Status s = OpenIndexDB(options, &db_raw);
    std::unique_ptr<DB> db(db_raw);
    ASSERT_TRUE(s.IsInvalidArgument()) << s.ToString();
    ASSERT_NE(s.ToString().find(message_fragment), std::string::npos)
        << s.ToString();
  };

  expect_invalid(/*hash_fanout=*/2, /*num_levels=*/17, "num_levels <=");
  expect_invalid(/*hash_fanout=*/4, /*num_levels=*/15,
                 "partition-id bucket encoding");
  expect_invalid(/*hash_fanout=*/4, /*num_levels=*/10, "16-bit KSE/epoch");
}

TEST_F(HashCompactionIntegrationTest,
       WriteBatchAppliesHashEncodingAtConsumeTime) {
  Options options = NewOptions(/*hash_fanout=*/4);
  options.merge_operator = MergeOperators::CreateStringAppendOperator();

  DB* db_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &db_raw));
  std::unique_ptr<DB> db(db_raw);
  auto index_cf = GetIndexColumnFamily(db.get());
  ASSERT_NE(index_cf, nullptr);

  ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), "default_delete_key",
                    "value"));
  ASSERT_OK(db->Put(WriteOptions(), index_cf.get(),
                    "default_single_delete_key", "value"));
  ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), "default_merge_key",
                    "base"));
  ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), "explicit_delete_key",
                    "value"));
  ASSERT_OK(db->Put(WriteOptions(), index_cf.get(),
                    "explicit_single_delete_key", "value"));
  ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), "explicit_merge_key",
                    "base"));

  WriteBatch default_cf_batch;
  ASSERT_OK(default_cf_batch.Put(index_cf.get(), "default_put_key",
                                 "default_put_value"));
  ASSERT_OK(default_cf_batch.Delete(index_cf.get(), "default_delete_key"));
  ASSERT_OK(default_cf_batch.SingleDelete(index_cf.get(),
                                          "default_single_delete_key"));
  ASSERT_OK(default_cf_batch.Merge(index_cf.get(), "default_merge_key",
                                   "tail"));
  ASSERT_OK(db->Write(WriteOptions(), &default_cf_batch));

  WriteBatch explicit_cf_batch;
  ColumnFamilyHandle* default_cf = index_cf.get();

  const std::array<Slice, 2> put_key_parts = {Slice("explicit_"),
                                              Slice("put_key")};
  const std::array<Slice, 2> put_value_parts = {Slice("explicit_"),
                                                Slice("put_value")};
  ASSERT_OK(explicit_cf_batch.Put(
      default_cf, SliceParts(put_key_parts.data(), put_key_parts.size()),
      SliceParts(put_value_parts.data(), put_value_parts.size())));

  const std::array<Slice, 2> delete_key_parts = {Slice("explicit_"),
                                                 Slice("delete_key")};
  ASSERT_OK(explicit_cf_batch.Delete(
      default_cf,
      SliceParts(delete_key_parts.data(), delete_key_parts.size())));

  const std::array<Slice, 3> single_delete_key_parts = {
      Slice("explicit_"), Slice("single_"), Slice("delete_key")};
  ASSERT_OK(explicit_cf_batch.SingleDelete(
      default_cf, SliceParts(single_delete_key_parts.data(),
                             single_delete_key_parts.size())));

  const std::array<Slice, 2> merge_key_parts = {Slice("explicit_"),
                                                Slice("merge_key")};
  const std::array<Slice, 2> merge_value_parts = {Slice("merge_"),
                                                  Slice("tail")};
  ASSERT_OK(explicit_cf_batch.Merge(
      default_cf, SliceParts(merge_key_parts.data(), merge_key_parts.size()),
      SliceParts(merge_value_parts.data(), merge_value_parts.size())));

  WideColumns wide_columns{{"attr_b", "value_b"}, {"attr_a", "value_a"}};
  ASSERT_OK(
      explicit_cf_batch.PutEntity(default_cf, "entity_key", wide_columns));
  ASSERT_OK(db->Write(WriteOptions(), &explicit_cf_batch));

  ASSERT_OK(db->Flush(FlushOptions(), index_cf.get()));

  std::string value;
  ASSERT_OK(db->Get(ReadOptions(), index_cf.get(), "default_put_key", &value));
  ASSERT_EQ(value, "default_put_value");

  ASSERT_TRUE(
      db->Get(ReadOptions(), index_cf.get(), "default_delete_key", &value)
          .IsNotFound());
  ASSERT_TRUE(
      db->Get(ReadOptions(), index_cf.get(), "default_single_delete_key",
              &value)
          .IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), index_cf.get(), "default_merge_key",
                    &value));
  ASSERT_EQ(value, "base,tail");

  ASSERT_OK(db->Get(ReadOptions(), index_cf.get(), "explicit_put_key", &value));
  ASSERT_EQ(value, "explicit_put_value");
  ASSERT_TRUE(
      db->Get(ReadOptions(), index_cf.get(), "explicit_delete_key", &value)
          .IsNotFound());
  ASSERT_TRUE(
      db->Get(ReadOptions(), index_cf.get(), "explicit_single_delete_key",
              &value)
          .IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), index_cf.get(), "explicit_merge_key",
                    &value));
  ASSERT_EQ(value, "base,merge_tail");

  PinnableWideColumns columns;
  ASSERT_OK(db->GetEntity(ReadOptions(), default_cf, "entity_key", &columns));
  ASSERT_EQ(columns.columns().size(), 2u);
  ASSERT_EQ(columns.columns()[0].name(), Slice("attr_a"));
  ASSERT_EQ(columns.columns()[0].value(), Slice("value_a"));
  ASSERT_EQ(columns.columns()[1].name(), Slice("attr_b"));
  ASSERT_EQ(columns.columns()[1].value(), Slice("value_b"));

  std::unique_ptr<Iterator> entity_iterator(
      db->NewIterator(ReadOptions(), index_cf.get()));
  entity_iterator->Seek("entity_key");
  ASSERT_TRUE(entity_iterator->Valid());
  ASSERT_EQ(entity_iterator->key(), "entity_key");
  ASSERT_EQ(entity_iterator->columns().size(), 2U);
  ASSERT_EQ(entity_iterator->columns()[0].name(), Slice("attr_a"));
  ASSERT_EQ(entity_iterator->columns()[0].value(), Slice("value_a"));
  ASSERT_EQ(entity_iterator->columns()[1].name(), Slice("attr_b"));
  ASSERT_EQ(entity_iterator->columns()[1].value(), Slice("value_b"));
}

TEST_F(HashCompactionIntegrationTest,
       IndexSingleDeleteUsesStableDeleteSemanticsAcrossCompactionAndReopen) {
  Options options = NewOptions(/*hash_fanout=*/4, /*cache_bytes=*/32 << 20,
                               /*enable_filters=*/true);
  options.avoid_flush_during_shutdown = true;
  options.level0_file_num_compaction_trigger = 2;
  options.num_levels = 4;
  options.hash_cuckoo_filter_capacity_by_level.assign(3, 100000);

  DB* db_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &db_raw));
  std::unique_ptr<DB> db(db_raw);
  auto index_cf = GetIndexColumnFamily(db.get());
  ASSERT_NE(index_cf, nullptr);
  auto* db_impl = static_cast<DBImpl*>(db.get());
  ASSERT_NE(db_impl, nullptr);

  const std::string key = "index_single_delete_duplicate_history";
  ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), key, "v1"));
  ASSERT_OK(db->Flush(FlushOptions(), index_cf.get()));
  ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), key, "v2"));
  ASSERT_OK(db->Flush(FlushOptions(), index_cf.get()));
  ASSERT_OK(db->SingleDelete(WriteOptions(), index_cf.get(), key));
  ASSERT_OK(db->Flush(FlushOptions(), index_cf.get()));

  auto expect_deleted = [&](DB* database, ColumnFamilyHandle* column_family,
                            const std::string& expected_key) {
    std::string value;
    ASSERT_TRUE(database->Get(ReadOptions(), column_family, expected_key,
                              &value)
                    .IsNotFound());
    std::unique_ptr<Iterator> iterator(
        database->NewIterator(ReadOptions(), column_family));
    iterator->Seek(expected_key);
    ASSERT_FALSE(iterator->Valid() && iterator->key() == expected_key);
    ASSERT_OK(iterator->status());
  };
  expect_deleted(db.get(), index_cf.get(), key);

  ASSERT_OK(db->SetOptions(index_cf.get(),
                           {{"disable_auto_compactions", "false"}}));
  ASSERT_OK(db_impl->TEST_WaitForCompact());
  expect_deleted(db.get(), index_cf.get(), key);

  const std::string recovery_key = "index_single_delete_wal_recovery";
  ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), recovery_key, "v1"));
  ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), recovery_key, "v2"));
  ASSERT_OK(db->SingleDelete(WriteOptions(), index_cf.get(), recovery_key));

  index_cf.reset();
  ASSERT_OK(db->Close());
  db.reset();
  ASSERT_OK(OpenIndexDB(options, &db_raw));
  db.reset(db_raw);
  index_cf = GetIndexColumnFamily(db.get());
  ASSERT_NE(index_cf, nullptr);
  expect_deleted(db.get(), index_cf.get(), key);
  expect_deleted(db.get(), index_cf.get(), recovery_key);
}

TEST_F(HashCompactionIntegrationTest,
       GaussdbTxnSingleDeleteUsesStableHashIndexDeleteSemantics) {
  Options options = NewOptions(/*hash_fanout=*/4, /*cache_bytes=*/32 << 20,
                               /*enable_filters=*/true);
  options.avoid_flush_during_shutdown = true;
  options.level0_file_num_compaction_trigger = 2;
  options.num_levels = 4;
  options.hash_cuckoo_filter_capacity_by_level.assign(3, 100000);

  DB* bootstrap_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &bootstrap_raw));
  delete bootstrap_raw;

  TransactionDBOptions txn_options;
  txn_options.write_policy = GAUSSDB;
  txn_options.skip_concurrency_control = true;
  txn_options.get_oldest_xid_callback = [] { return kInvalidXid; };
  const std::vector<ColumnFamilyDescriptor> descriptors{
      {kDefaultColumnFamilyName, ColumnFamilyOptions(options)},
      {"index", ColumnFamilyOptions(options)}};
  std::vector<ColumnFamilyHandle*> handles;
  TransactionDB* txn_raw = nullptr;
  ASSERT_OK(TransactionDB::Open(DBOptions(options), txn_options, dbname_,
                                descriptors, &handles, &txn_raw));
  std::unique_ptr<TransactionDB> txn_db(txn_raw);
  ASSERT_EQ(handles.size(), 2U);

  auto commit = [&](uint32_t xid, CommitSequenceNumber csn,
                    const std::function<Status(Transaction*)>& write) {
    std::unique_ptr<Transaction> txn(
        txn_db->BeginTransaction(WriteOptions()));
    ASSERT_NE(txn, nullptr);
    ASSERT_OK(txn->SetName(std::to_string(xid)));
    ASSERT_OK(write(txn.get()));
    ASSERT_OK(txn->CommitWithCsn(csn));
  };

  const std::string key = "gaussdb_index_single_delete_history";
  commit(1, COMMITSEQNO_FIRST_NORMAL,
         [&](Transaction* txn) { return txn->Put(handles[1], key, "v1"); });
  ASSERT_OK(txn_db->Flush(FlushOptions(), handles[1]));
  commit(2, COMMITSEQNO_FIRST_NORMAL + 1,
         [&](Transaction* txn) { return txn->Put(handles[1], key, "v2"); });
  ASSERT_OK(txn_db->Flush(FlushOptions(), handles[1]));

  // GetAllVersionsForDelta consumes a physical internal iterator. In hash mode
  // it scans all physical partitions, filters by the logical lower-bound
  // prefix, and strips the hash prefix before returning an IndexTuple.
  const Slice all_versions_lower_bound(key);
  ReadOptions all_versions_options;
  all_versions_options.xmin = 1;
  all_versions_options.iterate_lower_bound = &all_versions_lower_bound;
  std::unique_ptr<AllVersionsIterator> all_versions(
      txn_db->GetAllVersionsForDelta(all_versions_options, handles[1]));
  ASSERT_NE(all_versions, nullptr);
  std::vector<std::string> all_versions_keys;
  for (all_versions->SeekToFirst(); all_versions->Valid();
       all_versions->Next()) {
    all_versions_keys.push_back(all_versions->Entry().key.ToString());
  }
  ASSERT_OK(all_versions->status());
  EXPECT_EQ(all_versions_keys, std::vector<std::string>({key, key}));

  commit(3, COMMITSEQNO_FIRST_NORMAL + 2,
         [&](Transaction* txn) { return txn->SingleDelete(handles[1], key); });
  ASSERT_OK(txn_db->Flush(FlushOptions(), handles[1]));

  auto expect_deleted = [&](TransactionDB* database,
                            ColumnFamilyHandle* column_family,
                            const std::string& expected_key) {
    std::string value;
    ASSERT_TRUE(database->Get(ReadOptions(), column_family, expected_key,
                              &value)
                    .IsNotFound());

    std::unique_ptr<Transaction> read_txn(
        database->BeginTransaction(WriteOptions()));
    ASSERT_NE(read_txn, nullptr);
    ReadOptions read_options;
    // GAUSSDB visibility is strict: a transaction sees commits whose CSN is
    // less than its snapshot CSN. Read from the transaction following delete.
    read_options.snapshot_csn = COMMITSEQNO_FIRST_NORMAL + 3;
    read_options.xmin = 1;
    std::unique_ptr<Iterator> iterator(
        read_txn->GetIterator(read_options, column_family));
    ASSERT_NE(iterator, nullptr);
    iterator->Seek(expected_key);
    ASSERT_FALSE(iterator->Valid() && iterator->key() == expected_key);
    ASSERT_OK(iterator->status());
  };
  expect_deleted(txn_db.get(), handles[1], key);

  auto* db_impl = static_cast<DBImpl*>(txn_db->GetRootDB());
  ASSERT_NE(db_impl, nullptr);
  ASSERT_OK(db_impl->TEST_WaitForCompact());
  expect_deleted(txn_db.get(), handles[1], key);

  for (auto* handle : handles) {
    delete handle;
  }
}

TEST_F(HashCompactionIntegrationTest,
       GaussdbTxnHashIndexAllVersionsScansLogicalPrefixAcrossPartitions) {
  Options options = NewOptions(/*hash_fanout=*/4, /*cache_bytes=*/32 << 20,
                               /*enable_filters=*/true);
  options.avoid_flush_during_shutdown = true;

  DB* bootstrap_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &bootstrap_raw));
  delete bootstrap_raw;

  TransactionDBOptions txn_options;
  txn_options.write_policy = GAUSSDB;
  txn_options.skip_concurrency_control = true;
  txn_options.get_oldest_xid_callback = [] { return kInvalidXid; };
  const std::vector<ColumnFamilyDescriptor> descriptors{
      {kDefaultColumnFamilyName, ColumnFamilyOptions(options)},
      {"index", ColumnFamilyOptions(options)}};
  std::vector<ColumnFamilyHandle*> handles;
  TransactionDB* txn_raw = nullptr;
  ASSERT_OK(TransactionDB::Open(DBOptions(options), txn_options, dbname_,
                                descriptors, &handles, &txn_raw));
  std::unique_ptr<TransactionDB> txn_db(txn_raw);
  ASSERT_EQ(handles.size(), 2U);

  const std::string logical_prefix = "all_versions_prefix/";
  std::string first;
  std::string second;
  for (uint32_t left = 0; left < 256 && first.empty(); ++left) {
    const std::string candidate =
        logical_prefix + "left-" + std::to_string(left);
    for (uint32_t right = left + 1; right < 256; ++right) {
      const std::string next =
          logical_prefix + "right-" + std::to_string(right);
      if ((HashKeyAdapter::GetHashValue(candidate) >> 30) !=
          (HashKeyAdapter::GetHashValue(next) >> 30)) {
        first = candidate;
        second = next;
        break;
      }
    }
  }
  ASSERT_FALSE(first.empty());
  ASSERT_FALSE(second.empty());

  auto commit = [&](uint32_t xid, CommitSequenceNumber csn,
                    const std::string& key) {
    std::unique_ptr<Transaction> txn(
        txn_db->BeginTransaction(WriteOptions()));
    ASSERT_NE(txn, nullptr);
    ASSERT_OK(txn->SetName(std::to_string(xid)));
    ASSERT_OK(txn->Put(handles[1], key, key));
    ASSERT_OK(txn->CommitWithCsn(csn));
  };
  commit(1, COMMITSEQNO_FIRST_NORMAL, first);
  commit(2, COMMITSEQNO_FIRST_NORMAL + 1, second);
  ASSERT_OK(txn_db->Flush(FlushOptions(), handles[1]));

  ReadOptions read_options;
  read_options.xmin = 1;
  const Slice lower_bound(logical_prefix);
  read_options.iterate_lower_bound = &lower_bound;
  std::unique_ptr<AllVersionsIterator> all_versions(
      txn_db->GetAllVersionsForDelta(read_options, handles[1]));
  ASSERT_NE(all_versions, nullptr);

  std::vector<std::string> keys;
  for (all_versions->SeekToFirst(); all_versions->Valid();
       all_versions->Next()) {
    keys.push_back(all_versions->Entry().key.ToString());
  }
  ASSERT_OK(all_versions->status());
  const Comparator* comparator = handles[1]->GetComparator();
  ASSERT_NE(comparator, nullptr);
  if (comparator->Compare(first, second) > 0) {
    std::swap(first, second);
  }
  EXPECT_EQ(keys, std::vector<std::string>({first, second}));

  for (auto* handle : handles) {
    delete handle;
  }
}

TEST_F(HashCompactionIntegrationTest,
       GaussdbTxnNonHashAllVersionsKeepsNativePrefixSemantics) {
  Options options = NewOptions(/*hash_fanout=*/4, /*cache_bytes=*/32 << 20,
                               /*enable_filters=*/true);
  options.avoid_flush_during_shutdown = true;

  DB* bootstrap_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &bootstrap_raw));
  delete bootstrap_raw;

  TransactionDBOptions txn_options;
  txn_options.write_policy = GAUSSDB;
  txn_options.skip_concurrency_control = true;
  txn_options.get_oldest_xid_callback = [] { return kInvalidXid; };
  const std::vector<ColumnFamilyDescriptor> descriptors{
      {kDefaultColumnFamilyName, ColumnFamilyOptions(options)},
      {"index", ColumnFamilyOptions(options)}};
  std::vector<ColumnFamilyHandle*> handles;
  TransactionDB* txn_raw = nullptr;
  ASSERT_OK(TransactionDB::Open(DBOptions(options), txn_options, dbname_,
                                descriptors, &handles, &txn_raw));
  std::unique_ptr<TransactionDB> txn_db(txn_raw);
  ASSERT_EQ(handles.size(), 2U);

  auto commit_default = [&](uint32_t xid, CommitSequenceNumber csn,
                            const std::string& key) {
    std::unique_ptr<Transaction> txn(
        txn_db->BeginTransaction(WriteOptions()));
    ASSERT_NE(txn, nullptr);
    ASSERT_OK(txn->SetName(std::to_string(xid)));
    ASSERT_OK(txn->Put(handles[0], key, key));
    ASSERT_OK(txn->CommitWithCsn(csn));
  };
  commit_default(1, COMMITSEQNO_FIRST_NORMAL, "all_versions_prefix/a");
  commit_default(2, COMMITSEQNO_FIRST_NORMAL + 1, "all_versions_prefix/b");
  ASSERT_OK(txn_db->Flush(FlushOptions(), handles[0]));

  // GetAllVersionsForDelta uses iterate_lower_bound as a raw key prefix.
  // Hash support must not change that existing contract for an ordinary CF.
  const Slice lower_bound("all_versions_prefix/");
  ReadOptions read_options;
  read_options.xmin = 1;
  read_options.iterate_lower_bound = &lower_bound;
  std::unique_ptr<AllVersionsIterator> all_versions(
      txn_db->GetAllVersionsForDelta(read_options, handles[0]));
  ASSERT_NE(all_versions, nullptr);

  std::vector<std::string> keys;
  for (all_versions->SeekToFirst(); all_versions->Valid();
       all_versions->Next()) {
    keys.push_back(all_versions->Entry().key.ToString());
  }
  ASSERT_OK(all_versions->status());
  EXPECT_EQ(keys, std::vector<std::string>({"all_versions_prefix/a",
                                            "all_versions_prefix/b"}));

  for (auto* handle : handles) {
    delete handle;
  }
}

TEST_F(HashCompactionIntegrationTest,
       GaussdbTxnHashIndexAllVersionsMaterializesOnlyMatchingPrefix) {
  Options options = NewOptions(/*hash_fanout=*/4, /*cache_bytes=*/32 << 20,
                               /*enable_filters=*/true);
  options.avoid_flush_during_shutdown = true;

  DB* bootstrap_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &bootstrap_raw));
  delete bootstrap_raw;

  TransactionDBOptions txn_options;
  txn_options.write_policy = GAUSSDB;
  txn_options.skip_concurrency_control = true;
  txn_options.get_oldest_xid_callback = [] { return kInvalidXid; };
  const std::vector<ColumnFamilyDescriptor> descriptors{
      {kDefaultColumnFamilyName, ColumnFamilyOptions(options)},
      {"index", ColumnFamilyOptions(options)}};
  std::vector<ColumnFamilyHandle*> handles;
  TransactionDB* txn_raw = nullptr;
  ASSERT_OK(TransactionDB::Open(DBOptions(options), txn_options, dbname_,
                                descriptors, &handles, &txn_raw));
  std::unique_ptr<TransactionDB> txn_db(txn_raw);
  ASSERT_EQ(handles.size(), 2U);

  // Write 5 keys under "tableA/" and 5 under "tableB/", all committed.
  uint32_t xid = 1;
  CommitSequenceNumber csn = COMMITSEQNO_FIRST_NORMAL;
  auto commit = [&](const std::string& key) {
    std::unique_ptr<Transaction> txn(
        txn_db->BeginTransaction(WriteOptions()));
    ASSERT_NE(txn, nullptr);
    ASSERT_OK(txn->SetName(std::to_string(xid++)));
    ASSERT_OK(txn->Put(handles[1], key, key));
    ASSERT_OK(txn->CommitWithCsn(csn++));
  };

  const int kKeysPerPrefix = 5;
  std::vector<std::string> table_a_keys;
  std::vector<std::string> table_b_keys;
  for (int i = 0; i < kKeysPerPrefix; ++i) {
    table_a_keys.push_back("tableA/" + std::to_string(i));
    table_b_keys.push_back("tableB/" + std::to_string(i));
  }
  for (const auto& k : table_a_keys) commit(k);
  for (const auto& k : table_b_keys) commit(k);
  ASSERT_OK(txn_db->Flush(FlushOptions(), handles[1]));

  // Query with iterate_lower_bound = "tableA/" — only tableA keys expected.
  {
    const Slice lower_a("tableA/");
    ReadOptions ro;
    ro.xmin = 1;
    ro.iterate_lower_bound = &lower_a;
    std::unique_ptr<AllVersionsIterator> it(
        txn_db->GetAllVersionsForDelta(ro, handles[1]));
    ASSERT_NE(it, nullptr);

    std::vector<std::string> got;
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      got.push_back(it->Entry().key.ToString());
    }
    ASSERT_OK(it->status());

    // All returned keys must start with "tableA/".
    for (const auto& k : got) {
      EXPECT_TRUE(k.rfind("tableA/", 0) == 0)
          << "unexpected key from tableA query: " << k;
    }
    EXPECT_EQ(static_cast<int>(got.size()), kKeysPerPrefix)
        << "expected exactly " << kKeysPerPrefix << " tableA keys";
  }

  // Query with iterate_lower_bound = "tableB/" — only tableB keys expected.
  {
    const Slice lower_b("tableB/");
    ReadOptions ro;
    ro.xmin = 1;
    ro.iterate_lower_bound = &lower_b;
    std::unique_ptr<AllVersionsIterator> it(
        txn_db->GetAllVersionsForDelta(ro, handles[1]));
    ASSERT_NE(it, nullptr);

    std::vector<std::string> got;
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      got.push_back(it->Entry().key.ToString());
    }
    ASSERT_OK(it->status());

    for (const auto& k : got) {
      EXPECT_TRUE(k.rfind("tableB/", 0) == 0)
          << "unexpected key from tableB query: " << k;
    }
    EXPECT_EQ(static_cast<int>(got.size()), kKeysPerPrefix)
        << "expected exactly " << kKeysPerPrefix << " tableB keys";
  }

  for (auto* handle : handles) {
    delete handle;
  }
}

TEST_F(HashCompactionIntegrationTest,
       GaussdbTxnHashIndexIteratorReadsUnflushedIndexWrites) {
  Options options = NewOptions(/*hash_fanout=*/4, /*cache_bytes=*/32 << 20,
                               /*enable_filters=*/true);
  options.comparator = KVPackLikeComparator::Get();
  options.prefix_extractor.reset(NewFixedPrefixTransform(8));

  DB* bootstrap_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &bootstrap_raw));
  delete bootstrap_raw;

  TransactionDBOptions txn_options;
  txn_options.write_policy = GAUSSDB;
  txn_options.skip_concurrency_control = true;
  txn_options.get_oldest_xid_callback = [] { return kInvalidXid; };
  const std::vector<ColumnFamilyDescriptor> descriptors{
      {kDefaultColumnFamilyName, ColumnFamilyOptions(options)},
      {"index", ColumnFamilyOptions(options)}};
  std::vector<ColumnFamilyHandle*> handles;
  TransactionDB* txn_raw = nullptr;
  ASSERT_OK(TransactionDB::Open(DBOptions(options), txn_options, dbname_,
                                descriptors, &handles, &txn_raw));
  std::unique_ptr<TransactionDB> txn_db(txn_raw);
  ASSERT_EQ(handles.size(), 2U);

  TransactionOptions transaction_options;
  transaction_options.write_batch_flush_threshold = 0;
  std::unique_ptr<Transaction> txn(
      txn_db->BeginTransaction(WriteOptions(), transaction_options));
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(txn->SetName("1"));

  const std::string key = MakeKVPackLikeKey(7, 11, 1);
  const std::string value("\0index-tuple", 12);
  ASSERT_OK(txn->Put(handles[1], key, value));

  ReadOptions read_options;
  read_options.snapshot_csn = COMMITSEQNO_FIRST_NORMAL;
  read_options.xmin = 1;
  std::unique_ptr<Iterator> iterator(
      txn->GetIterator(read_options, handles[1]));
  ASSERT_NE(iterator, nullptr);
  iterator->Seek(key);
  const bool found_unflushed_index_write = iterator->Valid();
  EXPECT_TRUE(found_unflushed_index_write);
  if (found_unflushed_index_write) {
    EXPECT_EQ(iterator->key(), key);
    EXPECT_EQ(iterator->value(), value);
    iterator->Next();
    EXPECT_FALSE(iterator->Valid());
  }
  EXPECT_OK(iterator->status());

  iterator.reset();
  ASSERT_OK(txn->Rollback());
  txn.reset();
  for (auto* handle : handles) {
    delete handle;
  }
}

TEST_F(HashCompactionIntegrationTest,
       GaussdbTxnHashIndexPrefixScanFiltersTransactionLocalWrites) {
  Options options = NewOptions(/*hash_fanout=*/4, /*cache_bytes=*/32 << 20,
                               /*enable_filters=*/true);
  options.comparator = KVPackLikeComparator::Get();
  options.prefix_extractor.reset(NewFixedPrefixTransform(8));

  DB* bootstrap_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &bootstrap_raw));
  delete bootstrap_raw;

  TransactionDBOptions txn_options;
  txn_options.write_policy = GAUSSDB;
  txn_options.skip_concurrency_control = true;
  txn_options.get_oldest_xid_callback = [] { return kInvalidXid; };
  const std::vector<ColumnFamilyDescriptor> descriptors{
      {kDefaultColumnFamilyName, ColumnFamilyOptions(options)},
      {"index", ColumnFamilyOptions(options)}};
  std::vector<ColumnFamilyHandle*> handles;
  TransactionDB* txn_raw = nullptr;
  ASSERT_OK(TransactionDB::Open(DBOptions(options), txn_options, dbname_,
                                descriptors, &handles, &txn_raw));
  std::unique_ptr<TransactionDB> txn_db(txn_raw);
  ASSERT_EQ(handles.size(), 2U);

  const std::string persisted = MakeKVPackLikeKey(7, 11, 1);
  {
    std::unique_ptr<Transaction> writer(
        txn_db->BeginTransaction(WriteOptions()));
    ASSERT_NE(writer, nullptr);
    ASSERT_OK(writer->SetName("1"));
    ASSERT_OK(writer->Put(handles[1], persisted, "persisted"));
    ASSERT_OK(writer->CommitWithCsn(COMMITSEQNO_FIRST_NORMAL));
  }

  TransactionOptions transaction_options;
  transaction_options.write_batch_flush_threshold = 0;
  std::unique_ptr<Transaction> txn(txn_db->BeginTransaction(
      WriteOptions(), transaction_options));
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(txn->SetName("2"));
  const std::string local_same_prefix = MakeKVPackLikeKey(7, 11, 2);
  const std::string local_other_prefix = MakeKVPackLikeKey(7, 12, 1);
  ASSERT_OK(txn->Put(handles[1], local_same_prefix, "local-same"));
  ASSERT_OK(txn->Put(handles[1], local_other_prefix, "local-other"));

  ReadOptions read_options;
  read_options.snapshot_csn = COMMITSEQNO_FIRST_NORMAL + 1;
  read_options.xmin = 1;
  read_options.prefix_same_as_start = true;
  std::unique_ptr<Iterator> iterator(
      txn->GetIterator(read_options, handles[1]));
  ASSERT_NE(iterator, nullptr);

  const std::string prefix_start = MakeKVPackLikeKey(7, 11, 0);
  std::vector<std::string> keys;
  for (iterator->Seek(prefix_start); iterator->Valid(); iterator->Next()) {
    keys.push_back(iterator->key().ToString());
  }
  ASSERT_OK(iterator->status());
  EXPECT_EQ(keys, std::vector<std::string>({persisted, local_same_prefix}));

  iterator->SeekForPrev(MakeKVPackLikeKey(
      7, 11, std::numeric_limits<uint32_t>::max()));
  ASSERT_TRUE(iterator->Valid());
  EXPECT_EQ(iterator->key(), local_same_prefix);
  iterator->Prev();
  ASSERT_TRUE(iterator->Valid());
  EXPECT_EQ(iterator->key(), persisted);
  iterator->Next();
  ASSERT_TRUE(iterator->Valid());
  EXPECT_EQ(iterator->key(), local_same_prefix);
  iterator->Prev();
  ASSERT_TRUE(iterator->Valid());
  EXPECT_EQ(iterator->key(), persisted);
  iterator->Prev();
  EXPECT_FALSE(iterator->Valid());

  iterator.reset();
  ASSERT_OK(txn->Rollback());
  txn.reset();
  for (auto* handle : handles) {
    delete handle;
  }
}

TEST_F(HashCompactionIntegrationTest,
       GaussdbTxnHashIndexMultiGetUsesPhysicalLookupKeys) {
  Options options = NewOptions(/*hash_fanout=*/4, /*cache_bytes=*/32 << 20,
                               /*enable_filters=*/true);
  options.comparator = KVPackLikeComparator::Get();
  options.prefix_extractor.reset(NewFixedPrefixTransform(8));

  DB* bootstrap_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &bootstrap_raw));
  delete bootstrap_raw;

  TransactionDBOptions txn_options;
  txn_options.write_policy = GAUSSDB;
  txn_options.skip_concurrency_control = true;
  txn_options.get_oldest_xid_callback = [] { return kInvalidXid; };
  const std::vector<ColumnFamilyDescriptor> descriptors{
      {kDefaultColumnFamilyName, ColumnFamilyOptions(options)},
      {"index", ColumnFamilyOptions(options)}};
  std::vector<ColumnFamilyHandle*> handles;
  TransactionDB* txn_raw = nullptr;
  ASSERT_OK(TransactionDB::Open(DBOptions(options), txn_options, dbname_,
                                descriptors, &handles, &txn_raw));
  std::unique_ptr<TransactionDB> txn_db(txn_raw);
  ASSERT_EQ(handles.size(), 2U);

  std::string first;
  std::string second;
  for (uint32_t left = 1; left < 64 && first.empty(); ++left) {
    const std::string candidate = MakeKVPackLikeKey(7, 11, left);
    for (uint32_t right = left + 1; right < 64; ++right) {
      const std::string next = MakeKVPackLikeKey(7, 11, right);
      if (HashKeyAdapter::GetHashValue(candidate) >
          HashKeyAdapter::GetHashValue(next)) {
        first = candidate;
        second = next;
        break;
      }
    }
  }
  ASSERT_FALSE(first.empty());
  ASSERT_LT(KVPackLikeComparator::Get()->Compare(first, second), 0);
  ASSERT_GT(HashKeyAdapter::GetHashValue(first),
            HashKeyAdapter::GetHashValue(second));

  auto commit = [&](uint32_t xid, CommitSequenceNumber csn,
                    const std::string& key, const std::string& value) {
    std::unique_ptr<Transaction> txn(
        txn_db->BeginTransaction(WriteOptions()));
    ASSERT_NE(txn, nullptr);
    ASSERT_OK(txn->SetName(std::to_string(xid)));
    ASSERT_OK(txn->Put(handles[1], key, value));
    ASSERT_OK(txn->CommitWithCsn(csn));
  };
  commit(1, COMMITSEQNO_FIRST_NORMAL, first, "first-index-tuple");
  commit(2, COMMITSEQNO_FIRST_NORMAL + 1, second, "second-index-tuple");

  std::unique_ptr<Transaction> read_txn(
      txn_db->BeginTransaction(WriteOptions()));
  ASSERT_NE(read_txn, nullptr);
  ReadOptions read_options;
  read_options.snapshot_csn = COMMITSEQNO_FIRST_NORMAL + 2;
  read_options.xmin = 1;
  std::string point_value;
  ASSERT_OK(read_txn->Get(read_options, handles[1], first, &point_value));
  EXPECT_EQ(point_value, "first-index-tuple");
  const Slice keys[] = {first, second};
  PinnableSlice values[2];
  Status statuses[2];
  // The caller's sorted-input promise is in KVPack's logical order. The
  // physical hash order is deliberately the reverse for these two keys.
  read_txn->MultiGet(read_options, handles[1], 2, keys, values, statuses,
                     /*sorted_input=*/true);
  ASSERT_OK(statuses[0]);
  ASSERT_OK(statuses[1]);
  EXPECT_EQ(values[0].ToString(), "first-index-tuple");
  EXPECT_EQ(values[1].ToString(), "second-index-tuple");

  read_txn.reset();
  for (auto* handle : handles) {
    delete handle;
  }
}

TEST_F(HashCompactionIntegrationTest,
       GaussdbTxnHashIndexIteratorRetainsDuplicateIndexTupleKeys) {
  Options options = NewOptions(/*hash_fanout=*/4, /*cache_bytes=*/32 << 20,
                               /*enable_filters=*/true);
  options.comparator = IndexTupleLikeComparator::Get();
  options.prefix_extractor.reset(NewFixedPrefixTransform(8));

  DB* bootstrap_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &bootstrap_raw));
  delete bootstrap_raw;

  TransactionDBOptions txn_options;
  txn_options.write_policy = GAUSSDB;
  txn_options.skip_concurrency_control = true;
  txn_options.get_oldest_xid_callback = [] { return kInvalidXid; };
  const std::vector<ColumnFamilyDescriptor> descriptors{
      {kDefaultColumnFamilyName, ColumnFamilyOptions(options)},
      {"index", ColumnFamilyOptions(options)}};
  std::vector<ColumnFamilyHandle*> handles;
  TransactionDB* txn_raw = nullptr;
  ASSERT_OK(TransactionDB::Open(DBOptions(options), txn_options, dbname_,
                                descriptors, &handles, &txn_raw));
  std::unique_ptr<TransactionDB> txn_db(txn_raw);
  ASSERT_EQ(handles.size(), 2U);

  TransactionOptions transaction_options;
  transaction_options.write_batch_flush_threshold = 0;
  std::unique_ptr<Transaction> txn(
      txn_db->BeginTransaction(WriteOptions(), transaction_options));
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(txn->SetName("1"));

  const std::string first = MakeIndexTupleLikeKey(7, 11, 1, 101);
  const std::string second = MakeIndexTupleLikeKey(7, 11, 1, 102);
  const std::string range_limit = MakeIndexTupleLikeKey(7, 11, 2, 0);
  ASSERT_NE(first, second);
  ASSERT_EQ(IndexTupleLikeComparator::Get()->Compare(first, second), 0);
  ASSERT_OK(txn->Put(handles[1], first, "first-index-tuple"));
  // RollbackToSavePoint() rebuilds WriteBatchWithIndex's skiplist. Keep this
  // path covered because the hash Index CF must retain its raw-key tie-break
  // after the rebuild as well as during ordinary Put() calls.
  txn->SetSavePoint();
  ASSERT_OK(txn->Put(handles[1], second, "second-index-tuple"));
  ASSERT_OK(txn->RollbackToSavePoint());
  ASSERT_OK(txn->Put(handles[1], second, "second-index-tuple"));

  ReadOptions read_options;
  read_options.snapshot_csn = COMMITSEQNO_FIRST_NORMAL;
  read_options.xmin = 1;

  std::string value;
  ASSERT_OK(txn->Get(read_options, handles[1], first, &value));
  EXPECT_EQ(value, "first-index-tuple");
  ASSERT_OK(txn->Get(read_options, handles[1], second, &value));
  EXPECT_EQ(value, "second-index-tuple");

  std::array<Slice, 2> get_keys{Slice(first), Slice(second)};
  std::array<PinnableSlice, 2> get_values;
  std::array<Status, 2> get_statuses;
  txn->MultiGet(read_options, handles[1], get_keys.size(), get_keys.data(),
                get_values.data(), get_statuses.data(), false);
  ASSERT_OK(get_statuses[0]);
  ASSERT_OK(get_statuses[1]);
  EXPECT_EQ(get_values[0].ToString(), "first-index-tuple");
  EXPECT_EQ(get_values[1].ToString(), "second-index-tuple");

  std::unique_ptr<Iterator> txn_iterator(
      txn->GetIterator(read_options, handles[1]));
  ASSERT_NE(txn_iterator, nullptr);
  std::vector<std::string> txn_keys;
  for (txn_iterator->SeekToFirst(); txn_iterator->Valid();
       txn_iterator->Next()) {
    txn_keys.push_back(txn_iterator->key().ToString());
  }
  EXPECT_OK(txn_iterator->status());
  EXPECT_EQ(txn_keys, std::vector<std::string>({first, second}));
  txn_iterator.reset();

  // The transaction-local WriteBatchWithIndex is physically ordered by raw
  // identity, but scan bounds must retain the IndexTuple comparator's logical
  // equivalence class just like the persisted hash index iterator.
  std::unique_ptr<Iterator> seek_iterator(
      txn->GetIterator(read_options, handles[1]));
  seek_iterator->Seek(second);
  ASSERT_TRUE(seek_iterator->Valid());
  EXPECT_EQ(seek_iterator->key(), first);
  seek_iterator->SeekForPrev(first);
  ASSERT_TRUE(seek_iterator->Valid());
  EXPECT_EQ(seek_iterator->key(), second);
  seek_iterator.reset();

  ReadOptions bounded_read_options = read_options;
  const Slice lower_bound(second);
  const Slice upper_bound(range_limit);
  bounded_read_options.iterate_lower_bound = &lower_bound;
  bounded_read_options.iterate_upper_bound = &upper_bound;
  std::unique_ptr<Iterator> bounded_iterator(
      txn->GetIterator(bounded_read_options, handles[1]));
  std::vector<std::string> bounded_keys;
  for (bounded_iterator->SeekToFirst(); bounded_iterator->Valid();
       bounded_iterator->Next()) {
    bounded_keys.push_back(bounded_iterator->key().ToString());
  }
  EXPECT_OK(bounded_iterator->status());
  EXPECT_EQ(bounded_keys, std::vector<std::string>({first, second}));
  bounded_iterator.reset();

  ASSERT_OK(txn->SingleDelete(handles[1], first));
  EXPECT_TRUE(txn->Get(read_options, handles[1], first, &value).IsNotFound());
  ASSERT_OK(txn->Get(read_options, handles[1], second, &value));
  EXPECT_EQ(value, "second-index-tuple");

  std::unique_ptr<Iterator> post_delete_iterator(
      txn->GetIterator(read_options, handles[1]));
  ASSERT_NE(post_delete_iterator, nullptr);
  post_delete_iterator->SeekToFirst();
  ASSERT_TRUE(post_delete_iterator->Valid());
  EXPECT_EQ(post_delete_iterator->key(), second);
  post_delete_iterator->Next();
  EXPECT_FALSE(post_delete_iterator->Valid());
  EXPECT_OK(post_delete_iterator->status());
  post_delete_iterator.reset();

  ASSERT_OK(txn->Rollback());
  txn.reset();
  for (auto* handle : handles) {
    delete handle;
  }
}

TEST_F(HashCompactionIntegrationTest,
       GaussdbTxnIteratorOverlayIsLimitedToHashIndexCF) {
  Options options = NewOptions(/*hash_fanout=*/0);

  DB* bootstrap_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &bootstrap_raw));
  delete bootstrap_raw;

  TransactionDBOptions txn_options;
  txn_options.write_policy = GAUSSDB;
  txn_options.skip_concurrency_control = true;
  txn_options.get_oldest_xid_callback = [] { return kInvalidXid; };
  const std::vector<ColumnFamilyDescriptor> descriptors{
      {kDefaultColumnFamilyName, ColumnFamilyOptions(options)},
      {"index", ColumnFamilyOptions(options)}};
  std::vector<ColumnFamilyHandle*> handles;
  TransactionDB* txn_raw = nullptr;
  ASSERT_OK(TransactionDB::Open(DBOptions(options), txn_options, dbname_,
                                descriptors, &handles, &txn_raw));
  std::unique_ptr<TransactionDB> txn_db(txn_raw);
  ASSERT_EQ(handles.size(), 2U);

  TransactionOptions transaction_options;
  transaction_options.write_batch_flush_threshold = 0;
  std::unique_ptr<Transaction> txn(
      txn_db->BeginTransaction(WriteOptions(), transaction_options));
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(txn->SetName("1"));

  ReadOptions read_options;
  read_options.snapshot_csn = COMMITSEQNO_FIRST_NORMAL;
  read_options.xmin = 1;
  auto expect_no_batch_overlay = [&](ColumnFamilyHandle* column_family,
                                     const std::string& key) {
    ASSERT_OK(txn->Put(column_family, key, "value"));
    std::unique_ptr<Iterator> iterator(
        txn->GetIterator(read_options, column_family));
    ASSERT_NE(iterator, nullptr);
    iterator->Seek(key);
    EXPECT_FALSE(iterator->Valid());
    EXPECT_OK(iterator->status());
  };

  expect_no_batch_overlay(handles[0], "default-unflushed-write");
  expect_no_batch_overlay(handles[1], "native-index-unflushed-write");

  ASSERT_OK(txn->Rollback());
  txn.reset();
  for (auto* handle : handles) {
    delete handle;
  }
}

TEST_F(HashCompactionIntegrationTest,
       HashIteratorLowLevelEntrypointsAreNoOpsForOrdinaryCF) {
  Options options = NewOptions(/*hash_fanout=*/4);

  DB* db_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &db_raw));
  std::unique_ptr<DB> db(db_raw);

  auto* db_impl = dynamic_cast<DBImpl*>(db.get());
  ASSERT_NE(db_impl, nullptr);
  auto default_cfh = db_impl->GetColumnFamilyHandleUnlocked(0);
  ASSERT_NE(default_cfh, nullptr);
  auto* default_cfd =
      dynamic_cast<ColumnFamilyHandleImpl*>(default_cfh.get())->cfd();
  ASSERT_NE(default_cfd, nullptr);
  ASSERT_FALSE(UsesHashCompaction(default_cfd));

  const Slice lower_bound("ordinary-lower-bound");
  ReadOptions read_options;
  read_options.iterate_lower_bound = &lower_bound;
  read_options.tailing = true;
  read_options.total_order_seek = false;
  const ReadOptions physical_options =
      MakeHashIndexPhysicalReadOptions(read_options, default_cfd);
  ASSERT_EQ(physical_options.iterate_lower_bound,
            read_options.iterate_lower_bound);
  ASSERT_EQ(physical_options.tailing, read_options.tailing);
  ASSERT_EQ(physical_options.total_order_seek, read_options.total_order_seek);

  Iterator* physical = db->NewIterator(read_options, db->DefaultColumnFamily());
  Iterator* result = NewHashIndexIterator(read_options, default_cfd, nullptr,
                                          physical);
  ASSERT_NE(result, nullptr);
  ASSERT_EQ(result, physical);
  delete result;
}

TEST_F(HashCompactionIntegrationTest,
       ReopenRebuildsHashFiltersFromRouteShards) {
  auto block_cache = NewLRUCache(128 << 20);
  auto make_options = [&]() {
    Options options = NewOptions(/*hash_fanout=*/2, /*cache_bytes=*/128 << 20,
                                 /*enable_filters=*/true);
    BlockBasedTableOptions bbto;
    bbto.block_cache = block_cache;
    options.table_factory.reset(NewBlockBasedTableFactory(bbto));
    return options;
  };

  const std::string key = "reopen_hash_key";
  const uint32_t hash_value = HashKeyAdapter::GetHashValue(key);
  const uint64_t filter_key = HashKeyAdapter::MakeFilterKey(hash_value);

  {
    Options options = make_options();
    const uint32_t partition_id = HashTreeRouting::GlobalPartitionIndex(
        options.hash_fanout, /*level=*/0, hash_value);

    DB* db_raw = nullptr;
    ASSERT_OK(OpenIndexDB(options, &db_raw));
    std::unique_ptr<DB> db(db_raw);
    auto index_cf = GetIndexColumnFamily(db.get());
    ASSERT_NE(index_cf, nullptr);
    auto* db_impl = dynamic_cast<DBImpl*>(db.get());

    ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), key, "reopen_value"));
    ASSERT_OK(db->Flush(FlushOptions(), index_cf.get()));
    ASSERT_OK(db_impl->TEST_WaitForBackgroundWork());

    auto* cfd = GetDefaultCfd(db.get());
    ASSERT_NE(cfd, nullptr);
    ASSERT_NE(cfd->hash_cuckoo_filter_mgr(), nullptr);

    auto hash_filter_state = cfd->current()->hash_filter_state();
    ASSERT_NE(hash_filter_state, nullptr);

    KSE kse{};
    ASSERT_EQ(cfd->hash_cuckoo_filter_mgr()->LookupInFilter(
                  hash_filter_state, partition_id, filter_key, &kse),
              HashFilterLookupResult::kHit);
  }

  {
    Options options = make_options();
    const uint32_t partition_id = HashTreeRouting::GlobalPartitionIndex(
        options.hash_fanout, /*level=*/0, hash_value);

    DB* reopened_raw = nullptr;
    ASSERT_OK(OpenIndexDB(options, &reopened_raw));
    std::unique_ptr<DB> db(reopened_raw);
    auto index_cf = GetIndexColumnFamily(db.get());
    ASSERT_NE(index_cf, nullptr);

    auto* cfd = GetDefaultCfd(db.get());
    ASSERT_NE(cfd, nullptr);
    ASSERT_NE(cfd->hash_cuckoo_filter_mgr(), nullptr);

    auto hash_filter_state = cfd->current()->hash_filter_state();
    ASSERT_NE(hash_filter_state, nullptr);

    KSE kse{};
    ASSERT_EQ(cfd->hash_cuckoo_filter_mgr()->LookupInFilter(
                  hash_filter_state, partition_id, filter_key, &kse),
              HashFilterLookupResult::kHit);

    std::string value;
    ASSERT_OK(db->Get(ReadOptions(), index_cf.get(), key, &value));
    ASSERT_EQ(value, "reopen_value");
  }
}

TEST_F(HashCompactionIntegrationTest,
       ReopenRebuildKeepsLatestKSEForDuplicateKeys) {
  Options options = NewOptions(/*hash_fanout=*/4, /*cache_bytes=*/32 << 20,
                               /*enable_filters=*/true);

  const std::string key = "reopen_duplicate_hash_key";
  const uint32_t hash_value = HashKeyAdapter::GetHashValue(key);
  const uint32_t partition_id = HashTreeRouting::GlobalPartitionIndex(
      options.hash_fanout, /*level=*/0, hash_value);
  const uint64_t filter_key = HashKeyAdapter::MakeFilterKey(hash_value);

  KSE latest_kse{};
  {
    DB* db_raw = nullptr;
    ASSERT_OK(OpenIndexDB(options, &db_raw));
    std::unique_ptr<DB> db(db_raw);
    auto index_cf = GetIndexColumnFamily(db.get());
    ASSERT_NE(index_cf, nullptr);
    auto* db_impl = dynamic_cast<DBImpl*>(db.get());

    ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), key, "v1"));
    ASSERT_OK(db->Flush(FlushOptions(), index_cf.get()));
    ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), key, "v2"));
    ASSERT_OK(db->Flush(FlushOptions(), index_cf.get()));
    ASSERT_OK(db_impl->TEST_WaitForBackgroundWork());

    auto* cfd = GetDefaultCfd(db.get());
    ASSERT_NE(cfd, nullptr);
    ASSERT_NE(cfd->hash_cuckoo_filter_mgr(), nullptr);

    auto hash_filter_state = cfd->current()->hash_filter_state();
    ASSERT_NE(hash_filter_state, nullptr);

    KSE first_kse{};
    ASSERT_EQ(cfd->hash_cuckoo_filter_mgr()->LookupInFilter(
                  hash_filter_state, partition_id, filter_key, &first_kse),
              HashFilterLookupResult::kHit);

    ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), key, "v3"));
    ASSERT_OK(db->Flush(FlushOptions(), index_cf.get()));
    ASSERT_OK(db_impl->TEST_WaitForBackgroundWork());

    hash_filter_state = cfd->current()->hash_filter_state();
    ASSERT_NE(hash_filter_state, nullptr);
    ASSERT_EQ(cfd->hash_cuckoo_filter_mgr()->LookupInFilter(
                  hash_filter_state, partition_id, filter_key, &latest_kse),
              HashFilterLookupResult::kHit);
    ASSERT_NE(first_kse.value, latest_kse.value);
  }

  {
    DB* db_raw = nullptr;
    ASSERT_OK(OpenIndexDB(options, &db_raw));
    std::unique_ptr<DB> db(db_raw);
    auto index_cf = GetIndexColumnFamily(db.get());
    ASSERT_NE(index_cf, nullptr);

    auto* cfd = GetDefaultCfd(db.get());
    ASSERT_NE(cfd, nullptr);
    ASSERT_NE(cfd->hash_cuckoo_filter_mgr(), nullptr);

    auto hash_filter_state = cfd->current()->hash_filter_state();
    ASSERT_NE(hash_filter_state, nullptr);

    KSE rebuilt_kse{};
    // Route shards intentionally do not persist the full logical key. When
    // the same 32-bit hash appears in multiple SSTs, reopen cannot prove that
    // they are versions of one key rather than a hash collision. The rebuilt
    // state must force an ordinary lookup instead of publishing a potentially
    // unsafe direct route.
    ASSERT_EQ(cfd->hash_cuckoo_filter_mgr()->LookupInFilter(
                  hash_filter_state, partition_id, filter_key, &rebuilt_kse),
              HashFilterLookupResult::kUnavailable);

    std::string value;
    ASSERT_OK(db->Get(ReadOptions(), index_cf.get(), key, &value));
    ASSERT_EQ(value, "v3");
  }
}

TEST_F(HashCompactionIntegrationTest,
       ManifestSnapshotPreservesLogicalLevelsOnReopen) {
  Options options = NewOptions(/*hash_fanout=*/2, /*cache_bytes=*/32 << 20,
                               /*enable_filters=*/true);
  options.disable_auto_compactions = false;
  options.level0_file_num_compaction_trigger = 2;
  options.num_levels = 4;
  options.hash_cuckoo_filter_capacity_by_level.assign(3, 100000);
  options.max_manifest_file_size = 1;
  options.write_buffer_size = 32 << 10;
  options.target_file_size_base = 32 << 10;

  std::vector<size_t> counts_before_reopen;

  {
    DB* db_raw = nullptr;
    ASSERT_OK(OpenIndexDB(options, &db_raw));
    std::unique_ptr<DB> db(db_raw);
    auto index_cf = GetIndexColumnFamily(db.get());
    ASSERT_NE(index_cf, nullptr);
    auto* db_impl = dynamic_cast<DBImpl*>(db.get());

    for (int round = 0; round < 6; ++round) {
      for (int key_idx = 0; key_idx < 64; ++key_idx) {
        ASSERT_OK(db->Put(WriteOptions(), index_cf.get(),
                          "manifest_key_" + std::to_string(key_idx),
                          "value_" + std::to_string(round)));
      }
      ASSERT_OK(db->Flush(FlushOptions(), index_cf.get()));
    }

    ASSERT_OK(db_impl->TEST_WaitForCompact());

    auto* cfd = GetDefaultCfd(db.get());
    ASSERT_NE(cfd, nullptr);
    ASSERT_NE(cfd->hash_cuckoo_filter_mgr(), nullptr);
    auto hash_filter_state = cfd->current()->hash_filter_state();
    ASSERT_NE(hash_filter_state, nullptr);
    std::string value;
    ASSERT_OK(db->Get(ReadOptions(), index_cf.get(), "manifest_key_0", &value));
    ASSERT_EQ(value, "value_5");

    counts_before_reopen = CountFilesByLogicalLevel(db.get());
    ASSERT_EQ(counts_before_reopen.size(),
              static_cast<size_t>(options.num_levels));
    ASSERT_GT(counts_before_reopen[1] + counts_before_reopen[2] +
                  counts_before_reopen[3],
              0u);
  }

  {
    DB* db_raw = nullptr;
    ASSERT_OK(OpenIndexDB(options, &db_raw));
    std::unique_ptr<DB> db(db_raw);
    auto index_cf = GetIndexColumnFamily(db.get());
    ASSERT_NE(index_cf, nullptr);

    ASSERT_EQ(CountFilesByLogicalLevel(db.get()), counts_before_reopen);

    std::string value;
    ASSERT_OK(db->Get(ReadOptions(), index_cf.get(), "manifest_key_0", &value));
    ASSERT_EQ(value, "value_5");
  }
}

TEST_F(HashCompactionIntegrationTest,
       ReopenWithoutRouteShardsLeavesHashFiltersEmpty) {
  const std::string key = "missing_route_shard_key";
  const uint32_t hash_value = HashKeyAdapter::GetHashValue(key);
  const uint32_t partition_id = HashTreeRouting::GlobalPartitionIndex(
      /*fanout=*/2, /*level=*/0, hash_value);
  const uint64_t filter_key = HashKeyAdapter::MakeFilterKey(hash_value);

  {
    Options options = NewOptions(/*hash_fanout=*/2, /*cache_bytes=*/32 << 20,
                                 /*enable_filters=*/false);
    options.hash_cuckoo_filter_enabled = false;
    options.hash_cuckoo_filter_capacity_by_level.clear();
    DB* db_raw = nullptr;
    ASSERT_OK(OpenIndexDB(options, &db_raw));
    std::unique_ptr<DB> db(db_raw);
    auto index_cf = GetIndexColumnFamily(db.get());
    ASSERT_NE(index_cf, nullptr);

    ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), key, "value"));
    ASSERT_OK(db->Flush(FlushOptions(), index_cf.get()));
  }

  {
    Options options = NewOptions(/*hash_fanout=*/2, /*cache_bytes=*/32 << 20,
                                 /*enable_filters=*/true);
    DB* db_raw = nullptr;
    ASSERT_OK(OpenIndexDB(options, &db_raw));
    std::unique_ptr<DB> db(db_raw);
    auto index_cf = GetIndexColumnFamily(db.get());
    ASSERT_NE(index_cf, nullptr);

    auto* cfd = GetDefaultCfd(db.get());
    ASSERT_NE(cfd, nullptr);
    ASSERT_NE(cfd->hash_cuckoo_filter_mgr(), nullptr);

    auto hash_filter_state = cfd->current()->hash_filter_state();
    ASSERT_NE(hash_filter_state, nullptr);
    const HashFilterMemoryStats memory_stats =
        HashCuckooFilterManager::GetVersionStateMemoryStats(hash_filter_state);
    ASSERT_EQ(memory_stats.filter_partitions, 0U);
    ASSERT_EQ(memory_stats.filter_entries, 0U);

    KSE kse{};
    ASSERT_EQ(cfd->hash_cuckoo_filter_mgr()->LookupInFilter(
                  hash_filter_state, partition_id, filter_key, &kse),
              HashFilterLookupResult::kMiss);
    ASSERT_FALSE(hash_filter_state->IsPartitionMissAuthoritative(partition_id));

    std::string value;
    ASSERT_OK(db->Get(ReadOptions(), index_cf.get(), key, &value));
    ASSERT_EQ(value, "value");
  }

}

TEST_F(HashCompactionIntegrationTest,
       ColdHashRouteDirectOpenDoesNotCreateIndexOrFilterReaders) {
  Options options = NewOptions(/*hash_fanout=*/2, /*cache_bytes=*/32 << 20,
                               /*enable_filters=*/true);
  options.num_levels = 3;
  options.hash_cuckoo_filter_capacity_by_level.assign(2, 100000);

  const std::string key = "direct_only_cold_open_key";
  const std::string expected_value = "direct_only_cold_open_value";
  const uint32_t hash_value = HashKeyAdapter::GetHashValue(key);
  const uint64_t filter_key = HashKeyAdapter::MakeFilterKey(hash_value);

  {
    DB* db_raw = nullptr;
    ASSERT_OK(OpenIndexDB(options, &db_raw));
    std::unique_ptr<DB> db(db_raw);
    auto index_cf = GetIndexColumnFamily(db.get());
    ASSERT_NE(index_cf, nullptr);

    ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), key, expected_value));
    ASSERT_OK(db->Flush(FlushOptions(), index_cf.get()));
  }

  std::atomic<uint32_t> direct_open_begin{0};
  std::atomic<uint32_t> direct_open_end{0};
  std::atomic<uint32_t> direct_data_block_get{0};
  std::atomic<uint32_t> tail_prefetch{0};
  std::atomic<uint32_t> create_index_reader{0};
  std::atomic<uint32_t> create_filter_reader{0};

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->SetCallBack(
      "BlockBasedTable::Open::HashRouteDirectOnly:Begin",
      [&](void*) { direct_open_begin.fetch_add(1, std::memory_order_relaxed); });
  SyncPoint::GetInstance()->SetCallBack(
      "BlockBasedTable::Open::HashRouteDirectOnly:End",
      [&](void*) { direct_open_end.fetch_add(1, std::memory_order_relaxed); });
  SyncPoint::GetInstance()->SetCallBack(
      "BlockBasedTable::GetFromHashRouteDataBlock:Begin",
      [&](void*) {
        direct_data_block_get.fetch_add(1, std::memory_order_relaxed);
      });
  SyncPoint::GetInstance()->SetCallBack(
      "BlockBasedTable::Open::TailPrefetchLen",
      [&](void*) { tail_prefetch.fetch_add(1, std::memory_order_relaxed); });
  SyncPoint::GetInstance()->SetCallBack(
      "BlockBasedTable::PrefetchIndexAndFilterBlocks:"
      "BeforeCreateIndexReader",
      [&](void*) {
        create_index_reader.fetch_add(1, std::memory_order_relaxed);
      });
  SyncPoint::GetInstance()->SetCallBack(
      "BlockBasedTable::PrefetchIndexAndFilterBlocks:"
      "BeforeCreateFilterBlockReader",
      [&](void*) {
        create_filter_reader.fetch_add(1, std::memory_order_relaxed);
      });
  SyncPoint::GetInstance()->EnableProcessing();

  DB* reopened_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &reopened_raw));
  std::unique_ptr<DB> db(reopened_raw);
  auto index_cf = GetIndexColumnFamily(db.get());
  ASSERT_NE(index_cf, nullptr);

  auto* cfd = GetDefaultCfd(db.get());
  ASSERT_NE(cfd, nullptr);
  ASSERT_NE(cfd->hash_cuckoo_filter_mgr(), nullptr);
  auto hash_filter_state = cfd->current()->hash_filter_state();
  ASSERT_NE(hash_filter_state, nullptr);

  const uint32_t partition_id = HashTreeRouting::GlobalPartitionIndex(
      options.hash_fanout, /*level=*/0, hash_value);
  KSE kse{};
  uint16_t block_ordinal = kHashInvalidBlockOrdinal;
  ASSERT_EQ(cfd->hash_cuckoo_filter_mgr()->LookupInFilter(
                hash_filter_state, partition_id, filter_key, &kse,
                &block_ordinal),
            HashFilterLookupResult::kHit);
  ASSERT_NE(block_ordinal, kHashInvalidBlockOrdinal);

  std::string value;
  ASSERT_OK(db->Get(ReadOptions(), index_cf.get(), key, &value));
  ASSERT_EQ(value, expected_value);

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_GT(direct_open_begin.load(std::memory_order_relaxed), 0U);
  ASSERT_GT(direct_open_end.load(std::memory_order_relaxed), 0U);
  ASSERT_GT(direct_data_block_get.load(std::memory_order_relaxed), 0U);
  ASSERT_EQ(tail_prefetch.load(std::memory_order_relaxed), 0U);
  ASSERT_EQ(create_index_reader.load(std::memory_order_relaxed), 0U);
  ASSERT_EQ(create_filter_reader.load(std::memory_order_relaxed), 0U);
}

TEST_F(HashCompactionIntegrationTest,
       HashRouteReadsCurrentInputWhileItIsBeingCompacted) {
  Options options = NewOptions(/*hash_fanout=*/4, /*cache_bytes=*/32 << 20,
                               /*enable_filters=*/true);

  DB* db_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &db_raw));
  std::unique_ptr<DB> db(db_raw);
  auto index_cf = GetIndexColumnFamily(db.get());
  ASSERT_NE(index_cf, nullptr);

  const std::string key = "compacting_input_route_key";
  const std::string expected_value = "compacting_input_route_value";
  ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), key, expected_value));
  ASSERT_OK(db->Flush(FlushOptions(), index_cf.get()));

  auto* cfd = GetDefaultCfd(db.get());
  ASSERT_NE(cfd, nullptr);
  auto* storage_info = cfd->current()->storage_info();
  ASSERT_NE(storage_info, nullptr);
  const auto& level_zero_files = storage_info->LevelFiles(0);
  ASSERT_EQ(level_zero_files.size(), 1U);
  FileMetaData* input_file = level_zero_files.front();
  ASSERT_NE(input_file, nullptr);

  std::atomic<uint32_t> direct_route_reads{0};
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->SetCallBack(
      "BlockBasedTable::GetFromHashRouteDataBlock:Begin",
      [&](void*) {
        direct_route_reads.fetch_add(1, std::memory_order_relaxed);
      });
  SyncPoint::GetInstance()->EnableProcessing();

  // Compaction does not mutate its inputs. Until a new Version is installed,
  // the input file and its route entry remain the current read view.
  input_file->being_compacted = true;
  std::string value;
  const Status s = db->Get(ReadOptions(), index_cf.get(), key, &value);
  input_file->being_compacted = false;

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_OK(s);
  ASSERT_EQ(value, expected_value);
  ASSERT_GT(direct_route_reads.load(std::memory_order_relaxed), 0U);
}

TEST_F(HashCompactionIntegrationTest,
       OverflowBucketMissesKeepOrdinaryMissesAuthoritative) {
  Options options = NewOptions(/*hash_fanout=*/2, /*cache_bytes=*/32 << 20,
                               /*enable_filters=*/true);
  // Keep one non-bottom route level here so the test exercises bucket
  // fallback without making exact-route probe generation depend on multiple
  // independent small encoding domains.
  options.num_levels = 2;
  options.hash_cuckoo_filter_capacity_by_level.assign(1, 4096);

  DB* db_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &db_raw));
  std::unique_ptr<DB> db(db_raw);
  auto index_cf = GetIndexColumnFamily(db.get());
  ASSERT_NE(index_cf, nullptr);
  auto* db_impl = dynamic_cast<DBImpl*>(db.get());
  ASSERT_NE(db_impl, nullptr);

  constexpr int kNumKeys = 16384;
  std::vector<std::string> inserted_keys;
  inserted_keys.reserve(kNumKeys);
  for (int i = 0; i < kNumKeys; ++i) {
    inserted_keys.emplace_back("overflow_probe_seed_" + std::to_string(i));
    ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), inserted_keys.back(),
                      "value_" + std::to_string(i)));
  }

  ASSERT_OK(db->Flush(FlushOptions(), index_cf.get()));
  ASSERT_OK(db_impl->TEST_WaitForBackgroundWork());

  auto* cfd = GetDefaultCfd(db.get());
  ASSERT_NE(cfd, nullptr);
  ASSERT_NE(cfd->hash_cuckoo_filter_mgr(), nullptr);

  auto hash_filter_state = cfd->current()->hash_filter_state();
  ASSERT_NE(hash_filter_state, nullptr);
  const uint32_t level0_partition_id = HashTreeRouting::EncodePartitionId(
      /*level=*/0, /*bucket_index=*/0);
  const size_t bucket_miss_bucket_count =
      hash_filter_state->BucketMissBucketCount(level0_partition_id);
  ASSERT_GT(bucket_miss_bucket_count, 0U);

  const auto* filter_mgr = cfd->hash_cuckoo_filter_mgr();

  bool found_overflow_bucket = false;
  for (const auto& key : inserted_keys) {
    const uint32_t hash_value = HashKeyAdapter::GetHashValue(key);
    const uint64_t filter_key = HashKeyAdapter::MakeFilterKey(hash_value);
    for (uint32_t logical_level = 0;
         logical_level + 1 < static_cast<uint32_t>(options.num_levels);
         ++logical_level) {
      const uint32_t partition_id = HashTreeRouting::GlobalPartitionIndex(
          options.hash_fanout, logical_level, hash_value);
      if (!hash_filter_state->IsBucketMissAuthoritative(partition_id,
                                                        filter_key)) {
        found_overflow_bucket = true;
        break;
      }
    }
    if (found_overflow_bucket) {
      break;
    }
  }
  ASSERT_TRUE(found_overflow_bucket);

  struct ProbeKey {
    std::string key;
    uint32_t hash_value = 0;
    uint64_t filter_key = 0;
  };

  const auto find_probe_key =
      [&](const std::string& prefix, const size_t target_bucket,
          const bool bucket_authoritative) -> ProbeKey {
    for (uint32_t i = 0; i < 200000; ++i) {
      ProbeKey candidate;
      candidate.key = prefix + std::to_string(i);
      candidate.hash_value = HashKeyAdapter::GetHashValue(candidate.key);
      candidate.filter_key =
          HashKeyAdapter::MakeFilterKey(candidate.hash_value);
      if (target_bucket != bucket_miss_bucket_count &&
          candidate.filter_key % bucket_miss_bucket_count !=
              target_bucket) {
        continue;
      }

      bool all_levels_authoritative = true;
      bool all_levels_miss = true;
      bool has_overflow_bucket = false;
      for (uint32_t logical_level = 0;
           logical_level + 1 < static_cast<uint32_t>(options.num_levels);
           ++logical_level) {
        const uint32_t partition_id = HashTreeRouting::GlobalPartitionIndex(
            options.hash_fanout, logical_level, candidate.hash_value);
        if (!hash_filter_state->IsPartitionMissAuthoritative(partition_id)) {
          all_levels_authoritative = false;
          break;
        }
        if (!hash_filter_state->IsBucketMissAuthoritative(
                partition_id, candidate.filter_key)) {
          has_overflow_bucket = true;
        }
        const auto lookup_result = filter_mgr->LookupInFilter(
            hash_filter_state, partition_id, candidate.filter_key, nullptr);
        if (lookup_result != HashFilterLookupResult::kMiss) {
          all_levels_miss = false;
          break;
        }
      }

      if (all_levels_authoritative && all_levels_miss &&
          ((bucket_authoritative && !has_overflow_bucket) ||
           (!bucket_authoritative && has_overflow_bucket))) {
        return candidate;
      }
    }
    return {};
  };

  const ProbeKey overflow_probe = find_probe_key(
      "overflow_probe_", bucket_miss_bucket_count,
      /*bucket_authoritative=*/false);
  ASSERT_FALSE(overflow_probe.key.empty());

  const ProbeKey ordinary_probe = find_probe_key(
      "ordinary_probe_", bucket_miss_bucket_count,
      /*bucket_authoritative=*/true);
  ASSERT_FALSE(ordinary_probe.key.empty());

  std::string value;
  ASSERT_TRUE(
      db->Get(ReadOptions(), index_cf.get(), overflow_probe.key, &value)
          .IsNotFound());

  ASSERT_TRUE(
      db->Get(ReadOptions(), index_cf.get(), ordinary_probe.key, &value)
          .IsNotFound());
}

TEST_F(HashCompactionIntegrationTest,
       HashFastPathBottomOnlyProbeAndFallbackSemantics) {
  Options options = NewOptions(/*hash_fanout=*/2, /*cache_bytes=*/32 << 20,
                               /*enable_filters=*/true);
  options.num_levels = 3;
  options.hash_cuckoo_filter_capacity_by_level.assign(2, 256);
  options.disable_auto_compactions = false;
  options.level0_file_num_compaction_trigger = 2;

  DB* db_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &db_raw));
  std::unique_ptr<DB> db(db_raw);
  auto index_cf = GetIndexColumnFamily(db.get());
  ASSERT_NE(index_cf, nullptr);
  auto* db_impl = dynamic_cast<DBImpl*>(db.get());
  ASSERT_NE(db_impl, nullptr);

  // Build enough historical files/data distribution to have both:
  // 1) authoritative non-bottom misses,
  // 2) overflow buckets that force fallback.
  constexpr int kNumSeeds = 1024;
  std::vector<std::string> inserted_keys;
  inserted_keys.reserve(kNumSeeds);
  for (int i = 0; i < kNumSeeds; ++i) {
    inserted_keys.emplace_back("semantics_seed_" + std::to_string(i));
    ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), inserted_keys.back(),
                      "seed_value_" + std::to_string(i)));
  }
  ASSERT_OK(db->Flush(FlushOptions(), index_cf.get()));

  // Force one key's latest version to route from bottom while non-bottom filters
  // can return authoritative miss.
  const std::string present_key = "semantics_present_bottom_key";
  for (int version = 1; version <= 4; ++version) {
    ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), present_key,
                      "value_" + std::to_string(version)));
    ASSERT_OK(db->Flush(FlushOptions(), index_cf.get()));
  }
  ASSERT_OK(db_impl->TEST_WaitForCompact());
  ASSERT_OK(db_impl->TEST_WaitForBackgroundWork());

  // Hash compaction keeps every SST in physical L0 and advances files through
  // logical levels. The automatic hash picker above has produced Bottom data;
  // a native TEST_CompactRange would instead create an invalid physical-L1
  // layout and must not be used as test setup here.

  auto* cfd = GetDefaultCfd(db.get());
  ASSERT_NE(cfd, nullptr);
  auto* filter_mgr = cfd->hash_cuckoo_filter_mgr();
  ASSERT_NE(filter_mgr, nullptr);
  auto hash_filter_state = cfd->current()->hash_filter_state();
  ASSERT_NE(hash_filter_state, nullptr);

  const uint32_t kBottomLevel = static_cast<uint32_t>(options.num_levels - 1);

  const auto classify_probe_levels = [&](const std::vector<uint32_t>& levels,
                                         bool* touched_non_bottom,
                                         bool* touched_bottom) {
    *touched_non_bottom = false;
    *touched_bottom = false;
    for (uint32_t level : levels) {
      if (level == kBottomLevel) {
        *touched_bottom = true;
      } else if (level < kBottomLevel) {
        *touched_non_bottom = true;
      }
    }
  };

  const auto bottom_has_candidate_for_key = [&](const std::string& key) {
    const auto* storage_info = cfd->current()->storage_info();
    if (storage_info == nullptr) {
      return false;
    }
    const uint32_t hash_value = HashKeyAdapter::GetHashValue(key);
    const uint32_t bottom_partition_id = HashTreeRouting::GlobalPartitionIndex(
        options.hash_fanout, kBottomLevel, hash_value);
    const auto& files_by_partition = storage_info->FilesByPartition();
    const auto it = files_by_partition.find(bottom_partition_id);
    if (it == files_by_partition.end() || it->second.empty()) {
      return false;
    }

    const Comparator* user_comparator =
        cfd->internal_comparator().user_comparator();
    const Slice user_key(key);
    const auto file_it = std::lower_bound(
        it->second.begin(), it->second.end(), user_key,
        [user_comparator](const FileMetaData* file, const Slice& target_key) {
          return user_comparator->CompareWithoutTimestamp(
                     file->largest.user_key(), target_key) < 0;
        });
    if (file_it == it->second.end()) {
      return false;
    }
    return user_comparator->CompareWithoutTimestamp(
               (*file_it)->smallest.user_key(), user_key) <= 0;
  };

  const auto check_non_bottom_miss_authoritative =
      [&](const std::string& key, bool expect_bucket_authoritative,
          bool* has_overflow_bucket) {
    const uint32_t hash_value = HashKeyAdapter::GetHashValue(key);
    const uint64_t filter_key = HashKeyAdapter::MakeFilterKey(hash_value);
    KSE kse{};
    *has_overflow_bucket = false;
    for (uint32_t logical_level = 0; logical_level < kBottomLevel;
         ++logical_level) {
      const uint32_t partition_id = HashTreeRouting::GlobalPartitionIndex(
          options.hash_fanout, logical_level, hash_value);
      if (!hash_filter_state->IsPartitionMissAuthoritative(partition_id)) {
        return false;
      }
      const bool bucket_authoritative = hash_filter_state->IsBucketMissAuthoritative(
          partition_id, filter_key);
      if (!bucket_authoritative) {
        *has_overflow_bucket = true;
      }
      if (expect_bucket_authoritative && !bucket_authoritative) {
        return false;
      }
      if (filter_mgr->LookupInFilter(hash_filter_state, partition_id, filter_key,
                                     &kse) != HashFilterLookupResult::kMiss) {
        return false;
      }
    }
    if (!expect_bucket_authoritative && !*has_overflow_bucket) {
      return false;
    }
    return true;
  };

  std::vector<uint32_t> probe_levels;
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->SetCallBack(
      "Version::Get::ProbeFile",
      [&](void* arg) {
        auto* file_meta = static_cast<FileMetaData*>(arg);
        ASSERT_NE(file_meta, nullptr);
        probe_levels.push_back(static_cast<uint32_t>(file_meta->logical_level));
      });
  SyncPoint::GetInstance()->EnableProcessing();

  const auto run_get_and_capture = [&](const std::string& key, Status* s,
                                       std::string* value) {
    probe_levels.clear();
    *s = db->Get(ReadOptions(), index_cf.get(), key, value);
  };

  // Choose an existing key that satisfies non-bottom authoritative miss and
  // bucket-authoritative requirements.
  std::unordered_map<std::string, std::string> expected_values;
  for (int i = 0; i < kNumSeeds; ++i) {
    expected_values.emplace(inserted_keys[static_cast<size_t>(i)],
                            "seed_value_" + std::to_string(i));
  }
  expected_values[present_key] = "value_4";

  std::string authoritative_present_key;
  {
    for (const auto& [key, ignored_value] : expected_values) {
      (void)ignored_value;
      bool has_overflow_bucket = false;
      if (check_non_bottom_miss_authoritative(
              key, /*expect_bucket_authoritative=*/true,
              &has_overflow_bucket)) {
        authoritative_present_key = key;
        break;
      }
    }
    ASSERT_FALSE(authoritative_present_key.empty());
  }

  // 1) non-bottom authoritative miss + bottom candidate exists + key exists:
  // should find key, and should not probe non-bottom files.
  {
    bool has_overflow_bucket = false;
    ASSERT_TRUE(check_non_bottom_miss_authoritative(
        authoritative_present_key, /*expect_bucket_authoritative=*/true,
        &has_overflow_bucket));
    ASSERT_FALSE(has_overflow_bucket);

    Status s;
    std::string value;
    run_get_and_capture(authoritative_present_key, &s, &value);
    ASSERT_OK(s);
    ASSERT_EQ(value, expected_values[authoritative_present_key]);

    bool touched_non_bottom = false;
    bool touched_bottom = false;
    classify_probe_levels(probe_levels, &touched_non_bottom, &touched_bottom);
    ASSERT_FALSE(touched_non_bottom);
    ASSERT_TRUE(touched_bottom);
  }

  // 2) non-bottom authoritative miss + bottom candidate exists + key missing:
  // should return NotFound, and should not probe non-bottom files.
  std::string missing_with_bottom_candidate;
  {
    for (uint32_t i = 0; i < 500000; ++i) {
      const std::string candidate =
          "semantics_missing_with_bottom_candidate_" + std::to_string(i);
      bool has_overflow_bucket = false;
      if (!check_non_bottom_miss_authoritative(
              candidate, /*expect_bucket_authoritative=*/true,
              &has_overflow_bucket)) {
        continue;
      }
      Status s;
      std::string value;
      run_get_and_capture(candidate, &s, &value);
      if (!s.IsNotFound()) {
        continue;
      }
      bool touched_non_bottom = false;
      bool touched_bottom = false;
      classify_probe_levels(probe_levels, &touched_non_bottom, &touched_bottom);
      if (!touched_non_bottom && touched_bottom) {
        missing_with_bottom_candidate = candidate;
        break;
      }
    }
    ASSERT_FALSE(missing_with_bottom_candidate.empty());
  }

  // 3) non-bottom authoritative miss + no bottom candidate:
  // should return NotFound directly without probing non-bottom.
  std::string missing_without_bottom_candidate;
  {
    for (uint32_t i = 0; i < 500000; ++i) {
      const std::string candidate =
          "semantics_missing_without_bottom_candidate_" + std::to_string(i);
      bool has_overflow_bucket = false;
      if (!check_non_bottom_miss_authoritative(
              candidate, /*expect_bucket_authoritative=*/true,
              &has_overflow_bucket)) {
        continue;
      }
      Status s;
      std::string value;
      run_get_and_capture(candidate, &s, &value);
      if (!s.IsNotFound()) {
        continue;
      }
      bool touched_non_bottom = false;
      bool touched_bottom = false;
      classify_probe_levels(probe_levels, &touched_non_bottom, &touched_bottom);
      if (!touched_non_bottom && !touched_bottom) {
        missing_without_bottom_candidate = candidate;
        break;
      }
    }
    ASSERT_FALSE(missing_without_bottom_candidate.empty());
  }

  // 4) non-bottom overflow (not authoritative miss):
  // should fallback to probe non-bottom, and if bottom has candidate it should
  // also probe bottom candidate.
  std::string overflow_fallback_key;
  {
    for (uint32_t i = 0; i < 500000; ++i) {
      const std::string candidate = "semantics_overflow_fallback_" +
                                    std::to_string(i);
      bool has_overflow_bucket = false;
      if (!check_non_bottom_miss_authoritative(
              candidate, /*expect_bucket_authoritative=*/false,
              &has_overflow_bucket)) {
        continue;
      }
      Status s;
      std::string value;
      run_get_and_capture(candidate, &s, &value);
      if (!s.IsNotFound()) {
        continue;
      }
      bool touched_non_bottom = false;
      bool touched_bottom = false;
      classify_probe_levels(probe_levels, &touched_non_bottom, &touched_bottom);
      if (touched_non_bottom) {
        overflow_fallback_key = candidate;
        // If bottom has a candidate file for this key, fallback should probe it.
        // If no candidate exists, it should not probe bottom.
        ASSERT_EQ(bottom_has_candidate_for_key(candidate), touched_bottom);
        break;
      }
    }
    ASSERT_FALSE(overflow_fallback_key.empty());
  }

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

TEST_F(HashCompactionIntegrationTest, RecoveryReplaysHashEncodedWrites) {
  Options options = NewOptions(/*hash_fanout=*/4);
  options.avoid_flush_during_shutdown = true;
  options.write_buffer_size = 64 << 20;

  constexpr int kNumKeys = 256;

  {
    DB* db_raw = nullptr;
    ASSERT_OK(OpenIndexDB(options, &db_raw));
    std::unique_ptr<DB> db(db_raw);
    auto index_cf = GetIndexColumnFamily(db.get());
    ASSERT_NE(index_cf, nullptr);

    for (int i = 0; i < kNumKeys; ++i) {
      ASSERT_OK(db->Put(WriteOptions(), index_cf.get(),
                        "recovery_key_" + std::to_string(i),
                        "value_" + std::to_string(i)));
    }

    index_cf.reset();
    ASSERT_OK(db->Close());
  }

  {
    DB* db_raw = nullptr;
    ASSERT_OK(OpenIndexDB(options, &db_raw));
    std::unique_ptr<DB> db(db_raw);
    auto index_cf = GetIndexColumnFamily(db.get());
    ASSERT_NE(index_cf, nullptr);

    for (int i = 0; i < kNumKeys; ++i) {
      std::string value;
      ASSERT_OK(db->Get(ReadOptions(), index_cf.get(),
                        "recovery_key_" + std::to_string(i), &value));
      ASSERT_EQ(value, "value_" + std::to_string(i));
    }
  }
}

TEST_F(HashCompactionIntegrationTest, DuplicateKeyFlushKeepsLatestKSE) {
  Options options = NewOptions(/*hash_fanout=*/4, /*cache_bytes=*/32 << 20,
                               /*enable_filters=*/true);

  DB* db_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &db_raw));
  std::unique_ptr<DB> db(db_raw);
  auto index_cf = GetIndexColumnFamily(db.get());
  ASSERT_NE(index_cf, nullptr);

  const std::string key = "dup_key";
  ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), key, "v1"));
  ASSERT_OK(db->Flush(FlushOptions(), index_cf.get()));

  auto* cfd = GetDefaultCfd(db.get());
  ASSERT_NE(cfd, nullptr);
  ASSERT_NE(cfd->hash_cuckoo_filter_mgr(), nullptr);

  const uint32_t hash_value = HashKeyAdapter::GetHashValue(key);
  const uint32_t partition_id = HashTreeRouting::GlobalPartitionIndex(
      options.hash_fanout, /*level=*/0, hash_value);
  const uint64_t filter_key = HashKeyAdapter::MakeFilterKey(hash_value);

  auto hash_filter_state = cfd->current()->hash_filter_state();
  ASSERT_NE(hash_filter_state, nullptr);

  KSE first_kse{};
  ASSERT_EQ(cfd->hash_cuckoo_filter_mgr()->LookupInFilter(
                hash_filter_state, partition_id, filter_key, &first_kse),
            HashFilterLookupResult::kHit);

  ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), key, "v2"));
  ASSERT_OK(db->Flush(FlushOptions(), index_cf.get()));

  hash_filter_state = cfd->current()->hash_filter_state();
  ASSERT_NE(hash_filter_state, nullptr);

  KSE second_kse{};
  ASSERT_EQ(cfd->hash_cuckoo_filter_mgr()->LookupInFilter(
                hash_filter_state, partition_id, filter_key, &second_kse),
            HashFilterLookupResult::kHit);
  ASSERT_NE(first_kse.value, second_kse.value);

  std::string value;
  ASSERT_OK(db->Get(ReadOptions(), index_cf.get(), key, &value));
  ASSERT_EQ(value, "v2");
}

TEST_F(HashCompactionIntegrationTest,
       SnapshotRetainedDuplicateInOneSstKeepsNewestRouteBlock) {
  Options options = NewOptions(/*hash_fanout=*/4, /*cache_bytes=*/32 << 20,
                               /*enable_filters=*/true);
  BlockBasedTableOptions bbto;
  bbto.block_size = 1024;
  bbto.block_cache = NewLRUCache(32 << 20);
  options.table_factory.reset(NewBlockBasedTableFactory(bbto));

  DB* db_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &db_raw));
  std::unique_ptr<DB> db(db_raw);
  auto index_cf = GetIndexColumnFamily(db.get());
  ASSERT_NE(index_cf, nullptr);

  const std::string key = "duplicate_key_in_one_sst";
  const std::string older_value(4096, 'a');
  const std::string newer_value(4096, 'b');

  ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), key, older_value));
  const Snapshot* snapshot = db->GetSnapshot();
  ASSERT_NE(snapshot, nullptr);
  ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), key, newer_value));
  ASSERT_OK(db->Flush(FlushOptions(), index_cf.get()));

  // The active snapshot makes the flush retain both internal versions. They
  // span data blocks, so a route to the later (older) record would return the
  // wrong value on a latest read.
  std::string value;
  ASSERT_OK(db->Get(ReadOptions(), index_cf.get(), key, &value));
  ASSERT_EQ(value, newer_value);

  db->ReleaseSnapshot(snapshot);
}

TEST_F(HashCompactionIntegrationTest,
       NonBottomCompactionOnlyMovesEntriesFromSelectedOldestFiles) {
  Options options = NewOptions(/*hash_fanout=*/2, /*cache_bytes=*/32 << 20,
                               /*enable_filters=*/true);
  options.num_levels = 4;
  options.hash_cuckoo_filter_capacity_by_level.assign(3, 100000);
  options.level0_file_num_compaction_trigger = 2;

  DB* db_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &db_raw));
  std::unique_ptr<DB> db(db_raw);
  auto index_cf = GetIndexColumnFamily(db.get());
  ASSERT_NE(index_cf, nullptr);
  auto* db_impl = static_cast<DBImpl*>(db.get());

  auto find_key_on_leftmost_l0_path = [](const std::string& prefix) {
    for (uint32_t i = 0; i < 100000; ++i) {
      const std::string candidate = prefix + std::to_string(i);
      if ((HashKeyAdapter::GetHashValue(candidate) >> 31) == 0) {
        return candidate;
      }
    }
    return std::string();
  };

  const std::string compacted_only_key =
      find_key_on_leftmost_l0_path("compacted_only_");
  const std::string latest_l0_key = find_key_on_leftmost_l0_path("latest_l0_");
  ASSERT_FALSE(compacted_only_key.empty());
  ASSERT_FALSE(latest_l0_key.empty());

  ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), compacted_only_key,
                    "older_only"));
  ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), latest_l0_key, "v1"));
  ASSERT_OK(db->Flush(FlushOptions(), index_cf.get()));

  ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), latest_l0_key, "v2"));
  ASSERT_OK(db->Flush(FlushOptions(), index_cf.get()));

  ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), latest_l0_key, "v3"));
  ASSERT_OK(db->Flush(FlushOptions(), index_cf.get()));

  auto* cfd = GetDefaultCfd(db.get());
  ASSERT_NE(cfd, nullptr);
  ASSERT_NE(cfd->hash_cuckoo_filter_mgr(), nullptr);

  const uint32_t compacted_only_hash =
      HashKeyAdapter::GetHashValue(compacted_only_key);
  const uint32_t latest_l0_hash = HashKeyAdapter::GetHashValue(latest_l0_key);
  const uint64_t compacted_only_filter_key =
      HashKeyAdapter::MakeFilterKey(compacted_only_hash);
  const uint64_t latest_l0_filter_key =
      HashKeyAdapter::MakeFilterKey(latest_l0_hash);
  const uint32_t compacted_only_l0_partition_id =
      HashTreeRouting::GlobalPartitionIndex(options.hash_fanout, /*level=*/0,
                                            compacted_only_hash);
  const uint32_t compacted_only_l1_partition_id =
      HashTreeRouting::GlobalPartitionIndex(options.hash_fanout, /*level=*/1,
                                            compacted_only_hash);
  const uint32_t latest_l0_partition_id = HashTreeRouting::GlobalPartitionIndex(
      options.hash_fanout, /*level=*/0, latest_l0_hash);
  const uint32_t latest_l1_partition_id = HashTreeRouting::GlobalPartitionIndex(
      options.hash_fanout, /*level=*/1, latest_l0_hash);

  ASSERT_EQ(compacted_only_l0_partition_id, latest_l0_partition_id);

  auto hash_filter_state = cfd->current()->hash_filter_state();
  ASSERT_NE(hash_filter_state, nullptr);

  KSE latest_before_compaction{};
  ASSERT_EQ(cfd->hash_cuckoo_filter_mgr()->LookupInFilter(
                hash_filter_state, latest_l0_partition_id, latest_l0_filter_key,
                &latest_before_compaction),
            HashFilterLookupResult::kHit);

  ASSERT_OK(db->SetOptions(index_cf.get(),
                           {{"disable_auto_compactions", "false"}}));
  ASSERT_OK(db_impl->TEST_WaitForCompact());

  hash_filter_state = cfd->current()->hash_filter_state();
  ASSERT_NE(hash_filter_state, nullptr);

  KSE compacted_only_after{};
  // Hash compaction consumes the oldest FIFO prefix through this route, so
  // removing it cannot expose an older route with the same 32-bit hash. The
  // source partition can retain an authoritative miss while the destination
  // route remains available.
  ASSERT_EQ(cfd->hash_cuckoo_filter_mgr()->LookupInFilter(
                hash_filter_state, compacted_only_l0_partition_id,
                compacted_only_filter_key, &compacted_only_after),
            HashFilterLookupResult::kMiss);
  ASSERT_EQ(cfd->hash_cuckoo_filter_mgr()->LookupInFilter(
                hash_filter_state, compacted_only_l1_partition_id,
                compacted_only_filter_key, &compacted_only_after),
            HashFilterLookupResult::kHit);

  KSE latest_after_compaction{};
  ASSERT_EQ(cfd->hash_cuckoo_filter_mgr()->LookupInFilter(
                hash_filter_state, latest_l0_partition_id, latest_l0_filter_key,
                &latest_after_compaction),
            HashFilterLookupResult::kHit);
  EXPECT_EQ(latest_after_compaction.value, latest_before_compaction.value);
  ASSERT_EQ(cfd->hash_cuckoo_filter_mgr()->LookupInFilter(
                hash_filter_state, latest_l1_partition_id, latest_l0_filter_key,
                &latest_after_compaction),
            HashFilterLookupResult::kMiss);

  std::string value;
  ASSERT_OK(db->Get(ReadOptions(), index_cf.get(), compacted_only_key, &value));
  ASSERT_EQ(value, "older_only");
  ASSERT_OK(db->Get(ReadOptions(), index_cf.get(), latest_l0_key, &value));
  ASSERT_EQ(value, "v3");

  // Hash compaction outputs are assigned a newer physical-L0 epoch even
  // though they contain the oldest selected logical-L0 files. MultiGet must
  // follow logical hash levels, rather than returning v1/v2 from that newer
  // physical file before consulting the unselected logical-L0 v3 file.
  const std::array<Slice, 2> multiget_keys{
      Slice(compacted_only_key), Slice(latest_l0_key)};
  std::array<PinnableSlice, 2> multiget_values;
  std::array<Status, 2> multiget_statuses;
  db->MultiGet(ReadOptions(), index_cf.get(), multiget_keys.size(),
               multiget_keys.data(), multiget_values.data(),
               multiget_statuses.data());
  ASSERT_OK(multiget_statuses[0]);
  ASSERT_OK(multiget_statuses[1]);
  ASSERT_EQ(multiget_values[0], "older_only");
  ASSERT_EQ(multiget_values[1], "v3");
}

TEST_F(HashCompactionIntegrationTest,
       NonBottomCompactionMovesFilterStateToNextLogicalPartition) {
  Options options = NewOptions(/*hash_fanout=*/2, /*cache_bytes=*/32 << 20,
                               /*enable_filters=*/true);
  options.disable_auto_compactions = false;
  options.level0_file_num_compaction_trigger = 2;
  options.num_levels = 4;
  options.hash_cuckoo_filter_capacity_by_level.assign(3, 100000);

  DB* db_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &db_raw));
  std::unique_ptr<DB> db(db_raw);
  auto index_cf = GetIndexColumnFamily(db.get());
  ASSERT_NE(index_cf, nullptr);
  auto* db_impl = static_cast<DBImpl*>(db.get());

  std::vector<std::string> keys;
  for (uint32_t i = 0; keys.size() < 2 && i < 100000; ++i) {
    std::string candidate = "non_bottom_path_" + std::to_string(i);
    if ((HashKeyAdapter::GetHashValue(candidate) >> 30) == 0) {
      keys.push_back(candidate);
    }
  }
  ASSERT_EQ(2U, keys.size());

  for (size_t i = 0; i < keys.size(); ++i) {
    ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), keys[i],
                      "value_" + std::to_string(i)));
    ASSERT_OK(db->Flush(FlushOptions(), index_cf.get()));
  }
  ASSERT_OK(db_impl->TEST_WaitForCompact());

  auto* cfd = GetDefaultCfd(db.get());
  ASSERT_NE(cfd, nullptr);
  ASSERT_NE(cfd->hash_cuckoo_filter_mgr(), nullptr);

  auto hash_filter_state = cfd->current()->hash_filter_state();
  ASSERT_NE(hash_filter_state, nullptr);

  const std::string& target_key = keys.back();
  const uint32_t hash_value = HashKeyAdapter::GetHashValue(target_key);
  const uint64_t filter_key = HashKeyAdapter::MakeFilterKey(hash_value);
  const uint32_t level0_partition_id = HashTreeRouting::GlobalPartitionIndex(
      options.hash_fanout, /*level=*/0, hash_value);
  const uint32_t level1_partition_id = HashTreeRouting::GlobalPartitionIndex(
      options.hash_fanout, /*level=*/1, hash_value);

  KSE kse{};
  ASSERT_EQ(cfd->hash_cuckoo_filter_mgr()->LookupInFilter(
                hash_filter_state, level0_partition_id, filter_key, &kse),
            HashFilterLookupResult::kMiss);
  ASSERT_EQ(cfd->hash_cuckoo_filter_mgr()->LookupInFilter(
                hash_filter_state, level1_partition_id, filter_key, &kse),
            HashFilterLookupResult::kHit);

  const auto* storage_info = cfd->current()->storage_info();
  ASSERT_NE(storage_info, nullptr);
  const int num_hash_levels = storage_info->num_levels() - 1;
  const auto sst_counts = KSEHelper::ComputeSSTCountsFromVersionStorage(
      options.hash_fanout, num_hash_levels, *storage_info, hash_value);
  const uint16_t current_epoch =
      KSEHelper::ComputeEpoch(options.hash_fanout, num_hash_levels, sst_counts);
  const auto location = KSEHelper::Locate(options.hash_fanout, num_hash_levels,
                                          kse, current_epoch, sst_counts);
  ASSERT_FALSE(location.is_bottom);
  EXPECT_EQ(location.level, 1);
  EXPECT_EQ(location.sst_index, 0u);

  std::string value;
  ASSERT_OK(db->Get(ReadOptions(), index_cf.get(), target_key, &value));
  ASSERT_EQ(value, "value_1");
}

TEST_F(HashCompactionIntegrationTest,
       NonBottomCompactionRouteShardDoesNotDependOnSourceFilterMatch) {
  Options options = NewOptions(/*hash_fanout=*/2, /*cache_bytes=*/32 << 20,
                               /*enable_filters=*/true);
  options.level0_file_num_compaction_trigger = 2;
  options.num_levels = 4;
  options.hash_cuckoo_filter_capacity_by_level.assign(3, 100000);

  std::vector<std::string> keys;
  for (uint32_t i = 0; keys.size() < 2 && i < 100000; ++i) {
    std::string candidate = "route_independent_" + std::to_string(i);
    if ((HashKeyAdapter::GetHashValue(candidate) >> 30) == 0) {
      keys.push_back(candidate);
    }
  }
  ASSERT_EQ(2U, keys.size());

  const std::string target_key = keys.back();
  const uint32_t hash_value = HashKeyAdapter::GetHashValue(target_key);
  const uint64_t filter_key = HashKeyAdapter::MakeFilterKey(hash_value);
  const uint32_t level0_partition_id = HashTreeRouting::GlobalPartitionIndex(
      options.hash_fanout, /*level=*/0, hash_value);
  const uint32_t level1_partition_id = HashTreeRouting::GlobalPartitionIndex(
      options.hash_fanout, /*level=*/1, hash_value);

  {
    DB* db_raw = nullptr;
    ASSERT_OK(OpenIndexDB(options, &db_raw));
    std::unique_ptr<DB> db(db_raw);
    auto index_cf = GetIndexColumnFamily(db.get());
    ASSERT_NE(index_cf, nullptr);
    auto* db_impl = static_cast<DBImpl*>(db.get());

    for (size_t i = 0; i < keys.size(); ++i) {
      ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), keys[i],
                        "value_" + std::to_string(i)));
      ASSERT_OK(db->Flush(FlushOptions(), index_cf.get()));
    }

    auto* cfd = GetDefaultCfd(db.get());
    ASSERT_NE(cfd, nullptr);
    ASSERT_NE(cfd->hash_cuckoo_filter_mgr(), nullptr);
    auto hash_filter_state = cfd->current()->hash_filter_state();
    ASSERT_NE(hash_filter_state, nullptr);

    KSE kse{};
    ASSERT_EQ(cfd->hash_cuckoo_filter_mgr()->LookupInFilter(
                  hash_filter_state, level0_partition_id, filter_key, &kse),
              HashFilterLookupResult::kHit);

    hash_filter_state->SetPartitionBaseFilter(level0_partition_id, nullptr);
    ASSERT_EQ(cfd->hash_cuckoo_filter_mgr()->LookupInFilter(
                  hash_filter_state, level0_partition_id, filter_key, &kse),
              HashFilterLookupResult::kMiss);

    ASSERT_OK(db->SetOptions(index_cf.get(),
                             {{"disable_auto_compactions", "false"}}));
    ASSERT_OK(db_impl->TEST_WaitForCompact());

    std::string value;
    ASSERT_OK(db->Get(ReadOptions(), index_cf.get(), target_key, &value));
    ASSERT_EQ(value, "value_1");
  }

  {
    DB* db_raw = nullptr;
    ASSERT_OK(OpenIndexDB(options, &db_raw));
    std::unique_ptr<DB> db(db_raw);
    auto index_cf = GetIndexColumnFamily(db.get());
    ASSERT_NE(index_cf, nullptr);

    auto* cfd = GetDefaultCfd(db.get());
    ASSERT_NE(cfd, nullptr);
    ASSERT_NE(cfd->hash_cuckoo_filter_mgr(), nullptr);
    auto hash_filter_state = cfd->current()->hash_filter_state();
    ASSERT_NE(hash_filter_state, nullptr);

    KSE rebuilt_kse{};
    ASSERT_EQ(cfd->hash_cuckoo_filter_mgr()->LookupInFilter(
                  hash_filter_state, level1_partition_id, filter_key,
                  &rebuilt_kse),
              HashFilterLookupResult::kHit);
    ASSERT_TRUE(
        hash_filter_state->IsPartitionMissAuthoritative(level1_partition_id));

    std::string value;
    ASSERT_OK(db->Get(ReadOptions(), index_cf.get(), target_key, &value));
    ASSERT_EQ(value, "value_1");
  }
}

TEST_F(HashCompactionIntegrationTest,
       BottomCompactionDropsFilterStateAndKeepsLatestValueForDuplicateKeys) {
  Options options = NewOptions(/*hash_fanout=*/2, /*cache_bytes=*/32 << 20,
                               /*enable_filters=*/true);
  options.disable_auto_compactions = false;
  options.level0_file_num_compaction_trigger = 2;
  options.num_levels = 3;
  options.hash_cuckoo_filter_capacity_by_level.assign(2, 100000);

  DB* db_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &db_raw));
  std::unique_ptr<DB> db(db_raw);
  auto index_cf = GetIndexColumnFamily(db.get());
  ASSERT_NE(index_cf, nullptr);
  auto* db_impl = dynamic_cast<DBImpl*>(db.get());

  const std::string key = "bottom_duplicate_key";
  for (int version = 1; version <= 4; ++version) {
    ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), key,
                      "value_" + std::to_string(version)));
    ASSERT_OK(db->Flush(FlushOptions(), index_cf.get()));
  }
  ASSERT_OK(db_impl->TEST_WaitForCompact());

  auto* cfd = GetDefaultCfd(db.get());
  ASSERT_NE(cfd, nullptr);
  ASSERT_NE(cfd->hash_cuckoo_filter_mgr(), nullptr);

  auto hash_filter_state = cfd->current()->hash_filter_state();
  ASSERT_NE(hash_filter_state, nullptr);

  const uint32_t hash_value = HashKeyAdapter::GetHashValue(key);
  const uint64_t filter_key = HashKeyAdapter::MakeFilterKey(hash_value);

  KSE kse{};
  for (uint32_t logical_level = 0;
       logical_level + 1 < static_cast<uint32_t>(options.num_levels);
       ++logical_level) {
    const uint32_t partition_id = HashTreeRouting::GlobalPartitionIndex(
        options.hash_fanout, logical_level, hash_value);
    ASSERT_EQ(cfd->hash_cuckoo_filter_mgr()->LookupInFilter(
                  hash_filter_state, partition_id, filter_key, &kse),
              HashFilterLookupResult::kMiss);
  }

  std::string value;
  ASSERT_OK(db->Get(ReadOptions(), index_cf.get(), key, &value));
  ASSERT_EQ(value, "value_4");
}

TEST_F(HashCompactionIntegrationTest,
       BottomCompactionKeepsKeysReachableAcrossChildPartitions) {
  Options options = NewOptions(/*hash_fanout=*/2);
  options.disable_auto_compactions = false;
  options.level0_file_num_compaction_trigger = 2;
  options.num_levels = 3;
  options.hash_cuckoo_filter_capacity_by_level.assign(2, 100000);

  std::string left_key;
  std::string right_key;
  for (uint32_t i = 0; (left_key.empty() || right_key.empty()) && i < 200000;
       ++i) {
    std::string candidate = "bottom_partition_span_" + std::to_string(i);
    const uint32_t hash_value = HashKeyAdapter::GetHashValue(candidate);
    if ((hash_value >> 30) != 0) {
      continue;
    }
    if (((hash_value >> 29) & 1u) == 0u) {
      left_key = candidate;
    } else {
      right_key = candidate;
    }
  }
  ASSERT_FALSE(left_key.empty());
  ASSERT_FALSE(right_key.empty());

  DB* db_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &db_raw));
  std::unique_ptr<DB> db(db_raw);
  auto index_cf = GetIndexColumnFamily(db.get());
  ASSERT_NE(index_cf, nullptr);
  auto* db_impl = dynamic_cast<DBImpl*>(db.get());
  ASSERT_NE(db_impl, nullptr);

  for (int round = 1; round <= 4; ++round) {
    ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), left_key,
                      "left_" + std::to_string(round)));
    ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), right_key,
                      "right_" + std::to_string(round)));
    ASSERT_OK(db->Flush(FlushOptions(), index_cf.get()));
  }
  ASSERT_OK(db_impl->TEST_WaitForCompact());

  const auto counts = CountFilesByLogicalLevel(db.get());
  ASSERT_EQ(counts.size(), 3U);
  EXPECT_GE(counts[2], 2U);

  std::string value;
  ASSERT_OK(db->Get(ReadOptions(), index_cf.get(), left_key, &value));
  ASSERT_EQ(value, "left_4");
  ASSERT_OK(db->Get(ReadOptions(), index_cf.get(), right_key, &value));
  ASSERT_EQ(value, "right_4");
}

TEST_F(HashCompactionIntegrationTest,
       FilterMissRoutesDirectlyToBottomWhenMissesAreAuthoritative) {
  Options options = NewOptions(/*hash_fanout=*/2, /*cache_bytes=*/32 << 20,
                               /*enable_filters=*/true);
  options.disable_auto_compactions = false;
  options.level0_file_num_compaction_trigger = 2;
  options.num_levels = 3;
  options.hash_cuckoo_filter_capacity_by_level.assign(2, 100000);

  DB* db_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &db_raw));
  std::unique_ptr<DB> db(db_raw);
  auto index_cf = GetIndexColumnFamily(db.get());
  ASSERT_NE(index_cf, nullptr);
  auto* db_impl = dynamic_cast<DBImpl*>(db.get());

  const std::string key = "bottom_route_key";
  for (int version = 1; version <= 4; ++version) {
    ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), key,
                      "value_" + std::to_string(version)));
    ASSERT_OK(db->Flush(FlushOptions(), index_cf.get()));
  }
  ASSERT_OK(db_impl->TEST_WaitForCompact());

  auto* cfd = GetDefaultCfd(db.get());
  ASSERT_NE(cfd, nullptr);
  ASSERT_NE(cfd->hash_cuckoo_filter_mgr(), nullptr);

  auto hash_filter_state = cfd->current()->hash_filter_state();
  ASSERT_NE(hash_filter_state, nullptr);

  const uint32_t hash_value = HashKeyAdapter::GetHashValue(key);
  const uint64_t filter_key = HashKeyAdapter::MakeFilterKey(hash_value);

  KSE kse{};
  for (uint32_t logical_level = 0;
       logical_level + 1 < static_cast<uint32_t>(options.num_levels);
       ++logical_level) {
    const uint32_t partition_id = HashTreeRouting::GlobalPartitionIndex(
        options.hash_fanout, logical_level, hash_value);
    ASSERT_TRUE(hash_filter_state->IsPartitionMissAuthoritative(partition_id));
    ASSERT_EQ(cfd->hash_cuckoo_filter_mgr()->LookupInFilter(
                  hash_filter_state, partition_id, filter_key, &kse),
              HashFilterLookupResult::kMiss);
  }

  std::string value;
  ASSERT_OK(db->Get(ReadOptions(), index_cf.get(), key, &value));
  ASSERT_EQ(value, "value_4");
}

TEST_F(HashCompactionIntegrationTest,
       PressureHashFilterStateAcrossFlushCompactionAndReopen) {
  constexpr uint32_t kHashFanout = 4;
  constexpr uint32_t kNumKeys = 2048;
  constexpr uint32_t kWriteRounds = 20;
  constexpr uint32_t kKeysPerFlush = 64;
  constexpr uint32_t kReaderThreads = 4;
  constexpr uint32_t kReaderIterations = 2048;

  Options options = NewOptions(/*hash_fanout=*/kHashFanout,
                               /*cache_bytes=*/64 << 20,
                               /*enable_filters=*/true);
  options.disable_auto_compactions = true;
  options.level0_file_num_compaction_trigger = 4;
  options.num_levels = 5;
  options.write_buffer_size = 64 << 10;
  options.target_file_size_base = 64 << 10;
  options.max_background_jobs = 4;
  options.hash_cuckoo_filter_enabled = true;
  options.hash_cuckoo_filter_capacity_by_level.assign(
      static_cast<size_t>(options.num_levels - 1), 100000);

  DB* db_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &db_raw));
  std::unique_ptr<DB> db(db_raw);
  auto index_cf = GetIndexColumnFamily(db.get());
  ASSERT_NE(index_cf, nullptr);
  auto* db_impl = dynamic_cast<DBImpl*>(db.get());
  ASSERT_NE(db_impl, nullptr);

  std::vector<PressureModelEntry> model(kNumKeys);

  for (uint32_t round = 0; round < kWriteRounds; ++round) {
    WriteBatch batch;
    uint32_t writes_in_batch = 0;
    for (uint32_t key_index = 0; key_index < kNumKeys; ++key_index) {
      const std::string key = MakePressureKey(key_index);
      if (((key_index + round) % 11U) == 0U) {
        ASSERT_OK(batch.Delete(index_cf.get(), key));
        model[key_index].present = false;
        model[key_index].value.clear();
      } else {
        const std::string value = MakePressureValue(round, key_index);
        ASSERT_OK(batch.Put(index_cf.get(), key, value));
        model[key_index].present = true;
        model[key_index].value = value;
      }
      ++writes_in_batch;
      if (writes_in_batch == kKeysPerFlush) {
        ASSERT_OK(db->Write(WriteOptions(), &batch));
        batch.Clear();
        writes_in_batch = 0;
      }
    }

    if (batch.Count() > 0) {
      ASSERT_OK(db->Write(WriteOptions(), &batch));
    }
    ASSERT_OK(db->Flush(FlushOptions(), index_cf.get()));

    ASSERT_OK(VerifyPressureRandomWorkload(
        db.get(), index_cf.get(), model, 0xC0FFEE0000000000ULL + round,
        /*iterations=*/64));
  }

  const auto counts_before = CountFilesByLogicalLevel(db.get());
  ASSERT_EQ(counts_before.size(), options.num_levels);
  EXPECT_GE(counts_before[0], static_cast<size_t>(kWriteRounds));

  ASSERT_OK(db->SetOptions(index_cf.get(),
                           {{"disable_auto_compactions", "false"}}));

  Status compaction_status;
  std::vector<Status> reader_statuses(kReaderThreads);
  std::vector<std::thread> reader_threads;
  reader_threads.reserve(kReaderThreads);

  std::thread compaction_thread([&] {
    compaction_status = db_impl->TEST_WaitForCompact();
  });

  for (uint32_t thread_index = 0; thread_index < kReaderThreads;
       ++thread_index) {
    reader_threads.emplace_back([&, thread_index] {
      reader_statuses[thread_index] = VerifyPressureRandomWorkload(
          db.get(), index_cf.get(), model,
          0xBADC0FFEE0000000ULL + static_cast<uint64_t>(thread_index) * 7919ULL,
          kReaderIterations);
    });
  }

  compaction_thread.join();
  for (auto& thread : reader_threads) {
    thread.join();
  }

  ASSERT_OK(compaction_status);
  for (const auto& s : reader_statuses) {
    ASSERT_OK(s);
  }

  const auto counts_after = CountFilesByLogicalLevel(db.get());
  ASSERT_EQ(counts_after.size(), options.num_levels);
  EXPECT_LT(counts_after[0], counts_before[0]);

  auto* cfd = GetDefaultCfd(db.get());
  ASSERT_NE(cfd, nullptr);
  ASSERT_NE(cfd->hash_cuckoo_filter_mgr(), nullptr);
  ASSERT_NE(cfd->current(), nullptr);
  ASSERT_NE(cfd->current()->hash_filter_state(), nullptr);
  ASSERT_EQ(cfd->current()->hash_filter_state()->generation,
            cfd->current()->version_number());

  ASSERT_OK(VerifyPressureFullState(db.get(), index_cf.get(), model));
  ASSERT_OK(VerifyPressureRandomWorkload(db.get(), index_cf.get(), model,
                                        0x13572468ULL, /*iterations=*/256));

  for (int reopen_round = 0; reopen_round < 3; ++reopen_round) {
    index_cf.reset();
    db.reset();

    DB* reopened_raw = nullptr;
    ASSERT_OK(OpenIndexDB(options, &reopened_raw));
    db.reset(reopened_raw);
    index_cf = GetIndexColumnFamily(db.get());
    ASSERT_NE(index_cf, nullptr);

    cfd = GetDefaultCfd(db.get());
    ASSERT_NE(cfd, nullptr);
    ASSERT_NE(cfd->hash_cuckoo_filter_mgr(), nullptr);
    ASSERT_NE(cfd->current(), nullptr);
    ASSERT_NE(cfd->current()->hash_filter_state(), nullptr);
    ASSERT_EQ(cfd->current()->hash_filter_state()->generation,
              cfd->current()->version_number());

    ASSERT_OK(VerifyPressureFullState(db.get(), index_cf.get(), model));
    ASSERT_OK(VerifyPressureRandomWorkload(
        db.get(), index_cf.get(), model,
        0x2468ACE0ULL + static_cast<uint64_t>(reopen_round) * 17ULL,
        /*iterations=*/512));
  }
}

TEST_F(HashCompactionIntegrationTest,
       GaussdbTxnMixedCfSavePointRollbackAllowsRepeatedIndexDelete) {
  Options options = NewOptions(/*hash_fanout=*/0);
  options.avoid_flush_during_shutdown = true;

  ColumnFamilyOptions index_options(options);
  index_options.hash_fanout = 4;

  DB* bootstrap = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &bootstrap));
  for (const auto& descriptor :
       std::vector<ColumnFamilyDescriptor>{{"index", index_options},
                                            {"delta", options},
                                            {"cudesc", options}}) {
    ColumnFamilyHandle* handle = nullptr;
    ASSERT_OK(bootstrap->CreateColumnFamily(descriptor.options,
                                             descriptor.name, &handle));
    delete handle;
  }
  delete bootstrap;

  const std::vector<ColumnFamilyDescriptor> descriptors{
      {kDefaultColumnFamilyName, ColumnFamilyOptions(options)},
      {"index", index_options},
      {"delta", ColumnFamilyOptions(options)},
      {"cudesc", ColumnFamilyOptions(options)}};
  TransactionDBOptions txn_options;
  txn_options.write_policy = GAUSSDB;
  txn_options.default_lock_timeout = 1000;
  txn_options.get_oldest_xid_callback = [] { return kInvalidXid; };

  std::vector<ColumnFamilyHandle*> handles;
  TransactionDB* txn_raw = nullptr;
  ASSERT_OK(TransactionDB::Open(DBOptions(options), txn_options, dbname_,
                                descriptors, &handles, &txn_raw));
  std::unique_ptr<TransactionDB> txn_db(txn_raw);
  ASSERT_EQ(handles.size(), 4U);

  const std::string index_key = "savepoint-index-key";
  const std::string delta_key(28, '\x01');
  {
    std::unique_ptr<Transaction> baseline(
        txn_db->BeginTransaction(WriteOptions()));
    ASSERT_NE(baseline, nullptr);
    ASSERT_OK(baseline->SetName("1"));
    ASSERT_OK(baseline->Put(handles[1], index_key, "index-value"));
    ASSERT_OK(baseline->Put(handles[2], delta_key, "delta-value"));
    ASSERT_OK(baseline->CommitWithCsn(COMMITSEQNO_FIRST_NORMAL));
  }

  TransactionOptions transaction_options;
  transaction_options.write_batch_flush_threshold = 0;
  std::unique_ptr<Transaction> txn(txn_db->BeginTransaction(
      WriteOptions(), transaction_options));
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(txn->SetName("2"));
  txn->SetSnapshot();
  ASSERT_OK(
      txn->SetCsnForValidation(COMMITSEQNO_FIRST_NORMAL + 1));
  txn->SetSavePoint();
  ASSERT_OK(txn->Delete(handles[1], index_key));
  ASSERT_OK(txn->Delete(handles[2], delta_key));
  if (kHasDeltaGDCTSupport) {
    // OBS performs this flush only when the Delta/GDCT merge path is present.
    ASSERT_OK(txn->FlushWriteBufferToDB());
    auto* gaussdb_txn = static_cast<GaussdbTxn*>(txn.get());
    ASSERT_TRUE(gaussdb_txn->TEST_GetUnpreparedSequenceNumbers().empty());
    ASSERT_EQ(txn->GetWriteBatch()->GetWriteBatch()->Count(), 2U);
  }
  ASSERT_OK(txn->RollbackToSavePoint());

  // Mirrors the second UPDATE after ROLLBACK TO SAVEPOINT. GDCT processing of
  // the Delta delete must not change the Index CF transaction semantics.
  const Status repeated_index_delete = txn->Delete(handles[1], index_key);
  txn.reset();
  for (auto* handle : handles) {
    delete handle;
  }
  ASSERT_OK(repeated_index_delete);
}

TEST_F(HashCompactionIntegrationTest,
       GaussdbTxnHashIndexPointDeletesKeepNativeNoValidationSemantics) {
  auto verify_index_layout = [&](uint32_t hash_fanout) {
    Options options = NewOptions(hash_fanout);
    options.avoid_flush_during_shutdown = true;

    DB* bootstrap = nullptr;
    ASSERT_OK(OpenIndexDB(options, &bootstrap));
    delete bootstrap;

    const std::vector<ColumnFamilyDescriptor> descriptors{
        {kDefaultColumnFamilyName, ColumnFamilyOptions(options)},
        {"index", ColumnFamilyOptions(options)}};
    TransactionDBOptions txn_options;
    txn_options.write_policy = GAUSSDB;
    txn_options.default_lock_timeout = 1000;
    txn_options.get_oldest_xid_callback = [] { return kInvalidXid; };

    std::vector<ColumnFamilyHandle*> handles;
    TransactionDB* txn_raw = nullptr;
    ASSERT_OK(TransactionDB::Open(DBOptions(options), txn_options, dbname_,
                                  descriptors, &handles, &txn_raw));
    std::unique_ptr<TransactionDB> txn_db(txn_raw);
    ASSERT_EQ(handles.size(), 2U);

    std::unique_ptr<Transaction> deleting_txn(
        txn_db->BeginTransaction(WriteOptions()));
    ASSERT_NE(deleting_txn, nullptr);
    ASSERT_OK(deleting_txn->SetName("1"));
    deleting_txn->SetSnapshot();
    ASSERT_OK(
        deleting_txn->SetCsnForValidation(COMMITSEQNO_FIRST_NORMAL + 1));

    const std::string delete_key = "index-validation-key";
    const std::string single_delete_key = "index-single-validation-key";
    {
      std::unique_ptr<Transaction> writer(
          txn_db->BeginTransaction(WriteOptions()));
      ASSERT_NE(writer, nullptr);
      ASSERT_OK(writer->SetName("2"));
      ASSERT_OK(writer->Put(handles[1], delete_key, "value"));
      ASSERT_OK(writer->Put(handles[1], single_delete_key, "single-value"));
      ASSERT_OK(writer->CommitWithCsn(COMMITSEQNO_FIRST_NORMAL));
    }

    // GaussDB point Delete historically appends directly to the transaction
    // batch. Enabling hash layout must not add a RocksDB sequence-number
    // validation that the native Index path does not perform.
    ASSERT_OK(deleting_txn->Delete(handles[1], delete_key));
    ASSERT_OK(deleting_txn->SingleDelete(handles[1], single_delete_key));
    ASSERT_OK(deleting_txn->Rollback());
    deleting_txn.reset();

    for (auto* handle : handles) {
      delete handle;
    }
  };

  verify_index_layout(/*hash_fanout=*/0);
  ASSERT_OK(DestroyDB(dbname_, Options()));
  verify_index_layout(/*hash_fanout=*/4);
}

TEST_F(HashCompactionIntegrationTest,
       GaussdbTxnMixedCfDeltaPointDeleteKeepsNativeSemantics) {
  // This is the minimal mix-beta difference: index-beta treats the named
  // "delta" CF as an ordinary RocksDB CF, while mix-beta adds the Delta/GDCT
  // transaction path. A point delete that does not enter the explicit GDCT
  // fast path must retain the original native batch semantics.
  Options options = NewOptions(/*hash_fanout=*/0);
  options.avoid_flush_during_shutdown = true;

  ColumnFamilyOptions index_options(options);
  index_options.hash_fanout = 4;
  DB* bootstrap = nullptr;
  ASSERT_OK(DB::Open(options, dbname_, &bootstrap));
  for (const auto& descriptor :
       std::vector<ColumnFamilyDescriptor>{{"index", index_options},
                                            {"delta", options},
                                            {"cudesc", options}}) {
    ColumnFamilyHandle* handle = nullptr;
    ASSERT_OK(bootstrap->CreateColumnFamily(descriptor.options,
                                             descriptor.name, &handle));
    delete handle;
  }
  delete bootstrap;
  const std::vector<ColumnFamilyDescriptor> descriptors{
      {kDefaultColumnFamilyName, ColumnFamilyOptions(options)},
      {"index", index_options},
      {"delta", ColumnFamilyOptions(options)},
      {"cudesc", ColumnFamilyOptions(options)}};
  TransactionDBOptions txn_options;
  txn_options.write_policy = GAUSSDB;
  txn_options.default_lock_timeout = 1000;
  txn_options.get_oldest_xid_callback = [] { return kInvalidXid; };

  std::vector<ColumnFamilyHandle*> handles;
  TransactionDB* txn_raw = nullptr;
  ASSERT_OK(TransactionDB::Open(DBOptions(options), txn_options, dbname_,
                                descriptors, &handles, &txn_raw));
  std::unique_ptr<TransactionDB> txn_db(txn_raw);
  ASSERT_EQ(handles.size(), 4U);

  const std::string delta_key(28, '\x02');
  const std::string index_key = "mixed-index-key";
  {
    std::unique_ptr<Transaction> writer(
        txn_db->BeginTransaction(WriteOptions()));
    ASSERT_OK(writer->SetName("1"));
    ASSERT_OK(writer->Put(handles[1], index_key, "index-value"));
    ASSERT_OK(writer->Put(handles[2], delta_key, "delta-value"));
    ASSERT_OK(writer->CommitWithCsn(COMMITSEQNO_FIRST_NORMAL));
  }

  std::unique_ptr<Transaction> deleting_txn(
      txn_db->BeginTransaction(WriteOptions()));
  ASSERT_OK(deleting_txn->SetName("2"));
  deleting_txn->SetSnapshot();
  ASSERT_OK(
      deleting_txn->SetCsnForValidation(COMMITSEQNO_FIRST_NORMAL + 1));

  // A post-snapshot Delta version makes TransactionBaseImpl::Delete return
  // Busy. The original native CF path does not perform that check; this
  // operation is ordinary Delta maintenance, not GDCT fast path.
  {
    std::unique_ptr<Transaction> writer(
        txn_db->BeginTransaction(WriteOptions()));
    ASSERT_OK(writer->SetName("3"));
    ASSERT_OK(writer->Put(handles[2], delta_key, "delta-new-value"));
    ASSERT_OK(writer->CommitWithCsn(COMMITSEQNO_FIRST_NORMAL + 1));
  }

  const Status index_delete = deleting_txn->Delete(handles[1], index_key);
  const Status delta_delete = deleting_txn->Delete(handles[2], delta_key);
  const Status rollback = deleting_txn->Rollback();
  deleting_txn.reset();
  for (auto* handle : handles) {
    delete handle;
  }
  handles.clear();
  txn_db.reset();
  ASSERT_OK(index_delete);
  ASSERT_OK(delta_delete);
  ASSERT_OK(rollback);
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
