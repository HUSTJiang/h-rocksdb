// Integration tests for hash compaction behavior that crosses DB open/reopen,
// read APIs, recovery, and filter lifecycle boundaries.

#include <array>
#include <atomic>
#include <unordered_map>
#include <thread>
#include <string>
#include <vector>

#include "db/column_family.h"
#include "db/db_impl/db_impl.h"
#include "rocksdb/cache.h"
#include "rocksdb/db.h"
#include "rocksdb/options.h"
#include "rocksdb/table.h"
#include "rocksdb/wide_columns.h"
#include "test_util/testharness.h"
#include "test_util/sync_point.h"
#include "test_util/testutil.h"
#include "util/hash_cuckoo_filter_manager.h"
#include "util/kse_helper.h"
#include "util/hash_key_adapter.h"
#include "util/hash_tree_routing.h"
#include "utilities/merge_operators.h"

namespace ROCKSDB_NAMESPACE {

namespace {

struct PressureModelEntry {
  bool present = false;
  std::string value;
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
    options.hash_cuckoo_filter_enabled = enable_filters;
    if (enable_filters) {
      options.hash_cuckoo_filter_capacity = 100000;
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

TEST_F(HashCompactionIntegrationTest, UnsupportedApisRejectedInHashMode) {
  Options options = NewOptions(/*hash_fanout=*/2);

  DB* db_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &db_raw));
  std::unique_ptr<DB> db(db_raw);
  auto index_cf = GetIndexColumnFamily(db.get());
  ASSERT_NE(index_cf, nullptr);

  std::unique_ptr<Iterator> iter(db->NewIterator(ReadOptions(), index_cf.get()));
  ASSERT_TRUE(iter->status().IsNotSupported());

  std::vector<Iterator*> iterators;
  ASSERT_OK(db->NewIterators(ReadOptions(), {index_cf.get()}, &iterators));
  ASSERT_EQ(iterators.size(), 1U);
  ASSERT_TRUE(iterators[0]->status().IsNotSupported());
  delete iterators[0];

  ASSERT_TRUE(db->CompactRange(CompactRangeOptions(), index_cf.get(), nullptr,
                               nullptr)
                  .IsNotSupported());
  ASSERT_TRUE(
      db->DeleteRange(WriteOptions(), index_cf.get(), "a", "z").IsNotSupported());

  WriteBatch explicit_cf_batch;
  ASSERT_TRUE(
      explicit_cf_batch.DeleteRange(index_cf.get(), "a", "z").IsNotSupported());

  WriteBatch default_cf_batch;
  ASSERT_OK(default_cf_batch.DeleteRange("a", "z"));
  ASSERT_OK(db->Write(WriteOptions(), &default_cf_batch));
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
  ASSERT_TRUE(iterators[1]->status().IsNotSupported());
  ASSERT_OK(iterators[2]->status());
  ASSERT_OK(iterators[3]->status());

  for (size_t i = 0; i < iterators.size(); ++i) {
    iterators[i]->SeekToFirst();
    if (i == 1) {
      ASSERT_TRUE(iterators[i]->status().IsNotSupported());
    } else {
      ASSERT_TRUE(iterators[i]->Valid());
    }
    delete iterators[i];
  }

  delete delta_cf;
  delete cudesc_cf;
}

TEST_F(HashCompactionIntegrationTest, HashDisabledUsesNativePathForAllCFs) {
  // NewOptions intentionally leaves the hash-only filter defaults enabled.
  // Setting fanout to zero must still make the complete DB use native paths.
  Options options = NewOptions(/*hash_fanout=*/0);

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
    ASSERT_EQ(descriptor.options.hash_cuckoo_filter_capacity, 0U);
    ASSERT_EQ(descriptor.options.hash_overflow_bitset_capacity, 0U);
    ASSERT_FALSE(descriptor.options.hash_filter_mmap_enabled);
    ASSERT_EQ(descriptor.options.hash_filter_max_resident_filter_bytes, 0U);
    ASSERT_EQ(descriptor.options.hash_filter_min_residency_time_micros, 0U);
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
  }

  ASSERT_OK(db->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  delete delta_cf;
  delete cudesc_cf;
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
    ASSERT_EQ(cfd->hash_cuckoo_filter_mgr()->LookupInFilter(
                  hash_filter_state, partition_id, filter_key, &rebuilt_kse),
              HashFilterLookupResult::kHit);
    ASSERT_EQ(rebuilt_kse.value, latest_kse.value);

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
       GetLoadsColdHashPartitionFromGenerationStore) {
    const std::string key = "cold_partition_load_key";
    const uint32_t hash_value = HashKeyAdapter::GetHashValue(key);
    const uint32_t partition_id = HashTreeRouting::GlobalPartitionIndex(
        /*fanout=*/2, /*level=*/0, hash_value);
    const uint64_t filter_key = HashKeyAdapter::MakeFilterKey(hash_value);

  Options options = NewOptions(/*hash_fanout=*/2, /*cache_bytes=*/32 << 20,
                                 /*enable_filters=*/true);
  options.hash_filter_mmap_enabled = true;

  DB* db_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &db_raw));
  std::unique_ptr<DB> db(db_raw);
  auto index_cf = GetIndexColumnFamily(db.get());
  ASSERT_NE(index_cf, nullptr);

  ASSERT_OK(db->Put(WriteOptions(), index_cf.get(), key, "value"));
  ASSERT_OK(db->Flush(FlushOptions(), index_cf.get()));

    auto* cfd = GetDefaultCfd(db.get());
    ASSERT_NE(cfd, nullptr);
    ASSERT_NE(cfd->hash_cuckoo_filter_mgr(), nullptr);

    auto hash_filter_state = cfd->current()->hash_filter_state();
    ASSERT_NE(hash_filter_state, nullptr);
    const auto& runtime_options =
        cfd->hash_cuckoo_filter_mgr()->runtime_options();
    Env* env = Env::Default();
    const uint64_t generation_key =
        HashCuckooFilterManager::ComputeGenerationKeyFromStorageInfo(
            *cfd->current()->storage_info());
    const std::string generation_path =
        runtime_options.generation_store_dir + "/gen-" +
        std::to_string(generation_key) + ".evs";
    ASSERT_OK(env->FileExists(generation_path));

    HashFilterPartitionState cold_partition =
        hash_filter_state->GetPartitionState(partition_id);
    ASSERT_TRUE(cold_partition.HasReadableView());
    KSE initial_kse{};
    ASSERT_EQ(cfd->hash_cuckoo_filter_mgr()->LookupInFilter(
                  hash_filter_state, partition_id, filter_key, &initial_kse),
        HashFilterLookupResult::kHit);
    cold_partition.DetachBaseView();
    cold_partition.runtime.residency_state =
        HashFilterPartitionResidencyState::kCold;
    cold_partition.runtime.base_loaded = false;
    hash_filter_state->ApplyPartitionState(cold_partition);

    KSE kse{};
    ASSERT_EQ(cfd->hash_cuckoo_filter_mgr()->LookupInFilter(
                  hash_filter_state, partition_id, filter_key, &kse),
        HashFilterLookupResult::kUnavailable);

    std::string value;
    ASSERT_OK(db->Get(ReadOptions(), index_cf.get(), key, &value));
    ASSERT_EQ(value, "value");

    ASSERT_TRUE(hash_filter_state->GetPartitionState(partition_id)
                    .HasReadableView());
    KSE loaded_kse{};
    ASSERT_EQ(cfd->hash_cuckoo_filter_mgr()->LookupInFilter(
                  hash_filter_state, partition_id, filter_key, &loaded_kse),
        HashFilterLookupResult::kHit);
    ASSERT_TRUE(hash_filter_state->GetPartitionState(partition_id)
                    .HasReadableView());
}

TEST_F(HashCompactionIntegrationTest,
       ColdHashRouteDirectOpenDoesNotCreateIndexOrFilterReaders) {
  Options options = NewOptions(/*hash_fanout=*/2, /*cache_bytes=*/32 << 20,
                               /*enable_filters=*/true);
  options.num_levels = 3;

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
  options.hash_cuckoo_filter_capacity = 256;
  options.num_levels = 3;

  DB* db_raw = nullptr;
  ASSERT_OK(OpenIndexDB(options, &db_raw));
  std::unique_ptr<DB> db(db_raw);
  auto index_cf = GetIndexColumnFamily(db.get());
  ASSERT_NE(index_cf, nullptr);
  auto* db_impl = dynamic_cast<DBImpl*>(db.get());
  ASSERT_NE(db_impl, nullptr);

  constexpr int kNumKeys = 1024;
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
  const size_t bucket_miss_bucket_count =
      hash_filter_state->BucketMissBucketCount();
  ASSERT_GT(bucket_miss_bucket_count, 0U);

  const auto* filter_mgr = cfd->hash_cuckoo_filter_mgr();

  size_t overflow_bucket_index = 0;
  bool found_overflow_bucket = false;
  for (const auto& key : inserted_keys) {
    const uint32_t hash_value = HashKeyAdapter::GetHashValue(key);
    const uint64_t filter_key = HashKeyAdapter::MakeFilterKey(hash_value);
    bool key_has_overflow_bucket = false;
    for (uint32_t logical_level = 0;
         logical_level + 1 < static_cast<uint32_t>(options.num_levels);
         ++logical_level) {
      const uint32_t partition_id = HashTreeRouting::GlobalPartitionIndex(
          options.hash_fanout, logical_level, hash_value);
      if (!hash_filter_state->IsBucketMissAuthoritative(partition_id,
                                                        filter_key)) {
        key_has_overflow_bucket = true;
        break;
      }
    }
    if (key_has_overflow_bucket) {
      overflow_bucket_index = filter_key % bucket_miss_bucket_count;
      found_overflow_bucket = true;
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
        if (filter_mgr->LookupInFilter(hash_filter_state, partition_id,
                                       candidate.filter_key, nullptr) !=
            HashFilterLookupResult::kMiss) {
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
      "overflow_probe_", overflow_bucket_index,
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
  options.hash_cuckoo_filter_capacity = 256;
  options.num_levels = 3;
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

  // Partitioned flush can leave the final single-key flush in L0. Compact the
  // stored-key range to bottom so this test exercises bottom-only probing
  // semantics instead of depending on automatic compaction timing.
  std::string stored_present_key;
  HashKeyAdapter::MakeStoredUserKey(&stored_present_key, present_key);
  Slice stored_present_key_slice(stored_present_key);
  ASSERT_OK(db_impl->TEST_CompactRange(
      /*level=*/0, &stored_present_key_slice, &stored_present_key_slice,
      index_cf.get()));
  ASSERT_OK(db_impl->TEST_CompactRange(
      /*level=*/1, &stored_present_key_slice, &stored_present_key_slice,
      index_cf.get()));
  ASSERT_OK(db_impl->TEST_WaitForCompact());
  ASSERT_OK(db_impl->TEST_WaitForBackgroundWork());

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
}

TEST_F(HashCompactionIntegrationTest,
       NonBottomCompactionMovesFilterStateToNextLogicalPartition) {
  Options options = NewOptions(/*hash_fanout=*/2, /*cache_bytes=*/32 << 20,
                               /*enable_filters=*/true);
  options.disable_auto_compactions = false;
  options.level0_file_num_compaction_trigger = 2;
  options.num_levels = 4;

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
  options.hash_cuckoo_filter_capacity = 100000;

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

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
