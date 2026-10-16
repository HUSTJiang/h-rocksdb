// Copyright (c) 2011-present, Facebook, Inc. All rights reserved.
// Licensed under the Apache 2.0 License (see LICENSE.Apache).
#include <memory>
#include <string>
#include <vector>

#include "db/db_impl/db_impl.h"
#include "db/epoch/epoch_engine.h"
#include "rocksdb/cache.h"
#include "rocksdb/epoch_route_router.h"
#include "rocksdb/filter_policy.h"
#include "rocksdb/route_read_table.h"
#include "rocksdb/table.h"
#include "rocksdb/write_batch.h"
#include "test_util/testharness.h"
#include "util/coding.h"

namespace ROCKSDB_NAMESPACE {
namespace {
std::string IndexKey(uint64_t n) {
  std::string key(16, '0');
  EncodeFixed64(&key[0], n);
  return key;
}
std::string DeltaKey(uint32_t n) {
  std::string key(28, '\0');
  key[3] = 1;                             // dbid (BE32)
  key[7] = static_cast<char>(1 + n % 4);  // tableid (BE32)
  const uint64_t cuid = 1000 + n / 4;
  for (unsigned i = 0; i < 8; ++i)
    key[8 + i] = static_cast<char>(cuid >> ((7 - i) * 8));
  for (unsigned i = 0; i < 4; ++i)
    key[16 + i] = static_cast<char>(n >> ((3 - i) * 8));
  key[27] = 1;  // udseq (BE64)
  return key;
}

TEST(RouteDeltaIntegrationTest, MixedFormatsFlushSnapshotAndWalRecovery) {
  const auto path = test::PerThreadDBPath("route-delta-integration");
  Options options;
  options.create_if_missing = true;
  options.create_missing_column_families = true;
  options.avoid_flush_during_shutdown = true;
  options.write_buffer_size = 1U << 20;
  options.epoch_slab_options.enable_epoch_system = true;
  options.epoch_slab_options.fanout = 4;
  options.epoch_slab_options.non_bottom_stages = 2;
  options.epoch_slab_options.target_file_size = 32U << 10;
  options.epoch_slab_options.route_router = NewGaussdbRouteRouter();
  ASSERT_TRUE(options.delta_options.enable_l0_partition);
  ASSERT_TRUE(options.delta_options.enable_gdct);
  auto cache = NewLRUCache(8U << 20);
  BlockBasedTableOptions native;
  native.block_cache = cache;
  native.cache_index_and_filter_blocks = true;
  native.filter_policy.reset(NewBloomFilterPolicy(10));
  options.table_factory.reset(NewBlockBasedTableFactory(native));
  ColumnFamilyOptions index(options);
  RouteReadTableOptions route;
  route.block_size = 4096;
  route.hash_keys = {{13, 29, 47, 71}};
  route.block_cache = cache;
  route.cache_index_and_filter_blocks = true;
  index.table_factory.reset(NewRouteReadTableFactory(route));
  const std::vector<ColumnFamilyDescriptor> cfs = {
      {kDefaultColumnFamilyName, ColumnFamilyOptions(options)},
      {"index", index},
      {"delta", ColumnFamilyOptions(options)}};
  ASSERT_OK(DestroyDB(path, options));
  std::vector<ColumnFamilyHandle*> handles;
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, cfs, &handles, &raw));
  std::unique_ptr<DB> db(raw);
  auto check_layout = [&] {
    auto* impl = static_cast<DBImpl*>(db.get());
    ASSERT_NE(nullptr, impl->epoch_engine());
    EXPECT_EQ("index", impl->epoch_engine()->column_family()->GetName());
    const auto* effective =
        db->GetOptions(handles[1])
            .table_factory->GetOptions<RouteReadTableOptions>();
    ASSERT_NE(nullptr, effective);
    EXPECT_EQ(nullptr, effective->block_cache);
    EXPECT_FALSE(effective->cache_index_and_filter_blocks);
    const auto* delta =
        db->GetOptions(handles[2])
            .table_factory->GetOptions<BlockBasedTableOptions>();
    ASSERT_NE(nullptr, delta);
    EXPECT_EQ(cache, delta->block_cache);
    EXPECT_TRUE(delta->cache_index_and_filter_blocks);
    EXPECT_TRUE(static_cast<ColumnFamilyHandleImpl*>(handles[2])
                    ->cfd()
                    ->IsDeltaL0PartitionEnabled());
  };
  check_layout();
  for (unsigned round = 0; round < 3; ++round) {
    WriteBatch batch;
    for (uint32_t n = round * 512; n < (round + 1) * 512; ++n) {
      batch.Put(handles[0], IndexKey(n), "default" + std::to_string(n));
      batch.Put(handles[1], IndexKey(n), "index" + std::to_string(n));
      batch.Put(handles[2], DeltaKey(n), "delta" + std::to_string(n));
    }
    ASSERT_OK(db->Write(WriteOptions(), &batch));
    for (auto* handle : handles) ASSERT_OK(db->Flush(FlushOptions(), handle));
    ASSERT_OK(
        static_cast<DBImpl*>(db.get())->epoch_engine()->WaitForCompactionDrain(
            20000));
  }
  const Snapshot* snapshot = db->GetSnapshot();
  ASSERT_OK(db->Put(WriteOptions(), handles[1], IndexKey(0), "new-index"));
  ASSERT_OK(db->Delete(WriteOptions(), handles[1], IndexKey(1)));
  ASSERT_OK(db->Flush(FlushOptions(), handles[1]));
  ReadOptions historical;
  historical.snapshot = snapshot;
  std::string value;
  ASSERT_OK(db->Get(historical, handles[1], IndexKey(0), &value));
  EXPECT_EQ("index0", value);
  ASSERT_OK(db->Get(historical, handles[1], IndexKey(1), &value));
  EXPECT_EQ("index1", value);
  db->ReleaseSnapshot(snapshot);
  WriteOptions durable;
  durable.sync = true;
  // Unflushed data in all three CFs must survive WAL recovery together.
  for (size_t i = 0; i < handles.size(); ++i)
    ASSERT_OK(db->Put(durable, handles[i],
                      i == 2 ? DeltaKey(9999) : IndexKey(9999),
                      handles[i]->GetName()));
  for (auto* handle : handles) delete handle;
  handles.clear();
  db.reset();
  ASSERT_OK(DB::Open(options, path, cfs, &handles, &raw));
  db.reset(raw);
  check_layout();
  for (uint32_t n = 0; n < 1536; ++n) {
    ASSERT_OK(db->Get(ReadOptions(), handles[0], IndexKey(n), &value));
    EXPECT_EQ("default" + std::to_string(n), value);
    const Status s = db->Get(ReadOptions(), handles[1], IndexKey(n), &value);
    if (n == 1) {
      EXPECT_TRUE(s.IsNotFound());
    } else {
      ASSERT_OK(s);
      EXPECT_EQ(n == 0 ? "new-index" : "index" + std::to_string(n), value);
    }
    ASSERT_OK(db->Get(ReadOptions(), handles[2], DeltaKey(n), &value));
    EXPECT_EQ("delta" + std::to_string(n), value);
  }
  for (size_t i = 0; i < handles.size(); ++i) {
    ASSERT_OK(db->Get(ReadOptions(), handles[i],
                      i == 2 ? DeltaKey(9999) : IndexKey(9999), &value));
    EXPECT_EQ(handles[i]->GetName(), value);
  }
  ASSERT_OK(db->VerifyChecksum());
  for (auto* handle : handles) delete handle;
  handles.clear();
  db.reset();
  ASSERT_OK(DestroyDB(path, options));
}
}  // namespace
}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
