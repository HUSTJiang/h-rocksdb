// Copyright (c) 2011-present, Facebook, Inc. All rights reserved.
// Licensed under the Apache 2.0 License (see LICENSE.Apache).
#include <cstring>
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
#include "rocksdb/utilities/transaction_db.h"
#include "rocksdb/write_batch.h"
#include "test_util/sync_point.h"
#include "test_util/testharness.h"
#include "util/coding.h"
#include "utilities/transactions/gaussdb/gaussdb_txn_db.h"

namespace ROCKSDB_NAMESPACE {
namespace {
// Packed-key comparator model: common metadata is bytewise; the attribute is
// numeric LE32, deliberately ordered differently from raw bytes. Production
// KVPack's tag/collation comparator is supplied by GaussDB, not bundled here.
class PackedIndexTestComparator final : public Comparator {
 public:
  const char* Name() const override { return "test.PackedIndexComparator.v1"; }
  bool CanKeysWithDifferentByteContentsBeEqual() const override {
    return false;
  }
  int Compare(const Slice& a, const Slice& b) const override {
    EXPECT_GE(a.size(), 8U);
    EXPECT_GE(b.size(), 8U);
    if (a.size() < 8 || b.size() < 8) return a.compare(b);
    const int meta = memcmp(a.data(), b.data(), 8);
    if (meta) return meta;
    if (a.size() >= 12 && b.size() >= 12) {
      const auto av = DecodeFixed32(a.data() + 8),
                 bv = DecodeFixed32(b.data() + 8);
      if (av != bv) return av < bv ? -1 : 1;
    }
    return a.compare(b);
  }
  void FindShortestSeparator(std::string*, const Slice&) const override {}
  void FindShortSuccessor(std::string*) const override {}
};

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

TEST(RouteDeltaIntegrationTest, GaussdbTxnPackedPointChecksCsnAndOwnWrites) {
  const auto path = test::PerThreadDBPath("route-gaussdb-packed-point");
  PackedIndexTestComparator comparator;
  Options options;
  options.create_if_missing = options.create_missing_column_families = true;
  options.epoch_slab_options.enable_epoch_system = true;
  options.epoch_slab_options.fanout = 4;
  options.epoch_slab_options.non_bottom_stages = 2;
  options.epoch_slab_options.target_file_size = 32U << 10;
  options.write_buffer_size = 1U << 20;
  options.write_manifest_to_xlog = true;
  options.xlog_db_id = 1;
  uint64_t next_log = 1;
  options.write_to_xlog_func = [&next_log](XlogDBId, uint16_t, LogDataType,
                                           const char*, size_t, uint64_t* log, bool) {
    *log = next_log++;
    return IOStatus::OK();
  };
  ColumnFamilyOptions index(options);
  index.comparator = &comparator;
  RouteReadTableOptions route;
  route.hash_keys = {{13, 29, 47, 71}};
  route.block_size = 1024;
  index.table_factory.reset(NewRouteReadTableFactory(route));
  const std::vector<ColumnFamilyDescriptor> cfs = {
      {kDefaultColumnFamilyName, ColumnFamilyOptions(options)},
      {"index", index},
      {"delta", ColumnFamilyOptions(options)}};
  TransactionDBOptions transaction_options;
  transaction_options.write_policy = GAUSSDB;
  transaction_options.get_oldest_xid_callback = [] { return Xid{1}; };
  ASSERT_OK(DestroyDB(path, options));
  TransactionDB* raw = nullptr;
  std::vector<ColumnFamilyHandle*> handles;
  ASSERT_OK(TransactionDB::Open(options, transaction_options, path, cfs,
                                &handles, &raw));
  std::unique_ptr<TransactionDB> db(raw);
  auto* engine = static_cast<DBImpl*>(db->GetRootDB())->epoch_engine();
  ASSERT_NE(nullptr, engine);
  engine->StopCompactionThread();
  auto key = [](uint32_t n) {
    std::string out(8, 'm');
    PutFixed32(&out, n);
    return out;
  };
  unsigned next_xid = 10;
  auto begin = [&] {
    auto txn = std::unique_ptr<Transaction>(
        db->BeginTransaction(WriteOptions(), TransactionOptions()));
    EXPECT_OK(txn->SetName(std::to_string(next_xid++)));
    return txn;
  };
  auto baseline = begin();
  for (uint32_t i = 0; i < 300; ++i)
    ASSERT_OK(baseline->Put(handles[1], key(i), "value-" + std::to_string(i)));
  ASSERT_OK(baseline->CommitWithCsn(COMMITSEQNO_FIRST_NORMAL + 10));
  baseline.reset();
  ASSERT_OK(db->Flush(FlushOptions(), handles[1]));

  // Real GaussdbTxn::Get, as used by KVStore::TxnGet: CSN/xmin set, no
  // RocksDB ReadOptions::snapshot. Never bypass the transaction write batch.
  ReadOptions ro;
  ro.snapshot_csn = COMMITSEQNO_FIRST_NORMAL + 100;
  ro.xmin = 1;
  auto reader = begin();
  std::string value;
#ifndef NDEBUG
  unsigned direct_visible = 0;
  struct ResetSyncPoints {
    ~ResetSyncPoints() {
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->ClearAllCallBacks();
    }
  } reset_sync_points;
  SyncPoint::GetInstance()->SetCallBack(
      "RouteReadTable::GetLatestPoint:Visible",
      [&](void*) { ++direct_visible; });
  SyncPoint::GetInstance()->EnableProcessing();
#endif
  for (uint32_t i = 0; i < 300; ++i) {
    ASSERT_OK(reader->Get(ro, handles[1], key(i), &value));
    ASSERT_EQ("value-" + std::to_string(i), value);
  }
#ifndef NDEBUG
  ASSERT_EQ(300U, direct_visible);
#endif

  // Exercise the second direct entry as well: drain four root windows into
  // the bottom, retaining the real GaussDB snapshot checker during compaction.
  for (unsigned batch = 1; batch < 16; ++batch) {
    auto load = begin();
    for (uint32_t i = 0; i < 300; ++i)
      ASSERT_OK(load->Put(handles[1], key(i), "value-" + std::to_string(i)));
    ASSERT_OK(load->CommitWithCsn(COMMITSEQNO_FIRST_NORMAL + 10 + batch));
    load.reset();
    ASSERT_OK(db->Flush(FlushOptions(), handles[1]));
    // Publish each closure before accumulating a batched 16-file root merge,
    // which would coalesce these overlapping keys into a single leaf file.
    for (unsigned step = 0; step < 8; ++step) {
      auto task = engine->TEST_PlanNextTask();
      if (!task) break;
      ASSERT_OK(engine->TEST_StressExecuteTask(std::move(task)));
    }
  }
  for (unsigned step = 0; step < 32; ++step) {
    auto task = engine->TEST_PlanNextTask();
    if (!task) break;
    ASSERT_OK(engine->TEST_StressExecuteTask(std::move(task)));
  }
  ASSERT_GT(engine->sink_count(), 0U);
  const uint64_t route_id = engine->partition_map().AssignStableRoute(key(0));
  const auto snap = engine->current_snapshot();
  for (uint32_t level = 0; level < snap->num_levels(); ++level)
    ASSERT_TRUE(snap->PartitionFiles(level, snap->PathPartition(route_id, level)).empty());
  ASSERT_NE(nullptr, snap->FindBottomFile(route_id, comparator, key(0)));
  for (uint32_t i = 0; i < 300; ++i) {
    ASSERT_OK(reader->Get(ro, handles[1], key(i), &value));
    ASSERT_EQ("value-" + std::to_string(i), value);
  }
#ifndef NDEBUG
  ASSERT_EQ(600U, direct_visible);
#endif

  auto writer = begin();
  ASSERT_OK(writer->Put(handles[1], key(0), "uncommitted"));
  ASSERT_OK(writer->Delete(handles[1], key(1)));
  ASSERT_OK(writer->FlushWriteBufferToDB());
  ASSERT_OK(db->Flush(FlushOptions(), handles[1]));
  ASSERT_OK(reader->Get(ro, handles[1], key(0), &value));
  ASSERT_EQ("value-0", value);
  ASSERT_OK(reader->Get(ro, handles[1], key(1), &value));
  ASSERT_EQ("value-1", value);  // invisible deletion cannot terminate lookup
  ASSERT_OK(writer->Get(ro, handles[1], key(0), &value));
  ASSERT_EQ("uncommitted", value);  // own flushed write is visible
  ASSERT_TRUE(writer->Get(ro, handles[1], key(1), &value).IsNotFound());
  ASSERT_OK(writer->Put(handles[1], key(2), "local-batch"));
  ASSERT_OK(writer->Get(ro, handles[1], key(2), &value));
  ASSERT_EQ("local-batch", value);
  ASSERT_OK(writer->CommitWithCsn(COMMITSEQNO_FIRST_NORMAL + 200));
  writer.reset();
  ASSERT_OK(db->Flush(FlushOptions(), handles[1]));
  ASSERT_OK(reader->Get(ro, handles[1], key(0), &value));
  ASSERT_EQ("value-0", value);  // committed after this query's CSN
  ReadOptions latest = ro;
  latest.snapshot_csn = COMMITSEQNO_FIRST_NORMAL + 300;
  ASSERT_OK(reader->Get(latest, handles[1], key(0), &value));
  ASSERT_EQ("uncommitted", value);
  ASSERT_TRUE(reader->Get(latest, handles[1], key(1), &value).IsNotFound());
  auto aborted = begin();
  ASSERT_OK(aborted->Put(handles[1], key(3), "aborted"));
  ASSERT_OK(aborted->Delete(handles[1], key(4)));
  ASSERT_OK(aborted->FlushWriteBufferToDB());
  ASSERT_OK(db->Flush(FlushOptions(), handles[1]));
  ASSERT_OK(aborted->Rollback());
  aborted.reset();
  ASSERT_OK(reader->Get(latest, handles[1], key(3), &value));
  ASSERT_EQ("value-3", value);
  ASSERT_OK(reader->Get(latest, handles[1], key(4), &value));
  ASSERT_EQ("value-4", value);
  reader.reset();
  for (auto* handle : handles) delete handle;
  handles.clear();
  db.reset();
  ASSERT_OK(TransactionDB::Open(options, transaction_options, path, cfs,
                               &handles, &raw));
  db.reset(raw);
  static_cast<DBImpl*>(db->GetRootDB())->epoch_engine()->StopCompactionThread();
  reader = begin();
  ASSERT_OK(reader->Get(ro, handles[1], key(0), &value));
  ASSERT_EQ("value-0", value);
  ASSERT_OK(reader->Get(latest, handles[1], key(0), &value));
  ASSERT_EQ("uncommitted", value);
  ASSERT_TRUE(reader->Get(latest, handles[1], key(1), &value).IsNotFound());
  ASSERT_OK(reader->Get(latest, handles[1], key(3), &value));
  ASSERT_EQ("value-3", value);
  reader.reset();
  for (auto* handle : handles) delete handle;
  handles.clear();
  db.reset();
  ASSERT_OK(DestroyDB(path, options));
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
