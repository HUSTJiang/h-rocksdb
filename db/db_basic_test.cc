//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include <algorithm>
#include <array>
#include <atomic>
#include <condition_variable>
#include <cstring>
#include <mutex>
#include <set>
#include <thread>

#include "db/db_test_util.h"
#include "db/read_callback.h"
#include "options/options_helper.h"
#include "port/stack_trace.h"
#include "rocksdb/filter_policy.h"
#include "rocksdb/flush_block_policy.h"
#include "rocksdb/merge_operator.h"
#include "rocksdb/perf_context.h"
#include "rocksdb/slice_transform.h"
#include "rocksdb/table.h"
#include "rocksdb/utilities/debug.h"
#include "rocksdb/utilities/delta_cu_memtable.h"
#include "rocksdb/utilities/transaction.h"
#include "rocksdb/utilities/transaction_db.h"
#include "table/block_based/block_based_table_reader.h"
#include "table/block_based/block_builder.h"
#include "table/block_based/block_cache.h"
#include "table/block_based/cudesc_block_fence.h"
#include "table/block_based/filter_policy_internal.h"
#include "table/get_context.h"
#include "test_util/kvpack_point_comparator.h"
#include "test_util/sync_point.h"
#include "util/coding.h"
#include "util/compression.h"
#include "util/file_checksum_helper.h"
#include "util/random.h"
#include "util/scope_guard.h"
#include "utilities/counted_fs.h"
#include "utilities/fault_injection_env.h"
#include "utilities/merge_operators.h"
#include "utilities/merge_operators/string_append/stringappend.h"
#include "utilities/transactions/gaussdb/utils/all_versions_iterator_impl.h"
#include "utilities/transactions/gaussdb/callback.h"
#include "utilities/transactions/write_prepared_txn_db.h"
#include "utilities/write_batch_with_index/write_batch_with_index_internal.h"

namespace ROCKSDB_NAMESPACE {

static bool enable_io_uring = true;
extern "C" bool RocksDbIOUringEnable() { return enable_io_uring; }

class DBBasicTest : public DBTestBase {
 public:
  DBBasicTest() : DBTestBase("db_basic_test", /*env_do_fsync=*/false) {}
};

namespace {

Options NativePointOptions(
    const Comparator* comparator = BytewiseComparator()) {
  Options options;
  options.create_if_missing = true;
  options.comparator = comparator;
  options.write_buffer_size = 64U << 10;
  options.target_file_size_base = 64U << 10;
  options.compression = kNoCompression;
  options.disable_auto_compactions = true;
  options.avoid_flush_during_shutdown = true;
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  BlockBasedTableOptions table;
  table.block_size = 512;
  table.filter_policy.reset(NewBloomFilterPolicy(10, false));
  options.table_factory.reset(NewBlockBasedTableFactory(table));
  return options;
}
struct NativePointSyncGuard {
  ~NativePointSyncGuard() {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  }
};
class AllVersionCacheProbe : public AllVersionsIteratorForDelta {
 public:
  using AllVersionsIteratorForDelta::AllVersionsIteratorForDelta;
  using AllVersionsIteratorForDelta::LookupVersion;
  using AllVersionsIteratorForDelta::RememberVersion;
};
std::string NativePointKey(int i) {
  char buffer[32];
  snprintf(buffer, sizeof(buffer), "%012d", i);
  return buffer;
}
// Opaque bytewise model of db/relation/column/CU order, not wire offsets.
std::string CudescBytewiseTestKey(uint32_t column, uint32_t cu) {
  std::string key;
  for (uint32_t field : {1U, 7U, column, cu}) {
    for (int shift = 24; shift >= 0; shift -= 8) {
      key.push_back(static_cast<char>(field >> shift));
    }
  }
  return key;
}
// Wire-shaped cudesc model: cluster, tablespace, database, relation, column
// and CU are all big-endian 4-byte fields. Only the 16/20/24-byte prefix
// widths are used by the acceleration; the values are arbitrary test data.
std::string CudescWireTestKey(uint32_t column, uint32_t cu,
                              uint32_t relation = 11) {
  std::string key;
  for (uint32_t field : {1U, 7U, 9U, relation, column, cu}) {
    for (int shift = 24; shift >= 0; shift -= 8) {
      key.push_back(static_cast<char>(field >> shift));
    }
  }
  return key;
}
// Access-call-shaped Delta key: 16-byte CU prefix, 4-byte offset, 8-byte event.
std::string DeltaCuTestKey(uint64_t cu, uint32_t offset, uint64_t event) {
  std::string key(28, '\0');
  key[3] = 1;
  key[7] = 101;  // fixed relation namespace for this model
  for (unsigned i = 0; i < 8; ++i)
    key[8 + i] = static_cast<char>(cu >> (56 - 8 * i));
  for (unsigned i = 0; i < 4; ++i)
    key[16 + i] = static_cast<char>(offset >> (24 - 8 * i));
  for (unsigned i = 0; i < 8; ++i)
    key[20 + i] = static_cast<char>(event >> (56 - 8 * i));
  return key;
}
std::string DeltaCuCudescTestKey(uint64_t cu, unsigned column) {
  std::string key;
  PutFixed32(&key, 1);
  PutFixed32(&key, 101);
  PutFixed32(&key, column);
  PutFixed64(&key, cu);
  return key;
}
}  // namespace

TEST_F(DBBasicTest, IndexCudescOrdinaryIteratorArenaCleanup) {
  size_t arena_cleanups = 0;
  NativePointSyncGuard guard;
  SyncPoint::GetInstance()->SetCallBack("IndexIterator::ArenaOwnedCleanup",
                                        [&](void*) { ++arena_cleanups; });
  SyncPoint::GetInstance()->EnableProcessing();
  for (bool accelerated : {false, true}) {
    auto options = NativePointOptions();
    options.enable_index_cf_acceleration = accelerated;
    options.enable_cudesc_cf_acceleration = accelerated;
    DestroyAndReopen(options);
    CreateAndReopenWithCF({"index", "cudesc", "other"}, options);
    for (unsigned which : {1U, 2U, 3U}) {
      SCOPED_TRACE(which);
      ASSERT_OK(Put(which, "key", "old"));
      ASSERT_OK(Flush(which));
      const Snapshot* snapshot = db_->GetSnapshot();
      ReadOptions ro;
      ro.snapshot = snapshot;
      const auto before = arena_cleanups;
      std::unique_ptr<Iterator> old(db_->NewIterator(ro, handles_[which]));
      ASSERT_EQ(before + unsigned(accelerated && which != 3), arena_cleanups);
      ASSERT_OK(Put(which, "key", "new"));
      ASSERT_OK(Flush(which));
      ASSERT_OK(db_->CompactRange(CompactRangeOptions(), handles_[which],
                                 nullptr, nullptr));
      old->Seek("key");
      ASSERT_TRUE(old->Valid());
      ASSERT_EQ("old", old->value().ToString());
      old->Prev();
      ASSERT_FALSE(old->Valid());
      old->SeekToFirst();
      ASSERT_TRUE(old->Valid());
      ASSERT_OK(db_->DropColumnFamily(handles_[which]));
      old->Seek("key");
      ASSERT_TRUE(old->Valid());
      ASSERT_EQ("old", old->value().ToString());
      ASSERT_OK(old->status());
      old.reset();
      db_->ReleaseSnapshot(snapshot);
    }
  }
}

TEST_F(DBBasicTest, IndexIteratorLevelGapReseekAndRangeTombstoneBounds) {
  for (const std::string name : {"index", "cudesc"}) {
    SCOPED_TRACE(name);
    const auto key = [&](int cu) {
      return name == "cudesc" ? CudescBytewiseTestKey(2, cu)
                              : NativePointKey(cu);
    };
    auto options = NativePointOptions();
    options.merge_operator.reset();
    options.env = env_;
    DestroyAndReopen(options);
    CreateAndReopenWithCF({name, "index_control"}, options);
    for (int cf : {1, 2}) {
      ASSERT_OK(Put(cf, key(4000), "right"));
      ASSERT_OK(Flush(cf));
      ASSERT_OK(db_->CompactRange(CompactRangeOptions(), handles_[cf], nullptr,
                                  nullptr));
    }
    NativePointSyncGuard guard;
    unsigned gaps = 0;
    SyncPoint::GetInstance()->SetCallBack("IndexIterator::LevelGap",
                                          [&](void*) { ++gaps; });
    SyncPoint::GetInstance()->EnableProcessing();
    auto lo_key = key(2000), hi_key = key(3000);
    Slice lower(lo_key), upper(hi_key);
    ReadOptions ro;
    ro.iterate_lower_bound = &lower;
    ro.iterate_upper_bound = &upper;
    std::unique_ptr<Iterator> it(db_->NewIterator(ro, handles_[1]));
    it->Seek(lo_key);
    ASSERT_FALSE(it->Valid());
    ASSERT_OK(it->status());
    ASSERT_GT(gaps, 0U);
    RecordProperty(name + "_gap_prunes", static_cast<int>(gaps));
    const auto saved_gaps = gaps;
    std::unique_ptr<Iterator> control(db_->NewIterator(ro, handles_[2]));
    control->Seek(lo_key);
    ASSERT_FALSE(control->Valid());
    ASSERT_OK(control->status());
    ASSERT_EQ(gaps, saved_gaps);
    auto expanded = key(4001);
    upper = Slice(expanded);
    it->Seek(lo_key);
    ASSERT_TRUE(it->Valid());
    ASSERT_EQ(it->value(), Slice("right"));
    it->SeekForPrev(key(4000));
    ASSERT_TRUE(it->Valid());
    ASSERT_EQ(it->key(), Slice(key(4000)));
    it.reset();
    control.reset();
    // Keep range tombstones in the output and compare the protected old view.
    ASSERT_OK(Put(1, key(2000), "old"));
    const Snapshot* snapshot = db_->GetSnapshot();
    ASSERT_OK(
        db_->DeleteRange(WriteOptions(), handles_[1], key(1000), key(3500)));
    ASSERT_OK(Flush(1));
    ASSERT_OK(db_->CompactRange(CompactRangeOptions(), handles_[1], nullptr,
                                nullptr));
    hi_key = key(2001);
    upper = Slice(hi_key);
    it.reset(db_->NewIterator(ro, handles_[1]));
    it->Seek(lo_key);
    ASSERT_FALSE(it->Valid());
    ASSERT_OK(it->status());
    it.reset();
    ro.snapshot = snapshot;
    it.reset(db_->NewIterator(ro, handles_[1]));
    it->Seek(lo_key);
    ASSERT_TRUE(it->Valid());
    ASSERT_EQ(it->value(), Slice("old"));
    it.reset();
    db_->ReleaseSnapshot(snapshot);
  }
}

TEST_F(DBBasicTest, DeltaAccelerationAndMemtableSelection) {
  DBOptions defaults;
  ASSERT_TRUE(defaults.enable_delta_cf_acceleration);
  ASSERT_TRUE(defaults.delta_cf_use_cu_memtable);
  for (bool enabled : {false, true}) {
    for (bool cu_memtable : {false, true}) {
      SCOPED_TRACE(enabled);
      SCOPED_TRACE(cu_memtable);
      auto options = NativePointOptions();
      options.env = env_;
      options.enable_delta_cf_acceleration = enabled;
      options.delta_cf_use_cu_memtable = cu_memtable;
      DestroyAndReopen(options);
      CreateAndReopenWithCF({"delta"}, options);
      auto key = [](uint32_t offset) {
        std::string result(28, '\0');
        result[3] = 1;
        result[7] = 2;
        result[15] = 3;
        for (unsigned i = 0; i < 4; ++i) {
          result[16 + i] = static_cast<char>(offset >> (24 - 8 * i));
        }
        result[27] = 1;
        return result;
      };
      for (int phase = 0; phase < 2; ++phase) {
        auto effective = db_->GetOptions(handles_[1]);
        ASSERT_EQ(enabled, effective.enable_delta_local_lifecycle);
        ASSERT_EQ(enabled && cu_memtable,
                  effective.memtable_factory->IsInstanceOf(
                      DeltaCuMemTableFactory::kClassName()));
        ASSERT_EQ(!(enabled && cu_memtable),
                  effective.memtable_factory->IsInstanceOf(
                      SkipListFactory::kClassName()));
        for (unsigned i = 0; i < 128; ++i) {
          ASSERT_OK(Put(1, key(i), "value"));
        }
        ASSERT_OK(Flush(1));
        for (unsigned i = 0; i < 32; ++i) {
          ASSERT_OK(Delete(1, key(i)));
        }
        ASSERT_OK(Flush(1));
        ASSERT_EQ("NOT_FOUND", Get(1, key(3)));
        ASSERT_EQ("value", Get(1, key(64)));
        std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions(), handles_[1]));
        iter->SeekToFirst();
        unsigned count = 0;
        for (; iter->Valid(); iter->Next()) ++count;
        ASSERT_OK(iter->status());
        ASSERT_EQ(96U, count);
        iter.reset();
        if (phase == 0) {
          ReopenWithColumnFamilies({"default", "delta"}, options);
        }
      }
      Destroy(options);
    }
  }
}

TEST_F(DBBasicTest, DeltaCuDataFlushCompression) {
  if (!LZ4_Supported() || !ZSTD_Supported()) {
    ROCKSDB_GTEST_SKIP("This test requires both SST codecs");
  }
  auto options = NativePointOptions();
  options.merge_operator.reset();
  options.compression = kLZ4HCCompression;
  options.compression_opts.enabled = true;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"delta", "cudesc"}, options);
  const std::string value(512, 'x');
  const auto old_key = DeltaCuTestKey(1, 0, 1);
  const auto new_key = DeltaCuTestKey(2, 0, 1);
  ASSERT_OK(Put(1, old_key, value));
  ASSERT_OK(Flush(1));

  options.compression_opts.enabled = false;
  ReopenWithColumnFamilies({"default", "delta", "cudesc"}, options);
  ASSERT_OK(Put(1, new_key, value));
  ASSERT_OK(Put(2, DeltaCuCudescTestKey(2, 0), value));
  ASSERT_OK(Flush(1));
  ASSERT_OK(Flush(2));

  TablePropertiesCollection data;
  ASSERT_OK(db_->GetPropertiesOfAllTables(handles_[1], &data));
  ASSERT_EQ(2U, data.size());
  std::multiset<std::string> codecs;
  for (const auto& file : data) {
    codecs.insert(file.second->compression_name);
  }
  const std::multiset<std::string> expected{
      CompressionTypeToString(kLZ4HCCompression),
      CompressionTypeToString(kZSTD)};
  ASSERT_EQ(expected, codecs);

  TablePropertiesCollection cudesc;
  ASSERT_OK(db_->GetPropertiesOfAllTables(handles_[2], &cudesc));
  ASSERT_EQ(1U, cudesc.size());
  ASSERT_EQ(CompressionTypeToString(kLZ4HCCompression),
            cudesc.begin()->second->compression_name);

  ReopenWithColumnFamilies({"default", "delta", "cudesc"}, options);
  ASSERT_EQ(value, Get(1, old_key));
  ASSERT_EQ(value, Get(1, new_key));
#ifndef NDEBUG
  ASSERT_OK(dbfull()->TEST_CompactRange(0, nullptr, nullptr, handles_[1],
                                        /*disallow_trivial_move=*/true));
  data.clear();
  ASSERT_OK(db_->GetPropertiesOfAllTables(handles_[1], &data));
  ASSERT_FALSE(data.empty());
  for (const auto& file : data) {
    ASSERT_EQ(CompressionTypeToString(kZSTD), file.second->compression_name);
  }
  ASSERT_EQ(value, Get(1, old_key));
  ASSERT_EQ(value, Get(1, new_key));
#endif
  ASSERT_OK(Delete(1, old_key));
  ASSERT_OK(Flush(1));
  ASSERT_EQ("NOT_FOUND", Get(1, old_key));
  ASSERT_EQ(value, Get(1, new_key));
}

TEST_F(DBBasicTest, DeltaCuConcurrentLifecycleStress) {
  auto options = NativePointOptions();
  options.create_missing_column_families = true;
  options.write_wal_to_xlog = false;
  options.write_manifest_to_xlog = false;
  options.enable_delta_cf_acceleration = true;
  options.delta_cf_use_cu_memtable = true;
  TransactionDBOptions txoptions;
  txoptions.write_policy = GAUSSDB;
  txoptions.default_write_batch_flush_threshold = 0;
  txoptions.get_oldest_xid_callback = [] { return Xid{3}; };
  txoptions.get_dws_csn_callback = [](uint64_t) {
    return uint64_t{COMMITSEQNO_INPROGRESS};
  };
  const auto path = dbname_ + "-delta-cu-concurrent";
  std::vector<ColumnFamilyDescriptor> descriptors{
      {"default", ColumnFamilyOptions(options)},
      {"index", ColumnFamilyOptions(options)},
      {"delta", ColumnFamilyOptions(options)},
      {"cudesc", ColumnFamilyOptions(options)}};
  std::vector<ColumnFamilyHandle*> cf;
  TransactionDB* db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txoptions, path, descriptors, &cf,
                                &db));
  auto cleanup = MakeScopeGuard([&] {
    for (auto* h : cf) delete h;
    delete db;
    EXPECT_OK(DestroyDB(path, options));
  });
  ASSERT_TRUE(db->GetOptions(cf[2])
                  .memtable_factory->IsInstanceOf(
                      DeltaCuMemTableFactory::kClassName()));

  constexpr unsigned kCus = 8;
  constexpr unsigned kTxPerCu = 8;
  constexpr unsigned kRowsPerTx = 100;
  constexpr unsigned kExpected = kRowsPerTx * kTxPerCu;
  constexpr unsigned kColumns = 2;
  constexpr unsigned kWriters = 4;
  constexpr unsigned kMergers = 2;

  auto delta_key = DeltaCuTestKey;
  auto cudesc_key = DeltaCuCudescTestKey;
  auto check = [](const Status& status) {
    if (!status.ok()) {
      fprintf(stderr, "delta CU lifecycle: %s\n", status.ToString().c_str());
      std::abort();
    }
  };

  std::atomic<uint64_t> csn{100};
  std::atomic<uint64_t> next_xid{1000};
  std::atomic<unsigned> next_slot{0};
  std::array<std::atomic<unsigned>, kCus> completed{};
  std::array<std::atomic<bool>, kCus> closed{};
  std::array<std::atomic<bool>, kCus> claimed{};
  std::array<std::atomic<bool>, kCus> merged{};
  std::mutex mutex;
  std::condition_variable state_changed;
  std::atomic<bool> writers_done{false};

  auto begin = [&] {
    WriteOptions write;
    write.protection_bytes_per_key = 8;
    std::unique_ptr<Transaction> tx(db->BeginTransaction(write));
    check(tx == nullptr ? Status::Aborted("begin") : Status::OK());
    check(tx->SetName(std::to_string(next_xid.fetch_add(1))));
    tx->DisableIndexing();
    tx->SetSnapshot();
    return tx;
  };
  auto commit = [&](Transaction* tx) {
    check(tx->FlushWriteBufferToDB());
    check(tx->Prepare());
    check(tx->CommitWithCsn(csn.fetch_add(1)));
  };

  auto writer = [&] {
    constexpr unsigned kTotalSlots = kCus * kTxPerCu;
    while (true) {
      const unsigned slot = next_slot.fetch_add(1);
      if (slot >= kTotalSlots) return;
      const unsigned cu = slot / kTxPerCu;
      const unsigned tx_slot = slot % kTxPerCu;
      auto tx = begin();
      for (unsigned row = 0; row < kRowsPerTx; ++row) {
        const uint32_t offset = tx_slot * kRowsPerTx + row;
        check(tx->PutUnlock(cf[2], delta_key(1000 + cu, offset, 1),
                            std::string(64, 'd')));
        if ((row + 1) % 32 == 0) {
          check(tx->FlushWriteBufferToDB());
        }
      }
      commit(tx.get());
      if (completed[cu].fetch_add(1) + 1 == kTxPerCu) {
        {
          std::lock_guard<std::mutex> lock(mutex);
          closed[cu].store(true, std::memory_order_release);
        }
        state_changed.notify_all();
      }
    }
  };

  auto merger = [&] {
    while (true) {
      unsigned cu = kCus;
      {
        std::unique_lock<std::mutex> lock(mutex);
        state_changed.wait(lock, [&] {
          for (unsigned i = 0; i < kCus; ++i) {
            if (closed[i].load(std::memory_order_acquire) &&
                !claimed[i].load() && !merged[i].load()) {
              return true;
            }
          }
          return writers_done.load();
        });
        for (unsigned i = 0; i < kCus; ++i) {
          if (closed[i].load(std::memory_order_acquire) &&
              !claimed[i].load() && !merged[i].load()) {
            cu = i;
            claimed[i].store(true, std::memory_order_release);
            break;
          }
        }
        if (cu == kCus) {
          bool all_merged = true;
          for (unsigned i = 0; i < kCus; ++i) {
            if (!merged[i].load(std::memory_order_acquire)) {
              all_merged = false;
              break;
            }
          }
          if (all_merged) return;
          state_changed.wait_for(lock, std::chrono::milliseconds(1));
          continue;
        }
      }

      bool success = false;
      for (unsigned attempt = 0; attempt < 200 && !success; ++attempt) {
        auto tx = begin();
        const auto low = delta_key(1000 + cu, 0, 0).substr(0, 16);
        const auto high = delta_key(1000 + cu + 1, 0, 0).substr(0, 16);
        Slice lower(low), upper(high);
        ReadOptions read;
        read.xmin = 3;
        read.snapshot_csn = csn.load();
        read.iterate_lower_bound = &lower;
        read.iterate_upper_bound = &upper;
        std::unique_ptr<AllVersionsIterator> iterator(
            db->GetAllVersionsForDelta(read, cf[2]));
        check(iterator == nullptr ? Status::Aborted("iterator") : Status::OK());
        tx->RegisterAllversionIterator(iterator.get());
        std::vector<std::string> keys;
        bool unresolved = false;
        for (iterator->SeekToFirst(); iterator->Valid(); iterator->Next()) {
          const auto entry = iterator->Entry();
          check(entry.key.starts_with(lower) ? Status::OK()
                                             : Status::Corruption("bound"));
          if (entry.xmin_type != SequenceType::CSN) {
            unresolved = true;
            continue;
          }
          if (entry.xmin > read.snapshot_csn) continue;
          if (entry.xmax_type == SequenceType::CSN &&
              entry.xmax <= read.snapshot_csn) {
            continue;
          }
          if (entry.xmax_type == SequenceType::XID) {
            unresolved = true;
            continue;
          }
          keys.push_back(entry.key.ToString());
        }
        check(iterator->status());
        iterator.reset();
        if (unresolved || keys.size() != kExpected) {
          check(tx->Rollback());
          std::this_thread::sleep_for(std::chrono::milliseconds(1));
          continue;
        }
        for (unsigned column = 0; column < kColumns; ++column) {
          check(tx->PutUnlock(cf[3], cudesc_key(1000 + cu, column),
                              "model-cu"));
        }
        for (size_t i = 0; i < keys.size(); ++i) {
          check(tx->Delete(cf[2], keys[i]));
          if ((i + 1) % 128 == 0) check(tx->FlushWriteBufferToDB());
        }
        commit(tx.get());
        success = true;
      }
      check(success ? Status::OK() : Status::Aborted("merge retries"));
      {
        std::lock_guard<std::mutex> lock(mutex);
        merged[cu].store(true, std::memory_order_release);
      }
      state_changed.notify_all();
    }
  };

  std::vector<std::thread> writers;
  std::vector<std::thread> mergers;
  for (unsigned i = 0; i < kWriters; ++i) writers.emplace_back(writer);
  for (unsigned i = 0; i < kMergers; ++i) mergers.emplace_back(merger);
  for (auto& thread : writers) thread.join();
  {
    std::lock_guard<std::mutex> lock(mutex);
    writers_done.store(true, std::memory_order_release);
  }
  state_changed.notify_all();
  for (auto& thread : mergers) thread.join();
  for (unsigned i = 0; i < kCus; ++i) {
    ASSERT_TRUE(merged[i].load());
  }

  auto verify = [&](const char* phase) {
    for (unsigned cu = 0; cu < kCus; ++cu) {
      auto tx = begin();
      const auto low = delta_key(1000 + cu, 0, 0).substr(0, 16);
      const auto high = delta_key(1000 + cu + 1, 0, 0).substr(0, 16);
      Slice lower(low), upper(high);
      ReadOptions read;
      read.xmin = 3;
      read.snapshot_csn = csn.load();
      read.iterate_lower_bound = &lower;
      read.iterate_upper_bound = &upper;
      std::unique_ptr<AllVersionsIterator> iterator(
          db->GetAllVersionsForDelta(read, cf[2]));
      ASSERT_NE(iterator, nullptr);
      tx->RegisterAllversionIterator(iterator.get());
      unsigned live = 0;
      for (iterator->SeekToFirst(); iterator->Valid(); iterator->Next()) {
        const auto entry = iterator->Entry();
        ASSERT_TRUE(entry.key.starts_with(lower));
        if (entry.xmin_type == SequenceType::CSN &&
            entry.xmin <= read.snapshot_csn &&
            !(entry.xmax_type == SequenceType::CSN &&
              entry.xmax <= read.snapshot_csn)) {
          ++live;
        }
      }
      ASSERT_OK(iterator->status());
      iterator.reset();
      ASSERT_OK(tx->Rollback());
      EXPECT_EQ(0U, live) << phase << " cu " << cu;
      for (unsigned column = 0; column < kColumns; ++column) {
        std::string value;
        ASSERT_OK(db->Get(ReadOptions(), cf[3],
                          cudesc_key(1000 + cu, column), &value));
        EXPECT_EQ("model-cu", value);
      }
    }
  };

  for (auto* handle : cf) {
    ASSERT_OK(db->Flush(FlushOptions(), handle));
  }
  CompactRangeOptions compact;
  compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db->CompactRange(compact, cf[2], nullptr, nullptr));
  verify("after-drain");

  for (auto* handle : cf) delete handle;
  cf.clear();
  delete db;
  db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txoptions, path, descriptors, &cf,
                                &db));
  verify("after-reopen");
}

TEST_F(DBBasicTest, DeltaCuSstDataMemtableConsumePointGet) {
  auto options = NativePointOptions();
  options.create_missing_column_families = true;
  options.write_wal_to_xlog = false;
  options.write_manifest_to_xlog = false;
  TransactionDBOptions txoptions;
  txoptions.write_policy = GAUSSDB;
  txoptions.default_write_batch_flush_threshold = 0;
  txoptions.get_oldest_xid_callback = [] { return Xid{3}; };
  txoptions.get_dws_csn_callback = [](uint64_t) {
    return uint64_t{COMMITSEQNO_INPROGRESS};
  };
  const auto path = dbname_ + "-delta-cu-point-get";
  std::vector<ColumnFamilyDescriptor> descriptors{
      {"default", ColumnFamilyOptions(options)},
      {"index", ColumnFamilyOptions(options)},
      {"delta", ColumnFamilyOptions(options)},
      {"cudesc", ColumnFamilyOptions(options)}};
  std::vector<ColumnFamilyHandle*> cf;
  TransactionDB* db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txoptions, path, descriptors, &cf,
                                &db));
  auto cleanup = MakeScopeGuard([&] {
    for (auto* h : cf) delete h;
    delete db;
    EXPECT_OK(DestroyDB(path, options));
  });

  constexpr uint64_t kCu = 1000;
  constexpr unsigned kRows = 256;
  constexpr unsigned kDeleteBatch = 64;
  std::atomic<uint64_t> csn{100};
  std::atomic<uint64_t> next_xid{1000};
  auto begin = [&] {
    WriteOptions write;
    write.protection_bytes_per_key = 8;
    std::unique_ptr<Transaction> tx(db->BeginTransaction(write));
    EXPECT_NE(tx, nullptr);
    EXPECT_OK(tx->SetName(std::to_string(next_xid.fetch_add(1))));
    tx->DisableIndexing();
    tx->SetSnapshot();
    return tx;
  };
  auto commit = [&](Transaction* tx) {
    ASSERT_OK(tx->FlushWriteBufferToDB());
    ASSERT_OK(tx->Prepare());
    ASSERT_OK(tx->CommitWithCsn(csn.fetch_add(1)));
  };

  {
    auto tx = begin();
    for (unsigned row = 0; row < kRows; ++row) {
      ASSERT_OK(tx->PutUnlock(cf[2], DeltaCuTestKey(kCu, row, 1),
                              std::string(64, 'd')));
    }
    commit(tx.get());
  }
  // Data is now in an SST, but nothing has been consumed.
  ASSERT_OK(db->Flush(FlushOptions(), cf[2]));

  // Consume in multiple small transactions so each commit stays below the
  // eager-reclaim threshold; the proofs remain in the mutable memtable.
  for (unsigned first = 0; first < kRows; first += kDeleteBatch) {
    auto tx = begin();
    for (unsigned row = first; row < first + kDeleteBatch; ++row) {
      ASSERT_OK(tx->Delete(cf[2], DeltaCuTestKey(kCu, row, 1)));
    }
    commit(tx.get());
  }

  auto live_versions = [&]() {
    auto tx = begin();
    const auto low = DeltaCuTestKey(kCu, 0, 0).substr(0, 16);
    const auto high = DeltaCuTestKey(kCu + 1, 0, 0).substr(0, 16);
    Slice lower(low), upper(high);
    ReadOptions read;
    read.xmin = 3;
    read.snapshot_csn = csn.load();
    read.iterate_lower_bound = &lower;
    read.iterate_upper_bound = &upper;
    std::unique_ptr<AllVersionsIterator> iterator(
        db->GetAllVersionsForDelta(read, cf[2]));
    EXPECT_NE(iterator, nullptr);
    if (iterator == nullptr) return 0U;
    tx->RegisterAllversionIterator(iterator.get());
    unsigned live = 0;
    for (iterator->SeekToFirst(); iterator->Valid(); iterator->Next()) {
      const auto entry = iterator->Entry();
      EXPECT_TRUE(entry.key.starts_with(lower));
      if (entry.xmin_type == SequenceType::CSN &&
          entry.xmin <= read.snapshot_csn &&
          !(entry.xmax_type == SequenceType::CSN &&
            entry.xmax <= read.snapshot_csn)) {
        ++live;
      }
    }
    EXPECT_OK(iterator->status());
    iterator.reset();
    EXPECT_OK(tx->Rollback());
    return live;
  };
  auto expect_gone = [&](const char* phase) {
    for (unsigned row = 0; row < kRows; ++row) {
      std::string value;
      const Status status = db->Get(ReadOptions(), cf[2],
                                    DeltaCuTestKey(kCu, row, 1), &value);
      EXPECT_TRUE(status.IsNotFound())
          << phase << " row " << row << ": " << status.ToString();
    }
    EXPECT_EQ(0U, live_versions()) << phase;
  };

  // Prove the consume proofs are still in the mutable/immutable memtables at
  // the first checkpoint; otherwise this test would silently degrade into the
  // consume-in-SST case.
  std::string consume_stats;
  ASSERT_TRUE(db->GetProperty(cf[2], DB::Properties::kDeltaCuIndexStats,
                              &consume_stats));
  EXPECT_NE(std::string::npos,
            consume_stats.find("\"consume_stored_entries\":256"))
      << consume_stats;

  expect_gone("data-sst-consume-memtable");
  // Flush the consume proofs; the older DATA SST must still be shadowed.
  ASSERT_OK(db->Flush(FlushOptions(), cf[2]));
  expect_gone("data-sst-consume-sst");
  CompactRangeOptions compact;
  compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db->CompactRange(compact, cf[2], nullptr, nullptr));
  expect_gone("after-compaction");

  for (auto* handle : cf) delete handle;
  cf.clear();
  delete db;
  db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txoptions, path, descriptors, &cf,
                                &db));
  expect_gone("after-reopen");
}

TEST_F(DBBasicTest, IndexCudescAllVersionsDifferential) {
  for (bool accelerated : {false, true}) {
    SCOPED_TRACE(accelerated);
    auto options = NativePointOptions();
    options.enable_cudesc_cf_acceleration = accelerated;
    options.create_missing_column_families = true;
    options.write_wal_to_xlog = false;
    options.write_manifest_to_xlog = false;
    TransactionDBOptions txoptions;
    txoptions.write_policy = GAUSSDB;
    txoptions.get_oldest_xid_callback = [] { return Xid{3}; };
    const auto path = dbname_ + "-hotpath";
    TransactionDB* db = nullptr;
    std::vector<ColumnFamilyHandle*> cf;
    ASSERT_OK(TransactionDB::Open(options, txoptions, path,
                                  {{"default", ColumnFamilyOptions(options)},
                                   {"index", ColumnFamilyOptions(options)},
                                   {"cudesc", ColumnFamilyOptions(options)},
                                   {"control", ColumnFamilyOptions(options)}},
                                  &cf, &db));
    auto cleanup = MakeScopeGuard([&] {
      for (auto* h : cf) delete h;
      delete db;
      EXPECT_OK(DestroyDB(path, options));
    });
    uint64_t xid = 100, csn = 100;
    auto begin = [&] {
      std::unique_ptr<Transaction> tx(db->BeginTransaction(WriteOptions()));
      EXPECT_OK(tx->SetName(std::to_string(++xid)));
      return tx;
    };
    ReadOptions ro;
    ro.xmin = 3;
    ro.snapshot_csn = 10000;
    {
      AllVersionCacheProbe cache(static_cast<GaussdbTxnDB*>(db), cf[1], &ro);
      CommitSequenceNumber found = 0;
      ASSERT_FALSE(cache.LookupVersion(1000, &found));
      for (unsigned i = 0; i < 10; ++i)
        cache.RememberVersion(1000 + i, 100 + i, 1, 1000 + i, 1000 + i);
      ASSERT_FALSE(cache.LookupVersion(1000, &found));
      ASSERT_FALSE(cache.LookupVersion(1001, &found));
      for (unsigned i = 2; i < 10; ++i) {
        ASSERT_TRUE(cache.LookupVersion(1000 + i, &found));
        ASSERT_EQ(100U + i, found);
      }
      cache.RememberVersion(2000, PackXidInProgress(500));
      ASSERT_FALSE(cache.LookupVersion(2000, &found));
      cache.RememberVersion(3000, 20000, 9, 3000, 3002);
      cache.RememberVersion(3003, 20000, 9, 3003, 3005);
      ASSERT_TRUE(cache.LookupVersion(3004, &found));
      ASSERT_EQ(20000U, found);
      ASSERT_FALSE(cache.LookupVersion(3006, &found));
    }
    auto compare = [&](ColumnFamilyHandle* h, const ReadOptions& read) {
      AllVersionsIteratorForDelta reference(static_cast<GaussdbTxnDB*>(db), h,
                                            &read);
      std::unique_ptr<AllVersionsIterator> actual(
          db->GetAllVersionsForDelta(read, h));
      reference.SeekToFirst();
      actual->SeekToFirst();
      unsigned count = 0;
      while (reference.Valid() && actual->Valid()) {
        auto a = actual->Entry(), b = reference.Entry();
        ASSERT_EQ(a.key, b.key);
        ASSERT_EQ(a.value, b.value);
        ASSERT_EQ(a.xmin, b.xmin);
        ASSERT_EQ(a.xmax, b.xmax);
        ASSERT_EQ(a.xmin_type, b.xmin_type);
        ASSERT_EQ(a.xmax_type, b.xmax_type);
        actual->Next();
        reference.Next();
        ASSERT_LT(++count, 10000U);
      }
      ASSERT_EQ(actual->Valid(), reference.Valid());
      ASSERT_EQ(actual->status().ToString(), reference.status().ToString());
    };
    std::vector<std::string> keys;
    for (size_t size : {0U, 1U, 8U, 15U, 16U, 72U, 187U, 188U, 4096U})
      keys.push_back(
          size == 0 ? "" : std::string(size, static_cast<char>(keys.size() + 1)));
    for (uint32_t column : {0U, 1U, 2U, 65535U}) {
      for (uint32_t cu : {0U, 1U, 255U, 256U, 65535U, 65536U, UINT32_MAX}) {
        keys.push_back(CudescBytewiseTestKey(column, cu));
      }
    }
    const Snapshot* retained = db->GetSnapshot();
    auto release = MakeScopeGuard([&] { db->ReleaseSnapshot(retained); });
    for (unsigned round = 0; round < 12; ++round) {
      auto tx = begin();
      for (unsigned i = 1; i < cf.size(); ++i)
        for (const auto& k : keys) {
          if (round % 4 == 1 || round % 4 == 2) {
            ASSERT_OK(tx->Delete(cf[i], k));
          } else
            ASSERT_OK(tx->PutUnlock(cf[i], k, "value-" + std::to_string(round)));
        }
      ASSERT_OK(tx->FlushWriteBufferToDB());
      for (unsigned i = 1; i < cf.size(); ++i) compare(cf[i], ro);
      ASSERT_OK(tx->Prepare());
      for (unsigned i = 1; i < cf.size(); ++i) compare(cf[i], ro);
      if (round % 4 == 3)
        ASSERT_OK(tx->Rollback());
      else
        ASSERT_OK(tx->CommitWithCsn(++csn));
      tx.reset();
      for (unsigned i = 1; i < cf.size(); ++i) {
        ASSERT_OK(db->Flush(FlushOptions(), cf[i]));
        compare(cf[i], ro);
        for (const auto& key : keys) {
          auto high = key + '\xff';
          Slice low(key), upper(high);
          auto bounded = ro;
          bounded.iterate_lower_bound = &low;
          bounded.iterate_upper_bound = &upper;
          compare(cf[i], bounded);
        }
      }
    }
    for (unsigned i = 1; i < cf.size(); ++i) {
      ASSERT_OK(
          db->CompactRange(CompactRangeOptions(), cf[i], nullptr, nullptr));
      compare(cf[i], ro);
    }
    // A referenced view remains valid after drop, and cleans up the old
    // Version.
    std::unique_ptr<AllVersionsIterator> old(
        db->GetAllVersionsForDelta(ro, cf[2]));
    ASSERT_OK(db->DropColumnFamily(cf[2]));
    old->SeekToFirst();
    ASSERT_OK(old->status());
  }
}

TEST_F(DBBasicTest, IndexCudescBoundedReadViewAndReseek) {
  for (bool accelerated : {false, true}) {
    std::atomic<unsigned> empty_proofs{0};
    SyncPoint::GetInstance()->SetCallBack(
        "IndexIterator::CapturedViewPastEnd", [&](void*) { ++empty_proofs; });
    SyncPoint::GetInstance()->EnableProcessing();
    auto reset_sync = MakeScopeGuard([&] {
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->ClearAllCallBacks();
    });
    auto options = NativePointOptions(BytewiseComparator());
    options.enable_index_cf_acceleration = accelerated;
    options.enable_cudesc_cf_acceleration = accelerated;
    options.create_missing_column_families = true;
    options.disable_auto_compactions = true;
    options.write_wal_to_xlog = false;
    options.write_manifest_to_xlog = false;
    TransactionDBOptions txoptions;
    txoptions.write_policy = GAUSSDB;
    txoptions.get_oldest_xid_callback = [] { return Xid{3}; };
    const auto path = dbname_ + "-captured-view-" + std::to_string(accelerated);
    TransactionDB* db = nullptr;
    std::vector<ColumnFamilyHandle*> cf;
    ASSERT_OK(TransactionDB::Open(options, txoptions, path,
                                  {{"default", ColumnFamilyOptions(options)},
                                   {"index", ColumnFamilyOptions(options)},
                                   {"cudesc", ColumnFamilyOptions(options)}},
                                  &cf, &db));
    auto cleanup = MakeScopeGuard([&] {
      for (auto* h : cf) delete h;
      delete db;
      EXPECT_OK(DestroyDB(path, options));
    });
    uint64_t xid = 100, csn = 100;
    for (unsigned which : {1U, 2U}) {
      SCOPED_TRACE(which);
      auto put = [&](const std::string& key) {
        std::unique_ptr<Transaction> tx(db->BeginTransaction(WriteOptions()));
        ASSERT_OK(tx->SetName(std::to_string(++xid)));
        ASSERT_OK(tx->PutUnlock(cf[which], key, key));
        ASSERT_OK(tx->FlushWriteBufferToDB());
        ASSERT_OK(tx->Prepare());
        ASSERT_OK(tx->CommitWithCsn(++csn));
      };
      put("a");
      std::string low_string = "z", high_string = "zzz";
      Slice low(low_string), high(high_string);
      ReadOptions ro;
      ro.xmin = 3;
      ro.snapshot_csn = 10000;
      ro.iterate_lower_bound = &low;
      ro.iterate_upper_bound = &high;
      auto probe = [&] {
        return std::unique_ptr<AllVersionsIterator>(
            db->GetAllVersionsForDelta(ro, cf[which]));
      };
      auto compare = [&](AllVersionsIterator* actual,
                          AllVersionsIterator* reference) {
        actual->SeekToFirst();
        reference->SeekToFirst();
        ASSERT_EQ(actual->Valid(), reference->Valid());
        if (actual->Valid()) {
          ASSERT_EQ(actual->Entry().key, reference->Entry().key);
          ASSERT_EQ(actual->Entry().value, reference->Entry().value);
          ASSERT_EQ(actual->Entry().xmin, reference->Entry().xmin);
        }
        ASSERT_OK(actual->status());
        ASSERT_OK(reference->status());
      };
      {
        auto actual = probe();
        AllVersionsIteratorForDelta reference(
            static_cast<GaussdbTxnDB*>(db), cf[which], &ro);
        compare(actual.get(), &reference);
        ASSERT_FALSE(actual->Valid());
        ASSERT_EQ(accelerated, empty_proofs.load() != 0);
        // Bounds refer to mutable Slice objects, not constructor-time keys.
        low_string = "a";
        low = Slice(low_string);
        compare(actual.get(), &reference);
        ASSERT_TRUE(actual->Valid());
        ASSERT_EQ(actual->Entry().key, Slice("a"));
      }
      low_string = "y";
      low = Slice(low_string);
      {
        auto actual = probe();
        AllVersionsIteratorForDelta reference(
            static_cast<GaussdbTxnDB*>(db), cf[which], &ro);
        compare(actual.get(), &reference);
        ASSERT_FALSE(actual->Valid());
        // A reseek observes later insertions into the same mutable table.
        put("y");
        compare(actual.get(), &reference);
        ASSERT_TRUE(actual->Valid());
        ASSERT_EQ(actual->Entry().key, Slice("y"));
      }
      low_string = "z";
      low = Slice(low_string);
      {
        auto actual = probe();
        AllVersionsIteratorForDelta reference(
            static_cast<GaussdbTxnDB*>(db), cf[which], &ro);
        compare(actual.get(), &reference);
        ASSERT_FALSE(actual->Valid());
        ASSERT_OK(db->Flush(FlushOptions(), cf[which]));
        put("z");
        // Keep the old read view; do not substitute the new mutable table.
        compare(actual.get(), &reference);
        ASSERT_FALSE(actual->Valid());
        auto fresh = probe();
        fresh->SeekToFirst();
        ASSERT_TRUE(fresh->Valid());
        ASSERT_EQ(fresh->Entry().key, Slice("z"));
        ASSERT_OK(fresh->status());
      }
      ASSERT_OK(db->Flush(FlushOptions(), cf[which]));
      put("m");
      low_string = "y";
      low = Slice(low_string);
      {
        auto actual = probe();
        AllVersionsIteratorForDelta reference(
            static_cast<GaussdbTxnDB*>(db), cf[which], &ro);
        compare(actual.get(), &reference);
        // The mutable tail alone cannot exclude a row in an older SST.
        ASSERT_TRUE(actual->Valid());
        ASSERT_EQ(actual->Entry().key, Slice("y"));
      }
      low_string = "zz";
      low = Slice(low_string);
      {
        auto actual = probe();
        AllVersionsIteratorForDelta reference(
            static_cast<GaussdbTxnDB*>(db), cf[which], &ro);
        // Deferring construction must still see writes into the captured
        // mutable table that precede the first seek.
        put("zz");
        compare(actual.get(), &reference);
        ASSERT_TRUE(actual->Valid());
        ASSERT_EQ(actual->Entry().key, Slice("zz"));
      }
      low_string = "zzz";
      low = Slice(low_string);
      {
        auto actual = probe();
        AllVersionsIteratorForDelta reference(
            static_cast<GaussdbTxnDB*>(db), cf[which], &ro);
        // Before the first seek, flush rotates the mutable table. Both
        // iterators must retain the old view rather than admit the new row.
        ASSERT_OK(db->Flush(FlushOptions(), cf[which]));
        put("zzz");
        compare(actual.get(), &reference);
        ASSERT_FALSE(actual->Valid());
        auto fresh = probe();
        fresh->SeekToFirst();
        ASSERT_TRUE(fresh->Valid());
        ASSERT_EQ(fresh->Entry().key, Slice("zzz"));
        ASSERT_OK(fresh->status());
      }
      // Cover both inline LookupKey storage and its heap fallback. A bound
      // Slice may change length after the iterator has been materialized.
      for (size_t length : {size_t{27}, size_t{72}, size_t{512}}) {
        const std::string long_key = "l" + std::string(length - 1, 'k');
        put(long_key);
        low_string = long_key;
        high_string = long_key + "z";
        low = Slice(low_string);
        high = Slice(high_string);
        auto actual = probe();
        AllVersionsIteratorForDelta reference(
            static_cast<GaussdbTxnDB*>(db), cf[which], &ro);
        compare(actual.get(), &reference);
        ASSERT_TRUE(actual->Valid());
        ASSERT_EQ(actual->Entry().key, Slice(long_key));
        low_string = "a";
        high_string = "b";
        low = Slice(low_string);
        high = Slice(high_string);
        compare(actual.get(), &reference);
        ASSERT_TRUE(actual->Valid());
        ASSERT_EQ(actual->Entry().key, Slice("a"));
      }
      low_string = "zzzz";
      high_string = "zzzzz";
      low = Slice(low_string);
      high = Slice(high_string);
      auto dropped_view = probe();
      ASSERT_OK(db->DropColumnFamily(cf[which]));
      dropped_view->SeekToFirst();
      ASSERT_FALSE(dropped_view->Valid());
      ASSERT_OK(dropped_view->status());
    }
  }
}

TEST_F(DBBasicTest, IndexCudescIteratorOwnsReadOptions) {
  auto options = NativePointOptions(BytewiseComparator());
  options.create_missing_column_families = true;
  options.disable_auto_compactions = true;
  options.write_wal_to_xlog = false;
  options.write_manifest_to_xlog = false;
  TransactionDBOptions txoptions;
  txoptions.write_policy = GAUSSDB;
  txoptions.get_oldest_xid_callback = [] { return Xid{3}; };
  const auto path = dbname_ + "-owned-iterator-options";
  TransactionDB* db = nullptr;
  std::vector<ColumnFamilyHandle*> cf;
  ASSERT_OK(TransactionDB::Open(options, txoptions, path,
                                {{"default", ColumnFamilyOptions(options)},
                                 {"index", ColumnFamilyOptions(options)},
                                 {"cudesc", ColumnFamilyOptions(options)}},
                                &cf, &db));
  auto cleanup = MakeScopeGuard([&] {
    for (auto* h : cf) delete h;
    delete db;
    EXPECT_OK(DestroyDB(path, options));
  });
  {
    std::unique_ptr<Transaction> tx(db->BeginTransaction(WriteOptions()));
    ASSERT_OK(tx->SetName("100"));
    for (unsigned which : {1U, 2U})
      ASSERT_OK(tx->PutUnlock(cf[which], "key", "value"));
    ASSERT_OK(tx->FlushWriteBufferToDB());
    ASSERT_OK(tx->Prepare());
    ASSERT_OK(tx->CommitWithCsn(100));
  }
  const Slice lower("key");
  for (unsigned which : {1U, 2U}) {
    SCOPED_TRACE(which);
    ASSERT_OK(db->Flush(FlushOptions(), cf[which]));
    const auto verify = [&](AllVersionsIterator* iter) {
      iter->SeekToFirst();
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ(lower, iter->Entry().key);
      ASSERT_EQ(Slice("value"), iter->Entry().value);
      ASSERT_OK(iter->status());
    };
    ReadOptions ro;
    ro.xmin = 3;
    ro.iterate_lower_bound = &lower;
    std::unique_ptr<AllVersionsIterator> iter(
        db->GetAllVersionsForDelta(ro, cf[which]));
    // Options are captured at construction, including the read tier. Changing
    // the original must not silently hide the row that is now only in an SST.
    ro.read_tier = kMemtableTier;
    verify(iter.get());
    const auto open = [&] {
      ReadOptions local;
      local.xmin = 3;
      local.iterate_lower_bound = &lower;
      return std::unique_ptr<AllVersionsIterator>(
          db->GetAllVersionsForDelta(local, cf[which]));
    };
    auto from_local = open();
    verify(from_local.get());

    // Construction must also preserve an explicitly restricted tier:
    // changing the caller's options must not admit records from SSTs later.
    ReadOptions memtable_only;
    memtable_only.xmin = 3;
    memtable_only.iterate_lower_bound = &lower;
    memtable_only.read_tier = kMemtableTier;
    std::unique_ptr<AllVersionsIterator> restricted(
        db->GetAllVersionsForDelta(memtable_only, cf[which]));
    memtable_only.read_tier = kReadAllTier;
    restricted->SeekToFirst();
    ASSERT_FALSE(restricted->Valid());
    ASSERT_OK(restricted->status());
  }
}

TEST_F(DBBasicTest, IndexCudescWBWIDifferential) {
  test::NativeKVPackComparator alias_comparator(true);
  for (bool aliases : {false, true}) {
    const Comparator* cmp =
        aliases ? static_cast<const Comparator*>(&alias_comparator)
                : BytewiseComparator();
    auto options = NativePointOptions(cmp);
    options.env = env_;
    DestroyAndReopen(options);
    CreateAndReopenWithCF({"index", "cudesc"}, options);
    const auto key = [&](unsigned n) {
      return aliases
                 ? test::NativeKVPackComparator::Pack(
                       1, test::KVPackPointComparator::kBpchar, 0, false, false,
                       std::string(1, static_cast<char>('a' + n)), true)
                 : std::to_string(n);
    };
    for (int c : {1, 2}) ASSERT_OK(Put(c, key(0), "base"));
    for (bool overwrite : {false, true}) {
      WriteBatchWithIndex batch(cmp, 0, overwrite);
      const auto check = [&] {
        for (int c : {1, 2}) {
          for (unsigned n = 0; n < 12; ++n) {
            auto query = key(n);
            if (aliases && n % 2 == 0)
              query = test::NativeKVPackComparator::Pack(
                  1, test::KVPackPointComparator::kBpchar, 0, false, false,
                  std::string(1, static_cast<char>('A' + n)) + "  ", true);
            std::string original, point;
            Status a, b;
            WriteBatchWithIndexInternal generic(db_, handles_[c]);
            WriteBatchWithIndexInternal light(db_, handles_[c]);
            std::unique_ptr<WBWIIteratorImpl> it(
                static_cast<WBWIIteratorImpl*>(batch.NewIterator(handles_[c])));
            auto ra = generic.GetFromBatch(&batch, query, &original, &a);
            auto rb = light.GetFromBatchForIndex(
                *it, query, light.GetMergeContext(), &point, &b);
            ASSERT_EQ(ra, rb);
            ASSERT_EQ(a.ToString(), b.ToString());
            if (ra == WBWIIteratorImpl::kFound) {
              ASSERT_EQ(original, point);
            }
            ASSERT_EQ(generic.GetMergeContext()->GetNumOperands(),
                      light.GetMergeContext()->GetNumOperands());
            for (size_t j = 0; j < generic.GetMergeContext()->GetNumOperands();
                 ++j)
              ASSERT_EQ(
                  generic.GetMergeContext()->GetOperand(static_cast<int>(j)),
                  light.GetMergeContext()->GetOperand(static_cast<int>(j)));
          }
        }
      };
      check();
      batch.SetSavePoint();
      for (unsigned round = 0; round < 64; ++round) {
        auto* cf = handles_[1 + round % 2];
        auto k = key(round % 8);
        switch (round % 5) {
          case 0:
            ASSERT_OK(batch.Put(cf, k, "value"));
            break;
          case 1:
            ASSERT_OK(batch.Merge(cf, k, "merge"));
            break;
          case 2:
            ASSERT_OK(batch.Delete(cf, k));
            break;
          case 3:
            ASSERT_OK(batch.SingleDelete(cf, k));
            break;
          // Mimics unindexed writes mixed with existing indexed records.
          case 4:
            ASSERT_OK(batch.GetWriteBatch()->Put(cf, k, "unindexed"));
            break;
        }
        check();
      }
      ASSERT_OK(batch.RollbackToSavePoint());
      check();
    }
  }
}

TEST_F(DBBasicTest, CudescBytewiseOrderedBatchDifferentialAndRecovery) {
  for (bool custom : {false, true}) {
    for (bool accelerated : {false, true}) {
      SCOPED_TRACE(custom);
      SCOPED_TRACE(accelerated);
      test::NativeKVPackComparator alias(true);
      auto options = NativePointOptions();
      options.enable_cudesc_cf_acceleration = accelerated;
      options.write_wal_to_xlog = false;
      options.write_manifest_to_xlog = false;
      options.create_missing_column_families = true;
      ColumnFamilyOptions cudesc_options(options);
      if (custom) cudesc_options.comparator = &alias;
      TransactionDBOptions txoptions;
      txoptions.write_policy = GAUSSDB;
      txoptions.get_oldest_xid_callback = [] { return Xid{3}; };
      const std::string path = dbname_ + "-ordered-cudesc";
      TransactionDB* db = nullptr;
      std::vector<ColumnFamilyHandle*> cf;
      const std::vector<ColumnFamilyDescriptor> descriptors = {
          {"default", ColumnFamilyOptions(options)},
          {"cudesc", cudesc_options},
          {"control", ColumnFamilyOptions(options)}};
      ASSERT_OK(
          TransactionDB::Open(options, txoptions, path, descriptors, &cf, &db));
      auto cleanup = MakeScopeGuard([&] {
        for (auto* handle : cf) delete handle;
        delete db;
        EXPECT_OK(DestroyDB(path, options));
      });
      const auto key = [&](unsigned cu) {
        return custom ? test::NativeKVPackComparator::Pack(
                            1, test::KVPackPointComparator::kBpchar, 0, false,
                            false, std::to_string(cu), true)
                      : CudescBytewiseTestKey(3, cu);
      };
      auto* impl = static_cast<GaussdbTxnDB*>(db);
      NativePointSyncGuard guard;
      unsigned ordered = 0;
      SyncPoint::GetInstance()->SetCallBack("Cudesc::OrderedBatchCount",
                                            [&](void*) { ++ordered; });
      SyncPoint::GetInstance()->EnableProcessing();
      const auto compare = [&](WriteBatch* batch) {
        auto comparators = impl->GetCFComparatorMap();
        SubBatchCounter reference(*comparators);
        const Status expected = batch->Iterate(&reference);
        size_t actual_count = 0;
        const Status actual = impl->CountSubBatches(batch, &actual_count);
        ASSERT_EQ(expected.ToString(), actual.ToString());
        if (expected.ok()) {
          ASSERT_EQ(reference.BatchCount(), actual_count);
        }
      };
      WriteBatch empty;
      compare(&empty);
      WriteBatch equal;
      for (unsigned i = 0; i < 8; ++i) {
        ASSERT_OK(equal.Put(cf[1], custom ? key(0) : std::string(), "same"));
      }
      compare(&equal);
      WriteBatch large;
      for (unsigned cu = 0; cu < 8192; ++cu) {
        ASSERT_OK(large.Put(cf[1], key(cu), "ordered"));
      }
      compare(&large);
      Random random(701);
      for (unsigned round = 0; round < 2000; ++round) {
        WriteBatch batch;
        const unsigned n = round < 8 ? round : random.Uniform(80);
        for (unsigned i = 0; i < n; ++i) {
          const unsigned cu = round % 4 == 0   ? i / 2
                              : round % 4 == 1 ? (n - i) / 2
                                               : random.Uniform(24);
          const auto k = key(cu);
          auto* handle = cf[round % 7 == 0 && i % 3 == 0 ? 2 : 1];
          switch (random.Uniform(4)) {
            case 0:
              ASSERT_OK(batch.Put(handle, k, "v"));
              break;
            case 1:
              ASSERT_OK(batch.Delete(handle, k));
              break;
            case 2:
              ASSERT_OK(batch.SingleDelete(handle, k));
              break;
            case 3:
              ASSERT_OK(batch.Merge(handle, k, "v"));
              break;
          }
          if (i % 5 == 0) {
            ASSERT_OK(batch.PutLogData("metadata"));
          }
        }
        compare(&batch);
        if (n != 0 && round % 17 == 0) {
          WriteBatch truncated(batch.Data().substr(0, batch.Data().size() - 1));
          compare(&truncated);
          WriteBatch bad_count(batch.Data());
          WriteBatchInternal::SetCount(&bad_count, batch.Count() + 1);
          compare(&bad_count);
        }
      }
      if (custom || !accelerated) {
        ASSERT_EQ(0U, ordered);
      } else {
        ASSERT_GT(ordered, 100U);
      }

      // Actual unindexed writes must allocate the same sequences, publish all
      // duplicates, and preserve delete/put histories through commit/reopen.
      std::unique_ptr<Transaction> writer(db->BeginTransaction(WriteOptions()));
      ASSERT_OK(writer->SetName("100"));
      writer->DisableIndexing();
      for (unsigned cu = 0; cu < 256; ++cu) {
        const auto k = key(cu);
        ASSERT_OK(writer->PutUnlock(cf[1], k, "before"));
        ASSERT_OK(writer->Delete(cf[1], k));
        ASSERT_OK(writer->PutUnlock(cf[1], k, "after"));
      }
      ASSERT_OK(writer->FlushWriteBufferToDB());
      ASSERT_OK(writer->Prepare());
      ASSERT_OK(writer->CommitWithCsn(100));
      writer.reset();
      ASSERT_OK(db->Flush(FlushOptions(), cf[1]));
      ASSERT_OK(db->CompactRange(CompactRangeOptions(), cf[1], nullptr, nullptr));
      for (auto* handle : cf) delete handle;
      cf.clear();
      ASSERT_OK(db->Close());
      delete db;
      db = nullptr;
      ASSERT_OK(
          TransactionDB::Open(options, txoptions, path, descriptors, &cf, &db));
      std::unique_ptr<Transaction> reader(db->BeginTransaction(WriteOptions()));
      ASSERT_OK(reader->SetName("200"));
      ReadOptions read;
      read.xmin = 3;
      read.snapshot_csn = 101;
      for (unsigned cu = 0; cu < 256; ++cu) {
        std::string value;
        ASSERT_OK(reader->Get(read, cf[1], key(cu), &value));
        ASSERT_EQ("after", value);
      }
    }
  }
}

TEST_F(DBBasicTest, DeltaIndexOrderedBatchDifferential) {
  test::NativeKVPackComparator alias(true);
  auto options = NativePointOptions();
  options.delta_cf_use_cu_memtable = false;
  options.create_missing_column_families = true;
  options.write_wal_to_xlog = false;
  options.write_manifest_to_xlog = false;
  ColumnFamilyOptions index_options(options);
  index_options.comparator = &alias;
  TransactionDBOptions txoptions;
  txoptions.write_policy = GAUSSDB;
  txoptions.get_oldest_xid_callback = [] { return Xid{3}; };
  TransactionDB* db = nullptr;
  std::vector<ColumnFamilyHandle*> cf;
  const auto path = dbname_ + "-ordered-target-cfs";
  ASSERT_OK(TransactionDB::Open(
      options, txoptions, path,
      {{"default", ColumnFamilyOptions(options)},
       {"delta", ColumnFamilyOptions(options)}, {"index", index_options},
       {"control", ColumnFamilyOptions(options)}}, &cf, &db));
  auto cleanup = MakeScopeGuard([&] {
    for (auto* h : cf) delete h;
    delete db;
    EXPECT_OK(DestroyDB(path, options));
  });
  auto* impl = static_cast<GaussdbTxnDB*>(db);
  const auto compare = [&](WriteBatch* batch) {
    auto comparators = impl->GetCFComparatorMap();
    SubBatchCounter reference(*comparators);
    const auto expected = batch->Iterate(&reference);
    size_t actual_count = 0;
    const auto actual = impl->CountSubBatches(batch, &actual_count);
    EXPECT_EQ(expected.ToString(), actual.ToString());
    if (expected.ok()) {
      EXPECT_EQ(reference.BatchCount(), actual_count);
    }
  };
  for (unsigned target : {1U, 2U}) {
    SCOPED_TRACE(target);
    const auto key = [&](unsigned n) {
      return target == 1
          ? CudescBytewiseTestKey(3, n)
          : test::NativeKVPackComparator::Pack(
                1, test::KVPackPointComparator::kBpchar, 0, false, false,
                std::to_string(n), true);
    };
    // Sort using the actual comparator, rather than assuming byte order.
    std::vector<std::string> keys;
    for (unsigned n = 0; n < 256; ++n) keys.push_back(key(n));
    std::sort(keys.begin(), keys.end(), [&](const auto& a, const auto& b) {
      return cf[target]->GetComparator()->Compare(a, b) < 0;
    });
    for (bool descending : {false, true}) {
      WriteBatch ordered;
      for (size_t n = 0; n < keys.size(); ++n) {
        const auto& k = keys[descending ? keys.size() - n - 1 : n];
        ASSERT_OK(ordered.Put(cf[target], k, "before"));
        ASSERT_OK(ordered.Delete(cf[target], k));
        ASSERT_OK(ordered.Put(cf[target], k, "after"));
      }
      bool used_ordered = false;
      size_t count = 0;
      ASSERT_OK(impl->CountSubBatches(&ordered, &count, &used_ordered));
      ASSERT_TRUE(used_ordered);
      compare(&ordered);
    }
    Random random(711 + target);
    for (unsigned round = 0; round < 600; ++round) {
      WriteBatch batch;
      const unsigned n = round < 3 ? round : random.Uniform(70);
      for (unsigned i = 0; i < n; ++i) {
        auto* h = cf[round % 7 == 0 && i % 3 == 0 ? 3 : target];
        const auto k = key(random.Uniform(24));
        switch (random.Uniform(4)) {
          case 0: ASSERT_OK(batch.Put(h, k, "v")); break;
          case 1: ASSERT_OK(batch.Delete(h, k)); break;
          case 2: ASSERT_OK(batch.SingleDelete(h, k)); break;
          case 3: ASSERT_OK(batch.Merge(h, k, "v")); break;
        }
        ASSERT_OK(batch.PutLogData("metadata"));
      }
      compare(&batch);
      if (n != 0) {
        WriteBatch bad_count(batch.Data());
        WriteBatchInternal::SetCount(&bad_count, batch.Count() + 1);
        compare(&bad_count);
        WriteBatch truncated(batch.Data().substr(0, batch.Data().size() - 1));
        compare(&truncated);
      }
    }
  }
  // Distinct byte strings can denote the same SQL value. They must consume
  // separate sub-batches just as the original comparator-backed set does.
  WriteBatch aliases;
  for (const char* text : {"A", "a", "B", "b"}) {
    ASSERT_OK(aliases.Put(cf[2], test::NativeKVPackComparator::Pack(
        1, test::KVPackPointComparator::kBpchar, 0, false, false, text, true),
        "alias"));
  }
  size_t count = 0;
  ASSERT_OK(impl->CountSubBatches(&aliases, &count));
  ASSERT_EQ(3U, count);
  compare(&aliases);
}

TEST_F(DBBasicTest, GaussdbGlobalBlockCacheAcrossBuckets) {
  auto options = NativePointOptions();
  options.env = env_;
  options.create_missing_column_families = true;
  // Reproduce access's factory call, without changing access or its budget.
  auto global_cache = NewLRUCache(64U << 20, 8);
  ASSERT_STREQ("HyperClockCache", global_cache->Name());
  BlockBasedTableOptions configured;
  configured.block_cache = global_cache;
  options.table_factory.reset(NewBlockBasedTableFactory(configured));
  const std::vector<std::string> names = {"default", "index", "delta", "cudesc"};
  const std::vector<std::string> paths = {dbname_ + "-bucket0",
                                        dbname_ + "-bucket1"};
  {
    std::vector<std::unique_ptr<DB>> buckets(2);
    std::vector<std::vector<ColumnFamilyHandle*>> handles(2);
    auto cleanup = MakeScopeGuard([&] {
      for (auto& group : handles) {
        for (auto* handle : group) delete handle;
      }
      for (auto& bucket : buckets) bucket.reset();
    });
    std::vector<ColumnFamilyDescriptor> descriptors;
    for (const auto& name : names) {
      descriptors.emplace_back(name, ColumnFamilyOptions(options));
    }
    std::string key(28, '\0');
    key[3] = 1;
    key[7] = 2;
    key[15] = 3;
    key[27] = 1;
    for (size_t b = 0; b < buckets.size(); ++b) {
      ASSERT_OK(DestroyDB(paths[b], options));
      DB* raw = nullptr;
      ASSERT_OK(DB::Open(DBOptions(options), paths[b], descriptors,
                         &handles[b], &raw));
      buckets[b].reset(raw);
      for (size_t cf = 1; cf < names.size(); ++cf) {
        const auto value = std::to_string(b) + ":" + names[cf];
        ASSERT_OK(raw->Put(WriteOptions(), handles[b][cf], key, value));
        ASSERT_OK(raw->Flush(FlushOptions(), handles[b][cf]));
      }
    }
    for (size_t capacity : {32U << 20, 128U << 20}) {
      global_cache->SetCapacity(capacity);
      for (size_t b = 0; b < buckets.size(); ++b) {
        for (size_t cf = 0; cf < names.size(); ++cf) {
          const auto* table =
              buckets[b]->GetOptions(handles[b][cf])
                  .table_factory->GetOptions<BlockBasedTableOptions>();
          ASSERT_EQ(global_cache, table->block_cache);
          ASSERT_EQ(capacity, table->block_cache->GetCapacity());
          if (cf != 0) {
            std::string value;
            ASSERT_OK(buckets[b]->Get(ReadOptions(), handles[b][cf], key,
                                      &value));
            ASSERT_EQ(std::to_string(b) + ":" + names[cf], value);
          }
        }
      }
    }
  }
  for (const auto& path : paths) {
    ASSERT_OK(DestroyDB(path, options));
  }
}

TEST_F(DBBasicTest, NativePointSharedCachePolicy) {
  for (bool enabled : {false, true}) {
    for (bool cached : {false, true}) {
      for (bool no_cache : {false, true}) {
        auto options = NativePointOptions();
        options.env = env_;
        options.enable_index_cf_acceleration = enabled;
        options.enable_delta_cf_acceleration = enabled;
        options.enable_cudesc_cf_acceleration = enabled;
        options.index_cf_cache_index_and_filter_blocks = cached;
        options.delta_cf_cache_index_and_filter_blocks = cached;
        options.cudesc_cf_cache_index_and_filter_blocks = cached;
        BlockBasedTableOptions configured;
        configured.block_cache = no_cache ? nullptr : NewLRUCache(3U << 20);
        configured.no_block_cache = no_cache;
        // Caching metadata requires a block cache.
        if (no_cache && cached) continue;
        configured.cache_index_and_filter_blocks = cached;
        options.table_factory.reset(NewBlockBasedTableFactory(configured));
        DestroyAndReopen(options);
        CreateAndReopenWithCF({"index", "delta", "cudesc"}, options);
        for (int reopen = 0; reopen < 2; ++reopen) {
          for (int cf : {0, 1, 2, 3}) {
            const auto* table = db_->GetOptions(handles_[cf]).table_factory
                                    ->GetOptions<BlockBasedTableOptions>();
            ASSERT_NE(nullptr, table);
            ASSERT_EQ(configured.block_cache, table->block_cache);
            ASSERT_EQ(no_cache, table->no_block_cache);
            ASSERT_EQ(cached, table->cache_index_and_filter_blocks);
            ASSERT_EQ(cf != 0 && enabled, table->enable_point_block_index);
            if (!no_cache) {
              ASSERT_EQ((reopen == 0 ? 3U : 5U) << 20,
                        table->block_cache->GetCapacity());
            }
          }
          if (reopen == 0) {
            if (!no_cache) configured.block_cache->SetCapacity(5U << 20);
            ReopenWithColumnFamilies({"default", "index", "delta", "cudesc"},
                                     options);
          }
        }
        Destroy(options);
      }
    }
  }
}

TEST_F(DBBasicTest, CudescAndIndexIndependentCacheAndAcceleration) {
  for (bool enabled : {false, true}) {
    for (bool cached : {false, true}) {
      for (bool hyperclock : {false, true}) {
        auto options = NativePointOptions();
        options.env = env_;
        options.enable_cudesc_cf_acceleration = enabled;
        options.cudesc_cf_cache_index_and_filter_blocks = cached;
        BlockBasedTableOptions configured;
        configured.block_cache = hyperclock
            ? HyperClockCacheOptions(3U << 20, configured.block_size, -1, false)
                  .MakeSharedCache()
            : NewLRUCache(3U << 20);
        options.table_factory.reset(NewBlockBasedTableFactory(configured));
        DestroyAndReopen(options);
        CreateAndReopenWithCF({"index", "cudesc"}, options);
        for (int reopen = 0; reopen < 2; ++reopen) {
          const auto* index = db_->GetOptions(handles_[1]).table_factory
                                  ->GetOptions<BlockBasedTableOptions>();
          const auto* cudesc = db_->GetOptions(handles_[2]).table_factory
                                   ->GetOptions<BlockBasedTableOptions>();
          ASSERT_EQ(configured.block_cache, index->block_cache);
          ASSERT_EQ(enabled, cudesc->enable_point_block_index);
          ASSERT_EQ(cached, cudesc->cache_index_and_filter_blocks);
          ASSERT_EQ(configured.block_cache, cudesc->block_cache);
          for (unsigned i = 0; i < 32; ++i) {
            ASSERT_OK(Put(2, CudescBytewiseTestKey(1, i), "value"));
          }
          ASSERT_OK(Flush(2));
          ASSERT_EQ("value", Get(2, CudescBytewiseTestKey(1, 3)));
          std::unique_ptr<Iterator> it(db_->NewIterator(ReadOptions(), handles_[2]));
          it->SeekToFirst();
          unsigned count = 0;
          for (; it->Valid(); it->Next()) ++count;
          ASSERT_OK(it->status());
          ASSERT_EQ(32U, count);
          it.reset();
          if (reopen == 0) {
            ReopenWithColumnFamilies({"default", "index", "cudesc"}, options);
          }
        }
        Destroy(options);
      }
    }
  }
}

TEST_F(DBBasicTest, AcceleratedCfPreservesCompressionPolicy) {
  if (!CompressionTypeSupported(kLZ4HCCompression)) {
    ROCKSDB_GTEST_SKIP("LZ4HC compression is not supported in this build");
  }
  for (bool accelerated : {false, true}) {
    for (bool explicit_level : {false, true}) {
      for (bool mixed_levels : {false, true}) {
        SCOPED_TRACE(accelerated);
        SCOPED_TRACE(explicit_level);
        SCOPED_TRACE(mixed_levels);
        auto options = NativePointOptions();
        options.env = env_;
        options.compression = kLZ4HCCompression;
        options.bottommost_compression = kLZ4HCCompression;
        options.compression_per_level.assign(options.num_levels,
                                             kLZ4HCCompression);
        if (mixed_levels) {
          options.compression_per_level[2] = kNoCompression;
        }
        options.enable_index_cf_acceleration = accelerated;
        options.enable_delta_cf_acceleration = accelerated;
        options.enable_cudesc_cf_acceleration = accelerated;
        options.level_compaction_dynamic_level_bytes = true;
        if (explicit_level) {
          options.compression_opts.level = 5;
          options.bottommost_compression_opts.level = 6;
          options.bottommost_compression_opts.enabled = true;
        }
        DestroyAndReopen(options);
        CreateAndReopenWithCF({"index", "cudesc", "delta"}, options);
        const auto default_cf = db_->GetOptions(handles_[0]);
        const auto index = db_->GetOptions(handles_[1]);
        const auto cudesc = db_->GetOptions(handles_[2]);
        const auto delta = db_->GetOptions(handles_[3]);
        for (const auto* actual : {&default_cf, &index, &cudesc, &delta}) {
          ASSERT_EQ(options.compression, actual->compression);
          ASSERT_EQ(options.compression_opts.level,
                    actual->compression_opts.level);
          ASSERT_EQ(options.compression_per_level,
                    actual->compression_per_level);
          ASSERT_EQ(options.bottommost_compression,
                    actual->bottommost_compression);
          ASSERT_EQ(options.bottommost_compression_opts.level,
                    actual->bottommost_compression_opts.level);
          ASSERT_EQ(options.bottommost_compression_opts.enabled,
                    actual->bottommost_compression_opts.enabled);
        }
        Destroy(options);
      }
    }
  }
}

TEST_F(DBBasicTest, NativePointVersionsRangeMergeAndRecovery) {
  test::KVPackPointComparator comparator;
  for (bool kvpack : {false, true}) {
    const auto key = [kvpack](int i) {
      return kvpack ? test::KVPackPointComparator::Pack(
                          1, test::KVPackPointComparator::kAll,
                          uint64_t(i) << 32, false, false, std::string(53, 'k'))
                    : NativePointKey(i);
    };
    for (bool cache_native : {false, true}) {
      auto options =
          NativePointOptions(kvpack ? &comparator : BytewiseComparator());
      options.index_cf_cache_index_and_filter_blocks = cache_native;
      // Exercise native DATA block index selection for both comparator
      // semantics.
      BlockBasedTableOptions table;
      table.block_size = 4096;
      table.metadata_block_size = 16384;
      table.data_block_index_type =
          BlockBasedTableOptions::kDataBlockBinaryAndHash;
      options.table_factory.reset(NewBlockBasedTableFactory(table));
      // Exercise parallel compression, including dictionary-buffered output.
      options.compression = kZSTD;
      options.compression_opts.parallel_threads = 2;
      options.compression_opts.max_dict_bytes = 4096;
      options.env = env_;
      DestroyAndReopen(options);
      CreateAndReopenWithCF({"index", "Delta"}, options);
      NativePointSyncGuard sync_guard;
      std::atomic<int> hits{0};
      SyncPoint::GetInstance()->SetCallBack(
          "IndexBlockIter::Seek:ComparatorPointIndex", [&](void*) { ++hits; });
      SyncPoint::GetInstance()->EnableProcessing();
      std::vector<std::string> expected(1000);
      for (int i = 0; i < 1000; ++i) {
        expected[i] = std::string(80, static_cast<char>('a' + i % 20));
        ASSERT_OK(Put(1, key(i), expected[i]));
      }
      ASSERT_OK(Flush(1));
      const Snapshot* snapshot = db_->GetSnapshot();
      const auto original = expected;
      for (int round = 0; round < 3; ++round) {
        for (int i = round; i < 1000; i += 7) {
          if (i % 3 == 0) {
            ASSERT_OK(Delete(1, key(i)));
            expected[i] = "NOT_FOUND";
          } else {
            expected[i] = "changed" + std::to_string(round);
            ASSERT_OK(Put(1, key(i), expected[i]));
          }
        }
        ASSERT_OK(
            db_->DeleteRange(WriteOptions(), handles_[1], key(400), key(480)));
        for (int i = 400; i < 480; ++i) expected[i] = "NOT_FOUND";
        ASSERT_OK(Flush(1));
      }
      ASSERT_OK(Put(1, key(430), "revived"));
      expected[430] = "revived";
      ASSERT_OK(Merge(1, key(700), "operand"));
      expected[700] =
          expected[700] == "NOT_FOUND" ? "operand" : expected[700] + ",operand";
      ASSERT_OK(Flush(1));
      auto verify = [&] {
        for (int i = 0; i < 1000; ++i)
          ASSERT_EQ(expected[i], Get(1, key(i))) << i;
        std::unique_ptr<Iterator> iter(
            db_->NewIterator(ReadOptions(), handles_[1]));
        iter->SeekToFirst();
        for (int i = 0; i < 1000; ++i)
          if (expected[i] != "NOT_FOUND") {
            ASSERT_TRUE(iter->Valid());
            ASSERT_EQ(key(i), iter->key().ToString());
            ASSERT_EQ(expected[i], iter->value().ToString());
            iter->Next();
          }
        ASSERT_FALSE(iter->Valid());
        ASSERT_OK(iter->status());
      };
      verify();
      ASSERT_OK(db_->VerifyChecksum(ReadOptions()));
      ASSERT_GT(hits.load(), 0);
      hits = 0;
      for (int i = 0; i < 1000; ++i)
        ASSERT_EQ(original[i], Get(1, key(i), snapshot));
      ASSERT_EQ(0, hits.load());
      ASSERT_OK(db_->CompactRange(CompactRangeOptions(), handles_[1], nullptr,
                                  nullptr));
      verify();
      db_->ReleaseSnapshot(snapshot);
      ReopenWithColumnFamilies({"default", "index", "Delta"}, options);
      verify();
      // WAL recovery without a final flush.
      ASSERT_OK(Put(1, key(5), "wal"));
      expected[5] = "wal";
      options.avoid_flush_during_shutdown = true;
      ReopenWithColumnFamilies({"default", "index", "Delta"}, options);
      verify();
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->ClearAllCallBacks();
      Destroy(options);
    }
  }
}

TEST_F(DBBasicTest, NativePointOldSSTAndConcurrentCompaction) {
  for (const Comparator* comparator :
       {BytewiseComparator(), ReverseBytewiseComparator()}) {
    auto options = NativePointOptions(comparator);
    options.enable_index_cf_acceleration = false;
    options.env = env_;
    DestroyAndReopen(options);
    CreateAndReopenWithCF({"index"}, options);
    for (int i = 0; i < 1000; ++i) ASSERT_OK(Put(1, NativePointKey(i), "old"));
    ASSERT_OK(Flush(1));
    options.enable_index_cf_acceleration = true;
    options.disable_auto_compactions = false;
    options.level0_file_num_compaction_trigger = 2;
    options.max_background_jobs = 4;
    ReopenWithColumnFamilies({"default", "index"}, options);
    std::atomic<bool> stop{false};
    std::atomic<int> errors{0};
    std::thread reader([&] {
      while (!stop)
        for (int i = 0; i < 1000; i += 13) {
          std::string v;
          Status s =
              db_->Get(ReadOptions(), handles_[1], NativePointKey(i), &v);
          if (!s.ok() || (v != "old" && v != "new")) ++errors;
        }
    });
    for (int round = 0; round < 5; ++round) {
      for (int i = 0; i < 1000; ++i) {
        Status st = Put(1, NativePointKey(i), "new");
        if (!st.ok()) ++errors;
      }
      Status st = Flush(1);
      if (!st.ok()) ++errors;
    }
    Status compact =
        db_->CompactRange(CompactRangeOptions(), handles_[1], nullptr, nullptr);
    stop = true;
    reader.join();
    ASSERT_OK(compact);
    ASSERT_EQ(0, errors.load());
    for (int i = 0; i < 1000; ++i) ASSERT_EQ("new", Get(1, NativePointKey(i)));
  }
}

TEST_F(DBBasicTest, NativePointFailedFlushWALRecovery) {
  for (const Comparator* comparator :
       {BytewiseComparator(), ReverseBytewiseComparator()}) {
    auto options = NativePointOptions(comparator);
    options.env = env_;
    DestroyAndReopen(options);
    CreateAndReopenWithCF({"index"}, options);
    for (int i = 0; i < 300; ++i)
      ASSERT_OK(Put(1, NativePointKey(i), "before"));
    ASSERT_OK(Flush(1));
    for (int i = 0; i < 300; ++i)
      ASSERT_OK(Put(1, NativePointKey(i), "wal-recovered"));
    ASSERT_OK(
        db_->FlushWAL(true));  // Persist WAL before injecting SST failure.
    env_->no_space_.store(true);
    Status failed = Flush(1);
    env_->no_space_.store(false);
    ASSERT_NOK(failed);
    options.avoid_flush_during_shutdown = true;
    ReopenWithColumnFamilies({"default", "index"}, options);
    for (int i = 0; i < 300; ++i)
      ASSERT_EQ("wal-recovered", Get(1, NativePointKey(i)));
  }
}

TEST_F(DBBasicTest, NativePointCallbackContinuesAcrossBlocks) {
  auto options = NativePointOptions();
  options.env = env_;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"index"}, options);
  ASSERT_OK(Put(1, NativePointKey(0), "left"));
  ASSERT_OK(Put(1, NativePointKey(1), "visible"));
  const Snapshot* pin = db_->GetSnapshot();
  const SequenceNumber visible_seq = db_->GetLatestSequenceNumber();
  for (int i = 0; i < 30; ++i)
    ASSERT_OK(Put(1, NativePointKey(1), std::string(200, 'x')));
  ASSERT_OK(Put(1, NativePointKey(2), "right"));
  ASSERT_OK(Flush(1));
  class Callback : public ReadCallback {
   public:
    explicit Callback(SequenceNumber visible)
        : ReadCallback(kMaxSequenceNumber), visible_(visible) {}
    bool IsVisibleFullCheck(SequenceNumber seq) override {
      return seq <= visible_;
    }

   private:
    SequenceNumber visible_;
  } callback(visible_seq);
  PinnableSlice value;
  DBImpl::GetImplOptions get;
  get.column_family = handles_[1];
  get.value = &value;
  get.callback = &callback;
  ASSERT_OK(dbfull()->GetImpl(ReadOptions(), NativePointKey(1), get));
  ASSERT_EQ("visible", value.ToString());
  db_->ReleaseSnapshot(pin);
}

TEST_F(DBBasicTest, NativePointRangeOnlyOutputAndReclamation) {
  for (const std::string name : {"index", "cudesc"}) {
    auto options = NativePointOptions();
    options.env = env_;
    DestroyAndReopen(options);
    CreateAndReopenWithCF({name}, options);
    for (int i = 0; i < 200; ++i) {
      ASSERT_OK(Put(1, NativePointKey(i), "old"));
    }
    ASSERT_OK(Flush(1));
    const Snapshot* snapshot = db_->GetSnapshot();
    ASSERT_OK(db_->DeleteRange(WriteOptions(), handles_[1], NativePointKey(0),
                               NativePointKey(200)));
    ASSERT_OK(
        Flush(1));  // Output contains only range tombstones, no DATA blocks.
    ASSERT_OK(db_->CompactRange(CompactRangeOptions(), handles_[1], nullptr,
                                nullptr));
    for (int i = 0; i < 200; ++i) {
      ASSERT_EQ("NOT_FOUND", Get(1, NativePointKey(i)));
      ASSERT_EQ("old", Get(1, NativePointKey(i), snapshot));
    }
    auto low_key = NativePointKey(50), high_key = NativePointKey(51);
    Slice low(low_key), high(high_key);
    ReadOptions bounded;
    bounded.iterate_lower_bound = &low;
    bounded.iterate_upper_bound = &high;
    std::unique_ptr<Iterator> scan(db_->NewIterator(bounded, handles_[1]));
    scan->Seek(low_key);
    ASSERT_FALSE(scan->Valid());
    ASSERT_OK(scan->status());
    scan.reset();
    bounded.snapshot = snapshot;
    scan.reset(db_->NewIterator(bounded, handles_[1]));
    scan->Seek(low_key);
    ASSERT_TRUE(scan->Valid());
    ASSERT_EQ(scan->value(), Slice("old"));
    ASSERT_OK(scan->status());
    scan.reset();
    db_->ReleaseSnapshot(snapshot);
    ASSERT_OK(db_->CompactRange(CompactRangeOptions(), handles_[1], nullptr,
                                nullptr));
    ASSERT_OK(Put(1, NativePointKey(50), "revived"));
    ASSERT_OK(Flush(1));
    ReopenWithColumnFamilies({"default", name}, options);
    ASSERT_EQ("revived", Get(1, NativePointKey(50)));
    ASSERT_EQ("NOT_FOUND", Get(1, NativePointKey(49)));
  }
}

// Real GaussdbTxn/WBWI/CSNLOG with the user-authorized KVPack semantic model.
TEST_F(DBBasicTest, NativePointGaussdbTxnKVPackCallbackChain) {
  for (unsigned mode : {0U, 1U, 2U}) {
    SCOPED_TRACE(mode);
    const bool reference_model = mode == 0;
    const bool cudesc = mode == 2;
    const std::string cf_name = cudesc ? "cudesc" : "index";
    test::KVPackPointComparator comparator;
    // The real reference comparator reports false, so BinaryAndHash DATA
    // remains enabled for this bytewise-only key domain.
    test::NativeKVPackComparator native_comparator(false);
    auto options = NativePointOptions();
    options.env = env_;
    options.write_buffer_size = 64U << 20;
    BlockBasedTableOptions table;
    table.block_size = 4096;
    table.metadata_block_size = 16384;
    table.data_block_index_type =
        BlockBasedTableOptions::kDataBlockBinaryAndHash;
    options.table_factory.reset(NewBlockBasedTableFactory(table));
    options.create_missing_column_families = true;
    env_->SetMockSleep();
    ColumnFamilyOptions index_options(options);
    index_options.comparator = cudesc ? BytewiseComparator()
                               : reference_model
                                   ? static_cast<const Comparator*>(&comparator)
                                   : &native_comparator;
    TransactionDBOptions txn_options;
    txn_options.write_policy = GAUSSDB;
    txn_options.get_oldest_xid_callback = [] { return Xid{3}; };
    const std::string path = dbname_ + "-native-point-gaussdb";
    TransactionDB* txn_db = nullptr;
    std::vector<ColumnFamilyHandle*> cf;
    ASSERT_OK(TransactionDB::Open(options, txn_options, path,
                                  {{"default", ColumnFamilyOptions(options)},
                                   {cf_name, index_options},
                                   {"Delta", ColumnFamilyOptions(options)}},
                                  &cf, &txn_db));
    auto cleanup = MakeScopeGuard([&] {
      if (txn_db) {
        for (auto* handle : cf) {
          EXPECT_OK(txn_db->DestroyColumnFamilyHandle(handle));
        }
        delete txn_db;
      }
      EXPECT_OK(DestroyDB(path, options));
    });
    NativePointSyncGuard sync_guard;
    uint64_t comparator_hits = 0, empty_batch = 0, stack_batch = 0,
             multi_batch = 0;
    SyncPoint::GetInstance()->SetCallBack("IndexPointRead::EmptyBatch",
                                          [&](void*) { ++empty_batch; });
    SyncPoint::GetInstance()->SetCallBack("IndexPointRead::StackIterator",
                                          [&](void*) { ++stack_batch; });
    SyncPoint::GetInstance()->SetCallBack("IndexPointRead::MultiStackIterator",
                                          [&](void*) { ++multi_batch; });
    SyncPoint::GetInstance()->SetCallBack(
        "IndexBlockIter::Seek:ComparatorPointIndex",
        [&](void*) { ++comparator_hits; });
    SyncPoint::GetInstance()->EnableProcessing();
    TransactionOptions transaction_options;
    transaction_options.write_batch_flush_threshold = 64U << 20;
    const auto key = [reference_model, cudesc](unsigned i) {
      if (cudesc) return CudescBytewiseTestKey(3, i);
      return reference_model ? test::KVPackPointComparator::Pack(
                                   1, test::KVPackPointComparator::kFixed,
                                   uint64_t(i) << 16, true, false, "tail")
                             : test::NativeKVPackComparator::Pack(
                                   1, test::KVPackPointComparator::kFixed,
                                   uint64_t(i) << 16, true, false, "tail");
    };
    const auto expected = [](unsigned i) {
      return "base-" + std::to_string(i);
    };
    std::unique_ptr<Transaction> writer(
        txn_db->BeginTransaction(WriteOptions(), transaction_options));
    ASSERT_OK(writer->SetName("100"));
    for (unsigned i = 0; i < 1000; ++i) {
      ASSERT_OK(writer->Put(cf[1], key(i), expected(i)));
    }
    ASSERT_OK(writer->Put(cf[2], key(0), "delta"));
    ASSERT_OK(writer->CommitWithCsn(100));
    writer.reset();
    auto* root = static_cast<DBImpl*>(txn_db->GetRootDB());
    FlushOptions flush;
    flush.wait = true;
    ASSERT_OK(root->Flush(flush, cf[1]));
    ASSERT_OK(root->Flush(flush, cf[2]));
    std::unique_ptr<Transaction> reader(
        txn_db->BeginTransaction(WriteOptions(), transaction_options));
    ASSERT_OK(reader->SetName("200"));
    ReadOptions read;
    read.snapshot_csn = 101;
    read.xmin = 3;
    std::string value;
    for (unsigned i = 0; i < 1000; ++i) {
      ASSERT_OK(reader->Get(read, cf[1], key(i), &value));
      ASSERT_EQ(expected(i), value);
    }
    ASSERT_GT(comparator_hits, 500U);
    ASSERT_GE(empty_batch, 1000U);
    const auto comparator_before_delta = comparator_hits;
    ASSERT_OK(reader->Get(read, cf[2], key(0), &value));
    ASSERT_EQ("delta", value);
    ASSERT_EQ(comparator_before_delta, comparator_hits);
    ReadOptions old_read = read;
    old_read.snapshot_csn = 100;
    ASSERT_TRUE(reader->Get(old_read, cf[1], key(7), &value).IsNotFound());
    std::unique_ptr<Transaction> own(
        txn_db->BeginTransaction(WriteOptions(), transaction_options));
    ASSERT_OK(own->SetName("300"));
    for (unsigned repeat = 0; repeat < 8; ++repeat) {
      ASSERT_OK(own->Put(cf[1], key(7), "own"));
    }
    ASSERT_OK(own->Get(read, cf[1], key(7), &value));
    ASSERT_EQ("own", value);
    ASSERT_GT(stack_batch, 0U);
    const std::string multi_keys[] = {key(7), key(8)};
    const Slice slices[] = {multi_keys[0], multi_keys[1]};
    PinnableSlice values[2];
    Status statuses[2];
    own->MultiGet(read, cf[1], 2, slices, values, statuses, true);
    ASSERT_OK(statuses[0]);
    ASSERT_OK(statuses[1]);
    ASSERT_EQ(Slice("own"), values[0]);
    ASSERT_EQ(Slice(expected(8)), values[1]);
    ASSERT_GT(multi_batch, 0U);
    values[0].Reset();
    values[1].Reset();
    ASSERT_OK(own->FlushWriteBufferToDB());
    ASSERT_OK(own->Get(read, cf[1], key(7), &value));
    ASSERT_EQ("own", value);
    ASSERT_OK(reader->Get(read, cf[1], key(7), &value));
    ASSERT_EQ(expected(7), value);
    ASSERT_OK(own->CommitWithCsn(200));
    own.reset();
    ReadOptions current_read = read;
    current_read.snapshot_csn = 201;
    ASSERT_OK(root->Flush(flush, cf[1]));
    ASSERT_OK(reader->Get(current_read, cf[1], key(7), &value));
    ASSERT_EQ("own", value);
    ASSERT_OK(reader->Get(read, cf[1], key(7), &value));
    ASSERT_EQ(expected(7), value);
    std::unique_ptr<Transaction> aborted(
        txn_db->BeginTransaction(WriteOptions(), transaction_options));
    ASSERT_OK(aborted->SetName("400"));
    ASSERT_OK(aborted->Put(cf[1], key(9), "aborted"));
    ASSERT_OK(aborted->FlushWriteBufferToDB());
    ASSERT_OK(root->Flush(flush, cf[1]));
    ASSERT_OK(reader->Get(current_read, cf[1], key(9), &value));
    ASSERT_EQ(expected(9), value);
    ASSERT_OK(aborted->Rollback());
    aborted.reset();
    ASSERT_OK(reader->Get(current_read, cf[1], key(9), &value));
    ASSERT_EQ(expected(9), value);
    // Reopen the real wrapper and its CSNLOG, not just a plain DB snapshot.
    reader.reset();
    for (auto* handle : cf) {
      ASSERT_OK(txn_db->DestroyColumnFamilyHandle(handle));
    }
    cf.clear();
    ASSERT_OK(txn_db->Close());
    delete txn_db;
    txn_db = nullptr;
    ASSERT_OK(TransactionDB::Open(options, txn_options, path,
                                  {{"default", ColumnFamilyOptions(options)},
                                   {cf_name, index_options},
                                   {"Delta", ColumnFamilyOptions(options)}},
                                  &cf, &txn_db));
    reader.reset(txn_db->BeginTransaction(WriteOptions(), transaction_options));
    ASSERT_OK(reader->SetName("500"));
    ASSERT_OK(reader->Get(current_read, cf[1], key(7), &value));
    ASSERT_EQ("own", value);
    ASSERT_OK(reader->Get(read, cf[1], key(7), &value));
    ASSERT_EQ(expected(7), value);
    ASSERT_OK(reader->Get(current_read, cf[1], key(9), &value));
    ASSERT_EQ(expected(9), value);
  }
}

namespace {
std::string SegmentedPointKey(unsigned domain, unsigned ordinal,
                              bool descending) {
  std::string raw(8, '\0');
  for (unsigned b = 0; b < 8; ++b) {
    raw[b] = static_cast<char>(uint64_t{ordinal} >> (56 - 8 * b));
  }
  raw.append(20, 'k');
  return test::NativeKVPackComparator::Pack(2 * uint64_t{domain + 1},
                                            test::KVPackPointComparator::kRaw,
                                            0, descending, false, raw);
}

std::unique_ptr<Block_kIndex> PointTestBlock(
    const std::vector<std::string>& keys, bool delta_values = false,
    bool have_first_key = false) {
  BlockBuilder builder(1, true, delta_values);
  BlockHandle previous(15, 80);
  for (size_t i = 0; i < keys.size(); ++i) {
    const auto first = InternalKey(NativePointKey(static_cast<int>(i)), 0,
                                   kTypeValue);
    IndexValue value(BlockHandle(100 + i * 85, 80),
                     have_first_key ? first.Encode() : Slice());
    std::string encoded, delta;
    value.EncodeTo(&encoded, have_first_key, nullptr);
    value.EncodeTo(&delta, have_first_key, &previous);
    const Slice delta_slice(delta);
    builder.Add(keys[i], encoded, &delta_slice);
    previous = value.handle;
  }
  const Slice bytes = builder.Finish();
  auto allocation = std::make_unique<char[]>(bytes.size());
  memcpy(allocation.get(), bytes.data(), bytes.size());
  return std::make_unique<Block_kIndex>(
      BlockContents(std::move(allocation), bytes.size()));
}

void AssertPointSeeksMatch(Block_kIndex* block, const Comparator* comparator,
                           const std::vector<std::string>& probes,
                           bool internal_keys = false,
                           bool delta_values = false,
                           bool have_first_key = false,
                           SequenceNumber global_seqno =
                               kDisableGlobalSequenceNumber) {
  IndexBlockIter native, fast;
  block->NewIndexIterator(comparator, global_seqno, &native, nullptr, true,
                          have_first_key, internal_keys, !delta_values);
  block->NewIndexIterator(comparator, global_seqno, &fast, nullptr, true,
                          have_first_key, internal_keys, !delta_values);
  fast.SetComparatorPointIndex(block->comparator_point_index());
  for (const auto& user : probes) {
    for (SequenceNumber seq : {110, 100, 95, 90, 0}) {
      const auto target = InternalKey(user, seq, kValueTypeForSeek);
      native.Seek(target.Encode());
      fast.Seek(target.Encode());
      ASSERT_OK(native.status());
      ASSERT_OK(fast.status());
      ASSERT_EQ(native.Valid(), fast.Valid());
      if (native.Valid()) {
        ASSERT_EQ(native.key(), fast.key());
        ASSERT_EQ(native.value().handle, fast.value().handle);
        ASSERT_EQ(native.value().first_internal_key,
                  fast.value().first_internal_key);
        native.Next();
        fast.Next();
        ASSERT_OK(native.status());
        ASSERT_OK(fast.status());
        ASSERT_EQ(native.Valid(), fast.Valid());
        if (native.Valid()) {
          ASSERT_EQ(native.key(), fast.key());
          ASSERT_EQ(native.value().handle, fast.value().handle);
          ASSERT_EQ(native.value().first_internal_key,
                    fast.value().first_internal_key);
        }
      }
    }
  }
}
}  // namespace

TEST(NativePointIndexTest, ValidatedPositionPreservesValueAndNext) {
  for (bool internal : {false, true}) {
    for (bool delta : {false, true}) {
      for (bool first : {false, true}) {
        std::vector<std::string> keys, probes;
        for (int i = 0; i < 64; ++i) {
          const auto user = NativePointKey(i * 2);
          keys.push_back(internal ? InternalKey(user, 90, kTypeValue)
                                        .Encode().ToString()
                                  : user);
          probes.push_back(user);
          probes.push_back(NativePointKey(i * 2 + 1));
        }
        probes.push_back("");
        auto block = PointTestBlock(keys, delta, first);
        block->BuildComparatorPointIndexOnce(BytewiseComparator(), internal,
                                             !delta, first);
        ASSERT_NE(nullptr, block->comparator_point_index());
        for (auto global : {kDisableGlobalSequenceNumber, SequenceNumber{77}}) {
          AssertPointSeeksMatch(block.get(), BytewiseComparator(), probes,
                                internal, delta, first, global);
        }
      }
    }
  }
}

TEST(NativePointIndexTest, CudescBytewiseLongPrefixDirectAndRange) {
  for (size_t prefix_length : {0U, 8U, 64U}) {
    for (bool internal : {false, true}) {
      for (bool delta : {false, true}) {
        for (bool first : {false, true}) {
          const std::string prefix(prefix_length, '\x81');
          std::vector<std::string> keys, probes;
          for (unsigned cu = 0; cu < 512; ++cu) {
            auto user = prefix + CudescBytewiseTestKey(3, cu * 2);
            if (cu % 3 == 0) user.append(cu % 7, '\0');
            keys.push_back(
                internal ? InternalKey(user, 90, kTypeValue).Encode().ToString()
                         : user);
            probes.push_back(user);
            probes.push_back(prefix + CudescBytewiseTestKey(3, cu * 2 + 1));
          }
          probes.emplace_back();
          probes.push_back(prefix);
          probes.push_back(prefix + CudescBytewiseTestKey(2, UINT32_MAX));
          probes.push_back(prefix + CudescBytewiseTestKey(4, 0));
          probes.push_back(std::string(prefix_length + 16, '\xff'));
          auto block = PointTestBlock(keys, delta, first);
          block->BuildComparatorPointIndexOnce(BytewiseComparator(), internal,
                                               !delta, first, true);
          const auto* directory = block->comparator_point_index();
          ASSERT_NE(nullptr, directory);
          ASSERT_GT(directory->bytewise_prefix_bytes, 0U);
          for (auto global :
               {kDisableGlobalSequenceNumber, SequenceNumber{77}}) {
            AssertPointSeeksMatch(block.get(), BytewiseComparator(), probes,
                                  internal, delta, first, global);
          }
          for (const auto& user : probes) {
            const auto target = InternalKey(user, 95, kTypeValue);
            IndexValue value;
            uint32_t ordinal = 0;
            if (!block->GetPointBlock(target.Encode(), BytewiseComparator(),
                                      internal, &value, &ordinal))
              continue;
            IndexBlockIter native;
            block->NewIndexIterator(BytewiseComparator(),
                                    kDisableGlobalSequenceNumber, &native,
                                    nullptr, true, first, internal, !delta);
            native.Seek(target.Encode());
            ASSERT_TRUE(native.Valid());
            ASSERT_OK(native.status());
            ASSERT_EQ(native.value().handle, value.handle);
            ASSERT_EQ(native.value().first_internal_key,
                      value.first_internal_key);
          }
        }
      }
    }
  }
}

TEST_F(DBBasicTest, CudescBytewiseDisjointL0AndOverlappingHistory) {
  auto options = NativePointOptions();
  options.env = env_;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"cudesc", "control"}, options);
  for (uint32_t column : {1U, 2U, 4U}) {
    for (int cf : {1, 2}) {
      for (uint32_t cu = 0; cu < 16; ++cu) {
        ASSERT_OK(Put(cf, CudescBytewiseTestKey(column, cu), "old"));
      }
      ASSERT_OK(Flush(cf));
    }
  }
  const auto run_size = [&] {
    return static_cast<ColumnFamilyHandleImpl*>(handles_[1])
        ->cfd()
        ->current()
        ->storage_info()
        ->IndexL0Run()
        .num_files;
  };
  ASSERT_EQ(3U, run_size());
  auto low_key = CudescBytewiseTestKey(1, 8);
  auto high_key = CudescBytewiseTestKey(4, 4);
  Slice low(low_key), high(high_key);
  ReadOptions read;
  read.iterate_lower_bound = &low;
  read.iterate_upper_bound = &high;
  const Snapshot* snapshot = db_->GetSnapshot();
  auto release = MakeScopeGuard([&] { db_->ReleaseSnapshot(snapshot); });
  std::unique_ptr<Iterator> held(db_->NewIterator(read, handles_[1]));
  const auto compare = [&](const ReadOptions& ro) {
    std::unique_ptr<Iterator> actual(db_->NewIterator(ro, handles_[1]));
    std::unique_ptr<Iterator> reference(db_->NewIterator(ro, handles_[2]));
    for (bool reverse : {false, true}) {
      if (reverse) {
        actual->SeekToLast();
        reference->SeekToLast();
      } else {
        actual->SeekToFirst();
        reference->SeekToFirst();
      }
      while (actual->Valid() && reference->Valid()) {
        ASSERT_EQ(actual->key(), reference->key());
        ASSERT_EQ(actual->value(), reference->value());
        if (reverse) {
          actual->Prev();
          reference->Prev();
        } else {
          actual->Next();
          reference->Next();
        }
      }
      ASSERT_EQ(actual->Valid(), reference->Valid());
      ASSERT_OK(actual->status());
      ASSERT_OK(reference->status());
    }
  };
  compare(read);
  for (int cf : {1, 2}) {
    ASSERT_OK(db_->DeleteRange(WriteOptions(), handles_[cf], low, high));
    ASSERT_OK(Flush(cf));
  }
  ASSERT_EQ(0U, run_size());
  compare(read);
  read.snapshot = snapshot;
  compare(read);
  held->Seek(low);
  ASSERT_TRUE(held->Valid());
  ASSERT_EQ(Slice("old"), held->value());
  ASSERT_OK(held->status());
}

TEST_F(DBBasicTest, IndexCudescL0IntervalRouteReadPaths) {
  for (const std::string cf_name : {"index", "cudesc"}) {
    SCOPED_TRACE(cf_name);
    auto options = NativePointOptions();
    options.env = env_;
    options.enable_index_cudesc_l0_interval_route = true;
    options.enable_index_cudesc_level_route = true;
    options.enable_cudesc_cf_data_block_point_hash = cf_name == "cudesc";
    DestroyAndReopen(options);
    CreateAndReopenWithCF({cf_name.c_str(), "control"}, options);
    ColumnFamilyHandle* data_cf = handles_[1];
    ColumnFamilyHandle* control_cf = handles_[2];
    NativePointSyncGuard sync_guard;
    unsigned iterator_hits = 0;
    unsigned point_hits = 0;
    unsigned data_block_hits = 0;
    SyncPoint::GetInstance()->SetCallBack("L0IntervalRoute::RangeCandidates",
                                          [&](void*) { ++iterator_hits; });
    SyncPoint::GetInstance()->SetCallBack("L0IntervalRoute::PointCandidates",
                                          [&](void*) { ++point_hits; });
    SyncPoint::GetInstance()->SetCallBack("DataBlockIter::PointIndexHit",
                                          [&](void*) { ++data_block_hits; });
    SyncPoint::GetInstance()->EnableProcessing();

    const auto key = [&](uint32_t n) {
      if (cf_name == "cudesc") {
        return CudescBytewiseTestKey(1, n);
      }
      char buffer[16];
      snprintf(buffer, sizeof(buffer), "k%08u", n);
      return std::string(buffer);
    };
    const auto put_flush = [&](uint32_t begin, uint32_t end,
                               const std::string& tag) {
      for (uint32_t n = begin; n <= end; ++n) {
        const std::string value = tag + std::to_string(n);
        ASSERT_OK(db_->Put(WriteOptions(), data_cf, key(n), value));
        ASSERT_OK(db_->Put(WriteOptions(), control_cf, key(n), value));
      }
      ASSERT_OK(Flush(1));
      ASSERT_OK(Flush(2));
    };

    put_flush(0, 10, "a");
    put_flush(5, 15, "b");
    put_flush(20, 30, "c");
    const Snapshot* snapshot = db_->GetSnapshot();
    auto release = MakeScopeGuard([&] { db_->ReleaseSnapshot(snapshot); });
    put_flush(25, 35, "d");

    std::string stats;
    ASSERT_TRUE(db_->GetProperty(data_cf, DB::Properties::kL0IntervalRouteStats,
                                 &stats));
    ASSERT_NE(std::string::npos, stats.find("\"source_files\":4")) << stats;
    ASSERT_NE(std::string::npos, stats.find("\"built\":1")) << stats;
    ASSERT_FALSE(db_->GetProperty(
        control_cf, DB::Properties::kL0IntervalRouteStats, &stats));

    const auto compare_get = [&](const ReadOptions& ro, const std::string& k) {
      std::string actual, expected;
      const Status a = db_->Get(ro, data_cf, k, &actual);
      const Status e = db_->Get(ro, control_cf, k, &expected);
      ASSERT_EQ(a.ok(), e.ok());
      if (a.ok()) {
        ASSERT_EQ(actual, expected);
      }
    };

    std::vector<std::string> probes;
    for (uint32_t n = 0; n <= 40; ++n) {
      probes.push_back(key(n));
    }
    probes.push_back(std::string(32, '\xff'));
    ReadOptions snapshot_read;
    snapshot_read.snapshot = snapshot;
    for (bool use_snapshot : {false, true}) {
      const ReadOptions& ro = use_snapshot ? snapshot_read : ReadOptions();
      for (const auto& probe : probes) {
        compare_get(ro, probe);
      }
    }

    const auto compare_iterators = [&](const ReadOptions& ro) {
      std::unique_ptr<Iterator> actual(db_->NewIterator(ro, data_cf));
      std::unique_ptr<Iterator> expected(db_->NewIterator(ro, control_cf));
      for (bool reverse : {false, true}) {
        if (reverse) {
          actual->SeekToLast();
          expected->SeekToLast();
        } else {
          actual->SeekToFirst();
          expected->SeekToFirst();
        }
        while (actual->Valid() && expected->Valid()) {
          ASSERT_EQ(actual->key(), expected->key());
          ASSERT_EQ(actual->value(), expected->value());
          if (reverse) {
            actual->Prev();
            expected->Prev();
          } else {
            actual->Next();
            expected->Next();
          }
        }
        ASSERT_EQ(actual->Valid(), expected->Valid());
        ASSERT_OK(actual->status());
        ASSERT_OK(expected->status());
      }
      for (const auto& probe : probes) {
        actual->Seek(probe);
        expected->Seek(probe);
        ASSERT_EQ(actual->Valid(), expected->Valid());
        if (actual->Valid()) {
          ASSERT_EQ(actual->key(), expected->key());
          ASSERT_EQ(actual->value(), expected->value());
        }
        actual->SeekForPrev(probe);
        expected->SeekForPrev(probe);
        ASSERT_EQ(actual->Valid(), expected->Valid());
        if (actual->Valid()) {
          ASSERT_EQ(actual->key(), expected->key());
          ASSERT_EQ(actual->value(), expected->value());
        }
      }
    };
    compare_iterators(ReadOptions());
    compare_iterators(snapshot_read);
    const std::string lower_storage = key(0);
    const std::string upper_storage = key(19);
    const Slice lower(lower_storage);
    const Slice upper(upper_storage);
    ReadOptions bounded;
    bounded.iterate_lower_bound = &lower;
    bounded.iterate_upper_bound = &upper;
    compare_iterators(bounded);
    bounded.snapshot = snapshot;
    compare_iterators(bounded);
    ASSERT_GT(iterator_hits, 0U);
    ASSERT_GT(point_hits, 0U);
    if (cf_name == "cudesc") {
      ASSERT_GT(data_block_hits, 0U);
    } else {
      // The exact-entry point hash is a cudesc-only optimization.
      ASSERT_EQ(data_block_hits, 0U);
    }
    db_->ReleaseSnapshot(snapshot);
    snapshot = nullptr;

    // The tombstone-free decision is persisted in the manifest, so the same
    // directory must be reconstructed without reading table files.
    ReopenWithColumnFamilies({"default", cf_name, "control"}, options);
    ASSERT_TRUE(db_->GetProperty(
        handles_[1], DB::Properties::kL0IntervalRouteStats, &stats));
    ASSERT_NE(std::string::npos, stats.find("\"source_files\":4")) << stats;
    ASSERT_NE(std::string::npos, stats.find("\"built\":1")) << stats;
  }
}

TEST_F(DBBasicTest, L0IntervalRoutePointAllFilesShortcut) {
  auto options = NativePointOptions();
  options.env = env_;
  options.enable_index_cf_acceleration = true;
  options.enable_index_cudesc_l0_interval_route = true;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"index", "control"}, options);
  ColumnFamilyHandle* data_cf = handles_[1];
  ColumnFamilyHandle* control_cf = handles_[2];
  NativePointSyncGuard sync_guard;
  unsigned all_files_hits = 0;
  unsigned candidate_hits = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "L0IntervalRoute::PointAllFiles", [&](void*) { ++all_files_hits; });
  SyncPoint::GetInstance()->SetCallBack(
      "L0IntervalRoute::PointCandidates", [&](void*) { ++candidate_hits; });
  SyncPoint::GetInstance()->EnableProcessing();

  const std::string value(64, 'v');
  for (int file = 0; file < 4; ++file) {
    for (uint32_t n = 0; n < 100; ++n) {
      const std::string key = NativePointKey(n);
      ASSERT_OK(db_->Put(WriteOptions(), data_cf, key, value));
      ASSERT_OK(db_->Put(WriteOptions(), control_cf, key, value));
    }
    ASSERT_OK(Flush(1));
    ASSERT_OK(Flush(2));
  }
  std::string stats;
  ASSERT_TRUE(db_->GetProperty(data_cf, DB::Properties::kL0IntervalRouteStats,
                               &stats));
  ASSERT_NE(std::string::npos, stats.find("\"source_files\":4")) << stats;
  ASSERT_NE(std::string::npos, stats.find("\"built\":1")) << stats;

  all_files_hits = 0;
  candidate_hits = 0;
  for (uint32_t n = 0; n < 100; n += 7) {
    std::string actual, expected;
    const std::string key = NativePointKey(n);
    ASSERT_OK(db_->Get(ReadOptions(), data_cf, key, &actual));
    ASSERT_OK(db_->Get(ReadOptions(), control_cf, key, &expected));
    ASSERT_EQ(actual, expected);
  }
  ASSERT_GT(all_files_hits, 0U);
  // Every file's bounds contain these keys, so the shortcut must return the
  // ordinary L0 loop without materializing or sorting a candidate list.
  ASSERT_EQ(candidate_hits, 0U);
}

TEST_F(DBBasicTest, IndexCudescLevelRouteReadPaths) {
  for (const std::string cf_name : {"index", "cudesc"}) {
    SCOPED_TRACE(cf_name);
    auto options = NativePointOptions();
    options.env = env_;
    options.target_file_size_base = 4U << 10;
    options.write_buffer_size = 32U << 10;
    options.enable_index_cudesc_level_route = true;
    options.enable_cudesc_cf_data_block_point_hash = cf_name == "cudesc";
    DestroyAndReopen(options);
    CreateAndReopenWithCF({cf_name.c_str(), "control"}, options);
    unsigned route_hits = 0;
    SyncPoint::GetInstance()->SetCallBack("LevelKeyRoute::LowerBound",
                                          [&](void*) { ++route_hits; });
    SyncPoint::GetInstance()->EnableProcessing();

    const auto key = [](uint32_t n) {
      char buffer[16];
      snprintf(buffer, sizeof(buffer), "k%08u", n);
      return std::string(buffer);
    };
    const std::string value(64, 'v');
    for (uint32_t base = 0; base < 1000; base += 100) {
      for (uint32_t n = base; n < base + 100; ++n) {
        ASSERT_OK(db_->Put(WriteOptions(), handles_[1], key(n), value));
        ASSERT_OK(db_->Put(WriteOptions(), handles_[2], key(n), value));
      }
      ASSERT_OK(Flush(1));
      ASSERT_OK(Flush(2));
    }
    ASSERT_OK(db_->CompactRange(CompactRangeOptions(), handles_[1], nullptr,
                                nullptr));
    ASSERT_OK(db_->CompactRange(CompactRangeOptions(), handles_[2], nullptr,
                                nullptr));
    for (uint32_t n = 0; n < 1000; ++n) {
      std::string actual, expected;
      const Status a = db_->Get(ReadOptions(), handles_[1], key(n), &actual);
      const Status e = db_->Get(ReadOptions(), handles_[2], key(n), &expected);
      ASSERT_EQ(a.ok(), e.ok()) << n;
      if (a.ok()) {
        ASSERT_EQ(actual, expected) << n;
      }
    }
    std::vector<std::string> multi_keys;
    std::vector<Slice> multi_slices;
    for (uint32_t n = 0; n < 1000; n += 7) {
      multi_keys.push_back(key(n));
    }
    for (const auto& k : multi_keys) multi_slices.emplace_back(k);
    std::vector<std::string> multi_values;
    std::vector<ColumnFamilyHandle*> multi_cfs(multi_keys.size(), handles_[1]);
    const std::vector<Status> multi_status =
        db_->MultiGet(ReadOptions(), multi_cfs, multi_slices, &multi_values);
    ASSERT_EQ(multi_values.size(), multi_keys.size());
    for (size_t i = 0; i < multi_keys.size(); ++i) {
      ASSERT_OK(multi_status[i]) << i;
      ASSERT_EQ(multi_values[i], value) << i;
    }
    const std::string missing = key(2000);
    std::string ignored;
    ASSERT_TRUE(
        db_->Get(ReadOptions(), handles_[1], missing, &ignored).IsNotFound());
    ASSERT_TRUE(
        db_->Get(ReadOptions(), handles_[2], missing, &ignored).IsNotFound());

    const std::string lower_storage = key(100);
    const std::string upper_storage = key(900);
    const Slice lower(lower_storage);
    const Slice upper(upper_storage);
    ReadOptions bounded;
    bounded.iterate_lower_bound = &lower;
    bounded.iterate_upper_bound = &upper;
    std::unique_ptr<Iterator> actual_bounded(
        db_->NewIterator(bounded, handles_[1]));
    std::unique_ptr<Iterator> expected_bounded(
        db_->NewIterator(bounded, handles_[2]));
    actual_bounded->Seek(lower);
    expected_bounded->Seek(lower);
    while (actual_bounded->Valid() && expected_bounded->Valid()) {
      ASSERT_EQ(actual_bounded->key(), expected_bounded->key());
      ASSERT_EQ(actual_bounded->value(), expected_bounded->value());
      actual_bounded->Next();
      expected_bounded->Next();
    }
    ASSERT_EQ(actual_bounded->Valid(), expected_bounded->Valid());
    ASSERT_GT(route_hits, 0U);
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  }
}

TEST_F(DBBasicTest, CudescBloomFilterReadPaths) {
  for (bool cache_metadata : {false, true}) {
    SCOPED_TRACE(cache_metadata ? "cached_metadata" : "resident_metadata");
    auto options = NativePointOptions();
    options.env = env_;
    options.enable_cudesc_cf_bloom_filter = true;
    options.cudesc_cf_cache_index_and_filter_blocks = cache_metadata;
    auto stats = CreateDBStatistics();
    options.statistics = stats;
    DestroyAndReopen(options);
    CreateAndReopenWithCF({"cudesc", "control"}, options);
    ColumnFamilyHandle* data = handles_[1];
    ColumnFamilyHandle* control = handles_[2];

    const auto key = [](uint32_t column, uint32_t cu) {
      return CudescWireTestKey(column, cu);
    };
    const auto value = [](uint32_t column, uint32_t cu, const char* tag) {
      return std::string(tag) + ":" + std::to_string(column) + ":" +
             std::to_string(cu);
    };
    const auto put_and_flush = [&](uint32_t cu_begin, uint32_t cu_end,
                                   const char* tag) {
      for (uint32_t cu = cu_begin; cu < cu_end; ++cu) {
        for (uint32_t column : {1U, 2U, 5U}) {
          const std::string k = key(column, cu);
          const std::string v = value(column, cu, tag);
          ASSERT_OK(db_->Put(WriteOptions(), data, k, v));
          ASSERT_OK(db_->Put(WriteOptions(), control, k, v));
        }
      }
      ASSERT_OK(Flush(1));
      ASSERT_OK(Flush(2));
    };

    put_and_flush(0, 32, "a");
    const Snapshot* snapshot = db_->GetSnapshot();
    auto release = MakeScopeGuard([&] { db_->ReleaseSnapshot(snapshot); });
    put_and_flush(16, 48, "b");
    put_and_flush(40, 72, "c");
    // A file whose bounds span column 5 but that contains only columns 4 and
    // 6. The column-5 scan must reject it through the prefix filter.
    for (uint32_t cu = 0; cu < 72; ++cu) {
      for (uint32_t column : {4U, 6U}) {
        const std::string k = key(column, cu);
        const std::string v = value(column, cu, "span");
        ASSERT_OK(db_->Put(WriteOptions(), data, k, v));
        ASSERT_OK(db_->Put(WriteOptions(), control, k, v));
      }
    }
    ASSERT_OK(Flush(1));
    ASSERT_OK(Flush(2));

    const auto compare_get = [&](const ReadOptions& ro, const std::string& k) {
      std::string actual, expected;
      const Status a = db_->Get(ro, data, k, &actual);
      const Status e = db_->Get(ro, control, k, &expected);
      ASSERT_EQ(a.ok(), e.ok()) << k.size();
      if (a.ok()) {
        ASSERT_EQ(actual, expected);
      }
    };
    std::vector<std::string> probes;
    for (uint32_t cu = 0; cu < 80; ++cu) {
      for (uint32_t column : {1U, 2U, 3U, 5U, 6U}) {
        probes.push_back(key(column, cu));
      }
    }
    for (bool with_snapshot : {false, true}) {
      ReadOptions ro;
      ro.snapshot = with_snapshot ? snapshot : nullptr;
      for (const auto& probe : probes) {
        compare_get(ro, probe);
      }
    }

    std::vector<std::string> multi_keys;
    std::vector<Slice> multi_slices;
    std::vector<ColumnFamilyHandle*> multi_cfs;
    for (size_t i = 0; i < probes.size(); i += 11) {
      multi_keys.push_back(probes[i]);
      multi_slices.emplace_back(multi_keys.back());
      multi_cfs.push_back(data);
    }
    std::vector<std::string> actual_values, expected_values;
    const std::vector<Status> actual_status =
        db_->MultiGet(ReadOptions(), multi_cfs, multi_slices, &actual_values);
    std::vector<ColumnFamilyHandle*> control_cfs(multi_cfs.size(), control);
    const std::vector<Status> expected_status = db_->MultiGet(
        ReadOptions(), control_cfs, multi_slices, &expected_values);
    ASSERT_EQ(actual_values.size(), multi_keys.size());
    for (size_t i = 0; i < multi_keys.size(); ++i) {
      ASSERT_EQ(actual_status[i].ok(), expected_status[i].ok()) << i;
      if (actual_status[i].ok()) {
        ASSERT_EQ(actual_values[i], expected_values[i]) << i;
      }
    }

    const auto compare_iterator = [&](const ReadOptions& ro,
                                      const std::string& seek,
                                      uint64_t* rows_out) {
      std::unique_ptr<Iterator> actual(db_->NewIterator(ro, data));
      std::unique_ptr<Iterator> expected(db_->NewIterator(ro, control));
      actual->Seek(seek);
      expected->Seek(seek);
      uint64_t rows = 0;
      while (actual->Valid() && expected->Valid()) {
        ASSERT_EQ(actual->key(), expected->key());
        ASSERT_EQ(actual->value(), expected->value());
        ++rows;
        actual->Next();
        expected->Next();
      }
      ASSERT_EQ(actual->Valid(), expected->Valid());
      ASSERT_OK(actual->status());
      ASSERT_OK(expected->status());
      if (rows_out != nullptr) {
        *rows_out = rows;
      }
    };

    for (uint32_t column : {1U, 2U, 5U}) {
      ReadOptions bounded;
      const std::string lower = key(column, 0).substr(0, 20);
      const std::string upper = key(column + 1, 0).substr(0, 20);
      const Slice lower_slice(lower), upper_slice(upper);
      bounded.iterate_lower_bound = &lower_slice;
      bounded.iterate_upper_bound = &upper_slice;
      uint64_t rows = 0;
      compare_iterator(bounded, lower, &rows);
      ASSERT_GT(rows, 0U) << column;
      bounded.snapshot = snapshot;
      compare_iterator(bounded, lower, &rows);
      ASSERT_GT(rows, 0U) << column;
    }

    // A CU-bounded scan inside one column.
    {
      const std::string lower = key(2, 20);
      const std::string upper = key(2, 40);
      const Slice lower_slice(lower), upper_slice(upper);
      ReadOptions bounded;
      bounded.iterate_lower_bound = &lower_slice;
      bounded.iterate_upper_bound = &upper_slice;
      uint64_t rows = 0;
      compare_iterator(bounded, lower, &rows);
      ASSERT_EQ(rows, 20U);
      std::unique_ptr<Iterator> actual(db_->NewIterator(bounded, data));
      std::unique_ptr<Iterator> expected(db_->NewIterator(bounded, control));
      actual->SeekToLast();
      expected->SeekToLast();
      while (actual->Valid() && expected->Valid()) {
        ASSERT_EQ(actual->key(), expected->key());
        ASSERT_EQ(actual->value(), expected->value());
        actual->Prev();
        expected->Prev();
      }
      ASSERT_EQ(actual->Valid(), expected->Valid());
    }

    // Relation-wide bounds are 16 bytes, outside the 20-byte prefix domain.
    {
      const std::string lower = key(1, 0).substr(0, 16);
      const std::string upper = CudescWireTestKey(1, 0, 12).substr(0, 16);
      const Slice lower_slice(lower), upper_slice(upper);
      ReadOptions bounded;
      bounded.iterate_lower_bound = &lower_slice;
      bounded.iterate_upper_bound = &upper_slice;
      uint64_t rows = 0;
      compare_iterator(bounded, lower, &rows);
      ASSERT_EQ(rows, 72U * 5U);
    }

    // Prefix-only seek (the upper layer's prefix cursor shape).
    {
      const std::string prefix = key(5, 0).substr(0, 20);
      std::unique_ptr<Iterator> actual(db_->NewIterator(ReadOptions(), data));
      std::unique_ptr<Iterator> expected(
          db_->NewIterator(ReadOptions(), control));
      actual->Seek(prefix);
      expected->Seek(prefix);
      uint64_t rows = 0;
      while (actual->Valid() && expected->Valid() &&
             actual->key().starts_with(prefix)) {
        ASSERT_TRUE(expected->key().starts_with(prefix));
        ASSERT_EQ(actual->key(), expected->key());
        ASSERT_EQ(actual->value(), expected->value());
        ++rows;
        actual->Next();
        expected->Next();
      }
      ASSERT_EQ(rows, 72U);
    }

    TablePropertiesCollection properties;
    ASSERT_OK(db_->GetPropertiesOfAllTables(data, &properties));
    ASSERT_FALSE(properties.empty());
    for (const auto& table : properties) {
      const auto& p = *table.second;
      ASSERT_GT(p.filter_size, 0U) << table.first;
      ASSERT_NE(std::string::npos, p.prefix_extractor_name.find("FixedPrefix"))
          << p.prefix_extractor_name;
    }
    ASSERT_GT(stats->getTickerCount(BLOOM_FILTER_USEFUL), 0U);
    ASSERT_GT(stats->getTickerCount(BLOOM_FILTER_PREFIX_USEFUL), 0U);
    db_->ReleaseSnapshot(snapshot);
    snapshot = nullptr;
  }
}

TEST_F(DBBasicTest, CudescCuFenceReadPaths) {
  auto options = NativePointOptions();
  options.env = env_;
  options.enable_cudesc_cf_cu_fence = true;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"cudesc", "control"}, options);
  ColumnFamilyHandle* data = handles_[1];
  ColumnFamilyHandle* control = handles_[2];
  unsigned skipped = 0;
  unsigned range_skipped = 0;
  NativePointSyncGuard guard;
  SyncPoint::GetInstance()->SetCallBack("CudescCuFence::Skip",
                                        [&](void*) { ++skipped; });
  SyncPoint::GetInstance()->SetCallBack("CudescCuFence::RangeSkip",
                                        [&](void*) { ++range_skipped; });
  SyncPoint::GetInstance()->EnableProcessing();

  const auto key = [](uint32_t column, uint32_t cu) {
    return CudescWireTestKey(column, cu);
  };
  const auto value = [](uint32_t column, uint32_t cu, const char* tag) {
    return std::string(tag) + ":" + std::to_string(column) + ":" +
           std::to_string(cu);
  };
  for (uint32_t pass = 0; pass < 3; ++pass) {
    for (uint32_t cu = pass * 100; cu < (pass + 1) * 100; ++cu) {
      for (uint32_t column : {1U, 2U, 5U}) {
        const std::string k = key(column, cu);
        const std::string v = value(column, cu, "f");
        ASSERT_OK(db_->Put(WriteOptions(), data, k, v));
        ASSERT_OK(db_->Put(WriteOptions(), control, k, v));
      }
    }
    ASSERT_OK(Flush(1));
    ASSERT_OK(Flush(2));
  }
  for (uint32_t cu = 0; cu < 400; ++cu) {
    for (uint32_t column : {1U, 2U, 3U, 5U}) {
      const std::string k = key(column, cu);
      std::string actual, expected;
      const Status a = db_->Get(ReadOptions(), data, k, &actual);
      const Status e = db_->Get(ReadOptions(), control, k, &expected);
      ASSERT_EQ(a.ok(), e.ok()) << cu << ":" << column;
      if (a.ok()) {
        ASSERT_EQ(actual, expected);
      }
    }
  }
  ASSERT_GT(skipped, 0U);

  TablePropertiesCollection properties;
  ASSERT_OK(db_->GetPropertiesOfAllTables(data, &properties));
  ASSERT_EQ(properties.size(), 3U);
  for (const auto& table : properties) {
    const auto& user = table.second->user_collected_properties;
    const auto min_it = user.find("cudesc.min_cu");
    const auto max_it = user.find("cudesc.max_cu");
    ASSERT_NE(min_it, user.end()) << table.first;
    ASSERT_NE(max_it, user.end()) << table.first;
    ASSERT_EQ(min_it->second.size(), sizeof(uint32_t));
    ASSERT_EQ(max_it->second.size(), sizeof(uint32_t));
    const uint32_t min_cu = DecodeFixed32(min_it->second.data());
    const uint32_t max_cu = DecodeFixed32(max_it->second.data());
    ASSERT_LT(min_cu, max_cu);
    ASSERT_GE(min_cu, (min_cu / 100) * 100);
    ASSERT_LT(max_cu, (min_cu / 100) * 100 + 100);
  }

  const std::string lower = key(2, 120);
  const std::string upper = key(2, 180);
  const Slice lower_slice(lower), upper_slice(upper);
  ReadOptions bounded;
  bounded.iterate_lower_bound = &lower_slice;
  bounded.iterate_upper_bound = &upper_slice;
  std::unique_ptr<Iterator> actual(db_->NewIterator(bounded, data));
  std::unique_ptr<Iterator> expected(db_->NewIterator(bounded, control));
  actual->Seek(lower);
  expected->Seek(lower);
  uint64_t rows = 0;
  while (actual->Valid() && expected->Valid()) {
    ASSERT_EQ(actual->key(), expected->key());
    ASSERT_EQ(actual->value(), expected->value());
    ++rows;
    actual->Next();
    expected->Next();
  }
  ASSERT_EQ(actual->Valid(), expected->Valid());
  ASSERT_EQ(rows, 60U);
  ASSERT_GT(range_skipped, 0U);

  // A 20-byte column-prefix lower bound means CU 0; the 24-byte upper bound
  // is still an exclusive CU fence.
  {
    const std::string prefix_lower = key(2, 0).substr(0, 20);
    const std::string prefix_upper = key(2, 180);
    const Slice prefix_lower_slice(prefix_lower);
    const Slice prefix_upper_slice(prefix_upper);
    ReadOptions prefix_bounded;
    prefix_bounded.iterate_lower_bound = &prefix_lower_slice;
    prefix_bounded.iterate_upper_bound = &prefix_upper_slice;
    std::unique_ptr<Iterator> prefix_actual(
        db_->NewIterator(prefix_bounded, data));
    std::unique_ptr<Iterator> prefix_expected(
        db_->NewIterator(prefix_bounded, control));
    prefix_actual->Seek(prefix_lower);
    prefix_expected->Seek(prefix_lower);
    uint64_t prefix_rows = 0;
    while (prefix_actual->Valid() && prefix_expected->Valid()) {
      ASSERT_EQ(prefix_actual->key(), prefix_expected->key());
      ASSERT_EQ(prefix_actual->value(), prefix_expected->value());
      ++prefix_rows;
      prefix_actual->Next();
      prefix_expected->Next();
    }
    ASSERT_EQ(prefix_actual->Valid(), prefix_expected->Valid());
    ASSERT_EQ(prefix_rows, 180U);
  }

  // A file carrying a range tombstone must never be skipped by the CU fence.
  // Seed it with one point key at CU 250 so the fence is valid and narrow;
  // the tombstone still covers CU 275 in an older file. A fence-only skip
  // would incorrectly return that older value.
  const std::string seed_key = key(2, 250);
  ASSERT_OK(db_->Put(WriteOptions(), data, seed_key, value(2, 250, "seed")));
  ASSERT_OK(db_->Put(WriteOptions(), control, seed_key, value(2, 250, "seed")));
  const std::string del_lower = key(2, 200);
  const std::string del_upper = key(2, 300);
  ASSERT_OK(db_->DeleteRange(WriteOptions(), data, del_lower, del_upper));
  ASSERT_OK(db_->DeleteRange(WriteOptions(), control, del_lower, del_upper));
  ASSERT_OK(Flush(1));
  ASSERT_OK(Flush(2));
  TablePropertiesCollection with_range_del;
  ASSERT_OK(db_->GetPropertiesOfAllTables(data, &with_range_del));
  bool saw_range_del = false;
  for (const auto& table : with_range_del) {
    saw_range_del |= table.second->num_range_deletions != 0;
  }
  ASSERT_TRUE(saw_range_del);
  const auto check_deleted = [&](uint32_t cu) {
    const std::string k = key(2, cu);
    std::string actual_value, expected_value;
    const Status a = db_->Get(ReadOptions(), data, k, &actual_value);
    const Status e = db_->Get(ReadOptions(), control, k, &expected_value);
    ASSERT_EQ(a.IsNotFound(), e.IsNotFound()) << cu;
    ASSERT_TRUE(a.IsNotFound()) << cu;
  };
  for (uint32_t cu = 200; cu < 300; cu += 17) {
    check_deleted(cu);
  }
  // 250 is inside the file's point-key fence; 275 is outside it. Both are
  // covered by the range tombstone.
  check_deleted(250);
  check_deleted(275);
}

TEST_F(DBBasicTest, CudescCuFileAndBlockRouteReadPaths) {
  auto options = NativePointOptions();
  options.env = env_;
  options.enable_cudesc_cf_cu_fence = true;
  options.enable_cudesc_cf_cu_file_route = true;
  options.enable_cudesc_cf_cu_block_route = true;
  // The resident block directory replaces an index-block cache lookup, so it
  // is built and consulted when the index is cached rather than pinned.
  options.cudesc_cf_cache_index_and_filter_blocks = true;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"cudesc", "control"}, options);
  ColumnFamilyHandle* data = handles_[1];
  ColumnFamilyHandle* control = handles_[2];

  unsigned file_candidates = 0;
  unsigned range_candidates = 0;
  unsigned block_built = 0;
  size_t last_candidates = SIZE_MAX;
  size_t last_range_candidates = SIZE_MAX;
  NativePointSyncGuard guard;
  SyncPoint::GetInstance()->SetCallBack("CudescCuFileRoute::PointCandidates",
                                        [&](void*) { ++file_candidates; });
  SyncPoint::GetInstance()->SetCallBack("CudescCuFileRoute::RangeCandidates",
                                        [&](void*) { ++range_candidates; });
  SyncPoint::GetInstance()->SetCallBack(
      "BlockBasedTable::CudescBlockFenceBuilt", [&](void*) { ++block_built; });
  SyncPoint::GetInstance()->SetCallBack(
      "CudescCuFileRoute::PointCandidateCount",
      [&](void* arg) { last_candidates = *static_cast<size_t*>(arg); });
  SyncPoint::GetInstance()->SetCallBack(
      "CudescCuFileRoute::RangeCandidateCount",
      [&](void* arg) { last_range_candidates = *static_cast<size_t*>(arg); });
  SyncPoint::GetInstance()->EnableProcessing();

  const auto key = [](uint32_t column, uint32_t cu) {
    return CudescWireTestKey(column, cu);
  };
  const auto value = [](uint32_t column, uint32_t cu, const char* tag) {
    return std::string(tag) + ":" + std::to_string(column) + ":" +
           std::to_string(cu);
  };
  // Each file spans three columns, so only the exact per-column fences can
  // select a file. A file-level [min_cu, max_cu] fence alone cannot.
  for (uint32_t pass = 0; pass < 4; ++pass) {
    for (uint32_t cu = pass * 100; cu < (pass + 1) * 100; ++cu) {
      for (uint32_t column : {1U, 2U, 5U}) {
        // Keep one gap inside a file's column CU span so reads also cover a
        // genuinely missing key after the file route selects the file.
        if (column == 2 && cu == 150) continue;
        const std::string k = key(column, cu);
        const std::string v = value(column, cu, "route");
        ASSERT_OK(db_->Put(WriteOptions(), data, k, v));
        ASSERT_OK(db_->Put(WriteOptions(), control, k, v));
      }
    }
    ASSERT_OK(Flush(1));
    ASSERT_OK(Flush(2));
  }

  const auto check_range = [&](uint32_t begin, uint32_t end) {
    for (uint32_t cu = begin; cu < end; ++cu) {
      for (uint32_t column : {1U, 2U, 3U, 5U}) {
        const std::string k = key(column, cu);
        std::string actual, expected;
        const Status a = db_->Get(ReadOptions(), data, k, &actual);
        const Status e = db_->Get(ReadOptions(), control, k, &expected);
        ASSERT_EQ(a.ok(), e.ok()) << cu << ":" << column;
        if (a.ok()) {
          ASSERT_EQ(actual, expected) << cu << ":" << column;
        }
      }
    }
  };
  check_range(0, 450);
  ASSERT_GT(file_candidates, 0U);
  ASSERT_GT(block_built, 0U);
  std::string gap_value;
  last_candidates = SIZE_MAX;
  ASSERT_TRUE(
      db_->Get(ReadOptions(), data, key(2, 150), &gap_value).IsNotFound());
  ASSERT_EQ(last_candidates, 1U);
  last_candidates = SIZE_MAX;
  ASSERT_TRUE(
      db_->Get(ReadOptions(), data, key(2, 450), &gap_value).IsNotFound());
  ASSERT_EQ(last_candidates, 0U);

  // Overlapping versions and point deletions must keep every matching file in
  // the candidate list, newest first. The snapshot must still see the old
  // value after a newer version and after a point deletion.
  const Snapshot* snapshot = db_->GetSnapshot();
  ASSERT_OK(db_->Put(WriteOptions(), data, key(2, 50), "newer"));
  ASSERT_OK(db_->Put(WriteOptions(), control, key(2, 50), "newer"));
  ASSERT_OK(Flush(1));
  ASSERT_OK(Flush(2));
  std::string version_value;
  ASSERT_OK(db_->Get(ReadOptions(), data, key(2, 50), &version_value));
  ASSERT_EQ(version_value, "newer");
  ReadOptions snapshot_read;
  snapshot_read.snapshot = snapshot;
  ASSERT_OK(db_->Get(snapshot_read, data, key(2, 50), &version_value));
  ASSERT_EQ(version_value, "route:2:50");
  ASSERT_OK(db_->Delete(WriteOptions(), data, key(5, 10)));
  ASSERT_OK(db_->Delete(WriteOptions(), control, key(5, 10)));
  ASSERT_OK(Flush(1));
  ASSERT_OK(Flush(2));
  ASSERT_TRUE(
      db_->Get(ReadOptions(), data, key(5, 10), &version_value).IsNotFound());
  ASSERT_OK(db_->Get(snapshot_read, data, key(5, 10), &version_value));
  ASSERT_EQ(version_value, "route:5:10");
  db_->ReleaseSnapshot(snapshot);

  // Fences must survive the manifest, otherwise the multi-column files would
  // become unknown candidates and the L0 candidate route would not engage.
  const unsigned built_before_reopen = block_built;
  ReopenWithColumnFamilies({"default", "cudesc", "control"}, options);
  data = handles_[1];
  control = handles_[2];
  const unsigned candidates_before_reopen = file_candidates;
  check_range(0, 450);
  ASSERT_GT(file_candidates, candidates_before_reopen);
  ASSERT_GT(block_built, built_before_reopen);

  const auto collect_scan = [&](ColumnFamilyHandle* cf,
                                const std::string& lower,
                                const std::string& upper, bool reverse) {
    const Slice lower_slice(lower);
    const Slice upper_slice(upper);
    ReadOptions range_read;
    range_read.iterate_lower_bound = &lower_slice;
    range_read.iterate_upper_bound = &upper_slice;
    std::vector<std::pair<std::string, std::string>> rows;
    std::unique_ptr<Iterator> it(db_->NewIterator(range_read, cf));
    if (reverse) {
      for (it->SeekToLast(); it->Valid(); it->Prev()) {
        rows.emplace_back(it->key().ToString(), it->value().ToString());
      }
    } else {
      for (it->SeekToFirst(); it->Valid(); it->Next()) {
        rows.emplace_back(it->key().ToString(), it->value().ToString());
      }
    }
    EXPECT_TRUE(it->status().ok());
    return rows;
  };

  // The scan sits in one of four multi-column files. File-wide bounds and the
  // file-wide CU fence cannot prune the other three; only the exact per-column
  // L0 route can.
  const std::string scan_lower = key(2, 151);
  const std::string scan_upper = key(2, 160);
  last_range_candidates = SIZE_MAX;
  const auto forward_rows = collect_scan(data, scan_lower, scan_upper, false);
  ASSERT_EQ(forward_rows.size(), 9U);
  ASSERT_EQ(forward_rows, collect_scan(control, scan_lower, scan_upper, false));
  ASSERT_GT(range_candidates, 0U);
  ASSERT_EQ(last_range_candidates, 1U);
  auto reverse_rows = collect_scan(data, scan_lower, scan_upper, true);
  std::reverse(reverse_rows.begin(), reverse_rows.end());
  ASSERT_EQ(reverse_rows, forward_rows);

  // A 20-byte column prefix means CU 0 on the lower side.
  const std::string prefix_lower = key(2, 0).substr(0, 20);
  const std::string prefix_upper = key(2, 20);
  const auto prefix_rows =
      collect_scan(data, prefix_lower, prefix_upper, false);
  ASSERT_EQ(prefix_rows.size(), 20U);
  ASSERT_EQ(prefix_rows,
            collect_scan(control, prefix_lower, prefix_upper, false));

  // A file with a range tombstone must stay on the ordinary path even when a
  // block directory proves that a CU is absent from its point keys.
  const std::string seed_key = key(2, 250);
  ASSERT_OK(db_->Put(WriteOptions(), data, seed_key, value(2, 250, "seed")));
  ASSERT_OK(db_->Put(WriteOptions(), control, seed_key, value(2, 250, "seed")));
  const std::string del_lower = key(2, 200);
  const std::string del_upper = key(2, 300);
  ASSERT_OK(db_->DeleteRange(WriteOptions(), data, del_lower, del_upper));
  ASSERT_OK(db_->DeleteRange(WriteOptions(), control, del_lower, del_upper));
  ASSERT_OK(Flush(1));
  ASSERT_OK(Flush(2));
  for (uint32_t cu = 200; cu < 300; cu += 13) {
    const std::string k = key(2, cu);
    std::string actual, expected;
    const Status a = db_->Get(ReadOptions(), data, k, &actual);
    const Status e = db_->Get(ReadOptions(), control, k, &expected);
    ASSERT_EQ(a.IsNotFound(), e.IsNotFound()) << cu;
  }

  // The covering tombstone lives in a file without per-column fences. The
  // scan route must keep that unknown file by its complete bounds; dropping it
  // would resurrect the older point keys in [250, 260).
  const std::string covered_lower = key(2, 250);
  const std::string covered_upper = key(2, 260);
  const unsigned range_candidates_before_covered = range_candidates;
  ASSERT_TRUE(collect_scan(data, covered_lower, covered_upper, false).empty());
  ASSERT_TRUE(
      collect_scan(control, covered_lower, covered_upper, false).empty());
  ASSERT_GT(range_candidates, range_candidates_before_covered);

  // With the file route and file-level CU fence disabled, every L0 file is
  // visited. The block directory must then prove the absent CU per file.
  Options block_only = options;
  block_only.enable_cudesc_cf_cu_file_route = false;
  block_only.enable_cudesc_cf_cu_fence = false;
  const unsigned built_before_block_only = block_built;
  ReopenWithColumnFamilies({"default", "cudesc", "control"}, block_only);
  ASSERT_GT(block_built, built_before_block_only);
  std::string actual, expected;
  ASSERT_OK(db_->Get(ReadOptions(), handles_[1], key(2, 90), &actual));
  ASSERT_OK(db_->Get(ReadOptions(), handles_[2], key(2, 90), &expected));
  ASSERT_EQ(actual, expected);
  ASSERT_TRUE(
      db_->Get(ReadOptions(), handles_[1], key(2, 150), &actual).IsNotFound());
}

TEST_F(DBBasicTest, CudescBlockFenceWithoutPinnedMetadata) {
  auto options = NativePointOptions();
  options.env = env_;
  options.enable_cudesc_cf_cu_file_route = true;
  options.enable_cudesc_cf_cu_block_route = true;
  // The block directory must also be built when the INDEX is cache-managed
  // rather than pinned. Point Gets then need neither the INDEX nor the Bloom
  // filter, while scans still use the ordinary INDEX.
  options.cudesc_cf_cache_index_and_filter_blocks = false;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"cudesc", "control"}, options);
  ColumnFamilyHandle* data = handles_[1];
  ColumnFamilyHandle* control = handles_[2];

  unsigned block_built = 0;
  unsigned direct_handles = 0;
  NativePointSyncGuard guard;
  SyncPoint::GetInstance()->SetCallBack(
      "BlockBasedTable::CudescBlockFenceBuilt", [&](void*) { ++block_built; });
  SyncPoint::GetInstance()->SetCallBack("CudescBlockFence::DirectHandles",
                                        [&](void*) { ++direct_handles; });
  SyncPoint::GetInstance()->EnableProcessing();

  const auto key = [](uint32_t column, uint32_t cu) {
    return CudescWireTestKey(column, cu);
  };
  const auto value = [](uint32_t column, uint32_t cu) {
    return std::string("cm0:") + std::to_string(column) + ":" +
           std::to_string(cu);
  };
  for (uint32_t pass = 0; pass < 4; ++pass) {
    for (uint32_t cu = pass * 100; cu < (pass + 1) * 100; ++cu) {
      for (uint32_t column : {1U, 3U, 6U}) {
        if (column == 3 && cu == 250) continue;
        const std::string k = key(column, cu);
        const std::string v = value(column, cu);
        ASSERT_OK(db_->Put(WriteOptions(), data, k, v));
        ASSERT_OK(db_->Put(WriteOptions(), control, k, v));
      }
    }
    ASSERT_OK(Flush(1));
    ASSERT_OK(Flush(2));
  }

  for (uint32_t cu = 0; cu < 400; cu += 7) {
    for (uint32_t column : {1U, 3U, 6U}) {
      const std::string k = key(column, cu);
      std::string actual, expected;
      const Status a = db_->Get(ReadOptions(), data, k, &actual);
      const Status e = db_->Get(ReadOptions(), control, k, &expected);
      ASSERT_EQ(a.ok(), e.ok()) << column << ":" << cu;
      if (a.ok()) {
        ASSERT_EQ(actual, expected) << column << ":" << cu;
      }
    }
  }
  ASSERT_GT(block_built, 0U);
  ASSERT_GT(direct_handles, 0U);
  std::string value_out;
  ASSERT_TRUE(
      db_->Get(ReadOptions(), data, key(3, 250), &value_out).IsNotFound());

  const unsigned built_before_reopen = block_built;
  const unsigned direct_before_reopen = direct_handles;
  ReopenWithColumnFamilies({"default", "cudesc", "control"}, options);
  data = handles_[1];
  std::string actual, expected;
  ASSERT_OK(db_->Get(ReadOptions(), data, key(6, 123), &actual));
  ASSERT_OK(db_->Get(ReadOptions(), handles_[2], key(6, 123), &expected));
  ASSERT_EQ(actual, expected);
  ASSERT_GT(block_built, built_before_reopen);
  ASSERT_GT(direct_handles, direct_before_reopen);
}

TEST_F(DBBasicTest, CudescDataBlockPointHashReadPaths) {
  auto options = NativePointOptions();
  options.env = env_;
  options.enable_cudesc_cf_data_block_point_hash = true;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"cudesc", "control"}, options);
  ColumnFamilyHandle* data = handles_[1];
  ColumnFamilyHandle* control = handles_[2];

  unsigned point_index_hits = 0;
  NativePointSyncGuard guard;
  SyncPoint::GetInstance()->SetCallBack("DataBlockIter::PointIndexHit",
                                        [&](void*) { ++point_index_hits; });
  SyncPoint::GetInstance()->EnableProcessing();

  const auto key = [](uint32_t column, uint32_t cu) {
    return CudescWireTestKey(column, cu);
  };
  const auto pass_value = [](const char* tag, uint32_t cu) {
    return std::string(tag) + ":" + std::to_string(cu) + ":" +
           std::string(300, 'v');
  };

  const std::string versioned = key(2, 77);
  std::vector<const Snapshot*> snapshots;
  std::vector<std::string> version_values;
  for (uint32_t pass = 0; pass < 4; ++pass) {
    for (uint32_t cu = 0; cu < 100; ++cu) {
      for (uint32_t column : {1U, 3U}) {
        const std::string k = key(column, cu);
        const std::string v = pass_value("fast", pass * 100 + cu);
        ASSERT_OK(db_->Put(WriteOptions(), data, k, v));
        ASSERT_OK(db_->Put(WriteOptions(), control, k, v));
      }
    }
    const std::string version_value = pass_value("version", pass);
    ASSERT_OK(db_->Put(WriteOptions(), data, versioned, version_value));
    ASSERT_OK(db_->Put(WriteOptions(), control, versioned, version_value));
    ASSERT_OK(Flush(1));
    ASSERT_OK(Flush(2));
    version_values.push_back(version_value);
    snapshots.push_back(db_->GetSnapshot());
  }

  std::string actual, expected;
  ASSERT_OK(db_->Get(ReadOptions(), data, versioned, &actual));
  ASSERT_EQ(actual, version_values.back());
  for (uint32_t i = 0; i < snapshots.size(); ++i) {
    ReadOptions snapshot_read;
    snapshot_read.snapshot = snapshots[i];
    ASSERT_OK(db_->Get(snapshot_read, data, versioned, &actual));
    ASSERT_OK(db_->Get(snapshot_read, control, versioned, &expected));
    ASSERT_EQ(actual, expected);
    ASSERT_EQ(actual, version_values[i]);
  }

  for (uint32_t cu = 0; cu < 100; cu += 9) {
    for (uint32_t column : {1U, 3U}) {
      const std::string k = key(column, cu);
      ASSERT_OK(db_->Get(ReadOptions(), data, k, &actual));
      ASSERT_OK(db_->Get(ReadOptions(), control, k, &expected));
      ASSERT_EQ(actual, expected);
    }
  }
  ASSERT_TRUE(
      db_->Get(ReadOptions(), data, key(3, 1000), &actual).IsNotFound());
  ASSERT_GT(point_index_hits, 0U);

  const std::string lower = key(1, 0);
  const std::string upper = key(2, 0);
  const Slice lower_slice(lower);
  const Slice upper_slice(upper);
  ReadOptions scan_read;
  scan_read.iterate_lower_bound = &lower_slice;
  scan_read.iterate_upper_bound = &upper_slice;
  std::unique_ptr<Iterator> it(db_->NewIterator(scan_read, data));
  uint32_t rows = 0;
  for (it->Seek(lower_slice); it->Valid(); it->Next()) {
    ASSERT_EQ(it->key().ToString(), key(1, rows));
    ++rows;
  }
  ASSERT_TRUE(it->status().ok());
  ASSERT_EQ(rows, 100U);
  it.reset();

  ASSERT_OK(db_->Delete(WriteOptions(), data, versioned));
  ASSERT_OK(db_->Delete(WriteOptions(), control, versioned));
  ASSERT_OK(Flush(1));
  ASSERT_OK(Flush(2));
  ASSERT_TRUE(db_->Get(ReadOptions(), data, versioned, &actual).IsNotFound());
  {
    ReadOptions snapshot_read;
    snapshot_read.snapshot = snapshots.back();
    ASSERT_OK(db_->Get(snapshot_read, data, versioned, &actual));
    ASSERT_EQ(actual, version_values.back());
  }
  for (const Snapshot* snapshot : snapshots) {
    db_->ReleaseSnapshot(snapshot);
  }

  const unsigned hits_before_reopen = point_index_hits;
  ReopenWithColumnFamilies({"default", "cudesc", "control"}, options);
  data = handles_[1];
  ASSERT_OK(db_->Get(ReadOptions(), data, key(1, 42), &actual));
  ASSERT_OK(db_->Get(ReadOptions(), handles_[2], key(1, 42), &expected));
  ASSERT_EQ(actual, expected);
  ASSERT_TRUE(db_->Get(ReadOptions(), data, versioned, &actual).IsNotFound());
  ASSERT_GT(point_index_hits, hits_before_reopen);
}

TEST_F(DBBasicTest, CudescColumnPartitionerCompaction) {
  auto options = NativePointOptions();
  options.env = env_;
  options.enable_cudesc_cf_column_partitioner = true;
  options.target_file_size_base = 256U << 10;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"cudesc"}, options);
  ColumnFamilyHandle* data = handles_[1];
  constexpr uint32_t kColumns = 8;
  constexpr uint32_t kCus = 512;
  const auto key = [](uint32_t column, uint32_t cu) {
    return CudescWireTestKey(column, cu);
  };
  const auto value = [](uint32_t column, uint32_t cu) {
    std::string v(256, 'v');
    v[0] = static_cast<char>(column);
    v[1] = static_cast<char>(cu >> 8);
    v[2] = static_cast<char>(cu);
    return v;
  };
  for (uint32_t pass = 0; pass < 4; ++pass) {
    for (uint32_t cu = pass * (kCus / 4); cu < (pass + 1) * (kCus / 4); ++cu) {
      for (uint32_t column = 1; column <= kColumns; ++column) {
        ASSERT_OK(
            db_->Put(WriteOptions(), data, key(column, cu), value(column, cu)));
      }
    }
    ASSERT_OK(Flush(1));
  }
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), data, nullptr, nullptr));

  std::vector<LiveFileMetaData> files;
  db_->GetLiveFilesMetaData(&files);
  uint64_t cudesc_files = 0;
  for (const auto& file : files) {
    if (file.column_family_name != "cudesc") {
      continue;
    }
    ++cudesc_files;
    ASSERT_GE(file.smallestkey.size(), 20U);
    ASSERT_GE(file.largestkey.size(), 20U);
    ASSERT_EQ(file.smallestkey.substr(0, 20), file.largestkey.substr(0, 20))
        << "file spans columns: " << file.smallestkey.size() << " -> "
        << file.largestkey.size();
  }
  ASSERT_GE(cudesc_files, kColumns);

  uint64_t rows = 0;
  std::unique_ptr<Iterator> it(db_->NewIterator(ReadOptions(), data));
  for (it->SeekToFirst(); it->Valid(); it->Next()) {
    ++rows;
  }
  ASSERT_OK(it->status());
  ASSERT_EQ(rows, static_cast<uint64_t>(kColumns) * kCus);
  for (uint32_t column = 1; column <= kColumns; ++column) {
    for (uint32_t cu = 0; cu < kCus; cu += 37) {
      std::string actual;
      ASSERT_OK(db_->Get(ReadOptions(), data, key(column, cu), &actual));
      ASSERT_EQ(actual, value(column, cu));
    }
  }
  it.reset();
  ReopenWithColumnFamilies({"default", "cudesc"}, options);
  for (uint32_t column = 1; column <= kColumns; ++column) {
    std::string actual;
    ASSERT_OK(db_->Get(ReadOptions(), handles_[1], key(column, 1), &actual));
    ASSERT_EQ(actual, value(column, 1));
  }
}

TEST_F(DBBasicTest, L0IntervalRouteWorksWithRangeTombstones) {
  auto options = NativePointOptions();
  options.env = env_;
  options.enable_index_cudesc_l0_interval_route = true;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"index", "control"}, options);
  const auto key = [](uint32_t n) {
    char buffer[16];
    snprintf(buffer, sizeof(buffer), "k%08u", n);
    return std::string(buffer);
  };
  const auto put_flush = [&](uint32_t begin, uint32_t end,
                             const std::string& tag) {
    for (uint32_t n = begin; n <= end; ++n) {
      const std::string value = tag + std::to_string(n);
      ASSERT_OK(db_->Put(WriteOptions(), handles_[1], key(n), value));
      ASSERT_OK(db_->Put(WriteOptions(), handles_[2], key(n), value));
    }
    ASSERT_OK(Flush(1));
    ASSERT_OK(Flush(2));
  };

  put_flush(0, 10, "a");
  const std::string range_begin = key(3);
  const std::string range_end = key(8);
  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), handles_[1], range_begin, range_end));
  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), handles_[2], range_begin, range_end));
  put_flush(20, 25, "b");
  put_flush(5, 15, "c");

  std::string stats;
  ASSERT_TRUE(db_->GetProperty(handles_[1],
                               DB::Properties::kL0IntervalRouteStats, &stats));
  ASSERT_NE(std::string::npos, stats.find("\"source_files\":3")) << stats;
  ASSERT_NE(std::string::npos, stats.find("\"built\":1")) << stats;

  for (uint32_t n = 0; n <= 30; ++n) {
    std::string actual, expected;
    const Status a = db_->Get(ReadOptions(), handles_[1], key(n), &actual);
    const Status e = db_->Get(ReadOptions(), handles_[2], key(n), &expected);
    ASSERT_EQ(a.ok(), e.ok()) << n;
    if (a.ok()) {
      ASSERT_EQ(actual, expected) << n;
    }
  }
  std::unique_ptr<Iterator> actual(
      db_->NewIterator(ReadOptions(), handles_[1]));
  std::unique_ptr<Iterator> expected(
      db_->NewIterator(ReadOptions(), handles_[2]));
  actual->SeekToFirst();
  expected->SeekToFirst();
  while (actual->Valid() && expected->Valid()) {
    ASSERT_EQ(actual->key(), expected->key());
    ASSERT_EQ(actual->value(), expected->value());
    actual->Next();
    expected->Next();
  }
  ASSERT_EQ(actual->Valid(), expected->Valid());
}

TEST(NativePointIndexTest,
     ResidentDirectRadixHandleAndContinuationDifferential) {
  test::NativeKVPackComparator comparator(false);
  InternalKeyComparator internal(&comparator);
  NativePointSyncGuard guard;
  unsigned radix_hits = 0;
  SyncPoint::GetInstance()->SetCallBack("ComparatorPointIndex::RadixLookup",
                                        [&](void*) { ++radix_hits; });
  SyncPoint::GetInstance()->EnableProcessing();
  for (bool internal_keys : {false, true}) {
    for (bool delta : {false, true}) {
      for (bool first_key : {false, true}) {
        std::vector<std::string> keys, probes;
        for (unsigned d = 0; d < 64; ++d) {
          // One short domain must not disable large domains' routing.
          for (unsigned n = 0; n < (d == 0 ? 3U : 96U); ++n) {
            const auto user = SegmentedPointKey(d, n * 2, d % 2 != 0);
            probes.push_back(user);
            probes.push_back(SegmentedPointKey(d, n * 2 + 1, d % 2 != 0));
            if (internal_keys) {
              for (SequenceNumber seq : {100, 90})
                keys.push_back(
                    InternalKey(user, seq, kTypeValue).Encode().ToString());
            } else {
              keys.push_back(user);
            }
          }
          auto missing = SegmentedPointKey(d, 100, false);
          missing[7] = static_cast<char>(2 * (d + 1) - 1);
          probes.push_back(missing);
        }
        probes.emplace_back();
        probes.emplace_back("short");
        probes.emplace_back(32, '\xff');
        std::sort(keys.begin(), keys.end(), [&](const auto& a, const auto& b) {
          return internal_keys ? internal.Compare(a, b) < 0
                               : comparator.Compare(a, b) < 0;
        });
        auto block = PointTestBlock(keys, delta, first_key);
        block->BuildComparatorPointIndexOnce(&comparator, internal_keys, !delta,
                                             first_key, true);
        const auto* dir = block->comparator_point_index();
        ASSERT_NE(nullptr, dir);
        ASSERT_TRUE(dir->direct);
        ASSERT_EQ(keys.size(), dir->direct_entries.size());
        ASSERT_EQ(0U, dir->entries.capacity());
        ASSERT_EQ(0U, dir->common_entries.capacity());
        ASSERT_EQ(64U, dir->segment_count);
        ASSERT_LE(dir->radix_bounds.capacity(), keys.size() / 8 + 64);
        ASSERT_EQ(first_key ? keys.size() : 0U, dir->first_keys.size());
        for (auto global : {kDisableGlobalSequenceNumber, SequenceNumber{77}})
          AssertPointSeeksMatch(block.get(), &comparator, probes, internal_keys,
                                delta, first_key, global);
        IndexBlockIter native, resumed;
        block->NewIndexIterator(&comparator, kDisableGlobalSequenceNumber,
                                &native, nullptr, true, first_key,
                                internal_keys, !delta);
        block->NewIndexIterator(&comparator, kDisableGlobalSequenceNumber,
                                &resumed, nullptr, true, first_key,
                                internal_keys, !delta);
        resumed.SetComparatorPointIndex(dir);
        unsigned direct = 0;
        for (const auto& user : probes) {
          const auto target = InternalKey(user, 95, kValueTypeForSeek);
          IndexValue value;
          uint32_t ordinal = 0;
          if (!block->GetPointBlock(target.Encode(), &comparator, internal_keys,
                                    &value, &ordinal))
            continue;
          ++direct;
          native.Seek(target.Encode());
          ASSERT_TRUE(native.Valid());
          ASSERT_EQ(native.value().handle, value.handle);
          ASSERT_EQ(native.value().first_internal_key,
                    value.first_internal_key);
          resumed.SeekToPointOrdinal(ordinal);
          ASSERT_EQ(native.key(), resumed.key());
          native.Next();
          resumed.Next();
          ASSERT_EQ(native.Valid(), resumed.Valid());
          if (native.Valid()) {
            ASSERT_EQ(native.key(), resumed.key());
            ASSERT_EQ(native.value().handle, resumed.value().handle);
            ASSERT_EQ(native.value().first_internal_key,
                      resumed.value().first_internal_key);
          }
        }
        ASSERT_GT(direct, 1000U);
      }
    }
  }
  ASSERT_GT(radix_hits, 1000U);
}

TEST(NativePointIndexTest, ResidentRadixCommonReverseSkewAndPublication) {
  for (const Comparator* comparator :
       {BytewiseComparator(), ReverseBytewiseComparator()}) {
    for (unsigned domains : {1U, 3U, 65U}) {
      std::vector<std::string> keys, probes;
      for (unsigned d = 0; d < domains; ++d) {
        for (unsigned n = 0; n < 200; ++n) {
          auto key = SegmentedPointKey(d, n < 195 ? n : 1000000000U + n, false);
          keys.push_back(key);
          probes.push_back(key);
          probes.push_back(key + "suffix");
        }
      }
      std::sort(keys.begin(), keys.end(), [&](const auto& a, const auto& b) {
        return comparator->Compare(a, b) < 0;
      });
      auto block = PointTestBlock(keys);
      const size_t before = block->ApproximateMemoryUsage();
      std::vector<std::thread> threads;
      for (unsigned t = 0; t < 8; ++t)
        threads.emplace_back([&] {
          block->BuildComparatorPointIndexOnce(comparator, false, true, false,
                                               true);
        });
      for (auto& t : threads) t.join();
      const auto* dir = block->comparator_point_index();
      ASSERT_NE(nullptr, dir);
      ASSERT_TRUE(dir->direct);
      ASSERT_EQ(before + dir->ApproximateMemoryUsage(),
                block->ApproximateMemoryUsage());
      ASSERT_LE(dir->ApproximateMemoryUsage(), keys.size() * 64 + 8192);
      probes.emplace_back();
      probes.emplace_back(32, '\xff');
      AssertPointSeeksMatch(block.get(), comparator, probes);
    }
  }
}

TEST(NativePointIndexTest, DeferredDataVariableKeysTrailerAndNativePosition) {
  test::NativeKVPackComparator kvpack(false);
  NativePointSyncGuard guard;
  unsigned deferred = 0;
  SyncPoint::GetInstance()->SetCallBack("DataBlockIter::DeferredPointMatch",
                                        [&](void*) { ++deferred; });
  SyncPoint::GetInstance()->EnableProcessing();
  for (const Comparator* comparator :
       {BytewiseComparator(), static_cast<const Comparator*>(&kvpack)}) {
    InternalKeyComparator internal(comparator);
    std::vector<std::string> users;
    for (unsigned n = 0; n < 96; ++n) {
      users.push_back(comparator == &kvpack
                          ? SegmentedPointKey(n % 4, n, n % 2 != 0)
                          : NativePointKey(n) + std::string(n % 19, 'a'));
    }
    if (comparator == BytewiseComparator()) {
      users.push_back("");
      users.push_back("a");
      auto unusual = InternalKey("a", 100, kTypeValue).Encode().ToString();
      users.push_back(unusual + "tail");
    }
    std::sort(users.begin(), users.end(), [&](const auto& a, const auto& b) {
      return comparator->Compare(a, b) < 0;
    });
    for (int interval : {1, 4, 16, 64}) {
      for (bool hash : {false, true}) {
        for (bool collisions : {false, true}) {
          for (auto global :
               {kDisableGlobalSequenceNumber, SequenceNumber{77}}) {
            BlockBuilder builder(
                interval, true, false,
                hash ? BlockBasedTableOptions::kDataBlockBinaryAndHash
                     : BlockBasedTableOptions::kDataBlockBinarySearch,
                collisions ? 8.0 : 0.75);
            for (unsigned n = 0; n < users.size(); ++n) {
              for (SequenceNumber seq : {100, 99, 0}) {
                if (global != kDisableGlobalSequenceNumber && seq != 0)
                  continue;
                const auto type = n % 4 == 0   ? kTypeMerge
                                  : n % 4 == 1 ? kTypeDeletion
                                               : kTypeValue;
                builder.Add(InternalKey(users[n], seq, type).Encode(),
                            std::to_string(n));
              }
            }
            const auto bytes = builder.Finish();
            auto allocation = std::make_unique<char[]>(bytes.size());
            memcpy(allocation.get(), bytes.data(), bytes.size());
            Block block(BlockContents(std::move(allocation), bytes.size()));
            DataBlockIter native, fast;
            block.NewDataIterator(comparator, global, &native);
            block.NewDataIterator(comparator, global, &fast);
            auto probes = users;
            for (const auto& key : users) probes.push_back(key + "missing");
            for (const auto& user : probes) {
              for (SequenceNumber seq : {110, 100, 99, 90, 77, 0}) {
                const auto target = InternalKey(user, seq, kValueTypeForSeek);
                const bool expected = native.SeekForGet(target.Encode());
                bool match = false;
                ASSERT_EQ(expected, fast.SeekForGet(target.Encode(), &match));
                ASSERT_OK(native.status());
                ASSERT_OK(fast.status());
                ASSERT_EQ(native.Valid(), fast.Valid());
                if (native.Valid()) {
                  ASSERT_EQ(native.key(), fast.key());
                  ASSERT_EQ(native.value(), fast.value());
                  if (match) {
                    ASSERT_EQ(ExtractUserKey(native.key()), Slice(user));
                  }
                  native.Next();
                  fast.Next();
                  ASSERT_EQ(native.Valid(), fast.Valid());
                  if (native.Valid()) {
                    ASSERT_EQ(native.key(), fast.key());
                    ASSERT_EQ(native.value(), fast.value());
                  }
                }
              }
            }
          }
        }
      }
    }
  }
  ASSERT_GT(deferred, 1000U);
}

TEST(NativePointIndexTest, PreparedBloomHashKeepsLegacyAndNativeFormats) {
  const std::unique_ptr<const FilterPolicy> policy(
      NewBloomFilterPolicy(10, false));
  for (unsigned format : {4U, 5U}) {
    BlockBasedTableOptions options;
    options.format_version = format;
    FilterBuildingContext context(options);
    std::unique_ptr<FilterBitsBuilder> builder(
        policy->GetBuilderWithContext(context));
    for (int i = 0; i < 100; ++i) builder->AddKey(NativePointKey(i * 2));
    std::unique_ptr<const char[]> allocation;
    const Slice contents = builder->Finish(&allocation);
    std::unique_ptr<FilterBitsReader> reader(
        policy->GetFilterBitsReader(contents));
    for (int i = 0; i < 200; ++i) {
      const auto key = NativePointKey(i);
      bool valid = false;
      uint64_t hash = 0;
      ASSERT_EQ(reader->MayMatch(key),
                reader->MayMatchWithCachedHash(key, &hash, &valid));
      ASSERT_EQ(format == 5, valid);
      ASSERT_EQ(reader->MayMatch(key),
                reader->MayMatchWithCachedHash(key, &hash, &valid));
    }
  }
}

TEST_F(DBBasicTest, NativePointEnhancementScopesAndSharesHashAcrossFiles) {
  test::NativeKVPackComparator comparator(false);
  auto options = NativePointOptions(&comparator);
  options.write_buffer_size = 16U << 20;
  options.target_file_size_base = 16U << 20;
  options.prefix_extractor.reset(NewNoopTransform());
  BlockBasedTableOptions table;
  table.format_version = 5;
  table.block_size = 4096;
  table.data_block_index_type = BlockBasedTableOptions::kDataBlockBinaryAndHash;
  table.whole_key_filtering = false;
  table.filter_policy.reset(NewBloomFilterPolicy(10, false));
  options.table_factory.reset(NewBlockBasedTableFactory(table));
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"index", "Delta"}, options);
  NativePointSyncGuard guard;
  unsigned builds = 0, direct = 0, deferred = 0, hashes = 0, filters = 0;
  SyncPoint::GetInstance()->SetCallBack("Block::BuildComparatorPointIndex",
                                        [&](void*) { ++builds; });
  SyncPoint::GetInstance()->SetCallBack("Block_kIndex::GetPointBlock",
                                        [&](void*) { ++direct; });
  SyncPoint::GetInstance()->SetCallBack("DataBlockIter::DeferredPointMatch",
                                        [&](void*) { ++deferred; });
  SyncPoint::GetInstance()->SetCallBack(
      "FastLocalBloomBitsReader::PreparePointHash", [&](void*) { ++hashes; });
  SyncPoint::GetInstance()->SetCallBack(
      "BlockBasedTable::Get:BeforeFilterMatch", [&](void*) { ++filters; });
  SyncPoint::GetInstance()->EnableProcessing();
  for (unsigned file = 0; file < 3; ++file) {
    for (unsigned d = 0; d < 64; ++d) {
      for (unsigned n = 0; n < 128; ++n) {
        const unsigned ordinal = file == 0 ? n : n + file * 256;
        ASSERT_OK(Put(1, SegmentedPointKey(d, ordinal, d % 2 != 0),
                      std::string(24, 'v')));
      }
      ASSERT_OK(Put(1, SegmentedPointKey(d, 0, d % 2 != 0), "edge"));
      ASSERT_OK(Put(1, SegmentedPointKey(d, 1024, d % 2 != 0), "edge"));
    }
    ASSERT_OK(Flush(1));
  }
  ASSERT_OK(Put(2, SegmentedPointKey(0, 4, false), "delta"));
  ASSERT_OK(Flush(2));
  ReopenWithColumnFamilies({"default", "index", "Delta"}, options);
  {
    std::unique_ptr<Iterator> scan(
        db_->NewIterator(ReadOptions(), handles_[1]));
    for (scan->SeekToFirst(); scan->Valid(); scan->Next()) {
    }
    ASSERT_OK(scan->status());
  }
  ASSERT_EQ(0U, builds);
  ASSERT_EQ(0U, direct);
  ASSERT_EQ(0U, deferred);
  ASSERT_EQ(0U, hashes);
  for (unsigned d = 0; d < 64; ++d) {
    const unsigned before_hash = hashes;
    ASSERT_EQ(std::string(24, 'v'),
              Get(1, SegmentedPointKey(d, 4, d % 2 != 0)));
    ASSERT_EQ(before_hash + 1, hashes);
  }
  ASSERT_GT(filters, 64U);
  ASSERT_GT(direct, 0U);
  ASSERT_GT(deferred, 0U);
  const auto original_builds = builds, original_direct = direct;
  const auto original_deferred = deferred, original_hashes = hashes;
  ASSERT_EQ("delta", Get(2, SegmentedPointKey(0, 4, false)));
  ASSERT_EQ(original_builds, builds);
  ASSERT_EQ(original_direct, direct);
  ASSERT_EQ(original_deferred, deferred);
  ASSERT_EQ(original_hashes, hashes);
  ASSERT_OK(
      db_->CompactRange(CompactRangeOptions(), handles_[1], nullptr, nullptr));
  ASSERT_EQ(original_builds, builds);
  ASSERT_EQ(original_direct, direct);
  ASSERT_EQ(original_deferred, deferred);
  ASSERT_EQ(original_hashes, hashes);
  ASSERT_EQ(std::string(24, 'v'), Get(1, SegmentedPointKey(0, 4, false)));
  ASSERT_GT(builds, original_builds);
  options.enable_index_cf_acceleration = false;
  ReopenWithColumnFamilies({"default", "index", "Delta"}, options);
  const auto disabled_direct = direct, disabled_deferred = deferred,
             disabled_hashes = hashes;
  ASSERT_EQ(std::string(24, 'v'), Get(1, SegmentedPointKey(0, 4, false)));
  ASSERT_EQ(disabled_direct, direct);
  ASSERT_EQ(disabled_deferred, deferred);
  ASSERT_EQ(disabled_hashes, hashes);
}

TEST(NativePointIndexTest, DataSeekMatchProofMatchesNativeComparator) {
  test::NativeKVPackComparator kvpack;
  const Comparator* comparators[] = {
      BytewiseComparator(), &kvpack,
      test::BytewiseComparatorWithU64TsWrapper()};
  unsigned proofs = 0, equivalent_proofs = 0;
  for (const auto* comparator : comparators) {
    const bool semantic = comparator == &kvpack;
    const auto user_key = [&](int n, bool probe) {
      std::string raw = NativePointKey(n);
      if (semantic) {
        return test::NativeKVPackComparator::Pack(
            2, test::KVPackPointComparator::kBpchar, 0, false, false,
            raw + (probe ? "" : "   "));
      }
      if (comparator->timestamp_size()) PutFixed64(&raw, 100);
      return raw;
    };
    for (bool hash : {false, true}) {
      // Native hash indexing requires byte equality. KVPack collation/BPCHAR
      // and user timestamps exercise the binary path instead.
      if (hash && comparator != BytewiseComparator()) continue;
      for (int interval : {1, 4, 16}) {
        for (auto global : {kDisableGlobalSequenceNumber, SequenceNumber{77}}) {
          BlockBuilder builder(
              interval, true, false,
              hash ? BlockBasedTableOptions::kDataBlockBinaryAndHash
                   : BlockBasedTableOptions::kDataBlockBinarySearch);
          for (int i = 0; i < 64; ++i) {
            for (SequenceNumber seq : {100, 90, 0}) {
              if (global != kDisableGlobalSequenceNumber && seq != 0) continue;
              const ValueType type = i % 3 == 0 ? kTypeMerge
                                      : i % 3 == 1 ? kTypeDeletion : kTypeValue;
              builder.Add(InternalKey(user_key(i * 2, false), seq, type).Encode(),
                          "value");
            }
          }
          const auto bytes = builder.Finish();
          auto allocation = std::make_unique<char[]>(bytes.size());
          memcpy(allocation.get(), bytes.data(), bytes.size());
          Block block(BlockContents(std::move(allocation), bytes.size()));
          DataBlockIter native, fast;
          block.NewDataIterator(comparator, global, &native);
          block.NewDataIterator(comparator, global, &fast);
          for (int i = -1; i < 130; ++i) {
            for (SequenceNumber seq : {110, 100, 95, 90, 80, 77, 0}) {
              const auto user = user_key(i, true);
              const auto target = InternalKey(user, seq, kValueTypeForSeek);
              native.SeekForGet(target.Encode());
              bool match = true;  // Must be overwritten even for misses.
              fast.SeekForGet(target.Encode(), &match);
              ASSERT_OK(native.status());
              ASSERT_OK(fast.status());
              ASSERT_EQ(native.Valid(), fast.Valid());
              if (fast.Valid()) {
                ASSERT_EQ(native.key(), fast.key());
                ASSERT_EQ(native.value(), fast.value());
              }
              if (comparator->timestamp_size()) {
                ASSERT_FALSE(match);
              }
              if (match) {
                ASSERT_TRUE(fast.Valid());
                const Slice found = ExtractUserKey(fast.key());
                ASSERT_TRUE(comparator->EqualWithoutTimestamp(found, user));
                ++proofs;
                if (found != Slice(user)) ++equivalent_proofs;
              }
            }
          }
        }
      }
    }
  }
  ASSERT_GT(proofs, 0U);
  ASSERT_GT(equivalent_proofs, 0U);
}

TEST(NativePointIndexTest, SaveValueReusesOnlyCurrentRecordMatch) {
  class CountingComparator : public test::NativeKVPackComparator {
   public:
    mutable unsigned equalities = 0;
    bool EqualWithoutTimestamp(const Slice& a, const Slice& b) const override {
      ++equalities;
      return NativeKVPackComparator::EqualWithoutTimestamp(a, b);
    }
  } comparator;
  const auto key = test::NativeKVPackComparator::Pack(
      2, test::KVPackPointComparator::kBpchar, 0, false, false, "hello");
  const auto equivalent = test::NativeKVPackComparator::Pack(
      2, test::KVPackPointComparator::kBpchar, 0, false, false, "hello   ");
  const auto other = test::NativeKVPackComparator::Pack(
      2, test::KVPackPointComparator::kBpchar, 0, false, false, "world");
  for (bool reuse : {false, true}) {
    PinnableSlice value;
    GetContext context(&comparator, nullptr, nullptr, nullptr,
                       GetContext::kNotFound, key, &value, nullptr, nullptr,
                       nullptr, true, nullptr, nullptr);
    bool matched = false;
    const unsigned before = comparator.equalities;
    ASSERT_FALSE(context.SaveValue(ParsedInternalKey(equivalent, 90, kTypeValue),
                                    "value", &matched, nullptr, reuse));
    ASSERT_TRUE(matched);
    ASSERT_EQ(GetContext::kFound, context.State());
    ASSERT_EQ("value", value.ToString());
    ASSERT_EQ(before + (reuse ? 0U : 1U), comparator.equalities);
  }
  PinnableSlice value;
  GetContext context(&comparator, nullptr, nullptr, nullptr,
                     GetContext::kNotFound, key, &value, nullptr, nullptr,
                     nullptr, true, nullptr, nullptr);
  bool matched = false;
  ASSERT_FALSE(context.SaveValue(ParsedInternalKey(other, 90, kTypeValue),
                                  "other", &matched));
  ASSERT_FALSE(matched);
  ASSERT_EQ(GetContext::kNotFound, context.State());
}

TEST_F(DBBasicTest, NativePointReadyDirectorySkipsConstructionGate) {
  for (bool cached : {false, true}) {
    auto options = NativePointOptions();
    options.env = env_;
    options.index_cf_cache_index_and_filter_blocks = cached;
    DestroyAndReopen(options);
    CreateAndReopenWithCF({"index"}, options);
    for (int i = 0; i < 200; ++i) {
      ASSERT_OK(Put(1, NativePointKey(i), std::string(80, 'v')));
    }
    ASSERT_OK(Flush(1));
    ASSERT_EQ(std::string(80, 'v'), Get(1, NativePointKey(100)));
    NativePointSyncGuard guard;
    unsigned gates = 0;
    SyncPoint::GetInstance()->SetCallBack(
        "Block_kIndex::BuildComparatorPointIndexOnce", [&](void*) { ++gates; });
    SyncPoint::GetInstance()->EnableProcessing();
    for (int i = 0; i < 200; ++i) {
      ASSERT_EQ(std::string(80, 'v'), Get(1, NativePointKey(i)));
    }
    ASSERT_EQ(0U, gates);
  }
}

TEST_F(DBBasicTest, NativePointMatchProofExpiresAfterCallbackAndNext) {
  auto options = NativePointOptions();
  options.env = env_;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"index"}, options);
  ASSERT_OK(Put(1, NativePointKey(2), "other-user"));
  const SequenceNumber visible = db_->GetLatestSequenceNumber();
  ASSERT_OK(Put(1, NativePointKey(1), "invisible"));
  ASSERT_OK(Flush(1));
  class Callback : public ReadCallback {
   public:
    explicit Callback(SequenceNumber sequence)
        : ReadCallback(kMaxSequenceNumber), visible_(sequence) {}
    bool IsVisibleFullCheck(SequenceNumber sequence) override {
      return sequence <= visible_;
    }
   private:
    SequenceNumber visible_;
  } callback(visible);
  PinnableSlice value;
  DBImpl::GetImplOptions get;
  get.column_family = handles_[1];
  get.value = &value;
  get.callback = &callback;
  ASSERT_TRUE(dbfull()->GetImpl(ReadOptions(), NativePointKey(1), get)
                  .IsNotFound());
  ASSERT_TRUE(value.empty());
  ASSERT_EQ("other-user", Get(1, NativePointKey(2)));
}

TEST(NativePointIndexTest, DataLayoutAndCommonMetadataCompression) {
  // Native DATA layout, before any point-directory fields were added.
  struct NativeDataLayout {
    BlockContents contents;
    const char* data;
    size_t size;
    uint32_t restart_offset;
    uint32_t num_restarts;
    std::unique_ptr<BlockReadAmpBitmap> read_amp_bitmap;
    DataBlockHashIndex hash_index;
    DataBlockPointIndex point_index;
    bool index_aux;
  };
  ASSERT_EQ(sizeof(NativeDataLayout), sizeof(Block));
  ASSERT_EQ(sizeof(Block), sizeof(Block_kData));
  ASSERT_EQ(sizeof(Block), sizeof(Block_kIndex));
  test::NativeKVPackComparator comparator;
  for (bool descending : {false, true}) {
    std::vector<std::string> keys;
    for (unsigned i = 0; i < 128; ++i) {
      keys.push_back(SegmentedPointKey(0, i, descending));
    }
    std::sort(keys.begin(), keys.end(), [&](const auto& a, const auto& b) {
      return comparator.Compare(a, b) < 0;
    });
    auto block = PointTestBlock(keys);
    const auto before = block->ApproximateMemoryUsage();
    block->BuildComparatorPointIndexOnce(&comparator, false, true, false);
    const auto* directory = block->comparator_point_index();
    ASSERT_NE(nullptr, directory);
    ASSERT_TRUE(directory->common);
    ASSERT_EQ(descending, directory->descending);
    ASSERT_EQ(128U, directory->common_entries.size());
    ASSERT_EQ(0U, directory->entries.capacity());
    ASSERT_EQ(0U, directory->segment_count);
    ASSERT_EQ(before + directory->ApproximateMemoryUsage(),
              block->ApproximateMemoryUsage());
    auto probes = keys;
    probes.push_back(SegmentedPointKey(1, 50, descending));
    probes.push_back(SegmentedPointKey(0, 128, descending));
    probes.emplace_back();
    probes.emplace_back("short");
    AssertPointSeeksMatch(block.get(), &comparator, probes);
  }
}

TEST(NativePointIndexTest, MetadataSegmentsMixedDirectionsAndInternalVersions) {
  test::NativeKVPackComparator comparator;
  InternalKeyComparator internal(&comparator);
  NativePointSyncGuard guard;
  std::atomic<unsigned> segment_hits{0}, candidate_hits{0};
  SyncPoint::GetInstance()->SetCallBack(
      "IndexBlockIter::Seek:ComparatorPointSegments",
      [&](void*) { ++segment_hits; });
  SyncPoint::GetInstance()->SetCallBack(
      "IndexBlockIter::Seek:ComparatorPointIndex",
      [&](void*) { ++candidate_hits; });
  SyncPoint::GetInstance()->EnableProcessing();
  for (bool delta_values : {false, true}) {
    for (bool internal_keys : {false, true}) {
      std::vector<std::string> keys, probes;
      for (unsigned domain = 0; domain < 64; ++domain) {
        for (unsigned n = 0; n < 96; ++n) {
          const auto user = SegmentedPointKey(domain, n, domain % 2 != 0);
          probes.push_back(user);
          if (internal_keys) {
            for (SequenceNumber seq : {100, 90}) {
              keys.push_back(
                  InternalKey(user, seq, kTypeValue).Encode().ToString());
            }
          } else {
            keys.push_back(user);
          }
        }
        probes.push_back(SegmentedPointKey(domain, 96, domain % 2 != 0));
        // Missing metadata between each adjacent pair, not just outside SST.
        auto missing = probes.back();
        missing[7] = static_cast<char>(2 * (domain + 1) - 1);
        probes.push_back(std::move(missing));
      }
      probes.emplace_back();
      probes.emplace_back("tiny");
      probes.push_back(SegmentedPointKey(64, 0, false));
      std::sort(keys.begin(), keys.end(), [&](const auto& a, const auto& b) {
        return internal_keys ? internal.Compare(a, b) < 0
                             : comparator.Compare(a, b) < 0;
      });
      auto block = PointTestBlock(keys, delta_values);
      block->BuildComparatorPointIndexOnce(&comparator, internal_keys,
                                           !delta_values, false);
      const auto* directory = block->comparator_point_index();
      ASSERT_NE(nullptr, directory);
      ASSERT_FALSE(directory->common);
      ASSERT_EQ(64U, directory->segment_count);
      ASSERT_EQ(0U, directory->common_entries.capacity());
      ASSERT_FALSE(directory->metadata_descending);
      for (unsigned d = 0; d < 64; ++d) {
        ASSERT_EQ(d % 2 != 0, directory->segments[d].descending);
      }
      const auto previous_hits = candidate_hits.load();
      AssertPointSeeksMatch(block.get(), &comparator, probes, internal_keys,
                            delta_values);
      ASSERT_GT(candidate_hits.load(), previous_hits + 6000);
    }
  }
  ASSERT_GT(segment_hits.load(), 0U);
}

TEST(NativePointIndexTest, SegmentThresholdsPreserveGlobalCandidate) {
  test::NativeKVPackComparator comparator;
  for (unsigned domains : {2U, 64U, 65U}) {
    for (unsigned per_domain : {63U, 64U}) {
      std::vector<std::string> keys;
      for (unsigned d = 0; d < domains; ++d) {
        for (unsigned n = 0; n < per_domain; ++n) {
          keys.push_back(SegmentedPointKey(d, n, false));
        }
      }
      auto block = PointTestBlock(keys);
      block->BuildComparatorPointIndexOnce(&comparator, false, true, false);
      const auto* directory = block->comparator_point_index();
      ASSERT_NE(nullptr, directory);
      const bool segmented = domains <= 64 && per_domain >= 64;
      ASSERT_EQ(segmented ? domains : 0U, directory->segment_count);
      ASSERT_EQ(segmented, directory->segments != nullptr);
      NativePointSyncGuard guard;
      std::atomic<unsigned> hits{0};
      SyncPoint::GetInstance()->SetCallBack(
          "IndexBlockIter::Seek:ComparatorPointIndex", [&](void*) { ++hits; });
      SyncPoint::GetInstance()->EnableProcessing();
      AssertPointSeeksMatch(block.get(), &comparator, keys);
      ASSERT_EQ(keys.size() * 5, hits.load());
    }
  }
}

TEST(NativePointIndexTest, ReverseMetadataAndShortSeparatorDifferential) {
  for (const Comparator* comparator :
       {BytewiseComparator(), ReverseBytewiseComparator()}) {
    std::vector<std::string> keys;
    for (unsigned d = 0; d < 3; ++d) {
      for (unsigned n = 0; n < 80; ++n) {
        keys.push_back(SegmentedPointKey(d, n, false));
      }
    }
    std::sort(keys.begin(), keys.end(), [&](const auto& a, const auto& b) {
      return comparator->Compare(a, b) < 0;
    });
    auto block = PointTestBlock(keys);
    block->BuildComparatorPointIndexOnce(comparator, false, true, false);
    ASSERT_NE(nullptr, block->comparator_point_index());
    ASSERT_EQ(3U, block->comparator_point_index()->segment_count);
    ASSERT_EQ(comparator == ReverseBytewiseComparator(),
              block->comparator_point_index()->metadata_descending);
    auto probes = keys;
    probes.push_back("short");
    probes.emplace_back();
    AssertPointSeeksMatch(block.get(), comparator, probes);
    keys = {"", "a", "ab", "b", "zz"};
    std::sort(keys.begin(), keys.end(), [&](const auto& a, const auto& b) {
      return comparator->Compare(a, b) < 0;
    });
    block = PointTestBlock(keys);
    block->BuildComparatorPointIndexOnce(comparator, false, true, false);
    ASSERT_NE(nullptr, block->comparator_point_index());
    ASSERT_FALSE(block->comparator_point_index()->common);
    AssertPointSeeksMatch(block.get(), comparator, keys);
  }
}

TEST(NativePointIndexTest, ConcurrentConstructionAndMemoryAccounting) {
  test::NativeKVPackComparator comparator;
  std::vector<std::string> keys;
  for (unsigned d = 0; d < 64; ++d) {
    for (unsigned n = 0; n < 64; ++n) {
      keys.push_back(SegmentedPointKey(d, n, false));
    }
  }
  auto block = PointTestBlock(keys);
  const auto before = block->ApproximateMemoryUsage();
  NativePointSyncGuard guard;
  std::atomic<unsigned> builds{0}, errors{0};
  std::atomic<bool> start{false}, done{false};
  SyncPoint::GetInstance()->SetCallBack("Block::BuildComparatorPointIndex",
                                        [&](void*) { ++builds; });
  SyncPoint::GetInstance()->EnableProcessing();
  std::thread observer([&] {
    while (!done) {
      if (block->ApproximateMemoryUsage() < before) ++errors;
    }
  });
  std::vector<std::thread> readers;
  for (unsigned t = 0; t < 8; ++t) {
    readers.emplace_back([&] {
      while (!start) std::this_thread::yield();
      block->BuildComparatorPointIndexOnce(&comparator, false, true, false);
      const auto* directory = block->comparator_point_index();
      if (!directory || directory->segment_count != 64) ++errors;
    });
  }
  start = true;
  for (auto& reader : readers) reader.join();
  done = true;
  observer.join();
  ASSERT_EQ(0U, errors.load());
  ASSERT_EQ(1U, builds.load());
  const auto* directory = block->comparator_point_index();
  ASSERT_EQ(before + directory->ApproximateMemoryUsage(),
            block->ApproximateMemoryUsage());
  ASSERT_GE(directory->ApproximateMemoryUsage(),
            sizeof(ComparatorPointIndex) +
                directory->entries.capacity() * sizeof(ComparatorPointEntry) +
                64 * sizeof(ComparatorPointSegment));
}

TEST(NativePointIndexTest, TypedCacheConstructionChargesCompleteDirectory) {
  test::NativeKVPackComparator comparator;
  for (bool common : {false, true}) {
    std::vector<std::string> keys;
    for (unsigned d = 0; d < (common ? 1U : 64U); ++d) {
      for (unsigned n = 0; n < 64; ++n) {
        keys.push_back(SegmentedPointKey(d, n, false));
      }
    }
    auto source = PointTestBlock(keys);
    BlockBasedTableOptions table;
    table.cache_index_and_filter_blocks = true;
    BlockCreateContext context(&table, nullptr, false);
    context.point_index_comparator = &comparator;
    context.point_index_key_includes_seq = false;
    std::unique_ptr<Block_kIndex> parsed;
    size_t charge = 0;
    context.Create(&parsed, &charge, Slice(source->data(), source->size()),
                   nullptr);
    ASSERT_NE(nullptr, parsed->comparator_point_index());
    ASSERT_EQ(common, parsed->comparator_point_index()->common);
    ASSERT_EQ(charge, parsed->ApproximateMemoryUsage());
    const auto* original = parsed->comparator_point_index();
    parsed->BuildComparatorPointIndexOnce(&comparator, false, true, false);
    ASSERT_EQ(original, parsed->comparator_point_index());
    ASSERT_EQ(charge, parsed->ApproximateMemoryUsage());
    context.point_index_comparator = nullptr;
    std::unique_ptr<Block_kIndex> disabled;
    context.Create(&disabled, &charge, Slice(source->data(), source->size()),
                   nullptr);
    ASSERT_EQ(nullptr, disabled->comparator_point_index());
    ASSERT_LT(disabled->ApproximateMemoryUsage(),
              parsed->ApproximateMemoryUsage());
  }
}

TEST(NativePointIndexTest, CustomComparatorDescendingRawPrefixDirectory) {
  test::NativeKVPackComparator comparator(/*distinct_bytes_can_be_equal=*/false);
  const uint64_t table_id = 0x8000000000000000ULL |
                            test::KVPackPointComparator::kRaw;
  std::vector<std::string> keys;
  for (unsigned i = 0; i < 32; ++i) {
    std::string raw = "k" + std::to_string(i);
    if (i < 10) raw.insert(1, "0");
    keys.push_back(test::NativeKVPackComparator::Pack(
        table_id, test::KVPackPointComparator::kRaw, 0, true, false, raw));
  }
  std::sort(keys.begin(), keys.end(), [&](const auto& a, const auto& b) {
    return comparator.Compare(a, b) < 0;
  });

  BlockBuilder builder(1, true, false);
  for (size_t i = 0; i < keys.size(); ++i) {
    IndexValue value(BlockHandle(100 + i * 85, 80), Slice());
    std::string encoded;
    value.EncodeTo(&encoded, false, nullptr);
    builder.Add(keys[i], encoded);
  }
  const Slice bytes = builder.Finish();
  auto allocation = std::make_unique<char[]>(bytes.size());
  memcpy(allocation.get(), bytes.data(), bytes.size());
  Block_kIndex block(BlockContents(std::move(allocation), bytes.size()));
  block.BuildComparatorPointIndexOnce(&comparator, false, true, false);
  ASSERT_NE(nullptr, block.comparator_point_index());
  ASSERT_TRUE(block.comparator_point_index()->descending);

  IndexBlockIter native, fast;
  block.NewIndexIterator(&comparator, kDisableGlobalSequenceNumber, &native,
                         nullptr, true, false, false, true);
  block.NewIndexIterator(&comparator, kDisableGlobalSequenceNumber, &fast,
                         nullptr, true, false, false, true);
  fast.SetComparatorPointIndex(block.comparator_point_index());
  std::vector<std::string> probes = keys;
  for (unsigned i = 0; i < 40; ++i) {
    std::string raw = "k" + std::to_string(i);
    if (i < 10) raw.insert(1, "0");
    probes.push_back(test::NativeKVPackComparator::Pack(
        table_id, test::KVPackPointComparator::kRaw, 0, true, false, raw));
  }
  for (uint64_t other_table : {0x7fffffffffffff00ULL, 0xff00000000000000ULL}) {
    probes.push_back(test::NativeKVPackComparator::Pack(
        other_table | test::KVPackPointComparator::kRaw,
        test::KVPackPointComparator::kRaw, 0, true, false, "k17"));
  }
  for (const auto& user : probes) {
    const auto probe = InternalKey(user, 100, kValueTypeForSeek);
    native.Seek(probe.Encode());
    fast.Seek(probe.Encode());
    ASSERT_OK(native.status());
    ASSERT_OK(fast.status());
    ASSERT_EQ(native.Valid(), fast.Valid());
    if (native.Valid()) {
      ASSERT_EQ(native.key(), fast.key());
      ASSERT_EQ(native.value().handle, fast.value().handle);
    }
  }
}

TEST(NativePointIndexTest, CompositeLateVaryingSuffixAvoidsNativeFallback) {
  test::NativeKVPackComparator comparator(false);
  std::vector<std::string> keys;
  BlockBuilder builder(1, true, false);
  for (uint32_t i = 0; i < 4096; ++i) {
    std::string tail(16, 'x');
    for (int shift = 24; shift >= 0; shift -= 8)
      tail.push_back(static_cast<char>(i >> shift));
    keys.push_back(test::NativeKVPackComparator::Pack(
        1, test::KVPackPointComparator::kAll, 42, false, false, tail));
    IndexValue value(BlockHandle(100 + i * 85, 80), Slice());
    std::string encoded;
    value.EncodeTo(&encoded, false, nullptr);
    builder.Add(keys.back(), encoded);
  }
  const Slice bytes = builder.Finish();
  auto allocation = std::make_unique<char[]>(bytes.size());
  memcpy(allocation.get(), bytes.data(), bytes.size());
  Block_kIndex block(BlockContents(std::move(allocation), bytes.size()));
  block.BuildComparatorPointIndexOnce(&comparator, false, true, false, true);
  ASSERT_NE(nullptr, block.comparator_point_index());
  NativePointSyncGuard guard;
  unsigned hits = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "Block_kIndex::GetPointBlock", [&](void*) { ++hits; });
  SyncPoint::GetInstance()->EnableProcessing();
  for (uint32_t i = 0; i < keys.size(); ++i) {
    IndexValue value;
    uint32_t ordinal = 0;
    const InternalKey target(keys[i], 100, kValueTypeForSeek);
    ASSERT_TRUE(block.GetPointBlock(target.Encode(), &comparator, false,
                                   &value, &ordinal));
    ASSERT_EQ(i, ordinal);
    ASSERT_EQ(BlockHandle(100 + i * 85, 80), value.handle);
  }
  ASSERT_EQ(keys.size(), hits);
  // Bounds outside the measured common prefix must still use full native
  // comparison. A candidate may be rejected, but never falsely certified.
  for (uint64_t domain : {0, 1, 2}) {
    for (uint64_t number : {41, 42, 43}) {
      for (const auto& tail : {std::string(), std::string(20, 'w'),
                               std::string(20, 'y')}) {
        const auto user = test::NativeKVPackComparator::Pack(
            domain, test::KVPackPointComparator::kAll, number, false, false,
            tail);
        const auto expected = std::lower_bound(
            keys.begin(), keys.end(), user, [&](const auto& a, const auto& b) {
              return comparator.Compare(a, b) < 0;
            });
        IndexValue value;
        uint32_t ordinal = 0;
        const InternalKey target(user, 100, kValueTypeForSeek);
        if (block.GetPointBlock(target.Encode(), &comparator, false, &value,
                                &ordinal)) {
          ASSERT_NE(keys.end(), expected);
          ASSERT_EQ(static_cast<size_t>(expected - keys.begin()), ordinal);
        }
      }
    }
  }
}

TEST(NativePointIndexTest, CustomComparatorDirectoryMatchesNativeSeek) {
  test::NativeKVPackComparator comparator;
  for (bool delta_values : {false, true}) {
    for (bool internal_keys : {false, true}) {
      for (int interval : {1, 4}) {
        for (bool variable_tail : {false, true}) {
          SCOPED_TRACE(variable_tail);
          SCOPED_TRACE(delta_values);
          SCOPED_TRACE(internal_keys);
          SCOPED_TRACE(interval);
          InternalKeyComparator internal(&comparator);
          std::vector<std::string> keys;
          for (auto kind : {test::KVPackPointComparator::kAll,
                            test::KVPackPointComparator::kFixed,
                            test::KVPackPointComparator::kVar,
                            test::KVPackPointComparator::kRaw,
                            test::KVPackPointComparator::kBpchar}) {
            // KVPack compares the fixed 8-byte table metadata with memcmp.
            // Include sign and high-byte boundaries in the encoded table ID.
            for (uint64_t table_id : {
                     0x0000000000000000ULL, 0x0000000000000100ULL,
                     0x7fffffffffffff00ULL, 0x8000000000000000ULL,
                     0xff00000000000000ULL}) {
              for (unsigned i = 0; i < 12; ++i) {
                const uint64_t id =
                    table_id | static_cast<uint64_t>(kind);
                const bool desc =
                    kind != test::KVPackPointComparator::kRaw &&
                    kind != test::KVPackPointComparator::kBpchar;
                std::string tail = variable_tail
                                       ? std::to_string(i) + "Ab  "
                                       : std::string(16, 'k');
                if (kind == test::KVPackPointComparator::kRaw ||
                    kind == test::KVPackPointComparator::kBpchar) {
                  tail = std::to_string(i);
                  if (!variable_tail && i < 10) tail.insert(0, "0");
                  tail += "Ab  ";
                }
                auto user = test::NativeKVPackComparator::Pack(
                    id, kind, uint64_t(i) << 24, desc, false, std::move(tail),
                    true, true);
                if (internal_keys) {
                  keys.push_back(
                      InternalKey(user, 100, kTypeValue).Encode().ToString());
                  keys.push_back(InternalKey(user, 90, kTypeValue)
                                     .Encode()
                                     .ToString());
                } else {
                  keys.push_back(std::move(user));
                }
              }
            }
          }
          std::sort(keys.begin(), keys.end(),
                    [&](const auto& a, const auto& b) {
                      return internal_keys ? internal.Compare(a, b) < 0
                                           : comparator.Compare(a, b) < 0;
                    });
          keys.erase(std::unique(keys.begin(), keys.end()), keys.end());
          BlockBuilder builder(interval, true, delta_values);
          BlockHandle previous(15, 80);
          for (size_t i = 0; i < keys.size(); ++i) {
            IndexValue value(BlockHandle(100 + i * 85, 80), Slice());
            std::string encoded, delta;
            value.EncodeTo(&encoded, false, nullptr);
            value.EncodeTo(&delta, false, &previous);
            const Slice delta_slice(delta);
            builder.Add(keys[i], encoded, &delta_slice);
            previous = value.handle;
          }
          const Slice bytes = builder.Finish();
          auto allocation = std::make_unique<char[]>(bytes.size());
          memcpy(allocation.get(), bytes.data(), bytes.size());
          auto owned_block = std::make_unique<Block_kIndex>(
              BlockContents(std::move(allocation), bytes.size()));
          Block_kIndex& block = *owned_block;
          const auto before = block.ApproximateMemoryUsage();
          block.BuildComparatorPointIndexOnce(&comparator, internal_keys,
                                          !delta_values, false);
          const auto* directory = block.comparator_point_index();
          if (interval != 1 || variable_tail) {
            ASSERT_EQ(nullptr, directory);
          } else {
            ASSERT_NE(nullptr, directory);
            ASSERT_EQ(keys.size(), directory->size());
            ASSERT_EQ(before + directory->ApproximateMemoryUsage(),
                      block.ApproximateMemoryUsage());
          }
          IndexBlockIter native, fast;
          block.NewIndexIterator(&comparator, kDisableGlobalSequenceNumber,
                                 &native, nullptr, true, false, internal_keys,
                                 !delta_values);
          block.NewIndexIterator(&comparator, kDisableGlobalSequenceNumber,
                                 &fast, nullptr, true, false, internal_keys,
                                 !delta_values);
          fast.SetComparatorPointIndex(directory);
          auto probes = keys;
          for (auto kind : {test::KVPackPointComparator::kAll,
                            test::KVPackPointComparator::kFixed,
                            test::KVPackPointComparator::kVar,
                            test::KVPackPointComparator::kRaw,
                            test::KVPackPointComparator::kBpchar}) {
            const bool desc =
                kind != test::KVPackPointComparator::kRaw &&
                kind != test::KVPackPointComparator::kBpchar;
            auto null_key = test::NativeKVPackComparator::Pack(
                kind, kind, 0, desc, true, "Ab  ", true, true);
            probes.push_back(
                internal_keys
                    ? InternalKey(null_key, 100, kTypeValue).Encode().ToString()
                    : null_key);
          }
          for (const auto& key : probes) {
            const auto user = internal_keys ? ExtractUserKey(key) : Slice(key);
            for (SequenceNumber seq : {110, 100, 95, 90, 80}) {
              const auto probe = InternalKey(user, seq, kValueTypeForSeek);
              native.Seek(probe.Encode());
              fast.Seek(probe.Encode());
              ASSERT_OK(native.status());
              ASSERT_OK(fast.status());
              ASSERT_EQ(native.Valid(), fast.Valid());
              if (native.Valid()) {
                ASSERT_EQ(native.key(), fast.key());
                ASSERT_EQ(native.value().handle, fast.value().handle);
              }
            }
          }
        }
      }
    }
  }
}

TEST_F(DBBasicTest, NativePoint64DomainsBloomRangeCompactionAndRecovery) {
  test::NativeKVPackComparator comparator(
      /*distinct_bytes_can_be_equal=*/false);
  for (bool cached : {false, true}) {
    SCOPED_TRACE(cached);
    auto options = NativePointOptions(&comparator);
    options.env = env_;
    options.write_buffer_size = 16U << 20;
    options.target_file_size_base = 16U << 20;
    options.index_cf_cache_index_and_filter_blocks = cached;
    options.prefix_extractor.reset(NewNoopTransform());
    BlockBasedTableOptions table;
    table.block_size = 128;
    table.whole_key_filtering = false;
    table.filter_policy.reset(NewBloomFilterPolicy(10, false));
    options.table_factory.reset(NewBlockBasedTableFactory(table));
    DestroyAndReopen(options);
    CreateAndReopenWithCF({"index", "Delta"}, options);
    const auto key = [](unsigned d, unsigned n) {
      return SegmentedPointKey(d, n, d % 2 != 0);
    };
    const auto value = [](unsigned d, unsigned n) {
      return std::to_string(d) + ":" + std::to_string(n) +
             std::string(128, 'v');
    };
    for (unsigned d = 0; d < 64; ++d) {
      for (unsigned n = 0; n < 256; ++n) {
        ASSERT_OK(Put(1, key(d, n), value(d, n)));
      }
    }
    ASSERT_OK(Put(2, key(0, 0), "delta"));
    ASSERT_OK(Flush(1));
    ASSERT_OK(Flush(2));
    ReopenWithColumnFamilies({"default", "index", "Delta"}, options);
    TablePropertiesCollection properties;
    ASSERT_OK(db_->GetPropertiesOfAllTables(handles_[1], &properties));
    ASSERT_EQ(1U, properties.size());
    ASSERT_GT(properties.begin()->second->filter_size, 0U);
    ASSERT_GT(properties.begin()->second->num_filter_entries, 0U);
    ASSERT_EQ("rocksdb.Noop",
              properties.begin()->second->prefix_extractor_name);
    NativePointSyncGuard guard;
    std::atomic<unsigned> segments{0}, builds{0};
    SyncPoint::GetInstance()->SetCallBack(
        "IndexBlockIter::Seek:ComparatorPointSegments",
        [&](void*) { ++segments; });
    SyncPoint::GetInstance()->SetCallBack("Block::BuildComparatorPointIndex",
                                          [&](void*) { ++builds; });
    SyncPoint::GetInstance()->EnableProcessing();
    std::unique_ptr<Iterator> range(
        db_->NewIterator(ReadOptions(), handles_[1]));
    unsigned count = 0;
    for (range->SeekToFirst(); range->Valid(); range->Next()) ++count;
    ASSERT_OK(range->status());
    ASSERT_EQ(64U * 256, count);
    if (!cached) {
      ASSERT_EQ(0U, builds.load());
    }
    ASSERT_EQ(0U, segments.load());
    range.reset();
    for (unsigned d = 0; d < 64; ++d) {
      for (unsigned n = 0; n < 256; ++n) {
        ASSERT_EQ(value(d, n), Get(1, key(d, n)));
      }
      ASSERT_EQ("NOT_FOUND", Get(1, key(d, 300)));
    }
    ASSERT_GT(segments.load(), 1000U);
    const auto before_delta = builds.load();
    ASSERT_EQ("delta", Get(2, key(0, 0)));
    ASSERT_EQ(before_delta, builds.load());
    const Snapshot* snapshot = db_->GetSnapshot();
    auto release = MakeScopeGuard([&] { db_->ReleaseSnapshot(snapshot); });
    ASSERT_OK(Put(1, key(0, 1), "new"));
    ASSERT_OK(Delete(1, key(1, 2)));
    ASSERT_OK(db_->DeleteRange(WriteOptions(), handles_[1], key(2, 100),
                               key(2, 110)));
    ASSERT_OK(Flush(1));
    ASSERT_EQ("new", Get(1, key(0, 1)));
    ASSERT_EQ("NOT_FOUND", Get(1, key(1, 2)));
    ASSERT_EQ("NOT_FOUND", Get(1, key(2, 105)));
    ASSERT_EQ(value(0, 1), Get(1, key(0, 1), snapshot));
    ASSERT_EQ(value(1, 2), Get(1, key(1, 2), snapshot));
    ASSERT_EQ(value(2, 105), Get(1, key(2, 105), snapshot));
    db_->ReleaseSnapshot(snapshot);
    release.Dismiss();
    std::atomic<bool> stop{false}, started{false};
    std::atomic<unsigned> errors{0};
    std::thread reader([&] {
      do {
        std::string actual;
        const Status status =
            db_->Get(ReadOptions(), handles_[1], key(63, 255), &actual);
        if (!status.ok() || actual != value(63, 255)) ++errors;
        started = true;
      } while (!stop);
    });
    while (!started) std::this_thread::yield();
    const Status compact =
        db_->CompactRange(CompactRangeOptions(), handles_[1], nullptr, nullptr);
    stop = true;
    reader.join();
    ASSERT_OK(compact);
    ASSERT_EQ(0U, errors.load());
    auto actual_table =
        db_->GetOptions(handles_[1])
            .table_factory->GetOptions<BlockBasedTableOptions>();
    actual_table->block_cache->EraseUnRefEntries();
    ReadOptions no_io;
    no_io.read_tier = kBlockCacheTier;
    std::string actual;
    Status status = db_->Get(no_io, handles_[1], key(63, 255), &actual);
    ASSERT_TRUE(status.ok() || status.IsIncomplete());
    ASSERT_EQ(value(63, 255), Get(1, key(63, 255)));
    ASSERT_OK(Put(1, key(62, 0), "wal"));
    ReopenWithColumnFamilies({"default", "index", "Delta"}, options);
    ASSERT_EQ("wal", Get(1, key(62, 0)));
    ASSERT_EQ("new", Get(1, key(0, 1)));
    ASSERT_EQ("NOT_FOUND", Get(1, key(1, 2)));
    ASSERT_EQ("NOT_FOUND", Get(1, key(2, 105)));
    ASSERT_EQ("delta", Get(2, key(0, 0)));
    ASSERT_OK(db_->VerifyChecksum(ReadOptions()));
    Close();
  }
}

TEST_F(DBBasicTest, NativePointCustomComparatorOldFilesCacheRangeAndRecovery) {
  test::NativeKVPackComparator comparator;
  for (bool cached : {false, true}) {
    auto options = NativePointOptions(&comparator);
    options.env = env_;
    options.write_buffer_size = 8U << 20;
    options.enable_index_cf_acceleration = false;
    options.index_cf_cache_index_and_filter_blocks = cached;
    // Collated aliases require the native application's filter normalization;
    // this test uses no bytewise Bloom filter for such comparator equality.
    BlockBasedTableOptions table;
    table.block_size = 512;
    options.table_factory.reset(NewBlockBasedTableFactory(table));
    DestroyAndReopen(options);
    CreateAndReopenWithCF({"index", "other"}, options);
    const auto key = [](unsigned i, bool alias = false) {
      return test::NativeKVPackComparator::Pack(
          1, test::KVPackPointComparator::kFixed, uint64_t(i) << 32, true,
          false, alias ? "ab" : "Ab", true);
    };
    for (unsigned i = 0; i < 1000; ++i) {
      ASSERT_OK(Put(1, key(i), std::to_string(i)));
      ASSERT_OK(Put(2, key(i), "other"));
    }
    ASSERT_OK(Flush(1));
    ASSERT_OK(Flush(2));
    options.enable_index_cf_acceleration = true;
    NativePointSyncGuard guard;
    std::atomic<unsigned> hits{0};
    std::atomic<unsigned> directory_builds{0};
    SyncPoint::GetInstance()->SetCallBack(
        "IndexBlockIter::Seek:ComparatorPointIndex", [&](void*) { ++hits; });
    SyncPoint::GetInstance()->SetCallBack(
        "Block::BuildComparatorPointIndex", [&](void*) { ++directory_builds; });
    SyncPoint::GetInstance()->EnableProcessing();
    ReopenWithColumnFamilies({"default", "index", "other"}, options);
    if (!cached) {
      std::unique_ptr<Iterator> range(
          db_->NewIterator(ReadOptions(), handles_[1]));
      unsigned range_count = 0;
      for (range->SeekToFirst(); range->Valid(); range->Next()) ++range_count;
      ASSERT_OK(range->status());
      ASSERT_EQ(1000U, range_count);
      ASSERT_EQ(0U, directory_builds.load());
      range.reset();
      ASSERT_EQ("500", Get(1, key(500)));
      ASSERT_GT(directory_builds.load(), 0U);
    }
    for (unsigned i = 0; i < 1000; ++i) {
      ASSERT_EQ(std::to_string(i), Get(1, key(i)));
    }
    // Shared cached metadata can retain index blocks loaded before acceleration
    // was enabled. Their native lookup remains valid; only reader-owned indexes
    // are necessarily rebuilt with the point accelerator on reopen.
    if (!cached) {
      ASSERT_GT(hits.load(), 900U);
    }
    for (unsigned i = 0; i < 1000; i += 7) {
      ASSERT_EQ(std::to_string(i), Get(1, key(i, true)));
    }
    const auto before_other = hits.load();
    ASSERT_EQ("other", Get(2, key(3)));
    ASSERT_EQ(before_other, hits.load());
    const Snapshot* snapshot = db_->GetSnapshot();
    auto release = MakeScopeGuard([&] { db_->ReleaseSnapshot(snapshot); });
    ASSERT_OK(Put(1, key(3), "updated"));
    ASSERT_OK(Delete(1, key(4)));
    ASSERT_OK(Flush(1));
    ASSERT_EQ("updated", Get(1, key(3)));
    ASSERT_EQ("NOT_FOUND", Get(1, key(4)));
    ASSERT_EQ("3", Get(1, key(3), snapshot));
    ASSERT_EQ("4", Get(1, key(4), snapshot));
    ASSERT_EQ("NOT_FOUND", Get(1, key(10000)));
    ReadOptions no_io;
    no_io.read_tier = kBlockCacheTier;
    std::string value;
    Status s = db_->Get(no_io, handles_[1], key(500), &value);
    ASSERT_TRUE(s.ok() || s.IsIncomplete());
    const auto before_range = hits.load();
    std::unique_ptr<Iterator> iter(
        db_->NewIterator(ReadOptions(), handles_[1]));
    unsigned count = 0;
    for (iter->Seek(key(999)); iter->Valid(); iter->Next()) ++count;
    ASSERT_OK(iter->status());
    ASSERT_EQ(999U, count);
    ASSERT_EQ(before_range, hits.load());
    iter.reset();
    db_->ReleaseSnapshot(snapshot);
    release.Dismiss();
    std::atomic<bool> stop{false}, started{false};
    std::atomic<unsigned> errors{0};
    std::thread concurrent_reader([&] {
      do {
        for (unsigned i = 0; i < 1000; i += 113) {
          std::string actual;
          Status st = db_->Get(ReadOptions(), handles_[1], key(i), &actual);
          if (!st.ok() || actual != std::to_string(i)) ++errors;
        }
        started = true;
      } while (!stop);
    });
    while (!started) std::this_thread::yield();
    Status compact =
        db_->CompactRange(CompactRangeOptions(), handles_[1], nullptr, nullptr);
    stop = true;
    concurrent_reader.join();
    ASSERT_OK(compact);
    ASSERT_EQ(0U, errors.load());
    ASSERT_EQ("updated", Get(1, key(3)));
    ASSERT_EQ("NOT_FOUND", Get(1, key(4)));
    ReopenWithColumnFamilies({"default", "index", "other"}, options);
    const auto before_reopen = hits.load();
    ASSERT_EQ("500", Get(1, key(500)));
    ASSERT_GT(hits.load(), before_reopen);
    ASSERT_EQ("500", Get(1, key(500, true)));
    options.enable_index_cf_acceleration = false;
    ReopenWithColumnFamilies({"default", "index", "other"}, options);
    const auto before_disabled = hits.load();
    ASSERT_EQ("500", Get(1, key(500)));
    ASSERT_EQ(before_disabled, hits.load());
    Close();
  }
}

TEST_F(DBBasicTest, OpenWhenOpen) {
  Options options = CurrentOptions();
  options.env = env_;
  DB* db2 = nullptr;
  Status s = DB::Open(options, dbname_, &db2);
  ASSERT_NOK(s) << [db2]() {
    delete db2;
    return "db2 open: ok";
  }();
  ASSERT_EQ(Status::Code::kIOError, s.code());
  ASSERT_EQ(Status::SubCode::kNone, s.subcode());
  ASSERT_TRUE(strstr(s.getState(), "lock ") != nullptr);

  delete db2;
}

TEST_F(DBBasicTest, EnableDirectIOWithZeroBuf) {
  if (!IsDirectIOSupported()) {
    ROCKSDB_GTEST_BYPASS("Direct IO not supported");
    return;
  }
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.use_direct_io_for_flush_and_compaction = true;
  options.writable_file_max_buffer_size = 0;
  ASSERT_TRUE(TryReopen(options).IsInvalidArgument());

  options.writable_file_max_buffer_size = 1024;
  Reopen(options);
  const std::unordered_map<std::string, std::string> new_db_opts = {
      {"writable_file_max_buffer_size", "0"}};
  ASSERT_TRUE(db_->SetDBOptions(new_db_opts).IsInvalidArgument());
}

TEST_F(DBBasicTest, UniqueSession) {
  Options options = CurrentOptions();
  std::string sid1, sid2, sid3, sid4;

  ASSERT_OK(db_->GetDbSessionId(sid1));
  Reopen(options);
  ASSERT_OK(db_->GetDbSessionId(sid2));
  ASSERT_OK(Put("foo", "v1"));
  ASSERT_OK(db_->GetDbSessionId(sid4));
  Reopen(options);
  ASSERT_OK(db_->GetDbSessionId(sid3));

  ASSERT_NE(sid1, sid2);
  ASSERT_NE(sid1, sid3);
  ASSERT_NE(sid2, sid3);

  ASSERT_EQ(sid2, sid4);

  // Expected compact format for session ids (see notes in implementation)
  TestRegex expected("[0-9A-Z]{20}");
  EXPECT_MATCHES_REGEX(sid1, expected);
  EXPECT_MATCHES_REGEX(sid2, expected);
  EXPECT_MATCHES_REGEX(sid3, expected);

  Close();
  ASSERT_OK(ReadOnlyReopen(options));
  ASSERT_OK(db_->GetDbSessionId(sid1));
  // Test uniqueness between readonly open (sid1) and regular open (sid3)
  ASSERT_NE(sid1, sid3);
  Close();
  ASSERT_OK(ReadOnlyReopen(options));
  ASSERT_OK(db_->GetDbSessionId(sid2));
  ASSERT_EQ("v1", Get("foo"));
  ASSERT_OK(db_->GetDbSessionId(sid3));

  ASSERT_NE(sid1, sid2);

  ASSERT_EQ(sid2, sid3);

  CreateAndReopenWithCF({"goku"}, options);
  ASSERT_OK(db_->GetDbSessionId(sid1));
  ASSERT_OK(Put("bar", "e1"));
  ASSERT_OK(db_->GetDbSessionId(sid2));
  ASSERT_EQ("e1", Get("bar"));
  ASSERT_OK(db_->GetDbSessionId(sid3));
  ReopenWithColumnFamilies({"default", "goku"}, options);
  ASSERT_OK(db_->GetDbSessionId(sid4));

  ASSERT_EQ(sid1, sid2);
  ASSERT_EQ(sid2, sid3);

  ASSERT_NE(sid1, sid4);
}

TEST_F(DBBasicTest, ReadOnlyDB) {
  ASSERT_OK(Put("foo", "v1"));
  ASSERT_OK(Put("bar", "v2"));
  ASSERT_OK(Put("foo", "v3"));
  Close();

  auto verify_one_iter = [&](Iterator* iter) {
    int count = 0;
    for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
      ASSERT_OK(iter->status());
      ++count;
    }
    // Always expect two keys: "foo" and "bar"
    ASSERT_EQ(count, 2);
  };

  auto verify_all_iters = [&]() {
    Iterator* iter = db_->NewIterator(ReadOptions());
    verify_one_iter(iter);
    delete iter;

    std::vector<Iterator*> iters;
    ASSERT_OK(db_->NewIterators(ReadOptions(),
                                {dbfull()->DefaultColumnFamily()}, &iters));
    ASSERT_EQ(static_cast<uint64_t>(1), iters.size());
    verify_one_iter(iters[0]);
    delete iters[0];
  };

  auto options = CurrentOptions();
  assert(options.env == env_);
  ASSERT_OK(ReadOnlyReopen(options));
  ASSERT_EQ("v3", Get("foo"));
  ASSERT_EQ("v2", Get("bar"));
  verify_all_iters();
  Close();

  // Reopen and flush memtable.
  Reopen(options);
  ASSERT_OK(Flush());
  Close();
  // Now check keys in read only mode.
  ASSERT_OK(ReadOnlyReopen(options));
  ASSERT_EQ("v3", Get("foo"));
  ASSERT_EQ("v2", Get("bar"));
  verify_all_iters();
  ASSERT_TRUE(db_->SyncWAL().IsNotSupported());
}

// TODO akanksha: Update the test to check that combination
// does not actually write to FS (use open read-only with
// CompositeEnvWrapper+ReadOnlyFileSystem).
TEST_F(DBBasicTest, DISABLED_ReadOnlyDBWithWriteDBIdToManifestSet) {
  ASSERT_OK(Put("foo", "v1"));
  ASSERT_OK(Put("bar", "v2"));
  ASSERT_OK(Put("foo", "v3"));
  Close();

  auto options = CurrentOptions();
  options.write_dbid_to_manifest = true;
  assert(options.env == env_);
  ASSERT_OK(ReadOnlyReopen(options));
  std::string db_id1;
  ASSERT_OK(db_->GetDbIdentity(db_id1));
  ASSERT_EQ("v3", Get("foo"));
  ASSERT_EQ("v2", Get("bar"));
  Iterator* iter = db_->NewIterator(ReadOptions());
  int count = 0;
  for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
    ASSERT_OK(iter->status());
    ++count;
  }
  ASSERT_EQ(count, 2);
  delete iter;
  Close();

  // Reopen and flush memtable.
  Reopen(options);
  ASSERT_OK(Flush());
  Close();
  // Now check keys in read only mode.
  ASSERT_OK(ReadOnlyReopen(options));
  ASSERT_EQ("v3", Get("foo"));
  ASSERT_EQ("v2", Get("bar"));
  ASSERT_TRUE(db_->SyncWAL().IsNotSupported());
  std::string db_id2;
  ASSERT_OK(db_->GetDbIdentity(db_id2));
  ASSERT_EQ(db_id1, db_id2);
}

TEST_F(DBBasicTest, CompactedDB) {
  const uint64_t kFileSize = 1 << 20;
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  options.write_buffer_size = kFileSize;
  options.target_file_size_base = kFileSize;
  options.max_bytes_for_level_base = 1 << 30;
  options.compression = kNoCompression;
  Reopen(options);
  // 1 L0 file, use CompactedDB if max_open_files = -1
  ASSERT_OK(Put("aaa", DummyString(kFileSize / 2, '1')));
  ASSERT_OK(Flush());
  Close();
  ASSERT_OK(ReadOnlyReopen(options));
  Status s = Put("new", "value");
  ASSERT_EQ(s.ToString(),
            "Not implemented: Not supported operation in read only mode.");
  ASSERT_EQ(DummyString(kFileSize / 2, '1'), Get("aaa"));
  Close();
  options.max_open_files = -1;
  ASSERT_OK(ReadOnlyReopen(options));
  s = Put("new", "value");
  ASSERT_EQ(s.ToString(),
            "Not implemented: Not supported in compacted db mode.");
  ASSERT_EQ(DummyString(kFileSize / 2, '1'), Get("aaa"));
  Close();
  Reopen(options);
  // Add more L0 files
  ASSERT_OK(Put("bbb", DummyString(kFileSize / 2, '2')));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("aaa", DummyString(kFileSize / 2, 'a')));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("bbb", DummyString(kFileSize / 2, 'b')));
  ASSERT_OK(Put("eee", DummyString(kFileSize / 2, 'e')));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("something_not_flushed", "x"));
  Close();

  ASSERT_OK(ReadOnlyReopen(options));
  // Fallback to read-only DB
  s = Put("new", "value");
  ASSERT_EQ(s.ToString(),
            "Not implemented: Not supported operation in read only mode.");

  // TODO: validate that other write ops return NotImplemented
  // (DBImplReadOnly is missing some overrides)

  // Ensure no deadlock on flush triggered by another API function
  // (Old deadlock bug depends on something_not_flushed above.)
  std::vector<std::string> files;
  uint64_t manifest_file_size;
  ASSERT_OK(db_->GetLiveFiles(files, &manifest_file_size, /*flush*/ true));
  LiveFilesStorageInfoOptions lfsi_opts;
  lfsi_opts.wal_size_for_flush = 0;  // always
  std::vector<LiveFileStorageInfo> files2;
  ASSERT_OK(db_->GetLiveFilesStorageInfo(lfsi_opts, &files2));

  Close();

  // Full compaction
  Reopen(options);
  // Add more keys
  ASSERT_OK(Put("fff", DummyString(kFileSize / 2, 'f')));
  ASSERT_OK(Put("hhh", DummyString(kFileSize / 2, 'h')));
  ASSERT_OK(Put("iii", DummyString(kFileSize / 2, 'i')));
  ASSERT_OK(Put("jjj", DummyString(kFileSize / 2, 'j')));
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_EQ(3, NumTableFilesAtLevel(1));
  Close();

  // CompactedDB
  ASSERT_OK(ReadOnlyReopen(options));
  s = Put("new", "value");
  ASSERT_EQ(s.ToString(),
            "Not implemented: Not supported in compacted db mode.");
  ASSERT_EQ("NOT_FOUND", Get("abc"));
  ASSERT_EQ(DummyString(kFileSize / 2, 'a'), Get("aaa"));
  ASSERT_EQ(DummyString(kFileSize / 2, 'b'), Get("bbb"));
  ASSERT_EQ("NOT_FOUND", Get("ccc"));
  ASSERT_EQ(DummyString(kFileSize / 2, 'e'), Get("eee"));
  ASSERT_EQ(DummyString(kFileSize / 2, 'f'), Get("fff"));
  ASSERT_EQ("NOT_FOUND", Get("ggg"));
  ASSERT_EQ(DummyString(kFileSize / 2, 'h'), Get("hhh"));
  ASSERT_EQ(DummyString(kFileSize / 2, 'i'), Get("iii"));
  ASSERT_EQ(DummyString(kFileSize / 2, 'j'), Get("jjj"));
  ASSERT_EQ("NOT_FOUND", Get("kkk"));

  // TODO: validate that other write ops return NotImplemented
  // (CompactedDB is missing some overrides)

  // Ensure no deadlock on flush triggered by another API function
  ASSERT_OK(db_->GetLiveFiles(files, &manifest_file_size, /*flush*/ true));
  ASSERT_OK(db_->GetLiveFilesStorageInfo(lfsi_opts, &files2));

  // MultiGet
  std::vector<std::string> values;
  std::vector<Status> status_list = dbfull()->MultiGet(
      ReadOptions(),
      std::vector<Slice>({Slice("aaa"), Slice("ccc"), Slice("eee"),
                          Slice("ggg"), Slice("iii"), Slice("kkk")}),
      &values);
  ASSERT_EQ(status_list.size(), static_cast<uint64_t>(6));
  ASSERT_EQ(values.size(), static_cast<uint64_t>(6));
  ASSERT_OK(status_list[0]);
  ASSERT_EQ(DummyString(kFileSize / 2, 'a'), values[0]);
  ASSERT_TRUE(status_list[1].IsNotFound());
  ASSERT_OK(status_list[2]);
  ASSERT_EQ(DummyString(kFileSize / 2, 'e'), values[2]);
  ASSERT_TRUE(status_list[3].IsNotFound());
  ASSERT_OK(status_list[4]);
  ASSERT_EQ(DummyString(kFileSize / 2, 'i'), values[4]);
  ASSERT_TRUE(status_list[5].IsNotFound());

  Reopen(options);
  // Add a key
  ASSERT_OK(Put("fff", DummyString(kFileSize / 2, 'f')));
  Close();
  ASSERT_OK(ReadOnlyReopen(options));
  s = Put("new", "value");
  ASSERT_EQ(s.ToString(),
            "Not implemented: Not supported operation in read only mode.");
}

TEST_F(DBBasicTest, LevelLimitReopen) {
  Options options = CurrentOptions();
  CreateAndReopenWithCF({"pikachu"}, options);

  const std::string value(1024 * 1024, ' ');
  int i = 0;
  while (NumTableFilesAtLevel(2, 1) == 0) {
    ASSERT_OK(Put(1, Key(i++), value));
    ASSERT_OK(dbfull()->TEST_WaitForFlushMemTable());
    ASSERT_OK(dbfull()->TEST_WaitForCompact());
  }

  options.num_levels = 1;
  options.max_bytes_for_level_multiplier_additional.resize(1, 1);
  Status s = TryReopenWithColumnFamilies({"default", "pikachu"}, options);
  ASSERT_EQ(s.IsInvalidArgument(), true);
  ASSERT_EQ(s.ToString(),
            "Invalid argument: db has more levels than options.num_levels");

  options.num_levels = 10;
  options.max_bytes_for_level_multiplier_additional.resize(10, 1);
  ASSERT_OK(TryReopenWithColumnFamilies({"default", "pikachu"}, options));
}

TEST_F(DBBasicTest, PutDeleteGet) {
  do {
    CreateAndReopenWithCF({"pikachu"}, CurrentOptions());
    ASSERT_OK(Put(1, "foo", "v1"));
    ASSERT_EQ("v1", Get(1, "foo"));
    ASSERT_OK(Put(1, "foo", "v2"));
    ASSERT_EQ("v2", Get(1, "foo"));
    ASSERT_OK(Delete(1, "foo"));
    ASSERT_EQ("NOT_FOUND", Get(1, "foo"));
  } while (ChangeOptions());
}

TEST_F(DBBasicTest, PutSingleDeleteGet) {
  do {
    CreateAndReopenWithCF({"pikachu"}, CurrentOptions());
    ASSERT_OK(Put(1, "foo", "v1"));
    ASSERT_EQ("v1", Get(1, "foo"));
    ASSERT_OK(Put(1, "foo2", "v2"));
    ASSERT_EQ("v2", Get(1, "foo2"));
    ASSERT_OK(SingleDelete(1, "foo"));
    ASSERT_EQ("NOT_FOUND", Get(1, "foo"));
    // Ski FIFO and universal compaction because they do not apply to the test
    // case. Skip MergePut because single delete does not get removed when it
    // encounters a merge.
  } while (ChangeOptions(kSkipFIFOCompaction | kSkipUniversalCompaction |
                         kSkipMergePut));
}

TEST_F(DBBasicTest, EmptyFlush) {
  // It is possible to produce empty flushes when using single deletes. Tests
  // whether empty flushes cause issues.
  do {
    Random rnd(301);

    Options options = CurrentOptions();
    options.disable_auto_compactions = true;
    CreateAndReopenWithCF({"pikachu"}, options);

    ASSERT_OK(Put(1, "a", Slice()));
    ASSERT_OK(SingleDelete(1, "a"));
    ASSERT_OK(Flush(1));

    ASSERT_EQ("[ ]", AllEntriesFor("a", 1));
    // Skip FIFO and  universal compaction as they do not apply to the test
    // case. Skip MergePut because merges cannot be combined with single
    // deletions.
  } while (ChangeOptions(kSkipFIFOCompaction | kSkipUniversalCompaction |
                         kSkipMergePut));
}

TEST_F(DBBasicTest, GetFromVersions) {
  do {
    CreateAndReopenWithCF({"pikachu"}, CurrentOptions());
    ASSERT_OK(Put(1, "foo", "v1"));
    ASSERT_OK(Flush(1));
    ASSERT_EQ("v1", Get(1, "foo"));
    ASSERT_EQ("NOT_FOUND", Get(0, "foo"));
  } while (ChangeOptions());
}

TEST_F(DBBasicTest, GetSnapshot) {
  anon::OptionsOverride options_override;
  options_override.skip_policy = kSkipNoSnapshot;
  do {
    CreateAndReopenWithCF({"pikachu"}, CurrentOptions(options_override));
    // Try with both a short key and a long key
    for (int i = 0; i < 2; i++) {
      std::string key = (i == 0) ? std::string("foo") : std::string(200, 'x');
      ASSERT_OK(Put(1, key, "v1"));
      const Snapshot* s1 = db_->GetSnapshot();
      ASSERT_OK(Put(1, key, "v2"));
      ASSERT_EQ("v2", Get(1, key));
      ASSERT_EQ("v1", Get(1, key, s1));
      ASSERT_OK(Flush(1));
      ASSERT_EQ("v2", Get(1, key));
      ASSERT_EQ("v1", Get(1, key, s1));
      db_->ReleaseSnapshot(s1);
    }
  } while (ChangeOptions());
}

TEST_F(DBBasicTest, CheckLock) {
  do {
    DB* localdb = nullptr;
    Options options = CurrentOptions();
    ASSERT_OK(TryReopen(options));

    // second open should fail
    Status s = DB::Open(options, dbname_, &localdb);
    ASSERT_NOK(s) << [localdb]() {
      delete localdb;
      return "localdb open: ok";
    }();
#ifdef OS_LINUX
    ASSERT_TRUE(s.ToString().find("lock ") != std::string::npos);
#endif  // OS_LINUX
  } while (ChangeCompactOptions());
}

TEST_F(DBBasicTest, FlushMultipleMemtable) {
  do {
    Options options = CurrentOptions();
    WriteOptions writeOpt = WriteOptions();
    writeOpt.disableWAL = true;
    options.max_write_buffer_number = 4;
    options.min_write_buffer_number_to_merge = 3;
    options.max_write_buffer_size_to_maintain = -1;
    CreateAndReopenWithCF({"pikachu"}, options);
    ASSERT_OK(dbfull()->Put(writeOpt, handles_[1], "foo", "v1"));
    ASSERT_OK(Flush(1));
    ASSERT_OK(dbfull()->Put(writeOpt, handles_[1], "bar", "v1"));

    ASSERT_EQ("v1", Get(1, "foo"));
    ASSERT_EQ("v1", Get(1, "bar"));
    ASSERT_OK(Flush(1));
  } while (ChangeCompactOptions());
}

TEST_F(DBBasicTest, FlushEmptyColumnFamily) {
  // Block flush thread and disable compaction thread
  env_->SetBackgroundThreads(1, Env::HIGH);
  env_->SetBackgroundThreads(1, Env::LOW);
  test::SleepingBackgroundTask sleeping_task_low;
  env_->Schedule(&test::SleepingBackgroundTask::DoSleepTask, &sleeping_task_low,
                 Env::Priority::LOW);
  test::SleepingBackgroundTask sleeping_task_high;
  env_->Schedule(&test::SleepingBackgroundTask::DoSleepTask,
                 &sleeping_task_high, Env::Priority::HIGH);

  Options options = CurrentOptions();
  // disable compaction
  options.disable_auto_compactions = true;
  WriteOptions writeOpt = WriteOptions();
  writeOpt.disableWAL = true;
  options.max_write_buffer_number = 2;
  options.min_write_buffer_number_to_merge = 1;
  options.max_write_buffer_size_to_maintain =
      static_cast<int64_t>(options.write_buffer_size);
  CreateAndReopenWithCF({"pikachu"}, options);

  // Compaction can still go through even if no thread can flush the
  // mem table.
  ASSERT_OK(Flush(0));
  ASSERT_OK(Flush(1));

  // Insert can go through
  ASSERT_OK(dbfull()->Put(writeOpt, handles_[0], "foo", "v1"));
  ASSERT_OK(dbfull()->Put(writeOpt, handles_[1], "bar", "v1"));

  ASSERT_EQ("v1", Get(0, "foo"));
  ASSERT_EQ("v1", Get(1, "bar"));

  sleeping_task_high.WakeUp();
  sleeping_task_high.WaitUntilDone();

  // Flush can still go through.
  ASSERT_OK(Flush(0));
  ASSERT_OK(Flush(1));

  sleeping_task_low.WakeUp();
  sleeping_task_low.WaitUntilDone();
}

TEST_F(DBBasicTest, Flush) {
  do {
    CreateAndReopenWithCF({"pikachu"}, CurrentOptions());
    WriteOptions writeOpt = WriteOptions();
    writeOpt.disableWAL = true;
    SetPerfLevel(kEnableTime);
    ASSERT_OK(dbfull()->Put(writeOpt, handles_[1], "foo", "v1"));
    // this will now also flush the last 2 writes
    ASSERT_OK(Flush(1));
    ASSERT_OK(dbfull()->Put(writeOpt, handles_[1], "bar", "v1"));

    get_perf_context()->Reset();
    Get(1, "foo");
    ASSERT_TRUE((int)get_perf_context()->get_from_output_files_time > 0);
    ASSERT_EQ(2, (int)get_perf_context()->get_read_bytes);

    ReopenWithColumnFamilies({"default", "pikachu"}, CurrentOptions());
    ASSERT_EQ("v1", Get(1, "foo"));
    ASSERT_EQ("v1", Get(1, "bar"));

    writeOpt.disableWAL = true;
    ASSERT_OK(dbfull()->Put(writeOpt, handles_[1], "bar", "v2"));
    ASSERT_OK(dbfull()->Put(writeOpt, handles_[1], "foo", "v2"));
    ASSERT_OK(Flush(1));

    ReopenWithColumnFamilies({"default", "pikachu"}, CurrentOptions());
    ASSERT_EQ("v2", Get(1, "bar"));
    get_perf_context()->Reset();
    ASSERT_EQ("v2", Get(1, "foo"));
    ASSERT_TRUE((int)get_perf_context()->get_from_output_files_time > 0);

    writeOpt.disableWAL = false;
    ASSERT_OK(dbfull()->Put(writeOpt, handles_[1], "bar", "v3"));
    ASSERT_OK(dbfull()->Put(writeOpt, handles_[1], "foo", "v3"));
    ASSERT_OK(Flush(1));

    ReopenWithColumnFamilies({"default", "pikachu"}, CurrentOptions());
    // 'foo' should be there because its put
    // has WAL enabled.
    ASSERT_EQ("v3", Get(1, "foo"));
    ASSERT_EQ("v3", Get(1, "bar"));

    SetPerfLevel(kDisable);
  } while (ChangeCompactOptions());
}

TEST_F(DBBasicTest, ManifestRollOver) {
  do {
    Options options;
    options.max_manifest_file_size = 10;  // 10 bytes
    options = CurrentOptions(options);
    CreateAndReopenWithCF({"pikachu"}, options);
    {
      ASSERT_OK(Put(1, "manifest_key1", std::string(1000, '1')));
      ASSERT_OK(Put(1, "manifest_key2", std::string(1000, '2')));
      ASSERT_OK(Put(1, "manifest_key3", std::string(1000, '3')));
      uint64_t manifest_before_flush = dbfull()->TEST_Current_Manifest_FileNo();
      ASSERT_OK(Flush(1));  // This should trigger LogAndApply.
      uint64_t manifest_after_flush = dbfull()->TEST_Current_Manifest_FileNo();
      ASSERT_GT(manifest_after_flush, manifest_before_flush);
      ReopenWithColumnFamilies({"default", "pikachu"}, options);
      ASSERT_GT(dbfull()->TEST_Current_Manifest_FileNo(), manifest_after_flush);
      // check if a new manifest file got inserted or not.
      ASSERT_EQ(std::string(1000, '1'), Get(1, "manifest_key1"));
      ASSERT_EQ(std::string(1000, '2'), Get(1, "manifest_key2"));
      ASSERT_EQ(std::string(1000, '3'), Get(1, "manifest_key3"));
    }
  } while (ChangeCompactOptions());
}

TEST_F(DBBasicTest, IdentityAcrossRestarts) {
  constexpr size_t kMinIdSize = 10;
  do {
    for (bool with_manifest : {false, true}) {
      std::string idfilename = IdentityFileName(dbname_);
      std::string id1, tmp;
      ASSERT_OK(db_->GetDbIdentity(id1));
      ASSERT_GE(id1.size(), kMinIdSize);

      Options options = CurrentOptions();
      options.write_dbid_to_manifest = with_manifest;
      Reopen(options);
      std::string id2;
      ASSERT_OK(db_->GetDbIdentity(id2));
      // id2 should match id1 because identity was not regenerated
      ASSERT_EQ(id1, id2);
      ASSERT_OK(ReadFileToString(env_, idfilename, &tmp));
      ASSERT_EQ(tmp, id2);

      // Recover from deleted/missing IDENTITY
      ASSERT_OK(env_->DeleteFile(idfilename));
      Reopen(options);
      std::string id3;
      ASSERT_OK(db_->GetDbIdentity(id3));
      if (with_manifest) {
        // id3 should match id1 because identity was restored from manifest
        ASSERT_EQ(id1, id3);
      } else {
        // id3 should NOT match id1 because identity was regenerated
        ASSERT_NE(id1, id3);
        ASSERT_GE(id3.size(), kMinIdSize);
      }
      ASSERT_OK(ReadFileToString(env_, idfilename, &tmp));
      ASSERT_EQ(tmp, id3);

      // Recover from truncated IDENTITY
      {
        std::unique_ptr<WritableFile> w;
        ASSERT_OK(env_->NewWritableFile(idfilename, &w, EnvOptions()));
        ASSERT_OK(w->Close());
      }
      Reopen(options);
      std::string id4;
      ASSERT_OK(db_->GetDbIdentity(id4));
      if (with_manifest) {
        // id4 should match id1 because identity was restored from manifest
        ASSERT_EQ(id1, id4);
      } else {
        // id4 should NOT match id1 because identity was regenerated
        ASSERT_NE(id1, id4);
        ASSERT_GE(id4.size(), kMinIdSize);
      }
      ASSERT_OK(ReadFileToString(env_, idfilename, &tmp));
      ASSERT_EQ(tmp, id4);

      // Recover from overwritten IDENTITY
      std::string silly_id = "asdf123456789";
      {
        std::unique_ptr<WritableFile> w;
        ASSERT_OK(env_->NewWritableFile(idfilename, &w, EnvOptions()));
        ASSERT_OK(w->Append(silly_id));
        ASSERT_OK(w->Close());
      }
      Reopen(options);
      std::string id5;
      ASSERT_OK(db_->GetDbIdentity(id5));
      if (with_manifest) {
        // id4 should match id1 because identity was restored from manifest
        ASSERT_EQ(id1, id5);
      } else {
        ASSERT_EQ(id5, silly_id);
      }
      ASSERT_OK(ReadFileToString(env_, idfilename, &tmp));
      ASSERT_EQ(tmp, id5);
    }
  } while (ChangeCompactOptions());
}

TEST_F(DBBasicTest, LockFileRecovery) {
  Options options = CurrentOptions();
  // Regardless of best_efforts_recovery
  for (bool ber : {false, true}) {
    options.best_efforts_recovery = ber;
    DestroyAndReopen(options);
    std::string id1, id2;
    ASSERT_OK(db_->GetDbIdentity(id1));
    Close();

    // Should be OK to re-open DB after lock file deleted
    std::string lockfilename = LockFileName(dbname_);
    ASSERT_OK(env_->DeleteFile(lockfilename));
    Reopen(options);

    // Should be same DB as before
    ASSERT_OK(db_->GetDbIdentity(id2));
    ASSERT_EQ(id1, id2);
  }
}

TEST_F(DBBasicTest, Snapshot) {
  env_->SetMockSleep();
  anon::OptionsOverride options_override;
  options_override.skip_policy = kSkipNoSnapshot;
  do {
    CreateAndReopenWithCF({"pikachu"}, CurrentOptions(options_override));
    ASSERT_OK(Put(0, "foo", "0v1"));
    ASSERT_OK(Put(1, "foo", "1v1"));

    const Snapshot* s1 = db_->GetSnapshot();
    ASSERT_EQ(1U, GetNumSnapshots());
    uint64_t time_snap1 = GetTimeOldestSnapshots();
    ASSERT_GT(time_snap1, 0U);
    ASSERT_EQ(GetSequenceOldestSnapshots(), s1->GetSequenceNumber());
    ASSERT_OK(Put(0, "foo", "0v2"));
    ASSERT_OK(Put(1, "foo", "1v2"));

    env_->MockSleepForSeconds(1);

    const Snapshot* s2 = db_->GetSnapshot();
    ASSERT_EQ(2U, GetNumSnapshots());
    ASSERT_EQ(time_snap1, GetTimeOldestSnapshots());
    ASSERT_EQ(GetSequenceOldestSnapshots(), s1->GetSequenceNumber());
    ASSERT_OK(Put(0, "foo", "0v3"));
    ASSERT_OK(Put(1, "foo", "1v3"));

    {
      ManagedSnapshot s3(db_);
      ASSERT_EQ(3U, GetNumSnapshots());
      ASSERT_EQ(time_snap1, GetTimeOldestSnapshots());
      ASSERT_EQ(GetSequenceOldestSnapshots(), s1->GetSequenceNumber());

      ASSERT_OK(Put(0, "foo", "0v4"));
      ASSERT_OK(Put(1, "foo", "1v4"));
      ASSERT_EQ("0v1", Get(0, "foo", s1));
      ASSERT_EQ("1v1", Get(1, "foo", s1));
      ASSERT_EQ("0v2", Get(0, "foo", s2));
      ASSERT_EQ("1v2", Get(1, "foo", s2));
      ASSERT_EQ("0v3", Get(0, "foo", s3.snapshot()));
      ASSERT_EQ("1v3", Get(1, "foo", s3.snapshot()));
      ASSERT_EQ("0v4", Get(0, "foo"));
      ASSERT_EQ("1v4", Get(1, "foo"));
    }

    ASSERT_EQ(2U, GetNumSnapshots());
    ASSERT_EQ(time_snap1, GetTimeOldestSnapshots());
    ASSERT_EQ(GetSequenceOldestSnapshots(), s1->GetSequenceNumber());
    ASSERT_EQ("0v1", Get(0, "foo", s1));
    ASSERT_EQ("1v1", Get(1, "foo", s1));
    ASSERT_EQ("0v2", Get(0, "foo", s2));
    ASSERT_EQ("1v2", Get(1, "foo", s2));
    ASSERT_EQ("0v4", Get(0, "foo"));
    ASSERT_EQ("1v4", Get(1, "foo"));

    db_->ReleaseSnapshot(s1);
    ASSERT_EQ("0v2", Get(0, "foo", s2));
    ASSERT_EQ("1v2", Get(1, "foo", s2));
    ASSERT_EQ("0v4", Get(0, "foo"));
    ASSERT_EQ("1v4", Get(1, "foo"));
    ASSERT_EQ(1U, GetNumSnapshots());
    ASSERT_LT(time_snap1, GetTimeOldestSnapshots());
    ASSERT_EQ(GetSequenceOldestSnapshots(), s2->GetSequenceNumber());

    db_->ReleaseSnapshot(s2);
    ASSERT_EQ(0U, GetNumSnapshots());
    ASSERT_EQ(GetSequenceOldestSnapshots(), 0);
    ASSERT_EQ("0v4", Get(0, "foo"));
    ASSERT_EQ("1v4", Get(1, "foo"));
  } while (ChangeOptions());
}


class DBBasicMultiConfigs : public DBBasicTest,
                            public ::testing::WithParamInterface<int> {
 public:
  DBBasicMultiConfigs() { option_config_ = GetParam(); }

  static std::vector<int> GenerateOptionConfigs() {
    std::vector<int> option_configs;
    for (int option_config = kDefault; option_config < kEnd; ++option_config) {
      if (!ShouldSkipOptions(option_config, kSkipFIFOCompaction)) {
        option_configs.push_back(option_config);
      }
    }
    return option_configs;
  }
};

TEST_P(DBBasicMultiConfigs, CompactBetweenSnapshots) {
  anon::OptionsOverride options_override;
  options_override.skip_policy = kSkipNoSnapshot;
  Options options = CurrentOptions(options_override);
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"pikachu"}, options);
  Random rnd(301);
  FillLevels("a", "z", 1);

  ASSERT_OK(Put(1, "foo", "first"));
  const Snapshot* snapshot1 = db_->GetSnapshot();
  ASSERT_OK(Put(1, "foo", "second"));
  ASSERT_OK(Put(1, "foo", "third"));
  ASSERT_OK(Put(1, "foo", "fourth"));
  const Snapshot* snapshot2 = db_->GetSnapshot();
  ASSERT_OK(Put(1, "foo", "fifth"));
  ASSERT_OK(Put(1, "foo", "sixth"));

  // All entries (including duplicates) exist
  // before any compaction or flush is triggered.
  ASSERT_EQ(AllEntriesFor("foo", 1),
            "[ sixth, fifth, fourth, third, second, first ]");
  ASSERT_EQ("sixth", Get(1, "foo"));
  ASSERT_EQ("fourth", Get(1, "foo", snapshot2));
  ASSERT_EQ("first", Get(1, "foo", snapshot1));

  // After a flush, "second", "third" and "fifth" should
  // be removed
  ASSERT_OK(Flush(1));
  ASSERT_EQ(AllEntriesFor("foo", 1), "[ sixth, fourth, first ]");

  // after we release the snapshot1, only two values left
  db_->ReleaseSnapshot(snapshot1);
  FillLevels("a", "z", 1);
  ASSERT_OK(dbfull()->CompactRange(CompactRangeOptions(), handles_[1], nullptr,
                                   nullptr));

  // We have only one valid snapshot snapshot2. Since snapshot1 is
  // not valid anymore, "first" should be removed by a compaction.
  ASSERT_EQ("sixth", Get(1, "foo"));
  ASSERT_EQ("fourth", Get(1, "foo", snapshot2));
  ASSERT_EQ(AllEntriesFor("foo", 1), "[ sixth, fourth ]");

  // after we release the snapshot2, only one value should be left
  db_->ReleaseSnapshot(snapshot2);
  FillLevels("a", "z", 1);
  ASSERT_OK(dbfull()->CompactRange(CompactRangeOptions(), handles_[1], nullptr,
                                   nullptr));
  ASSERT_EQ("sixth", Get(1, "foo"));
  ASSERT_EQ(AllEntriesFor("foo", 1), "[ sixth ]");
}

INSTANTIATE_TEST_CASE_P(
    DBBasicMultiConfigs, DBBasicMultiConfigs,
    ::testing::ValuesIn(DBBasicMultiConfigs::GenerateOptionConfigs()));

TEST_F(DBBasicTest, DBOpen_Options) {
  Options options = CurrentOptions();
  Close();
  Destroy(options);

  // Does not exist, and create_if_missing == false: error
  DB* db = nullptr;
  options.create_if_missing = false;
  Status s = DB::Open(options, dbname_, &db);
  ASSERT_TRUE(strstr(s.ToString().c_str(), "does not exist") != nullptr);
  ASSERT_TRUE(db == nullptr);

  // Does not exist, and create_if_missing == true: OK
  options.create_if_missing = true;
  s = DB::Open(options, dbname_, &db);
  ASSERT_OK(s);
  ASSERT_TRUE(db != nullptr);

  delete db;
  db = nullptr;

  // Does exist, and error_if_exists == true: error
  options.create_if_missing = false;
  options.error_if_exists = true;
  s = DB::Open(options, dbname_, &db);
  ASSERT_TRUE(strstr(s.ToString().c_str(), "exists") != nullptr);
  ASSERT_TRUE(db == nullptr);

  // Does exist, and error_if_exists == false: OK
  options.create_if_missing = true;
  options.error_if_exists = false;
  s = DB::Open(options, dbname_, &db);
  ASSERT_OK(s);
  ASSERT_TRUE(db != nullptr);

  delete db;
  db = nullptr;
}

TEST_F(DBBasicTest, CompactOnFlush) {
  anon::OptionsOverride options_override;
  options_override.skip_policy = kSkipNoSnapshot;
  do {
    Options options = CurrentOptions(options_override);
    options.disable_auto_compactions = true;
    CreateAndReopenWithCF({"pikachu"}, options);

    ASSERT_OK(Put(1, "foo", "v1"));
    ASSERT_OK(Flush(1));
    ASSERT_EQ(AllEntriesFor("foo", 1), "[ v1 ]");

    // Write two new keys
    ASSERT_OK(Put(1, "a", "begin"));
    ASSERT_OK(Put(1, "z", "end"));
    ASSERT_OK(Flush(1));

    // Case1: Delete followed by a put
    ASSERT_OK(Delete(1, "foo"));
    ASSERT_OK(Put(1, "foo", "v2"));
    ASSERT_EQ(AllEntriesFor("foo", 1), "[ v2, DEL, v1 ]");

    // After the current memtable is flushed, the DEL should
    // have been removed
    ASSERT_OK(Flush(1));
    ASSERT_EQ(AllEntriesFor("foo", 1), "[ v2, v1 ]");

    ASSERT_OK(dbfull()->CompactRange(CompactRangeOptions(), handles_[1],
                                     nullptr, nullptr));
    ASSERT_EQ(AllEntriesFor("foo", 1), "[ v2 ]");

    // Case 2: Delete followed by another delete
    ASSERT_OK(Delete(1, "foo"));
    ASSERT_OK(Delete(1, "foo"));
    ASSERT_EQ(AllEntriesFor("foo", 1), "[ DEL, DEL, v2 ]");
    ASSERT_OK(Flush(1));
    ASSERT_EQ(AllEntriesFor("foo", 1), "[ DEL, v2 ]");
    ASSERT_OK(dbfull()->CompactRange(CompactRangeOptions(), handles_[1],
                                     nullptr, nullptr));
    ASSERT_EQ(AllEntriesFor("foo", 1), "[ ]");

    // Case 3: Put followed by a delete
    ASSERT_OK(Put(1, "foo", "v3"));
    ASSERT_OK(Delete(1, "foo"));
    ASSERT_EQ(AllEntriesFor("foo", 1), "[ DEL, v3 ]");
    ASSERT_OK(Flush(1));
    ASSERT_EQ(AllEntriesFor("foo", 1), "[ DEL ]");
    ASSERT_OK(dbfull()->CompactRange(CompactRangeOptions(), handles_[1],
                                     nullptr, nullptr));
    ASSERT_EQ(AllEntriesFor("foo", 1), "[ ]");

    // Case 4: Put followed by another Put
    ASSERT_OK(Put(1, "foo", "v4"));
    ASSERT_OK(Put(1, "foo", "v5"));
    ASSERT_EQ(AllEntriesFor("foo", 1), "[ v5, v4 ]");
    ASSERT_OK(Flush(1));
    ASSERT_EQ(AllEntriesFor("foo", 1), "[ v5 ]");
    ASSERT_OK(dbfull()->CompactRange(CompactRangeOptions(), handles_[1],
                                     nullptr, nullptr));
    ASSERT_EQ(AllEntriesFor("foo", 1), "[ v5 ]");

    // clear database
    ASSERT_OK(Delete(1, "foo"));
    ASSERT_OK(dbfull()->CompactRange(CompactRangeOptions(), handles_[1],
                                     nullptr, nullptr));
    ASSERT_EQ(AllEntriesFor("foo", 1), "[ ]");

    // Case 5: Put followed by snapshot followed by another Put
    // Both puts should remain.
    ASSERT_OK(Put(1, "foo", "v6"));
    const Snapshot* snapshot = db_->GetSnapshot();
    ASSERT_OK(Put(1, "foo", "v7"));
    ASSERT_OK(Flush(1));
    ASSERT_EQ(AllEntriesFor("foo", 1), "[ v7, v6 ]");
    db_->ReleaseSnapshot(snapshot);

    // clear database
    ASSERT_OK(Delete(1, "foo"));
    ASSERT_OK(dbfull()->CompactRange(CompactRangeOptions(), handles_[1],
                                     nullptr, nullptr));
    ASSERT_EQ(AllEntriesFor("foo", 1), "[ ]");

    // Case 5: snapshot followed by a put followed by another Put
    // Only the last put should remain.
    const Snapshot* snapshot1 = db_->GetSnapshot();
    ASSERT_OK(Put(1, "foo", "v8"));
    ASSERT_OK(Put(1, "foo", "v9"));
    ASSERT_OK(Flush(1));
    ASSERT_EQ(AllEntriesFor("foo", 1), "[ v9 ]");
    db_->ReleaseSnapshot(snapshot1);
  } while (ChangeCompactOptions());
}

TEST_F(DBBasicTest, FlushOneColumnFamily) {
  Options options = CurrentOptions();
  CreateAndReopenWithCF({"pikachu", "ilya", "muromec", "dobrynia", "nikitich",
                         "alyosha", "popovich"},
                        options);

  ASSERT_OK(Put(0, "Default", "Default"));
  ASSERT_OK(Put(1, "pikachu", "pikachu"));
  ASSERT_OK(Put(2, "ilya", "ilya"));
  ASSERT_OK(Put(3, "muromec", "muromec"));
  ASSERT_OK(Put(4, "dobrynia", "dobrynia"));
  ASSERT_OK(Put(5, "nikitich", "nikitich"));
  ASSERT_OK(Put(6, "alyosha", "alyosha"));
  ASSERT_OK(Put(7, "popovich", "popovich"));

  for (int i = 0; i < 8; ++i) {
    ASSERT_OK(Flush(i));
    auto tables = ListTableFiles(env_, dbname_);
    ASSERT_EQ(tables.size(), i + 1U);
  }
}

TEST_F(DBBasicTest, MultiGetSimple) {
  do {
    CreateAndReopenWithCF({"pikachu"}, CurrentOptions());
    SetPerfLevel(kEnableCount);
    ASSERT_OK(Put(1, "k1", "v1"));
    ASSERT_OK(Put(1, "k2", "v2"));
    ASSERT_OK(Put(1, "k3", "v3"));
    ASSERT_OK(Put(1, "k4", "v4"));
    ASSERT_OK(Delete(1, "k4"));
    ASSERT_OK(Put(1, "k5", "v5"));
    ASSERT_OK(Delete(1, "no_key"));

    std::vector<Slice> keys({"k1", "k2", "k3", "k4", "k5", "no_key"});

    std::vector<std::string> values(20, "Temporary data to be overwritten");
    std::vector<ColumnFamilyHandle*> cfs(keys.size(), handles_[1]);

    get_perf_context()->Reset();
    std::vector<Status> s = db_->MultiGet(ReadOptions(), cfs, keys, &values);
    ASSERT_EQ(values.size(), keys.size());
    ASSERT_EQ(values[0], "v1");
    ASSERT_EQ(values[1], "v2");
    ASSERT_EQ(values[2], "v3");
    ASSERT_EQ(values[4], "v5");
    // four kv pairs * two bytes per value
    ASSERT_EQ(8, (int)get_perf_context()->multiget_read_bytes);

    ASSERT_OK(s[0]);
    ASSERT_OK(s[1]);
    ASSERT_OK(s[2]);
    ASSERT_TRUE(s[3].IsNotFound());
    ASSERT_OK(s[4]);
    ASSERT_TRUE(s[5].IsNotFound());
    SetPerfLevel(kDisable);
  } while (ChangeCompactOptions());
}

TEST_F(DBBasicTest, MultiGetEmpty) {
  do {
    CreateAndReopenWithCF({"pikachu"}, CurrentOptions());
    // Empty Key Set
    std::vector<Slice> keys;
    std::vector<std::string> values;
    std::vector<ColumnFamilyHandle*> cfs;
    std::vector<Status> s = db_->MultiGet(ReadOptions(), cfs, keys, &values);
    ASSERT_EQ(s.size(), 0U);

    // Empty Database, Empty Key Set
    Options options = CurrentOptions();
    options.create_if_missing = true;
    DestroyAndReopen(options);
    CreateAndReopenWithCF({"pikachu"}, options);
    s = db_->MultiGet(ReadOptions(), cfs, keys, &values);
    ASSERT_EQ(s.size(), 0U);

    // Empty Database, Search for Keys
    keys.resize(2);
    keys[0] = "a";
    keys[1] = "b";
    cfs.push_back(handles_[0]);
    cfs.push_back(handles_[1]);
    s = db_->MultiGet(ReadOptions(), cfs, keys, &values);
    ASSERT_EQ(static_cast<int>(s.size()), 2);
    ASSERT_TRUE(s[0].IsNotFound() && s[1].IsNotFound());
  } while (ChangeCompactOptions());
}

class DBBlockChecksumTest : public DBBasicTest,
                            public testing::WithParamInterface<uint32_t> {};

INSTANTIATE_TEST_CASE_P(FormatVersions, DBBlockChecksumTest,
                        testing::ValuesIn(test::kFooterFormatVersionsToTest));

TEST_P(DBBlockChecksumTest, BlockChecksumTest) {
  BlockBasedTableOptions table_options;
  table_options.format_version = GetParam();
  Options options = CurrentOptions();
  const int kNumPerFile = 2;

  const auto algs = GetSupportedChecksums();
  const int algs_size = static_cast<int>(algs.size());

  // generate one table with each type of checksum
  for (int i = 0; i < algs_size; ++i) {
    table_options.checksum = algs[i];
    options.table_factory.reset(NewBlockBasedTableFactory(table_options));
    Reopen(options);
    for (int j = 0; j < kNumPerFile; ++j) {
      ASSERT_OK(Put(Key(i * kNumPerFile + j), Key(i * kNumPerFile + j)));
    }
    ASSERT_OK(Flush());
  }

  // with each valid checksum type setting...
  for (int i = 0; i < algs_size; ++i) {
    table_options.checksum = algs[i];
    options.table_factory.reset(NewBlockBasedTableFactory(table_options));
    Reopen(options);
    // verify every type of checksum (should be regardless of that setting)
    for (int j = 0; j < algs_size * kNumPerFile; ++j) {
      ASSERT_EQ(Key(j), Get(Key(j)));
    }
  }

  // Now test invalid checksum type
  table_options.checksum = static_cast<ChecksumType>(123);
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  ASSERT_TRUE(TryReopen(options).IsInvalidArgument());
}

// On Windows you can have either memory mapped file or a file
// with unbuffered access. So this asserts and does not make
// sense to run
#ifndef OS_WIN
TEST_F(DBBasicTest, MmapAndBufferOptions) {
  if (!IsMemoryMappedAccessSupported()) {
    return;
  }
  Options options = CurrentOptions();

  options.use_direct_reads = true;
  options.allow_mmap_reads = true;
  ASSERT_NOK(TryReopen(options));

  // All other combinations are acceptable
  options.use_direct_reads = false;
  ASSERT_OK(TryReopen(options));

  if (IsDirectIOSupported()) {
    options.use_direct_reads = true;
    options.allow_mmap_reads = false;
    ASSERT_OK(TryReopen(options));
  }

  options.use_direct_reads = false;
  ASSERT_OK(TryReopen(options));
}
#endif

class TestEnv : public EnvWrapper {
 public:
  explicit TestEnv(Env* base_env) : EnvWrapper(base_env), close_count(0) {}
  static const char* kClassName() { return "TestEnv"; }
  const char* Name() const override { return kClassName(); }

  class TestLogger : public Logger {
   public:
    using Logger::Logv;
    explicit TestLogger(TestEnv* env_ptr) : Logger() { env = env_ptr; }
    ~TestLogger() override {
      if (!closed_) {
        CloseHelper().PermitUncheckedError();
      }
    }
    void Logv(const char* /*format*/, va_list /*ap*/) override {}

   protected:
    Status CloseImpl() override { return CloseHelper(); }

   private:
    Status CloseHelper() {
      env->CloseCountInc();
      ;
      return Status::IOError();
    }
    TestEnv* env;
  };

  void CloseCountInc() { close_count++; }

  int GetCloseCount() { return close_count; }

  Status NewLogger(const std::string& /*fname*/,
                   std::shared_ptr<Logger>* result) override {
    result->reset(new TestLogger(this));
    return Status::OK();
  }

 private:
  int close_count;
};

TEST_F(DBBasicTest, DBClose) {
  Options options = GetDefaultOptions();
  std::string dbname = test::PerThreadDBPath("db_close_test");
  ASSERT_OK(DestroyDB(dbname, options));

  DB* db = nullptr;
  TestEnv* env = new TestEnv(env_);
  std::unique_ptr<TestEnv> local_env_guard(env);
  options.create_if_missing = true;
  options.env = env;
  Status s = DB::Open(options, dbname, &db);
  ASSERT_OK(s);
  ASSERT_TRUE(db != nullptr);

  s = db->Close();
  ASSERT_EQ(env->GetCloseCount(), 1);
  ASSERT_EQ(s, Status::IOError());

  delete db;
  ASSERT_EQ(env->GetCloseCount(), 1);

  // Do not call DB::Close() and ensure our logger Close() still gets called
  s = DB::Open(options, dbname, &db);
  ASSERT_OK(s);
  ASSERT_TRUE(db != nullptr);
  delete db;
  ASSERT_EQ(env->GetCloseCount(), 2);

  // Provide our own logger and ensure DB::Close() does not close it
  options.info_log.reset(new TestEnv::TestLogger(env));
  options.create_if_missing = false;
  s = DB::Open(options, dbname, &db);
  ASSERT_OK(s);
  ASSERT_TRUE(db != nullptr);

  s = db->Close();
  ASSERT_EQ(s, Status::OK());
  delete db;
  ASSERT_EQ(env->GetCloseCount(), 2);
  options.info_log.reset();
  ASSERT_EQ(env->GetCloseCount(), 3);
}

TEST_F(DBBasicTest, DBCloseAllDirectoryFDs) {
  Options options = GetDefaultOptions();
  std::string dbname = test::PerThreadDBPath("db_close_all_dir_fds_test");
  // Configure a specific WAL directory
  options.wal_dir = dbname + "_wal_dir";
  // Configure 3 different data directories
  options.db_paths.emplace_back(dbname + "_1", 512 * 1024);
  options.db_paths.emplace_back(dbname + "_2", 4 * 1024 * 1024);
  options.db_paths.emplace_back(dbname + "_3", 1024 * 1024 * 1024);

  ASSERT_OK(DestroyDB(dbname, options));

  DB* db = nullptr;
  std::unique_ptr<Env> env = NewCompositeEnv(
      std::make_shared<CountedFileSystem>(FileSystem::Default()));
  options.create_if_missing = true;
  options.env = env.get();
  Status s = DB::Open(options, dbname, &db);
  ASSERT_OK(s);
  ASSERT_TRUE(db != nullptr);

  // Explicitly close the database to ensure the open and close counter for
  // directories are equivalent
  s = db->Close();
  auto* counted_fs =
      options.env->GetFileSystem()->CheckedCast<CountedFileSystem>();
  ASSERT_TRUE(counted_fs != nullptr);
  ASSERT_EQ(counted_fs->counters()->dir_opens,
            counted_fs->counters()->dir_closes);
  ASSERT_OK(s);
  delete db;
}

TEST_F(DBBasicTest, DBCloseFlushError) {
  std::unique_ptr<FaultInjectionTestEnv> fault_injection_env(
      new FaultInjectionTestEnv(env_));
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.manual_wal_flush = true;
  options.write_buffer_size = 100;
  options.env = fault_injection_env.get();

  Reopen(options);
  ASSERT_OK(Put("key1", "value1"));
  ASSERT_OK(Put("key2", "value2"));
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  ASSERT_OK(Put("key3", "value3"));
  fault_injection_env->SetFilesystemActive(false);
  Status s = dbfull()->Close();
  ASSERT_NE(s, Status::OK());
  // retry should return the same error
  s = dbfull()->Close();
  ASSERT_NE(s, Status::OK());
  fault_injection_env->SetFilesystemActive(true);
  // retry close() is no-op even the system is back. Could be improved if
  // Close() is retry-able: #9029
  s = dbfull()->Close();
  ASSERT_NE(s, Status::OK());
  Destroy(options);
}

class DBMultiGetTestWithParam
    : public DBBasicTest,
      public testing::WithParamInterface<std::tuple<bool, bool>> {};

TEST_P(DBMultiGetTestWithParam, MultiGetMultiCF) {
#ifndef USE_COROUTINES
  if (std::get<1>(GetParam())) {
    ROCKSDB_GTEST_SKIP("This test requires coroutine support");
    return;
  }
#endif  // USE_COROUTINES
  Options options = CurrentOptions();
  CreateAndReopenWithCF({"pikachu", "ilya", "muromec", "dobrynia", "nikitich",
                         "alyosha", "popovich"},
                        options);
  // <CF, key, value> tuples
  std::vector<std::tuple<int, std::string, std::string>> cf_kv_vec;
  static const int num_keys = 24;
  cf_kv_vec.reserve(num_keys);

  for (int i = 0; i < num_keys; ++i) {
    int cf = i / 3;
    int cf_key = 1 % 3;
    cf_kv_vec.emplace_back(std::make_tuple(
        cf, "cf" + std::to_string(cf) + "_key_" + std::to_string(cf_key),
        "cf" + std::to_string(cf) + "_val_" + std::to_string(cf_key)));
    ASSERT_OK(Put(std::get<0>(cf_kv_vec[i]), std::get<1>(cf_kv_vec[i]),
                  std::get<2>(cf_kv_vec[i])));
  }

  int get_sv_count = 0;
  ROCKSDB_NAMESPACE::DBImpl* db = static_cast_with_check<DBImpl>(db_);
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::MultiGet::AfterRefSV", [&](void* /*arg*/) {
        if (++get_sv_count == 2) {
          // After MultiGet refs a couple of CFs, flush all CFs so MultiGet
          // is forced to repeat the process
          for (int i = 0; i < num_keys; ++i) {
            int cf = i / 3;
            int cf_key = i % 8;
            if (cf_key == 0) {
              ASSERT_OK(Flush(cf));
            }
            ASSERT_OK(Put(std::get<0>(cf_kv_vec[i]), std::get<1>(cf_kv_vec[i]),
                          std::get<2>(cf_kv_vec[i]) + "_2"));
          }
        }
        if (get_sv_count == 11) {
          for (int i = 0; i < 8; ++i) {
            auto* cfd = static_cast_with_check<ColumnFamilyHandleImpl>(
                            db->GetColumnFamilyHandle(i))
                            ->cfd();
            ASSERT_EQ(cfd->TEST_GetLocalSV()->Get(), SuperVersion::kSVInUse);
          }
        }
      });
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->EnableProcessing();

  std::vector<int> cfs;
  std::vector<std::string> keys;
  std::vector<std::string> values;

  for (int i = 0; i < num_keys; ++i) {
    cfs.push_back(std::get<0>(cf_kv_vec[i]));
    keys.push_back(std::get<1>(cf_kv_vec[i]));
  }

  values = MultiGet(cfs, keys, nullptr, std::get<0>(GetParam()),
                    std::get<1>(GetParam()));
  ASSERT_EQ(values.size(), num_keys);
  for (unsigned int j = 0; j < values.size(); ++j) {
    ASSERT_EQ(values[j], std::get<2>(cf_kv_vec[j]) + "_2");
  }

  keys.clear();
  cfs.clear();
  cfs.push_back(std::get<0>(cf_kv_vec[0]));
  keys.push_back(std::get<1>(cf_kv_vec[0]));
  cfs.push_back(std::get<0>(cf_kv_vec[3]));
  keys.push_back(std::get<1>(cf_kv_vec[3]));
  cfs.push_back(std::get<0>(cf_kv_vec[4]));
  keys.push_back(std::get<1>(cf_kv_vec[4]));
  values = MultiGet(cfs, keys, nullptr, std::get<0>(GetParam()),
                    std::get<1>(GetParam()));
  ASSERT_EQ(values[0], std::get<2>(cf_kv_vec[0]) + "_2");
  ASSERT_EQ(values[1], std::get<2>(cf_kv_vec[3]) + "_2");
  ASSERT_EQ(values[2], std::get<2>(cf_kv_vec[4]) + "_2");

  keys.clear();
  cfs.clear();
  cfs.push_back(std::get<0>(cf_kv_vec[7]));
  keys.push_back(std::get<1>(cf_kv_vec[7]));
  cfs.push_back(std::get<0>(cf_kv_vec[6]));
  keys.push_back(std::get<1>(cf_kv_vec[6]));
  cfs.push_back(std::get<0>(cf_kv_vec[1]));
  keys.push_back(std::get<1>(cf_kv_vec[1]));
  values = MultiGet(cfs, keys, nullptr, std::get<0>(GetParam()),
                    std::get<1>(GetParam()));
  ASSERT_EQ(values[0], std::get<2>(cf_kv_vec[7]) + "_2");
  ASSERT_EQ(values[1], std::get<2>(cf_kv_vec[6]) + "_2");
  ASSERT_EQ(values[2], std::get<2>(cf_kv_vec[1]) + "_2");

  for (int cf = 0; cf < 8; ++cf) {
    auto* cfd =
        static_cast_with_check<ColumnFamilyHandleImpl>(
            static_cast_with_check<DBImpl>(db_)->GetColumnFamilyHandle(cf))
            ->cfd();
    ASSERT_NE(cfd->TEST_GetLocalSV()->Get(), SuperVersion::kSVInUse);
    ASSERT_NE(cfd->TEST_GetLocalSV()->Get(), SuperVersion::kSVObsolete);
  }
}

TEST_P(DBMultiGetTestWithParam, MultiGetMultiCFMutex) {
#ifndef USE_COROUTINES
  if (std::get<1>(GetParam())) {
    ROCKSDB_GTEST_SKIP("This test requires coroutine support");
    return;
  }
#endif  // USE_COROUTINES
  Options options = CurrentOptions();
  CreateAndReopenWithCF({"pikachu", "ilya", "muromec", "dobrynia", "nikitich",
                         "alyosha", "popovich"},
                        options);

  for (int i = 0; i < 8; ++i) {
    ASSERT_OK(Put(i, "cf" + std::to_string(i) + "_key",
                  "cf" + std::to_string(i) + "_val"));
  }

  int get_sv_count = 0;
  int retries = 0;
  bool last_try = false;
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::MultiGet::LastTry", [&](void* /*arg*/) {
        last_try = true;
        ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->DisableProcessing();
      });
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::MultiGet::AfterRefSV", [&](void* /*arg*/) {
        if (last_try) {
          return;
        }
        if (++get_sv_count == 2) {
          ++retries;
          get_sv_count = 0;
          for (int i = 0; i < 8; ++i) {
            ASSERT_OK(Flush(i));
            ASSERT_OK(Put(
                i, "cf" + std::to_string(i) + "_key",
                "cf" + std::to_string(i) + "_val" + std::to_string(retries)));
          }
        }
      });
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->EnableProcessing();

  std::vector<int> cfs;
  std::vector<std::string> keys;
  std::vector<std::string> values;

  for (int i = 0; i < 8; ++i) {
    cfs.push_back(i);
    keys.push_back("cf" + std::to_string(i) + "_key");
  }

  values = MultiGet(cfs, keys, nullptr, std::get<0>(GetParam()),
                    std::get<1>(GetParam()));
  ASSERT_TRUE(last_try);
  ASSERT_EQ(values.size(), 8);
  for (unsigned int j = 0; j < values.size(); ++j) {
    ASSERT_EQ(values[j],
              "cf" + std::to_string(j) + "_val" + std::to_string(retries));
  }
  for (int i = 0; i < 8; ++i) {
    auto* cfd =
        static_cast_with_check<ColumnFamilyHandleImpl>(
            static_cast_with_check<DBImpl>(db_)->GetColumnFamilyHandle(i))
            ->cfd();
    ASSERT_NE(cfd->TEST_GetLocalSV()->Get(), SuperVersion::kSVInUse);
  }
}

TEST_P(DBMultiGetTestWithParam, MultiGetMultiCFSnapshot) {
#ifndef USE_COROUTINES
  if (std::get<1>(GetParam())) {
    ROCKSDB_GTEST_SKIP("This test requires coroutine support");
    return;
  }
#endif  // USE_COROUTINES
  Options options = CurrentOptions();
  CreateAndReopenWithCF({"pikachu", "ilya", "muromec", "dobrynia", "nikitich",
                         "alyosha", "popovich"},
                        options);

  for (int i = 0; i < 8; ++i) {
    ASSERT_OK(Put(i, "cf" + std::to_string(i) + "_key",
                  "cf" + std::to_string(i) + "_val"));
  }

  int get_sv_count = 0;
  ROCKSDB_NAMESPACE::DBImpl* db = static_cast_with_check<DBImpl>(db_);
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::MultiGet::AfterRefSV", [&](void* /*arg*/) {
        if (++get_sv_count == 2) {
          for (int i = 0; i < 8; ++i) {
            ASSERT_OK(Flush(i));
            ASSERT_OK(Put(i, "cf" + std::to_string(i) + "_key",
                          "cf" + std::to_string(i) + "_val2"));
          }
        }
        if (get_sv_count == 8) {
          for (int i = 0; i < 8; ++i) {
            auto* cfd = static_cast_with_check<ColumnFamilyHandleImpl>(
                            db->GetColumnFamilyHandle(i))
                            ->cfd();
            ASSERT_TRUE(
                (cfd->TEST_GetLocalSV()->Get() == SuperVersion::kSVInUse) ||
                (cfd->TEST_GetLocalSV()->Get() == SuperVersion::kSVObsolete));
          }
        }
      });
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->EnableProcessing();

  std::vector<int> cfs;
  std::vector<std::string> keys;
  std::vector<std::string> values;

  for (int i = 0; i < 8; ++i) {
    cfs.push_back(i);
    keys.push_back("cf" + std::to_string(i) + "_key");
  }

  const Snapshot* snapshot = db_->GetSnapshot();
  values = MultiGet(cfs, keys, snapshot, std::get<0>(GetParam()),
                    std::get<1>(GetParam()));
  db_->ReleaseSnapshot(snapshot);
  ASSERT_EQ(values.size(), 8);
  for (unsigned int j = 0; j < values.size(); ++j) {
    ASSERT_EQ(values[j], "cf" + std::to_string(j) + "_val");
  }
  for (int i = 0; i < 8; ++i) {
    auto* cfd =
        static_cast_with_check<ColumnFamilyHandleImpl>(
            static_cast_with_check<DBImpl>(db_)->GetColumnFamilyHandle(i))
            ->cfd();
    ASSERT_NE(cfd->TEST_GetLocalSV()->Get(), SuperVersion::kSVInUse);
  }
}

TEST_P(DBMultiGetTestWithParam, MultiGetMultiCFUnsorted) {
#ifndef USE_COROUTINES
  if (std::get<1>(GetParam())) {
    ROCKSDB_GTEST_SKIP("This test requires coroutine support");
    return;
  }
#endif  // USE_COROUTINES
  Options options = CurrentOptions();
  CreateAndReopenWithCF({"one", "two"}, options);

  ASSERT_OK(Put(1, "foo", "bar"));
  ASSERT_OK(Put(2, "baz", "xyz"));
  ASSERT_OK(Put(1, "abc", "def"));

  // Note: keys for the same CF do not form a consecutive range
  std::vector<int> cfs{1, 2, 1};
  std::vector<std::string> keys{"foo", "baz", "abc"};
  std::vector<std::string> values;

  values = MultiGet(cfs, keys, /* snapshot */ nullptr,
                    /* batched */ std::get<0>(GetParam()),
                    /* async */ std::get<1>(GetParam()));

  ASSERT_EQ(values.size(), 3);
  ASSERT_EQ(values[0], "bar");
  ASSERT_EQ(values[1], "xyz");
  ASSERT_EQ(values[2], "def");
}

TEST_P(DBMultiGetTestWithParam, MultiGetBatchedSimpleUnsorted) {
#ifndef USE_COROUTINES
  if (std::get<1>(GetParam())) {
    ROCKSDB_GTEST_SKIP("This test requires coroutine support");
    return;
  }
#endif  // USE_COROUTINES
  // Skip for unbatched MultiGet
  if (!std::get<0>(GetParam())) {
    ROCKSDB_GTEST_BYPASS("This test is only for batched MultiGet");
    return;
  }
  do {
    CreateAndReopenWithCF({"pikachu"}, CurrentOptions());
    SetPerfLevel(kEnableCount);
    ASSERT_OK(Put(1, "k1", "v1"));
    ASSERT_OK(Put(1, "k2", "v2"));
    ASSERT_OK(Put(1, "k3", "v3"));
    ASSERT_OK(Put(1, "k4", "v4"));
    ASSERT_OK(Delete(1, "k4"));
    ASSERT_OK(Put(1, "k5", "v5"));
    ASSERT_OK(Delete(1, "no_key"));

    get_perf_context()->Reset();

    std::vector<Slice> keys({"no_key", "k5", "k4", "k3", "k2", "k1"});
    std::vector<PinnableSlice> values(keys.size());
    std::vector<ColumnFamilyHandle*> cfs(keys.size(), handles_[1]);
    std::vector<Status> s(keys.size());

    ReadOptions ro;
    ro.async_io = std::get<1>(GetParam());
    db_->MultiGet(ro, handles_[1], keys.size(), keys.data(), values.data(),
                  s.data(), false);

    ASSERT_EQ(values.size(), keys.size());
    ASSERT_EQ(std::string(values[5].data(), values[5].size()), "v1");
    ASSERT_EQ(std::string(values[4].data(), values[4].size()), "v2");
    ASSERT_EQ(std::string(values[3].data(), values[3].size()), "v3");
    ASSERT_EQ(std::string(values[1].data(), values[1].size()), "v5");
    // four kv pairs * two bytes per value
    ASSERT_EQ(8, (int)get_perf_context()->multiget_read_bytes);

    ASSERT_TRUE(s[0].IsNotFound());
    ASSERT_OK(s[1]);
    ASSERT_TRUE(s[2].IsNotFound());
    ASSERT_OK(s[3]);
    ASSERT_OK(s[4]);
    ASSERT_OK(s[5]);

    SetPerfLevel(kDisable);
  } while (ChangeCompactOptions());
}

TEST_P(DBMultiGetTestWithParam, MultiGetBatchedSortedMultiFile) {
#ifndef USE_COROUTINES
  if (std::get<1>(GetParam())) {
    ROCKSDB_GTEST_SKIP("This test requires coroutine support");
    return;
  }
#endif  // USE_COROUTINES
  // Skip for unbatched MultiGet
  if (!std::get<0>(GetParam())) {
    ROCKSDB_GTEST_BYPASS("This test is only for batched MultiGet");
    return;
  }
  do {
    CreateAndReopenWithCF({"pikachu"}, CurrentOptions());
    SetPerfLevel(kEnableCount);
    // To expand the power of this test, generate > 1 table file and
    // mix with memtable
    ASSERT_OK(Put(1, "k1", "v1"));
    ASSERT_OK(Put(1, "k2", "v2"));
    ASSERT_OK(Flush(1));
    ASSERT_OK(Put(1, "k3", "v3"));
    ASSERT_OK(Put(1, "k4", "v4"));
    ASSERT_OK(Flush(1));
    ASSERT_OK(Delete(1, "k4"));
    ASSERT_OK(Put(1, "k5", "v5"));
    ASSERT_OK(Delete(1, "no_key"));

    get_perf_context()->Reset();

    std::vector<Slice> keys({"k1", "k2", "k3", "k4", "k5", "no_key"});
    std::vector<PinnableSlice> values(keys.size());
    std::vector<ColumnFamilyHandle*> cfs(keys.size(), handles_[1]);
    std::vector<Status> s(keys.size());

    ReadOptions ro;
    ro.async_io = std::get<1>(GetParam());
    db_->MultiGet(ro, handles_[1], keys.size(), keys.data(), values.data(),
                  s.data(), true);

    ASSERT_EQ(values.size(), keys.size());
    ASSERT_EQ(std::string(values[0].data(), values[0].size()), "v1");
    ASSERT_EQ(std::string(values[1].data(), values[1].size()), "v2");
    ASSERT_EQ(std::string(values[2].data(), values[2].size()), "v3");
    ASSERT_EQ(std::string(values[4].data(), values[4].size()), "v5");
    // four kv pairs * two bytes per value
    ASSERT_EQ(8, (int)get_perf_context()->multiget_read_bytes);

    ASSERT_OK(s[0]);
    ASSERT_OK(s[1]);
    ASSERT_OK(s[2]);
    ASSERT_TRUE(s[3].IsNotFound());
    ASSERT_OK(s[4]);
    ASSERT_TRUE(s[5].IsNotFound());

    SetPerfLevel(kDisable);
  } while (ChangeOptions());
}

TEST_P(DBMultiGetTestWithParam, MultiGetBatchedDuplicateKeys) {
#ifndef USE_COROUTINES
  if (std::get<1>(GetParam())) {
    ROCKSDB_GTEST_SKIP("This test requires coroutine support");
    return;
  }
#endif  // USE_COROUTINES
  // Skip for unbatched MultiGet
  if (!std::get<0>(GetParam())) {
    ROCKSDB_GTEST_BYPASS("This test is only for batched MultiGet");
    return;
  }
  Options opts = CurrentOptions();
  opts.merge_operator = MergeOperators::CreateStringAppendOperator();
  CreateAndReopenWithCF({"pikachu"}, opts);
  SetPerfLevel(kEnableCount);
  // To expand the power of this test, generate > 1 table file and
  // mix with memtable
  ASSERT_OK(Merge(1, "k1", "v1"));
  ASSERT_OK(Merge(1, "k2", "v2"));
  ASSERT_OK(Flush(1));
  MoveFilesToLevel(2, 1);
  ASSERT_OK(Merge(1, "k3", "v3"));
  ASSERT_OK(Merge(1, "k4", "v4"));
  ASSERT_OK(Flush(1));
  MoveFilesToLevel(2, 1);
  ASSERT_OK(Merge(1, "k4", "v4_2"));
  ASSERT_OK(Merge(1, "k6", "v6"));
  ASSERT_OK(Flush(1));
  MoveFilesToLevel(2, 1);
  ASSERT_OK(Merge(1, "k7", "v7"));
  ASSERT_OK(Merge(1, "k8", "v8"));
  ASSERT_OK(Flush(1));
  MoveFilesToLevel(2, 1);

  get_perf_context()->Reset();

  std::vector<Slice> keys({"k8", "k8", "k8", "k4", "k4", "k1", "k3"});
  std::vector<PinnableSlice> values(keys.size());
  std::vector<ColumnFamilyHandle*> cfs(keys.size(), handles_[1]);
  std::vector<Status> s(keys.size());

  ReadOptions ro;
  ro.async_io = std::get<1>(GetParam());
  db_->MultiGet(ro, handles_[1], keys.size(), keys.data(), values.data(),
                s.data(), false);

  ASSERT_EQ(values.size(), keys.size());
  ASSERT_EQ(std::string(values[0].data(), values[0].size()), "v8");
  ASSERT_EQ(std::string(values[1].data(), values[1].size()), "v8");
  ASSERT_EQ(std::string(values[2].data(), values[2].size()), "v8");
  ASSERT_EQ(std::string(values[3].data(), values[3].size()), "v4,v4_2");
  ASSERT_EQ(std::string(values[4].data(), values[4].size()), "v4,v4_2");
  ASSERT_EQ(std::string(values[5].data(), values[5].size()), "v1");
  ASSERT_EQ(std::string(values[6].data(), values[6].size()), "v3");
  ASSERT_EQ(24, (int)get_perf_context()->multiget_read_bytes);

  for (Status& status : s) {
    ASSERT_OK(status);
  }

  SetPerfLevel(kDisable);
}

TEST_P(DBMultiGetTestWithParam, MultiGetBatchedMultiLevel) {
#ifndef USE_COROUTINES
  if (std::get<1>(GetParam())) {
    ROCKSDB_GTEST_SKIP("This test requires coroutine support");
    return;
  }
#endif  // USE_COROUTINES
  // Skip for unbatched MultiGet
  if (!std::get<0>(GetParam())) {
    ROCKSDB_GTEST_BYPASS("This test is only for batched MultiGet");
    return;
  }
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  Reopen(options);
  int num_keys = 0;

  for (int i = 0; i < 128; ++i) {
    ASSERT_OK(Put("key_" + std::to_string(i), "val_l2_" + std::to_string(i)));
    num_keys++;
    if (num_keys == 8) {
      ASSERT_OK(Flush());
      num_keys = 0;
    }
  }
  if (num_keys > 0) {
    ASSERT_OK(Flush());
    num_keys = 0;
  }
  MoveFilesToLevel(2);

  for (int i = 0; i < 128; i += 3) {
    ASSERT_OK(Put("key_" + std::to_string(i), "val_l1_" + std::to_string(i)));
    num_keys++;
    if (num_keys == 8) {
      ASSERT_OK(Flush());
      num_keys = 0;
    }
  }
  if (num_keys > 0) {
    ASSERT_OK(Flush());
    num_keys = 0;
  }
  MoveFilesToLevel(1);

  for (int i = 0; i < 128; i += 5) {
    ASSERT_OK(Put("key_" + std::to_string(i), "val_l0_" + std::to_string(i)));
    num_keys++;
    if (num_keys == 8) {
      ASSERT_OK(Flush());
      num_keys = 0;
    }
  }
  if (num_keys > 0) {
    ASSERT_OK(Flush());
    num_keys = 0;
  }
  ASSERT_EQ(0, num_keys);

  for (int i = 0; i < 128; i += 9) {
    ASSERT_OK(Put("key_" + std::to_string(i), "val_mem_" + std::to_string(i)));
  }

  std::vector<std::string> keys;
  std::vector<std::string> values;

  for (int i = 64; i < 80; ++i) {
    keys.push_back("key_" + std::to_string(i));
  }

  values = MultiGet(keys, nullptr, std::get<1>(GetParam()));
  ASSERT_EQ(values.size(), 16);
  for (unsigned int j = 0; j < values.size(); ++j) {
    int key = j + 64;
    if (key % 9 == 0) {
      ASSERT_EQ(values[j], "val_mem_" + std::to_string(key));
    } else if (key % 5 == 0) {
      ASSERT_EQ(values[j], "val_l0_" + std::to_string(key));
    } else if (key % 3 == 0) {
      ASSERT_EQ(values[j], "val_l1_" + std::to_string(key));
    } else {
      ASSERT_EQ(values[j], "val_l2_" + std::to_string(key));
    }
  }
}

TEST_P(DBMultiGetTestWithParam, MultiGetBatchedMultiLevelMerge) {
#ifndef USE_COROUTINES
  if (std::get<1>(GetParam())) {
    ROCKSDB_GTEST_SKIP("This test requires coroutine support");
    return;
  }
#endif  // USE_COROUTINES
  // Skip for unbatched MultiGet
  if (!std::get<0>(GetParam())) {
    ROCKSDB_GTEST_BYPASS("This test is only for batched MultiGet");
    return;
  }
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  BlockBasedTableOptions bbto;
  bbto.filter_policy.reset(NewBloomFilterPolicy(10, false));
  options.table_factory.reset(NewBlockBasedTableFactory(bbto));
  Reopen(options);
  int num_keys = 0;

  for (int i = 0; i < 128; ++i) {
    ASSERT_OK(Put("key_" + std::to_string(i), "val_l2_" + std::to_string(i)));
    num_keys++;
    if (num_keys == 8) {
      ASSERT_OK(Flush());
      num_keys = 0;
    }
  }
  if (num_keys > 0) {
    ASSERT_OK(Flush());
    num_keys = 0;
  }
  MoveFilesToLevel(2);

  for (int i = 0; i < 128; i += 3) {
    ASSERT_OK(Merge("key_" + std::to_string(i), "val_l1_" + std::to_string(i)));
    num_keys++;
    if (num_keys == 8) {
      ASSERT_OK(Flush());
      num_keys = 0;
    }
  }
  if (num_keys > 0) {
    ASSERT_OK(Flush());
    num_keys = 0;
  }
  MoveFilesToLevel(1);

  for (int i = 0; i < 128; i += 5) {
    ASSERT_OK(Merge("key_" + std::to_string(i), "val_l0_" + std::to_string(i)));
    num_keys++;
    if (num_keys == 8) {
      ASSERT_OK(Flush());
      num_keys = 0;
    }
  }
  if (num_keys > 0) {
    ASSERT_OK(Flush());
    num_keys = 0;
  }
  ASSERT_EQ(0, num_keys);

  for (int i = 0; i < 128; i += 9) {
    ASSERT_OK(
        Merge("key_" + std::to_string(i), "val_mem_" + std::to_string(i)));
  }

  std::vector<std::string> keys;
  std::vector<std::string> values;

  for (int i = 32; i < 80; ++i) {
    keys.push_back("key_" + std::to_string(i));
  }

  values = MultiGet(keys, nullptr, std::get<1>(GetParam()));
  ASSERT_EQ(values.size(), keys.size());
  for (unsigned int j = 0; j < 48; ++j) {
    int key = j + 32;
    std::string value;
    value.append("val_l2_" + std::to_string(key));
    if (key % 3 == 0) {
      value.append(",");
      value.append("val_l1_" + std::to_string(key));
    }
    if (key % 5 == 0) {
      value.append(",");
      value.append("val_l0_" + std::to_string(key));
    }
    if (key % 9 == 0) {
      value.append(",");
      value.append("val_mem_" + std::to_string(key));
    }
    ASSERT_EQ(values[j], value);
  }
}

TEST_P(DBMultiGetTestWithParam, MultiGetBatchedValueSizeInMemory) {
#ifndef USE_COROUTINES
  if (std::get<1>(GetParam())) {
    ROCKSDB_GTEST_SKIP("This test requires coroutine support");
    return;
  }
#endif  // USE_COROUTINES
  // Skip for unbatched MultiGet
  if (!std::get<0>(GetParam())) {
    ROCKSDB_GTEST_BYPASS("This test is only for batched MultiGet");
    return;
  }
  CreateAndReopenWithCF({"pikachu"}, CurrentOptions());
  SetPerfLevel(kEnableCount);
  ASSERT_OK(Put(1, "k1", "v_1"));
  ASSERT_OK(Put(1, "k2", "v_2"));
  ASSERT_OK(Put(1, "k3", "v_3"));
  ASSERT_OK(Put(1, "k4", "v_4"));
  ASSERT_OK(Put(1, "k5", "v_5"));
  ASSERT_OK(Put(1, "k6", "v_6"));
  std::vector<Slice> keys = {"k1", "k2", "k3", "k4", "k5", "k6"};
  std::vector<PinnableSlice> values(keys.size());
  std::vector<Status> s(keys.size());
  std::vector<ColumnFamilyHandle*> cfs(keys.size(), handles_[1]);

  get_perf_context()->Reset();
  ReadOptions ro;
  ro.value_size_soft_limit = 11;
  ro.async_io = std::get<1>(GetParam());
  db_->MultiGet(ro, handles_[1], keys.size(), keys.data(), values.data(),
                s.data(), false);

  ASSERT_EQ(values.size(), keys.size());
  for (unsigned int i = 0; i < 4; i++) {
    ASSERT_EQ(std::string(values[i].data(), values[i].size()),
              "v_" + std::to_string(i + 1));
  }

  for (unsigned int i = 4; i < 6; i++) {
    ASSERT_TRUE(s[i].IsAborted());
  }

  ASSERT_EQ(12, (int)get_perf_context()->multiget_read_bytes);
  SetPerfLevel(kDisable);
}

TEST_P(DBMultiGetTestWithParam, MultiGetBatchedValueSize) {
#ifndef USE_COROUTINES
  if (std::get<1>(GetParam())) {
    ROCKSDB_GTEST_SKIP("This test requires coroutine support");
    return;
  }
#endif  // USE_COROUTINES
  // Skip for unbatched MultiGet
  if (!std::get<0>(GetParam())) {
    return;
  }
  do {
    CreateAndReopenWithCF({"pikachu"}, CurrentOptions());
    SetPerfLevel(kEnableCount);

    ASSERT_OK(Put(1, "k6", "v6"));
    ASSERT_OK(Put(1, "k7", "v7_"));
    ASSERT_OK(Put(1, "k3", "v3_"));
    ASSERT_OK(Put(1, "k4", "v4"));
    ASSERT_OK(Flush(1));
    ASSERT_OK(Delete(1, "k4"));
    ASSERT_OK(Put(1, "k11", "v11"));
    ASSERT_OK(Delete(1, "no_key"));
    ASSERT_OK(Put(1, "k8", "v8_"));
    ASSERT_OK(Put(1, "k13", "v13"));
    ASSERT_OK(Put(1, "k14", "v14"));
    ASSERT_OK(Put(1, "k15", "v15"));
    ASSERT_OK(Put(1, "k16", "v16"));
    ASSERT_OK(Put(1, "k17", "v17"));
    ASSERT_OK(Flush(1));

    ASSERT_OK(Put(1, "k1", "v1_"));
    ASSERT_OK(Put(1, "k2", "v2_"));
    ASSERT_OK(Put(1, "k5", "v5_"));
    ASSERT_OK(Put(1, "k9", "v9_"));
    ASSERT_OK(Put(1, "k10", "v10"));
    ASSERT_OK(Delete(1, "k2"));
    ASSERT_OK(Delete(1, "k6"));

    get_perf_context()->Reset();

    std::vector<Slice> keys({"k1", "k10", "k11", "k12", "k13", "k14", "k15",
                             "k16", "k17", "k2", "k3", "k4", "k5", "k6", "k7",
                             "k8", "k9", "no_key"});
    std::vector<PinnableSlice> values(keys.size());
    std::vector<ColumnFamilyHandle*> cfs(keys.size(), handles_[1]);
    std::vector<Status> s(keys.size());

    ReadOptions ro;
    ro.value_size_soft_limit = 20;
    ro.async_io = std::get<1>(GetParam());
    db_->MultiGet(ro, handles_[1], keys.size(), keys.data(), values.data(),
                  s.data(), false);

    ASSERT_EQ(values.size(), keys.size());

    // In memory keys
    ASSERT_EQ(std::string(values[0].data(), values[0].size()), "v1_");
    ASSERT_EQ(std::string(values[1].data(), values[1].size()), "v10");
    ASSERT_TRUE(s[9].IsNotFound());  // k2
    ASSERT_EQ(std::string(values[12].data(), values[12].size()), "v5_");
    ASSERT_TRUE(s[13].IsNotFound());  // k6
    ASSERT_EQ(std::string(values[16].data(), values[16].size()), "v9_");

    // In sst files
    ASSERT_EQ(std::string(values[2].data(), values[1].size()), "v11");
    ASSERT_EQ(std::string(values[4].data(), values[4].size()), "v13");
    ASSERT_EQ(std::string(values[5].data(), values[5].size()), "v14");

    // Remaining aborted after value_size exceeds.
    ASSERT_TRUE(s[3].IsAborted());
    ASSERT_TRUE(s[6].IsAborted());
    ASSERT_TRUE(s[7].IsAborted());
    ASSERT_TRUE(s[8].IsAborted());
    ASSERT_TRUE(s[10].IsAborted());
    ASSERT_TRUE(s[11].IsAborted());
    ASSERT_TRUE(s[14].IsAborted());
    ASSERT_TRUE(s[15].IsAborted());
    ASSERT_TRUE(s[17].IsAborted());

    // 6 kv pairs * 3 bytes per value (i.e. 18)
    ASSERT_EQ(21, (int)get_perf_context()->multiget_read_bytes);
    SetPerfLevel(kDisable);
  } while (ChangeCompactOptions());
}

TEST_P(DBMultiGetTestWithParam, MultiGetBatchedValueSizeMultiLevelMerge) {
  if (std::get<1>(GetParam())) {
    ROCKSDB_GTEST_BYPASS("This test needs to be fixed for async IO");
    return;
  }
  // Skip for unbatched MultiGet
  if (!std::get<0>(GetParam())) {
    ROCKSDB_GTEST_BYPASS("This test is only for batched MultiGet");
    return;
  }
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  BlockBasedTableOptions bbto;
  bbto.filter_policy.reset(NewBloomFilterPolicy(10, false));
  options.table_factory.reset(NewBlockBasedTableFactory(bbto));
  Reopen(options);
  int num_keys = 0;

  for (int i = 0; i < 64; ++i) {
    ASSERT_OK(Put("key_" + std::to_string(i), "val_l2_" + std::to_string(i)));
    num_keys++;
    if (num_keys == 8) {
      ASSERT_OK(Flush());
      num_keys = 0;
    }
  }
  if (num_keys > 0) {
    ASSERT_OK(Flush());
    num_keys = 0;
  }
  MoveFilesToLevel(2);

  for (int i = 0; i < 64; i += 3) {
    ASSERT_OK(Merge("key_" + std::to_string(i), "val_l1_" + std::to_string(i)));
    num_keys++;
    if (num_keys == 8) {
      ASSERT_OK(Flush());
      num_keys = 0;
    }
  }
  if (num_keys > 0) {
    ASSERT_OK(Flush());
    num_keys = 0;
  }
  MoveFilesToLevel(1);

  for (int i = 0; i < 64; i += 5) {
    ASSERT_OK(Merge("key_" + std::to_string(i), "val_l0_" + std::to_string(i)));
    num_keys++;
    if (num_keys == 8) {
      ASSERT_OK(Flush());
      num_keys = 0;
    }
  }
  if (num_keys > 0) {
    ASSERT_OK(Flush());
    num_keys = 0;
  }
  ASSERT_EQ(0, num_keys);

  for (int i = 0; i < 64; i += 9) {
    ASSERT_OK(
        Merge("key_" + std::to_string(i), "val_mem_" + std::to_string(i)));
  }

  std::vector<std::string> keys_str;
  for (int i = 10; i < 50; ++i) {
    keys_str.push_back("key_" + std::to_string(i));
  }

  std::vector<Slice> keys(keys_str.size());
  for (int i = 0; i < 40; i++) {
    keys[i] = Slice(keys_str[i]);
  }

  std::vector<PinnableSlice> values(keys_str.size());
  std::vector<Status> statuses(keys_str.size());
  ReadOptions read_options;
  read_options.verify_checksums = true;
  read_options.value_size_soft_limit = 380;
  read_options.async_io = std::get<1>(GetParam());
  db_->MultiGet(read_options, dbfull()->DefaultColumnFamily(), keys.size(),
                keys.data(), values.data(), statuses.data());

  ASSERT_EQ(values.size(), keys.size());

  for (unsigned int j = 0; j < 26; ++j) {
    int key = j + 10;
    std::string value;
    value.append("val_l2_" + std::to_string(key));
    if (key % 3 == 0) {
      value.append(",");
      value.append("val_l1_" + std::to_string(key));
    }
    if (key % 5 == 0) {
      value.append(",");
      value.append("val_l0_" + std::to_string(key));
    }
    if (key % 9 == 0) {
      value.append(",");
      value.append("val_mem_" + std::to_string(key));
    }
    ASSERT_EQ(values[j], value);
    ASSERT_OK(statuses[j]);
  }

  // All remaning keys status is set Status::Abort
  for (unsigned int j = 26; j < 40; j++) {
    ASSERT_TRUE(statuses[j].IsAborted());
  }
}

INSTANTIATE_TEST_CASE_P(DBMultiGetTestWithParam, DBMultiGetTestWithParam,
                        testing::Combine(testing::Bool(), testing::Bool()));

#if USE_COROUTINES
class DBMultiGetAsyncIOTest : public DBBasicTest,
                              public ::testing::WithParamInterface<bool> {
 public:
  DBMultiGetAsyncIOTest()
      : DBBasicTest(), statistics_(ROCKSDB_NAMESPACE::CreateDBStatistics()) {
    BlockBasedTableOptions bbto;
    bbto.filter_policy.reset(NewBloomFilterPolicy(10));
    options_ = CurrentOptions();
    options_.disable_auto_compactions = true;
    options_.statistics = statistics_;
    options_.table_factory.reset(NewBlockBasedTableFactory(bbto));
    options_.env = Env::Default();
    Reopen(options_);
    int num_keys = 0;

    // Put all keys in the bottommost level, and overwrite some keys
    // in L0 and L1
    for (int i = 0; i < 256; ++i) {
      EXPECT_OK(Put(Key(i), "val_l2_" + std::to_string(i)));
      num_keys++;
      if (num_keys == 8) {
        EXPECT_OK(Flush());
        num_keys = 0;
      }
    }
    if (num_keys > 0) {
      EXPECT_OK(Flush());
      num_keys = 0;
    }
    MoveFilesToLevel(2);

    for (int i = 0; i < 128; i += 3) {
      EXPECT_OK(Put(Key(i), "val_l1_" + std::to_string(i)));
      num_keys++;
      if (num_keys == 8) {
        EXPECT_OK(Flush());
        num_keys = 0;
      }
    }
    if (num_keys > 0) {
      EXPECT_OK(Flush());
      num_keys = 0;
    }
    // Put some range deletes in L1
    for (int i = 128; i < 256; i += 32) {
      std::string range_begin = Key(i);
      std::string range_end = Key(i + 16);
      EXPECT_OK(dbfull()->DeleteRange(WriteOptions(),
                                      dbfull()->DefaultColumnFamily(),
                                      range_begin, range_end));
      // Also do some Puts to force creation of bloom filter
      for (int j = i + 16; j < i + 32; ++j) {
        if (j % 3 == 0) {
          EXPECT_OK(Put(Key(j), "val_l1_" + std::to_string(j)));
        }
      }
      EXPECT_OK(Flush());
    }
    MoveFilesToLevel(1);

    for (int i = 0; i < 128; i += 5) {
      EXPECT_OK(Put(Key(i), "val_l0_" + std::to_string(i)));
      num_keys++;
      if (num_keys == 8) {
        EXPECT_OK(Flush());
        num_keys = 0;
      }
    }
    if (num_keys > 0) {
      EXPECT_OK(Flush());
      num_keys = 0;
    }
    EXPECT_EQ(0, num_keys);
  }

  const std::shared_ptr<Statistics>& statistics() { return statistics_; }

 protected:
  void PrepareDBForTest() {
#ifdef ROCKSDB_IOURING_PRESENT
    Reopen(options_);
#else   // ROCKSDB_IOURING_PRESENT
    // Warm up the block cache so we don't need to use the IO uring
    Iterator* iter = dbfull()->NewIterator(ReadOptions());
    for (iter->SeekToFirst(); iter->Valid() && iter->status().ok();
         iter->Next())
      ;
    EXPECT_OK(iter->status());
    delete iter;
#endif  // ROCKSDB_IOURING_PRESENT
  }

  void ReopenDB() { Reopen(options_); }

 private:
  std::shared_ptr<Statistics> statistics_;
  Options options_;
};

TEST_P(DBMultiGetAsyncIOTest, GetFromL0) {
  // All 3 keys in L0. The L0 files should be read serially.
  std::vector<std::string> key_strs{Key(0), Key(40), Key(80)};
  std::vector<Slice> keys{key_strs[0], key_strs[1], key_strs[2]};
  std::vector<PinnableSlice> values(key_strs.size());
  std::vector<Status> statuses(key_strs.size());

  PrepareDBForTest();

  ReadOptions ro;
  ro.async_io = true;
  ro.optimize_multiget_for_io = GetParam();
  dbfull()->MultiGet(ro, dbfull()->DefaultColumnFamily(), keys.size(),
                     keys.data(), values.data(), statuses.data());
  ASSERT_EQ(values.size(), 3);
  ASSERT_OK(statuses[0]);
  ASSERT_OK(statuses[1]);
  ASSERT_OK(statuses[2]);
  ASSERT_EQ(values[0], "val_l0_" + std::to_string(0));
  ASSERT_EQ(values[1], "val_l0_" + std::to_string(40));
  ASSERT_EQ(values[2], "val_l0_" + std::to_string(80));

  HistogramData multiget_io_batch_size;

  statistics()->histogramData(MULTIGET_IO_BATCH_SIZE, &multiget_io_batch_size);

  // With async IO, lookups will happen in parallel for each key
#ifdef ROCKSDB_IOURING_PRESENT
  if (GetParam()) {
    ASSERT_EQ(multiget_io_batch_size.count, 1);
    ASSERT_EQ(multiget_io_batch_size.max, 3);
    ASSERT_EQ(statistics()->getTickerCount(MULTIGET_COROUTINE_COUNT), 3);
  } else {
    // Without Async IO, MultiGet will call MultiRead 3 times, once for each
    // L0 file
    ASSERT_EQ(multiget_io_batch_size.count, 3);
  }
#else   // ROCKSDB_IOURING_PRESENT
  ASSERT_EQ(statistics()->getTickerCount(MULTIGET_COROUTINE_COUNT), 0);
#endif  // ROCKSDB_IOURING_PRESENT
}

TEST_P(DBMultiGetAsyncIOTest, GetFromL1) {
  std::vector<std::string> key_strs;
  std::vector<Slice> keys;
  std::vector<PinnableSlice> values;
  std::vector<Status> statuses;

  key_strs.push_back(Key(33));
  key_strs.push_back(Key(54));
  key_strs.push_back(Key(102));
  keys.push_back(key_strs[0]);
  keys.push_back(key_strs[1]);
  keys.push_back(key_strs[2]);
  values.resize(keys.size());
  statuses.resize(keys.size());

  PrepareDBForTest();

  ReadOptions ro;
  ro.async_io = true;
  ro.optimize_multiget_for_io = GetParam();
  dbfull()->MultiGet(ro, dbfull()->DefaultColumnFamily(), keys.size(),
                     keys.data(), values.data(), statuses.data());
  ASSERT_EQ(values.size(), 3);
  ASSERT_EQ(statuses[0], Status::OK());
  ASSERT_EQ(statuses[1], Status::OK());
  ASSERT_EQ(statuses[2], Status::OK());
  ASSERT_EQ(values[0], "val_l1_" + std::to_string(33));
  ASSERT_EQ(values[1], "val_l1_" + std::to_string(54));
  ASSERT_EQ(values[2], "val_l1_" + std::to_string(102));

  HistogramData multiget_io_batch_size;

  statistics()->histogramData(MULTIGET_IO_BATCH_SIZE, &multiget_io_batch_size);

#ifdef ROCKSDB_IOURING_PRESENT
  // A batch of 3 async IOs is expected, one for each overlapping file in L1
  ASSERT_EQ(multiget_io_batch_size.count, 1);
  ASSERT_EQ(multiget_io_batch_size.max, 3);
  ASSERT_EQ(statistics()->getTickerCount(MULTIGET_COROUTINE_COUNT), 3);
#else   // ROCKSDB_IOURING_PRESENT
  ASSERT_EQ(statistics()->getTickerCount(MULTIGET_COROUTINE_COUNT), 0);
#endif  // ROCKSDB_IOURING_PRESENT
}

#ifdef ROCKSDB_IOURING_PRESENT
TEST_P(DBMultiGetAsyncIOTest, GetFromL1Error) {
  std::vector<std::string> key_strs;
  std::vector<Slice> keys;
  std::vector<PinnableSlice> values;
  std::vector<Status> statuses;

  key_strs.push_back(Key(33));
  key_strs.push_back(Key(54));
  key_strs.push_back(Key(102));
  keys.push_back(key_strs[0]);
  keys.push_back(key_strs[1]);
  keys.push_back(key_strs[2]);
  values.resize(keys.size());
  statuses.resize(keys.size());

  int count = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "TableCache::GetTableReader:BeforeOpenFile", [&](void* status) {
        count++;
        // Fail the last table reader open, which is the 6th SST file
        // since 3 overlapping L0 files + 3 L1 files containing the keys
        if (count == 6) {
          Status* s = static_cast<Status*>(status);
          *s = Status::IOError();
        }
      });
  // DB open will create table readers unless we reduce the table cache
  // capacity.
  // SanitizeOptions will set max_open_files to minimum of 20. Table cache
  // is allocated with max_open_files - 10 as capacity. So override
  // max_open_files to 11 so table cache capacity will become 1. This will
  // prevent file open during DB open and force the file to be opened
  // during MultiGet
  SyncPoint::GetInstance()->SetCallBack(
      "SanitizeOptions::AfterChangeMaxOpenFiles", [&](void* arg) {
        int* max_open_files = (int*)arg;
        *max_open_files = 11;
      });
  SyncPoint::GetInstance()->EnableProcessing();

  PrepareDBForTest();

  ReadOptions ro;
  ro.async_io = true;
  ro.optimize_multiget_for_io = GetParam();
  dbfull()->MultiGet(ro, dbfull()->DefaultColumnFamily(), keys.size(),
                     keys.data(), values.data(), statuses.data());
  SyncPoint::GetInstance()->DisableProcessing();
  ASSERT_EQ(values.size(), 3);
  ASSERT_EQ(statuses[0], Status::OK());
  ASSERT_EQ(statuses[1], Status::OK());
  ASSERT_EQ(statuses[2], Status::IOError());

  HistogramData multiget_io_batch_size;

  statistics()->histogramData(MULTIGET_IO_BATCH_SIZE, &multiget_io_batch_size);

  // A batch of 3 async IOs is expected, one for each overlapping file in L1
  ASSERT_EQ(multiget_io_batch_size.count, 1);
  ASSERT_EQ(multiget_io_batch_size.max, 2);
  ASSERT_EQ(statistics()->getTickerCount(MULTIGET_COROUTINE_COUNT), 2);
}
#endif  // ROCKSDB_IOURING_PRESENT

TEST_P(DBMultiGetAsyncIOTest, LastKeyInFile) {
  std::vector<std::string> key_strs;
  std::vector<Slice> keys;
  std::vector<PinnableSlice> values;
  std::vector<Status> statuses;

  // 21 is the last key in the first L1 file
  key_strs.push_back(Key(21));
  key_strs.push_back(Key(54));
  key_strs.push_back(Key(102));
  keys.push_back(key_strs[0]);
  keys.push_back(key_strs[1]);
  keys.push_back(key_strs[2]);
  values.resize(keys.size());
  statuses.resize(keys.size());

  PrepareDBForTest();

  ReadOptions ro;
  ro.async_io = true;
  ro.optimize_multiget_for_io = GetParam();
  dbfull()->MultiGet(ro, dbfull()->DefaultColumnFamily(), keys.size(),
                     keys.data(), values.data(), statuses.data());
  ASSERT_EQ(values.size(), 3);
  ASSERT_EQ(statuses[0], Status::OK());
  ASSERT_EQ(statuses[1], Status::OK());
  ASSERT_EQ(statuses[2], Status::OK());
  ASSERT_EQ(values[0], "val_l1_" + std::to_string(21));
  ASSERT_EQ(values[1], "val_l1_" + std::to_string(54));
  ASSERT_EQ(values[2], "val_l1_" + std::to_string(102));

#ifdef ROCKSDB_IOURING_PRESENT
  HistogramData multiget_io_batch_size;

  statistics()->histogramData(MULTIGET_IO_BATCH_SIZE, &multiget_io_batch_size);

  // Since the first MultiGet key is the last key in a file, the MultiGet is
  // expected to lookup in that file first, before moving on to other files.
  // So the first file lookup will issue one async read, and the next lookup
  // will lookup 2 files in parallel and issue 2 async reads
  ASSERT_EQ(multiget_io_batch_size.count, 2);
  ASSERT_EQ(multiget_io_batch_size.max, 2);
#endif  // ROCKSDB_IOURING_PRESENT
}

TEST_P(DBMultiGetAsyncIOTest, GetFromL1AndL2) {
  std::vector<std::string> key_strs;
  std::vector<Slice> keys;
  std::vector<PinnableSlice> values;
  std::vector<Status> statuses;

  // 33 and 102 are in L1, and 56 is in L2
  key_strs.push_back(Key(33));
  key_strs.push_back(Key(56));
  key_strs.push_back(Key(102));
  keys.push_back(key_strs[0]);
  keys.push_back(key_strs[1]);
  keys.push_back(key_strs[2]);
  values.resize(keys.size());
  statuses.resize(keys.size());

  PrepareDBForTest();

  ReadOptions ro;
  ro.async_io = true;
  ro.optimize_multiget_for_io = GetParam();
  dbfull()->MultiGet(ro, dbfull()->DefaultColumnFamily(), keys.size(),
                     keys.data(), values.data(), statuses.data());
  ASSERT_EQ(values.size(), 3);
  ASSERT_EQ(statuses[0], Status::OK());
  ASSERT_EQ(statuses[1], Status::OK());
  ASSERT_EQ(statuses[2], Status::OK());
  ASSERT_EQ(values[0], "val_l1_" + std::to_string(33));
  ASSERT_EQ(values[1], "val_l2_" + std::to_string(56));
  ASSERT_EQ(values[2], "val_l1_" + std::to_string(102));

#ifdef ROCKSDB_IOURING_PRESENT
  HistogramData multiget_io_batch_size;

  statistics()->histogramData(MULTIGET_IO_BATCH_SIZE, &multiget_io_batch_size);

  // There are 2 keys in L1 in twp separate files, and 1 in L2. With
  // optimize_multiget_for_io, all three lookups will happen in parallel.
  // Otherwise, the L2 lookup will happen after L1.
  ASSERT_EQ(multiget_io_batch_size.count, GetParam() ? 1 : 2);
  ASSERT_EQ(multiget_io_batch_size.max, GetParam() ? 3 : 2);
#endif  // ROCKSDB_IOURING_PRESENT
}

TEST_P(DBMultiGetAsyncIOTest, GetFromL2WithRangeOverlapL0L1) {
  std::vector<std::string> key_strs;
  std::vector<Slice> keys;
  std::vector<PinnableSlice> values;
  std::vector<Status> statuses;

  // 19 and 26 are in L2, but overlap with L0 and L1 file ranges
  key_strs.push_back(Key(19));
  key_strs.push_back(Key(26));
  keys.push_back(key_strs[0]);
  keys.push_back(key_strs[1]);
  values.resize(keys.size());
  statuses.resize(keys.size());

  PrepareDBForTest();

  ReadOptions ro;
  ro.async_io = true;
  ro.optimize_multiget_for_io = GetParam();
  dbfull()->MultiGet(ro, dbfull()->DefaultColumnFamily(), keys.size(),
                     keys.data(), values.data(), statuses.data());
  ASSERT_EQ(values.size(), 2);
  ASSERT_EQ(statuses[0], Status::OK());
  ASSERT_EQ(statuses[1], Status::OK());
  ASSERT_EQ(values[0], "val_l2_" + std::to_string(19));
  ASSERT_EQ(values[1], "val_l2_" + std::to_string(26));

#ifdef ROCKSDB_IOURING_PRESENT
  // Bloom filters in L0/L1 will avoid the coroutine calls in those levels
  ASSERT_EQ(statistics()->getTickerCount(MULTIGET_COROUTINE_COUNT), 2);
#else   // ROCKSDB_IOURING_PRESENT
  ASSERT_EQ(statistics()->getTickerCount(MULTIGET_COROUTINE_COUNT), 0);
#endif  // ROCKSDB_IOURING_PRESENT
}

#ifdef ROCKSDB_IOURING_PRESENT
TEST_P(DBMultiGetAsyncIOTest, GetFromL2WithRangeDelInL1) {
  std::vector<std::string> key_strs;
  std::vector<Slice> keys;
  std::vector<PinnableSlice> values;
  std::vector<Status> statuses;

  // 139 and 163 are in L2, but overlap with a range deletes in L1
  key_strs.push_back(Key(139));
  key_strs.push_back(Key(163));
  keys.push_back(key_strs[0]);
  keys.push_back(key_strs[1]);
  values.resize(keys.size());
  statuses.resize(keys.size());

  PrepareDBForTest();

  ReadOptions ro;
  ro.async_io = true;
  ro.optimize_multiget_for_io = GetParam();
  dbfull()->MultiGet(ro, dbfull()->DefaultColumnFamily(), keys.size(),
                     keys.data(), values.data(), statuses.data());
  ASSERT_EQ(values.size(), 2);
  ASSERT_EQ(statuses[0], Status::NotFound());
  ASSERT_EQ(statuses[1], Status::NotFound());

  // Bloom filters in L0/L1 will avoid the coroutine calls in those levels
  ASSERT_EQ(statistics()->getTickerCount(MULTIGET_COROUTINE_COUNT), 2);
}

TEST_P(DBMultiGetAsyncIOTest, GetFromL1AndL2WithRangeDelInL1) {
  std::vector<std::string> key_strs;
  std::vector<Slice> keys;
  std::vector<PinnableSlice> values;
  std::vector<Status> statuses;

  // 139 and 163 are in L2, but overlap with a range deletes in L1
  key_strs.push_back(Key(139));
  key_strs.push_back(Key(144));
  key_strs.push_back(Key(163));
  keys.push_back(key_strs[0]);
  keys.push_back(key_strs[1]);
  keys.push_back(key_strs[2]);
  values.resize(keys.size());
  statuses.resize(keys.size());

  PrepareDBForTest();

  ReadOptions ro;
  ro.async_io = true;
  ro.optimize_multiget_for_io = GetParam();
  dbfull()->MultiGet(ro, dbfull()->DefaultColumnFamily(), keys.size(),
                     keys.data(), values.data(), statuses.data());
  ASSERT_EQ(values.size(), keys.size());
  ASSERT_EQ(statuses[0], Status::NotFound());
  ASSERT_EQ(statuses[1], Status::OK());
  ASSERT_EQ(values[1], "val_l1_" + std::to_string(144));
  ASSERT_EQ(statuses[2], Status::NotFound());

  // Bloom filters in L0/L1 will avoid the coroutine calls in those levels
  ASSERT_EQ(statistics()->getTickerCount(MULTIGET_COROUTINE_COUNT), 3);
}
#endif  // ROCKSDB_IOURING_PRESENT

TEST_P(DBMultiGetAsyncIOTest, GetNoIOUring) {
  std::vector<std::string> key_strs;
  std::vector<Slice> keys;
  std::vector<PinnableSlice> values;
  std::vector<Status> statuses;

  key_strs.push_back(Key(33));
  key_strs.push_back(Key(54));
  key_strs.push_back(Key(102));
  keys.push_back(key_strs[0]);
  keys.push_back(key_strs[1]);
  keys.push_back(key_strs[2]);
  values.resize(keys.size());
  statuses.resize(keys.size());

  enable_io_uring = false;
  ReopenDB();

  ReadOptions ro;
  ro.async_io = true;
  ro.optimize_multiget_for_io = GetParam();
  dbfull()->MultiGet(ro, dbfull()->DefaultColumnFamily(), keys.size(),
                     keys.data(), values.data(), statuses.data());
  ASSERT_EQ(values.size(), 3);
  ASSERT_EQ(statuses[0], Status::OK());
  ASSERT_EQ(statuses[1], Status::OK());
  ASSERT_EQ(statuses[2], Status::OK());

  HistogramData async_read_bytes;

  statistics()->histogramData(ASYNC_READ_BYTES, &async_read_bytes);

  // A batch of 3 async IOs is expected, one for each overlapping file in L1
  ASSERT_EQ(async_read_bytes.count, 0);
  ASSERT_EQ(statistics()->getTickerCount(MULTIGET_COROUTINE_COUNT), 0);
}

INSTANTIATE_TEST_CASE_P(DBMultiGetAsyncIOTest, DBMultiGetAsyncIOTest,
                        testing::Bool());
#endif  // USE_COROUTINES

TEST_F(DBBasicTest, MultiGetStats) {
  Options options;
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  options.env = env_;
  options.statistics = ROCKSDB_NAMESPACE::CreateDBStatistics();
  BlockBasedTableOptions table_options;
  table_options.block_size = 1;
  table_options.index_type =
      BlockBasedTableOptions::IndexType::kTwoLevelIndexSearch;
  table_options.partition_filters = true;
  table_options.no_block_cache = true;
  table_options.cache_index_and_filter_blocks = false;
  table_options.filter_policy.reset(NewBloomFilterPolicy(10, false));
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  CreateAndReopenWithCF({"pikachu"}, options);

  int total_keys = 2000;
  std::vector<std::string> keys_str(total_keys);
  std::vector<Slice> keys(total_keys);
  static size_t kMultiGetBatchSize = 100;
  std::vector<PinnableSlice> values(kMultiGetBatchSize);
  std::vector<Status> s(kMultiGetBatchSize);
  ReadOptions read_opts;

  Random rnd(309);
  // Create Multiple SST files at multiple levels.
  for (int i = 0; i < 500; ++i) {
    keys_str[i] = "k" + std::to_string(i);
    keys[i] = Slice(keys_str[i]);
    ASSERT_OK(Put(1, "k" + std::to_string(i), rnd.RandomString(1000)));
    if (i % 100 == 0) {
      ASSERT_OK(Flush(1));
    }
  }
  ASSERT_OK(Flush(1));
  MoveFilesToLevel(2, 1);

  for (int i = 501; i < 1000; ++i) {
    keys_str[i] = "k" + std::to_string(i);
    keys[i] = Slice(keys_str[i]);
    ASSERT_OK(Put(1, "k" + std::to_string(i), rnd.RandomString(1000)));
    if (i % 100 == 0) {
      ASSERT_OK(Flush(1));
    }
  }

  ASSERT_OK(Flush(1));
  MoveFilesToLevel(2, 1);

  for (int i = 1001; i < total_keys; ++i) {
    keys_str[i] = "k" + std::to_string(i);
    keys[i] = Slice(keys_str[i]);
    ASSERT_OK(Put(1, "k" + std::to_string(i), rnd.RandomString(1000)));
    if (i % 100 == 0) {
      ASSERT_OK(Flush(1));
    }
  }
  ASSERT_OK(Flush(1));
  MoveFilesToLevel(1, 1);
  Close();

  ReopenWithColumnFamilies({"default", "pikachu"}, options);
  ASSERT_OK(options.statistics->Reset());

  db_->MultiGet(read_opts, handles_[1], kMultiGetBatchSize, &keys[1250],
                values.data(), s.data(), false);

  ASSERT_EQ(values.size(), kMultiGetBatchSize);
  HistogramData hist_level;
  HistogramData hist_index_and_filter_blocks;
  HistogramData hist_sst;

  options.statistics->histogramData(NUM_LEVEL_READ_PER_MULTIGET, &hist_level);
  options.statistics->histogramData(NUM_INDEX_AND_FILTER_BLOCKS_READ_PER_LEVEL,
                                    &hist_index_and_filter_blocks);
  options.statistics->histogramData(NUM_SST_READ_PER_LEVEL, &hist_sst);

  // Maximum number of blocks read from a file system in a level.
  ASSERT_EQ(hist_level.max, 1);
  ASSERT_GT(hist_index_and_filter_blocks.max, 0);
  // Maximum number of sst files read from file system in a level.
  ASSERT_EQ(hist_sst.max, 2);

  // Minimun number of blocks read in a level.
  ASSERT_EQ(hist_level.min, 1);
  ASSERT_GT(hist_index_and_filter_blocks.min, 0);
  // Minimun number of sst files read in a level.
  ASSERT_EQ(hist_sst.min, 1);

  for (PinnableSlice& value : values) {
    value.Reset();
  }
  for (Status& status : s) {
    status = Status::OK();
  }
  db_->MultiGet(read_opts, handles_[1], kMultiGetBatchSize, &keys[950],
                values.data(), s.data(), false);
  options.statistics->histogramData(NUM_LEVEL_READ_PER_MULTIGET, &hist_level);
  ASSERT_EQ(hist_level.max, 2);
}

// Test class for batched MultiGet with prefix extractor
// Param bool - If true, use partitioned filters
//              If false, use full filter block
class MultiGetPrefixExtractorTest : public DBBasicTest,
                                    public ::testing::WithParamInterface<bool> {
};

TEST_P(MultiGetPrefixExtractorTest, Batched) {
  Options options = CurrentOptions();
  options.prefix_extractor.reset(NewFixedPrefixTransform(2));
  options.memtable_prefix_bloom_size_ratio = 10;
  BlockBasedTableOptions bbto;
  if (GetParam()) {
    bbto.index_type = BlockBasedTableOptions::IndexType::kTwoLevelIndexSearch;
    bbto.partition_filters = true;
  }
  bbto.filter_policy.reset(NewBloomFilterPolicy(10, false));
  bbto.whole_key_filtering = false;
  bbto.cache_index_and_filter_blocks = false;
  options.table_factory.reset(NewBlockBasedTableFactory(bbto));
  Reopen(options);

  SetPerfLevel(kEnableCount);
  get_perf_context()->Reset();

  ASSERT_OK(Put("k", "v0"));
  ASSERT_OK(Put("kk1", "v1"));
  ASSERT_OK(Put("kk2", "v2"));
  ASSERT_OK(Put("kk3", "v3"));
  ASSERT_OK(Put("kk4", "v4"));
  std::vector<std::string> keys(
      {"k", "kk1", "kk2", "kk3", "kk4", "rofl", "lmho"});
  std::vector<std::string> expected(
      {"v0", "v1", "v2", "v3", "v4", "NOT_FOUND", "NOT_FOUND"});
  std::vector<std::string> values;
  values = MultiGet(keys, nullptr);
  ASSERT_EQ(values, expected);
  // One key ("k") is not queried against the filter because it is outside
  // the prefix_extractor domain, leaving 6 keys with queried prefixes.
  ASSERT_EQ(get_perf_context()->bloom_memtable_miss_count, 2);
  ASSERT_EQ(get_perf_context()->bloom_memtable_hit_count, 4);
  ASSERT_OK(Flush());

  get_perf_context()->Reset();
  values = MultiGet(keys, nullptr);
  ASSERT_EQ(values, expected);
  ASSERT_EQ(get_perf_context()->bloom_sst_miss_count, 2);
  ASSERT_EQ(get_perf_context()->bloom_sst_hit_count, 4);

  // Also check Get stat
  get_perf_context()->Reset();
  for (size_t i = 0; i < keys.size(); ++i) {
    values[i] = Get(keys[i]);
  }
  ASSERT_EQ(values, expected);
  ASSERT_EQ(get_perf_context()->bloom_sst_miss_count, 2);
  ASSERT_EQ(get_perf_context()->bloom_sst_hit_count, 4);
}

INSTANTIATE_TEST_CASE_P(MultiGetPrefix, MultiGetPrefixExtractorTest,
                        ::testing::Bool());

class DBMultiGetRowCacheTest : public DBBasicTest,
                               public ::testing::WithParamInterface<bool> {};

TEST_P(DBMultiGetRowCacheTest, MultiGetBatched) {
  do {
    option_config_ = kRowCache;
    Options options = CurrentOptions();
    options.statistics = ROCKSDB_NAMESPACE::CreateDBStatistics();
    CreateAndReopenWithCF({"pikachu"}, options);
    SetPerfLevel(kEnableCount);
    ASSERT_OK(Put(1, "k1", "v1"));
    ASSERT_OK(Put(1, "k2", "v2"));
    ASSERT_OK(Put(1, "k3", "v3"));
    ASSERT_OK(Put(1, "k4", "v4"));
    ASSERT_OK(Flush(1));
    ASSERT_OK(Put(1, "k5", "v5"));
    const Snapshot* snap1 = dbfull()->GetSnapshot();
    ASSERT_OK(Delete(1, "k4"));
    ASSERT_OK(Flush(1));
    const Snapshot* snap2 = dbfull()->GetSnapshot();

    get_perf_context()->Reset();

    std::vector<Slice> keys({"no_key", "k5", "k4", "k3", "k1"});
    std::vector<PinnableSlice> values(keys.size());
    std::vector<ColumnFamilyHandle*> cfs(keys.size(), handles_[1]);
    std::vector<Status> s(keys.size());

    ReadOptions ro;
    bool use_snapshots = GetParam();
    if (use_snapshots) {
      ro.snapshot = snap2;
    }
    db_->MultiGet(ro, handles_[1], keys.size(), keys.data(), values.data(),
                  s.data(), false);

    ASSERT_EQ(values.size(), keys.size());
    ASSERT_EQ(std::string(values[4].data(), values[4].size()), "v1");
    ASSERT_EQ(std::string(values[3].data(), values[3].size()), "v3");
    ASSERT_EQ(std::string(values[1].data(), values[1].size()), "v5");
    // four kv pairs * two bytes per value
    ASSERT_EQ(6, (int)get_perf_context()->multiget_read_bytes);

    ASSERT_TRUE(s[0].IsNotFound());
    ASSERT_OK(s[1]);
    ASSERT_TRUE(s[2].IsNotFound());
    ASSERT_OK(s[3]);
    ASSERT_OK(s[4]);

    // Call MultiGet() again with some intersection with the previous set of
    // keys. Those should already be in the row cache.
    keys.assign({"no_key", "k5", "k3", "k2"});
    for (size_t i = 0; i < keys.size(); ++i) {
      values[i].Reset();
      s[i] = Status::OK();
    }
    get_perf_context()->Reset();

    if (use_snapshots) {
      ro.snapshot = snap1;
    }
    db_->MultiGet(ReadOptions(), handles_[1], keys.size(), keys.data(),
                  values.data(), s.data(), false);

    ASSERT_EQ(std::string(values[3].data(), values[3].size()), "v2");
    ASSERT_EQ(std::string(values[2].data(), values[2].size()), "v3");
    ASSERT_EQ(std::string(values[1].data(), values[1].size()), "v5");
    // four kv pairs * two bytes per value
    ASSERT_EQ(6, (int)get_perf_context()->multiget_read_bytes);

    ASSERT_TRUE(s[0].IsNotFound());
    ASSERT_OK(s[1]);
    ASSERT_OK(s[2]);
    ASSERT_OK(s[3]);
    if (use_snapshots) {
      // Only reads from the first SST file would have been cached, since
      // snapshot seq no is > fd.largest_seqno
      ASSERT_EQ(1, TestGetTickerCount(options, ROW_CACHE_HIT));
    } else {
      ASSERT_EQ(2, TestGetTickerCount(options, ROW_CACHE_HIT));
    }

    SetPerfLevel(kDisable);
    dbfull()->ReleaseSnapshot(snap1);
    dbfull()->ReleaseSnapshot(snap2);
  } while (ChangeCompactOptions());
}

INSTANTIATE_TEST_CASE_P(DBMultiGetRowCacheTest, DBMultiGetRowCacheTest,
                        testing::Values(true, false));

TEST_F(DBBasicTest, GetAllKeyVersions) {
  Options options = CurrentOptions();
  options.env = env_;
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  CreateAndReopenWithCF({"pikachu"}, options);
  ASSERT_EQ(2, handles_.size());
  const size_t kNumInserts = 4;
  const size_t kNumDeletes = 4;
  const size_t kNumUpdates = 4;

  // Check default column family
  for (size_t i = 0; i != kNumInserts; ++i) {
    ASSERT_OK(Put(std::to_string(i), "value"));
  }
  for (size_t i = 0; i != kNumUpdates; ++i) {
    ASSERT_OK(Put(std::to_string(i), "value1"));
  }
  for (size_t i = 0; i != kNumDeletes; ++i) {
    ASSERT_OK(Delete(std::to_string(i)));
  }
  std::vector<KeyVersion> key_versions;
  ASSERT_OK(GetAllKeyVersions(db_, Slice(), Slice(),
                              std::numeric_limits<size_t>::max(),
                              &key_versions));
  ASSERT_EQ(kNumInserts + kNumDeletes + kNumUpdates, key_versions.size());
  for (size_t i = 0; i < kNumInserts + kNumDeletes + kNumUpdates; i++) {
    if (i % 3 == 0) {
      ASSERT_EQ(key_versions[i].GetTypeName(), "TypeDeletion");
    } else {
      ASSERT_EQ(key_versions[i].GetTypeName(), "TypeValue");
    }
  }
  ASSERT_OK(GetAllKeyVersions(db_, handles_[0], Slice(), Slice(),
                              std::numeric_limits<size_t>::max(),
                              &key_versions));
  ASSERT_EQ(kNumInserts + kNumDeletes + kNumUpdates, key_versions.size());

  // Check non-default column family
  for (size_t i = 0; i + 1 != kNumInserts; ++i) {
    ASSERT_OK(Put(1, std::to_string(i), "value"));
  }
  for (size_t i = 0; i + 1 != kNumUpdates; ++i) {
    ASSERT_OK(Put(1, std::to_string(i), "value1"));
  }
  for (size_t i = 0; i + 1 != kNumDeletes; ++i) {
    ASSERT_OK(Delete(1, std::to_string(i)));
  }
  ASSERT_OK(GetAllKeyVersions(db_, handles_[1], Slice(), Slice(),
                              std::numeric_limits<size_t>::max(),
                              &key_versions));
  ASSERT_EQ(kNumInserts + kNumDeletes + kNumUpdates - 3, key_versions.size());
}

TEST_F(DBBasicTest, ValueTypeString) {
  KeyVersion key_version;
  // when adding new type, please also update `value_type_string_map`
  for (unsigned char i = ValueType::kTypeDeletion; i < ValueType::kTypeMaxValid;
       i++) {
    key_version.type = i;
    ASSERT_TRUE(key_version.GetTypeName() != "Invalid");
  }
}

TEST_F(DBBasicTest, MultiGetIOBufferOverrun) {
  Options options = CurrentOptions();
  Random rnd(301);
  BlockBasedTableOptions table_options;
  table_options.pin_l0_filter_and_index_blocks_in_cache = true;
  table_options.block_size = 16 * 1024;
  ASSERT_TRUE(table_options.block_size >
              BlockBasedTable::kMultiGetReadStackBufSize);
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  Reopen(options);

  std::string zero_str(128, '\0');
  for (int i = 0; i < 100; ++i) {
    // Make the value compressible. A purely random string doesn't compress
    // and the resultant data block will not be compressed
    std::string value(rnd.RandomString(128) + zero_str);
    assert(Put(Key(i), value) == Status::OK());
  }
  ASSERT_OK(Flush());

  std::vector<std::string> key_data(10);
  std::vector<Slice> keys;
  // We cannot resize a PinnableSlice vector, so just set initial size to
  // largest we think we will need
  std::vector<PinnableSlice> values(10);
  std::vector<Status> statuses;
  ReadOptions ro;

  // Warm up the cache first
  key_data.emplace_back(Key(0));
  keys.emplace_back(Slice(key_data.back()));
  key_data.emplace_back(Key(50));
  keys.emplace_back(Slice(key_data.back()));
  statuses.resize(keys.size());

  dbfull()->MultiGet(ro, dbfull()->DefaultColumnFamily(), keys.size(),
                     keys.data(), values.data(), statuses.data(), true);
}

TEST_F(DBBasicTest, IncrementalRecoveryNoCorrupt) {
  Options options = CurrentOptions();
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"pikachu", "eevee"}, options);
  size_t num_cfs = handles_.size();
  ASSERT_EQ(3, num_cfs);
  WriteOptions write_opts;
  write_opts.disableWAL = true;
  for (size_t cf = 0; cf != num_cfs; ++cf) {
    for (size_t i = 0; i != 10000; ++i) {
      std::string key_str = Key(static_cast<int>(i));
      std::string value_str = std::to_string(cf) + "_" + std::to_string(i);

      ASSERT_OK(Put(static_cast<int>(cf), key_str, value_str));
      if (0 == (i % 1000)) {
        ASSERT_OK(Flush(static_cast<int>(cf)));
      }
    }
  }
  for (size_t cf = 0; cf != num_cfs; ++cf) {
    ASSERT_OK(Flush(static_cast<int>(cf)));
  }
  Close();
  options.best_efforts_recovery = true;
  ReopenWithColumnFamilies({kDefaultColumnFamilyName, "pikachu", "eevee"},
                           options);
  num_cfs = handles_.size();
  ASSERT_EQ(3, num_cfs);
  for (size_t cf = 0; cf != num_cfs; ++cf) {
    for (int i = 0; i != 10000; ++i) {
      std::string key_str = Key(static_cast<int>(i));
      std::string expected_value_str =
          std::to_string(cf) + "_" + std::to_string(i);
      ASSERT_EQ(expected_value_str, Get(static_cast<int>(cf), key_str));
    }
  }
}

TEST_F(DBBasicTest, BestEffortsRecoveryWithVersionBuildingFailure) {
  Options options = CurrentOptions();
  DestroyAndReopen(options);
  ASSERT_OK(Put("foo", "value"));
  ASSERT_OK(Flush());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->SetCallBack(
      "VersionBuilder::CheckConsistencyBeforeReturn", [&](void* arg) {
        ASSERT_NE(nullptr, arg);
        *(reinterpret_cast<Status*>(arg)) =
            Status::Corruption("Inject corruption");
      });
  SyncPoint::GetInstance()->EnableProcessing();

  options.best_efforts_recovery = true;
  Status s = TryReopen(options);
  ASSERT_TRUE(s.IsCorruption());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

namespace {
class TableFileListener : public EventListener {
 public:
  void OnTableFileCreated(const TableFileCreationInfo& info) override {
    InstrumentedMutexLock lock(&mutex_);
    cf_to_paths_[info.cf_name].push_back(info.file_path);
  }
  std::vector<std::string>& GetFiles(const std::string& cf_name) {
    InstrumentedMutexLock lock(&mutex_);
    return cf_to_paths_[cf_name];
  }

 private:
  InstrumentedMutex mutex_;
  std::unordered_map<std::string, std::vector<std::string>> cf_to_paths_;
};
}  // anonymous namespace

TEST_F(DBBasicTest, LastSstFileNotInManifest) {
  // If the last sst file is not tracked in MANIFEST,
  // or the VersionEdit for the last sst file is not synced,
  // on recovery, the last sst file should be deleted,
  // and new sst files shouldn't reuse its file number.
  Options options = CurrentOptions();
  // This test relies on open-time cleanup of SSTs absent from the manifest.
  options.skip_delete_obsolete_files_on_db_open = false;
  DestroyAndReopen(options);
  Close();

  // Manually add a sst file.
  constexpr uint64_t kSstFileNumber = 100;
  const std::string kSstFile = MakeTableFileName(dbname_, kSstFileNumber);
  ASSERT_OK(WriteStringToFile(env_, /* data = */ "bad sst file content",
                              /* fname = */ kSstFile,
                              /* should_sync = */ true));
  ASSERT_OK(env_->FileExists(kSstFile));

  TableFileListener* listener = new TableFileListener();
  options.listeners.emplace_back(listener);
  Reopen(options);
  // kSstFile should already be deleted.
  ASSERT_TRUE(env_->FileExists(kSstFile).IsNotFound());

  ASSERT_OK(Put("k", "v"));
  ASSERT_OK(Flush());
  // New sst file should have file number > kSstFileNumber.
  std::vector<std::string>& files =
      listener->GetFiles(kDefaultColumnFamilyName);
  ASSERT_EQ(files.size(), 1);
  const std::string fname = files[0].erase(0, (dbname_ + "/").size());
  uint64_t number = 0;
  FileType type = kTableFile;
  ASSERT_TRUE(ParseFileName(fname, &number, &type));
  ASSERT_EQ(type, kTableFile);
  ASSERT_GT(number, kSstFileNumber);
}

TEST_F(DBBasicTest, RecoverWithMissingFiles) {
  Options options = CurrentOptions();
  DestroyAndReopen(options);
  TableFileListener* listener = new TableFileListener();
  // Disable auto compaction to simplify SST file name tracking.
  options.disable_auto_compactions = true;
  options.listeners.emplace_back(listener);
  CreateAndReopenWithCF({"pikachu", "eevee"}, options);
  std::vector<std::string> all_cf_names = {kDefaultColumnFamilyName, "pikachu",
                                           "eevee"};
  size_t num_cfs = handles_.size();
  ASSERT_EQ(3, num_cfs);
  for (size_t cf = 0; cf != num_cfs; ++cf) {
    ASSERT_OK(Put(static_cast<int>(cf), "a", "0_value"));
    ASSERT_OK(Flush(static_cast<int>(cf)));
    ASSERT_OK(Put(static_cast<int>(cf), "b", "0_value"));
    ASSERT_OK(Flush(static_cast<int>(cf)));
    ASSERT_OK(Put(static_cast<int>(cf), "c", "0_value"));
    ASSERT_OK(Flush(static_cast<int>(cf)));
  }

  // Delete and corrupt files
  for (size_t i = 0; i < all_cf_names.size(); ++i) {
    std::vector<std::string>& files = listener->GetFiles(all_cf_names[i]);
    ASSERT_EQ(3, files.size());
    std::string corrupted_data;
    ASSERT_OK(ReadFileToString(env_, files[files.size() - 1], &corrupted_data));
    ASSERT_OK(WriteStringToFile(
        env_, corrupted_data.substr(0, corrupted_data.size() - 2),
        files[files.size() - 1], /*should_sync=*/true));
    for (int j = static_cast<int>(files.size() - 2); j >= static_cast<int>(i);
         --j) {
      ASSERT_OK(env_->DeleteFile(files[j]));
    }
  }
  options.best_efforts_recovery = true;
  ReopenWithColumnFamilies(all_cf_names, options);
  // Verify data
  ReadOptions read_opts;
  read_opts.total_order_seek = true;
  {
    std::unique_ptr<Iterator> iter(db_->NewIterator(read_opts, handles_[0]));
    iter->SeekToFirst();
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());
    iter.reset(db_->NewIterator(read_opts, handles_[1]));
    iter->SeekToFirst();
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ("a", iter->key());
    iter->Next();
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());
    iter.reset(db_->NewIterator(read_opts, handles_[2]));
    iter->SeekToFirst();
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ("a", iter->key());
    iter->Next();
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ("b", iter->key());
    iter->Next();
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());
  }
}

TEST_F(DBBasicTest, BestEffortsRecoveryTryMultipleManifests) {
  Options options = CurrentOptions();
  options.env = env_;
  DestroyAndReopen(options);
  ASSERT_OK(Put("foo", "value0"));
  ASSERT_OK(Flush());
  Close();
  {
    // Hack by adding a new MANIFEST with high file number
    std::string garbage(10, '\0');
    ASSERT_OK(WriteStringToFile(env_, garbage, dbname_ + "/MANIFEST-001000",
                                /*should_sync=*/true));
  }
  {
    // Hack by adding a corrupted SST not referenced by any MANIFEST
    std::string garbage(10, '\0');
    ASSERT_OK(WriteStringToFile(env_, garbage, dbname_ + "/001001.sst",
                                /*should_sync=*/true));
  }

  options.best_efforts_recovery = true;

  Reopen(options);
  ASSERT_OK(Put("bar", "value"));
}

TEST_F(DBBasicTest, RecoverWithNoCurrentFile) {
  Options options = CurrentOptions();
  // Recovery must rewrite CURRENT; the rewrite is driven by the open-time
  // unreferenced-SST scan, which is skipped by default for faster opens.
  options.skip_delete_obsolete_files_on_db_open = false;
  options.env = env_;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"pikachu"}, options);
  options.best_efforts_recovery = true;
  ReopenWithColumnFamilies({kDefaultColumnFamilyName, "pikachu"}, options);
  ASSERT_EQ(2, handles_.size());
  ASSERT_OK(Put("foo", "value"));
  ASSERT_OK(Put(1, "bar", "value"));
  ASSERT_OK(Flush());
  ASSERT_OK(Flush(1));
  Close();
  ASSERT_OK(env_->DeleteFile(CurrentFileName(dbname_)));
  ReopenWithColumnFamilies({kDefaultColumnFamilyName, "pikachu"}, options);
  std::vector<std::string> cf_names;
  ASSERT_OK(DB::ListColumnFamilies(DBOptions(options), dbname_, &cf_names));
  ASSERT_EQ(2, cf_names.size());
  for (const auto& name : cf_names) {
    ASSERT_TRUE(name == kDefaultColumnFamilyName || name == "pikachu");
  }
}

TEST_F(DBBasicTest, RecoverWithNoManifest) {
  Options options = CurrentOptions();
  options.env = env_;
  DestroyAndReopen(options);
  ASSERT_OK(Put("foo", "value"));
  ASSERT_OK(Flush());
  Close();
  {
    // Delete all MANIFEST.
    std::vector<std::string> files;
    ASSERT_OK(env_->GetChildren(dbname_, &files));
    for (const auto& file : files) {
      uint64_t number = 0;
      FileType type = kWalFile;
      if (ParseFileName(file, &number, &type) && type == kDescriptorFile) {
        ASSERT_OK(env_->DeleteFile(dbname_ + "/" + file));
      }
    }
  }
  options.best_efforts_recovery = true;
  options.create_if_missing = false;
  Status s = TryReopen(options);
  ASSERT_TRUE(s.IsInvalidArgument());
  options.create_if_missing = true;
  Reopen(options);
  // Since no MANIFEST exists, best-efforts recovery creates a new, empty db.
  ASSERT_EQ("NOT_FOUND", Get("foo"));
}

TEST_F(DBBasicTest, SkipWALIfMissingTableFiles) {
  Options options = CurrentOptions();
  DestroyAndReopen(options);
  TableFileListener* listener = new TableFileListener();
  options.listeners.emplace_back(listener);
  CreateAndReopenWithCF({"pikachu"}, options);
  std::vector<std::string> kAllCfNames = {kDefaultColumnFamilyName, "pikachu"};
  size_t num_cfs = handles_.size();
  ASSERT_EQ(2, num_cfs);
  for (int cf = 0; cf < static_cast<int>(kAllCfNames.size()); ++cf) {
    ASSERT_OK(Put(cf, "a", "0_value"));
    ASSERT_OK(Flush(cf));
    ASSERT_OK(Put(cf, "b", "0_value"));
  }
  // Delete files
  for (size_t i = 0; i < kAllCfNames.size(); ++i) {
    std::vector<std::string>& files = listener->GetFiles(kAllCfNames[i]);
    ASSERT_EQ(1, files.size());
    for (int j = static_cast<int>(files.size() - 1); j >= static_cast<int>(i);
         --j) {
      ASSERT_OK(env_->DeleteFile(files[j]));
    }
  }
  options.best_efforts_recovery = true;
  ReopenWithColumnFamilies(kAllCfNames, options);
  // Verify WAL is not applied
  ReadOptions read_opts;
  read_opts.total_order_seek = true;
  std::unique_ptr<Iterator> iter(db_->NewIterator(read_opts, handles_[0]));
  iter->SeekToFirst();
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
  iter.reset(db_->NewIterator(read_opts, handles_[1]));
  iter->SeekToFirst();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ("a", iter->key());
  iter->Next();
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
}

TEST_F(DBBasicTest, DisableTrackWal) {
  // If WAL tracking was enabled, and then disabled during reopen,
  // the previously tracked WALs should be removed from MANIFEST.

  Options options = CurrentOptions();
  options.track_and_verify_wals_in_manifest = true;
  // extremely small write buffer size,
  // so that new WALs are created more frequently.
  options.write_buffer_size = 100;
  options.env = env_;
  DestroyAndReopen(options);
  for (int i = 0; i < 100; i++) {
    ASSERT_OK(Put("foo" + std::to_string(i), "value" + std::to_string(i)));
  }
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  ASSERT_OK(db_->SyncWAL());
  // Some WALs are tracked.
  ASSERT_FALSE(dbfull()->GetVersionSet()->GetWalSet().GetWals().empty());
  Close();

  // Disable WAL tracking.
  options.track_and_verify_wals_in_manifest = false;
  options.create_if_missing = false;
  ASSERT_OK(TryReopen(options));
  // Previously tracked WALs are cleared.
  ASSERT_TRUE(dbfull()->GetVersionSet()->GetWalSet().GetWals().empty());
  Close();

  // Re-enable WAL tracking again.
  options.track_and_verify_wals_in_manifest = true;
  options.create_if_missing = false;
  ASSERT_OK(TryReopen(options));
  ASSERT_TRUE(dbfull()->GetVersionSet()->GetWalSet().GetWals().empty());
  Close();
}

TEST_F(DBBasicTest, ManifestChecksumMismatch) {
  Options options = CurrentOptions();
  DestroyAndReopen(options);
  ASSERT_OK(Put("bar", "value"));
  ASSERT_OK(Flush());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->SetCallBack(
      "LogWriter::EmitPhysicalRecord:BeforeEncodeChecksum", [&](void* arg) {
        auto* crc = reinterpret_cast<uint32_t*>(arg);
        *crc = *crc + 1;
      });
  SyncPoint::GetInstance()->EnableProcessing();

  WriteOptions write_opts;
  write_opts.disableWAL = true;
  Status s = db_->Put(write_opts, "foo", "value");
  ASSERT_OK(s);
  ASSERT_OK(Flush());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_OK(Put("foo", "value1"));
  ASSERT_OK(Flush());
  s = TryReopen(options);
  ASSERT_TRUE(s.IsCorruption());
}

TEST_F(DBBasicTest, ConcurrentlyCloseDB) {
  Options options = CurrentOptions();
  DestroyAndReopen(options);
  std::vector<std::thread> workers;
  for (int i = 0; i < 10; i++) {
    workers.push_back(std::thread([&]() {
      auto s = db_->Close();
      ASSERT_OK(s);
    }));
  }
  for (auto& w : workers) {
    w.join();
  }
}

class DBBasicTestTrackWal : public DBTestBase,
                            public testing::WithParamInterface<bool> {
 public:
  DBBasicTestTrackWal()
      : DBTestBase("db_basic_test_track_wal", /*env_do_fsync=*/false) {}

  int CountWalFiles() {
    VectorLogPtr log_files;
    EXPECT_OK(dbfull()->GetSortedWalFiles(log_files));
    return static_cast<int>(log_files.size());
  };
};

TEST_P(DBBasicTestTrackWal, DoNotTrackObsoleteWal) {
  // If a WAL becomes obsolete after flushing, but is not deleted from disk yet,
  // then if SyncWAL is called afterwards, the obsolete WAL should not be
  // tracked in MANIFEST.

  Options options = CurrentOptions();
  options.create_if_missing = true;
  options.track_and_verify_wals_in_manifest = true;
  options.atomic_flush = GetParam();

  DestroyAndReopen(options);
  CreateAndReopenWithCF({"cf"}, options);
  ASSERT_EQ(handles_.size(), 2);  // default, cf
  // Do not delete WALs.
  ASSERT_OK(db_->DisableFileDeletions());
  constexpr int n = 10;
  std::vector<std::unique_ptr<LogFile>> wals(n);
  for (size_t i = 0; i < n; i++) {
    // Generate a new WAL for each key-value.
    const int cf = i % 2;
    ASSERT_OK(db_->GetCurrentWalFile(&wals[i]));
    ASSERT_OK(Put(cf, "k" + std::to_string(i), "v" + std::to_string(i)));
    ASSERT_OK(Flush({0, 1}));
  }
  ASSERT_EQ(CountWalFiles(), n);
  // Since all WALs are obsolete, no WAL should be tracked in MANIFEST.
  ASSERT_OK(db_->SyncWAL());

  // Manually delete all WALs.
  Close();
  for (const auto& wal : wals) {
    ASSERT_OK(env_->DeleteFile(LogFileName(dbname_, wal->LogNumber())));
  }

  // If SyncWAL tracks the obsolete WALs in MANIFEST,
  // reopen will fail because the WALs are missing from disk.
  ASSERT_OK(TryReopenWithColumnFamilies({"default", "cf"}, options));
  Destroy(options);
}

INSTANTIATE_TEST_CASE_P(DBBasicTestTrackWal, DBBasicTestTrackWal,
                        testing::Bool());

class DBBasicTestMultiGet : public DBTestBase {
 public:
  DBBasicTestMultiGet(std::string test_dir, int num_cfs,
                      bool uncompressed_cache, bool _compression_enabled,
                      bool _fill_cache, uint32_t compression_parallel_threads)
      : DBTestBase(test_dir, /*env_do_fsync=*/false) {
    compression_enabled_ = _compression_enabled;
    fill_cache_ = _fill_cache;

    if (uncompressed_cache) {
      std::shared_ptr<Cache> cache = NewLRUCache(1048576);
      uncompressed_cache_ = std::make_shared<MyBlockCache>(cache);
    }

    env_->count_random_reads_ = true;

    Options options = CurrentOptions();
    Random rnd(301);
    BlockBasedTableOptions table_options;

    if (compression_enabled_) {
      std::vector<CompressionType> compression_types;
      compression_types = GetSupportedCompressions();
      // Not every platform may have compression libraries available, so
      // dynamically pick based on what's available
      CompressionType tmp_type = kNoCompression;
      for (auto c_type : compression_types) {
        if (c_type != kNoCompression) {
          tmp_type = c_type;
          break;
        }
      }
      if (tmp_type != kNoCompression) {
        options.compression = tmp_type;
      } else {
        compression_enabled_ = false;
      }
    }

    table_options.block_cache = uncompressed_cache_;
    if (table_options.block_cache == nullptr) {
      table_options.no_block_cache = true;
    } else {
      table_options.pin_l0_filter_and_index_blocks_in_cache = true;
    }
    table_options.flush_block_policy_factory.reset(
        new MyFlushBlockPolicyFactory());
    options.table_factory.reset(NewBlockBasedTableFactory(table_options));
    if (!compression_enabled_) {
      options.compression = kNoCompression;
    } else {
      options.compression_opts.parallel_threads = compression_parallel_threads;
    }
    options_ = options;
    Reopen(options);

    if (num_cfs > 1) {
      for (int cf = 0; cf < num_cfs; ++cf) {
        cf_names_.emplace_back("cf" + std::to_string(cf));
      }
      CreateColumnFamilies(cf_names_, options);
      cf_names_.emplace_back("default");
    }

    std::string zero_str(128, '\0');
    for (int cf = 0; cf < num_cfs; ++cf) {
      for (int i = 0; i < 100; ++i) {
        // Make the value compressible. A purely random string doesn't compress
        // and the resultant data block will not be compressed
        values_.emplace_back(rnd.RandomString(128) + zero_str);
        assert(((num_cfs == 1) ? Put(Key(i), values_[i])
                               : Put(cf, Key(i), values_[i])) == Status::OK());
      }
      if (num_cfs == 1) {
        EXPECT_OK(Flush());
      } else {
        EXPECT_OK(dbfull()->Flush(FlushOptions(), handles_[cf]));
      }

      for (int i = 0; i < 100; ++i) {
        // block cannot gain space by compression
        uncompressable_values_.emplace_back(rnd.RandomString(256) + '\0');
        std::string tmp_key = "a" + Key(i);
        assert(((num_cfs == 1) ? Put(tmp_key, uncompressable_values_[i])
                               : Put(cf, tmp_key, uncompressable_values_[i])) ==
               Status::OK());
      }
      if (num_cfs == 1) {
        EXPECT_OK(Flush());
      } else {
        EXPECT_OK(dbfull()->Flush(FlushOptions(), handles_[cf]));
      }
    }
    // Clear compressed cache, which is always pre-populated
    if (compressed_cache_) {
      compressed_cache_->SetCapacity(0);
      compressed_cache_->SetCapacity(1048576);
    }
  }

  bool CheckValue(int i, const std::string& value) {
    if (values_[i].compare(value) == 0) {
      return true;
    }
    return false;
  }

  bool CheckUncompressableValue(int i, const std::string& value) {
    if (uncompressable_values_[i].compare(value) == 0) {
      return true;
    }
    return false;
  }

  const std::vector<std::string>& GetCFNames() const { return cf_names_; }

  int num_lookups() { return uncompressed_cache_->num_lookups(); }
  int num_found() { return uncompressed_cache_->num_found(); }
  int num_inserts() { return uncompressed_cache_->num_inserts(); }

  int num_lookups_compressed() { return compressed_cache_->num_lookups(); }
  int num_found_compressed() { return compressed_cache_->num_found(); }
  int num_inserts_compressed() { return compressed_cache_->num_inserts(); }

  bool fill_cache() { return fill_cache_; }
  bool compression_enabled() { return compression_enabled_; }
  bool has_compressed_cache() { return compressed_cache_ != nullptr; }
  bool has_uncompressed_cache() { return uncompressed_cache_ != nullptr; }
  Options get_options() { return options_; }

  static void SetUpTestCase() {}
  static void TearDownTestCase() {}

 protected:
  class MyFlushBlockPolicyFactory : public FlushBlockPolicyFactory {
   public:
    MyFlushBlockPolicyFactory() {}

    virtual const char* Name() const override {
      return "MyFlushBlockPolicyFactory";
    }

    virtual FlushBlockPolicy* NewFlushBlockPolicy(
        const BlockBasedTableOptions& /*table_options*/,
        const BlockBuilder& data_block_builder) const override {
      return new MyFlushBlockPolicy(data_block_builder);
    }
  };

  class MyFlushBlockPolicy : public FlushBlockPolicy {
   public:
    explicit MyFlushBlockPolicy(const BlockBuilder& data_block_builder)
        : num_keys_(0), data_block_builder_(data_block_builder) {}

    bool Update(const Slice& /*key*/, const Slice& /*value*/) override {
      if (data_block_builder_.empty()) {
        // First key in this block
        num_keys_ = 1;
        return false;
      }
      // Flush every 10 keys
      if (num_keys_ == 10) {
        num_keys_ = 1;
        return true;
      }
      num_keys_++;
      return false;
    }

   private:
    int num_keys_;
    const BlockBuilder& data_block_builder_;
  };

  class MyBlockCache : public CacheWrapper {
   public:
    explicit MyBlockCache(std::shared_ptr<Cache> target)
        : CacheWrapper(target),
          num_lookups_(0),
          num_found_(0),
          num_inserts_(0) {}

    const char* Name() const override { return "MyBlockCache"; }

    Status Insert(const Slice& key, Cache::ObjectPtr value,
                  const CacheItemHelper* helper, size_t charge,
                  Handle** handle = nullptr,
                  Priority priority = Priority::LOW) override {
      num_inserts_++;
      return target_->Insert(key, value, helper, charge, handle, priority);
    }

    Handle* Lookup(const Slice& key, const CacheItemHelper* helper,
                   CreateContext* create_context,
                   Priority priority = Priority::LOW,
                   Statistics* stats = nullptr) override {
      num_lookups_++;
      Handle* handle =
          target_->Lookup(key, helper, create_context, priority, stats);
      if (handle != nullptr) {
        num_found_++;
      }
      return handle;
    }

    int num_lookups() { return num_lookups_; }

    int num_found() { return num_found_; }

    int num_inserts() { return num_inserts_; }

   private:
    int num_lookups_;
    int num_found_;
    int num_inserts_;
  };

  std::shared_ptr<MyBlockCache> compressed_cache_;
  std::shared_ptr<MyBlockCache> uncompressed_cache_;
  Options options_;
  bool compression_enabled_;
  std::vector<std::string> values_;
  std::vector<std::string> uncompressable_values_;
  bool fill_cache_;
  std::vector<std::string> cf_names_;
};

class DBBasicTestWithParallelIO : public DBBasicTestMultiGet,
                                  public testing::WithParamInterface<
                                      std::tuple<bool, bool, bool, uint32_t>> {
 public:
  DBBasicTestWithParallelIO()
      : DBBasicTestMultiGet("/db_basic_test_with_parallel_io", 1,
                            std::get<0>(GetParam()), std::get<1>(GetParam()),
                            std::get<2>(GetParam()), std::get<3>(GetParam())) {}
};

TEST_P(DBBasicTestWithParallelIO, MultiGet) {
  std::vector<std::string> key_data(10);
  std::vector<Slice> keys;
  // We cannot resize a PinnableSlice vector, so just set initial size to
  // largest we think we will need
  std::vector<PinnableSlice> values(10);
  std::vector<Status> statuses;
  ReadOptions ro;
  ro.fill_cache = fill_cache();

  // Warm up the cache first
  key_data.emplace_back(Key(0));
  keys.emplace_back(Slice(key_data.back()));
  key_data.emplace_back(Key(50));
  keys.emplace_back(Slice(key_data.back()));
  statuses.resize(keys.size());

  dbfull()->MultiGet(ro, dbfull()->DefaultColumnFamily(), keys.size(),
                     keys.data(), values.data(), statuses.data(), true);
  ASSERT_TRUE(CheckValue(0, values[0].ToString()));
  ASSERT_TRUE(CheckValue(50, values[1].ToString()));

  int random_reads = env_->random_read_counter_.Read();
  key_data[0] = Key(1);
  key_data[1] = Key(51);
  keys[0] = Slice(key_data[0]);
  keys[1] = Slice(key_data[1]);
  values[0].Reset();
  values[1].Reset();
  dbfull()->MultiGet(ro, dbfull()->DefaultColumnFamily(), keys.size(),
                     keys.data(), values.data(), statuses.data(), true);
  ASSERT_TRUE(CheckValue(1, values[0].ToString()));
  ASSERT_TRUE(CheckValue(51, values[1].ToString()));

  bool read_from_cache = false;
  if (fill_cache()) {
    if (has_uncompressed_cache()) {
      read_from_cache = true;
    } else if (has_compressed_cache() && compression_enabled()) {
      read_from_cache = true;
    }
  }

  int expected_reads = random_reads + (read_from_cache ? 0 : 2);
  ASSERT_EQ(env_->random_read_counter_.Read(), expected_reads);

  keys.resize(10);
  statuses.resize(10);
  std::vector<int> key_ints{1, 2, 15, 16, 55, 81, 82, 83, 84, 85};
  for (size_t i = 0; i < key_ints.size(); ++i) {
    key_data[i] = Key(key_ints[i]);
    keys[i] = Slice(key_data[i]);
    statuses[i] = Status::OK();
    values[i].Reset();
  }
  dbfull()->MultiGet(ro, dbfull()->DefaultColumnFamily(), keys.size(),
                     keys.data(), values.data(), statuses.data(), true);
  for (size_t i = 0; i < key_ints.size(); ++i) {
    ASSERT_OK(statuses[i]);
    ASSERT_TRUE(CheckValue(key_ints[i], values[i].ToString()));
  }
  if (compression_enabled() && !has_compressed_cache()) {
    expected_reads += (read_from_cache ? 2 : 3);
  } else {
    expected_reads += (read_from_cache ? 2 : 4);
  }
  ASSERT_EQ(env_->random_read_counter_.Read(), expected_reads);

  keys.resize(10);
  statuses.resize(10);
  std::vector<int> key_uncmp{1, 2, 15, 16, 55, 81, 82, 83, 84, 85};
  for (size_t i = 0; i < key_uncmp.size(); ++i) {
    key_data[i] = "a" + Key(key_uncmp[i]);
    keys[i] = Slice(key_data[i]);
    statuses[i] = Status::OK();
    values[i].Reset();
  }
  dbfull()->MultiGet(ro, dbfull()->DefaultColumnFamily(), keys.size(),
                     keys.data(), values.data(), statuses.data(), true);
  for (size_t i = 0; i < key_uncmp.size(); ++i) {
    ASSERT_OK(statuses[i]);
    ASSERT_TRUE(CheckUncompressableValue(key_uncmp[i], values[i].ToString()));
  }
  if (compression_enabled() && !has_compressed_cache()) {
    expected_reads += (read_from_cache ? 3 : 3);
  } else {
    expected_reads += (read_from_cache ? 4 : 4);
  }
  ASSERT_EQ(env_->random_read_counter_.Read(), expected_reads);

  keys.resize(5);
  statuses.resize(5);
  std::vector<int> key_tr{1, 2, 15, 16, 55};
  for (size_t i = 0; i < key_tr.size(); ++i) {
    key_data[i] = "a" + Key(key_tr[i]);
    keys[i] = Slice(key_data[i]);
    statuses[i] = Status::OK();
    values[i].Reset();
  }
  dbfull()->MultiGet(ro, dbfull()->DefaultColumnFamily(), keys.size(),
                     keys.data(), values.data(), statuses.data(), true);
  for (size_t i = 0; i < key_tr.size(); ++i) {
    ASSERT_OK(statuses[i]);
    ASSERT_TRUE(CheckUncompressableValue(key_tr[i], values[i].ToString()));
  }
  if (compression_enabled() && !has_compressed_cache()) {
    expected_reads += (read_from_cache ? 0 : 2);
    ASSERT_EQ(env_->random_read_counter_.Read(), expected_reads);
  } else {
    if (has_uncompressed_cache()) {
      expected_reads += (read_from_cache ? 0 : 3);
      ASSERT_EQ(env_->random_read_counter_.Read(), expected_reads);
    } else {
      // A rare case, even we enable the block compression but some of data
      // blocks are not compressed due to content. If user only enable the
      // compressed cache, the uncompressed blocks will not tbe cached, and
      // block reads will be triggered. The number of reads is related to
      // the compression algorithm.
      ASSERT_TRUE(env_->random_read_counter_.Read() >= expected_reads);
    }
  }
}

TEST_P(DBBasicTestWithParallelIO, MultiGetDirectIO) {
  class FakeDirectIOEnv : public EnvWrapper {
    class FakeDirectIOSequentialFile;
    class FakeDirectIORandomAccessFile;

   public:
    FakeDirectIOEnv(Env* env) : EnvWrapper(env) {}
    static const char* kClassName() { return "FakeDirectIOEnv"; }
    const char* Name() const override { return kClassName(); }

    Status NewRandomAccessFile(const std::string& fname,
                               std::unique_ptr<RandomAccessFile>* result,
                               const EnvOptions& options) override {
      std::unique_ptr<RandomAccessFile> file;
      assert(options.use_direct_reads);
      EnvOptions opts = options;
      opts.use_direct_reads = false;
      Status s = target()->NewRandomAccessFile(fname, &file, opts);
      if (!s.ok()) {
        return s;
      }
      result->reset(new FakeDirectIORandomAccessFile(std::move(file)));
      return s;
    }

   private:
    class FakeDirectIOSequentialFile : public SequentialFileWrapper {
     public:
      FakeDirectIOSequentialFile(std::unique_ptr<SequentialFile>&& file)
          : SequentialFileWrapper(file.get()), file_(std::move(file)) {}
      ~FakeDirectIOSequentialFile() {}

      bool use_direct_io() const override { return true; }
      size_t GetRequiredBufferAlignment() const override { return 1; }

     private:
      std::unique_ptr<SequentialFile> file_;
    };

    class FakeDirectIORandomAccessFile : public RandomAccessFileWrapper {
     public:
      FakeDirectIORandomAccessFile(std::unique_ptr<RandomAccessFile>&& file)
          : RandomAccessFileWrapper(file.get()), file_(std::move(file)) {}
      ~FakeDirectIORandomAccessFile() {}

      bool use_direct_io() const override { return true; }
      size_t GetRequiredBufferAlignment() const override { return 1; }

     private:
      std::unique_ptr<RandomAccessFile> file_;
    };
  };

  std::unique_ptr<FakeDirectIOEnv> env(new FakeDirectIOEnv(env_));
  Options opts = get_options();
  opts.env = env.get();
  opts.use_direct_reads = true;
  Reopen(opts);

  std::vector<std::string> key_data(10);
  std::vector<Slice> keys;
  // We cannot resize a PinnableSlice vector, so just set initial size to
  // largest we think we will need
  std::vector<PinnableSlice> values(10);
  std::vector<Status> statuses;
  ReadOptions ro;
  ro.fill_cache = fill_cache();

  // Warm up the cache first
  key_data.emplace_back(Key(0));
  keys.emplace_back(Slice(key_data.back()));
  key_data.emplace_back(Key(50));
  keys.emplace_back(Slice(key_data.back()));
  statuses.resize(keys.size());

  dbfull()->MultiGet(ro, dbfull()->DefaultColumnFamily(), keys.size(),
                     keys.data(), values.data(), statuses.data(), true);
  ASSERT_TRUE(CheckValue(0, values[0].ToString()));
  ASSERT_TRUE(CheckValue(50, values[1].ToString()));

  int random_reads = env_->random_read_counter_.Read();
  key_data[0] = Key(1);
  key_data[1] = Key(51);
  keys[0] = Slice(key_data[0]);
  keys[1] = Slice(key_data[1]);
  values[0].Reset();
  values[1].Reset();
  if (uncompressed_cache_) {
    uncompressed_cache_->SetCapacity(0);
    uncompressed_cache_->SetCapacity(1048576);
  }
  dbfull()->MultiGet(ro, dbfull()->DefaultColumnFamily(), keys.size(),
                     keys.data(), values.data(), statuses.data(), true);
  ASSERT_TRUE(CheckValue(1, values[0].ToString()));
  ASSERT_TRUE(CheckValue(51, values[1].ToString()));

  bool read_from_cache = false;
  if (fill_cache()) {
    if (has_uncompressed_cache()) {
      read_from_cache = true;
    } else if (has_compressed_cache() && compression_enabled()) {
      read_from_cache = true;
    }
  }

  int expected_reads = random_reads;
  if (!compression_enabled() || !has_compressed_cache()) {
    expected_reads += 2;
  } else {
    expected_reads += (read_from_cache ? 0 : 2);
  }
  if (env_->random_read_counter_.Read() != expected_reads) {
    ASSERT_EQ(env_->random_read_counter_.Read(), expected_reads);
  }
  Close();
}

TEST_P(DBBasicTestWithParallelIO, MultiGetWithChecksumMismatch) {
  std::vector<std::string> key_data(10);
  std::vector<Slice> keys;
  // We cannot resize a PinnableSlice vector, so just set initial size to
  // largest we think we will need
  std::vector<PinnableSlice> values(10);
  std::vector<Status> statuses;
  int read_count = 0;
  ReadOptions ro;
  ro.fill_cache = fill_cache();

  SyncPoint::GetInstance()->SetCallBack(
      "RetrieveMultipleBlocks:VerifyChecksum", [&](void* status) {
        Status* s = static_cast<Status*>(status);
        read_count++;
        if (read_count == 2) {
          *s = Status::Corruption();
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  // Warm up the cache first
  key_data.emplace_back(Key(0));
  keys.emplace_back(Slice(key_data.back()));
  key_data.emplace_back(Key(50));
  keys.emplace_back(Slice(key_data.back()));
  statuses.resize(keys.size());

  dbfull()->MultiGet(ro, dbfull()->DefaultColumnFamily(), keys.size(),
                     keys.data(), values.data(), statuses.data(), true);
  ASSERT_TRUE(CheckValue(0, values[0].ToString()));
  // ASSERT_TRUE(CheckValue(50, values[1].ToString()));
  ASSERT_EQ(statuses[0], Status::OK());
  ASSERT_EQ(statuses[1], Status::Corruption());

  SyncPoint::GetInstance()->DisableProcessing();
}

TEST_P(DBBasicTestWithParallelIO, MultiGetWithMissingFile) {
  std::vector<std::string> key_data(10);
  std::vector<Slice> keys;
  // We cannot resize a PinnableSlice vector, so just set initial size to
  // largest we think we will need
  std::vector<PinnableSlice> values(10);
  std::vector<Status> statuses;
  ReadOptions ro;
  ro.fill_cache = fill_cache();

  SyncPoint::GetInstance()->SetCallBack(
      "TableCache::MultiGet:FindTable", [&](void* status) {
        Status* s = static_cast<Status*>(status);
        *s = Status::IOError();
      });
  // DB open will create table readers unless we reduce the table cache
  // capacity.
  // SanitizeOptions will set max_open_files to minimum of 20. Table cache
  // is allocated with max_open_files - 10 as capacity. So override
  // max_open_files to 11 so table cache capacity will become 1. This will
  // prevent file open during DB open and force the file to be opened
  // during MultiGet
  SyncPoint::GetInstance()->SetCallBack(
      "SanitizeOptions::AfterChangeMaxOpenFiles", [&](void* arg) {
        int* max_open_files = (int*)arg;
        *max_open_files = 11;
      });
  SyncPoint::GetInstance()->EnableProcessing();

  Reopen(CurrentOptions());

  // Warm up the cache first
  key_data.emplace_back(Key(0));
  keys.emplace_back(Slice(key_data.back()));
  key_data.emplace_back(Key(50));
  keys.emplace_back(Slice(key_data.back()));
  statuses.resize(keys.size());

  dbfull()->MultiGet(ro, dbfull()->DefaultColumnFamily(), keys.size(),
                     keys.data(), values.data(), statuses.data(), true);
  ASSERT_EQ(statuses[0], Status::IOError());
  ASSERT_EQ(statuses[1], Status::IOError());

  SyncPoint::GetInstance()->DisableProcessing();
}

INSTANTIATE_TEST_CASE_P(ParallelIO, DBBasicTestWithParallelIO,
                        // Params are as follows -
                        // Param 0 - Uncompressed cache enabled
                        // Param 1 - Data compression enabled
                        // Param 2 - ReadOptions::fill_cache
                        // Param 3 - CompressionOptions::parallel_threads
                        ::testing::Combine(::testing::Bool(), ::testing::Bool(),
                                           ::testing::Bool(),
                                           ::testing::Values(1, 4)));

// Forward declaration
class DeadlineFS;

class DeadlineRandomAccessFile : public FSRandomAccessFileOwnerWrapper {
 public:
  DeadlineRandomAccessFile(DeadlineFS& fs,
                           std::unique_ptr<FSRandomAccessFile>& file)
      : FSRandomAccessFileOwnerWrapper(std::move(file)), fs_(fs) {}

  IOStatus Read(uint64_t offset, size_t len, const IOOptions& opts,
                Slice* result, char* scratch,
                IODebugContext* dbg) const override;

  IOStatus MultiRead(FSReadRequest* reqs, size_t num_reqs,
                     const IOOptions& options, IODebugContext* dbg) override;

  IOStatus ReadAsync(FSReadRequest& req, const IOOptions& opts,
                     std::function<void(const FSReadRequest&, void*)> cb,
                     void* cb_arg, void** io_handle, IOHandleDeleter* del_fn,
                     IODebugContext* dbg) override;

 private:
  DeadlineFS& fs_;
  std::unique_ptr<FSRandomAccessFile> file_;
};

class DeadlineFS : public FileSystemWrapper {
 public:
  // The error_on_delay parameter specifies whether a IOStatus::TimedOut()
  // status should be returned after delaying the IO to exceed the timeout,
  // or to simply delay but return success anyway. The latter mimics the
  // behavior of PosixFileSystem, which does not enforce any timeout
  explicit DeadlineFS(SpecialEnv* env, bool error_on_delay)
      : FileSystemWrapper(env->GetFileSystem()),
        deadline_(std::chrono::microseconds::zero()),
        io_timeout_(std::chrono::microseconds::zero()),
        env_(env),
        timedout_(false),
        ignore_deadline_(false),
        error_on_delay_(error_on_delay) {}

  static const char* kClassName() { return "DeadlineFileSystem"; }
  const char* Name() const override { return kClassName(); }

  IOStatus NewRandomAccessFile(const std::string& fname,
                               const FileOptions& opts,
                               std::unique_ptr<FSRandomAccessFile>* result,
                               IODebugContext* dbg) override {
    std::unique_ptr<FSRandomAccessFile> file;
    IOStatus s = target()->NewRandomAccessFile(fname, opts, &file, dbg);
    EXPECT_OK(s);
    result->reset(new DeadlineRandomAccessFile(*this, file));

    const std::chrono::microseconds deadline = GetDeadline();
    const std::chrono::microseconds io_timeout = GetIOTimeout();
    if (deadline.count() || io_timeout.count()) {
      AssertDeadline(deadline, io_timeout, opts.io_options);
    }
    return ShouldDelay(opts.io_options);
  }

  // Set a vector of {IO counter, delay in microseconds, return status} tuples
  // that control when to inject a delay and duration of the delay
  void SetDelayTrigger(const std::chrono::microseconds deadline,
                       const std::chrono::microseconds io_timeout,
                       const int trigger) {
    delay_trigger_ = trigger;
    io_count_ = 0;
    deadline_ = deadline;
    io_timeout_ = io_timeout;
    timedout_ = false;
  }

  // Increment the IO counter and return a delay in microseconds
  IOStatus ShouldDelay(const IOOptions& opts) {
    if (timedout_) {
      return IOStatus::TimedOut();
    } else if (!deadline_.count() && !io_timeout_.count()) {
      return IOStatus::OK();
    }
    if (!ignore_deadline_ && delay_trigger_ == io_count_++) {
      env_->SleepForMicroseconds(static_cast<int>(opts.timeout.count() + 1));
      timedout_ = true;
      if (error_on_delay_) {
        return IOStatus::TimedOut();
      }
    }
    return IOStatus::OK();
  }

  const std::chrono::microseconds GetDeadline() {
    return ignore_deadline_ ? std::chrono::microseconds::zero() : deadline_;
  }

  const std::chrono::microseconds GetIOTimeout() {
    return ignore_deadline_ ? std::chrono::microseconds::zero() : io_timeout_;
  }

  bool TimedOut() { return timedout_; }

  void IgnoreDeadline(bool ignore) { ignore_deadline_ = ignore; }

  void AssertDeadline(const std::chrono::microseconds deadline,
                      const std::chrono::microseconds io_timeout,
                      const IOOptions& opts) const {
    // Give a leeway of +- 10us as it can take some time for the Get/
    // MultiGet call to reach here, in order to avoid false alarms
    std::chrono::microseconds now =
        std::chrono::microseconds(env_->NowMicros());
    std::chrono::microseconds timeout;
    if (deadline.count()) {
      timeout = deadline - now;
      if (io_timeout.count()) {
        timeout = std::min(timeout, io_timeout);
      }
    } else {
      timeout = io_timeout;
    }
    if (opts.timeout != timeout) {
      ASSERT_EQ(timeout, opts.timeout);
    }
  }

 private:
  // The number of IOs to trigger the delay after
  int delay_trigger_;
  // Current IO count
  int io_count_;
  // ReadOptions deadline for the Get/MultiGet/Iterator
  std::chrono::microseconds deadline_;
  // ReadOptions io_timeout for the Get/MultiGet/Iterator
  std::chrono::microseconds io_timeout_;
  SpecialEnv* env_;
  // Flag to indicate whether we injected a delay
  bool timedout_;
  // Temporarily ignore deadlines/timeouts
  bool ignore_deadline_;
  // Return IOStatus::TimedOut() or IOStatus::OK()
  bool error_on_delay_;
};

IOStatus DeadlineRandomAccessFile::Read(uint64_t offset, size_t len,
                                        const IOOptions& opts, Slice* result,
                                        char* scratch,
                                        IODebugContext* dbg) const {
  const std::chrono::microseconds deadline = fs_.GetDeadline();
  const std::chrono::microseconds io_timeout = fs_.GetIOTimeout();
  IOStatus s;
  if (deadline.count() || io_timeout.count()) {
    fs_.AssertDeadline(deadline, io_timeout, opts);
  }
  if (s.ok()) {
    s = FSRandomAccessFileWrapper::Read(offset, len, opts, result, scratch,
                                        dbg);
  }
  if (s.ok()) {
    s = fs_.ShouldDelay(opts);
  }
  return s;
}

IOStatus DeadlineRandomAccessFile::ReadAsync(
    FSReadRequest& req, const IOOptions& opts,
    std::function<void(const FSReadRequest&, void*)> cb, void* cb_arg,
    void** io_handle, IOHandleDeleter* del_fn, IODebugContext* dbg) {
  const std::chrono::microseconds deadline = fs_.GetDeadline();
  const std::chrono::microseconds io_timeout = fs_.GetIOTimeout();
  IOStatus s;
  if (deadline.count() || io_timeout.count()) {
    fs_.AssertDeadline(deadline, io_timeout, opts);
  }
  if (s.ok()) {
    s = FSRandomAccessFileWrapper::ReadAsync(req, opts, cb, cb_arg, io_handle,
                                             del_fn, dbg);
  }
  if (s.ok()) {
    s = fs_.ShouldDelay(opts);
  }
  return s;
}

IOStatus DeadlineRandomAccessFile::MultiRead(FSReadRequest* reqs,
                                             size_t num_reqs,
                                             const IOOptions& options,
                                             IODebugContext* dbg) {
  const std::chrono::microseconds deadline = fs_.GetDeadline();
  const std::chrono::microseconds io_timeout = fs_.GetIOTimeout();
  IOStatus s;
  if (deadline.count() || io_timeout.count()) {
    fs_.AssertDeadline(deadline, io_timeout, options);
  }
  if (s.ok()) {
    s = FSRandomAccessFileWrapper::MultiRead(reqs, num_reqs, options, dbg);
  }
  if (s.ok()) {
    s = fs_.ShouldDelay(options);
  }
  return s;
}

// A test class for intercepting random reads and injecting artificial
// delays. Used for testing the MultiGet deadline feature
class DBBasicTestMultiGetDeadline : public DBBasicTestMultiGet,
                                    public testing::WithParamInterface<bool> {
 public:
  DBBasicTestMultiGetDeadline()
      : DBBasicTestMultiGet(
            "db_basic_test_multiget_deadline" /*Test dir*/,
            10 /*# of column families*/, true /*uncompressed cache enabled*/,
            true /*compression enabled*/, true /*ReadOptions.fill_cache*/,
            1 /*# of parallel compression threads*/) {}

  inline void CheckStatus(std::vector<Status>& statuses, size_t num_ok) {
    for (size_t i = 0; i < statuses.size(); ++i) {
      if (i < num_ok) {
        EXPECT_OK(statuses[i]);
      } else {
        if (statuses[i] != Status::TimedOut()) {
          EXPECT_EQ(statuses[i], Status::TimedOut());
        }
      }
    }
  }
};

TEST_P(DBBasicTestMultiGetDeadline, MultiGetDeadlineExceeded) {
#ifndef USE_COROUTINES
  if (GetParam()) {
    ROCKSDB_GTEST_SKIP("This test requires coroutine support");
    return;
  }
#endif  // USE_COROUTINES
  std::shared_ptr<DeadlineFS> fs = std::make_shared<DeadlineFS>(env_, false);
  std::unique_ptr<Env> env(new CompositeEnvWrapper(env_, fs));
  Options options = CurrentOptions();

  std::shared_ptr<Cache> cache = NewLRUCache(1048576);
  BlockBasedTableOptions table_options;
  table_options.block_cache = cache;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  options.env = env.get();
  SetTimeElapseOnlySleepOnReopen(&options);
  ReopenWithColumnFamilies(GetCFNames(), options);

  // Test the non-batched version of MultiGet with multiple column
  // families
  std::vector<std::string> key_str;
  size_t i;
  for (i = 0; i < 5; ++i) {
    key_str.emplace_back(Key(static_cast<int>(i)));
  }
  std::vector<ColumnFamilyHandle*> cfs(key_str.size());
  ;
  std::vector<Slice> keys(key_str.size());
  std::vector<std::string> values(key_str.size());
  for (i = 0; i < key_str.size(); ++i) {
    cfs[i] = handles_[i];
    keys[i] = Slice(key_str[i].data(), key_str[i].size());
  }

  ReadOptions ro;
  ro.deadline = std::chrono::microseconds{env->NowMicros() + 10000};
  ro.async_io = GetParam();
  // Delay the first IO
  fs->SetDelayTrigger(ro.deadline, ro.io_timeout, 0);

  std::vector<Status> statuses = dbfull()->MultiGet(ro, cfs, keys, &values);
  // The first key is successful because we check after the lookup, but
  // subsequent keys fail due to deadline exceeded
  CheckStatus(statuses, 1);

  // Clear the cache
  cache->SetCapacity(0);
  cache->SetCapacity(1048576);
  // Test non-batched Multiget with multiple column families and
  // introducing an IO delay in one of the middle CFs
  key_str.clear();
  for (i = 0; i < 10; ++i) {
    key_str.emplace_back(Key(static_cast<int>(i)));
  }
  cfs.resize(key_str.size());
  keys.resize(key_str.size());
  values.resize(key_str.size());
  for (i = 0; i < key_str.size(); ++i) {
    // 2 keys per CF
    cfs[i] = handles_[i / 2];
    keys[i] = Slice(key_str[i].data(), key_str[i].size());
  }
  ro.deadline = std::chrono::microseconds{env->NowMicros() + 10000};
  fs->SetDelayTrigger(ro.deadline, ro.io_timeout, 1);
  statuses = dbfull()->MultiGet(ro, cfs, keys, &values);
  CheckStatus(statuses, 3);

  // Test batched MultiGet with an IO delay in the first data block read.
  // Both keys in the first CF should succeed as they're in the same data
  // block and would form one batch, and we check for deadline between
  // batches.
  std::vector<PinnableSlice> pin_values(keys.size());
  cache->SetCapacity(0);
  cache->SetCapacity(1048576);
  statuses.clear();
  statuses.resize(keys.size());
  ro.deadline = std::chrono::microseconds{env->NowMicros() + 10000};
  fs->SetDelayTrigger(ro.deadline, ro.io_timeout, 0);
  dbfull()->MultiGet(ro, keys.size(), cfs.data(), keys.data(),
                     pin_values.data(), statuses.data());
  CheckStatus(statuses, 2);

  // Similar to the previous one, but an IO delay in the third CF data block
  // read
  for (PinnableSlice& value : pin_values) {
    value.Reset();
  }
  cache->SetCapacity(0);
  cache->SetCapacity(1048576);
  statuses.clear();
  statuses.resize(keys.size());
  ro.deadline = std::chrono::microseconds{env->NowMicros() + 10000};
  fs->SetDelayTrigger(ro.deadline, ro.io_timeout, 2);
  dbfull()->MultiGet(ro, keys.size(), cfs.data(), keys.data(),
                     pin_values.data(), statuses.data());
  CheckStatus(statuses, 6);

  // Similar to the previous one, but an IO delay in the last but one CF
  for (PinnableSlice& value : pin_values) {
    value.Reset();
  }
  cache->SetCapacity(0);
  cache->SetCapacity(1048576);
  statuses.clear();
  statuses.resize(keys.size());
  ro.deadline = std::chrono::microseconds{env->NowMicros() + 10000};
  fs->SetDelayTrigger(ro.deadline, ro.io_timeout, 3);
  dbfull()->MultiGet(ro, keys.size(), cfs.data(), keys.data(),
                     pin_values.data(), statuses.data());
  CheckStatus(statuses, 8);

  // Test batched MultiGet with single CF and lots of keys. Inject delay
  // into the second batch of keys. As each batch is 32, the first 64 keys,
  // i.e first two batches, should succeed and the rest should time out
  for (PinnableSlice& value : pin_values) {
    value.Reset();
  }
  cache->SetCapacity(0);
  cache->SetCapacity(1048576);
  key_str.clear();
  for (i = 0; i < 100; ++i) {
    key_str.emplace_back(Key(static_cast<int>(i)));
  }
  keys.resize(key_str.size());
  pin_values.clear();
  pin_values.resize(key_str.size());
  for (i = 0; i < key_str.size(); ++i) {
    keys[i] = Slice(key_str[i].data(), key_str[i].size());
  }
  statuses.clear();
  statuses.resize(keys.size());
  ro.deadline = std::chrono::microseconds{env->NowMicros() + 10000};
  fs->SetDelayTrigger(ro.deadline, ro.io_timeout, 1);
  dbfull()->MultiGet(ro, handles_[0], keys.size(), keys.data(),
                     pin_values.data(), statuses.data());
  CheckStatus(statuses, 64);
  Close();
}

INSTANTIATE_TEST_CASE_P(DeadlineIO, DBBasicTestMultiGetDeadline,
                        ::testing::Bool());

TEST_F(DBBasicTest, ManifestWriteFailure) {
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  options.env = env_;
  DestroyAndReopen(options);
  ASSERT_OK(Put("foo", "bar"));
  ASSERT_OK(Flush());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::ProcessManifestWrites:AfterSyncManifest", [&](void* arg) {
        ASSERT_NE(nullptr, arg);
        auto* s = reinterpret_cast<Status*>(arg);
        ASSERT_OK(*s);
        // Manually overwrite return status
        *s = Status::IOError();
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(Put("key", "value"));
  ASSERT_NOK(Flush());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->EnableProcessing();
  Reopen(options);
}

TEST_F(DBBasicTest, DestroyDefaultCfHandle) {
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"pikachu"}, options);
  for (const auto* h : handles_) {
    ASSERT_NE(db_->DefaultColumnFamily(), h);
  }

  // We have two handles to the default column family. The two handles point to
  // different ColumnFamilyHandle objects.
  assert(db_->DefaultColumnFamily());
  ASSERT_EQ(0U, db_->DefaultColumnFamily()->GetID());
  assert(handles_[0]);
  ASSERT_EQ(0U, handles_[0]->GetID());

  // You can destroy handles_[...].
  for (auto* h : handles_) {
    ASSERT_OK(db_->DestroyColumnFamilyHandle(h));
  }
  handles_.clear();

  // But you should not destroy db_->DefaultColumnFamily(), since it's going to
  // be deleted in `DBImpl::CloseHelper()`. Before that, it may be used
  // elsewhere internally too.
  ColumnFamilyHandle* default_cf = db_->DefaultColumnFamily();
  ASSERT_TRUE(db_->DestroyColumnFamilyHandle(default_cf).IsInvalidArgument());
}

TEST_F(DBBasicTest, FailOpenIfLoggerCreationFail) {
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->SetCallBack(
      "rocksdb::CreateLoggerFromOptions:AfterGetPath", [&](void* arg) {
        auto* s = reinterpret_cast<Status*>(arg);
        assert(s);
        *s = Status::IOError("Injected");
      });
  SyncPoint::GetInstance()->EnableProcessing();

  Status s = TryReopen(options);
  ASSERT_EQ(nullptr, options.info_log);
  ASSERT_TRUE(s.IsIOError());

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

TEST_F(DBBasicTest, VerifyFileChecksums) {
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.env = env_;
  DestroyAndReopen(options);
  ASSERT_OK(Put("a", "value"));
  ASSERT_OK(Flush());
  ASSERT_TRUE(db_->VerifyFileChecksums(ReadOptions()).IsInvalidArgument());

  options.file_checksum_gen_factory = GetFileChecksumGenCrc32cFactory();
  Reopen(options);
  ASSERT_OK(db_->VerifyFileChecksums(ReadOptions()));

  // Write an L0 with checksum computed.
  ASSERT_OK(Put("b", "value"));
  ASSERT_OK(Flush());

  ASSERT_OK(db_->VerifyFileChecksums(ReadOptions()));

  // Does the right thing but with the wrong name -- using it should lead to an
  // error.
  class MisnamedFileChecksumGenerator : public FileChecksumGenCrc32c {
   public:
    MisnamedFileChecksumGenerator(const FileChecksumGenContext& context)
        : FileChecksumGenCrc32c(context) {}

    const char* Name() const override { return "sha1"; }
  };

  class MisnamedFileChecksumGenFactory : public FileChecksumGenCrc32cFactory {
   public:
    std::unique_ptr<FileChecksumGenerator> CreateFileChecksumGenerator(
        const FileChecksumGenContext& context) override {
      return std::unique_ptr<FileChecksumGenerator>(
          new MisnamedFileChecksumGenerator(context));
    }
  };

  options.file_checksum_gen_factory.reset(new MisnamedFileChecksumGenFactory());
  Reopen(options);
  ASSERT_TRUE(db_->VerifyFileChecksums(ReadOptions()).IsInvalidArgument());
}

TEST_F(DBBasicTest, VerifyFileChecksumsReadahead) {
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.env = env_;
  options.file_checksum_gen_factory = GetFileChecksumGenCrc32cFactory();
  DestroyAndReopen(options);

  Random rnd(301);
  int alignment = 256 * 1024;
  for (int i = 0; i < 16; ++i) {
    ASSERT_OK(Put("key" + std::to_string(i), rnd.RandomString(alignment)));
  }
  ASSERT_OK(Flush());

  std::vector<std::string> filenames;
  int sst_cnt = 0;
  std::string sst_name;
  uint64_t sst_size;
  uint64_t number;
  FileType type;
  ASSERT_OK(env_->GetChildren(dbname_, &filenames));
  for (auto name : filenames) {
    if (ParseFileName(name, &number, &type)) {
      if (type == kTableFile) {
        sst_cnt++;
        sst_name = name;
      }
    }
  }
  ASSERT_EQ(sst_cnt, 1);
  ASSERT_OK(env_->GetFileSize(dbname_ + '/' + sst_name, &sst_size));

  bool last_read = false;
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->SetCallBack(
      "GenerateOneFileChecksum::Chunk:0", [&](void* /*arg*/) {
        if (env_->random_read_bytes_counter_.load() == sst_size) {
          EXPECT_FALSE(last_read);
          last_read = true;
        } else {
          ASSERT_EQ(env_->random_read_bytes_counter_.load() & (alignment - 1),
                    0);
        }
      });
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->EnableProcessing();
  env_->count_random_reads_ = true;
  env_->random_read_bytes_counter_ = 0;
  env_->random_read_counter_.Reset();

  ReadOptions ro;
  ro.readahead_size = alignment;
  ASSERT_OK(db_->VerifyFileChecksums(ro));
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->DisableProcessing();
  ASSERT_TRUE(last_read);
  ASSERT_EQ(env_->random_read_counter_.Read(),
            (sst_size + alignment - 1) / (alignment));
}

// TODO: re-enable after we provide finer-grained control for WAL tracking to
// meet the needs of different use cases, durability levels and recovery modes.
TEST_F(DBBasicTest, DISABLED_ManualWalSync) {
  Options options = CurrentOptions();
  options.track_and_verify_wals_in_manifest = true;
  options.wal_recovery_mode = WALRecoveryMode::kAbsoluteConsistency;
  DestroyAndReopen(options);

  ASSERT_OK(Put("x", "y"));
  // This does not create a new WAL.
  ASSERT_OK(db_->SyncWAL());
  EXPECT_FALSE(dbfull()->GetVersionSet()->GetWalSet().GetWals().empty());

  std::unique_ptr<LogFile> wal;
  Status s = db_->GetCurrentWalFile(&wal);
  ASSERT_OK(s);
  Close();

  EXPECT_OK(env_->DeleteFile(LogFileName(dbname_, wal->LogNumber())));

  ASSERT_TRUE(TryReopen(options).IsCorruption());
}

// A test class for intercepting random reads and injecting artificial
// delays. Used for testing the deadline/timeout feature
class DBBasicTestDeadline
    : public DBBasicTest,
      public testing::WithParamInterface<std::tuple<bool, bool>> {};

TEST_P(DBBasicTestDeadline, PointLookupDeadline) {
  std::shared_ptr<DeadlineFS> fs = std::make_shared<DeadlineFS>(env_, true);
  std::unique_ptr<Env> env(new CompositeEnvWrapper(env_, fs));
  bool set_deadline = std::get<0>(GetParam());
  bool set_timeout = std::get<1>(GetParam());

  for (int option_config = kDefault; option_config < kEnd; ++option_config) {
    if (ShouldSkipOptions(option_config, kSkipPlainTable | kSkipMmapReads)) {
      continue;
    }
    option_config_ = option_config;
    Options options = CurrentOptions();
    if (options.use_direct_reads) {
      continue;
    }
    options.env = env.get();
    options.disable_auto_compactions = true;
    Cache* block_cache = nullptr;
    // Fileter block reads currently don't cause the request to get
    // aborted on a read timeout, so its possible those block reads
    // may get issued even if the deadline is past
    SyncPoint::GetInstance()->SetCallBack(
        "BlockBasedTable::Get:BeforeFilterMatch",
        [&](void* /*arg*/) { fs->IgnoreDeadline(true); });
    SyncPoint::GetInstance()->SetCallBack(
        "BlockBasedTable::Get:AfterFilterMatch",
        [&](void* /*arg*/) { fs->IgnoreDeadline(false); });
    // DB open will create table readers unless we reduce the table cache
    // capacity.
    // SanitizeOptions will set max_open_files to minimum of 20. Table cache
    // is allocated with max_open_files - 10 as capacity. So override
    // max_open_files to 11 so table cache capacity will become 1. This will
    // prevent file open during DB open and force the file to be opened
    // during MultiGet
    SyncPoint::GetInstance()->SetCallBack(
        "SanitizeOptions::AfterChangeMaxOpenFiles", [&](void* arg) {
          int* max_open_files = (int*)arg;
          *max_open_files = 11;
        });
    SyncPoint::GetInstance()->EnableProcessing();

    SetTimeElapseOnlySleepOnReopen(&options);
    Reopen(options);

    if (options.table_factory) {
      block_cache = options.table_factory->GetOptions<Cache>(
          TableFactory::kBlockCacheOpts());
    }

    Random rnd(301);
    for (int i = 0; i < 400; ++i) {
      std::string key = "k" + std::to_string(i);
      ASSERT_OK(Put(key, rnd.RandomString(100)));
    }
    ASSERT_OK(Flush());

    bool timedout = true;
    // A timeout will be forced when the IO counter reaches this value
    int io_deadline_trigger = 0;
    // Keep incrementing io_deadline_trigger and call Get() until there is an
    // iteration that doesn't cause a timeout. This ensures that we cover
    // all file reads in the point lookup path that can potentially timeout
    // and cause the Get() to fail.
    while (timedout) {
      ReadOptions ro;
      if (set_deadline) {
        ro.deadline = std::chrono::microseconds{env->NowMicros() + 10000};
      }
      if (set_timeout) {
        ro.io_timeout = std::chrono::microseconds{5000};
      }
      fs->SetDelayTrigger(ro.deadline, ro.io_timeout, io_deadline_trigger);

      block_cache->SetCapacity(0);
      block_cache->SetCapacity(1048576);

      std::string value;
      Status s = dbfull()->Get(ro, "k50", &value);
      if (fs->TimedOut()) {
        ASSERT_EQ(s, Status::TimedOut());
      } else {
        timedout = false;
        ASSERT_OK(s);
      }
      io_deadline_trigger++;
    }
    // Reset the delay sequence in order to avoid false alarms during Reopen
    fs->SetDelayTrigger(std::chrono::microseconds::zero(),
                        std::chrono::microseconds::zero(), 0);
  }
  Close();
}

TEST_P(DBBasicTestDeadline, IteratorDeadline) {
  std::shared_ptr<DeadlineFS> fs = std::make_shared<DeadlineFS>(env_, true);
  std::unique_ptr<Env> env(new CompositeEnvWrapper(env_, fs));
  bool set_deadline = std::get<0>(GetParam());
  bool set_timeout = std::get<1>(GetParam());

  for (int option_config = kDefault; option_config < kEnd; ++option_config) {
    if (ShouldSkipOptions(option_config, kSkipPlainTable | kSkipMmapReads)) {
      continue;
    }
    Options options = CurrentOptions();
    if (options.use_direct_reads) {
      continue;
    }
    options.env = env.get();
    options.disable_auto_compactions = true;
    Cache* block_cache = nullptr;
    // DB open will create table readers unless we reduce the table cache
    // capacity.
    // SanitizeOptions will set max_open_files to minimum of 20. Table cache
    // is allocated with max_open_files - 10 as capacity. So override
    // max_open_files to 11 so table cache capacity will become 1. This will
    // prevent file open during DB open and force the file to be opened
    // during MultiGet
    SyncPoint::GetInstance()->SetCallBack(
        "SanitizeOptions::AfterChangeMaxOpenFiles", [&](void* arg) {
          int* max_open_files = (int*)arg;
          *max_open_files = 11;
        });
    SyncPoint::GetInstance()->EnableProcessing();

    SetTimeElapseOnlySleepOnReopen(&options);
    Reopen(options);

    if (options.table_factory) {
      block_cache = options.table_factory->GetOptions<Cache>(
          TableFactory::kBlockCacheOpts());
    }

    Random rnd(301);
    for (int i = 0; i < 400; ++i) {
      std::string key = "k" + std::to_string(i);
      ASSERT_OK(Put(key, rnd.RandomString(100)));
    }
    ASSERT_OK(Flush());

    bool timedout = true;
    // A timeout will be forced when the IO counter reaches this value
    int io_deadline_trigger = 0;
    // Keep incrementing io_deadline_trigger and call Get() until there is an
    // iteration that doesn't cause a timeout. This ensures that we cover
    // all file reads in the point lookup path that can potentially timeout
    while (timedout) {
      ReadOptions ro;
      if (set_deadline) {
        ro.deadline = std::chrono::microseconds{env->NowMicros() + 10000};
      }
      if (set_timeout) {
        ro.io_timeout = std::chrono::microseconds{5000};
      }
      fs->SetDelayTrigger(ro.deadline, ro.io_timeout, io_deadline_trigger);

      block_cache->SetCapacity(0);
      block_cache->SetCapacity(1048576);

      Iterator* iter = dbfull()->NewIterator(ro);
      int count = 0;
      iter->Seek("k50");
      while (iter->Valid() && count++ < 100) {
        iter->Next();
      }
      if (fs->TimedOut()) {
        ASSERT_FALSE(iter->Valid());
        ASSERT_EQ(iter->status(), Status::TimedOut());
      } else {
        timedout = false;
        ASSERT_OK(iter->status());
      }
      delete iter;
      io_deadline_trigger++;
    }
    // Reset the delay sequence in order to avoid false alarms during Reopen
    fs->SetDelayTrigger(std::chrono::microseconds::zero(),
                        std::chrono::microseconds::zero(), 0);
  }
  Close();
}

TEST_F(DBBasicTest, DataBlockPointHashKVPackSnapshotReads) {
  test::NativeKVPackComparator comparator(false);
  Options options;
  options.create_if_missing = true;
  options.comparator = &comparator;
  options.env = env_;
  options.compression = kNoCompression;
  options.disable_auto_compactions = true;
  options.write_buffer_size = 32U << 10;
  options.target_file_size_base = 64U << 10;
  BlockBasedTableOptions table;
  table.block_size = 256;
  table.enable_data_block_point_hash = true;
  table.filter_policy.reset(NewBloomFilterPolicy(10, false));
  options.table_factory.reset(NewBlockBasedTableFactory(table));
  DestroyAndReopen(options);
  NativePointSyncGuard sync_guard;
  unsigned hits = 0;
  SyncPoint::GetInstance()->SetCallBack("DataBlockIter::PointIndexHit",
                                        [&](void*) { ++hits; });
  SyncPoint::GetInstance()->EnableProcessing();

  const auto key = [&](uint32_t domain, uint32_t number) {
    return test::NativeKVPackComparator::Pack(
        1 + domain, test::KVPackPointComparator::kAll, number);
  };
  const auto put = [&](uint32_t tag) {
    for (uint32_t domain = 0; domain < 32; ++domain) {
      for (uint32_t number = 0; number < 40; ++number) {
        ASSERT_OK(db_->Put(WriteOptions(), key(domain, number),
                           std::to_string(tag) + ":" + std::to_string(number)));
      }
    }
  };
  put(1);
  const Snapshot* snapshot = db_->GetSnapshot();
  auto release = MakeScopeGuard([&] { db_->ReleaseSnapshot(snapshot); });
  put(2);
  // Both versions of each key are flushed into one SST, so a snapshot read
  // must advance past versions newer than the snapshot inside the same data
  // block when the point index jumps directly to the newest entry.
  ASSERT_OK(Flush());

  ReadOptions snapshot_read;
  snapshot_read.snapshot = snapshot;
  for (uint32_t domain = 0; domain < 32; ++domain) {
    for (uint32_t number = 0; number < 40; ++number) {
      std::string value;
      ASSERT_OK(db_->Get(ReadOptions(), key(domain, number), &value));
      ASSERT_EQ("2:" + std::to_string(number), value);
      ASSERT_OK(db_->Get(snapshot_read, key(domain, number), &value));
      ASSERT_EQ("1:" + std::to_string(number), value);
    }
  }
  std::string missing;
  ASSERT_TRUE(db_->Get(ReadOptions(), key(100, 0), &missing).IsNotFound());
  ASSERT_TRUE(db_->Get(snapshot_read, key(100, 0), &missing).IsNotFound());

  std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
  iter->Seek(key(3, 7));
  ASSERT_TRUE(iter->Valid());
  iter->SeekForPrev(key(3, 7));
  ASSERT_TRUE(iter->Valid());
  ASSERT_GT(hits, 0U);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

TEST_F(DBBasicTest, DataBlockPointHashWithoutDeltaEncoding) {
  test::NativeKVPackComparator comparator(false);
  Options options;
  options.create_if_missing = true;
  options.comparator = &comparator;
  options.env = env_;
  options.compression = kNoCompression;
  options.disable_auto_compactions = true;
  options.write_buffer_size = 32U << 10;
  BlockBasedTableOptions table;
  table.block_size = 256;
  table.use_delta_encoding = false;
  table.enable_data_block_point_hash = true;
  options.table_factory.reset(NewBlockBasedTableFactory(table));
  DestroyAndReopen(options);

  const auto key = [](uint32_t domain, uint32_t number) {
    return test::NativeKVPackComparator::Pack(
        1 + domain, test::KVPackPointComparator::kAll, number);
  };
  for (uint32_t domain = 0; domain < 16; ++domain) {
    for (uint32_t number = 0; number < 32; ++number) {
      ASSERT_OK(db_->Put(WriteOptions(), key(domain, number), "old"));
    }
  }
  const Snapshot* snapshot = db_->GetSnapshot();
  auto release = MakeScopeGuard([&] { db_->ReleaseSnapshot(snapshot); });
  for (uint32_t domain = 0; domain < 16; ++domain) {
    for (uint32_t number = 0; number < 32; ++number) {
      ASSERT_OK(db_->Put(WriteOptions(), key(domain, number), "new"));
    }
  }
  ASSERT_OK(Flush());

  ReadOptions snapshot_read;
  snapshot_read.snapshot = snapshot;
  for (uint32_t domain = 0; domain < 16; ++domain) {
    for (uint32_t number = 0; number < 32; ++number) {
      std::string value;
      ASSERT_OK(db_->Get(ReadOptions(), key(domain, number), &value));
      ASSERT_EQ("new", value) << domain << ":" << number;
      ASSERT_OK(db_->Get(snapshot_read, key(domain, number), &value));
      ASSERT_EQ("old", value) << domain << ":" << number;
    }
  }
}

TEST_F(DBBasicTest, CudescBlockFenceSplitVersions) {
  auto options = NativePointOptions();
  options.env = env_;
  options.enable_cudesc_cf_cu_file_route = true;
  options.enable_cudesc_cf_cu_block_route = true;
  options.cudesc_cf_cache_index_and_filter_blocks = true;
  options.write_buffer_size = 1U << 20;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"cudesc", "control"}, options);
  ColumnFamilyHandle* data = handles_[1];
  ColumnFamilyHandle* control = handles_[2];

  unsigned block_built = 0;
  NativePointSyncGuard guard;
  SyncPoint::GetInstance()->SetCallBack(
      "BlockBasedTable::CudescBlockFenceBuilt", [&](void*) { ++block_built; });
  SyncPoint::GetInstance()->EnableProcessing();

  // Large versions of one user key force every data block to end with the
  // same user key, which makes the INDEX carry sequence-bearing keys. The
  // block directory must extract the 24-byte user key and return every block
  // that can hold a version.
  const std::string k = CudescWireTestKey(5, 1234);
  std::vector<const Snapshot*> snapshots;
  constexpr uint32_t kVersions = 5;
  const std::string filler(700, 'x');
  const auto value_for = [&](uint32_t i) {
    return "v:" + std::to_string(i) + filler;
  };
  for (uint32_t i = 0; i < kVersions; ++i) {
    ASSERT_OK(db_->Put(WriteOptions(), data, k, value_for(i)));
    ASSERT_OK(db_->Put(WriteOptions(), control, k, value_for(i)));
    snapshots.push_back(db_->GetSnapshot());
  }
  ASSERT_OK(Flush(1));
  ASSERT_OK(Flush(2));
  // A block boundary that splits versions makes the INDEX keep sequence
  // numbers. Verify that this test really covers that shape.
  TablePropertiesCollection properties;
  ASSERT_OK(db_->GetPropertiesOfAllTables(data, &properties));
  bool sequence_bearing_index = false;
  for (const auto& table : properties) {
    sequence_bearing_index |= table.second->index_key_is_user_key == 0;
  }
  ASSERT_TRUE(sequence_bearing_index);

  std::string actual, expected;
  ASSERT_OK(db_->Get(ReadOptions(), data, k, &actual));
  ASSERT_EQ(actual, value_for(kVersions - 1));
  for (uint32_t i : {0U, 1U, 3U, 4U}) {
    ReadOptions snapshot_read;
    snapshot_read.snapshot = snapshots[i];
    ASSERT_OK(db_->Get(snapshot_read, data, k, &actual));
    ASSERT_OK(db_->Get(snapshot_read, control, k, &expected));
    ASSERT_EQ(actual, expected) << i;
    ASSERT_EQ(actual, value_for(i)) << i;
  }

  ASSERT_OK(db_->Delete(WriteOptions(), data, k));
  ASSERT_OK(db_->Delete(WriteOptions(), control, k));
  ASSERT_OK(Flush(1));
  ASSERT_OK(Flush(2));
  ASSERT_TRUE(db_->Get(ReadOptions(), data, k, &actual).IsNotFound());
  ReadOptions snapshot_read;
  snapshot_read.snapshot = snapshots.back();
  ASSERT_OK(db_->Get(snapshot_read, data, k, &actual));
  ASSERT_EQ(actual, value_for(kVersions - 1));
  for (const Snapshot* snapshot : snapshots) {
    db_->ReleaseSnapshot(snapshot);
  }
  ASSERT_GT(block_built, 0U);
}

TEST(CudescBlockFenceTest, ColumnDirectoryDenseSparseAndUint32Edges) {
  const auto key = [](uint32_t column, uint32_t cu) {
    std::string k(24, '\0');
    for (unsigned i = 0; i < 4; ++i) {
      k[16 + i] = static_cast<char>(column >> (24 - i * 8));
      k[20 + i] = static_cast<char>(cu >> (24 - i * 8));
    }
    return k;
  };
  for (const std::vector<uint32_t>& columns :
       {std::vector<uint32_t>{0, 1, 2, 3, 4},
        std::vector<uint32_t>{1, 3, 5, 100},
        std::vector<uint32_t>{UINT32_MAX - 2, UINT32_MAX - 1, UINT32_MAX}}) {
    CudescBlockFenceBuilder builder;
    builder.Reset();
    CudescCuFileRoute route;
    route.built = true;
    route.levels.resize(1);
    auto& level = route.levels[0];
    level.single_relation = true;
    std::vector<InternalKey> smallest, largest;
    std::vector<FdWithKeyRange> files(columns.size());
    smallest.reserve(columns.size());
    largest.reserve(columns.size());
    for (size_t i = 0; i < columns.size(); ++i) {
      const auto column = columns[i];
      ASSERT_TRUE(builder.AddBlock(key(column, 9), BlockHandle(2 * i + 1, 1)));
      ASSERT_TRUE(builder.AddBlock(key(column, 19), BlockHandle(2 * i + 2, 1)));
      CudescCuLevelRoute::ColumnRange range;
      const auto prefix = key(column, 0);
      std::copy_n(prefix.data(), 20, range.column.begin());
      range.column_id = column;
      range.first_entry = static_cast<uint32_t>(i);
      range.entry_count = 1;
      range.disjoint = true;
      level.columns.push_back(range);
      CudescCuRouteEntry entry;
      entry.column = range.column;
      entry.max_cu = 19;
      entry.file_index = static_cast<uint32_t>(i);
      level.entries.push_back(entry);
      level.min_cus.push_back(0);
      level.max_cus.push_back(19);
      smallest.emplace_back(key(column, 0), kMaxSequenceNumber, kTypeValue);
      largest.emplace_back(key(column, 19), 0, kTypeValue);
      files[i].smallest_key = smallest.back().Encode();
      files[i].largest_key = largest.back().Encode();
    }
    level.files = files.data();
    level.num_files = files.size();
    auto fence = builder.Finish();
    ASSERT_NE(fence, nullptr);
    std::vector<uint32_t> queries{0, 1, 2, 3, 4, 5, 6, 99, 100, 101,
                                  UINT32_MAX - 3, UINT32_MAX};
    queries.insert(queries.end(), columns.begin(), columns.end());
    for (uint32_t column : queries) {
      const auto found = std::find(columns.begin(), columns.end(), column);
      const bool present = found != columns.end();
      const auto index = static_cast<uint32_t>(found - columns.begin());
      autovector<uint32_t, 8> point, scan;
      ASSERT_TRUE(route.PointFiles(0, key(column, 15), &point));
      ASSERT_TRUE(route.RangeFiles(0, key(column, 10), key(column, 18), 10, 18,
                                   &scan));
      ASSERT_EQ(point.size(), present ? 1U : 0U) << column;
      ASSERT_EQ(scan.size(), point.size()) << column;
      if (present) {
        EXPECT_EQ(point[0], index);
        EXPECT_EQ(scan[0], index);
      }
      // Force the generic 20-byte comparator as an independent directory
      // oracle, keeping the exact same file metadata and candidate bounds.
      level.single_relation = false;
      autovector<uint32_t, 8> generic;
      ASSERT_TRUE(route.PointFiles(0, key(column, 15), &generic));
      ASSERT_EQ(std::vector<uint32_t>(point.begin(), point.end()),
                std::vector<uint32_t>(generic.begin(), generic.end()));
      level.single_relation = true;
      BlockHandle handles[8];
      uint32_t count = 0;
      const auto result = fence->Lookup(key(column, 15), handles, 8, &count);
      if (present) {
        ASSERT_EQ(result, CudescBlockFence::Result::kMatch) << column;
        ASSERT_EQ(count, 1U);
        EXPECT_EQ(handles[0].offset(), 2 * index + 2);
      } else {
        EXPECT_NE(result, CudescBlockFence::Result::kMatch) << column;
      }
    }
  }
}

TEST(CudescBlockFenceTest, BoundaryModel) {
  const auto key = [](uint32_t column, uint32_t cu) {
    std::string k(24, '\0');
    const auto put32 = [&](size_t offset, uint32_t value) {
      for (int shift = 24; shift >= 0; shift -= 8) {
        k[offset++] = static_cast<char>(value >> shift);
      }
    };
    put32(16, column);
    put32(20, cu);
    return k;
  };
  CudescBlockFenceBuilder builder;
  builder.Reset();
  // col1: blocks [0,9], [9,19]
  ASSERT_TRUE(builder.AddBlock(key(1, 9), BlockHandle(1, 10)));
  ASSERT_TRUE(builder.AddBlock(key(1, 19), BlockHandle(2, 10)));
  // A block ends in col2 CU9. Its col1 fragment starts at CU19 at the
  // earliest, and its col2 fragment ends at CU9.
  ASSERT_TRUE(builder.AddBlock(key(2, 9), BlockHandle(3, 10)));
  // col2 routed block [9,19]
  ASSERT_TRUE(builder.AddBlock(key(2, 19), BlockHandle(4, 10)));
  // A block leaves col2 and ends in col5 CU9.
  ASSERT_TRUE(builder.AddBlock(key(5, 9), BlockHandle(5, 10)));
  // col5 routed block [9,19]
  ASSERT_TRUE(builder.AddBlock(key(5, 19), BlockHandle(6, 10)));
  std::unique_ptr<CudescBlockFence> fence = builder.Finish();
  ASSERT_NE(fence, nullptr);

  const auto check =
      [&](uint32_t column, uint32_t cu, CudescBlockFence::Result expected,
          std::vector<uint64_t> expected_offsets, uint32_t max_handles = 8) {
        BlockHandle handles[8];
        uint32_t count = 0;
        const CudescBlockFence::Result result =
            fence->Lookup(key(column, cu), handles, max_handles, &count);
        ASSERT_EQ(result, expected) << column << ":" << cu;
        if (expected == CudescBlockFence::Result::kMatch) {
          ASSERT_EQ(count, expected_offsets.size()) << column << ":" << cu;
          for (size_t i = 0; i < expected_offsets.size(); ++i) {
            EXPECT_EQ(handles[i].offset(), expected_offsets[i])
                << column << ":" << cu << ":" << i;
          }
        } else {
          ASSERT_EQ(count, 0U);
        }
      };

  check(1, 0, CudescBlockFence::Result::kMatch, {1});
  // CU9 can be split across the block boundary for multiple versions.
  check(1, 9, CudescBlockFence::Result::kMatch, {1, 2});
  check(1, 10, CudescBlockFence::Result::kMatch, {2});
  check(1, 18, CudescBlockFence::Result::kMatch, {2});
  // The cross block may still contain col1 CUs at or above 19, including a
  // split version of the routed block's last user key.
  check(1, 19, CudescBlockFence::Result::kFallback, {});
  check(1, 20, CudescBlockFence::Result::kFallback, {});
  // The entering cross block may contain any col2 CU up to 9.
  check(2, 0, CudescBlockFence::Result::kFallback, {});
  check(2, 9, CudescBlockFence::Result::kFallback, {});
  check(2, 10, CudescBlockFence::Result::kMatch, {4});
  check(2, 18, CudescBlockFence::Result::kMatch, {4});
  // The leaving cross block may contain any col2 CU at or above 19, including
  // a split version of the routed block's last user key.
  check(2, 19, CudescBlockFence::Result::kFallback, {});
  check(2, 20, CudescBlockFence::Result::kFallback, {});
  check(3, 0, CudescBlockFence::Result::kFallback, {});
  check(3, 100, CudescBlockFence::Result::kFallback, {});
  check(4, 0, CudescBlockFence::Result::kFallback, {});
  check(5, 0, CudescBlockFence::Result::kFallback, {});
  check(5, 10, CudescBlockFence::Result::kMatch, {6});
  check(5, 19, CudescBlockFence::Result::kMatch, {6});
  check(5, 20, CudescBlockFence::Result::kNoMatch, {});
  // The first block may start in an earlier column.
  check(0, 0, CudescBlockFence::Result::kFallback, {});
  check(6, 0, CudescBlockFence::Result::kNoMatch, {});
  // Exceeding the caller's bounded output falls back instead of truncating.
  check(1, 9, CudescBlockFence::Result::kFallback, {}, 1);

  CudescBlockFenceBuilder bad;
  bad.Reset();
  ASSERT_TRUE(bad.AddBlock(key(2, 0), BlockHandle(1, 1)));
  ASSERT_FALSE(bad.AddBlock(key(1, 0), BlockHandle(2, 1)));
  ASSERT_EQ(bad.Finish(), nullptr);
  CudescBlockFenceBuilder short_key;
  short_key.Reset();
  ASSERT_FALSE(short_key.AddBlock(Slice("short", 5), BlockHandle(1, 1)));
  ASSERT_EQ(short_key.Finish(), nullptr);
}

TEST(CudescBlockFenceTest, DenseCuBucketDirectory) {
  const auto key = [](uint32_t column, uint32_t cu) {
    std::string k(24, '\0');
    const auto put32 = [&](size_t offset, uint32_t value) {
      for (int shift = 24; shift >= 0; shift -= 8) {
        k[offset++] = static_cast<char>(value >> shift);
      }
    };
    put32(16, column);
    put32(20, cu);
    return k;
  };
  CudescBlockFenceBuilder builder;
  builder.Reset();
  // 4096 blocks, each spanning [2*i-1, 2*i+1] (the first starts at 0). The CU
  // range is dense enough to build the two-level bucket directory; even CUs
  // hit exactly one block while odd CUs are the split-version boundaries.
  constexpr uint32_t kBlocks = 4096;
  for (uint32_t i = 0; i < kBlocks; ++i) {
    ASSERT_TRUE(builder.AddBlock(key(7, 2 * i + 1), BlockHandle(i + 1, 1)));
  }
  std::unique_ptr<CudescBlockFence> fence = builder.Finish();
  ASSERT_NE(fence, nullptr);

  BlockHandle handles[8];
  uint32_t count = 0;
  ASSERT_EQ(fence->Lookup(key(7, 0), handles, 8, &count),
            CudescBlockFence::Result::kMatch);
  ASSERT_EQ(count, 1U);
  EXPECT_EQ(handles[0].offset(), 1U);

  ASSERT_EQ(fence->Lookup(key(7, 2), handles, 8, &count),
            CudescBlockFence::Result::kMatch);
  ASSERT_EQ(count, 1U);
  EXPECT_EQ(handles[0].offset(), 2U);

  // Every even CU maps to one exact block across all buckets.
  for (uint32_t cu = 4; cu < 2 * kBlocks; cu += 2) {
    ASSERT_EQ(fence->Lookup(key(7, cu), handles, 8, &count),
              CudescBlockFence::Result::kMatch)
        << cu;
    ASSERT_EQ(count, 1U) << cu;
    EXPECT_EQ(handles[0].offset(), cu / 2 + 1) << cu;
  }

  // Odd CUs are at block boundaries and may have versions in both neighbors.
  ASSERT_EQ(fence->Lookup(key(7, 3), handles, 8, &count),
            CudescBlockFence::Result::kMatch);
  ASSERT_EQ(count, 2U);
  EXPECT_EQ(handles[0].offset(), 2U);
  EXPECT_EQ(handles[1].offset(), 3U);

  // The dense table must not turn out-of-range CUs into matches.
  ASSERT_EQ(fence->Lookup(key(7, 2 * kBlocks), handles, 8, &count),
            CudescBlockFence::Result::kNoMatch);
  ASSERT_EQ(count, 0U);
  ASSERT_EQ(fence->Lookup(key(7, 100000), handles, 8, &count),
            CudescBlockFence::Result::kNoMatch);
  ASSERT_EQ(count, 0U);

  // A second column without routed blocks still falls back as before.
  CudescBlockFenceBuilder with_other;
  with_other.Reset();
  for (uint32_t i = 0; i < kBlocks; ++i) {
    ASSERT_TRUE(
        with_other.AddBlock(key(7, 2 * i + 1), BlockHandle(i + 1, 1)));
  }
  ASSERT_TRUE(with_other.AddBlock(key(8, 9), BlockHandle(kBlocks + 1, 1)));
  std::unique_ptr<CudescBlockFence> other = with_other.Finish();
  ASSERT_NE(other, nullptr);
  ASSERT_EQ(other->Lookup(key(8, 0), handles, 8, &count),
            CudescBlockFence::Result::kFallback);
  ASSERT_EQ(count, 0U);
  ASSERT_EQ(other->Lookup(key(9, 0), handles, 8, &count),
            CudescBlockFence::Result::kNoMatch);
  ASSERT_EQ(count, 0U);
}

TEST_F(DBBasicTest, IndexCfFileLocationFastPaths) {
  auto options = NativePointOptions();
  options.env = env_;
  options.enable_index_cf_acceleration = true;
  options.index_cf_cache_index_and_filter_blocks = true;
  options.enable_index_cudesc_l0_interval_route = true;
  options.enable_index_cudesc_level_route = true;
  options.enable_index_cf_l0_filter_first = true;
  options.max_open_files = -1;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"index", "control"}, options);

  ColumnFamilyHandle* data_cf = handles_[1];
  ColumnFamilyHandle* control_cf = handles_[2];
  NativePointSyncGuard sync_guard;
  unsigned filter_skips = 0;
  unsigned point_candidates = 0;
  SyncPoint::GetInstance()->SetCallBack("L0IntervalRoute::PointCandidates",
                                        [&](void*) { ++point_candidates; });
  SyncPoint::GetInstance()->SetCallBack("IndexCfL0FilterFirst::Skip",
                                        [&](void*) { ++filter_skips; });
  SyncPoint::GetInstance()->EnableProcessing();

  // Each L0 file covers a 100-key window and consecutive files overlap by 50
  // keys. A point lookup therefore has about two positive files out of twenty,
  // while the L0 interval route still has many overlapping candidates.
  const auto key = [](uint32_t n) {
    char buffer[32];
    snprintf(buffer, sizeof(buffer), "%012u", n);
    return std::string(buffer);
  };
  const auto put_file = [&](uint32_t file, const std::string& tag) {
    const uint32_t begin = file * 100;
    for (uint32_t j = 0; j < 50; ++j) {
      const uint32_t n = begin + j * 4;
      const std::string value = tag + std::to_string(n);
      ASSERT_OK(db_->Put(WriteOptions(), data_cf, key(n), value));
      ASSERT_OK(db_->Put(WriteOptions(), control_cf, key(n), value));
    }
    ASSERT_OK(Flush(1));
    ASSERT_OK(Flush(2));
  };
  for (uint32_t file = 0; file < 10; ++file) put_file(file, "a");
  const Snapshot* snapshot = db_->GetSnapshot();
  for (uint32_t file = 10; file < 20; ++file) put_file(file, "b");

  // A point tombstone and a range tombstone exercise the range-deletion guard.
  ASSERT_OK(db_->Delete(WriteOptions(), data_cf, key(5)));
  ASSERT_OK(db_->Delete(WriteOptions(), control_cf, key(5)));
  ASSERT_OK(Flush(1));
  ASSERT_OK(Flush(2));
  const std::string range_low = key(500), range_high = key(600);
  ASSERT_OK(db_->DeleteRange(WriteOptions(), data_cf, range_low, range_high));
  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), control_cf, range_low, range_high));
  ASSERT_OK(Flush(1));
  ASSERT_OK(Flush(2));

  std::string l0_files;
  ASSERT_TRUE(
      db_->GetProperty(data_cf, "rocksdb.num-files-at-level0", &l0_files));
  ASSERT_GT(std::stoul(l0_files), 8U) << l0_files;
  const auto compare_get = [&](const ReadOptions& ro, const std::string& k) {
    std::string actual, expected;
    const Status a = db_->Get(ro, data_cf, k, &actual);
    const Status e = db_->Get(ro, control_cf, k, &expected);
    ASSERT_EQ(a.ok(), e.ok()) << k;
    if (a.ok()) {
      ASSERT_EQ(actual, expected) << k;
    }
  };
  ReadOptions snapshot_read;
  snapshot_read.snapshot = snapshot;
  std::vector<std::string> probes;
  for (uint32_t n = 0; n < 2100; ++n) probes.push_back(key(n));
  for (uint32_t n = 3000; n < 3032; ++n) probes.push_back(key(n));
  for (const auto& probe : probes) {
    compare_get(ReadOptions(), probe);
    compare_get(snapshot_read, probe);
  }

  // MultiGet must preserve per-key results in the presence of overlapping L0
  // files, tombstones and duplicate keys. The batched single-CF API is the one
  // that reaches Version::MultiGet; the multi-CF vector API deliberately
  // executes per-key Gets and is covered above.
  std::vector<std::string> key_storage;
  for (uint32_t n = 0; n < 8; ++n) key_storage.push_back(probes[n * 2]);
  for (uint32_t n = 3000; n < 3008; ++n) key_storage.push_back(key(n));
  // Deleted key, range-tombstoned key, a key with versions in two L0 files,
  // and a duplicate key in the same batch.
  key_storage.push_back(key(5));
  key_storage.push_back(key(152));
  key_storage.push_back(key(550));
  key_storage.push_back(key(152));
  std::vector<Slice> keys;
  for (const auto& k : key_storage) keys.emplace_back(k);
  std::vector<PinnableSlice> data_values(keys.size()),
      control_values(keys.size());
  std::vector<Status> data_status(keys.size()), control_status(keys.size());
  db_->MultiGet(ReadOptions(), data_cf, keys.size(), keys.data(),
                data_values.data(), data_status.data(), false);
  db_->MultiGet(ReadOptions(), control_cf, keys.size(), keys.data(),
                control_values.data(), control_status.data(), false);
  for (size_t i = 0; i < keys.size(); ++i) {
    ASSERT_EQ(data_status[i].ok(), control_status[i].ok()) << i;
    if (data_status[i].ok()) {
      ASSERT_EQ(data_values[i], control_values[i]) << i;
    }
  }
  for (auto& v : data_values) v.Reset();
  for (auto& v : control_values) v.Reset();
  db_->MultiGet(snapshot_read, data_cf, keys.size(), keys.data(),
                data_values.data(), data_status.data(), false);
  db_->MultiGet(snapshot_read, control_cf, keys.size(), keys.data(),
                control_values.data(), control_status.data(), false);
  for (size_t i = 0; i < keys.size(); ++i) {
    ASSERT_EQ(data_status[i].ok(), control_status[i].ok()) << i;
    if (data_status[i].ok()) {
      ASSERT_EQ(data_values[i], control_values[i]) << i;
    }
  }

  // An open-ended scan whose lower bound is at or below every file's largest
  // key must skip the L0 route traversal/sort and still return the first row.
  unsigned range_all_files = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "L0IntervalRoute::RangeAllFiles",
      [&](void*) { ++range_all_files; });
  {
    std::string lower_storage = key(0);
    Slice lower(lower_storage);
    ReadOptions open_lower;
    open_lower.iterate_lower_bound = &lower;
    std::unique_ptr<Iterator> it(db_->NewIterator(open_lower, data_cf));
    it->Seek(lower);
    ASSERT_TRUE(it->Valid());
    ASSERT_EQ("a0", it->value());
    ASSERT_OK(it->status());
  }
  ASSERT_GT(range_all_files, 0U);

  ASSERT_GT(filter_skips, 0U);
  ASSERT_GT(point_candidates, 0U);
  db_->ReleaseSnapshot(snapshot);

  // Manifest reconstruction must produce the same routes and results.
  ReopenWithColumnFamilies({"default", "index", "control"}, options);
  data_cf = handles_[1];
  control_cf = handles_[2];
  for (const auto& probe : probes) {
    compare_get(ReadOptions(), probe);
  }
}

TEST_F(DBBasicTest, IndexCfScanResidentL0Metadata) {
  const auto key = [](uint32_t n) {
    char buffer[32];
    snprintf(buffer, sizeof(buffer), "%012u", n);
    return std::string(buffer);
  };
  for (bool enabled : {false, true}) {
    SCOPED_TRACE(enabled ? "enabled" : "disabled");
    auto options = NativePointOptions();
    options.env = env_;
    options.enable_index_cf_acceleration = true;
    options.index_cf_cache_index_and_filter_blocks = true;
    options.enable_index_cf_scan_resident_l0_metadata = enabled;
    options.statistics = CreateDBStatistics();
    options.max_open_files = -1;
    DestroyAndReopen(options);
    CreateAndReopenWithCF({"index", "control"}, options);

    // Four fully overlapping L0 files. The newest file wins each key, and the
    // control CF receives the identical write/flush sequence.
    for (uint32_t file = 0; file < 4; ++file) {
      for (uint32_t j = 0; j < 64; ++j) {
        const uint32_t n = j * 2 + (file % 2);
        const std::string k = key(n);
        const std::string v =
            "f" + std::to_string(file) + ":" + std::to_string(n);
        ASSERT_OK(db_->Put(WriteOptions(), handles_[1], k, v));
        ASSERT_OK(db_->Put(WriteOptions(), handles_[2], k, v));
      }
      ASSERT_OK(Flush(1));
      ASSERT_OK(Flush(2));
    }

    const auto collect = [&](ColumnFamilyHandle* cf, const ReadOptions& read,
                             const Slice& lower, size_t limit) {
      std::vector<std::pair<std::string, std::string>> rows;
      std::unique_ptr<Iterator> it(db_->NewIterator(read, cf));
      for (it->Seek(lower); it->Valid() && rows.size() < limit; it->Next()) {
        rows.emplace_back(it->key().ToString(), it->value().ToString());
      }
      EXPECT_OK(it->status());
      return rows;
    };
    const auto compare_scans = [&](const ReadOptions& read, const Slice& lower,
                                   size_t limit) {
      const auto actual = collect(handles_[1], read, lower, limit);
      const auto expected = collect(handles_[2], read, lower, limit);
      ASSERT_EQ(actual, expected) << lower.ToString();
    };

    // Open every L0 table reader and populate cached metadata before timing
    // the metadata ticker deltas.
    {
      std::unique_ptr<Iterator> warmup(db_->NewIterator(ReadOptions(),
                                                        handles_[1]));
      size_t rows = 0;
      for (warmup->SeekToFirst(); warmup->Valid(); warmup->Next()) ++rows;
      ASSERT_OK(warmup->status());
      ASSERT_GT(rows, 0U);
    }
    ReadOptions unbounded;
    unbounded.total_order_seek = true;
    ReadOptions bounded = unbounded;
    std::string upper_storage = key(96);
    Slice upper(upper_storage);
    bounded.iterate_upper_bound = &upper;
    for (uint32_t n = 0; n < 120; n += 7) {
      std::string lower_storage = key(n);
      Slice lower(lower_storage);
      unbounded.iterate_lower_bound = &lower;
      bounded.iterate_lower_bound = &lower;
      compare_scans(unbounded, lower, 16);
      compare_scans(bounded, lower, 16);
    }

    Statistics* stats = options.statistics.get();
    const uint64_t index_before = stats->getTickerCount(BLOCK_CACHE_INDEX_HIT) +
                                  stats->getTickerCount(BLOCK_CACHE_INDEX_MISS);
    for (uint32_t n = 0; n < 120; n += 7) {
      std::string lower_storage = key(n);
      Slice lower(lower_storage);
      unbounded.iterate_lower_bound = &lower;
      const auto rows = collect(handles_[1], unbounded, lower, 16);
      ASSERT_FALSE(rows.empty());
    }
    const uint64_t index_after = stats->getTickerCount(BLOCK_CACHE_INDEX_HIT) +
                                 stats->getTickerCount(BLOCK_CACHE_INDEX_MISS);
    if (enabled) {
      // Pinned L0 INDEX blocks are borrowed from the reader, so short scans do
      // not execute a block-cache lookup per overlapping file.
      ASSERT_EQ(index_before, index_after);
    } else {
      // Every overlapping file still performs the ordinary cache lookup.
      ASSERT_GT(index_after, index_before);
    }
  }
}

TEST_F(DBBasicTest, IndexCfLatestValueCacheConcurrentReads) {
  auto options = NativePointOptions();
  options.env = env_;
  options.enable_index_cf_latest_value_cache = true;
  options.index_cf_latest_value_cache_bytes = 1U << 20;
  options.enable_index_cf_latest_value_cache_multiget = true;
  options.max_open_files = -1;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"index"}, options);
  ColumnFamilyHandle* cf = handles_[1];

  constexpr uint32_t kKeys = 256;
  const auto key = [](uint32_t i) { return "concurrent-" + std::to_string(i); };
  const auto value = [](uint32_t i) {
    return std::string("value-") + std::to_string(i);
  };
  for (uint32_t i = 0; i < kKeys; ++i) {
    ASSERT_OK(db_->Put(WriteOptions(), cf, key(i), value(i)));
  }
  ASSERT_OK(Flush(1));

  std::atomic<uint64_t> errors{0};
  std::vector<std::thread> threads;
  for (uint32_t t = 0; t < 4; ++t) {
    threads.emplace_back([&, t] {
      ReadOptions ro;
      std::array<std::string, 9> storage;
      std::array<Slice, 9> keys;
      std::array<PinnableSlice, 9> values;
      std::array<Status, 9> statuses;
      for (uint32_t iter = 0; iter < 600; ++iter) {
        const uint32_t i = (t * 97 + iter * 13) % kKeys;
        std::string got;
        const Status s = db_->Get(ro, cf, key(i), &got);
        if (!s.ok() || got != value(i)) {
          ++errors;
        }

        for (uint32_t k = 0; k < 8; ++k) {
          const uint32_t idx = (i + k * 31) % kKeys;
          storage[k] = key(idx);
          keys[k] = storage[k];
          values[k].Reset();
          statuses[k] = Status::OK();
        }
        storage[8] = "concurrent-missing-" + std::to_string(iter);
        keys[8] = storage[8];
        values[8].Reset();
        statuses[8] = Status::OK();
        db_->MultiGet(ro, cf, keys.size(), keys.data(), values.data(),
                      statuses.data(), false);
        for (uint32_t k = 0; k < 8; ++k) {
          const uint32_t idx = (i + k * 31) % kKeys;
          if (!statuses[k].ok() || values[k] != Slice(value(idx))) {
            ++errors;
          }
        }
        if (!statuses[8].IsNotFound()) {
          ++errors;
        }
      }
    });
  }

  // Concurrent flushes change the Version and invalidate cached entries while
  // readers keep hitting the same stable keys. The reader's expected values
  // never change, so any stale-version value or lost update is an error.
  for (uint32_t round = 0; round < 8; ++round) {
    const std::string writer_key = "concurrent-writer-" + std::to_string(round);
    if (!db_->Put(WriteOptions(), cf, writer_key, "writer").ok() ||
        !Flush(1).ok()) {
      ++errors;
      break;
    }
  }

  for (auto& thread : threads) {
    thread.join();
  }
  ASSERT_EQ(errors.load(), 0U);
  std::string value_found;
  ASSERT_OK(db_->Get(ReadOptions(), cf, key(7), &value_found));
  ASSERT_EQ(value_found, value(7));
}

TEST_F(DBBasicTest, IndexCfLatestValueCacheSlotRecycling) {
  auto options = NativePointOptions();
  options.env = env_;
  options.enable_index_cf_latest_value_cache = true;
  options.index_cf_latest_value_cache_bytes = 32U << 10;
  options.max_open_files = -1;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"index"}, options);
  ColumnFamilyHandle* cf = handles_[1];
  NativePointSyncGuard sync_guard;

  constexpr uint32_t kKeys = 400;
  const auto key = [](uint32_t i) { return "slot-" + std::to_string(i); };
  const auto value = [](uint32_t i, uint32_t generation) {
    return std::string(48, static_cast<char>('a' + ((i + generation) % 26)));
  };
  for (uint32_t i = 0; i < kKeys; ++i) {
    ASSERT_OK(db_->Put(WriteOptions(), cf, key(i), value(i, 1)));
  }
  ASSERT_OK(Flush(1));

  std::atomic<uint64_t> hits{0};
  std::atomic<uint64_t> errors{0};
  SyncPoint::GetInstance()->SetCallBack("IndexCfLatestValueCache::Hit",
                                        [&](void*) { ++hits; });
  SyncPoint::GetInstance()->EnableProcessing();

  const auto read_all = [&](uint32_t generation_for_first_100) {
    std::vector<std::thread> threads;
    for (uint32_t t = 0; t < 4; ++t) {
      threads.emplace_back([&, t] {
        ReadOptions ro;
        for (uint32_t iter = 0; iter < 2000; ++iter) {
          const uint32_t i = (t * 131 + iter * 17) % kKeys;
          const uint32_t generation =
              i < 100 ? generation_for_first_100 : 1;
          std::string got;
          const Status s = db_->Get(ro, cf, key(i), &got);
          if (!s.ok() || got != value(i, generation)) {
            ++errors;
          }
        }
      });
    }
    for (auto& thread : threads) {
      thread.join();
    }
  };

  // The 32 KiB budget leaves ~128 value slots for 400 keys, so this exercises
  // CLOCK eviction, slot pointer recycling and ghost-admission churn while
  // readers race on the same working set.
  read_all(1);
  ASSERT_EQ(errors.load(), 0U);
  ASSERT_GT(hits.load(), 0U);

  // Reuse the same keys and slots under a new Version. A stale cached value
  // would be caught by the value check; a stale pointer would be caught by
  // ASAN.
  for (uint32_t i = 0; i < 100; ++i) {
    ASSERT_OK(db_->Put(WriteOptions(), cf, key(i), value(i, 2)));
  }
  ASSERT_OK(Flush(1));
  read_all(2);
  ASSERT_EQ(errors.load(), 0U);
}

TEST_F(DBBasicTest, CudescLatestValueCacheVisibility) {
  auto options = NativePointOptions();
  options.env = env_;
  options.enable_cudesc_cf_latest_value_cache = true;
  options.cudesc_cf_latest_value_cache_bytes = 64U << 10;
  options.max_open_files = -1;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"cudesc"}, options);
  ColumnFamilyHandle* cf = handles_[1];
  NativePointSyncGuard sync_guard;

  unsigned found_hits = 0, notfound_hits = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "IndexCfLatestValueCache::Hit", [&](void* arg) {
        if (*static_cast<bool*>(arg)) {
          ++found_hits;
        } else {
          ++notfound_hits;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  const std::string k1 = CudescWireTestKey(1, 10);
  const std::string k2 = CudescWireTestKey(1, 11);
  const std::string k3 = CudescWireTestKey(2, 10);
  const std::string missing = CudescWireTestKey(3, 10);
  ASSERT_OK(db_->Put(WriteOptions(), cf, k1, "v1"));
  ASSERT_OK(db_->Put(WriteOptions(), cf, k2, "v2"));
  ASSERT_OK(db_->Put(WriteOptions(), cf, k3, "v3"));
  ASSERT_OK(Flush(1));

  const auto get = [&](const std::string& key, std::string* value,
                       const ReadOptions& ro = ReadOptions()) {
    return db_->Get(ro, cf, key, value);
  };

  std::string value;
  for (int i = 0; i < 64 && found_hits < 3; ++i) {
    ASSERT_OK(get(k1, &value));
    ASSERT_EQ(value, "v1");
    ASSERT_OK(get(k2, &value));
    ASSERT_EQ(value, "v2");
    ASSERT_OK(get(k3, &value));
    ASSERT_EQ(value, "v3");
  }
  ASSERT_GE(found_hits, 3U);
  ASSERT_TRUE(get(missing, &value).IsNotFound());

  // The cudesc cache is also used by MultiGet when the cudesc latest-value
  // cache is enabled.
  {
    std::array<std::string, 4> storage{k1, k2, k3, missing};
    std::array<Slice, 4> keys;
    std::array<PinnableSlice, 4> values;
    std::array<Status, 4> statuses;
    for (size_t i = 0; i < keys.size(); ++i) {
      keys[i] = storage[i];
    }
    db_->MultiGet(ReadOptions(), cf, keys.size(), keys.data(), values.data(),
                  statuses.data());
    ASSERT_OK(statuses[0]);
    ASSERT_OK(statuses[1]);
    ASSERT_OK(statuses[2]);
    ASSERT_TRUE(statuses[3].IsNotFound());
    ASSERT_EQ(values[0], "v1");
    ASSERT_EQ(values[1], "v2");
    ASSERT_EQ(values[2], "v3");
  }

  // A memtable overwrite is checked before the cache.
  ASSERT_OK(db_->Put(WriteOptions(), cf, k1, "v1b"));
  ASSERT_OK(get(k1, &value));
  ASSERT_EQ(value, "v1b");

  // A snapshot read must bypass the cache and observe the old Version.
  const Snapshot* snapshot = db_->GetSnapshot();
  ASSERT_OK(db_->Put(WriteOptions(), cf, k1, "v1c"));
  ASSERT_OK(Flush(1));
  ReadOptions snapshot_read;
  snapshot_read.snapshot = snapshot;
  ASSERT_OK(get(k1, &value, snapshot_read));
  ASSERT_EQ(value, "v1b");
  ASSERT_OK(get(k1, &value));
  ASSERT_EQ(value, "v1c");
  db_->ReleaseSnapshot(snapshot);

  // A point tombstone is cached as NotFound for this Version.
  ASSERT_OK(db_->Delete(WriteOptions(), cf, k2));
  ASSERT_OK(Flush(1));
  for (int i = 0; i < 32; ++i) {
    ASSERT_TRUE(get(k2, &value).IsNotFound());
  }
  const unsigned before_negative_hit = notfound_hits;
  for (int i = 0; i < 64 && notfound_hits == before_negative_hit; ++i) {
    ASSERT_TRUE(get(k2, &value).IsNotFound());
  }
  ASSERT_GT(notfound_hits, before_negative_hit);

  // The cache remains bounded under many distinct keys and does not retain a
  // stale value after another Version.
  for (uint32_t i = 0; i < 1000; ++i) {
    ASSERT_OK(db_->Put(WriteOptions(), cf, CudescWireTestKey(4, i),
                       std::string(96, 'x')));
  }
  ASSERT_OK(Flush(1));
  for (uint32_t i = 0; i < 1000; ++i) {
    ASSERT_OK(get(CudescWireTestKey(4, i), &value));
    ASSERT_EQ(value, std::string(96, 'x'));
  }
}

TEST_F(DBBasicTest, IndexCfLatestValueCacheMultiGetVisibility) {
  auto options = NativePointOptions();
  options.env = env_;
  options.enable_index_cf_latest_value_cache = true;
  options.index_cf_latest_value_cache_bytes = 64U << 10;
  options.enable_index_cf_latest_value_cache_multiget = true;
  options.max_open_files = -1;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"index"}, options);
  ColumnFamilyHandle* cf = handles_[1];
  NativePointSyncGuard sync_guard;

  unsigned found_hits = 0, notfound_hits = 0, found_inserts = 0,
           notfound_inserts = 0;
  SyncPoint::GetInstance()->SetCallBack("IndexCfLatestValueCache::MultiGetHit",
                                        [&](void* arg) {
                                          if (*static_cast<bool*>(arg)) {
                                            ++found_hits;
                                          } else {
                                            ++notfound_hits;
                                          }
                                        });
  SyncPoint::GetInstance()->SetCallBack(
      "IndexCfLatestValueCache::MultiGetInsertFound",
      [&](void*) { ++found_inserts; });
  SyncPoint::GetInstance()->SetCallBack(
      "IndexCfLatestValueCache::MultiGetInsertNotFound",
      [&](void*) { ++notfound_inserts; });
  SyncPoint::GetInstance()->EnableProcessing();

  const auto multiget = [&](const std::vector<std::string>& keys,
                            std::vector<PinnableSlice>* values,
                            std::vector<Status>* statuses,
                            const ReadOptions& ro = ReadOptions()) {
    std::vector<Slice> slices;
    slices.reserve(keys.size());
    for (const auto& key : keys) {
      slices.emplace_back(key);
    }
    values->clear();
    values->resize(keys.size());
    statuses->assign(keys.size(), Status::OK());
    db_->MultiGet(ro, cf, keys.size(), slices.data(), values->data(),
                  statuses->data(), false);
  };

  ASSERT_OK(db_->Put(WriteOptions(), cf, "a", "va"));
  ASSERT_OK(db_->Put(WriteOptions(), cf, "b", "vb"));
  ASSERT_OK(db_->Put(WriteOptions(), cf, "c", "vc"));
  ASSERT_OK(Flush(1));

  const std::vector<std::string> base_keys = {"a", "b", "c", "missing"};
  std::vector<PinnableSlice> values;
  std::vector<Status> statuses;
  multiget(base_keys, &values, &statuses);
  ASSERT_EQ(statuses.size(), base_keys.size());
  ASSERT_OK(statuses[0]);
  ASSERT_OK(statuses[1]);
  ASSERT_OK(statuses[2]);
  ASSERT_TRUE(statuses[3].IsNotFound());
  ASSERT_EQ(values[0], "va");
  ASSERT_EQ(values[1], "vb");
  ASSERT_EQ(values[2], "vc");
  // First observation only records admission; it does not copy values.
  ASSERT_EQ(found_inserts, 0U);
  ASSERT_EQ(notfound_inserts, 0U);

  // Later batches admit the keys and populate the cache. Admission sampling
  // means a key may need a few observations, so loop until all four are in.
  for (int i = 0; i < 64 && (found_inserts < 3 || notfound_inserts < 1); ++i) {
    multiget(base_keys, &values, &statuses);
    ASSERT_OK(statuses[0]);
    ASSERT_OK(statuses[1]);
    ASSERT_OK(statuses[2]);
    ASSERT_TRUE(statuses[3].IsNotFound());
    ASSERT_EQ(values[0], "va");
    ASSERT_EQ(values[1], "vb");
    ASSERT_EQ(values[2], "vc");
  }
  ASSERT_GE(found_inserts, 3U);
  ASSERT_GE(notfound_inserts, 1U);

  // Subsequent batches are answered from the cache, including the negative
  // entry for the absent key.
  const unsigned before_found_hits = found_hits;
  const unsigned before_notfound_hits = notfound_hits;
  for (int i = 0; i < 64 && (found_hits - before_found_hits < 3 ||
                             notfound_hits - before_notfound_hits < 1);
       ++i) {
    multiget(base_keys, &values, &statuses);
    ASSERT_OK(statuses[0]);
    ASSERT_OK(statuses[1]);
    ASSERT_OK(statuses[2]);
    ASSERT_TRUE(statuses[3].IsNotFound());
    ASSERT_EQ(values[0], "va");
    ASSERT_EQ(values[1], "vb");
    ASSERT_EQ(values[2], "vc");
  }
  ASSERT_GE(found_hits - before_found_hits, 3U);
  ASSERT_GE(notfound_hits - before_notfound_hits, 1U);

  // A memtable overwrite is checked before the cache and is never stale.
  ASSERT_OK(db_->Put(WriteOptions(), cf, "a", "va2"));
  multiget({"a"}, &values, &statuses);
  ASSERT_OK(statuses[0]);
  ASSERT_EQ(values[0], "va2");
  ASSERT_OK(Flush(1));
  multiget({"a"}, &values, &statuses);
  ASSERT_OK(statuses[0]);
  ASSERT_EQ(values[0], "va2");
  multiget({"a"}, &values, &statuses);
  ASSERT_OK(statuses[0]);
  ASSERT_EQ(values[0], "va2");

  // Snapshot batches bypass the cache and still observe the old Version.
  const Snapshot* snapshot = db_->GetSnapshot();
  ASSERT_OK(db_->Put(WriteOptions(), cf, "a", "va3"));
  ASSERT_OK(Flush(1));
  ReadOptions snapshot_read;
  snapshot_read.snapshot = snapshot;
  const unsigned before_snapshot_found_hits = found_hits;
  multiget({"a"}, &values, &statuses, snapshot_read);
  ASSERT_OK(statuses[0]);
  ASSERT_EQ(values[0], "va2");
  ASSERT_EQ(found_hits, before_snapshot_found_hits);
  multiget({"a"}, &values, &statuses);
  ASSERT_OK(statuses[0]);
  ASSERT_EQ(values[0], "va3");
  multiget({"a"}, &values, &statuses);
  ASSERT_OK(statuses[0]);
  ASSERT_EQ(values[0], "va3");
  db_->ReleaseSnapshot(snapshot);

  // Duplicate keys in one batch return the same value.
  multiget({"a", "a", "c"}, &values, &statuses);
  for (size_t i = 0; i < statuses.size(); ++i) {
    ASSERT_OK(statuses[i]) << i;
  }
  ASSERT_EQ(values[0], "va3");
  ASSERT_EQ(values[1], "va3");
  ASSERT_EQ(values[2], "vc");

  // Point tombstones are cached as NotFound for this Version.
  ASSERT_OK(db_->Delete(WriteOptions(), cf, "b"));
  ASSERT_OK(Flush(1));
  for (int i = 0; i < 32; ++i) {
    multiget({"b"}, &values, &statuses);
    ASSERT_TRUE(statuses[0].IsNotFound());
  }
  const unsigned before_delete_notfound_hits = notfound_hits;
  for (int i = 0; i < 64 && notfound_hits == before_delete_notfound_hits; ++i) {
    multiget({"b"}, &values, &statuses);
    ASSERT_TRUE(statuses[0].IsNotFound());
  }
  ASSERT_GT(notfound_hits, before_delete_notfound_hits);

  // Range tombstones are cached as NotFound too, and a later flush changes
  // the Version so a key above the tombstone becomes visible.
  ASSERT_OK(db_->Put(WriteOptions(), cf, "r1", "r1v"));
  ASSERT_OK(db_->Put(WriteOptions(), cf, "r2", "r2v"));
  ASSERT_OK(Flush(1));
  ASSERT_OK(db_->DeleteRange(WriteOptions(), cf, "r1", "r3"));
  ASSERT_OK(Flush(1));
  for (int i = 0; i < 32; ++i) {
    multiget({"r1", "r2"}, &values, &statuses);
    ASSERT_TRUE(statuses[0].IsNotFound());
    ASSERT_TRUE(statuses[1].IsNotFound());
  }
  const unsigned before_range_notfound_hits = notfound_hits;
  for (int i = 0; i < 64 && notfound_hits == before_range_notfound_hits; ++i) {
    multiget({"r1", "r2"}, &values, &statuses);
    ASSERT_TRUE(statuses[0].IsNotFound());
    ASSERT_TRUE(statuses[1].IsNotFound());
  }
  ASSERT_GT(notfound_hits, before_range_notfound_hits);
  ASSERT_OK(db_->Put(WriteOptions(), cf, "r1", "r1v2"));
  ASSERT_OK(Flush(1));
  multiget({"r1"}, &values, &statuses);
  ASSERT_OK(statuses[0]);
  ASSERT_EQ(values[0], "r1v2");

  // Mixed cached/cold batch: the fully-cached fast path probes the cached
  // prefix, sees a cold key, discards its partial values and lets the native
  // path answer the whole batch. The cached key must still hit.
  ASSERT_OK(db_->Put(WriteOptions(), cf, "mixed-cached", "mc"));
  ASSERT_OK(Flush(1));
  const unsigned before_mixed_warm = found_hits;
  for (int i = 0; i < 64 && found_hits == before_mixed_warm; ++i) {
    multiget({"mixed-cached"}, &values, &statuses);
    ASSERT_OK(statuses[0]);
    ASSERT_EQ(values[0], "mc");
  }
  ASSERT_GT(found_hits, before_mixed_warm);
  const unsigned before_mixed_batch = found_hits;
  multiget({"mixed-cached", "mixed-cold"}, &values, &statuses);
  ASSERT_OK(statuses[0]);
  ASSERT_EQ(values[0], "mc");
  ASSERT_TRUE(statuses[1].IsNotFound());
  ASSERT_GT(found_hits, before_mixed_batch);
}

TEST_F(DBBasicTest, IndexCfLatestValueCacheVisibility) {
  auto options = NativePointOptions();
  options.env = env_;
  options.enable_index_cf_latest_value_cache = true;
  options.index_cf_latest_value_cache_bytes = 64U << 10;
  options.max_open_files = -1;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"index"}, options);
  ColumnFamilyHandle* cf = handles_[1];
  NativePointSyncGuard sync_guard;

  unsigned hits = 0, found_inserts = 0, notfound_inserts = 0;
  bool last_hit_found = false;
  SyncPoint::GetInstance()->SetCallBack(
      "IndexCfLatestValueCache::Hit", [&](void* arg) {
        ++hits;
        last_hit_found = *static_cast<bool*>(arg);
      });
  SyncPoint::GetInstance()->SetCallBack("IndexCfLatestValueCache::InsertFound",
                                        [&](void*) { ++found_inserts; });
  SyncPoint::GetInstance()->SetCallBack(
      "IndexCfLatestValueCache::InsertNotFound",
      [&](void*) { ++notfound_inserts; });
  SyncPoint::GetInstance()->EnableProcessing();

  const auto get = [&](const std::string& key, std::string* value,
                       const ReadOptions& ro = ReadOptions()) {
    return db_->Get(ro, cf, key, value);
  };

  ASSERT_OK(db_->Put(WriteOptions(), cf, "k", "v1"));
  ASSERT_OK(Flush(1));
  std::string value;
  ASSERT_OK(get("k", &value));
  ASSERT_EQ(value, "v1");
  // First observation only records admission; it does not copy the value.
  ASSERT_EQ(found_inserts, 0U);
  for (int i = 0; i < 32 && found_inserts == 0; ++i) {
    ASSERT_OK(get("k", &value));
    ASSERT_EQ(value, "v1");
  }
  ASSERT_GT(found_inserts, 0U);
  const unsigned before_hit = hits;
  for (int i = 0; i < 32 && hits == before_hit; ++i) {
    ASSERT_OK(get("k", &value));
    ASSERT_EQ(value, "v1");
  }
  ASSERT_GT(hits, before_hit);
  ASSERT_TRUE(last_hit_found);

  // A memtable overwrite is checked before the cache and is never stale.
  ASSERT_OK(db_->Put(WriteOptions(), cf, "k", "v2"));
  ASSERT_OK(get("k", &value));
  ASSERT_EQ(value, "v2");
  // Flushing installs a new Version; the old cache entry is unreachable.
  ASSERT_OK(Flush(1));
  ASSERT_OK(get("k", &value));
  ASSERT_EQ(value, "v2");

  // Snapshot reads bypass the cache and still observe the old version.
  const Snapshot* snapshot = db_->GetSnapshot();
  ASSERT_OK(db_->Put(WriteOptions(), cf, "k", "v3"));
  ASSERT_OK(Flush(1));
  ReadOptions snapshot_read;
  snapshot_read.snapshot = snapshot;
  ASSERT_OK(get("k", &value, snapshot_read));
  ASSERT_EQ(value, "v2");
  ASSERT_OK(get("k", &value));
  ASSERT_EQ(value, "v3");
  ASSERT_OK(get("k", &value));
  ASSERT_EQ(value, "v3");
  ASSERT_OK(get("k", &value));
  ASSERT_EQ(value, "v3");
  db_->ReleaseSnapshot(snapshot);

  // Tombstones are cached as NotFound for the same Version.
  ASSERT_OK(db_->Delete(WriteOptions(), cf, "k"));
  ASSERT_OK(Flush(1));
  for (int i = 0; i < 32; ++i) {
    ASSERT_TRUE(get("k", &value).IsNotFound());
  }
  ASSERT_GT(notfound_inserts, 0U);
  const unsigned before_negative_hit = hits;
  for (int i = 0; i < 32 && hits == before_negative_hit; ++i) {
    ASSERT_TRUE(get("k", &value).IsNotFound());
  }
  ASSERT_GT(hits, before_negative_hit);
  ASSERT_FALSE(last_hit_found);
  ASSERT_OK(db_->Put(WriteOptions(), cf, "k", "v4"));
  ASSERT_OK(Flush(1));
  ASSERT_OK(get("k", &value));
  ASSERT_EQ(value, "v4");

  // A range tombstone is also cached as NotFound; a later value above the
  // tombstone becomes visible only after the Version changes.
  ASSERT_OK(db_->Put(WriteOptions(), cf, "r1", "a"));
  ASSERT_OK(db_->Put(WriteOptions(), cf, "r2", "b"));
  ASSERT_OK(Flush(1));
  ASSERT_OK(db_->DeleteRange(WriteOptions(), cf, "r1", "r3"));
  ASSERT_OK(Flush(1));
  for (int i = 0; i < 32; ++i) {
    ASSERT_TRUE(get("r1", &value).IsNotFound());
  }
  ASSERT_FALSE(get("r2", &value).ok());
  ASSERT_OK(db_->Put(WriteOptions(), cf, "r1", "c"));
  ASSERT_OK(Flush(1));
  ASSERT_OK(get("r1", &value));
  ASSERT_EQ(value, "c");

  // The cache remains bounded under many distinct keys.
  for (uint32_t i = 0; i < 2000; ++i) {
    const std::string key = "bounded-" + std::to_string(i);
    const std::string payload(96, 'x');
    ASSERT_OK(db_->Put(WriteOptions(), cf, key, payload));
  }
  ASSERT_OK(Flush(1));
  for (uint32_t i = 0; i < 2000; ++i) {
    const std::string key = "bounded-" + std::to_string(i);
    ASSERT_OK(get(key, &value));
    ASSERT_EQ(value, std::string(96, 'x'));
  }
}

TEST_F(DBBasicTest, PublishedSpanCacheBusyFallsBackToCsnlog) {
  auto options = CurrentOptions();
  options.create_if_missing = true;
  options.env = env_;
  options.write_wal_to_xlog = false;
  options.write_manifest_to_xlog = false;
  TransactionDBOptions tx;
  tx.write_policy = GAUSSDB;
  tx.get_oldest_xid_callback = [] { return uint64_t{3}; };
  const auto path = dbname_ + "-published-cache-busy";
  TransactionDB* db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, tx, path, &db));
  auto cleanup = MakeScopeGuard([&] {
    delete db;
    EXPECT_OK(DestroyDB(path, options));
  });
  auto* engine = static_cast<GaussdbTxnDB*>(db);
  ASSERT_NE(nullptr, engine);
  const std::map<SequenceNumber, size_t> empty;
  ASSERT_OK(engine->SetSequenceSpanStatus(empty, 100, 10, 1));
  CommitSequenceNumber csn = 0;
  uint64_t publish_id = 0;
  ASSERT_TRUE(engine->LookupPublishedVersionSpan(10, &csn, &publish_id));
  ASSERT_EQ(100U, csn);
  std::mutex completion_mutex;
  std::condition_variable completion;
  bool done = false, hit = true;
  Status published, authoritative;
  CommitSequenceNumber queried = 0;
  // Force contention independently of scheduler luck. The other thread must
  // neither wait for lookup nor for optional cache admission after CSNLOG.
  std::unique_lock<std::mutex> cache_lock(engine->published_spans_mutex_);
  std::thread worker([&] {
    hit = engine->LookupPublishedVersionSpan(10, &csn, &publish_id);
    published = engine->SetSequenceSpanStatus(empty, 200, 20, 1);
    authoritative = engine->GetCommitSeqeunceNumber(20, queried);
    std::lock_guard<std::mutex> l(completion_mutex);
    done = true;
    completion.notify_all();
  });
  bool finished;
  {
    std::unique_lock<std::mutex> l(completion_mutex);
    finished = completion.wait_for(l, std::chrono::seconds(5), [&] { return done; });
  }
  cache_lock.unlock();
  worker.join();
  ASSERT_TRUE(finished);
  ASSERT_FALSE(hit);
  ASSERT_OK(published);
  ASSERT_OK(authoritative);
  ASSERT_EQ(200U, queried);
  ASSERT_FALSE(engine->LookupPublishedVersionSpan(20, &csn, &publish_id));
  ASSERT_TRUE(engine->LookupPublishedVersionSpan(10, &csn, &publish_id));
  ASSERT_EQ(100U, csn);
}

TEST_F(DBBasicTest, ReadCallbackReusesOnlyAuthoritativeTerminalOutcomes) {
  auto options = CurrentOptions();
  options.create_if_missing = true;
  options.write_wal_to_xlog = options.write_manifest_to_xlog = false;
  TransactionDBOptions tx;
  tx.write_policy = GAUSSDB;
  tx.get_oldest_xid_callback = [] { return uint64_t{3}; };
  CommitSequenceNumber resolved = COMMITSEQNO_INPROGRESS;
  tx.get_dws_csn_callback = [&](uint64_t) { return resolved; };
  const auto path = dbname_ + "-read-terminal-outcomes";
  TransactionDB* db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, tx, path, &db));
  auto cleanup = MakeScopeGuard([&] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    delete db;
    EXPECT_OK(DestroyDB(path, options));
  });
  auto* engine = static_cast<GaussdbTxnDB*>(db);
  const std::map<SequenceNumber, size_t> empty;
  auto state = [&](SequenceNumber seq, CommitSequenceNumber csn) {
    return engine->SetSequenceSpanStatus(empty, csn, seq, 1);
  };
  unsigned lookups = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "GaussdbTxnReadCallback::CsnlogLookup", [&](void*) { ++lookups; });
  SyncPoint::GetInstance()->EnableProcessing();
  std::map<SequenceNumber, size_t> own;
  GaussdbTxnReadCallback read(engine, 1000, 14, 200, 0, own);
  ASSERT_OK(state(10, PackXidInProgress(100)));
  ASSERT_FALSE(read.IsVisibleFullCheck(10));
  ASSERT_FALSE(read.IsVisibleFullCheck(10));
  ASSERT_EQ(2U, lookups);  // In-progress outcomes must not stick.
  ASSERT_OK(state(10, 100));
  ASSERT_TRUE(read.IsVisibleFullCheck(10));
  ASSERT_TRUE(read.IsVisibleFullCheck(10));
  ASSERT_EQ(3U, lookups);
  ASSERT_OK(state(11, COMMITSEQNO_ABORTED));
  ASSERT_FALSE(read.IsVisibleFullCheck(11));
  ASSERT_FALSE(read.IsVisibleFullCheck(11));
  ASSERT_EQ(4U, lookups);
  ASSERT_OK(state(12, 200));
  ASSERT_FALSE(read.IsVisibleFullCheck(12));
  ASSERT_FALSE(read.IsVisibleFullCheck(12));  // Strict CSN < snapshot.
  ASSERT_EQ(5U, lookups);
  own.emplace(12, 1);
  ASSERT_TRUE(read.IsVisibleFullCheck(12));  // Own write precedes cache.
  ASSERT_EQ(5U, lookups);
  ASSERT_OK(state(13, COMMITSEQNO_FROZEN));
  ASSERT_TRUE(read.IsVisibleFullCheck(13));
  ASSERT_TRUE(read.IsVisibleFullCheck(13));
  ASSERT_EQ(6U, lookups);
  ASSERT_OK(state(15, PackXidAndCommitInProgress(101)));
  ASSERT_FALSE(read.IsVisibleFullCheck(15));
  resolved = 150;
  ASSERT_TRUE(read.IsVisibleFullCheck(15));
  resolved = COMMITSEQNO_ABORTED;
  ASSERT_FALSE(read.IsVisibleFullCheck(15));
  ASSERT_EQ(9U, lookups);  // GTM-derived terminal result is not admitted.
  ASSERT_OK(state(14, 199));
  ASSERT_TRUE(read.IsVisibleFullCheck(14));
  ASSERT_OK(state(30, 201));  // Collides with slot 14, must compare identity.
  ASSERT_FALSE(read.IsVisibleFullCheck(30));
  ASSERT_TRUE(read.IsVisibleFullCheck(14));
  ASSERT_EQ(12U, lookups);
  read.Refresh(2000);
  ASSERT_TRUE(read.IsVisibleFullCheck(14));
  ASSERT_EQ(12U, lookups);
  own.emplace(30, 1);
  ASSERT_FALSE(read.IsVisibleFullCheck(30));  // command_seq excludes own future.
  GaussdbTxnReadCallback other_view(engine, 1000, 1000, 100, 0, empty);
  ASSERT_FALSE(other_view.IsVisibleFullCheck(10));  // No cross-view bool cache.
  GaussdbTxnReadCallback secondary(engine, 1000, 1000, 200, 0, empty, true);
  ASSERT_TRUE(secondary.IsVisibleFullCheck(10));
  ASSERT_TRUE(secondary.IsVisibleFullCheck(10));
  ASSERT_EQ(15U, lookups);  // Secondary reads never reuse primary hints.

  GaussdbTxnReadCallback delta_scan(engine, 1000, 1000, 200, 0, empty,
                                   false, true);
  ASSERT_TRUE(delta_scan.IsVisibleFullCheck(10));
  ASSERT_EQ(16U, lookups);
  GaussdbTxnReadCallback delta_other_view(engine, 1000, 1000, 100, 0, empty,
                                         false, true);
  ASSERT_FALSE(delta_other_view.IsVisibleFullCheck(10));
  ASSERT_EQ(16U, lookups);  // A new iterator reuses the CSN, then tests its view.
  ASSERT_OK(state(31, PackXidInProgress(102)));
  ASSERT_FALSE(delta_scan.IsVisibleFullCheck(31));
  ASSERT_OK(state(31, 99));
  ASSERT_TRUE(delta_other_view.IsVisibleFullCheck(31));
  ASSERT_EQ(18U, lookups);
}

// Param 0: If true, set read_options.deadline
// Param 1: If true, set read_options.io_timeout
INSTANTIATE_TEST_CASE_P(DBBasicTestDeadline, DBBasicTestDeadline,
                        ::testing::Values(std::make_tuple(true, false),
                                          std::make_tuple(false, true),
                                          std::make_tuple(true, true)));
}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  RegisterCustomObjects(argc, argv);
  return RUN_ALL_TESTS();
}
