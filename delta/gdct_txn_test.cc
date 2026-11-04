//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include <algorithm>
#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <limits>
#include <map>
#include <random>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "db/delta_l0.h"
#include "db/version_edit.h"
#include "delta/delta_cuid_collector.h"
#include "delta/delta_key.h"
#include "delta/gdct_delete_memtable.h"
#include "delta/hotspot_manager.h"
#include "file/file_util.h"
#include "port/port.h"
#include "rocksdb/env.h"
#include "rocksdb/gaussdb/xlog_applyer.h"
#include "rocksdb/slice_transform.h"
#include "rocksdb/sst_file_writer.h"
#include "rocksdb/statistics.h"
#include "rocksdb/table.h"
#include "rocksdb/table_properties.h"
#include "rocksdb/utilities/transaction_db.h"
#include "table/scoped_arena_iterator.h"
#include "test_util/kvpack_point_comparator.h"
#include "test_util/sync_point.h"
#include "util/scope_guard.h"
#include "utilities/transactions/gaussdb/gaussdb_txn.h"
#include "utilities/transactions/gaussdb/gaussdb_txn_db.h"
#include "utilities/transactions/gaussdb/utils/all_versions_iterator_impl.h"
#include "utilities/transactions/transaction_test.h"

namespace ROCKSDB_NAMESPACE {

namespace {

TEST(TerminalCSNCacheTest, OnlyFinalStatesSurviveAndCollisionsEvict) {
  TerminalCSNCache cache;
  CommitSequenceNumber csn = COMMITSEQNO_INVALID;
  for (CommitSequenceNumber state :
       {COMMITSEQNO_INVALID, COMMITSEQNO_INPROGRESS, PackXidInProgress(12),
        PackXidAndCommitInProgress(12), COMMITSEQNO_SUBTRANS_BIT | 12}) {
    cache.Insert(7, state);
    EXPECT_FALSE(cache.Lookup(7, &csn));
  }
  cache.Insert(7, 123);
  ASSERT_TRUE(cache.Lookup(7, &csn));
  EXPECT_EQ(csn, 123U);
  cache.Insert(7 + 128, COMMITSEQNO_ABORTED);
  EXPECT_FALSE(cache.Lookup(7, &csn));
  ASSERT_TRUE(cache.Lookup(7 + 128, &csn));
  EXPECT_EQ(csn, COMMITSEQNO_ABORTED);
}

void AppendBigEndian32(std::string* dst, uint32_t value) {
  for (int shift = 24; shift >= 0; shift -= 8) {
    dst->push_back(static_cast<char>((value >> shift) & 0xff));
  }
}

void AppendBigEndian64(std::string* dst, uint64_t value) {
  for (int shift = 56; shift >= 0; shift -= 8) {
    dst->push_back(static_cast<char>((value >> shift) & 0xff));
  }
}

std::string MakeDeltaKey(uint32_t dbid, uint32_t tableid, uint64_t cuid,
                         uint32_t rowid, uint64_t udseq) {
  std::string key;
  key.reserve(kDeltaBinaryKeySize);
  AppendBigEndian32(&key, dbid);
  AppendBigEndian32(&key, tableid);
  AppendBigEndian64(&key, cuid);
  AppendBigEndian32(&key, rowid);
  AppendBigEndian64(&key, udseq);
  return key;
}

std::string MakeDeltaCuidPrefix(uint32_t dbid, uint32_t tableid,
                                uint64_t cuid) {
  std::string prefix;
  prefix.reserve(kDeltaBinaryKeyCuidOffset + sizeof(uint64_t));
  AppendBigEndian32(&prefix, dbid);
  AppendBigEndian32(&prefix, tableid);
  AppendBigEndian64(&prefix, cuid);
  return prefix;
}

GDCTKey MakeGDCTKey(uint64_t dbid, uint64_t tableid, uint64_t cuid) {
  (void)dbid;
  (void)tableid;
  GDCTKey key;
  key.cuid = cuid;
  return key;
}

struct MockOldestXidGetter {
  void RefreshOldestXid(Xid oldest_xid) { oldest_xid_ = oldest_xid; }
  Xid GetOldestXid() const { return oldest_xid_; }
  Xid oldest_xid_{kInvalidXid};
};

struct MockXlog {
  IOStatus WriteToXlog(XlogDBId, uint16_t, unsigned char, const char*, size_t,
                       uint64_t* log_number) {
    *log_number = next_log_number_++;
    return IOStatus::OK();
  }

  uint64_t next_log_number_ = 1;
};

class GDCTTxnTest : public TransactionTestBase {
 public:
  GDCTTxnTest()
      : TransactionTestBase(false, false, GAUSSDB, kOrderedWrite,
                            TxnDBKeepMinLogPolicy::kDoNotKeepLog),
        csn_(COMMITSEQNO_FIRST_NORMAL) {
    std::function<Xid()> oldest_xid_func =
        std::bind(&MockOldestXidGetter::GetOldestXid, &oldest_xid_getter_);
    txn_db_options.get_oldest_xid_callback = oldest_xid_func;
    txn_db_options.get_dws_csn_callback = [](uint64_t) {
      return static_cast<uint64_t>(COMMITSEQNO_INPROGRESS);
    };

    using namespace std::placeholders;
    WriteToXlogFunc write_to_xlog_func =
        std::bind(&MockXlog::WriteToXlog, &xlog_, _1, _2, _3, _4, _5, _6);
    options.write_to_xlog_func = write_to_xlog_func;

    options.merge_operator.reset();
    options.write_buffer_size = 8 * 1024 * 1024;
    ReopenWithDeltaColumnFamily();
  }

  ~GDCTTxnTest() override {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    for (auto* handle : handles_) {
      delete handle;
    }
    handles_.clear();
    delta_cf_ = nullptr;
  }

 protected:
  enum class DeltaCreationMode { kOpen, kSingle, kNames, kDescriptors };

  void ReopenWithDeltaColumnFamily(
      DeltaCreationMode mode = DeltaCreationMode::kOpen) {
    CloseDBNoDelete();
    ASSERT_OK(DestroyDB(dbname, options));
    CleanupHotspotDataDir();

    Options open_options = options;
    open_options.create_missing_column_families = true;
    std::vector<ColumnFamilyDescriptor> cfs;
    cfs.emplace_back(kDefaultColumnFamilyName, ColumnFamilyOptions(options));
    if (mode == DeltaCreationMode::kOpen) {
      cfs.emplace_back("delta", ColumnFamilyOptions(options));
    }
    ASSERT_OK(TransactionDB::Open(open_options, txn_db_options, dbname, cfs,
                                  &handles_, &db));
    if (mode != DeltaCreationMode::kOpen) {
      ASSERT_EQ(GetHotspotManager(), nullptr);
      std::vector<ColumnFamilyHandle*> created;
      if (mode == DeltaCreationMode::kSingle) {
        ColumnFamilyHandle* handle = nullptr;
        ASSERT_OK(db->CreateColumnFamily(ColumnFamilyOptions(options), "delta",
                                         &handle));
        created.push_back(handle);
      } else if (mode == DeltaCreationMode::kNames) {
        ASSERT_OK(db->CreateColumnFamilies(ColumnFamilyOptions(options),
                                           {"delta"}, &created));
      } else {
        ASSERT_OK(db->CreateColumnFamilies(
            {{"delta", ColumnFamilyOptions(options)}}, &created));
      }
      handles_.insert(handles_.end(), created.begin(), created.end());
    }
    ASSERT_EQ(handles_.size(), 2U);
    delta_cf_ = handles_[1];
  }

  void VerifyFreshDeltaWorkload() {
    auto* manager = GetHotspotManager();
    ASSERT_NE(manager, nullptr);
    ASSERT_EQ(GetDeltaColumnFamilyData()->IsDeltaL0PartitionEnabled(),
              options.delta_options.enable_l0_partition);
    const std::string row1 = MakeDeltaKey(1, 1, 900, 1, 1);
    const std::string row2 = MakeDeltaKey(1, 1, 900, 2, 1);
    ASSERT_NE(CommitBaselineValue(row1, "row1", 100), kInvalidCsn);
    ASSERT_NE(CommitBaselineValue(row2, "row2", 101), kInvalidCsn);
    FlushDeltaCF();
    std::unique_ptr<Transaction> txn(BeginNamedTxn(102, 0));
    ASSERT_OK(txn->Delete(delta_cf_, row1));
    ASSERT_OK(txn->Delete(delta_cf_, row2));
    CommitSequenceNumber merge_csn = kInvalidCsn;
    ASSERT_OK(TxnCommit(txn.get(), &merge_csn));
    txn.reset();
    oldest_xid_getter_.RefreshOldestXid(103);
    EXPECT_EQ(GetDeltaColumnFamilyData()->mem()->GetGDCTDeleteCount(), 2U);
    EXPECT_TRUE(manager->GetDeleteTable().GetAllCommittedBarriers().empty());
    ExpectReadValueAt(merge_csn, row1, "row1");
    ExpectNotFoundAt(GetCurrentCsn(), row1);
    ExpectNotFoundAt(GetCurrentCsn(), row2);
    ColumnFamilyHandle* other = nullptr;
    ASSERT_OK(
        db->CreateColumnFamily(ColumnFamilyOptions(options), "other", &other));
    handles_.push_back(other);
    EXPECT_EQ(GetHotspotManager(), manager);
    ExpectNotFoundAt(GetCurrentCsn(), row1);
  }

  void ReopenWithDeltaColumnFamilyNoDelete(
      bool disable_delta_auto_compactions = false) {
    CloseDBNoDelete();
    OpenDeltaColumnFamilyNoDelete(disable_delta_auto_compactions);
  }

  void CloseDBNoDelete() {
    for (auto* handle : handles_) {
      delete handle;
    }
    handles_.clear();
    delta_cf_ = nullptr;

    delete db;
    db = nullptr;
    env->AssertNoOpenFile();
    env->DropUnsyncedFileData();
    env->ResetState();
  }

  void OpenDeltaColumnFamilyNoDelete(
      bool disable_delta_auto_compactions = false) {
    std::vector<ColumnFamilyDescriptor> cfs;
    cfs.emplace_back(kDefaultColumnFamilyName, ColumnFamilyOptions(options));
    ColumnFamilyOptions delta_options(options);
    delta_options.disable_auto_compactions = disable_delta_auto_compactions;
    cfs.emplace_back("delta", std::move(delta_options));

    TransactionDBOptions reopen_txn_db_options;
    reopen_txn_db_options.transaction_lock_timeout =
        txn_db_options.transaction_lock_timeout;
    reopen_txn_db_options.default_lock_timeout =
        txn_db_options.default_lock_timeout;
    reopen_txn_db_options.write_policy = GAUSSDB;
    reopen_txn_db_options.rollback_merge_operands =
        txn_db_options.rollback_merge_operands;
    reopen_txn_db_options.default_write_batch_flush_threshold =
        txn_db_options.default_write_batch_flush_threshold;
    reopen_txn_db_options.get_oldest_xid_callback =
        txn_db_options.get_oldest_xid_callback;
    reopen_txn_db_options.get_dws_csn_callback =
        txn_db_options.get_dws_csn_callback;
    reopen_txn_db_options.transaction_sync_timeout =
        txn_db_options.transaction_sync_timeout;
    reopen_txn_db_options.transaction_sync_timeout_callback =
        txn_db_options.transaction_sync_timeout_callback;
    reopen_txn_db_options.interrupt_callback =
        txn_db_options.interrupt_callback;

    ASSERT_OK(TransactionDB::Open(options, reopen_txn_db_options, dbname, cfs,
                                  &handles_, &db));
    ASSERT_EQ(handles_.size(), 2U);
    delta_cf_ = handles_[1];
  }

  void CleanupHotspotDataDir() {
    const std::string hotspot_dir = dbname + "/hotspot_data";
    DestroyDir(options.env, hotspot_dir).PermitUncheckedError();
  }

  CommitSequenceNumber GetCurrentCsn() const { return csn_.load(); }

  CommitSequenceNumber GetNextCsn() { return csn_.fetch_add(1); }

  Status TxnSetSnapshot(Transaction* txn) {
    txn->SetSnapshot();
    return txn->SetCsnForValidation(GetCurrentCsn());
  }

  // Legacy compatibility API; it must no longer affect Delete semantics.
  void SimulateMergeScanBarrier(Transaction* txn) {
    auto* gaussdb_txn = static_cast_with_check<GaussdbTxn>(txn);
    gaussdb_txn->SetDeltaMergeScanBarrier(GetCurrentCsn());
  }

  Status TxnCommit(Transaction* txn, CommitSequenceNumber* commit_csn) {
    const CommitSequenceNumber next_csn = GetNextCsn();
    if (commit_csn != nullptr) {
      *commit_csn = next_csn;
    }
    return txn->CommitWithCsn(next_csn);
  }

  ReadOptions GetReadOptions() const {
    ReadOptions read_options;
    read_options.snapshot_csn = GetCurrentCsn();
    Xid xmin = oldest_xid_getter_.GetOldestXid();
    read_options.xmin = xmin == kInvalidXid ? 1 : xmin;
    return read_options;
  }

  ReadOptions GetReadOptionsAt(CommitSequenceNumber snapshot_csn) const {
    ReadOptions read_options = GetReadOptions();
    read_options.snapshot_csn = snapshot_csn;
    return read_options;
  }

  Transaction* BeginNamedTxn(Xid xid, int64_t flush_threshold = -1,
                             size_t protection_bytes = 0) {
    TransactionOptions txn_options;
    txn_options.write_batch_flush_threshold = flush_threshold;
    WriteOptions write_options;
    write_options.protection_bytes_per_key = protection_bytes;
    Transaction* txn = db->BeginTransaction(write_options, txn_options);
    EXPECT_NE(txn, nullptr);
    if (txn != nullptr) {
      EXPECT_OK(txn->SetName(std::to_string(xid)));
    }
    return txn;
  }

  HotspotManager* GetHotspotManager() const {
    auto* db_impl = static_cast_with_check<DBImpl>(db->GetRootDB());
    return db_impl->GetHotspotManager();
  }

  DBImpl* GetDBImpl() const {
    return static_cast_with_check<DBImpl>(db->GetRootDB());
  }

  ColumnFamilyData* GetDeltaColumnFamilyData() const {
    auto* db_impl = GetDBImpl();
    if (db_impl == nullptr || db_impl->GetVersionSet() == nullptr ||
        db_impl->GetVersionSet()->GetColumnFamilySet() == nullptr) {
      return nullptr;
    }
    return db_impl->GetVersionSet()->GetColumnFamilySet()->GetColumnFamily(
        delta_cf_->GetName());
  }

  GDCTKey ExtractGDCTKeyOrDie(const std::string& key) const {
    GDCTKey gdct_key;
    HotspotManager* hotspot_manager = GetHotspotManager();
    if (hotspot_manager == nullptr) {
      return gdct_key;
    }
    EXPECT_TRUE(hotspot_manager->ExtractGDCTKey(key, &gdct_key));
    return gdct_key;
  }

  void ExpectReadValueAt(CommitSequenceNumber snapshot_csn,
                         const std::string& key,
                         const std::string& expected_value) {
    Transaction* reader =
        db->BeginTransaction(WriteOptions(), TransactionOptions());
    ASSERT_NE(reader, nullptr);

    Iterator* iter =
        reader->GetIterator(GetReadOptionsAt(snapshot_csn), delta_cf_);
    ASSERT_NE(iter, nullptr);
    iter->Seek(key);
    const bool valid = iter->Valid();
    const Status iter_status = iter->status();
    std::string actual_key;
    std::string actual_value;
    if (valid) {
      actual_key = iter->key().ToString();
      actual_value = iter->value().ToString();
    }
    delete iter;
    delete reader;

    ASSERT_TRUE(valid) << iter_status.ToString();
    ASSERT_EQ(actual_key, key);
    ASSERT_EQ(actual_value, expected_value);
    ASSERT_OK(iter_status);
  }

  void ExpectPointReadValueAt(CommitSequenceNumber snapshot_csn,
                              const std::string& key,
                              const std::string& expected_value) {
    Transaction* reader =
        db->BeginTransaction(WriteOptions(), TransactionOptions());
    ASSERT_NE(reader, nullptr);

    std::string actual_value;
    const Status s = reader->Get(GetReadOptionsAt(snapshot_csn), delta_cf_, key,
                                 &actual_value);
    delete reader;

    ASSERT_OK(s) << s.ToString();
    ASSERT_EQ(actual_value, expected_value);
  }

  void ExpectNotFoundAt(CommitSequenceNumber snapshot_csn,
                        const std::string& key) {
    Transaction* reader =
        db->BeginTransaction(WriteOptions(), TransactionOptions());
    ASSERT_NE(reader, nullptr);

    std::string value;
    Status s =
        reader->Get(GetReadOptionsAt(snapshot_csn), delta_cf_, key, &value);
    ASSERT_TRUE(s.IsNotFound()) << s.ToString();
    delete reader;
  }

  void ExpectTxnReadValueAt(Transaction* txn, CommitSequenceNumber snapshot_csn,
                            const std::string& key,
                            const std::string& expected_value) {
    ASSERT_NE(txn, nullptr);

    std::string actual_value;
    const Status s =
        txn->Get(GetReadOptionsAt(snapshot_csn), delta_cf_, key, &actual_value);

    ASSERT_OK(s) << s.ToString();
    ASSERT_EQ(actual_value, expected_value);
  }

  void ExpectTxnNotFoundAt(Transaction* txn, CommitSequenceNumber snapshot_csn,
                           const std::string& key) {
    ASSERT_NE(txn, nullptr);

    std::string value;
    const Status s =
        txn->Get(GetReadOptionsAt(snapshot_csn), delta_cf_, key, &value);
    ASSERT_TRUE(s.IsNotFound()) << s.ToString();
  }

  CommitSequenceNumber CommitTxnAndRefreshOldestXid(Transaction* txn, Xid xid) {
    CommitSequenceNumber commit_csn = kInvalidCsn;
    EXPECT_OK(TxnCommit(txn, &commit_csn));
    oldest_xid_getter_.RefreshOldestXid(xid + 1);
    return commit_csn;
  }

  CommitSequenceNumber CommitBaselineValue(const std::string& key,
                                           const std::string& value, Xid xid) {
    Transaction* txn = BeginNamedTxn(xid);
    EXPECT_NE(txn, nullptr);
    EXPECT_OK(txn->Put(delta_cf_, key, value));
    CommitSequenceNumber commit_csn = kInvalidCsn;
    EXPECT_OK(TxnCommit(txn, &commit_csn));
    delete txn;
    oldest_xid_getter_.RefreshOldestXid(xid + 1);
    return commit_csn;
  }

  void CommitDeltaBatch(
      const std::vector<std::pair<std::string, std::string>>& entries,
      Xid xid) {
    ASSERT_FALSE(entries.empty());
    TransactionOptions txn_options;
    // Preserve one logical Delta batch through commit so its subsequent flush
    // has the same L0 boundary as the partition workload being exercised.
    txn_options.write_batch_flush_threshold = 0;
    Transaction* txn = db->BeginTransaction(WriteOptions(), txn_options);
    ASSERT_NE(txn, nullptr);
    ASSERT_OK(txn->SetName(std::to_string(xid)));
    for (const auto& entry : entries) {
      ASSERT_OK(txn->Put(delta_cf_, entry.first, entry.second));
    }
    ASSERT_NE(CommitTxnAndRefreshOldestXid(txn, xid), kInvalidCsn);
    delete txn;
  }

  void SetDeltaAutoCompactionEnabled(bool enabled) {
    ASSERT_OK(db->SetOptions(
        delta_cf_, {{"disable_auto_compactions", enabled ? "false" : "true"}}));
  }

  void SetDeltaL0CompactionTrigger(int trigger) {
    ASSERT_OK(db->SetOptions(delta_cf_, {{"level0_file_num_compaction_trigger",
                                          std::to_string(trigger)}}));
  }

  Xid NextOldestLsnFenceXid(Xid xid) const {
    // The current mapping advances by the externally reported oldest XID;
    // unlike the former ring-buffer implementation, no test-visible XID step
    // is configurable.
    return xid + 1;
  }

  void AdvanceOldestLsnPast(Xid xid) {
    // The current XID-to-LSN mapping publishes one entry per 10,000-LSN
    // range. Drive a real transaction through the end of its current range so
    // compaction observes a fence beyond the merge transaction.
    constexpr SequenceNumber kLsnMappingRangeSize = 10000;
    const SequenceNumber current_lsn = db->GetLatestSequenceNumber();
    const SequenceNumber first_fence_lsn = current_lsn + 1;
    const SequenceNumber target_lsn =
        ((first_fence_lsn + kLsnMappingRangeSize - 1) / kLsnMappingRangeSize) *
        kLsnMappingRangeSize;
    const Xid fence_xid = NextOldestLsnFenceXid(xid);
    Transaction* txn = BeginNamedTxn(fence_xid);
    ASSERT_NE(txn, nullptr);
    for (SequenceNumber index = 0; index < target_lsn - current_lsn; ++index) {
      ASSERT_OK(txn->Put(handles_[0],
                         "gdct-oldest-lsn-fence-" + std::to_string(fence_xid) +
                             "-" + std::to_string(index),
                         "fence"));
    }
    ASSERT_NE(CommitTxnAndRefreshOldestXid(txn, fence_xid), kInvalidCsn);
    delete txn;
    ASSERT_GE(db->GetLatestSequenceNumber(), target_lsn);
    ASSERT_GE(static_cast<GaussdbTxnDB*>(db)->GetOldestSequenceNumber(
                  /*calc=*/true),
              target_lsn);
  }

  void FlushDeltaCF() { ASSERT_OK(db->Flush(FlushOptions(), delta_cf_)); }

  bool WaitForPersistentGDCTDeleteCount(uint64_t expected) {
    // Poll only the index counter. In particular, this helper must not call
    // PruneGDCTExactDeletes or request work: the test exercises the production
    // flush/compaction/SuperVersion scheduling chain without assistance.
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    const auto& deletes =
        GetDeltaColumnFamilyData()->GetPersistentGDCTDeletes();
    while (deletes->NumEntries() != expected) {
      if (std::chrono::steady_clock::now() >= deadline) return false;
      env->SleepForMicroseconds(1000);
    }
    return true;
  }

  void ExpectNoDeltaSstTombstones() {
    TablePropertiesCollection properties;
    ASSERT_OK(db->GetPropertiesOfAllTables(delta_cf_, &properties));
    for (const auto& entry : properties) {
      SCOPED_TRACE(entry.first);
      EXPECT_EQ(entry.second->num_deletions, 0U);
    }
  }

  void CompactDeltaCF() {
    CompactRangeOptions cro;
    cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
    ASSERT_OK(db->CompactRange(cro, delta_cf_, nullptr, nullptr));
  }

  Status CompactDeltaCFStatus() {
    CompactRangeOptions cro;
    cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
    return db->CompactRange(cro, delta_cf_, nullptr, nullptr);
  }

  void InjectGDCTInstallFailure(const std::string& sync_point) {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    SyncPoint::GetInstance()->SetCallBack(sync_point, [](void* arg) {
      ASSERT_NE(arg, nullptr);
      auto* status = reinterpret_cast<Status*>(arg);
      ASSERT_OK(*status);
      *status = Status::IOError("Injected GDCT install failure");
    });
    SyncPoint::GetInstance()->EnableProcessing();
  }

  void ClearSyncPointCallbacks() {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  }

  uint64_t RedoLogNumber() const {
    return static_cast_with_check<DBImpl>(db->GetRootDB())
        ->TEST_LogfileNumber();
  }

  void CheckpointColumnFamilies() {
    auto* gaussdb = static_cast_with_check<GaussdbTxnDB>(db);
    uint64_t redo_log_number = RedoLogNumber();
    ASSERT_OK(gaussdb->Checkpoint(&redo_log_number, handles_));
  }

  Status PersistBarrierEraseRecords(
      const std::vector<GDCTJournalRecord>& erased) {
    auto* db_impl = GetDBImpl();
    auto* delta_cfd = GetDeltaColumnFamilyData();
    if (db_impl == nullptr || delta_cfd == nullptr) {
      return Status::InvalidArgument("delta column family unavailable");
    }

    VersionEdit edit;
    for (const auto& record : erased) {
      edit.EraseGDCTBarrier(record.key.cuid, record.scan_min_csn,
                            record.publish_csn, record.publish_lsn);
    }
    return db_impl->ApplyGDCTManifestEdit(delta_cfd, &edit);
  }

  std::vector<uint64_t> GetLiveDeltaFileNumbers() const {
    std::vector<LiveFileMetaData> files;
    db->GetLiveFilesMetaData(&files);
    std::vector<uint64_t> result;
    for (const auto& file : files) {
      if (file.column_family_name == "delta") {
        result.push_back(file.file_number);
      }
    }
    std::sort(result.begin(), result.end());
    return result;
  }

  void InjectManifestSyncFailure() {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    SyncPoint::GetInstance()->SetCallBack(
        "VersionSet::ProcessManifestWrites:AfterSyncManifest", [](void* arg) {
          ASSERT_NE(arg, nullptr);
          auto* status = reinterpret_cast<Status*>(arg);
          ASSERT_OK(*status);
          *status = Status::IOError("Injected manifest sync failure");
        });
    SyncPoint::GetInstance()->EnableProcessing();
  }

  void IngestExternalDeltaSstWithoutGDCTProperty(
      const std::vector<std::pair<std::string, std::string>>& entries,
      uint64_t file_id) {
    ASSERT_FALSE(entries.empty());
    const std::string file_path =
        dbname + "/external-delta-" + std::to_string(file_id) + ".sst";

    SstFileWriter writer(EnvOptions(), options, delta_cf_);
    ASSERT_OK(writer.Open(file_path));
    for (const auto& [key, value] : entries) {
      ASSERT_OK(writer.Put(key, value));
    }
    ASSERT_OK(writer.Finish());

    IngestExternalFileArg arg;
    arg.column_family = delta_cf_;
    arg.external_files = {file_path};
    // A live snapshot forces external-file ingestion to allocate a non-zero
    // global sequence number, which is required by the current GaussDB
    // smallest-sequence calculation for every live SST.
    const Snapshot* snapshot = db->GetSnapshot();
    ASSERT_NE(snapshot, nullptr);
    const Status ingest_status = db->IngestExternalFiles({arg});
    db->ReleaseSnapshot(snapshot);
    ASSERT_OK(ingest_status);
  }

  std::map<SequenceNumber, CommitSequenceNumber> ReadAllVersions(
      const std::string& key, bool ignore_range_deletions = false) {
    std::map<SequenceNumber, CommitSequenceNumber> versions;
    ReadOptions read_options;
    read_options.ignore_range_deletions = ignore_range_deletions;
    read_options.xmin = oldest_xid_getter_.GetOldestXid();
    AllVersionsIterator* iter =
        db->GetAllVersionsForDelta(read_options, delta_cf_);
    EXPECT_NE(iter, nullptr);
    if (iter == nullptr) {
      return versions;
    }

    SequenceNumber version_ordinal = 0;
    iter->SeekToFirst();
    for (; iter->Valid(); iter->Next()) {
      const VersionEntry entry = iter->Entry();
      if (entry.key == key && entry.xmin_type == SequenceType::CSN) {
        // Mainline's all-version API exposes transaction visibility through
        // xmin/xmax rather than raw internal sequence numbers. A compaction
        // may safely elide an internal sequence number and report the value as
        // COMMITSEQNO_FROZEN, so compaction-specific checks accept either form.
        versions.emplace(++version_ordinal, entry.xmin);
      }
    }
    EXPECT_TRUE(iter->status().ok() || iter->status().IsAborted())
        << iter->status().ToString();
    delete iter;
    return versions;
  }

  struct DeltaScanEntry {
    std::string key;
    std::string value;
    uint64_t delete_csn;
  };

  struct DeltaScanResult {
    std::vector<DeltaScanEntry> entries;
    SequenceNumber max_visible_lsn = 0;
    uint64_t max_visible_csn = 0;
    Status status;
  };

  DeltaScanResult ScanAllVersionsForDelta(const ReadOptions& read_options) {
    DeltaScanResult result;
    AllVersionsIterator* raw_iter =
        db->GetAllVersionsForDelta(read_options, delta_cf_);
    EXPECT_NE(raw_iter, nullptr);
    if (raw_iter == nullptr) {
      result.status = Status::Aborted("GetAllVersionsForDelta returned null");
      return result;
    }

    auto* delta_iter = dynamic_cast<AllVersionsIteratorForDelta*>(raw_iter);
    EXPECT_NE(delta_iter, nullptr);

    raw_iter->SeekToFirst();
    for (; raw_iter->Valid(); raw_iter->Next()) {
      VersionEntry entry = raw_iter->Entry();
      result.entries.push_back(
          {entry.key.ToString(), entry.value.ToString(), entry.xmax});
    }
    result.status = raw_iter->status();
    if (delta_iter != nullptr) {
      result.max_visible_lsn = delta_iter->GetMaxVisibleLsn();
      result.max_visible_csn = delta_iter->GetMaxVisibleCsn();
    }
    delete raw_iter;
    return result;
  }

  MockOldestXidGetter oldest_xid_getter_;
  MockXlog xlog_;
  std::atomic<CommitSequenceNumber> csn_;
  std::vector<ColumnFamilyHandle*> handles_;
  ColumnFamilyHandle* delta_cf_ = nullptr;
};

}  // namespace

TEST_F(GDCTTxnTest, IndexAccelerationAndExactDeltaDeletesStayIsolated) {
  for (bool accelerated : {false, true}) {
    for (bool cached : {false, true}) {
      SCOPED_TRACE(accelerated);
      SCOPED_TRACE(cached);
      oldest_xid_getter_.RefreshOldestXid(kInvalidXid);
      options.enable_index_cf_acceleration = accelerated;
      options.index_cf_cache_index_and_filter_blocks = cached;
      options.index_cf_block_cache_size = 16U << 20;
      options.disable_auto_compactions = true;
      // Exercise the generic default through the combined CF sanitizer.
      options.write_buffer_size = 64U << 20;
      BlockBasedTableOptions table;
      table.block_size = 512;
      table.data_block_index_type =
          BlockBasedTableOptions::kDataBlockBinaryAndHash;
      // Even an explicit table-level request must be removed from other CFs.
      table.enable_point_block_index = true;
      options.table_factory.reset(NewBlockBasedTableFactory(table));
      ReopenWithDeltaColumnFamily();
      test::NativeKVPackComparator comparator(false);
      auto cleanup = MakeScopeGuard([&] {
        SyncPoint::GetInstance()->DisableProcessing();
        SyncPoint::GetInstance()->ClearAllCallBacks();
        CloseDBNoDelete();
      });
      ColumnFamilyOptions index_options(options);
      index_options.comparator = &comparator;
      ColumnFamilyHandle* index_cf = nullptr;
      ASSERT_OK(db->CreateColumnFamily(index_options, "index", &index_cf));
      handles_.push_back(index_cf);
      auto* manager = GetHotspotManager();
      ASSERT_NE(manager, nullptr);
      ASSERT_FALSE(GetDeltaColumnFamilyData()->IsDeltaL0PartitionEnabled());
      for (auto* cf : handles_) {
        ASSERT_EQ(db->GetOptions(cf).write_buffer_size,
                  cf == delta_cf_ ? 256U << 20 : 64U << 20);
        const auto* configured =
            db->GetOptions(cf)
                .table_factory->GetOptions<BlockBasedTableOptions>();
        ASSERT_NE(configured, nullptr);
        ASSERT_EQ(configured->enable_point_block_index,
                  accelerated && cf == index_cf);
        ASSERT_EQ(configured->cache_index_and_filter_blocks,
                  cached && cf == index_cf);
      }
      const auto index_key = [](unsigned i) {
        return test::NativeKVPackComparator::Pack(
            1 + i % 64, test::KVPackPointComparator::kAll, i, false, false,
            std::string(53, 'k'));
      };
      const auto a = MakeDeltaKey(1, 1, 99001, 1, 1);
      const auto b = MakeDeltaKey(1, 1, 99001, 2, 1);
      const Xid seed_xid =
          10000 + unsigned(accelerated) * 100 + unsigned(cached) * 10;
      std::unique_ptr<Transaction> seed(BeginNamedTxn(seed_xid));
      for (unsigned i = 0; i < 2048; ++i) {
        ASSERT_OK(
            seed->Put(index_cf, index_key(i), "index:" + std::to_string(i)));
      }
      ASSERT_OK(seed->Put(delta_cf_, a, "delta:a"));
      ASSERT_OK(seed->Put(delta_cf_, b, "delta:b"));
      ASSERT_OK(seed->Put(handles_[0], "ordinary", "default"));
      ASSERT_NE(CommitTxnAndRefreshOldestXid(seed.get(), seed_xid),
                kInvalidCsn);
      seed.reset();
      FlushOptions flush;
      flush.wait = true;
      for (auto* cf : handles_) {
        ASSERT_OK(db->Flush(flush, cf));
      }

      std::atomic<uint64_t> hits{0};
      SyncPoint::GetInstance()->SetCallBack("Block_kIndex::GetPointBlock",
                                            [&](void*) { ++hits; });
      SyncPoint::GetInstance()->SetCallBack(
          "IndexBlockIter::Seek:ComparatorPointIndex", [&](void*) { ++hits; });
      SyncPoint::GetInstance()->EnableProcessing();
      std::unique_ptr<Transaction> reader(BeginNamedTxn(seed_xid + 1));
      std::string value;
      for (unsigned i = 0; i < 2048; ++i) {
        ASSERT_OK(
            reader->Get(GetReadOptions(), index_cf, index_key(i), &value));
        ASSERT_EQ(value, "index:" + std::to_string(i));
      }
      ASSERT_EQ(hits.load() > 0, accelerated);
      const uint64_t index_hits = hits.load();
      ASSERT_OK(reader->Get(GetReadOptions(), delta_cf_, a, &value));
      ASSERT_EQ(value, "delta:a");
      ASSERT_OK(reader->Get(GetReadOptions(), handles_[0], "ordinary", &value));
      ASSERT_EQ(value, "default");
      ASSERT_EQ(hits.load(), index_hits);
      reader.reset();

      // The same transaction uses exact GDCT deletion only for delta. Both
      // index and default keep their ordinary tombstone/version behavior.
      std::unique_ptr<Transaction> change(BeginNamedTxn(seed_xid + 1, 0, 8));
      ASSERT_OK(change->Put(index_cf, index_key(7), "updated"));
      ASSERT_OK(change->Delete(index_cf, index_key(8)));
      ASSERT_OK(change->Delete(delta_cf_, a));
      ASSERT_OK(change->Delete(handles_[0], "ordinary"));
      CommitSequenceNumber change_csn = kInvalidCsn;
      ASSERT_OK(TxnCommit(change.get(), &change_csn));
      change.reset();
      oldest_xid_getter_.RefreshOldestXid(seed_xid + 2);
      ASSERT_EQ(GetHotspotManager(), manager);
      ASSERT_EQ(GetDeltaColumnFamilyData()->mem()->GetGDCTDeleteCount(), 1U);
      reader.reset(BeginNamedTxn(seed_xid + 2));
      ASSERT_OK(reader->Get(GetReadOptionsAt(change_csn), index_cf,
                            index_key(7), &value));
      ASSERT_EQ(value, "index:7");
      ASSERT_OK(
          reader->Get(GetReadOptionsAt(change_csn), delta_cf_, a, &value));
      ASSERT_EQ(value, "delta:a");
      reader.reset();
      const auto verify_current = [&] {
        std::unique_ptr<Transaction> current(BeginNamedTxn(seed_xid + 2));
        ASSERT_OK(
            current->Get(GetReadOptions(), index_cf, index_key(7), &value));
        ASSERT_EQ(value, "updated");
        ASSERT_TRUE(
            current->Get(GetReadOptions(), index_cf, index_key(8), &value)
                .IsNotFound());
        ASSERT_TRUE(
            current->Get(GetReadOptions(), delta_cf_, a, &value).IsNotFound());
        ASSERT_OK(current->Get(GetReadOptions(), delta_cf_, b, &value));
        ASSERT_EQ(value, "delta:b");
        ASSERT_TRUE(
            current->Get(GetReadOptions(), handles_[0], "ordinary", &value)
                .IsNotFound());
        for (auto* cf : {index_cf, delta_cf_}) {
          const uint64_t before_scan = hits.load();
          std::unique_ptr<Iterator> it(
              current->GetIterator(GetReadOptions(), cf));
          unsigned count = 0;
          for (it->SeekToFirst(); it->Valid(); it->Next()) {
            ++count;
          }
          ASSERT_OK(it->status());
          ASSERT_EQ(count, cf == index_cf ? 2047U : 1U);
          ASSERT_EQ(hits.load(), before_scan);
        }
      };
      verify_current();
      for (auto* cf : handles_) {
        ASSERT_OK(db->Flush(flush, cf));
        ASSERT_OK(
            db->CompactRange(CompactRangeOptions(), cf, nullptr, nullptr));
      }
      verify_current();
      CloseDBNoDelete();
      ColumnFamilyOptions reopened_index(options);
      reopened_index.comparator = &comparator;
      ASSERT_OK(TransactionDB::Open(
          options, txn_db_options, dbname,
          {{kDefaultColumnFamilyName, ColumnFamilyOptions(options)},
           {"delta", ColumnFamilyOptions(options)},
           {"index", reopened_index}},
          &handles_, &db));
      delta_cf_ = handles_[1];
      index_cf = handles_[2];
      ASSERT_NE(GetHotspotManager(), nullptr);
      ASSERT_FALSE(GetDeltaColumnFamilyData()->IsDeltaL0PartitionEnabled());
      verify_current();
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->ClearAllCallBacks();
      CloseDBNoDelete();
    }
  }
}

TEST_F(GDCTTxnTest, IndexLatestPointHistoriesSnapshotsAndPublishedFallback) {
  test::NativeKVPackComparator comparator(false);
  auto cleanup = MakeScopeGuard([&] { CloseDBNoDelete(); });
  ColumnFamilyOptions cf_options(options);
  cf_options.comparator = &comparator;
  cf_options.merge_operator =
      MergeOperators::CreateFromStringId("stringappend");
  ColumnFamilyHandle *index = nullptr, *control = nullptr;
  ASSERT_OK(db->CreateColumnFamily(cf_options, "index", &index));
  handles_.push_back(index);
  ASSERT_OK(db->CreateColumnFamily(cf_options, "index_control", &control));
  handles_.push_back(control);
  oldest_xid_getter_.RefreshOldestXid(1);
  const auto pack = [](unsigned n) {
    return test::NativeKVPackComparator::Pack(
        1, test::KVPackPointComparator::kAll, n, false, false, "tail");
  };
  const auto a = pack(10), b = pack(20), low = pack(1), high = pack(99);
  std::unique_ptr<Transaction> seed(BeginNamedTxn(43000, 0));
  for (auto* cf : {index, control}) {
    ASSERT_OK(seed->PutUnlock(cf, a, "base"));
    ASSERT_OK(seed->PutUnlock(cf, b, "base"));
  }
  ASSERT_OK(TxnCommit(seed.get(), nullptr));
  seed.reset();
  for (auto* cf : {index, control}) ASSERT_OK(db->Flush(FlushOptions(), cf));
  const auto old_ro = GetReadOptions();
  std::unique_ptr<Transaction> writer(BeginNamedTxn(43001, 0));
  const auto compare = [&](Transaction* txn, const ReadOptions& ro) {
    std::array<Slice, 6> query{a, high, b, a, low, b};
    std::array<PinnableSlice, 6> va, vb;
    std::array<Status, 6> sa, sb;
    txn->MultiGet(ro, index, query.size(), query.data(), va.data(), sa.data(),
                  false);
    txn->MultiGet(ro, control, query.size(), query.data(), vb.data(), sb.data(),
                  false);
    for (size_t i = 0; i < query.size(); ++i) {
      ASSERT_EQ(sa[i].ToString(), sb[i].ToString());
      if (sa[i].ok()) {
        ASSERT_EQ(va[i], vb[i]);
      }
      std::string single;
      auto s = txn->Get(ro, index, query[i], &single);
      ASSERT_EQ(s.ToString(), sa[i].ToString());
      if (s.ok()) {
        ASSERT_EQ(single, va[i].ToString());
      }
    }
  };
  writer->SetSavePoint();
  for (unsigned round = 0; round < 32; ++round) {
    for (auto* cf : {index, control}) {
      if (round % 4 == 0) {
        ASSERT_OK(writer->PutUnlock(cf, a, std::to_string(round)));
      } else if (round % 4 == 1) {
        ASSERT_OK(writer->Merge(cf, a, "operand"));
      } else if (round % 4 == 2) {
        ASSERT_OK(writer->Delete(cf, a));
      } else {
        ASSERT_OK(writer->Merge(cf, a, "after-delete"));
      }
      ASSERT_OK(writer->Merge(cf, b, "m" + std::to_string(round)));
    }
    compare(writer.get(), GetReadOptions());
  }
  ASSERT_OK(writer->RollbackToSavePoint());
  compare(writer.get(), GetReadOptions());
  ASSERT_OK(writer->Rollback());
  writer.reset(BeginNamedTxn(43002, 0));
  writer->SetSnapshot();
  for (auto* cf : {index, control})
    ASSERT_OK(writer->PutUnlock(cf, a, "published"));
  ASSERT_OK(writer->FlushWriteBufferToDB());
  for (auto* cf : {index, control}) ASSERT_OK(db->Flush(FlushOptions(), cf));
  // The index fast path must honor the upstream command boundary just like
  // the control CF, including when our writes have already reached an SST.
  for (const auto* expected : {"base", "published"}) {
    compare(writer.get(), GetReadOptions());
    for (auto* cf : {index, control}) {
      std::string own_value;
      ASSERT_OK(writer->Get(GetReadOptions(), cf, a, &own_value));
      EXPECT_EQ(own_value, expected);
      std::unique_ptr<Iterator> it(writer->GetIterator(GetReadOptions(), cf));
      it->Seek(a);
      ASSERT_TRUE(it->Valid()) << it->status().ToString();
      EXPECT_EQ(it->key().ToString(), a);
      EXPECT_EQ(it->value().ToString(), expected);
      ASSERT_OK(it->status());
    }
    writer->SetSnapshot();
  }
  for (auto* cf : {index, control}) {
    ASSERT_OK(writer->PutUnlock(cf, low, "low"));
    ASSERT_OK(writer->PutUnlock(cf, high, "high"));
  }
  compare(writer.get(), GetReadOptions());
  std::unique_ptr<Transaction> reader(BeginNamedTxn(43003, 0));
  compare(reader.get(), old_ro);
  std::string value;
  ASSERT_OK(reader->Get(old_ro, index, a, &value));
  ASSERT_EQ(value, "base");
  ASSERT_OK(TxnCommit(writer.get(), nullptr));
  writer.reset();
  compare(reader.get(), old_ro);
  ASSERT_OK(reader->Get(old_ro, index, a, &value));
  ASSERT_EQ(value, "base");
  compare(reader.get(), GetReadOptions());
  ASSERT_OK(reader->Get(GetReadOptions(), index, a, &value));
  ASSERT_EQ(value, "published");
}

TEST_F(GDCTTxnTest, IndexPointReadEmptyPublishedAndStackBatchIsolation) {
  test::NativeKVPackComparator comparator(false);
  auto cleanup = MakeScopeGuard([&] { CloseDBNoDelete(); });
  ColumnFamilyOptions cf_options(options);
  cf_options.comparator = &comparator;
  ColumnFamilyHandle *index = nullptr, *control = nullptr;
  ASSERT_OK(db->CreateColumnFamily(cf_options, "index", &index));
  handles_.push_back(index);
  ASSERT_OK(db->CreateColumnFamily(cf_options, "index_control", &control));
  handles_.push_back(control);
  auto key = test::NativeKVPackComparator::Pack(
      3, test::KVPackPointComparator::kAll, 17, false, false, "tail");
  oldest_xid_getter_.RefreshOldestXid(1);
  std::unique_ptr<Transaction> seed(BeginNamedTxn(41000, 0));
  for (auto* cf : {index, control}) ASSERT_OK(seed->PutUnlock(cf, key, "base"));
  ASSERT_OK(TxnCommit(seed.get(), nullptr));
  seed.reset();
  for (auto* cf : {index, control}) ASSERT_OK(db->Flush(FlushOptions(), cf));
  unsigned empty = 0, stack = 0, heap = 0;
  SyncPoint::GetInstance()->SetCallBack("IndexPointRead::EmptyBatch",
                                        [&](void*) { ++empty; });
  SyncPoint::GetInstance()->SetCallBack("IndexPointRead::StackIterator",
                                        [&](void*) { ++stack; });
  SyncPoint::GetInstance()->SetCallBack("WBWI::GetFromBatch::HeapIterator",
                                        [&](void*) { ++heap; });
  SyncPoint::GetInstance()->EnableProcessing();
  std::unique_ptr<Transaction> txn(BeginNamedTxn(41001, 0));
  std::string value;
  ReadOptions invalid;
  ASSERT_FALSE(txn->Get(invalid, index, key, &value).ok());
  ASSERT_EQ(empty, 0U);
  ASSERT_EQ(stack, 0U);
  ASSERT_OK(txn->Get(GetReadOptions(), index, key, &value));
  ASSERT_EQ(value, "base");
  ASSERT_EQ(empty, 1U);
  ASSERT_EQ(heap, 0U);
  ASSERT_OK(txn->Get(GetReadOptions(), control, key, &value));
  ASSERT_EQ(empty, 1U);
  ASSERT_EQ(heap, 1U);
  ASSERT_OK(txn->GetWriteBatch()->PutLogData("marker-only"));
  ASSERT_EQ(txn->GetWriteBatch()->GetWriteBatch()->Count(), 0U);
  ASSERT_OK(txn->Get(GetReadOptions(), index, key, &value));
  ASSERT_EQ(empty, 2U);
  // Direct WBWI inserts deliberately stay unflushed to exercise the local
  // batch, independent of the transaction's automatic publish threshold.
  for (auto* cf : {index, control})
    ASSERT_OK(txn->GetWriteBatch()->Put(cf, key, "buffered"));
  ASSERT_OK(txn->Get(GetReadOptions(), index, key, &value));
  ASSERT_EQ(value, "buffered");
  ASSERT_EQ(stack, 1U);
  ASSERT_EQ(heap, 1U);
  ASSERT_OK(txn->Get(GetReadOptions(), control, key, &value));
  ASSERT_EQ(value, "buffered");
  ASSERT_EQ(heap, 2U);
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ASSERT_EQ(txn->GetWriteBatch()->GetWriteBatch()->Count(), 0U);
  for (auto* cf : {index, control}) ASSERT_OK(db->Flush(FlushOptions(), cf));
  ASSERT_OK(txn->Get(GetReadOptions(), index, key, &value));
  ASSERT_EQ(value, "buffered");
  {
    Slice query(key);
    PinnableSlice own;
    Status status;
    txn->MultiGet(GetReadOptions(), index, 1, &query, &own, &status, false);
    ASSERT_OK(status);
    ASSERT_EQ(own.ToString(), "buffered");
  }
  std::unique_ptr<Transaction> other(BeginNamedTxn(41002, 0));
  ASSERT_OK(other->Get(GetReadOptions(), index, key, &value));
  ASSERT_EQ(value, "base");
  other.reset();
  ASSERT_OK(txn->Rollback());
  txn.reset();
  txn.reset(BeginNamedTxn(41003, 0));
  txn->SetSavePoint();
  ASSERT_OK(txn->GetWriteBatch()->Delete(index, key));
  ASSERT_TRUE(txn->Get(GetReadOptions(), index, key, &value).IsNotFound());
  ASSERT_OK(txn->RollbackToSavePoint());
  ASSERT_OK(txn->Get(GetReadOptions(), index, key, &value));
  ASSERT_EQ(value, "base");
  ASSERT_OK(txn->Rollback());
}

TEST_F(GDCTTxnTest, IndexPointReadMultiGetMixedMergeDuplicatesAndEmpty) {
  test::NativeKVPackComparator comparator(false);
  auto cleanup = MakeScopeGuard([&] { CloseDBNoDelete(); });
  ColumnFamilyOptions cf_options(options);
  cf_options.comparator = &comparator;
  cf_options.merge_operator =
      MergeOperators::CreateFromStringId("stringappend");
  ColumnFamilyHandle *index = nullptr, *control = nullptr;
  ASSERT_OK(db->CreateColumnFamily(cf_options, "index", &index));
  handles_.push_back(index);
  ASSERT_OK(db->CreateColumnFamily(cf_options, "index_control", &control));
  handles_.push_back(control);
  std::vector<std::string> key;
  for (unsigned i = 0; i < 6; ++i)
    key.push_back(test::NativeKVPackComparator::Pack(
        1 + i, test::KVPackPointComparator::kAll, i, false, false, "tail"));
  std::unique_ptr<Transaction> seed(BeginNamedTxn(42000, 0));
  for (auto* cf : {index, control})
    for (unsigned i = 0; i < 4; ++i)
      ASSERT_OK(seed->PutUnlock(cf, key[i], "base"));
  ASSERT_OK(TxnCommit(seed.get(), nullptr));
  seed.reset();
  for (auto* cf : {index, control}) ASSERT_OK(db->Flush(FlushOptions(), cf));
  unsigned local = 0, empty = 0, heap = 0;
  SyncPoint::GetInstance()->SetCallBack("IndexPointRead::MultiStackIterator",
                                        [&](void*) { ++local; });
  SyncPoint::GetInstance()->SetCallBack("IndexPointRead::MultiEmptyBatch",
                                        [&](void*) { ++empty; });
  SyncPoint::GetInstance()->SetCallBack("WBWI::GetFromBatch::HeapIterator",
                                        [&](void*) { ++heap; });
  SyncPoint::GetInstance()->EnableProcessing();
  std::unique_ptr<Transaction> txn(BeginNamedTxn(42001, 0));
  std::vector<Slice> query{key[3], key[0], key[4], key[1],
                           key[3], key[2], key[5]};
  const auto compare = [&] {
    std::vector<PinnableSlice> a(query.size()), b(query.size());
    std::vector<Status> sa(query.size()), sb(query.size());
    txn->MultiGet(GetReadOptions(), index, query.size(), query.data(), a.data(),
                  sa.data(), false);
    txn->MultiGet(GetReadOptions(), control, query.size(), query.data(),
                  b.data(), sb.data(), false);
    for (size_t n = 0; n < query.size(); ++n) {
      ASSERT_EQ(sa[n].ToString(), sb[n].ToString());
      if (sa[n].ok()) {
        ASSERT_EQ(a[n], b[n]);
      }
    }
  };
  compare();
  ASSERT_EQ(empty, 1U);
  ASSERT_EQ(local, 0U);
  ASSERT_EQ(heap, query.size());
  txn->MultiGet(GetReadOptions(), index, 0, nullptr, nullptr, nullptr, false);
  for (auto* cf : {index, control}) {
    ASSERT_OK(txn->GetWriteBatch()->Put(cf, key[0], "local"));
    ASSERT_OK(txn->GetWriteBatch()->Delete(cf, key[1]));
    ASSERT_OK(txn->GetWriteBatch()->Merge(cf, key[2], "operand"));
    ASSERT_OK(txn->GetWriteBatch()->Put(cf, key[4], "new"));
    ASSERT_OK(txn->GetWriteBatch()->Merge(cf, key[5], "alone"));
    ASSERT_OK(txn->GetWriteBatch()->SingleDelete(cf, key[3]));
  }
  compare();
  ASSERT_EQ(local, 1U);
  ASSERT_EQ(heap, 2 * query.size());
  std::string value;
  ASSERT_OK(txn->Get(GetReadOptions(), index, key[2], &value));
  ASSERT_EQ(value, "base,operand");
  ASSERT_OK(txn->Get(GetReadOptions(), index, key[5], &value));
  ASSERT_EQ(value, "alone");
  // A batch containing only a different CF must not be mistaken for globally
  // empty, but index lookups still return the original DB value.
  txn->GetWriteBatch()->Clear();
  ASSERT_OK(txn->GetWriteBatch()->Put(control, key[0], "other-cf"));
  ASSERT_OK(txn->Get(GetReadOptions(), index, key[0], &value));
  ASSERT_EQ(value, "base");
  txn->GetWriteBatch()->Clear();
  compare();
  std::sort(query.begin(), query.end(), [&](const Slice& a, const Slice& b) {
    return comparator.Compare(a, b) < 0;
  });
  std::vector<PinnableSlice> values(query.size());
  std::vector<Status> statuses(query.size());
  txn->MultiGet(GetReadOptions(), index, query.size(), query.data(),
                values.data(), statuses.data(), true);
  for (size_t i = 0; i < query.size(); ++i) {
    std::string expected;
    auto s = txn->Get(GetReadOptions(), index, query[i], &expected);
    ASSERT_EQ(s.ToString(), statuses[i].ToString());
    if (s.ok()) {
      ASSERT_EQ(values[i].ToString(), expected);
    }
  }
  ASSERT_OK(txn->Rollback());
}

TEST_F(GDCTTxnTest,
       IndexIteratorBorrowsOnlyPublishedDirectoryAndStaysIsolated) {
  options.enable_index_cf_acceleration = true;
  options.index_cf_cache_index_and_filter_blocks = false;
  options.disable_auto_compactions = true;
  BlockBasedTableOptions table;
  table.block_size = 512;
  options.table_factory.reset(NewBlockBasedTableFactory(table));
  ReopenWithDeltaColumnFamily();
  test::NativeKVPackComparator comparator(false);
  auto cleanup = MakeScopeGuard([&] { CloseDBNoDelete(); });
  ColumnFamilyOptions cf_options(options);
  cf_options.comparator = &comparator;
  ColumnFamilyHandle *index = nullptr, *control = nullptr;
  ASSERT_OK(db->CreateColumnFamily(cf_options, "index", &index));
  handles_.push_back(index);
  ASSERT_OK(db->CreateColumnFamily(cf_options, "index_control", &control));
  handles_.push_back(control);
  const auto key = [](unsigned n) {
    return test::NativeKVPackComparator::Pack(
        1 + n % 64, test::KVPackPointComparator::kAll, n, false, false,
        std::string(53, 'k'));
  };
  std::unique_ptr<Transaction> writer(BeginNamedTxn(31000, 0));
  for (unsigned n = 0; n < 4096; ++n) {
    for (auto* cf : {index, control}) {
      ASSERT_OK(writer->PutUnlock(cf, key(n), std::to_string(n)));
    }
  }
  ASSERT_NE(CommitTxnAndRefreshOldestXid(writer.get(), 31000), kInvalidCsn);
  writer.reset();
  ASSERT_OK(db->Flush(FlushOptions(), index));
  ASSERT_OK(db->Flush(FlushOptions(), control));
  unsigned builds = 0, borrows = 0, direct = 0, referenced = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "Block_kIndex::BuildComparatorPointIndexOnce", [&](void*) { ++builds; });
  SyncPoint::GetInstance()->SetCallBack(
      "IndexIterator::BorrowDirectory", [&](void*) { ++borrows; });
  SyncPoint::GetInstance()->SetCallBack(
      "IndexIterator::DirectComparator", [&](void*) { ++direct; });
  SyncPoint::GetInstance()->SetCallBack(
      "IndexIterator::ReferencedSuperVersion", [&](void*) { ++referenced; });
  SyncPoint::GetInstance()->EnableProcessing();
  std::string low_key = key(7), high_key = key(71);
  Slice lower(low_key), upper(high_key);
  ReadOptions ro = GetReadOptions();
  ro.iterate_lower_bound = &lower;
  ro.iterate_upper_bound = &upper;
  const auto check = [&](ColumnFamilyHandle* cf) {
    std::unique_ptr<AllVersionsIterator> it(db->GetAllVersionsForDelta(ro, cf));
    ASSERT_NE(it, nullptr);
    it->SeekToFirst();
    ASSERT_TRUE(it->Valid());
    EXPECT_EQ(it->Entry().key, Slice(low_key));
    EXPECT_EQ(it->Entry().value, Slice("7"));
    it->Next();
    EXPECT_FALSE(it->Valid());
    EXPECT_OK(it->status());
  };
  check(index);
  ASSERT_EQ(builds, 0U);
  ASSERT_EQ(borrows, 0U);
  ASSERT_EQ(direct, 1U);
  ASSERT_EQ(referenced, 1U);
  check(control);
  ASSERT_EQ(direct, 1U);
  ASSERT_EQ(referenced, 1U);
  std::unique_ptr<Transaction> reader(BeginNamedTxn(31001));
  std::string value;
  ASSERT_OK(reader->Get(GetReadOptions(), index, low_key, &value));
  ASSERT_GT(builds, 0U);
  const auto before = builds;
  check(index);
  ASSERT_GT(borrows, 0U);
  ASSERT_EQ(builds, before);
  auto scan = std::unique_ptr<Iterator>(reader->GetIterator(ro, index));
  scan->Seek(low_key);
  ASSERT_TRUE(scan->Valid());
  ASSERT_EQ(scan->key(), Slice(low_key));
  scan->Next();
  ASSERT_FALSE(scan->Valid());
  ASSERT_OK(scan->status());
  scan.reset();
  reader.reset();
  ASSERT_EQ(builds, before);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

TEST_F(GDCTTxnTest, IndexIteratorAllVersionsMatchControlAcrossRollbackAndFlush) {
  test::NativeKVPackComparator comparator(false);
  auto cleanup = MakeScopeGuard([&] { CloseDBNoDelete(); });
  ColumnFamilyOptions cf_options(options);
  cf_options.comparator = &comparator;
  ColumnFamilyHandle *index = nullptr, *control = nullptr;
  ASSERT_OK(db->CreateColumnFamily(cf_options, "index", &index));
  handles_.push_back(index);
  ASSERT_OK(db->CreateColumnFamily(cf_options, "index_control", &control));
  handles_.push_back(control);
  std::string key = test::NativeKVPackComparator::Pack(
      9, test::KVPackPointComparator::kAll, 100, false, false,
      std::string(53, 'k'));
  std::string end = test::NativeKVPackComparator::Pack(
      9, test::KVPackPointComparator::kAll, 101, false, false,
      std::string(53, 'k'));
  Slice lower(key), upper(end);
  const auto versions = [&](ColumnFamilyHandle* cf) {
    ReadOptions ro = GetReadOptions();
    ro.iterate_lower_bound = &lower;
    ro.iterate_upper_bound = &upper;
    std::unique_ptr<AllVersionsIterator> it(db->GetAllVersionsForDelta(ro, cf));
    std::vector<std::string> rows;
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      auto e = it->Entry();
      rows.push_back(e.key.ToString() + ":" + e.value.ToString() + ":" +
                     std::to_string(e.xmin) + ":" + std::to_string(e.xmax) +
                     ":" + std::to_string(static_cast<int>(e.xmin_type)) +
                     ":" + std::to_string(static_cast<int>(e.xmax_type)));
    }
    EXPECT_OK(it->status());
    return rows;
  };
  // Preserve the history on both CFs while aborted and pending records coexist.
  oldest_xid_getter_.RefreshOldestXid(1);
  for (unsigned round = 0; round < 8; ++round) {
    std::unique_ptr<Transaction> txn(BeginNamedTxn(32000 + round, 0));
    for (auto* cf : {index, control}) {
      ASSERT_OK(txn->PutUnlock(cf, key, "v" + std::to_string(round)));
    }
    ASSERT_OK(static_cast<GaussdbTxn*>(txn.get())->FlushWriteBufferToDB());
    ASSERT_EQ(versions(index), versions(control));
    if (round % 3 == 1) {
      ASSERT_OK(txn->Rollback());
    } else {
      ASSERT_OK(TxnCommit(txn.get(), nullptr));
    }
    txn.reset();
    std::unique_ptr<Transaction> del(BeginNamedTxn(33000 + round, 0));
    for (auto* cf : {index, control}) ASSERT_OK(del->Delete(cf, key));
    ASSERT_OK(static_cast<GaussdbTxn*>(del.get())->FlushWriteBufferToDB());
    ASSERT_EQ(versions(index), versions(control));
    if (round % 2) {
      ASSERT_OK(del->Rollback());
    } else {
      ASSERT_OK(TxnCommit(del.get(), nullptr));
    }
    del.reset();
    ASSERT_EQ(versions(index), versions(control));
    for (auto* cf : {index, control}) ASSERT_OK(db->Flush(FlushOptions(), cf));
    ASSERT_EQ(versions(index), versions(control));
  }
}

TEST_F(GDCTTxnTest, IndexIteratorViewsSurviveConcurrentFlushAndCompaction) {
  test::NativeKVPackComparator comparator(false);
  auto cleanup = MakeScopeGuard([&] { CloseDBNoDelete(); });
  ColumnFamilyOptions cf_options(options);
  cf_options.comparator = &comparator;
  ColumnFamilyHandle* index = nullptr;
  ASSERT_OK(db->CreateColumnFamily(cf_options, "index", &index));
  handles_.push_back(index);
  const auto key = [](uint64_t n) {
    return test::NativeKVPackComparator::Pack(
        1, test::KVPackPointComparator::kAll, n, false, false,
        std::string(53, 'k'));
  };
  oldest_xid_getter_.RefreshOldestXid(1);
  std::unique_ptr<Transaction> seed(BeginNamedTxn(41000, 0));
  for (unsigned n = 0; n < 256; ++n) ASSERT_OK(seed->PutUnlock(index, key(n), "stable"));
  ASSERT_OK(TxnCommit(seed.get(), nullptr));
  seed.reset();
  ASSERT_OK(db->Flush(FlushOptions(), index));
  std::atomic<bool> start{false};
  std::vector<std::thread> readers;
  for (unsigned t = 0; t < 2; ++t) readers.emplace_back([&, t] {
    while (!start.load(std::memory_order_acquire)) std::this_thread::yield();
    std::unique_ptr<Transaction> txn(BeginNamedTxn(41001 + t, 0));
    for (unsigned n = 0; n < 200; ++n) {
      auto low_key = key(n % 256), high_key = key(n % 256 + 1);
      Slice lower(low_key), upper(high_key);
      auto ro = GetReadOptions();
      ro.iterate_lower_bound = &lower;
      ro.iterate_upper_bound = &upper;
      std::unique_ptr<AllVersionsIterator> av(db->GetAllVersionsForDelta(ro, index));
      av->SeekToFirst();
      ASSERT_TRUE(av->Valid());
      ASSERT_EQ(av->Entry().value, Slice("stable"));
      ASSERT_OK(av->status());
      std::unique_ptr<Iterator> it(txn->GetIterator(ro, index));
      it->Seek(low_key);
      ASSERT_TRUE(it->Valid());
      ASSERT_EQ(it->key(), Slice(low_key));
      ASSERT_EQ(it->value(), Slice("stable"));
      it->Next();
      ASSERT_FALSE(it->Valid());
      ASSERT_OK(it->status());
    }
  });
  start.store(true, std::memory_order_release);
  for (unsigned round = 0; round < 6; ++round) {
    std::unique_ptr<Transaction> txn(BeginNamedTxn(42000 + round, 0));
    for (unsigned n = 0; n < 128; ++n)
      ASSERT_OK(txn->PutUnlock(index, key(10000 + round * 128 + n), "new"));
    ASSERT_OK(TxnCommit(txn.get(), nullptr));
    txn.reset();
    ASSERT_OK(db->Flush(FlushOptions(), index));
    ASSERT_OK(db->CompactRange(CompactRangeOptions(), index, nullptr, nullptr));
  }
  for (auto& reader : readers) reader.join();
}

TEST_F(GDCTTxnTest, IndexIteratorComparatorAliasesAndDroppedCFKeepViews) {
  test::NativeKVPackComparator comparator(true);
  auto cleanup = MakeScopeGuard([&] { CloseDBNoDelete(); });
  ColumnFamilyOptions cf_options(options);
  cf_options.comparator = &comparator;
  ColumnFamilyHandle *index = nullptr, *control = nullptr;
  ASSERT_OK(db->CreateColumnFamily(cf_options, "index", &index));
  handles_.push_back(index);
  ASSERT_OK(db->CreateColumnFamily(cf_options, "index_control", &control));
  handles_.push_back(control);
  auto a = test::NativeKVPackComparator::Pack(
      1, test::KVPackPointComparator::kBpchar, 0, false, false, "Ab  ", true);
  auto b = test::NativeKVPackComparator::Pack(
      1, test::KVPackPointComparator::kBpchar, 0, false, false, "aB", true);
  ASSERT_EQ(comparator.Compare(a, b), 0);
  ASSERT_NE(a, b);
  oldest_xid_getter_.RefreshOldestXid(1);
  for (unsigned round = 0; round < 4; ++round) {
    std::unique_ptr<Transaction> txn(BeginNamedTxn(43000 + round, 0));
    const auto& k = round % 2 ? b : a;
    for (auto* cf : {index, control}) {
      if (round == 2) ASSERT_OK(txn->Delete(cf, k));
      else ASSERT_OK(txn->PutUnlock(cf, k, "v" + std::to_string(round)));
    }
    ASSERT_OK(TxnCommit(txn.get(), nullptr));
  }
  for (auto* cf : {index, control}) ASSERT_OK(db->Flush(FlushOptions(), cf));
  std::string low = a.substr(0, 8), high = low;
  high.back() = 2;
  Slice lower(low), upper(high);
  auto ro = GetReadOptions();
  ro.iterate_lower_bound = &lower;
  ro.iterate_upper_bound = &upper;
  std::unique_ptr<AllVersionsIterator> old(db->GetAllVersionsForDelta(ro, index));
  const auto read = [](AllVersionsIterator* it) {
    std::vector<std::string> out;
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      const auto e = it->Entry();
      out.push_back(e.key.ToString() + e.value.ToString() + std::to_string(e.xmin) + ":" +
                    std::to_string(e.xmax) + ":" +
                    std::to_string(static_cast<int>(e.xmax_type)));
    }
    EXPECT_OK(it->status());
    return out;
  };
  std::unique_ptr<AllVersionsIterator> reference(db->GetAllVersionsForDelta(ro, control));
  const auto expected = read(reference.get());
  ASSERT_FALSE(expected.empty());
  ASSERT_EQ(read(old.get()), expected);
  ASSERT_OK(db->DropColumnFamily(index));
  handles_.erase(std::find(handles_.begin(), handles_.end(), index));
  delete index;
  ASSERT_EQ(read(old.get()), expected);
  old.reset(); reference.reset();
}

TEST(GlobalDeleteCountTableTest, StateMachineUsesStrictReadVisibility) {
  GlobalDeleteCountTable table(/*num_shards=*/4);
  const GDCTKey key = MakeGDCTKey(1, 2, 3);

  // No entry yet: nothing hidden.
  EXPECT_FALSE(table.ShouldHideForRead(key, /*row_csn=*/5,
                                       /*reader_snap_csn=*/100));
  EXPECT_FALSE(table.IsTracked(key));

  table.ApplyFlushChange(key, GDCTFileRef{101});
  EXPECT_TRUE(table.IsTracked(key));
  EXPECT_EQ(table.GetRefCount(key), 1);
  // Entry exists but no barrier: nothing hidden.
  EXPECT_FALSE(table.ShouldHideForRead(key, /*row_csn=*/5,
                                       /*reader_snap_csn=*/100));

  // No pending API anymore; publish directly.
  EXPECT_TRUE(table.GetAllCommittedBarriers().empty());

  // Publish barrier: scan_min_csn=15, publish_csn=20, publish_lsn=10.
  ASSERT_TRUE(table.PublishCommittedRecord(key, /*scan_min_csn=*/15,
                                           /*publish_csn=*/20,
                                           /*publish_lsn=*/10));
  const auto records = table.GetAllCommittedBarriers();
  ASSERT_EQ(records.size(), 1U);
  EXPECT_EQ(records[0].key.cuid, key.cuid);
  EXPECT_EQ(records[0].scan_min_csn, 15U);
  EXPECT_EQ(records[0].publish_csn, 20U);
  EXPECT_EQ(records[0].publish_lsn, 10U);

  // reader_snap_csn=20 <= publish_csn=20: not hidden
  EXPECT_FALSE(table.ShouldHideForRead(key, /*row_csn=*/5,
                                       /*reader_snap_csn=*/20));
  // reader_snap_csn=21 > publish_csn=20 and row_csn=5 < scan_min_csn=15.
  EXPECT_TRUE(table.ShouldHideForRead(key, /*row_csn=*/5,
                                      /*reader_snap_csn=*/21));
  // row_csn=15 >= scan_min_csn=15: not hidden.
  EXPECT_FALSE(table.ShouldHideForRead(key, /*row_csn=*/15,
                                       /*reader_snap_csn=*/21));
}

TEST(GlobalDeleteCountTableTest, CompactionDropUsesPublishLsnAndScanMinCsn) {
  GlobalDeleteCountTable table(/*num_shards=*/4);
  const GDCTKey key = MakeGDCTKey(10, 20, 30);

  // No barrier yet: can't drop.
  EXPECT_FALSE(table.ShouldDropDuringCompaction(
      key, /*row_csn=*/40, /*oldest_sequence_number=*/UINT64_MAX));

  ASSERT_TRUE(table.PublishCommittedRecord(key, /*scan_min_csn=*/50,
                                           /*publish_csn=*/80,
                                           /*publish_lsn=*/100));
  // oldest=100 <= publish_lsn=100: can't drop
  EXPECT_FALSE(table.ShouldDropDuringCompaction(
      key, /*row_csn=*/40, /*oldest_sequence_number=*/100));
  // oldest=101 > publish_lsn=100 and row_csn=40 < scan_min_csn=50: drop
  EXPECT_TRUE(table.ShouldDropDuringCompaction(key, /*row_csn=*/40,
                                               /*oldest_sequence_number=*/101));
  // row_csn=51 >= scan_min_csn=50: can't drop
  EXPECT_FALSE(table.ShouldDropDuringCompaction(
      key, /*row_csn=*/51, /*oldest_sequence_number=*/101));
}

TEST(GlobalDeleteCountTableTest, FileRefsAreDeduplicatedAndKeepLowestMinSeq) {
  GlobalDeleteCountTable table(/*num_shards=*/4);
  const GDCTKey key = MakeGDCTKey(7, 8, 9);

  table.ApplyFlushChange(key, GDCTFileRef{/*file_id=*/1, /*min_seq=*/200});
  table.ApplyFlushChange(key, GDCTFileRef{/*file_id=*/1, /*min_seq=*/80});
  table.ApplyFlushChange(key, GDCTFileRef{/*file_id=*/2, /*min_seq=*/300});
  EXPECT_TRUE(table.IsTracked(key));
  EXPECT_EQ(table.GetRefCount(key), 2);

  ASSERT_TRUE(table.PublishCommittedRecord(key, /*scan_min_csn=*/50,
                                           /*publish_csn=*/60,
                                           /*publish_lsn=*/100));
  EXPECT_TRUE(
      table.GetObsoleteBarrierRecords(/*min_unflushed_seq=*/200).empty());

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

TEST(GlobalDeleteCountTableTest, RollbackClearsPendingButKeepsFileRefs) {
  GlobalDeleteCountTable table(/*num_shards=*/4);
  const GDCTKey key = MakeGDCTKey(4, 5, 6);

  table.ApplyFlushChange(key, GDCTFileRef{44});

  EXPECT_TRUE(table.IsTracked(key));
  EXPECT_EQ(table.GetRefCount(key), 1);
  EXPECT_TRUE(table.GetAllCommittedBarriers().empty());
  // No barrier: nothing hidden.
  EXPECT_FALSE(table.ShouldHideForRead(key, /*row_csn=*/5,
                                       /*reader_snap_csn=*/100));

  table.UntrackFiles(key, {44});
  EXPECT_FALSE(table.IsTracked(key));
}

TEST_F(GDCTTxnTest, NewDatabaseInitializesDeltaRuntimeWithoutReopen) {
  VerifyFreshDeltaWorkload();
}

TEST_F(GDCTTxnTest, PublishedDeletesRespectCommandSnapshotLikeNative) {
  for (bool gdct : {false, true}) {
    SCOPED_TRACE(gdct);
    options.delta_options.enable_gdct = gdct;
    ReopenWithDeltaColumnFamily();
    std::vector<std::pair<std::string, std::string>> entries;
    for (uint32_t row = 0; row < 32; ++row)
      entries.emplace_back(MakeDeltaKey(1, 2, 9500, row, 1), "old");
    CommitDeltaBatch(entries, 1500);
    std::unique_ptr<Transaction> txn(BeginNamedTxn(1501, 0, 8));
    txn->SetSnapshot();
    txn->DisableIndexing();
    const ReadOptions ro = GetReadOptions();
    for (const auto& entry : entries)
      ASSERT_OK(txn->Delete(delta_cf_, entry.first));
    ASSERT_OK(txn->FlushWriteBufferToDB());
    ASSERT_EQ(GetDeltaColumnFamilyData()->mem()->GetGDCTDeleteCount(),
              gdct ? entries.size() : 0U);

    const auto verify = [&](bool deleted) {
      std::string value;
      Status s = txn->Get(ro, delta_cf_, entries.front().first, &value);
      if (deleted) {
        EXPECT_TRUE(s.IsNotFound()) << s.ToString();
      } else {
        ASSERT_OK(s);
        EXPECT_EQ(value, "old");
      }
      Slice keys[] = {entries.front().first, entries.back().first};
      PinnableSlice values[2];
      Status statuses[2];
      txn->MultiGet(ro, delta_cf_, 2, keys, values, statuses, true);
      for (size_t i = 0; i < 2; ++i) {
        if (deleted) EXPECT_TRUE(statuses[i].IsNotFound());
        else {
          ASSERT_OK(statuses[i]);
          EXPECT_EQ(values[i].ToString(), "old");
        }
      }
      std::unique_ptr<Iterator> it(txn->GetIterator(ro, delta_cf_));
      size_t count = 0;
      for (it->SeekToFirst(); it->Valid(); it->Next()) ++count;
      ASSERT_OK(it->status());
      EXPECT_EQ(count, deleted ? 0U : entries.size());
    };
    // Own writes published after SetSnapshot belong to the next command.
    verify(false);
    FlushDeltaCF();
    verify(false);
    txn->SetSnapshot();
    verify(true);
    ASSERT_OK(txn->Rollback());
    txn.reset();
    oldest_xid_getter_.RefreshOldestXid(1502);
    ExpectReadValueAt(GetCurrentCsn(), entries.front().first, "old");
  }
}

TEST_F(GDCTTxnTest, SecondaryCsnReadsAndCatchUpRespectPersistentExactDeletes) {
  options.user_key_has_db_rel_meta = true;
  ReopenWithDeltaColumnFamily();
  const auto removed = MakeDeltaKey(1, 2, 9501, 0, 1);
  const auto retained = MakeDeltaKey(1, 2, 9501, 1, 1);
  CommitDeltaBatch({{removed, "old"}, {retained, "keep"}}, 1600);
  FlushDeltaCF();
  CheckpointColumnFamilies();

  const std::string secondary_path = dbname + "_secondary_gdct";
  DestroyDir(options.env, secondary_path).PermitUncheckedError();
  DBOptions secondary_options(options);
  secondary_options.max_open_files = -1;
  std::vector<ColumnFamilyDescriptor> cfs = {
      {kDefaultColumnFamilyName, ColumnFamilyOptions(options)},
      {"delta", ColumnFamilyOptions(options)}};
  std::vector<size_t> compaction_indices;
  TransactionDB::PrepareWrap(&secondary_options, &cfs, &compaction_indices);
  std::vector<ColumnFamilyHandle*> secondary_handles;
  DB* raw = nullptr;
  TransactionDB* secondary = nullptr;
  auto cleanup = MakeScopeGuard([&] {
    for (auto* handle : secondary_handles) delete handle;
    delete secondary;
    delete raw;
    DestroyDir(options.env, secondary_path).PermitUncheckedError();
  });
  ASSERT_OK(DB::OpenAsSecondary(secondary_options, dbname, secondary_path, cfs,
                                &secondary_handles, &raw));
  ASSERT_OK(GaussdbTxnDB::InitCsnlogForSecondary(raw));
  DB* to_wrap = raw;
  raw = nullptr;
  Status wrap_status = TransactionDB::WrapDB(
      to_wrap, txn_db_options, compaction_indices, secondary_handles, &secondary);
  // WrapDB destroys the input DB and handles if initialization fails.
  if (!wrap_status.ok()) secondary_handles.clear();
  ASSERT_OK(wrap_status);
  auto* gauss_secondary = static_cast<GaussdbTxnDB*>(secondary);
  ASSERT_TRUE(gauss_secondary->IsSecondary());
  const auto& files = static_cast<ColumnFamilyHandleImpl*>(secondary_handles[1])
                          ->cfd()->current()->storage_info()->LevelFiles(0);
  ASSERT_EQ(files.size(), 1U);
  EXPECT_EQ(files.front()->db_rel_metas,
            (std::vector<DBRelMetaEntry>{{1, 2}}));
  PinnableSlice value;
  ASSERT_OK(gauss_secondary->GetForSecondary(
      GetReadOptions(), secondary_handles[1], removed, &value));
  EXPECT_EQ(value.ToString(), "old");
  value.Reset();

  std::unique_ptr<Transaction> txn(BeginNamedTxn(1601, 0, 8));
  ASSERT_OK(txn->Delete(delta_cf_, removed));
  ASSERT_NE(CommitTxnAndRefreshOldestXid(txn.get(), 1601), kInvalidCsn);
  txn.reset();
  FlushDeltaCF();
  CheckpointColumnFamilies();
  ASSERT_OK(secondary->TryCatchUpWithPrimary());
  ASSERT_OK(gauss_secondary->ResetCsnlogCacheForSecondary());
  EXPECT_TRUE(gauss_secondary->GetForSecondary(
      GetReadOptions(), secondary_handles[1], removed, &value).IsNotFound());
  value.Reset();
  std::unique_ptr<Iterator> it(
      secondary->NewIterator(GetReadOptions(), secondary_handles[1]));
  ASSERT_NE(it, nullptr);
  it->SeekToFirst();
  ASSERT_TRUE(it->Valid()) << it->status().ToString();
  EXPECT_EQ(it->key().ToString(), retained);
  EXPECT_EQ(it->value().ToString(), "keep");
  it->Next();
  EXPECT_FALSE(it->Valid());
  ASSERT_OK(it->status());
}

TEST_F(GDCTTxnTest, DefaultDeltaOptimizationsAreScopedToExactDeltaColumnFamily) {
  const DeltaOptions defaults;
  ASSERT_TRUE(defaults.enable_gdct);
  ASSERT_TRUE(defaults.enable_gdct_delete_fast_path);
  ASSERT_TRUE(defaults.enable_gdct_batch_markers);
  ASSERT_FALSE(defaults.enable_l0_partition);
  ASSERT_EQ(options.delta_options, defaults);
  ASSERT_NE(GetHotspotManager(), nullptr);
  ASSERT_FALSE(GetDeltaColumnFamilyData()->IsDeltaL0PartitionEnabled());
  ASSERT_EQ(GetDeltaColumnFamilyData()->delta_l0_partition_directory(), nullptr);

  std::vector<ColumnFamilyHandle*> ordinary_cfs = {handles_[0]};
  for (const auto* name : {"other", "delta_like", "index", "cudesc"}) {
    ColumnFamilyHandle* handle = nullptr;
    ASSERT_OK(db->CreateColumnFamily(ColumnFamilyOptions(options), name, &handle));
    handles_.push_back(handle);
    ordinary_cfs.push_back(handle);
  }
  for (auto* handle : ordinary_cfs) {
    SCOPED_TRACE(handle->GetName());
    auto* cfd = static_cast<ColumnFamilyHandleImpl*>(handle)->cfd();
    EXPECT_FALSE(cfd->IsDeltaColumnFamily());
    EXPECT_FALSE(cfd->IsDeltaL0PartitionEnabled());
    EXPECT_EQ(cfd->mem()->GetGDCTDeleteCount(), 0U);
  }

  // Every CF receives exactly the same binary keys; the CF identity, rather
  // than their shape or a name containing "delta", must select the fast path.
  constexpr uint32_t count = 8;
  std::vector<std::string> keys;
  std::unique_ptr<Transaction> seed(BeginNamedTxn(1040, 0, 8));
  for (uint32_t row = 0; row < count; ++row) {
    keys.push_back(MakeDeltaKey(1, 1, 7910, row, 1));
    ASSERT_EQ(keys.back().size(), 28U);
    ASSERT_OK(seed->Put(delta_cf_, keys.back(), "delta-value"));
    for (auto* handle : ordinary_cfs) {
      ASSERT_OK(seed->Put(handle, keys.back(), "ordinary-value"));
    }
  }
  ASSERT_NE(CommitTxnAndRefreshOldestXid(seed.get(), 1040), kInvalidCsn);
  seed.reset();
  ASSERT_OK(db->Flush(FlushOptions(), handles_));

  std::unique_ptr<Transaction> merge(BeginNamedTxn(1041, 0, 8));
  for (const auto& key : keys) {
    ASSERT_OK(merge->Delete(delta_cf_, key));
  }
  ASSERT_NE(CommitTxnAndRefreshOldestXid(merge.get(), 1041), kInvalidCsn);
  merge.reset();
  ASSERT_EQ(GetDeltaColumnFamilyData()->mem()->GetGDCTDeleteCount(), count);
  FlushDeltaCF();
  ExpectNoDeltaSstTombstones();
  {
    std::unique_ptr<Transaction> reader(BeginNamedTxn(1042, 0));
    for (const auto& key : keys) {
      std::string value;
      EXPECT_TRUE(reader->Get(GetReadOptions(), delta_cf_, key, &value).IsNotFound());
      for (auto* handle : ordinary_cfs) {
        SCOPED_TRACE(handle->GetName());
        ASSERT_OK(reader->Get(GetReadOptions(), handle, key, &value));
        EXPECT_EQ(value, "ordinary-value");
      }
    }
  }

  std::unique_ptr<Transaction> ordinary_delete(BeginNamedTxn(1043, 0, 8));
  for (auto* handle : ordinary_cfs) {
    for (const auto& key : keys) {
      ASSERT_OK(ordinary_delete->Delete(handle, key));
    }
  }
  ASSERT_NE(CommitTxnAndRefreshOldestXid(ordinary_delete.get(), 1043), kInvalidCsn);
  ordinary_delete.reset();
  for (auto* handle : ordinary_cfs) {
    SCOPED_TRACE(handle->GetName());
    auto* cfd = static_cast<ColumnFamilyHandleImpl*>(handle)->cfd();
    EXPECT_EQ(cfd->mem()->GetGDCTDeleteCount(), 0U);
    EXPECT_EQ(cfd->mem()->num_deletes(), count);
    EXPECT_EQ(cfd->GetPersistentGDCTDeletes()->NumEntries(), 0U);
    EXPECT_FALSE(cfd->IsDeltaL0PartitionEnabled());
    ASSERT_OK(db->Flush(FlushOptions(), handle));
    TablePropertiesCollection tables;
    ASSERT_OK(db->GetPropertiesOfAllTables(handle, &tables));
    uint64_t tombstones = 0;
    for (const auto& table : tables) {
      tombstones += table.second->num_deletions;
    }
    EXPECT_EQ(tombstones, count);
  }
  std::unique_ptr<Transaction> reader(BeginNamedTxn(1044, 0));
  for (auto* handle : handles_) {
    SCOPED_TRACE(handle->GetName());
    for (const auto& key : keys) {
      std::string value;
      EXPECT_TRUE(reader->Get(GetReadOptions(), handle, key, &value).IsNotFound());
    }
  }
}

TEST_F(GDCTTxnTest, CreateDeltaColumnFamilyInitializesRuntimeWithoutReopen) {
  for (const auto mode : {DeltaCreationMode::kSingle, DeltaCreationMode::kNames,
                          DeltaCreationMode::kDescriptors}) {
    SCOPED_TRACE(static_cast<int>(mode));
    ReopenWithDeltaColumnFamily(mode);
    VerifyFreshDeltaWorkload();
  }
}

TEST_F(GDCTTxnTest, NewDatabaseRespectsDisabledGDCT) {
  options.delta_options.enable_gdct = false;
  options.delta_options.enable_l0_partition = true;
  ReopenWithDeltaColumnFamily();
  ASSERT_EQ(GetHotspotManager(), nullptr);
  ASSERT_EQ(GetDeltaColumnFamilyData()->gdct_manifest_table(), nullptr);
  ASSERT_TRUE(GetDeltaColumnFamilyData()->IsDeltaL0PartitionEnabled());
  ASSERT_NE(CommitBaselineValue(MakeDeltaKey(1, 1, 901, 1, 1), "row", 100),
            kInvalidCsn);
}

TEST_F(GDCTTxnTest, InvalidDeltaKeyDeleteFallsBackToPhysicalTombstone) {
  const std::string key = "not-a-delta-binary-key";
  constexpr Xid kBaselineXid = 54;
  constexpr Xid kDeleteXid = 55;

  ASSERT_NE(CommitBaselineValue(key, "old-value", kBaselineXid), kInvalidCsn);
  const CommitSequenceNumber pre_delete_snapshot_csn = GetCurrentCsn();

  Transaction* txn = BeginNamedTxn(kDeleteXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(TxnSetSnapshot(txn));
  SimulateMergeScanBarrier(txn);
  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  CommitSequenceNumber delete_commit_csn = kInvalidCsn;
  ASSERT_OK(TxnCommit(txn, &delete_commit_csn));
  delete txn;
  oldest_xid_getter_.RefreshOldestXid(kDeleteXid + 1);

  ASSERT_TRUE(
      GetHotspotManager()->GetDeleteTable().GetAllCommittedBarriers().empty());
  ExpectReadValueAt(pre_delete_snapshot_csn, key, "old-value");
  ExpectNotFoundAt(GetCurrentCsn(), key);
}

TEST_F(GDCTTxnTest, FlushUsesNamespacesWithoutLegacyFileRefs) {
  const std::string key_a = MakeDeltaKey(1, 1, 86, 1, 1);
  const std::string key_b = MakeDeltaKey(1, 1, 87, 1, 1);
  const GDCTKey gdct_key_a = ExtractGDCTKeyOrDie(key_a);
  const GDCTKey gdct_key_b = ExtractGDCTKeyOrDie(key_b);

  ASSERT_NE(CommitBaselineValue(key_a, "row-a", /*xid=*/70), kInvalidCsn);
  ASSERT_NE(CommitBaselineValue(key_b, "row-b", /*xid=*/71), kInvalidCsn);
  EXPECT_EQ(GetHotspotManager()->GetDeleteTable().GetRefCount(gdct_key_a), 0);
  EXPECT_EQ(GetHotspotManager()->GetDeleteTable().GetRefCount(gdct_key_b), 0);

  FlushDeltaCF();

  EXPECT_FALSE(GetHotspotManager()->GetDeleteTable().IsTracked(gdct_key_a));
  EXPECT_FALSE(GetHotspotManager()->GetDeleteTable().IsTracked(gdct_key_b));
  EXPECT_EQ(GetHotspotManager()->GetDeleteTable().GetRefCount(gdct_key_a), 0);
  EXPECT_EQ(GetHotspotManager()->GetDeleteTable().GetRefCount(gdct_key_b), 0);

  TablePropertiesCollection properties;
  ASSERT_OK(db->GetPropertiesOfAllTables(delta_cf_, &properties));
  ASSERT_EQ(properties.size(), 1U);
  GDCTNamespaceSequences summaries;
  ASSERT_OK(DecodeGDCTNamespaceSequences(
      properties.begin()->second->user_collected_properties.at(
          kGDCTNamespacesPropertyKey),
      &summaries));
  EXPECT_EQ(summaries.size(), 2U);
  ExpectReadValueAt(GetCurrentCsn(), key_a, "row-a");
  ExpectReadValueAt(GetCurrentCsn(), key_b, "row-b");
}

TEST_F(GDCTTxnTest, ReopenDoesNotRebuildUnusedLegacyFileRefs) {
  const std::string key = MakeDeltaKey(1, 1, 100, 1, 1);
  const GDCTKey gdct_key = ExtractGDCTKeyOrDie(key);

  ASSERT_NE(CommitBaselineValue(key, "row", /*xid=*/100), kInvalidCsn);
  FlushDeltaCF();
  ASSERT_EQ(GetHotspotManager()->GetDeleteTable().GetRefCount(gdct_key), 0);

  CheckpointColumnFamilies();
  ReopenWithDeltaColumnFamilyNoDelete();

  EXPECT_FALSE(GetHotspotManager()->GetDeleteTable().IsTracked(gdct_key));
  EXPECT_EQ(GetHotspotManager()->GetDeleteTable().GetRefCount(gdct_key), 0);
  ExpectReadValueAt(GetCurrentCsn(), key, "row");
}

TEST_F(GDCTTxnTest, FlushInstallFailureDoesNotInstallOutputFileRef) {
  const std::string key = MakeDeltaKey(1, 1, 101, 1, 1);
  const GDCTKey gdct_key = ExtractGDCTKeyOrDie(key);

  ASSERT_NE(CommitBaselineValue(key, "row", /*xid=*/101), kInvalidCsn);
  ASSERT_EQ(GetHotspotManager()->GetDeleteTable().GetRefCount(gdct_key), 0);

  InjectGDCTInstallFailure("FlushJob::GDCT:BeforeInstallResults");
  const Status flush_status = db->Flush(FlushOptions(), delta_cf_);
  ClearSyncPointCallbacks();

  ASSERT_TRUE(flush_status.IsIOError()) << flush_status.ToString();
  EXPECT_EQ(GetHotspotManager()->GetDeleteTable().GetRefCount(gdct_key), 0);
}

TEST_F(GDCTTxnTest, ExactFlushDoesNotPopulateLegacyManifestTable) {
  const std::string key = MakeDeltaKey(1, 1, 47, 12, 1);
  const GDCTKey gdct_key = ExtractGDCTKeyOrDie(key);

  ASSERT_NE(CommitBaselineValue(key, "old-value", /*xid=*/1), kInvalidCsn);
  EXPECT_EQ(GetHotspotManager()->GetDeleteTable().GetRefCount(gdct_key), 0);

  FlushDeltaCF();

  EXPECT_FALSE(GetHotspotManager()->GetDeleteTable().IsTracked(gdct_key));
  EXPECT_EQ(GetHotspotManager()->GetDeleteTable().GetRefCount(gdct_key), 0);
  EXPECT_TRUE(GetDeltaColumnFamilyData()
                  ->gdct_manifest_table()
                  ->GetAllEntries()
                  .empty());
}

TEST_F(GDCTTxnTest, CompactionPreservesValuesWithoutLegacyFileRefs) {
  const std::string key = MakeDeltaKey(1, 1, 56, 1, 1);
  const std::string peer_key = MakeDeltaKey(1, 1, 56, 2, 1);
  const GDCTKey gdct_key = ExtractGDCTKeyOrDie(key);

  ASSERT_NE(CommitBaselineValue(key, "row-a-v1", /*xid=*/25), kInvalidCsn);
  ASSERT_NE(CommitBaselineValue(peer_key, "row-b-v1", /*xid=*/26), kInvalidCsn);
  FlushDeltaCF();
  const int ref_count_after_first_flush =
      GetHotspotManager()->GetDeleteTable().GetRefCount(gdct_key);
  ASSERT_EQ(ref_count_after_first_flush, 0);

  ASSERT_NE(CommitBaselineValue(peer_key, "row-b-v2", /*xid=*/27), kInvalidCsn);
  FlushDeltaCF();

  CompactDeltaCF();

  ExpectReadValueAt(GetCurrentCsn(), key, "row-a-v1");
  ExpectReadValueAt(GetCurrentCsn(), peer_key, "row-b-v2");
  EXPECT_FALSE(GetHotspotManager()->GetDeleteTable().IsTracked(gdct_key));
  EXPECT_EQ(GetHotspotManager()->GetDeleteTable().GetRefCount(gdct_key), 0);
}

TEST_F(GDCTTxnTest, CompactionInstallFailureDoesNotInstallOutputFileRef) {
  const std::string key = MakeDeltaKey(1, 1, 102, 1, 1);
  const std::string peer_key = MakeDeltaKey(1, 1, 102, 2, 1);
  const GDCTKey gdct_key = ExtractGDCTKeyOrDie(key);

  ASSERT_NE(CommitBaselineValue(key, "row-a-v1", /*xid=*/102), kInvalidCsn);
  FlushDeltaCF();
  const int ref_count_after_first_flush =
      GetHotspotManager()->GetDeleteTable().GetRefCount(gdct_key);
  ASSERT_EQ(ref_count_after_first_flush, 0);

  ASSERT_NE(CommitBaselineValue(peer_key, "row-b-v1", /*xid=*/103),
            kInvalidCsn);
  FlushDeltaCF();
  const int ref_count_before_compaction =
      GetHotspotManager()->GetDeleteTable().GetRefCount(gdct_key);
  ASSERT_EQ(ref_count_before_compaction, ref_count_after_first_flush);

  InjectGDCTInstallFailure("CompactionJob::GDCT:BeforeInstallResults");
  const Status compact_status = CompactDeltaCFStatus();
  ClearSyncPointCallbacks();

  ASSERT_TRUE(compact_status.ok() || compact_status.IsIOError())
      << compact_status.ToString();
  EXPECT_EQ(GetHotspotManager()->GetDeleteTable().GetRefCount(gdct_key),
            ref_count_before_compaction);
  ExpectReadValueAt(GetCurrentCsn(), key, "row-a-v1");
  ExpectReadValueAt(GetCurrentCsn(), peer_key, "row-b-v1");
}

TEST(GlobalDeleteCountTableTest, RowCsnAtOrAboveScanMinCsnNotHidden) {
  GlobalDeleteCountTable table(4);
  const GDCTKey key = MakeGDCTKey(1, 1, 100);
  // barrier: scan_min_csn=30, publish_csn=40, publish_lsn=50.
  table.PublishCommittedRecord(key, 30, 40, 50);
  // row_csn=35 >= scan_min_csn=30: NOT hidden.
  EXPECT_FALSE(table.ShouldHideForRead(key, 35, 100));
  // row_csn=29 < scan_min_csn=30: hidden.
  EXPECT_TRUE(table.ShouldHideForRead(key, 29, 100));
}

TEST(GlobalDeleteCountTableTest, ReaderSnapCsnEqualToPublishCsnNotHidden) {
  GlobalDeleteCountTable table(4);
  const GDCTKey key = MakeGDCTKey(1, 1, 101);
  table.PublishCommittedRecord(key, 50, 40, 30);
  // reader_snap_csn=40 == publish_csn=40: NOT hidden (strict >)
  EXPECT_FALSE(table.ShouldHideForRead(key, 5, 40));
  // reader_snap_csn=41 > publish_csn=40: hidden
  EXPECT_TRUE(table.ShouldHideForRead(key, 5, 41));
}

TEST(GlobalDeleteCountTableTest, RowCsnEqualToScanMinCsnNotHidden) {
  GlobalDeleteCountTable table(4);
  const GDCTKey key = MakeGDCTKey(1, 1, 102);
  table.PublishCommittedRecord(key, 30, 20, 50);
  // row_csn=30 == scan_min_csn=30: NOT hidden.
  EXPECT_FALSE(table.ShouldHideForRead(key, 30, 100));
  // row_csn=29 < scan_min_csn=30: hidden.
  EXPECT_TRUE(table.ShouldHideForRead(key, 29, 100));
}

TEST(GlobalDeleteCountTableTest, PublishLsnDoesNotAffectReadVisibility) {
  GlobalDeleteCountTable table(4);
  const GDCTKey key = MakeGDCTKey(1, 1, 103);
  table.PublishCommittedRecord(key, 50, 30, 1);
  // Read visibility is decided by publish_csn and scan_min_csn only.
  EXPECT_TRUE(table.ShouldHideForRead(key, 10, 100));
  EXPECT_FALSE(table.ShouldHideForRead(key, 50, 100));
}

TEST(GlobalDeleteCountTableTest, RowCsnBelowScanMinCsnIsHidden) {
  GlobalDeleteCountTable table(4);
  const GDCTKey key = MakeGDCTKey(1, 1, 104);
  table.PublishCommittedRecord(key, 50, 30, 20);
  // row_csn=49 < scan_min_csn=50: hidden.
  EXPECT_TRUE(table.ShouldHideForRead(key, 49, 100));
  // row_csn=50 == scan_min_csn=50: NOT hidden.
  EXPECT_FALSE(table.ShouldHideForRead(key, 50, 100));
}

// --- Multiple barriers on same CUID ---

TEST(GlobalDeleteCountTableTest,
     MultipleBarriersOlderReaderOnlyAffectedByFirst) {
  GlobalDeleteCountTable table(4);
  const GDCTKey key = MakeGDCTKey(1, 1, 200);
  // Merge1: scan_min_csn=50, publish_csn=60, publish_lsn=100.
  table.PublishCommittedRecord(key, 50, 60, 100);
  // Merge2: scan_min_csn=400, publish_csn=450, publish_lsn=500.
  table.PublishCommittedRecord(key, 400, 450, 500);

  // Reader at snap=200: sees Merge1 effect but not Merge2
  // row_csn=40: hidden by Merge1
  EXPECT_TRUE(table.ShouldHideForRead(key, 40, 200));
  // row_csn=100: NOT hidden by Merge1, not eligible for Merge2 yet.
  EXPECT_FALSE(table.ShouldHideForRead(key, 100, 200));

  // Reader at snap=500: sees both merges
  EXPECT_TRUE(table.ShouldHideForRead(key, 40, 500));
  EXPECT_TRUE(table.ShouldHideForRead(key, 100, 500));
  // row_csn=400 is at Merge2's scan_min_csn and is not hidden.
  EXPECT_FALSE(table.ShouldHideForRead(key, 400, 500));
}

TEST(GlobalDeleteCountTableTest, ReadBarrierSummaryPreservesReadSemantics) {
  GlobalDeleteCountTable table(4);
  const GDCTKey key = MakeGDCTKey(1, 1, 205);
  table.PublishCommittedRecord(key, 50, 60, 100);
  table.PublishCommittedRecord(key, 400, 450, 500);

  GDCTReadBarrierSummary at_publish = table.GetReadBarrierSummary(key, 60);
  EXPECT_FALSE(at_publish.MayHide());
  EXPECT_FALSE(at_publish.ShouldHide(40));

  GDCTReadBarrierSummary older_reader = table.GetReadBarrierSummary(key, 200);
  EXPECT_EQ(older_reader.hide_before_csn, 50U);
  EXPECT_TRUE(older_reader.ShouldHide(40));
  EXPECT_FALSE(older_reader.ShouldHide(50));
  EXPECT_FALSE(older_reader.ShouldHide(100));

  GDCTReadBarrierSummary newer_reader = table.GetReadBarrierSummary(key, 500);
  EXPECT_EQ(newer_reader.hide_before_csn, 400U);
  EXPECT_TRUE(newer_reader.ShouldHide(40));
  EXPECT_TRUE(newer_reader.ShouldHide(100));
  EXPECT_FALSE(newer_reader.ShouldHide(400));
}

TEST(GlobalDeleteCountTableTest, MultipleBarriersPruneOnlyExpiredOnes) {
  GlobalDeleteCountTable table(4);
  const GDCTKey key = MakeGDCTKey(1, 1, 201);
  table.PublishCommittedRecord(key, 100, 50, 60);
  table.PublishCommittedRecord(key, 500, 400, 450);

  // Prune with min_unflushed_seq past Merge1's publish_lsn but not Merge2's.
  // file_refs must also be empty for pruning to happen.
  table.PruneObsoleteRecords(100);
  auto barriers = table.GetAllCommittedBarriers();
  // With no file_refs, Merge1 should be pruned
  ASSERT_EQ(barriers.size(), 1U);
  EXPECT_EQ(barriers[0].publish_csn, 400U);
}

TEST(GlobalDeleteCountTableTest, PruneWaitsForMemtableFenceToPassBarrier) {
  GlobalDeleteCountTable table(4);
  const GDCTKey key = MakeGDCTKey(1, 1, 203);
  table.PublishCommittedRecord(key, 100, 50, 100);

  // Readers no longer need the barrier, and there are no tracked SST refs.
  // However, min_unflushed_seq=90 means data <=100 may still reside in mem/imm.
  table.PruneObsoleteRecords(/*min_unflushed_seq=*/90);
  auto barriers = table.GetAllCommittedBarriers();
  ASSERT_EQ(barriers.size(), 1U);

  // Once mem/imm has advanced past publish_lsn, pruning is allowed.
  table.PruneObsoleteRecords(/*min_unflushed_seq=*/101);
  barriers = table.GetAllCommittedBarriers();
  ASSERT_EQ(barriers.size(), 0U);
}

TEST(GlobalDeleteCountTableTest,
     PruneDoesNotRemoveBarrierWithBlockingFileRefMinSeq) {
  GlobalDeleteCountTable table(4);
  const GDCTKey key = MakeGDCTKey(1, 1, 202);
  table.ApplyFlushChange(key, GDCTFileRef{/*file_id=*/999, /*min_seq=*/40});
  table.PublishCommittedRecord(key, 100, 50, 60);

  // file_ref.min_seq=40 <= publish_lsn=60, so this file may still carry
  // pre-barrier data and must block pruning.
  table.PruneObsoleteRecords(kMaxSequenceNumber);
  auto barriers = table.GetAllCommittedBarriers();
  ASSERT_EQ(barriers.size(), 1U);

  // Remove file ref, now pruning works
  table.UntrackFiles(key, {999});
  table.PruneObsoleteRecords(kMaxSequenceNumber);
  barriers = table.GetAllCommittedBarriers();
  ASSERT_EQ(barriers.size(), 0U);
}

TEST(GlobalDeleteCountTableTest, PruneUsesFileRefMinSeqToIgnoreNewerOnlyFiles) {
  GlobalDeleteCountTable table(4);
  const GDCTKey key = MakeGDCTKey(1, 1, 203);
  table.PublishCommittedRecord(key, 50, 80, 100);
  table.PublishCommittedRecord(key, 150, 180, 200);

  table.ApplyFlushChange(key, GDCTFileRef{/*file_id=*/1001, /*min_seq=*/150});

  const auto obsolete =
      table.GetObsoleteBarrierRecords(/*min_unflushed_seq=*/201);
  ASSERT_EQ(obsolete.size(), 1U);
  EXPECT_EQ(obsolete[0].publish_lsn, 100U);

  const auto erased = table.PruneObsoleteRecords(/*min_unflushed_seq=*/201);
  ASSERT_EQ(erased.size(), 1U);

  const auto barriers = table.GetAllCommittedBarriers();
  ASSERT_EQ(barriers.size(), 1U);
  EXPECT_EQ(barriers[0].publish_lsn, 200U);
  EXPECT_TRUE(table.IsTracked(key));
}

TEST(GlobalDeleteCountTableTest,
     MultipleBarriersWithMixedFileRefsPruneIndependently) {
  GlobalDeleteCountTable table(4);
  const GDCTKey key = MakeGDCTKey(1, 1, 204);
  table.PublishCommittedRecord(key, 50, 80, 100);
  table.PublishCommittedRecord(key, 150, 180, 200);

  table.ApplyFlushChange(key, GDCTFileRef{/*file_id=*/1, /*min_seq=*/40});
  table.ApplyFlushChange(key, GDCTFileRef{/*file_id=*/2, /*min_seq=*/150});

  EXPECT_TRUE(
      table.GetObsoleteBarrierRecords(/*min_unflushed_seq=*/300).empty());

  table.UntrackFiles(key, {1});
  const auto obsolete =
      table.GetObsoleteBarrierRecords(/*min_unflushed_seq=*/300);
  ASSERT_EQ(obsolete.size(), 1U);
  EXPECT_EQ(obsolete[0].publish_lsn, 100U);

  const auto erased = table.PruneObsoleteRecords(/*min_unflushed_seq=*/300);
  ASSERT_EQ(erased.size(), 1U);

  const auto remaining = table.GetAllCommittedBarriers();
  ASSERT_EQ(remaining.size(), 1U);
  EXPECT_EQ(remaining[0].publish_lsn, 200U);
  EXPECT_TRUE(table.IsTracked(key));
}

// --- Compaction drop with scan_min_csn / publish_lsn ---

TEST(GlobalDeleteCountTableTest, CompactionDropRespectsScanMinCsn) {
  GlobalDeleteCountTable table(4);
  const GDCTKey key = MakeGDCTKey(1, 1, 300);
  table.PublishCommittedRecord(key, 100, 50, 60);

  // row_csn=100 >= scan_min_csn=100: can't drop
  EXPECT_FALSE(table.ShouldDropDuringCompaction(key, 100, UINT64_MAX));
  // row_csn=99 < scan_min_csn=100: can drop
  EXPECT_TRUE(table.ShouldDropDuringCompaction(key, 99, UINT64_MAX));
}

TEST(GlobalDeleteCountTableTest, CompactionDropRequiresPublishLsnFence) {
  GlobalDeleteCountTable table(4);
  const GDCTKey key = MakeGDCTKey(1, 1, 301);
  table.PublishCommittedRecord(key, 200, 80, 100);

  // oldest=90 <= publish_lsn=100: can't drop
  EXPECT_FALSE(table.ShouldDropDuringCompaction(key, 30, 90));
  // oldest=101 > publish_lsn=100: can drop
  EXPECT_TRUE(table.ShouldDropDuringCompaction(key, 30, 101));
}

// --- Integration: LSN != CSN order ---

TEST_F(GDCTTxnTest, GetAllVersionsForDeltaFullRowLowerBoundStopsAfterFirstRow) {
  const std::string row1 = MakeDeltaKey(1, 1, 900, 1, 1);
  const std::string row2 = MakeDeltaKey(1, 1, 900, 2, 1);

  ASSERT_NE(CommitBaselineValue(row1, "row-1", 110), kInvalidCsn);
  ASSERT_NE(CommitBaselineValue(row2, "row-2", 111), kInvalidCsn);

  ReadOptions read_options;
  read_options.xmin = oldest_xid_getter_.GetOldestXid();
  Slice lower(row1);
  Slice upper(row2);
  read_options.iterate_lower_bound = &lower;
  read_options.iterate_upper_bound = &upper;

  const DeltaScanResult scan = ScanAllVersionsForDelta(read_options);

  ASSERT_EQ(scan.entries.size(), 1U);
  EXPECT_EQ(scan.entries[0].key, row1);
  EXPECT_EQ(scan.entries[0].value, "row-1");
  EXPECT_OK(scan.status);
  EXPECT_EQ(scan.max_visible_csn, GetCurrentCsn() - 2);
  EXPECT_GT(scan.max_visible_lsn, 0U);
}

TEST_F(GDCTTxnTest, GetAllVersionsForDeltaCuidPrefixReturnsWholeCuid) {
  const std::string row1 = MakeDeltaKey(1, 1, 901, 1, 1);
  const std::string row2 = MakeDeltaKey(1, 1, 901, 2, 1);
  const std::string next_cuid_row = MakeDeltaKey(1, 1, 902, 1, 1);

  const CommitSequenceNumber row1_csn = CommitBaselineValue(row1, "row-1", 120);
  const CommitSequenceNumber row2_csn = CommitBaselineValue(row2, "row-2", 121);
  ASSERT_NE(row1_csn, kInvalidCsn);
  ASSERT_NE(row2_csn, kInvalidCsn);
  ASSERT_NE(CommitBaselineValue(next_cuid_row, "next-cuid", 122), kInvalidCsn);

  ReadOptions read_options;
  read_options.xmin = oldest_xid_getter_.GetOldestXid();
  std::string lower_prefix = MakeDeltaCuidPrefix(1, 1, 901);
  std::string upper_prefix = MakeDeltaCuidPrefix(1, 1, 902);
  Slice lower(lower_prefix);
  Slice upper(upper_prefix);
  read_options.iterate_lower_bound = &lower;
  read_options.iterate_upper_bound = &upper;

  const DeltaScanResult scan = ScanAllVersionsForDelta(read_options);

  ASSERT_EQ(scan.entries.size(), 2U);
  EXPECT_EQ(scan.entries[0].key, row1);
  EXPECT_EQ(scan.entries[0].value, "row-1");
  EXPECT_EQ(scan.entries[1].key, row2);
  EXPECT_EQ(scan.entries[1].value, "row-2");
  EXPECT_OK(scan.status);
  // New mainline's all-version API intentionally does not expose raw LSNs.
  // A non-zero scan maximum confirms that both returned versions contribute
  // to the GDCT physical-reclamation boundary.
  EXPECT_GT(scan.max_visible_lsn, 0U);
  EXPECT_EQ(scan.max_visible_csn, std::max(row1_csn, row2_csn));

  read_options.iterate_upper_bound = nullptr;
  const DeltaScanResult implicit = ScanAllVersionsForDelta(read_options);
  ASSERT_OK(implicit.status);
  ASSERT_EQ(implicit.entries.size(), 2U);
  EXPECT_EQ(implicit.entries[0].key, row1);
  EXPECT_EQ(implicit.entries[1].key, row2);
}

TEST_F(GDCTTxnTest, DeltaL0StatsReflectsPartitionPruning) {
  options.delta_options.enable_l0_partition = true;
  ReopenWithDeltaColumnFamily();
  SetDeltaAutoCompactionEnabled(false);
  SetDeltaL0CompactionTrigger(4);

  ColumnFamilyData* const delta_cfd = GetDeltaColumnFamilyData();
  ASSERT_NE(delta_cfd, nullptr);
  ASSERT_TRUE(delta_cfd->IsDeltaL0PartitionEnabled());
  DeltaL0PartitionDirectory* const directory =
      delta_cfd->delta_l0_partition_directory();
  ASSERT_NE(directory, nullptr);

  std::vector<std::pair<std::string, std::string>> low_entries;
  for (uint32_t tableid = 1; tableid <= 32; ++tableid) {
    directory->Observe(tableid);
    low_entries.emplace_back(MakeDeltaKey(1, tableid, 1, 1, 1), "low");
  }
  CommitDeltaBatch(low_entries, /*xid=*/4000);
  FlushDeltaCF();

  std::vector<std::pair<std::string, std::string>> high_entries;
  for (uint32_t tableid = 1000; tableid <= 1032; ++tableid) {
    directory->Observe(tableid);
    high_entries.emplace_back(MakeDeltaKey(1, tableid, 1, 2, 1), "high");
  }
  CommitDeltaBatch(high_entries, /*xid=*/4001);
  FlushDeltaCF();
  ASSERT_EQ(2U, directory->PartitionCount());

  const std::string low_key = MakeDeltaKey(1, 1, 1, 1, 1);
  ExpectPointReadValueAt(GetCurrentCsn(), low_key, "low");

  const std::string lower = MakeDeltaKey(1, 1, 0, 0, 0);
  const std::string upper =
      MakeDeltaKey(1, 32, std::numeric_limits<uint64_t>::max(),
                   std::numeric_limits<uint32_t>::max(),
                   std::numeric_limits<uint64_t>::max());
  const Slice lower_slice(lower);
  const Slice upper_slice(upper);
  ReadOptions read_options = GetReadOptions();
  read_options.iterate_lower_bound = &lower_slice;
  read_options.iterate_upper_bound = &upper_slice;
  Transaction* reader =
      db->BeginTransaction(WriteOptions(), TransactionOptions());
  ASSERT_NE(reader, nullptr);
  Iterator* iter = reader->GetIterator(read_options, delta_cf_);
  ASSERT_NE(iter, nullptr);
  iter->Seek(lower);
  ASSERT_TRUE(iter->Valid()) << iter->status().ToString();
  EXPECT_EQ(iter->key().ToString(), low_key);
  const Status iter_status = iter->status();
  delete iter;
  delete reader;
  ASSERT_OK(iter_status);

  std::map<std::string, std::string> delta_stats;
  ASSERT_TRUE(db->GetMapProperty(delta_cf_, DB::Properties::kDeltaL0Stats,
                                 &delta_stats));
  ASSERT_EQ("2", delta_stats.at("partition_count"));
  ASSERT_EQ("1", delta_stats.at("split_count"));
  ASSERT_GT(std::stoull(delta_stats.at("directory_snapshot_bytes")), 0U);
  ASSERT_EQ("2", delta_stats.at("get_l0_candidate_files_before_prune"));
  ASSERT_EQ("1", delta_stats.at("get_l0_candidate_files_after_prune"));
  ASSERT_EQ("2", delta_stats.at("scan_l0_candidate_files_before_prune"));
  ASSERT_EQ("1", delta_stats.at("scan_l0_candidate_files_after_prune"));
  ASSERT_EQ("0", delta_stats.at("legacy_l0_file_count_without_meta"));
  ASSERT_EQ("1", delta_stats.at("old_parent_l0_file_count"));
  ASSERT_EQ("32", delta_stats.at("partition.0.observed_table_count"));
  ASSERT_EQ("1", delta_stats.at("partition.0.l0_file_count"));
  ASSERT_EQ("33", delta_stats.at("partition.1.observed_table_count"));
  ASSERT_EQ("1", delta_stats.at("partition.1.l0_file_count"));

  const std::string prefix_lower = MakeDeltaCuidPrefix(1, 1, 1);
  const std::string prefix_upper = MakeDeltaCuidPrefix(1, 1, 2);
  const Slice prefix_lower_slice(prefix_lower);
  const Slice prefix_upper_slice(prefix_upper);
  ReadOptions prefix_read_options = GetReadOptions();
  prefix_read_options.iterate_lower_bound = &prefix_lower_slice;
  prefix_read_options.iterate_upper_bound = &prefix_upper_slice;
  reader = db->BeginTransaction(WriteOptions(), TransactionOptions());
  ASSERT_NE(reader, nullptr);
  iter = reader->GetIterator(prefix_read_options, delta_cf_);
  ASSERT_NE(iter, nullptr);
  iter->Seek(prefix_lower);
  ASSERT_TRUE(iter->Valid()) << iter->status().ToString();
  const Status prefix_iter_status = iter->status();
  delete iter;
  delete reader;
  ASSERT_OK(prefix_iter_status);

  ASSERT_TRUE(db->GetMapProperty(delta_cf_, DB::Properties::kDeltaL0Stats,
                                 &delta_stats));
  ASSERT_EQ("4", delta_stats.at("scan_l0_candidate_files_before_prune"));
  ASSERT_EQ("2", delta_stats.at("scan_l0_candidate_files_after_prune"));

  std::string delta_stats_text;
  ASSERT_TRUE(db->GetProperty(delta_cf_, DB::Properties::kDeltaL0Stats,
                              &delta_stats_text));
  ASSERT_NE(std::string::npos,
            delta_stats_text.find("get_l0_candidate_files_after_prune=1"));
}

TEST_F(GDCTTxnTest, DeltaL0ReopenRestoresDirectoryState) {
  options.delta_options.enable_l0_partition = true;
  ReopenWithDeltaColumnFamily();
  SetDeltaAutoCompactionEnabled(false);
  SetDeltaL0CompactionTrigger(8);

  std::vector<std::pair<std::string, std::string>> low_before_reopen;
  for (uint32_t tableid = 1; tableid <= 32; ++tableid) {
    low_before_reopen.emplace_back(MakeDeltaKey(1, tableid, 1, 1, 1),
                                   "low-before-reopen");
  }
  CommitDeltaBatch(low_before_reopen, /*xid=*/4100);
  FlushDeltaCF();

  std::vector<std::pair<std::string, std::string>> high_before_reopen;
  for (uint32_t tableid = 1000; tableid <= 1032; ++tableid) {
    high_before_reopen.emplace_back(MakeDeltaKey(1, tableid, 1, 2, 1),
                                    "high-before-reopen");
  }
  CommitDeltaBatch(high_before_reopen, /*xid=*/4101);
  FlushDeltaCF();

  ColumnFamilyData* delta_cfd = GetDeltaColumnFamilyData();
  ASSERT_NE(delta_cfd, nullptr);
  DeltaL0PartitionDirectory* directory =
      delta_cfd->delta_l0_partition_directory();
  ASSERT_NE(directory, nullptr);
  ASSERT_EQ(2U, directory->PartitionCount());

  std::vector<std::pair<std::string, std::string>> entries_after_split;
  for (uint32_t tableid = 1; tableid <= 32; ++tableid) {
    entries_after_split.emplace_back(MakeDeltaKey(1, tableid, 1, 3, 1),
                                     "low-after-split");
  }
  for (uint32_t tableid = 1000; tableid <= 1032; ++tableid) {
    entries_after_split.emplace_back(MakeDeltaKey(1, tableid, 1, 4, 1),
                                     "high-after-split");
  }
  CommitDeltaBatch(entries_after_split, /*xid=*/4102);
  FlushDeltaCF();
  ASSERT_EQ(5U, delta_cfd->current()->storage_info()->LevelFiles(0).size());

  bool saw_low_child_before_reopen = false;
  bool saw_high_child_before_reopen = false;
  for (FileMetaData* file_meta :
       delta_cfd->current()->storage_info()->LevelFiles(0)) {
    ASSERT_TRUE(file_meta->delta_l0_meta.valid);
    if (file_meta->delta_l0_meta.partition_generation == 1) {
      if (file_meta->delta_l0_meta.tableid_max < 1000) {
        saw_low_child_before_reopen = true;
      } else {
        saw_high_child_before_reopen = true;
      }
    }
  }
  ASSERT_TRUE(saw_low_child_before_reopen);
  ASSERT_TRUE(saw_high_child_before_reopen);

  std::map<std::string, std::string> stats_before_reopen;
  ASSERT_TRUE(db->GetMapProperty(delta_cf_, DB::Properties::kDeltaL0Stats,
                                 &stats_before_reopen));
  const std::string old_parent_count_before_reopen =
      stats_before_reopen.at("old_parent_l0_file_count");

  CheckpointColumnFamilies();
  ReopenWithDeltaColumnFamilyNoDelete(
      /*disable_delta_auto_compactions=*/true);

  delta_cfd = GetDeltaColumnFamilyData();
  ASSERT_NE(delta_cfd, nullptr);
  directory = delta_cfd->delta_l0_partition_directory();
  ASSERT_NE(directory, nullptr);
  ASSERT_EQ(2U, directory->PartitionCount());
  ASSERT_EQ(5U, delta_cfd->current()->storage_info()->LevelFiles(0).size());

  bool saw_generation_one_file_after_reopen = false;
  for (FileMetaData* file_meta :
       delta_cfd->current()->storage_info()->LevelFiles(0)) {
    ASSERT_TRUE(file_meta->delta_l0_meta.valid);
    saw_generation_one_file_after_reopen =
        saw_generation_one_file_after_reopen ||
        file_meta->delta_l0_meta.partition_generation == 1;
  }
  ASSERT_TRUE(saw_generation_one_file_after_reopen);

  ExpectPointReadValueAt(GetCurrentCsn(), MakeDeltaKey(1, 1, 1, 1, 1),
                         "low-before-reopen");

  std::map<std::string, std::string> delta_stats;
  ASSERT_TRUE(db->GetMapProperty(delta_cf_, DB::Properties::kDeltaL0Stats,
                                 &delta_stats));
  ASSERT_EQ("2", delta_stats.at("partition_count"));
  ASSERT_EQ("1", delta_stats.at("split_count"));
  ASSERT_GT(std::stoull(delta_stats.at("directory_snapshot_bytes")), 0U);
  ASSERT_EQ("5", delta_stats.at("get_l0_candidate_files_before_prune"));
  ASSERT_EQ("2", delta_stats.at("get_l0_candidate_files_after_prune"));
  ASSERT_EQ(old_parent_count_before_reopen,
            delta_stats.at("old_parent_l0_file_count"));
}

// 回归（DWS upsert/update 写路径）：TxnPut 走 PutUnlock（不取锁、不校验），
// needsFlush 时 FlushWriteBufferToDB 会把本事务的写落库并分配 sequence，
// 随后同一事务再 Delete 同一个 key（upsert 重试/覆盖写都会这样）。
// 这种“本事务自己的、已落库的写”不能被 Delete 的快照校验判成写写冲突：
// 修复前这里返回裸 Status::Busy，DWS 侧表现为
//   Delete failed, dbid=..., error msg=Resource busy:
TEST_F(GDCTTxnTest, DeleteAfterUnlockedPutAndFlushOnFallbackPath) {
  const std::string key = "dws-upsert-fallback-key";
  constexpr Xid kXid = 204;

  ASSERT_NE(GetHotspotManager(), nullptr);
  const auto stats_before = GetHotspotManager()->GetRuntimeStats();

  Transaction* txn = BeginNamedTxn(kXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(TxnSetSnapshot(txn));

  ASSERT_OK(txn->PutUnlock(handles_[0], key, "unlocked-value"));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  const Status s = txn->Delete(handles_[0], key);
  EXPECT_FALSE(s.IsBusy()) << s.ToString();
  EXPECT_OK(s) << s.ToString();

  // 非 delta CF 不应走 GDCT 快路径。
  const auto stats_after = GetHotspotManager()->GetRuntimeStats();
  EXPECT_EQ(stats_after.gdct_delete_fast_path_rows,
            stats_before.gdct_delete_fast_path_rows);

  ASSERT_OK(txn->Rollback());
  delete txn;
}

TEST_F(GDCTTxnTest, ExactMergeOriginalApisMultipleRoundsAndTables) {
  const uint64_t cuid = 7000;
  const auto other_table = MakeDeltaKey(1, 2, cuid, 1, 1);
  const auto other_db = MakeDeltaKey(2, 1, cuid, 1, 1);
  ASSERT_NE(CommitBaselineValue(other_table, "table2", 100), kInvalidCsn);
  ASSERT_NE(CommitBaselineValue(other_db, "db2", 101), kInvalidCsn);
  std::vector<std::string> deleted_keys;
  for (int round = 0; round < 3; ++round) {
    const Xid xid = 110 + round * 10;
    const auto a = MakeDeltaKey(1, 1, cuid, 1, round + 1);
    const auto b = MakeDeltaKey(1, 1, cuid, 2, round + 1);
    ASSERT_NE(CommitBaselineValue(a, "a", xid), kInvalidCsn);
    ASSERT_NE(CommitBaselineValue(b, "b", xid + 1), kInvalidCsn);
    std::unique_ptr<Transaction> merge(BeginNamedTxn(xid + 2, 0));
    const std::string prefix = MakeDeltaCuidPrefix(1, 1, cuid);
    const std::string limit = MakeDeltaCuidPrefix(1, 1, cuid + 1);
    const Slice lower(prefix), upper(limit);
    ReadOptions ro = GetReadOptions();
    ro.iterate_lower_bound = &lower;
    ro.iterate_upper_bound = &upper;
    std::vector<std::string> visible;
    {
      std::unique_ptr<AllVersionsIterator> scan(
          db->GetAllVersionsForDelta(ro, delta_cf_));
      for (scan->SeekToFirst(); scan->Valid(); scan->Next()) {
        const auto entry = scan->Entry();
        if (entry.xmax_type == SequenceType::UNKNOWN) {
          visible.push_back(entry.key.ToString());
        }
      }
      ASSERT_OK(scan->status());
    }
    ASSERT_EQ(visible.size(), 2U);
    {
      std::unique_ptr<Iterator> scan(merge->GetIterator(ro, delta_cf_));
      size_t count = 0;
      for (scan->Seek(prefix); scan->Valid(); scan->Next()) ++count;
      ASSERT_OK(scan->status());
      ASSERT_EQ(count, 2U);
    }
    // No SetCsnForValidation or SetDeltaMergeScanBarrier is required.
    for (const auto& key : visible) ASSERT_OK(merge->Delete(delta_cf_, key));
    if (round == 1) {
      ASSERT_OK(merge->FlushWriteBufferToDB());
    }
    if (round == 2) {
      ASSERT_OK(merge->Prepare());
    }
    std::string value;
    EXPECT_TRUE(
        merge->Get(GetReadOptions(), delta_cf_, a, &value).IsNotFound());
    CommitSequenceNumber committed;
    ASSERT_OK(TxnCommit(merge.get(), &committed));
    merge.reset();
    oldest_xid_getter_.RefreshOldestXid(xid + 3);
    ExpectReadValueAt(committed, a, "a");
    deleted_keys.push_back(a);
    deleted_keys.push_back(b);
    for (const auto& key : deleted_keys) ExpectNotFoundAt(GetCurrentCsn(), key);
    ExpectReadValueAt(GetCurrentCsn(), other_table, "table2");
    ExpectReadValueAt(GetCurrentCsn(), other_db, "db2");
    std::unique_ptr<Transaction> reader(BeginNamedTxn(xid + 4));
    Slice keys[] = {Slice(a), Slice(b), Slice(other_table)};
    PinnableSlice values[3];
    Status statuses[3];
    reader->MultiGet(GetReadOptions(), delta_cf_, 3, keys, values, statuses);
    EXPECT_TRUE(statuses[0].IsNotFound());
    EXPECT_TRUE(statuses[1].IsNotFound());
    ASSERT_OK(statuses[2]);
    EXPECT_EQ(values[2].ToString(), "table2");
  }
  EXPECT_EQ(GetDeltaColumnFamilyData()->mem()->GetGDCTDeleteCount(), 6U);
  EXPECT_TRUE(
      GetHotspotManager()->GetDeleteTable().GetAllCommittedBarriers().empty());
  CheckpointColumnFamilies();
  ReopenWithDeltaColumnFamilyNoDelete();
  for (const auto& key : deleted_keys) ExpectNotFoundAt(GetCurrentCsn(), key);
  ExpectReadValueAt(GetCurrentCsn(), other_table, "table2");
  ExpectReadValueAt(GetCurrentCsn(), other_db, "db2");
}

TEST_F(GDCTTxnTest, ExactPartialMergeKeepsUnselectedOlderRow) {
  const auto keep = MakeDeltaKey(1, 1, 7001, 1, 1);
  const auto a = MakeDeltaKey(1, 1, 7001, 2, 1);
  const auto b = MakeDeltaKey(1, 1, 7001, 3, 1);
  ASSERT_NE(CommitBaselineValue(keep, "keep", 200), kInvalidCsn);
  ASSERT_NE(CommitBaselineValue(a, "a", 201), kInvalidCsn);
  ASSERT_NE(CommitBaselineValue(b, "b", 202), kInvalidCsn);
  std::unique_ptr<Transaction> merge(BeginNamedTxn(203));
  ASSERT_OK(merge->Delete(delta_cf_, a));
  ASSERT_OK(merge->Delete(delta_cf_, b));
  ASSERT_NE(CommitTxnAndRefreshOldestXid(merge.get(), 203), kInvalidCsn);
  merge.reset();
  ExpectReadValueAt(GetCurrentCsn(), keep, "keep");
  ExpectNotFoundAt(GetCurrentCsn(), a);
  ExpectNotFoundAt(GetCurrentCsn(), b);
  EXPECT_EQ(GetHotspotManager()->GetRuntimeStats().gdct_committed_barriers, 0U);
}

TEST_F(GDCTTxnTest, ExactMergeKeepsNewerDeltaAndLaterLowCsnWrite) {
  const auto a = MakeDeltaKey(1, 1, 7002, 1, 1);
  const auto b = MakeDeltaKey(1, 1, 7002, 2, 1);
  const auto newer = MakeDeltaKey(1, 1, 7002, 1, 2);
  const auto late = MakeDeltaKey(1, 1, 7002, 2, 2);
  const auto old_csn = CommitBaselineValue(a, "a", 210);
  ASSERT_NE(old_csn, kInvalidCsn);
  ASSERT_NE(CommitBaselineValue(b, "b", 211), kInvalidCsn);
  ASSERT_NE(CommitBaselineValue(newer, "new", 212), kInvalidCsn);
  std::unique_ptr<Transaction> merge(BeginNamedTxn(213));
  ASSERT_OK(merge->Delete(delta_cf_, a));
  ASSERT_OK(merge->Delete(delta_cf_, b));
  ASSERT_NE(CommitTxnAndRefreshOldestXid(merge.get(), 213), kInvalidCsn);
  merge.reset();
  std::unique_ptr<Transaction> writer(BeginNamedTxn(214));
  ASSERT_OK(writer->Put(delta_cf_, late, "late"));
  ASSERT_OK(writer->CommitWithCsn(old_csn));
  writer.reset();
  ExpectNotFoundAt(GetCurrentCsn(), a);
  ExpectReadValueAt(GetCurrentCsn(), newer, "new");
  ExpectReadValueAt(GetCurrentCsn(), late, "late");
  EXPECT_EQ(GetHotspotManager()->GetRuntimeStats().gdct_committed_barriers, 0U);
}

TEST_F(GDCTTxnTest, ExactFlushedSavepointRollbackLeavesRowsVisible) {
  const auto a = MakeDeltaKey(1, 1, 7004, 1, 1);
  const auto b = MakeDeltaKey(1, 1, 7004, 2, 1);
  ASSERT_NE(CommitBaselineValue(a, "a", 230), kInvalidCsn);
  ASSERT_NE(CommitBaselineValue(b, "b", 231), kInvalidCsn);
  std::unique_ptr<Transaction> txn(BeginNamedTxn(232));
  ASSERT_OK(txn->Put(handles_[0], "before-savepoint", "keep"));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  txn->SetSavePoint();
  ASSERT_OK(txn->Delete(delta_cf_, a));
  ASSERT_OK(txn->Delete(delta_cf_, b));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ASSERT_OK(txn->RollbackToSavePoint());
  ASSERT_NE(CommitTxnAndRefreshOldestXid(txn.get(), 232), kInvalidCsn);
  txn.reset();
  ExpectReadValueAt(GetCurrentCsn(), a, "a");
  ExpectReadValueAt(GetCurrentCsn(), b, "b");
  EXPECT_EQ(GetHotspotManager()->GetRuntimeStats().gdct_committed_barriers, 0U);
}

TEST_F(GDCTTxnTest, ExactPendingDeleteSelfReadOtherReaderAndAllVersions) {
  const auto key = MakeDeltaKey(1, 1, 7100, 1, 1);
  ASSERT_NE(CommitBaselineValue(key, "old", 300), kInvalidCsn);
  std::unique_ptr<Transaction> txn(BeginNamedTxn(301, 0));
  ASSERT_OK(TxnSetSnapshot(txn.get()));
  ASSERT_OK(txn->Delete(delta_cf_, key));
  ExpectTxnNotFoundAt(txn.get(), GetCurrentCsn(), key);
  ASSERT_OK(txn->FlushWriteBufferToDB());
  EXPECT_EQ(GetDeltaColumnFamilyData()->mem()->GetGDCTDeleteCount(), 1U);
  // The upstream command snapshot excludes subsequently published own writes.
  // Advance to the next command before checking the pending deletion.
  ASSERT_OK(TxnSetSnapshot(txn.get()));
  ExpectTxnNotFoundAt(txn.get(), GetCurrentCsn(), key);
  ExpectReadValueAt(GetCurrentCsn(), key, "old");
  ExpectPointReadValueAt(GetCurrentCsn(), key, "old");
  {
    std::unique_ptr<Iterator> iter(
        txn->GetIterator(GetReadOptions(), delta_cf_));
    iter->Seek(key);
    ASSERT_OK(iter->status());
    ASSERT_FALSE(iter->Valid());
  }
  {
    Slice keys[] = {Slice(key)};
    PinnableSlice values[1];
    Status statuses[1];
    txn->MultiGet(GetReadOptions(), delta_cf_, 1, keys, values, statuses);
    EXPECT_TRUE(statuses[0].IsNotFound()) << statuses[0].ToString();
  }
  {
    std::unique_ptr<AllVersionsIterator> iter(
        db->GetAllVersionsForDelta(GetReadOptions(), delta_cf_));
    iter->SeekToFirst();
    ASSERT_TRUE(iter->Valid()) << iter->status().ToString();
    EXPECT_EQ(iter->Entry().key.ToString(), key);
    EXPECT_EQ(iter->Entry().xmax_type, SequenceType::XID);
    EXPECT_EQ(iter->Entry().xmax, 301U);
  }
  CommitSequenceNumber delete_csn;
  ASSERT_OK(TxnCommit(txn.get(), &delete_csn));
  txn.reset();
  oldest_xid_getter_.RefreshOldestXid(302);
  ExpectPointReadValueAt(delete_csn, key, "old");
  ExpectNotFoundAt(GetCurrentCsn(), key);
  const auto scan = ScanAllVersionsForDelta(GetReadOptions());
  ASSERT_OK(scan.status);
  ASSERT_EQ(scan.entries.size(), 1U);
  EXPECT_EQ(scan.entries[0].delete_csn, delete_csn);
}

TEST_F(GDCTTxnTest, ExactDuplicateKeysPreserveSubBatchSequenceOrder) {
  for (int64_t threshold : {int64_t(0), int64_t(1)}) {
    const Xid xid = 310 + threshold;
    const auto keep = MakeDeltaKey(1, 1, 7101, 1, xid);
    const auto gone = MakeDeltaKey(1, 1, 7101, 2, xid);
    std::unique_ptr<Transaction> txn(BeginNamedTxn(xid, threshold));
    ASSERT_OK(txn->Put(delta_cf_, keep, "before"));
    ASSERT_OK(txn->Delete(delta_cf_, keep));
    ASSERT_OK(txn->Put(delta_cf_, keep, "after"));
    ASSERT_OK(txn->Delete(delta_cf_, gone));
    ASSERT_OK(txn->Put(delta_cf_, gone, "middle"));
    ASSERT_OK(txn->Delete(delta_cf_, gone));
    ASSERT_OK(txn->FlushWriteBufferToDB());
    ExpectTxnReadValueAt(txn.get(), GetCurrentCsn(), keep, "after");
    ExpectTxnNotFoundAt(txn.get(), GetCurrentCsn(), gone);
    ASSERT_NE(CommitTxnAndRefreshOldestXid(txn.get(), xid), kInvalidCsn);
    txn.reset();
    ExpectPointReadValueAt(GetCurrentCsn(), keep, "after");
    ExpectReadValueAt(GetCurrentCsn(), keep, "after");
    ExpectNotFoundAt(GetCurrentCsn(), gone);
  }
  EXPECT_EQ(GetDeltaColumnFamilyData()->mem()->GetGDCTDeleteCount(), 6U);
  FlushDeltaCF();
  CompactDeltaCF();
  CheckpointColumnFamilies();
  ReopenWithDeltaColumnFamilyNoDelete();
  for (uint64_t version : {310U, 311U}) {
    ExpectReadValueAt(GetCurrentCsn(), MakeDeltaKey(1, 1, 7101, 1, version),
                      "after");
    ExpectNotFoundAt(GetCurrentCsn(), MakeDeltaKey(1, 1, 7101, 2, version));
  }
}

TEST_F(GDCTTxnTest, UniqueDeltaBatchesBypassCrossRepresentationChecks) {
  const auto checks = std::make_shared<std::atomic<uint64_t>>(0);
  SyncPoint::GetInstance()->SetCallBack("MemTable::Add:GDCTDuplicateCheck",
                                        [checks](void*) { ++*checks; });
  SyncPoint::GetInstance()->EnableProcessing();
  for (int64_t threshold : {int64_t(0), int64_t(1)}) {
    const Xid xid = 20000 + threshold * 2;
    std::vector<std::string> keys;
    std::unique_ptr<Transaction> put(BeginNamedTxn(xid, threshold));
    for (uint32_t row = 0; row < 64; ++row) {
      keys.push_back(MakeDeltaKey(1, 1, 8100 + threshold, row, 1));
      ASSERT_OK(put->Put(delta_cf_, keys.back(), "value"));
    }
    ASSERT_NE(CommitTxnAndRefreshOldestXid(put.get(), xid), kInvalidCsn);
    put.reset();
    std::unique_ptr<Transaction> erase(BeginNamedTxn(xid + 1, threshold));
    for (const auto& key : keys) ASSERT_OK(erase->Delete(delta_cf_, key));
    ASSERT_NE(CommitTxnAndRefreshOldestXid(erase.get(), xid + 1), kInvalidCsn);
    erase.reset();
    for (const auto& key : keys) ExpectNotFoundAt(GetCurrentCsn(), key);
  }
  ClearSyncPointCallbacks();
  EXPECT_EQ(checks->load(), 0U);
  EXPECT_EQ(GetDeltaColumnFamilyData()->mem()->GetGDCTDeleteCount(), 128U);
  CheckpointColumnFamilies();
  ReopenWithDeltaColumnFamilyNoDelete();
  ExpectNotFoundAt(GetCurrentCsn(), MakeDeltaKey(1, 1, 8100, 0, 1));
  ExpectNotFoundAt(GetCurrentCsn(), MakeDeltaKey(1, 1, 8101, 0, 1));
}

TEST_F(GDCTTxnTest, ExactRollbackAfterFlushOrPreparePreservesRows) {
  const auto key = MakeDeltaKey(1, 1, 7102, 1, 1);
  ASSERT_NE(CommitBaselineValue(key, "keep", 320), kInvalidCsn);
  for (int mode = 0; mode < 2; ++mode) {
    std::unique_ptr<Transaction> txn(BeginNamedTxn(321 + mode, 0));
    ASSERT_OK(txn->Delete(delta_cf_, key));
    if (mode == 0) {
      ASSERT_OK(txn->FlushWriteBufferToDB());
    } else {
      ASSERT_OK(txn->Prepare());
    }
    ExpectTxnNotFoundAt(txn.get(), GetCurrentCsn(), key);
    ExpectReadValueAt(GetCurrentCsn(), key, "keep");
    ASSERT_OK(txn->Rollback());
    txn.reset();
    ExpectPointReadValueAt(GetCurrentCsn(), key, "keep");
    ExpectReadValueAt(GetCurrentCsn(), key, "keep");
  }
  EXPECT_EQ(GetDeltaColumnFamilyData()->mem()->GetGDCTDeleteCount(), 2U);
  CheckpointColumnFamilies();
  ReopenWithDeltaColumnFamilyNoDelete();
  ExpectReadValueAt(GetCurrentCsn(), key, "keep");
}

TEST_F(GDCTTxnTest, PersistentLogicalDeleteKeepsTransactionVisibility) {
  for (int mode = 0; mode < 8; ++mode) {
    SCOPED_TRACE(mode);
    options.disable_auto_compactions = true;
    options.delta_options.enable_gdct_flush_interception = mode >= 4;
    ReopenWithDeltaColumnFamily();
    const bool prepare = mode % 2 != 0;
    const bool rollback = mode % 4 >= 2;
    const Xid xid = 800 + mode * 10;
    const auto key = MakeDeltaKey(1, 1, 7200, 1, 1);
    const auto other_table = MakeDeltaKey(1, 2, 7200, 1, 1);
    const auto other_db = MakeDeltaKey(2, 1, 7200, 1, 1);
    CommitDeltaBatch(
        {{key, "old"}, {other_table, "table2"}, {other_db, "db2"}}, xid);
    FlushDeltaCF();
    const Snapshot* before = db->GetSnapshot();
    const auto initial_files = GetLiveDeltaFileNumbers();
    std::unique_ptr<Transaction> txn(BeginNamedTxn(xid + 1, 0));
    ASSERT_OK(txn->Put(handles_[0], "merged-cu", "copied-row"));
    ASSERT_OK(txn->Delete(delta_cf_, key));
    if (prepare) {
      ASSERT_OK(txn->Prepare());
    } else {
      ASSERT_OK(txn->FlushWriteBufferToDB());
    }
    // Persist an unresolved transaction's logical deletion before its commit
    // or rollback. The GDCT record must keep the original sequence so the
    // normal transaction visibility callback still resolves its state.
    FlushDeltaCF();
    ASSERT_EQ(GetDeltaColumnFamilyData()->mem()->GetGDCTDeleteCount(), 0U);
    ASSERT_EQ(GetDeltaColumnFamilyData()
                  ->GetPersistentGDCTDeletes()
                  ->NumEntries(),
              1U);
    EXPECT_EQ(GetLiveDeltaFileNumbers(), initial_files);
    ExpectNoDeltaSstTombstones();
    ExpectTxnNotFoundAt(txn.get(), GetCurrentCsn(), key);
    ExpectReadValueAt(GetCurrentCsn(), key, "old");
    ExpectPointReadValueAt(GetCurrentCsn(), key, "old");
    {
      Slice keys[] = {Slice(key), Slice(other_table), Slice(other_db)};
      PinnableSlice values[3];
      Status statuses[3];
      txn->MultiGet(GetReadOptions(), delta_cf_, 3, keys, values, statuses);
      EXPECT_TRUE(statuses[0].IsNotFound());
      ASSERT_OK(statuses[1]);
      ASSERT_OK(statuses[2]);
      EXPECT_EQ(values[1].ToString(), "table2");
      EXPECT_EQ(values[2].ToString(), "db2");
    }
    {
      std::unique_ptr<AllVersionsIterator> iter(
          db->GetAllVersionsForDelta(GetReadOptions(), delta_cf_));
      iter->SeekToFirst();
      ASSERT_TRUE(iter->Valid()) << iter->status().ToString();
      EXPECT_EQ(iter->Entry().key.ToString(), key);
      EXPECT_EQ(iter->Entry().xmax_type, SequenceType::XID);
      EXPECT_EQ(iter->Entry().xmax, xid + 1);
    }
    CommitSequenceNumber delete_csn = kInvalidCsn;
    if (rollback) {
      ASSERT_OK(txn->Rollback());
    } else {
      ASSERT_OK(TxnCommit(txn.get(), &delete_csn));
    }
    txn.reset();
    oldest_xid_getter_.RefreshOldestXid(xid + 2);
    for (int phase = 0; phase < 2; ++phase) {
      SCOPED_TRACE(phase);
      if (phase == 1) CompactDeltaCF();
      ExpectNoDeltaSstTombstones();
      if (rollback) {
        ExpectPointReadValueAt(GetCurrentCsn(), key, "old");
        ExpectReadValueAt(GetCurrentCsn(), key, "old");
      } else {
        ExpectNotFoundAt(GetCurrentCsn(), key);
        ExpectPointReadValueAt(delete_csn, key, "old");
        ExpectReadValueAt(delete_csn, key, "old");
      }
      ExpectReadValueAt(GetCurrentCsn(), other_table, "table2");
      ExpectReadValueAt(GetCurrentCsn(), other_db, "db2");
      const auto scan = ScanAllVersionsForDelta(GetReadOptions());
      ASSERT_OK(scan.status);
      const auto entry = std::find_if(
          scan.entries.begin(), scan.entries.end(),
          [&](const DeltaScanEntry& row) { return row.key == key; });
      ASSERT_NE(entry, scan.entries.end());
      if (!rollback) {
        EXPECT_EQ(entry->delete_csn, delete_csn);
      }
    }
    db->ReleaseSnapshot(before);
    CheckpointColumnFamilies();
    ReopenWithDeltaColumnFamilyNoDelete(true);
    ASSERT_GT(GetDeltaColumnFamilyData()
                  ->GetPersistentGDCTDeletes()
                  ->NumEntries(),
              0U);
    ExpectNoDeltaSstTombstones();
    if (rollback) {
      ExpectPointReadValueAt(GetCurrentCsn(), key, "old");
      ExpectReadValueAt(GetCurrentCsn(), key, "old");
    } else {
      ExpectNotFoundAt(GetCurrentCsn(), key);
    }
    ExpectReadValueAt(GetCurrentCsn(), other_table, "table2");
    ExpectReadValueAt(GetCurrentCsn(), other_db, "db2");
    ASSERT_NE(CommitBaselineValue(key, "next-merge-round", xid + 3),
              kInvalidCsn);
    FlushDeltaCF();
    CompactDeltaCF();
    CheckpointColumnFamilies();
    ReopenWithDeltaColumnFamilyNoDelete(true);
    ExpectReadValueAt(GetCurrentCsn(), key, "next-merge-round");
    ExpectNoDeltaSstTombstones();
  }
}

TEST_F(GDCTTxnTest, FailedLogicalDeleteFlushKeepsDeletionInImmutableMemtable) {
  const auto key = MakeDeltaKey(1, 1, 7201, 1, 1);
  ASSERT_NE(CommitBaselineValue(key, "old", 850), kInvalidCsn);
  FlushDeltaCF();
  const auto initial_files = GetLiveDeltaFileNumbers();
  std::unique_ptr<Transaction> txn(BeginNamedTxn(851, 0));
  ASSERT_OK(txn->Delete(delta_cf_, key));
  const auto delete_csn = CommitTxnAndRefreshOldestXid(txn.get(), 851);
  ASSERT_NE(delete_csn, kInvalidCsn);
  txn.reset();
  InjectGDCTInstallFailure("FlushJob::GDCT:BeforeInstallResults");
  const Status flush_status = db->Flush(FlushOptions(), delta_cf_);
  ClearSyncPointCallbacks();
  ASSERT_TRUE(flush_status.IsIOError()) << flush_status.ToString();
  EXPECT_EQ(GetDeltaColumnFamilyData()
                ->GetPersistentGDCTDeletes()
                ->NumEntries(),
            0U);
  EXPECT_EQ(GetLiveDeltaFileNumbers(), initial_files);
  ExpectNoDeltaSstTombstones();
  ExpectNotFoundAt(GetCurrentCsn(), key);
  ExpectPointReadValueAt(delete_csn, key, "old");
  std::map<std::string, std::string> stats;
  ASSERT_TRUE(
      db->GetMapProperty(delta_cf_, DB::Properties::kGDCTDeleteStats, &stats));
  EXPECT_EQ(stats.at("persistent_delete_count"), "0");
  EXPECT_EQ(stats.at("immutable_delete_count"), "1");
}

TEST_F(GDCTTxnTest, ExactDenseDeleteCompressionAndDynamicMempurge) {
  constexpr uint32_t count = 4096;
  std::vector<std::pair<std::string, std::string>> entries;
  for (uint32_t offset = 0; offset < count; ++offset) {
    entries.emplace_back(MakeDeltaKey(1, 1, 7103, offset, 1), "v");
  }
  CommitDeltaBatch(entries, 330);
  FlushDeltaCF();
  std::unique_ptr<Transaction> txn(BeginNamedTxn(331, 0));
  for (const auto& entry : entries)
    ASSERT_OK(txn->Delete(delta_cf_, entry.first));
  ASSERT_NE(CommitTxnAndRefreshOldestXid(txn.get(), 331), kInvalidCsn);
  txn.reset();
  auto* mem = GetDeltaColumnFamilyData()->mem();
  EXPECT_EQ(mem->GetGDCTDeleteCount(), count);
  EXPECT_EQ(mem->GetGDCTDeleteGroupCount(), count / 256);
  EXPECT_LT(mem->GetGDCTDeleteMemoryUsage(), count * kDeltaBinaryKeySize / 16);
  ASSERT_TRUE(mem->GetFirstSequenceNumber() > 0);
  std::map<std::string, std::string> stats;
  ASSERT_TRUE(
      db->GetMapProperty(delta_cf_, DB::Properties::kGDCTDeleteStats, &stats));
  EXPECT_EQ(stats.at("enabled"), "1");
  EXPECT_EQ(stats.at("fallback_reason"), "none");
  EXPECT_EQ(stats.at("scope"), "active_immutable_and_persistent_gdct");
  EXPECT_EQ(stats.at("delete_count"), std::to_string(count));
  EXPECT_EQ(stats.at("unflushed_delete_count"), std::to_string(count));
  EXPECT_EQ(stats.at("persistent_delete_count"), "0");
  EXPECT_EQ(stats.at("logical_groups"), std::to_string(count / 256));
  EXPECT_EQ(stats.at("storage_bytes"),
            std::to_string(mem->GetGDCTDeleteMemoryUsage()));
  std::string stats_text;
  ASSERT_TRUE(db->GetProperty(delta_cf_, DB::Properties::kGDCTDeleteStats,
                              &stats_text));
  EXPECT_NE(stats_text.find("delete_count=4096"), std::string::npos);
  EXPECT_FALSE(db->GetMapProperty(handles_[0], DB::Properties::kGDCTDeleteStats,
                                  &stats));
  ASSERT_OK(
      db->SetOptions(delta_cf_, {{"experimental_mempurge_threshold", "1.0"}}));
  FlushDeltaCF();
  EXPECT_EQ(GetDeltaColumnFamilyData()->mem()->GetGDCTDeleteCount(), 0U);
  ASSERT_TRUE(
      db->GetMapProperty(delta_cf_, DB::Properties::kGDCTDeleteStats, &stats));
  EXPECT_EQ(stats.at("delete_count"), std::to_string(count));
  EXPECT_EQ(stats.at("unflushed_delete_count"), "0");
  EXPECT_EQ(stats.at("persistent_delete_count"), std::to_string(count));
  EXPECT_EQ(stats.at("persistent_logical_groups"),
            std::to_string(count / 256));
  EXPECT_GT(std::stoull(stats.at("persistent_storage_bytes")), 0U);
  EXPECT_GT(std::stoull(stats.at("persistent_min_sequence")), 0U);
  EXPECT_EQ(stats.at("fallback_reason"), "mempurge");
  ExpectNoDeltaSstTombstones();
  for (const auto& entry : entries)
    ExpectNotFoundAt(GetCurrentCsn(), entry.first);
  CompactDeltaCF();
  CheckpointColumnFamilies();
  ReopenWithDeltaColumnFamilyNoDelete();
  ExpectNotFoundAt(GetCurrentCsn(), entries.front().first);
  ExpectNotFoundAt(GetCurrentCsn(), entries.back().first);
}

TEST_F(GDCTTxnTest, BatchMarkersReduceWalBeforeMemtableInsertion) {
  // Compare the same full-key delete set in native, exact-only, and batch
  // marker modes. No scan barrier or caller-provided version bound is used.
  constexpr uint32_t rows_per_table = 1024;
  uint64_t wal_bytes[2][3] = {};
  for (int sample = 0; sample < 6; ++sample) {
    const int mode = sample % 3;
    const size_t protection_bytes = sample < 3 ? 0 : 8;
    SCOPED_TRACE(mode);
    const Xid xid = 900 + mode * 10;
    options.statistics = CreateDBStatistics();
    options.disable_auto_compactions = true;
    options.delta_options.enable_gdct_delete_fast_path = mode != 0;
    options.delta_options.enable_gdct_batch_markers = mode == 2;
    ReopenWithDeltaColumnFamily();
    std::vector<std::pair<std::string, std::string>> entries;
    for (uint32_t table = 1; table <= 2; ++table) {
      for (uint32_t row = 0; row < rows_per_table; ++row) {
        entries.emplace_back(MakeDeltaKey(1, table, 7900, row, 1), "value");
      }
    }
    const auto retained = MakeDeltaKey(1, 3, 7900, 0, 1);
    entries.emplace_back(retained, "other-table");
    CommitDeltaBatch(entries, xid);
    FlushDeltaCF();
    std::unique_ptr<Transaction> txn(
        BeginNamedTxn(xid + 1, 0, protection_bytes));
    ASSERT_OK(txn->Put(handles_[0], "merged-cu", "cu-payload"));
    for (size_t i = 0; i + 1 < entries.size(); ++i) {
      ASSERT_OK(txn->Delete(delta_cf_, entries[i].first));
    }
    // The original WBWI remains intact until write-out, preserving read-own-
    // writes and savepoints. The optimization must reduce the durable batch.
    std::string value;
    ASSERT_TRUE(txn->Get(GetReadOptions(), delta_cf_, entries[0].first,
                         &value).IsNotFound());
    ASSERT_OK(txn->Get(GetReadOptions(), delta_cf_, retained, &value));
    EXPECT_EQ(value, "other-table");
    const auto before = options.statistics->getTickerCount(WAL_FILE_BYTES);
    ASSERT_NE(CommitTxnAndRefreshOldestXid(txn.get(), xid + 1), kInvalidCsn);
    wal_bytes[sample / 3][mode] =
        options.statistics->getTickerCount(WAL_FILE_BYTES) - before;
    txn.reset();
    EXPECT_GT(wal_bytes[sample / 3][mode], 0U);
    EXPECT_EQ(GetDeltaColumnFamilyData()->mem()->GetGDCTDeleteCount(),
              mode == 0 ? 0U : 2U * rows_per_table);
    ExpectNotFoundAt(GetCurrentCsn(), entries.front().first);
    ExpectNotFoundAt(GetCurrentCsn(), entries[2 * rows_per_table - 1].first);
    ExpectReadValueAt(GetCurrentCsn(), retained, "other-table");
    FlushDeltaCF();
    if (mode != 0) {
      ExpectNoDeltaSstTombstones();
    }
    CheckpointColumnFamilies();
    ReopenWithDeltaColumnFamilyNoDelete();
    ExpectNotFoundAt(GetCurrentCsn(), entries.front().first);
    ExpectNotFoundAt(GetCurrentCsn(), entries[2 * rows_per_table - 1].first);
    ExpectReadValueAt(GetCurrentCsn(), retained, "other-table");
  }
  for (int protection = 0; protection < 2; ++protection) {
    EXPECT_EQ(wal_bytes[protection][0], wal_bytes[protection][1]);
    EXPECT_LT(wal_bytes[protection][2] * 4, wal_bytes[protection][1]);
  }
}

TEST_F(GDCTTxnTest, BatchMarkersKeepPendingPrepareRollbackAndMissingKeysExact) {
  constexpr uint32_t count = 512;
  for (int mode = 0; mode < 4; ++mode) {
    SCOPED_TRACE(mode);
    const Xid xid = 900 + mode * 10;
    options.delta_options.enable_gdct_batch_markers = true;
    ReopenWithDeltaColumnFamily();
    std::vector<std::pair<std::string, std::string>> entries;
    for (uint32_t row = 0; row < count; ++row) {
      entries.emplace_back(MakeDeltaKey(1, 1, 7901, row, 1), "old");
    }
    const auto retained = MakeDeltaKey(1, 2, 7901, 0, 1);
    entries.emplace_back(retained, "retained");
    CommitDeltaBatch(entries, xid);
    FlushDeltaCF();
    std::unique_ptr<Transaction> txn(BeginNamedTxn(xid + 1, 0, 8));
    for (uint32_t row = count; row-- > 0;) {
      ASSERT_OK(txn->Delete(delta_cf_, entries[row].first));
    }
    const auto missing = MakeDeltaKey(1, 1, 7901, count, 1);
    ASSERT_OK(txn->Delete(delta_cf_, missing));
    ASSERT_OK(txn->Put(handles_[0], "merged-cu", "merged"));
    if (mode & 1) {
      ASSERT_OK(txn->Prepare());
    } else {
      ASSERT_OK(txn->FlushWriteBufferToDB());
    }
    EXPECT_EQ(GetDeltaColumnFamilyData()->mem()->GetGDCTDeleteCount(), count + 1);
    std::string value;
    EXPECT_TRUE(txn->Get(GetReadOptions(), delta_cf_, entries.front().first,
                        &value).IsNotFound());
    ExpectReadValueAt(GetCurrentCsn(), entries.front().first, "old");
    FlushDeltaCF();
    ExpectNoDeltaSstTombstones();
    const bool rollback = (mode & 2) != 0;
    if (rollback) {
      ASSERT_OK(txn->Rollback());
      txn.reset();
      oldest_xid_getter_.RefreshOldestXid(xid + 2);
    } else {
      ASSERT_NE(CommitTxnAndRefreshOldestXid(txn.get(), xid + 1), kInvalidCsn);
      txn.reset();
    }
    for (uint32_t row : {0U, count / 2, count - 1}) {
      if (rollback) {
        ExpectReadValueAt(GetCurrentCsn(), entries[row].first, "old");
      } else {
        ExpectNotFoundAt(GetCurrentCsn(), entries[row].first);
      }
    }
    ExpectReadValueAt(GetCurrentCsn(), retained, "retained");
    ExpectNotFoundAt(GetCurrentCsn(), missing);
    CheckpointColumnFamilies();
    ReopenWithDeltaColumnFamilyNoDelete();
    if (rollback) {
      ExpectReadValueAt(GetCurrentCsn(), entries.front().first, "old");
    } else {
      ExpectNotFoundAt(GetCurrentCsn(), entries.front().first);
    }
    ExpectReadValueAt(GetCurrentCsn(), retained, "retained");
    ASSERT_NE(CommitBaselineValue(missing, "later", xid + 3), kInvalidCsn);
    ExpectReadValueAt(GetCurrentCsn(), missing, "later");
  }
}

TEST_F(GDCTTxnTest, ProtectedBatchPopulatesPrefixAndWholeKeyBloom) {
  for (bool whole_key : {false, true}) {
    options.prefix_extractor.reset(NewCappedPrefixTransform(16));
    options.memtable_prefix_bloom_size_ratio = 0.02;
    options.memtable_whole_key_filtering = whole_key;
    ReopenWithDeltaColumnFamily();
    std::vector<std::pair<std::string, std::string>> entries;
    for (uint32_t table : {1U, 2U}) {
      for (uint32_t row = 0; row < 512; ++row) {
        entries.emplace_back(MakeDeltaKey(1, table, 7901, row, 1), "old");
      }
    }
    CommitDeltaBatch(entries, 950);
    FlushDeltaCF();
    std::unique_ptr<Transaction> txn(BeginNamedTxn(951, 0, 8));
    txn->SetSnapshot();
    txn->DisableIndexing();
    for (const auto& entry : entries)
      ASSERT_OK(txn->Delete(delta_cf_, entry.first));
    ASSERT_OK(txn->Prepare());
    ASSERT_NE(CommitTxnAndRefreshOldestXid(txn.get(), 951), kInvalidCsn);
    ASSERT_EQ(GetDeltaColumnFamilyData()->mem()->GetGDCTDeleteCount(),
              entries.size());
    for (size_t index : {0U, 255U, 511U, 512U, 1023U}) {
      ExpectNotFoundAt(GetCurrentCsn(), entries[index].first);
    }
    txn.reset(BeginNamedTxn(952, 0, 8));
    txn->DisableIndexing();
    ReadOptions ro = GetReadOptions();
    ro.prefix_same_as_start = true;
    std::unique_ptr<Iterator> iter(txn->GetIterator(ro, delta_cf_));
    iter->Seek(entries.front().first.substr(0, 16));
    EXPECT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());
  }
}

TEST_F(GDCTTxnTest, BatchMarkerWalOnlyRecoveryRetainsCommitAndRollback) {
  constexpr uint32_t count = 512;
  options.avoid_flush_during_shutdown = true;
  options.avoid_flush_during_recovery = true;
  options.disable_auto_compactions = true;
  options.delta_options.enable_gdct_batch_markers = true;
  ReopenWithDeltaColumnFamily();
  std::vector<std::pair<std::string, std::string>> entries;
  for (uint32_t row = 0; row < count; ++row) {
    entries.emplace_back(MakeDeltaKey(1, 1, 7902, row, 1), "committed-delete");
    entries.emplace_back(MakeDeltaKey(1, 2, 7902, row, 1), "rolled-back-delete");
  }
  CommitDeltaBatch(entries, 1000);
  FlushDeltaCF();
  const auto seeded_files = GetLiveDeltaFileNumbers();
  for (int phase = 0; phase < 2; ++phase) {
    std::unique_ptr<Transaction> txn(BeginNamedTxn(1001 + phase, 0, 8));
    for (uint32_t row = count; row-- > 0;) {
      ASSERT_OK(txn->Delete(delta_cf_, MakeDeltaKey(1, phase + 1, 7902, row, 1)));
    }
    ASSERT_OK(txn->FlushWriteBufferToDB());
    if (phase == 0) {
      ASSERT_NE(CommitTxnAndRefreshOldestXid(txn.get(), 1001), kInvalidCsn);
    } else {
      ASSERT_OK(txn->Rollback());
      oldest_xid_getter_.RefreshOldestXid(1003);
    }
  }
  ASSERT_EQ(GetDeltaColumnFamilyData()->mem()->GetGDCTDeleteCount(), 2U * count);
  ASSERT_EQ(GetDeltaColumnFamilyData()->GetPersistentGDCTDeletes()->NumEntries(),
            0U);
  ASSERT_OK(db->FlushWAL(true));
  // Deliberately omit both checkpoint and CF flush. Recovery must interpret
  // the new WAL marker, restore original LSNs, and replay transaction state.
  // SanitizeOptions forces recovery flush for allow_2pc, so the replayed
  // records may already have moved into persistent GDCT when Open returns.
  // Before closing, the assertions above prove none were in the MANIFEST;
  // avoid_flush_during_shutdown prevents close from persisting the memtable.
  ReopenWithDeltaColumnFamilyNoDelete();
  EXPECT_EQ(GetLiveDeltaFileNumbers(), seeded_files);
  EXPECT_EQ(GetDeltaColumnFamilyData()->GetPersistentGDCTDeletes()->NumEntries() +
                GetDeltaColumnFamilyData()->mem()->GetGDCTDeleteCount(),
            2U * count);
  for (uint32_t row : {0U, count / 2, count - 1}) {
    ExpectNotFoundAt(GetCurrentCsn(), MakeDeltaKey(1, 1, 7902, row, 1));
    ExpectReadValueAt(GetCurrentCsn(), MakeDeltaKey(1, 2, 7902, row, 1),
                      "rolled-back-delete");
  }
  FlushDeltaCF();
  ExpectNoDeltaSstTombstones();
}

TEST_F(GDCTTxnTest, ExactGcWaitsForOldMemtableReaderThenAllowsRewrite) {
  options.disable_auto_compactions = true;
  ReopenWithDeltaColumnFamily();
  const auto key = MakeDeltaKey(1, 1, 7903, 0, 1);
  ASSERT_NE(CommitBaselineValue(key, "old", 1010), kInvalidCsn);
  std::unique_ptr<Transaction> merge(BeginNamedTxn(1011, 0));
  ASSERT_OK(merge->Delete(delta_cf_, key));
  ASSERT_NE(CommitTxnAndRefreshOldestXid(merge.get(), 1011), kInvalidCsn);
  merge.reset();
  // This iterator pins the original mutable table containing both the old
  // value and its logical deletion. It owns no SST that compaction can track.
  std::unique_ptr<Transaction> reader(BeginNamedTxn(1012, 0));
  std::unique_ptr<Iterator> old_iter(reader->GetIterator(GetReadOptions(), delta_cf_));
  old_iter->Seek(key);
  ASSERT_FALSE(old_iter->Valid());
  ASSERT_OK(old_iter->status());
  AdvanceOldestLsnPast(1012);
  FlushDeltaCF();
  CompactDeltaCF();
  ASSERT_OK(GetDBImpl()->PruneGDCTExactDeletes(GetDeltaColumnFamilyData()));
  EXPECT_GT(GetDeltaColumnFamilyData()->GetPersistentGDCTDeletes()->NumEntries(),
            0U);
  old_iter->Seek(key);
  EXPECT_FALSE(old_iter->Valid());
  ASSERT_OK(old_iter->status());
  old_iter.reset();
  reader.reset();
  CompactDeltaCF();
  ASSERT_OK(GetDBImpl()->PruneGDCTExactDeletes(GetDeltaColumnFamilyData()));
  EXPECT_EQ(GetDeltaColumnFamilyData()->GetPersistentGDCTDeletes()->NumEntries(),
            0U);
  ExpectNotFoundAt(GetCurrentCsn(), key);
  ASSERT_NE(CommitBaselineValue(key, "new", 1014), kInvalidCsn);
  FlushDeltaCF();
  CompactDeltaCF();
  CheckpointColumnFamilies();
  ReopenWithDeltaColumnFamilyNoDelete();
  ExpectReadValueAt(GetCurrentCsn(), key, "new");
}

TEST_F(GDCTTxnTest, ExactGcDistinguishesEqualCuidsInDifferentTables) {
  options.disable_auto_compactions = true;
  ReopenWithDeltaColumnFamily();
  const auto remove = MakeDeltaKey(1, 1, 7904, 0, 1);
  const auto retained = MakeDeltaKey(1, 2, 7904, 0, 1);
  CommitDeltaBatch({{remove, "remove"}, {retained, "retained"}}, 1020);
  FlushDeltaCF();
  std::unique_ptr<Transaction> txn(BeginNamedTxn(1021, 0));
  ASSERT_OK(txn->Delete(delta_cf_, remove));
  ASSERT_NE(CommitTxnAndRefreshOldestXid(txn.get(), 1021), kInvalidCsn);
  txn.reset();
  AdvanceOldestLsnPast(1021);
  FlushDeltaCF();
  CompactDeltaCF();
  ASSERT_OK(GetDBImpl()->PruneGDCTExactDeletes(GetDeltaColumnFamilyData()));
  EXPECT_EQ(GetDeltaColumnFamilyData()->GetPersistentGDCTDeletes()->NumEntries(),
            0U);
  ExpectNotFoundAt(GetCurrentCsn(), remove);
  ExpectReadValueAt(GetCurrentCsn(), retained, "retained");
  CheckpointColumnFamilies();
  ReopenWithDeltaColumnFamilyNoDelete();
  ExpectNotFoundAt(GetCurrentCsn(), remove);
  ExpectReadValueAt(GetCurrentCsn(), retained, "retained");
}

TEST_F(GDCTTxnTest, ExactGcConservativelyKeepsNamespaceWithOlderLiveRow) {
  options.disable_auto_compactions = true;
  ReopenWithDeltaColumnFamily();
  const auto remove = MakeDeltaKey(1, 1, 7905, 0, 1);
  const auto retained = MakeDeltaKey(1, 1, 7905, 1, 1);
  CommitDeltaBatch({{remove, "remove"}, {retained, "retained"}}, 1030);
  FlushDeltaCF();
  std::unique_ptr<Transaction> txn(BeginNamedTxn(1031, 0));
  ASSERT_OK(txn->Delete(delta_cf_, remove));
  ASSERT_NE(CommitTxnAndRefreshOldestXid(txn.get(), 1031), kInvalidCsn);
  txn.reset();
  AdvanceOldestLsnPast(1031);
  FlushDeltaCF();
  CompactDeltaCF();
  ASSERT_OK(GetDBImpl()->PruneGDCTExactDeletes(GetDeltaColumnFamilyData()));
  EXPECT_EQ(GetDeltaColumnFamilyData()->GetPersistentGDCTDeletes()->NumEntries(),
            1U);
  ExpectNotFoundAt(GetCurrentCsn(), remove);
  ExpectReadValueAt(GetCurrentCsn(), retained, "retained");
}

TEST_F(GDCTTxnTest, ExactGcAutomaticallyRunsAfterFlushAndCompaction) {
  options.disable_auto_compactions = true;
  ReopenWithDeltaColumnFamily();
  ASSERT_NE(GetHotspotManager(), nullptr);
  const auto background_runs = std::make_shared<std::atomic<uint64_t>>(0);
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::BackgroundDeltaWork:Start", [background_runs](void*) {
        background_runs->fetch_add(1, std::memory_order_relaxed);
      });
  SyncPoint::GetInstance()->EnableProcessing();

  const auto key = MakeDeltaKey(1, 1, 7906, 0, 1);
  ASSERT_NE(CommitBaselineValue(key, "old", 1040), kInvalidCsn);
  FlushDeltaCF();
  std::unique_ptr<Transaction> merge(BeginNamedTxn(1041, 0));
  ASSERT_OK(merge->Delete(delta_cf_, key));
  ASSERT_NE(CommitTxnAndRefreshOldestXid(merge.get(), 1041), kInvalidCsn);
  merge.reset();
  AdvanceOldestLsnPast(1041);
  FlushDeltaCF();
  // The old value is still in an SST, so flush alone cannot erase its marker.
  ASSERT_EQ(GetDeltaColumnFamilyData()->GetPersistentGDCTDeletes()->NumEntries(),
            1U);
  ExpectNotFoundAt(GetCurrentCsn(), key);
  ExpectNoDeltaSstTombstones();

  CompactDeltaCF();
  ASSERT_TRUE(WaitForPersistentGDCTDeleteCount(0))
      << "production background GC did not retire the compacted deletion; "
      << "background_runs=" << background_runs->load();
  EXPECT_GT(background_runs->load(), 0U);
  ExpectNotFoundAt(GetCurrentCsn(), key);
  CheckpointColumnFamilies();
  ReopenWithDeltaColumnFamilyNoDelete();
  EXPECT_EQ(GetDeltaColumnFamilyData()->GetPersistentGDCTDeletes()->NumEntries(),
            0U);
  ExpectNotFoundAt(GetCurrentCsn(), key);
}

TEST_F(GDCTTxnTest, ExactGcRetriesAfterLastSstVersionReferenceIsReleased) {
  options.disable_auto_compactions = true;
  ReopenWithDeltaColumnFamily();
  const auto key = MakeDeltaKey(1, 1, 8190, 0, 1);
  ASSERT_NE(CommitBaselineValue(key, "old", 21000), kInvalidCsn);
  FlushDeltaCF();
  auto* impl = GetDBImpl();
  const auto release = [impl](Version* version) {
    InstrumentedMutexLock lock(impl->mutex());
    version->Unref();
  };
  std::unique_ptr<Version, decltype(release)> old(nullptr, release);
  {
    InstrumentedMutexLock lock(impl->mutex());
    old.reset(GetDeltaColumnFamilyData()->current());
    old->Ref();
  }
  std::unique_ptr<Transaction> erase(BeginNamedTxn(21001, 0));
  ASSERT_OK(erase->Delete(delta_cf_, key));
  ASSERT_NE(CommitTxnAndRefreshOldestXid(erase.get(), 21001), kInvalidCsn);
  erase.reset();
  AdvanceOldestLsnPast(21001);
  FlushDeltaCF();
  CompactDeltaCF();
  ASSERT_OK(impl->PruneGDCTExactDeletes(GetDeltaColumnFamilyData()));
  EXPECT_EQ(
      GetDeltaColumnFamilyData()->GetPersistentGDCTDeletes()->NumEntries(), 1U);
  old.reset();
  ASSERT_TRUE(WaitForPersistentGDCTDeleteCount(0));
  ExpectNotFoundAt(GetCurrentCsn(), key);
}

TEST_F(GDCTTxnTest, ExactGcAutomaticallyRetriesWhenOldMemtableReaderIsReleased) {
  options.disable_auto_compactions = true;
  ReopenWithDeltaColumnFamily();
  ASSERT_NE(GetHotspotManager(), nullptr);
  const auto background_runs = std::make_shared<std::atomic<uint64_t>>(0);
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::BackgroundDeltaWork:Start", [background_runs](void*) {
        background_runs->fetch_add(1, std::memory_order_relaxed);
      });
  SyncPoint::GetInstance()->EnableProcessing();

  const auto key = MakeDeltaKey(1, 1, 7907, 0, 1);
  ASSERT_NE(CommitBaselineValue(key, "old", 1050), kInvalidCsn);
  std::unique_ptr<Transaction> merge(BeginNamedTxn(1051, 0));
  ASSERT_OK(merge->Delete(delta_cf_, key));
  ASSERT_NE(CommitTxnAndRefreshOldestXid(merge.get(), 1051), kInvalidCsn);
  merge.reset();
  std::unique_ptr<Transaction> reader(BeginNamedTxn(1052, 0));
  std::unique_ptr<Iterator> old_iter(
      reader->GetIterator(GetReadOptions(), delta_cf_));
  old_iter->Seek(key);
  ASSERT_FALSE(old_iter->Valid());
  ASSERT_OK(old_iter->status());

  AdvanceOldestLsnPast(1052);
  FlushDeltaCF();
  CompactDeltaCF();
  ASSERT_EQ(GetDeltaColumnFamilyData()->GetPersistentGDCTDeletes()->NumEntries(),
            1U);
  old_iter->Seek(key);
  ASSERT_FALSE(old_iter->Valid());
  ASSERT_OK(old_iter->status());

  // No further write, flush, compaction, or explicit GC request is allowed
  // before the counter falls: releasing the old read view is the trigger.
  old_iter.reset();
  reader.reset();
  ASSERT_TRUE(WaitForPersistentGDCTDeleteCount(0))
      << "releasing the old SuperVersion did not trigger background GC; "
      << "background_runs=" << background_runs->load();
  EXPECT_GT(background_runs->load(), 0U);
  ExpectNotFoundAt(GetCurrentCsn(), key);
  CheckpointColumnFamilies();
  ReopenWithDeltaColumnFamilyNoDelete();
  EXPECT_EQ(GetDeltaColumnFamilyData()->GetPersistentGDCTDeletes()->NumEntries(),
            0U);
  ExpectNotFoundAt(GetCurrentCsn(), key);
}

TEST_F(GDCTTxnTest, ExactGcAutomaticallyRunsWithLegacySstMissingCuidProperty) {
  options.disable_auto_compactions = true;
  ReopenWithDeltaColumnFamily();
  const auto key = MakeDeltaKey(1, 1, 7908, 0, 1);
  const auto external_key = MakeDeltaKey(1, 2, 7908, 0, 1);
  ASSERT_NE(CommitBaselineValue(key, "old", 1060), kInvalidCsn);
  FlushDeltaCF();
  IngestExternalDeltaSstWithoutGDCTProperty({{external_key, "external"}}, 7908);
  TablePropertiesCollection properties;
  ASSERT_OK(db->GetPropertiesOfAllTables(delta_cf_, &properties));
  bool found_missing_property = false;
  for (const auto& table : properties) {
    if (table.second->user_collected_properties.count(kGDCTCUIDsPropertyKey) ==
        0) {
      found_missing_property = true;
    }
  }
  ASSERT_TRUE(found_missing_property)
      << "the regression requires a real SST without the legacy summary";
  CheckpointColumnFamilies();
  // Reopening must not require the obsolete legacy file-reference index.
  // Exact GC independently handles files without namespace summaries.
  ReopenWithDeltaColumnFamilyNoDelete(true);
  ASSERT_NE(GetHotspotManager(), nullptr);
  const auto background_runs = std::make_shared<std::atomic<uint64_t>>(0);
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::BackgroundDeltaWork:Start", [background_runs](void*) {
        background_runs->fetch_add(1, std::memory_order_relaxed);
      });
  SyncPoint::GetInstance()->EnableProcessing();

  std::unique_ptr<Transaction> merge(BeginNamedTxn(1061, 0));
  ASSERT_OK(merge->Delete(delta_cf_, key));
  ASSERT_NE(CommitTxnAndRefreshOldestXid(merge.get(), 1061), kInvalidCsn);
  merge.reset();
  AdvanceOldestLsnPast(1061);
  FlushDeltaCF();
  ASSERT_EQ(GetDeltaColumnFamilyData()->GetPersistentGDCTDeletes()->NumEntries(),
            1U);
  CompactDeltaCF();
  ASSERT_TRUE(WaitForPersistentGDCTDeleteCount(0))
      << "missing legacy gdct_cuids property disabled exact-delete GC; "
      << "background_runs=" << background_runs->load();
  EXPECT_GT(background_runs->load(), 0U);
  ExpectNotFoundAt(GetCurrentCsn(), key);
  // External ingestion does not create GaussDB transaction-state entries, so
  // verify this unrelated raw SST value through the underlying RocksDB API.
  std::string external_value;
  ASSERT_OK(GetDBImpl()->Get(ReadOptions(), delta_cf_, external_key,
                            &external_value));
  EXPECT_EQ(external_value, "external");
  CheckpointColumnFamilies();
  ReopenWithDeltaColumnFamilyNoDelete(true);
  EXPECT_EQ(GetDeltaColumnFamilyData()->GetPersistentGDCTDeletes()->NumEntries(),
            0U);
  ExpectNotFoundAt(GetCurrentCsn(), key);
}

TEST_F(GDCTTxnTest, ExactGcUnlocksDatabaseAndRevalidatesConcurrentFlush) {
  options.disable_auto_compactions = true;
  ReopenWithDeltaColumnFamily();
  GetHotspotManager()->SetScheduleDeltaWorkCallback({});
  const auto key = MakeDeltaKey(1, 1, 7990, 0, 1);
  ASSERT_NE(CommitBaselineValue(key, "old", 1300), kInvalidCsn);
  FlushDeltaCF();
  std::unique_ptr<Transaction> txn(BeginNamedTxn(1301, 0));
  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_NE(CommitTxnAndRefreshOldestXid(txn.get(), 1301), kInvalidCsn);
  txn.reset();
  AdvanceOldestLsnPast(1302);
  FlushDeltaCF();
  CompactDeltaCF();
  const auto deletes = GetDeltaColumnFamilyData()->GetPersistentGDCTDeletes();
  ASSERT_EQ(deletes->NumEntries(), 1U);
  bool flushed = false;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::PruneGDCTExactDeletes:Unlocked", [&](void*) {
        if (flushed) return;
        flushed = true;
        ASSERT_NE(CommitBaselineValue(key, "new", 1304), kInvalidCsn);
        FlushDeltaCF();
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(GetDBImpl()->PruneGDCTExactDeletes(GetDeltaColumnFamilyData()));
  ClearSyncPointCallbacks();
  ASSERT_TRUE(flushed);
  // A new Version invalidates the old proof, even if erasure happens to be
  // safe for this particular newer value. A fresh pass can establish that.
  EXPECT_EQ(deletes->NumEntries(), 1U);
  ASSERT_OK(GetDBImpl()->PruneGDCTExactDeletes(GetDeltaColumnFamilyData()));
  EXPECT_EQ(deletes->NumEntries(), 0U);
  ExpectReadValueAt(GetCurrentCsn(), key, "new");
}

TEST_F(GDCTTxnTest, FlushInterceptionUsesNativeMemtableAndSurvivesModeSwitch) {
  options.delta_options.enable_gdct_flush_interception = true;
  options.disable_auto_compactions = true;
  ReopenWithDeltaColumnFamily();
  GetHotspotManager()->SetScheduleDeltaWorkCallback({});
  const auto key = MakeDeltaKey(1, 1, 7991, 0, 1);
  const auto keep = MakeDeltaKey(1, 2, 7991, 0, 1);
  CommitDeltaBatch({{key, "old"}, {keep, "keep"}}, 1400);
  FlushDeltaCF();
  const auto files = GetLiveDeltaFileNumbers();
  std::unique_ptr<Transaction> txn(BeginNamedTxn(1401, 0));
  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_NE(CommitTxnAndRefreshOldestXid(txn.get(), 1401), kInvalidCsn);
  txn.reset();
  auto* mem = GetDeltaColumnFamilyData()->mem();
  EXPECT_EQ(mem->GetGDCTDeleteCount(), 0U);
  EXPECT_EQ(mem->num_deletes(), 1U);
  std::map<std::string, std::string> stats;
  ASSERT_TRUE(
      db->GetMapProperty(delta_cf_, DB::Properties::kGDCTDeleteStats, &stats));
  EXPECT_EQ(stats.at("interception_stage"), "flush");
  ExpectNotFoundAt(GetCurrentCsn(), key);
  const auto created = std::make_shared<std::atomic<uint64_t>>(0);
  SyncPoint::GetInstance()->SetCallBack("BuildTable:create_file",
                                        [created](void*) { ++*created; });
  SyncPoint::GetInstance()->EnableProcessing();
  FlushDeltaCF();
  ClearSyncPointCallbacks();
  EXPECT_EQ(created->load(), 0U);
  EXPECT_EQ(GetLiveDeltaFileNumbers(), files);
  EXPECT_EQ(
      GetDeltaColumnFamilyData()->GetPersistentGDCTDeletes()->NumEntries(), 1U);
  ExpectNoDeltaSstTombstones();
  CheckpointColumnFamilies();
  options.delta_options.enable_gdct_flush_interception = false;
  ReopenWithDeltaColumnFamilyNoDelete(true);
  ExpectNotFoundAt(GetCurrentCsn(), key);
  ExpectReadValueAt(GetCurrentCsn(), keep, "keep");
  ASSERT_NE(CommitBaselineValue(key, "new", 1402), kInvalidCsn);
  FlushDeltaCF();
  ExpectReadValueAt(GetCurrentCsn(), key, "new");
}

TEST_F(GDCTTxnTest, FlushInterceptionInstallFailureRetainsNativeDeletion) {
  options.delta_options.enable_gdct_flush_interception = true;
  ReopenWithDeltaColumnFamily();
  const auto key = MakeDeltaKey(1, 1, 7992, 0, 1);
  ASSERT_NE(CommitBaselineValue(key, "old", 1500), kInvalidCsn);
  FlushDeltaCF();
  const auto files = GetLiveDeltaFileNumbers();
  std::unique_ptr<Transaction> txn(BeginNamedTxn(1501, 0));
  ASSERT_OK(txn->Delete(delta_cf_, key));
  const auto csn = CommitTxnAndRefreshOldestXid(txn.get(), 1501);
  ASSERT_NE(csn, kInvalidCsn);
  txn.reset();
  InjectGDCTInstallFailure("FlushJob::GDCT:BeforeInstallResults");
  EXPECT_TRUE(db->Flush(FlushOptions(), delta_cf_).IsIOError());
  ClearSyncPointCallbacks();
  EXPECT_EQ(
      GetDeltaColumnFamilyData()->GetPersistentGDCTDeletes()->NumEntries(), 0U);
  EXPECT_EQ(GetLiveDeltaFileNumbers(), files);
  ExpectNotFoundAt(GetCurrentCsn(), key);
  ExpectPointReadValueAt(csn, key, "old");
}

TEST_F(GDCTTxnTest, ExactCompatibilitySetterCannotDeleteUnselectedKeys) {
  const auto a = MakeDeltaKey(1, 1, 7104, 1, 1);
  const auto keep = MakeDeltaKey(1, 1, 7104, 2, 1);
  CommitDeltaBatch({{a, "a"}, {keep, "keep"}}, 340);
  std::unique_ptr<Transaction> txn(BeginNamedTxn(341, 0));
  ASSERT_OK(TxnSetSnapshot(txn.get()));
  static_cast<GaussdbTxn*>(txn.get())->SetDeltaMergeScanBarrier(
      std::numeric_limits<uint64_t>::max());
  ASSERT_OK(txn->Delete(delta_cf_, a));
  ASSERT_NE(CommitTxnAndRefreshOldestXid(txn.get(), 341), kInvalidCsn);
  txn.reset();
  EXPECT_EQ(GetDeltaColumnFamilyData()->mem()->GetGDCTDeleteCount(), 1U);
  EXPECT_TRUE(
      GetHotspotManager()->GetDeleteTable().GetAllCommittedBarriers().empty());
  ExpectNotFoundAt(GetCurrentCsn(), a);
  ExpectReadValueAt(GetCurrentCsn(), keep, "keep");
}

TEST_F(GDCTTxnTest, ExactCompressionCanBeDisabled) {
  options.delta_options.enable_gdct_delete_fast_path = false;
  ReopenWithDeltaColumnFamily();
  const auto key = MakeDeltaKey(1, 1, 7105, 1, 1);
  ASSERT_NE(CommitBaselineValue(key, "old", 350), kInvalidCsn);
  std::unique_ptr<Transaction> txn(BeginNamedTxn(351, 0));
  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_NE(CommitTxnAndRefreshOldestXid(txn.get(), 351), kInvalidCsn);
  txn.reset();
  EXPECT_EQ(GetDeltaColumnFamilyData()->mem()->GetGDCTDeleteCount(), 0U);
  EXPECT_EQ(GetDeltaColumnFamilyData()->mem()->GetGDCTDeleteMemoryUsage(), 0U);
  std::map<std::string, std::string> stats;
  ASSERT_TRUE(
      db->GetMapProperty(delta_cf_, DB::Properties::kGDCTDeleteStats, &stats));
  EXPECT_EQ(stats.at("enabled"), "0");
  EXPECT_EQ(stats.at("fallback_reason"), "disabled_by_option");
  ExpectNotFoundAt(GetCurrentCsn(), key);
}

TEST_F(GDCTTxnTest, ExactDeleteAfterUnlockedPutWithOldSnapshot) {
  const auto key = MakeDeltaKey(1, 1, 7106, 1, 1);
  std::unique_ptr<Transaction> txn(BeginNamedTxn(360, 0));
  ASSERT_OK(TxnSetSnapshot(txn.get()));
  ASSERT_OK(txn->PutUnlock(delta_cf_, key, "own"));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ExpectTxnNotFoundAt(txn.get(), GetCurrentCsn(), key);
  EXPECT_EQ(GetDeltaColumnFamilyData()->mem()->GetGDCTDeleteCount(), 1U);
  ASSERT_OK(txn->Rollback());
}

TEST_F(GDCTTxnTest, TailingSeekWithoutUpperBoundCrossesTables) {
  const auto a = MakeDeltaKey(1, 1, 7107, 1, 1);
  const auto b = MakeDeltaKey(1, 2, 7107, 1, 1);
  ASSERT_NE(CommitBaselineValue(a, "a", 370), kInvalidCsn);
  FlushDeltaCF();
  ASSERT_NE(CommitBaselineValue(b, "b", 371), kInvalidCsn);
  FlushDeltaCF();
  std::unique_ptr<Transaction> reader(BeginNamedTxn(372, 0));
  ReadOptions ro = GetReadOptions();
  ro.tailing = true;
  std::unique_ptr<Iterator> iter(reader->GetIterator(ro, delta_cf_));
  iter->Seek(a);
  ASSERT_TRUE(iter->Valid()) << iter->status().ToString();
  EXPECT_EQ(iter->key(), Slice(a));
  iter->Next();
  ASSERT_TRUE(iter->Valid()) << iter->status().ToString();
  EXPECT_EQ(iter->key(), Slice(b));
  iter->Next();
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
}

TEST_F(GDCTTxnTest, ExactAllVersionsObservesDeleteAheadAfterScanStarts) {
  const auto a = MakeDeltaKey(1, 1, 7108, 1, 1);
  const auto b = MakeDeltaKey(1, 1, 7108, 2, 1);
  const auto c = MakeDeltaKey(1, 1, 7108, 3, 1);
  CommitDeltaBatch({{a, "a"}, {b, "b"}, {c, "c"}}, 380);
  std::unique_ptr<AllVersionsIterator> scan(
      db->GetAllVersionsForDelta(GetReadOptions(), delta_cf_));
  scan->SeekToFirst();
  ASSERT_TRUE(scan->Valid()) << scan->status().ToString();
  ASSERT_EQ(scan->Entry().key, Slice(a));

  std::unique_ptr<Transaction> txn(BeginNamedTxn(381, 0));
  ASSERT_OK(txn->Delete(delta_cf_, b));
  CommitSequenceNumber deleted_at;
  ASSERT_OK(TxnCommit(txn.get(), &deleted_at));
  txn.reset();

  // A Dirty scan has no fixed sequence snapshot. Its native internal iterator
  // must see this newly inserted tombstone ahead without a new SeekToFirst.
  scan->Next();
  ASSERT_TRUE(scan->Valid()) << scan->status().ToString();
  ASSERT_EQ(scan->Entry().key, Slice(b));
  EXPECT_EQ(scan->Entry().xmax_type, SequenceType::CSN);
  EXPECT_EQ(scan->Entry().xmax, deleted_at);
  scan->Next();
  ASSERT_TRUE(scan->Valid()) << scan->status().ToString();
  EXPECT_EQ(scan->Entry().key, Slice(c));
  EXPECT_EQ(scan->Entry().xmax_type, SequenceType::UNKNOWN);
  scan->Next();
  EXPECT_FALSE(scan->Valid());
  ASSERT_OK(scan->status());
}

TEST_F(GDCTTxnTest, DirtyIteratorRereadsPendingStateAfterTransactionFinishes) {
  for (bool rollback : {false, true}) {
    ReopenWithDeltaColumnFamily();
    const auto key = MakeDeltaKey(1, 1, 7110, 0, 1);
    std::unique_ptr<Transaction> writer(BeginNamedTxn(390, 0, 8));
    ASSERT_OK(writer->PutUnlock(delta_cf_, key, "value"));
    ASSERT_OK(writer->FlushWriteBufferToDB());
    std::unique_ptr<AllVersionsIterator> scan(
        db->GetAllVersionsForDelta(GetReadOptions(), delta_cf_));
    scan->SeekToFirst();
    ASSERT_TRUE(scan->Valid()) << scan->status().ToString();
    EXPECT_EQ(scan->Entry().xmin_type, SequenceType::XID);
    CommitSequenceNumber csn = kInvalidCsn;
    if (rollback) {
      ASSERT_OK(writer->Rollback());
    } else {
      ASSERT_OK(writer->Prepare());
      ASSERT_OK(TxnCommit(writer.get(), &csn));
    }
    scan->SeekToFirst();
    ASSERT_OK(scan->status());
    EXPECT_EQ(scan->Valid(), !rollback);
    if (scan->Valid()) {
      EXPECT_EQ(scan->Entry().xmin_type, SequenceType::CSN);
      EXPECT_EQ(scan->Entry().xmin, csn);
    }
  }
}

TEST_F(GDCTTxnTest, DisablingIndexingKeepsPreviouslyIndexedOwnWrites) {
  const auto key = MakeDeltaKey(1, 1, 7111, 1, 1);
  const auto base = MakeDeltaKey(1, 1, 7111, 2, 1);
  ASSERT_NE(CommitBaselineValue(base, "base", 395), kInvalidCsn);
  std::unique_ptr<Transaction> txn(BeginNamedTxn(396, 0, 8));
  ASSERT_OK(txn->Put(delta_cf_, key, "own"));
  txn->DisableIndexing();
  std::unique_ptr<Iterator> iter(txn->GetIterator(GetReadOptions(), delta_cf_));
  iter->Seek(key);
  ASSERT_TRUE(iter->Valid()) << iter->status().ToString();
  EXPECT_EQ(iter->key(), Slice(key));
  EXPECT_EQ(iter->value(), Slice("own"));
  iter->Next();
  ASSERT_TRUE(iter->Valid());
  EXPECT_EQ(iter->key(), Slice(base));
  iter.reset();
  txn.reset(BeginNamedTxn(397, 0, 8));
  txn->DisableIndexing();
  iter.reset(txn->GetIterator(GetReadOptions(), delta_cf_));
  iter->Seek(key);
  ASSERT_TRUE(iter->Valid());
  EXPECT_EQ(iter->key(), Slice(base));
  // Existing iterators must also observe writes after indexing is reenabled.
  txn->EnableIndexing();
  ASSERT_OK(txn->Put(delta_cf_, key, "indexed-later"));
  iter->Seek(key);
  ASSERT_TRUE(iter->Valid());
  EXPECT_EQ(iter->key(), Slice(key));
  EXPECT_EQ(iter->value(), Slice("indexed-later"));
}

TEST_F(GDCTTxnTest, ExactLiveIteratorRefreshesAfterChangingDirection) {
  for (bool reverse : {false, true}) {
    SCOPED_TRACE(reverse);
    ReopenWithDeltaColumnFamily();
    const auto a = MakeDeltaKey(1, 1, 7109, 1, 1);
    const auto c = MakeDeltaKey(1, 1, 7109, 3, 1);
    const auto e = MakeDeltaKey(1, 1, 7109, 5, 1);
    CommitDeltaBatch({{a, "a"}, {c, "c"}, {e, "e"}}, 390);
    std::unique_ptr<Transaction> txn(BeginNamedTxn(391, 1));
    Arena arena;
    ScopedArenaIterator iter(
        GetDeltaColumnFamilyData()->mem()->NewIterator(GetReadOptions(),
                                                        &arena));
    if (reverse) {
      iter->SeekToLast();
      iter->Prev();
    } else {
      iter->SeekToFirst();
      iter->Next();
    }
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(ExtractUserKey(iter->key()), Slice(c));
    const std::string& deleted = reverse ? e : a;
    ASSERT_OK(txn->Delete(delta_cf_, deleted));
    ASSERT_OK(txn->FlushWriteBufferToDB());
    ASSERT_EQ(GetDeltaColumnFamilyData()->mem()->GetGDCTDeleteCount(), 1U);
    if (reverse) {
      iter->Prev();
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ(ExtractUserKey(iter->key()), Slice(a));
      iter->Next();
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ(ExtractUserKey(iter->key()), Slice(c));
      iter->Next();
    } else {
      iter->Next();
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ(ExtractUserKey(iter->key()), Slice(e));
      iter->Prev();
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ(ExtractUserKey(iter->key()), Slice(c));
      iter->Prev();
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ(ExtractUserKey(iter->key()), Slice(a));
      ASSERT_EQ(ExtractValueType(iter->key()), kTypeValue);
      iter->Prev();
    }
    // The tombstone was behind the initial traversal and could be skipped,
    // but must be included once traversal reverses toward that key.
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(ExtractUserKey(iter->key()), Slice(deleted));
    ASSERT_EQ(ExtractValueType(iter->key()), kTypeDeletion);
    ASSERT_OK(iter->status());
    ASSERT_OK(txn->Rollback());
  }
}

TEST_F(GDCTTxnTest, ExactRandomizedTransactionsMatchNativeAndReferenceModel) {
  using State = std::map<std::string, std::string>;
  std::vector<State> observations[3];
  std::vector<std::string> histories[3];
  std::vector<std::string> keys;
  for (uint32_t i = 0; i < 48; ++i) {
    // Repeat CUIDs across databases/tables, with sparse offsets and multiple
    // event sequences for the same row. None of these keys may be conflated.
    keys.push_back(MakeDeltaKey(1 + (i / 12) % 2, 1 + (i / 6) % 2,
                               7300, (i % 6) * 7, 1 + i / 24));
  }

  for (int enabled = 0; enabled < 3; ++enabled) {
    SCOPED_TRACE(enabled);
    options.delta_options.enable_gdct_delete_fast_path = enabled != 0;
    options.delta_options.enable_gdct_flush_interception = enabled == 2;
    options.disable_auto_compactions = true;
    csn_.store(COMMITSEQNO_FIRST_NORMAL);
    oldest_xid_getter_.RefreshOldestXid(kInvalidXid);
    ReopenWithDeltaColumnFamily();
    State committed;
    std::vector<std::pair<std::string, std::string>> initial;
    for (size_t i = 0; i < keys.size(); i += 2) {
      const std::string value = "initial:" + std::to_string(i);
      committed[keys[i]] = value;
      initial.emplace_back(keys[i], value);
    }
    CommitDeltaBatch(initial, 1000);
    std::mt19937 random(0x64dc7);
    uint64_t observed_compressed_deletes = 0;

    auto check_state = [&](Transaction* reader, CommitSequenceNumber read_csn,
                           const State& expected, bool scan) {
      const ReadOptions ro = GetReadOptionsAt(read_csn);
      State actual;
      for (const auto& key : keys) {
        std::string value;
        const Status status = reader->Get(ro, delta_cf_, key, &value);
        if (!status.IsNotFound()) {
          ASSERT_OK(status);
          actual.emplace(key, value);
        }
      }
      ASSERT_EQ(actual, expected);
      observations[enabled].push_back(actual);
      if (scan) {
        std::unique_ptr<Iterator> iter(reader->GetIterator(ro, delta_cf_));
        State forward;
        for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
          ASSERT_TRUE(forward.emplace(iter->key().ToString(),
                                      iter->value().ToString()).second);
        }
        ASSERT_OK(iter->status());
        ASSERT_EQ(forward, expected);
        State reverse;
        for (iter->SeekToLast(); iter->Valid(); iter->Prev()) {
          ASSERT_TRUE(reverse.emplace(iter->key().ToString(),
                                      iter->value().ToString()).second);
        }
        ASSERT_OK(iter->status());
        // Native reverse scans can stop early after an aborted trailing
        // version. Preserve native equivalence here; the independent model
        // validates point reads and complete forward scans above.
        observations[enabled].push_back(reverse);
      }
    };

    for (int round = 0; round < 48; ++round) {
      SCOPED_TRACE(round);
      const State before = committed;
      const CommitSequenceNumber before_csn = GetCurrentCsn();
      const Xid xid = 1010 + round * 2;
      // Exercise both a buffered batch and the upper-layer-style stream of
      // small unprepared writes without setting any merge/validation CSN.
      std::unique_ptr<Transaction> txn(BeginNamedTxn(xid, round % 2));
      State pending = committed;
      size_t operation = 0;
      std::set<size_t> savepoint_keys;
      auto apply_operations = [&](size_t count) {
        for (size_t i = 0; i < count; ++i, ++operation) {
          size_t key_index = random() % keys.size();
          // Native Gauss savepoint batch rebuilding currently miscounts
          // sub-batches when the buffered segment repeats a key. Keep this
          // differential test within that native limitation; duplicate-key
          // ordering is separately covered without savepoints above.
          if (round % 3 == 0) {
            while (!savepoint_keys.insert(key_index).second) {
              key_index = random() % keys.size();
            }
          }
          const std::string& key = keys[key_index];
          if (random() % 3 == 0) {
            ASSERT_OK(txn->Delete(delta_cf_, key));
            pending.erase(key);
          } else {
            const std::string value = "round:" + std::to_string(round) +
                                      ":op:" + std::to_string(operation);
            ASSERT_OK(txn->Put(delta_cf_, key, value));
            pending[key] = value;
          }
        }
      };
      ASSERT_NO_FATAL_FAILURE(apply_operations(4));
      if (round % 3 == 0) {
        txn->SetSavePoint();
        const State saved = pending;
        ASSERT_NO_FATAL_FAILURE(apply_operations(3));
        if (round % 2 == 0) {
          ASSERT_OK(txn->FlushWriteBufferToDB());
        }
        ASSERT_OK(txn->RollbackToSavePoint());
        pending = saved;
      }
      ASSERT_NO_FATAL_FAILURE(apply_operations(4));
      ASSERT_NO_FATAL_FAILURE(
          check_state(txn.get(), GetCurrentCsn(), pending, false));
      if (round % 4 == 0) {
        ASSERT_OK(txn->Prepare());
      } else if (round % 4 == 2) {
        ASSERT_OK(txn->FlushWriteBufferToDB());
      }
      std::unique_ptr<Transaction> reader(BeginNamedTxn(xid + 1, 0));
      ASSERT_NO_FATAL_FAILURE(
          check_state(reader.get(), before_csn, before, false));
      if (round % 5 == 0) {
        ASSERT_OK(txn->Rollback());
      } else {
        CommitSequenceNumber commit_csn;
        ASSERT_OK(TxnCommit(txn.get(), &commit_csn));
        committed = pending;
      }
      txn.reset();
      // The prior CSN must still see the old rows after commit or rollback.
      ASSERT_NO_FATAL_FAILURE(
          check_state(reader.get(), before_csn, before, false));
      ASSERT_NO_FATAL_FAILURE(
          check_state(reader.get(), GetCurrentCsn(), committed, true));
      reader.reset();
      observed_compressed_deletes +=
          GetDeltaColumnFamilyData()->mem()->GetGDCTDeleteCount();
      if (round % 8 == 7) {
        FlushDeltaCF();
      }
    }
    if (enabled == 1) {
      ASSERT_GT(observed_compressed_deletes, 0U);
    } else {
      ASSERT_EQ(observed_compressed_deletes, 0U);
    }

    {
      std::unique_ptr<AllVersionsIterator> scan(
          db->GetAllVersionsForDelta(GetReadOptions(), delta_cf_));
      for (scan->SeekToFirst(); scan->Valid(); scan->Next()) {
        const VersionEntry entry = scan->Entry();
        histories[enabled].push_back(
            entry.key.ToString() + "|" + entry.value.ToString() + "|" +
            std::to_string(static_cast<int>(entry.xmin_type)) + ":" +
            std::to_string(entry.xmin) + "|" +
            std::to_string(static_cast<int>(entry.xmax_type)) + ":" +
            std::to_string(entry.xmax));
      }
      ASSERT_OK(scan->status());
    }
    CheckpointColumnFamilies();
    ReopenWithDeltaColumnFamilyNoDelete(true);
    std::unique_ptr<Transaction> reader(BeginNamedTxn(1200, 0));
    ASSERT_NO_FATAL_FAILURE(
        check_state(reader.get(), GetCurrentCsn(), committed, true));
  }
  EXPECT_EQ(observations[0], observations[1]);
  EXPECT_EQ(histories[0], histories[1]);
  EXPECT_EQ(observations[0], observations[2]);
  EXPECT_EQ(histories[0], histories[2]);
}

TEST_F(GDCTTxnTest, AllVersionsHonorsUpperCUWithTablePrefixAndLogicalDeletes) {
  options.disable_auto_compactions = true;
  ReopenWithDeltaColumnFamily();
  std::vector<std::string> keys;
  std::unique_ptr<Transaction> seed(BeginNamedTxn(1500, 0));
  for (uint64_t cuid : {uint64_t(9001), uint64_t(9002)}) {
    for (uint32_t row = 0; row < 8; ++row) {
      keys.push_back(MakeDeltaKey(1, 1, cuid, row, 1));
      ASSERT_OK(seed->Put(delta_cf_, keys.back(), "row"));
    }
  }
  ASSERT_OK(TxnCommit(seed.get(), nullptr));
  seed.reset();
  std::unique_ptr<Transaction> merge(BeginNamedTxn(1501, 0));
  for (const auto& key : keys) {
    ASSERT_OK(merge->Delete(delta_cf_, key));
  }
  CommitSequenceNumber delete_csn;
  ASSERT_OK(TxnCommit(merge.get(), &delete_csn));
  merge.reset();
  ASSERT_EQ(GetDeltaColumnFamilyData()->mem()->GetGDCTDeleteCount(), 16U);

  const std::string lower = MakeDeltaCuidPrefix(1, 1, 0).substr(0, 8);
  const std::string upper = MakeDeltaCuidPrefix(1, 1, 9002);
  const Slice lower_slice(lower), upper_slice(upper);
  ReadOptions read_options = GetReadOptions();
  read_options.iterate_lower_bound = &lower_slice;
  read_options.iterate_upper_bound = &upper_slice;
  const auto check_scan = [&]() {
    std::unique_ptr<AllVersionsIterator> iterator(
        db->GetAllVersionsForDelta(read_options, delta_cf_));
    ASSERT_NE(iterator, nullptr);
    size_t count = 0;
    for (iterator->SeekToFirst(); iterator->Valid(); iterator->Next()) {
      const VersionEntry entry = iterator->Entry();
      ASSERT_LT(entry.key.compare(upper_slice), 0);
      ASSERT_LT(count, 8U);
      EXPECT_EQ(entry.key.ToString(), keys[count]);
      EXPECT_EQ(entry.xmax_type, SequenceType::CSN);
      EXPECT_EQ(entry.xmax, delete_csn);
      ++count;
    }
    ASSERT_OK(iterator->status());
    ASSERT_EQ(count, 8U);
  };
  ASSERT_NO_FATAL_FAILURE(check_scan());
  FlushDeltaCF();
  ASSERT_EQ(GetDeltaColumnFamilyData()
                ->GetPersistentGDCTDeletes()->NumEntries(), 16U);
  ASSERT_NO_FATAL_FAILURE(check_scan());
}

TEST_F(GDCTTxnTest, LegacyRangeBarriersAreRejected) {
  VersionEdit edit;
  edit.AddGDCTBarrier(123, 10, 20, 30);
  EXPECT_TRUE(GetDeltaColumnFamilyData()
                  ->ApplyGDCTManifestRecords(edit)
                  .IsNotSupported());
  for (const auto* magic : {"GDCTBARR1", "GDCTBARR2"}) {
    const auto status =
        GetHotspotManager()->ApplyBarrierLogData(GetDBImpl(), magic, 0);
    EXPECT_TRUE(status.IsNotSupported()) << status.ToString();
  }
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
