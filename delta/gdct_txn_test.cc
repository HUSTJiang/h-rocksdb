//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include <functional>
#include <future>
#include <map>
#include <string>
#include <thread>
#include <vector>

#include "delta/hotspot_manager.h"
#include "db/delta_l0.h"
#include "port/port.h"
#include "rocksdb/env.h"
#include "rocksdb/gaussdb/xlog_applyer.h"
#include "rocksdb/utilities/transaction_db.h"
#include "test_util/sync_point.h"
#include "utilities/transactions/gaussdb/gaussdb_txn.h"
#include "utilities/transactions/gaussdb/gaussdb_txn_db.h"
#include "utilities/transactions/transaction_test.h"

namespace ROCKSDB_NAMESPACE {

namespace {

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

GDCTKey MakeGDCTKey(uint64_t dbid, uint64_t tableid, uint64_t cuid) {
  GDCTKey key;
  key.dbid = dbid;
  key.tableid = tableid;
  key.cuid = cuid;
  return key;
}

constexpr size_t kGDCTTestWalMagicSize = 8;
constexpr size_t kGDCTTestWalRecordSize = 1 + sizeof(uint64_t) * 5 +
                                          sizeof(uint32_t);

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

    using namespace std::placeholders;
    WriteToXlogFunc write_to_xlog_func =
        std::bind(&MockXlog::WriteToXlog, &xlog_, _1, _2, _3, _4, _5, _6);
    options.write_to_xlog_func = write_to_xlog_func;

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
  void ReopenWithDeltaColumnFamily() {
    for (auto* handle : handles_) {
      delete handle;
    }
    handles_.clear();

    delete db;
    db = nullptr;
    EXPECT_OK(DestroyDB(dbname, options));
    CleanupHotspotDataDir();

    Options bootstrap_options = options;
    bootstrap_options.create_missing_column_families = true;
    ASSERT_OK(TransactionDB::Open(bootstrap_options, txn_db_options, dbname,
                                  &db));

    ColumnFamilyHandle* created_delta_cf = nullptr;
    ASSERT_OK(db->CreateColumnFamily(ColumnFamilyOptions(options), "delta",
                                     &created_delta_cf));
    delete created_delta_cf;

    delete db;
    db = nullptr;
    env->AssertNoOpenFile();
    env->DropUnsyncedFileData();
    env->ResetState();

    std::vector<ColumnFamilyDescriptor> cfs;
    cfs.emplace_back(kDefaultColumnFamilyName, ColumnFamilyOptions(options));
    cfs.emplace_back("delta", ColumnFamilyOptions(options));

    ASSERT_OK(TransactionDB::Open(options, txn_db_options, dbname, cfs,
                                  &handles_, &db));
    ASSERT_EQ(handles_.size(), 2U);
    delta_cf_ = handles_[1];
  }

  void ReopenWithDeltaColumnFamilyNoDelete() {
    CloseDBNoDelete();
    OpenDeltaColumnFamilyNoDelete();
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

  void OpenDeltaColumnFamilyNoDelete() {
    std::vector<ColumnFamilyDescriptor> cfs;
    cfs.emplace_back(kDefaultColumnFamilyName, ColumnFamilyOptions(options));
    cfs.emplace_back("delta", ColumnFamilyOptions(options));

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
    reopen_txn_db_options.transaction_sync_timeout =
        txn_db_options.transaction_sync_timeout;
    reopen_txn_db_options.transaction_sync_timeout_callback =
        txn_db_options.transaction_sync_timeout_callback;
    reopen_txn_db_options.interrupt_callback = txn_db_options.interrupt_callback;

    ASSERT_OK(TransactionDB::Open(options, reopen_txn_db_options, dbname, cfs,
                                  &handles_, &db));
    ASSERT_EQ(handles_.size(), 2U);
    delta_cf_ = handles_[1];
  }

  std::string GDCTLogPath() const {
    return dbname + "/hotspot_data/hot_shared_/gdct.log";
  }

  Status ReadGDCTLog(std::string* contents) {
    return ReadFileToString(options.env, GDCTLogPath(), contents);
  }

  Status WriteGDCTLog(const std::string& contents) {
    options.env->DeleteFile(GDCTLogPath()).PermitUncheckedError();
    return WriteStringToFile(options.env, Slice(contents), GDCTLogPath(),
                             /*should_sync=*/true);
  }

  void CleanupHotspotDataDir() {
    const std::string hotspot_dir = dbname + "/hotspot_data";
    const std::string shared_dir = hotspot_dir + "/hot_shared_";
    options.env->DeleteFile(shared_dir + "/gdct.log").PermitUncheckedError();
    options.env->DeleteDir(shared_dir).PermitUncheckedError();
    options.env->DeleteDir(hotspot_dir).PermitUncheckedError();
  }

  CommitSequenceNumber GetCurrentCsn() const { return csn_.load(); }

  CommitSequenceNumber GetNextCsn() { return csn_.fetch_add(1); }

  Status TxnSetSnapshot(Transaction* txn) {
    return txn->SetCsnForValidation(GetCurrentCsn());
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

  Transaction* BeginNamedTxn(Xid xid) {
    Transaction* txn =
        db->BeginTransaction(WriteOptions(), TransactionOptions());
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
    const Status s =
        reader->Get(GetReadOptionsAt(snapshot_csn), delta_cf_, key,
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
    Status s = reader->Get(GetReadOptionsAt(snapshot_csn), delta_cf_, key,
                           &value);
    ASSERT_TRUE(s.IsNotFound()) << s.ToString();
    delete reader;
  }

  void ExpectTxnReadValueAt(Transaction* txn,
                            CommitSequenceNumber snapshot_csn,
                            const std::string& key,
                            const std::string& expected_value) {
    ASSERT_NE(txn, nullptr);

    std::string actual_value;
    const Status s =
        txn->Get(GetReadOptionsAt(snapshot_csn), delta_cf_, key,
                 &actual_value);

    ASSERT_OK(s) << s.ToString();
    ASSERT_EQ(actual_value, expected_value);
  }

  void ExpectTxnNotFoundAt(Transaction* txn,
                           CommitSequenceNumber snapshot_csn,
                           const std::string& key) {
    ASSERT_NE(txn, nullptr);

    std::string value;
    const Status s = txn->Get(GetReadOptionsAt(snapshot_csn), delta_cf_, key,
                              &value);
    ASSERT_TRUE(s.IsNotFound()) << s.ToString();
  }

  CommitSequenceNumber CommitTxnAndRefreshOldestXid(Transaction* txn, Xid xid) {
    CommitSequenceNumber commit_csn = kInvalidCsn;
    EXPECT_OK(TxnCommit(txn, &commit_csn));
    oldest_xid_getter_.RefreshOldestXid(xid + 1);
    return commit_csn;
  }

  CommitSequenceNumber CommitBaselineValue(const std::string& key,
                                           const std::string& value,
                                           Xid xid) {
    Transaction* txn = BeginNamedTxn(xid);
    EXPECT_NE(txn, nullptr);
    EXPECT_OK(txn->Put(delta_cf_, key, value));
    CommitSequenceNumber commit_csn = kInvalidCsn;
    EXPECT_OK(TxnCommit(txn, &commit_csn));
    delete txn;
    oldest_xid_getter_.RefreshOldestXid(xid + 1);
    return commit_csn;
  }

  void FlushDeltaCF() {
    ASSERT_OK(db->Flush(FlushOptions(), delta_cf_));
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

  std::map<SequenceNumber, CommitSequenceNumber> ReadAllVersions(
      const std::string& key, bool ignore_range_deletions = false) {
    Transaction* reader =
        db->BeginTransaction(WriteOptions(), TransactionOptions());
    EXPECT_NE(reader, nullptr);

    std::map<SequenceNumber, CommitSequenceNumber> versions;
    if (reader != nullptr) {
      ReadOptions read_options;
      read_options.ignore_range_deletions = ignore_range_deletions;
      auto* gaussdb_txn = static_cast_with_check<GaussdbTxn>(reader);
      EXPECT_OK(gaussdb_txn->GetAllVersions(read_options, delta_cf_, key,
                                            &versions));
      delete reader;
    }
    return versions;
  }

  MockOldestXidGetter oldest_xid_getter_;
  MockXlog xlog_;
  std::atomic<CommitSequenceNumber> csn_;
  std::vector<ColumnFamilyHandle*> handles_;
  ColumnFamilyHandle* delta_cf_ = nullptr;
};

TEST(GlobalDeleteCountTableTest, StateMachineUsesStrictReadVisibility) {
  GlobalDeleteCountTable table(/*num_shards=*/4);
  const GDCTKey key = MakeGDCTKey(1, 2, 3);

  EXPECT_FALSE(table.ShouldHideForRead(key, /*put_seq=*/10,
                                       /*reader_snap_csn=*/100));
  EXPECT_FALSE(table.IsTracked(key));

  table.ApplyFlushChange(key, /*output_file=*/101);
  EXPECT_TRUE(table.IsTracked(key));
  EXPECT_EQ(table.GetRefCount(key), 1);
  EXPECT_FALSE(table.ShouldHideForRead(key, /*put_seq=*/10,
                                       /*reader_snap_csn=*/100));

  table.SetPendingRecord(key, /*scan_seq_barrier=*/10);
  EXPECT_TRUE(table.IsTracked(key));
  EXPECT_TRUE(table.GetAllDeleteRecords().empty());
  EXPECT_FALSE(table.ShouldHideForRead(key, /*put_seq=*/10,
                                       /*reader_snap_csn=*/100));

  ASSERT_TRUE(table.PublishCommittedRecord(key, /*scan_seq_barrier=*/10,
                                           /*commit_csn=*/20));
  const auto records = table.GetAllDeleteRecords();
  ASSERT_EQ(records.size(), 1U);
  EXPECT_EQ(records[0].key.cuid, key.cuid);
  EXPECT_EQ(records[0].scan_seq_barrier, 10U);
  EXPECT_EQ(records[0].commit_csn, 20U);

  EXPECT_FALSE(table.ShouldHideForRead(key, /*put_seq=*/10,
                                       /*reader_snap_csn=*/20));
  EXPECT_TRUE(table.ShouldHideForRead(key, /*put_seq=*/10,
                                      /*reader_snap_csn=*/21));
  EXPECT_FALSE(table.ShouldHideForRead(key, /*put_seq=*/11,
                                       /*reader_snap_csn=*/21));
}

TEST(GlobalDeleteCountTableTest, CompactionUsesStrictReaderWatermark) {
  GlobalDeleteCountTable table(/*num_shards=*/4);
  const GDCTKey key = MakeGDCTKey(10, 20, 30);

  table.SetPendingRecord(key, /*scan_seq_barrier=*/50);
  EXPECT_FALSE(table.ShouldDropDuringCompaction(
      key, /*put_seq=*/50, /*oldest_active_reader_snap_csn=*/UINT64_MAX));

  ASSERT_TRUE(table.PublishCommittedRecord(key, /*scan_seq_barrier=*/50,
                                           /*commit_csn=*/100));
  EXPECT_FALSE(table.ShouldDropDuringCompaction(
      key, /*put_seq=*/50, /*oldest_active_reader_snap_csn=*/100));
  EXPECT_TRUE(table.ShouldDropDuringCompaction(
      key, /*put_seq=*/50, /*oldest_active_reader_snap_csn=*/101));
  EXPECT_FALSE(table.ShouldDropDuringCompaction(
      key, /*put_seq=*/51, /*oldest_active_reader_snap_csn=*/101));
}

TEST(GlobalDeleteCountTableTest, FileRefsAreDeduplicatedAndConservative) {
  GlobalDeleteCountTable table(/*num_shards=*/4);
  const GDCTKey key = MakeGDCTKey(7, 8, 9);

  table.ApplyFlushChange(key, /*output_file=*/1);
  table.ApplyFlushChange(key, /*output_file=*/1);
  table.ApplyFlushChange(key, /*output_file=*/2);
  EXPECT_TRUE(table.IsTracked(key));
  EXPECT_EQ(table.GetRefCount(key), 2);

  table.UntrackFiles(key, {1});
  EXPECT_TRUE(table.IsTracked(key));
  EXPECT_EQ(table.GetRefCount(key), 1);

  table.UntrackFiles(key, {2});
  EXPECT_FALSE(table.IsTracked(key));
  EXPECT_EQ(table.GetRefCount(key), 0);
}

TEST(GlobalDeleteCountTableTest, RollbackClearsPendingButKeepsFileRefs) {
  GlobalDeleteCountTable table(/*num_shards=*/4);
  const GDCTKey key = MakeGDCTKey(4, 5, 6);

  table.ApplyFlushChange(key, /*output_file=*/44);
  table.SetPendingRecord(key, /*scan_seq_barrier=*/12);
  table.ClearPendingRecord(key);

  EXPECT_TRUE(table.IsTracked(key));
  EXPECT_EQ(table.GetRefCount(key), 1);
  EXPECT_TRUE(table.GetAllDeleteRecords().empty());
  EXPECT_FALSE(table.ShouldHideForRead(key, /*put_seq=*/12,
                                       /*reader_snap_csn=*/100));

  table.UntrackFiles(key, {44});
  EXPECT_FALSE(table.IsTracked(key));
}

TEST_F(GDCTTxnTest, PendingBarrierHidesPreMergeVersionForPointRead) {
  const std::string key = MakeDeltaKey(1, 1, 42, 7, 1);
  ASSERT_NE(GetHotspotManager(), nullptr);

  ASSERT_NE(CommitBaselineValue(key, "old-value", /*xid=*/1), kInvalidCsn);

  Transaction* txn = BeginNamedTxn(/*xid=*/2);
  ASSERT_NE(txn, nullptr);

  ASSERT_OK(TxnSetSnapshot(txn));

  const GDCTKey gdct_key = ExtractGDCTKeyOrDie(key);
  const ReadOptions roptions = GetReadOptionsAt(txn->GetValidationCsn());

  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  ASSERT_TRUE(GetHotspotManager()->GetDeleteTable().IsTracked(gdct_key));
  ASSERT_TRUE(GetHotspotManager()
                  ->GetDeleteTable()
                  .GetAllDeleteRecords()
                  .empty());

  std::string value;
  Status s = txn->Get(roptions, delta_cf_, key, &value);
  ASSERT_TRUE(s.IsNotFound()) << s.ToString();

  ASSERT_OK(txn->Rollback());
  delete txn;
}

TEST_F(GDCTTxnTest, PendingBarrierHidesPreMergeVersionForIteratorRead) {
  const std::string key = MakeDeltaKey(1, 1, 43, 8, 1);

  ASSERT_NE(CommitBaselineValue(key, "old-value", /*xid=*/1), kInvalidCsn);

  Transaction* txn = BeginNamedTxn(/*xid=*/2);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(TxnSetSnapshot(txn));

  ReadOptions roptions = GetReadOptionsAt(txn->GetValidationCsn());

  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  Iterator* iter = txn->GetIterator(roptions, delta_cf_);
  ASSERT_NE(iter, nullptr);
  iter->Seek(key);
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
  delete iter;

  ASSERT_OK(txn->Rollback());
  delete txn;
}

TEST_F(GDCTTxnTest, PendingBarrierDoesNotHideValueFromOtherReadersBeforeCommit) {
  const std::string key = MakeDeltaKey(1, 1, 53, 80, 1);

  ASSERT_NE(CommitBaselineValue(key, "old-value", /*xid=*/3), kInvalidCsn);
  const CommitSequenceNumber reader_snapshot_csn = GetCurrentCsn();

  Transaction* txn = BeginNamedTxn(/*xid=*/4);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(TxnSetSnapshot(txn));
  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  ExpectPointReadValueAt(reader_snapshot_csn, key, "old-value");
  ExpectReadValueAt(reader_snapshot_csn, key, "old-value");

  ASSERT_OK(txn->Rollback());
  delete txn;
}

TEST_F(GDCTTxnTest, RollbackClearsPendingBarrierAndKeepsCommittedValueVisible) {
  const std::string key = MakeDeltaKey(1, 1, 44, 9, 1);
  constexpr Xid kBaselineXid = 5;
  constexpr Xid kRollbackXid = 6;

  const CommitSequenceNumber baseline_csn =
      CommitBaselineValue(key, "old-value", kBaselineXid);
  ASSERT_NE(baseline_csn, kInvalidCsn);
  const CommitSequenceNumber post_baseline_snapshot_csn = GetCurrentCsn();

  Transaction* txn = BeginNamedTxn(kRollbackXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(TxnSetSnapshot(txn));

  const GDCTKey gdct_key = ExtractGDCTKeyOrDie(key);

  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ASSERT_TRUE(GetHotspotManager()->GetDeleteTable().IsTracked(gdct_key));

  ASSERT_OK(txn->Rollback());
  delete txn;
  oldest_xid_getter_.RefreshOldestXid(kRollbackXid + 1);

  ASSERT_FALSE(GetHotspotManager()->GetDeleteTable().IsTracked(gdct_key));
  ASSERT_TRUE(GetHotspotManager()
                  ->GetDeleteTable()
                  .GetAllDeleteRecords()
                  .empty());
  auto versions = ReadAllVersions(key);
  ASSERT_EQ(versions.size(), 1U);
  EXPECT_EQ(versions.begin()->second, baseline_csn);
  ExpectReadValueAt(post_baseline_snapshot_csn, key, "old-value");
}

TEST_F(GDCTTxnTest, CommitPublishesBarrierVisibleOnlyToNewerSnapshots) {
  const std::string key = MakeDeltaKey(1, 1, 45, 10, 1);
  constexpr Xid kBaselineXid = 7;
  constexpr Xid kMergeXid = 8;

  const CommitSequenceNumber baseline_csn =
      CommitBaselineValue(key, "old-value", kBaselineXid);
  ASSERT_NE(baseline_csn, kInvalidCsn);
  const CommitSequenceNumber pre_merge_snapshot_csn = GetCurrentCsn();

  Transaction* txn = BeginNamedTxn(kMergeXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(TxnSetSnapshot(txn));

  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  const GDCTKey gdct_key = ExtractGDCTKeyOrDie(key);
  CommitSequenceNumber merge_commit_csn = kInvalidCsn;
  ASSERT_OK(TxnCommit(txn, &merge_commit_csn));
  delete txn;
  oldest_xid_getter_.RefreshOldestXid(kMergeXid + 1);

  ASSERT_NE(merge_commit_csn, kInvalidCsn);
  ASSERT_TRUE(GetHotspotManager()->GetDeleteTable().IsTracked(gdct_key));

  const auto records =
      GetHotspotManager()->GetDeleteTable().GetAllDeleteRecords();
  ASSERT_EQ(records.size(), 1U);
  EXPECT_EQ(records[0].key.dbid, gdct_key.dbid);
  EXPECT_EQ(records[0].key.tableid, gdct_key.tableid);
  EXPECT_EQ(records[0].key.cuid, gdct_key.cuid);
  EXPECT_EQ(records[0].commit_csn, merge_commit_csn);
  EXPECT_GT(records[0].scan_seq_barrier, 0U);

  auto versions = ReadAllVersions(key);
  ASSERT_EQ(versions.size(), 1U);
  EXPECT_EQ(versions.begin()->second, baseline_csn);
  ExpectReadValueAt(merge_commit_csn, key, "old-value");
  ExpectNotFoundAt(GetCurrentCsn(), key);
}

TEST_F(GDCTTxnTest, CommitBarrierAppliesToAllRowsInSameCUIDOnly) {
  const std::string hidden_key_a = MakeDeltaKey(1, 1, 54, 1, 1);
  const std::string hidden_key_b = MakeDeltaKey(1, 1, 54, 2, 1);
  const std::string visible_other_cuid = MakeDeltaKey(1, 1, 55, 1, 1);
  constexpr Xid kRowAXid = 21;
  constexpr Xid kRowBXid = 22;
  constexpr Xid kOtherCuidXid = 23;
  constexpr Xid kMergeXid = 24;

  ASSERT_NE(CommitBaselineValue(hidden_key_a, "row-a-old", kRowAXid),
            kInvalidCsn);
  ASSERT_NE(CommitBaselineValue(hidden_key_b, "row-b-old", kRowBXid),
            kInvalidCsn);
  const CommitSequenceNumber snapshot_before_merge_commit = GetCurrentCsn();
  ASSERT_NE(CommitBaselineValue(visible_other_cuid, "other-cuid-old",
                                kOtherCuidXid),
            kInvalidCsn);

  Transaction* txn = BeginNamedTxn(kMergeXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(TxnSetSnapshot(txn));
  ASSERT_OK(txn->Delete(delta_cf_, hidden_key_a));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  CommitSequenceNumber merge_commit_csn = kInvalidCsn;
  ASSERT_OK(TxnCommit(txn, &merge_commit_csn));
  delete txn;
  oldest_xid_getter_.RefreshOldestXid(kMergeXid + 1);

  ExpectReadValueAt(snapshot_before_merge_commit, hidden_key_a, "row-a-old");
  ExpectReadValueAt(snapshot_before_merge_commit, hidden_key_b, "row-b-old");
  ExpectReadValueAt(GetCurrentCsn(), visible_other_cuid, "other-cuid-old");

  ExpectReadValueAt(merge_commit_csn, hidden_key_a, "row-a-old");
  ExpectReadValueAt(merge_commit_csn, hidden_key_b, "row-b-old");
  ExpectReadValueAt(GetCurrentCsn(), visible_other_cuid, "other-cuid-old");
  ExpectNotFoundAt(GetCurrentCsn(), hidden_key_a);
  ExpectNotFoundAt(GetCurrentCsn(), hidden_key_b);
}

TEST_F(GDCTTxnTest, PostBarrierUpdateSurvivesWhileOlderVersionIsHidden) {
  const std::string key = MakeDeltaKey(1, 1, 46, 11, 1);
  constexpr Xid kBaselineXid = 9;
  constexpr Xid kMergeXid = 10;

  const CommitSequenceNumber baseline_csn =
      CommitBaselineValue(key, "old-value", kBaselineXid);
  ASSERT_NE(baseline_csn, kInvalidCsn);
  const CommitSequenceNumber pre_merge_snapshot_csn = GetCurrentCsn();

  Transaction* txn = BeginNamedTxn(kMergeXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(TxnSetSnapshot(txn));

  ReadOptions roptions = GetReadOptionsAt(txn->GetValidationCsn());

  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ASSERT_OK(txn->Put(delta_cf_, key, "new-value"));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  std::string value;
  ASSERT_OK(txn->Get(roptions, delta_cf_, key, &value));
  ASSERT_EQ(value, "new-value");

  Iterator* iter = txn->GetIterator(roptions, delta_cf_);
  ASSERT_NE(iter, nullptr);
  iter->Seek(key);
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key().ToString(), key);
  ASSERT_EQ(iter->value().ToString(), "new-value");
  ASSERT_OK(iter->status());
  delete iter;

  CommitSequenceNumber merge_commit_csn = kInvalidCsn;
  ASSERT_OK(TxnCommit(txn, &merge_commit_csn));
  delete txn;
  oldest_xid_getter_.RefreshOldestXid(kMergeXid + 1);

  auto versions = ReadAllVersions(key);
  ASSERT_EQ(versions.size(), 2U);
  ExpectReadValueAt(merge_commit_csn, key, "old-value");
  ExpectReadValueAt(GetCurrentCsn(), key, "new-value");
}

TEST_F(GDCTTxnTest, SameTxnInsertMergeDeleteCommitLeavesNoVisibleRows) {
  const std::string key_a = MakeDeltaKey(1, 1, 57, 1, 1);
  const std::string key_b = MakeDeltaKey(1, 1, 57, 2, 1);
  constexpr Xid kTxnXid = 28;

  Transaction* txn = BeginNamedTxn(kTxnXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(txn->Put(delta_cf_, key_a, "row-a-v1"));
  ASSERT_OK(txn->Put(delta_cf_, key_b, "row-b-v1"));
  ASSERT_OK(TxnSetSnapshot(txn));

  const CommitSequenceNumber self_snapshot_csn = txn->GetValidationCsn();

  ASSERT_OK(txn->Delete(delta_cf_, key_a));
  ASSERT_OK(txn->Delete(delta_cf_, key_b));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  ExpectTxnNotFoundAt(txn, self_snapshot_csn, key_a);
  ExpectTxnNotFoundAt(txn, self_snapshot_csn, key_b);
  ExpectNotFoundAt(GetCurrentCsn(), key_a);
  ExpectNotFoundAt(GetCurrentCsn(), key_b);

  const CommitSequenceNumber commit_csn =
      CommitTxnAndRefreshOldestXid(txn, kTxnXid);
  delete txn;

  ASSERT_NE(commit_csn, kInvalidCsn);
  ExpectNotFoundAt(GetCurrentCsn(), key_a);
  ExpectNotFoundAt(GetCurrentCsn(), key_b);
  ASSERT_EQ(GetHotspotManager()->GetDeleteTable().GetAllDeleteRecords().size(),
            1U);
}

TEST_F(GDCTTxnTest, SameTxnInsertMergeUpdateCommitKeepsNewestValueVisible) {
  const std::string key = MakeDeltaKey(1, 1, 58, 1, 1);
  constexpr Xid kTxnXid = 29;

  Transaction* txn = BeginNamedTxn(kTxnXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(txn->Put(delta_cf_, key, "row-v1"));
  ASSERT_OK(TxnSetSnapshot(txn));

  const CommitSequenceNumber self_snapshot_csn = txn->GetValidationCsn();

  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ASSERT_OK(txn->Put(delta_cf_, key, "row-v2"));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  ExpectTxnReadValueAt(txn, self_snapshot_csn, key, "row-v2");
  ExpectNotFoundAt(GetCurrentCsn(), key);

  const CommitSequenceNumber commit_csn =
      CommitTxnAndRefreshOldestXid(txn, kTxnXid);
  delete txn;

  ASSERT_NE(commit_csn, kInvalidCsn);
  auto versions = ReadAllVersions(key);
  ASSERT_EQ(versions.size(), 2U);
  ExpectPointReadValueAt(GetCurrentCsn(), key, "row-v2");
  ExpectReadValueAt(GetCurrentCsn(), key, "row-v2");
}

TEST_F(GDCTTxnTest, SameTxnCommittedVersionsShareOneCommitCsn) {
  const std::string key = MakeDeltaKey(1, 1, 59, 1, 1);
  constexpr Xid kTxnXid = 30;

  Transaction* txn = BeginNamedTxn(kTxnXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(txn->Put(delta_cf_, key, "row-v1"));
  ASSERT_OK(TxnSetSnapshot(txn));
  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ASSERT_OK(txn->Put(delta_cf_, key, "row-v2"));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  const CommitSequenceNumber commit_csn =
      CommitTxnAndRefreshOldestXid(txn, kTxnXid);
  delete txn;

  ASSERT_NE(commit_csn, kInvalidCsn);
  const auto versions = ReadAllVersions(key);
  ASSERT_EQ(versions.size(), 2U);
  for (const auto& version : versions) {
    EXPECT_EQ(version.second, commit_csn);
  }
}

TEST_F(GDCTTxnTest, OlderSnapshotsCannotSeeCommittedSingleTxnLifecycle) {
  const std::string bump_key = MakeDeltaKey(1, 1, 60, 9000, 1);
  const std::string key = MakeDeltaKey(1, 1, 60, 1, 1);
  constexpr Xid kBumpXid = 31;
  constexpr Xid kTxnXid = 32;

  ASSERT_NE(CommitBaselineValue(bump_key, "bump-value", kBumpXid),
            kInvalidCsn);
  const CommitSequenceNumber older_snapshot_csn = GetCurrentCsn() - 1;

  Transaction* txn = BeginNamedTxn(kTxnXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(txn->Put(delta_cf_, key, "row-v1"));
  ASSERT_OK(TxnSetSnapshot(txn));
  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ASSERT_OK(txn->Put(delta_cf_, key, "row-v2"));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  const CommitSequenceNumber commit_csn =
      CommitTxnAndRefreshOldestXid(txn, kTxnXid);
  delete txn;

  ASSERT_NE(commit_csn, kInvalidCsn);
  ExpectNotFoundAt(older_snapshot_csn, key);
  ExpectReadValueAt(GetCurrentCsn(), key, "row-v2");
}

TEST_F(GDCTTxnTest, SameTxnMultipleMergeRoundsKeepLatestVersion) {
  const std::string key = MakeDeltaKey(1, 1, 61, 1, 1);
  constexpr Xid kTxnXid = 33;

  Transaction* txn = BeginNamedTxn(kTxnXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(txn->Put(delta_cf_, key, "row-v1"));

  ASSERT_OK(TxnSetSnapshot(txn));
  const CommitSequenceNumber first_snapshot_csn = txn->GetValidationCsn();
  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ASSERT_OK(txn->Put(delta_cf_, key, "row-v2"));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ExpectTxnReadValueAt(txn, first_snapshot_csn, key, "row-v2");

  ASSERT_OK(TxnSetSnapshot(txn));
  const CommitSequenceNumber second_snapshot_csn = txn->GetValidationCsn();
  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ASSERT_OK(txn->Put(delta_cf_, key, "row-v3"));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ExpectTxnReadValueAt(txn, second_snapshot_csn, key, "row-v3");

  const CommitSequenceNumber commit_csn =
      CommitTxnAndRefreshOldestXid(txn, kTxnXid);
  delete txn;

  ASSERT_NE(commit_csn, kInvalidCsn);
  const auto versions = ReadAllVersions(key);
  ASSERT_EQ(versions.size(), 3U);
  for (const auto& version : versions) {
    EXPECT_EQ(version.second, commit_csn);
  }
  ExpectReadValueAt(GetCurrentCsn(), key, "row-v3");
}

TEST_F(GDCTTxnTest, SameTxnMultipleMergeRoundsCanEndInDeletion) {
  const std::string key = MakeDeltaKey(1, 1, 62, 1, 1);
  constexpr Xid kTxnXid = 34;

  Transaction* txn = BeginNamedTxn(kTxnXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(txn->Put(delta_cf_, key, "row-v1"));

  ASSERT_OK(TxnSetSnapshot(txn));
  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ASSERT_OK(txn->Put(delta_cf_, key, "row-v2"));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  ASSERT_OK(TxnSetSnapshot(txn));
  const CommitSequenceNumber second_snapshot_csn = txn->GetValidationCsn();
  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ExpectTxnNotFoundAt(txn, second_snapshot_csn, key);

  const CommitSequenceNumber commit_csn =
      CommitTxnAndRefreshOldestXid(txn, kTxnXid);
  delete txn;

  ASSERT_NE(commit_csn, kInvalidCsn);
  ExpectNotFoundAt(GetCurrentCsn(), key);
}

TEST_F(GDCTTxnTest, SameTxnLatestPostBarrierUpdateWins) {
  const std::string key = MakeDeltaKey(1, 1, 63, 1, 1);
  constexpr Xid kTxnXid = 35;

  Transaction* txn = BeginNamedTxn(kTxnXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(txn->Put(delta_cf_, key, "row-v1"));
  ASSERT_OK(TxnSetSnapshot(txn));

  const CommitSequenceNumber self_snapshot_csn = txn->GetValidationCsn();

  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ASSERT_OK(txn->Put(delta_cf_, key, "row-v2"));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ASSERT_OK(txn->Put(delta_cf_, key, "row-v3"));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ASSERT_OK(txn->Put(delta_cf_, key, "row-v4"));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  ExpectTxnReadValueAt(txn, self_snapshot_csn, key, "row-v4");

  const CommitSequenceNumber commit_csn =
      CommitTxnAndRefreshOldestXid(txn, kTxnXid);
  delete txn;

  ASSERT_NE(commit_csn, kInvalidCsn);
  const auto versions = ReadAllVersions(key);
  ASSERT_EQ(versions.size(), 4U);
  ExpectReadValueAt(GetCurrentCsn(), key, "row-v4");
}

TEST_F(GDCTTxnTest, SameTxnIteratorShowsOnlyPostBarrierSurvivors) {
  const std::string key_a = MakeDeltaKey(1, 1, 64, 1, 1);
  const std::string key_b = MakeDeltaKey(1, 1, 64, 2, 1);
  const std::string key_c = MakeDeltaKey(1, 1, 64, 3, 1);
  constexpr Xid kTxnXid = 36;

  Transaction* txn = BeginNamedTxn(kTxnXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(txn->Put(delta_cf_, key_a, "row-a-v1"));
  ASSERT_OK(txn->Put(delta_cf_, key_b, "row-b-v1"));
  ASSERT_OK(TxnSetSnapshot(txn));

  const CommitSequenceNumber self_snapshot_csn = txn->GetValidationCsn();

  ASSERT_OK(txn->Delete(delta_cf_, key_a));
  ASSERT_OK(txn->Delete(delta_cf_, key_b));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ASSERT_OK(txn->Put(delta_cf_, key_b, "row-b-v2"));
  ASSERT_OK(txn->Put(delta_cf_, key_c, "row-c-v1"));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  Iterator* iter = txn->GetIterator(GetReadOptionsAt(self_snapshot_csn),
                                    delta_cf_);
  ASSERT_NE(iter, nullptr);
  iter->Seek(key_a);
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key().ToString(), key_b);
  ASSERT_EQ(iter->value().ToString(), "row-b-v2");
  iter->Next();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key().ToString(), key_c);
  ASSERT_EQ(iter->value().ToString(), "row-c-v1");
  iter->Next();
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
  delete iter;

  const CommitSequenceNumber commit_csn =
      CommitTxnAndRefreshOldestXid(txn, kTxnXid);
  delete txn;

  ASSERT_NE(commit_csn, kInvalidCsn);
  ExpectNotFoundAt(GetCurrentCsn(), key_a);
  ExpectReadValueAt(GetCurrentCsn(), key_b, "row-b-v2");
  ExpectReadValueAt(GetCurrentCsn(), key_c, "row-c-v1");
}

TEST_F(GDCTTxnTest, RollbackAfterFullSingleTxnLifecycleLeavesNothingVisible) {
  const std::string key_a = MakeDeltaKey(1, 1, 65, 1, 1);
  const std::string key_b = MakeDeltaKey(1, 1, 65, 2, 1);
  constexpr Xid kTxnXid = 37;

  Transaction* txn = BeginNamedTxn(kTxnXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(txn->Put(delta_cf_, key_a, "row-a-v1"));
  ASSERT_OK(txn->Put(delta_cf_, key_b, "row-b-v1"));
  ASSERT_OK(TxnSetSnapshot(txn));

  const CommitSequenceNumber self_snapshot_csn = txn->GetValidationCsn();

  ASSERT_OK(txn->Delete(delta_cf_, key_a));
  ASSERT_OK(txn->Delete(delta_cf_, key_b));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ASSERT_OK(txn->Put(delta_cf_, key_b, "row-b-v2"));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ExpectTxnReadValueAt(txn, self_snapshot_csn, key_b, "row-b-v2");

  const GDCTKey gdct_key = ExtractGDCTKeyOrDie(key_a);

  ASSERT_OK(txn->Rollback());
  delete txn;
  oldest_xid_getter_.RefreshOldestXid(kTxnXid + 1);

  ExpectNotFoundAt(GetCurrentCsn(), key_a);
  ExpectNotFoundAt(GetCurrentCsn(), key_b);
  EXPECT_FALSE(GetHotspotManager()->GetDeleteTable().IsTracked(gdct_key));
  EXPECT_TRUE(
      GetHotspotManager()->GetDeleteTable().GetAllDeleteRecords().empty());
}

TEST_F(GDCTTxnTest, ConcurrentDifferentCuidTxnsCommitOrderControlsVisibility) {
  const std::string key_a = MakeDeltaKey(1, 1, 66, 1, 1);
  const std::string key_b = MakeDeltaKey(1, 1, 67, 1, 1);
  constexpr Xid kTxnAXid = 38;
  constexpr Xid kTxnBXid = 39;

  Transaction* txn_a = BeginNamedTxn(kTxnAXid);
  Transaction* txn_b = BeginNamedTxn(kTxnBXid);
  ASSERT_NE(txn_a, nullptr);
  ASSERT_NE(txn_b, nullptr);

  ASSERT_OK(txn_a->Put(delta_cf_, key_a, "row-a-v1"));
  ASSERT_OK(TxnSetSnapshot(txn_a));
  ASSERT_OK(txn_a->Delete(delta_cf_, key_a));
  ASSERT_OK(txn_a->FlushWriteBufferToDB());
  ASSERT_OK(txn_a->Put(delta_cf_, key_a, "row-a-v2"));
  ASSERT_OK(txn_a->FlushWriteBufferToDB());

  ASSERT_OK(txn_b->Put(delta_cf_, key_b, "row-b-v1"));
  ASSERT_OK(TxnSetSnapshot(txn_b));
  ASSERT_OK(txn_b->Delete(delta_cf_, key_b));
  ASSERT_OK(txn_b->FlushWriteBufferToDB());
  ASSERT_OK(txn_b->Put(delta_cf_, key_b, "row-b-v2"));
  ASSERT_OK(txn_b->FlushWriteBufferToDB());

  ExpectNotFoundAt(GetCurrentCsn(), key_a);
  ExpectNotFoundAt(GetCurrentCsn(), key_b);
  ExpectTxnReadValueAt(txn_b, txn_b->GetValidationCsn(), key_b, "row-b-v2");

  const CommitSequenceNumber commit_a_csn =
      CommitTxnAndRefreshOldestXid(txn_a, kTxnAXid);
  delete txn_a;
  ASSERT_NE(commit_a_csn, kInvalidCsn);

  const CommitSequenceNumber mid_snapshot_csn = GetCurrentCsn();
  ExpectReadValueAt(mid_snapshot_csn, key_a, "row-a-v2");
  ExpectNotFoundAt(mid_snapshot_csn, key_b);

  const CommitSequenceNumber commit_b_csn =
      CommitTxnAndRefreshOldestXid(txn_b, kTxnBXid);
  delete txn_b;
  ASSERT_NE(commit_b_csn, kInvalidCsn);

  ExpectReadValueAt(GetCurrentCsn(), key_a, "row-a-v2");
  ExpectReadValueAt(GetCurrentCsn(), key_b, "row-b-v2");
}

TEST_F(GDCTTxnTest, CommittedAndPendingDifferentCuidTxnsDoNotInterfere) {
  const std::string key_a = MakeDeltaKey(1, 1, 68, 1, 1);
  const std::string key_b = MakeDeltaKey(1, 1, 69, 1, 1);
  constexpr Xid kTxnAXid = 40;
  constexpr Xid kTxnBXid = 41;

  Transaction* txn_a = BeginNamedTxn(kTxnAXid);
  Transaction* txn_b = BeginNamedTxn(kTxnBXid);
  ASSERT_NE(txn_a, nullptr);
  ASSERT_NE(txn_b, nullptr);

  ASSERT_OK(txn_a->Put(delta_cf_, key_a, "row-a-v1"));
  ASSERT_OK(TxnSetSnapshot(txn_a));
  ASSERT_OK(txn_a->Delete(delta_cf_, key_a));
  ASSERT_OK(txn_a->FlushWriteBufferToDB());
  ASSERT_OK(txn_a->Put(delta_cf_, key_a, "row-a-v2"));
  ASSERT_OK(txn_a->FlushWriteBufferToDB());

  ASSERT_OK(txn_b->Put(delta_cf_, key_b, "row-b-v1"));
  ASSERT_OK(TxnSetSnapshot(txn_b));
  ASSERT_OK(txn_b->Delete(delta_cf_, key_b));
  ASSERT_OK(txn_b->FlushWriteBufferToDB());

  const CommitSequenceNumber commit_a_csn =
      CommitTxnAndRefreshOldestXid(txn_a, kTxnAXid);
  delete txn_a;
  ASSERT_NE(commit_a_csn, kInvalidCsn);

  const auto records =
      GetHotspotManager()->GetDeleteTable().GetAllDeleteRecords();
  ASSERT_EQ(records.size(), 1U);
  EXPECT_EQ(records[0].key.cuid, ExtractGDCTKeyOrDie(key_a).cuid);
  ExpectReadValueAt(GetCurrentCsn(), key_a, "row-a-v2");
  ExpectNotFoundAt(GetCurrentCsn(), key_b);

  ASSERT_OK(txn_b->Rollback());
  delete txn_b;
  oldest_xid_getter_.RefreshOldestXid(kTxnBXid + 1);

  ExpectReadValueAt(GetCurrentCsn(), key_a, "row-a-v2");
  ExpectNotFoundAt(GetCurrentCsn(), key_b);
}

TEST_F(GDCTTxnTest, ReopenRetainsSameTxnVersionsAndBarrierMetadata) {
  const std::string key = MakeDeltaKey(1, 1, 70, 1, 1);
  constexpr Xid kTxnXid = 42;

  Transaction* txn = BeginNamedTxn(kTxnXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(txn->Put(delta_cf_, key, "row-v1"));
  ASSERT_OK(TxnSetSnapshot(txn));
  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ASSERT_OK(txn->Put(delta_cf_, key, "row-v2"));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  const CommitSequenceNumber commit_csn =
      CommitTxnAndRefreshOldestXid(txn, kTxnXid);
  delete txn;
  ASSERT_NE(commit_csn, kInvalidCsn);

  CheckpointColumnFamilies();
  ReopenWithDeltaColumnFamilyNoDelete();

  const auto versions = ReadAllVersions(key);
  ASSERT_EQ(versions.size(), 2U);
  ASSERT_EQ(GetHotspotManager()->GetDeleteTable().GetAllDeleteRecords().size(),
            1U);
}

TEST_F(GDCTTxnTest, ReopenKeepsPostBarrierReadVisibilityWithRecoveredCsn) {
  const std::string key = MakeDeltaKey(1, 1, 71, 1, 1);
  constexpr Xid kTxnXid = 43;

  Transaction* txn = BeginNamedTxn(kTxnXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(txn->Put(delta_cf_, key, "row-v1"));
  ASSERT_OK(TxnSetSnapshot(txn));
  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ASSERT_OK(txn->Put(delta_cf_, key, "row-v2"));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  const CommitSequenceNumber commit_csn =
      CommitTxnAndRefreshOldestXid(txn, kTxnXid);
  ASSERT_NE(commit_csn, kInvalidCsn);
  delete txn;

  CheckpointColumnFamilies();

  ReopenWithDeltaColumnFamilyNoDelete();

  const auto versions = ReadAllVersions(key);
  ASSERT_EQ(versions.size(), 2U);
  for (const auto& version : versions) {
    EXPECT_EQ(version.second, commit_csn);
  }
  ExpectPointReadValueAt(GetCurrentCsn(), key, "row-v2");

  Transaction* reader =
      db->BeginTransaction(WriteOptions(), TransactionOptions());
  ASSERT_NE(reader, nullptr);
  Iterator* iter = reader->GetIterator(GetReadOptions(), delta_cf_);
  ASSERT_NE(iter, nullptr);
  iter->Seek(key);
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key().ToString(), key);
  ASSERT_EQ(iter->value().ToString(), "row-v2");
  ASSERT_OK(iter->status());
  delete iter;
  delete reader;
}

TEST_F(GDCTTxnTest, SameTxnThreeMergeRoundsAcrossMultipleRowsPreserveFinalState) {
  const std::string key_a = MakeDeltaKey(1, 1, 72, 1, 1);
  const std::string key_b = MakeDeltaKey(1, 1, 72, 2, 1);
  const std::string key_c = MakeDeltaKey(1, 1, 72, 3, 1);
  constexpr Xid kTxnXid = 44;

  Transaction* txn = BeginNamedTxn(kTxnXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(txn->Put(delta_cf_, key_a, "row-a-v1"));
  ASSERT_OK(txn->Put(delta_cf_, key_b, "row-b-v1"));

  ASSERT_OK(TxnSetSnapshot(txn));
  ASSERT_OK(txn->Delete(delta_cf_, key_a));
  ASSERT_OK(txn->Delete(delta_cf_, key_b));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ASSERT_OK(txn->Put(delta_cf_, key_b, "row-b-v2"));
  ASSERT_OK(txn->Put(delta_cf_, key_c, "row-c-v1"));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  ASSERT_OK(TxnSetSnapshot(txn));
  ASSERT_OK(txn->Delete(delta_cf_, key_b));
  ASSERT_OK(txn->Delete(delta_cf_, key_c));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ASSERT_OK(txn->Put(delta_cf_, key_a, "row-a-v2"));
  ASSERT_OK(txn->Put(delta_cf_, key_c, "row-c-v2"));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  ASSERT_OK(TxnSetSnapshot(txn));
  const CommitSequenceNumber self_snapshot_csn = txn->GetValidationCsn();
  ASSERT_OK(txn->Delete(delta_cf_, key_a));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ASSERT_OK(txn->Put(delta_cf_, key_a, "row-a-v3"));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  ExpectTxnReadValueAt(txn, self_snapshot_csn, key_a, "row-a-v3");
  ExpectTxnNotFoundAt(txn, self_snapshot_csn, key_b);
  ExpectTxnNotFoundAt(txn, self_snapshot_csn, key_c);

  ASSERT_NE(CommitTxnAndRefreshOldestXid(txn, kTxnXid), kInvalidCsn);
  delete txn;

  ExpectReadValueAt(GetCurrentCsn(), key_a, "row-a-v3");
  ExpectNotFoundAt(GetCurrentCsn(), key_b);
  ExpectNotFoundAt(GetCurrentCsn(), key_c);
}

TEST_F(GDCTTxnTest, SameTxnLifecycleFinalUpdatesSurviveCompaction) {
  constexpr uint64_t kCuid = 172;
  constexpr Xid kTxnXid = 144;
  const std::string key_a = MakeDeltaKey(1, 1, kCuid, 1, 1);
  const std::string key_b = MakeDeltaKey(1, 1, kCuid, 2, 1);
  const std::string key_c = MakeDeltaKey(1, 1, kCuid, 3, 1);
  const std::string key_d = MakeDeltaKey(1, 1, kCuid, 4, 1);

  Transaction* txn = BeginNamedTxn(kTxnXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(txn->Put(delta_cf_, key_a, "a-base"));
  ASSERT_OK(txn->Put(delta_cf_, key_b, "b-base"));
  ASSERT_OK(txn->Put(delta_cf_, key_c, "c-base"));
  ASSERT_OK(txn->Put(delta_cf_, key_d, "d-base"));

  ASSERT_OK(TxnSetSnapshot(txn));
  ASSERT_OK(txn->Delete(delta_cf_, key_a));
  ASSERT_OK(txn->Delete(delta_cf_, key_b));
  ASSERT_OK(txn->Delete(delta_cf_, key_c));
  ASSERT_OK(txn->Delete(delta_cf_, key_d));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  ASSERT_OK(txn->Put(delta_cf_, key_a, "a-post1"));
  ASSERT_OK(txn->Put(delta_cf_, key_b, "b-post1"));

  ASSERT_OK(TxnSetSnapshot(txn));
  ASSERT_OK(txn->Delete(delta_cf_, key_a));
  ASSERT_OK(txn->Delete(delta_cf_, key_b));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  // Match the benchmark lifecycle shape: the final post-barrier Put batch is
  // left for CommitWithCsn() to flush, instead of being manually flushed here.
  ASSERT_OK(txn->Put(delta_cf_, key_a, "a-final"));

  const CommitSequenceNumber commit_csn =
      CommitTxnAndRefreshOldestXid(txn, kTxnXid);
  delete txn;
  ASSERT_NE(commit_csn, kInvalidCsn);

  ExpectReadValueAt(GetCurrentCsn(), key_a, "a-final");
  ExpectNotFoundAt(GetCurrentCsn(), key_b);
  ExpectNotFoundAt(GetCurrentCsn(), key_c);
  ExpectNotFoundAt(GetCurrentCsn(), key_d);

  const auto versions_before = ReadAllVersions(key_a);
  ASSERT_FALSE(versions_before.empty());

  FlushDeltaCF();
  CompactDeltaCF();

  const auto versions_after = ReadAllVersions(key_a);
  EXPECT_FALSE(versions_after.empty());
  ExpectReadValueAt(GetCurrentCsn(), key_a, "a-final");
  ExpectNotFoundAt(GetCurrentCsn(), key_b);
  ExpectNotFoundAt(GetCurrentCsn(), key_c);
  ExpectNotFoundAt(GetCurrentCsn(), key_d);
}

TEST_F(GDCTTxnTest, SameTxnLifecycleFinalUpdatesSurviveCompactionAcrossManyCUIDs) {
  ASSERT_OK(db->SetOptions(delta_cf_, {{"disable_auto_compactions", "true"}}));
  constexpr uint32_t kCuidCount = 24;
  constexpr uint32_t kRowsPerCuid = 64;
  constexpr uint32_t kPostUpdateRows = 8;
  constexpr uint32_t kFinalUpdateRows = 4;
  Xid next_xid = 500;

  std::vector<std::string> final_keys;
  std::vector<std::string> deleted_keys;
  std::map<std::string, std::string> expected_values;

  for (uint32_t cuid_idx = 0; cuid_idx < kCuidCount; ++cuid_idx) {
    const uint64_t cuid = 300 + cuid_idx;
    const Xid xid = next_xid++;
    Transaction* txn = BeginNamedTxn(xid);
    ASSERT_NE(txn, nullptr);

    for (uint32_t row = 1; row <= kRowsPerCuid; ++row) {
      ASSERT_OK(txn->Put(delta_cf_, MakeDeltaKey(1, 1, cuid, row, 1),
                         "base-" + std::to_string(cuid) + "-" +
                             std::to_string(row)));
    }

    ASSERT_OK(TxnSetSnapshot(txn));
    for (uint32_t row = 1; row <= kRowsPerCuid; ++row) {
      ASSERT_OK(txn->Delete(delta_cf_, MakeDeltaKey(1, 1, cuid, row, 1)));
    }
    ASSERT_OK(txn->FlushWriteBufferToDB());

    for (uint32_t row = 1; row <= kPostUpdateRows; ++row) {
      ASSERT_OK(txn->Put(delta_cf_, MakeDeltaKey(1, 1, cuid, row, 1),
                         "post-" + std::to_string(cuid) + "-" +
                             std::to_string(row)));
    }

    ASSERT_OK(TxnSetSnapshot(txn));
    for (uint32_t row = 1; row <= kPostUpdateRows; ++row) {
      ASSERT_OK(txn->Delete(delta_cf_, MakeDeltaKey(1, 1, cuid, row, 1)));
    }
    ASSERT_OK(txn->FlushWriteBufferToDB());

    for (uint32_t row = 1; row <= kFinalUpdateRows; ++row) {
      const std::string key = MakeDeltaKey(1, 1, cuid, row, 1);
      const std::string value = "final-" + std::to_string(cuid) + "-" +
                                std::to_string(row);
      ASSERT_OK(txn->Put(delta_cf_, key, value));
      final_keys.push_back(key);
      expected_values[key] = value;
    }
    deleted_keys.push_back(
        MakeDeltaKey(1, 1, cuid, kFinalUpdateRows + 1, 1));

    ASSERT_NE(CommitTxnAndRefreshOldestXid(txn, xid), kInvalidCsn);
    delete txn;
  }

  ASSERT_FALSE(final_keys.empty());
  ASSERT_FALSE(deleted_keys.empty());

  const auto records = GetHotspotManager()->GetDeleteTable().GetAllDeleteRecords();
  ASSERT_EQ(records.size(), kCuidCount);

  for (const auto& key : final_keys) {
    const auto versions = ReadAllVersions(key);
    ASSERT_FALSE(versions.empty());
    const GDCTKey gdct_key = ExtractGDCTKeyOrDie(key);
    auto record_it = std::find_if(
        records.begin(), records.end(), [&](const GDCTDeleteRecord& record) {
          return record.key == gdct_key;
        });
    ASSERT_NE(record_it, records.end());
    const SequenceNumber newest_seq = versions.rbegin()->first;
    ASSERT_GT(newest_seq, record_it->scan_seq_barrier)
        << "final update seq must be after GDCT barrier before compaction"
        << " cuid=" << gdct_key.cuid
        << " newest_seq=" << newest_seq
        << " barrier=" << record_it->scan_seq_barrier;
    ExpectPointReadValueAt(GetCurrentCsn(), key, expected_values[key]);
    ExpectReadValueAt(GetCurrentCsn(), key, expected_values[key]);
  }

  for (const auto& key : deleted_keys) {
    ExpectNotFoundAt(GetCurrentCsn(), key);
  }

  FlushDeltaCF();
  CompactDeltaCF();

  for (const auto& key : final_keys) {
    const auto versions = ReadAllVersions(key);
    ASSERT_FALSE(versions.empty());
    const SequenceNumber newest_seq = versions.rbegin()->first;
    ASSERT_GT(newest_seq, 0U)
        << "GDCT compaction must preserve post-barrier Put sequence numbers";
    ExpectPointReadValueAt(GetCurrentCsn(), key, expected_values[key]);
    ExpectReadValueAt(GetCurrentCsn(), key, expected_values[key]);
  }
  for (const auto& key : deleted_keys) {
    ExpectNotFoundAt(GetCurrentCsn(), key);
  }
}

TEST_F(GDCTTxnTest, SameTxnThreeMergeRoundsAcrossMultipleRowsCanEndEmpty) {
  const std::string key_a = MakeDeltaKey(1, 1, 73, 1, 1);
  const std::string key_b = MakeDeltaKey(1, 1, 73, 2, 1);
  constexpr Xid kTxnXid = 45;

  Transaction* txn = BeginNamedTxn(kTxnXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(txn->Put(delta_cf_, key_a, "row-a-v1"));
  ASSERT_OK(txn->Put(delta_cf_, key_b, "row-b-v1"));

  ASSERT_OK(TxnSetSnapshot(txn));
  ASSERT_OK(txn->Delete(delta_cf_, key_a));
  ASSERT_OK(txn->Delete(delta_cf_, key_b));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ASSERT_OK(txn->Put(delta_cf_, key_a, "row-a-v2"));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  ASSERT_OK(TxnSetSnapshot(txn));
  ASSERT_OK(txn->Delete(delta_cf_, key_a));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ASSERT_OK(txn->Put(delta_cf_, key_b, "row-b-v2"));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  ASSERT_OK(TxnSetSnapshot(txn));
  const CommitSequenceNumber self_snapshot_csn = txn->GetValidationCsn();
  ASSERT_OK(txn->Delete(delta_cf_, key_b));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  ExpectTxnNotFoundAt(txn, self_snapshot_csn, key_a);
  ExpectTxnNotFoundAt(txn, self_snapshot_csn, key_b);

  ASSERT_NE(CommitTxnAndRefreshOldestXid(txn, kTxnXid), kInvalidCsn);
  delete txn;

  ExpectNotFoundAt(GetCurrentCsn(), key_a);
  ExpectNotFoundAt(GetCurrentCsn(), key_b);
}

TEST_F(GDCTTxnTest, ParallelThreadsForDifferentCUIDsKeepTlsContextsSeparate) {
  const std::string key_a = MakeDeltaKey(1, 1, 74, 1, 1);
  const std::string key_b = MakeDeltaKey(1, 1, 75, 1, 1);
  ASSERT_NE(CommitBaselineValue(key_a, "row-a-v1", /*xid=*/46), kInvalidCsn);
  ASSERT_NE(CommitBaselineValue(key_b, "row-b-v1", /*xid=*/47), kInvalidCsn);

  struct ThreadResult {
    Status status;
    CommitSequenceNumber commit_csn = kInvalidCsn;
  };

  const CommitSequenceNumber snapshot_csn = GetCurrentCsn();
  std::promise<void> start_promise;
  std::shared_future<void> start_future(start_promise.get_future());
  ThreadResult result_a;
  ThreadResult result_b;

  auto worker = [&](Xid xid, const std::string& key, const std::string& value,
                    ThreadResult* result) {
    Transaction* txn = db->BeginTransaction(WriteOptions(), TransactionOptions());
    if (txn == nullptr) {
      result->status = Status::Busy("BeginTransaction returned null");
      return;
    }
    Status s = txn->SetName(std::to_string(xid));
    if (s.ok()) s = txn->SetCsnForValidation(snapshot_csn);
    start_future.wait();
    if (s.ok()) s = txn->Delete(delta_cf_, key);
    if (s.ok()) s = txn->FlushWriteBufferToDB();
    if (s.ok()) s = txn->Put(delta_cf_, key, value);
    if (s.ok()) s = txn->FlushWriteBufferToDB();
    if (s.ok()) {
      result->commit_csn = GetNextCsn();
      s = txn->CommitWithCsn(result->commit_csn);
    }
    result->status = s;
    delete txn;
  };

  std::thread thread_a(worker, 48, std::cref(key_a), "row-a-v2", &result_a);
  std::thread thread_b(worker, 49, std::cref(key_b), "row-b-v2", &result_b);
  start_promise.set_value();
  thread_a.join();
  thread_b.join();

  ASSERT_OK(result_a.status);
  ASSERT_OK(result_b.status);
  oldest_xid_getter_.RefreshOldestXid(50);

  ExpectReadValueAt(GetCurrentCsn(), key_a, "row-a-v2");
  ExpectReadValueAt(GetCurrentCsn(), key_b, "row-b-v2");

  const auto records =
      GetHotspotManager()->GetDeleteTable().GetAllDeleteRecords();
  ASSERT_EQ(records.size(), 2U);
}

TEST_F(GDCTTxnTest, ParallelThreadsCommitAndRollbackDifferentCUIDsDoNotCrossContaminate) {
  const std::string key_a = MakeDeltaKey(1, 1, 76, 1, 1);
  const std::string key_b = MakeDeltaKey(1, 1, 77, 1, 1);
  ASSERT_NE(CommitBaselineValue(key_a, "row-a-v1", /*xid=*/50), kInvalidCsn);
  ASSERT_NE(CommitBaselineValue(key_b, "row-b-v1", /*xid=*/51), kInvalidCsn);

  struct ThreadResult {
    Status status;
    bool committed = false;
  };

  const CommitSequenceNumber snapshot_csn = GetCurrentCsn();
  std::promise<void> start_promise;
  std::shared_future<void> start_future(start_promise.get_future());
  ThreadResult result_a;
  ThreadResult result_b;

  auto commit_worker = [&](Xid xid, const std::string& key, ThreadResult* result) {
    Transaction* txn = db->BeginTransaction(WriteOptions(), TransactionOptions());
    if (txn == nullptr) {
      result->status = Status::Busy("BeginTransaction returned null");
      return;
    }
    Status s = txn->SetName(std::to_string(xid));
    if (s.ok()) s = txn->SetCsnForValidation(snapshot_csn);
    start_future.wait();
    if (s.ok()) s = txn->Delete(delta_cf_, key);
    if (s.ok()) s = txn->FlushWriteBufferToDB();
    if (s.ok()) s = txn->Put(delta_cf_, key, "row-a-v2");
    if (s.ok()) s = txn->FlushWriteBufferToDB();
    if (s.ok()) s = txn->CommitWithCsn(GetNextCsn());
    result->committed = s.ok();
    result->status = s;
    delete txn;
  };

  auto rollback_worker = [&](Xid xid, const std::string& key, ThreadResult* result) {
    Transaction* txn = db->BeginTransaction(WriteOptions(), TransactionOptions());
    if (txn == nullptr) {
      result->status = Status::Busy("BeginTransaction returned null");
      return;
    }
    Status s = txn->SetName(std::to_string(xid));
    if (s.ok()) s = txn->SetCsnForValidation(snapshot_csn);
    start_future.wait();
    if (s.ok()) s = txn->Delete(delta_cf_, key);
    if (s.ok()) s = txn->FlushWriteBufferToDB();
    if (s.ok()) s = txn->Put(delta_cf_, key, "row-b-v2");
    if (s.ok()) s = txn->FlushWriteBufferToDB();
    if (s.ok()) s = txn->Rollback();
    result->status = s;
    delete txn;
  };

  std::thread thread_a(commit_worker, 52, std::cref(key_a), &result_a);
  std::thread thread_b(rollback_worker, 53, std::cref(key_b), &result_b);
  start_promise.set_value();
  thread_a.join();
  thread_b.join();

  ASSERT_OK(result_a.status);
  ASSERT_OK(result_b.status);
  ASSERT_TRUE(result_a.committed);
  oldest_xid_getter_.RefreshOldestXid(54);

  ExpectReadValueAt(GetCurrentCsn(), key_a, "row-a-v2");
  ExpectReadValueAt(GetCurrentCsn(), key_b, "row-b-v1");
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
  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  CommitSequenceNumber delete_commit_csn = kInvalidCsn;
  ASSERT_OK(TxnCommit(txn, &delete_commit_csn));
  delete txn;
  oldest_xid_getter_.RefreshOldestXid(kDeleteXid + 1);

  ASSERT_TRUE(GetHotspotManager()->GetDeleteTable().GetAllDeleteRecords().empty());
  ExpectReadValueAt(pre_delete_snapshot_csn, key, "old-value");
  ExpectNotFoundAt(GetCurrentCsn(), key);
}

TEST_F(GDCTTxnTest, SameTxnMultipleMergeRoundsPublishOnlyLatestBarrier) {
  const std::string key = MakeDeltaKey(1, 1, 78, 1, 1);
  constexpr Xid kTxnXid = 56;

  Transaction* txn = BeginNamedTxn(kTxnXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(txn->Put(delta_cf_, key, "row-v1"));

  ASSERT_OK(TxnSetSnapshot(txn));
  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ASSERT_OK(txn->Put(delta_cf_, key, "row-v2"));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  ASSERT_OK(TxnSetSnapshot(txn));
  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ASSERT_OK(txn->Put(delta_cf_, key, "row-v3"));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  const CommitSequenceNumber commit_csn =
      CommitTxnAndRefreshOldestXid(txn, kTxnXid);
  delete txn;
  ASSERT_NE(commit_csn, kInvalidCsn);

  const auto records =
      GetHotspotManager()->GetDeleteTable().GetAllDeleteRecords();
  ASSERT_EQ(records.size(), 1U);
  const SequenceNumber barrier = records[0].scan_seq_barrier;

  const auto versions = ReadAllVersions(key);
  ASSERT_EQ(versions.size(), 3U);
  size_t hidden_by_barrier = 0;
  for (const auto& version : versions) {
    EXPECT_EQ(version.second, commit_csn);
    if (version.first <= barrier) {
      ++hidden_by_barrier;
    }
  }
  EXPECT_EQ(hidden_by_barrier, 2U);
  EXPECT_GT(versions.rbegin()->first, barrier);
  ExpectReadValueAt(GetCurrentCsn(), key, "row-v3");
}

TEST_F(GDCTTxnTest, ReopenPreservesPreMergeSnapshotVisibility) {
  const std::string key = MakeDeltaKey(1, 1, 79, 1, 1);
  constexpr Xid kBaselineXid = 57;
  constexpr Xid kMergeXid = 58;

  ASSERT_NE(CommitBaselineValue(key, "old-value", kBaselineXid), kInvalidCsn);
  const CommitSequenceNumber pre_merge_snapshot_csn = GetCurrentCsn();

  Transaction* txn = BeginNamedTxn(kMergeXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(TxnSetSnapshot(txn));
  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  CommitSequenceNumber merge_commit_csn = kInvalidCsn;
  ASSERT_OK(TxnCommit(txn, &merge_commit_csn));
  delete txn;
  oldest_xid_getter_.RefreshOldestXid(kMergeXid + 1);

  CheckpointColumnFamilies();
  ReopenWithDeltaColumnFamilyNoDelete();

  ASSERT_EQ(GetHotspotManager()->GetDeleteTable().GetAllDeleteRecords().size(),
            1U);
  ExpectReadValueAt(pre_merge_snapshot_csn, key, "old-value");
  ExpectReadValueAt(merge_commit_csn, key, "old-value");
  ExpectNotFoundAt(GetCurrentCsn(), key);
}

TEST_F(GDCTTxnTest, CompactionDropsPreBarrierVersionButKeepsPostBarrierVersion) {
  const std::string key = MakeDeltaKey(1, 1, 80, 1, 1);
  const std::string sentinel_key = MakeDeltaKey(1, 1, 80, 999, 1);
  constexpr Xid kBaselineXid = 59;
  constexpr Xid kSentinelXid1 = 60;
  constexpr Xid kMergeXid = 61;
  constexpr Xid kSentinelXid2 = 62;

  ASSERT_NE(CommitBaselineValue(key, "row-v1", kBaselineXid), kInvalidCsn);
  ASSERT_NE(CommitBaselineValue(sentinel_key, "sentinel-v1", kSentinelXid1),
            kInvalidCsn);
  FlushDeltaCF();

  Transaction* txn = BeginNamedTxn(kMergeXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(TxnSetSnapshot(txn));
  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ASSERT_OK(txn->Put(delta_cf_, key, "row-v2"));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  const CommitSequenceNumber commit_csn =
      CommitTxnAndRefreshOldestXid(txn, kMergeXid);
  delete txn;
  ASSERT_NE(commit_csn, kInvalidCsn);

  const auto versions_before = ReadAllVersions(key);
  ASSERT_EQ(versions_before.size(), 2U);

  ASSERT_NE(CommitBaselineValue(sentinel_key, "sentinel-v2", kSentinelXid2),
            kInvalidCsn);
  FlushDeltaCF();

  CompactDeltaCF();

  const auto versions_after = ReadAllVersions(key);
  ASSERT_EQ(versions_after.size(), 1U);
  EXPECT_EQ(versions_after.begin()->second, commit_csn);
  ExpectPointReadValueAt(GetCurrentCsn(), key, "row-v2");
  ExpectReadValueAt(GetCurrentCsn(), key, "row-v2");
}

TEST_F(GDCTTxnTest, RolledBackPendingCuidDoesNotAffectCommittedCuid) {
  const std::string committed_key = MakeDeltaKey(1, 1, 81, 1, 1);
  const std::string rollback_key = MakeDeltaKey(1, 1, 82, 1, 1);
  constexpr Xid kCommittedXid = 60;
  constexpr Xid kRollbackXid = 61;

  Transaction* committed_txn = BeginNamedTxn(kCommittedXid);
  ASSERT_NE(committed_txn, nullptr);
  ASSERT_OK(committed_txn->Put(delta_cf_, committed_key, "row-a-v1"));
  ASSERT_OK(TxnSetSnapshot(committed_txn));
  ASSERT_OK(committed_txn->Delete(delta_cf_, committed_key));
  ASSERT_OK(committed_txn->FlushWriteBufferToDB());
  ASSERT_OK(committed_txn->Put(delta_cf_, committed_key, "row-a-v2"));
  ASSERT_OK(committed_txn->FlushWriteBufferToDB());

  const CommitSequenceNumber committed_csn =
      CommitTxnAndRefreshOldestXid(committed_txn, kCommittedXid);
  delete committed_txn;
  ASSERT_NE(committed_csn, kInvalidCsn);

  Transaction* rollback_txn = BeginNamedTxn(kRollbackXid);
  ASSERT_NE(rollback_txn, nullptr);
  ASSERT_OK(rollback_txn->Put(delta_cf_, rollback_key, "row-b-v1"));
  ASSERT_OK(TxnSetSnapshot(rollback_txn));
  ASSERT_OK(rollback_txn->Delete(delta_cf_, rollback_key));
  ASSERT_OK(rollback_txn->FlushWriteBufferToDB());
  ASSERT_OK(rollback_txn->Rollback());
  delete rollback_txn;
  oldest_xid_getter_.RefreshOldestXid(kRollbackXid + 1);

  const auto records =
      GetHotspotManager()->GetDeleteTable().GetAllDeleteRecords();
  ASSERT_EQ(records.size(), 1U);
  EXPECT_EQ(records[0].key.cuid, ExtractGDCTKeyOrDie(committed_key).cuid);
  ExpectReadValueAt(GetCurrentCsn(), committed_key, "row-a-v2");
  ExpectNotFoundAt(GetCurrentCsn(), rollback_key);
}

TEST_F(GDCTTxnTest, CommitBarrierIsScopedByTableIdEvenWithSameCUID) {
  const std::string table1_key = MakeDeltaKey(1, 1, 83, 1, 1);
  const std::string table2_key = MakeDeltaKey(1, 2, 83, 1, 1);
  constexpr Xid kTable1Xid = 63;
  constexpr Xid kTable2Xid = 64;
  constexpr Xid kMergeXid = 65;

  ASSERT_NE(CommitBaselineValue(table1_key, "table1-old", kTable1Xid),
            kInvalidCsn);
  ASSERT_NE(CommitBaselineValue(table2_key, "table2-old", kTable2Xid),
            kInvalidCsn);

  Transaction* txn = BeginNamedTxn(kMergeXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(TxnSetSnapshot(txn));
  ASSERT_OK(txn->Delete(delta_cf_, table1_key));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  ASSERT_NE(CommitTxnAndRefreshOldestXid(txn, kMergeXid), kInvalidCsn);
  delete txn;

  const auto records =
      GetHotspotManager()->GetDeleteTable().GetAllDeleteRecords();
  ASSERT_EQ(records.size(), 1U);
  EXPECT_EQ(records[0].key.tableid, 1U);
  EXPECT_EQ(records[0].key.cuid, 83U);

  ExpectNotFoundAt(GetCurrentCsn(), table1_key);
  ExpectReadValueAt(GetCurrentCsn(), table2_key, "table2-old");
}

TEST_F(GDCTTxnTest, CommitBarrierIsScopedByDbidEvenWithSameTableAndCUID) {
  const std::string db1_key = MakeDeltaKey(1, 1, 90, 1, 1);
  const std::string db2_key = MakeDeltaKey(2, 1, 90, 1, 1);
  constexpr Xid kDb1Xid = 76;
  constexpr Xid kDb2Xid = 77;
  constexpr Xid kMergeXid = 78;

  ASSERT_NE(CommitBaselineValue(db1_key, "db1-old", kDb1Xid), kInvalidCsn);
  ASSERT_NE(CommitBaselineValue(db2_key, "db2-old", kDb2Xid), kInvalidCsn);

  Transaction* txn = BeginNamedTxn(kMergeXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(TxnSetSnapshot(txn));
  ASSERT_OK(txn->Delete(delta_cf_, db1_key));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  ASSERT_NE(CommitTxnAndRefreshOldestXid(txn, kMergeXid), kInvalidCsn);
  delete txn;

  const auto records =
      GetHotspotManager()->GetDeleteTable().GetAllDeleteRecords();
  ASSERT_EQ(records.size(), 1U);
  EXPECT_EQ(records[0].key.dbid, 1U);
  EXPECT_EQ(records[0].key.tableid, 1U);
  EXPECT_EQ(records[0].key.cuid, 90U);

  ExpectNotFoundAt(GetCurrentCsn(), db1_key);
  ExpectReadValueAt(GetCurrentCsn(), db2_key, "db2-old");
}

TEST_F(GDCTTxnTest, IteratorSkipsHiddenCUIDRowsToNextVisibleCUID) {
  const std::string hidden_key_a = MakeDeltaKey(1, 1, 84, 1, 1);
  const std::string hidden_key_b = MakeDeltaKey(1, 1, 84, 2, 1);
  const std::string visible_next_cuid = MakeDeltaKey(1, 1, 85, 1, 1);
  constexpr Xid kHiddenAXid = 66;
  constexpr Xid kHiddenBXid = 67;
  constexpr Xid kVisibleXid = 68;
  constexpr Xid kMergeXid = 69;

  ASSERT_NE(CommitBaselineValue(hidden_key_a, "hidden-a", kHiddenAXid),
            kInvalidCsn);
  ASSERT_NE(CommitBaselineValue(hidden_key_b, "hidden-b", kHiddenBXid),
            kInvalidCsn);
  ASSERT_NE(CommitBaselineValue(visible_next_cuid, "visible-next",
                                kVisibleXid),
            kInvalidCsn);

  Transaction* txn = BeginNamedTxn(kMergeXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(TxnSetSnapshot(txn));
  ASSERT_OK(txn->Delete(delta_cf_, hidden_key_a));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  ASSERT_NE(CommitTxnAndRefreshOldestXid(txn, kMergeXid), kInvalidCsn);
  delete txn;

  Transaction* reader =
      db->BeginTransaction(WriteOptions(), TransactionOptions());
  ASSERT_NE(reader, nullptr);
  Iterator* iter = reader->GetIterator(GetReadOptions(), delta_cf_);
  ASSERT_NE(iter, nullptr);
  iter->Seek(hidden_key_a);
  ASSERT_TRUE(iter->Valid()) << iter->status().ToString();
  EXPECT_EQ(iter->key().ToString(), visible_next_cuid);
  EXPECT_EQ(iter->value().ToString(), "visible-next");
  ASSERT_OK(iter->status());
  delete iter;
  delete reader;
}

TEST_F(GDCTTxnTest, IteratorSeekIntoHiddenCUIDMiddleSkipsToNextVisibleCUID) {
  const std::string hidden_key_a = MakeDeltaKey(1, 1, 98, 1, 1);
  const std::string hidden_key_b = MakeDeltaKey(1, 1, 98, 2, 1);
  const std::string hidden_key_c = MakeDeltaKey(1, 1, 98, 3, 1);
  const std::string seek_middle = MakeDeltaKey(1, 1, 98, 2, 0);
  const std::string visible_next_cuid = MakeDeltaKey(1, 1, 99, 1, 1);
  constexpr Xid kHiddenAXid = 95;
  constexpr Xid kHiddenBXid = 96;
  constexpr Xid kHiddenCXid = 97;
  constexpr Xid kVisibleXid = 98;
  constexpr Xid kMergeXid = 99;

  ASSERT_NE(CommitBaselineValue(hidden_key_a, "hidden-a", kHiddenAXid),
            kInvalidCsn);
  ASSERT_NE(CommitBaselineValue(hidden_key_b, "hidden-b", kHiddenBXid),
            kInvalidCsn);
  ASSERT_NE(CommitBaselineValue(hidden_key_c, "hidden-c", kHiddenCXid),
            kInvalidCsn);
  ASSERT_NE(CommitBaselineValue(visible_next_cuid, "visible-next",
                                kVisibleXid),
            kInvalidCsn);

  Transaction* txn = BeginNamedTxn(kMergeXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(TxnSetSnapshot(txn));
  ASSERT_OK(txn->Delete(delta_cf_, hidden_key_b));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ASSERT_NE(CommitTxnAndRefreshOldestXid(txn, kMergeXid), kInvalidCsn);
  delete txn;

  Transaction* reader =
      db->BeginTransaction(WriteOptions(), TransactionOptions());
  ASSERT_NE(reader, nullptr);
  Iterator* iter = reader->GetIterator(GetReadOptions(), delta_cf_);
  ASSERT_NE(iter, nullptr);
  iter->Seek(seek_middle);
  ASSERT_TRUE(iter->Valid()) << iter->status().ToString();
  EXPECT_EQ(iter->key().ToString(), visible_next_cuid);
  EXPECT_EQ(iter->value().ToString(), "visible-next");
  ASSERT_OK(iter->status());
  delete iter;
  delete reader;
}

TEST_F(GDCTTxnTest, FlushTracksMultipleCUIDsFromSameSst) {
  const std::string key_a = MakeDeltaKey(1, 1, 86, 1, 1);
  const std::string key_b = MakeDeltaKey(1, 1, 87, 1, 1);
  const GDCTKey gdct_key_a = ExtractGDCTKeyOrDie(key_a);
  const GDCTKey gdct_key_b = ExtractGDCTKeyOrDie(key_b);

  ASSERT_NE(CommitBaselineValue(key_a, "row-a", /*xid=*/70), kInvalidCsn);
  ASSERT_NE(CommitBaselineValue(key_b, "row-b", /*xid=*/71), kInvalidCsn);
  EXPECT_EQ(GetHotspotManager()->GetDeleteTable().GetRefCount(gdct_key_a), 0);
  EXPECT_EQ(GetHotspotManager()->GetDeleteTable().GetRefCount(gdct_key_b), 0);

  FlushDeltaCF();

  EXPECT_TRUE(GetHotspotManager()->GetDeleteTable().IsTracked(gdct_key_a));
  EXPECT_TRUE(GetHotspotManager()->GetDeleteTable().IsTracked(gdct_key_b));
  EXPECT_GT(GetHotspotManager()->GetDeleteTable().GetRefCount(gdct_key_a), 0);
  EXPECT_GT(GetHotspotManager()->GetDeleteTable().GetRefCount(gdct_key_b), 0);
}

TEST_F(GDCTTxnTest, ReopenDoesNotRebuildFileRefsFromExistingSstsKnownGap) {
  const std::string key = MakeDeltaKey(1, 1, 100, 1, 1);
  const GDCTKey gdct_key = ExtractGDCTKeyOrDie(key);

  ASSERT_NE(CommitBaselineValue(key, "row", /*xid=*/100), kInvalidCsn);
  FlushDeltaCF();
  ASSERT_GT(GetHotspotManager()->GetDeleteTable().GetRefCount(gdct_key), 0);

  CheckpointColumnFamilies();
  ReopenWithDeltaColumnFamilyNoDelete();

  EXPECT_EQ(GetHotspotManager()->GetDeleteTable().GetRefCount(gdct_key), 0);
  EXPECT_FALSE(GetHotspotManager()->GetDeleteTable().IsTracked(gdct_key));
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

TEST_F(GDCTTxnTest, ReopenRecoversMultipleCommittedBarriers) {
  const std::string key_a = MakeDeltaKey(1, 1, 88, 1, 1);
  const std::string key_b = MakeDeltaKey(1, 1, 89, 1, 1);
  constexpr Xid kBaselineAXid = 72;
  constexpr Xid kBaselineBXid = 73;
  constexpr Xid kMergeAXid = 74;
  constexpr Xid kMergeBXid = 75;

  ASSERT_NE(CommitBaselineValue(key_a, "row-a-old", kBaselineAXid),
            kInvalidCsn);
  ASSERT_NE(CommitBaselineValue(key_b, "row-b-old", kBaselineBXid),
            kInvalidCsn);

  Transaction* txn_a = BeginNamedTxn(kMergeAXid);
  ASSERT_NE(txn_a, nullptr);
  ASSERT_OK(TxnSetSnapshot(txn_a));
  ASSERT_OK(txn_a->Delete(delta_cf_, key_a));
  ASSERT_OK(txn_a->FlushWriteBufferToDB());
  const CommitSequenceNumber commit_a_csn =
      CommitTxnAndRefreshOldestXid(txn_a, kMergeAXid);
  delete txn_a;
  ASSERT_NE(commit_a_csn, kInvalidCsn);

  Transaction* txn_b = BeginNamedTxn(kMergeBXid);
  ASSERT_NE(txn_b, nullptr);
  ASSERT_OK(TxnSetSnapshot(txn_b));
  ASSERT_OK(txn_b->Delete(delta_cf_, key_b));
  ASSERT_OK(txn_b->FlushWriteBufferToDB());
  const CommitSequenceNumber commit_b_csn =
      CommitTxnAndRefreshOldestXid(txn_b, kMergeBXid);
  delete txn_b;
  ASSERT_NE(commit_b_csn, kInvalidCsn);

  ASSERT_EQ(GetHotspotManager()->GetDeleteTable().GetAllDeleteRecords().size(),
            2U);

  CheckpointColumnFamilies();
  ReopenWithDeltaColumnFamilyNoDelete();

  const auto records =
      GetHotspotManager()->GetDeleteTable().GetAllDeleteRecords();
  ASSERT_EQ(records.size(), 2U);
  std::map<uint64_t, uint64_t> cuid_to_commit_csn;
  for (const auto& record : records) {
    cuid_to_commit_csn[record.key.cuid] = record.commit_csn;
  }
  EXPECT_EQ(cuid_to_commit_csn[88], commit_a_csn);
  EXPECT_EQ(cuid_to_commit_csn[89], commit_b_csn);

  ExpectReadValueAt(commit_a_csn, key_a, "row-a-old");
  ExpectReadValueAt(commit_b_csn, key_b, "row-b-old");
  ExpectNotFoundAt(GetCurrentCsn(), key_a);
  ExpectNotFoundAt(GetCurrentCsn(), key_b);
}

TEST_F(GDCTTxnTest, RecoveredBarrierParticipatesInCompactionDrop) {
  const std::string key = MakeDeltaKey(1, 1, 91, 1, 1);
  const std::string sentinel_key = MakeDeltaKey(1, 1, 91, 1000, 1);
  constexpr Xid kBaselineXid = 79;
  constexpr Xid kSentinelXid1 = 80;
  constexpr Xid kMergeXid = 81;
  constexpr Xid kSentinelXid2 = 82;

  const CommitSequenceNumber baseline_csn =
      CommitBaselineValue(key, "old-value", kBaselineXid);
  ASSERT_NE(baseline_csn, kInvalidCsn);
  ASSERT_NE(CommitBaselineValue(sentinel_key, "sentinel-v1", kSentinelXid1),
            kInvalidCsn);
  FlushDeltaCF();

  Transaction* txn = BeginNamedTxn(kMergeXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(TxnSetSnapshot(txn));
  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ASSERT_NE(CommitTxnAndRefreshOldestXid(txn, kMergeXid), kInvalidCsn);
  delete txn;

  CheckpointColumnFamilies();
  ReopenWithDeltaColumnFamilyNoDelete();

  auto versions_before = ReadAllVersions(key);
  ASSERT_EQ(versions_before.size(), 1U);
  EXPECT_EQ(versions_before.begin()->second, baseline_csn);

  ASSERT_NE(CommitBaselineValue(sentinel_key, "sentinel-v2", kSentinelXid2),
            kInvalidCsn);
  FlushDeltaCF();
  CompactDeltaCF();

  auto versions_after = ReadAllVersions(key);
  EXPECT_TRUE(versions_after.empty());
  ExpectNotFoundAt(GetCurrentCsn(), key);
}

TEST_F(GDCTTxnTest, ReopenSkipsGDCTWalWithBadMagic) {
  const std::string key = MakeDeltaKey(1, 1, 92, 1, 1);
  constexpr Xid kBaselineXid = 83;
  constexpr Xid kMergeXid = 84;

  ASSERT_NE(CommitBaselineValue(key, "old-value", kBaselineXid), kInvalidCsn);

  Transaction* txn = BeginNamedTxn(kMergeXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(TxnSetSnapshot(txn));
  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ASSERT_NE(CommitTxnAndRefreshOldestXid(txn, kMergeXid), kInvalidCsn);
  delete txn;

  ASSERT_EQ(GetHotspotManager()->GetDeleteTable().GetAllDeleteRecords().size(),
            1U);
  CheckpointColumnFamilies();
  CloseDBNoDelete();

  std::string contents;
  ASSERT_OK(ReadGDCTLog(&contents));
  ASSERT_GE(contents.size(), kGDCTTestWalMagicSize);
  contents.replace(0, kGDCTTestWalMagicSize, "BADMAGIC");
  ASSERT_OK(WriteGDCTLog(contents));

  OpenDeltaColumnFamilyNoDelete();

  EXPECT_TRUE(
      GetHotspotManager()->GetDeleteTable().GetAllDeleteRecords().empty());
  ExpectReadValueAt(GetCurrentCsn(), key, "old-value");
}

TEST_F(GDCTTxnTest, ReopenRecoversValidGDCTWalBeforeTruncatedTail) {
  const std::string key_a = MakeDeltaKey(1, 1, 93, 1, 1);
  const std::string key_b = MakeDeltaKey(1, 1, 94, 1, 1);
  constexpr Xid kBaselineAXid = 85;
  constexpr Xid kBaselineBXid = 86;
  constexpr Xid kMergeAXid = 87;
  constexpr Xid kMergeBXid = 88;

  ASSERT_NE(CommitBaselineValue(key_a, "row-a-old", kBaselineAXid),
            kInvalidCsn);
  ASSERT_NE(CommitBaselineValue(key_b, "row-b-old", kBaselineBXid),
            kInvalidCsn);

  Transaction* txn_a = BeginNamedTxn(kMergeAXid);
  ASSERT_NE(txn_a, nullptr);
  ASSERT_OK(TxnSetSnapshot(txn_a));
  ASSERT_OK(txn_a->Delete(delta_cf_, key_a));
  ASSERT_OK(txn_a->FlushWriteBufferToDB());
  ASSERT_NE(CommitTxnAndRefreshOldestXid(txn_a, kMergeAXid), kInvalidCsn);
  delete txn_a;

  Transaction* txn_b = BeginNamedTxn(kMergeBXid);
  ASSERT_NE(txn_b, nullptr);
  ASSERT_OK(TxnSetSnapshot(txn_b));
  ASSERT_OK(txn_b->Delete(delta_cf_, key_b));
  ASSERT_OK(txn_b->FlushWriteBufferToDB());
  ASSERT_NE(CommitTxnAndRefreshOldestXid(txn_b, kMergeBXid), kInvalidCsn);
  delete txn_b;

  CheckpointColumnFamilies();
  CloseDBNoDelete();

  std::string contents;
  ASSERT_OK(ReadGDCTLog(&contents));
  ASSERT_GE(contents.size(), kGDCTTestWalMagicSize +
                                 kGDCTTestWalRecordSize * 2);
  contents.resize(kGDCTTestWalMagicSize + kGDCTTestWalRecordSize + 7);
  ASSERT_OK(WriteGDCTLog(contents));

  OpenDeltaColumnFamilyNoDelete();

  const auto records =
      GetHotspotManager()->GetDeleteTable().GetAllDeleteRecords();
  ASSERT_EQ(records.size(), 1U);
  EXPECT_EQ(records[0].key.cuid, 93U);
  ExpectNotFoundAt(GetCurrentCsn(), key_a);
  ExpectReadValueAt(GetCurrentCsn(), key_b, "row-b-old");
}

TEST_F(GDCTTxnTest, ReopenRecoversValidGDCTWalBeforeCorruptChecksum) {
  const std::string key_a = MakeDeltaKey(1, 1, 95, 1, 1);
  const std::string key_b = MakeDeltaKey(1, 1, 96, 1, 1);
  constexpr Xid kBaselineAXid = 89;
  constexpr Xid kBaselineBXid = 90;
  constexpr Xid kMergeAXid = 91;
  constexpr Xid kMergeBXid = 92;

  ASSERT_NE(CommitBaselineValue(key_a, "row-a-old", kBaselineAXid),
            kInvalidCsn);
  ASSERT_NE(CommitBaselineValue(key_b, "row-b-old", kBaselineBXid),
            kInvalidCsn);

  Transaction* txn_a = BeginNamedTxn(kMergeAXid);
  ASSERT_NE(txn_a, nullptr);
  ASSERT_OK(TxnSetSnapshot(txn_a));
  ASSERT_OK(txn_a->Delete(delta_cf_, key_a));
  ASSERT_OK(txn_a->FlushWriteBufferToDB());
  ASSERT_NE(CommitTxnAndRefreshOldestXid(txn_a, kMergeAXid), kInvalidCsn);
  delete txn_a;

  Transaction* txn_b = BeginNamedTxn(kMergeBXid);
  ASSERT_NE(txn_b, nullptr);
  ASSERT_OK(TxnSetSnapshot(txn_b));
  ASSERT_OK(txn_b->Delete(delta_cf_, key_b));
  ASSERT_OK(txn_b->FlushWriteBufferToDB());
  ASSERT_NE(CommitTxnAndRefreshOldestXid(txn_b, kMergeBXid), kInvalidCsn);
  delete txn_b;

  CheckpointColumnFamilies();
  CloseDBNoDelete();

  std::string contents;
  ASSERT_OK(ReadGDCTLog(&contents));
  ASSERT_GE(contents.size(), kGDCTTestWalMagicSize +
                                 kGDCTTestWalRecordSize * 2);
  contents[kGDCTTestWalMagicSize + kGDCTTestWalRecordSize + 3] ^=
      static_cast<char>(0x7f);
  ASSERT_OK(WriteGDCTLog(contents));

  OpenDeltaColumnFamilyNoDelete();

  const auto records =
      GetHotspotManager()->GetDeleteTable().GetAllDeleteRecords();
  ASSERT_EQ(records.size(), 1U);
  EXPECT_EQ(records[0].key.cuid, 95U);
  ExpectNotFoundAt(GetCurrentCsn(), key_a);
  ExpectReadValueAt(GetCurrentCsn(), key_b, "row-b-old");
}

TEST_F(GDCTTxnTest, ReopenAfterRollbackDoesNotRecoverPendingBarrier) {
  const std::string key = MakeDeltaKey(1, 1, 97, 1, 1);
  constexpr Xid kBaselineXid = 93;
  constexpr Xid kRollbackXid = 94;

  ASSERT_NE(CommitBaselineValue(key, "old-value", kBaselineXid), kInvalidCsn);

  Transaction* txn = BeginNamedTxn(kRollbackXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(TxnSetSnapshot(txn));
  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ASSERT_TRUE(GetHotspotManager()->GetDeleteTable().IsTracked(
      ExtractGDCTKeyOrDie(key)));

  ASSERT_OK(txn->Rollback());
  delete txn;
  oldest_xid_getter_.RefreshOldestXid(kRollbackXid + 1);

  CheckpointColumnFamilies();
  ReopenWithDeltaColumnFamilyNoDelete();

  EXPECT_TRUE(GetHotspotManager()->GetDeleteTable().GetAllDeleteRecords().empty());
  ExpectReadValueAt(GetCurrentCsn(), key, "old-value");
}

TEST_F(GDCTTxnTest, FlushTracksFileRefsForDeltaSst) {
  const std::string key = MakeDeltaKey(1, 1, 47, 12, 1);
  const GDCTKey gdct_key = ExtractGDCTKeyOrDie(key);

  ASSERT_NE(CommitBaselineValue(key, "old-value", /*xid=*/1), kInvalidCsn);
  EXPECT_EQ(GetHotspotManager()->GetDeleteTable().GetRefCount(gdct_key), 0);

  FlushDeltaCF();

  EXPECT_TRUE(GetHotspotManager()->GetDeleteTable().IsTracked(gdct_key));
  EXPECT_GT(GetHotspotManager()->GetDeleteTable().GetRefCount(gdct_key), 0);
}

TEST_F(GDCTTxnTest, CompactionPreservesTrackingForLiveCUID) {
  const std::string key = MakeDeltaKey(1, 1, 56, 1, 1);
  const std::string peer_key = MakeDeltaKey(1, 1, 56, 2, 1);
  const GDCTKey gdct_key = ExtractGDCTKeyOrDie(key);

  ASSERT_NE(CommitBaselineValue(key, "row-a-v1", /*xid=*/25), kInvalidCsn);
  ASSERT_NE(CommitBaselineValue(peer_key, "row-b-v1", /*xid=*/26),
            kInvalidCsn);
  FlushDeltaCF();
  const int ref_count_after_first_flush =
      GetHotspotManager()->GetDeleteTable().GetRefCount(gdct_key);
  ASSERT_GT(ref_count_after_first_flush, 0);

  ASSERT_NE(CommitBaselineValue(peer_key, "row-b-v2", /*xid=*/27),
            kInvalidCsn);
  FlushDeltaCF();

  CompactDeltaCF();

  ExpectReadValueAt(GetCurrentCsn(), key, "row-a-v1");
  ExpectReadValueAt(GetCurrentCsn(), peer_key, "row-b-v2");
  EXPECT_TRUE(GetHotspotManager()->GetDeleteTable().IsTracked(gdct_key));
  EXPECT_GT(GetHotspotManager()->GetDeleteTable().GetRefCount(gdct_key), 0);
}

TEST_F(GDCTTxnTest, CompactionInstallFailureDoesNotInstallOutputFileRef) {
  const std::string key = MakeDeltaKey(1, 1, 102, 1, 1);
  const std::string peer_key = MakeDeltaKey(1, 1, 102, 2, 1);
  const GDCTKey gdct_key = ExtractGDCTKeyOrDie(key);

  ASSERT_NE(CommitBaselineValue(key, "row-a-v1", /*xid=*/102), kInvalidCsn);
  FlushDeltaCF();
  const int ref_count_after_first_flush =
      GetHotspotManager()->GetDeleteTable().GetRefCount(gdct_key);
  ASSERT_GT(ref_count_after_first_flush, 0);

  ASSERT_NE(CommitBaselineValue(peer_key, "row-b-v1", /*xid=*/103),
            kInvalidCsn);
  FlushDeltaCF();
  const int ref_count_before_compaction =
      GetHotspotManager()->GetDeleteTable().GetRefCount(gdct_key);
  ASSERT_GT(ref_count_before_compaction, ref_count_after_first_flush);

  InjectGDCTInstallFailure("CompactionJob::GDCT:BeforeInstallResults");
  const Status compact_status = CompactDeltaCFStatus();
  ClearSyncPointCallbacks();

  ASSERT_TRUE(compact_status.IsIOError()) << compact_status.ToString();
  EXPECT_EQ(GetHotspotManager()->GetDeleteTable().GetRefCount(gdct_key),
            ref_count_before_compaction);
}

TEST_F(GDCTTxnTest, DeterministicMultiTableCUIDLifecycleStress) {
  constexpr uint32_t kDbid = 1;
  constexpr uint32_t kTables = 3;
  constexpr uint32_t kCUIDs = 12;
  constexpr uint32_t kRows = 3;
  Xid next_xid = 200;

  std::vector<std::string> all_keys;
  std::map<std::string, std::string> expected_visible;

  for (uint32_t table = 1; table <= kTables; ++table) {
    for (uint32_t cuid_idx = 0; cuid_idx < kCUIDs; ++cuid_idx) {
      const uint64_t cuid = 200 + cuid_idx;
      Transaction* txn = BeginNamedTxn(next_xid++);
      ASSERT_NE(txn, nullptr);
      for (uint32_t row = 1; row <= kRows; ++row) {
        const std::string key = MakeDeltaKey(kDbid, table, cuid, row, 1);
        const std::string value = "base-t" + std::to_string(table) +
                                  "-c" + std::to_string(cuid) +
                                  "-r" + std::to_string(row);
        all_keys.push_back(key);
        expected_visible[key] = value;
        ASSERT_OK(txn->Put(delta_cf_, key, value));
      }
      ASSERT_NE(CommitTxnAndRefreshOldestXid(txn, next_xid - 1), kInvalidCsn);
      delete txn;
    }
  }

  FlushDeltaCF();

  size_t expected_committed_barriers = 0;
  for (uint32_t table = 1; table <= kTables; ++table) {
    for (uint32_t cuid_idx = 0; cuid_idx < kCUIDs; ++cuid_idx) {
      const uint64_t cuid = 200 + cuid_idx;
      const std::string row1 = MakeDeltaKey(kDbid, table, cuid, 1, 1);
      const std::string row2 = MakeDeltaKey(kDbid, table, cuid, 2, 1);
      const std::string row3 = MakeDeltaKey(kDbid, table, cuid, 3, 1);

      Transaction* txn = BeginNamedTxn(next_xid++);
      ASSERT_NE(txn, nullptr);
      ASSERT_OK(TxnSetSnapshot(txn));

      switch (cuid_idx % 4) {
        case 0:
          ASSERT_OK(txn->Delete(delta_cf_, row1));
          ASSERT_OK(txn->FlushWriteBufferToDB());
          ASSERT_NE(CommitTxnAndRefreshOldestXid(txn, next_xid - 1),
                    kInvalidCsn);
          expected_visible.erase(row1);
          expected_visible.erase(row2);
          expected_visible.erase(row3);
          ++expected_committed_barriers;
          break;
        case 1: {
          ASSERT_OK(txn->Delete(delta_cf_, row1));
          ASSERT_OK(txn->Delete(delta_cf_, row2));
          ASSERT_OK(txn->FlushWriteBufferToDB());
          ASSERT_NE(CommitTxnAndRefreshOldestXid(txn, next_xid - 1),
                    kInvalidCsn);
          expected_visible.erase(row1);
          expected_visible.erase(row2);
          expected_visible.erase(row3);
          ++expected_committed_barriers;
          break;
        }
        case 2: {
          const std::string updated_value =
              "upd-t" + std::to_string(table) + "-c" + std::to_string(cuid);
          ASSERT_OK(txn->Put(delta_cf_, row1, updated_value));
          ASSERT_OK(txn->FlushWriteBufferToDB());
          ASSERT_NE(CommitTxnAndRefreshOldestXid(txn, next_xid - 1),
                    kInvalidCsn);
          expected_visible[row1] = updated_value;
          break;
        }
        case 3:
          ASSERT_OK(txn->Delete(delta_cf_, row1));
          ASSERT_OK(txn->FlushWriteBufferToDB());
          ASSERT_OK(txn->Rollback());
          oldest_xid_getter_.RefreshOldestXid(next_xid);
          break;
      }

      delete txn;
    }
    FlushDeltaCF();
  }

  ASSERT_EQ(GetHotspotManager()->GetDeleteTable().GetAllDeleteRecords().size(),
            expected_committed_barriers);

  FlushDeltaCF();
  CompactDeltaCF();

  for (const auto& key : all_keys) {
    auto expected = expected_visible.find(key);
    if (expected == expected_visible.end()) {
      ExpectNotFoundAt(GetCurrentCsn(), key);
    } else {
      ExpectReadValueAt(GetCurrentCsn(), key, expected->second);
    }
  }

  CheckpointColumnFamilies();
  ReopenWithDeltaColumnFamilyNoDelete();

  ASSERT_EQ(GetHotspotManager()->GetDeleteTable().GetAllDeleteRecords().size(),
            expected_committed_barriers);
  for (const auto& key : all_keys) {
    auto expected = expected_visible.find(key);
    if (expected == expected_visible.end()) {
      ExpectNotFoundAt(GetCurrentCsn(), key);
    } else {
      ExpectReadValueAt(GetCurrentCsn(), key, expected->second);
    }
  }
}

TEST_F(GDCTTxnTest, CompactionDropsCommittedOldVersionWithoutBlockingReader) {
  const std::string key = MakeDeltaKey(1, 1, 48, 13, 1);
  const std::string sentinel_key = MakeDeltaKey(1, 1, 48, 1300, 1);
  constexpr Xid kBaselineXid = 11;
  constexpr Xid kSentinelXid1 = 12;
  constexpr Xid kMergeXid = 13;
  constexpr Xid kSentinelXid2 = 14;

  const CommitSequenceNumber baseline_csn =
      CommitBaselineValue(key, "old-value", kBaselineXid);
  ASSERT_NE(baseline_csn, kInvalidCsn);
  ASSERT_NE(CommitBaselineValue(sentinel_key, "sentinel-v1", kSentinelXid1),
            kInvalidCsn);
  FlushDeltaCF();

  Transaction* txn = BeginNamedTxn(kMergeXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(TxnSetSnapshot(txn));
  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  CommitSequenceNumber merge_commit_csn = kInvalidCsn;
  ASSERT_OK(TxnCommit(txn, &merge_commit_csn));
  delete txn;
  oldest_xid_getter_.RefreshOldestXid(kMergeXid + 1);

  ASSERT_NE(CommitBaselineValue(sentinel_key, "sentinel-v2", kSentinelXid2),
            kInvalidCsn);
  FlushDeltaCF();

  auto versions_before = ReadAllVersions(key);
  ASSERT_EQ(versions_before.size(), 1U);
  EXPECT_EQ(versions_before.begin()->second, baseline_csn);

  CompactDeltaCF();

  auto versions_after = ReadAllVersions(key);
  EXPECT_TRUE(versions_after.empty());
  ExpectNotFoundAt(GetCurrentCsn(), key);
}

TEST_F(GDCTTxnTest, CompactionRespectsBlockingReaderSnapCsnWatermark) {
  const std::string key = MakeDeltaKey(1, 1, 49, 14, 1);
  const std::string sentinel_key = MakeDeltaKey(1, 1, 49, 1400, 1);
  constexpr Xid kBaselineXid = 15;
  constexpr Xid kSentinelXid1 = 16;
  constexpr Xid kMergeXid = 17;
  constexpr Xid kSentinelXid2 = 18;

  const CommitSequenceNumber baseline_csn =
      CommitBaselineValue(key, "old-value", kBaselineXid);
  ASSERT_NE(baseline_csn, kInvalidCsn);
  ASSERT_NE(CommitBaselineValue(sentinel_key, "sentinel-v1", kSentinelXid1),
            kInvalidCsn);
  FlushDeltaCF();

  Transaction* txn = BeginNamedTxn(kMergeXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(TxnSetSnapshot(txn));
  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  CommitSequenceNumber merge_commit_csn = kInvalidCsn;
  ASSERT_OK(TxnCommit(txn, &merge_commit_csn));
  delete txn;
  oldest_xid_getter_.RefreshOldestXid(kMergeXid + 1);

  GetHotspotManager()->UpdateOldestActiveReaderSnapCsn(merge_commit_csn);
  ASSERT_NE(CommitBaselineValue(sentinel_key, "sentinel-v2", kSentinelXid2),
            kInvalidCsn);
  FlushDeltaCF();

  CompactDeltaCF();

  auto versions_blocked = ReadAllVersions(key);
  ASSERT_EQ(versions_blocked.size(), 1U);

  GetHotspotManager()->UpdateOldestActiveReaderSnapCsn(UINT64_MAX);
  CompactDeltaCF();

  auto versions_after = ReadAllVersions(key);
  EXPECT_TRUE(versions_after.empty());
  ExpectNotFoundAt(GetCurrentCsn(), key);
}

TEST_F(GDCTTxnTest, ReopenRecoversCommittedBarrierVisibility) {
  const std::string key = MakeDeltaKey(1, 1, 50, 15, 1);
  constexpr Xid kBaselineXid = 19;
  constexpr Xid kMergeXid = 20;

  const CommitSequenceNumber baseline_csn =
      CommitBaselineValue(key, "old-value", kBaselineXid);
  ASSERT_NE(baseline_csn, kInvalidCsn);
  const CommitSequenceNumber pre_merge_snapshot_csn = GetCurrentCsn();
  FlushDeltaCF();

  Transaction* txn = BeginNamedTxn(kMergeXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(TxnSetSnapshot(txn));
  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  CommitSequenceNumber merge_commit_csn = kInvalidCsn;
  ASSERT_OK(TxnCommit(txn, &merge_commit_csn));
  delete txn;
  oldest_xid_getter_.RefreshOldestXid(kMergeXid + 1);

  ASSERT_EQ(GetHotspotManager()->GetDeleteTable().GetAllDeleteRecords().size(),
            1U);

  ReopenWithDeltaColumnFamilyNoDelete();

  ASSERT_EQ(GetHotspotManager()->GetDeleteTable().GetAllDeleteRecords().size(),
            1U);
  auto versions = ReadAllVersions(key);
  ASSERT_EQ(versions.size(), 1U);
  ExpectReadValueAt(merge_commit_csn, key, "old-value");
  ExpectNotFoundAt(GetCurrentCsn(), key);
}

}  // namespace

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
