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
#include <string>
#include <thread>
#include <vector>

#include "delta/delta_cuid_collector.h"
#include "delta/delta_key.h"
#include "delta/hotspot_manager.h"
#include "db/delta_l0.h"
#include "db/version_edit.h"
#include "file/file_util.h"
#include "port/port.h"
#include "rocksdb/env.h"
#include "rocksdb/gaussdb/xlog_applyer.h"
#include "rocksdb/sst_file_writer.h"
#include "rocksdb/utilities/table_backup.h"
#include "rocksdb/utilities/transaction_db.h"
#include "test_util/sync_point.h"
#include "utilities/table_backup/table_backup_test_util.h"
#include "utilities/transactions/gaussdb/gaussdb_txn.h"
#include "utilities/transactions/gaussdb/gaussdb_txn_db.h"
#include "utilities/transactions/gaussdb/utils/all_versions_iterator_impl.h"
#include "utilities/transactions/transaction_test.h"

namespace ROCKSDB_NAMESPACE {

namespace {

class TestBackupSourceLease final : public GaussdbTableBackupSourceLease {
 public:
  ~TestBackupSourceLease() override {
    if (on_destroy) on_destroy();
  }
  Status Revalidate() const override {
    return on_revalidate ? on_revalidate() : Status::OK();
  }
  Status SnapshotAcquired(SequenceNumber sequence) override {
    return on_snapshot ? on_snapshot(sequence) : Status::OK();
  }
  std::function<void()> on_destroy;
  std::function<Status()> on_revalidate;
  std::function<Status(SequenceNumber)> on_snapshot;
};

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

std::string EncodeGDCTRefsForTest(
    std::vector<std::pair<uint64_t, SequenceNumber>> refs) {
  std::sort(refs.begin(), refs.end(), [](const auto& lhs, const auto& rhs) {
    return lhs.first < rhs.first;
  });
  const uint32_t count = static_cast<uint32_t>(refs.size());
  constexpr size_t kEntrySize = sizeof(uint64_t) + sizeof(SequenceNumber);
  std::string encoded(sizeof(count) + refs.size() * kEntrySize, '\0');
  char* output = &encoded[0];
  memcpy(output, &count, sizeof(count));
  output += sizeof(count);
  for (const auto& ref : refs) {
    memcpy(output, &ref.first, sizeof(ref.first));
    output += sizeof(ref.first);
    memcpy(output, &ref.second, sizeof(ref.second));
    output += sizeof(ref.second);
  }
  return encoded;
}

class FixedGDCTPropertyCollector : public TablePropertiesCollector {
 public:
  explicit FixedGDCTPropertyCollector(std::string encoded_refs)
      : encoded_refs_(std::move(encoded_refs)) {}

  Status AddUserKey(const Slice&, const Slice&, EntryType, SequenceNumber,
                    uint64_t) override {
    return Status::OK();
  }

  Status Finish(UserCollectedProperties* properties) override {
    (*properties)[kGDCTCUIDsPropertyKey] = encoded_refs_;
    return Status::OK();
  }

  const char* Name() const override { return "FixedGDCTPropertyCollector"; }

  UserCollectedProperties GetReadableProperties() const override { return {}; }

 private:
  std::string encoded_refs_;
};

class FixedGDCTPropertyCollectorFactory
    : public TablePropertiesCollectorFactory {
 public:
  explicit FixedGDCTPropertyCollectorFactory(std::string encoded_refs)
      : encoded_refs_(std::move(encoded_refs)) {}

  TablePropertiesCollector* CreateTablePropertiesCollector(
      TablePropertiesCollectorFactory::Context) override {
    return new FixedGDCTPropertyCollector(encoded_refs_);
  }

  const char* Name() const override {
    return "FixedGDCTPropertyCollectorFactory";
  }

 private:
  std::string encoded_refs_;
};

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

    using namespace std::placeholders;
    WriteToXlogFunc write_to_xlog_func =
        std::bind(&MockXlog::WriteToXlog, &xlog_, _1, _2, _3, _4, _5, _6);
    options.write_manifest_to_xlog = true;
    options.write_to_xlog_func = write_to_xlog_func;
    options.xlog_db_id = 1;

    ReopenWithDeltaColumnFamily();
    EXPECT_OK(DestroyDir(env, dbname + "/table-backups"));
  }

  ~GDCTTxnTest() override {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    EXPECT_OK(DestroyDir(env, dbname + "/table-backups"));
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

  void OpenDeltaColumnFamilyNoDelete(bool disable_delta_auto_compactions =
                                         false) {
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

  void CleanupHotspotDataDir() {
    const std::string hotspot_dir = dbname + "/hotspot_data";
    DestroyDir(options.env, hotspot_dir).PermitUncheckedError();
  }

  CommitSequenceNumber GetCurrentCsn() const { return csn_.load(); }

  GaussdbTableBackupProviderOptions BackupProviderOptions(
      GaussdbTableBackupProtection mode,
      std::function<void(TestBackupSourceLease*)> configure = {}) {
    GaussdbTableBackupProviderOptions result;
    result.protection = mode;
    result.acquire_source =
        [this, configure](
            const DefaultTableBackupRuntimeRequest& request,
            std::unique_ptr<GaussdbTableBackupSourceLease>* output) {
          auto lease = std::make_unique<TestBackupSourceLease>();
          lease->read_options = GetReadOptions();
          for (const auto& scope : request.scopes) {
            if (scope.mode != TableBackupSelectionMode::kExplicit) {
              return Status::NotSupported("test has no authoritative catalog");
            }
            for (const auto& table : scope.tables) {
              lease->targets.push_back(
                  {scope.column_family, table, "test-schema"});
            }
          }
          if (configure) configure(lease.get());
          *output = std::move(lease);
          return Status::OK();
        };
    return result;
  }

  CommitSequenceNumber CommitBackupDefaultValue(const std::string& key,
                                                const std::string& value,
                                                Xid xid) {
    std::unique_ptr<Transaction> txn(BeginNamedTxn(xid));
    EXPECT_OK(txn->Put(handles_[0], key.substr(0, 16), value));
    return CommitTxnAndRefreshOldestXid(txn.get(), xid);
  }

  void ExpectBackupDefaultValue(const std::string& key,
                                const std::string& value) {
    std::unique_ptr<Transaction> reader(
        db->BeginTransaction(WriteOptions(), TransactionOptions()));
    std::string actual;
    ASSERT_OK(
        reader->Get(GetReadOptions(), handles_[0], key.substr(0, 16), &actual));
    ASSERT_EQ(actual, value);
  }

  DefaultTableBackupRuntimeRequest BackupRequest(const std::string& id) {
    DefaultTableBackupRuntimeRequest request;
    request.options.backup_root = dbname + "/table-backups";
    request.options.backup_id = id;
    request.scopes.push_back({TableBackupColumnFamily::kDefault,
                              TableBackupSelectionMode::kExplicit,
                              {{1, 1}}});
    return request;
  }

  DefaultTableBackupRequest SimpleBackupRequest(const std::string& id) {
    DefaultTableBackupRequest request;
    request.backup_root = dbname + "/table-backups";
    request.backup_id = id;
    request.tables = {{1, 1}};
    return request;
  }

  GaussdbTableBackupContext SimpleBackupContext() const {
    const ReadOptions read = GetReadOptions();
    return {read.snapshot_csn, read.xmin};
  }

  Status RestoreSimpleBackup(
      const TableBackupResult& backup,
      const std::vector<TableBackupTableIdentity>& tables,
      std::unique_ptr<DB>* target) {
    // A separate plain DB, not the source transaction/XLOG environment.
    Options target_options;
    target_options.create_if_missing = true;
    target_options.error_if_exists = true;
    target_options.disable_auto_compactions = true;
    target_options.delta_options.enable_gdct = false;
    const Options source_options = db->GetOptions(handles_[0]);
    target_options.comparator = source_options.comparator;
    target_options.merge_operator = source_options.merge_operator;
    target_options.table_factory = source_options.table_factory;
    DB* raw = nullptr;
    Status s = DB::Open(target_options, backup.backup_dir + "-restored", &raw);
    target->reset(raw);
    if (!s.ok()) return s;
    TableRestoreOptions restore;
    restore.backup_dir = backup.backup_dir;
    restore.tables = tables;
    return TableBackupEngine::Restore(target->get(), restore, nullptr);
  }

  CommitSequenceNumber GetNextCsn() { return csn_.fetch_add(1); }

  Status TxnSetSnapshot(Transaction* txn) {
    txn->SetSnapshot();
    return txn->SetCsnForValidation(GetCurrentCsn());
  }

  // Simulate delta merge scan completion: set the snapshot CSN barrier.
  // In real flow this is the merge scan's visibility CSN lower bound.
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

  void CommitDeltaBatch(
      const std::vector<std::pair<std::string, std::string>>& entries,
      Xid xid) {
    ASSERT_FALSE(entries.empty());
    TransactionOptions txn_options;
    // Preserve one logical Delta batch through commit so its subsequent flush
    // has the same L0 boundary as the partition workload being exercised.
    txn_options.write_batch_flush_threshold = 0;
    Transaction* txn =
        db->BeginTransaction(WriteOptions(), txn_options);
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
        ((first_fence_lsn + kLsnMappingRangeSize - 1) /
         kLsnMappingRangeSize) *
        kLsnMappingRangeSize;
    const Xid fence_xid = NextOldestLsnFenceXid(xid);
    Transaction* txn = BeginNamedTxn(fence_xid);
    ASSERT_NE(txn, nullptr);
    for (SequenceNumber index = 0; index < target_lsn - current_lsn; ++index) {
      ASSERT_OK(txn->Put(
          handles_[0], "gdct-oldest-lsn-fence-" + std::to_string(fence_xid) +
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
        "VersionSet::ProcessManifestWrites:AfterSyncManifest",
        [](void* arg) {
          ASSERT_NE(arg, nullptr);
          auto* status = static_cast<IOStatus*>(arg);
          ASSERT_OK(*status);
          *status = IOStatus::IOError("Injected manifest sync failure");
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

  Status IngestStrictExternalDeltaSstWithProperty(
      const std::string& file_suffix,
      const std::vector<std::pair<std::string, std::string>>& entries,
      std::string encoded_refs) {
    if (entries.empty()) {
      return Status::InvalidArgument("test external SST entries are empty");
    }
    const std::string file_path =
        dbname + "/strict-gdct-" + file_suffix + ".sst";
    Options writer_options = options;
    writer_options.table_properties_collector_factories.clear();
    writer_options.table_properties_collector_factories.emplace_back(
        std::make_shared<FixedGDCTPropertyCollectorFactory>(
            std::move(encoded_refs)));
    SstFileWriter writer(EnvOptions(), writer_options,
                         static_cast<ColumnFamilyHandle*>(nullptr));
    Status s = writer.Open(file_path);
    if (!s.ok()) return s;
    for (const auto& entry : entries) {
      s = writer.Put(entry.first, entry.second);
      if (!s.ok()) return s;
    }
    s = writer.Finish();
    if (!s.ok()) return s;

    IngestExternalFileArg arg;
    arg.column_family = delta_cf_;
    arg.external_files = {file_path};
    arg.options.allow_global_seqno = false;
    arg.options.allow_blocking_flush = false;
    arg.options.write_global_seqno = false;
    arg.options.require_gdct_file_refs = true;
    return db->IngestExternalFiles({arg});
  }

  std::map<SequenceNumber, CommitSequenceNumber> ReadAllVersions(
      const std::string& key, bool ignore_range_deletions = false) {
    std::map<SequenceNumber, CommitSequenceNumber> versions;
    ReadOptions read_options;
    read_options.ignore_range_deletions = ignore_range_deletions;
    read_options.xmin = oldest_xid_getter_.GetOldestXid();
    AllVersionsIterator* iter = db->GetAllVersionsForDelta(read_options, delta_cf_);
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
  EXPECT_TRUE(table.ShouldDropDuringCompaction(
      key, /*row_csn=*/40, /*oldest_sequence_number=*/101));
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

TEST_F(GDCTTxnTest, PendingBarrierDoesNotHideSelfPointReadBeforeCommit) {
  const std::string key = MakeDeltaKey(1, 1, 42, 7, 1);
  ASSERT_NE(GetHotspotManager(), nullptr);

  ASSERT_NE(CommitBaselineValue(key, "old-value", /*xid=*/1), kInvalidCsn);

  Transaction* txn = BeginNamedTxn(/*xid=*/2);
  ASSERT_NE(txn, nullptr);

  ASSERT_OK(TxnSetSnapshot(txn));
  SimulateMergeScanBarrier(txn);

  const ReadOptions roptions = GetReadOptionsAt(GetCurrentCsn());

  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  // Pending barrier does NOT enter shared GDCT table, and merge txns do not
  // rely on self-read hiding before commit.
  ASSERT_TRUE(GetHotspotManager()
                  ->GetDeleteTable()
                  .GetAllCommittedBarriers()
                  .empty());

  std::string value;
  Status s = txn->Get(roptions, delta_cf_, key, &value);
  ASSERT_OK(s);
  ASSERT_EQ(value, "old-value");

  ASSERT_OK(txn->Rollback());
  delete txn;
}

TEST_F(GDCTTxnTest, PendingBarrierDoesNotHideSelfIteratorReadBeforeCommit) {
  const std::string key = MakeDeltaKey(1, 1, 43, 8, 1);

  ASSERT_NE(CommitBaselineValue(key, "old-value", /*xid=*/1), kInvalidCsn);

  Transaction* txn = BeginNamedTxn(/*xid=*/2);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(TxnSetSnapshot(txn));
  SimulateMergeScanBarrier(txn);

  ReadOptions roptions = GetReadOptionsAt(GetCurrentCsn());

  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  Iterator* iter = txn->GetIterator(roptions, delta_cf_);
  ASSERT_NE(iter, nullptr);
  iter->Seek(key);
  ASSERT_TRUE(iter->Valid()) << iter->status().ToString();
  ASSERT_EQ(iter->key().ToString(), key);
  ASSERT_EQ(iter->value().ToString(), "old-value");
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
  SimulateMergeScanBarrier(txn);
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
  SimulateMergeScanBarrier(txn);

  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  ASSERT_OK(txn->Rollback());
  delete txn;
  oldest_xid_getter_.RefreshOldestXid(kRollbackXid + 1);

  // After rollback, no barrier published.
  ASSERT_TRUE(GetHotspotManager()
                  ->GetDeleteTable()
                  .GetAllCommittedBarriers()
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

  Transaction* txn = BeginNamedTxn(kMergeXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(TxnSetSnapshot(txn));
  SimulateMergeScanBarrier(txn);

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
      GetHotspotManager()->GetDeleteTable().GetAllCommittedBarriers();
  ASSERT_EQ(records.size(), 1U);
  EXPECT_EQ(records[0].key.cuid, gdct_key.cuid);
  EXPECT_EQ(records[0].publish_csn, merge_commit_csn);
  EXPECT_GT(records[0].scan_min_csn, 0U);
  EXPECT_GT(records[0].publish_lsn, 0U);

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
  SimulateMergeScanBarrier(txn);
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

  Transaction* txn = BeginNamedTxn(kMergeXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(TxnSetSnapshot(txn));
  SimulateMergeScanBarrier(txn);

  ReadOptions roptions = GetReadOptionsAt(GetCurrentCsn());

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
  SimulateMergeScanBarrier(txn_a);
  ASSERT_OK(txn_a->Delete(delta_cf_, key_a));
  ASSERT_OK(txn_a->FlushWriteBufferToDB());
  ASSERT_OK(txn_a->Put(delta_cf_, key_a, "row-a-v2"));
  ASSERT_OK(txn_a->FlushWriteBufferToDB());

  ASSERT_OK(txn_b->Put(delta_cf_, key_b, "row-b-v1"));
  ASSERT_OK(TxnSetSnapshot(txn_b));
  SimulateMergeScanBarrier(txn_b);
  ASSERT_OK(txn_b->Delete(delta_cf_, key_b));
  ASSERT_OK(txn_b->FlushWriteBufferToDB());
  ASSERT_OK(txn_b->Put(delta_cf_, key_b, "row-b-v2"));
  ASSERT_OK(txn_b->FlushWriteBufferToDB());

  ExpectNotFoundAt(GetCurrentCsn(), key_a);
  ExpectNotFoundAt(GetCurrentCsn(), key_b);
  ExpectTxnReadValueAt(txn_b, GetCurrentCsn(), key_b, "row-b-v2");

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
  SimulateMergeScanBarrier(txn_a);
  ASSERT_OK(txn_a->Delete(delta_cf_, key_a));
  ASSERT_OK(txn_a->FlushWriteBufferToDB());
  ASSERT_OK(txn_a->Put(delta_cf_, key_a, "row-a-v2"));
  ASSERT_OK(txn_a->FlushWriteBufferToDB());

  ASSERT_OK(txn_b->Put(delta_cf_, key_b, "row-b-v1"));
  ASSERT_OK(TxnSetSnapshot(txn_b));
  SimulateMergeScanBarrier(txn_b);
  ASSERT_OK(txn_b->Delete(delta_cf_, key_b));
  ASSERT_OK(txn_b->FlushWriteBufferToDB());

  const CommitSequenceNumber commit_a_csn =
      CommitTxnAndRefreshOldestXid(txn_a, kTxnAXid);
  delete txn_a;
  ASSERT_NE(commit_a_csn, kInvalidCsn);

  const auto records =
      GetHotspotManager()->GetDeleteTable().GetAllCommittedBarriers();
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

TEST_F(GDCTTxnTest, ReopenKeepsPostBarrierReadVisibilityWithRecoveredCsn) {
  const std::string key = MakeDeltaKey(1, 1, 71, 1, 1);
  constexpr Xid kTxnXid = 43;

  Transaction* txn = BeginNamedTxn(kTxnXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(txn->Put(delta_cf_, key, "row-v1"));
  ASSERT_OK(TxnSetSnapshot(txn));
  SimulateMergeScanBarrier(txn);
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
    if (s.ok()) txn->SetSnapshot();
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
      GetHotspotManager()->GetDeleteTable().GetAllCommittedBarriers();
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
    // This tests transaction isolation, not zero-wait lock admission. The
    // fixture's 0 ms default can fail on a transient lock-manager mutex even
    // when the two CUIDs do not conflict.
    txn->SetLockTimeout(1000);
    Status s = txn->SetName(std::to_string(xid));
    if (s.ok()) txn->SetSnapshot();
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
    txn->SetLockTimeout(1000);
    Status s = txn->SetName(std::to_string(xid));
    if (s.ok()) txn->SetSnapshot();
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
  SimulateMergeScanBarrier(txn);
  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  CommitSequenceNumber delete_commit_csn = kInvalidCsn;
  ASSERT_OK(TxnCommit(txn, &delete_commit_csn));
  delete txn;
  oldest_xid_getter_.RefreshOldestXid(kDeleteXid + 1);

  ASSERT_TRUE(GetHotspotManager()->GetDeleteTable().GetAllCommittedBarriers().empty());
  ExpectReadValueAt(pre_delete_snapshot_csn, key, "old-value");
  ExpectNotFoundAt(GetCurrentCsn(), key);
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
  SimulateMergeScanBarrier(txn);
  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  CommitSequenceNumber merge_commit_csn = kInvalidCsn;
  ASSERT_OK(TxnCommit(txn, &merge_commit_csn));
  delete txn;
  oldest_xid_getter_.RefreshOldestXid(kMergeXid + 1);

  CheckpointColumnFamilies();
  ReopenWithDeltaColumnFamilyNoDelete();

  ASSERT_EQ(GetHotspotManager()->GetDeleteTable().GetAllCommittedBarriers().size(),
            1U);
  ExpectReadValueAt(pre_merge_snapshot_csn, key, "old-value");
  ExpectReadValueAt(merge_commit_csn, key, "old-value");
  ExpectNotFoundAt(GetCurrentCsn(), key);
}

TEST_F(GDCTTxnTest,
       CompactionPreservesLogicalVisibilityWithPostBarrierVersion) {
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
  SimulateMergeScanBarrier(txn);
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
  AdvanceOldestLsnPast(kSentinelXid2);
  const auto barriers_before_compaction =
      GetHotspotManager()->GetDeleteTable().GetAllCommittedBarriers();
  ASSERT_EQ(barriers_before_compaction.size(), 1U);
  ASSERT_GT(static_cast<GaussdbTxnDB*>(db)->GetOldestSequenceNumber(
                /*calc=*/true),
            barriers_before_compaction[0].publish_lsn);

  CompactDeltaCF();

  const auto versions_after = ReadAllVersions(key);
  ASSERT_GE(versions_after.size(), 1U);
  ASSERT_LE(versions_after.size(), 2U);
  bool saw_post_barrier_version = false;
  for (const auto& version : versions_after) {
    if (version.second == commit_csn ||
        version.second == COMMITSEQNO_FROZEN) {
      saw_post_barrier_version = true;
      break;
    }
  }
  EXPECT_TRUE(saw_post_barrier_version);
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
      GetHotspotManager()->GetDeleteTable().GetAllCommittedBarriers();
  ASSERT_EQ(records.size(), 1U);
  EXPECT_EQ(records[0].key.cuid, ExtractGDCTKeyOrDie(committed_key).cuid);
  ExpectReadValueAt(GetCurrentCsn(), committed_key, "row-a-v2");
  ExpectNotFoundAt(GetCurrentCsn(), rollback_key);
}

TEST_F(GDCTTxnTest, CommitBarrierIsScopedByCUIDAcrossTableIds) {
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
  SimulateMergeScanBarrier(txn);
  ASSERT_OK(txn->Delete(delta_cf_, table1_key));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  ASSERT_NE(CommitTxnAndRefreshOldestXid(txn, kMergeXid), kInvalidCsn);
  delete txn;

  const auto records =
      GetHotspotManager()->GetDeleteTable().GetAllCommittedBarriers();
  ASSERT_EQ(records.size(), 1U);
  EXPECT_EQ(records[0].key.cuid, 83U);

  ExpectNotFoundAt(GetCurrentCsn(), table1_key);
  ExpectNotFoundAt(GetCurrentCsn(), table2_key);
}

TEST_F(GDCTTxnTest, CommitBarrierIsScopedByCUIDAcrossDbids) {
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
  SimulateMergeScanBarrier(txn);
  ASSERT_OK(txn->Delete(delta_cf_, db1_key));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  ASSERT_NE(CommitTxnAndRefreshOldestXid(txn, kMergeXid), kInvalidCsn);
  delete txn;

  const auto records =
      GetHotspotManager()->GetDeleteTable().GetAllCommittedBarriers();
  ASSERT_EQ(records.size(), 1U);
  EXPECT_EQ(records[0].key.cuid, 90U);

  ExpectNotFoundAt(GetCurrentCsn(), db1_key);
  ExpectNotFoundAt(GetCurrentCsn(), db2_key);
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
  SimulateMergeScanBarrier(txn);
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
  SimulateMergeScanBarrier(txn);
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

TEST_F(GDCTTxnTest, StrictSequenceZeroIngestPersistsGDCTFileRefs) {
  const std::string key_a = MakeDeltaKey(1, 1, 880, 1, 1);
  const std::string key_b = MakeDeltaKey(1, 1, 881, 1, 1);
  const GDCTKey gdct_key_a = ExtractGDCTKeyOrDie(key_a);
  const GDCTKey gdct_key_b = ExtractGDCTKeyOrDie(key_b);
  const std::string file_path = dbname + "/strict-sequence-zero.sst";

  Options writer_options = options;
  writer_options.table_properties_collector_factories.emplace_back(
      std::make_shared<DeltaCUIDCollectorFactory>());
  SstFileWriter writer(EnvOptions(), writer_options,
                       static_cast<ColumnFamilyHandle*>(nullptr));
  ASSERT_OK(writer.Open(file_path));
  ASSERT_OK(writer.Put(key_a, "row-a"));
  ASSERT_OK(writer.Put(key_b, "row-b"));
  ASSERT_OK(writer.Finish());

  IngestExternalFileArg arg;
  arg.column_family = delta_cf_;
  arg.external_files = {file_path};
  arg.options.allow_global_seqno = false;
  arg.options.allow_blocking_flush = false;
  arg.options.write_global_seqno = false;
  arg.options.require_gdct_file_refs = true;
  const SequenceNumber sequence_before_ingest = db->GetLatestSequenceNumber();
  ASSERT_OK(db->IngestExternalFiles({arg}));
  EXPECT_EQ(db->GetLatestSequenceNumber(), sequence_before_ingest);

  EXPECT_EQ(GetHotspotManager()->GetDeleteTable().GetRefCount(gdct_key_a), 1);
  EXPECT_EQ(GetHotspotManager()->GetDeleteTable().GetRefCount(gdct_key_b), 1);
  ASSERT_NE(GetDeltaColumnFamilyData(), nullptr);
  ASSERT_NE(GetDeltaColumnFamilyData()->gdct_manifest_table(), nullptr);
  EXPECT_EQ(GetDeltaColumnFamilyData()->gdct_manifest_table()->GetRefCount(
                gdct_key_a),
            1);
  EXPECT_EQ(GetDeltaColumnFamilyData()->gdct_manifest_table()->GetRefCount(
                gdct_key_b),
            1);
  ExpectReadValueAt(GetCurrentCsn(), key_a, "row-a");
  ExpectReadValueAt(GetCurrentCsn(), key_b, "row-b");

  Transaction* merge_txn = BeginNamedTxn(/*xid=*/882);
  ASSERT_NE(merge_txn, nullptr);
  ASSERT_OK(TxnSetSnapshot(merge_txn));
  SimulateMergeScanBarrier(merge_txn);
  ASSERT_OK(merge_txn->Delete(delta_cf_, key_a));
  ASSERT_OK(merge_txn->FlushWriteBufferToDB());
  ASSERT_NE(CommitTxnAndRefreshOldestXid(merge_txn, /*xid=*/882),
            kInvalidCsn);
  delete merge_txn;
  ExpectNotFoundAt(GetCurrentCsn(), key_a);
  ExpectReadValueAt(GetCurrentCsn(), key_b, "row-b");

  CheckpointColumnFamilies();
  ReopenWithDeltaColumnFamilyNoDelete();
  EXPECT_EQ(GetHotspotManager()->GetDeleteTable().GetRefCount(gdct_key_a), 1);
  EXPECT_EQ(GetHotspotManager()->GetDeleteTable().GetRefCount(gdct_key_b), 1);
  ExpectNotFoundAt(GetCurrentCsn(), key_a);
  ExpectReadValueAt(GetCurrentCsn(), key_b, "row-b");
}

TEST_F(GDCTTxnTest, StrictIngestValidatesGDCTRefsAgainstPointKeys) {
  const std::string valid_key = MakeDeltaKey(1, 1, 882, 1, 1);

  auto expect_corruption = [&](const std::string& suffix,
                               const std::string& key,
                               std::string encoded_refs,
                               const std::string& expected_message) {
    Status s = IngestStrictExternalDeltaSstWithProperty(
        suffix, {{key, "value"}}, std::move(encoded_refs));
    ASSERT_TRUE(s.IsCorruption()) << s.ToString();
    EXPECT_NE(s.ToString().find(expected_message), std::string::npos)
        << s.ToString();
    EXPECT_TRUE(GetLiveDeltaFileNumbers().empty());
  };

  expect_corruption("empty-refs", valid_key, EncodeGDCTRefsForTest({}),
                    "empty gdct_cuids references");
  expect_corruption("mismatched-refs", valid_key,
                    EncodeGDCTRefsForTest({{999, 0}}),
                    "do not match its gdct_cuids references");
  expect_corruption("nonzero-min-seq", valid_key,
                    EncodeGDCTRefsForTest({{882, 7}}),
                    "sequence-zero gdct_cuids references");
  expect_corruption("invalid-key", "not-a-delta-key",
                    EncodeGDCTRefsForTest({{882, 0}}), "invalid delta key");
}

TEST_F(GDCTTxnTest, BackupReadViewPinsDefaultSnapshotAndRejectsDelta) {
  const std::string key = MakeDeltaKey(1, 1, 890, 1, 1).substr(0, 16);
  ASSERT_NE(CommitBackupDefaultValue(key, "baseline", 890), kInvalidCsn);
  std::unique_ptr<Transaction> backup_txn(BeginNamedTxn(891));
  ASSERT_OK(TxnSetSnapshot(backup_txn.get()));
  const ReadOptions read = GetReadOptions();
  ReadOptions bad = read;
  ++bad.snapshot_csn;
  std::unique_ptr<TableBackupReadView> view;
  ASSERT_TRUE(NewGaussdbTableBackupReadView(db, backup_txn.get(), bad, &view)
                  .IsInvalidArgument());
  ASSERT_OK(NewGaussdbTableBackupReadView(db, backup_txn.get(), read, &view));
  std::unique_ptr<Transaction> writer(BeginNamedTxn(892));
  ASSERT_OK(writer->Put(handles_[0], key, "later"));
  ASSERT_OK(writer->CommitWithCsn(GetNextCsn()));
  std::unique_ptr<Iterator> iter;
  ASSERT_OK(view->NewIterator(handles_[0], read, &iter));
  iter->Seek(key);
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key().ToString(), key);
  ASSERT_EQ(iter->value().ToString(), "baseline");
  iter->Next();
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
  std::unique_ptr<Iterator> rejected;
  const Status status = view->NewIterator(delta_cf_, read, &rejected);
  ASSERT_TRUE(
      status.IsInvalidArgument() ||
      (status.ok() && rejected && rejected->status().IsInvalidArgument()));
  ASSERT_OK(view->Revalidate());
  ASSERT_OK(backup_txn->SetCsnForValidation(read.snapshot_csn + 1));
  ASSERT_TRUE(view->Revalidate().IsInvalidArgument());
}

TEST_F(GDCTTxnTest, LocalBackupProviderBlocksPublicationThroughFinalDirectory) {
  const std::string key = MakeDeltaKey(1, 1, 890, 1, 1).substr(0, 16);
  std::unique_ptr<Transaction> initial(BeginNamedTxn(890));
  ASSERT_OK(initial->Put(handles_[0], key.substr(0, 16), "cudesc-value"));
  ASSERT_NE(CommitTxnAndRefreshOldestXid(initial.get(), 890), kInvalidCsn);
  initial.reset();
  auto request = BackupRequest("local-publication");
  std::promise<void> waiting;
  auto waiting_future = waiting.get_future();
  std::future<Status> writer;
  bool released_after_publish = false;
  bool first_snapshot = true;
  SyncPoint::GetInstance()->SetCallBack(
      "GaussdbTxnDB::BackupPublication:Waiting",
      [&](void*) { waiting.set_value(); });
  SyncPoint::GetInstance()->EnableProcessing();
  auto provider_options = BackupProviderOptions(
      GaussdbTableBackupProtection::kLocalConservative,
      [&](TestBackupSourceLease* lease) {
        lease->on_destroy = [&] {
          released_after_publish =
              env->FileExists(request.options.backup_root + "/" +
                              request.options.backup_id)
                  .ok();
        };
        lease->on_snapshot = [&](SequenceNumber) {
          if (!first_snapshot) return Status::OK();
          first_snapshot = false;
          writer = std::async(std::launch::async, [&] {
            std::unique_ptr<Transaction> txn(BeginNamedTxn(891));
            Status s =
                txn->Put(handles_[0],
                         MakeDeltaKey(1, 1, 891, 1, 1).substr(0, 16), "late");
            return s.ok() ? txn->CommitWithCsn(GetNextCsn()) : s;
          });
          return waiting_future.wait_for(std::chrono::seconds(5)) ==
                         std::future_status::ready
                     ? Status::OK()
                     : Status::TimedOut("writer did not enter gate");
        };
      });
  std::unique_ptr<TableBackupContextProvider> provider;
  ASSERT_OK(
      NewGaussdbTableBackupContextProvider(db, provider_options, &provider));
  TableBackupResult result;
  Status backup = TableBackupEngine::CreateForDefaultTablesAtRuntime(
      db, handles_[0], provider.get(), request, &result);
  Status write =
      writer.valid() ? writer.get() : Status::Aborted("writer not started");
  ASSERT_OK(backup);
  ASSERT_OK(write);
  EXPECT_TRUE(released_after_publish);
  EXPECT_EQ(result.entry_count, 1U);
  EXPECT_EQ(result.column_family_count, 1U);

  // A second request must capture a new S and include the completed writer.
  TableBackupResult second;
  ASSERT_OK(TableBackupEngine::CreateForDefaultTablesAtRuntime(
      db, handles_[0], provider.get(), BackupRequest("local-second"), &second));
  EXPECT_GT(second.snapshot_sequence, result.snapshot_sequence);
  EXPECT_EQ(second.entry_count, 2U);
}

TEST_F(GDCTTxnTest, UpstreamBackupProviderAllowsWritesAndPinsLocalHistory) {
  const std::string key = MakeDeltaKey(1, 1, 892, 1, 1).substr(0, 16);
  ASSERT_NE(CommitBackupDefaultValue(key, "baseline", 892), kInvalidCsn);
  auto* csnlog = static_cast_with_check<GaussdbTxnDB>(db)->TEST_GetCsnLog();
  SequenceNumber original_truncate = csnlog->GetTruncateLsn();
  // This fixture stands in for an upstream lease: oldest xid stays fixed,
  // and the only later commit gets CSN >= the acquired C.
  auto opts = BackupProviderOptions(
      GaussdbTableBackupProtection::kUpstreamManaged,
      [&](TestBackupSourceLease* lease) {
        lease->on_snapshot = [&](SequenceNumber) {
          csnlog->EnableCsnlogTruncate(true);
          csnlog->TruncateCSNLOG(original_truncate + 1);
          if (csnlog->GetTruncateLsn() != original_truncate) {
            return Status::Aborted("backup CSNLog pin was revoked");
          }
          std::unique_ptr<Transaction> txn(BeginNamedTxn(893));
          Status s = txn->Put(
              handles_[0], MakeDeltaKey(1, 1, 893, 1, 1).substr(0, 16), "late");
          return s.ok() ? txn->CommitWithCsn(GetNextCsn()) : s;
        };
      });
  std::unique_ptr<TableBackupContextProvider> provider;
  ASSERT_OK(NewGaussdbTableBackupContextProvider(db, opts, &provider));
  TableBackupResult result;
  ASSERT_OK(TableBackupEngine::CreateForDefaultTablesAtRuntime(
      db, handles_[0], provider.get(), BackupRequest("upstream"), &result));
  EXPECT_EQ(result.entry_count, 1U);
}

TEST_F(GDCTTxnTest, ExternalBackupGuaranteesDoNotRequireCustomLeaseClass) {
  // No concurrent writers or DDL; this fixture maintains the real C/xmin
  // prerequisites externally for the whole call, without a token API.
  ASSERT_NE(CommitBackupDefaultValue(MakeDeltaKey(1, 1, 913, 1, 1),
                                     "default-value", 913),
            kInvalidCsn);
  GaussdbTableBackupProviderOptions provider_options;
  provider_options.protection = GaussdbTableBackupProtection::kUpstreamManaged;
  provider_options.acquire_source =
      [&](const DefaultTableBackupRuntimeRequest& request,
          std::unique_ptr<GaussdbTableBackupSourceLease>* out) {
        auto source = std::make_unique<GaussdbTableBackupSourceLease>();
        source->read_options = GetReadOptions();
        for (const auto& table : request.tables) {
          source->targets.push_back(
              {TableBackupColumnFamily::kDefault, table, ""});
        }
        *out = std::move(source);
        return Status::OK();
      };
  std::unique_ptr<TableBackupContextProvider> provider;
  ASSERT_OK(
      NewGaussdbTableBackupContextProvider(db, provider_options, &provider));
  auto request = BackupRequest("externally-protected");
  request.scopes.clear();
  request.tables = {{1, 1}};
  TableBackupResult result;
  ASSERT_OK(TableBackupEngine::CreateForDefaultTablesAtRuntime(
      db, handles_[0], provider.get(), request, &result));
  ASSERT_EQ(result.entry_count, 1U);
  ASSERT_EQ(result.files.size(), result.file_count + 1);
}

TEST_F(GDCTTxnTest, SimpleBackupPreservesSuppliedCsnAcrossLaterCommits) {
  const std::string key = MakeDeltaKey(1, 1, 930, 1, 1).substr(0, 16);
  const std::string late_key = MakeDeltaKey(1, 1, 931, 1, 1).substr(0, 16);
  ASSERT_NE(CommitBackupDefaultValue(key, "at-requested-view", 930),
            kInvalidCsn);
  const GaussdbTableBackupContext context = SimpleBackupContext();

  // The upstream view predates this transaction. Keep its xmin/history valid;
  // a fresh physical snapshot must NOT replace the supplied logical boundary.
  std::unique_ptr<Transaction> writer(BeginNamedTxn(931));
  ASSERT_OK(writer->Put(handles_[0], key, "after-requested-view"));
  ASSERT_OK(writer->Put(handles_[0], late_key, "not-visible-at-C"));
  ASSERT_OK(writer->CommitWithCsn(GetNextCsn()));
  writer.reset();

  TableBackupResult first;
  ASSERT_OK(TableBackupEngine::Backup(
      db, SimpleBackupRequest("simple-old-view"), context, &first));
  ASSERT_EQ(first.snapshot_csn, context.snapshot_csn);
  ASSERT_EQ(first.xmin, context.xmin);
  ASSERT_EQ(first.entry_count, 1U);
  std::unique_ptr<DB> target;
  ASSERT_OK(RestoreSimpleBackup(first, {}, &target));
  std::string value;
  ASSERT_OK(target->Get(ReadOptions(), key, &value));
  ASSERT_EQ(value, "at-requested-view");
  ASSERT_TRUE(target->Get(ReadOptions(), late_key, &value).IsNotFound());
  target.reset();

  std::unique_ptr<Transaction> next_writer(BeginNamedTxn(932));
  ASSERT_OK(next_writer->Put(handles_[0], key, "next-request-view"));
  ASSERT_OK(next_writer->CommitWithCsn(GetNextCsn()));
  next_writer.reset();
  TableBackupResult second;
  const auto next_context = SimpleBackupContext();
  ASSERT_OK(TableBackupEngine::Backup(
      db, SimpleBackupRequest("simple-new-view"), next_context, &second));
  ASSERT_GT(second.snapshot_sequence, first.snapshot_sequence);
  ASSERT_EQ(second.snapshot_csn, next_context.snapshot_csn);
  ASSERT_EQ(second.entry_count, 2U);
  ASSERT_OK(RestoreSimpleBackup(second, {}, &target));
  ASSERT_OK(target->Get(ReadOptions(), key, &value));
  ASSERT_EQ(value, "next-request-view");
  ASSERT_OK(target->Get(ReadOptions(), late_key, &value));
  ASSERT_EQ(value, "not-visible-at-C");
}

TEST_F(GDCTTxnTest, SimpleBackupAllowsPublicationAndBackgroundFlush) {
  const std::string key = MakeDeltaKey(1, 1, 933, 1, 1).substr(0, 16);
  const std::string late_key = MakeDeltaKey(1, 1, 934, 1, 1).substr(0, 16);
  ASSERT_NE(CommitBackupDefaultValue(key, "before", 933), kInvalidCsn);
  const auto context = SimpleBackupContext();
  auto* csnlog = static_cast_with_check<GaussdbTxnDB>(db)->TEST_GetCsnLog();
  const SequenceNumber truncate_before = csnlog->GetTruncateLsn();
  std::future<Status> writer;
  bool write_and_flush_completed_during_backup = false;
  SyncPoint::GetInstance()->SetCallBack(
      "TableBackup::Create:BeforePublish", [&](void*) {
        csnlog->EnableCsnlogTruncate(true);
        csnlog->TruncateCSNLOG(truncate_before + 1);
        EXPECT_EQ(csnlog->GetTruncateLsn(), truncate_before);
        writer = std::async(std::launch::async, [&] {
          std::unique_ptr<Transaction> txn(BeginNamedTxn(934));
          Status s = txn->Put(handles_[0], late_key, "during-backup");
          if (s.ok()) s = txn->CommitWithCsn(GetNextCsn());
          if (s.ok()) s = db->Flush(FlushOptions(), handles_[0]);
          return s;
        });
        // If the facade regresses to local protection, release the checkpoint
        // after this timeout so the failure does not deadlock the test suite.
        write_and_flush_completed_during_backup =
            writer.wait_for(std::chrono::seconds(5)) ==
            std::future_status::ready;
      });
  SyncPoint::GetInstance()->EnableProcessing();
  TableBackupResult result;
  const Status backup = TableBackupEngine::Backup(
      db, SimpleBackupRequest("simple-online"), context, &result);
  const Status write =
      writer.valid() ? writer.get() : Status::Aborted("writer not started");
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_OK(backup);
  ASSERT_OK(write);
  ASSERT_TRUE(write_and_flush_completed_during_backup);
  ASSERT_EQ(result.entry_count, 1U);
  csnlog->TruncateCSNLOG(truncate_before + 1);
  ASSERT_EQ(csnlog->GetTruncateLsn(), truncate_before + 1);

  std::unique_ptr<DB> target;
  ASSERT_OK(RestoreSimpleBackup(result, {}, &target));
  std::string value;
  ASSERT_OK(target->Get(ReadOptions(), key, &value));
  ASSERT_EQ(value, "before");
  ASSERT_TRUE(target->Get(ReadOptions(), late_key, &value).IsNotFound());
}

TEST_F(GDCTTxnTest,
       SimpleBackupUsesCompleteMapAndRestoresSelectedDatabaseTable) {
  const std::string first_key = MakeDeltaKey(1, 1, 935, 1, 1).substr(0, 16);
  const std::string second_key = MakeDeltaKey(2, 1, 936, 1, 1).substr(0, 16);
  ASSERT_NE(CommitBackupDefaultValue(first_key, "database-1", 935),
            kInvalidCsn);
  ASSERT_NE(CommitBackupDefaultValue(second_key, "database-2", 936),
            kInvalidCsn);
  auto request = SimpleBackupRequest("simple-all");
  request.all_tables = true;
  request.tables = {
      {1, 1}, {2, 1}, {2, 99}};  // Includes an empty physical table.
  TableBackupResult result;
  ASSERT_OK(
      TableBackupEngine::Backup(db, request, SimpleBackupContext(), &result));
  ASSERT_EQ(result.table_count, 3U);
  ASSERT_EQ(result.column_family_count, 1U);
  ASSERT_EQ(result.entry_count, 2U);
  ASSERT_EQ(result.files.size(), result.file_count + 1);
  ASSERT_EQ(result.files.front(), "BACKUP_META");
  for (const auto& file : result.files) {
    ASSERT_OK(env->FileExists(result.backup_dir + "/" + file));
  }
  std::unique_ptr<DB> target;
  ASSERT_OK(RestoreSimpleBackup(result, {{2, 1}, {2, 99}}, &target));
  std::string value;
  ASSERT_TRUE(target->Get(ReadOptions(), first_key, &value).IsNotFound());
  ASSERT_OK(target->Get(ReadOptions(), second_key, &value));
  ASSERT_EQ(value, "database-2");
  target.reset();

  TableBackupResult duplicate = result;
  ASSERT_TRUE(
      TableBackupEngine::Backup(db, request, SimpleBackupContext(), &duplicate)
          .IsInvalidArgument());
  ASSERT_TRUE(duplicate.backup_dir.empty());
  ASSERT_TRUE(duplicate.files.empty());
  ASSERT_OK(env->FileExists(result.backup_dir + "/BACKUP_META"));

  request.backup_id = "simple-empty";
  request.tables = {{2, 99}};
  request.all_tables = false;
  ASSERT_OK(
      TableBackupEngine::Backup(db, request, SimpleBackupContext(), &result));
  ASSERT_EQ(result.table_count, 1U);
  ASSERT_EQ(result.file_count, 0U);
  ASSERT_EQ(result.files, std::vector<std::string>{"BACKUP_META"});
  ASSERT_OK(RestoreSimpleBackup(result, {}, &target));
  std::unique_ptr<Iterator> iter(target->NewIterator(ReadOptions()));
  iter->SeekToFirst();
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
}

TEST_F(GDCTTxnTest,
       SimpleBackupRejectsInvalidInputsWithoutArtifactsOrFallback) {
  ASSERT_NE(
      CommitBackupDefaultValue(MakeDeltaKey(1, 1, 937, 1, 1), "base", 937),
      kInvalidCsn);
  const auto valid_request = SimpleBackupRequest("simple-invalid");
  const auto valid_context = SimpleBackupContext();
  auto reject = [&](const DefaultTableBackupRequest& request,
                    const GaussdbTableBackupContext& context,
                    TransactionDB* source) {
    TableBackupResult result;
    result.backup_dir = "previous-success";
    result.files = {"BACKUP_META"};
    const Status s =
        TableBackupEngine::Backup(source, request, context, &result);
    EXPECT_TRUE(s.IsInvalidArgument()) << s.ToString();
    EXPECT_TRUE(result.backup_dir.empty());
    EXPECT_TRUE(result.files.empty());
    EXPECT_TRUE(env->FileExists(valid_request.backup_root).IsNotFound());
  };
  reject(valid_request, valid_context, nullptr);
  for (bool all : {false, true}) {
    auto request = valid_request;
    request.all_tables = all;
    request.tables.clear();
    reject(request, valid_context, db);
    request.tables = {{1, 1}, {1, 1}};
    reject(request, valid_context, db);
  }
  auto request = valid_request;
  request.tables.resize(100001);
  reject(request, valid_context, db);
  request = valid_request;
  request.backup_id = "../escape";
  reject(request, valid_context, db);
  request = valid_request;
  request.backup_root.clear();
  reject(request, valid_context, db);
  request = valid_request;
  request.target_sst_size = 0;
  reject(request, valid_context, db);
  auto context = valid_context;
  context.snapshot_csn = kInvalidCsn;
  reject(valid_request, context, db);
  context = valid_context;
  context.xmin = kInvalidXid;
  reject(valid_request, context, db);

  // Do not hide a lost upstream history guarantee by switching to local mode.
  oldest_xid_getter_.RefreshOldestXid(valid_context.xmin + 1);
  TableBackupResult result;
  const Status stale =
      TableBackupEngine::Backup(db, valid_request, valid_context, &result);
  ASSERT_TRUE(stale.IsInvalidArgument());
  ASSERT_EQ(stale.subcode(), Status::kSnapshotTooOld);
  ASSERT_TRUE(env->FileExists(valid_request.backup_root).IsNotFound());
  uint64_t snapshots = 1;
  ASSERT_TRUE(db->GetIntProperty(DB::Properties::kNumSnapshots, &snapshots));
  ASSERT_EQ(snapshots, 0U);
  ASSERT_OK(db->Flush(FlushOptions(), handles_[0]));
}

TEST_F(GDCTTxnTest, LocalBackupRejectsUnresolvedVersionsAndCanRetry) {
  ASSERT_NE(CommitBackupDefaultValue(
                MakeDeltaKey(1, 1, 894, 1, 1).substr(0, 16), "base", 894),
            kInvalidCsn);
  std::unique_ptr<Transaction> pending(BeginNamedTxn(895));
  ASSERT_OK(pending->Put(
      handles_[0], MakeDeltaKey(1, 1, 895, 1, 1).substr(0, 16), "pending"));
  ASSERT_OK(pending->FlushWriteBufferToDB());
  std::unique_ptr<TableBackupContextProvider> provider;
  ASSERT_OK(NewGaussdbTableBackupContextProvider(
      db,
      BackupProviderOptions(GaussdbTableBackupProtection::kLocalConservative),
      &provider));
  auto request = BackupRequest("unresolved");
  TableBackupResult result;
  for (int prepared = 0; prepared != 2; ++prepared) {
    request.options.backup_id = prepared ? "unresolved-prepared" : "unresolved";
    if (prepared) {
      ASSERT_OK(pending->Prepare());
    }
    Status s = TableBackupEngine::CreateForDefaultTablesAtRuntime(
        db, handles_[0], provider.get(), request, &result);
    EXPECT_TRUE(s.IsBusy()) << s.ToString();
    EXPECT_TRUE(env->FileExists(request.options.backup_root + "/" +
                                request.options.backup_id)
                    .IsNotFound());
  }
  ASSERT_OK(pending->Rollback());
  pending.reset();
  request.options.backup_id = "unresolved-retry";
  ASSERT_OK(TableBackupEngine::CreateForDefaultTablesAtRuntime(
      db, handles_[0], provider.get(), request, &result));
  EXPECT_EQ(result.entry_count, 1U);
}

TEST_F(GDCTTxnTest, LocalBackupDrainIncludesWholeTransactionPublication) {
  ASSERT_NE(CommitBackupDefaultValue(
                MakeDeltaKey(1, 1, 896, 1, 1).substr(0, 16), "base", 896),
            kInvalidCsn);
  std::promise<void> in_gap;
  auto in_gap_future = in_gap.get_future();
  std::promise<void> resume;
  auto resume_future = resume.get_future();
  SyncPoint::GetInstance()->SetCallBack(
      "GaussdbTxn::CommitWithoutPrepare:BeforeGDCTPublication", [&](void*) {
        in_gap.set_value();
        resume_future.wait();
      });
  SyncPoint::GetInstance()->EnableProcessing();
  auto writer = std::async(std::launch::async, [&] {
    std::unique_ptr<Transaction> txn(BeginNamedTxn(897));
    Status s = txn->Put(handles_[0],
                        MakeDeltaKey(1, 1, 897, 1, 1).substr(0, 16), "new");
    return s.ok() ? txn->CommitWithCsn(GetNextCsn()) : s;
  });
  const bool reached_gap = in_gap_future.wait_for(std::chrono::seconds(5)) ==
                           std::future_status::ready;
  auto opts =
      BackupProviderOptions(GaussdbTableBackupProtection::kLocalConservative);
  opts.publication_drain_timeout_ms = 10;
  std::unique_ptr<TableBackupContextProvider> provider;
  Status creation = NewGaussdbTableBackupContextProvider(db, opts, &provider);
  std::unique_ptr<TableBackupRuntimeContext> context;
  Status acquisition = creation.ok()
                           ? provider->Acquire(BackupRequest("gap"), &context)
                           : creation;
  resume.set_value();
  Status write = writer.get();
  ASSERT_TRUE(reached_gap);
  ASSERT_OK(creation);
  EXPECT_TRUE(acquisition.IsBusy()) << acquisition.ToString();
  EXPECT_EQ(context, nullptr);
  ASSERT_OK(write);
  ASSERT_OK(provider->Acquire(BackupRequest("gap-retry"), &context));
}

TEST_F(GDCTTxnTest, BackupSourceFailureReleasesLocalProtection) {
  auto opts =
      BackupProviderOptions(GaussdbTableBackupProtection::kLocalConservative);
  opts.acquire_source = [](const DefaultTableBackupRuntimeRequest&,
                           std::unique_ptr<GaussdbTableBackupSourceLease>*) {
    return Status::Aborted("source unavailable");
  };
  std::unique_ptr<TableBackupContextProvider> provider;
  ASSERT_OK(NewGaussdbTableBackupContextProvider(db, opts, &provider));
  std::unique_ptr<TableBackupRuntimeContext> context;
  EXPECT_TRUE(
      provider->Acquire(BackupRequest("source-fail"), &context).IsAborted());
  ASSERT_NE(CommitBackupDefaultValue(
                MakeDeltaKey(1, 1, 898, 1, 1).substr(0, 16), "after-fail", 898),
            kInvalidCsn);
  ASSERT_OK(db->Flush(FlushOptions(),
                      handles_[0]));  // background work was resumed as well
  ASSERT_OK(NewGaussdbTableBackupContextProvider(
      db,
      BackupProviderOptions(GaussdbTableBackupProtection::kLocalConservative),
      &provider));
  ASSERT_OK(provider->Acquire(BackupRequest("source-retry"), &context));
}

TEST_F(GDCTTxnTest, BackupSourceInvalidationPreventsPublication) {
  ASSERT_NE(CommitBackupDefaultValue(
                MakeDeltaKey(1, 1, 899, 1, 1).substr(0, 16), "base", 899),
            kInvalidCsn);
  bool valid = true;
  auto opts = BackupProviderOptions(
      GaussdbTableBackupProtection::kLocalConservative,
      [&](TestBackupSourceLease* lease) {
        lease->on_revalidate = [&] {
          return valid ? Status::OK() : Status::Aborted("lease expired");
        };
      });
  auto request = BackupRequest("invalidated");
  request.options.validate_key = [&](const TableBackupTableIdentity&,
                                     TableBackupColumnFamily, const Slice&) {
    valid = false;
    return Status::OK();
  };
  std::unique_ptr<TableBackupContextProvider> provider;
  ASSERT_OK(NewGaussdbTableBackupContextProvider(db, opts, &provider));
  TableBackupResult result;
  EXPECT_TRUE(TableBackupEngine::CreateForDefaultTablesAtRuntime(
                  db, handles_[0], provider.get(), request, &result)
                  .IsAborted());
  EXPECT_TRUE(env->FileExists(request.options.backup_root + "/" +
                              request.options.backup_id)
                  .IsNotFound());
  ASSERT_NE(CommitBackupDefaultValue(
                MakeDeltaKey(1, 1, 900, 1, 1).substr(0, 16), "after", 900),
            kInvalidCsn);
}

TEST_F(GDCTTxnTest, BackupHistoryPinsNestAndLocalBackupDoesNotNest) {
  ASSERT_NE(CommitBackupDefaultValue(
                MakeDeltaKey(1, 1, 901, 1, 1).substr(0, 16), "base", 901),
            kInvalidCsn);
  std::unique_ptr<TableBackupContextProvider> provider;
  ASSERT_OK(NewGaussdbTableBackupContextProvider(
      db, BackupProviderOptions(GaussdbTableBackupProtection::kUpstreamManaged),
      &provider));
  std::unique_ptr<TableBackupRuntimeContext> first, second;
  ASSERT_OK(provider->Acquire(BackupRequest("pin-1"), &first));
  ASSERT_OK(provider->Acquire(BackupRequest("pin-2"), &second));
  auto* csnlog = static_cast_with_check<GaussdbTxnDB>(db)->TEST_GetCsnLog();
  const SequenceNumber before = csnlog->GetTruncateLsn();
  first.reset();
  csnlog->TruncateCSNLOG(before + 1);
  EXPECT_EQ(csnlog->GetTruncateLsn(), before);

  second.reset();
  ASSERT_OK(NewGaussdbTableBackupContextProvider(
      db,
      BackupProviderOptions(GaussdbTableBackupProtection::kLocalConservative),
      &provider));
  ASSERT_OK(provider->Acquire(BackupRequest("exclusive-1"), &first));
  EXPECT_TRUE(
      provider->Acquire(BackupRequest("exclusive-2"), &second).IsBusy());
  first.reset();
  ASSERT_OK(provider->Acquire(BackupRequest("exclusive-retry"), &second));
}

TEST_F(GDCTTxnTest,
       BackupProviderRejectsInvalidSourceAndIncompletePublication) {
  auto opts =
      BackupProviderOptions(GaussdbTableBackupProtection::kLocalConservative,
                            [](TestBackupSourceLease* lease) {
                              lease->read_options.snapshot_csn = kInvalidCsn;
                            });
  std::unique_ptr<TableBackupContextProvider> provider;
  ASSERT_OK(NewGaussdbTableBackupContextProvider(db, opts, &provider));
  std::unique_ptr<TableBackupRuntimeContext> context;
  EXPECT_TRUE(provider->Acquire(BackupRequest("bad-csn"), &context)
                  .IsInvalidArgument());
  opts = BackupProviderOptions(
      GaussdbTableBackupProtection::kLocalConservative,
      [](TestBackupSourceLease* lease) {
        lease->on_snapshot = [](SequenceNumber) {
          return Status::Aborted("snapshot handoff failed");
        };
      });
  ASSERT_OK(NewGaussdbTableBackupContextProvider(db, opts, &provider));
  EXPECT_TRUE(
      provider->Acquire(BackupRequest("bad-handoff"), &context).IsAborted());
  ASSERT_NE(CommitBackupDefaultValue(
                MakeDeltaKey(1, 1, 902, 1, 1).substr(0, 16), "after", 902),
            kInvalidCsn);
  auto* gaussdb = static_cast_with_check<GaussdbTxnDB>(db);
  gaussdb->RecordIncompleteBackupPublication(
      Status::IOError("GDCT publish failed"));
  opts =
      BackupProviderOptions(GaussdbTableBackupProtection::kLocalConservative);
  ASSERT_OK(NewGaussdbTableBackupContextProvider(db, opts, &provider));
  Status s = provider->Acquire(BackupRequest("incomplete"), &context);
  EXPECT_TRUE(s.IsAborted()) << s.ToString();
  EXPECT_EQ(context, nullptr);
  // A rejected backup must not leave publication admission closed.
  ASSERT_NE(
      CommitBackupDefaultValue(MakeDeltaKey(1, 1, 903, 1, 1).substr(0, 16),
                               "after-reject", 903),
      kInvalidCsn);
}

TEST_F(GDCTTxnTest, LocalBackupRetentionSurvivesUpstreamXminAdvancing) {
  ASSERT_NE(CommitBackupDefaultValue(
                MakeDeltaKey(1, 1, 904, 1, 1).substr(0, 16), "retained", 904),
            kInvalidCsn);
  auto opts = BackupProviderOptions(GaussdbTableBackupProtection::kLocalConservative,
      [&](TestBackupSourceLease* lease) {
        lease->on_snapshot = [&](SequenceNumber) {
          oldest_xid_getter_.RefreshOldestXid(1000);
          return Status::OK();
        };
      });
  std::unique_ptr<TableBackupContextProvider> provider;
  ASSERT_OK(NewGaussdbTableBackupContextProvider(db, opts, &provider));
  TableBackupResult result;
  ASSERT_OK(TableBackupEngine::CreateForDefaultTablesAtRuntime(
      db, handles_[0], provider.get(), BackupRequest("xmin-moves"), &result));
  EXPECT_EQ(result.entry_count, 1U);
  EXPECT_LT(result.xmin, oldest_xid_getter_.GetOldestXid());
}

// Own the wrapping Env until after the reopened transaction DB is closed.
// The existing fault-injection Env remains underneath it, including all its
// open-file bookkeeping; only the selected backup's I/O gets a new fault.
class DefaultBackupIoFaultTest : public GDCTTxnTest {
 public:
  DefaultBackupIoFaultTest() {
    CloseDBNoDelete();
    fault_fs_ = std::make_shared<table_backup_test::BackupFaultFileSystem>(
        env->GetFileSystem());
    fault_env_ = NewCompositeEnv(fault_fs_);
    options.env = fault_env_.get();
    OpenDeltaColumnFamilyNoDelete();
  }

  ~DefaultBackupIoFaultTest() override {
    fault_fs_->Disarm();
    CloseDBNoDelete();
    options.env = env;
  }

 protected:
  void CheckSimpleBackupFailure(table_backup_test::BackupIoFault fault) {
    const std::string key = MakeDeltaKey(1, 1, 940, 1, 1).substr(0, 16);
    ASSERT_NE(CommitBackupDefaultValue(key, "before-failure", 940),
              kInvalidCsn);
    auto* gaussdb = static_cast_with_check<GaussdbTxnDB>(db);
    auto* csnlog = gaussdb->TEST_GetCsnLog();
    const SequenceNumber truncate_before = csnlog->GetTruncateLsn();
    auto request = SimpleBackupRequest("simple-io-failed");
    fault_fs_->Arm(fault, request.backup_root, request.backup_id);
    TableBackupResult result;
    result.backup_dir = "previous-success";
    result.files = {"stale"};
    const Status failure =
        TableBackupEngine::Backup(db, request, SimpleBackupContext(), &result);
    fault_fs_->Disarm();
    ASSERT_TRUE(failure.IsIOError()) << failure.ToString();
    ASSERT_EQ(fault_fs_->hits(), 1U);
    ASSERT_TRUE(result.backup_dir.empty());
    ASSERT_TRUE(result.files.empty());
    ASSERT_EQ(result.entry_count, 0U);
    const std::string final_dir = request.backup_root + "/" + request.backup_id;
    const bool published =
        fault == table_backup_test::BackupIoFault::kRootDirectorySync;
    if (published) {
      // An fsync error after rename is an ambiguous outcome, never a success
      // manifest to upload or permission to overwrite the existing directory.
      ASSERT_OK(env->FileExists(final_dir));
    } else {
      ASSERT_TRUE(env->FileExists(final_dir).IsNotFound());
      ASSERT_OK(env->FileExists(final_dir + ".inprogress"));
    }
    ASSERT_TRUE(
        TableBackupEngine::Backup(db, request, SimpleBackupContext(), &result)
            .IsInvalidArgument());
    ASSERT_TRUE(result.files.empty());
    csnlog->EnableCsnlogTruncate(true);
    csnlog->TruncateCSNLOG(truncate_before + 1);
    ASSERT_EQ(csnlog->GetTruncateLsn(), truncate_before + 1);
    ASSERT_OK(gaussdb->PausePublicationsForBackup(50));
    gaussdb->ResumePublicationsAfterBackup();
    ASSERT_OK(db->Flush(FlushOptions(), handles_[0]));

    request.backup_id = "simple-io-retry-new-id";
    ASSERT_OK(
        TableBackupEngine::Backup(db, request, SimpleBackupContext(), &result));
    ASSERT_EQ(result.entry_count, 1U);
    std::unique_ptr<DB> target;
    ASSERT_OK(RestoreSimpleBackup(result, {}, &target));
    std::string value;
    ASSERT_OK(target->Get(ReadOptions(), key, &value));
    ASSERT_EQ(value, "before-failure");
  }

  void CheckFailedBackupReleasesProtection(
      table_backup_test::BackupIoFault fault,
      GaussdbTableBackupProtection protection =
          GaussdbTableBackupProtection::kLocalConservative) {
    const std::string key = MakeDeltaKey(1, 1, 910, 1, 1).substr(0, 16);
    ASSERT_NE(CommitBackupDefaultValue(key, "before-failure", 910),
              kInvalidCsn);
    auto* gaussdb = static_cast_with_check<GaussdbTxnDB>(db);
    auto* csnlog = gaussdb->TEST_GetCsnLog();
    const SequenceNumber truncate_before = csnlog->GetTruncateLsn();
    unsigned destroyed_leases = 0;
    // With no concurrent transactions/DDL and a fixed xmin, this fixture can
    // also provide the complete source lease required by upstream-managed.
    auto opts = BackupProviderOptions(
        protection,
        [&](TestBackupSourceLease* lease) {
          lease->on_destroy = [&] { ++destroyed_leases; };
          lease->on_snapshot = [&](SequenceNumber) {

            csnlog->EnableCsnlogTruncate(true);
            csnlog->TruncateCSNLOG(truncate_before + 1);
            EXPECT_EQ(csnlog->GetTruncateLsn(), truncate_before);
            return Status::OK();
          };
        });
    std::unique_ptr<TableBackupContextProvider> provider;
    ASSERT_OK(NewGaussdbTableBackupContextProvider(db, opts, &provider));
    auto request = BackupRequest("io-failed");
    fault_fs_->Arm(fault, request.options.backup_root,
                   request.options.backup_id);
    TableBackupResult result;
    Status failure = TableBackupEngine::CreateForDefaultTablesAtRuntime(
        db, handles_[0], provider.get(), request, &result);
    fault_fs_->Disarm();
    EXPECT_TRUE(failure.IsIOError()) << failure.ToString();
    EXPECT_EQ(fault_fs_->hits(), 1U);
    EXPECT_EQ(destroyed_leases, 1U);
    EXPECT_TRUE(result.backup_dir.empty());
    EXPECT_TRUE(env->FileExists(request.options.backup_root + "/io-failed")
                    .IsNotFound());
    EXPECT_OK(env->FileExists(request.options.backup_root +
                               "/io-failed.inprogress"));

    csnlog->TruncateCSNLOG(truncate_before + 1);
    EXPECT_EQ(csnlog->GetTruncateLsn(), truncate_before + 1);

    // A leaked exclusive admission flag fails this bounded probe rather than
    // silently letting the next transaction hang at its first publication.
    ASSERT_OK(gaussdb->PausePublicationsForBackup(50));
    gaussdb->ResumePublicationsAfterBackup();
    ExpectBackupDefaultValue(key, "before-failure");
    const std::string later_key = MakeDeltaKey(1, 1, 911, 1, 1).substr(0, 16);
    ASSERT_NE(CommitBackupDefaultValue(later_key, "after-failure", 911),
              kInvalidCsn);
    ASSERT_OK(db->Flush(
        FlushOptions(),
        handles_[0]));  // Proves the local background pause was released too.
    ExpectBackupDefaultValue(later_key, "after-failure");

    // Use a fresh source lease and fresh ID; failed artifacts are not reused.
    provider.reset();
    ASSERT_OK(NewGaussdbTableBackupContextProvider(
        db, BackupProviderOptions(protection), &provider));
    ASSERT_OK(TableBackupEngine::CreateForDefaultTablesAtRuntime(
        db, handles_[0], provider.get(), BackupRequest("io-new-id"), &result));
    EXPECT_EQ(result.entry_count, 2U);
  }

  std::shared_ptr<table_backup_test::BackupFaultFileSystem> fault_fs_;
  std::unique_ptr<Env> fault_env_;
};

TEST_F(DefaultBackupIoFaultTest, SstWriteFailureReleasesLocalGuards) {
  CheckFailedBackupReleasesProtection(
      table_backup_test::BackupIoFault::kSstAppendNoSpace);
}

TEST_F(DefaultBackupIoFaultTest, MetadataSyncFailureReleasesLocalGuards) {
  CheckFailedBackupReleasesProtection(
      table_backup_test::BackupIoFault::kMetadataSync);
}

TEST_F(DefaultBackupIoFaultTest, SstWriteFailureReleasesUpstreamGuards) {
  CheckFailedBackupReleasesProtection(
      table_backup_test::BackupIoFault::kSstAppendNoSpace,
      GaussdbTableBackupProtection::kUpstreamManaged);
}

TEST_F(DefaultBackupIoFaultTest, MetadataSyncFailureReleasesUpstreamGuards) {
  CheckFailedBackupReleasesProtection(
      table_backup_test::BackupIoFault::kMetadataSync,
      GaussdbTableBackupProtection::kUpstreamManaged);
}

TEST_F(DefaultBackupIoFaultTest, SimpleBackupSstFailureReleasesHistory) {
  CheckSimpleBackupFailure(table_backup_test::BackupIoFault::kSstAppendNoSpace);
}

TEST_F(DefaultBackupIoFaultTest, SimpleBackupMetadataFailureReleasesHistory) {
  CheckSimpleBackupFailure(table_backup_test::BackupIoFault::kMetadataSync);
}

TEST_F(DefaultBackupIoFaultTest,
       SimpleBackupRootSyncFailureDoesNotPublishResult) {
  CheckSimpleBackupFailure(
      table_backup_test::BackupIoFault::kRootDirectorySync);
}

TEST_F(GDCTTxnTest, ReopenRebuildsFileRefsFromExistingSsts) {
  const std::string key = MakeDeltaKey(1, 1, 100, 1, 1);
  const GDCTKey gdct_key = ExtractGDCTKeyOrDie(key);

  ASSERT_NE(CommitBaselineValue(key, "row", /*xid=*/100), kInvalidCsn);
  FlushDeltaCF();
  ASSERT_GT(GetHotspotManager()->GetDeleteTable().GetRefCount(gdct_key), 0);

  CheckpointColumnFamilies();
  ReopenWithDeltaColumnFamilyNoDelete();

  EXPECT_TRUE(GetHotspotManager()->GetDeleteTable().IsTracked(gdct_key));
  EXPECT_GT(GetHotspotManager()->GetDeleteTable().GetRefCount(gdct_key), 0);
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

TEST_F(GDCTTxnTest, RecoveredBarrierKeepsLogicalVisibilityAcrossCompaction) {
  const std::string key = MakeDeltaKey(1, 1, 91, 1, 1);
  const std::string sentinel_key = MakeDeltaKey(1, 1, 91, 1000, 1);
  constexpr Xid kBaselineXid = 79;
  constexpr Xid kSentinelXid1 = 80;
  constexpr Xid kMergeXid = 81;

  const CommitSequenceNumber baseline_csn =
      CommitBaselineValue(key, "old-value", kBaselineXid);
  ASSERT_NE(baseline_csn, kInvalidCsn);
  ASSERT_NE(CommitBaselineValue(sentinel_key, "sentinel-v1", kSentinelXid1),
            kInvalidCsn);
  FlushDeltaCF();

  Transaction* txn = BeginNamedTxn(kMergeXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(TxnSetSnapshot(txn));
  SimulateMergeScanBarrier(txn);
  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ASSERT_NE(CommitTxnAndRefreshOldestXid(txn, kMergeXid), kInvalidCsn);
  delete txn;

  CheckpointColumnFamilies();
  ReopenWithDeltaColumnFamilyNoDelete();

  auto versions_before = ReadAllVersions(key);
  ASSERT_EQ(versions_before.size(), 1U);
  EXPECT_EQ(versions_before.begin()->second, baseline_csn);
  AdvanceOldestLsnPast(kMergeXid);

  CompactDeltaCF();

  auto versions_after = ReadAllVersions(key);
  ASSERT_LE(versions_after.size(), 1U);
  if (!versions_after.empty()) {
    EXPECT_EQ(versions_after.begin()->second, baseline_csn);
  }
  ExpectNotFoundAt(GetCurrentCsn(), key);
}

TEST_F(GDCTTxnTest, ReopenRecoversManifestBarrierWithoutGDCTSidecar) {
  const std::string key = MakeDeltaKey(1, 1, 92, 1, 1);
  constexpr Xid kBaselineXid = 83;
  constexpr Xid kMergeXid = 84;

  ASSERT_NE(CommitBaselineValue(key, "old-value", kBaselineXid), kInvalidCsn);

  Transaction* txn = BeginNamedTxn(kMergeXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(TxnSetSnapshot(txn));
  SimulateMergeScanBarrier(txn);
  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ASSERT_NE(CommitTxnAndRefreshOldestXid(txn, kMergeXid), kInvalidCsn);
  delete txn;

  ASSERT_EQ(GetHotspotManager()->GetDeleteTable().GetAllCommittedBarriers().size(),
            1U);
  CheckpointColumnFamilies();
  ReopenWithDeltaColumnFamilyNoDelete();

  ASSERT_EQ(GetHotspotManager()->GetDeleteTable().GetAllCommittedBarriers().size(),
            1U);
  ExpectNotFoundAt(GetCurrentCsn(), key);
}

TEST_F(GDCTTxnTest, ReopenRecoversManifestBarriersInPublishOrder) {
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
  SimulateMergeScanBarrier(txn_a);
  ASSERT_OK(txn_a->Delete(delta_cf_, key_a));
  ASSERT_OK(txn_a->FlushWriteBufferToDB());
  ASSERT_NE(CommitTxnAndRefreshOldestXid(txn_a, kMergeAXid), kInvalidCsn);
  delete txn_a;

  Transaction* txn_b = BeginNamedTxn(kMergeBXid);
  ASSERT_NE(txn_b, nullptr);
  ASSERT_OK(TxnSetSnapshot(txn_b));
  SimulateMergeScanBarrier(txn_b);
  ASSERT_OK(txn_b->Delete(delta_cf_, key_b));
  ASSERT_OK(txn_b->FlushWriteBufferToDB());
  ASSERT_NE(CommitTxnAndRefreshOldestXid(txn_b, kMergeBXid), kInvalidCsn);
  delete txn_b;

  CheckpointColumnFamilies();
  ReopenWithDeltaColumnFamilyNoDelete();

  const auto records =
      GetHotspotManager()->GetDeleteTable().GetAllCommittedBarriers();
  ASSERT_EQ(records.size(), 2U);
  EXPECT_EQ(records[0].key.cuid, 95U);
  EXPECT_EQ(records[1].key.cuid, 96U);
  EXPECT_LT(records[0].publish_csn, records[1].publish_csn);
  ExpectNotFoundAt(GetCurrentCsn(), key_a);
  ExpectNotFoundAt(GetCurrentCsn(), key_b);
}

TEST_F(GDCTTxnTest, ReopenAfterRollbackDoesNotRecoverPendingBarrier) {
  const std::string key = MakeDeltaKey(1, 1, 97, 1, 1);
  constexpr Xid kBaselineXid = 93;
  constexpr Xid kRollbackXid = 94;

  ASSERT_NE(CommitBaselineValue(key, "old-value", kBaselineXid), kInvalidCsn);

  Transaction* txn = BeginNamedTxn(kRollbackXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(TxnSetSnapshot(txn));
  SimulateMergeScanBarrier(txn);
  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  ASSERT_OK(txn->Rollback());
  delete txn;
  oldest_xid_getter_.RefreshOldestXid(kRollbackXid + 1);

  CheckpointColumnFamilies();
  ReopenWithDeltaColumnFamilyNoDelete();

  EXPECT_TRUE(GetHotspotManager()->GetDeleteTable().GetAllCommittedBarriers().empty());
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

  ASSERT_TRUE(compact_status.ok() || compact_status.IsIOError())
      << compact_status.ToString();
  EXPECT_EQ(GetHotspotManager()->GetDeleteTable().GetRefCount(gdct_key),
            ref_count_before_compaction);
  ExpectReadValueAt(GetCurrentCsn(), key, "row-a-v1");
  ExpectReadValueAt(GetCurrentCsn(), peer_key, "row-b-v1");
}

TEST_F(GDCTTxnTest, ObsoleteDeleteDelaysFileRefRemovalUntilPhysicalDelete) {
  const std::string key = MakeDeltaKey(1, 1, 1030, 1, 1);
  const std::string sentinel_key = MakeDeltaKey(1, 1, 1031, 1, 1);
  const GDCTKey gdct_key = ExtractGDCTKeyOrDie(key);
  constexpr Xid kBaseXid = 1040;
  constexpr Xid kSentinelXid = 1041;
  constexpr Xid kMergeXid = 1042;

  ASSERT_NE(CommitBaselineValue(key, "old-value", kBaseXid), kInvalidCsn);
  ASSERT_NE(CommitBaselineValue(sentinel_key, "sentinel", kSentinelXid),
            kInvalidCsn);
  FlushDeltaCF();

  const auto initial_live_files = GetLiveDeltaFileNumbers();
  ASSERT_EQ(initial_live_files.size(), 1U);
  const uint64_t obsolete_file = initial_live_files[0];
  ASSERT_EQ(GetHotspotManager()->GetDeleteTable().GetRefCount(gdct_key), 1);

  Transaction* txn = BeginNamedTxn(kMergeXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(TxnSetSnapshot(txn));
  SimulateMergeScanBarrier(txn);
  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ASSERT_NE(CommitTxnAndRefreshOldestXid(txn, kMergeXid), kInvalidCsn);
  delete txn;

  ASSERT_OK(db->DisableFileDeletions());
  AdvanceOldestLsnPast(kMergeXid);
  CompactDeltaCF();

  const auto live_files_after_compaction = GetLiveDeltaFileNumbers();
  ASSERT_FALSE(live_files_after_compaction.empty());
  EXPECT_TRUE(std::find(live_files_after_compaction.begin(),
                        live_files_after_compaction.end(), obsolete_file) ==
              live_files_after_compaction.end());
  EXPECT_EQ(GetHotspotManager()->GetDeleteTable().GetRefCount(gdct_key), 1);
  EXPECT_TRUE(GetHotspotManager()
                  ->GetDeleteTable()
                  .GetObsoleteBarrierRecords(kMaxSequenceNumber)
                  .empty());

  const std::string obsolete_suffix = std::to_string(obsolete_file) + ".sst";
  bool deleting_target_file = false;
  bool saw_target_file_delete = false;
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::DeleteObsoleteFileImpl::BeforeDeletion", [&](void* arg) {
        auto* fname = reinterpret_cast<std::string*>(arg);
        deleting_target_file =
            fname != nullptr && fname->find(obsolete_suffix) != std::string::npos;
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::DeleteObsoleteFileImpl:AfterDeletion", [&](void* arg) {
        auto* status = reinterpret_cast<Status*>(arg);
        if (deleting_target_file && status != nullptr && status->ok()) {
          saw_target_file_delete = true;
          EXPECT_EQ(GetHotspotManager()->GetDeleteTable().GetRefCount(gdct_key),
                    1);
          deleting_target_file = false;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  ASSERT_OK(db->EnableFileDeletions(true));
  ClearSyncPointCallbacks();

  EXPECT_TRUE(saw_target_file_delete);
  EXPECT_EQ(GetHotspotManager()->GetDeleteTable().GetRefCount(gdct_key), 0);

  const auto obsolete_barriers = GetHotspotManager()
                                     ->GetDeleteTable()
                                     .GetObsoleteBarrierRecords(
                                         kMaxSequenceNumber);
  ASSERT_EQ(obsolete_barriers.size(), 1U);
  ASSERT_OK(PersistBarrierEraseRecords(obsolete_barriers));
  for (const auto& record : obsolete_barriers) {
    GetHotspotManager()->GetDeleteTable().EraseCommittedBarrier(
        record.key, record.scan_min_csn, record.publish_csn,
        record.publish_lsn);
  }
  EXPECT_TRUE(
      GetHotspotManager()->GetDeleteTable().GetAllCommittedBarriers().empty());
}

TEST_F(GDCTTxnTest, ReopenLiveSweepDropsStaleObsoleteFileRefBeforeDeleteDelta) {
  const std::string key = MakeDeltaKey(1, 1, 1040, 1, 1);
  const std::string sentinel_key = MakeDeltaKey(1, 1, 1041, 1, 1);
  const GDCTKey gdct_key = ExtractGDCTKeyOrDie(key);
  constexpr Xid kBaseXid = 1050;
  constexpr Xid kSentinelXid = 1051;
  constexpr Xid kMergeXid = 1052;

  ASSERT_NE(CommitBaselineValue(key, "old-value", kBaseXid), kInvalidCsn);
  ASSERT_NE(CommitBaselineValue(sentinel_key, "sentinel", kSentinelXid),
            kInvalidCsn);
  FlushDeltaCF();

  Transaction* txn = BeginNamedTxn(kMergeXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(TxnSetSnapshot(txn));
  SimulateMergeScanBarrier(txn);
  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ASSERT_NE(CommitTxnAndRefreshOldestXid(txn, kMergeXid), kInvalidCsn);
  delete txn;

  ASSERT_OK(db->DisableFileDeletions());
  AdvanceOldestLsnPast(kMergeXid);
  CompactDeltaCF();

  ASSERT_EQ(GetHotspotManager()->GetDeleteTable().GetRefCount(gdct_key), 1);
  ASSERT_EQ(GetHotspotManager()->GetDeleteTable().GetAllCommittedBarriers().size(),
            1U);

  CheckpointColumnFamilies();
  ReopenWithDeltaColumnFamilyNoDelete();

  EXPECT_EQ(GetHotspotManager()->GetDeleteTable().GetRefCount(gdct_key), 0);
  ASSERT_EQ(GetHotspotManager()->GetDeleteTable().GetAllCommittedBarriers().size(),
            1U);

  const auto obsolete_barriers = GetHotspotManager()
                                     ->GetDeleteTable()
                                     .GetObsoleteBarrierRecords(
                                         kMaxSequenceNumber);
  ASSERT_EQ(obsolete_barriers.size(), 1U);
  ASSERT_OK(PersistBarrierEraseRecords(obsolete_barriers));
  for (const auto& record : obsolete_barriers) {
    GetHotspotManager()->GetDeleteTable().EraseCommittedBarrier(
        record.key, record.scan_min_csn, record.publish_csn,
        record.publish_lsn);
  }
  EXPECT_TRUE(
      GetHotspotManager()->GetDeleteTable().GetAllCommittedBarriers().empty());

  CheckpointColumnFamilies();
  ReopenWithDeltaColumnFamilyNoDelete();
  EXPECT_TRUE(
      GetHotspotManager()->GetDeleteTable().GetAllCommittedBarriers().empty());
}

TEST_F(GDCTTxnTest, BarrierEraseManifestSyncFailureAbortsAfterXlogPersist) {
  const std::string key = MakeDeltaKey(1, 1, 1045, 1, 1);
  const std::string sentinel_key = MakeDeltaKey(1, 1, 1046, 1, 1);
  const GDCTKey gdct_key = ExtractGDCTKeyOrDie(key);
  constexpr Xid kBaseXid = 1055;
  constexpr Xid kSentinelXid = 1056;
  constexpr Xid kMergeXid = 1057;

  ASSERT_NE(CommitBaselineValue(key, "old-value", kBaseXid), kInvalidCsn);
  ASSERT_NE(CommitBaselineValue(sentinel_key, "sentinel", kSentinelXid),
            kInvalidCsn);
  FlushDeltaCF();

  Transaction* txn = BeginNamedTxn(kMergeXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(TxnSetSnapshot(txn));
  SimulateMergeScanBarrier(txn);
  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ASSERT_NE(CommitTxnAndRefreshOldestXid(txn, kMergeXid), kInvalidCsn);
  delete txn;

  ASSERT_OK(db->DisableFileDeletions());
  AdvanceOldestLsnPast(kMergeXid);
  CompactDeltaCF();

  CheckpointColumnFamilies();
  ReopenWithDeltaColumnFamilyNoDelete();

  ASSERT_EQ(GetHotspotManager()->GetDeleteTable().GetRefCount(gdct_key), 0);
  ASSERT_EQ(GetHotspotManager()->GetDeleteTable().GetAllCommittedBarriers().size(),
            1U);

  const auto obsolete_barriers = GetHotspotManager()
                                     ->GetDeleteTable()
                                     .GetObsoleteBarrierRecords(
                                         kMaxSequenceNumber);
  ASSERT_EQ(obsolete_barriers.size(), 1U);

  (void)(::testing::GTEST_FLAG(death_test_style) = "threadsafe");
  ASSERT_EXIT(
      {
        InjectManifestSyncFailure();
        static_cast<void>(PersistBarrierEraseRecords(obsolete_barriers));
      },
      ::testing::KilledBySignal(SIGABRT), "");

  EXPECT_EQ(GetHotspotManager()->GetDeleteTable().GetAllCommittedBarriers().size(),
            1U);

  ASSERT_OK(PersistBarrierEraseRecords(obsolete_barriers));
  for (const auto& record : obsolete_barriers) {
    GetHotspotManager()->GetDeleteTable().EraseCommittedBarrier(
        record.key, record.scan_min_csn, record.publish_csn,
        record.publish_lsn);
  }
  EXPECT_TRUE(
      GetHotspotManager()->GetDeleteTable().GetAllCommittedBarriers().empty());

  CheckpointColumnFamilies();
  ReopenWithDeltaColumnFamilyNoDelete();
  EXPECT_TRUE(
      GetHotspotManager()->GetDeleteTable().GetAllCommittedBarriers().empty());
}

TEST_F(GDCTTxnTest, FileRefDeltaManifestSyncFailureAbortsAfterXlogPersist) {
  const std::string key = MakeDeltaKey(1, 1, 1050, 1, 1);
  const std::string sentinel_key = MakeDeltaKey(1, 1, 1051, 1, 1);
  const GDCTKey gdct_key = ExtractGDCTKeyOrDie(key);
  constexpr Xid kBaseXid = 1060;
  constexpr Xid kSentinelXid = 1061;
  constexpr Xid kMergeXid = 1062;

  ASSERT_NE(CommitBaselineValue(key, "old-value", kBaseXid), kInvalidCsn);
  ASSERT_NE(CommitBaselineValue(sentinel_key, "sentinel", kSentinelXid),
            kInvalidCsn);
  FlushDeltaCF();

  Transaction* txn = BeginNamedTxn(kMergeXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(TxnSetSnapshot(txn));
  SimulateMergeScanBarrier(txn);
  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ASSERT_NE(CommitTxnAndRefreshOldestXid(txn, kMergeXid), kInvalidCsn);
  delete txn;

  ASSERT_OK(db->DisableFileDeletions());
  AdvanceOldestLsnPast(kMergeXid);
  CompactDeltaCF();
  ASSERT_EQ(GetHotspotManager()->GetDeleteTable().GetRefCount(gdct_key), 1);

  (void)(::testing::GTEST_FLAG(death_test_style) = "threadsafe");
  ASSERT_EXIT(
      {
        InjectManifestSyncFailure();
        static_cast<void>(db->EnableFileDeletions(true));
      },
      ::testing::KilledBySignal(SIGABRT), "");
}

TEST_F(GDCTTxnTest, MissingGDCTPropertyOnLiveSstDisablesBarrierPruneAfterReopen) {
  const std::string key = MakeDeltaKey(1, 1, 1060, 1, 1);
  const std::string sentinel_key = MakeDeltaKey(1, 1, 1061, 1, 1);
  const std::string external_key = MakeDeltaKey(1, 1, 5000, 1, 1);
  constexpr Xid kBaseXid = 1070;
  constexpr Xid kSentinelXid = 1071;
  constexpr Xid kMergeXid = 1072;

  ASSERT_NE(CommitBaselineValue(key, "old-value", kBaseXid), kInvalidCsn);
  ASSERT_NE(CommitBaselineValue(sentinel_key, "sentinel", kSentinelXid),
            kInvalidCsn);
  FlushDeltaCF();

  Transaction* txn = BeginNamedTxn(kMergeXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(TxnSetSnapshot(txn));
  SimulateMergeScanBarrier(txn);
  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ASSERT_NE(CommitTxnAndRefreshOldestXid(txn, kMergeXid), kInvalidCsn);
  delete txn;

  ASSERT_OK(db->DisableFileDeletions());
  AdvanceOldestLsnPast(kMergeXid);
  CompactDeltaCF();

  IngestExternalDeltaSstWithoutGDCTProperty({{external_key, "external-live"}},
                                            1);

  CheckpointColumnFamilies();
  ReopenWithDeltaColumnFamilyNoDelete();

  ASSERT_EQ(GetHotspotManager()->GetDeleteTable().GetAllCommittedBarriers().size(),
            1U);
  GetHotspotManager()->PruneObsoleteBarriersIfNeeded();
  EXPECT_EQ(GetHotspotManager()->GetDeleteTable().GetAllCommittedBarriers().size(),
            1U);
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

  std::map<uint64_t, bool> expected_barrier_cuids;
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
  SimulateMergeScanBarrier(txn);

      switch (cuid_idx % 4) {
        case 0:
          ASSERT_OK(txn->Delete(delta_cf_, row1));
          ASSERT_OK(txn->FlushWriteBufferToDB());
          ASSERT_NE(CommitTxnAndRefreshOldestXid(txn, next_xid - 1),
                    kInvalidCsn);
          expected_visible.erase(row1);
          expected_visible.erase(row2);
          expected_visible.erase(row3);
          if (!expected_barrier_cuids[cuid]) {
            expected_barrier_cuids[cuid] = true;
            ++expected_committed_barriers;
          }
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
          if (!expected_barrier_cuids[cuid]) {
            expected_barrier_cuids[cuid] = true;
            ++expected_committed_barriers;
          }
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

  ASSERT_EQ(GetHotspotManager()->GetDeleteTable().GetAllCommittedBarriers().size(),
            expected_committed_barriers);

  FlushDeltaCF();
  AdvanceOldestLsnPast(next_xid);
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

  EXPECT_LE(GetHotspotManager()->GetDeleteTable().GetAllCommittedBarriers().size(),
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

TEST_F(GDCTTxnTest, CompactionKeepsCommittedOldVersionLogicallyHidden) {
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
  SimulateMergeScanBarrier(txn);
  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  CommitSequenceNumber merge_commit_csn = kInvalidCsn;
  ASSERT_OK(TxnCommit(txn, &merge_commit_csn));
  delete txn;
  oldest_xid_getter_.RefreshOldestXid(kMergeXid + 1);

  ASSERT_NE(CommitBaselineValue(sentinel_key, "sentinel-v2", kSentinelXid2),
            kInvalidCsn);
  FlushDeltaCF();
  AdvanceOldestLsnPast(kSentinelXid2);

  auto versions_before = ReadAllVersions(key);
  ASSERT_EQ(versions_before.size(), 1U);
  EXPECT_EQ(versions_before.begin()->second, baseline_csn);

  CompactDeltaCF();

  auto versions_after = ReadAllVersions(key);
  ASSERT_LE(versions_after.size(), 1U);
  if (!versions_after.empty()) {
    EXPECT_EQ(versions_after.begin()->second, baseline_csn);
  }
  ExpectNotFoundAt(GetCurrentCsn(), key);
}

TEST_F(GDCTTxnTest, CompactionOldestLsnFenceDoesNotExposeHiddenVersion) {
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
  SimulateMergeScanBarrier(txn);
  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  CommitSequenceNumber merge_commit_csn = kInvalidCsn;
  ASSERT_OK(TxnCommit(txn, &merge_commit_csn));
  delete txn;
  oldest_xid_getter_.RefreshOldestXid(kMergeXid + 1);

  ASSERT_NE(CommitBaselineValue(sentinel_key, "sentinel-v2", kSentinelXid2),
            kInvalidCsn);
  FlushDeltaCF();

  CompactDeltaCF();

  auto versions_blocked = ReadAllVersions(key);
  ASSERT_EQ(versions_blocked.size(), 1U);

  AdvanceOldestLsnPast(kSentinelXid2);
  CompactDeltaCF();

  auto versions_after = ReadAllVersions(key);
  ASSERT_LE(versions_after.size(), 1U);
  if (!versions_after.empty()) {
    EXPECT_EQ(versions_after.begin()->second, baseline_csn);
  }
  ExpectNotFoundAt(GetCurrentCsn(), key);
}

TEST_F(GDCTTxnTest, GDCTAutoCompactionDoesNotUseTrivialMove) {
  // This is the only configuration where an L0 file would otherwise be
  // eligible for a metadata-only move: GDCT remains enabled while Delta L0
  // partitioning is disabled.
  options.delta_options.enable_l0_partition = false;
  options.level0_file_num_compaction_trigger = 1;
  ReopenWithDeltaColumnFamily();

  std::atomic<int> trivial_moves{0};
  std::atomic<int> non_trivial_compactions{0};
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::BackgroundCompaction:TrivialMove", [&](void*) {
        trivial_moves.fetch_add(1, std::memory_order_relaxed);
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::BackgroundCompaction:NonTrivial", [&](void*) {
        non_trivial_compactions.fetch_add(1, std::memory_order_relaxed);
      });
  SyncPoint::GetInstance()->EnableProcessing();

  const std::string key = MakeDeltaKey(1, 1, 4901, 1, 1);
  ASSERT_NE(CommitBaselineValue(key, "value", /*xid=*/150), kInvalidCsn);
  FlushDeltaCF();
  ASSERT_OK(GetDBImpl()->TEST_WaitForCompact());

  ClearSyncPointCallbacks();
  EXPECT_EQ(0, trivial_moves.load(std::memory_order_relaxed));
  EXPECT_GT(non_trivial_compactions.load(std::memory_order_relaxed), 0);
}

TEST_F(GDCTTxnTest,
       CompactionPhysicallyDropsHiddenVersionOnlyAfterOldestLsnFence) {
  const std::string key = MakeDeltaKey(1, 1, 49, 15, 1);
  const std::string sentinel_key = MakeDeltaKey(1, 1, 4900, 1, 1);
  constexpr Xid kBaselineXid = 151;
  constexpr Xid kSentinelXid1 = 152;
  constexpr Xid kMergeXid = 153;
  constexpr Xid kSentinelXid2 = 154;

  ASSERT_NE(CommitBaselineValue(key, "old-value", kBaselineXid), kInvalidCsn);
  ASSERT_NE(CommitBaselineValue(sentinel_key, "sentinel-v1", kSentinelXid1),
            kInvalidCsn);
  FlushDeltaCF();

  Transaction* txn = BeginNamedTxn(kMergeXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(TxnSetSnapshot(txn));
  SimulateMergeScanBarrier(txn);
  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ASSERT_NE(CommitTxnAndRefreshOldestXid(txn, kMergeXid), kInvalidCsn);
  delete txn;

  CompactDeltaCF();
  const auto versions_before_fence = ReadAllVersions(key);
  ASSERT_EQ(versions_before_fence.size(), 1U);

  ASSERT_NE(CommitBaselineValue(sentinel_key, "sentinel-v2", kSentinelXid2),
            kInvalidCsn);
  FlushDeltaCF();
  AdvanceOldestLsnPast(kSentinelXid2);
  CompactDeltaCF();

  const auto versions_after_fence = ReadAllVersions(key);
  EXPECT_TRUE(versions_after_fence.empty());
  ExpectNotFoundAt(GetCurrentCsn(), key);
}

TEST_F(GDCTTxnTest,
       CompactionDropsOldVersionButKeepsPostBarrierVersionAfterFence) {
  const std::string key = MakeDeltaKey(1, 1, 50, 16, 1);
  const std::string sentinel_key = MakeDeltaKey(1, 1, 5000, 1, 1);
  constexpr Xid kBaselineXid = 161;
  constexpr Xid kSentinelXid1 = 162;
  constexpr Xid kMergeXid = 163;
  constexpr Xid kSentinelXid2 = 164;

  ASSERT_NE(CommitBaselineValue(key, "old-value", kBaselineXid), kInvalidCsn);
  ASSERT_NE(CommitBaselineValue(sentinel_key, "sentinel-v1", kSentinelXid1),
            kInvalidCsn);
  FlushDeltaCF();

  Transaction* txn = BeginNamedTxn(kMergeXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(TxnSetSnapshot(txn));
  SimulateMergeScanBarrier(txn);
  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ASSERT_OK(txn->Put(delta_cf_, key, "new-value"));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  const CommitSequenceNumber commit_csn =
      CommitTxnAndRefreshOldestXid(txn, kMergeXid);
  delete txn;
  ASSERT_NE(commit_csn, kInvalidCsn);

  CompactDeltaCF();
  const auto versions_before_fence = ReadAllVersions(key);
  ASSERT_EQ(versions_before_fence.size(), 2U);

  ASSERT_NE(CommitBaselineValue(sentinel_key, "sentinel-v2", kSentinelXid2),
            kInvalidCsn);
  FlushDeltaCF();
  AdvanceOldestLsnPast(kSentinelXid2);
  std::atomic<uint64_t> zeroed_sequences{0};
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->SetCallBack(
      "CompactionIterator::PrepareOutput:ZeroingSeq",
      [&](void* arg) {
        const auto* const ikey =
            reinterpret_cast<const ParsedInternalKey*>(arg);
        ASSERT_NE(ikey, nullptr);
        if (ikey->user_key == key) {
          zeroed_sequences.fetch_add(1);
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  CompactDeltaCF();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  EXPECT_EQ(zeroed_sequences.load(), 0U);

  const auto versions_after_fence = ReadAllVersions(key);
  ASSERT_EQ(versions_after_fence.size(), 1U);
  EXPECT_EQ(versions_after_fence.begin()->second, commit_csn);
  ExpectReadValueAt(GetCurrentCsn(), key, "new-value");
}

TEST_F(GDCTTxnTest, ReopenRecoversCommittedBarrierVisibility) {
  const std::string key = MakeDeltaKey(1, 1, 50, 15, 1);
  constexpr Xid kBaselineXid = 19;
  constexpr Xid kMergeXid = 20;

  const CommitSequenceNumber baseline_csn =
      CommitBaselineValue(key, "old-value", kBaselineXid);
  ASSERT_NE(baseline_csn, kInvalidCsn);
  FlushDeltaCF();

  Transaction* txn = BeginNamedTxn(kMergeXid);
  ASSERT_NE(txn, nullptr);
  ASSERT_OK(TxnSetSnapshot(txn));
  SimulateMergeScanBarrier(txn);
  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  CommitSequenceNumber merge_commit_csn = kInvalidCsn;
  ASSERT_OK(TxnCommit(txn, &merge_commit_csn));
  delete txn;
  oldest_xid_getter_.RefreshOldestXid(kMergeXid + 1);

  ASSERT_EQ(GetHotspotManager()->GetDeleteTable().GetAllCommittedBarriers().size(),
            1U);

  ReopenWithDeltaColumnFamilyNoDelete();

  ASSERT_EQ(GetHotspotManager()->GetDeleteTable().GetAllCommittedBarriers().size(),
            1U);
  auto versions = ReadAllVersions(key);
  ASSERT_EQ(versions.size(), 1U);
  ExpectReadValueAt(merge_commit_csn, key, "old-value");
  ExpectNotFoundAt(GetCurrentCsn(), key);
}

TEST_F(GDCTTxnTest, ReopenRecoversManyManifestBarriersAfterCheckpoint) {
  constexpr uint64_t kBarrierCount = 40;
  for (uint64_t index = 0; index < kBarrierCount; ++index) {
    const std::string key = MakeDeltaKey(1, 1, 600 + index, 1, 1);
    const Xid base_xid = static_cast<Xid>(300 + index * 2);
    const Xid merge_xid = static_cast<Xid>(301 + index * 2);

    ASSERT_NE(CommitBaselineValue(key, "old-value", base_xid), kInvalidCsn);

    Transaction* txn = BeginNamedTxn(merge_xid);
    ASSERT_NE(txn, nullptr);
    ASSERT_OK(TxnSetSnapshot(txn));
    SimulateMergeScanBarrier(txn);
    ASSERT_OK(txn->Delete(delta_cf_, key));
    ASSERT_OK(txn->FlushWriteBufferToDB());
    ASSERT_NE(CommitTxnAndRefreshOldestXid(txn, merge_xid), kInvalidCsn);
    delete txn;
  }

  CheckpointColumnFamilies();
  ReopenWithDeltaColumnFamilyNoDelete();

  ASSERT_GE(GetHotspotManager()->GetDeleteTable().GetAllCommittedBarriers().size(),
            kBarrierCount);
  ExpectNotFoundAt(GetCurrentCsn(), MakeDeltaKey(1, 1, 600, 1, 1));
  ExpectNotFoundAt(GetCurrentCsn(),
                   MakeDeltaKey(1, 1, 600 + kBarrierCount - 1, 1, 1));
}

}  // namespace

// =============================================================================
// New tests for the redesigned GDCT (4-condition, committed_barriers vector,
// scan_min_csn, row_csn, multi-cuid per txn)
// =============================================================================

// --- 4-condition boundary tests (unit test level) ---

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

TEST(GlobalDeleteCountTableTest, MultipleBarriersOlderReaderOnlyAffectedByFirst) {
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

TEST(GlobalDeleteCountTableTest,
     PruneUsesFileRefMinSeqToIgnoreNewerOnlyFiles) {
  GlobalDeleteCountTable table(4);
  const GDCTKey key = MakeGDCTKey(1, 1, 203);
  table.PublishCommittedRecord(key, 50, 80, 100);
  table.PublishCommittedRecord(key, 150, 180, 200);

  table.ApplyFlushChange(key, GDCTFileRef{/*file_id=*/1001, /*min_seq=*/150});

  const auto obsolete = table.GetObsoleteBarrierRecords(/*min_unflushed_seq=*/201);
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

  EXPECT_TRUE(table.GetObsoleteBarrierRecords(/*min_unflushed_seq=*/300)
                  .empty());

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

TEST_F(GDCTTxnTest, LsnOrderDiffersFromCsnOrderProtectsLateCommit) {
  // Simulate: T1 writes first (lower LSN) but commits later (higher CSN)
  // T2 writes second (higher LSN) but commits first (lower CSN)
  const std::string key_t1 = MakeDeltaKey(1, 1, 400, 1, 1);
  const std::string key_t2 = MakeDeltaKey(1, 1, 400, 2, 1);
  constexpr Xid kT2Xid = 50;
  constexpr Xid kT1Xid = 51;
  constexpr Xid kMergeXid = 52;

  // T2 commits first (lower CSN)
  ASSERT_NE(CommitBaselineValue(key_t2, "t2-val", kT2Xid), kInvalidCsn);
  // T1 commits second (higher CSN)
  const CommitSequenceNumber t1_csn =
      CommitBaselineValue(key_t1, "t1-val", kT1Xid);
  ASSERT_NE(t1_csn, kInvalidCsn);

  // Merge scan sees both. scan_min_csn is set from the merge snapshot.
  Transaction* txn = BeginNamedTxn(kMergeXid);
  ASSERT_OK(TxnSetSnapshot(txn));
  SimulateMergeScanBarrier(txn);
  ASSERT_OK(txn->Delete(delta_cf_, key_t1));
  ASSERT_OK(txn->Delete(delta_cf_, key_t2));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  CommitSequenceNumber merge_csn = kInvalidCsn;
  ASSERT_OK(TxnCommit(txn, &merge_csn));
  delete txn;
  oldest_xid_getter_.RefreshOldestXid(kMergeXid + 1);

  // Both should be hidden for a reader after merge
  ExpectNotFoundAt(GetCurrentCsn(), key_t1);
  ExpectNotFoundAt(GetCurrentCsn(), key_t2);
}

// --- Integration: scan_min_csn protects concurrent late commit ---

TEST_F(GDCTTxnTest, ScanMinCsnProtectsConcurrentLateCommit) {
  // T1 puts data, T2 does merge. T3 puts data with LSN < merge barrier
  // but commits AFTER merge (higher CSN). T3's data must survive.
  const std::string key = MakeDeltaKey(1, 1, 600, 1, 1);
  const std::string key_late = MakeDeltaKey(1, 1, 600, 2, 1);
  constexpr Xid kBaseXid = 80;
  constexpr Xid kMergeXid = 81;
  constexpr Xid kLateXid = 82;

  ASSERT_NE(CommitBaselineValue(key, "base-val", kBaseXid), kInvalidCsn);

  // Start merge txn
  Transaction* merge_txn = BeginNamedTxn(kMergeXid);
  ASSERT_OK(TxnSetSnapshot(merge_txn));
  SimulateMergeScanBarrier(merge_txn);

  // Late writer puts data (gets LSN within merge barrier range)
  // but hasn't committed yet at merge scan time
  Transaction* late_txn = BeginNamedTxn(kLateXid);
  ASSERT_OK(late_txn->Put(delta_cf_, key_late, "late-val"));
  ASSERT_OK(late_txn->FlushWriteBufferToDB());

  // Merge deletes the base key
  ASSERT_OK(merge_txn->Delete(delta_cf_, key));
  ASSERT_OK(merge_txn->FlushWriteBufferToDB());
  CommitSequenceNumber merge_csn = kInvalidCsn;
  ASSERT_OK(TxnCommit(merge_txn, &merge_csn));
  delete merge_txn;
  oldest_xid_getter_.RefreshOldestXid(kMergeXid + 1);

  // Late writer commits AFTER merge (higher CSN)
  CommitSequenceNumber late_csn = kInvalidCsn;
  ASSERT_OK(TxnCommit(late_txn, &late_csn));
  delete late_txn;
  oldest_xid_getter_.RefreshOldestXid(kLateXid + 1);

  ASSERT_GT(late_csn, merge_csn);

  // Base key hidden (committed before merge)
  ExpectNotFoundAt(GetCurrentCsn(), key);
  // Late key VISIBLE (row_csn >= scan_min_csn).
  ExpectReadValueAt(GetCurrentCsn(), key_late, "late-val");
}

// --- Persistence: scan_min_csn field ---

TEST_F(GDCTTxnTest, ManifestBarrierContainsScanMinCsnAfterReopen) {
  const std::string key = MakeDeltaKey(1, 1, 700, 1, 1);
  constexpr Xid kBaseXid = 90;
  constexpr Xid kMergeXid = 91;

  ASSERT_NE(CommitBaselineValue(key, "old-val", kBaseXid), kInvalidCsn);

  Transaction* txn = BeginNamedTxn(kMergeXid);
  ASSERT_OK(TxnSetSnapshot(txn));
  SimulateMergeScanBarrier(txn);
  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  CommitSequenceNumber merge_csn = kInvalidCsn;
  ASSERT_OK(TxnCommit(txn, &merge_csn));
  delete txn;
  oldest_xid_getter_.RefreshOldestXid(kMergeXid + 1);

  const auto before = GetHotspotManager()->GetDeleteTable().GetAllCommittedBarriers();
  ASSERT_EQ(before.size(), 1U);
  const uint64_t expected_scan_min_csn = before[0].scan_min_csn;
  ASSERT_GT(expected_scan_min_csn, 0U);

  CheckpointColumnFamilies();
  ReopenWithDeltaColumnFamilyNoDelete();

  const auto after = GetHotspotManager()->GetDeleteTable().GetAllCommittedBarriers();
  ASSERT_EQ(after.size(), 1U);
  EXPECT_EQ(after[0].scan_min_csn, expected_scan_min_csn);
  EXPECT_EQ(after[0].publish_lsn, before[0].publish_lsn);
  EXPECT_EQ(after[0].publish_csn, before[0].publish_csn);
}

TEST_F(GDCTTxnTest, MultipleBarriersRecoveredAfterReopen) {
  const std::string key = MakeDeltaKey(1, 1, 710, 1, 1);
  constexpr Xid kBaseXid = 95;
  constexpr Xid kMerge1Xid = 96;
  constexpr Xid kUpdateXid = 97;
  constexpr Xid kMerge2Xid = 98;

  ASSERT_NE(CommitBaselineValue(key, "v1", kBaseXid), kInvalidCsn);

  // First merge
  Transaction* txn1 = BeginNamedTxn(kMerge1Xid);
  ASSERT_OK(TxnSetSnapshot(txn1));
  SimulateMergeScanBarrier(txn1);
  ASSERT_OK(txn1->Delete(delta_cf_, key));
  ASSERT_OK(txn1->FlushWriteBufferToDB());
  ASSERT_NE(CommitTxnAndRefreshOldestXid(txn1, kMerge1Xid), kInvalidCsn);
  delete txn1;

  // Update after first merge
  ASSERT_NE(CommitBaselineValue(key, "v2", kUpdateXid), kInvalidCsn);

  // Second merge
  Transaction* txn2 = BeginNamedTxn(kMerge2Xid);
  ASSERT_OK(TxnSetSnapshot(txn2));
  SimulateMergeScanBarrier(txn2);
  ASSERT_OK(txn2->Delete(delta_cf_, key));
  ASSERT_OK(txn2->FlushWriteBufferToDB());
  ASSERT_NE(CommitTxnAndRefreshOldestXid(txn2, kMerge2Xid), kInvalidCsn);
  delete txn2;

  const auto before = GetHotspotManager()->GetDeleteTable().GetAllCommittedBarriers();
  ASSERT_EQ(before.size(), 2U);

  CheckpointColumnFamilies();
  ReopenWithDeltaColumnFamilyNoDelete();

  const auto after = GetHotspotManager()->GetDeleteTable().GetAllCommittedBarriers();
  ASSERT_EQ(after.size(), 2U);
}

// --- SetDeltaMergeScanBarrier interface ---

TEST_F(GDCTTxnTest, PlainDeltaDeleteWithoutMergeBarrierUsesPhysicalTombstone) {
  const std::string key = MakeDeltaKey(1, 1, 800, 1, 1);
  constexpr Xid kBaseXid = 100;
  constexpr Xid kDeleteXid = 101;

  ASSERT_NE(CommitBaselineValue(key, "old-val", kBaseXid), kInvalidCsn);

  Transaction* txn = BeginNamedTxn(kDeleteXid);
  ASSERT_OK(txn->Delete(delta_cf_, key));
  CommitSequenceNumber delete_csn = kInvalidCsn;
  ASSERT_OK(TxnCommit(txn, &delete_csn));
  delete txn;
  oldest_xid_getter_.RefreshOldestXid(kDeleteXid + 1);

  EXPECT_TRUE(GetHotspotManager()
                  ->GetDeleteTable()
                  .GetAllCommittedBarriers()
                  .empty());
  ExpectReadValueAt(delete_csn, key, "old-val");
  ExpectNotFoundAt(GetCurrentCsn(), key);
}

TEST_F(GDCTTxnTest, CommitWithDataPublishesBarrierWithoutExplicitFlush) {
  const std::string key = MakeDeltaKey(1, 1, 801, 1, 1);
  constexpr Xid kBaseXid = 102;
  constexpr Xid kMergeXid = 103;

  ASSERT_NE(CommitBaselineValue(key, "old-val", kBaseXid), kInvalidCsn);

  Transaction* txn = BeginNamedTxn(kMergeXid);
  ASSERT_OK(TxnSetSnapshot(txn));
  SimulateMergeScanBarrier(txn);
  ASSERT_OK(txn->Delete(delta_cf_, key));

  CommitSequenceNumber merge_csn = kInvalidCsn;
  ASSERT_OK(TxnCommit(txn, &merge_csn));
  delete txn;
  oldest_xid_getter_.RefreshOldestXid(kMergeXid + 1);

  const auto barriers =
      GetHotspotManager()->GetDeleteTable().GetAllCommittedBarriers();
  ASSERT_EQ(barriers.size(), 1U);
  EXPECT_EQ(barriers[0].publish_csn, merge_csn);
  EXPECT_GT(barriers[0].scan_min_csn, 0U);
  EXPECT_GT(barriers[0].publish_lsn, 0U);

  ExpectNotFoundAt(GetCurrentCsn(), key);
}

TEST_F(GDCTTxnTest, GDCTDeleteFastPathFoldsSameCUIDDeletesIntoSingleMarker) {
  const std::string row1 = MakeDeltaKey(1, 1, 802, 1, 1);
  const std::string row2 = MakeDeltaKey(1, 1, 802, 2, 1);
  const std::string row3 = MakeDeltaKey(1, 1, 802, 3, 1);
  constexpr Xid kBaseXid1 = 104;
  constexpr Xid kBaseXid2 = 105;
  constexpr Xid kBaseXid3 = 106;
  constexpr Xid kMergeXid = 107;

  ASSERT_NE(CommitBaselineValue(row1, "row1", kBaseXid1), kInvalidCsn);
  ASSERT_NE(CommitBaselineValue(row2, "row2", kBaseXid2), kInvalidCsn);
  ASSERT_NE(CommitBaselineValue(row3, "row3", kBaseXid3), kInvalidCsn);

  Transaction* txn = BeginNamedTxn(kMergeXid);
  ASSERT_OK(TxnSetSnapshot(txn));
  SimulateMergeScanBarrier(txn);
  auto delete_with_sliceparts = [&](const std::string& key) {
    Slice key_parts_storage[2] = {
        Slice(key.data(), kDeltaBinaryKeyCuidOffset),
        Slice(key.data() + kDeltaBinaryKeyCuidOffset,
              key.size() - kDeltaBinaryKeyCuidOffset)};
    SliceParts key_parts(key_parts_storage, 2);
    return txn->Delete(delta_cf_, key_parts);
  };

  const size_t before_delete_bytes = txn->GetWriteBatch()->GetDataSize();
  ASSERT_OK(delete_with_sliceparts(row1));
  ASSERT_EQ(txn->GetNumDeletes(), 1U);
  const size_t after_first_delete_bytes = txn->GetWriteBatch()->GetDataSize();
  ASSERT_GT(after_first_delete_bytes, before_delete_bytes);
  ASSERT_OK(txn->FlushWriteBufferToDB());
  const size_t after_marker_flush_bytes = txn->GetWriteBatch()->GetDataSize();

  ASSERT_OK(txn->Delete(delta_cf_, row2));
  ASSERT_OK(delete_with_sliceparts(row3));
  ASSERT_EQ(txn->GetNumDeletes(), 3U);
  ASSERT_EQ(txn->GetWriteBatch()->GetDataSize(), after_marker_flush_bytes);

  CommitSequenceNumber merge_csn = kInvalidCsn;
  ASSERT_OK(TxnCommit(txn, &merge_csn));
  delete txn;
  oldest_xid_getter_.RefreshOldestXid(kMergeXid + 1);

  const auto barriers =
      GetHotspotManager()->GetDeleteTable().GetAllCommittedBarriers();
  ASSERT_EQ(barriers.size(), 1U);
  EXPECT_EQ(barriers[0].publish_csn, merge_csn);
  EXPECT_GT(barriers[0].publish_lsn, 0U);

  const auto stats = GetHotspotManager()->GetRuntimeStats();
  EXPECT_EQ(stats.gdct_delete_fast_path_rows, 3U);
  EXPECT_EQ(stats.gdct_delete_fast_path_markers, 1U);
  EXPECT_EQ(stats.gdct_delete_fast_path_cuids, 1U);
  EXPECT_EQ(stats.gdct_delete_fast_path_skipped_locks, 2U);
  EXPECT_EQ(stats.gdct_intercepted_delete_records, 1U);
  EXPECT_EQ(stats.gdct_committed_barriers, 1U);

  ExpectNotFoundAt(GetCurrentCsn(), row1);
  ExpectNotFoundAt(GetCurrentCsn(), row2);
  ExpectNotFoundAt(GetCurrentCsn(), row3);
}

TEST_F(GDCTTxnTest, GDCTDeleteFastPathSkipsAlreadyInvisibleKey) {
  const std::string key = MakeDeltaKey(1, 1, 803, 1, 1);
  constexpr Xid kBaseXid = 108;
  constexpr Xid kMergeXid = 109;
  constexpr Xid kRepeatMergeXid = 110;

  ASSERT_NE(CommitBaselineValue(key, "row", kBaseXid), kInvalidCsn);

  Transaction* merge_txn = BeginNamedTxn(kMergeXid);
  ASSERT_OK(TxnSetSnapshot(merge_txn));
  SimulateMergeScanBarrier(merge_txn);
  ASSERT_OK(merge_txn->Delete(delta_cf_, key));
  ASSERT_EQ(merge_txn->GetNumDeletes(), 1U);

  CommitSequenceNumber merge_csn = kInvalidCsn;
  ASSERT_OK(TxnCommit(merge_txn, &merge_csn));
  delete merge_txn;
  oldest_xid_getter_.RefreshOldestXid(kMergeXid + 1);

  auto barriers = GetHotspotManager()->GetDeleteTable().GetAllCommittedBarriers();
  ASSERT_EQ(barriers.size(), 1U);
  EXPECT_EQ(barriers[0].publish_csn, merge_csn);
  ExpectNotFoundAt(GetCurrentCsn(), key);

  const auto stats_after_first_delete = GetHotspotManager()->GetRuntimeStats();
  EXPECT_EQ(stats_after_first_delete.gdct_delete_fast_path_rows, 1U);
  EXPECT_EQ(stats_after_first_delete.gdct_delete_fast_path_markers, 1U);
  EXPECT_EQ(stats_after_first_delete.gdct_delete_fast_path_cuids, 1U);
  EXPECT_EQ(stats_after_first_delete.gdct_committed_barriers, 1U);

  Transaction* repeat_txn = BeginNamedTxn(kRepeatMergeXid);
  ASSERT_OK(TxnSetSnapshot(repeat_txn));
  SimulateMergeScanBarrier(repeat_txn);

  const size_t before_delete_bytes = repeat_txn->GetWriteBatch()->GetDataSize();
  ASSERT_OK(repeat_txn->Delete(delta_cf_, key));
  ASSERT_EQ(repeat_txn->GetNumDeletes(), 0U);
  ASSERT_EQ(repeat_txn->GetWriteBatch()->GetDataSize(), before_delete_bytes);

  const auto stats_after_noop_delete = GetHotspotManager()->GetRuntimeStats();
  EXPECT_EQ(stats_after_noop_delete.gdct_delete_fast_path_rows,
            stats_after_first_delete.gdct_delete_fast_path_rows);
  EXPECT_EQ(stats_after_noop_delete.gdct_delete_fast_path_markers,
            stats_after_first_delete.gdct_delete_fast_path_markers);
  EXPECT_EQ(stats_after_noop_delete.gdct_delete_fast_path_cuids,
            stats_after_first_delete.gdct_delete_fast_path_cuids);

  ASSERT_OK(repeat_txn->Put(handles_[0], "gdct-repeat-delete-sentinel",
                            "sentinel"));
  CommitSequenceNumber repeat_csn = kInvalidCsn;
  ASSERT_OK(TxnCommit(repeat_txn, &repeat_csn));
  delete repeat_txn;
  oldest_xid_getter_.RefreshOldestXid(kRepeatMergeXid + 1);

  barriers = GetHotspotManager()->GetDeleteTable().GetAllCommittedBarriers();
  ASSERT_EQ(barriers.size(), 1U);
  EXPECT_EQ(barriers[0].publish_csn, merge_csn);
}

TEST_F(GDCTTxnTest, GDCTDeleteFastPathCanBeDisabled) {
  options.delta_options.enable_gdct_delete_fast_path = false;
  ReopenWithDeltaColumnFamily();

  const std::string row1 = MakeDeltaKey(1, 1, 804, 1, 1);
  const std::string row2 = MakeDeltaKey(1, 1, 804, 2, 1);
  constexpr Xid kBaseXid1 = 111;
  constexpr Xid kBaseXid2 = 112;
  constexpr Xid kMergeXid = 113;

  ASSERT_NE(CommitBaselineValue(row1, "row1", kBaseXid1), kInvalidCsn);
  ASSERT_NE(CommitBaselineValue(row2, "row2", kBaseXid2), kInvalidCsn);

  Transaction* txn = BeginNamedTxn(kMergeXid);
  ASSERT_OK(TxnSetSnapshot(txn));
  SimulateMergeScanBarrier(txn);

  const size_t before_delete_bytes = txn->GetWriteBatch()->GetDataSize();
  ASSERT_OK(txn->Delete(delta_cf_, row1));
  const size_t after_first_delete_bytes = txn->GetWriteBatch()->GetDataSize();
  ASSERT_GT(after_first_delete_bytes, before_delete_bytes);
  ASSERT_OK(txn->Delete(delta_cf_, row2));

  CommitSequenceNumber merge_csn = kInvalidCsn;
  ASSERT_OK(TxnCommit(txn, &merge_csn));
  delete txn;
  oldest_xid_getter_.RefreshOldestXid(kMergeXid + 1);

  const auto barriers =
      GetHotspotManager()->GetDeleteTable().GetAllCommittedBarriers();
  ASSERT_EQ(barriers.size(), 1U);
  EXPECT_EQ(barriers[0].publish_csn, merge_csn);

  const auto stats = GetHotspotManager()->GetRuntimeStats();
  EXPECT_EQ(stats.gdct_delete_fast_path_rows, 0U);
  EXPECT_EQ(stats.gdct_delete_fast_path_markers, 0U);
  EXPECT_EQ(stats.gdct_delete_fast_path_cuids, 0U);
  EXPECT_EQ(stats.gdct_delete_fast_path_skipped_locks, 0U);
  EXPECT_EQ(stats.gdct_intercepted_delete_records, 2U);
  EXPECT_EQ(stats.gdct_committed_barriers, 1U);

  ExpectNotFoundAt(GetCurrentCsn(), row1);
  ExpectNotFoundAt(GetCurrentCsn(), row2);
}

TEST_F(GDCTTxnTest, GDCTDeleteFastPathDuplicateLockSkipCanBeDisabled) {
  options.delta_options.enable_gdct_delete_fast_path_skip_duplicate_locks =
      false;
  ReopenWithDeltaColumnFamily();

  const std::string row1 = MakeDeltaKey(1, 1, 805, 1, 1);
  const std::string row2 = MakeDeltaKey(1, 1, 805, 2, 1);
  const std::string row3 = MakeDeltaKey(1, 1, 805, 3, 1);
  constexpr Xid kBaseXid1 = 114;
  constexpr Xid kBaseXid2 = 115;
  constexpr Xid kBaseXid3 = 116;
  constexpr Xid kMergeXid = 117;

  ASSERT_NE(CommitBaselineValue(row1, "row1", kBaseXid1), kInvalidCsn);
  ASSERT_NE(CommitBaselineValue(row2, "row2", kBaseXid2), kInvalidCsn);
  ASSERT_NE(CommitBaselineValue(row3, "row3", kBaseXid3), kInvalidCsn);

  Transaction* txn = BeginNamedTxn(kMergeXid);
  ASSERT_OK(TxnSetSnapshot(txn));
  SimulateMergeScanBarrier(txn);

  const size_t before_delete_bytes = txn->GetWriteBatch()->GetDataSize();
  ASSERT_OK(txn->Delete(delta_cf_, row1));
  const size_t after_first_delete_bytes = txn->GetWriteBatch()->GetDataSize();
  ASSERT_GT(after_first_delete_bytes, before_delete_bytes);
  ASSERT_OK(txn->Delete(delta_cf_, row2));
  ASSERT_OK(txn->Delete(delta_cf_, row3));
  ASSERT_EQ(txn->GetNumDeletes(), 3U);

  CommitSequenceNumber merge_csn = kInvalidCsn;
  ASSERT_OK(TxnCommit(txn, &merge_csn));
  delete txn;
  oldest_xid_getter_.RefreshOldestXid(kMergeXid + 1);

  const auto barriers =
      GetHotspotManager()->GetDeleteTable().GetAllCommittedBarriers();
  ASSERT_EQ(barriers.size(), 1U);
  EXPECT_EQ(barriers[0].publish_csn, merge_csn);

  const auto stats = GetHotspotManager()->GetRuntimeStats();
  EXPECT_EQ(stats.gdct_delete_fast_path_rows, 3U);
  EXPECT_EQ(stats.gdct_delete_fast_path_markers, 1U);
  EXPECT_EQ(stats.gdct_delete_fast_path_cuids, 1U);
  EXPECT_EQ(stats.gdct_delete_fast_path_skipped_locks, 0U);
  EXPECT_EQ(stats.gdct_intercepted_delete_records, 1U);
  EXPECT_EQ(stats.gdct_committed_barriers, 1U);

  ExpectNotFoundAt(GetCurrentCsn(), row1);
  ExpectNotFoundAt(GetCurrentCsn(), row2);
  ExpectNotFoundAt(GetCurrentCsn(), row3);
}

TEST_F(GDCTTxnTest, GDCTDeleteFastPathIgnoresDefaultColumnFamily) {
  ColumnFamilyHandle* default_cf = handles_[0];
  ASSERT_NE(default_cf, nullptr);

  const std::string key = MakeDeltaKey(1, 1, 806, 1, 1);
  constexpr Xid kBaseXid = 118;
  constexpr Xid kMergeXid = 119;

  Transaction* base_txn = BeginNamedTxn(kBaseXid);
  ASSERT_OK(base_txn->Put(default_cf, key, "default-value"));
  CommitSequenceNumber base_csn = kInvalidCsn;
  ASSERT_OK(TxnCommit(base_txn, &base_csn));
  delete base_txn;
  oldest_xid_getter_.RefreshOldestXid(kBaseXid + 1);

  Transaction* txn = BeginNamedTxn(kMergeXid);
  ASSERT_OK(TxnSetSnapshot(txn));
  SimulateMergeScanBarrier(txn);
  ASSERT_OK(txn->Delete(default_cf, key));

  CommitSequenceNumber delete_csn = kInvalidCsn;
  ASSERT_OK(TxnCommit(txn, &delete_csn));
  delete txn;
  oldest_xid_getter_.RefreshOldestXid(kMergeXid + 1);

  // The public non-transactional Get/NewIterator entry points are not
  // supported by GaussdbTxnDB. Inspect the committed internal versions
  // instead: a physical delete must become the base value's xmax.
  ReadOptions read_options;
  read_options.xmin = oldest_xid_getter_.GetOldestXid();
  AllVersionsIterator* iter =
      db->GetAllVersionsForDelta(read_options, default_cf);
  ASSERT_NE(iter, nullptr);

  bool found_deleted_value = false;
  iter->SeekToFirst();
  for (; iter->Valid(); iter->Next()) {
    const VersionEntry entry = iter->Entry();
    if (entry.key != key) {
      continue;
    }
    ASSERT_EQ(entry.xmin_type, SequenceType::CSN);
    ASSERT_EQ(entry.xmax_type, SequenceType::CSN);
    EXPECT_EQ(entry.xmax, delete_csn);
    found_deleted_value = true;
  }
  const Status iter_status = iter->status();
  delete iter;
  ASSERT_OK(iter_status);
  ASSERT_TRUE(found_deleted_value);

  const auto stats = GetHotspotManager()->GetRuntimeStats();
  EXPECT_EQ(stats.gdct_delete_fast_path_rows, 0U);
  EXPECT_EQ(stats.gdct_delete_fast_path_markers, 0U);
  EXPECT_EQ(stats.gdct_delete_fast_path_cuids, 0U);
  EXPECT_EQ(stats.gdct_delete_fast_path_skipped_locks, 0U);
  EXPECT_EQ(stats.gdct_intercepted_delete_records, 0U);
  EXPECT_EQ(stats.gdct_committed_barriers, 0U);
}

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

TEST_F(GDCTTxnTest,
       GetAllVersionsForDeltaCuidPrefixReturnsWholeCuidAndBarrier) {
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
}

TEST_F(GDCTTxnTest, DeltaL0StatsReflectsPartitionPruning) {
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
  const std::string upper = MakeDeltaKey(
      1, 32, std::numeric_limits<uint64_t>::max(),
      std::numeric_limits<uint32_t>::max(), std::numeric_limits<uint64_t>::max());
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
  SetDeltaAutoCompactionEnabled(false);
  SetDeltaL0CompactionTrigger(8);

  std::vector<std::pair<std::string, std::string>> low_before_reopen;
  for (uint32_t tableid = 1; tableid <= 32; ++tableid) {
    low_before_reopen.emplace_back(
        MakeDeltaKey(1, tableid, 1, 1, 1), "low-before-reopen");
  }
  CommitDeltaBatch(low_before_reopen, /*xid=*/4100);
  FlushDeltaCF();

  std::vector<std::pair<std::string, std::string>> high_before_reopen;
  for (uint32_t tableid = 1000; tableid <= 1032; ++tableid) {
    high_before_reopen.emplace_back(
        MakeDeltaKey(1, tableid, 1, 2, 1), "high-before-reopen");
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
    entries_after_split.emplace_back(
        MakeDeltaKey(1, tableid, 1, 3, 1), "low-after-split");
  }
  for (uint32_t tableid = 1000; tableid <= 1032; ++tableid) {
    entries_after_split.emplace_back(
        MakeDeltaKey(1, tableid, 1, 4, 1), "high-after-split");
  }
  CommitDeltaBatch(entries_after_split, /*xid=*/4102);
  FlushDeltaCF();
  ASSERT_EQ(5U,
            delta_cfd->current()->storage_info()->LevelFiles(0).size());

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
  ASSERT_EQ(5U,
            delta_cfd->current()->storage_info()->LevelFiles(0).size());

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

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
