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

#include "db/version_edit.h"
#include "file/file_util.h"
#include "port/port.h"
#include "rocksdb/env.h"
#include "rocksdb/gaussdb/xlog_applyer.h"
#include "rocksdb/sst_file_writer.h"
#include "rocksdb/utilities/table_backup.h"
#include "rocksdb/utilities/transaction_db.h"
#include "test_util/sync_point.h"
#include "tools/table_backup_simulation.h"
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

std::string MakeDefaultKey(uint32_t dbid, uint32_t tableid, uint64_t cuid) {
  std::string key;
  AppendBigEndian32(&key, dbid);
  AppendBigEndian32(&key, tableid);
  AppendBigEndian64(&key, cuid);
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

class GaussdbTableBackupTest : public TransactionTestBase {
 public:
  GaussdbTableBackupTest()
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

    ReopenColumnFamilies();
    EXPECT_OK(DestroyDir(env, dbname + "/table-backups"));
  }

  ~GaussdbTableBackupTest() override {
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
  void ReopenColumnFamilies() {
    for (auto* handle : handles_) {
      delete handle;
    }
    handles_.clear();

    delete db;
    db = nullptr;
    EXPECT_OK(DestroyDB(dbname, options));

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

  void ReopenColumnFamiliesNoDelete(
      bool disable_delta_auto_compactions = false) {
    CloseDBNoDelete();
    OpenColumnFamiliesNoDelete(disable_delta_auto_compactions);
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

  void OpenColumnFamiliesNoDelete(bool disable_delta_auto_compactions =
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

  CommitSequenceNumber CommitTxnAndRefreshOldestXid(Transaction* txn, Xid xid) {
    CommitSequenceNumber commit_csn = kInvalidCsn;
    EXPECT_OK(TxnCommit(txn, &commit_csn));
    oldest_xid_getter_.RefreshOldestXid(xid + 1);
    return commit_csn;
  }

  MockOldestXidGetter oldest_xid_getter_;
  MockXlog xlog_;
  std::atomic<CommitSequenceNumber> csn_;
  std::vector<ColumnFamilyHandle*> handles_;
  ColumnFamilyHandle* delta_cf_ = nullptr;
};

}  // namespace

TEST_F(GaussdbTableBackupTest,
       UpstreamLatestReadsAndFixedBackupSnapshotRemainSeparate) {
  const std::string key = MakeDefaultKey(1, 1, 950);
  ASSERT_NE(CommitBackupDefaultValue(key, "before-S", 950), kInvalidCsn);
  std::unique_ptr<Transaction> reader(BeginNamedTxn(951));
  reader->SetSnapshot();
  ReadOptions read = GetReadOptions();
  read.snapshot_csn += 10;
  ASSERT_OK(reader->SetCsnForValidation(read.snapshot_csn));
  std::unique_ptr<TableBackupReadView> view;
  ASSERT_OK(NewGaussdbTableBackupReadView(db, reader.get(), read, &view));

  // Deliberately commit below C after S to distinguish the two physical read
  // paths. Production Backup requires all C-visible writes published before S;
  // this low-level test is NOT a valid upstream publication protocol.
  std::unique_ptr<Transaction> writer(BeginNamedTxn(952));
  ASSERT_OK(writer->Put(handles_[0], key, "after-S"));
  ASSERT_OK(writer->CommitWithCsn(GetNextCsn()));
  writer.reset();
  std::string value;
  ASSERT_OK(reader->Get(read, handles_[0], key, &value));
  ASSERT_EQ(value, "after-S");
  std::unique_ptr<Iterator> ordinary(reader->GetIterator(read, handles_[0]));
  ordinary->Seek(key);
  ASSERT_TRUE(ordinary->Valid());
  ASSERT_EQ(ordinary->value().ToString(), "after-S");
  ASSERT_OK(ordinary->status());

  std::unique_ptr<Iterator> backup;
  ASSERT_OK(view->NewIterator(handles_[0], read, &backup));
  backup->Seek(key);
  ASSERT_TRUE(backup->Valid());
  ASSERT_EQ(backup->value().ToString(), "before-S");
  ASSERT_OK(backup->status());
}

TEST_F(GaussdbTableBackupTest, UpstreamCommandSequenceHidesLaterOwnFlushedWrites) {
  const std::string key = MakeDefaultKey(1, 1, 953);
  ASSERT_NE(CommitBackupDefaultValue(key, "committed", 953), kInvalidCsn);
  std::unique_ptr<Transaction> txn(BeginNamedTxn(954));
  ASSERT_OK(TxnSetSnapshot(txn.get()));
  const ReadOptions read = GetReadOptions();
  ASSERT_OK(txn->Put(handles_[0], key, "own-later-command"));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  std::string value;
  ASSERT_OK(txn->Get(read, handles_[0], key, &value));
  ASSERT_EQ(value, "committed");
  {
    std::unique_ptr<Iterator> iter(txn->GetIterator(read, handles_[0]));
    iter->Seek(key);
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->value().ToString(), "committed");
    ASSERT_OK(iter->status());
  }
  ASSERT_OK(TxnSetSnapshot(txn.get()));
  ASSERT_OK(txn->Get(read, handles_[0], key, &value));
  ASSERT_EQ(value, "own-later-command");
  ASSERT_OK(txn->Rollback());
}

class DefaultBackupRuntimeTest : public GaussdbTableBackupTest,
                                 public ::testing::WithParamInterface<int> {};

TEST_P(DefaultBackupRuntimeTest, SelectionAndReopenWithoutOptimizations) {
  const int param = GetParam();
  const bool upstream = param % 2 != 0;
  const int population = (param / 2) % 3;  // populated, partial empty, all empty
  const bool all = (param / 6) % 2 != 0;
  const bool subset_restore = param / 12 != 0;
  const std::vector<TableBackupTableIdentity> complete = {
      {1, 1}, {1, 2}, {2, 1}, {1, 3}};  // last table is always empty
  std::unique_ptr<Transaction> writer(BeginNamedTxn(1000));
  uint64_t populated_tables = 0;
  for (size_t table = 0; table < 3; ++table) {
    if (population == 2 || (population == 1 && table != 0)) continue;
    ++populated_tables;
    for (uint64_t cuid = 0; cuid < 16; ++cuid) {
      ASSERT_OK(writer->Put(handles_[0],
                            MakeDefaultKey(complete[table].db_id,
                                           complete[table].table_id, cuid),
                            "value-" + std::to_string(cuid)));
    }
  }
  if (populated_tables != 0) {
    ASSERT_NE(CommitTxnAndRefreshOldestXid(writer.get(), 1000), kInvalidCsn);
  } else {
    ASSERT_OK(writer->Rollback());
  }
  writer.reset();
  // Exercise memtable-only and persisted source data across the matrix.
  if (all) {
    ASSERT_OK(db->Flush(FlushOptions(), handles_[0]));
  }
  const std::vector<TableBackupTableIdentity> selected =
      all ? complete : std::vector<TableBackupTableIdentity>{{1, 1}, {2, 1}};
  auto provider_options = BackupProviderOptions(
      upstream ? GaussdbTableBackupProtection::kUpstreamManaged
               : GaussdbTableBackupProtection::kLocalConservative,
      [&](TestBackupSourceLease* lease) {
        for (const auto& table : selected) {
          lease->targets.push_back({TableBackupColumnFamily::kDefault, table, ""});
        }
      });
  std::unique_ptr<TableBackupContextProvider> provider;
  ASSERT_OK(NewGaussdbTableBackupContextProvider(db, provider_options, &provider));
  DefaultTableBackupRuntimeRequest request;
  request.options.backup_root = dbname + "/table-backups";
  request.options.backup_id = "runtime-" + std::to_string(param);
  request.options.all_tables = all;
  request.options.target_sst_size = 64;
  if (!all) request.tables = selected;
  std::vector<TableBackupTargetIdentity> restore_targets;
  if (subset_restore) {
    restore_targets.push_back({TableBackupColumnFamily::kDefault, {1, 1}});
  }
  SimulationBackupVerificationResult result;
  ASSERT_OK(RunSimulationTableBackup(
      db, handles_[0], provider.get(), request, restore_targets,
      request.options.backup_root + "/runtime-restored", 1ULL << 20, &result));
  ASSERT_TRUE(result.verified);
  ASSERT_EQ(result.backup.table_count, selected.size());
  const uint64_t backed_up_populated =
      population == 2 ? 0 : (population == 1 ? 1 : (all ? 3 : 2));
  ASSERT_EQ(result.backup.entry_count, backed_up_populated * 16);
  ASSERT_EQ(result.restored.table_count, subset_restore ? 1 : selected.size());
  ASSERT_EQ(result.restored.entry_count,
            subset_restore ? (population == 2 ? 0 : 16)
                           : backed_up_populated * 16);
  ASSERT_EQ(result.backup.files.size(), result.backup.file_count + 1);
}

INSTANTIATE_TEST_CASE_P(Baseline, DefaultBackupRuntimeTest,
                        ::testing::Range(0, 24));

TEST_F(GaussdbTableBackupTest, BackupReadViewPinsDefaultAndDeltaSnapshot) {
  const std::string key = MakeDefaultKey(1, 1, 890);
  const std::string delta_key = "backup-delta-key";
  ASSERT_NE(CommitBackupDefaultValue(key, "baseline", 890), kInvalidCsn);
  std::unique_ptr<Transaction> initial_delta(BeginNamedTxn(891));
  ASSERT_OK(initial_delta->Put(delta_cf_, delta_key, "delta-baseline"));
  ASSERT_NE(CommitTxnAndRefreshOldestXid(initial_delta.get(), 891), kInvalidCsn);
  initial_delta.reset();
  std::unique_ptr<Transaction> backup_txn(BeginNamedTxn(892));
  ASSERT_OK(TxnSetSnapshot(backup_txn.get()));
  const ReadOptions read = GetReadOptions();
  ReadOptions bad = read;
  ++bad.snapshot_csn;
  std::unique_ptr<TableBackupReadView> view;
  ASSERT_TRUE(NewGaussdbTableBackupReadView(db, backup_txn.get(), bad, &view)
                  .IsInvalidArgument());
  ASSERT_OK(NewGaussdbTableBackupReadView(db, backup_txn.get(), read, &view));
  std::unique_ptr<Transaction> writer(BeginNamedTxn(893));
  ASSERT_OK(writer->Put(handles_[0], key, "later"));
  ASSERT_OK(writer->Put(delta_cf_, delta_key, "delta-later"));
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
  std::unique_ptr<Iterator> delta_iter;
  ASSERT_OK(view->NewIterator(delta_cf_, read, &delta_iter));
  delta_iter->Seek(delta_key);
  ASSERT_TRUE(delta_iter->Valid());
  ASSERT_EQ(delta_iter->key().ToString(), delta_key);
  ASSERT_EQ(delta_iter->value().ToString(), "delta-baseline");
  delta_iter->Next();
  ASSERT_FALSE(delta_iter->Valid());
  ASSERT_OK(delta_iter->status());
  ASSERT_OK(view->Revalidate());
  ASSERT_OK(backup_txn->SetCsnForValidation(read.snapshot_csn + 1));
  ASSERT_TRUE(view->Revalidate().IsInvalidArgument());
}

TEST_F(GaussdbTableBackupTest, BackupReadViewAcceptsCudescAndRejectsIndex) {
  ColumnFamilyHandle* raw_cudesc = nullptr;
  ColumnFamilyHandle* raw_index = nullptr;
  ASSERT_OK(db->CreateColumnFamily(ColumnFamilyOptions(options), "cudesc",
                                   &raw_cudesc));
  std::unique_ptr<ColumnFamilyHandle> cudesc(raw_cudesc);
  ASSERT_OK(db->CreateColumnFamily(ColumnFamilyOptions(options), "index",
                                   &raw_index));
  std::unique_ptr<ColumnFamilyHandle> index(raw_index);
  std::unique_ptr<Transaction> writer(BeginNamedTxn(894));
  ASSERT_OK(writer->Put(cudesc.get(), "cudesc-key", "cudesc-value"));
  ASSERT_NE(CommitTxnAndRefreshOldestXid(writer.get(), 894), kInvalidCsn);
  writer.reset();
  std::unique_ptr<Transaction> backup_txn(BeginNamedTxn(895));
  ASSERT_OK(TxnSetSnapshot(backup_txn.get()));
  const ReadOptions read = GetReadOptions();
  std::unique_ptr<TableBackupReadView> view;
  ASSERT_OK(NewGaussdbTableBackupReadView(db, backup_txn.get(), read, &view));

  std::unique_ptr<Iterator> iter;
  ASSERT_OK(view->NewIterator(cudesc.get(), read, &iter));
  iter->Seek("cudesc-key");
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->value().ToString(), "cudesc-value");
  iter.reset();
  ASSERT_OK(view->NewIterator(index.get(), read, &iter));
  ASSERT_TRUE(iter->status().IsInvalidArgument());
  iter.reset();
  view.reset();
  backup_txn.reset();
}

TEST_F(GaussdbTableBackupTest, WholeColumnFamilyBackupUsesGaussdbVisibility) {
  ColumnFamilyHandle* raw_cudesc = nullptr;
  ASSERT_OK(db->CreateColumnFamily(ColumnFamilyOptions(options), "cudesc",
                                   &raw_cudesc));
  std::unique_ptr<ColumnFamilyHandle> cudesc(raw_cudesc);
  std::unique_ptr<Transaction> initial(BeginNamedTxn(1890));
  ASSERT_OK(initial->Put(cudesc.get(), "c1", "old-c"));
  ASSERT_OK(initial->Put(delta_cf_, "d1", "old-d"));
  ASSERT_NE(CommitTxnAndRefreshOldestXid(initial.get(), 1890), kInvalidCsn);
  initial.reset();
  const GaussdbTableBackupContext context = SimpleBackupContext();
  std::unique_ptr<Transaction> later(BeginNamedTxn(1891));
  ASSERT_OK(later->Put(cudesc.get(), "c1", "new-c"));
  ASSERT_OK(later->Put(delta_cf_, "d2", "new-d"));
  ASSERT_OK(later->CommitWithCsn(GetNextCsn()));
  later.reset();

  GaussdbBackupColumnFamilies cfs{cudesc.get(), delta_cf_};
  TableBackupOptions backup_options;
  backup_options.backup_root = dbname + "/table-backups";
  backup_options.backup_id = "whole-cf-gauss";
  TableBackupResult backup;
  ASSERT_OK(
      TableBackupEngine::Backup(db, cfs, backup_options, context, &backup));
  ASSERT_EQ(backup.snapshot_csn, context.snapshot_csn);
  ASSERT_EQ(backup.xmin, context.xmin);
  ASSERT_EQ(backup.entry_count, 2U);
  std::map<std::string, std::string> values;
  ASSERT_OK(TableBackupEngine::RestoreColumnFamilyBackup(
      db, cfs, backup.backup_dir,
      [&values](GaussdbBackupColumnFamily cf, const Slice& key,
                const Slice& value) {
        values[(cf == GaussdbBackupColumnFamily::kCUDesc ? "c/" : "d/") +
               key.ToString()] = value.ToString();
        return Status::OK();
      },
      nullptr));
  ASSERT_EQ(values.size(), 2U);
  ASSERT_EQ(values["c/c1"], "old-c");
  ASSERT_EQ(values["d/d1"], "old-d");
}

TEST_F(GaussdbTableBackupTest,
       WholeColumnFamilyRelationFeedsTargetTransaction) {
  ColumnFamilyHandle* raw_cudesc = nullptr;
  ASSERT_OK(db->CreateColumnFamily(ColumnFamilyOptions(options), "cudesc",
                                   &raw_cudesc));
  std::unique_ptr<ColumnFamilyHandle> cudesc(raw_cudesc);
  const std::string source_c = MakeDefaultKey(1, 11, 1);
  const std::string source_d = MakeDefaultKey(1, 11, 2) + std::string(12, 'd');
  const std::string other_c = MakeDefaultKey(1, 12, 1);
  std::unique_ptr<Transaction> initial(BeginNamedTxn(1892));
  ASSERT_OK(initial->Put(cudesc.get(), source_c, "cudesc"));
  ASSERT_OK(initial->Put(delta_cf_, source_d, "delta"));
  ASSERT_OK(initial->Put(cudesc.get(), other_c, "other"));
  ASSERT_NE(CommitTxnAndRefreshOldestXid(initial.get(), 1892), kInvalidCsn);
  initial.reset();

  const auto context = SimpleBackupContext();
  GaussdbBackupColumnFamilies cfs{cudesc.get(), delta_cf_};
  TableBackupOptions backup_options;
  backup_options.backup_root = dbname + "/table-backups";
  backup_options.backup_id = "whole-cf-relation";
  TableBackupResult backup;
  ASSERT_OK(
      TableBackupEngine::Backup(db, cfs, backup_options, context, &backup));
  std::unique_ptr<Transaction> writer(BeginNamedTxn(1893));
  const auto visitor = [&](GaussdbBackupColumnFamily cf, const Slice& key,
                           const Slice& value) {
    std::string rewritten = key.ToString();
    rewritten.replace(4, 4, MakeDefaultKey(1, 22, 0).substr(4, 4));
    return writer->Put(
        cf == GaussdbBackupColumnFamily::kCUDesc ? cudesc.get() : delta_cf_,
        rewritten, value);
  };
  for (const auto cf : {GaussdbBackupColumnFamily::kCUDesc,
                        GaussdbBackupColumnFamily::kDelta}) {
    const GaussdbBackupRelation relation{cf, 1, 11, context.snapshot_csn};
    TableRestoreResult result;
    ASSERT_OK(TableBackupEngine::RestoreColumnFamilyBackup(
        db, cfs, backup.backup_dir, relation, visitor, &result));
    ASSERT_EQ(result.entry_count, 1U);
  }
  ASSERT_NE(CommitTxnAndRefreshOldestXid(writer.get(), 1893), kInvalidCsn);
  writer.reset();
  std::unique_ptr<Transaction> reader(
      db->BeginTransaction(WriteOptions(), TransactionOptions()));
  ASSERT_NE(reader, nullptr);
  std::string value;
  ASSERT_OK(reader->Get(GetReadOptions(), cudesc.get(),
                        MakeDefaultKey(1, 22, 1), &value));
  ASSERT_EQ(value, "cudesc");
  ASSERT_OK(reader->Get(GetReadOptions(), delta_cf_,
                        MakeDefaultKey(1, 22, 2) + std::string(12, 'd'),
                        &value));
  ASSERT_EQ(value, "delta");
  ASSERT_OK(reader->Get(GetReadOptions(), cudesc.get(), other_c, &value));
  ASSERT_EQ(value, "other");
  ASSERT_TRUE(reader
                  ->Get(GetReadOptions(), cudesc.get(),
                        MakeDefaultKey(1, 22, 3), &value)
                  .IsNotFound());
}

TEST_F(GaussdbTableBackupTest, BackupReadViewRejectsForeignColumnFamily) {
  Options foreign_options;
  foreign_options.env = env;
  foreign_options.create_if_missing = true;
  const std::string foreign_path = dbname + "-foreign-backup-cf";
  ASSERT_OK(DestroyDB(foreign_path, foreign_options));
  DB* raw_foreign_db = nullptr;
  ASSERT_OK(DB::Open(foreign_options, foreign_path, &raw_foreign_db));
  std::unique_ptr<DB> foreign_db(raw_foreign_db);
  ColumnFamilyHandle* raw_foreign_cf = nullptr;
  ASSERT_OK(foreign_db->CreateColumnFamily(ColumnFamilyOptions(), "delta",
                                           &raw_foreign_cf));
  std::unique_ptr<ColumnFamilyHandle> foreign_cf(raw_foreign_cf);
  ASSERT_EQ(foreign_cf->GetID(), delta_cf_->GetID());

  std::unique_ptr<Transaction> backup_txn(BeginNamedTxn(896));
  ASSERT_OK(TxnSetSnapshot(backup_txn.get()));
  const ReadOptions read = GetReadOptions();
  std::unique_ptr<TableBackupReadView> view;
  ASSERT_OK(NewGaussdbTableBackupReadView(db, backup_txn.get(), read, &view));
  std::unique_ptr<Iterator> iter;
  ASSERT_OK(view->NewIterator(foreign_cf.get(), read, &iter));
  ASSERT_TRUE(iter->status().IsInvalidArgument());
  iter.reset();
  view.reset();
  backup_txn.reset();
  foreign_cf.reset();
  foreign_db.reset();
  ASSERT_OK(DestroyDB(foreign_path, foreign_options));
}

TEST_F(GaussdbTableBackupTest, LocalBackupProviderBlocksPublicationThroughFinalDirectory) {
  const std::string key = MakeDefaultKey(1, 1, 890);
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
                         MakeDefaultKey(1, 1, 891), "late");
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

TEST_F(GaussdbTableBackupTest, UpstreamBackupProviderAllowsWritesAndPinsLocalHistory) {
  const std::string key = MakeDefaultKey(1, 1, 892);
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
              handles_[0], MakeDefaultKey(1, 1, 893), "late");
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

TEST_F(GaussdbTableBackupTest, ExternalBackupGuaranteesDoNotRequireCustomLeaseClass) {
  // No concurrent writers or DDL; this fixture maintains the real C/xmin
  // prerequisites externally for the whole call, without a token API.
  ASSERT_NE(CommitBackupDefaultValue(MakeDefaultKey(1, 1, 913),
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

TEST_F(GaussdbTableBackupTest, SimpleBackupPreservesSuppliedCsnAcrossLaterCommits) {
  const std::string key = MakeDefaultKey(1, 1, 930);
  const std::string late_key = MakeDefaultKey(1, 1, 931);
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

TEST_F(GaussdbTableBackupTest, VisitBackupCanFeedExistingGaussdbTransaction) {
  const std::string source_key = MakeDefaultKey(1, 1, 960);
  const std::string target_key = MakeDefaultKey(1, 2, 960);
  const std::string other_key = MakeDefaultKey(1, 3, 961);
  ASSERT_NE(CommitBackupDefaultValue(source_key, "source", 960), kInvalidCsn);
  ASSERT_NE(CommitBackupDefaultValue(other_key, "other", 961), kInvalidCsn);

  TableBackupResult backup;
  ASSERT_OK(TableBackupEngine::Backup(
      db, SimpleBackupRequest("visit-transaction"), SimpleBackupContext(),
      &backup));
  TableRestoreOptions restore;
  restore.backup_dir = backup.backup_dir;
  restore.tables = {{1, 1}};
  std::unique_ptr<Transaction> writer(BeginNamedTxn(962));
  ASSERT_NE(writer, nullptr);
  const TableBackupRecordVisitor visitor =
      [&](const TableBackupTargetIdentity& identity, const Slice& key,
          const Slice& value) {
        if (identity.table.db_id != 1 || identity.table.table_id != 1 ||
            key != Slice(source_key)) {
          return Status::Corruption("unexpected source record");
        }
        return writer->Put(handles_[0], target_key, value);
      };
  TableRestoreResult result;
  ASSERT_OK(TableBackupEngine::Restore(db, handles_[0], restore, visitor,
                                       &result));
  ASSERT_EQ(result.entry_count, 1U);
  ASSERT_NE(CommitTxnAndRefreshOldestXid(writer.get(), 962), kInvalidCsn);
  writer.reset();
  ExpectBackupDefaultValue(source_key, "source");
  ExpectBackupDefaultValue(target_key, "source");
  ExpectBackupDefaultValue(other_key, "other");
}

TEST_F(GaussdbTableBackupTest, FailedVisitLeavesRollbackToGaussdbTransaction) {
  const std::string source_key = MakeDefaultKey(1, 1, 963);
  const std::string target_key = MakeDefaultKey(1, 2, 963);
  ASSERT_NE(CommitBackupDefaultValue(source_key, "source", 963), kInvalidCsn);
  TableBackupResult backup;
  ASSERT_OK(TableBackupEngine::Backup(
      db, SimpleBackupRequest("visit-rollback"), SimpleBackupContext(),
      &backup));
  TableRestoreOptions restore;
  restore.backup_dir = backup.backup_dir;
  std::unique_ptr<Transaction> writer(BeginNamedTxn(964));
  ASSERT_NE(writer, nullptr);
  const TableBackupRecordVisitor visitor =
      [&](const TableBackupTargetIdentity&, const Slice&, const Slice& value) {
        Status s = writer->Put(handles_[0], target_key, value);
        return s.ok() ? Status::IOError("injected migration failure") : s;
      };
  ASSERT_TRUE(TableBackupEngine::Restore(db, restore, visitor, nullptr)
                  .IsIOError());
  ASSERT_OK(writer->Rollback());
  writer.reset();
  std::unique_ptr<Transaction> reader(
      db->BeginTransaction(WriteOptions(), TransactionOptions()));
  ASSERT_NE(reader, nullptr);
  std::string value;
  ASSERT_TRUE(reader->Get(GetReadOptions(), handles_[0], target_key, &value)
                  .IsNotFound());
  ExpectBackupDefaultValue(source_key, "source");
}

TEST_F(GaussdbTableBackupTest, SimpleBackupAllowsPublicationAndBackgroundFlush) {
  const std::string key = MakeDefaultKey(1, 1, 933);
  const std::string late_key = MakeDefaultKey(1, 1, 934);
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

TEST_F(GaussdbTableBackupTest,
       SimpleBackupUsesCompleteMapAndRestoresSelectedDatabaseTable) {
  const std::string first_key = MakeDefaultKey(1, 1, 935);
  const std::string second_key = MakeDefaultKey(2, 1, 936);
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

TEST_F(GaussdbTableBackupTest,
       SimpleBackupRejectsInvalidInputsWithoutArtifactsOrFallback) {
  ASSERT_NE(
      CommitBackupDefaultValue(MakeDefaultKey(1, 1, 937), "base", 937),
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

TEST_F(GaussdbTableBackupTest, LocalBackupRejectsUnresolvedVersionsAndCanRetry) {
  ASSERT_NE(CommitBackupDefaultValue(
                MakeDefaultKey(1, 1, 894), "base", 894),
            kInvalidCsn);
  std::unique_ptr<Transaction> pending(BeginNamedTxn(895));
  ASSERT_OK(pending->Put(
      handles_[0], MakeDefaultKey(1, 1, 895), "pending"));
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

TEST_F(GaussdbTableBackupTest, LocalBackupDrainIncludesWholeTransactionPublication) {
  ASSERT_NE(CommitBackupDefaultValue(
                MakeDefaultKey(1, 1, 896), "base", 896),
            kInvalidCsn);
  std::promise<void> in_gap;
  auto in_gap_future = in_gap.get_future();
  std::promise<void> resume;
  auto resume_future = resume.get_future();
  SyncPoint::GetInstance()->SetCallBack(
      "GaussdbTxn::CommitWithoutPrepare:BeforeBackupPublicationEnd", [&](void*) {
        in_gap.set_value();
        resume_future.wait();
      });
  SyncPoint::GetInstance()->EnableProcessing();
  auto writer = std::async(std::launch::async, [&] {
    std::unique_ptr<Transaction> txn(BeginNamedTxn(897));
    Status s = txn->Put(handles_[0],
                        MakeDefaultKey(1, 1, 897), "new");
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

TEST_F(GaussdbTableBackupTest, BackupSourceFailureReleasesLocalProtection) {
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
                MakeDefaultKey(1, 1, 898), "after-fail", 898),
            kInvalidCsn);
  ASSERT_OK(db->Flush(FlushOptions(),
                      handles_[0]));  // background work was resumed as well
  ASSERT_OK(NewGaussdbTableBackupContextProvider(
      db,
      BackupProviderOptions(GaussdbTableBackupProtection::kLocalConservative),
      &provider));
  ASSERT_OK(provider->Acquire(BackupRequest("source-retry"), &context));
}

TEST_F(GaussdbTableBackupTest, BackupSourceInvalidationPreventsPublication) {
  ASSERT_NE(CommitBackupDefaultValue(
                MakeDefaultKey(1, 1, 899), "base", 899),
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
                MakeDefaultKey(1, 1, 900), "after", 900),
            kInvalidCsn);
}

TEST_F(GaussdbTableBackupTest, BackupHistoryPinsNestAndLocalBackupDoesNotNest) {
  ASSERT_NE(CommitBackupDefaultValue(
                MakeDefaultKey(1, 1, 901), "base", 901),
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

TEST_F(GaussdbTableBackupTest,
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
                MakeDefaultKey(1, 1, 902), "after", 902),
            kInvalidCsn);
  auto* gaussdb = static_cast_with_check<GaussdbTxnDB>(db);
  gaussdb->RecordIncompleteBackupPublication(
      Status::IOError("transaction publication failed"));
  opts =
      BackupProviderOptions(GaussdbTableBackupProtection::kLocalConservative);
  ASSERT_OK(NewGaussdbTableBackupContextProvider(db, opts, &provider));
  Status s = provider->Acquire(BackupRequest("incomplete"), &context);
  EXPECT_TRUE(s.IsAborted()) << s.ToString();
  EXPECT_EQ(context, nullptr);
  // A rejected backup must not leave publication admission closed.
  ASSERT_NE(
      CommitBackupDefaultValue(MakeDefaultKey(1, 1, 903),
                               "after-reject", 903),
      kInvalidCsn);
}

TEST_F(GaussdbTableBackupTest, LocalBackupRetentionSurvivesUpstreamXminAdvancing) {
  ASSERT_NE(CommitBackupDefaultValue(
                MakeDefaultKey(1, 1, 904), "retained", 904),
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
class DefaultBackupIoFaultTest : public GaussdbTableBackupTest {
 public:
  DefaultBackupIoFaultTest() {
    CloseDBNoDelete();
    fault_fs_ = std::make_shared<table_backup_test::BackupFaultFileSystem>(
        env->GetFileSystem());
    fault_env_ = NewCompositeEnv(fault_fs_);
    options.env = fault_env_.get();
    OpenColumnFamiliesNoDelete();
  }

  ~DefaultBackupIoFaultTest() override {
    fault_fs_->Disarm();
    CloseDBNoDelete();
    options.env = env;
  }

 protected:
  void CheckSimpleBackupFailure(table_backup_test::BackupIoFault fault) {
    const std::string key = MakeDefaultKey(1, 1, 940);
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
    const std::string key = MakeDefaultKey(1, 1, 910);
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
    const std::string later_key = MakeDefaultKey(1, 1, 911);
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


}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
