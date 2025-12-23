//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include "utilities/transactions/gaussdb/gaussdb_txn.h"
#include "port/port.h"
#include "rocksdb/gaussdb/xlog_applyer.h"
#include "rocksdb/utilities/ldb_cmd.h"
#include "util/thread_guard.h"
#include "utilities/transactions/csnlog/csnlog.h"
#include "utilities/transactions/gaussdb/gaussdb_txn_db.h"
#include "utilities/transactions/gaussdb/xid_oldest_lsn_mapping.h"
#include "utilities/transactions/gaussdb/xlog/xlog_applyer_impl.h"
#include "utilities/transactions/transaction_test.h"

namespace ROCKSDB_NAMESPACE {

class GaussdbTxnTestBase : public TransactionTestBase {
 public:
  GaussdbTxnTestBase(bool use_stackable_db, bool two_write_queue,
                     TxnDBWritePolicy write_policy,
                     TxnDBKeepMinLogPolicy keep_log_policy =
                         TxnDBKeepMinLogPolicy::kDoNotKeepLog)
      : TransactionTestBase(use_stackable_db, two_write_queue, write_policy,
                            kOrderedWrite, keep_log_policy) {
    std::function<Xid()> oldest_xid_func =
        std::bind(&MockOldestXidGetter::GetOldestXid, &oldest_xid_getter);
    txn_db_options.get_oldest_xid_callback = oldest_xid_func;

    using namespace std::placeholders;

    WriteToXlogFunc write_to_xlog_func =
        std::bind(&MockXlog::WriteToXlog, &xlog, _1, _2, _3, _4, _5, _6);
    options.write_to_xlog_func = write_to_xlog_func;

    ReOpen();
  }

  int NumTableFilesAtLevel(int level) {
    std::string property;
    // default cfd
    EXPECT_TRUE(db->GetProperty(
        "rocksdb.num-files-at-level" + std::to_string(level), &property));
    return atoi(property.c_str());
  }

  size_t TotalLiveFiles() {
    ColumnFamilyMetaData cf_meta;
    db->GetColumnFamilyMetaData(db->DefaultColumnFamily(), &cf_meta);

    size_t num_files = 0;
    for (auto& level : cf_meta.levels) {
      num_files += level.files.size();
    }
    return num_files;
  }

  void MakeATrashSSTFile(uint64_t number) {
    auto fs = env->GetFileSystem();
    std::string trash_file = MakeTableFileName(dbname, number);
    FileOptions file_opts;
    IOOptions io_opts;

    std::unique_ptr<FSWritableFile> file;
    ASSERT_OK(fs->NewWritableFile(trash_file, file_opts, &file, nullptr));
  }

  XlogLsn RedoLogNumber() {
    TxnDBKeepMinLogPolicy keep_log_policy =
        db->GetOptions().txndb_keep_min_log_policy;
    if (keep_log_policy == TxnDBKeepMinLogPolicy::kDoNotKeepLog) {
      return static_cast_with_check<DBImpl>(db->GetRootDB())
          ->TEST_LogfileNumber();
    } else {
      return kInvalidXlogLsn;
    }
  }

  bool CheckMinLogNumber(uint64_t prepare_log_number = 0,
                         uint64_t first_log_number = 0) {
    TxnDBKeepMinLogPolicy keep_log_policy =
        db->GetOptions().txndb_keep_min_log_policy;
    uint64_t min_log_number = static_cast_with_check<DBImpl>(db->GetRootDB())
                                  ->TEST_FindMinLogContainingOutstandingPrep();
    if (keep_log_policy == TxnDBKeepMinLogPolicy::kDoNotKeepLog) {
      return min_log_number == 0;
    } else if (keep_log_policy ==
               TxnDBKeepMinLogPolicy::kKeepEarliestPrepareLog) {
      return min_log_number == prepare_log_number;
    } else {
      return min_log_number == first_log_number;
    }
  }

  void Put(const WriteOptions& woptions, const Slice& key, const Slice& value) {
    Transaction* txn = db->BeginTransaction(woptions, TransactionOptions());
    ASSERT_NE(txn, nullptr);
    ASSERT_OK(txn->Put(key, value));
    ASSERT_OK(TxnCommit(txn));
    delete txn;
  }

  CommitSequenceNumber GetCurrentCsn() const { return csn.load(); }
  CommitSequenceNumber GetNextCsn() { return csn.fetch_add(1); }
  CommitSequenceNumber GetLastCommitCsn() const { return csn.load() - 1; }

  Xid GetReadXmin() const {
    Xid xmin = oldest_xid_getter.GetOldestXid();
    return xmin == kInvalidXid ? 1 : xmin;
  }

  ReadOptions GetReadOptions() const {
    ReadOptions read_options;
    read_options.snapshot_csn = GetCurrentCsn();
    read_options.xmin = GetReadXmin();
    return read_options;
  }

  Status TxnCommit(Transaction* txn) {
    return txn->CommitWithCsn(GetNextCsn());
  }

  Status TxnSetSnapshot(Transaction* txn) {
    return txn->SetCsnForValidation(GetCurrentCsn());
  }

  std::pair<Transaction*, Iterator*> NewIterator() {
    Transaction* txn =
        static_cast_with_check<GaussdbTxnDB>(db)->BeginTransactionImpl(
            WriteOptions(), TransactionOptions(), nullptr);
    if (txn) {
      ReadOptions read_options = GetReadOptions();
      Iterator* iter = txn->GetIterator(read_options);
      return {txn, iter};
    }
    return {nullptr, nullptr};
  }

  // encode/decode with preserving value order
  static std::string EncodeFixed32(uint32_t value) {
    char buf[sizeof(uint32_t)];
    if (port::kLittleEndian) {
      buf[3] = value & 0xff;
      buf[2] = (value >> 8) & 0xff;
      buf[1] = (value >> 16) & 0xff;
      buf[0] = (value >> 24) & 0xff;
    } else {
      memcpy(buf, &value, sizeof(value));
    }
    return std::string(buf, sizeof(uint32_t));
  }

  static uint32_t DecodeFixed32(const std::string& value) {
    if (port::kLittleEndian) {
      return (
          (static_cast<uint32_t>(static_cast<unsigned char>(value[3]))) |
          (static_cast<uint32_t>(static_cast<unsigned char>(value[2])) << 8) |
          (static_cast<uint32_t>(static_cast<unsigned char>(value[1])) << 16) |
          (static_cast<uint32_t>(static_cast<unsigned char>(value[0])) << 24));

    } else {
      uint32_t result;
      memcpy(&result, value.data(), sizeof(result));
      return result;
    }
  }

  SequenceNumber GetNextSequenceNumber() {
    GaussdbTxnDB* gaussdb = static_cast_with_check<GaussdbTxnDB>(db);
    if (gaussdb->db_impl_->immutable_db_options().two_write_queues) {
      return gaussdb->db_impl_->GetVersionSet()->LastAllocatedSequence() + 1;
    } else {
      return gaussdb->GetLatestSequenceNumber() + 1;
    }
  }

  SequenceNumber TxnUsedSequence(size_t num_batches) {
    GaussdbTxnDB* gaussdb = static_cast_with_check<GaussdbTxnDB>(db);
    if (gaussdb->db_impl_->immutable_db_options().two_write_queues) {
      // for two_write_queues, prepare/commit do not allocate sequence
      return num_batches;
    } else {
      return num_batches + 2;
    }
  }

  void ReadCheck(size_t num_batches, CommitSequenceNumber csn,
                 bool expect_found, const std::string& value_surfix) {
    ASSERT_NO_FATAL_FAILURE(
        ReadCheck(0, num_batches, csn, expect_found, value_surfix));
  };

  void TxnWrite(TransactionOptions txn_options, size_t num_batches, Xid xid,
                const std::string& value_prefix, bool commit = true,
                bool do_delete = false) {
    Transaction* txn = db->BeginTransaction(WriteOptions(), txn_options);
    ASSERT_OK(txn->SetName(std::to_string(xid)));

    for (int i = 0; i < num_batches; i++) {
      std::string k = EncodeFixed32(i);
      if (do_delete) {
        ASSERT_OK(txn->Delete(k));
      } else {
        std::string v = k + value_prefix;
        ASSERT_OK(txn->Put(k, v));
      }
    }
    ASSERT_OK(txn->Prepare());
    if (commit) {
      ASSERT_OK(TxnCommit(txn));
    } else {
      ASSERT_OK(txn->Rollback());
    }
    delete txn;
  };

  void TxnWrite(Transaction* txn, uint32_t start, size_t num_batches,
                const std::string& value_surfix) {
    for (uint32_t i = 0; i < num_batches; i++) {
      std::string k = EncodeFixed32(i + start);
      std::string v = k + value_surfix;
      ASSERT_OK(txn->Put(k, v));
    }
  }

  void ReadCheck(uint32_t start, size_t num_batches, CommitSequenceNumber csn,
                 bool expect_found, const std::string& value_surfix) {
    Transaction* r_txn =
        db->BeginTransaction(WriteOptions(), TransactionOptions());

    ASSERT_NO_FATAL_FAILURE(
        ReadCheck(r_txn, start, num_batches, csn, expect_found, value_surfix));

    delete r_txn;
  }

  void ReadCheck(Transaction* r_txn, uint32_t start, size_t num_batches,
                 CommitSequenceNumber csn, bool expect_found,
                 const std::string& value_surfix) {
    ReadOptions readopts;
    readopts.snapshot_csn = csn;
    readopts.xmin = GetReadXmin();
    for (uint32_t i = 0; i < num_batches; i++) {
      std::string value;
      std::string key = EncodeFixed32(i + start);
      if (expect_found) {
        ASSERT_OK(r_txn->Get(readopts, key, &value));
        ASSERT_EQ(value, key + value_surfix);
      } else {
        Status s = r_txn->Get(readopts, key, &value);
        ASSERT_TRUE(s.IsNotFound());
      }
    }

    uint32_t i = 0;
    std::string lower_bound = EncodeFixed32(start);
    std::string upper_bound = EncodeFixed32(start + num_batches);
    Slice iterate_lower_bound(lower_bound);
    Slice iterate_upper_bound(upper_bound);
    readopts.iterate_lower_bound = &iterate_lower_bound;
    readopts.iterate_upper_bound = &iterate_upper_bound;
    auto iter = r_txn->GetIterator(readopts);
    for (iter->SeekToFirst(); iter->Valid(); iter->Next(), i++) {
      ASSERT_EQ(DecodeFixed32(iter->key().ToString()), i + start);
      ASSERT_EQ(iter->value().ToString(),
                iter->key().ToString() + value_surfix);
    }
    if (expect_found) {
      ASSERT_EQ(i, num_batches);
    } else {
      ASSERT_EQ(i, 0);
    }

    delete iter;
  }

  struct SavePointInfo {
    std::string savepoint;
    uint32_t start;
    size_t num_batches;
    bool expect_found;
  };

  SavePointInfo PrepareSavePointInfo(const std::string& savepoint,
                                     uint32_t start, size_t num_batches,
                                     bool expect_found = true) {
    SavePointInfo info{
        savepoint,
        start,
        num_batches,
        expect_found,
    };
    auto res = save_points.emplace(savepoint, info);
    assert(res.second);
    return info;
  }

  void SetSavePointReadResult(const std::string& savepoint, bool expect_found) {
    auto iter = save_points.find(savepoint);
    ASSERT_TRUE(iter != save_points.end());
    iter->second.expect_found = expect_found;
  }

  void TxnSavePointWrite(Transaction* txn, const SavePointInfo& info) {
    ASSERT_NO_FATAL_FAILURE(TxnWrite(txn, info.start, info.num_batches, ""));
  }

  void ReadMyOwnSavePointCheck(Transaction* txn) {
    CommitSequenceNumber csn = GetCurrentCsn();
    for (auto& iter : save_points) {
      ASSERT_NO_FATAL_FAILURE(ReadCheck(txn, iter.second.start,
                                        iter.second.num_batches, csn,
                                        iter.second.expect_found, ""));
    }
  }

  void ReadSavePointCheck(CommitSequenceNumber csn) {
    Transaction* r_txn =
        db->BeginTransaction(WriteOptions(), TransactionOptions());

    for (auto& iter : save_points) {
      ASSERT_NO_FATAL_FAILURE(ReadCheck(r_txn, iter.second.start,
                                        iter.second.num_batches, csn,
                                        iter.second.expect_found, ""));
    }

    delete r_txn;
  }

  std::unordered_map<std::string, SavePointInfo> save_points;

  void ReadVersionsCheck(
      GaussdbTxn* txn, const std::string& key,
      const std::map<SequenceNumber, CommitSequenceNumber>& expect_versions,
      bool ignore_range_deletions = false) {
    ReadOptions readopts;
    readopts.ignore_range_deletions = ignore_range_deletions;
    std::map<SequenceNumber, CommitSequenceNumber> versions;
    ASSERT_OK(txn->GetAllVersions(readopts, key, &versions));
    ASSERT_EQ(expect_versions.size(), versions.size());
    for (const auto& iter : expect_versions) {
      auto it = versions.find(iter.first);
      ASSERT_TRUE(it != versions.end());
      ASSERT_EQ(it->second, iter.second);
    }
  };

  void ReadVersionsCheck(size_t num_batches,
                         const std::vector<CommitSequenceNumber>& csns,
                         const std::vector<std::vector<SequenceNumber>>& seqs,
                         bool ignore_range_deletions = false) {
    Transaction* r_txn =
        db->BeginTransaction(WriteOptions(), TransactionOptions());
    GaussdbTxn* txn = static_cast_with_check<GaussdbTxn>(r_txn);

    ASSERT_EQ(csns.size(), seqs.size());

    for (uint32_t i = 0; i < num_batches; i++) {
      std::string key = EncodeFixed32(i);
      std::map<SequenceNumber, CommitSequenceNumber> versions;
      for (uint32_t j = 0; j < csns.size(); j++) {
        versions.emplace(seqs[j][i], csns[j]);
      }
      ASSERT_NO_FATAL_FAILURE(
          ReadVersionsCheck(txn, key, versions, ignore_range_deletions));
    }

    delete r_txn;
  }

  void SnapshotTooOldCheck(Xid oldest_xid) {
    Transaction* r_txn =
        db->BeginTransaction(WriteOptions(), TransactionOptions());

    std::string key;
    std::string value;

    ReadOptions readopts;
    readopts.snapshot_csn = GetCurrentCsn();
    readopts.xmin = oldest_xid - 1;

    ASSERT_TRUE(r_txn->Get(readopts, key, &value).IsTxnSnapshotTooOld());

    Iterator* iter = r_txn->GetIterator(readopts);
    ASSERT_FALSE(iter->Valid());
    ASSERT_TRUE(iter->status().IsTxnSnapshotTooOld());

    delete iter;
    delete r_txn;
  }

  static std::vector<SequenceNumber> GenerateSequences(SequenceNumber seq_start,
                                                       size_t count) {
    std::vector<SequenceNumber> seqs(count);
    std::iota(seqs.begin(), seqs.end(), seq_start);
    return seqs;
  }

  void PrepareXLogEnabledDB() {
    options.write_manifest_to_xlog = true;
    options.write_wal_to_xlog = true;
    options.xlog_db_id = mock_xlog_db_id;
    options.xlog_bucket_id = mock_xlog_bucket_id;

    // make recover from streams pass
    recovery_streams = std::make_shared<RecoveryStreamsMap>();
    recovery_stream = std::make_shared<Stream>();
    ASSERT_TRUE(
        recovery_streams->emplace(mock_xlog_db_id, recovery_stream).second);
    recovery_stream->push(StreamMsg(kMsgTypeTerminate));
  }

  void CopySST(const std::string& export_files_dir) {
    std::vector<std::string> files;
    ASSERT_OK(env->GetChildren(dbname, &files));
    uint64_t number = 0;
    FileType type = kInfoLogFile;
    for (auto& file : files) {
      if (ParseFileName(file, &number, &type) && type == kTableFile) {
        ASSERT_OK(
            env->LinkFile(dbname + "/" + file, export_files_dir + "/" + file));
      }
    }
  }

  void DBWriteToXLog(size_t num_batches, const std::string& export_files_dir,
                     bool flush = false) {
    TransactionOptions txn_options;
    txn_options.write_batch_flush_threshold = 1;

    ASSERT_NO_FATAL_FAILURE(TxnWrite(txn_options, num_batches, 1, ""));

    // make all data stored in sst
    if (flush) {
      ASSERT_OK(db->Flush(FlushOptions()));
    }

    ASSERT_OK(db->Close());
    delete db;
    db = nullptr;

    ASSERT_NO_FATAL_FAILURE(CopySST(export_files_dir));
  }

  struct MockOldestXidGetter {
    void RefreshOldestXid(Xid oldest_xid) { oldest_xid_ = oldest_xid; }
    Xid GetOldestXid() const { return oldest_xid_; }
    Xid oldest_xid_{kInvalidXid};
  };

  MockOldestXidGetter oldest_xid_getter;
  std::atomic<CommitSequenceNumber> csn{COMMITSEQNO_FIRST_NORMAL};

  struct XlogData {
    XlogDBId xlog_db_id;
    uint16_t xlog_bucket_id;
    LogDataType log_type;
    uint64_t log_number;
    std::string log_data;
  };

  static std::string XlogDataToString(const XlogData& xlog_data) {
    return XlogApplyer::XlogToString(
        xlog_data.xlog_db_id, xlog_data.xlog_bucket_id,  xlog_data.log_type, xlog_data.log_data.data(),
        xlog_data.log_data.size(), xlog_data.log_number);
  }

  void DisallowXlogWrite() { xlog.allow_write = false; }

  void AllowXlogWrite() { xlog.allow_write = true; }

  struct MockXlog {
    IOStatus WriteToXlog(XlogDBId xlog_db_id, uint16_t xlog_bucket_id,
                         unsigned char log_data_type, const char* log_data, 
                         size_t log_data_len, uint64_t* log_number) {
      if (!allow_write) {
        assert(false);
      }

      *log_number = log_datas.size();

      XlogData xlog;
      xlog.xlog_db_id = xlog_db_id;
      xlog.xlog_bucket_id = xlog_bucket_id;
      xlog.log_type = static_cast<LogDataType>(log_data_type);
      xlog.log_data = std::string(log_data, log_data_len);
      xlog.log_number = *log_number;

      log_datas.emplace_back(xlog);

      if (xlog.log_type == LogDataType::kWal && recovery_streams) {
        auto iter = recovery_streams->find(xlog_db_id);
        if (iter != recovery_streams->end()) {
          iter->second->push(
              StreamMsg(kMsgTypeData, xlog.log_data, xlog.log_number));
        }
      }

      // std::cout << XlogDataToString(xlog) << std::endl;

      return IOStatus::OK();
    }

    std::vector<XlogData> log_datas;
    bool allow_write = true;
  };

  void ClearRecoveryStream() {
    for (auto iter : *recovery_streams) {
      while (!iter.second->empty()) {
        iter.second->pop();
      }
    }
  }

  MockXlog xlog;

  uint64_t mock_xlog_db_id = 1;
  uint16_t mock_xlog_bucket_id = 1;

  std::shared_ptr<Stream> recovery_stream;
};

class GaussdbTxnTest : public GaussdbTxnTestBase,
                       virtual public ::testing::WithParamInterface<
                           std::tuple<bool, bool, TxnDBWritePolicy>> {
 public:
  GaussdbTxnTest()
      : GaussdbTxnTestBase(std::get<0>(GetParam()), std::get<1>(GetParam()),
                           std::get<2>(GetParam())) {}
};

INSTANTIATE_TEST_CASE_P(
    GaussdbTxnTest, GaussdbTxnTest,
    ::testing::Values(std::make_tuple(false, false, GAUSSDB),
                      std::make_tuple(false, true, GAUSSDB)));

class GaussdbTxnRecoverTest
    : public GaussdbTxnTestBase,
      virtual public ::testing::WithParamInterface<
          std::tuple<bool, bool, TxnDBKeepMinLogPolicy>> {
 public:
  GaussdbTxnRecoverTest()
      : GaussdbTxnTestBase(std::get<0>(GetParam()), std::get<1>(GetParam()),
                           GAUSSDB, std::get<2>(GetParam())) {}
};

INSTANTIATE_TEST_CASE_P(
    GaussdbTxnRecoverTest, GaussdbTxnRecoverTest,
    ::testing::Combine(
        ::testing::Values(false), ::testing::Bool(),
        ::testing::Values(TxnDBKeepMinLogPolicy::kKeepEarliestWalLog,
                          TxnDBKeepMinLogPolicy::kKeepEarliestPrepareLog,
                          TxnDBKeepMinLogPolicy::kDoNotKeepLog)));

enum StressAction { READ_COMMITTED, REAPTABLE_READ, MONOTONIC_ATOMIC_VIEWS };
class GaussdbTxnStressTest : public GaussdbTxnTestBase,
                             virtual public ::testing::WithParamInterface<
                                 std::tuple<bool, StressAction>> {
 public:
  GaussdbTxnStressTest()
      : GaussdbTxnTestBase(false, std::get<0>(GetParam()), GAUSSDB),
        action_(std::get<1>(GetParam())) {}
  StressAction action_;
};

INSTANTIATE_TEST_CASE_P(
    GaussdbTxnStressTest, GaussdbTxnStressTest,
    ::testing::Values(std::make_tuple(false, READ_COMMITTED),
                      std::make_tuple(false, REAPTABLE_READ),
                      std::make_tuple(false, MONOTONIC_ATOMIC_VIEWS),
                      std::make_tuple(true, READ_COMMITTED),
                      std::make_tuple(true, REAPTABLE_READ),
                      std::make_tuple(true, MONOTONIC_ATOMIC_VIEWS)));

TEST_P(GaussdbTxnTest, RollbackThenPrev1) {
  // construct key version chain
  // {k1, v1, csn1}, {k1, v2, aborted_csn}, {k1, v3, csn2}
  // txn with snapshot_csn(> csn2) should read k1, v3
  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;

  WriteOptions woptions;

  ASSERT_NO_FATAL_FAILURE(Put(woptions, "b", "v1"));
  ASSERT_NO_FATAL_FAILURE(Put(woptions, "a", "v1"));

  Transaction* txn = db->BeginTransaction(woptions, txn_options);
  ASSERT_OK(txn->SetName("1"));

  Status s = txn->Put("a", "v2");
  ASSERT_TRUE(s.ok());

  s = txn->Prepare();
  ASSERT_TRUE(s.ok());

  ASSERT_TRUE(txn->Rollback().ok());

  delete txn;

  ASSERT_NO_FATAL_FAILURE(Put(woptions, "a", "v3"));

  auto [txn1, iter] = NewIterator();

  ASSERT_OK(iter->status());
  iter->SeekToLast();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ("b", iter->key().ToString());
  ASSERT_EQ("v1", iter->value().ToString());

  iter->Prev();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ("a", iter->key().ToString());
  // should read v3
  ASSERT_EQ("v3", iter->value().ToString());

  iter->Prev();
  ASSERT_FALSE(iter->Valid());

  delete iter;
  delete txn1;
}

TEST_P(GaussdbTxnTest, TxnNoWrite) {
  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;

  Transaction* txn = db->BeginTransaction(WriteOptions(), txn_options);
  ASSERT_OK(txn->SetName("1"));

  ASSERT_OK(txn->Prepare());
  ASSERT_OK(TxnCommit(txn));
  delete txn;

  txn = db->BeginTransaction(WriteOptions(), txn_options);
  ASSERT_OK(txn->SetName("1"));

  ASSERT_OK(txn->Prepare());
  ASSERT_OK(txn->Rollback());

  delete txn;
}

TEST_P(GaussdbTxnTest, RollbackThenPrev2) {
  // construct key version chain
  // {k1, v1, aborted_csn}, {k1, v2, csn2}
  // txn with snapshot_csn(> csn2) should read k1, v2
  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;

  WriteOptions woptions;

  ASSERT_NO_FATAL_FAILURE(Put(woptions, "b", "v1"));

  Transaction* txn = db->BeginTransaction(woptions, txn_options);
  ASSERT_OK(txn->SetName("1"));

  Status s = txn->Put("a", "v1");
  ASSERT_TRUE(s.ok());

  s = txn->Prepare();
  ASSERT_TRUE(s.ok());

  ASSERT_TRUE(txn->Rollback().ok());

  delete txn;

  ASSERT_NO_FATAL_FAILURE(Put(woptions, "a", "v2"));

  auto [txn1, iter] = NewIterator();

  ASSERT_OK(iter->status());
  iter->SeekToLast();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ("b", iter->key().ToString());
  ASSERT_EQ("v1", iter->value().ToString());

  iter->Prev();
  // ASSERT_FALSE(iter->Valid());
  // should be valid then read v2
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ("a", iter->key().ToString());
  ASSERT_EQ("v2", iter->value().ToString());

  iter->Prev();
  ASSERT_FALSE(iter->Valid());

  delete iter;
  delete txn1;
}

class GaussdbTxnLostUpdateTest
    : public GaussdbTxnTestBase,
      virtual public ::testing::WithParamInterface<
          std::tuple<bool, bool, TxnDBWritePolicy, bool>> {
 public:
  GaussdbTxnLostUpdateTest()
      : GaussdbTxnTestBase(std::get<0>(GetParam()), std::get<1>(GetParam()),
                           std::get<2>(GetParam())),
        write_unlock(std::get<3>(GetParam())) {}

  Status TxnPut(Transaction* txn, const std::string& key,
                const std::string& value) {
    if (!write_unlock) {
      return txn->Put(key, value);
    } else {
      return txn->PutUnlock(key, value);
    }
  }

  bool write_unlock{false};
};

INSTANTIATE_TEST_CASE_P(
    GaussdbTxnLostUpdateTest, GaussdbTxnLostUpdateTest,
    ::testing::Values(std::make_tuple(false, false, GAUSSDB, true),
                      std::make_tuple(false, true, GAUSSDB, true),
                      std::make_tuple(false, false, GAUSSDB, false),
                      std::make_tuple(false, true, GAUSSDB, false)));

TEST_P(GaussdbTxnLostUpdateTest, LostUpdate1) {
  // for repeatable read transaction isolation level, it should be able to
  // prevent "lost update" anomaly
  // rocksdb use SetSnapshot, then check conflict when try to write a key,
  // if other txn already has written a key to db after txn SetSnapshot,
  // then this write will return error(s.Busy())
  // but if other txn wrote a key but aborted at the end,
  // this write should return ok

  // case1 version chain
  // {txn2 SetSnapshot}, {txn1, put k1 and committed}, {txn2 put k1 and return
  // error}
  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;

  WriteOptions woptions;

  Transaction* txn1 = db->BeginTransaction(woptions, txn_options);
  ASSERT_OK(txn1->SetName("1"));

  Transaction* txn2 = db->BeginTransaction(woptions, txn_options);
  ASSERT_OK(txn2->SetName("2"));
  TxnSetSnapshot(txn2);

  Status s = TxnPut(txn1, "a", "v1");
  ASSERT_TRUE(s.ok());

  s = txn1->Prepare();
  ASSERT_TRUE(s.ok());

  ASSERT_TRUE(TxnCommit(txn1).ok());

  delete txn1;

  s = txn2->Put("a", "v2");
  ASSERT_TRUE(s.IsTxnConcurrentUpdate());

  delete txn2;
}

TEST_P(GaussdbTxnLostUpdateTest, LostUpdate2) {
  // case2 version chain
  // {txn2 SetSnapshot}, {txn1, put k1 and aborted}, {txn2 put k1 and return ok}
  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;

  WriteOptions woptions;

  Transaction* txn1 = db->BeginTransaction(woptions, txn_options);
  ASSERT_OK(txn1->SetName("1"));

  Transaction* txn2 = db->BeginTransaction(woptions, txn_options);
  ASSERT_OK(txn2->SetName("2"));
  TxnSetSnapshot(txn2);

  Status s = TxnPut(txn1, "a", "v1");
  ASSERT_TRUE(s.ok());

  s = txn1->Prepare();
  ASSERT_TRUE(s.ok());

  ASSERT_TRUE(txn1->Rollback().ok());

  delete txn1;

  s = TxnPut(txn2, "a", "v2");
  // before validate using latest committed csn and snapshot csn, it will return
  // s.Busy()
  ASSERT_TRUE(s.ok());

  s = txn2->Prepare();
  ASSERT_TRUE(s.ok());

  ASSERT_TRUE(TxnCommit(txn2).ok());

  delete txn2;
}

TEST_P(GaussdbTxnLostUpdateTest, LostUpdate3) {
  // case1 version chain
  // {txn3 SetSnapshot}, {txn1, put k1 and committed}, {txn2, put k1 and
  // aborted} {txn3, put k1 and return error}
  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;

  WriteOptions woptions;

  Transaction* txn1 = db->BeginTransaction(woptions, txn_options);
  ASSERT_OK(txn1->SetName("1"));

  Transaction* txn2 = db->BeginTransaction(woptions, txn_options);
  ASSERT_OK(txn2->SetName("2"));

  Transaction* txn3 = db->BeginTransaction(woptions, txn_options);
  ASSERT_OK(txn3->SetName("3"));
  TxnSetSnapshot(txn3);

  Status s = TxnPut(txn1, "a", "v1");
  ASSERT_TRUE(s.ok());

  s = txn1->Prepare();
  ASSERT_TRUE(s.ok());

  ASSERT_TRUE(TxnCommit(txn1).ok());

  delete txn1;

  s = TxnPut(txn2, "a", "v2");
  ASSERT_TRUE(s.ok());

  s = txn2->Prepare();
  ASSERT_TRUE(s.ok());

  ASSERT_TRUE(txn2->Rollback().ok());

  delete txn2;

  s = TxnPut(txn3, "a", "v3");
  // before validate using latest committed csn and snapshot csn, it will return
  // s.ok()
  ASSERT_TRUE(s.IsTxnConcurrentUpdate());

  ASSERT_TRUE(txn3->Rollback().ok());

  delete txn3;
}

TEST_P(GaussdbTxnTest, ReadYourOwnWrite) {
  // The following tests checks whether reading your own write for
  // a transaction works for write unprepared, when there are uncommitted
  // values written into DB.
  auto verify_state = [](Iterator* iter, const std::string& key,
                         const std::string& value) {
    ASSERT_TRUE(iter->Valid());
    ASSERT_OK(iter->status());
    ASSERT_EQ(key, iter->key().ToString());
    ASSERT_EQ(value, iter->value().ToString());
  };

  // Test always reseeking vs never reseeking.
  for (uint64_t max_skip : {0, std::numeric_limits<int>::max()}) {
    options.max_sequential_skip_in_iterations = max_skip;
    options.disable_auto_compactions = true;
    ASSERT_OK(ReOpen());

    TransactionOptions txn_options;
    WriteOptions woptions;
    ReadOptions roptions;

    ASSERT_NO_FATAL_FAILURE(Put(woptions, "a", ""));
    ASSERT_NO_FATAL_FAILURE(Put(woptions, "b", ""));

    Transaction* txn = db->BeginTransaction(woptions, txn_options);
    GaussdbTxn* gaussdb_txn = dynamic_cast<GaussdbTxn*>(txn);
    TxnSetSnapshot(txn);

    roptions.snapshot_csn = txn->GetValidationCsn();
    roptions.xmin = GetReadXmin();

    for (int i = 0; i < 5; i++) {
      std::string stored_value = "v" + std::to_string(i);
      Status s = txn->Put("a", stored_value);
      ASSERT_OK(s);
      ASSERT_OK(txn->Put("b", stored_value));
      ASSERT_OK(gaussdb_txn->FlushWriteBatchToDB(false));

      // Test Get()
      std::string value;
      ASSERT_OK(txn->Get(roptions, "a", &value));
      ASSERT_EQ(value, stored_value);
      ASSERT_OK(txn->Get(roptions, "b", &value));
      ASSERT_EQ(value, stored_value);

      // Test Next()
      auto iter = txn->GetIterator(roptions);
      iter->Seek("a");
      verify_state(iter, "a", stored_value);

      iter->Next();
      verify_state(iter, "b", stored_value);

      iter->SeekToFirst();
      verify_state(iter, "a", stored_value);

      iter->Next();
      verify_state(iter, "b", stored_value);

      delete iter;

      // Test Prev()
      iter = txn->GetIterator(roptions);
      iter->SeekForPrev("b");
      verify_state(iter, "b", stored_value);

      iter->Prev();
      verify_state(iter, "a", stored_value);

      iter->SeekToLast();
      verify_state(iter, "b", stored_value);

      iter->Prev();
      verify_state(iter, "a", stored_value);

      delete iter;
    }

    delete txn;
  }
}

#if !defined(ROCKSDB_VALGRIND_RUN) || defined(ROCKSDB_FULL_VALGRIND_RUN)
TEST_P(GaussdbTxnStressTest, ReadYourOwnWriteStress) {
  // This is a stress test where different threads are writing random keys, and
  // then before committing or aborting the transaction, it validates to see
  // that it can read the keys it wrote, and the keys it did not write respect
  // the snapshot. To avoid row lock contention (and simply stressing the
  // locking system), each thread is mostly only writing to its own set of keys.
  const uint32_t kNumIter = 1000;
  const uint32_t kNumThreads = 10;
  const uint32_t kNumKeys = 5;

  // Test with
  // 1. no snapshots set
  // 2. snapshot set on ReadOptions
  // 3. snapshot set, and refreshing after every write.
  StressAction a = action_;
  WriteOptions write_options;
  txn_db_options.transaction_lock_timeout = -1;
  options.disable_auto_compactions = true;
  ASSERT_OK(ReOpen());

  std::vector<std::string> keys;
  for (uint32_t k = 0; k < kNumKeys * kNumThreads; k++) {
    keys.push_back("k" + std::to_string(k));
  }
  RandomShuffle(keys.begin(), keys.end());

  // Use `std::atomic<CommitSequenceNumber> csn` as a "sequence number" to help
  // us validate visibility logic with snapshots. If we had direct access to the
  // seqno of snapshots and key/values, then we should directly compare those
  // instead.

  std::function<void(uint32_t)> stress_thread = [&](uint32_t id) {
    size_t tid = std::hash<std::thread::id>()(std::this_thread::get_id());
    Random64 rnd(static_cast<uint32_t>(tid));

    Transaction* txn;
    TransactionOptions txn_options;
    // batch_size of 1 causes writes to DB for every marker.
    txn_options.write_batch_flush_threshold = 1;
    ReadOptions read_options;

    for (uint32_t i = 0; i < kNumIter; i++) {
      std::set<std::string> owned_keys(keys.begin() + id * kNumKeys,
                                       keys.begin() + (id + 1) * kNumKeys);
      // Add unowned keys to make the workload more interesting, but this
      // increases row lock contention, so just do it sometimes.
      if (rnd.OneIn(2)) {
        owned_keys.insert(keys[rnd.Uniform(kNumKeys * kNumThreads)]);
      }

      txn = db->BeginTransaction(write_options, txn_options);
      ASSERT_OK(txn->SetName(std::to_string(id + 1)));
      if (a == REAPTABLE_READ) {
        TxnSetSnapshot(txn);
        read_options.snapshot_csn = txn->GetValidationCsn();
        read_options.xmin = GetReadXmin();
        ASSERT_TRUE(read_options.snapshot_csn != kInvalidCsn);
      }

      uint64_t buf[2];
      buf[0] = id;

      // When scanning through the database, make sure that all unprepared
      // keys have value >= snapshot and all other keys have value < snapshot.
      int64_t snapshot_num = csn.fetch_add(1);

      Status s;
      for (const auto& key : owned_keys) {
        buf[1] = csn.fetch_add(1);
        s = txn->Put(key, Slice((const char*)buf, sizeof(buf)));
        if (!s.ok()) {
          break;
        }
        if (a == MONOTONIC_ATOMIC_VIEWS) {
          TxnSetSnapshot(txn);
          read_options.snapshot_csn = txn->GetValidationCsn();
          read_options.xmin = GetReadXmin();
          snapshot_num = read_options.snapshot_csn;
        }
      }

      // Failure is possible due to snapshot validation. In this case,
      // rollback and move onto next iteration.
      if (!s.ok()) {
        ASSERT_TRUE(s.IsTxnConcurrentUpdate());
        ASSERT_OK(txn->Rollback());
        // std::cout << id << " " << snapshot_num << std::endl;
        delete txn;
        continue;
      }

      auto verify_key = [&owned_keys, &a, &id, &snapshot_num](
                            Transaction* txn1, const ReadOptions& read_options1,
                            const std::string& key, const std::string& value,
                            const char* tag) {
        if (owned_keys.count(key) > 0) {
          ASSERT_EQ(value.size(), 16);

          // Since this key is part of owned_keys, then this key must be
          // unprepared by this transaction identified by 'id'
          ASSERT_EQ(((int64_t*)value.c_str())[0], id)
              << tag << " " << ((int64_t*)value.c_str())[1] << " "
              << snapshot_num;
          if (a == MONOTONIC_ATOMIC_VIEWS) {
            // If MONOTONIC_ATOMIC_VIEWS , then the snapshot is refreshed
            // after every Put(), meaning that the current snapshot in
            // snapshot_num must be greater than the "seqno" of any keys
            // written by the current transaction.
            ASSERT_LT(((int64_t*)value.c_str())[1], snapshot_num) << tag;
          } else if (a == REAPTABLE_READ) {
            // If REAPTABLE_READ, then the snapshot was taken at
            // the beginning of the transaction, meaning all writes must come
            // after snapshot_num
            ASSERT_GT(((int64_t*)value.c_str())[1], snapshot_num) << tag;
          } else {
            // If READ_COMMITTED, then the snapshot was taken at
            // the each read, meaning all writes must come
            // before snapshot_num
            ASSERT_LT(((int64_t*)value.c_str())[1], snapshot_num) << tag;
          }
        } else {
          if (((int64_t*)value.c_str())[1] > snapshot_num) {
            std::string tmp;
            txn1->Get(read_options1, Slice(key), &tmp);
            ASSERT_TRUE(tmp == value);
            ASSERT_LT(((int64_t*)value.c_str())[1], snapshot_num) << tag;
          }
        }
      };

      // Validate Get()/Next()/Prev(). Do only one of them to save time, and
      // reduce lock contention.
      if (a == READ_COMMITTED) {
        read_options.snapshot_csn = GetCurrentCsn();
        read_options.xmin = GetReadXmin();
        snapshot_num = read_options.snapshot_csn;
      }
      switch (rnd.Uniform(3)) {
        case 0:  // Validate Get()
        {
          for (const auto& key : keys) {
            std::string value;
            s = txn->Get(read_options, Slice(key), &value);
            if (!s.ok()) {
              ASSERT_TRUE(s.IsNotFound());
              ASSERT_EQ(owned_keys.count(key), 0);
            } else {
              verify_key(txn, read_options, key, value, "get");
            }
          }
          break;
        }
        case 1:  // Validate Next()
        {
          Iterator* iter = txn->GetIterator(read_options);
          ASSERT_OK(iter->status());
          for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
            verify_key(txn, read_options, iter->key().ToString(),
                       iter->value().ToString(), "next");
          }
          ASSERT_OK(iter->status());
          delete iter;
          break;
        }
        case 2:  // Validate Prev()
        {
          Iterator* iter = txn->GetIterator(read_options);
          ASSERT_OK(iter->status());
          size_t iter_count = 0;
          for (iter->SeekToLast(); iter->Valid(); iter->Prev()) {
            iter_count += 1;
            verify_key(txn, read_options, iter->key().ToString(),
                       iter->value().ToString(), "prev");
          }
          ASSERT_OK(iter->status());
          delete iter;
          break;
        }
        default:
          FAIL();
      }

      int64_t tmp = csn.fetch_add(1);
      if (rnd.OneIn(2)) {
        // std::cout << id << " commit " << tmp << std::endl;
        ASSERT_OK(TxnCommit(txn));
      } else {
        // std::cout << id << " rollback " << tmp << std::endl;
        ASSERT_OK(txn->Rollback());
      }
      delete txn;
    }
  };

  std::vector<port::Thread> threads;
  for (uint32_t i = 0; i < kNumThreads; i++) {
    threads.emplace_back(stress_thread, i);
  }

  for (auto& t : threads) {
    t.join();
  }
}
#endif  // !defined(ROCKSDB_VALGRIND_RUN) || defined(ROCKSDB_FULL_VALGRIND_RUN)

// This tests how write unprepared behaves during recovery when the DB crashes
// after a transaction has either been unprepared or prepared, and tests if
// the changes are correctly applied for prepared transactions if we decide to
// rollback/commit.
TEST_P(GaussdbTxnRecoverTest, RecoveryTest) {
  WriteOptions write_options;
  write_options.disableWAL = false;
  TransactionOptions txn_options;
  std::vector<Transaction*> prepared_trans;
  GaussdbTxnDB* gaussdb_;
  options.disable_auto_compactions = true;

  enum Action { UNPREPARED, ROLLBACK, COMMIT };
  enum SavePointAction { POP, ROLLBACKTO, NOTHING };

  // batch_size of 1 causes writes to DB for every marker.
  for (size_t batch_size : {1, 1000000}) {
    txn_options.write_batch_flush_threshold = batch_size;
    for (bool empty : {true, false}) {
      for (Action a : {UNPREPARED, ROLLBACK, COMMIT}) {
        for (int num_batches = 1; num_batches < 10; num_batches++) {
          for (SavePointAction sa : {POP, ROLLBACKTO, NOTHING}) {
            // Reset database.
            prepared_trans.clear();
            ASSERT_OK(ReOpen());
            gaussdb_ = dynamic_cast<GaussdbTxnDB*>(db);
            if (!empty) {
              for (int i = 0; i < num_batches * 2; i++) {
                ASSERT_NO_FATAL_FAILURE(
                    Put(WriteOptions(), "k" + EncodeFixed32(i),
                        "before value" + std::to_string(i)));
              }
            }

            // Write num_batches unprepared batches.
            Transaction* txn = db->BeginTransaction(write_options, txn_options);
            GaussdbTxn* gaussdb_txn = dynamic_cast<GaussdbTxn*>(txn);
            ASSERT_OK(txn->SetName("1"));
            for (int i = 0; i < num_batches * 2; i++) {
              if (i == num_batches) {
                txn->SetSavePoint();
              }
              ASSERT_OK(txn->Put("k" + EncodeFixed32(i),
                                 "value" + std::to_string(i)));
              if (txn_options.write_batch_flush_threshold == 1) {
                // WriteUnprepared will check write_batch_flush_threshold and
                // possibly flush before appending to the write batch. No flush
                // will happen at the first write because the batch is still
                // empty, so after k puts, there should be k-1 flushed batches.
                ASSERT_EQ(gaussdb_txn->GetUnpreparedSequenceNumbers().size(),
                          i);
              } else {
                ASSERT_EQ(gaussdb_txn->GetUnpreparedSequenceNumbers().size(),
                          0);
              }
            }
            if (sa == POP) {
              ASSERT_OK(txn->PopSavePoint());
            } else if (sa == ROLLBACKTO) {
              ASSERT_OK(txn->RollbackToSavePoint());
            }

            std::map<SequenceNumber, size_t> unprep_seqs_before;

            uint64_t prepare_log_number;
            if (a == UNPREPARED) {
              // This is done to prevent the destructor from rolling back the
              // transaction for us, since we want to pretend we crashed and
              // test that recovery does the rollback.
              gaussdb_txn->unprep_seqs_.clear();
            } else {
              ASSERT_OK(txn->Prepare());

              prepare_log_number = static_cast_with_check<GaussdbTxn>(txn)
                                       ->GetPrepareLogNumber();
              ASSERT_GT(prepare_log_number, 0);
              ASSERT_TRUE(CheckMinLogNumber(prepare_log_number, txn->GetLogNumber()));
              unprep_seqs_before = gaussdb_txn->unprep_seqs_;
            }
            ASSERT_OK(gaussdb_txn->TEST_Crash());
            delete txn;

            // Crash and run recovery code paths.
            ASSERT_OK(gaussdb_->db_impl_->FlushWAL(true));
            gaussdb_->TEST_Crash();
            ASSERT_OK(ReOpenNoDelete());
            assert(db != nullptr);
            gaussdb_ = dynamic_cast<GaussdbTxnDB*>(db);

            prepared_trans = db->GetAllRecoveredPreparedTransactions();
            ASSERT_EQ(prepared_trans.size(), a == UNPREPARED ? 0 : 1);

            if (a != UNPREPARED) {
              gaussdb_txn =
                  static_cast_with_check<GaussdbTxn>(prepared_trans[0]);
              ASSERT_EQ(gaussdb_txn->GetPrepareLogNumber(), prepare_log_number);
              ASSERT_TRUE(CheckMinLogNumber(prepare_log_number, gaussdb_txn->GetLogNumber()));

              // check unprep_seqs is recovered
              std::map<SequenceNumber, size_t> unprep_seqs_after =
                  gaussdb_txn->unprep_seqs_;
              ASSERT_EQ(unprep_seqs_before.size(), unprep_seqs_after.size());
              ASSERT_TRUE(std::equal(unprep_seqs_before.begin(),
                                     unprep_seqs_before.end(),
                                     unprep_seqs_after.begin()));
            }

            if (a == ROLLBACK) {
              ASSERT_OK(prepared_trans[0]->Rollback());
              delete prepared_trans[0];
            } else if (a == COMMIT) {
              ASSERT_OK(TxnCommit(prepared_trans[0]));
              delete prepared_trans[0];
            }
            ASSERT_EQ(db->GetAllRecoveredPreparedTransactions().size(), 0);

            if (a != UNPREPARED) {
              if (!CheckMinLogNumber()) {
                std::cout << a << std::endl;
              }
              ASSERT_TRUE(CheckMinLogNumber());
            }

            auto [read_txn, iter] = NewIterator();
            ASSERT_OK(iter->status());
            iter->SeekToFirst();
            // Check that DB has before values.
            if (!empty || a == COMMIT) {
              for (int i = 0; i < num_batches * 2; i++) {
                if (i == num_batches) {
                  if (empty && (a != COMMIT || sa == ROLLBACKTO)) {
                    break;
                  }
                }
                ASSERT_TRUE(iter->Valid());
                ASSERT_EQ(iter->key().ToString(), "k" + EncodeFixed32(i));
                if (a == COMMIT) {
                  if (i < num_batches || sa != ROLLBACKTO) {
                    ASSERT_EQ(iter->value().ToString(),
                              "value" + std::to_string(i));
                  } else {
                    ASSERT_EQ(iter->value().ToString(),
                              "before value" + std::to_string(i));
                  }
                } else {
                  ASSERT_EQ(iter->value().ToString(),
                            "before value" + std::to_string(i));
                }
                iter->Next();
              }
            }
            ASSERT_FALSE(iter->Valid());
            ASSERT_OK(iter->status());
            delete iter;
            delete read_txn;
          }
        }
      }
    }
  }
}

// Basic test to see that unprepared batch gets written to DB when batch size
// is exceeded. It also does some basic checks to see if commit/rollback works
// as expected for write unprepared.
TEST_P(GaussdbTxnTest, UnpreparedBatch) {
  WriteOptions write_options;
  TransactionOptions txn_options;
  const int kNumKeys = 10;

  // batch_size of 1 causes writes to DB for every marker.
  for (size_t batch_size : {1, 1000000}) {
    txn_options.write_batch_flush_threshold = batch_size;
    for (bool prepare : {false, true}) {
      for (bool commit : {false, true}) {
        ASSERT_OK(ReOpen());
        Transaction* txn = db->BeginTransaction(write_options, txn_options);
        GaussdbTxn* gaussdb_txn = dynamic_cast<GaussdbTxn*>(txn);
        ASSERT_OK(txn->SetName("1"));

        for (int i = 0; i < kNumKeys; i++) {
          ASSERT_OK(txn->Put("k" + std::to_string(i), "v" + std::to_string(i)));
          if (txn_options.write_batch_flush_threshold == 1) {
            // WriteUnprepared will check write_batch_flush_threshold and
            // possibly flush before appending to the write batch. No flush will
            // happen at the first write because the batch is still empty, so
            // after k puts, there should be k-1 flushed batches.
            ASSERT_EQ(gaussdb_txn->GetUnpreparedSequenceNumbers().size(), i);
          } else {
            ASSERT_EQ(gaussdb_txn->GetUnpreparedSequenceNumbers().size(), 0);
          }
        }

        if (prepare) {
          ASSERT_OK(txn->Prepare());
        }

        auto [read_txn, iter] = NewIterator();
        ASSERT_NE(read_txn, nullptr);
        ASSERT_NE(iter, nullptr);
        ASSERT_OK(iter->status());
        iter->SeekToFirst();
        assert(!iter->Valid());
        ASSERT_FALSE(iter->Valid());
        ASSERT_OK(iter->status());
        delete iter;
        delete read_txn;

        if (commit) {
          ASSERT_OK(TxnCommit(txn));
        } else {
          ASSERT_OK(txn->Rollback());
        }
        delete txn;

        // std::cout <<
        // static_cast_with_check<GaussdbTxnDB>(db)->CSNLogToString() <<
        // std::endl;

        std::tie(read_txn, iter) = NewIterator();
        ASSERT_NE(read_txn, nullptr);
        ASSERT_NE(iter, nullptr);
        ASSERT_OK(iter->status());
        iter->SeekToFirst();

        for (int i = 0; i < (commit ? kNumKeys : 0); i++) {
          if (!iter->Valid()) {
            ASSERT_TRUE(false);
          }
          ASSERT_TRUE(iter->Valid());
          ASSERT_EQ(iter->key().ToString(), "k" + std::to_string(i));
          ASSERT_EQ(iter->value().ToString(), "v" + std::to_string(i));
          iter->Next();
        }
        ASSERT_FALSE(iter->Valid());
        ASSERT_OK(iter->status());
        delete iter;
        delete read_txn;
      }
    }
  }
}

// Test whether logs containing unprepared/prepared batches are kept even
// after memtable finishes flushing, and whether they are removed when
// transaction commits/aborts.
//
// TODO(lth): Merge with TransactionTest/TwoPhaseLogRollingTest tests.
TEST_P(GaussdbTxnRecoverTest, MarkLogWithPrepSection) {
  WriteOptions write_options;
  TransactionOptions txn_options;
  // batch_size of 1 causes writes to DB for every marker.
  txn_options.write_batch_flush_threshold = 1;
  const int kNumKeys = 10;

  WriteOptions wopts;
  wopts.sync = true;

  for (bool prepare : {true, false}) {
    for (bool commit : {false, true}) {
      ASSERT_OK(ReOpen());
      auto gaussdb_ = dynamic_cast<GaussdbTxnDB*>(db);
      auto db_impl = gaussdb_->db_impl_;

      Transaction* txn1 = db->BeginTransaction(write_options, txn_options);
      ASSERT_OK(txn1->SetName("1"));

      Transaction* txn2 = db->BeginTransaction(write_options, txn_options);
      ASSERT_OK(txn2->SetName("2"));

      // Spread this transaction across multiple log files.
      for (int i = 0; i < kNumKeys; i++) {
        ASSERT_OK(txn1->Put("k1" + std::to_string(i), "v" + std::to_string(i)));
        if (i >= kNumKeys / 2) {
          ASSERT_OK(
              txn2->Put("k2" + std::to_string(i), "v" + std::to_string(i)));
        }

        if (i > 0) {
          // flush to make wal switch
          ASSERT_OK(db_impl->Flush(FlushOptions()));
        }
      }

      ASSERT_GT(txn1->GetLogNumber(), 0);
      ASSERT_GT(txn2->GetLogNumber(), 0);

      ASSERT_TRUE(CheckMinLogNumber(0, txn1->GetLogNumber()));
      ASSERT_GT(db_impl->TEST_LogfileNumber(), txn1->GetLogNumber());

      uint64_t prepare_log_number1;
      uint64_t prepare_log_number2;
      if (prepare) {
        ASSERT_OK(txn1->Prepare());
        prepare_log_number1 =
            static_cast_with_check<GaussdbTxn>(txn1)->GetPrepareLogNumber();
        ASSERT_TRUE(CheckMinLogNumber(prepare_log_number1, txn1->GetLogNumber()));
        ASSERT_EQ(db_impl->TEST_LogfileNumber(), prepare_log_number1);

        // flush to make wal switch, txn1 and txn2 will prepare using
        // different log number
        ASSERT_OK(db_impl->Flush(FlushOptions()));
        ASSERT_GT(db_impl->TEST_LogfileNumber(), prepare_log_number1);

        ASSERT_OK(txn2->Prepare());
        prepare_log_number2 =
            static_cast_with_check<GaussdbTxn>(txn2)->GetPrepareLogNumber();
        ASSERT_TRUE(CheckMinLogNumber(prepare_log_number1, txn1->GetLogNumber()));
        ASSERT_EQ(db_impl->TEST_LogfileNumber(), prepare_log_number2);

        ASSERT_GT(prepare_log_number2, prepare_log_number1);
      }

      ASSERT_GE(db_impl->TEST_LogfileNumber(), txn1->GetLogNumber());
      ASSERT_GE(db_impl->TEST_LogfileNumber(), txn2->GetLogNumber());

      if (commit) {
        ASSERT_OK(TxnCommit(txn1));
      } else {
        ASSERT_OK(txn1->Rollback());
      }

      // after txn1 prepare, txn2 prepare and txn1 commit, txn2's prepare log
      // become min log
      if (prepare) {
        ASSERT_TRUE(CheckMinLogNumber(prepare_log_number2, txn2->GetLogNumber()));
      }

      if (commit) {
        ASSERT_OK(TxnCommit(txn2));
      } else {
        ASSERT_OK(txn2->Rollback());
      }

      ASSERT_TRUE(CheckMinLogNumber());

      delete txn1;
      delete txn2;
    }
  }
}

TEST_P(GaussdbTxnTest, NoSnapshotWrite) {
  WriteOptions woptions;
  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;

  Transaction* txn = db->BeginTransaction(woptions, txn_options);

  // Do some writes with no snapshot
  ASSERT_OK(txn->Put("a", "a"));
  ASSERT_OK(txn->Put("b", "b"));
  ASSERT_OK(txn->Put("c", "c"));

  // Test that it is still possible to create iterators after writes with no
  // snapshot, if iterator snapshot is fresh enough.
  ReadOptions roptions = GetReadOptions();
  auto iter = txn->GetIterator(roptions);
  ASSERT_OK(iter->status());
  int keys = 0;
  for (iter->SeekToLast(); iter->Valid(); iter->Prev(), keys++) {
    ASSERT_OK(iter->status());
    ASSERT_EQ(iter->key().ToString(), iter->value().ToString());
  }
  ASSERT_EQ(keys, 3);
  ASSERT_OK(iter->status());

  delete iter;
  delete txn;
}

// Test whether write to a transaction while iterating is supported.
TEST_P(GaussdbTxnTest, IterateAndWrite) {
  WriteOptions woptions;
  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;

  enum Action { DO_DELETE, DO_UPDATE };

  for (Action a : {DO_DELETE, DO_UPDATE}) {
    for (int i = 0; i < 100; i++) {
      ASSERT_NO_FATAL_FAILURE(
          Put(woptions, std::to_string(i), std::to_string(i)));
    }

    Transaction* txn = db->BeginTransaction(woptions, txn_options);
    // write_batch_ now contains 1 key.
    ASSERT_OK(txn->Put("9", "a"));

    ReadOptions roptions = GetReadOptions();
    auto iter = txn->GetIterator(roptions);
    ASSERT_OK(iter->status());
    for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
      ASSERT_OK(iter->status());
      if (iter->key() == "9") {
        ASSERT_EQ(iter->value().ToString(), "a");
      } else {
        ASSERT_EQ(iter->key().ToString(), iter->value().ToString());
      }

      if (a == DO_DELETE) {
        ASSERT_OK(txn->Delete(iter->key()));
      } else {
        ASSERT_OK(txn->Put(iter->key(), "b"));
      }
    }
    ASSERT_OK(iter->status());

    delete iter;
    ASSERT_OK(TxnCommit(txn));

    Transaction* read_txn;
    std::tie(read_txn, iter) = NewIterator();
    ASSERT_NE(read_txn, nullptr);
    ASSERT_NE(iter, nullptr);
    ASSERT_OK(iter->status());
    if (a == DO_DELETE) {
      // Check that db is empty.
      iter->SeekToFirst();
      ASSERT_FALSE(iter->Valid());
    } else {
      int keys = 0;
      // Check that all values are updated to b.
      for (iter->SeekToFirst(); iter->Valid(); iter->Next(), keys++) {
        ASSERT_OK(iter->status());
        ASSERT_EQ(iter->value().ToString(), "b");
      }
      ASSERT_EQ(keys, 100);
    }
    ASSERT_OK(iter->status());

    delete iter;
    delete read_txn;
    delete txn;
  }
}

TEST_P(GaussdbTxnTest, DeleteThenPutAndRecover) {
  WriteOptions woptions;
  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 10000;

  Transaction* txn1 = db->BeginTransaction(woptions, txn_options);
  ASSERT_OK(txn1->SetName("1"));

  ASSERT_OK(txn1->Delete("100"));
  ASSERT_OK(txn1->Put("100", "100"));
  ASSERT_OK(txn1->Prepare());
  ASSERT_OK(TxnCommit(txn1));

  delete txn1;

  ASSERT_OK(db->FlushWAL(true));
  static_cast_with_check<GaussdbTxnDB>(db)->TEST_Crash();
  ASSERT_OK(ReOpenNoDelete());

  Transaction* rr_txn = db->BeginTransaction(woptions, txn_options);
  ReadOptions readopts = GetReadOptions();

  std::string value;
  ASSERT_OK(rr_txn->Get(readopts, "100", &value));
  ASSERT_EQ(value, "100");

  delete rr_txn;
}

// mock isolation test
TEST_P(GaussdbTxnTest, RRAndRC) {
  WriteOptions woptions;
  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;

  for (int i = 0; i < 100; i++) {
    ASSERT_NO_FATAL_FAILURE(
        Put(woptions, std::to_string(i), std::to_string(i)));
  }

  Transaction* rr_txn = db->BeginTransaction(woptions, txn_options);
  CommitSequenceNumber rr_snap_csn = GetCurrentCsn();
  Transaction* rc_txn = db->BeginTransaction(woptions, txn_options);

  Transaction* txn1 = db->BeginTransaction(woptions, txn_options);
  Transaction* txn2 = db->BeginTransaction(woptions, txn_options);
  Transaction* txn3 = db->BeginTransaction(woptions, txn_options);

  ASSERT_OK(txn1->SetName("1"));
  ASSERT_OK(txn2->SetName("2"));
  ASSERT_OK(txn3->SetName("3"));

  ASSERT_OK(txn1->Put("100", "100"));
  ASSERT_OK(txn2->Delete("1"));
  ASSERT_OK(txn2->Put("1", "2"));
  ASSERT_OK(txn3->Delete("2"));

  ReadOptions readopts = GetReadOptions();

  std::string value;
  ASSERT_TRUE(txn1->Get(readopts, "100", &value).ok());
  ASSERT_EQ(value, "100");

  ASSERT_TRUE(txn2->Get(readopts, "1", &value).ok());
  ASSERT_EQ(value, "2");

  ASSERT_TRUE(txn3->Get(readopts, "2", &value).IsNotFound());

  readopts.snapshot_csn = rr_snap_csn;
  ASSERT_TRUE(rr_txn->Get(readopts, "100", &value).IsNotFound());
  ASSERT_TRUE(rr_txn->Get(readopts, "1", &value).ok());
  ASSERT_EQ(value, "1");
  ASSERT_TRUE(rr_txn->Get(readopts, "1", &value).ok());
  ASSERT_EQ(value, "1");

  ASSERT_TRUE(rc_txn->Get(readopts, "100", &value).IsNotFound());
  ASSERT_TRUE(rc_txn->Get(readopts, "1", &value).ok());
  ASSERT_EQ(value, "1");
  ASSERT_TRUE(rc_txn->Get(readopts, "1", &value).ok());
  ASSERT_EQ(value, "1");

  ASSERT_OK(txn1->Prepare());
  ASSERT_OK(TxnCommit(txn1));

  ASSERT_OK(txn2->Prepare());
  ASSERT_OK(TxnCommit(txn2));

  ASSERT_OK(txn3->Prepare());
  ASSERT_OK(TxnCommit(txn3));

  ASSERT_TRUE(rr_txn->Get(readopts, "100", &value).IsNotFound());
  ASSERT_TRUE(rr_txn->Get(readopts, "1", &value).ok());
  ASSERT_EQ(value, "1");
  ASSERT_TRUE(rr_txn->Get(readopts, "1", &value).ok());
  ASSERT_EQ(value, "1");

  readopts.snapshot_csn = GetCurrentCsn();
  ASSERT_TRUE(rc_txn->Get(readopts, "100", &value).ok());
  ASSERT_EQ(value, "100");
  ASSERT_TRUE(rc_txn->Get(readopts, "1", &value).ok());
  ASSERT_EQ(value, "2");
  ASSERT_TRUE(rc_txn->Get(readopts, "2", &value).IsNotFound());

  delete txn1;
  delete txn2;
  delete txn3;
  delete rc_txn;
  delete rr_txn;
}

// Test that using an iterator after transaction clear is not supported
TEST_P(GaussdbTxnTest, IterateAfterClear) {
  WriteOptions woptions;
  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;

  enum Action { kCommit, kRollback };

  for (Action a : {kCommit, kRollback}) {
    for (int i = 0; i < 100; i++) {
      ASSERT_NO_FATAL_FAILURE(
          Put(woptions, std::to_string(i), std::to_string(i)));
    }

    Transaction* txn = db->BeginTransaction(woptions, txn_options);
    ASSERT_OK(txn->Put("9", "a"));

    ReadOptions roptions = GetReadOptions();
    auto iter1 = txn->GetIterator(roptions);
    auto iter2 = txn->GetIterator(roptions);
    iter1->SeekToFirst();
    iter2->Seek("9");

    // Check that iterators are valid before transaction finishes.
    ASSERT_TRUE(iter1->Valid());
    ASSERT_TRUE(iter2->Valid());
    ASSERT_OK(iter1->status());
    ASSERT_OK(iter2->status());

    if (a == kCommit) {
      ASSERT_OK(TxnCommit(txn));
    } else {
      ASSERT_OK(txn->Rollback());
    }

    // Check that iterators are invalidated after transaction finishes.
    ASSERT_FALSE(iter1->Valid());
    ASSERT_FALSE(iter2->Valid());
    ASSERT_TRUE(iter1->status().IsInvalidArgument());
    ASSERT_TRUE(iter2->status().IsInvalidArgument());

    delete iter1;
    delete iter2;
    delete txn;
  }
}

TEST_P(GaussdbTxnTest, SavePointBasic) {
  WriteOptions woptions;
  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;

  CommitSequenceNumber csn = GetCurrentCsn();

  Transaction* txn = db->BeginTransaction(woptions, txn_options);

  SavePointInfo no_savepoint = PrepareSavePointInfo("no_savepoint", 0, 10);
  ASSERT_NO_FATAL_FAILURE(TxnSavePointWrite(txn, no_savepoint));
  ASSERT_NO_FATAL_FAILURE(ReadMyOwnSavePointCheck(txn));

  txn->SetSavePoint();
  SavePointInfo savepoint1 = PrepareSavePointInfo("savepoint1", 100, 20);
  ASSERT_NO_FATAL_FAILURE(TxnSavePointWrite(txn, savepoint1));
  ASSERT_NO_FATAL_FAILURE(ReadMyOwnSavePointCheck(txn));
  ASSERT_OK(txn->PopSavePoint());

  ASSERT_NO_FATAL_FAILURE(ReadMyOwnSavePointCheck(txn));

  SavePointInfo no_savepoint2 = PrepareSavePointInfo("no_savepoint2", 200, 30);
  ASSERT_NO_FATAL_FAILURE(TxnSavePointWrite(txn, no_savepoint2));
  ASSERT_NO_FATAL_FAILURE(ReadMyOwnSavePointCheck(txn));

  txn->SetSavePoint();
  SavePointInfo savepoint2 = PrepareSavePointInfo("savepoint2", 300, 40);
  ASSERT_NO_FATAL_FAILURE(TxnSavePointWrite(txn, savepoint2));
  ASSERT_NO_FATAL_FAILURE(ReadMyOwnSavePointCheck(txn));

  ASSERT_OK(txn->RollbackToSavePoint());
  SetSavePointReadResult(savepoint2.savepoint, false);
  ASSERT_NO_FATAL_FAILURE(ReadMyOwnSavePointCheck(txn));

  ASSERT_TRUE(txn->RollbackToSavePoint().IsNotFound());

  txn->SetSavePoint();
  SavePointInfo savepoint3 = PrepareSavePointInfo("savepoint3", 400, 50);
  ASSERT_NO_FATAL_FAILURE(TxnSavePointWrite(txn, savepoint3));
  ASSERT_NO_FATAL_FAILURE(ReadMyOwnSavePointCheck(txn));

  ASSERT_OK(TxnCommit(txn));

  ASSERT_NO_FATAL_FAILURE(ReadSavePointCheck(GetCurrentCsn()));

  delete txn;
}

TEST_P(GaussdbTxnTest, SavePointNoWrite) {
  WriteOptions woptions;
  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;

  CommitSequenceNumber csn = GetCurrentCsn();

  Transaction* txn = db->BeginTransaction(woptions, txn_options);

  SavePointInfo no_savepoint = PrepareSavePointInfo("no_savepoint", 0, 20);
  ASSERT_NO_FATAL_FAILURE(TxnSavePointWrite(txn, no_savepoint));
  ASSERT_NO_FATAL_FAILURE(ReadMyOwnSavePointCheck(txn));

  // two empty savepoint
  txn->SetSavePoint();
  txn->SetSavePoint();

  txn->SetSavePoint();
  SavePointInfo savepoint1 = PrepareSavePointInfo("savepoint1", 100, 30);
  ASSERT_NO_FATAL_FAILURE(TxnSavePointWrite(txn, savepoint1));
  ASSERT_NO_FATAL_FAILURE(ReadMyOwnSavePointCheck(txn));

  ASSERT_OK(txn->RollbackToSavePoint());
  SetSavePointReadResult(savepoint1.savepoint, false);
  ASSERT_NO_FATAL_FAILURE(ReadMyOwnSavePointCheck(txn));

  ASSERT_OK(txn->RollbackToSavePoint());
  ASSERT_NO_FATAL_FAILURE(ReadMyOwnSavePointCheck(txn));

  ASSERT_OK(txn->RollbackToSavePoint());
  ASSERT_NO_FATAL_FAILURE(ReadMyOwnSavePointCheck(txn));

  // txn rollback
  delete txn;
  SetSavePointReadResult(no_savepoint.savepoint, false);

  ASSERT_NO_FATAL_FAILURE(ReadSavePointCheck(GetCurrentCsn()));
}

TEST_P(GaussdbTxnTest, SavePointNoWriteBeforeThenRollback) {
  options.txndb_keep_min_log_policy =
      TxnDBKeepMinLogPolicy::kKeepEarliestWalLog;
  ASSERT_OK(ReOpenNoDelete());

  DBImpl* db_impl = static_cast_with_check<DBImpl>(db->GetRootDB());

  WriteOptions woptions;
  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;

  CommitSequenceNumber csn = GetCurrentCsn();

  Transaction* txn = db->BeginTransaction(woptions, txn_options);

  txn->SetSavePoint();
  SavePointInfo savepoint = PrepareSavePointInfo("savepoint", 0, 100);
  ASSERT_NO_FATAL_FAILURE(TxnSavePointWrite(txn, savepoint));
  ASSERT_NO_FATAL_FAILURE(ReadMyOwnSavePointCheck(txn));

  uint64_t log_number = txn->GetLogNumber();
  ASSERT_GT(log_number, 0);
  ASSERT_TRUE(CheckMinLogNumber(log_number, log_number));

  ASSERT_OK(txn->RollbackToSavePoint());

  SetSavePointReadResult(savepoint.savepoint, false);

  ASSERT_NO_FATAL_FAILURE(ReadMyOwnSavePointCheck(txn));

  // if savepoint's write is txn's first write, after rollback,
  // log number will be cleared
  ASSERT_EQ(txn->GetLogNumber(), 0);
  ASSERT_TRUE(CheckMinLogNumber());

  // make wal switch
  ASSERT_OK(db->Flush(FlushOptions()));

  ASSERT_NO_FATAL_FAILURE(TxnWrite(txn, 0, 100, ""));

  uint64_t log_number2 = txn->GetLogNumber();
  ASSERT_GT(log_number2, log_number);
  ASSERT_GT(log_number2, 0);
  ASSERT_TRUE(CheckMinLogNumber(log_number2, log_number2));

  delete txn;

  ASSERT_TRUE(CheckMinLogNumber());
}

TEST_P(GaussdbTxnTest, OneWriteBatchMultiSavePoints) {
  WriteOptions woptions;
  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 0;

  CommitSequenceNumber csn = GetCurrentCsn();

  Transaction* txn = db->BeginTransaction(woptions, txn_options);
  GaussdbTxn* gaussdb_txn = static_cast_with_check<GaussdbTxn>(txn);

  SavePointInfo no_savepoint = PrepareSavePointInfo("no_savepoint", 0, 1);
  ASSERT_NO_FATAL_FAILURE(TxnSavePointWrite(txn, no_savepoint));
  ASSERT_NO_FATAL_FAILURE(ReadMyOwnSavePointCheck(txn));

  txn->SetSavePoint();
  SavePointInfo savepoint1 = PrepareSavePointInfo("savepoint1", 1, 1);
  ASSERT_NO_FATAL_FAILURE(TxnSavePointWrite(txn, savepoint1));
  ASSERT_NO_FATAL_FAILURE(ReadMyOwnSavePointCheck(txn));

  ASSERT_EQ(gaussdb_txn->TEST_GetUnflushedSavePointsSize(), 1);
  ASSERT_EQ(gaussdb_txn->TEST_GetFlushedSavePointsSize(), 0);

  SavePointInfo no_savepoint2 = PrepareSavePointInfo("no_savepoint2", 200, 30);
  ASSERT_NO_FATAL_FAILURE(TxnSavePointWrite(txn, no_savepoint2));
  ASSERT_NO_FATAL_FAILURE(ReadMyOwnSavePointCheck(txn));

  txn->SetSavePoint();
  SavePointInfo savepoint2 = PrepareSavePointInfo("savepoint2", 300, 40);
  ASSERT_NO_FATAL_FAILURE(TxnSavePointWrite(txn, savepoint2));
  ASSERT_NO_FATAL_FAILURE(ReadMyOwnSavePointCheck(txn));

  ASSERT_EQ(gaussdb_txn->TEST_GetUnflushedSavePointsSize(), 2);
  ASSERT_EQ(gaussdb_txn->TEST_GetFlushedSavePointsSize(), 0);

  txn->SetSavePoint();
  SavePointInfo savepoint3 = PrepareSavePointInfo("savepoint3", 400, 50);
  ASSERT_NO_FATAL_FAILURE(TxnSavePointWrite(txn, savepoint3));
  ASSERT_NO_FATAL_FAILURE(ReadMyOwnSavePointCheck(txn));

  ASSERT_EQ(gaussdb_txn->TEST_GetUnflushedSavePointsSize(), 3);
  ASSERT_EQ(gaussdb_txn->TEST_GetFlushedSavePointsSize(), 0);

  ASSERT_OK(txn->RollbackToSavePoint());
  SetSavePointReadResult(savepoint3.savepoint, false);
  ASSERT_NO_FATAL_FAILURE(ReadMyOwnSavePointCheck(txn));

  ASSERT_EQ(gaussdb_txn->TEST_GetUnflushedSavePointsSize(), 2);
  ASSERT_EQ(gaussdb_txn->TEST_GetFlushedSavePointsSize(), 0);

  ASSERT_OK(gaussdb_txn->FlushWriteBufferToDB());

  ASSERT_EQ(gaussdb_txn->TEST_GetUnflushedSavePointsSize(), 0);
  ASSERT_EQ(gaussdb_txn->TEST_GetFlushedSavePointsSize(), 2);

  ASSERT_OK(txn->RollbackToSavePoint());
  SetSavePointReadResult(savepoint2.savepoint, false);
  ASSERT_NO_FATAL_FAILURE(ReadMyOwnSavePointCheck(txn));

  ASSERT_EQ(gaussdb_txn->TEST_GetUnflushedSavePointsSize(), 0);
  ASSERT_EQ(gaussdb_txn->TEST_GetFlushedSavePointsSize(), 1);

  ASSERT_OK(txn->RollbackToSavePoint());
  SetSavePointReadResult(savepoint1.savepoint, false);
  SetSavePointReadResult(no_savepoint2.savepoint, false);
  ASSERT_NO_FATAL_FAILURE(ReadMyOwnSavePointCheck(txn));

  ASSERT_EQ(gaussdb_txn->TEST_GetUnflushedSavePointsSize(), 0);
  ASSERT_EQ(gaussdb_txn->TEST_GetFlushedSavePointsSize(), 0);

  ASSERT_OK(TxnCommit(txn));

  ASSERT_NO_FATAL_FAILURE(ReadSavePointCheck(GetCurrentCsn()));

  delete txn;
}

TEST_P(GaussdbTxnTest, UntrackedKeys) {
  WriteOptions woptions;
  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;

  Transaction* txn = db->BeginTransaction(woptions, txn_options);
  auto wb = txn->GetWriteBatch()->GetWriteBatch();
  ASSERT_OK(txn->Put("a", "a"));
  ASSERT_OK(wb->Put("a_untrack", "a_untrack"));
  txn->SetSavePoint();
  ASSERT_OK(txn->Put("b", "b"));
  ASSERT_OK(txn->Put("b_untrack", "b_untrack"));

  ReadOptions roptions = GetReadOptions();
  std::string value;
  ASSERT_OK(txn->Get(roptions, "a", &value));
  ASSERT_EQ(value, "a");
  ASSERT_OK(txn->Get(roptions, "a_untrack", &value));
  ASSERT_EQ(value, "a_untrack");
  ASSERT_OK(txn->Get(roptions, "b", &value));
  ASSERT_EQ(value, "b");
  ASSERT_OK(txn->Get(roptions, "b_untrack", &value));
  ASSERT_EQ(value, "b_untrack");

  // b and b_untrack should be rolled back.
  ASSERT_OK(txn->RollbackToSavePoint());
  roptions.snapshot_csn = GetCurrentCsn();
  ASSERT_OK(txn->Get(roptions, "a", &value));
  ASSERT_EQ(value, "a");
  ASSERT_OK(txn->Get(roptions, "a_untrack", &value));
  ASSERT_EQ(value, "a_untrack");
  auto s = txn->Get(roptions, "b", &value);
  ASSERT_TRUE(s.IsNotFound());
  s = txn->Get(roptions, "b_untrack", &value);
  ASSERT_TRUE(s.IsNotFound());

  // Everything should be rolled back.
  ASSERT_OK(txn->Rollback());
  s = txn->Get(roptions, "a", &value);
  ASSERT_TRUE(s.IsNotFound());
  s = txn->Get(roptions, "a_untrack", &value);
  ASSERT_TRUE(s.IsNotFound());
  s = txn->Get(roptions, "b", &value);
  ASSERT_TRUE(s.IsNotFound());
  s = txn->Get(roptions, "b_untrack", &value);
  ASSERT_TRUE(s.IsNotFound());

  delete txn;
}

TEST_P(GaussdbTxnTest, ReadOnlyTxn) {
  WriteOptions woptions;
  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;

  for (int i = 0; i < 100; i++) {
    ASSERT_NO_FATAL_FAILURE(
        Put(woptions, std::to_string(i), std::to_string(i)));
  }

  Transaction* r_txn = db->BeginTransaction(woptions, txn_options);
  ReadOptions readopts = GetReadOptions();

  Status s;
  for (int i = 0; i < 100; i++) {
    std::string value;
    s = r_txn->Get(readopts, std::to_string(i), &value);
    ASSERT_OK(s);
    ASSERT_EQ(value, std::to_string(i));
  }

  // case1: prepare then commit
  s = r_txn->Prepare();
  ASSERT_TRUE(s.IsInvalidArgument());
  std::cout << s.ToString() << std::endl;
  ASSERT_OK(r_txn->CommitWithCsn(kInvalidCsn));
  delete r_txn;

  // case2: commit without prepare
  r_txn = db->BeginTransaction(woptions, txn_options);
  ASSERT_OK(r_txn->CommitWithCsn(kInvalidCsn));
  delete r_txn;

  // case3: directly delete
  r_txn = db->BeginTransaction(woptions, txn_options);
  delete r_txn;
}

TEST_P(GaussdbTxnTest, DerivedReadOnlyTxn) {
  auto txnRead = [](TransactionDB* txn_db, Transaction* write_txn,
                    CommitSequenceNumber snapshot_csn, Xid xmin,
                    uint32_t cur_value, uint32_t max_value,
                    std::atomic<size_t>* running_read_thread_num,
                    std::atomic<bool>* write_finish) {
    ReadOptions read_options;
    read_options.snapshot_csn = snapshot_csn;
    read_options.xmin = xmin;

    Transaction* read_txn = txn_db->BeginReadOnlyDerivedTransaction(
        TransactionOptions(), write_txn);
    ASSERT_TRUE(read_txn != nullptr);

    running_read_thread_num->fetch_add(1);

    std::string value;
    // sync point2: read txn continue checking read until write txn finish
    // writing
    while (!write_finish->load()) {
      for (uint32_t i = 0; i < cur_value; i++) {
        std::string key = EncodeFixed32(i);
        Status s = read_txn->Get(read_options, key, &value);
        ASSERT_OK(s);
        ASSERT_EQ(value, key);
      }

      for (uint32_t i = cur_value; i < max_value; i++) {
        std::string key = EncodeFixed32(i);
        Status s = read_txn->Get(read_options, key, &value);
        ASSERT_TRUE(s.IsNotFound());
      }

      Iterator* iter = read_txn->GetIterator(read_options);
      iter->SeekToFirst();
      uint32_t i = 0;
      for (; iter->Valid(); iter->Next(), i++) {
        // ASSERT_LT(i, cur_value);
        ASSERT_EQ(DecodeFixed32(iter->key().ToString()), i);
      }
      ASSERT_EQ(i, cur_value);
      delete iter;
    }

    delete read_txn;
  };

  WriteOptions write_options;
  TransactionOptions txn_options;
  txn_options.deadlock_detect = true;

  CommitSequenceNumber snapshot_csn = GetCurrentCsn();
  Transaction* txn = db->BeginTransaction(write_options);
  Status s = txn->SetName("1");
  ASSERT_OK(s);

  uint32_t read_threads_num = 5;
  std::vector<std::thread> read_threads;
  std::atomic<size_t> running_read_thread_num(0);
  std::atomic<bool> write_finish(false);
  uint32_t max_value = 1000;
  uint32_t step = max_value / (read_threads_num + 1);
  uint32_t cur_read_thread_num = 0;
  for (uint32_t i = 0; i < max_value; i++) {
    if (i != 0 && i % step == 0 && cur_read_thread_num < read_threads_num) {
      s = txn->FlushWriteBufferToDB();
      ASSERT_OK(s);

      std::cout << "start read" << i << " " << cur_read_thread_num << std::endl;
      cur_read_thread_num++;

      std::thread read_thread(txnRead, db, txn, snapshot_csn, GetReadXmin(), i,
                              max_value, &running_read_thread_num,
                              &write_finish);

      read_threads.push_back(std::move(read_thread));

      // sync point1: wait read only txn has been begun
      while (running_read_thread_num.load() != cur_read_thread_num) {
      }
    }

    std::string value = EncodeFixed32(i);
    s = txn->Put(value, value);
    ASSERT_OK(s);
  }
  write_finish.store(true);

  for (auto& thd : read_threads) {
    thd.join();
  }

  ASSERT_OK(TxnCommit(txn));

  delete txn;
}

TEST_P(GaussdbTxnTest, BasicDerivedReadOnlyTxn) {
  WriteOptions write_options;
  TransactionOptions txn_options;

  CommitSequenceNumber snapshot_csn = GetCurrentCsn();
  Transaction* txn = db->BeginTransaction(write_options);
  Status s = txn->SetName("1");
  ASSERT_OK(s);

  uint64_t num_batches = 10;
  ASSERT_NO_FATAL_FAILURE(TxnWrite(txn, 0, num_batches, ""));

  ASSERT_NO_FATAL_FAILURE(txn->FlushWriteBufferToDB());

  Transaction* read_txn =
      db->BeginReadOnlyDerivedTransaction(TransactionOptions(), txn);

  ReadCheck(read_txn, 0, num_batches, snapshot_csn, true, "");
  delete read_txn;

  ASSERT_OK(TxnCommit(txn));

  delete txn;
}

TEST_P(GaussdbTxnTest, DeleteRange) {
  WriteOptions woptions;
  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;

  uint32_t init_value = 1;
  uint32_t max_value = 1000;
  for (uint32_t i = init_value; i < max_value; i++) {
    std::string key = EncodeFixed32(i);
    ASSERT_NO_FATAL_FAILURE(Put(woptions, key, key));
  }

  // delete [init_value, delete_max_value)
  uint32_t delete_max_value = max_value / 2;

  std::string start_key = EncodeFixed32(init_value);
  std::string end_key = EncodeFixed32(delete_max_value);
  rocksdb::WriteBatch writeBatch;
  Status s = writeBatch.DeleteRange(start_key, end_key);
  ASSERT_OK(s);
  rocksdb::TransactionDBWriteOptimizations optimizations;
  optimizations.skip_concurrency_control = true;
  optimizations.skip_duplicate_key_check = true;
  s = db->Write(woptions, optimizations, &writeBatch);
  ASSERT_OK(s);

  Transaction* r_txn = db->BeginTransaction(woptions, txn_options);
  ReadOptions readopts = GetReadOptions();
  for (uint32_t i = init_value; i < max_value; i++) {
    std::string value;
    std::string key = EncodeFixed32(i);
    s = r_txn->Get(readopts, key, &value);
    if (i < delete_max_value) {
      ASSERT_TRUE(s.IsNotFound());
    } else {
      ASSERT_OK(s);
      ASSERT_EQ(DecodeFixed32(value), i);
    }
  }

  auto iter = r_txn->GetIterator(readopts);
  uint32_t i = delete_max_value;
  for (iter->SeekToFirst(); iter->Valid(); iter->Next(), i++) {
    ASSERT_EQ(DecodeFixed32(iter->value().ToString()), i);
    ASSERT_EQ(DecodeFixed32(iter->value().ToString()), i);
  }
  ASSERT_EQ(i, max_value);

  delete iter;
  delete r_txn;

  // re insert [init_value, delete_max_value)
  for (i = init_value; i < delete_max_value; i++) {
    std::string key = EncodeFixed32(i);
    ASSERT_NO_FATAL_FAILURE(Put(woptions, key, key));
  }

  r_txn = db->BeginTransaction(woptions, txn_options);
  readopts.snapshot_csn = GetCurrentCsn();
  for (i = init_value; i < max_value; i++) {
    std::string value;
    std::string key = EncodeFixed32(i);
    s = r_txn->Get(readopts, key, &value);
    ASSERT_OK(s);
    ASSERT_EQ(DecodeFixed32(value), i);
  }

  iter = r_txn->GetIterator(readopts);
  i = init_value;
  for (iter->SeekToFirst(); iter->Valid(); iter->Next(), i++) {
    ASSERT_EQ(DecodeFixed32(iter->value().ToString()), i);
    ASSERT_EQ(DecodeFixed32(iter->value().ToString()), i);
  }
  ASSERT_EQ(i, max_value);

  delete iter;
  delete r_txn;
}

TEST_P(GaussdbTxnTest, DeleteRangeCompact) {
  txn_db_options.get_oldest_xid_callback = nullptr;
  ASSERT_OK(ReOpen());

  // disable auto compaction
  ASSERT_OK(db->SetOptions({
      {"disable_auto_compactions", "true"},
  }));

  GaussdbTxnDB* gaussdb = dynamic_cast<GaussdbTxnDB*>(db);

  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;

  SequenceNumber seq_start1 = GetNextSequenceNumber();

  int num_batches = 10;
  ASSERT_NO_FATAL_FAILURE(TxnWrite(txn_options, num_batches, 1, ""));

  CommitSequenceNumber csn1 = GetCurrentCsn();
  CommitSequenceNumber commit_csn1 = GetLastCommitCsn();
  ASSERT_NO_FATAL_FAILURE(ReadCheck(num_batches, csn1, true, ""));
  // each key only have one version
  std::vector<SequenceNumber> seq1 = GenerateSequences(seq_start1, num_batches);
  ASSERT_NO_FATAL_FAILURE(
      ReadVersionsCheck(num_batches, {commit_csn1}, {seq1}));

  ASSERT_EQ(GetNextSequenceNumber(), seq_start1 + TxnUsedSequence(num_batches));

  // first flush keys
  ASSERT_OK(db->Flush(FlushOptions()));
  ASSERT_EQ(1, NumTableFilesAtLevel(0));

  // delete range
  std::string start_key = EncodeFixed32(0);
  std::string end_key = EncodeFixed32(num_batches);
  rocksdb::WriteBatch writeBatch;
  Status s = writeBatch.DeleteRange(start_key, end_key);
  ASSERT_OK(s);
  rocksdb::TransactionDBWriteOptimizations optimizations;
  optimizations.skip_concurrency_control = true;
  optimizations.skip_duplicate_key_check = true;
  s = db->Write(WriteOptions(), optimizations, &writeBatch);
  ASSERT_OK(s);

  ASSERT_NO_FATAL_FAILURE(ReadCheck(num_batches, csn1, false, ""));

  // second flush delete range
  ASSERT_OK(db->Flush(FlushOptions()));
  ASSERT_EQ(2, NumTableFilesAtLevel(0));

  // keys and delete range in two files, first read delete range
  ASSERT_NO_FATAL_FAILURE(ReadVersionsCheck(num_batches, {}, {}));

  // ignore delete range, can read obsolute keys
  ASSERT_NO_FATAL_FAILURE(
      ReadVersionsCheck(num_batches, {commit_csn1}, {seq1}, true));

  CompactRangeOptions cro;
  cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db->CompactRange(cro, nullptr, nullptr));

  // after compact range, obsolute keys and delete range not clear because of
  // oldest lsn
  ASSERT_NO_FATAL_FAILURE(ReadCheck(num_batches, csn1, false, ""));
  // keys and delete range in one file, first read keys
  ASSERT_NO_FATAL_FAILURE(ReadVersionsCheck(num_batches, {commit_csn1}, {seq1}));
  ASSERT_NO_FATAL_FAILURE(ReadVersionsCheck(num_batches, {commit_csn1}, {seq1}, true));

  ASSERT_EQ(0, NumTableFilesAtLevel(0));
  ASSERT_EQ(1, NumTableFilesAtLevel(1));

  gaussdb->TEST_SetOldestSequenceNumber(GetNextSequenceNumber() - 1);

  // after advance oldest lsn, keys and delete range clear
  ASSERT_OK(db->CompactRange(cro, nullptr, nullptr));

  ASSERT_NO_FATAL_FAILURE(ReadCheck(num_batches, csn1, false, ""));
  ASSERT_NO_FATAL_FAILURE(ReadVersionsCheck(num_batches, {}, {}, true));

  ASSERT_EQ(0, TotalLiveFiles());
}

TEST_P(GaussdbTxnRecoverTest, PrepareWithoutDataAndRecover) {
  ASSERT_OK(ReOpen());
  GaussdbTxnDB* gaussdb_ = dynamic_cast<GaussdbTxnDB*>(db);
  DBImpl* db_impl = gaussdb_->db_impl_;
  int num_batches = 10;
  for (int i = 0; i < num_batches; i++) {
    ASSERT_NO_FATAL_FAILURE(Put(WriteOptions(), "k" + std::to_string(i),
                                "before value" + std::to_string(i)));
  }

  WriteOptions write_options;
  write_options.disableWAL = false;
  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1000000;

  Transaction* txn = db->BeginTransaction(write_options, txn_options);
  GaussdbTxn* gaussdb_txn = dynamic_cast<GaussdbTxn*>(txn);
  ASSERT_OK(txn->SetName("1"));
  for (int i = 0; i < num_batches; i++) {
    ASSERT_OK(txn->Put("k" + std::to_string(i), "value" + std::to_string(i)));
    ASSERT_EQ(gaussdb_txn->GetUnpreparedSequenceNumbers().size(), 0);
  }

  // before flush, log number = 0
  ASSERT_EQ(txn->GetLogNumber(), 0);
  ASSERT_TRUE(CheckMinLogNumber());

  // flush buffer to db to make prepare batch exclude data
  ASSERT_OK(txn->FlushWriteBufferToDB());
  std::map<SequenceNumber, size_t> unprep_seqs =
      gaussdb_txn->GetUnpreparedSequenceNumbers();
  ASSERT_EQ(unprep_seqs.size(), 1);
  ASSERT_EQ(unprep_seqs.begin()->second, 1);

  ASSERT_EQ(gaussdb_->db_impl_->TEST_LogfileNumber(), txn->GetLogNumber());
  ASSERT_GT(txn->GetLogNumber(), 0);
  ASSERT_TRUE(CheckMinLogNumber(0, txn->GetLogNumber()));

  ASSERT_OK(gaussdb_txn->Prepare());

  uint64_t prepare_log_number =
      static_cast_with_check<GaussdbTxn>(txn)->GetPrepareLogNumber();
  ASSERT_TRUE(CheckMinLogNumber(prepare_log_number, txn->GetLogNumber()));

  CommitSequenceNumber tmp;
  ASSERT_OK(gaussdb_->GetCommitSeqeunceNumber(unprep_seqs.begin()->first, tmp));
  ASSERT_EQ(tmp, PackXidAndCommitInProgress(1));

  ASSERT_OK(gaussdb_txn->TEST_Crash());
  delete txn;

  // Crash and run recovery code paths.
  ASSERT_OK(gaussdb_->db_impl_->FlushWAL(true));
  gaussdb_->TEST_Crash();
  ASSERT_OK(ReOpenNoDelete());
  assert(db != nullptr);

  gaussdb_ = dynamic_cast<GaussdbTxnDB*>(db);
  std::vector<Transaction*> prepared_trans =
      db->GetAllRecoveredPreparedTransactions();
  ASSERT_EQ(prepared_trans.size(), 1);
  ASSERT_EQ(prepared_trans[0]->GetName(), "1");

  // do not allow begin new transaction before recovered prepared txns have been
  // cleared
  Transaction* not_allow_txn = db->BeginTransaction(write_options, txn_options);
  ASSERT_EQ(not_allow_txn, nullptr);

  txn = prepared_trans[0];
  // after recovery, prepare log number recover ok
  ASSERT_EQ(static_cast_with_check<GaussdbTxn>(txn)->GetPrepareLogNumber(),
            prepare_log_number);
  ASSERT_TRUE(CheckMinLogNumber(prepare_log_number, txn->GetLogNumber()));

  // check csnlog
  ASSERT_OK(gaussdb_->GetCommitSeqeunceNumber(unprep_seqs.begin()->first, tmp));
  ASSERT_EQ(tmp, PackXidAndCommitInProgress(1));

  auto [read_txn, iter] = NewIterator();
  ASSERT_OK(iter->status());
  iter->SeekToFirst();
  // Check that DB has before values.
  for (int i = 0; i < num_batches; i++) {
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key().ToString(), "k" + std::to_string(i));
    ASSERT_EQ(iter->value().ToString(), "before value" + std::to_string(i));
    iter->Next();
  }

  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
  delete iter;
  delete read_txn;

  ASSERT_OK(TxnCommit(txn));
  delete txn;

  ASSERT_TRUE(db->GetAllRecoveredPreparedTransactions().empty());

  std::tie(read_txn, iter) = NewIterator();
  ASSERT_OK(iter->status());
  iter->SeekToFirst();
  // Check that DB has after values.
  for (int i = 0; i < num_batches; i++) {
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key().ToString(), "k" + std::to_string(i));
    ASSERT_EQ(iter->value().ToString(), "value" + std::to_string(i));
    iter->Next();
  }

  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
  delete iter;
  delete read_txn;
}

TEST_P(GaussdbTxnRecoverTest, DeleteObsoleteWalfileAndRecover) {
  if (db->GetOptions().txndb_keep_min_log_policy ==
      TxnDBKeepMinLogPolicy::kKeepEarliestWalLog) {
    ROCKSDB_GTEST_BYPASS(
        "Disable DeleteObsoleteWalfileAndRecover Test when keep earliest wal "
        "log");
    return;
  }
  GaussdbTxnDB* gaussdb_ = dynamic_cast<GaussdbTxnDB*>(db);
  DBImpl* db_impl = gaussdb_->db_impl_;
  int num_batches = 10;
  for (int i = 0; i < num_batches; i++) {
    ASSERT_NO_FATAL_FAILURE(Put(WriteOptions(), "k" + std::to_string(i),
                                "before value" + std::to_string(i)));
  }

  WriteOptions write_options;
  write_options.disableWAL = false;
  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1000000;

  Transaction* txn = db->BeginTransaction(write_options, txn_options);
  GaussdbTxn* gaussdb_txn = dynamic_cast<GaussdbTxn*>(txn);
  ASSERT_OK(txn->SetName("1"));
  for (int i = 0; i < num_batches; i++) {
    ASSERT_OK(txn->Put("k" + std::to_string(i), "value" + std::to_string(i)));
  }

  // before flush, log number = 0
  ASSERT_EQ(txn->GetLogNumber(), 0);
  ASSERT_TRUE(CheckMinLogNumber());

  // flush buffer to db to make prepare batch exclude data
  ASSERT_OK(txn->FlushWriteBufferToDB());
  std::map<SequenceNumber, size_t> unprep_seqs_before =
      gaussdb_txn->GetUnpreparedSequenceNumbers();
  ASSERT_EQ(unprep_seqs_before.size(), 1);
  ASSERT_EQ(unprep_seqs_before.begin()->second, 1);

  uint64_t before_log_number = db_impl->TEST_LogfileNumber();
  ASSERT_EQ(before_log_number, txn->GetLogNumber());
  ASSERT_GT(txn->GetLogNumber(), 0);
  ASSERT_TRUE(CheckMinLogNumber());

  VectorLogPtr log_files;
  ASSERT_OK(db_impl->GetSortedWalFiles(log_files));
  ASSERT_GT(log_files.size(), 0);

  // checkpoint gaussdb to make wal switch
  uint64_t log_number = RedoLogNumber();
  ASSERT_OK(
      gaussdb_->Checkpoint(&log_number, {gaussdb_->DefaultColumnFamily()}));

  // Now the original WAL is in log_files[0] and should be marked for purging
  JobContext job_context(0);
  db_impl->TEST_LockMutex();
  db_impl->FindObsoleteFiles(&job_context, true /* force */);
  db_impl->TEST_UnlockMutex();
  db_impl->PurgeObsoleteFiles(job_context);

  ASSERT_TRUE(Env::Default()
                  ->FileExists(LogFileName(dbname, log_files[0]->LogNumber()))
                  .IsNotFound());

  // wait log number switch
  while (db_impl->TEST_LogfileNumber() <= before_log_number) {
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
  }

  ASSERT_OK(gaussdb_txn->Prepare());

  uint64_t prepare_log_number =
      static_cast_with_check<GaussdbTxn>(txn)->GetPrepareLogNumber();
  ASSERT_TRUE(CheckMinLogNumber(prepare_log_number));

  ASSERT_OK(gaussdb_txn->TEST_Crash());
  delete txn;

  // Crash and run recovery code paths.
  ASSERT_OK(db_impl->FlushWAL(true));
  gaussdb_->TEST_Crash();
  ASSERT_OK(ReOpenNoDelete());
  assert(db != nullptr);

  gaussdb_ = dynamic_cast<GaussdbTxnDB*>(db);
  std::vector<Transaction*> prepared_trans =
      db->GetAllRecoveredPreparedTransactions();
  ASSERT_EQ(prepared_trans.size(), 1);
  ASSERT_EQ(prepared_trans[0]->GetName(), "1");

  // do not allow begin new transaction before recovered prepared txns have been
  // cleared
  Transaction* not_allow_txn = db->BeginTransaction(write_options, txn_options);
  ASSERT_EQ(not_allow_txn, nullptr);

  txn = prepared_trans[0];
  gaussdb_txn = dynamic_cast<GaussdbTxn*>(txn);
  std::map<SequenceNumber, size_t> unprep_seqs_after =
      gaussdb_txn->GetUnpreparedSequenceNumbers();
  ASSERT_EQ(unprep_seqs_before.size(), unprep_seqs_after.size());
  ASSERT_TRUE(std::equal(unprep_seqs_before.begin(), unprep_seqs_before.end(),
                         unprep_seqs_after.begin()));

  // after recovery, prepare log number recover ok
  ASSERT_EQ(static_cast_with_check<GaussdbTxn>(txn)->GetPrepareLogNumber(),
            prepare_log_number);
  ASSERT_TRUE(CheckMinLogNumber(prepare_log_number));

  auto [read_txn, iter] = NewIterator();
  ASSERT_OK(iter->status());
  iter->SeekToFirst();
  // Check that DB has before values.
  for (int i = 0; i < num_batches; i++) {
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key().ToString(), "k" + std::to_string(i));
    ASSERT_EQ(iter->value().ToString(), "before value" + std::to_string(i));
    iter->Next();
  }

  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
  delete iter;
  delete read_txn;

  ASSERT_OK(TxnCommit(txn));
  delete txn;

  ASSERT_TRUE(db->GetAllRecoveredPreparedTransactions().empty());

  std::tie(read_txn, iter) = NewIterator();
  ASSERT_OK(iter->status());
  iter->SeekToFirst();
  // Check that DB has after values.
  for (int i = 0; i < num_batches; i++) {
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key().ToString(), "k" + std::to_string(i));
    ASSERT_EQ(iter->value().ToString(), "value" + std::to_string(i));
    iter->Next();
  }

  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
  delete iter;
  delete read_txn;
}

TEST_P(GaussdbTxnTest, NonZeroSmallestSeqno) {
  GaussdbTxnDB* gaussdb = dynamic_cast<GaussdbTxnDB*>(db);

  ASSERT_OK(gaussdb->SetOptions({{"disable_auto_compactions", "true"}}));

  ASSERT_EQ(gaussdb->ComputeGlobalNonZeroSmallestSequenceNumber(),
            kMaxSequenceNumber);

  int num_batches = 10;
  for (int i = 0; i < num_batches; i++) {
    ASSERT_NO_FATAL_FAILURE(Put(WriteOptions(), "k" + std::to_string(i),
                                "before value" + std::to_string(i)));
  }

  ASSERT_EQ(gaussdb->ComputeGlobalNonZeroSmallestSequenceNumber(), 1);

  ASSERT_OK(gaussdb->Flush(FlushOptions()));

  ASSERT_EQ(gaussdb->ComputeGlobalNonZeroSmallestSequenceNumber(), 1);

  for (int i = 0; i < num_batches; i++) {
    ASSERT_NO_FATAL_FAILURE(Put(WriteOptions(), "k" + std::to_string(i),
                                "before value" + std::to_string(i)));
  }

  ASSERT_EQ(gaussdb->ComputeGlobalNonZeroSmallestSequenceNumber(), 1);
}

TEST_P(GaussdbTxnTest, TruncateCsnlog) {
  txn_db_options.get_oldest_xid_callback = nullptr;
  ASSERT_OK(ReOpen());

  // disable auto compaction
  ASSERT_OK(db->SetOptions({
      {"disable_auto_compactions", "true"},
  }));

  GaussdbTxnDB* gaussdb = dynamic_cast<GaussdbTxnDB*>(db);

  ASSERT_EQ(gaussdb->ComputeGlobalNonZeroSmallestSequenceNumber(),
            kMaxSequenceNumber);

  DBImpl* db_impl = gaussdb->db_impl_;
  VersionSet* versions = db_impl->GetVersionSet();

  size_t num_batches = 100;
  // because csnlog truncate will keep at least two csnlog segment files
  // make lsn big enough to generate three csnlog segment files after
  // checkpoint, and make lsn written to csnlog cross two different csnlog
  // segment files
  SequenceNumber start_seqno =
      (SequenceNumber)SLRU_PAGES_PER_SEGMENT * CSNLOG_PER_PAGE * 2 -
      num_batches / 2 - 1;
  versions->SetLastAllocatedSequence(start_seqno);
  versions->SetLastSequence(start_seqno);
  versions->SetLastPublishedSequence(start_seqno);

  ASSERT_EQ(gaussdb->ComputeGlobalNonZeroSmallestSequenceNumber(), start_seqno);

  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;

  WriteOptions woptions;

  Transaction* txn = db->BeginTransaction(woptions, txn_options);
  ASSERT_OK(txn->SetName("1"));

  for (int i = 0; i < num_batches; i++) {
    std::string kv = EncodeFixed32(i);
    ASSERT_OK(txn->Put(kv, kv));
  }

  ASSERT_EQ(gaussdb->ComputeGlobalNonZeroSmallestSequenceNumber(),
            start_seqno + 1);

  ASSERT_OK(txn->Prepare());

  ASSERT_OK(TxnCommit(txn));

  // prepare/commit will not allocate a seq
  ASSERT_EQ(GetNextSequenceNumber(),
            start_seqno + TxnUsedSequence(num_batches) + 1);

  // checkpoint will checkpoint csnlog, after checkpoint there should be 3
  // csnlog files
  uint64_t redo_log_number = RedoLogNumber();
  ASSERT_OK(
      gaussdb->Checkpoint(&redo_log_number, {gaussdb->DefaultColumnFamily()}));

  std::vector<std::string> csn_log_files_before;
  ASSERT_OK(gaussdb->GetSortedCsnLogFiles(csn_log_files_before));
  ASSERT_EQ(csn_log_files_before.size(), 3);

  auto read_check_func = [&]() {
    Transaction* r_txn = db->BeginTransaction(woptions, txn_options);
    ReadOptions readopts = GetReadOptions();
    for (uint32_t i = 0; i < num_batches; i++) {
      std::string value;
      std::string key = EncodeFixed32(i);
      ASSERT_OK(r_txn->Get(readopts, key, &value));
      ASSERT_EQ(DecodeFixed32(value), i);
    }

    uint32_t i = 0;
    auto iter = r_txn->GetIterator(readopts);
    for (iter->SeekToFirst(); iter->Valid(); iter->Next(), i++) {
      ASSERT_EQ(DecodeFixed32(iter->key().ToString()), i);
      ASSERT_EQ(DecodeFixed32(iter->value().ToString()), i);
    }
    ASSERT_EQ(i, num_batches);

    delete iter;
    delete r_txn;
  };

  ASSERT_NO_FATAL_FAILURE(read_check_func());

  // force a big enough oldestlsn as earilest snapshot, then compact can zero
  // out seq of written key
  gaussdb->TEST_SetOldestSequenceNumber(start_seqno +
                                        TxnUsedSequence(num_batches));

  // after compactrange, lsn of written key should be zero out
  CompactRangeOptions cro;
  cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(gaussdb->CompactRange(cro, nullptr, nullptr));

  ASSERT_EQ(gaussdb->ComputeGlobalNonZeroSmallestSequenceNumber(),
            start_seqno + TxnUsedSequence(num_batches));

  // checkpoint will truncate csnlog, after checkpoint the first csnlog files
  // should be deleted
  redo_log_number = RedoLogNumber();
  ASSERT_OK(
      gaussdb->Checkpoint(&redo_log_number, {gaussdb->DefaultColumnFamily()}));

  std::vector<std::string> csn_log_files_after;
  ASSERT_OK(gaussdb->GetSortedCsnLogFiles(csn_log_files_after));
  ASSERT_EQ(csn_log_files_after.size(), 2);
  ASSERT_EQ(csn_log_files_after.at(0), csn_log_files_before.at(1));
  ASSERT_EQ(csn_log_files_after.at(1), csn_log_files_before.at(2));

  // after truncate csnlog, still read correct value because ReadCallback will
  // see kv whose lsn < truncate lsn as visiable
  ASSERT_NO_FATAL_FAILURE(read_check_func());

  delete txn;
}

TEST_P(GaussdbTxnTest, CompactOlderVersions) {
  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;

  WriteOptions woptions;

  // disable auto compaction
  ASSERT_OK(db->SetOptions({
      {"disable_auto_compactions", "true"},
  }));

  size_t num_batches = 10;

  GaussdbTxnDB* gaussdb = dynamic_cast<GaussdbTxnDB*>(db);
  ASSERT_EQ(gaussdb->GetOldestSequenceNumber(), 0);

  ASSERT_EQ(GetNextSequenceNumber(), 1);

  // txn1 write and read
  Xid xid = 5;
  std::string value_v1("_v1");
  SequenceNumber seq_start1 = GetNextSequenceNumber();

  ASSERT_NO_FATAL_FAILURE(TxnWrite(txn_options, num_batches, xid, value_v1));

  CommitSequenceNumber csn1 = GetCurrentCsn();
  CommitSequenceNumber commit_csn1 = GetLastCommitCsn();
  ASSERT_NO_FATAL_FAILURE(ReadCheck(num_batches, csn1, true, value_v1));
  // each key only have one version
  std::vector<SequenceNumber> seq1 = GenerateSequences(seq_start1, num_batches);
  ASSERT_NO_FATAL_FAILURE(
      ReadVersionsCheck(num_batches, {commit_csn1}, {seq1}));

  ASSERT_EQ(GetNextSequenceNumber(), seq_start1 + TxnUsedSequence(num_batches));

  oldest_xid_getter.RefreshOldestXid(xid);
  ASSERT_EQ(gaussdb->GetOldestSequenceNumber(), 1);

  // first flush
  ASSERT_OK(gaussdb->Flush(FlushOptions()));

  ASSERT_NO_FATAL_FAILURE(SnapshotTooOldCheck(xid));

  // txn2 delete and read
  // make next xid can update xid_oldest_lsn_mapping
  xid += (1 << txn_db_options.xid_oldest_lsn_mapping_xid_step_size_bits);
  SequenceNumber seq_start2 = GetNextSequenceNumber();

  ASSERT_NO_FATAL_FAILURE(
      TxnWrite(txn_options, num_batches, xid, "", true, true));

  // can read txn1's write using csn1
  ASSERT_NO_FATAL_FAILURE(ReadCheck(num_batches, csn1, true, value_v1));

  CommitSequenceNumber csn2 = GetCurrentCsn();
  CommitSequenceNumber commit_csn2 = GetLastCommitCsn();
  ASSERT_NO_FATAL_FAILURE(ReadCheck(num_batches, csn2, false, ""));
  // each key have two versions
  std::vector<SequenceNumber> seq2 = GenerateSequences(seq_start2, num_batches);
  ASSERT_NO_FATAL_FAILURE(
      ReadVersionsCheck(num_batches, {commit_csn2, commit_csn1}, {seq2, seq1}));

  ASSERT_EQ(GetNextSequenceNumber(), seq_start2 + TxnUsedSequence(num_batches));

  oldest_xid_getter.RefreshOldestXid(xid);
  ASSERT_EQ(gaussdb->GetOldestSequenceNumber(), seq_start2);

  // second flush
  ASSERT_OK(gaussdb->Flush(FlushOptions()));

  ASSERT_NO_FATAL_FAILURE(SnapshotTooOldCheck(xid));

  // compact range, but can not compact txn1's write because txn1's write is the
  // max visiable version for oldestlsn
  CompactRangeOptions cro;
  cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(gaussdb->CompactRange(cro, nullptr, nullptr));

  // still can read txn1's write using csn1
  ASSERT_NO_FATAL_FAILURE(ReadCheck(num_batches, csn1, true, value_v1));
  ASSERT_NO_FATAL_FAILURE(ReadCheck(num_batches, csn2, false, ""));
  // each key still have two versions
  std::vector<SequenceNumber> seq1_zero(num_batches, 0);
  ASSERT_NO_FATAL_FAILURE(ReadVersionsCheck(
      num_batches, {commit_csn2, COMMITSEQNO_FROZEN}, {seq2, seq1_zero}));

  // txn3 write and read
  // make next xid can update xid_oldest_lsn_mapping
  xid += (1 << txn_db_options.xid_oldest_lsn_mapping_xid_step_size_bits);
  std::string value_v3("_v3");
  SequenceNumber seq_start3 = GetNextSequenceNumber();

  ASSERT_NO_FATAL_FAILURE(TxnWrite(txn_options, num_batches, xid, value_v3));

  // can read txn1's using csn1, can not read txn2's delete
  ASSERT_NO_FATAL_FAILURE(ReadCheck(num_batches, csn1, true, value_v1));
  ASSERT_NO_FATAL_FAILURE(ReadCheck(num_batches, csn2, false, ""));

  CommitSequenceNumber csn3 = GetCurrentCsn();
  CommitSequenceNumber commit_csn3 = GetLastCommitCsn();
  ASSERT_NO_FATAL_FAILURE(ReadCheck(num_batches, csn3, true, value_v3));
  // each key still have three versions
  std::vector<SequenceNumber> seq3 = GenerateSequences(seq_start3, num_batches);
  ASSERT_NO_FATAL_FAILURE(ReadVersionsCheck(
      num_batches, {commit_csn3, commit_csn2, COMMITSEQNO_FROZEN},
      {seq3, seq2, seq1_zero}));

  oldest_xid_getter.RefreshOldestXid(xid);
  ASSERT_EQ(gaussdb->GetOldestSequenceNumber(), seq_start3);

  // third flush
  ASSERT_OK(gaussdb->Flush(FlushOptions()));

  ASSERT_NO_FATAL_FAILURE(SnapshotTooOldCheck(xid));

  // compact range, this time will compact
  //    1. txn1's write because txn1's write is the 2nd max visiable version for
  //    oldestlsn
  //    2. txn2' delete be it's will be oldest delete
  ASSERT_OK(gaussdb->CompactRange(cro, nullptr, nullptr));

  // can not read txn1's write using csn1 because it's compacted
  // can not read txn2's delete
  ASSERT_NO_FATAL_FAILURE(ReadCheck(num_batches, csn2, false, ""));
  ASSERT_NO_FATAL_FAILURE(ReadCheck(num_batches, csn3, true, value_v3));
  // each key have one versions
  ASSERT_NO_FATAL_FAILURE(
      ReadVersionsCheck(num_batches, {commit_csn3}, {seq3}));

  // enable auto compaction
  ASSERT_OK(db->SetOptions({
      {"disable_auto_compactions", "false"},
  }));
}

TEST_P(GaussdbTxnTest, FlushOldVersions) {
  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;

  WriteOptions woptions;

  // disable auto compaction
  ASSERT_OK(db->SetOptions({
      {"disable_auto_compactions", "true"},
  }));

  size_t num_batches = 10;

  GaussdbTxnDB* gaussdb = dynamic_cast<GaussdbTxnDB*>(db);
  ASSERT_EQ(gaussdb->GetOldestSequenceNumber(), 0);

  ASSERT_EQ(GetNextSequenceNumber(), 1);

  struct TxnInfo {
    Xid xid;
    CommitSequenceNumber read_csn;
    CommitSequenceNumber commit_csn;
    SequenceNumber seq_start;
    std::string value_surfix;
  };
  std::vector<TxnInfo> txn_infos;
  std::vector<CommitSequenceNumber> csns;
  std::vector<std::vector<SequenceNumber>> seqs;
  // txn1 write and read
  Xid xid = 10;
  for (int i = 0; i < 3; i++) {
    TxnInfo txn_info;
    txn_info.xid = xid;
    txn_info.value_surfix = std::string("_v") + std::to_string(i);
    txn_info.seq_start = GetNextSequenceNumber();
    ASSERT_NO_FATAL_FAILURE(TxnWrite(txn_options, num_batches, txn_info.xid,
                                     txn_info.value_surfix));
    txn_info.commit_csn = GetLastCommitCsn();
    txn_info.read_csn = GetCurrentCsn();
    txn_infos.emplace_back(txn_info);
    for (const auto& it : txn_infos) {
      ASSERT_NO_FATAL_FAILURE(
          ReadCheck(num_batches, it.read_csn, true, it.value_surfix));
    }
    csns.emplace_back(txn_info.commit_csn);
    seqs.emplace_back(GenerateSequences(txn_info.seq_start, num_batches));
    ASSERT_NO_FATAL_FAILURE(ReadVersionsCheck(num_batches, csns, seqs));

    xid += (1 << txn_db_options.xid_oldest_lsn_mapping_xid_step_size_bits);
  }

  oldest_xid_getter.RefreshOldestXid(xid);
  ASSERT_EQ(gaussdb->GetOldestSequenceNumber(),
            1 + 2 * TxnUsedSequence(num_batches));

  // flush, will remove txn1's write because txn1's write is
  // the 2nd max visiable version for oldestlsn
  ASSERT_OK(gaussdb->Flush(FlushOptions()));

  ASSERT_NO_FATAL_FAILURE(SnapshotTooOldCheck(xid));

  // can not read txn1's write using csn1 because it's compacted
  // can read txn2's and txn3's write
  ASSERT_NO_FATAL_FAILURE(ReadCheck(num_batches, txn_infos.front().read_csn,
                                    false, txn_infos.front().value_surfix));

  txn_infos.erase(txn_infos.begin());
  for (auto it = txn_infos.begin(); it != txn_infos.end(); it++) {
    ASSERT_NO_FATAL_FAILURE(
        ReadCheck(num_batches, it->read_csn, true, it->value_surfix));
  }

  // each key have two versions
  csns.erase(csns.begin());
  seqs.erase(seqs.begin());
  ASSERT_NO_FATAL_FAILURE(ReadVersionsCheck(num_batches, csns, seqs));
}

TEST_P(GaussdbTxnTest, FlushAbortedVersions) {
  // disable auto compaction
  ASSERT_OK(db->SetOptions({
      {"disable_auto_compactions", "false"},
  }));

  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;

  WriteOptions woptions;

  size_t num_batches = 10;
  SequenceNumber seq_start = GetNextSequenceNumber();

  Transaction* txn = db->BeginTransaction(woptions, txn_options);
  ASSERT_OK(txn->SetName("1"));

  for (int i = 0; i < num_batches; i++) {
    std::string k = EncodeFixed32(i);
    ASSERT_OK(txn->Put(k, k));
  }
  ASSERT_OK(txn->Prepare());
  ASSERT_OK(txn->Rollback());
  delete txn;

  // each key only have one version
  std::vector<SequenceNumber> seqs = GenerateSequences(seq_start, num_batches);
  ASSERT_NO_FATAL_FAILURE(
      ReadVersionsCheck(num_batches, {COMMITSEQNO_ABORTED}, {seqs}));
}

TEST_P(GaussdbTxnTest, FlushOnlyAbortedVersionsThenReopen) {
  // disable auto compaction
  ASSERT_OK(db->SetOptions({
      {"disable_auto_compactions", "true"},
  }));

  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;

  WriteOptions woptions;

  size_t num_batches = 10;
  SequenceNumber seq_start = GetNextSequenceNumber();

  Xid xid = 1;
  ASSERT_NO_FATAL_FAILURE(TxnWrite(txn_options, num_batches, xid, "", false));

  // each key only have one version
  std::vector<SequenceNumber> seqs = GenerateSequences(seq_start, num_batches);
  ASSERT_NO_FATAL_FAILURE(
      ReadVersionsCheck(num_batches, {COMMITSEQNO_ABORTED}, {seqs}));

  ASSERT_EQ(GetNextSequenceNumber(), seq_start + TxnUsedSequence(num_batches));

  // after flush, aborted key will be deleted
  ASSERT_OK(db->Flush(FlushOptions()));

  ASSERT_NO_FATAL_FAILURE(ReadVersionsCheck(num_batches, {}, {}));

  options.allow_reuse_aborted_lsn_after_recovery = true;
  ASSERT_OK(ReOpenNoDelete());

  ASSERT_EQ(GetNextSequenceNumber(), seq_start);

  CommitSequenceNumber csn = GetCurrentCsn();
  ASSERT_NO_FATAL_FAILURE(TxnWrite(txn_options, num_batches, xid, "", true));

  // each key only have one version
  seqs = GenerateSequences(seq_start, num_batches);
  ASSERT_NO_FATAL_FAILURE(ReadVersionsCheck(num_batches, {csn}, {seqs}));

  ASSERT_EQ(GetNextSequenceNumber(), seq_start + TxnUsedSequence(num_batches));
}

TEST_P(GaussdbTxnTest, BugOldestLsnBiggerThanLastPublishedSeqWhenTwoWriteQueues) {
  if (options.two_write_queues == false) {
    ROCKSDB_GTEST_BYPASS(
        "Disable BugOldestLsnBiggerThanLastPublishedSeqWhenTwoWriteQueues Test "
        "two_write_queues = false ");
    return;
  }

  // disable auto compaction
  ASSERT_OK(db->SetOptions({
      {"disable_auto_compactions", "true"},
  }));

  DBImpl *dbimpl = static_cast_with_check<DBImpl>(db->GetRootDB());
  VersionSet *versions = dbimpl->GetVersionSet();
  GaussdbTxnDB* gaussdb = dynamic_cast<GaussdbTxnDB*>(db);
  ASSERT_EQ(gaussdb->GetOldestSequenceNumber(), 0);

  ASSERT_EQ(GetNextSequenceNumber(), 1);

  // txn1 write
  size_t num_batches = 10;

  Xid xid = 5;
  SequenceNumber seq_start = GetNextSequenceNumber();
  ASSERT_EQ(seq_start, 1);

  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;
  Transaction* txn = db->BeginTransaction(WriteOptions(), txn_options);
  ASSERT_OK(txn->SetName(std::to_string(xid)));

  ASSERT_NO_FATAL_FAILURE(TxnWrite(txn, 0, num_batches, ""));

  ASSERT_OK(txn->FlushWriteBufferToDB());

  ASSERT_EQ(versions->LastSequence(), num_batches);
  ASSERT_EQ(versions->LastAllocatedSequence(), num_batches);
  ASSERT_EQ(versions->LastPublishedSequence(), 0);

  ASSERT_EQ(GetNextSequenceNumber(), seq_start + TxnUsedSequence(num_batches));

  // mock oldest xid < txn1' xid
  Xid oldest_xid = 1;
  oldest_xid_getter.RefreshOldestXid(oldest_xid);
  SequenceNumber oldest_lsn = gaussdb->GetOldestSequenceNumber();
  ASSERT_EQ(oldest_lsn, seq_start);

  // BUG: last_published_sequence(0) < oldest_lsn(1) < last_sequence(10) =
  // last_allocated_sequence(10)
  // -> will get a null snapshot for get snapshot
  ASSERT_EQ(dbimpl->GetSeqSnapshot(oldest_lsn), nullptr);

  // flush will core because get a nullptr job snapshot
  ASSERT_OK(gaussdb->Flush(FlushOptions()));

  delete txn;
}

TEST_P(GaussdbTxnTest, BugConcurrentDBWriteAndTxnWrite) {
  if (options.two_write_queues == false) {
    ROCKSDB_GTEST_BYPASS(
        "Disable BugConcurrentDBWriteAndTxnWriteTest two_write_queues = false ");
    return;
  }

  //    thread1                   txn2 
  //    db main queue write       
  //    syncpoint1                
  //                              syncpoint2
  //                              txn write main queue
  //                              syncpoint3
  //    db two queue write
  //    join
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->LoadDependency(
      {{"Before::GaussdbTxnDB::WriteInternal::2ndwrite1",
        "Before::Txn::Write"},
       {"After::Txn::Write",
        "Before::GaussdbTxnDB::WriteInternal::2ndwrite2"}});
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->EnableProcessing();

  GaussdbTxnDB *gaussdb = static_cast_with_check<GaussdbTxnDB>(db);

  ASSERT_EQ(GetNextSequenceNumber(), 1);

  auto db_write_func = [&] () {
    rocksdb::WriteBatch writeBatch;
    ASSERT_OK(writeBatch.Put("1", "1"));
    rocksdb::TransactionDBWriteOptimizations optimizations;
    optimizations.skip_concurrency_control = true;
    optimizations.skip_duplicate_key_check = true;
    ASSERT_OK(db->Write(WriteOptions(), optimizations, &writeBatch));
  };

  std::thread db_write(db_write_func);

  TEST_SYNC_POINT("Before::Txn::Write");

  ASSERT_EQ(GetNextSequenceNumber(), 2);

  // txn1 write
  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;
  Transaction* txn = db->BeginTransaction(WriteOptions(), txn_options);
  GaussdbTxn *gaussdb_txn = static_cast_with_check<GaussdbTxn>(txn);
  Xid xid = 1;
  ASSERT_OK(txn->SetName(std::to_string(xid)));
  ASSERT_OK(txn->Put("2", "2"));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  auto unprep_seqs = gaussdb_txn->TEST_GetUnpreparedSequenceNumbers();
  ASSERT_EQ(unprep_seqs.size(), 1);
  ASSERT_NE(unprep_seqs.find(2), unprep_seqs.end());

  CommitSequenceNumber csn;
  ASSERT_OK(gaussdb->GetCommitSeqeunceNumber(2, csn));
  ASSERT_EQ(csn, PackXidInProgress(xid));

  TEST_SYNC_POINT("After::Txn::Write");

  db_write.join();

  ASSERT_EQ(GetNextSequenceNumber(), 3);

  ASSERT_OK(gaussdb->GetCommitSeqeunceNumber(2, csn));
  ASSERT_EQ(csn, PackXidInProgress(xid));

  ASSERT_OK(txn->Prepare());

  ASSERT_EQ(GetNextSequenceNumber(), 3);

  // after prepare
  ASSERT_OK(gaussdb->GetCommitSeqeunceNumber(2, csn));
  ASSERT_EQ(csn, PackXidAndCommitInProgress(xid));

  // after commit
  ASSERT_OK(TxnCommit(txn));
  ASSERT_OK(gaussdb->GetCommitSeqeunceNumber(2, csn));
  ASSERT_EQ(csn, GetLastCommitCsn());

  delete txn;
}

TEST_P(GaussdbTxnTest, FlushCommittedAndAbortedVersionsThenReopen) {
  // disable auto compaction
  ASSERT_OK(db->SetOptions({
      {"disable_auto_compactions", "true"},
  }));

  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;

  WriteOptions woptions;

  size_t num_batches = 10;

  Xid xid = 1;
  SequenceNumber seq_start1 = GetNextSequenceNumber();
  CommitSequenceNumber csn = GetCurrentCsn();
  // committed version
  ASSERT_NO_FATAL_FAILURE(TxnWrite(txn_options, num_batches, xid, ""));
  // each key only have one version
  std::vector<SequenceNumber> seqs_committed =
      GenerateSequences(seq_start1, num_batches);
  ASSERT_NO_FATAL_FAILURE(
      ReadVersionsCheck(num_batches, {csn}, {seqs_committed}));

  ASSERT_EQ(GetNextSequenceNumber(), seq_start1 + TxnUsedSequence(num_batches));

  xid = 2;
  SequenceNumber seq_start2 = GetNextSequenceNumber();
  // aborted version
  ASSERT_NO_FATAL_FAILURE(TxnWrite(txn_options, num_batches, xid, "", false));
  // each key have two versions
  std::vector<SequenceNumber> seqs_aborted =
      GenerateSequences(seq_start2, num_batches);
  ASSERT_NO_FATAL_FAILURE(ReadVersionsCheck(
      num_batches, {COMMITSEQNO_ABORTED, csn}, {seqs_aborted, seqs_committed}));

  ASSERT_EQ(GetNextSequenceNumber(), seq_start2 + TxnUsedSequence(num_batches));

  // after flush, aborted key will be deleted
  ASSERT_OK(db->Flush(FlushOptions()));

  ASSERT_NO_FATAL_FAILURE(
      ReadVersionsCheck(num_batches, {csn}, {seqs_committed}));

  ASSERT_OK(ReOpenNoDelete());

  // when two_write_queues is false, prepare/commit only batch will allocate
  // sequence, but if it's the last write to db before flush then close, after
  // recovery, sequence allocated by this two batchs will not be recovered
  // because max sequence in sst is smaller than this two sequence.
  ASSERT_EQ(GetNextSequenceNumber(), seq_start2 - TxnUsedSequence(0));

  ASSERT_NO_FATAL_FAILURE(
      ReadVersionsCheck(num_batches, {csn}, {seqs_committed}));
}

TEST_P(GaussdbTxnTest, FlushThenAbort) {
  // disable auto compaction
  ASSERT_OK(db->SetOptions({
      {"disable_auto_compactions", "true"},
  }));

  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;

  WriteOptions woptions;

  size_t num_batches = 10;
  SequenceNumber seq_start = GetNextSequenceNumber();

  Transaction* txn = db->BeginTransaction(woptions, txn_options);
  ASSERT_OK(txn->SetName("1"));

  for (int i = 0; i < num_batches; i++) {
    std::string k = EncodeFixed32(i);
    ASSERT_OK(txn->Put(k, k));
  }
  ASSERT_OK(txn->Prepare());

  // flush before rollback, version will be keeped
  ASSERT_OK(db->Flush(FlushOptions()));

  ASSERT_OK(txn->Rollback());
  delete txn;

  // each key only have one version
  std::vector<SequenceNumber> seqs = GenerateSequences(seq_start, num_batches);
  ASSERT_NO_FATAL_FAILURE(
      ReadVersionsCheck(num_batches, {COMMITSEQNO_ABORTED}, {seqs}));

  // force another compaction to remove aborted versions
  CompactRangeOptions cro;
  cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db->CompactRange(cro, nullptr, nullptr));

  // each key has no versions
  ASSERT_NO_FATAL_FAILURE(ReadVersionsCheck(num_batches, {}, {}));

  ASSERT_OK(ReOpenNoDelete());

  ASSERT_EQ(GetNextSequenceNumber(), seq_start + num_batches);
}

TEST_P(GaussdbTxnTest, CompactAbortedVersions) {
  // disable auto compaction
  ASSERT_OK(db->SetOptions({
      {"disable_auto_compactions", "true"},
  }));

  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;

  WriteOptions woptions;

  size_t num_batches = 10;
  SequenceNumber seq_start = GetNextSequenceNumber();

  Transaction* txn = db->BeginTransaction(woptions, txn_options);
  ASSERT_OK(txn->SetName("1"));

  for (int i = 0; i < num_batches; i++) {
    std::string k = EncodeFixed32(i);
    ASSERT_OK(txn->Put(k, k));
  }
  ASSERT_OK(txn->Prepare());

  // after flush, key exists because key is not committed
  ASSERT_OK(db->Flush(FlushOptions()));

  ASSERT_OK(txn->Rollback());
  delete txn;

  // each key only have one version
  std::vector<SequenceNumber> seqs = GenerateSequences(seq_start, num_batches);
  ASSERT_NO_FATAL_FAILURE(
      ReadVersionsCheck(num_batches, {COMMITSEQNO_ABORTED}, {seqs}));

  // after compact, aborted key will be deleted
  // l0 -> l1, trivially move because only have one file
  ASSERT_OK(db->CompactRange(CompactRangeOptions(), nullptr, nullptr));

  // force another compaction to remove aborted versions
  CompactRangeOptions cro;
  cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db->CompactRange(cro, nullptr, nullptr));

  ASSERT_NO_FATAL_FAILURE(ReadVersionsCheck(num_batches, {}, {}));
}

TEST_P(GaussdbTxnTest, ErrorSnaspshotNotSet) {
  Transaction* txn = db->BeginTransaction(WriteOptions(), TransactionOptions());

  std::string key;
  std::string value;

  ReadOptions read_options;
  ASSERT_TRUE(txn->Get(read_options, key, &value).IsTxnSnapshotNotSet());

  Iterator* iter = txn->GetIterator(read_options);
  ASSERT_FALSE(iter->Valid());
  ASSERT_TRUE(iter->status().IsTxnSnapshotNotSet());
  delete iter;

  read_options.snapshot_csn = GetCurrentCsn();
  ASSERT_TRUE(txn->Get(read_options, key, &value).IsTxnSnapshotNotSet());

  iter = txn->GetIterator(read_options);
  ASSERT_FALSE(iter->Valid());
  ASSERT_TRUE(iter->status().IsTxnSnapshotNotSet());
  delete iter;

  read_options.xmin = 1;
  ASSERT_TRUE(txn->Get(read_options, key, &value).IsNotFound());

  iter = txn->GetIterator(read_options);
  iter->SeekToFirst();
  ASSERT_FALSE(iter->Valid());
  ASSERT_TRUE(iter->status().ok());
  delete iter;
  delete txn;
}

TEST_P(GaussdbTxnTest, TransactionDestructorRace) {
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->LoadDependency(
      {{"~PessimisticTransaction::BeforeUnregister:1",
        "TransactionDestructorRace::GetAllPreparedTransactions"},
       {"TransactionDestructorRace::GetAllPreparedTransactions",
        "~PessimisticTransaction::BeforeUnregister:2"}});
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->EnableProcessing();

  std::thread txn_th([&]() {
    TransactionOptions txn_options;
    txn_options.write_batch_flush_threshold = 1;
    Transaction* txn = db->BeginTransaction(WriteOptions(), txn_options);
    ASSERT_OK(txn->SetName("1"));
    ASSERT_OK(txn->Put("1", "1"));
    ASSERT_OK(txn->Prepare());
    delete txn;
  });

  TEST_SYNC_POINT("TransactionDestructorRace::GetAllPreparedTransactions");
  db->GetAllRecoveredPreparedTransactions();

  txn_th.join();
}

TEST_P(GaussdbTxnTest, CloseDBWithUnfinishedTxn) {
  WriteOptions woptions;
  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;
  Transaction* txn1 = db->BeginTransaction(woptions, txn_options);
  ASSERT_OK(txn1->SetName("1"));
  ASSERT_OK(txn1->Put("1", "1"));
  ASSERT_OK(txn1->Put("2", "2"));

  ASSERT_OK(db->Close());
  delete db;
  db = nullptr;
}

class GaussdbXlogApplyerTest : public GaussdbTxnTestBase,
                               virtual public ::testing::WithParamInterface<
                                   std::tuple<uint64_t, bool, bool>> {
 public:
  GaussdbXlogApplyerTest()
      : GaussdbTxnTestBase(false, false, GAUSSDB),
        max_manifest_file_size(std::get<0>(GetParam())),
        init_manifest_writer_when_new_db(std::get<1>(GetParam())),
        data_in_sst(std::get<2>(GetParam())) {}

  virtual void SetUp() {
    // make manifest switch every time when manifest write
    options.max_manifest_file_size = max_manifest_file_size;
    options.init_manifest_writer_when_new_db = init_manifest_writer_when_new_db;

    ASSERT_NO_FATAL_FAILURE(PrepareXLogEnabledDB());

    ASSERT_OK(ReOpen());
  }

  void FileHasSameContent(const std::string& file1, const std::string& file2) {
    ASSERT_OK(env->FileExists(file1));
    ASSERT_OK(env->FileExists(file2));
    uint64_t size1, size2;
    ASSERT_OK(env->GetFileSize(file1, &size1));
    ASSERT_OK(env->GetFileSize(file2, &size2));
    ASSERT_EQ(size1, size2);

    std::string buf1, buf2;
    ASSERT_OK(ReadFileToString(env, file1, &buf1));
    ASSERT_OK(ReadFileToString(env, file2, &buf2));
    ASSERT_EQ(buf1, buf2);
  }

  void CheckMasterSlave(GaussdbTxnDB* gaussdb, XlogApplyer* slave,
                        const std::vector<SequenceNumber>& used_seqs) {
    DBImpl* db_impl = static_cast_with_check<DBImpl>(gaussdb->GetRootDB());
    XlogApplyerImpl* xlog_applyer_impl =
        static_cast_with_check<XlogApplyerImpl>(slave);
    std::string slave_dir = xlog_applyer_impl->GetDbName();

    // manifest is same
    uint64_t master_manifest_fileno = db_impl->TEST_Current_Manifest_FileNo();
    uint64_t slave_manifest_fileno = xlog_applyer_impl->ManifestFileNumber();
    ASSERT_EQ(master_manifest_fileno, slave_manifest_fileno);
    ASSERT_NO_FATAL_FAILURE(FileHasSameContent(
        DescriptorFileName(dbname, master_manifest_fileno),
        DescriptorFileName(slave_dir, slave_manifest_fileno)));

    CommitSequenceNumber master_csn, slave_csn;
    for (auto seq : used_seqs) {
      ASSERT_OK(gaussdb->GetCommitSeqeunceNumber(seq, master_csn));
      ASSERT_OK(xlog_applyer_impl->GetCommitSeqeunceNumber(seq, slave_csn));
      ASSERT_EQ(master_csn, slave_csn);
    }
  }

  size_t max_manifest_file_size;
  bool init_manifest_writer_when_new_db;
  bool data_in_sst;
};

INSTANTIATE_TEST_CASE_P(
    GaussdbXlogApplyerTest, GaussdbXlogApplyerTest,
    ::testing::Combine(
        ::testing::Values(1024 * 1024 * 1024, 1), ::testing::Bool(),
        ::testing::Bool()));

TEST_P(GaussdbXlogApplyerTest, XlogApplyer) {
  size_t num_batches = 10;

  // xlog apply recover manifest file and csnlog to mock slave behaviour
  std::string slave_dir = dbname + "-slave";
  options.env = Env::Default();
  XlogApplyer* xlog_applyer = nullptr;
  ASSERT_OK(XlogApplyer::Open(options, slave_dir, &xlog_applyer));

  // save an export of those ordinary SST files to mock shared sst
  ASSERT_NO_FATAL_FAILURE(DBWriteToXLog(num_batches, slave_dir, data_in_sst));

  for (auto& log : xlog.log_datas) {
    ASSERT_OK(xlog_applyer->ApplyXlog(log.xlog_db_id, log.log_type,
                                      log.log_data.data(), log.log_data.size(),
                                      log.log_number));
  }

  ASSERT_OK(xlog_applyer->Close());
  delete xlog_applyer;

  // all data and meta applyed, no need to recover wal
  if (data_in_sst) {
    ClearRecoveryStream();
  }

  // make recover from streams pass
  recovery_stream->push(StreamMsg(kMsgTypeTerminate));

  options.avoid_manifest_update_during_recovery = true;
  options.disable_auto_compactions = true;
  // pull up rocksdb from slave dir
  dbname = slave_dir;
  DisallowXlogWrite();
  ASSERT_OK(ReOpenNoDelete());
  ASSERT_NO_FATAL_FAILURE(ReadCheck(num_batches, GetCurrentCsn(), true, ""));
}

TEST_P(GaussdbXlogApplyerTest, XlogApplyerNormalRecover) {
  size_t num_batches = 10;

  // xlog apply recover manifest file and csnlog to mock slave behaviour
  std::string slave_dir = dbname + "-slave";
  options.env = Env::Default();
  XlogApplyer* xlog_applyer = nullptr;
  ASSERT_OK(XlogApplyer::Open(options, slave_dir, &xlog_applyer));

  // save an export of those ordinary SST files to mock shared sst
  ASSERT_NO_FATAL_FAILURE(DBWriteToXLog(num_batches, slave_dir, true));

  for (auto& log : xlog.log_datas) {
    ASSERT_OK(xlog_applyer->ApplyXlog(log.xlog_db_id, log.log_type,
                                      log.log_data.data(), log.log_data.size(),
                                      log.log_number));
  }

  ASSERT_OK(xlog_applyer->Close());
  delete xlog_applyer;
  xlog_applyer = nullptr;

  // reopen xlog applyer, test recovery
  ASSERT_OK(XlogApplyer::Open(options, slave_dir, &xlog_applyer));

  // reapply same xlog, no effects
  for (auto& log : xlog.log_datas) {
    ASSERT_OK(xlog_applyer->ApplyXlog(log.xlog_db_id, log.log_type,
                                      log.log_data.data(), log.log_data.size(),
                                      log.log_number));
  }

  ASSERT_OK(xlog_applyer->Close());
  delete xlog_applyer;
  xlog_applyer = nullptr;

  if (data_in_sst) {
    ClearRecoveryStream();
  }

  // make recover from streams pass
  recovery_stream->push(StreamMsg(kMsgTypeTerminate));

  options.avoid_manifest_update_during_recovery = true;
  options.disable_auto_compactions = true;
  // pull up rocksdb from slave dir
  dbname = slave_dir;
  DisallowXlogWrite();
  ASSERT_OK(ReOpenNoDelete());
  ASSERT_NO_FATAL_FAILURE(ReadCheck(num_batches, GetCurrentCsn(), true, ""));
}

TEST_P(GaussdbXlogApplyerTest, XlogApplyerAbnormalRecover) {
  size_t num_batches = 10;

  // xlog apply recover manifest file and csnlog to mock slave behaviour
  std::string slave_dir = dbname + "-slave";
  options.env = Env::Default();
  XlogApplyer* xlog_applyer = nullptr;
  ASSERT_OK(XlogApplyer::Open(options, slave_dir, &xlog_applyer));
  delete xlog_applyer;

  // save an export of those ordinary SST files to mock shared sst
  ASSERT_NO_FATAL_FAILURE(DBWriteToXLog(num_batches, slave_dir, data_in_sst));

  for (uint64_t i = 0; i < xlog.log_datas.size(); i++) {
    ASSERT_OK(XlogApplyer::Open(options, slave_dir, &xlog_applyer));
    // recover from start
    for(uint64_t j = 0; j <= i; j++) {
      auto &log = xlog.log_datas[j];
      ASSERT_OK(xlog_applyer->ApplyXlog(log.xlog_db_id, log.log_type,
                                        log.log_data.data(), log.log_data.size(),
                                        log.log_number));
    }
    ASSERT_OK(xlog_applyer->Close());
    delete xlog_applyer;
    xlog_applyer = nullptr;
  }

  if (data_in_sst) {
    ClearRecoveryStream();
  }

  // make recover from streams pass
  recovery_stream->push(StreamMsg(kMsgTypeTerminate));

  options.avoid_manifest_update_during_recovery = true;
  options.disable_auto_compactions = true;
  // pull up rocksdb from slave dir
  dbname = slave_dir;
  DisallowXlogWrite();
  ASSERT_OK(ReOpenNoDelete());
  ASSERT_NO_FATAL_FAILURE(ReadCheck(num_batches, GetCurrentCsn(), true, ""));
}

TEST_P(GaussdbXlogApplyerTest, TruncateCsnLog) {
  xlog.log_datas.clear();
  recovery_stream->push(StreamMsg(kMsgTypeTerminate));
  txn_db_options.get_oldest_xid_callback = nullptr;
  ASSERT_OK(ReOpen());

  // disable auto compaction
  ASSERT_OK(db->SetOptions({
      {"disable_auto_compactions", "true"},
  }));

  GaussdbTxnDB* gaussdb = dynamic_cast<GaussdbTxnDB*>(db);
  ASSERT_EQ(gaussdb->ComputeGlobalNonZeroSmallestSequenceNumber(),
            kMaxSequenceNumber);
  VersionSet* versions =
      static_cast_with_check<DBImpl>(gaussdb->GetRootDB())->GetVersionSet();

  size_t num_batches = 10;

  SequenceNumber start_seqno1 = GetNextSequenceNumber();

  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;
  ASSERT_NO_FATAL_FAILURE(TxnWrite(txn_options, num_batches, 1, ""));
  std::vector<SequenceNumber> seqs =
      GenerateSequences(start_seqno1, num_batches);

  // because csnlog truncate will keep at least two csnlog segment files
  // make lsn big enough to generate three csnlog segment files after
  // checkpoint, and make lsn written to csnlog cross two different csnlog
  // segment files
  SequenceNumber start_seqno2 =
      (SequenceNumber)SLRU_PAGES_PER_SEGMENT * CSNLOG_PER_PAGE * 2 -
      num_batches / 2;
  versions->SetLastAllocatedSequence(start_seqno2 - 1);
  versions->SetLastSequence(start_seqno2 - 1);
  versions->SetLastPublishedSequence(start_seqno2 - 1);

  ASSERT_EQ(gaussdb->ComputeGlobalNonZeroSmallestSequenceNumber(),
            start_seqno1);

  // start xlog applyer to mock slave
  std::string slave_db = dbname + "-slave";
  XlogApplyer* xlog_applyer;
  ASSERT_OK(XlogApplyer::Open(options, slave_db, &xlog_applyer));
  XlogApplyerImpl* xlog_applyer_impl =
      static_cast_with_check<XlogApplyerImpl>(xlog_applyer);

  auto SlaveCatchUp = [&](std::vector<XlogData>& log_data) {
    for (auto& log : xlog.log_datas) {
      ASSERT_OK(xlog_applyer->ApplyXlog(log.xlog_db_id, log.log_type,
                                        log.log_data.data(),
                                        log.log_data.size(), log.log_number));
    }
    ASSERT_OK(xlog_applyer->Checkpoint(&log_data.back().log_number));
  };

  ASSERT_NO_FATAL_FAILURE(TxnWrite(txn_options, num_batches, 1, ""));
  auto seqs2 = GenerateSequences(start_seqno2, num_batches);
  seqs.insert(seqs.end(), seqs2.begin(), seqs2.end());

  uint64_t redo_log_number = RedoLogNumber();
  ASSERT_OK(
      gaussdb->Checkpoint(&redo_log_number, {gaussdb->DefaultColumnFamily()}));

  SlaveCatchUp(xlog.log_datas);
  uint32_t already_catchup = xlog.log_datas.size();

  ASSERT_NO_FATAL_FAILURE(CheckMasterSlave(gaussdb, xlog_applyer, seqs));

  // checkpoint will checkpoint csnlog, after checkpoint there should be 3
  // csnlog files
  std::vector<std::string> csn_log_files_before;
  ASSERT_OK(xlog_applyer_impl->GetSortedCsnLogFiles(csn_log_files_before));
  ASSERT_EQ(csn_log_files_before.size(), 3);

  ASSERT_NO_FATAL_FAILURE(ReadCheck(num_batches, GetCurrentCsn(), true, ""));

  // force a big enough oldestlsn as earilest snapshot, then compact can zero
  // out seq of written key
  gaussdb->TEST_SetOldestSequenceNumber(start_seqno2 + num_batches / 2 + 1);

  // after compactrange, lsn of written key should be zero out
  CompactRangeOptions cro;
  cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(gaussdb->CompactRange(cro, nullptr, nullptr));
  ASSERT_EQ(gaussdb->ComputeGlobalNonZeroSmallestSequenceNumber(),
            start_seqno2 + num_batches / 2 + 1);

  redo_log_number = RedoLogNumber();
  ASSERT_OK(
      gaussdb->Checkpoint(&redo_log_number, {gaussdb->DefaultColumnFamily()}));

  // after truncate csnlog, still read correct value because ReadCallback will
  // see kv whose lsn < truncate lsn as visiable
  ASSERT_NO_FATAL_FAILURE(ReadCheck(num_batches, GetCurrentCsn(), true, ""));

  std::vector<XlogData> log_datas(xlog.log_datas.begin() + already_catchup,
                                  xlog.log_datas.end());
  SlaveCatchUp(xlog.log_datas);

  ASSERT_NO_FATAL_FAILURE(CheckMasterSlave(gaussdb, xlog_applyer, seqs));

  // checkpoint will truncate csnlog, after checkpoint the first csnlog files
  // should be deleted
  std::vector<std::string> csn_log_files_after;
  ASSERT_OK(xlog_applyer_impl->GetSortedCsnLogFiles(csn_log_files_after));
  ASSERT_EQ(csn_log_files_after.size(), 2);
  ASSERT_EQ(csn_log_files_after.at(0), csn_log_files_before.at(1));
  ASSERT_EQ(csn_log_files_after.at(1), csn_log_files_before.at(2));

  // save an export of those ordinary SST files to mock shared sst
  DBWriteToXLog(0, slave_db);

  ASSERT_OK(xlog_applyer->Close());
  delete xlog_applyer;
  xlog_applyer = nullptr;

  // all data and meta applyed, no need to recover wal
  ClearRecoveryStream();

  // make recover from streams pass
  recovery_stream->push(StreamMsg(kMsgTypeTerminate));

  options.avoid_manifest_update_during_recovery = true;
  options.disable_auto_compactions = true;
  // pull up rocksdb from slave dir
  dbname = slave_db;
  DisallowXlogWrite();
  ASSERT_OK(ReOpenNoDelete());
  ASSERT_NO_FATAL_FAILURE(ReadCheck(num_batches, GetCurrentCsn(), true, ""));
}

TEST_P(GaussdbXlogApplyerTest, SetCurrentFailedAfterNewManifestToXlogSucceed) {
  (void)(::testing::GTEST_FLAG(death_test_style) = "threadsafe");

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->SetCallBack(
      "SetCurrentFile:AfterRename", [&](void* arg) {
        Status* s = reinterpret_cast<Status*>(arg);
        assert(s);
        *s = Status::IOError("Injected IO error.");
      });
  SyncPoint::GetInstance()->EnableProcessing();

  ASSERT_NO_FATAL_FAILURE(PrepareXLogEnabledDB());

  ASSERT_EXIT(ReOpen(), ::testing::KilledBySignal(SIGABRT), "");

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearCallBack("SetCurrentFile:AfterRename");
}

TEST_P(GaussdbXlogApplyerTest,
       SyncManifestFailedAfterVersionEditToXlogSucceed) {
  (void)(::testing::GTEST_FLAG(death_test_style) = "threadsafe");

  size_t num_batches = 1;
  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;

  ASSERT_NO_FATAL_FAILURE(TxnWrite(txn_options, num_batches, 1, ""));

  ASSERT_OK(db->Flush(FlushOptions()));

  ASSERT_NO_FATAL_FAILURE(TxnWrite(txn_options, num_batches, 2, ""));

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::ProcessManifestWrites:AfterSyncManifest", [&](void* arg) {
        Status* s = reinterpret_cast<Status*>(arg);
        assert(s);
        *s = Status::IOError("Injected IO error.");
      });
  SyncPoint::GetInstance()->EnableProcessing();
  
  if (max_manifest_file_size != 1) {
    ASSERT_EXIT(db->Flush(FlushOptions()), ::testing::KilledBySignal(SIGABRT),"");
  }

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearCallBack(
      "VersionSet::ProcessManifestWrites:AfterSyncManifest");
}

TEST_P(GaussdbTxnTest, OptimizeBottommostCompactionLoop) {
  class CompactionTimesCheck : public EventListener {
   public:
    void OnCompactionBegin(DB* /*db*/, const CompactionJobInfo& ci) override {
      InstrumentedMutexLock l(&mutex_);
      ASSERT_EQ(running_compactions_.find(ci.job_id),
                running_compactions_.end());
      running_compactions_.emplace(ci.job_id, std::unordered_set<int>());

      total_compaction_cnt_++;

      std::cout << "job_id:" << ci.job_id << ",reason:"
                << static_cast<std::underlying_type_t<CompactionReason>>(
                       ci.compaction_reason)
                << std::endl;
      for (auto& f : ci.input_files) std::cout << f << std::endl;
    }

    void OnCompactionCompleted(DB* /*db*/,
                               const CompactionJobInfo& ci) override {
      InstrumentedMutexLock l(&mutex_);
      auto it = running_compactions_.find(ci.job_id);
      ASSERT_NE(it, running_compactions_.end());
      ASSERT_EQ(it->second.size(), 0);
      running_compactions_.erase(it);

      for (auto& f : ci.output_files) std::cout << f << std::endl;
    }

    size_t GetTotalCompactionCnt() const { return total_compaction_cnt_; }

   private:
    InstrumentedMutex mutex_;
    std::unordered_map<int, std::unordered_set<int>> running_compactions_;
    size_t total_compaction_cnt_ = 0;
  };

  auto* listener = new CompactionTimesCheck();
  options.listeners.emplace_back(listener);
  options.level0_file_num_compaction_trigger = 10;

  ReOpenNoDelete();

  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;

  size_t num_batches = 10;

  GaussdbTxnDB* gaussdb = dynamic_cast<GaussdbTxnDB*>(db);
  DBImpl* db_impl = static_cast_with_check<DBImpl>(gaussdb->GetRootDB());
  ColumnFamilyData* cfd =
      static_cast<ColumnFamilyHandleImpl*>(gaussdb->DefaultColumnFamily())
          ->cfd();

  ASSERT_EQ(gaussdb->GetOldestSequenceNumber(), 0);

  ASSERT_EQ(GetNextSequenceNumber(), 1);

  // txn1 write and read
  Xid xid = 5;
  std::string value_v1("_v1");
  SequenceNumber seq_start1 = GetNextSequenceNumber();

  ASSERT_NO_FATAL_FAILURE(TxnWrite(txn_options, num_batches, xid, value_v1));

  CommitSequenceNumber csn1 = GetCurrentCsn();
  CommitSequenceNumber commit_csn1 = GetLastCommitCsn();
  ASSERT_NO_FATAL_FAILURE(ReadCheck(num_batches, csn1, true, value_v1));
  // each key only have one version
  std::vector<SequenceNumber> seq1 = GenerateSequences(seq_start1, num_batches);
  ASSERT_NO_FATAL_FAILURE(
      ReadVersionsCheck(num_batches, {commit_csn1}, {seq1}));

  ASSERT_EQ(GetNextSequenceNumber(), seq_start1 + TxnUsedSequence(num_batches));

  oldest_xid_getter.RefreshOldestXid(xid);
  ASSERT_EQ(gaussdb->GetOldestSequenceNumber(), 1);

  ASSERT_OK(gaussdb->Flush(FlushOptions()));

  ASSERT_OK(db_impl->TEST_WaitForCompact(true));

  ASSERT_FALSE(cfd->NeedsCompaction());

  ASSERT_EQ(listener->GetTotalCompactionCnt(), 0);

  // txn2 write and read
  // make next xid can update xid_oldest_lsn_mapping
  xid += (1 << txn_db_options.xid_oldest_lsn_mapping_xid_step_size_bits);
  std::string value_v2("_v2");
  SequenceNumber seq_start2 = GetNextSequenceNumber();

  ASSERT_NO_FATAL_FAILURE(TxnWrite(txn_options, num_batches, xid, value_v2));

  // can read txn1's write using csn1
  ASSERT_NO_FATAL_FAILURE(ReadCheck(num_batches, csn1, true, value_v1));

  CommitSequenceNumber csn2 = GetCurrentCsn();
  CommitSequenceNumber commit_csn2 = GetLastCommitCsn();
  ASSERT_NO_FATAL_FAILURE(ReadCheck(num_batches, csn2, true, value_v2));
  // each key have two versions
  std::vector<SequenceNumber> seq2 = GenerateSequences(seq_start2, num_batches);
  ASSERT_NO_FATAL_FAILURE(
      ReadVersionsCheck(num_batches, {commit_csn2, commit_csn1}, {seq2, seq1}));

  ASSERT_EQ(GetNextSequenceNumber(), seq_start2 + TxnUsedSequence(num_batches));

  oldest_xid_getter.RefreshOldestXid(xid);
  ASSERT_EQ(gaussdb->GetOldestSequenceNumber(), seq_start2);

  ASSERT_OK(gaussdb->Flush(FlushOptions()));

  ASSERT_OK(db_impl->TEST_WaitForCompact(true));

  ASSERT_FALSE(cfd->NeedsCompaction());

  ASSERT_EQ(listener->GetTotalCompactionCnt(), 1);
}

TEST_P(GaussdbTxnTest, ThreadCleanupFunc) {
  std::atomic<uint64_t> call_times = 0;
  auto cleanupFunc = [&]() { call_times.fetch_add(1); };

  SetThreadCleanupFunc(cleanupFunc);

  ASSERT_OK(ReOpenNoDelete());
  ASSERT_TRUE(call_times > 0);

  delete db;
  db = nullptr;

  SetThreadCleanupFunc(nullptr);
}

TEST_P(GaussdbTxnRecoverTest, BugLogNumberNotSetWhenTwoWriteQueues) {
  if (options.txndb_keep_min_log_policy ==
          TxnDBKeepMinLogPolicy::kDoNotKeepLog ||
      options.two_write_queues == false) {
    ROCKSDB_GTEST_BYPASS(
        "Disable BugLogNumberNotSetWhenTwoWriteQueues Test when do not keep "
        "log or two_write_queues = false ");
    return;
  }

  PrepareXLogEnabledDB();

  ReOpen();

  DBImpl *dbimpl = static_cast_with_check<DBImpl>(db->GetRootDB());

  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;
  Transaction* txn = db->BeginTransaction(WriteOptions(), txn_options);
  GaussdbTxn *gaussdb_txn = static_cast_with_check<GaussdbTxn>(txn);

  std::string txn_name("1");
  ASSERT_OK(txn->SetName(txn_name));

  int num_batches = 10;
  ASSERT_NO_FATAL_FAILURE(TxnWrite(txn, 0, num_batches, ""));

  // make wal switch
  ASSERT_OK(db->Flush(FlushOptions()));

  ASSERT_OK(txn->Prepare());

  uint64_t log_number = txn->GetLogNumber();
  uint64_t prepare_log_number = gaussdb_txn->GetPrepareLogNumber();
  ASSERT_GT(prepare_log_number, log_number);

  // log number comes from xlog write
  ASSERT_NE(dbimpl->TEST_GetCurrentLogNumber(), log_number);
  ASSERT_NE(dbimpl->TEST_GetCurrentLogNumber(), prepare_log_number);

  ASSERT_TRUE(CheckMinLogNumber(prepare_log_number, log_number));

  ASSERT_OK(TxnCommit(txn));

  ASSERT_TRUE(CheckMinLogNumber(0, 0));

  delete txn;
}

TEST_P(GaussdbTxnRecoverTest, RecoveredPreparedTxn) {
  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;
  Transaction* txn = db->BeginTransaction(WriteOptions(), txn_options);
  std::string txn_name("1");
  ASSERT_OK(txn->SetName(txn_name));
  int num_batches = 10;
  for (int i = 0; i < num_batches; i++) {
    std::string k = EncodeFixed32(i);
    std::string v = k;
    ASSERT_OK(txn->Put(k, v));
  }
  ASSERT_OK(txn->Prepare());

  GaussdbTxnDB* gaussdb = dynamic_cast<GaussdbTxnDB*>(db);
  DBImpl* db_impl = static_cast_with_check<DBImpl>(gaussdb->GetRootDB());

  uint64_t log_number = txn->GetLogNumber();
  ASSERT_TRUE(CheckMinLogNumber(log_number, log_number));

  // Crash and run recovery code paths.
  ASSERT_OK(db->FlushWAL(true));

  ASSERT_OK(ReOpenNoDelete());

  // after recovery, prepared min log is recovered
  gaussdb = dynamic_cast<GaussdbTxnDB*>(db);
  db_impl = static_cast_with_check<DBImpl>(gaussdb->GetRootDB());
  ASSERT_TRUE(CheckMinLogNumber(log_number, log_number));

  std::vector<Transaction*> prepared_trans =
      db->GetAllRecoveredPreparedTransactions();
  ASSERT_EQ(prepared_trans.size(), 1);
  ASSERT_EQ(prepared_trans[0]->GetName(), txn_name);
  ASSERT_OK(TxnCommit(prepared_trans[0]));
  delete prepared_trans[0];

  // after commit, prepared min log is zero
  ASSERT_TRUE(CheckMinLogNumber());

  ASSERT_NO_FATAL_FAILURE(ReadCheck(num_batches, GetCurrentCsn(), true, ""));

  ASSERT_OK(ReOpenNoDelete());

  gaussdb = dynamic_cast<GaussdbTxnDB*>(db);
  db_impl = static_cast_with_check<DBImpl>(gaussdb->GetRootDB());
  ASSERT_TRUE(CheckMinLogNumber());

  ASSERT_NO_FATAL_FAILURE(ReadCheck(num_batches, GetCurrentCsn(), true, ""));
}

TEST_P(GaussdbTxnTest, RecoveredUnpreparedTxn) {
  options.txndb_keep_min_log_policy =
      TxnDBKeepMinLogPolicy::kKeepEarliestWalLog;
  ASSERT_OK(ReOpenNoDelete());

  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;
  Transaction* txn = db->BeginTransaction(WriteOptions(), txn_options);
  ASSERT_OK(txn->SetName("1"));
  int num_batches = 10;
  for (int i = 0; i < num_batches; i++) {
    std::string k = EncodeFixed32(i);
    std::string v = k;
    ASSERT_OK(txn->Put(k, v));
  }

  GaussdbTxnDB* gaussdb = dynamic_cast<GaussdbTxnDB*>(db);
  DBImpl* db_impl = static_cast_with_check<DBImpl>(gaussdb->GetRootDB());

  ASSERT_TRUE(CheckMinLogNumber(0, txn->GetLogNumber()));

  // Crash and run recovery code paths.
  GaussdbTxn* gaussdb_txn = dynamic_cast<GaussdbTxn*>(txn);
  ASSERT_OK(gaussdb_txn->TEST_Crash());
  ASSERT_OK(db->FlushWAL(true));

  ASSERT_OK(ReOpenNoDelete());

  gaussdb = dynamic_cast<GaussdbTxnDB*>(db);
  db_impl = static_cast_with_check<DBImpl>(gaussdb->GetRootDB());

  // after recovery, unprepared txn got rollbacked
  ASSERT_TRUE(gaussdb->GetAllRecoveredPreparedTransactions().empty());

  ASSERT_TRUE(CheckMinLogNumber());

  ASSERT_NO_FATAL_FAILURE(ReadCheck(num_batches, GetCurrentCsn(), false, ""));
}

class GaussdbTxnIncompleteLogTest
    : public GaussdbTxnTestBase,
      virtual public ::testing::WithParamInterface<bool> {
 public:
  GaussdbTxnIncompleteLogTest() : GaussdbTxnTestBase(false, false, GAUSSDB) {}
};

INSTANTIATE_TEST_CASE_P(GaussdbTxnIncompleteLogTest,
                        GaussdbTxnIncompleteLogTest,
                        ::testing::Values(false, true));

TEST_P(GaussdbTxnIncompleteLogTest, IncompleteLog) {
  options.txndb_keep_min_log_policy =
      TxnDBKeepMinLogPolicy::kKeepEarliestWalLog;
  ASSERT_OK(ReOpenNoDelete());

  DBImpl* db_impl = static_cast_with_check<DBImpl>(db->GetRootDB());

  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;
  Transaction* txn1 = db->BeginTransaction(WriteOptions(), txn_options);
  std::string txn1_name("1");
  ASSERT_OK(txn1->SetName(txn1_name));
  int num_batches = 10;
  for (int i = 0; i < num_batches; i++) {
    std::string k = EncodeFixed32(i);
    std::string v = k;
    ASSERT_OK(txn1->Put(k, v));
  }
  bool keep_prepare_log_and_after = GetParam();
  if (keep_prepare_log_and_after) {
    ASSERT_OK(txn1->FlushWriteBufferToDB());
  }

  uint64_t first_log_number1 = txn1->GetLogNumber();

  ASSERT_TRUE(CheckMinLogNumber(0, first_log_number1));

  // make wal switch
  ASSERT_OK(db->Flush(FlushOptions()));

  Transaction* txn2 = db->BeginTransaction(WriteOptions(), txn_options);
  std::string txn2_name("2");
  ASSERT_OK(txn2->SetName(txn2_name));
  for (int i = num_batches; i < num_batches * 2; i++) {
    std::string k = EncodeFixed32(i);
    std::string v = k;
    ASSERT_OK(txn2->Put(k, v));
  }

  uint64_t first_log_number2 = txn2->GetLogNumber();
  ASSERT_GT(first_log_number2, first_log_number1);

  ASSERT_OK(txn1->Prepare());
  ASSERT_OK(TxnCommit(txn1));
  delete txn1;

  ASSERT_TRUE(CheckMinLogNumber(0, first_log_number2));

  // make wal switch
  ASSERT_OK(db->Flush(FlushOptions()));

  // Crash and run recovery code paths.
  GaussdbTxn* gaussdb_txn2 = dynamic_cast<GaussdbTxn*>(txn2);
  ASSERT_OK(gaussdb_txn2->TEST_Crash());
  ASSERT_OK(db->FlushWAL(true));

  ASSERT_OK(ReOpenNoDelete());

  GaussdbTxnDB* gaussdb = dynamic_cast<GaussdbTxnDB*>(db);
  db_impl = static_cast_with_check<DBImpl>(gaussdb->GetRootDB());

  // after recovery, unprepared txn got rollbacked
  ASSERT_TRUE(gaussdb->GetAllRecoveredPreparedTransactions().empty());

  ASSERT_TRUE(CheckMinLogNumber());
}

TEST_P(GaussdbTxnTest, InitManifestWriterWhenNewDBOption) {
  auto db_impl = static_cast_with_check<DBImpl>(db->GetRootDB());
  uint64_t manifest_file_number1 = db_impl->TEST_Current_Manifest_FileNo();
  uint64_t next_file_number1 = db_impl->TEST_Current_Next_FileNo();
  ASSERT_EQ(manifest_file_number1, 5);

  options.init_manifest_writer_when_new_db = true;
  ReOpen();

  db_impl = static_cast_with_check<DBImpl>(db->GetRootDB());
  uint64_t manifest_file_number2 = db_impl->TEST_Current_Manifest_FileNo();
  uint64_t next_file_number2 = db_impl->TEST_Current_Next_FileNo();
  ASSERT_EQ(manifest_file_number2, 1);

  ASSERT_EQ(next_file_number1, next_file_number2 + 1);
}

TEST_P(GaussdbTxnTest, SkipDeleteObsoleteFilesOnDBClose) {
  uint64_t number = 100;
  std::string trash_file = MakeTableFileName(dbname, number);

  MakeATrashSSTFile(number);
  ASSERT_OK(db->Close());
  delete db;
  db = nullptr;
  // after close, trash file will be deleted
  ASSERT_TRUE(env->FileExists(trash_file).IsNotFound());

  options.skip_delete_obsolete_files_on_db_close = true;
  ReOpen();

  MakeATrashSSTFile(number);
  ASSERT_OK(db->Close());
  delete db;
  db = nullptr;
  // if skip_delete_obsolete_files_on_db_close = true, 
  // after close, trash file will be keeped
  ASSERT_OK(env->FileExists(trash_file));
}

TEST_P(GaussdbTxnTest, SkipDeleteObsoleteFilesOnDBOpen) {
  // make obsolete files not deleted when close
  options.skip_delete_obsolete_files_on_db_close = true;

  uint64_t number = 100;
  std::string trash_file = MakeTableFileName(dbname, 100);

  MakeATrashSSTFile(100);
  ReOpenNoDelete();
  // trash file will be deleted after open
  ASSERT_TRUE(env->FileExists(trash_file).IsNotFound());

  options.skip_delete_obsolete_files_on_db_open = true;
  ReOpen();
  
  // time graph
  // 1. make trash file
  // 2. close and reopen
  // 3. check file still exists
  // 4. wait 3, then BackgroundDeleteObsoleteFiles run
  // 5. wait BackgroundDeleteObsoleteFiles finish
  // 6. check file not exists
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->LoadDependency(
      {{"SkipDeleteObsoleteFilesOnDBOpen::AfterReopen1",
        "BackgroundDeleteObsoleteFiles::Begin"},
       {"BackgroundDeleteObsoleteFiles::After",
        "SkipDeleteObsoleteFilesOnDBOpen::AfterReopen2"}});
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->EnableProcessing();

  MakeATrashSSTFile(number);
  ReOpenNoDelete();
  // trash file will be keeped after open
  ASSERT_OK(env->FileExists(trash_file));

  TEST_SYNC_POINT("SkipDeleteObsoleteFilesOnDBOpen::AfterReopen1");
  TEST_SYNC_POINT("SkipDeleteObsoleteFilesOnDBOpen::AfterReopen2");

  // after BackgroundDeleteObsoleteFiles call, trash file will be deleted
  ASSERT_TRUE(env->FileExists(trash_file).IsNotFound());

  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->DisableProcessing();
}

class GaussdbTxnInternalIterTest
    : public GaussdbTxnTestBase,
      virtual public ::testing::WithParamInterface<
          std::tuple<bool, bool, TxnDBWritePolicy>> {
 public:
  GaussdbTxnInternalIterTest()
      : GaussdbTxnTestBase(std::get<0>(GetParam()), std::get<1>(GetParam()),
                           std::get<2>(GetParam())) {}

  struct KVData {
    std::string key;
    std::string value;
    ValueType type;
    uint64_t sequence;
  };

  using KVMap = std::vector<KVData>;
  KVMap kv_map;
  std::map<std::string, KVMap> range_kv_map;
  uint64_t sequence{0};

  static int KVCmp(const KVData& lhs, const KVData& rhs) {
    int cmp = lhs.key.compare(rhs.key);
    if (cmp != 0) {
      return cmp < 0;
    } else {
      return lhs.sequence >= rhs.sequence;
    }
  }

  void TxnWrite(Transaction* txn, const std::string& key,
                const std::string& value, bool is_delete = false) {
    if (is_delete) {
      ASSERT_OK(txn->Delete(key));
    } else {
      ASSERT_OK(txn->Put(key, value));
    }
    KVData kv_data{key, value, is_delete ? kTypeDeletion : kTypeValue,
                   sequence++};
    kv_map.push_back(kv_data);

    range_kv_map[key].push_back(kv_data);
  };

  void TxnWrite(Xid xid, const std::string& key, const std::string& value,
                bool is_delete = false, bool abort = false) {
    Transaction* txn =
        db->BeginTransaction(WriteOptions(), TransactionOptions());
    ASSERT_OK(txn->SetName(std::to_string(xid)));

    if (is_delete) {
      ASSERT_OK(txn->Delete(key));
    } else {
      ASSERT_OK(txn->Put(key, value));
    }
    ASSERT_OK(txn->Prepare());
    if (!abort) {
      ASSERT_OK(TxnCommit(txn));
    } else {
      ASSERT_OK(txn->Rollback());
    }

    delete txn;
  };

  void IterCheck(GaussdbTxn* gauss_txn, const std::string& iter_lower_key,
                 const std::string& iter_upper_key, KVMap& kv_map) {
    std::sort(kv_map.begin(), kv_map.end(), &KVCmp);

    ReadOptions read_opts;
    Slice iter_lower_key_slice(iter_lower_key);
    Slice iter_upper_key_slice(iter_upper_key);
    if (!iter_lower_key.empty()) {
      read_opts.iterate_lower_bound = &iter_lower_key_slice;
    }
    if (!iter_upper_key.empty()) {
      read_opts.iterate_upper_bound = &iter_upper_key_slice;
    }

    auto iter = gauss_txn->GetInternalIterator(read_opts);
    iter->SeekToFirst();

    uint64_t i = 0;
    KVEntry last_kv;
    for (; iter->Valid(); iter->Next()) {
      KVEntry kv = iter->Entry();
      // std::cout << kv.DebugString() << std::endl;
      if (!last_kv.key.empty()) {
        int cmp = last_kv.key.compare(kv.key);
        ASSERT_LE(cmp, 0);
        if (cmp == 0) {
          ASSERT_GE(last_kv.sequence, kv.sequence);
        }
      }
      ASSERT_EQ(kv.key.ToString(), kv_map[i].key);
      ASSERT_EQ(kv.value.ToString(), kv_map[i].value);
      ASSERT_EQ(kv.type, kv_map[i].type);

      last_kv = kv;
      i++;
    }

    ASSERT_FALSE(iter->Valid());
    ASSERT_EQ(i, kv_map.size());

    delete iter;
  }
};

INSTANTIATE_TEST_CASE_P(
    GaussdbTxnInternalIterTest, GaussdbTxnInternalIterTest,
    ::testing::Values(std::make_tuple(false, false, GAUSSDB),
                      std::make_tuple(false, true, GAUSSDB)));

TEST_P(GaussdbTxnInternalIterTest, Basic) {
  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = std::numeric_limits<int64_t>::max();
  WriteOptions write_options;

  Transaction* txn = db->BeginTransaction(WriteOptions(), txn_options);
  GaussdbTxn* gauss_txn = static_cast_with_check<GaussdbTxn>(txn);
  ASSERT_OK(txn->SetName(std::to_string(1)));

  auto iter_check = [&]() {
    // all check
    IterCheck(gauss_txn, "", "", kv_map);

    // range check
    for (auto iter = range_kv_map.begin(); iter != range_kv_map.end(); ++iter) {
      if (std::distance(iter, range_kv_map.end()) != 1) {
        auto next_iter = iter;
        next_iter++;
        ASSERT_TRUE(next_iter != range_kv_map.end());
        IterCheck(gauss_txn, iter->first, next_iter->first, iter->second);
      } else {
        IterCheck(gauss_txn, iter->first, "", iter->second);
      }
    }
  };

  // memtable: 2-v1, 0-v1, 1-v1
  TxnWrite(txn, std::to_string(2), "v1");
  TxnWrite(txn, std::to_string(0), "v1");
  TxnWrite(txn, std::to_string(1), "v1");

  ASSERT_OK(txn->FlushWriteBufferToDB());

  // writebatch: 2-d, 1-d, 0-v2, 0-delete, 1-v2, 2-v2, 1-v3
  TxnWrite(txn, std::to_string(2), "", true);
  TxnWrite(txn, std::to_string(1), "", true);
  TxnWrite(txn, std::to_string(0), "v2");
  TxnWrite(txn, std::to_string(0), "", true);
  TxnWrite(txn, std::to_string(1), "v2");
  TxnWrite(txn, std::to_string(2), "v2");
  TxnWrite(txn, std::to_string(1), "v3");

  iter_check();

  ASSERT_OK(txn->Prepare());

  iter_check();

  delete txn;
}

TEST_P(GaussdbTxnInternalIterTest, GetLastVisibleCommitEntry) {
  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = std::numeric_limits<int64_t>::max();
  WriteOptions write_options;

  Transaction* txn = db->BeginTransaction(WriteOptions(), txn_options);
  GaussdbTxn* gauss_txn = static_cast_with_check<GaussdbTxn>(txn);
  ASSERT_OK(txn->SetName(std::to_string(1)));

  std::string value;
  uint64_t csn;
  ReadOptions read_options;
  ASSERT_TRUE(
      txn->GetLastVisibleEntry(read_options, &value, &csn).IsNotFound());

  // other txn first write
  std::string key1("2");
  std::string value1_v1("v1");
  TxnWrite(2, key1, value1_v1);
  CommitSequenceNumber csn1 = GetLastCommitCsn();
  ASSERT_OK(txn->GetLastVisibleEntry(read_options, &value, &csn));
  ASSERT_EQ(value, value1_v1);
  ASSERT_EQ(csn, csn1);

  // other txn delete, ignore delete
  TxnWrite(3, key1, "", true);
  ASSERT_OK(txn->GetLastVisibleEntry(read_options, &value, &csn));
  ASSERT_EQ(value, value1_v1);
  ASSERT_EQ(csn, csn1);

  // other txn aborted, ignore aborted
  std::string value1_v2("v2");
  TxnWrite(4, key1, value1_v2, false, true);
  ASSERT_OK(txn->GetLastVisibleEntry(read_options, &value, &csn));
  ASSERT_EQ(value, value1_v1);
  ASSERT_EQ(csn, csn1);

  // this txn write
  std::string value1_v3("v3");
  TxnWrite(txn, key1, value1_v3);
  ASSERT_OK(txn->GetLastVisibleEntry(read_options, &value, &csn));
  ASSERT_EQ(value, value1_v3);
  ASSERT_EQ(csn, 0);

  // this txn delete, not found
  TxnWrite(txn, key1, "", true);
  ASSERT_TRUE(txn->GetLastVisibleEntry(read_options, &value, &csn).IsNotFound());

  // this txn write this key
  std::string value1_v4("v4");
  TxnWrite(txn, key1, value1_v4);
  ASSERT_OK(txn->GetLastVisibleEntry(read_options, &value, &csn));
  ASSERT_EQ(value, value1_v4);
  ASSERT_EQ(csn, 0);

  ASSERT_OK(txn->FlushWriteBufferToDB());
  ASSERT_OK(txn->GetLastVisibleEntry(read_options, &value, &csn));
  ASSERT_EQ(value, value1_v4);
  ASSERT_EQ(csn, 0);

  // this txn prepare
  ASSERT_OK(txn->Prepare());
  ASSERT_EQ(value, value1_v4);
  ASSERT_EQ(csn, 0);

  // other txn write a smaller key
  Transaction* txn2 = db->BeginTransaction(WriteOptions(), txn_options);
  ASSERT_OK(txn2->SetName(std::to_string(5)));
  std::string key2("0");
  std::string value2_v1;
  ASSERT_OK(txn2->Put(key2, value2_v1));
  // before flush writebatch, can not read it
  ASSERT_OK(txn->GetLastVisibleEntry(read_options, &value, &csn));
  ASSERT_EQ(value, value1_v4);
  ASSERT_EQ(csn, 0);
  // after flush writebatch, read inprogress key, return Status::kXidInProgress()
  ASSERT_OK(txn2->FlushWriteBufferToDB());
  ASSERT_TRUE(
      txn->GetLastVisibleEntry(read_options, &value, &csn).IsVisbleEntryXidInProgress());
  ASSERT_EQ(csn, 5);
  // after prepare, read committing inprogress key, return Status::kCommitInProgress()
  ASSERT_OK(txn2->Prepare());
  ASSERT_TRUE(
      txn->GetLastVisibleEntry(read_options, &value, &csn).IsVisbleEntryCommitInProgress());
  ASSERT_EQ(csn, 5);
  // after commit, read key2;
  ASSERT_OK(TxnCommit(txn2));
  CommitSequenceNumber csn2 = GetLastCommitCsn();
  ASSERT_OK(txn->GetLastVisibleEntry(read_options, &value, &csn));
  ASSERT_EQ(value, value2_v1);
  ASSERT_EQ(csn, csn2);

  ASSERT_OK(TxnCommit(txn));
  CommitSequenceNumber csn3 = GetLastCommitCsn();

  // other running txn delete key
  Transaction* txn3 = db->BeginTransaction(WriteOptions(), txn_options);
  ASSERT_OK(txn3->SetName(std::to_string(100)));
  ASSERT_OK(txn3->Delete(key1));

  std::string iter_lower_str("1");
  std::string iter_upper_str("3");
  Slice iter_lower_slice(iter_lower_str);
  Slice iter_upper_slice(iter_upper_str);
  read_options.iterate_lower_bound = &iter_lower_slice;
  read_options.iterate_upper_bound = &iter_upper_slice;
  ASSERT_OK(txn->GetLastVisibleEntry(read_options, &value, &csn));
  ASSERT_EQ(value, value1_v4);
  ASSERT_EQ(csn, csn3);

  ASSERT_OK(txn3->FlushWriteBufferToDB());
  ASSERT_TRUE(
      txn->GetLastVisibleEntry(read_options, &value, &csn).IsVisbleEntryXidInProgress());
  ASSERT_EQ(csn, 100);
  ASSERT_EQ(value, value1_v4);

  ASSERT_OK(txn3->Prepare());
  ASSERT_TRUE(
      txn->GetLastVisibleEntry(read_options, &value, &csn).IsVisbleEntryCommitInProgress());
  ASSERT_EQ(csn, 100);
  ASSERT_EQ(value, value1_v4);

  ASSERT_OK(TxnCommit(txn3));
  ASSERT_OK(txn->GetLastVisibleEntry(read_options, &value, &csn));
  ASSERT_EQ(value, value1_v4);
  ASSERT_EQ(csn, csn3);

  delete txn;
  delete txn2;
  delete txn3;
}

TEST_P(GaussdbTxnTest, LockForUpdate) {
  WriteOptions write_options;
  ReadOptions read_options;
  TransactionOptions txn_options;
  std::string value;
  Status s;

  txn_options.lock_timeout = 1;  // 1 ms
  Transaction* txn1 = db->BeginTransaction(write_options, txn_options);
  ASSERT_TRUE(txn1);

  // Can not unlock a unlocked key
  ASSERT_TRUE(txn1->UnlockForUpdate("A").IsNotFound());
  ASSERT_OK(TxnCommit(txn1));
  ASSERT_OK(s);
  delete txn1;

  txn1 = db->BeginTransaction(write_options, txn_options);
  ASSERT_OK(txn1->LockForUpdate("A", 0));

  // Verify that A is locked
  Transaction* txn2 = db->BeginTransaction(write_options, txn_options);
  ASSERT_TRUE(txn2->LockForUpdate("A", 0).IsTimedOut());

  txn1->UnlockForUpdate("A");

  // Verify that A is unlocked
  ASSERT_OK(txn2->LockForUpdate("A", 0));
  // Can not lock a locked key
  ASSERT_TRUE(txn2->LockForUpdate("A", 0).IsConflict());
  delete txn2;

  // After txn finish, A is unlocked
  ASSERT_OK(txn1->LockForUpdate("A", 0));
  delete txn1;
}

class GaussdbAllVersionsIterTest
    : public GaussdbTxnInternalIterTest,
      virtual public ::testing::WithParamInterface<
          std::tuple<bool, bool, TxnDBWritePolicy>> {
 public:
  GaussdbAllVersionsIterTest() : GaussdbTxnInternalIterTest() {}

  struct Entry {
    std::string key;
    std::string value;
    uint64_t sequence;
    SequenceType sequence_type;
    uint64_t incre;
  };

  std::vector<Entry> deltas;
  std::vector<Entry> cudescs;
  std::atomic<uint64_t> incre;

  static bool EntryCmp(const Entry& lhs, const Entry& rhs) {
    int cmp = lhs.key.compare(rhs.key);
    if (cmp != 0) {
      return cmp < 0;
    } else {
      return lhs.incre >= rhs.incre;
    }
  }

  void AddEntrys(const std::string& key, const std::string& value,
                 uint64_t sequence, SequenceType sequence_type,
                 std::vector<Entry>& entrys) {
    incre.fetch_add(1);
    Entry entry{key, value, sequence, sequence_type, incre.load()};
    entrys.push_back(entry);
  };

  void AddEntrys(const std::string& key, const std::string& value,
                 uint64_t sequence, SequenceType sequence_type) {
    AddEntrys(key, value, sequence, sequence_type, deltas);
    AddEntrys(key, value, sequence, sequence_type, cudescs);
  };

  void UpdateEntrys(const std::string& key, const std::string& value,
                    uint64_t sequence, SequenceType sequence_type,
                    std::vector<Entry>& entrys) {
    for (auto& iter : entrys) {
      if (iter.key == key && iter.value == value) {
        iter.sequence = sequence;
        iter.sequence_type = sequence_type;
        incre.fetch_add(1);
        iter.incre = incre.load();
        return;
      }
    }
    ASSERT_FALSE(true);
  };

  void UpdateEntrys(const std::string& key, const std::string& value,
                    uint64_t sequence, SequenceType sequence_type) {
    UpdateEntrys(key, value, sequence, sequence_type, deltas);
    UpdateEntrys(key, value, sequence, sequence_type, cudescs);
  }

  void DeleteEntrys(const std::string& key, const std::string& value,
                    std::vector<Entry>& entrys) {
    for (auto iter = entrys.begin(); iter != entrys.end(); ++iter) {
      if (iter->key == key && iter->value == value) {
        entrys.erase(iter);
        return;
      }
    }
    ASSERT_FALSE(true);
  };

  void DeleteEntrys(const std::string& key, const std::string& value) {
    DeleteEntrys(key, value, deltas);
    DeleteEntrys(key, value, cudescs);
  }

  void IterCheck(const ReadOptions& read_options, bool checkCUDesc) {
    std::vector<Entry> entrys;
    AllVersionsIterator* iter = nullptr;
    if (!checkCUDesc) {
      entrys = deltas;
      iter = db->GetAllVersionsForDelta(read_options);
    } else {
      entrys = cudescs;
      iter = db->GetAllVersionsForCUDesc(read_options);
    }
    ASSERT_TRUE(iter != nullptr);

    std::sort(entrys.begin(), entrys.end(), EntryCmp);

    iter->SeekToFirst();
    size_t i = 0;
    for (; iter->Valid(); iter->Next()) {
      ASSERT_LT(i, entrys.size());
      VersionEntry entry = iter->Entry();
      ASSERT_EQ(entry.key.ToString(), entrys[i].key);
      ASSERT_EQ(entry.value.ToString(), entrys[i].value);
      ASSERT_EQ(entry.sequence, entrys[i].sequence);
      ASSERT_EQ(entry.sequence_type, entrys[i].sequence_type);
      i++;
    }
    ASSERT_FALSE(iter->Valid());
    ASSERT_EQ(i, entrys.size());
    delete iter;
  }

  void IterCheck(const ReadOptions& read_options) {
    ASSERT_NO_FATAL_FAILURE(IterCheck(read_options, true));
    ASSERT_NO_FATAL_FAILURE(IterCheck(read_options, false));
  };
};

INSTANTIATE_TEST_CASE_P(
    GaussdbAllVersionsIterTest, GaussdbAllVersionsIterTest,
    ::testing::Values(std::make_tuple(false, false, GAUSSDB),
                      std::make_tuple(false, true, GAUSSDB)));

TEST_P(GaussdbAllVersionsIterTest, AllVersionsIterator) {
  txn_db_options.get_oldest_xid_callback = nullptr;
  ASSERT_OK(ReOpen());

  // disable auto compaction
  ASSERT_OK(db->SetOptions({
      {"disable_auto_compactions", "true"},
  }));

  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = std::numeric_limits<int64_t>::max();
  WriteOptions write_options;

  GaussdbTxnDB* gaussdb = dynamic_cast<GaussdbTxnDB*>(db);

  Transaction* txn1 = db->BeginTransaction(WriteOptions(), txn_options);
  ASSERT_OK(txn1->SetName(std::to_string(1)));
  Transaction* txn2 = db->BeginTransaction(WriteOptions(), txn_options);
  ASSERT_OK(txn2->SetName(std::to_string(2)));
  Transaction* txn3 = db->BeginTransaction(WriteOptions(), txn_options);
  ASSERT_OK(txn3->SetName(std::to_string(3)));

  TxnWrite(4, "1", "1_v1");
  TxnWrite(5, "1", "1_v2");
  AddEntrys("1", "1_v2", COMMITSEQNO_FROZEN, SequenceType::CSN, cudescs);
  SequenceNumber seq = GetNextSequenceNumber();
  gaussdb->TEST_SetOldestSequenceNumber(seq);
  TxnWrite(6, "1", "1_v3");
  AddEntrys("1", "1_v3", GetLastCommitCsn(), SequenceType::CSN);

  TxnWrite(7, "0", "0");
  TxnWrite(8, "9", "9");

  // after compactrange, lsn of written key should be zero out
  CompactRangeOptions cro;
  cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(gaussdb->CompactRange(cro, nullptr, nullptr));

  ASSERT_EQ(gaussdb->ComputeGlobalNonZeroSmallestSequenceNumber(), seq);

  TxnWrite(9, "2", "2", false, true);

  TxnWrite(txn1, "3", "3");
  ASSERT_OK(txn1->FlushWriteBufferToDB());

  TxnWrite(txn2, "4", "4");
  AddEntrys("4", "4", 2, SequenceType::XID);
  ASSERT_OK(txn2->Prepare());

  TxnWrite(txn3, "6", "6");
  TxnWrite(txn3, "6", "", true);
  AddEntrys("6", "6", 3, SequenceType::XID);
  ASSERT_OK(txn3->Prepare());

  TxnWrite(9, "7", "7");
  AddEntrys("7", "7", GetLastCommitCsn(), SequenceType::CSN);
  TxnWrite(10, "7", "", true);

  TxnWrite(11, "8", "8");
  AddEntrys("8", "8", GetLastCommitCsn(), SequenceType::CSN);

  ReadOptions read_options;
  std::string iter_lower_str("1");
  std::string iter_upper_str("9");
  Slice iter_lower_slice(iter_lower_str);
  Slice iter_upper_slice(iter_upper_str);
  read_options.iterate_lower_bound = &iter_lower_slice;
  read_options.iterate_upper_bound = &iter_upper_slice;
  read_options.xmin = 3;

  ASSERT_NO_FATAL_FAILURE(IterCheck(read_options));

  ASSERT_OK(TxnCommit(txn1));
  AddEntrys("3", "3", GetLastCommitCsn(), SequenceType::CSN);
  ASSERT_OK(txn2->Rollback());
  DeleteEntrys("4", "4");
  ASSERT_OK(TxnCommit(txn3));
  UpdateEntrys("6", "6", GetLastCommitCsn(), SequenceType::CSN);

  ASSERT_NO_FATAL_FAILURE(IterCheck(read_options));

  delete txn1;
  delete txn2;
  delete txn3;
}

TEST_P(GaussdbAllVersionsIterTest, ErrorAllVersionsIterator) {
  ReadOptions read_options;
  read_options.xmin = kInvalidXid;

  AllVersionsIterator* iter = db->GetAllVersionsForCUDesc(read_options);
  ASSERT_TRUE(iter == nullptr);
  iter = db->GetAllVersionsForDelta(read_options);
  ASSERT_TRUE(iter == nullptr);
}

TEST_P(GaussdbTxnTest, WALOnlyBatchDoNotConsumeSequenceTwoWriteQueues) {
  bool two_write_queues = std::get<1>(GetParam());

  WriteOptions write_options;
  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;

  SequenceNumber seq_start = GetNextSequenceNumber();

  Transaction* txn = db->BeginTransaction(write_options, txn_options);
  ASSERT_OK(txn->SetName("1"));

  size_t num_batches = 10;
  ASSERT_NO_FATAL_FAILURE(TxnWrite(txn, 0, num_batches, ""));

  txn->SetSavePoint();

  ASSERT_NO_FATAL_FAILURE(TxnWrite(txn, num_batches, num_batches, ""));

  ASSERT_OK(txn->FlushWriteBufferToDB());

  ASSERT_EQ(GetNextSequenceNumber(), seq_start + num_batches * 2);

  ASSERT_OK(txn->RollbackToSavePoint());

  // when two_write_queues = true, rollbacktosavepoint do not allocate sequence
  if (two_write_queues) {
    ASSERT_EQ(GetNextSequenceNumber(), seq_start + num_batches * 2);
  } else {
    ASSERT_EQ(GetNextSequenceNumber(), seq_start + num_batches * 2 + 1);
  }

  ASSERT_OK(txn->Prepare());

  // when two_write_queues = true, preapre do not allocate sequence
  if (two_write_queues) {
    ASSERT_EQ(GetNextSequenceNumber(), seq_start + num_batches * 2);
  } else {
    ASSERT_EQ(GetNextSequenceNumber(), seq_start + num_batches * 2 + 2);
  }

  // when two_write_queues = true, commit do not allocate sequence
  ASSERT_OK(TxnCommit(txn));
  if (two_write_queues) {
    ASSERT_EQ(GetNextSequenceNumber(), seq_start + num_batches * 2);
  } else {
    ASSERT_EQ(GetNextSequenceNumber(), seq_start + num_batches * 2 + 3);
  }

  delete txn;

  txn = db->BeginTransaction(write_options, txn_options);
  ASSERT_OK(txn->SetName("2"));

  ASSERT_NO_FATAL_FAILURE(TxnWrite(txn, num_batches * 2, num_batches, ""));

  ASSERT_OK(txn->FlushWriteBufferToDB());

  ASSERT_OK(txn->Rollback());
  // when two_write_queues = true, rollback do not allocate sequence
  if (two_write_queues) {
    ASSERT_EQ(GetNextSequenceNumber(), seq_start + num_batches * 3);
  } else {
    ASSERT_EQ(GetNextSequenceNumber(), seq_start + num_batches * 3 + 4);
  }

  delete txn;
}

TEST_P(GaussdbTxnTest, EnableAutoCompactionBatched) {
  // disable auto compaction
  ASSERT_OK(db->SetOptions({
      {"disable_auto_compactions", "true"},
  }));

  ASSERT_TRUE(db->GetOptions().disable_auto_compactions);

  ASSERT_OK(db->EnableAutoCompactionBatched({db->DefaultColumnFamily()}));

  ASSERT_FALSE(db->GetOptions().disable_auto_compactions);
}

class GaussdbTwoPhaseTxnFileTest
    : public GaussdbTxnTestBase,
      virtual public ::testing::WithParamInterface<bool> {
 public:
  GaussdbTwoPhaseTxnFileTest()
      : GaussdbTxnTestBase(false, GetParam(), GAUSSDB) {}

  void CheckTwoPhaseFile(
      Xid xid, XlogLsn prepare_log_lsn,
      const std::map<SequenceNumber, size_t>& unprepare_seqs) {
    std::string filename = TwoPhaseTxnManager::TwoPhaseFileName(xid);
    std::string filepath =
        TwoPhaseTxnManager::TwoPhaseFilePath(dbname, filename);
    ASSERT_OK(env->FileExists(filepath));

    std::unique_ptr<TwoPhaseTxnHandle> handle1;
    ASSERT_OK(TwoPhaseTxnManager::ReadTwoPhaseTxnFile(
        env->GetFileSystem(), options.info_log, filepath, &handle1));

    ASSERT_EQ(handle1->xid, xid);
    ASSERT_EQ(handle1->state, TwoPhaseTxnState::Prepared);
    ASSERT_EQ(handle1->on_disk, true);
    ASSERT_EQ(handle1->prepare_log_lsn, prepare_log_lsn);
    ASSERT_EQ(handle1->unprepare_seqs, unprepare_seqs);
  }

  void CheckTwoPhaseTxn(Transaction* txn, bool handle_exists = false,
                        bool file_exists = false,
                        TwoPhaseTxnState state = TwoPhaseTxnState::Init) {
    GaussdbTxnDB* gaussdb = static_cast_with_check<GaussdbTxnDB>(db);

    GaussdbTxn* gaussdb_txn = static_cast_with_check<GaussdbTxn>(txn);
    ASSERT_NE(gaussdb_txn, nullptr);

    Xid xid = std::strtoull(txn->GetName().data(), nullptr, 10);
    ASSERT_NE(xid, kInvalidXid);

    // check two phase handle
    auto two_phase_txns = gaussdb->Test_GetTwoPhaseTxns();
    auto iter = two_phase_txns.find(xid);
    if (handle_exists) {
      ASSERT_NE(iter, two_phase_txns.end());
      TwoPhaseTxnHandle* handle = iter->second;
      ASSERT_NE(handle, nullptr);

      // test handle hold txn info
      ASSERT_EQ(handle->xid, xid);
      ASSERT_EQ(handle->state, state);
      ASSERT_EQ(handle->on_disk, file_exists);
      if (state != TwoPhaseTxnState::Preparing) {
        ASSERT_EQ(handle->prepare_log_lsn, gaussdb_txn->GetPrepareLogNumber());
        ASSERT_EQ(handle->unprepare_seqs,
                  gaussdb_txn->TEST_GetUnpreparedSequenceNumbers());
      }
    } else {
      ASSERT_EQ(iter, two_phase_txns.end());
    }

    // check two phase file
    std::string filename = TwoPhaseTxnManager::TwoPhaseFileName(xid);
    std::vector<std::string> files;
    ASSERT_OK(gaussdb->Test_GetTwoPhaseTxnFiles(files));
    std::string filepath =
        TwoPhaseTxnManager::TwoPhaseFilePath(dbname, filename);
    if (file_exists) {
      ASSERT_TRUE(std::find(files.begin(), files.end(), filename) !=
                  files.end());
      ASSERT_NO_FATAL_FAILURE(
          CheckTwoPhaseFile(xid, gaussdb_txn->GetPrepareLogNumber(),
                            gaussdb_txn->TEST_GetUnpreparedSequenceNumbers()));
    } else {
      ASSERT_TRUE(std::find(files.begin(), files.end(), filename) ==
                  files.end());
      ASSERT_TRUE(env->FileExists(filepath).IsNotFound());
    }
  }
};

INSTANTIATE_TEST_CASE_P(GaussdbTwoPhaseTxnFileTest, GaussdbTwoPhaseTxnFileTest,
                        ::testing::Bool());

TEST_P(GaussdbTwoPhaseTxnFileTest, Basic) {
  DBImpl* dbimpl = static_cast_with_check<DBImpl>(db->GetRootDB());
  GaussdbTxnDB* gaussdb = static_cast_with_check<GaussdbTxnDB>(db);

  WriteOptions write_options;
  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;

  Transaction* txn1 = db->BeginTransaction(write_options, txn_options);
  GaussdbTxn* gaussdb_txn1 = static_cast_with_check<GaussdbTxn>(txn1);
  Xid xid1 = 1;
  ASSERT_OK(txn1->SetName(std::to_string(xid1)));

  Transaction* txn2 = db->BeginTransaction(write_options, txn_options);
  Xid xid2 = 2;
  ASSERT_OK(txn2->SetName(std::to_string(xid2)));

  Transaction* txn3 = db->BeginTransaction(write_options, txn_options);
  Xid xid3 = 3;
  ASSERT_OK(txn3->SetName(std::to_string(xid3)));

  size_t num_batches = 10;
  ASSERT_NO_FATAL_FAILURE(TxnWrite(txn1, 0, num_batches, ""));
  ASSERT_NO_FATAL_FAILURE(TxnWrite(txn2, num_batches, num_batches, ""));
  ASSERT_NO_FATAL_FAILURE(TxnWrite(txn3, num_batches * 2, num_batches, ""));

  // txn3 not prepare
  ASSERT_OK(txn1->Prepare());
  ASSERT_OK(txn2->Prepare());
  uint64_t prepare_log_num = gaussdb_txn1->GetPrepareLogNumber();

  // make wal switch
  ASSERT_OK(db->Flush(FlushOptions()));

  // kDoNotKeepLogPolicy will do track min log
  ASSERT_EQ(dbimpl->TEST_FindMinLogContainingOutstandingPrep(), 0);

  uint64_t ckpt_redo_log = dbimpl->TEST_LogfileNumber();
  ASSERT_EQ(dbimpl->MinLogNumberToKeep(), ckpt_redo_log);
  ASSERT_GT(ckpt_redo_log, prepare_log_num);

  ASSERT_OK(db->Checkpoint(&ckpt_redo_log, {db->DefaultColumnFamily()}));

  auto two_phase_txns = gaussdb->Test_GetTwoPhaseTxns();
  ASSERT_EQ(two_phase_txns.size(), 2);

  std::vector<std::string> files;
  ASSERT_OK(gaussdb->Test_GetTwoPhaseTxnFiles(files));
  ASSERT_EQ(files.size(), 2);

  ASSERT_NO_FATAL_FAILURE(
      CheckTwoPhaseTxn(txn1, true, true, TwoPhaseTxnState::Prepared));
  ASSERT_NO_FATAL_FAILURE(
      CheckTwoPhaseTxn(txn2, true, true, TwoPhaseTxnState::Prepared));
  ASSERT_NO_FATAL_FAILURE(CheckTwoPhaseTxn(txn3, false));

  // make wal switch
  ASSERT_OK(db->Flush(FlushOptions()));

  // txn1 commit
  ASSERT_OK(TxnCommit(txn1));

  // after txn commit, two phase handle is deleted
  two_phase_txns = gaussdb->Test_GetTwoPhaseTxns();
  ASSERT_EQ(two_phase_txns.size(), 1);

  ASSERT_OK(gaussdb->Test_GetTwoPhaseTxnFiles(files));
  ASSERT_EQ(files.size(), 1);

  ASSERT_NO_FATAL_FAILURE(CheckTwoPhaseTxn(txn1));
  ASSERT_NO_FATAL_FAILURE(
      CheckTwoPhaseTxn(txn2, true, true, TwoPhaseTxnState::Prepared));
  ASSERT_NO_FATAL_FAILURE(CheckTwoPhaseTxn(txn3));

  two_phase_txns = gaussdb->Test_GetTwoPhaseTxns();
  ASSERT_EQ(two_phase_txns.size(), 1);

  // two phase file is deleted
  ASSERT_OK(gaussdb->Test_GetTwoPhaseTxnFiles(files));
  ASSERT_EQ(files.size(), 1);

  // txn2 rollback
  ASSERT_OK(txn2->Rollback());

  // after txn rollback, two phase handle is deleted
  two_phase_txns = gaussdb->Test_GetTwoPhaseTxns();
  ASSERT_EQ(two_phase_txns.size(), 0);

  ASSERT_OK(gaussdb->Test_GetTwoPhaseTxnFiles(files));
  ASSERT_EQ(files.size(), 0);

  ASSERT_NO_FATAL_FAILURE(CheckTwoPhaseTxn(txn1));
  ASSERT_NO_FATAL_FAILURE(CheckTwoPhaseTxn(txn2));
  ASSERT_NO_FATAL_FAILURE(CheckTwoPhaseTxn(txn3));

  two_phase_txns = gaussdb->Test_GetTwoPhaseTxns();
  ASSERT_EQ(two_phase_txns.size(), 0);

  // two phase file is deleted
  ASSERT_OK(gaussdb->Test_GetTwoPhaseTxnFiles(files));
  ASSERT_EQ(files.size(), 0);

  // kDoNotKeepLogPolicy will do track min log
  ASSERT_EQ(dbimpl->TEST_FindMinLogContainingOutstandingPrep(), 0);

  delete txn1;
  delete txn2;
  delete txn3;
}

TEST_P(GaussdbTwoPhaseTxnFileTest, Recover) {
  DBImpl* dbimpl = static_cast_with_check<DBImpl>(db->GetRootDB());
  GaussdbTxnDB* gaussdb = static_cast_with_check<GaussdbTxnDB>(db);

  WriteOptions write_options;
  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;

  Transaction* txn1 = db->BeginTransaction(write_options, txn_options);
  GaussdbTxn* gaussdb_txn1 = static_cast_with_check<GaussdbTxn>(txn1);
  Xid xid1 = 1;
  ASSERT_OK(txn1->SetName(std::to_string(xid1)));

  size_t num_batches = 10;
  ASSERT_NO_FATAL_FAILURE(TxnWrite(txn1, 0, num_batches, ""));

  ASSERT_OK(txn1->Prepare());
  uint64_t prepare_log_num = gaussdb_txn1->GetPrepareLogNumber();

  // make wal switch
  ASSERT_OK(db->Flush(FlushOptions()));

  // kDoNotKeepLogPolicy will do track min log
  ASSERT_EQ(dbimpl->TEST_FindMinLogContainingOutstandingPrep(), 0);

  uint64_t ckpt_redo_log = dbimpl->TEST_LogfileNumber();
  ASSERT_EQ(dbimpl->MinLogNumberToKeep(), ckpt_redo_log);
  ASSERT_GT(ckpt_redo_log, prepare_log_num);

  ASSERT_OK(db->Checkpoint(&ckpt_redo_log, {db->DefaultColumnFamily()}));

  auto two_phase_txns = gaussdb->Test_GetTwoPhaseTxns();
  ASSERT_EQ(two_phase_txns.size(), 1);

  std::vector<std::string> files;
  ASSERT_OK(gaussdb->Test_GetTwoPhaseTxnFiles(files));
  ASSERT_EQ(files.size(), 1);

  ASSERT_NO_FATAL_FAILURE(
      CheckTwoPhaseTxn(txn1, true, true, TwoPhaseTxnState::Prepared));

  auto unprepare_seqs = gaussdb_txn1->TEST_GetUnpreparedSequenceNumbers();

  ASSERT_OK(gaussdb_txn1->TEST_Crash());
  delete txn1;

  // Crash and run recovery code paths.
  ASSERT_OK(db->FlushWAL(true));
  gaussdb->TEST_Crash();

  // no wal exists
  VectorLogPtr wal_files;
  ASSERT_OK(db->GetSortedWalFiles(wal_files));
  ASSERT_EQ(wal_files.size(), 0);

  // check two phase file after db close
  ASSERT_OK(db->Close());
  delete db;
  db = nullptr;

  CheckTwoPhaseFile(xid1, prepare_log_num, unprepare_seqs);

  ASSERT_OK(ReOpenNoDelete());
  assert(db != nullptr);

  dbimpl = static_cast_with_check<DBImpl>(db->GetRootDB());
  gaussdb = static_cast_with_check<GaussdbTxnDB>(db);

  auto prepared_trans = db->GetAllRecoveredPreparedTransactions();
  ASSERT_EQ(prepared_trans.size(), 1);

  two_phase_txns = gaussdb->Test_GetTwoPhaseTxns();
  ASSERT_EQ(two_phase_txns.size(), 1);

  ASSERT_OK(gaussdb->Test_GetTwoPhaseTxnFiles(files));
  ASSERT_EQ(files.size(), 1);

  // kDoNotKeepLogPolicy will do track min log
  ASSERT_EQ(dbimpl->TEST_FindMinLogContainingOutstandingPrep(), 0);

  txn1 = prepared_trans[0];
  ASSERT_NO_FATAL_FAILURE(
      CheckTwoPhaseTxn(txn1, true, true, TwoPhaseTxnState::Prepared));

  // txn1 commit
  ASSERT_OK(TxnCommit(txn1));

  // after txn commit, two phase handle is deleted
  two_phase_txns = gaussdb->Test_GetTwoPhaseTxns();
  ASSERT_EQ(two_phase_txns.size(), 0);

  ASSERT_OK(gaussdb->Test_GetTwoPhaseTxnFiles(files));
  ASSERT_EQ(files.size(), 0);

  ASSERT_NO_FATAL_FAILURE(CheckTwoPhaseTxn(txn1));

  // kDoNotKeepLogPolicy will do track min log
  ASSERT_EQ(dbimpl->TEST_FindMinLogContainingOutstandingPrep(), 0);

  delete txn1;
}

TEST_P(GaussdbTwoPhaseTxnFileTest, LongTermPreparedTxn) {
  DBImpl* dbimpl = static_cast_with_check<DBImpl>(db->GetRootDB());
  GaussdbTxnDB* gaussdb = static_cast_with_check<GaussdbTxnDB>(db);

  WriteOptions write_options;
  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;

  Transaction* txn1 = db->BeginTransaction(write_options, txn_options);
  GaussdbTxn* gaussdb_txn1 = static_cast_with_check<GaussdbTxn>(txn1);
  Xid xid1 = 1;
  ASSERT_OK(txn1->SetName(std::to_string(xid1)));

  size_t num_batches = 10;
  ASSERT_NO_FATAL_FAILURE(TxnWrite(txn1, 0, num_batches, ""));

  ASSERT_OK(txn1->Prepare());
  uint64_t prepare_log_num = gaussdb_txn1->GetPrepareLogNumber();

  // make wal switch
  ASSERT_OK(db->Flush(FlushOptions()));

  // kDoNotKeepLogPolicy will do track min log
  ASSERT_EQ(dbimpl->TEST_FindMinLogContainingOutstandingPrep(), 0);

  uint64_t ckpt_redo_log1 = dbimpl->TEST_LogfileNumber();
  ASSERT_EQ(dbimpl->MinLogNumberToKeep(), ckpt_redo_log1);
  ASSERT_GT(ckpt_redo_log1, prepare_log_num);

  ASSERT_OK(db->Checkpoint(&ckpt_redo_log1, {db->DefaultColumnFamily()}));

  auto two_phase_txns = gaussdb->Test_GetTwoPhaseTxns();
  ASSERT_EQ(two_phase_txns.size(), 1);

  std::vector<std::string> files;
  ASSERT_OK(gaussdb->Test_GetTwoPhaseTxnFiles(files));
  ASSERT_EQ(files.size(), 1);

  ASSERT_NO_FATAL_FAILURE(
      CheckTwoPhaseTxn(txn1, true, true, TwoPhaseTxnState::Prepared));

  std::string filename = TwoPhaseTxnManager::TwoPhaseFileName(xid1);
  std::string filepath = TwoPhaseTxnManager::TwoPhaseFilePath(dbname, filename);
  ASSERT_OK(env->FileExists(filepath));

  uint64_t file_time1 = 0;
  ASSERT_OK(env->GetFileModificationTime(filepath, &file_time1));

  // another writes to make wal switch
  Transaction* txn = db->BeginTransaction(write_options, txn_options);
  ASSERT_OK(txn->SetName("2"));
  ASSERT_NO_FATAL_FAILURE(TxnWrite(txn, num_batches, num_batches, ""));
  ASSERT_OK(txn->Prepare());
  ASSERT_OK(TxnCommit(txn));
  delete txn;

  // make wal switch
  ASSERT_OK(db->Flush(FlushOptions()));

  // second checkpoint
  uint64_t ckpt_redo_log2 = dbimpl->TEST_LogfileNumber();
  ASSERT_EQ(dbimpl->MinLogNumberToKeep(), ckpt_redo_log2);
  ASSERT_GT(ckpt_redo_log2, prepare_log_num);
  ASSERT_GT(ckpt_redo_log2, ckpt_redo_log1);

  ASSERT_OK(db->Checkpoint(&ckpt_redo_log2, {db->DefaultColumnFamily()}));

  ASSERT_NO_FATAL_FAILURE(
      CheckTwoPhaseTxn(txn1, true, true, TwoPhaseTxnState::Prepared));

  uint64_t file_time2 = 0;
  // file still exists and not change
  // -> second checkpoint do not write txn1 two phase file if it already on disk
  ASSERT_OK(env->FileExists(filepath));
  ASSERT_OK(env->GetFileModificationTime(filepath, &file_time2));

  ASSERT_EQ(file_time1, file_time2);

  // after txn commit, two phase handle is deleted
  two_phase_txns = gaussdb->Test_GetTwoPhaseTxns();
  ASSERT_EQ(two_phase_txns.size(), 1);

  ASSERT_OK(gaussdb->Test_GetTwoPhaseTxnFiles(files));
  ASSERT_EQ(files.size(), 1);

  // kDoNotKeepLogPolicy will do track min log
  ASSERT_EQ(dbimpl->TEST_FindMinLogContainingOutstandingPrep(), 0);

  // txn1 commit
  ASSERT_OK(TxnCommit(txn1));

  // after txn commit, two phase handle is deleted
  two_phase_txns = gaussdb->Test_GetTwoPhaseTxns();
  ASSERT_EQ(two_phase_txns.size(), 0);

  ASSERT_OK(gaussdb->Test_GetTwoPhaseTxnFiles(files));
  ASSERT_EQ(files.size(), 0);

  ASSERT_NO_FATAL_FAILURE(CheckTwoPhaseTxn(txn1));

  // kDoNotKeepLogPolicy will do track min log
  ASSERT_EQ(dbimpl->TEST_FindMinLogContainingOutstandingPrep(), 0);

  delete txn1;
}

TEST_P(GaussdbTwoPhaseTxnFileTest, OnlyWriteLessEqualThanRedo) {
  DBImpl* dbimpl = static_cast_with_check<DBImpl>(db->GetRootDB());
  GaussdbTxnDB* gaussdb = static_cast_with_check<GaussdbTxnDB>(db);

  WriteOptions write_options;
  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;

  Transaction* txn1 = db->BeginTransaction(write_options, txn_options);
  GaussdbTxn* gaussdb_txn1 = static_cast_with_check<GaussdbTxn>(txn1);
  Xid xid1 = 1;
  ASSERT_OK(txn1->SetName(std::to_string(xid1)));

  Transaction* txn2 = db->BeginTransaction(write_options, txn_options);
  GaussdbTxn* gaussdb_txn2 = static_cast_with_check<GaussdbTxn>(txn2);
  Xid xid2 = 2;
  ASSERT_OK(txn2->SetName(std::to_string(xid2)));

  size_t num_batches = 10;
  ASSERT_NO_FATAL_FAILURE(TxnWrite(txn1, 0, num_batches, ""));
  ASSERT_OK(txn1->Prepare());
  uint64_t prepare_log_num1 = gaussdb_txn1->GetPrepareLogNumber();

  // make wal switch
  ASSERT_OK(db->Flush(FlushOptions()));

  ASSERT_NO_FATAL_FAILURE(TxnWrite(txn2, num_batches, num_batches, ""));
  ASSERT_OK(txn2->Prepare());
  uint64_t prepare_log_num2 = gaussdb_txn2->GetPrepareLogNumber();

  ASSERT_GT(prepare_log_num2, prepare_log_num1);

  // kDoNotKeepLogPolicy will do track min log
  ASSERT_EQ(dbimpl->TEST_FindMinLogContainingOutstandingPrep(), 0);

  // txn1 prepare < checkpoint < txn2 prepare
  uint64_t ckpt_log_num = prepare_log_num1 + 1;
  ASSERT_OK(db->Checkpoint(&ckpt_log_num, {db->DefaultColumnFamily()}));

  auto two_phase_txns = gaussdb->Test_GetTwoPhaseTxns();
  ASSERT_EQ(two_phase_txns.size(), 2);

  std::vector<std::string> files;
  ASSERT_OK(gaussdb->Test_GetTwoPhaseTxnFiles(files));
  ASSERT_EQ(files.size(), 1);

  ASSERT_NO_FATAL_FAILURE(
      CheckTwoPhaseTxn(txn1, true, true, TwoPhaseTxnState::Prepared));
  ASSERT_NO_FATAL_FAILURE(
      CheckTwoPhaseTxn(txn2, true, false, TwoPhaseTxnState::Prepared));

  // txn1 prepare < txn2 prepare < checkpoint1
  ckpt_log_num = prepare_log_num2 + 1;
  ASSERT_OK(db->Checkpoint(&ckpt_log_num, {db->DefaultColumnFamily()}));

  two_phase_txns = gaussdb->Test_GetTwoPhaseTxns();
  ASSERT_EQ(two_phase_txns.size(), 2);

  ASSERT_OK(gaussdb->Test_GetTwoPhaseTxnFiles(files));
  ASSERT_EQ(files.size(), 2);

  ASSERT_NO_FATAL_FAILURE(
      CheckTwoPhaseTxn(txn1, true, true, TwoPhaseTxnState::Prepared));
  ASSERT_NO_FATAL_FAILURE(
      CheckTwoPhaseTxn(txn2, true, true, TwoPhaseTxnState::Prepared));

  // txn1 commit, txn2 rollback
  ASSERT_OK(TxnCommit(txn1));
  ASSERT_OK(txn2->Rollback());

  // after txn commit, two phase handle is deleted
  two_phase_txns = gaussdb->Test_GetTwoPhaseTxns();
  ASSERT_EQ(two_phase_txns.size(), 0);

  ASSERT_OK(gaussdb->Test_GetTwoPhaseTxnFiles(files));
  ASSERT_EQ(files.size(), 0);

  ASSERT_NO_FATAL_FAILURE(CheckTwoPhaseTxn(txn1));
  ASSERT_NO_FATAL_FAILURE(CheckTwoPhaseTxn(txn2));

  two_phase_txns = gaussdb->Test_GetTwoPhaseTxns();
  ASSERT_EQ(two_phase_txns.size(), 0);

  // two phase file is deleted
  ASSERT_OK(gaussdb->Test_GetTwoPhaseTxnFiles(files));
  ASSERT_EQ(files.size(), 0);

  // kDoNotKeepLogPolicy will do track min log
  ASSERT_EQ(dbimpl->TEST_FindMinLogContainingOutstandingPrep(), 0);

  delete txn1;
  delete txn2;
}

TEST_P(GaussdbTwoPhaseTxnFileTest, PrepareDelayCkpt) {
  // prepare thread           test thread
  //                          no delay
  // start
  // SetPreparing
  // syncpoint1
  //                          syncpoint2
  //                          check is preparing
  // set prepare log lsn
  // syncpoint3
  //                          syncpoint4
  //                          check is preparing
  //                          syncpoint5
  // syncpoint6
  // SetPrepared
  // end
  //                          check is prepared
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->LoadDependency(
      {{"After::TwoPhaseTxnHandle::SetPreparing", "PrepareDelayCkpt1"},
       {"PrepareDelayCkpt1", "After::TwoPhaseTxnHandle::SetPrepareLogLsn"},
       {"After::TwoPhaseTxnHandle::SetPrepareLogLsn", "PrepareDelayCkpt2"},
       {"PrepareDelayCkpt3", "Before::TwoPhaseTxnHandle::SetPrepared"}});
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->EnableProcessing();

  auto txn_prepare = [](Transaction* txn) { ASSERT_OK(txn->Prepare()); };

  DBImpl* dbimpl = static_cast_with_check<DBImpl>(db->GetRootDB());
  GaussdbTxnDB* gaussdb = static_cast_with_check<GaussdbTxnDB>(db);

  WriteOptions write_options;
  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;

  Transaction* txn1 = db->BeginTransaction(write_options, txn_options);
  GaussdbTxn* gaussdb_txn1 = static_cast_with_check<GaussdbTxn>(txn1);
  Xid xid1 = 1;
  ASSERT_OK(txn1->SetName(std::to_string(xid1)));

  size_t num_batches = 10;
  ASSERT_NO_FATAL_FAILURE(TxnWrite(txn1, 0, num_batches, ""));

  // ckpt_redo_log2 < txn prepare log < ckpt_redo_log1
  uint64_t ckpt_redo_log1 = dbimpl->TEST_GetCurrentLogNumber() + 1;
  auto delay_ckpt_xids = gaussdb->TEST_DelayCheckpointTxns(ckpt_redo_log1);
  ASSERT_TRUE(delay_ckpt_xids.empty());

  uint64_t ckpt_redo_log2 = ckpt_redo_log1 - 2;
  delay_ckpt_xids = gaussdb->TEST_DelayCheckpointTxns(ckpt_redo_log2);
  ASSERT_TRUE(delay_ckpt_xids.empty());

  ASSERT_NO_FATAL_FAILURE(CheckTwoPhaseTxn(txn1));

  auto two_phase_txns = gaussdb->Test_GetTwoPhaseTxns();
  ASSERT_EQ(two_phase_txns.size(), 0);

  std::vector<std::string> files;
  ASSERT_OK(gaussdb->Test_GetTwoPhaseTxnFiles(files));
  ASSERT_EQ(files.size(), 0);

  std::thread txn1_prepare(txn_prepare, txn1);

  TEST_SYNC_POINT("PrepareDelayCkpt1");

  // txn is preparing state, delay ckpt1
  delay_ckpt_xids = gaussdb->TEST_DelayCheckpointTxns(ckpt_redo_log1);
  ASSERT_EQ(delay_ckpt_xids.size(), 1);
  ASSERT_EQ(delay_ckpt_xids[0], xid1);

  ASSERT_NO_FATAL_FAILURE(
      CheckTwoPhaseTxn(txn1, true, false, TwoPhaseTxnState::Preparing));

  TEST_SYNC_POINT("PrepareDelayCkpt2");

  // txn is preparing state && prepare log = ckpt_redo_log1, delay ckpt1
  delay_ckpt_xids = gaussdb->TEST_DelayCheckpointTxns(ckpt_redo_log1);
  ASSERT_EQ(delay_ckpt_xids.size(), 1);
  ASSERT_EQ(delay_ckpt_xids[0], xid1);

  // txn is preparing state && prepare log > ckpt_redo_log2, no not delay ckpt2
  delay_ckpt_xids = gaussdb->TEST_DelayCheckpointTxns(ckpt_redo_log2);
  ASSERT_TRUE(delay_ckpt_xids.empty());

  ASSERT_NO_FATAL_FAILURE(
      CheckTwoPhaseTxn(txn1, true, false, TwoPhaseTxnState::Preparing));

  TEST_SYNC_POINT("PrepareDelayCkpt3");

  txn1_prepare.join();

  // txn is prepard state, no not delay ckpt
  delay_ckpt_xids = gaussdb->TEST_DelayCheckpointTxns(ckpt_redo_log1);
  ASSERT_TRUE(delay_ckpt_xids.empty());

  ASSERT_NO_FATAL_FAILURE(
      CheckTwoPhaseTxn(txn1, true, false, TwoPhaseTxnState::Prepared));

  uint64_t prepare_log_num1 = gaussdb_txn1->GetPrepareLogNumber();
  ASSERT_EQ(prepare_log_num1, ckpt_redo_log1 - 1);
  ASSERT_EQ(prepare_log_num1, ckpt_redo_log2 + 1);

  // txn1 prepare > ckpt_redo_log2
  ASSERT_OK(db->Checkpoint(&ckpt_redo_log2, {db->DefaultColumnFamily()}));

  two_phase_txns = gaussdb->Test_GetTwoPhaseTxns();
  ASSERT_EQ(two_phase_txns.size(), 1);

  ASSERT_OK(gaussdb->Test_GetTwoPhaseTxnFiles(files));
  ASSERT_EQ(files.size(), 0);

  ASSERT_NO_FATAL_FAILURE(
      CheckTwoPhaseTxn(txn1, true, false, TwoPhaseTxnState::Prepared));

  // txn1 prepare < ckpt_redo_log1
  ASSERT_OK(db->Checkpoint(&ckpt_redo_log1, {db->DefaultColumnFamily()}));

  two_phase_txns = gaussdb->Test_GetTwoPhaseTxns();
  ASSERT_EQ(two_phase_txns.size(), 1);

  ASSERT_OK(gaussdb->Test_GetTwoPhaseTxnFiles(files));
  ASSERT_EQ(files.size(), 1);

  ASSERT_NO_FATAL_FAILURE(
      CheckTwoPhaseTxn(txn1, true, true, TwoPhaseTxnState::Prepared));

  // kDoNotKeepLogPolicy will do track min log
  ASSERT_EQ(dbimpl->TEST_FindMinLogContainingOutstandingPrep(), 0);

  delete txn1;

  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->DisableProcessing();
}

TEST_P(GaussdbTwoPhaseTxnFileTest, CommitDelayCkpt) {
  // commit thread            test thread
  //                          no delay
  // start
  // SetCommitting
  // syncpoint1
  //                          syncpoint2
  //                          check is committing
  // set commit log lsn
  // syncpoint3
  //                          syncpoint4
  //                          check is committing
  //                          syncpoint5
  // syncpoint6
  // SetCommitted
  //
  // end
  //                          check is committed
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->LoadDependency(
      {{"After::TwoPhaseTxnHandle::SetCommitting", "CommitDelayCkpt1"},
       {"CommitDelayCkpt1", "After::TwoPhaseTxnHandle::SetCommitLogLsn"},
       {"After::TwoPhaseTxnHandle::SetCommitLogLsn", "CommitDelayCkpt2"},
       {"CommitDelayCkpt3", "Before::TwoPhaseTxnHandle::SetCommitted"}});
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->EnableProcessing();

  auto txn_commit = [](Transaction* txn, CommitSequenceNumber csn) {
    ASSERT_OK(txn->CommitWithCsn(csn));
  };

  DBImpl* dbimpl = static_cast_with_check<DBImpl>(db->GetRootDB());
  GaussdbTxnDB* gaussdb = static_cast_with_check<GaussdbTxnDB>(db);

  WriteOptions write_options;
  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;

  Transaction* txn1 = db->BeginTransaction(write_options, txn_options);
  GaussdbTxn* gaussdb_txn1 = static_cast_with_check<GaussdbTxn>(txn1);
  Xid xid1 = 1;
  ASSERT_OK(txn1->SetName(std::to_string(xid1)));

  size_t num_batches = 10;
  ASSERT_NO_FATAL_FAILURE(TxnWrite(txn1, 0, num_batches, ""));

  // make wal switch
  ASSERT_OK(db->Flush(FlushOptions()));

  ASSERT_OK(txn1->Prepare());
  uint64_t prepare_log_number = gaussdb_txn1->GetPrepareLogNumber();

  auto two_phase_txns = gaussdb->Test_GetTwoPhaseTxns();
  ASSERT_EQ(two_phase_txns.size(), 1);

  std::vector<std::string> files;
  ASSERT_OK(gaussdb->Test_GetTwoPhaseTxnFiles(files));
  ASSERT_EQ(files.size(), 0);

  ASSERT_NO_FATAL_FAILURE(
      CheckTwoPhaseTxn(txn1, true, false, TwoPhaseTxnState::Prepared));

  uint64_t ckpt_redo_log = prepare_log_number + 1;
  ASSERT_OK(db->Checkpoint(&ckpt_redo_log, {db->DefaultColumnFamily()}));

  two_phase_txns = gaussdb->Test_GetTwoPhaseTxns();
  ASSERT_EQ(two_phase_txns.size(), 1);

  ASSERT_OK(gaussdb->Test_GetTwoPhaseTxnFiles(files));
  ASSERT_EQ(files.size(), 1);

  ASSERT_NO_FATAL_FAILURE(
      CheckTwoPhaseTxn(txn1, true, true, TwoPhaseTxnState::Prepared));

  // ckpt_redo_log2 < commit_log_lsn < ckpt_redo_log1
  uint64_t ckpt_redo_log1 = dbimpl->TEST_GetCurrentLogNumber() + 1;
  ASSERT_GT(ckpt_redo_log1, prepare_log_number);
  uint64_t ckpt_redo_log2 = ckpt_redo_log1 - 2;

  // txn prepared, not delay ckpt
  auto delay_ckpt_xids = gaussdb->TEST_DelayCheckpointTxns(ckpt_redo_log1);
  ASSERT_TRUE(delay_ckpt_xids.empty());

  delay_ckpt_xids = gaussdb->TEST_DelayCheckpointTxns(ckpt_redo_log2);
  ASSERT_TRUE(delay_ckpt_xids.empty());

  ASSERT_NO_FATAL_FAILURE(
      CheckTwoPhaseTxn(txn1, true, true, TwoPhaseTxnState::Prepared));

  std::thread txn1_commit(txn_commit, txn1, GetNextCsn());

  TEST_SYNC_POINT("CommitDelayCkpt1");

  // txn is commiting state, delay ckpt1
  delay_ckpt_xids = gaussdb->TEST_DelayCheckpointTxns(ckpt_redo_log1);
  ASSERT_EQ(delay_ckpt_xids.size(), 1);
  ASSERT_EQ(delay_ckpt_xids[0], xid1);

  ASSERT_NO_FATAL_FAILURE(
      CheckTwoPhaseTxn(txn1, true, true, TwoPhaseTxnState::Committing));

  TEST_SYNC_POINT("CommitDelayCkpt2");

  // txn is committing state && commit log < ckpt_redo_log1, delay ckpt1
  delay_ckpt_xids = gaussdb->TEST_DelayCheckpointTxns(ckpt_redo_log1);
  ASSERT_EQ(delay_ckpt_xids.size(), 1);
  ASSERT_EQ(delay_ckpt_xids[0], xid1);

  // txn is committing state && commit log > ckpt_redo_log2, no not delay ckpt2
  delay_ckpt_xids = gaussdb->TEST_DelayCheckpointTxns(ckpt_redo_log2);
  ASSERT_TRUE(delay_ckpt_xids.empty());

  ASSERT_NO_FATAL_FAILURE(
      CheckTwoPhaseTxn(txn1, true, true, TwoPhaseTxnState::Committing));

  TEST_SYNC_POINT("CommitDelayCkpt3");

  txn1_commit.join();

  // txn is committed state, no not delay ckpt
  delay_ckpt_xids = gaussdb->TEST_DelayCheckpointTxns(ckpt_redo_log1);
  ASSERT_TRUE(delay_ckpt_xids.empty());

  ASSERT_NO_FATAL_FAILURE(CheckTwoPhaseTxn(txn1));

  // txn1 commit log > ckpt_redo_log2
  ASSERT_OK(db->Checkpoint(&ckpt_redo_log2, {db->DefaultColumnFamily()}));

  two_phase_txns = gaussdb->Test_GetTwoPhaseTxns();
  ASSERT_EQ(two_phase_txns.size(), 0);

  ASSERT_OK(gaussdb->Test_GetTwoPhaseTxnFiles(files));
  ASSERT_EQ(files.size(), 0);

  ASSERT_NO_FATAL_FAILURE(CheckTwoPhaseTxn(txn1));

  // txn1 commit log < ckpt_redo_log1
  ASSERT_OK(db->Checkpoint(&ckpt_redo_log1, {db->DefaultColumnFamily()}));

  two_phase_txns = gaussdb->Test_GetTwoPhaseTxns();
  ASSERT_EQ(two_phase_txns.size(), 0);

  ASSERT_OK(gaussdb->Test_GetTwoPhaseTxnFiles(files));
  ASSERT_EQ(files.size(), 0);

  ASSERT_NO_FATAL_FAILURE(CheckTwoPhaseTxn(txn1));

  // kDoNotKeepLogPolicy will do track min log
  ASSERT_EQ(dbimpl->TEST_FindMinLogContainingOutstandingPrep(), 0);

  delete txn1;

  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->DisableProcessing();
}

TEST_P(GaussdbTwoPhaseTxnFileTest, RollbackNotDelayCkpt) {
  // rollback thread          test thread
  //                          check is prepared
  //                          syncpoint1
  // syncpoint2
  // SetRollbacked
  // syncpoint3
  //                          check two_phase_handle is no nullptr
  //                          syncpoint4
  //                          check is rollbacked
  // syncpoint5
  // delete two phase
  // syncpoint6
  //                          syncpoint7
  //                          check two_phase_handle is nullptr
  // end
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->LoadDependency(
      {{"RollbackNotDelayCkpt1", "Before::TwoPhaseTxnHandle::SetRollbacked"},
       {"After::TwoPhaseTxnHandle::SetRollbacked", "RollbackNotDelayCkpt2"},
       {"RollbackNotDelayCkpt2", "Before::DeleteTwoPhaseTxn"},
       {"After::DeleteTwoPhaseTxn", "RollbackNotDelayCkpt3"}});
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->EnableProcessing();

  auto txn_rollback = [](Transaction* txn) { ASSERT_OK(txn->Rollback()); };

  DBImpl* dbimpl = static_cast_with_check<DBImpl>(db->GetRootDB());
  GaussdbTxnDB* gaussdb = static_cast_with_check<GaussdbTxnDB>(db);

  WriteOptions write_options;
  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;

  Transaction* txn1 = db->BeginTransaction(write_options, txn_options);
  GaussdbTxn* gaussdb_txn1 = static_cast_with_check<GaussdbTxn>(txn1);
  Xid xid1 = 1;
  ASSERT_OK(txn1->SetName(std::to_string(xid1)));

  size_t num_batches = 10;
  ASSERT_NO_FATAL_FAILURE(TxnWrite(txn1, 0, num_batches, ""));

  // make wal switch
  ASSERT_OK(db->Flush(FlushOptions()));

  ASSERT_OK(txn1->Prepare());
  uint64_t prepare_log_number = gaussdb_txn1->GetPrepareLogNumber();

  auto two_phase_txns = gaussdb->Test_GetTwoPhaseTxns();
  ASSERT_EQ(two_phase_txns.size(), 1);

  std::vector<std::string> files;
  ASSERT_OK(gaussdb->Test_GetTwoPhaseTxnFiles(files));
  ASSERT_EQ(files.size(), 0);

  ASSERT_NO_FATAL_FAILURE(
      CheckTwoPhaseTxn(txn1, true, false, TwoPhaseTxnState::Prepared));

  uint64_t ckpt_redo_log = prepare_log_number + 1;
  ASSERT_OK(db->Checkpoint(&ckpt_redo_log, {db->DefaultColumnFamily()}));

  two_phase_txns = gaussdb->Test_GetTwoPhaseTxns();
  ASSERT_EQ(two_phase_txns.size(), 1);

  ASSERT_OK(gaussdb->Test_GetTwoPhaseTxnFiles(files));
  ASSERT_EQ(files.size(), 1);

  ASSERT_NO_FATAL_FAILURE(
      CheckTwoPhaseTxn(txn1, true, true, TwoPhaseTxnState::Prepared));

  // rollback_log_lsn < ckpt_redo_log1
  uint64_t ckpt_redo_log1 = dbimpl->TEST_GetCurrentLogNumber() + 1;
  ASSERT_GT(ckpt_redo_log1, prepare_log_number);

  // txn prepared, not delay ckpt
  auto delay_ckpt_xids = gaussdb->TEST_DelayCheckpointTxns(ckpt_redo_log1);
  ASSERT_TRUE(delay_ckpt_xids.empty());

  ASSERT_NO_FATAL_FAILURE(
      CheckTwoPhaseTxn(txn1, true, true, TwoPhaseTxnState::Prepared));

  // rollback thread
  std::thread txn1_rollback(txn_rollback, txn1);

  // txn prepared, not delay ckpt
  delay_ckpt_xids = gaussdb->TEST_DelayCheckpointTxns(ckpt_redo_log1);
  ASSERT_TRUE(delay_ckpt_xids.empty());

  two_phase_txns = gaussdb->Test_GetTwoPhaseTxns();
  ASSERT_EQ(two_phase_txns.size(), 1);

  ASSERT_OK(gaussdb->Test_GetTwoPhaseTxnFiles(files));
  ASSERT_EQ(files.size(), 1);

  ASSERT_NO_FATAL_FAILURE(
      CheckTwoPhaseTxn(txn1, true, true, TwoPhaseTxnState::Prepared));

  TEST_SYNC_POINT("RollbackNotDelayCkpt1");

  delay_ckpt_xids = gaussdb->TEST_DelayCheckpointTxns(ckpt_redo_log1);
  ASSERT_TRUE(delay_ckpt_xids.empty());

  two_phase_txns = gaussdb->Test_GetTwoPhaseTxns();
  ASSERT_EQ(two_phase_txns.size(), 1);

  ASSERT_OK(gaussdb->Test_GetTwoPhaseTxnFiles(files));
  ASSERT_EQ(files.size(), 1);

  TEST_SYNC_POINT("RollbackNotDelayCkpt2");

  delay_ckpt_xids = gaussdb->TEST_DelayCheckpointTxns(ckpt_redo_log1);
  ASSERT_TRUE(delay_ckpt_xids.empty());

  // txn rollbacked, not delay ckpt
  delay_ckpt_xids = gaussdb->TEST_DelayCheckpointTxns(ckpt_redo_log1);
  ASSERT_TRUE(delay_ckpt_xids.empty());

  ASSERT_NO_FATAL_FAILURE(
      CheckTwoPhaseTxn(txn1, true, true, TwoPhaseTxnState::Rollbacked));

  TEST_SYNC_POINT("RollbackNotDelayCkpt3");

  two_phase_txns = gaussdb->Test_GetTwoPhaseTxns();
  ASSERT_EQ(two_phase_txns.size(), 0);

  ASSERT_OK(gaussdb->Test_GetTwoPhaseTxnFiles(files));
  ASSERT_EQ(files.size(), 0);

  ASSERT_NO_FATAL_FAILURE(CheckTwoPhaseTxn(txn1));

  txn1_rollback.join();

  // txn rollbacked, no not delay ckpt
  delay_ckpt_xids = gaussdb->TEST_DelayCheckpointTxns(ckpt_redo_log1);
  ASSERT_TRUE(delay_ckpt_xids.empty());

  two_phase_txns = gaussdb->Test_GetTwoPhaseTxns();
  ASSERT_EQ(two_phase_txns.size(), 0);

  ASSERT_OK(gaussdb->Test_GetTwoPhaseTxnFiles(files));
  ASSERT_EQ(files.size(), 0);

  ASSERT_NO_FATAL_FAILURE(CheckTwoPhaseTxn(txn1));

  // kDoNotKeepLogPolicy will do track min log
  ASSERT_EQ(dbimpl->TEST_FindMinLogContainingOutstandingPrep(), 0);

  delete txn1;
}

class GaussdbXlogApplyerTwoPhaseTxnFileTest
    : public GaussdbTwoPhaseTxnFileTest {
public:
  GaussdbXlogApplyerTwoPhaseTxnFileTest() {}

  virtual void SetUp() {
    ASSERT_NO_FATAL_FAILURE(PrepareXLogEnabledDB());

    ASSERT_OK(ReOpen());
  }

  void CheckTwoPhaseTxnForSlave(
      XlogApplyer* xlog_applyer, Xid xid, uint64_t prepare_log_number,
      const std::map<SequenceNumber, size_t>& prepare_seqs,
      bool handle_exists = false, bool file_exists = false,
      TwoPhaseTxnState state = TwoPhaseTxnState::Init) {
    XlogApplyerImpl* impl =
        static_cast_with_check<XlogApplyerImpl>(xlog_applyer);

    // check two phase handle
    auto two_phase_txns = impl->Test_GetTwoPhaseTxns();
    auto iter = two_phase_txns.find(xid);
    if (handle_exists) {
      ASSERT_NE(iter, two_phase_txns.end());
      TwoPhaseTxnHandle* handle = iter->second;
      ASSERT_NE(handle, nullptr);

      // test handle hold txn info
      ASSERT_EQ(handle->xid, xid);
      ASSERT_EQ(handle->state, state);
      ASSERT_EQ(handle->on_disk, file_exists);
      if (state != TwoPhaseTxnState::Preparing) {
        ASSERT_EQ(handle->prepare_log_lsn, prepare_log_number);
        ASSERT_EQ(handle->unprepare_seqs, prepare_seqs);
      }
    } else {
      ASSERT_EQ(iter, two_phase_txns.end());
    }

    // check two phase file
    std::string filename = TwoPhaseTxnManager::TwoPhaseFileName(xid);
    std::vector<std::string> files;
    ASSERT_OK(impl->Test_GetTwoPhaseTxnFiles(files));
    std::string filepath =
        TwoPhaseTxnManager::TwoPhaseFilePath(impl->GetDbName(), filename);
    if (file_exists) {
      ASSERT_TRUE(std::find(files.begin(), files.end(), filename) !=
                  files.end());
      ASSERT_NO_FATAL_FAILURE(
          CheckTwoPhaseFile(xid, prepare_log_number, prepare_seqs));
    } else {
      ASSERT_TRUE(std::find(files.begin(), files.end(), filename) ==
                  files.end());
      ASSERT_TRUE(env->FileExists(filepath).IsNotFound());
    }
  }
};

INSTANTIATE_TEST_CASE_P(GaussdbXlogApplyerTwoPhaseTxnFileTest,
                        GaussdbXlogApplyerTwoPhaseTxnFileTest,
                        ::testing::Bool());

TEST_P(GaussdbXlogApplyerTwoPhaseTxnFileTest, Checkpoint) {
  GaussdbTxnDB* gaussdb = static_cast_with_check<GaussdbTxnDB>(db);

  // xlog apply recover manifest file and csnlog to mock slave behaviour
  std::string slave_dir = dbname + "-slave";
  options.env = Env::Default();
  XlogApplyer* xlog_applyer = nullptr;
  ASSERT_OK(XlogApplyer::Open(options, slave_dir, &xlog_applyer));

  // save an export of those ordinary SST files to mock shared sst
  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;
  Xid xid = 1;
  Transaction* txn = db->BeginTransaction(WriteOptions(), txn_options);
  GaussdbTxn* gaussdb_txn = dynamic_cast<GaussdbTxn*>(txn);
  ASSERT_OK(txn->SetName(std::to_string(xid)));

  int num_batches = 10;
  ASSERT_NO_FATAL_FAILURE(TxnWrite(txn, 0, num_batches, ""));
  ASSERT_OK(txn->Prepare());
  uint64_t prepare_log_number = gaussdb_txn->GetPrepareLogNumber();
  auto prepare_seqs = gaussdb_txn->TEST_GetUnpreparedSequenceNumbers();

  auto two_phase_txns = gaussdb->Test_GetTwoPhaseTxns();
  ASSERT_EQ(two_phase_txns.size(), 1);

  std::vector<std::string> files;
  ASSERT_OK(gaussdb->Test_GetTwoPhaseTxnFiles(files));
  ASSERT_EQ(files.size(), 0);

  ASSERT_NO_FATAL_FAILURE(
      CheckTwoPhaseTxn(txn, true, false, TwoPhaseTxnState::Prepared));

  uint64_t ckpt_redo_log = prepare_log_number + 1;
  ASSERT_OK(db->Checkpoint(&ckpt_redo_log, {db->DefaultColumnFamily()}));

  ASSERT_OK(gaussdb->Test_GetTwoPhaseTxnFiles(files));
  ASSERT_EQ(files.size(), 1);

  ASSERT_NO_FATAL_FAILURE(
      CheckTwoPhaseTxn(txn, true, true, TwoPhaseTxnState::Prepared));

  // make all data stored in ss
  ASSERT_OK(db->Flush(FlushOptions()));

  ASSERT_OK(gaussdb_txn->TEST_Crash());
  
  ASSERT_OK(db->Close());
  delete db;
  db = nullptr;

  ASSERT_NO_FATAL_FAILURE(CopySST(slave_dir));

  // slave apply
  for (auto& log : xlog.log_datas) {
    ASSERT_OK(xlog_applyer->ApplyXlog(log.xlog_db_id, log.log_type,
                                      log.log_data.data(), log.log_data.size(),
                                      log.log_number));
  }

  XlogApplyerImpl *impl = static_cast_with_check<XlogApplyerImpl>(xlog_applyer);

  two_phase_txns = impl->Test_GetTwoPhaseTxns();
  ASSERT_EQ(two_phase_txns.size(), 1);

  ASSERT_OK(impl->Test_GetTwoPhaseTxnFiles(files));
  ASSERT_EQ(files.size(), 0);

  ASSERT_NO_FATAL_FAILURE(CheckTwoPhaseTxnForSlave(
      xlog_applyer, xid, prepare_log_number, prepare_seqs, true, false,
      TwoPhaseTxnState::Prepared));

  xlog_applyer->Checkpoint(&ckpt_redo_log);

  ASSERT_OK(impl->Test_GetTwoPhaseTxnFiles(files));
  ASSERT_EQ(files.size(), 1);

  ASSERT_NO_FATAL_FAILURE(CheckTwoPhaseTxnForSlave(
      xlog_applyer, xid, prepare_log_number, prepare_seqs, true, true,
      TwoPhaseTxnState::Prepared));

  ASSERT_OK(xlog_applyer->Close());
  delete xlog_applyer;
  xlog_applyer = nullptr;

  // reopen xlog applyer to test recover
  ASSERT_OK(XlogApplyer::Open(options, slave_dir, &xlog_applyer));

  impl = static_cast_with_check<XlogApplyerImpl>(xlog_applyer);

  two_phase_txns = impl->Test_GetTwoPhaseTxns();
  ASSERT_EQ(two_phase_txns.size(), 1);

  ASSERT_OK(impl->Test_GetTwoPhaseTxnFiles(files));
  ASSERT_EQ(files.size(), 1);

  ASSERT_NO_FATAL_FAILURE(CheckTwoPhaseTxnForSlave(
      xlog_applyer, xid, prepare_log_number, prepare_seqs, true, true,
      TwoPhaseTxnState::Prepared));

  ASSERT_OK(xlog_applyer->Close());
  delete xlog_applyer;
  xlog_applyer = nullptr;

  // all data and meta applyed, no need to recover wal
  ClearRecoveryStream();

  // make recover from streams pass
  recovery_stream->push(StreamMsg(kMsgTypeTerminate));

  options.avoid_manifest_update_during_recovery = true;
  options.disable_auto_compactions = true;
  // pull up rocksdb from slave dir
  dbname = slave_dir;
  DisallowXlogWrite();
  ASSERT_OK(ReOpenNoDelete());
  AllowXlogWrite();

  // can not begin txn, because there is recoverd prepared txns
  ASSERT_EQ(db->BeginTransaction(WriteOptions(), txn_options), nullptr);

  DBImpl *dbimpl = static_cast_with_check<DBImpl>(db->GetRootDB());
  gaussdb = static_cast_with_check<GaussdbTxnDB>(db);

  auto prepared_trans = db->GetAllRecoveredPreparedTransactions();
  ASSERT_EQ(prepared_trans.size(), 1);

  two_phase_txns = gaussdb->Test_GetTwoPhaseTxns();
  ASSERT_EQ(two_phase_txns.size(), 1);

  ASSERT_OK(gaussdb->Test_GetTwoPhaseTxnFiles(files));
  ASSERT_EQ(files.size(), 1);

  // kDoNotKeepLogPolicy will do track min log
  ASSERT_EQ(dbimpl->TEST_FindMinLogContainingOutstandingPrep(), 0);

  txn = prepared_trans[0];
  ASSERT_EQ(txn->GetName(), std::to_string(xid));
  ASSERT_NO_FATAL_FAILURE(
      CheckTwoPhaseTxn(txn, true, true, TwoPhaseTxnState::Prepared));

  // txn commit
  ASSERT_OK(TxnCommit(txn));

  // after txn commit, two phase handle is deleted
  two_phase_txns = gaussdb->Test_GetTwoPhaseTxns();
  ASSERT_EQ(two_phase_txns.size(), 0);

  ASSERT_OK(gaussdb->Test_GetTwoPhaseTxnFiles(files));
  ASSERT_EQ(files.size(), 0);

  ASSERT_NO_FATAL_FAILURE(CheckTwoPhaseTxn(txn));

  // kDoNotKeepLogPolicy will do track min log
  ASSERT_EQ(dbimpl->TEST_FindMinLogContainingOutstandingPrep(), 0);

  ASSERT_NO_FATAL_FAILURE(ReadCheck(num_batches, GetCurrentCsn(), true, ""));
}

TEST_P(GaussdbTxnTest, CustomizeThreadSystem) {
  class CountThreadSystem : public ThreadSystemWrapper {
  public: 
    CountThreadSystem(std::shared_ptr<ThreadSystem> base) :
     ThreadSystemWrapper(base) {}

    const char* Name() const override { return "countts"; };

    void Schedule(void (*function)(void* arg), void* arg,
                        Env::Priority pri = Env::Priority::LOW, void* tag = nullptr,
                        void (*unschedFunction)(void* arg) = nullptr) override {
      schedule_times.fetch_add(1);
      target_->Schedule(function, arg, pri, tag, unschedFunction);
    }

    uint64_t GetScheduleTimes() {
      return schedule_times;
    }
  private:
    std::atomic<uint64_t> schedule_times{0};
  };

  auto ts = new CountThreadSystem(ThreadSystem::Default());
  auto env = NewCompositeEnv(std::shared_ptr<ThreadSystem>(ts));
  options.env = env.get();

  ASSERT_OK(ReOpen());

  TransactionOptions txn_options;
  txn_options.write_batch_flush_threshold = 1;

  Xid xid = 1;
  size_t num_batches = 1;
  ASSERT_NO_FATAL_FAILURE(TxnWrite(txn_options, num_batches, xid, "", false));

  ASSERT_OK(db->Flush(FlushOptions()));

  ASSERT_GE(ts->GetScheduleTimes(), 1);

  ASSERT_OK(db->Close());
  delete db;
  db = nullptr;
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
