//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include <functional>
#include <string>
#include <vector>

#include "db/delta_l0.h"
#include "rocksdb/gaussdb/xlog_applyer.h"
#include "rocksdb/utilities/transaction_db.h"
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

    std::vector<ColumnFamilyDescriptor> cfs;
    cfs.emplace_back(kDefaultColumnFamilyName, ColumnFamilyOptions(options));
    cfs.emplace_back("delta", ColumnFamilyOptions(options));

    ASSERT_OK(TransactionDB::Open(options, txn_db_options, dbname, cfs,
                                  &handles_, &db));
    ASSERT_EQ(handles_.size(), 2U);
    delta_cf_ = handles_[1];
  }

  CommitSequenceNumber GetCurrentCsn() const { return csn_.load(); }

  Status TxnSetSnapshot(Transaction* txn) {
    return txn->SetCsnForValidation(GetCurrentCsn());
  }

  ReadOptions GetReadOptions() const {
    ReadOptions read_options;
    read_options.snapshot_csn = GetCurrentCsn();
    Xid xmin = oldest_xid_getter_.GetOldestXid();
    read_options.xmin = xmin == kInvalidXid ? 1 : xmin;
    return read_options;
  }

  MockOldestXidGetter oldest_xid_getter_;
  MockXlog xlog_;
  std::atomic<CommitSequenceNumber> csn_;
  std::vector<ColumnFamilyHandle*> handles_;
  ColumnFamilyHandle* delta_cf_ = nullptr;
};

TEST_F(GDCTTxnTest, IteratorUsesPendingBarrierForSelfReadDelete) {
  const std::string key = MakeDeltaKey(1, 1, 42, 7, 1);

  Transaction* txn = db->BeginTransaction(WriteOptions(), TransactionOptions());
  ASSERT_NE(txn, nullptr);

  ASSERT_OK(txn->Put(delta_cf_, key, "old-value"));
  ASSERT_OK(txn->FlushWriteBufferToDB());
  ASSERT_OK(TxnSetSnapshot(txn));

  ReadOptions roptions = GetReadOptions();
  roptions.snapshot_csn = txn->GetValidationCsn();

  ASSERT_OK(txn->Delete(delta_cf_, key));
  ASSERT_OK(txn->FlushWriteBufferToDB());

  std::string value;
  Status s = txn->Get(roptions, delta_cf_, key, &value);
  ASSERT_TRUE(s.IsNotFound()) << s.ToString();

  Iterator* iter = txn->GetIterator(roptions, delta_cf_);
  ASSERT_NE(iter, nullptr);
  iter->Seek(key);
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
  delete iter;

  ASSERT_OK(txn->Rollback());
  delete txn;
}

}  // namespace

}  // namespace ROCKSDB_NAMESPACE
