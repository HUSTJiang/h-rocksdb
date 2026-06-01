#include "rocksdb/gaussdb/all_versions_iterator.h"
#include "utilities/transactions/gaussdb/gaussdb_txn_db.h"

namespace ROCKSDB_NAMESPACE {

class EmptyAllVersionsIterator : public AllVersionsIterator {
 public:
  explicit EmptyAllVersionsIterator(const Status& s) : status_(s) {}

  bool Valid() const override { return false; }

  void SeekToFirst() override {}

  void Next() override { assert(false); }

  VersionEntry Entry() const override {
    assert(false);
    return Entry();
  }

  Status status() const override { return status_; }

 private:
  Status status_;
};

AllVersionsIterator* NewErrorAllVersionsIterator(const Status& status);

class AllVersionsIteratorImplBase : public AllVersionsIterator {
 public:
  AllVersionsIteratorImplBase(GaussdbTxnDB* gaussdb, ColumnFamilyHandle* cfh,
                              const ReadOptions* read_options);
  // No copying allowed
  AllVersionsIteratorImplBase(const AllVersionsIteratorImplBase&) = delete;
  void operator=(const AllVersionsIteratorImplBase&) = delete;

  ~AllVersionsIteratorImplBase() override;

  bool Valid() const override;

  void SeekToFirst() override;

  void Next() override;

  VersionEntry Entry() const override;

  Status status() const override;

 protected:
  virtual void FindValid() = 0;
  virtual void ClearBeforeSeek() = 0;

  void StripTimestampFromUserKey();

 protected:
  GaussdbTxnDB* gaussdb_{nullptr};
  SequenceNumber oldest_lsn_{kMinUnCommittedSeq};
  InternalIterator* iter_{nullptr};
  uint64_t ts_size_{0};
  const Comparator* ucmp_{nullptr};
  const Slice* iterate_lower_bound_{nullptr};
  const Slice* iterate_upper_bound_{nullptr};
  Arena arena_;
  VersionEntry entry_;
  Status status_;
};

class AllVersionsIteratorForCUDesc : public AllVersionsIteratorImplBase {
 public:
  AllVersionsIteratorForCUDesc(GaussdbTxnDB* gaussdb, ColumnFamilyHandle* cfh,
                               const ReadOptions* read_options);
  // No copying allowed
  AllVersionsIteratorForCUDesc(const AllVersionsIteratorForCUDesc&) = delete;
  void operator=(const AllVersionsIteratorForCUDesc&) = delete;

  ~AllVersionsIteratorForCUDesc() override;

 private:
  void FindValid() override;
  void ClearBeforeSeek() override;
  void KeepLastValidKey(const ParsedInternalKey &key);

 private:
  // last_valid_key_.user_key is only valid before next Next()
  // so keep last valid user key to a string
  ParsedInternalKey last_valid_key_;
  std::string last_valid_user_key_;
};

class AllVersionsIteratorForDelta : public AllVersionsIteratorImplBase {
 public:
  AllVersionsIteratorForDelta(GaussdbTxnDB* gaussdb, ColumnFamilyHandle* cfh,
                              const ReadOptions* read_options);
  // No copying allowed
  AllVersionsIteratorForDelta(const AllVersionsIteratorForDelta&) = delete;
  void operator=(const AllVersionsIteratorForDelta&) = delete;

  ~AllVersionsIteratorForDelta() override;

  // for delta HUST
  // GDCT barrier tracking: max LSN and CSN of visible rows returned.
  SequenceNumber GetMaxVisibleLsn() const { return max_visible_lsn_; }
  uint64_t GetMaxVisibleCsn() const { return max_visible_csn_; }

 private:
  void FindValid() override;
  void ClearBeforeSeek() override;
  void KeepLastValidKey(const ParsedInternalKey& key, const CommitSequenceNumber& csn);

 private:
  ParsedInternalKey last_valid_key_;
  CommitSequenceNumber last_delete_csn_;
  std::string last_valid_user_key_;

  // for delta HUST
  // Track max visible LSN and CSN for GDCT barrier.
  SequenceNumber max_visible_lsn_ = 0;
  uint64_t max_visible_csn_ = 0;
};

}  // namespace ROCKSDB_NAMESPACE