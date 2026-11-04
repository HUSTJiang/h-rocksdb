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
                              const ReadOptions* read_options,
                              bool index_path = false,
                              bool lower_is_prefix = false);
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
  std::string prefix_upper_storage_;
  Slice prefix_upper_slice_;
  ReadOptions internal_read_options_;
  Arena arena_;
  VersionEntry entry_;
  Status status_;
  bool is_out_of_bound_ = false;
};

class AllVersionsIteratorForDelta : public AllVersionsIteratorImplBase {
 public:
  AllVersionsIteratorForDelta(GaussdbTxnDB* gaussdb, ColumnFamilyHandle* cfh,
                              const ReadOptions* read_options,
                              bool index_path = false);
  // No copying allowed
  AllVersionsIteratorForDelta(const AllVersionsIteratorForDelta&) = delete;
  void operator=(const AllVersionsIteratorForDelta&) = delete;

  ~AllVersionsIteratorForDelta() override;

  // Delta merge uses these scan results to build a barrier that protects the
  // rows observed by this iterator invocation.
  SequenceNumber GetMaxVisibleLsn() const { return max_visible_lsn_; }
  uint64_t GetMaxVisibleCsn() const { return max_visible_csn_; }

 protected:
  void FindValid() override;
  void ClearBeforeSeek() override;
  void KeepLastValidKey(const ParsedInternalKey& key, const Xid& xid);
  template <bool IndexPath>
  void FindValidImpl();

 protected:
  // last_valid_key_.user_key is only valid before next Next()
  // so keep last valid user key to a string
  ParsedInternalKey last_valid_key_;
  CommitSequenceNumber last_delete_csn_;
  std::string last_valid_user_key_;
  SequenceNumber max_visible_lsn_ = 0;
  uint64_t max_visible_csn_ = 0;
  std::unique_ptr<TerminalCSNCache> terminal_csn_cache_;
};

// Reuse the exact same version algorithm, selected once by CF identity. No
// per-version index checks or extra state are added to Delta's hot loop.
class AllVersionsIteratorForIndex final : public AllVersionsIteratorForDelta {
 public:
  AllVersionsIteratorForIndex(GaussdbTxnDB* db, ColumnFamilyHandle* cf,
                              const ReadOptions* ro)
      : AllVersionsIteratorForDelta(db, cf, ro, true) {}

 private:
  void FindValid() override;
  void ClearBeforeSeek() override;
};

}  // namespace ROCKSDB_NAMESPACE
