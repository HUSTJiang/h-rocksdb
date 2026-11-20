#include <array>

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
                              bool index_path = false);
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
  uint32_t delta_scan_cf_ = 0;
  InternalIterator* iter_{nullptr};
  uint64_t ts_size_{0};
  const Comparator* ucmp_{nullptr};
  // SST child iterators retain a reference to these options. Keep the value
  // alive through their destruction; bound Slice objects remain caller-owned.
  const ReadOptions read_options_;
  const Slice* iterate_lower_bound_{nullptr};
  const Slice* iterate_upper_bound_{nullptr};
  Arena arena_;
  // Release the captured view before its arena and owned ReadOptions. Never
  // retain the caller's ReadOptions, including during deferred materialization.
  Cleanable pending_view_cleanup_;
  SuperVersion* pending_view_ = nullptr;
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

 protected:
  struct VersionSpan {
    SequenceNumber first;
    SequenceNumber last;
    CommitSequenceNumber csn;
    uint64_t publish_id;
  };
  void FindValid() override;
  void FindValidBaseline();
  void ClearBeforeSeek() override;
  void KeepLastValidKey(const ParsedInternalKey& key, const Xid& xid);
  Status GetCommitSeqeunceNumber(SequenceNumber sequence,
                                 CommitSequenceNumber* csn);
  void RememberVersion(SequenceNumber sequence, CommitSequenceNumber csn,
                       uint64_t publish_id = 0,
                       SequenceNumber span_first = 0,
                       SequenceNumber span_last = 0);
  bool LookupVersion(SequenceNumber sequence, CommitSequenceNumber* csn) const;
  static bool IsReusableVersion(CommitSequenceNumber csn);
  void SetVersionEntryState(CommitSequenceNumber csn, bool xmin);
  template <bool IndexPath>
  void FindValidImpl();

 protected:
  // last_valid_key_.user_key is only valid before next Next()
  // so keep last valid user key to a string
  ParsedInternalKey last_valid_key_;
  CommitSequenceNumber last_delete_csn_;
  std::string last_valid_user_key_;
  SequenceNumber last_delete_sequence_ = 0;
  bool cache_versions_ = true;
  SequenceNumber cached_terminal_sequence_ = 0;
  CommitSequenceNumber cached_terminal_csn_ = kInvalidCsn;
  bool cached_terminal_csn_valid_ = false;
  // Bounded shared descriptions for observed terminal sequence spans. This
  // remains iterator-local and never records in-flight transaction state.
  // Only [0, version_span_count_) has been initialized. Empty uniqueness
  // probes do not need to clear the entire cache on every construction.
  std::array<VersionSpan, 8> version_spans_;
  size_t version_span_count_ = 0;
  size_t next_version_span_ = 0;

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
