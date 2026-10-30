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
  InternalIterator* iter_{nullptr};
  uint64_t ts_size_{0};
  const Comparator* ucmp_{nullptr};
  const Slice* iterate_lower_bound_{nullptr};
  const Slice* iterate_upper_bound_{nullptr};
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

 protected:
  struct VersionSpan {
    SequenceNumber first = 0;
    SequenceNumber last = 0;
    CommitSequenceNumber csn = kInvalidCsn;
    uint64_t publish_id = 0;
    bool valid = false;
  };
  struct ConsumeSpanHint {
    std::array<char, 16> cu{};
    std::array<char, 8> event{};
    SequenceNumber sequence = 0;
    uint32_t first = 0;
    uint32_t last = 0;
    bool valid = false;
  };

  void FindValid() override;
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
  SequenceNumber cached_terminal_sequence_ = 0;
  CommitSequenceNumber cached_terminal_csn_ = kInvalidCsn;
  bool cached_terminal_csn_valid_ = false;
  // Bounded shared descriptions for observed terminal sequence spans. This
  // remains iterator-local and never records in-flight transaction state.
  std::array<VersionSpan, 8> version_spans_{};
  size_t next_version_span_ = 0;
  // A direct consume span encountered by the ordered source iterator also
  // covers later keys in its interval. Reusing it avoids one exact history
  // lookup per Put while retaining the source iterator's Version lifetime.
  ConsumeSpanHint consume_span_hint_;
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
