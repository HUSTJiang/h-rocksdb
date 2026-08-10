#include "utilities/transactions/gaussdb/utils/all_versions_iterator_impl.h"

#include <algorithm>
#include <cstring>
#include <limits>
#include <string>
#include <utility>
#include <vector>

#include "db/column_family.h"
#include "db/dbformat.h"
#include "db/hash_compaction_util.h"
#include "db/hash_index_iterator.h"

namespace ROCKSDB_NAMESPACE {

namespace {

bool MatchesRawPrefix(const Slice& key, const Slice& prefix) {
  return key.size() >= prefix.size() &&
         std::memcmp(key.data(), prefix.data(), prefix.size()) == 0;
}

class LogicalHashAllVersionsIterator final : public InternalIterator {
 public:
  LogicalHashAllVersionsIterator(InternalIterator* physical_iter,
                                 const Comparator* logical_comparator)
      : logical_comparator_(logical_comparator) {
    assert(physical_iter != nullptr);
    assert(logical_comparator_ != nullptr);

    for (physical_iter->SeekToFirst(); physical_iter->Valid();
         physical_iter->Next()) {
      if (!physical_iter->PrepareValue()) {
        break;
      }
      ParsedInternalKey parsed;
      status_ = ParseInternalKey(physical_iter->key(), &parsed, true);
      if (!status_.ok()) {
        break;
      }
      if (!HashKeyAdapter::IsValidStoredUserKey(parsed.user_key)) {
        status_ = Status::Corruption(
            "hash index all-version iterator encountered an invalid hash "
            "prefix");
        break;
      }
      records_.push_back(
          {physical_iter->key().ToString(), physical_iter->value().ToString()});
    }
    if (status_.ok()) {
      status_ = physical_iter->status();
    }
    physical_iter->~InternalIterator();

    if (!status_.ok()) {
      records_.clear();
      return;
    }
    std::sort(records_.begin(), records_.end(),
              [this](const Record& lhs, const Record& rhs) {
                return CompareKeys(lhs.key, rhs.key) < 0;
              });
  }

  bool Valid() const override {
    return status_.ok() && index_ < records_.size();
  }

  void SeekToFirst() override { index_ = 0; }

  void SeekToLast() override {
    index_ = records_.empty() ? records_.size() : records_.size() - 1;
  }

  void Seek(const Slice& target) override {
    index_ = LowerBound(target);
  }

  void SeekForPrev(const Slice& target) override {
    index_ = LowerBound(target);
    if (index_ == records_.size()) {
      SeekToLast();
    } else if (CompareKeys(records_[index_].key, target) != 0) {
      if (index_ == 0) {
        index_ = records_.size();
      } else {
        --index_;
      }
    }
  }

  void Next() override {
    assert(Valid());
    ++index_;
  }

  void Prev() override {
    assert(Valid());
    index_ = index_ == 0 ? records_.size() : index_ - 1;
  }

  Slice key() const override {
    assert(Valid());
    return records_[index_].key;
  }

  Slice value() const override {
    assert(Valid());
    return records_[index_].value;
  }

  Status status() const override { return status_; }

 private:
  struct Record {
    std::string key;
    std::string value;
  };

  int CompareKeys(const Slice& lhs, const Slice& rhs) const {
    ParsedInternalKey lhs_key;
    ParsedInternalKey rhs_key;
    const Status lhs_status = ParseInternalKey(lhs, &lhs_key, false);
    const Status rhs_status = ParseInternalKey(rhs, &rhs_key, false);
    assert(lhs_status.ok());
    assert(rhs_status.ok());
    assert(HashKeyAdapter::IsValidStoredUserKey(lhs_key.user_key));
    assert(HashKeyAdapter::IsValidStoredUserKey(rhs_key.user_key));

    const Slice lhs_logical =
        HashKeyAdapter::StripStoredUserKey(lhs_key.user_key);
    const Slice rhs_logical =
        HashKeyAdapter::StripStoredUserKey(rhs_key.user_key);
    int cmp = logical_comparator_->Compare(lhs_logical, rhs_logical);
    if (cmp != 0) {
      return cmp;
    }
    cmp = BytewiseComparator()->Compare(lhs_logical, rhs_logical);
    if (cmp != 0) {
      return cmp;
    }
    if (lhs_key.sequence != rhs_key.sequence) {
      return lhs_key.sequence > rhs_key.sequence ? -1 : 1;
    }
    if (lhs_key.type != rhs_key.type) {
      return lhs_key.type > rhs_key.type ? -1 : 1;
    }
    return 0;
  }

  size_t LowerBound(const Slice& target) const {
    const auto it = std::lower_bound(
        records_.begin(), records_.end(), target,
        [this](const Record& record, const Slice& key) {
          return CompareKeys(record.key, key) < 0;
        });
    return static_cast<size_t>(it - records_.begin());
  }

  const Comparator* logical_comparator_;
  std::vector<Record> records_;
  size_t index_ = std::numeric_limits<size_t>::max();
  Status status_;
};

}  // namespace

AllVersionsIterator* NewErrorAllVersionsIterator(const Status& status) {
  return new EmptyAllVersionsIterator(status);
}

AllVersionsIteratorImplBase::AllVersionsIteratorImplBase(
    GaussdbTxnDB* gaussdb, ColumnFamilyHandle* cfh,
    const ReadOptions* read_options)
    : gaussdb_(gaussdb),
      oldest_lsn_(gaussdb->GetOldestSequenceNumber()),
      iterate_lower_bound_(read_options->iterate_lower_bound),
      iterate_upper_bound_(read_options->iterate_upper_bound),
      physical_read_options_(*read_options) {
  assert(oldest_lsn_ != kMaxSequenceNumber);

  DBImpl* db_impl_ = static_cast_with_check<DBImpl>(gaussdb->GetRootDB());
  auto* cfh_impl = static_cast_with_check<ColumnFamilyHandleImpl>(cfh);
  auto* cfd = cfh_impl->cfd();
  hash_index_ = UsesHashCompaction(cfd);
  // The underlying iterator consumes internal physical keys. Hash mode wraps
  // it below with a logical-order materializing iterator so GaussDB sees the
  // same key ordering as the native path; the physical key is retained for
  // version parsing and hash-prefix validation.
  ucmp_ = cfd->user_comparator();
  // Range bounds are expressed in logical user-key space. In hash mode the
  // physical comparator expects a four-byte hash prefix, so using it for an
  // already stripped key compares unrelated bytes as the prefix.
  logical_ucmp_ = cfd->logical_user_comparator();
  ts_size_ = ucmp_->timestamp_size();
  if (hash_index_) {
    physical_read_options_ =
        MakeHashIndexPhysicalReadOptions(*read_options, cfd);
  }

  iter_ = db_impl_->NewInternalIterator(physical_read_options_, &arena_,
                                        kMaxSequenceNumber, cfh);
  if (hash_index_) {
    void* memory =
        arena_.AllocateAligned(sizeof(LogicalHashAllVersionsIterator));
    iter_ = new (memory)
        LogicalHashAllVersionsIterator(iter_, logical_ucmp_);
  }
}

AllVersionsIteratorImplBase::~AllVersionsIteratorImplBase() {
  if (iter_ != nullptr) {
    iter_->~InternalIterator();
    iter_ = nullptr;
  }
  gaussdb_ = nullptr;
  ucmp_ = nullptr;
  logical_ucmp_ = nullptr;
  oldest_lsn_ = kMinUnCommittedSeq;
}

bool AllVersionsIteratorImplBase::Valid() const {
  return !is_out_of_bound_ && iter_ && iter_->Valid();
}

void AllVersionsIteratorImplBase::SeekToFirst() {
  if (!iter_) {
    return;
  }
  is_out_of_bound_ = false;
  ClearBeforeSeek();

  if (iterate_lower_bound_ && !hash_index_) {
    InternalKey ikey;
    ikey.SetMinPossibleForUserKey(*iterate_lower_bound_);
    iter_->Seek(ikey.Encode());
  } else {
    // Hash Index CF keys are ordered by [hash prefix, logical key].  A
    // logical prefix may occur in every physical partition, so no single
    // physical seek can implement the native lower-bound semantics.
    iter_->SeekToFirst();
  }

  FindValid();
}

void AllVersionsIteratorImplBase::Next() {
  if (!iter_) {
    return;
  }

  assert(iter_->Valid());
  iter_->Next();
  FindValid();
}

VersionEntry AllVersionsIteratorImplBase::Entry() const { return entry_; }

Status AllVersionsIteratorImplBase::status() const {
  if (!status_.ok()) {
    return status_;
  }

  if (iter_) {
    return iter_->status();
  }
  return Status::Aborted("iterator is null");
}

void AllVersionsIteratorImplBase::StripTimestampFromUserKey() {
  // Make sure entry.key does not include user-defined timestamp.
  if (ts_size_ > 0) {
    entry_.key =
        ROCKSDB_NAMESPACE::StripTimestampFromUserKey(entry_.key, ts_size_);
  }
}

AllVersionsIteratorForDelta::AllVersionsIteratorForDelta(
    GaussdbTxnDB* gaussdb, ColumnFamilyHandle* cfh,
    const ReadOptions* read_options)
    : AllVersionsIteratorImplBase(gaussdb, cfh, read_options) {}

AllVersionsIteratorForDelta::~AllVersionsIteratorForDelta() {}

void AllVersionsIteratorForDelta::FindValid() {
  for (; iter_->Valid(); iter_->Next()) {
    ParsedInternalKey ikey;
    status_ = ParseInternalKey(iter_->key(), &ikey, true);
    if (!status_.ok()) {
      return;
    }

    if (hash_index_ && !HashKeyAdapter::IsValidStoredUserKey(ikey.user_key)) {
      status_ = Status::Corruption(
          "hash index all-version iterator encountered an invalid hash prefix");
      return;
    }
    const Slice logical_user_key =
        hash_index_ ? HashKeyAdapter::StripStoredUserKey(ikey.user_key)
                    : ikey.user_key;
    if (hash_index_ && iterate_upper_bound_ &&
        logical_ucmp_->CompareWithoutTimestamp(
            logical_user_key, /*a_has_ts=*/false, *iterate_upper_bound_,
            /*b_has_ts=*/false) >= 0) {
      // Physical hash order is unrelated to the logical key order, so the
      // physical iterator cannot enforce this bound. Keep scanning for later
      // hash partitions while filtering this entry here.
      continue;
    }
    if (iterate_lower_bound_) {
      if (!hash_index_) {
        // Preserve the native AllVersionsForDelta behavior for every ordinary
        // CF. OBS uses iterate_lower_bound as a raw key prefix for this API.
        if (!MatchesRawPrefix(logical_user_key, *iterate_lower_bound_)) {
          is_out_of_bound_ = true;
          return;
        }
      } else {
        // A hash Index CF is physically ordered by [hash prefix, logical
        // key]. A logical prefix may occur in every physical partition, so no
        // single physical seek can implement this bound. Scan all physical
        // partitions and apply the logical prefix filter here. This branch is
        // deliberately hash-only; ordinary CFs retain the native exact-key
        // behavior above.
        if (!MatchesRawPrefix(logical_user_key, *iterate_lower_bound_)) {
          continue;
        }
      }
    }

    CommitSequenceNumber csn = kInvalidCsn;
    status_ = gaussdb_->GetCommitSeqeunceNumber(ikey.sequence, csn);
    if (!status_.ok()) {
      return;
    }

    if (!CSNIsValid(csn)) {
      if (hash_index_) {
        status_ = Status::Corruption(
            "hash index all-version iterator encountered an invalid CSN");
        return;
      }
      assert(false);
      status_ = Status::Aborted("get invalid csn");
      return;
    }

    if (CSNIsAborted(csn)) {
      // ignore aborted
      continue;
    }

    CommitSequenceNumber lastDeleteCsn = COMMITSEQNO_INVALID;
    CommitSequenceNumber currentCsn = COMMITSEQNO_INVALID;
    if (!last_valid_user_key_.empty()) {
      int cmp = logical_ucmp_->Compare(
          Slice(last_valid_user_key_.data(), last_valid_user_key_.length()),
          logical_user_key);
      if (cmp == 0) {
        cmp = BytewiseComparator()->Compare(
            Slice(last_valid_user_key_), logical_user_key);
      }
      if (cmp == 0) {
        lastDeleteCsn = last_delete_csn_;
      } else {
        if (cmp > 0) {
          status_ = Status::Corruption(
              "all-version iterator order is not monotonic");
          return;
        }
        assert(cmp < 0);
        ClearBeforeSeek();
      }
    }

    if (ikey.type == kTypeDeletion || ikey.type == kTypeSingleDeletion) {
      if (ikey.sequence == 0) {
        currentCsn = COMMITSEQNO_FROZEN;
      } else {
        currentCsn = csn;
      }
      KeepLastValidKey(ikey, logical_user_key, currentCsn);
      // ignore delete
      continue;
    }

    entry_.key = logical_user_key;
    StripTimestampFromUserKey();
    entry_.value = iter_->value();
    if (ikey.sequence == 0) {
      entry_.xmin = COMMITSEQNO_FROZEN;
      entry_.xmin_type = SequenceType::CSN;
    } else if (COMMITSEQNO_IS_XID_IN_PROGRESS(csn)) {
      entry_.xmin = UnpackXidInProgress(csn);
      entry_.xmin_type = SequenceType::XID;
    } else if (COMMITSEQNO_IS_COMMITTING(csn)) {
      entry_.xmin = UnpackXidCommitInProgress(csn);
      entry_.xmin_type = SequenceType::XID;
    } else if (COMMITSEQNO_IS_COMMITTED(csn)) {
      entry_.xmin = GetCSN(csn);
      entry_.xmin_type = SequenceType::CSN;
    } else {
      continue;
    }

    if (lastDeleteCsn == COMMITSEQNO_INVALID) {
      entry_.xmax = COMMITSEQNO_INVALID;
      entry_.xmax_type = SequenceType::UNKNOWN;
    } else if (COMMITSEQNO_IS_XID_IN_PROGRESS(lastDeleteCsn)) {
      entry_.xmax = UnpackXidInProgress(lastDeleteCsn);
      entry_.xmax_type = SequenceType::XID;
    } else if (COMMITSEQNO_IS_COMMITTING(lastDeleteCsn)) {
      entry_.xmax = UnpackXidCommitInProgress(lastDeleteCsn);
      entry_.xmax_type = SequenceType::XID;
    } else if (COMMITSEQNO_IS_COMMITTED(lastDeleteCsn)) {
      entry_.xmax = GetCSN(lastDeleteCsn);
      entry_.xmax_type = SequenceType::CSN;
    } else {
      entry_.xmax = COMMITSEQNO_INVALID;
      entry_.xmax_type = SequenceType::UNKNOWN;
    }

    return;
  }
}

void AllVersionsIteratorForDelta::ClearBeforeSeek() {
  last_valid_key_.clear();
  last_valid_user_key_.clear();
  last_delete_csn_ = COMMITSEQNO_INVALID;
}

void AllVersionsIteratorForDelta::KeepLastValidKey(
    const ParsedInternalKey& key, const Slice& logical_user_key,
    const CommitSequenceNumber& csn) {
  last_valid_key_ = key;
  last_valid_user_key_ = logical_user_key.ToString();
  last_delete_csn_ = csn;
}
}// namespace ROCKSDB_NAMESPACE
