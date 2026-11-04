#include "utilities/transactions/gaussdb/utils/all_versions_iterator_impl.h"

#include "db/dbformat.h"
#include "delta/delta_key.h"
#include "test_util/sync_point.h"

namespace ROCKSDB_NAMESPACE {

AllVersionsIterator* NewErrorAllVersionsIterator(const Status& status) {
  return new EmptyAllVersionsIterator(status);
}

AllVersionsIteratorImplBase::AllVersionsIteratorImplBase(
    GaussdbTxnDB* gaussdb, ColumnFamilyHandle* cfh,
    const ReadOptions* read_options, bool index_path, bool lower_is_prefix)
    : gaussdb_(gaussdb),
      iterate_lower_bound_(read_options->iterate_lower_bound),
      iterate_upper_bound_(read_options->iterate_upper_bound) {
  DBImpl* db_impl_ = static_cast_with_check<DBImpl>(gaussdb->GetRootDB());
  if (index_path) {
    ucmp_ = cfh->GetComparator();
    TEST_SYNC_POINT("IndexIterator::DirectComparator");
  } else {
    oldest_lsn_ = gaussdb->GetOldestSequenceNumber();
    assert(oldest_lsn_ != kMaxSequenceNumber);
    ucmp_ = db_impl_->GetOptions(cfh).comparator;
  }
  ts_size_ = ucmp_->timestamp_size();

  // SST iterators retain a reference to ReadOptions; own the adjusted copy.
  internal_read_options_ = *read_options;
  // FindValid in the Delta specialization already stops on prefix mismatch.
  // Push that existing boundary down to SST/GDCT iterator construction; do
  // not infer a CU boundary for ordinary unbounded RocksDB iterators.
  if (lower_is_prefix && ucmp_ == BytewiseComparator() && ts_size_ == 0 &&
      iterate_lower_bound_ && !iterate_lower_bound_->empty()) {
    prefix_upper_storage_ = iterate_lower_bound_->ToString();
    while (!prefix_upper_storage_.empty() &&
           static_cast<unsigned char>(prefix_upper_storage_.back()) == 255) {
      prefix_upper_storage_.pop_back();
    }
    if (!prefix_upper_storage_.empty()) {
      prefix_upper_storage_.back() = static_cast<char>(
          static_cast<unsigned char>(prefix_upper_storage_.back()) + 1);
      prefix_upper_slice_ = Slice(prefix_upper_storage_);
      if (!iterate_upper_bound_ ||
          prefix_upper_slice_.compare(*iterate_upper_bound_) < 0) {
        internal_read_options_.iterate_upper_bound = &prefix_upper_slice_;
      }
    }
  }
  iter_ = db_impl_->NewInternalIterator(internal_read_options_, &arena_,
                                       kMaxSequenceNumber, cfh);
}

AllVersionsIteratorImplBase::~AllVersionsIteratorImplBase() {
  if (iter_ != nullptr) {
    iter_->~InternalIterator();
    iter_ = nullptr;
  }
  gaussdb_ = nullptr;
  ucmp_ = nullptr;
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

  if (iterate_lower_bound_) {
    InternalKey ikey;
    ikey.SetMinPossibleForUserKey(*iterate_lower_bound_);
    iter_->Seek(ikey.Encode());
  } else {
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
    const ReadOptions* read_options, bool index_path)
    // Delta's lower bound is a prefix. Keep index's mutable bounds unchanged.
    : AllVersionsIteratorImplBase(gaussdb, cfh, read_options, index_path,
                                  !index_path),
      terminal_csn_cache_(!index_path && !gaussdb->IsSecondary() &&
                                 IsDeltaColumnFamilyName(cfh->GetName())
                              ? new TerminalCSNCache
                              : nullptr) {}

AllVersionsIteratorForDelta::~AllVersionsIteratorForDelta() {}

void AllVersionsIteratorForDelta::FindValid() { FindValidImpl<false>(); }

void AllVersionsIteratorForIndex::FindValid() { FindValidImpl<true>(); }

template <bool IndexPath>
void AllVersionsIteratorForDelta::FindValidImpl() {
  // This proof lasts only for this invocation: clients may change the bound
  // before a reseek. It is derived from the prefix check already below.
  bool saved_exact_lower = false;
  for (; iter_->Valid(); iter_->Next()) {
    ParsedInternalKey ikey;
    status_ = ParseInternalKey(iter_->key(), &ikey, true);
    if (!status_.ok()) {
      return;
    }

    if ((iterate_lower_bound_ &&
         (ikey.user_key.size() < iterate_lower_bound_->size() ||
          memcmp(ikey.user_key.data(), iterate_lower_bound_->data(),
                 iterate_lower_bound_->size()) != 0)) ||
        (iterate_upper_bound_ &&
         ucmp_->Compare(ikey.user_key, *iterate_upper_bound_) >= 0)) {
      is_out_of_bound_ = true;
      return;
    }

    CommitSequenceNumber csn = kInvalidCsn;
    if constexpr (IndexPath) {
      status_ = gaussdb_->GetCommitSeqeunceNumber(ikey.sequence, csn);
    } else {
      if (!terminal_csn_cache_ ||
          !terminal_csn_cache_->Lookup(ikey.sequence, &csn)) {
        status_ = gaussdb_->GetCommitSeqeunceNumber(ikey.sequence, csn);
        if (status_.ok() && terminal_csn_cache_)
          terminal_csn_cache_->Insert(ikey.sequence, csn);
      }
    }
    if (!status_.ok()) {
      return;
    }

    if (!CSNIsValid(csn)) {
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
    const bool exact_lower =
        IndexPath && iterate_lower_bound_ != nullptr &&
        ikey.user_key.size() == iterate_lower_bound_->size();
    bool same_user_key = false;
    if (!last_valid_user_key_.empty()) {
      int cmp = saved_exact_lower && exact_lower
                    ? 0
                    : ucmp_->Compare(Slice(last_valid_user_key_.data(),
                                           last_valid_user_key_.length()),
                                     ikey.user_key);
      if (cmp == 0) {
        same_user_key = true;
        lastDeleteCsn = last_delete_csn_;
      } else {
        assert(cmp < 0);
        ClearBeforeSeek();
        saved_exact_lower = false;
      }
    }

    if (ikey.type == kTypeDeletion || ikey.type == kTypeSingleDeletion) {
      if (ikey.sequence == 0) {
        currentCsn = COMMITSEQNO_FROZEN;
      } else {
        currentCsn = csn;
      }
      // Comparator equality alone is not a byte-identity proof. Retain the
      // original spelling unless the existing lower-bound check proved it.
      if constexpr (IndexPath) {
        if (!(same_user_key && saved_exact_lower && exact_lower)) {
          last_valid_user_key_.assign(ikey.user_key.data(),
                                      ikey.user_key.size());
        }
        last_delete_csn_ = currentCsn;
        saved_exact_lower = exact_lower;
      } else {
        KeepLastValidKey(ikey, currentCsn);
      }
      // ignore delete
      continue;
    }

    // Preserve Delta merge's scan boundary inputs without changing the new
    // xmin/xmax version-entry representation used by the mainline iterator.
    max_visible_lsn_ = std::max(max_visible_lsn_, ikey.sequence);
    if (COMMITSEQNO_IS_COMMITTED(csn)) {
      max_visible_csn_ = std::max<uint64_t>(max_visible_csn_, GetCSN(csn));
    }

    entry_.key = ikey.user_key;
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
  max_visible_lsn_ = 0;
  max_visible_csn_ = 0;
}

void AllVersionsIteratorForDelta::KeepLastValidKey(
    const ParsedInternalKey& key, const CommitSequenceNumber& csn) {
  last_valid_key_ = key;
  last_valid_user_key_ = key.user_key.ToString();
  last_delete_csn_ = csn;
}

void AllVersionsIteratorForIndex::ClearBeforeSeek() {
  last_valid_user_key_.clear();
  last_delete_csn_ = COMMITSEQNO_INVALID;
  max_visible_lsn_ = 0;
  max_visible_csn_ = 0;
}
}  // namespace ROCKSDB_NAMESPACE
