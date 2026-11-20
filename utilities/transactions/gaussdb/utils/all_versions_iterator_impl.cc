#include "utilities/transactions/gaussdb/utils/all_versions_iterator_impl.h"

#include <algorithm>

#include "db/dbformat.h"
#include "db/delta_read_lease.h"
#include "db/version_set.h"
#include "test_util/sync_point.h"

namespace ROCKSDB_NAMESPACE {

AllVersionsIterator* NewErrorAllVersionsIterator(const Status& status) {
  return new EmptyAllVersionsIterator(status);
}

AllVersionsIteratorImplBase::AllVersionsIteratorImplBase(
    GaussdbTxnDB* gaussdb, ColumnFamilyHandle* cfh,
    const ReadOptions* read_options, bool index_path)
    : gaussdb_(gaussdb),
      read_options_(*read_options),
      iterate_lower_bound_(read_options_.iterate_lower_bound),
      iterate_upper_bound_(read_options_.iterate_upper_bound) {
  DBImpl* db_impl_ = static_cast_with_check<DBImpl>(gaussdb->GetRootDB());
  DeltaReadLease delta_read(db_impl_->DeltaPayloadReadGate(cfh));
  if (index_path) {
    ucmp_ = cfh->GetComparator();
    TEST_SYNC_POINT("IndexIterator::DirectComparator");
  } else {
    oldest_lsn_ = gaussdb->GetOldestSequenceNumber();
    assert(oldest_lsn_ != kMaxSequenceNumber);
    ucmp_ = cfh->GetComparator();
    if (cfh->GetName() == "delta" && db_impl_->DeltaPayloadReadGate(cfh)) {
      delta_scan_cf_ = cfh->GetID();
    }
  }
  ts_size_ = ucmp_->timestamp_size();

  const auto& options = db_impl_->immutable_db_options();
  const bool cf_cleanup =
      ts_size_ == 0 &&
      ((index_path &&
        ((cfh->GetName() == "index" &&
          options.enable_index_cf_acceleration) ||
         (cfh->GetName() == "cudesc" &&
          options.enable_cudesc_cf_acceleration))) ||
       (!index_path && cfh->GetName() == "delta" &&
        options.enable_delta_cf_acceleration));
  if (cf_cleanup && iterate_lower_bound_ && !read_options_.tailing) {
    pending_view_ = db_impl_->CaptureCFReadView(
        cfh, &arena_, read_options_, &pending_view_cleanup_);
    return;
  }
  iter_ = db_impl_->NewInternalIterator(read_options_, &arena_,
                                        kMaxSequenceNumber, cfh, false,
                                        cf_cleanup);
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
  if (pending_view_ && !iter_) {
    auto* db = static_cast_with_check<DBImpl>(gaussdb_->GetRootDB());
    LookupKey target(*iterate_lower_bound_, kMaxSequenceNumber);
    // Recheck the current bound and mutable table on every seek. An empty
    // probe must not cache absence across later writes or bound changes.
    if (db->CFReadViewIsPastEnd(pending_view_, target, read_options_)) {
      is_out_of_bound_ = false;
      ClearBeforeSeek();
      return;
    }
    // Use the exact view captured at construction, even after flush or drop.
    iter_ = db->NewInternalIterator(
        read_options_, pending_view_->current->cfd(), pending_view_->Ref(),
        &arena_, kMaxSequenceNumber, false, nullptr, true);
  }
  if (!iter_) {
    return;
  }
  is_out_of_bound_ = false;
  ClearBeforeSeek();

  if (iterate_lower_bound_) {
    IterKey ikey;
    ikey.SetInternalKey(*iterate_lower_bound_, kMaxSequenceNumber,
                        kValueTypeForSeek);
    iter_->Seek(ikey.GetInternalKey());
  } else {
    iter_->SeekToFirst();
  }

  FindValid();
  if (delta_scan_cf_ != 0 && iterate_lower_bound_ != nullptr &&
      iterate_lower_bound_->size() == 16 && Valid() &&
      entry_.key.size() == 28 && entry_.key.starts_with(*iterate_lower_bound_)) {
    auto* db = static_cast_with_check<DBImpl>(gaussdb_->GetRootDB());
    db->PreviewDeltaRetirement(delta_scan_cf_, *iterate_lower_bound_);
  }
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
  if (pending_view_) return Status::OK();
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
    : AllVersionsIteratorImplBase(gaussdb, cfh, read_options, index_path) {
  if (cfh->GetName() == "delta") {
    auto* db = static_cast_with_check<DBImpl>(gaussdb->GetRootDB());
    cache_versions_ = db->immutable_db_options().enable_delta_cf_acceleration;
  }
}

AllVersionsIteratorForDelta::~AllVersionsIteratorForDelta() {}

void AllVersionsIteratorForDelta::FindValid() {
  if (!cache_versions_) return FindValidBaseline();
  FindValidImpl<false>();
}

void AllVersionsIteratorForDelta::FindValidBaseline() {
  for (; iter_->Valid(); iter_->Next()) {
    ParsedInternalKey ikey;
    status_ = ParseInternalKey(iter_->key(), &ikey, true);
    if (!status_.ok()) {
      return;
    }

    if (iterate_lower_bound_ &&
        memcmp(ikey.user_key.data(), iterate_lower_bound_->data(), iterate_lower_bound_->size()) != 0) {
      is_out_of_bound_ = true;
      return;
    }

    CommitSequenceNumber csn = kInvalidCsn;
    status_ = gaussdb_->GetCommitSeqeunceNumber(ikey.sequence, csn);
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
    if (!last_valid_user_key_.empty()) {
      int cmp = ucmp_->Compare(
          Slice(last_valid_user_key_.data(), last_valid_user_key_.length()),
          ikey.user_key);
      if (cmp == 0) {
        lastDeleteCsn = last_delete_csn_;
      } else {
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
      KeepLastValidKey(ikey, currentCsn);
      // ignore delete
      continue;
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



void AllVersionsIteratorForIndex::FindValid() { FindValidImpl<true>(); }

Status AllVersionsIteratorForDelta::GetCommitSeqeunceNumber(
    SequenceNumber sequence, CommitSequenceNumber* csn) {
  if (!cache_versions_) {
    return gaussdb_->GetCommitSeqeunceNumber(sequence, *csn);
  }
  if (LookupVersion(sequence, csn)) {
    return Status::OK();
  }
  uint64_t publish_id = 0;
  SequenceNumber span_first = sequence, span_last = sequence;
  if (gaussdb_->LookupPublishedVersionSpan(sequence, csn, &publish_id,
                                           &span_first, &span_last)) {
    RememberVersion(sequence, *csn, publish_id, span_first, span_last);
    return Status::OK();
  }
  Status status = gaussdb_->GetCommitSeqeunceNumber(sequence, *csn);
  if (status.ok()) RememberVersion(sequence, *csn);
  return status;
}

bool AllVersionsIteratorForDelta::IsReusableVersion(
    CommitSequenceNumber csn) {
  return CSNIsAborted(csn) || CSNIsCommitted(csn);
}

bool AllVersionsIteratorForDelta::LookupVersion(
    SequenceNumber sequence, CommitSequenceNumber* csn) const {
  if (cached_terminal_csn_valid_ && cached_terminal_sequence_ == sequence) {
    *csn = cached_terminal_csn_;
    return true;
  }
  for (size_t i = 0; i < version_span_count_; ++i) {
    const auto& span = version_spans_[i];
    if (sequence >= span.first && sequence <= span.last) {
      *csn = span.csn;
      return true;
    }
  }
  return false;
}

void AllVersionsIteratorForDelta::RememberVersion(SequenceNumber sequence,
                                                   CommitSequenceNumber csn,
                                                   uint64_t publish_id,
                                                   SequenceNumber span_first,
                                                   SequenceNumber span_last) {
  if (!CSNIsValid(csn) || !IsReusableVersion(csn)) return;
  if (span_first > sequence || span_last < sequence) {
    span_first = span_last = sequence;
  }
  cached_terminal_sequence_ = sequence;
  cached_terminal_csn_ = csn;
  cached_terminal_csn_valid_ = true;
  for (size_t i = 0; i < version_span_count_; ++i) {
    auto& span = version_spans_[i];
    const bool new_starts_near =
        span_first <= span.last ||
        (span.last != kMaxSequenceNumber && span_first == span.last + 1);
    const bool old_starts_near =
        span.first <= span_last ||
        (span_last != kMaxSequenceNumber && span.first == span_last + 1);
    const bool adjacent_or_overlapping = new_starts_near && old_starts_near;
    if (span.csn == csn && span.publish_id == publish_id &&
        adjacent_or_overlapping) {
      span.first = std::min(span.first, span_first);
      span.last = std::max(span.last, span_last);
      return;
    }
  }
  version_spans_[next_version_span_] = {span_first, span_last, csn, publish_id};
  version_span_count_ = std::min(version_span_count_ + 1, version_spans_.size());
  next_version_span_ = (next_version_span_ + 1) % version_spans_.size();
}

void AllVersionsIteratorForDelta::SetVersionEntryState(
    CommitSequenceNumber csn, bool xmin) {
  if (csn == COMMITSEQNO_INVALID) {
    if (xmin) {
      entry_.xmin = COMMITSEQNO_INVALID;
      entry_.xmin_type = SequenceType::UNKNOWN;
    } else {
      entry_.xmax = COMMITSEQNO_INVALID;
      entry_.xmax_type = SequenceType::UNKNOWN;
    }
  } else if (CSNIsAborted(csn)) {
    if (xmin) {
      entry_.xmin = COMMITSEQNO_INVALID;
      entry_.xmin_type = SequenceType::UNKNOWN;
    } else {
      entry_.xmax = COMMITSEQNO_INVALID;
      entry_.xmax_type = SequenceType::UNKNOWN;
    }
  } else if (CSNIsFrozen(csn) || CSNIsCommitted(csn)) {
    if (xmin) {
      entry_.xmin = CSNIsFrozen(csn) ? COMMITSEQNO_FROZEN : GetCSN(csn);
      entry_.xmin_type = SequenceType::CSN;
    } else {
      entry_.xmax = CSNIsFrozen(csn) ? COMMITSEQNO_FROZEN : GetCSN(csn);
      entry_.xmax_type = SequenceType::CSN;
    }
  } else if ((csn & COMMITSEQNO_XID_INPROGRESS) ==
             COMMITSEQNO_XID_INPROGRESS) {
    if (xmin) {
      entry_.xmin = UnpackXidInProgress(csn);
      entry_.xmin_type = SequenceType::XID;
    } else {
      entry_.xmax = UnpackXidInProgress(csn);
      entry_.xmax_type = SequenceType::XID;
    }
  } else if (CSNIsCommitting(csn)) {
    if (xmin) {
      entry_.xmin = UnpackXidCommitInProgress(csn);
      entry_.xmin_type = SequenceType::XID;
    } else {
      entry_.xmax = UnpackXidCommitInProgress(csn);
      entry_.xmax_type = SequenceType::XID;
    }
  } else if (xmin) {
    entry_.xmin = COMMITSEQNO_INVALID;
    entry_.xmin_type = SequenceType::UNKNOWN;
  } else {
    entry_.xmax = COMMITSEQNO_INVALID;
    entry_.xmax_type = SequenceType::UNKNOWN;
  }
}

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

    if (iterate_lower_bound_) {
      // Compare up to the shorter length to avoid buffer over-read
      size_t min_len = std::min(ikey.user_key.size(), iterate_lower_bound_->size());
      int cmp = memcmp(ikey.user_key.data(), iterate_lower_bound_->data(), min_len);
      if (cmp != 0) {
        // Prefix differs, definitely out of bound
        is_out_of_bound_ = true;
        return;
      }
      // Prefix matches up to min_len
      if (ikey.user_key.size() < iterate_lower_bound_->size()) {
        // Current key is shorter with matching prefix, e.g. "ab" < "abc"
        // This should not happen after Seek, but handle it safely
        is_out_of_bound_ = true;
        return;
      }
    }

    // Walk the actual ordered history. A version's xmax is the nearest
    // subsequent non-aborted deletion. A CU-wide/latest consume lookup can
    // instead select a later delete after a rewrite, changing upper-layer
    // XID/CSN visibility and merge decisions.
    CommitSequenceNumber csn = kInvalidCsn;
    status_ = GetCommitSeqeunceNumber(ikey.sequence, &csn);
    if (!status_.ok()) return;
    if (!CSNIsValid(csn)) {
      assert(false);
      status_ = Status::Aborted("get invalid csn");
      return;
    }
    if (CSNIsAborted(csn)) continue;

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
        last_delete_sequence_ = ikey.sequence;
        saved_exact_lower = exact_lower;
      } else {
        KeepLastValidKey(ikey, currentCsn);
      }
      // ignore delete
      continue;
    }

    entry_.key = ikey.user_key;
    StripTimestampFromUserKey();
    entry_.value = iter_->value();
    if (ikey.sequence == 0)
      SetVersionEntryState(COMMITSEQNO_FROZEN, true);
    else if (csn == COMMITSEQNO_INPROGRESS)
      continue;
    else
      SetVersionEntryState(csn, true);

    if (lastDeleteCsn == COMMITSEQNO_INVALID) {
      entry_.xmax = COMMITSEQNO_INVALID;
      entry_.xmax_type = SequenceType::UNKNOWN;
    } else {
      SetVersionEntryState(lastDeleteCsn, false);
    }

    return;
  }
}

void AllVersionsIteratorForDelta::ClearBeforeSeek() {
  last_valid_key_.clear();
  last_valid_user_key_.clear();
  last_delete_csn_ = COMMITSEQNO_INVALID;
  last_delete_sequence_ = 0;
}

void AllVersionsIteratorForDelta::KeepLastValidKey(
    const ParsedInternalKey& key, const CommitSequenceNumber& csn) {
  last_valid_key_ = key;
  last_valid_user_key_.assign(key.user_key.data(), key.user_key.size());
  last_delete_csn_ = csn;
  last_delete_sequence_ = key.sequence;
}

void AllVersionsIteratorForIndex::ClearBeforeSeek() {
  last_valid_user_key_.clear();
  last_delete_csn_ = COMMITSEQNO_INVALID;
  last_delete_sequence_ = 0;
}
}  // namespace ROCKSDB_NAMESPACE
