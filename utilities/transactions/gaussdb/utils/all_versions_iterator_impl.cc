#include "utilities/transactions/gaussdb/utils/all_versions_iterator_impl.h"

#include <algorithm>

#include "db/dbformat.h"
#include "test_util/sync_point.h"

namespace ROCKSDB_NAMESPACE {

AllVersionsIterator* NewErrorAllVersionsIterator(const Status& status) {
  return new EmptyAllVersionsIterator(status);
}

AllVersionsIteratorImplBase::AllVersionsIteratorImplBase(
    GaussdbTxnDB* gaussdb, ColumnFamilyHandle* cfh,
    const ReadOptions* read_options, bool index_path)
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
    ucmp_ = cfh->GetComparator();
  }
  ts_size_ = ucmp_->timestamp_size();

  iter_ = db_impl_->NewInternalIterator(*read_options, &arena_,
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
    : AllVersionsIteratorImplBase(gaussdb, cfh, read_options, index_path) {}

AllVersionsIteratorForDelta::~AllVersionsIteratorForDelta() {}

void AllVersionsIteratorForDelta::FindValid() { FindValidImpl<false>(); }

void AllVersionsIteratorForIndex::FindValid() { FindValidImpl<true>(); }

Status AllVersionsIteratorForDelta::GetCommitSeqeunceNumber(
    SequenceNumber sequence, CommitSequenceNumber* csn) {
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
  for (const auto& span : version_spans_) {
    if (span.valid && sequence >= span.first && sequence <= span.last) {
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
  for (auto& span : version_spans_) {
    if (!span.valid) continue;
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
  version_spans_[next_version_span_] = {span_first, span_last, csn, publish_id,
                                        true};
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

    bool direct_consume_delete = false;
    if (ikey.type == kTypeDeletion && ikey.sequence != 0 &&
        ikey.user_key.size() == 28) {
      MemTableRep::ConsumeSpan span;
      if (iter_->GetCurrentConsumeSpan(&span) &&
          span.sequence == ikey.sequence &&
          memcmp(span.cu.data(), ikey.user_key.data(), span.cu.size()) == 0 &&
          memcmp(span.event.data(), ikey.user_key.data() + 20,
                 span.event.size()) == 0) {
        uint32_t offset = 0;
        for (unsigned n = 0; n < 4; ++n)
          offset = (offset << 8) | uint8_t(ikey.user_key[16 + n]);
        direct_consume_delete = span.first <= offset && offset <= span.last;
        if (direct_consume_delete) {
          const bool hint_covers_key =
              consume_span_hint_.valid &&
              memcmp(consume_span_hint_.cu.data(), span.cu.data(),
                     span.cu.size()) == 0 &&
              memcmp(consume_span_hint_.event.data(), span.event.data(),
                     span.event.size()) == 0 &&
              offset >= consume_span_hint_.first &&
              offset <= consume_span_hint_.last;
          if (!hint_covers_key ||
              span.sequence > consume_span_hint_.sequence) {
            consume_span_hint_.cu = span.cu;
            consume_span_hint_.event = span.event;
            consume_span_hint_.sequence = span.sequence;
            consume_span_hint_.first = span.first;
            consume_span_hint_.last = span.last;
            consume_span_hint_.valid = true;
          }
        }
      }
      if (!direct_consume_delete) {
        SequenceNumber exact_sequence = 0;
        bool found = false;
        status_ = iter_->GetLatestConsumeSequence(
            ikey.user_key, ikey.sequence - 1, ikey.sequence, &exact_sequence,
            &found);
        if (!status_.ok()) return;
        direct_consume_delete = found && exact_sequence == ikey.sequence;
      }
    }

    CommitSequenceNumber csn = kInvalidCsn;
    if (!direct_consume_delete) {
      status_ = GetCommitSeqeunceNumber(ikey.sequence, &csn);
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
      if (direct_consume_delete) {
        // The exact history is consumed at the Put version below; do not
        // expand this logical unit into a per-key Delete relationship.
        continue;
      }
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

    SequenceNumber delete_sequence = 0;
    uint32_t offset = 0;
    if (ikey.user_key.size() == 28) {
      for (unsigned n = 0; n < 4; ++n)
        offset = (offset << 8) | uint8_t(ikey.user_key[16 + n]);
    }
    const bool consume_hint_matches =
        ikey.user_key.size() == 28 && consume_span_hint_.valid &&
        memcmp(consume_span_hint_.cu.data(), ikey.user_key.data(), 16) == 0 &&
        memcmp(consume_span_hint_.event.data(), ikey.user_key.data() + 20, 8) ==
            0 &&
        offset >= consume_span_hint_.first &&
        offset <= consume_span_hint_.last &&
        consume_span_hint_.sequence > ikey.sequence;
    bool found = consume_hint_matches;
    if (consume_hint_matches) {
      TEST_SYNC_POINT_CALLBACK("AllVersions::ConsumeSpanHint:Hit", nullptr);
      delete_sequence = consume_span_hint_.sequence;
    } else {
      status_ = iter_->GetLatestConsumeSequence(
          ikey.user_key, ikey.sequence, kMaxSequenceNumber, &delete_sequence,
          &found);
      if (!status_.ok()) return;
    }
    while (found &&
           (lastDeleteCsn == COMMITSEQNO_INVALID ||
            delete_sequence > last_delete_sequence_)) {
      CommitSequenceNumber delete_csn = kInvalidCsn;
      status_ = GetCommitSeqeunceNumber(delete_sequence, &delete_csn);
      if (!status_.ok()) return;
      if (!CSNIsAborted(delete_csn)) {
        SetVersionEntryState(delete_csn, false);
        break;
      }
      if (delete_sequence == 0) break;
      const SequenceNumber previous = delete_sequence;
      status_ = iter_->GetLatestConsumeSequence(
          ikey.user_key, ikey.sequence, previous - 1, &delete_sequence,
          &found);
      if (!status_.ok()) return;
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
  last_valid_user_key_ = key.user_key.ToString();
  last_delete_csn_ = csn;
  last_delete_sequence_ = key.sequence;
}

void AllVersionsIteratorForIndex::ClearBeforeSeek() {
  last_valid_user_key_.clear();
  last_delete_csn_ = COMMITSEQNO_INVALID;
  last_delete_sequence_ = 0;
}
}  // namespace ROCKSDB_NAMESPACE
