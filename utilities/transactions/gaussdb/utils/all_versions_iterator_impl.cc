#include "utilities/transactions/gaussdb/utils/all_versions_iterator_impl.h"

#include <cstring>

#include "db/column_family.h"
#include "db/dbformat.h"
#include "db/hash_compaction_util.h"
#include "db/hash_index_iterator.h"

namespace ROCKSDB_NAMESPACE {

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
  // The all-version iterator consumes internal physical keys, so its key
  // grouping must use the physical comparator. Logical keys are restored only
  // when the result is exposed to GaussDB.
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
        // CF. Its lower bound is an exact logical key, and the physical seek
        // above already positioned the iterator at that key.
        if (logical_user_key != *iterate_lower_bound_) {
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
        const Slice lower_bound = *iterate_lower_bound_;
        const bool matches_prefix =
            logical_user_key.size() >= lower_bound.size() &&
            std::memcmp(logical_user_key.data(), lower_bound.data(),
                        lower_bound.size()) == 0;
        if (!matches_prefix) {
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
      int cmp = ucmp_->Compare(
          Slice(last_valid_user_key_.data(), last_valid_user_key_.length()),
          ikey.user_key);
      if (cmp == 0) {
        lastDeleteCsn = last_delete_csn_;
      } else {
        if (hash_index_ && cmp > 0) {
          status_ = Status::Corruption(
              "hash index all-version iterator order is not monotonic");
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
      KeepLastValidKey(ikey, currentCsn);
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

void AllVersionsIteratorForDelta::KeepLastValidKey(const ParsedInternalKey& key, const CommitSequenceNumber& csn) {
  last_valid_key_ = key;
  last_valid_user_key_ = key.user_key.ToString();
  last_delete_csn_ = csn;
}
}// namespace ROCKSDB_NAMESPACE
