#include "utilities/transactions/gaussdb/utils/all_versions_iterator_impl.h"

#include "db/dbformat.h"

namespace ROCKSDB_NAMESPACE {

std::string VersionEntry::DebugString() {
  std::stringstream ss;
  ss << "key:" << key.ToString() << " "
     << "value:" << value.ToString() << " "
     << (sequence_type == SequenceType::CSN ? "csn:" : "xid:") << sequence;
  return ss.str();
}

AllVersionsIterator* NewErrorAllVersionsIterator(const Status& status) {
  return new EmptyAllVersionsIterator(status);
}

AllVersionsIteratorImplBase::AllVersionsIteratorImplBase(
    GaussdbTxnDB* gaussdb, ColumnFamilyHandle* cfh,
    const ReadOptions* read_options)
    : gaussdb_(gaussdb),
      oldest_lsn_(gaussdb->GetOldestSequenceNumber(read_options->xmin)),
      iterate_lower_bound_(read_options->iterate_lower_bound),
      iterate_upper_bound_(read_options->iterate_upper_bound) {
  assert(oldest_lsn_ != kMaxSequenceNumber);

  DBImpl* db_impl_ = static_cast_with_check<DBImpl>(gaussdb->GetRootDB());
  ucmp_ = db_impl_->GetOptions(cfh).comparator;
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
  return status_.ok() && iter_ && iter_->Valid();
}

void AllVersionsIteratorImplBase::SeekToFirst() {
  if (!iter_) {
    return;
  }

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

AllVersionsIteratorForCUDesc::AllVersionsIteratorForCUDesc(
    GaussdbTxnDB* gaussdb, ColumnFamilyHandle* cfh,
    const ReadOptions* read_options)
    : AllVersionsIteratorImplBase(gaussdb, cfh, read_options) {}

AllVersionsIteratorForCUDesc::~AllVersionsIteratorForCUDesc() {}

void AllVersionsIteratorForCUDesc::FindValid() {
  for (; iter_->Valid(); iter_->Next()) {
    ParsedInternalKey ikey;
    status_ = ParseInternalKey(iter_->key(), &ikey, true);
    if (!status_.ok()) {
      return;
    }

    if (iterate_lower_bound_ &&
        memcmp(ikey.user_key.data(), iterate_lower_bound_->data(), iterate_lower_bound_->size()) != 0) {
      status_ = Status::Aborted("Out of range");
      return;
    }

    if (!last_valid_user_key_.empty()) {
      int cmp = ucmp_->Compare(
          Slice(last_valid_user_key_.data(), last_valid_user_key_.length()),
          ikey.user_key);
      if (cmp == 0) {
        if (last_valid_key_.sequence < oldest_lsn_) {
          // only keep version visable to oldest_lsn and after
          continue;
        }
      } else {
        assert(cmp < 0);
        ClearBeforeSeek();
      }
    }

    if (ikey.sequence < oldest_lsn_) {
      if (ikey.type == kTypeDeletion || ikey.type == kTypeSingleDeletion) {
        // ignore delete, but keep this visable version for oldestlsn
        KeepLastValidKey(ikey);
        continue;
      }
      // version visable to oldest_lsn
      entry_.key = ikey.user_key;
      StripTimestampFromUserKey();
      entry_.value = iter_->value();
      entry_.sequence = COMMITSEQNO_FROZEN;
      entry_.sequence_type = SequenceType::CSN;

      KeepLastValidKey(ikey);
      return;
    }

    if (ikey.type == kTypeDeletion || ikey.type == kTypeSingleDeletion) {
      // ignore delete
      continue;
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
    } else if (CSNIsAborted(csn)) {
      // ignore aborted
      continue;
    } else if (CSNIsInprogress(csn)) {
      // ignore unprepared
      continue;
    } else if (CSNIsCommitting(csn)) {
      Xid key_xid = UnpackXidCommitInProgress(csn);
      entry_.key = ikey.user_key;
      StripTimestampFromUserKey();
      entry_.value = iter_->value();
      entry_.sequence = key_xid;
      entry_.sequence_type = SequenceType::XID;

      KeepLastValidKey(ikey);
      return;
    } else {
      entry_.key = ikey.user_key;
      StripTimestampFromUserKey();
      entry_.value = iter_->value();
      entry_.sequence = GetCSN(csn);
      entry_.sequence_type = SequenceType::CSN;

      KeepLastValidKey(ikey);
      return;
    }
  }
}

void AllVersionsIteratorForCUDesc::ClearBeforeSeek() {
  last_valid_key_.clear();
  last_valid_user_key_.clear();
}

void AllVersionsIteratorForCUDesc::KeepLastValidKey(
    const ParsedInternalKey& key) {
  last_valid_key_ = key;
  last_valid_user_key_ = key.user_key.ToString();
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

    if (iterate_lower_bound_ &&
        memcmp(ikey.user_key.data(), iterate_lower_bound_->data(), iterate_lower_bound_->size()) != 0) {
      status_ = Status::Aborted("Out of range");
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
      if (CSNIsInprogress(csn) || CSNIsCommitting(csn)) {
        currentCsn = COMMITSEQNO_INPROGRESS;
      } else {
        currentCsn = GetCSN(csn);
      }
      KeepLastValidKey(ikey, currentCsn);
      // ignore delete
      continue;
    }

    // for delta HUST
    // Track max visible LSN and CSN for GDCT barrier.
    if (ikey.sequence > max_visible_lsn_) {
      max_visible_lsn_ = ikey.sequence;
    }
    if (!CSNIsInprogress(csn) && !CSNIsCommitting(csn) && !CSNIsFrozen(csn)) {
      uint64_t committed_csn = GetCSN(csn);
      if (committed_csn > max_visible_csn_) {
        max_visible_csn_ = committed_csn;
      }
    }

    entry_.key = ikey.user_key;
    StripTimestampFromUserKey();
    entry_.value = iter_->value();
    entry_.sequence = lastDeleteCsn;
    entry_.sequence_type = SequenceType::CSN;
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