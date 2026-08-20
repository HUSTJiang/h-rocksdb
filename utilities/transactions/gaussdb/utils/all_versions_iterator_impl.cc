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

// Materializes a hash-routed index CF in logical key order.
//
// Both the keys returned by key() and the targets accepted by Seek() are
// *logical* internal keys: the four-byte hash prefix is dropped during
// materialization. That is well defined because the prefix sits in front of the
// user key and an internal key is [user key][8-byte footer], so removing the
// prefix from a physical internal key yields a well-formed logical internal key
// with the sequence number and value type preserved.
//
// Keeping one key space here is what makes Seek() safe. This iterator is
// ordered logically rather than physically, so Seek() must compare logically.
// Were callers required to supply *physical* targets instead, a caller building
// an ordinary logical target -- the natural thing to do, and exactly what
// AllVersionsIteratorImplBase::SeekToFirst() already builds for non-hash CFs --
// would have the first four bytes of its user key silently reinterpreted as a
// hash prefix and land at an arbitrary position.
//
// iterate_lower_bound and iterate_upper_bound are applied during
// materialization so that records_ holds only matching entries. Peak memory is
// therefore O(matching rows) rather than O(entire CF). The physical iterator
// has its bounds cleared by MakeHashIndexPhysicalReadOptions, so filtering must
// be done manually here: a non-matching key in hash order can be followed by a
// matching one (physical order is hash order, not logical order), so we simply
// skip non-matching records rather than stopping early.
class LogicalHashAllVersionsIterator final : public InternalIterator {
 public:
  LogicalHashAllVersionsIterator(InternalIterator* physical_iter,
                                 const Comparator* logical_comparator,
                                 const Slice* iterate_lower_bound,
                                 const Slice* iterate_upper_bound)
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
      // parsed.user_key is the physical user key ([hash prefix][logical user
      // key]). Strip the prefix to get the logical user key for filtering.
      const Slice logical_user_key =
          HashKeyAdapter::StripStoredUserKey(parsed.user_key);

      // Lower bound filter: iterate_lower_bound is a raw logical-key prefix
      // (OBS semantics). Do NOT stop on mismatch — in hash order a
      // non-matching key can be followed by a matching one. Just skip.
      if (iterate_lower_bound != nullptr &&
          !MatchesRawPrefix(logical_user_key, *iterate_lower_bound)) {
        continue;
      }

      // Upper bound filter: skip keys >= iterate_upper_bound.
      if (iterate_upper_bound != nullptr &&
          logical_comparator_->Compare(logical_user_key,
                                       *iterate_upper_bound) >= 0) {
        continue;
      }

      // Drop the hash prefix once, here, so that every later comparison and
      // every key() result lives in logical internal key space.
      const Slice physical_key = physical_iter->key();
      assert(physical_key.size() > HashKeyAdapter::kPrefixLen);
      records_.push_back(
          {std::string(physical_key.data() + HashKeyAdapter::kPrefixLen,
                       physical_key.size() - HashKeyAdapter::kPrefixLen),
           physical_iter->value().ToString()});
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

  // Both arguments are logical internal keys. Records are stripped during
  // materialization and Seek() targets are logical by contract, so no key here
  // ever carries a hash prefix.
  int CompareKeys(const Slice& lhs, const Slice& rhs) const {
    ParsedInternalKey lhs_key;
    ParsedInternalKey rhs_key;
    const Status lhs_status = ParseInternalKey(lhs, &lhs_key, false);
    const Status rhs_status = ParseInternalKey(rhs, &rhs_key, false);
    assert(lhs_status.ok());
    assert(rhs_status.ok());
    // ParseInternalKey() is only checked by assert() above, so keep release
    // builds deterministic rather than comparing a garbage ParsedInternalKey.
    if (!lhs_status.ok() || !rhs_status.ok()) {
      return lhs_status.ok() ? 1 : (rhs_status.ok() ? -1 : 0);
    }

    int cmp = logical_comparator_->Compare(lhs_key.user_key, rhs_key.user_key);
    if (cmp != 0) {
      return cmp;
    }
    // The logical comparator may treat distinct byte strings as equal. Break
    // those ties bytewise so that the sort order is total and Seek() cannot
    // land between two records the comparator considers equivalent.
    cmp = BytewiseComparator()->Compare(lhs_key.user_key, rhs_key.user_key);
    if (cmp != 0) {
      return cmp;
    }
    if (lhs_key.sequence != rhs_key.sequence) {
      return lhs_key.sequence > rhs_key.sequence ? -1 : 1;
    }
    if (lhs_key.type != rhs_key.type) {
      const bool lhs_is_delete = lhs_key.type == kTypeDeletion ||
                                 lhs_key.type == kTypeSingleDeletion;
      const bool rhs_is_delete = rhs_key.type == kTypeDeletion ||
                                 rhs_key.type == kTypeSingleDeletion;
      if (lhs_is_delete != rhs_is_delete) {
        // GaussDB assigns one RocksDB sequence to all records in a committed
        // redistribution batch. A hash Index can retain comparator-equivalent
        // physical encodings from that batch, so trailer ordering alone would
        // put kTypeValue before kTypeDeletion and expose the value before its
        // xmax is known. The all-version state machine consumes termination
        // markers first when their logical key and sequence are identical.
        return lhs_is_delete ? -1 : 1;
      }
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
  if (hash_index_) {
    // The underlying iterator consumes internal physical keys. Hash mode wraps
    // it below with a logical-order materializing iterator so GaussDB sees the
    // same key ordering as the native path.
    ucmp_ = cfd->user_comparator();
    // Range bounds and returned keys are expressed in logical user-key space.
    logical_ucmp_ = cfd->logical_user_comparator();
  } else {
    // Keep Delta, CUDesc, and fanout=0 Index on the exact baseline comparator
    // source. They must not depend on the physical/logical comparator split
    // introduced solely for a hash-routed Index CF.
    ucmp_ = db_impl_->GetOptions(cfh).comparator;
    logical_ucmp_ = ucmp_;
  }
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
        LogicalHashAllVersionsIterator(iter_, logical_ucmp_,
                                       iterate_lower_bound_,
                                       iterate_upper_bound_);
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

  if (iterate_lower_bound_) {
    // Both paths seek with a logical internal key. For an ordinary CF iter_ is
    // the physical iterator, whose keys are already logical. In hash mode iter_
    // is the logical-order wrapper, which accepts logical targets by contract
    // and has itself absorbed the cost of visiting every physical partition.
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

    // In hash mode iter_ is the logical-order wrapper installed by the base
    // constructor, which already validated and removed the hash prefix. Keys
    // are therefore logical on both paths.
    const Slice logical_user_key = ikey.user_key;
    if (hash_index_ && iterate_upper_bound_ &&
        logical_ucmp_->CompareWithoutTimestamp(
            logical_user_key, /*a_has_ts=*/false, *iterate_upper_bound_,
            /*b_has_ts=*/false) >= 0) {
      // Physical hash order is unrelated to the logical key order, so the
      // physical iterator cannot enforce this bound. Keep scanning for later
      // hash partitions while filtering this entry here.
      continue;
    }
    // OBS uses iterate_lower_bound as a raw key prefix for this API. Both paths
    // are now positioned at the bound and ordered logically, so the first
    // non-matching key ends the scan. Note this stays correct only because the
    // hash wrapper restores logical order: in physical hash order a matching
    // key can follow a non-matching one.
    if (iterate_lower_bound_ &&
        !MatchesRawPrefix(logical_user_key, *iterate_lower_bound_)) {
      is_out_of_bound_ = true;
      return;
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

    // Preserve Delta merge's scan boundary inputs without changing the new
    // xmin/xmax version-entry representation used by the mainline iterator.
    max_visible_lsn_ = std::max(max_visible_lsn_, ikey.sequence);
    if (COMMITSEQNO_IS_COMMITTED(csn)) {
      max_visible_csn_ = std::max<uint64_t>(max_visible_csn_, GetCSN(csn));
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
  max_visible_lsn_ = 0;
  max_visible_csn_ = 0;
}

void AllVersionsIteratorForDelta::KeepLastValidKey(
    const ParsedInternalKey& key, const Slice& logical_user_key,
    const CommitSequenceNumber& csn) {
  last_valid_key_ = key;
  last_valid_user_key_ = logical_user_key.ToString();
  last_delete_csn_ = csn;
}
}// namespace ROCKSDB_NAMESPACE
