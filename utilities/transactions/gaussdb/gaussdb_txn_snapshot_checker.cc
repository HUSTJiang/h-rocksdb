
#include "utilities/transactions/gaussdb/gaussdb_txn_snapshot_checker.h"

#include "utilities/transactions/gaussdb/gaussdb_txn_db.h"

namespace ROCKSDB_NAMESPACE {

GaussdbTxnSnapshotChecker::GaussdbTxnSnapshotChecker(GaussdbTxnDB* txn_db)
    : gaussdb_(txn_db),
      zero_csn_maybe_aborted_(gaussdb_->db_impl_->immutable_db_options()
                                  .txndb_keep_min_log_policy !=
                              TxnDBKeepMinLogPolicy::kKeepEarliestWalLog){};

// This function is used in compaction
// For gaussdbtxn, the snapshot_sequence is oldestlsn returned by
// GaussdbTxnDB::GetOldestSequenceNumber
SnapshotCheckerResult GaussdbTxnSnapshotChecker::CheckInSnapshot(
    SequenceNumber sequence, SequenceNumber snapshot_sequence) const {
  bool in_snapshot = sequence < snapshot_sequence;
  return in_snapshot ? SnapshotCheckerResult::kInSnapshot
                     : SnapshotCheckerResult::kNotInSnapshot;
}

bool GaussdbTxnSnapshotChecker::UseCustomJobSnapshot() const { return true; }

uint64_t GaussdbTxnSnapshotChecker::GetStableDeletionVisibilityToken(
    SequenceNumber sequence) const {
  if (sequence == 0) return 0;
  CommitSequenceNumber csn;
  Status s = gaussdb_->GetCommitSeqeunceNumber(sequence, csn);
  // AllVersions exposes this same committed CSN as xmax. Neither a live XID
  // nor a failed lookup is a stable equivalence proof.
  return s.ok() && CSNIsCommitted(csn) ? csn : 0;
}

SequenceNumber GaussdbTxnSnapshotChecker::GetCustomJobSnapshotSequenceNumber()
    const {
  return gaussdb_->GetOldestSequenceNumber(true);
}

KeyState GaussdbTxnSnapshotChecker::GetKeyState(
    SequenceNumber sequence, SequenceNumber oldest_sequence) const {
  if (sequence == 0) {
    return KeyState::kCommittedAndInJobSnapshot;
  }

  CommitSequenceNumber csn;
  Status s = gaussdb_->GetCommitSeqeunceNumber(sequence, csn);
  if (!s.ok()) {
    return KeyState::kUnknown;
  }
  // there are two cases in which key is aborted
  //  1. csn is aborted
  //  2. sequence < oldest_lsn and csn is zero
  if (CSNIsAborted(csn)) {
    return KeyState::kAborted;
  } else if (CSNIsCommitting(csn)) {
    return KeyState::kUnknown;
  } else if (CSNIsInprogress(csn) || CSNIsSubtrans(csn)) {
    // A packed XID is a live transaction, even under WAL retention. The
    // recovery heuristic applies only to a genuinely missing (zero) CSN.
    if (csn == COMMITSEQNO_INPROGRESS) {
      assert(zero_csn_maybe_aborted_);
      if (zero_csn_maybe_aborted_ && oldest_sequence > 100000 &&
          sequence < oldest_sequence - 100000) {
        return KeyState::kAborted;
      }
    }
    return KeyState::kUnknown;
  } else {
    assert(CSNIsCommitted(csn));
    return sequence < oldest_sequence ? KeyState::kCommittedAndInJobSnapshot
                                        : KeyState::kCommitted;
  }
}

}  // namespace ROCKSDB_NAMESPACE
