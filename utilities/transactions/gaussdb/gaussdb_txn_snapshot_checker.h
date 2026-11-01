#pragma once

#include "db/snapshot_checker.h"

namespace ROCKSDB_NAMESPACE {

class GaussdbTxnDB;

// Callback class created by GaussdbTxnDB to check if a key
// is visible by a snapshot.
class GaussdbTxnSnapshotChecker : public SnapshotChecker {
 public:
  explicit GaussdbTxnSnapshotChecker(GaussdbTxnDB* txn_db);
  virtual ~GaussdbTxnSnapshotChecker() {}

  virtual SnapshotCheckerResult CheckInSnapshot(
      SequenceNumber sequence, SequenceNumber snapshot_sequence) const override;
  virtual bool UseCustomJobSnapshot() const override;
  bool HasStableTerminalKeyStates() const override { return true; }
  uint64_t GetStableDeletionVisibilityToken(SequenceNumber sequence) const
      override;
  virtual SequenceNumber GetCustomJobSnapshotSequenceNumber() const override;
  virtual KeyState GetKeyState(SequenceNumber sequence,
                               SequenceNumber snapshot_sequence) const override;

 private:
  GaussdbTxnDB* gaussdb_;
  // In GaussdbTxn and when txndb_keep_min_log_policy =
  // TxnDBKeepMinLogPolicy::kKeepEarliestPrepareLog/kDoNotKeepLog, unprepared
  // txn's log may be truncated when truncating wal before crush, so after
  // recovery, the csn of sequence written by these txns may be zero, see these
  // sequence as aborted in compaction
  bool zero_csn_maybe_aborted_;
};

}  // namespace ROCKSDB_NAMESPACE
