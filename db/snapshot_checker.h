// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#pragma once
#include "db/dbformat.h"
#include "rocksdb/types.h"

namespace ROCKSDB_NAMESPACE {

enum class SnapshotCheckerResult : int {
  kInSnapshot = 0,
  kNotInSnapshot = 1,
  // In case snapshot is released and the checker has no clue whether
  // the given sequence is visible to the snapshot.
  kSnapshotReleased = 2,
};

enum class KeyState : uint8_t {
  kCommitted = 0,
  kCommittedAndInJobSnapshot = 1,
  kAborted = 2,
  kUnknown,
};

// Callback class that control GC of duplicate keys in flush/compaction.
class SnapshotChecker {
 public:
  virtual ~SnapshotChecker() {}
  virtual SnapshotCheckerResult CheckInSnapshot(
      SequenceNumber sequence, SequenceNumber snapshot_sequence) const = 0;
  virtual bool UseCustomJobSnapshot() const { return false; }
  virtual SequenceNumber GetCustomJobSnapshotSequenceNumber() const {
    return kMaxSequenceNumber;
  }
  // Explicit opt-in: non-Unknown key states are terminal for a fixed job
  // snapshot. Other checker implementations retain their existing behavior.
  virtual bool HasStableTerminalKeyStates() const { return false; }
  // Optional proof for Delete-only materialization. Equal nonzero tokens
  // identify the same stable committed read visibility and AllVersions xmax.
  // They do not authorize dropping Puts, crossing a retained sequence-view
  // boundary, or skipping an intervening non-equivalent Delete. Unknown,
  // prepared and aborted states must return zero.
  virtual uint64_t GetStableDeletionVisibilityToken(SequenceNumber) const {
    return 0;
  }
  virtual KeyState GetKeyState(SequenceNumber sequence,
                              SequenceNumber snapshot_sequence) const {
    // Checkers without custom transaction states retain the original
    // DefinitelyInSnapshot-based compaction behavior. Unknown must not make
    // every committed WritePrepared record look uncommitted to compaction.
    return sequence <= snapshot_sequence &&
                   CheckInSnapshot(sequence, snapshot_sequence) ==
                       SnapshotCheckerResult::kInSnapshot
               ? KeyState::kCommittedAndInJobSnapshot
               : KeyState::kUnknown;
  }
};

class DisableGCSnapshotChecker : public SnapshotChecker {
 public:
  virtual ~DisableGCSnapshotChecker() {}
  virtual SnapshotCheckerResult CheckInSnapshot(
      SequenceNumber /*sequence*/,
      SequenceNumber /*snapshot_sequence*/) const override {
    // By returning kNotInSnapshot, we prevent all the values from being GCed
    return SnapshotCheckerResult::kNotInSnapshot;
  }
  static DisableGCSnapshotChecker* Instance();

 protected:
  explicit DisableGCSnapshotChecker() {}
};

class WritePreparedTxnDB;

// Callback class created by WritePreparedTxnDB to check if a key
// is visible by a snapshot.
class WritePreparedSnapshotChecker : public SnapshotChecker {
 public:
  explicit WritePreparedSnapshotChecker(WritePreparedTxnDB* txn_db);
  virtual ~WritePreparedSnapshotChecker() {}

  virtual SnapshotCheckerResult CheckInSnapshot(
      SequenceNumber sequence, SequenceNumber snapshot_sequence) const override;

 private:
  const WritePreparedTxnDB* const txn_db_;
};

}  // namespace ROCKSDB_NAMESPACE
