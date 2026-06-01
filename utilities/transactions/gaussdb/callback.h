#pragma once

#include "db/pre_release_callback.h"
#include "db/read_callback.h"
#include "utilities/transactions/gaussdb/get_oldest_snapshot_callback.h"

namespace ROCKSDB_NAMESPACE {

// GaussdbTxn transactions needs to be able to read their own uncommitted
// writes, and supporting this requires some careful consideration. Because
// writes in the current transaction may be flushed to DB already, we cannot
// rely on the contents of WriteBatchWithIndex to determine whether a key should
// be visible or not, so we have to remember to check the DB for any uncommitted
// keys that should be visible to us. First, we will need to change the seek to
// snapshot logic, to seek to max_visible_seq = max(snap_seq, max_unprep_seq).
// Any key greater than max_visible_seq should not be visible because they
// cannot be unprepared by the current transaction and they are not in its
// snapshot.
//
// When we seek to max_visible_seq, one of these cases will happen:
// 1. We hit a unprepared key from the current transaction.
// 2. We hit a unprepared key from the another transaction.
// 3. We hit a committed key with snap_seq < seq < max_unprep_seq.
// 4. We hit a committed key with seq <= snap_seq.
//
// IsVisibleFullCheck handles all cases correctly.
//
// Other notes:
// Note that max_visible_seq is only calculated once at iterator construction
// time, meaning if the same transaction is adding more unprep seqs through
// writes during iteration, these newer writes may not be visible. This is not a
// problem for MySQL though because it avoids modifying the index as it is
// scanning through it to avoid the Halloween Problem. Instead, it scans the
// index once up front, and modifies based on a temporary copy.
//
// In DBIter, there is a "reseek" optimization if the iterator skips over too
// many keys. However, this assumes that the reseek seeks exactly to the
// required key. In write unprepared, even after seeking directly to
// max_visible_seq, some iteration may be required before hitting a visible key,
// and special precautions must be taken to avoid performing another reseek,
// leading to an infinite loop.
//

inline bool IsInUnprepareSeqs(
    const std::map<SequenceNumber, size_t>& unprep_seqs, SequenceNumber seq) {
  size_t unprep_seqs_cnt = unprep_seqs.size();
  if (unprep_seqs_cnt > 1) {
    auto iter = unprep_seqs.lower_bound(seq);
    if (iter != unprep_seqs.begin()) {
      if (iter == unprep_seqs.end()) {
        --iter;
      }
    }
    if (iter->first == seq) {
      return true;
    }
    if (iter != unprep_seqs.begin()) {
      --iter;
    } else {
      return false;
    }
    if (iter->first <= seq && seq < iter->first + iter->second) {
      return true;
    }
  } else if (unprep_seqs_cnt == 1) {
    auto iter = unprep_seqs.begin();
    if (iter->first <= seq && seq < iter->first + iter->second) {
      return true;
    }
  }
  return false;
}

class GaussdbTxnReadCallback : public ReadCallback {
 public:
  GaussdbTxnReadCallback(GaussdbTxnDB* db, SequenceNumber snapshot,
                         CommitSequenceNumber csn, SequenceNumber oldest_lsn,
                         const std::map<SequenceNumber, size_t>& unprep_seqs);

  virtual ~GaussdbTxnReadCallback() {}

  virtual bool IsVisibleFullCheck(SequenceNumber seq) override;

  inline bool valid() { return snap_released_ == false; }

  // for delta HUST
  void SetPendingDeltaBarrier(SequenceNumber barrier) {
    pending_delta_barrier_ = barrier;
  }

  bool HasDeltaPendingBarrier() const override {
    return pending_delta_barrier_ != 0;
  }

  SequenceNumber GetDeltaPendingBarrier() const override {
    return pending_delta_barrier_;
  }

  void Refresh(SequenceNumber seq) override;

  static SequenceNumber CalcMaxVisibleSeq(
      const std::map<SequenceNumber, size_t>& unprep_seqs,
      SequenceNumber snapshot_seq);

 private:
  GaussdbTxnDB* gaussdb_;
  const std::map<SequenceNumber, size_t>& unprep_seqs_;
  SequenceNumber snapshot_;
  CommitSequenceNumber csn_;
  [[maybe_unused]] SequenceNumber oldest_lsn_;
  // for delta HUST
  SequenceNumber pending_delta_barrier_ = 0;
  bool snap_released_ = false;
  // Safety check to ensure that the caller has checked invalid statuses
  [[maybe_unused]] bool valid_checked_ = false;
};

class GetLatestCommittedCsnReadCallback : public ReadCallback {
 public:
  GetLatestCommittedCsnReadCallback(
      GaussdbTxnDB* db, const std::map<SequenceNumber, size_t>& unprep_seqs);

  virtual ~GetLatestCommittedCsnReadCallback() {}

  CommitSequenceNumber GetLatestCommittedCsn() const;

  virtual bool IsVisibleFullCheck(SequenceNumber seq) override;

  inline bool valid() { return true; }

  void Refresh([[maybe_unused]]SequenceNumber seq) override { return; }

 private:
  GaussdbTxnDB* gaussdb_;
  const std::map<SequenceNumber, size_t>& unprep_seqs_;
  CommitSequenceNumber max_committed_csn_;
};

class GetAllVersionsCallback : public ReadCallback {
 public:
  GetAllVersionsCallback(
      GaussdbTxnDB* db, SequenceNumber oldest_lsn,
      const std::map<SequenceNumber, size_t>& unprep_seqs,
      std::map<SequenceNumber, CommitSequenceNumber>* versions);

  virtual ~GetAllVersionsCallback() {}

  virtual bool IsVisibleFullCheck(SequenceNumber seq) override;

  inline bool valid() { return true; }

  void Refresh([[maybe_unused]]SequenceNumber seq) override { return; }

 private:
  GaussdbTxnDB* gaussdb_;
  SequenceNumber oldest_lsn_;
  const std::map<SequenceNumber, size_t>& unprep_seqs_;
  std::map<SequenceNumber, CommitSequenceNumber>* versions_;
};

class GaussdbTxnCommitPreReleaseCallback : public PreReleaseCallback {
 public:
  // includes_data indicates that the commit also writes non-empty
  // CommitTimeWriteBatch to memtable, which needs to be committed separately.
  // for_rollback indicates that callback used in rollback routine
  GaussdbTxnCommitPreReleaseCallback(
      GaussdbTxnDB* db, DBImpl* db_impl,
      const std::map<SequenceNumber, size_t>& unprep_seqs,
      size_t data_batch_cnt = 0, bool publish_seq = true,
      CommitSequenceNumber csn = kInvalidCsn, bool for_rollback = false,
      TwoPhaseTxnHandle* two_phase_handle = nullptr);

  virtual Status Callback(SequenceNumber commit_seq,
                          bool is_mem_disabled __attribute__((__unused__)),
                          uint64_t log_number, size_t /*index*/,
                          size_t /*total*/) override;

 private:
  GaussdbTxnDB* db_;
  DBImpl* db_impl_;
  const std::map<SequenceNumber, size_t>& unprep_seqs_;
  size_t data_batch_cnt_;
  // Either because it is commit without prepare or it has a
  // CommitTimeWriteBatch
  bool includes_data_;
  // Should the callback also publishes the commit seq number
  bool publish_seq_;
  // external commit sequence number
  CommitSequenceNumber csn_;
  bool for_rollback_;
  TwoPhaseTxnHandle *two_phase_handle_;
};

class GaussdbTxnWritePreReleaseCallback : public PreReleaseCallback {
 public:
  GaussdbTxnWritePreReleaseCallback(
      GaussdbTxnDB* db, DBImpl* db_impl, size_t sub_batch_cnt,
      bool two_write_queues, bool first_prepare_batch, bool for_prepare,
      const std::map<SequenceNumber, size_t>& unprep_seqs, Xid xid,
      TwoPhaseTxnHandle *two_phase_handle);

  virtual Status Callback(SequenceNumber prepare_seq,
                          bool is_mem_disabled __attribute__((__unused__)),
                          uint64_t log_number, size_t /*index*/,
                          size_t /*total*/) override;

 private:
  GaussdbTxnDB* db_;
  DBImpl* db_impl_;
  size_t sub_batch_cnt_;
  bool two_write_queues_;
  // It is 2PC and this is the first prepare batch. Always the case in 2PC.
  bool first_prepare_batch_;
  // For write batch already wrote to db before prepare, it's false
  bool for_prepare_;
  const std::map<SequenceNumber, size_t>& unprep_seqs_;
  // for packing xid into committing in progress
  Xid xid_;
  TwoPhaseTxnHandle *two_phase_handle_;
};

class GaussdbTxnDBGetOldestSnapshot : public GetOldestSnapshotCallback {
 public:
  GaussdbTxnDBGetOldestSnapshot(GaussdbTxnDB* gaussdb);

  virtual ~GaussdbTxnDBGetOldestSnapshot();

  virtual SequenceNumber GetOldestSnapshotSeqno() override;

 private:
  GaussdbTxnDB* gaussdb_;
};

}  // namespace ROCKSDB_NAMESPACE
