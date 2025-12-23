#include "utilities/transactions/gaussdb/gaussdb_txn_db.h"

#include "utilities/transactions/gaussdb/callback.h"

namespace ROCKSDB_NAMESPACE {

GaussdbTxnReadCallback::GaussdbTxnReadCallback(
    GaussdbTxnDB* db, SequenceNumber snapshot, CommitSequenceNumber csn,
    SequenceNumber oldest_lsn,
    const std::map<SequenceNumber, size_t>& unprep_seqs)
    // Pass our last uncommitted seq as the snapshot to the parent class to
    // ensure that the parent will not prematurely filter out own writes. We
    // will do the exact comparison against snapshots in IsVisibleFullCheck
    // override.
    : ReadCallback(CalcMaxVisibleSeq(unprep_seqs, snapshot), oldest_lsn),
      gaussdb_(db),
      unprep_seqs_(unprep_seqs),
      snapshot_(snapshot),
      csn_(csn),
      oldest_lsn_(oldest_lsn) {}

bool GaussdbTxnReadCallback::IsVisibleFullCheck(SequenceNumber seq) {
  // Since unprep_seqs maps prep_seq => prepare_batch_cnt, to check if seq is
  // in unprep_seqs, we have to check if seq is equal to prep_seq or any of
  // the prepare_batch_cnt seq nums after it.
  //
  if (IsInUnprepareSeqs(unprep_seqs_, seq)) {
    return true;
  }

  return gaussdb_->IsInSnapshot(seq, csn_);
}

void GaussdbTxnReadCallback::Refresh(SequenceNumber seq) {
  max_visible_seq_ = std::max(max_visible_seq_, seq);
  snapshot_ = seq;
}

SequenceNumber GaussdbTxnReadCallback::CalcMaxVisibleSeq(
    const std::map<SequenceNumber, size_t>& unprep_seqs,
    SequenceNumber snapshot_seq) {
  SequenceNumber max_unprepared = 0;
  if (unprep_seqs.size()) {
    max_unprepared =
        unprep_seqs.rbegin()->first + unprep_seqs.rbegin()->second - 1;
  }
  return std::max(max_unprepared, snapshot_seq);
}

GetLatestCommittedCsnReadCallback::GetLatestCommittedCsnReadCallback(
    GaussdbTxnDB* db, const std::map<SequenceNumber, size_t>& unprep_seqs)
    // Pass db's latest sequence number as the snapshot to the parent class to
    // ensure that the parent will not prematurely filter out own writes. We
    // will do the exact comparison against snapshots in IsVisibleFullCheck.
    : ReadCallback(db->GetLatestSequenceNumber(),
                   db->GetTruncateSequenceNumber()),
      gaussdb_(db),
      unprep_seqs_(unprep_seqs),
      max_committed_csn_{kInvalidCsn} {}

CommitSequenceNumber GetLatestCommittedCsnReadCallback::GetLatestCommittedCsn()
    const {
  return max_committed_csn_;
}

bool GetLatestCommittedCsnReadCallback::IsVisibleFullCheck(SequenceNumber seq) {
  // Since unprep_seqs maps prep_seq => prepare_batch_cnt, to check if seq is
  // in unprep_seqs, we have to check if seq is equal to prep_seq or any of
  // the prepare_batch_cnt seq nums after it.
  //
  // read this txn's own write
  //  1. if setsnapshot before txn write, then previous write of this key has
  //  already check snapshot validation
  //  2. if setsnapshot after txn write, then this key has already been locked
  //  before previous write of this key, no other txns can write after
  //  setsnapshot, no need to check snapshot validation
  if (IsInUnprepareSeqs(unprep_seqs_, seq)) {
    max_committed_csn_ = kInvalidCsn;
    return true;
  }

  return gaussdb_->GetLatestCommittedCsn(seq, &max_committed_csn_);
}

GetAllVersionsCallback::GetAllVersionsCallback(
    GaussdbTxnDB* db, SequenceNumber oldest_lsn,
    const std::map<SequenceNumber, size_t>& unprep_seqs,
    std::map<SequenceNumber, CommitSequenceNumber>* versions)
    // Pass db's latest sequence number as the snapshot to the parent class to
    // ensure that the parent will not prematurely filter out own writes. Pass
    // the zero seqas  the min_uncommitted to ensure the parent will
    // not filter out zero-seq versions in IsVisible, make all versions will
    // pass below IsVisibleFullCheck
    : ReadCallback(db->GetLatestSequenceNumber(), 0, true),
      gaussdb_(db),
      oldest_lsn_(oldest_lsn),
      unprep_seqs_(unprep_seqs),
      versions_(versions) {
  assert(versions);
  versions->clear();
}

bool GetAllVersionsCallback::IsVisibleFullCheck(SequenceNumber seq) {
  CommitSequenceNumber csn;
  if (IsInUnprepareSeqs(unprep_seqs_, seq)) {
    csn = COMMITSEQN_MY_OWN_WRITE;
  } else if (seq < oldest_lsn_) {
    csn = COMMITSEQNO_FROZEN;
  } else {
    Status s = gaussdb_->GetCommitSeqeunceNumber(seq, csn);
    if (!s.ok()) {
      csn = COMMITSEQNO_INVALID;
    }
  }

  [[maybe_unused]]auto res = versions_->emplace(seq, csn);
  assert(res.second);
  return false;
}

GaussdbTxnCommitPreReleaseCallback::GaussdbTxnCommitPreReleaseCallback(
    GaussdbTxnDB* db, DBImpl* db_impl,
    const std::map<SequenceNumber, size_t>& unprep_seqs, size_t data_batch_cnt,
    bool publish_seq, CommitSequenceNumber csn, bool for_rollback,
    TwoPhaseTxnHandle* two_phase_handle)
    : db_(db),
      db_impl_(db_impl),
      unprep_seqs_(unprep_seqs),
      data_batch_cnt_(data_batch_cnt),
      includes_data_(data_batch_cnt_ > 0),
      publish_seq_(publish_seq),
      csn_(csn),
      for_rollback_(for_rollback),
      two_phase_handle_(two_phase_handle) {
  assert(unprep_seqs.size() > 0 || data_batch_cnt > 0 || for_rollback);
}

Status GaussdbTxnCommitPreReleaseCallback::Callback(SequenceNumber commit_seq,
                                                    bool is_mem_disabled
                                                    __attribute__((__unused__)),
                                                    uint64_t log_number, size_t /*index*/,
                                                    size_t /*total*/) {
  const uint64_t last_commit_seq = LIKELY(data_batch_cnt_ <= 1)
                                       ? commit_seq
                                       : commit_seq + data_batch_cnt_ - 1;
  // Recall that unprep_seqs maps (un)prepared_seq => prepare_batch_cnt.
  std::vector<SequenceNumber> unprepare_seqs;
  for (const auto& s : unprep_seqs_) {
    for (size_t i = 0; i < s.second; i++) {
      unprepare_seqs.emplace_back(s.first + i);
    }
  }

  if (includes_data_) {
    assert(data_batch_cnt_);
    unprepare_seqs.reserve(unprepare_seqs.size() + data_batch_cnt_);
    for (size_t i = 0; i < data_batch_cnt_; i++) {
      unprepare_seqs.emplace_back(commit_seq + i);
    }
  }

  if (!for_rollback_) {
    db_->AddCommitted(unprepare_seqs, csn_);
  } else {
    db_->AddAborted(unprepare_seqs);
  }

  // After commit + csnlog has been written, set finish and do not
  // delay checkpoint anymore
  // After rollback + csnlog has been written, only finish two phase handle
  // no need to unset delay checkpoint
  //
  // Do not delete two phase handle which will delete two phase txn file if any
  // here, because callback is called during holding lock.
  if (two_phase_handle_) {
    if (!for_rollback_) {
      two_phase_handle_->SetCommitted(log_number);
    } else {
      two_phase_handle_->SetRollbacked();
    }
  }

  if (db_impl_->immutable_db_options().two_write_queues && publish_seq_) {
    assert(is_mem_disabled);  // implies the 2nd queue
    // Publish the sequence number. We can do that here assuming the callback
    // is invoked only from one write queue, which would guarantee that the
    // publish sequence numbers will be in order, i.e., once a seq is
    // published all the seq prior to that are also publishable.
    db_impl_->SetLastPublishedSequence(last_commit_seq);
  }
  // else SequenceNumber that is updated as part of the write already does the
  // publishing
  return Status::OK();
}

GaussdbTxnWritePreReleaseCallback::GaussdbTxnWritePreReleaseCallback(
    GaussdbTxnDB* db, DBImpl* db_impl, size_t sub_batch_cnt,
    bool two_write_queues, bool first_prepare_batch, bool for_prepare,
    const std::map<SequenceNumber, size_t>& unprep_seqs, Xid xid,
    TwoPhaseTxnHandle* two_phase_handle)
    : db_(db),
      db_impl_(db_impl),
      sub_batch_cnt_(sub_batch_cnt),
      two_write_queues_(two_write_queues),
      first_prepare_batch_(first_prepare_batch),
      for_prepare_(for_prepare),
      unprep_seqs_(unprep_seqs),
      xid_(xid),
      two_phase_handle_(two_phase_handle) {
  (void)two_write_queues_;  // to silence unused private field warning
}

Status GaussdbTxnWritePreReleaseCallback::Callback(SequenceNumber prepare_seq,
                                                   bool is_mem_disabled
                                                   __attribute__((__unused__)),
                                                   uint64_t log_number,
                                                   size_t /*index*/,
                                                   size_t /*total*/) {
  // TODO(ljj): optimizie lock acquisition
  // assert(index < total);
  // To reduce the cost of lock acquisition competing with the concurrent
  // prepare requests, lock on the first callback and unlock on the last.
  // const bool do_lock = !two_write_queues_ || index == 0;
  // const bool do_unlock = !two_write_queues_ || index + 1 == total;
  // Always Prepare from the main queue
  assert(!two_write_queues_ || !is_mem_disabled ||
         !sub_batch_cnt_);  // implies the 1st queue
  // TEST_SYNC_POINT("AddPreparedCallback::AddPrepared::begin:pause");
  // TEST_SYNC_POINT("AddPreparedCallback::AddPrepared::begin:resume");
  if (for_prepare_) {
    std::vector<SequenceNumber> unprepare_seqs;
    for (const auto& s : unprep_seqs_) {
      for (size_t i = 0; i < s.second; i++) {
        unprepare_seqs.emplace_back(s.first + i);
      }
    }
    assert(!sub_batch_cnt_);

    db_->AddPrepared(unprepare_seqs, xid_);

    // after prepare log + csnlog has been written, set prepare info and do not
    // delay checkpoint anymore
    if (two_phase_handle_) {
      assert(log_number != 0);
      two_phase_handle_->SetPrepared(log_number, unprep_seqs_);
    }
  } else {
    if (!db_impl_->immutable_db_options()
             .allow_reuse_aborted_lsn_after_recovery) {
      db_->AddWritten(prepare_seq, sub_batch_cnt_, xid_);
    } else {
      std::vector<SequenceNumber> unprepare_seqs;
      for (size_t i = 0; i < sub_batch_cnt_; i++) {
        unprepare_seqs.emplace_back(prepare_seq + i);
      }
      db_->AddWritten(unprepare_seqs, xid_);
    }
  }
  // TEST_SYNC_POINT("AddPreparedCallback::AddPrepared::end");
  if (db_impl_->immutable_db_options().txndb_keep_min_log_policy ==
      TxnDBKeepMinLogPolicy::kDoNotKeepLog) {
    // do nothing
  } else if (db_impl_->immutable_db_options().txndb_keep_min_log_policy ==
                 TxnDBKeepMinLogPolicy::kKeepEarliestPrepareLog &&
             for_prepare_) {
    assert(log_number != 0);
    db_impl_->logs_with_prep_tracker()->MarkLogAsContainingPrepSection(
        log_number);
  } else if (db_impl_->immutable_db_options().txndb_keep_min_log_policy ==
                 TxnDBKeepMinLogPolicy::kKeepEarliestWalLog &&
             first_prepare_batch_) {
    assert(log_number != 0);
    db_impl_->logs_with_prep_tracker()->MarkLogAsContainingPrepSection(
        log_number);
  }
  return Status::OK();
}

GaussdbTxnDBGetOldestSnapshot::GaussdbTxnDBGetOldestSnapshot(
    GaussdbTxnDB* gaussdb)
    : gaussdb_(gaussdb) {}

GaussdbTxnDBGetOldestSnapshot::~GaussdbTxnDBGetOldestSnapshot() {}

SequenceNumber GaussdbTxnDBGetOldestSnapshot::GetOldestSnapshotSeqno() {
  return gaussdb_->GetOldestSequenceNumber();
}

}  // namespace ROCKSDB_NAMESPACE