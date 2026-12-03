#include "utilities/transactions/gaussdb/gaussdb_txn_db.h"

#include "utilities/transactions/gaussdb/callback.h"

namespace ROCKSDB_NAMESPACE {
namespace {

struct DeltaTerminalOutcome {
  uint64_t db_id = 0;
  SequenceNumber sequence = 0;
  CommitSequenceNumber csn = kInvalidCsn;
};

// Repeated CU seeks on one query worker open fresh iterators. Retain only
// authoritative terminal results across those iterators, with a fixed memory
// cost and no shared cache lock. The id is never reused on reopen.
DeltaTerminalOutcome& DeltaOutcomeSlot(uint64_t db_id, SequenceNumber seq) {
  static thread_local std::array<DeltaTerminalOutcome, 4096> outcomes;
  return outcomes[(seq ^ (seq >> 12) ^ (db_id * 1319)) % outcomes.size()];
}

bool TerminalVisible(CommitSequenceNumber csn, CommitSequenceNumber snapshot) {
  return CSNIsFrozen(csn) || (CSNIsCommitted(csn) && GetCSN(csn) < snapshot);
}

}  // namespace

uint64_t GaussdbTxnDB::NewDeltaReadCacheId() {
  static std::atomic<uint64_t> next{1};
  return next.fetch_add(1, std::memory_order_relaxed);
}

GaussdbTxnReadCallback::GaussdbTxnReadCallback(
    GaussdbTxnDB* db, SequenceNumber snapshot, SequenceNumber command_seq, CommitSequenceNumber csn,
    SequenceNumber oldest_lsn,
    const std::map<SequenceNumber, size_t>& unprep_seqs, bool is_secondary,
    bool reuse_delta_outcomes)
    // Pass our last uncommitted seq as the snapshot to the parent class to
    // ensure that the parent will not prematurely filter out own writes. We
    // will do the exact comparison against snapshots in IsVisibleFullCheck
    // override.
    : ReadCallback(snapshot, oldest_lsn),
      gaussdb_(db),
      unprep_seqs_(unprep_seqs),
      snapshot_(snapshot),
      command_seq_(command_seq),
      csn_(csn),
      oldest_lsn_(oldest_lsn),
      is_secondary_(is_secondary),
      delta_cache_id_(reuse_delta_outcomes && !is_secondary
                          ? db->delta_read_cache_id_
                          : 0) {}

bool GaussdbTxnReadCallback::IsVisibleFullCheck(SequenceNumber seq) {
  // Secondary has no transaction writes, skip unprep_seqs check.
  if (!is_secondary_) {
    // Since unprep_seqs maps prep_seq => prepare_batch_cnt, to check if seq is
    // in unprep_seqs, we have to check if seq is equal to prep_seq or any of
    // the prepare_batch_cnt seq nums after it.
    if (IsInUnprepareSeqs(unprep_seqs_, seq)) {
      if (command_seq_ < seq) {
        return false;
      }
      return true;
    }
  }

  if (is_secondary_) return gaussdb_->IsInSnapshot(seq, csn_);
  auto& outcome = terminal_outcomes_[seq % terminal_outcomes_.size()];
  if (outcome.sequence == seq && outcome.csn != COMMITSEQNO_INVALID) {
    return TerminalVisible(outcome.csn, csn_);
  }
  DeltaTerminalOutcome* shared_outcome = nullptr;
  if (delta_cache_id_ != 0) {
    shared_outcome = &DeltaOutcomeSlot(delta_cache_id_, seq);
    if (shared_outcome->db_id == delta_cache_id_ &&
        shared_outcome->sequence == seq &&
        seq >= gaussdb_->GetTruncateSequenceNumber()) {
      outcome = {seq, shared_outcome->csn};
      return TerminalVisible(outcome.csn, csn_);
    }
  }
  CommitSequenceNumber terminal;
  const bool visible = gaussdb_->IsInSnapshot(seq, csn_, &terminal);
  if (terminal != COMMITSEQNO_INVALID) {
    outcome = {seq, terminal};
    if (shared_outcome != nullptr) {
      *shared_outcome = {delta_cache_id_, seq, terminal};
    }
  }
  return visible;
}

void GaussdbTxnReadCallback::Refresh(SequenceNumber seq) {
  max_visible_seq_ = std::max(max_visible_seq_, seq);
  snapshot_ = seq;
}

GaussdbTxnCommitPreReleaseCallback::GaussdbTxnCommitPreReleaseCallback(
    GaussdbTxnDB* db, DBImpl* db_impl,
    const std::map<SequenceNumber, size_t>& unprep_seqs, size_t data_batch_cnt,
    bool publish_seq, CommitSequenceNumber csn, bool for_rollback,
    TwoPhaseTxnHandle* two_phase_handle, Xid data_xid)
    : db_(db),
      db_impl_(db_impl),
      unprep_seqs_(unprep_seqs),
      data_batch_cnt_(data_batch_cnt),
      includes_data_(data_batch_cnt_ > 0),
      publish_seq_(publish_seq),
      csn_(csn),
      for_rollback_(for_rollback),
      two_phase_handle_(two_phase_handle),
      data_xid_(data_xid) {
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
  Status status = db_->SetSequenceSpanStatus(
      unprep_seqs_, for_rollback_ ? COMMITSEQNO_ABORTED : csn_, commit_seq,
      includes_data_ ? data_batch_cnt_ : 0);
  if (!status.ok()) return status;
  if (includes_data_) {
    db_->MapDataBatchEnd(data_xid_, last_commit_seq);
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
  if (for_prepare_) {
    assert(!sub_batch_cnt_);
    Status status = db_->SetSequenceSpanStatus(
        unprep_seqs_, PackXidAndCommitInProgress(xid_));
    if (!status.ok()) return status;

    // after prepare log + csnlog has been written, set prepare info and do not
    // delay checkpoint anymore
    if (two_phase_handle_) {
      assert(log_number != 0);
      two_phase_handle_->SetPrepared(log_number, unprep_seqs_);
    }
  } else {
    db_->AddWritten(prepare_seq, sub_batch_cnt_, xid_);
    db_->MapDataBatchEnd(xid_, prepare_seq + sub_batch_cnt_ - 1);
  }
  const auto policy =
      db_impl_->immutable_db_options().txndb_keep_min_log_policy;
  if (log_number != 0 &&
      ((policy == TxnDBKeepMinLogPolicy::kKeepEarliestWalLog &&
        first_prepare_batch_) ||
       (policy == TxnDBKeepMinLogPolicy::kKeepEarliestPrepareLog &&
        for_prepare_) ||
       // State-file retention still needs the prepare WAL until the state
       // file has been durably published. Ordinary Flush() may advance the
       // MANIFEST before CheckpointTwoPhaseTxns runs.
       (policy == TxnDBKeepMinLogPolicy::kDoNotKeepLog && for_prepare_))) {
    // Pair with GaussdbTxn::MarkLogAsHavingPrepSectionFlushed. Register before
    // publication so a concurrent flush/checkpoint cannot retire this WAL
    // while the transaction is still in progress or prepared.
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
