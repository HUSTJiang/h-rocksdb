//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include "utilities/transactions/gaussdb/gaussdb_txn.h"

#include "db/db_impl/db_impl.h"
#include "db/write_batch_internal.h"
#include "delta/hotspot_manager.h"
#include "logging/logging.h"
#include "rocksdb/status.h"
#include "util/cast_util.h"
#include "utilities/transactions/gaussdb/callback.h"
#include "utilities/transactions/gaussdb/gaussdb_txn_db.h"
#include "utilities/transactions/gaussdb/gaussdb_utils.h"
#include "utilities/transactions/write_prepared_txn_db.h"
#include "utilities/write_batch_with_index/write_batch_with_index_internal.h"

namespace ROCKSDB_NAMESPACE {

GaussdbTxn::GaussdbTxn(GaussdbTxnDB* txn_db, const WriteOptions& write_options,
                       const TransactionOptions& txn_options)
    // gaussdb txn use writebatchwithindex with overwrite = false
    : PessimisticTransaction(txn_db, write_options, txn_options, false, false),
      gaussdb_(txn_db),
      last_log_number_(0),
      prepare_log_number_(0),
      recovered_txn_(false),
      derived_txn_(false),
      base_txn_(nullptr),
      need_two_phase_handle_(
          db_impl_->immutable_db_options_.txndb_keep_min_log_policy ==
          TxnDBKeepMinLogPolicy::kDoNotKeepLog),
      two_phase_handle_(nullptr) {
  // Call Initialize outside PessimisticTransaction constructor otherwise it
  // would skip overridden functions in GaussdbTxn since they are not
  // defined yet in the constructor of PessimisticTransaction
  Initialize(txn_options);
  if (txn_options.write_batch_flush_threshold < 0) {
    write_batch_flush_threshold_ =
        txn_db_impl_->GetTxnDBOptions().default_write_batch_flush_threshold;
  } else {
    write_batch_flush_threshold_ = txn_options.write_batch_flush_threshold;
  }

  meta_write_options = write_options;
  meta_write_options.disableWAL = false;
  meta_write_options.assign_order = false;
}

GaussdbTxn::GaussdbTxn(GaussdbTxnDB* txn_db, const WriteOptions& write_options,
                       const TransactionOptions& txn_options,
                       Transaction* base_txn)
    // gaussdb txn use writebatchwithindex with overwrite = false
    : PessimisticTransaction(txn_db, write_options, txn_options, false, false),
      gaussdb_(txn_db),
      last_log_number_(0),
      prepare_log_number_(0),
      recovered_txn_(false),
      derived_txn_(true),
      base_txn_(static_cast_with_check<GaussdbTxn>(base_txn)),
      base_txn_unprep_seqs_(
          static_cast_with_check<GaussdbTxn>(base_txn)->unprep_seqs_),
      need_two_phase_handle_(
          db_impl_->immutable_db_options_.txndb_keep_min_log_policy ==
          TxnDBKeepMinLogPolicy::kDoNotKeepLog),
      two_phase_handle_(nullptr) {
  PessimisticTransaction::Initialize(txn_options);

  flushed_save_points_.reset(nullptr);
  unflushed_save_points_.reset(nullptr);
  recovered_txn_ = false;
  assert(active_iterators_.empty());
  active_iterators_.clear();
  assert(active_internal_iterators_.empty());
  active_internal_iterators_.clear();
  untracked_keys_.clear();
  pending_gdct_fast_path_deletes_.clear();
}

GaussdbTxn::~GaussdbTxn() {
  if (!unprep_seqs_.empty()) {
    // for recovered txn, WAL log may be truncated, in which case log_number_
    // is 0
    InvariantCheckForLogNumber();
    assert(GetId() > 0);
    assert(!name_.empty());

    // We should rollback regardless of GetState, but some unit tests that
    // test crash recovery run the destructor assuming that rollback does not
    // happen, so that rollback during recovery can be exercised.
    if (GetState() == STARTED || GetState() == LOCKS_STOLEN) {
      auto s = RollbackInternal();
      assert(s.ok());
      if (!s.ok()) {
        ROCKS_LOG_FATAL(
            gaussdb_->info_log_,
            "Rollback of GaussdbTxn transaction failed in destructor: %s",
            s.ToString().c_str());
      }
      MarkLogAsHavingPrepSectionFlushed();
    }
  }

  // Clear the tracked locks so that ~PessimisticTransaction does not
  // try to unlock keys for recovered transactions.
  if (recovered_txn_) {
    tracked_locks_->Clear();
    gaussdb_->UnregisterRecoveredPreparedTxn(this);
  }

  assert(gaussdb_->DestructTransactionInvariantCheck(derived_txn_, base_txn_));
}

void GaussdbTxn::Initialize(const TransactionOptions& txn_options) {
  PessimisticTransaction::Initialize(txn_options);
  if (txn_options.write_batch_flush_threshold < 0) {
    write_batch_flush_threshold_ =
        txn_db_impl_->GetTxnDBOptions().default_write_batch_flush_threshold;
  } else {
    write_batch_flush_threshold_ = txn_options.write_batch_flush_threshold;
  }

  unprep_seqs_.clear();
  flushed_save_points_.reset(nullptr);
  unflushed_save_points_.reset(nullptr);
  recovered_txn_ = false;
  assert(active_iterators_.empty());
  active_iterators_.clear();
  assert(active_internal_iterators_.empty());
  active_internal_iterators_.clear();
  untracked_keys_.clear();
  pending_gdct_fast_path_deletes_.clear();
}

SequenceNumber GaussdbTxn::CalcMaxUnprepSeqBarrier() const {
  if (unprep_seqs_.empty()) {
    return 0;
  }
  const auto& last = *unprep_seqs_.rbegin();
  return last.first + static_cast<SequenceNumber>(last.second) - 1;
}

Status GaussdbTxn::HandleWrite(std::function<Status()> do_write) {
  Status s;
  if (active_iterators_.empty() && active_internal_iterators_.empty()) {
    s = MaybeFlushWriteBatchToDB();
    if (!s.ok()) {
      return s;
    }
  }
  s = do_write();
  return s;
}

Status GaussdbTxn::Put(ColumnFamilyHandle* column_family, const Slice& key,
                       const Slice& value, const bool assume_tracked) {
  return HandleWrite([&]() {
    return TransactionBaseImpl::Put(column_family, key, value, assume_tracked);
  });
}

Status GaussdbTxn::Put(ColumnFamilyHandle* column_family, const SliceParts& key,
                       const SliceParts& value, const bool assume_tracked) {
  return HandleWrite([&]() {
    return TransactionBaseImpl::Put(column_family, key, value, assume_tracked);
  });
}

Status GaussdbTxn::PutIfUnique(const ReadOptions& read_options, ColumnFamilyHandle* column_family,
                               const Slice& key, const Slice& value, const bool assume_tracked) {
  return HandleWrite([&]() {
    if (read_options.snapshot_csn == kInvalidCsn) {
      return Status::TxnSnapshotNotSet("GaussdbTxn Get must set snapshot_csn");
    }

    SequenceNumber oldest_lsn = gaussdb_->GetTruncateSequenceNumber();
    SequenceNumber snap_seq = db_impl_->GetLatestSequenceNumber();
    GaussdbTxnReadCallback callback(gaussdb_, snap_seq, read_options.snapshot_csn,
                                    oldest_lsn, GetUnpreparedSequenceNumbers());

    return TransactionBaseImpl::PutIfUnique(read_options, column_family, key, value,
                                            &callback, assume_tracked);
  });
}

Status GaussdbTxn::MultiPutIfUnique(const ReadOptions& read_options, ColumnFamilyHandle* column_family,
                                    const size_t num_keys, const Slice* keys, const Slice* values,
                                    const bool sorted_input, const bool assume_tracked) {

  return HandleWrite([&]() {
    if (read_options.snapshot_csn == kInvalidCsn) {
      return Status::TxnSnapshotNotSet("GaussdbTxn Get must set snapshot_csn");
    }

    SequenceNumber oldest_lsn = gaussdb_->GetTruncateSequenceNumber();
    SequenceNumber snap_seq = db_impl_->GetLatestSequenceNumber();
    GaussdbTxnReadCallback callback(gaussdb_, snap_seq, read_options.snapshot_csn,
                                    oldest_lsn, GetUnpreparedSequenceNumbers());

    return TransactionBaseImpl::MultiPutIfUnique(read_options, column_family,
                                                 num_keys, keys, values,
                                                 &callback, sorted_input, assume_tracked);
  });
}

Status GaussdbTxn::Merge(ColumnFamilyHandle* column_family, const Slice& key,
                         const Slice& value, const bool assume_tracked) {
  return HandleWrite([&]() {
    return TransactionBaseImpl::Merge(column_family, key, value,
                                      assume_tracked);
  });
}

bool GaussdbTxn::CanAttemptGDCTDeleteFastPath(
    ColumnFamilyHandle* column_family) const {
  if (validation_csn_ == kInvalidCsn || merge_scan_min_csn_ == 0) {
    return false;
  }
  if (save_points_ != nullptr && !save_points_->empty()) {
    return false;
  }
  auto* hotspot_mgr = db_impl_->GetHotspotManager();
  if (hotspot_mgr == nullptr) {
    return false;
  }
  if (!hotspot_mgr->IsGDCTDeleteFastPathEnabled()) {
    return false;
  }

  ColumnFamilyHandle* cfh =
      column_family != nullptr ? column_family : db_impl_->DefaultColumnFamily();
  return cfh != nullptr && hotspot_mgr->IsDeltaColumnFamily(cfh->GetName());
}

bool GaussdbTxn::ShouldUseGDCTDeleteFastPath(
    ColumnFamilyHandle* column_family, const Slice& key,
    GDCTKey* gdct_key) const {
  if (!CanAttemptGDCTDeleteFastPath(column_family)) return false;
  auto* hotspot_mgr = db_impl_->GetHotspotManager();
  assert(hotspot_mgr != nullptr);
  return hotspot_mgr->ExtractGDCTKey(key, gdct_key);
}

Status GaussdbTxn::ShouldSkipGDCTDeleteFastPathForInvisibleKey(
    ColumnFamilyHandle* column_family, const Slice& key, bool* skip) {
  assert(skip != nullptr);
  *skip = false;
  if (validation_csn_ == kInvalidCsn || xid_ == kInvalidXid) {
    return Status::OK();
  }

  ReadOptions read_options;
  read_options.snapshot_csn = validation_csn_;
  read_options.xmin = xid_;

  std::string value_buf;
  PinnableSlice value(&value_buf);
  Status s = Get(read_options, column_family, key, &value);
  if (s.IsNotFound()) {
    *skip = true;
    return Status::OK();
  }
  return s;
}

bool GaussdbTxn::HasPendingGDCTDeleteFastPathMarker(
    const GDCTKey& gdct_key) const {
  for (const auto& pending : pending_gdct_fast_path_deletes_) {
    if (pending.gdct_key == gdct_key) {
      return true;
    }
  }
  return false;
}

bool GaussdbTxn::ShouldSkipDuplicateGDCTDeleteFastPathLocks() const {
  auto* hotspot_mgr = db_impl_->GetHotspotManager();
  return hotspot_mgr != nullptr &&
         hotspot_mgr->ShouldSkipDuplicateGDCTDeleteFastPathLocks();
}

Status GaussdbTxn::RecordGDCTDeleteFastPathMarker(
    ColumnFamilyHandle* column_family, const Slice& key,
    const GDCTKey& gdct_key, bool marker_exists, bool skipped_lock) {
  if (!marker_exists) {
    Status s = GetBatchForWrite()->Delete(column_family, key);
    if (!s.ok()) {
      return s;
    }
    pending_gdct_fast_path_deletes_.push_back({gdct_key});
  }

  if (auto* hotspot_mgr = db_impl_->GetHotspotManager()) {
    hotspot_mgr->RecordGDCTDeleteFastPath(!marker_exists, skipped_lock);
  }
  ++num_deletes_;
  return Status::OK();
}

Status GaussdbTxn::Delete(ColumnFamilyHandle* column_family, const Slice& key,
                          const bool assume_tracked) {
  return HandleWrite([&]() {
    GDCTKey gdct_key;
    if (ShouldUseGDCTDeleteFastPath(column_family, key, &gdct_key)) {
      const bool marker_exists =
          HasPendingGDCTDeleteFastPathMarker(gdct_key);
      if (!marker_exists) {
        bool skip_invisible_key = false;
        Status visible = ShouldSkipGDCTDeleteFastPathForInvisibleKey(
            column_family, key, &skip_invisible_key);
        if (!visible.ok()) {
          return visible;
        }
        if (skip_invisible_key) {
          return Status::OK();
        }
      }
      const bool skipped_lock =
          marker_exists && ShouldSkipDuplicateGDCTDeleteFastPathLocks();
      if (!skipped_lock) {
        const bool do_validate = !assume_tracked;
        Status s = TryLock(column_family, key, false /* read_only */,
                           true /* exclusive */, do_validate, assume_tracked);
        if (!s.ok()) {
          return s;
        }
      }
      return RecordGDCTDeleteFastPathMarker(
          column_family, key, gdct_key, marker_exists, skipped_lock);
    }
    return TransactionBaseImpl::Delete(column_family, key, assume_tracked);
  });
}

Status GaussdbTxn::Delete(ColumnFamilyHandle* column_family,
                          const SliceParts& key, const bool assume_tracked) {
  return HandleWrite([&]() {
    if (CanAttemptGDCTDeleteFastPath(column_family)) {
      size_t key_size = 0;
      for (int i = 0; i < key.num_parts; ++i) {
        key_size += key.parts[i].size();
      }
      std::string key_buf;
      key_buf.reserve(key_size);
      for (int i = 0; i < key.num_parts; ++i) {
        key_buf.append(key.parts[i].data(), key.parts[i].size());
      }

      GDCTKey gdct_key;
      Slice key_slice(key_buf);
      if (ShouldUseGDCTDeleteFastPath(column_family, key_slice, &gdct_key)) {
        const bool marker_exists =
            HasPendingGDCTDeleteFastPathMarker(gdct_key);
        if (!marker_exists) {
          bool skip_invisible_key = false;
          Status visible = ShouldSkipGDCTDeleteFastPathForInvisibleKey(
              column_family, key_slice, &skip_invisible_key);
          if (!visible.ok()) {
            return visible;
          }
          if (skip_invisible_key) {
            return Status::OK();
          }
        }
        const bool skipped_lock =
            marker_exists && ShouldSkipDuplicateGDCTDeleteFastPathLocks();
        if (!skipped_lock) {
          const bool do_validate = !assume_tracked;
          Status s = TryLock(column_family, key_slice, false /* read_only */,
                             true /* exclusive */, do_validate,
                             assume_tracked);
          if (!s.ok()) {
            return s;
          }
        }
        return RecordGDCTDeleteFastPathMarker(column_family, key_slice,
                                             gdct_key, marker_exists,
                                             skipped_lock);
      }
    }
    return TransactionBaseImpl::Delete(column_family, key, assume_tracked);
  });
}

Status GaussdbTxn::SingleDelete(ColumnFamilyHandle* column_family,
                                const Slice& key, const bool assume_tracked) {
  return HandleWrite([&]() {
    return TransactionBaseImpl::SingleDelete(column_family, key,
                                             assume_tracked);
  });
}

Status GaussdbTxn::SingleDelete(ColumnFamilyHandle* column_family,
                                const SliceParts& key,
                                const bool assume_tracked) {
  return HandleWrite([&]() {
    return TransactionBaseImpl::SingleDelete(column_family, key,
                                             assume_tracked);
  });
}

// GaussdbTxn::RebuildFromWriteBatch is only called on recovery. For
// GaussdbTxn, the write batches have already been written into the
// database during WAL replay, so all we have to do is just to "retrack" the key
// so that rollbacks are possible.
//
// Calling TryLock instead of TrackKey is also possible, but as an optimization,
// recovered transactions do not hold locks on their keys. This follows the
// implementation in PessimisticTransactionDB::Initialize where we set
// skip_concurrency_control to true.
Status GaussdbTxn::RebuildFromWriteBatch(WriteBatch* wb) {
  struct TrackKeyHandler : public WriteBatch::Handler {
    GaussdbTxn* txn_;
    bool rollback_merge_operands_;

    TrackKeyHandler(GaussdbTxn* txn, bool rollback_merge_operands)
        : txn_(txn), rollback_merge_operands_(rollback_merge_operands) {}

    Status PutCF(uint32_t cf, const Slice& key, const Slice&) override {
      txn_->TrackKey(cf, key.ToString(), kMaxSequenceNumber,
                     false /* read_only */, true /* exclusive */);
      return Status::OK();
    }

    Status DeleteCF(uint32_t cf, const Slice& key) override {
      txn_->TrackKey(cf, key.ToString(), kMaxSequenceNumber,
                     false /* read_only */, true /* exclusive */);
      return Status::OK();
    }

    Status SingleDeleteCF(uint32_t cf, const Slice& key) override {
      txn_->TrackKey(cf, key.ToString(), kMaxSequenceNumber,
                     false /* read_only */, true /* exclusive */);
      return Status::OK();
    }

    Status MergeCF(uint32_t cf, const Slice& key, const Slice&) override {
      if (rollback_merge_operands_) {
        txn_->TrackKey(cf, key.ToString(), kMaxSequenceNumber,
                       false /* read_only */, true /* exclusive */);
      }
      return Status::OK();
    }

    // Recovered batches do not contain 2PC markers.
    Status MarkBeginPrepare(bool) override { return Status::InvalidArgument(); }

    Status MarkEndPrepare(const Slice&) override {
      return Status::InvalidArgument();
    }

    Status MarkNoop(bool) override { return Status::InvalidArgument(); }

    Status MarkCommit(const Slice&) override {
      return Status::InvalidArgument();
    }

    Status MarkRollback(const Slice&) override {
      return Status::InvalidArgument();
    }

    Status MarkEndPrepareXIDAndLSN(
        const Slice&, const std::map<SequenceNumber, size_t>&) override {
      return Status::InvalidArgument();
    }

    Status MarkCommitXIDAndCSNAndLSN(
        const Slice&, CommitSequenceNumber,
        const std::map<SequenceNumber, size_t>&) override {
      return Status::InvalidArgument();
    }

    Status MarkRollbackXIDAndLSN(
        const Slice&, const std::map<SequenceNumber, size_t>&) override {
      return Status::InvalidArgument();
    }

    Status MarkRollbackToSavePointXIDAndLSN(
        const Slice&, const std::map<SequenceNumber, size_t>&) override {
      return Status::InvalidArgument();
    }
  };

  TrackKeyHandler handler(this,
                          gaussdb_->txn_db_options_.rollback_merge_operands);
  return wb->Iterate(&handler);
}

Status GaussdbTxn::MaybeFlushWriteBatchToDB() {
  const bool kPrepared = true;
  Status s;
  if (write_batch_flush_threshold_ > 0 &&
      write_batch_.GetWriteBatch()->Count() > 0 &&
      write_batch_.GetDataSize() >
          static_cast<size_t>(write_batch_flush_threshold_)) {
    assert(GetState() != PREPARED);
    s = FlushWriteBatchToDB(!kPrepared);
  }
  return s;
}

Status GaussdbTxn::FlushWriteBatchToDB(bool prepared) {
  // If the current write batch contains savepoints, then some special handling
  // is required so that RollbackToSavepoint can work.
  //
  // RollbackToSavepoint is not supported after Prepare() is called, so only do
  // this for unprepared batches.
  if (!prepared && unflushed_save_points_ != nullptr &&
      !unflushed_save_points_->empty()) {
    return FlushWriteBatchWithSavePointToDB();
  }

  return FlushWriteBatchToDBInternal(prepared);
}

Status GaussdbTxn::FlushWriteBatchToDBInternal(bool prepared) {
  if (name_.empty()) {
    assert(!prepared);
#ifndef NDEBUG
    static std::atomic_ullong autogen_id{1};
    // To avoid changing all tests to call SetName, just autogenerate one.
    if (gaussdb_->txn_db_options_.autogenerate_name) {
      auto s = SetName(std::to_string(autogen_id.fetch_add(1)));
      assert(s.ok());
    } else
#endif
    {
      return Status::InvalidArgument("Cannot write to DB without SetName.");
    }
  }

  struct UntrackedKeyHandler : public WriteBatch::Handler {
    GaussdbTxn* txn_;
    bool rollback_merge_operands_;

    UntrackedKeyHandler(GaussdbTxn* txn, bool rollback_merge_operands)
        : txn_(txn), rollback_merge_operands_(rollback_merge_operands) {}

    Status AddUntrackedKey(uint32_t cf, const Slice& key) {
      auto str = key.ToString();
      PointLockStatus lock_status =
          txn_->tracked_locks_->GetPointLockStatus(cf, str);
      if (!lock_status.locked) {
        txn_->untracked_keys_[cf].push_back(str);
      }
      return Status::OK();
    }

    Status PutCF(uint32_t cf, const Slice& key, const Slice&) override {
      return AddUntrackedKey(cf, key);
    }

    Status DeleteCF(uint32_t cf, const Slice& key) override {
      return AddUntrackedKey(cf, key);
    }

    Status SingleDeleteCF(uint32_t cf, const Slice& key) override {
      return AddUntrackedKey(cf, key);
    }

    Status MergeCF(uint32_t cf, const Slice& key, const Slice&) override {
      if (rollback_merge_operands_) {
        return AddUntrackedKey(cf, key);
      }
      return Status::OK();
    }

    // The only expected 2PC marker is the initial Noop marker.
    Status MarkNoop(bool empty_batch) override {
      return empty_batch ? Status::OK() : Status::InvalidArgument();
    }

    Status MarkBeginPrepare(bool) override { return Status::InvalidArgument(); }

    Status MarkEndPrepare(const Slice&) override {
      return Status::InvalidArgument();
    }

    Status MarkCommit(const Slice&) override {
      return Status::InvalidArgument();
    }

    Status MarkRollback(const Slice&) override {
      return Status::InvalidArgument();
    }

    Status MarkEndPrepareXIDAndLSN(
        const Slice&, const std::map<SequenceNumber, size_t>&) override {
      return Status::InvalidArgument();
    }

    Status MarkCommitXIDAndCSNAndLSN(
        const Slice&, CommitSequenceNumber,
        const std::map<SequenceNumber, size_t>&) override {
      return Status::InvalidArgument();
    }

    Status MarkRollbackXIDAndLSN(
        const Slice&, const std::map<SequenceNumber, size_t>&) override {
      return Status::InvalidArgument();
    }

    Status MarkRollbackToSavePointXIDAndLSN(
        const Slice&, const std::map<SequenceNumber, size_t>&) override {
      return Status::InvalidArgument();
    }
  };

  WriteBatch* batch = GetWriteBatch()->GetWriteBatch();

  // There is two cases in which no need to flush batch to db:
  // 1. for unprepare batch which has no data
  // 2. for prepared, no batches flush to db before and no data in prepared
  //    batch -> txn has no write
  if (batch->Count() == 0 &&
      ((!prepared) || (prepared && unprep_seqs_.empty()))) {
    ROCKS_LOG_INFO(db_impl_->immutable_db_options().info_log,
                   "Txn[%llu]'s %s batch has no write, no need to flush to db",
                   xid_, prepared ? "prepared" : "unprepared");
    return Status::OK();
  }

  // Flush writebatch to db before actually do prepare, then prepare batch will
  // not have data, then unprep_seqs will include all seqs of this txn.
  // After this change:
  //    1. prepare with data will allocate (1 + batch_cnt) seqs
  //    2. prepare without data will allocate 1 seqs
  if (prepared && batch->Count() > 0) {
    Status s = FlushWriteBatchToDBInternal(false);
    if (!s.ok()) {
      return s;
    }
  }

  Status s;
  // TODO(lth): Reduce duplicate code with WritePrepared prepare logic.
  WriteOptions *write_options_ptr = nullptr;
  const bool WRITE_AFTER_COMMIT = true;
  const bool first_prepare_batch = log_number_ == 0;
  // MarkEndPrepare will change Noop marker to the appropriate marker.
  if (!prepared) {
    s = WriteBatchInternal::MarkEndPrepare(batch, name_, !WRITE_AFTER_COMMIT,
                                           true);
    write_options_ptr = &write_options_;
  } else {
    // NOTICE: because the seq of writebatch is allocated only after it's
    // written to wal, unprep_seqs does not include seq of data in prepare batch
    s = WriteBatchInternal::MarkEndPrepareXIDAndLSN(batch, name_, unprep_seqs_);
    // there is no need to allocate sequence number to prepare only batch
    write_options_ptr = &meta_write_options;

    if (need_two_phase_handle_) {
      two_phase_handle_ = gaussdb_->CreateTwoPhaseTxnHandle(xid_);
      if (!two_phase_handle_) {
        return Status::Aborted("create two phase handle failed, xid " + name_);
      }
      // set preparing to delay checkpoint to prevent txn state loss because
      // below concurrency:
      //  1. txn1 write prepare log: lsn1
      //  2. checkpoint redo: lsn2 > lsn1
      //  3. checkpoint csnlog(not include txn1's prepare csnlog)
      //  4. checkpoint two phase file(not include txn1 state file)
      //  5. checkpoint finish
      //  6. crash
      //  7. after recover, txn1 commit state is lost
      two_phase_handle_->SetPreparing();
    }
  }

  assert(s.ok());
  const bool include_data = (batch->Count() != 0);
  // For each duplicate key we account for a new sub-batch
  size_t batch_cnt = include_data ? GetWriteBatch()->SubBatchCnt() : 1;
  // if subbatchcnt = 1, optimize memtable write using writebachwithindex
  if (include_data && batch_cnt == 1) {
    batch->SetIndex(GetWriteBatch());
  }
  WriteBatch* write_batch = batch;
  std::unique_ptr<WriteBatch> gdct_wal_batch;
  bool batch_index_set = include_data && batch_cnt == 1;
  if (include_data && validation_csn_ != kInvalidCsn &&
      !pending_gdct_fast_path_deletes_.empty()) {
    auto* hotspot_mgr = db_impl_->GetHotspotManager();
    if (hotspot_mgr != nullptr &&
        hotspot_mgr->IsGDCTBarrierWALPersistEnabled()) {
      std::vector<GDCTKey> gdct_keys;
      gdct_keys.reserve(pending_gdct_fast_path_deletes_.size());
      for (const auto& pending : pending_gdct_fast_path_deletes_) {
        gdct_keys.push_back(pending.gdct_key);
      }
      gdct_wal_batch.reset(new WriteBatch());
      s = hotspot_mgr->AppendBarrierRecoveryBeginLogData(
          gdct_wal_batch.get(), xid_, merge_scan_min_csn_, gdct_keys);
      if (s.ok()) {
        s = WriteBatchInternal::Append(gdct_wal_batch.get(), batch);
      }
      if (s.ok()) {
        s = hotspot_mgr->AppendBarrierRecoveryEndLogData(
            gdct_wal_batch.get());
      }
      if (!s.ok()) {
        batch->SetIndex(nullptr);
        return s;
      }
      batch->SetIndex(nullptr);
      batch_index_set = false;
      write_batch = gdct_wal_batch.get();
    }
  }
  // update_lsn_log better to be called in the pre-release callback otherwise
  // there is a non-zero chance of max advancing prepare_seq and readers assume
  // the data as committed. Also having it in the PreReleaseCallback allows
  // in-order addition of prepared entries to lsn_csn_log and hence enables an
  // optimization.
  GaussdbTxnWritePreReleaseCallback update_lsn_log(
      gaussdb_, db_impl_, include_data ? batch_cnt : 0,
      db_impl_->immutable_db_options().two_write_queues, first_prepare_batch,
      prepared, unprep_seqs_, xid_, two_phase_handle_);
  const bool DISABLE_MEMTABLE = !include_data;
  uint64_t seq_used = kMaxSequenceNumber;
  // log_number_ should refer to the oldest log containing uncommitted data
  // from the current transaction. This means that if log_number_ is set,
  // WriteImpl should not overwrite that value, so set log_used to nullptr if
  // log_number_ is already set.

  const bool set_gdct_tls =
      include_data && validation_csn_ != kInvalidCsn;
  if (set_gdct_tls) {
    auto& ctx = GetGDCTInterceptContext();
    ctx.xid = xid_;
    ctx.scan_min_csn = merge_scan_min_csn_;
    ctx.intercepted_delete = false;
    ctx.valid = true;
  }
  s = db_impl_->WriteImpl(*write_options_ptr, write_batch,
                          /*callback*/ nullptr, &last_log_number_,
                          /*log ref*/ 0, DISABLE_MEMTABLE, &seq_used, batch_cnt,
                          &update_lsn_log);
  const bool intercepted_delete =
      set_gdct_tls && GetGDCTInterceptContext().intercepted_delete;
  if (set_gdct_tls) {
    GetGDCTInterceptContext().valid = false;
  }

  if (batch_index_set) {
    batch->SetIndex(nullptr);
  }
  if (!s.ok()) {
    if (prepared && need_two_phase_handle_) {
      assert(two_phase_handle_);
      DeleteTwoPhaseTxn(false);
    }
    return s;
  }
  // if ok, no need to set handle committed, because already done in commit
  // callback

  if (log_number_ == 0) {
    log_number_ = last_log_number_;
    // first write batch, update xid_oldest_lsn_mapping
    gaussdb_->MapXidToLsn(xid_, seq_used);
  }
  if (prepared) {
    prepare_log_number_ = last_log_number_;
    prepare_batch_cnt_ = batch_cnt;
  }

  assert(!s.ok() || seq_used != kMaxSequenceNumber);
  auto prepare_seq = seq_used;

  // Only call SetId if it hasn't been set yet.
  if (GetId() == 0) {
    SetId(prepare_seq);
  }
  // unprep_seqs_ will also contain prepared seqnos since they are treated in
  // the same way in the prepare/commit callbacks. See the comment on the
  // definition of unprep_seqs_.
  if (include_data) {
    unprep_seqs_[prepare_seq] = batch_cnt;
  }
  if (intercepted_delete) {
    if (auto* hotspot_mgr = db_impl_->GetHotspotManager()) {
      hotspot_mgr->UpdatePendingMergePublishLSN(
          xid_, seq_used + static_cast<SequenceNumber>(batch_cnt) - 1);
    }
  }
  InvariantCheckAfterDBWrite(prepared ? WriteDBReason::Prepare
                                      : WriteDBReason::Write);

  // Reset transaction state.
  if (!prepared) {
    prepare_batch_cnt_ = 0;
    const bool kClear = true;
    TransactionBaseImpl::InitWriteBatch(kClear);
  }

  return s;
}

Status GaussdbTxn::FlushWriteBatchWithSavePointToDB() {
  assert(unflushed_save_points_ != nullptr &&
         unflushed_save_points_->size() > 0);
  assert(save_points_ != nullptr && save_points_->size() > 0);
  assert(save_points_->size() >= unflushed_save_points_->size());

  // Handler class for creating an unprepared batch from a savepoint.
  struct SavePointBatchHandler : public WriteBatch::Handler {
    WriteBatchWithIndex* wb_;
    const std::map<uint32_t, ColumnFamilyHandle*>& handles_;

    SavePointBatchHandler(
        WriteBatchWithIndex* wb,
        const std::map<uint32_t, ColumnFamilyHandle*>& handles)
        : wb_(wb), handles_(handles) {}

    Status PutCF(uint32_t cf, const Slice& key, const Slice& value) override {
      return wb_->Put(handles_.at(cf), key, value);
    }

    Status DeleteCF(uint32_t cf, const Slice& key) override {
      return wb_->Delete(handles_.at(cf), key);
    }

    Status SingleDeleteCF(uint32_t cf, const Slice& key) override {
      return wb_->SingleDelete(handles_.at(cf), key);
    }

    Status MergeCF(uint32_t cf, const Slice& key, const Slice& value) override {
      return wb_->Merge(handles_.at(cf), key, value);
    }

    // The only expected 2PC marker is the initial Noop marker.
    Status MarkNoop(bool empty_batch) override {
      return empty_batch ? Status::OK() : Status::InvalidArgument();
    }

    Status MarkBeginPrepare(bool) override { return Status::InvalidArgument(); }

    Status MarkEndPrepare(const Slice&) override {
      return Status::InvalidArgument();
    }

    Status MarkCommit(const Slice&) override {
      return Status::InvalidArgument();
    }

    Status MarkRollback(const Slice&) override {
      return Status::InvalidArgument();
    }

    Status MarkEndPrepareXIDAndLSN(
        const Slice&, const std::map<SequenceNumber, size_t>&) override {
      return Status::InvalidArgument();
    }

    Status MarkCommitXIDAndCSNAndLSN(
        const Slice&, CommitSequenceNumber,
        const std::map<SequenceNumber, size_t>&) override {
      return Status::InvalidArgument();
    }

    Status MarkRollbackXIDAndLSN(
        const Slice&, const std::map<SequenceNumber, size_t>&) override {
      return Status::InvalidArgument();
    }

    Status MarkRollbackToSavePointXIDAndLSN(
        const Slice&, const std::map<SequenceNumber, size_t>&) override {
      return Status::InvalidArgument();
    }
  };

  // The comparator of the default cf is passed in, similar to the
  // initialization of TransactionBaseImpl::write_batch_. This comparator is
  // only used if the write batch encounters an invalid cf id, and falls back to
  // this comparator.
  WriteBatchWithIndex wb(db_->DefaultColumnFamily()->GetComparator(), 0, false,
                         0, write_options_.protection_bytes_per_key);
  // Swap with write_batch_ so that wb contains the complete write batch. The
  // actual write batch that will be flushed to DB will be built in
  // write_batch_, and will be read by FlushWriteBatchToDBInternal.
  std::swap(wb, write_batch_);
  TransactionBaseImpl::InitWriteBatch();

  size_t prev_boundary = WriteBatchInternal::kHeader;
  const bool kPrepared = true;
  for (size_t i = 0; i < unflushed_save_points_->size() + 1; i++) {
    bool trailing_batch = i == unflushed_save_points_->size();
    SavePointBatchHandler sp_handler(&write_batch_,
                                     *gaussdb_->GetCFHandleMap().get());
    size_t curr_boundary = trailing_batch ? wb.GetWriteBatch()->GetDataSize()
                                          : (*unflushed_save_points_)[i];

    // Construct the partial write batch up to the savepoint.
    //
    // Theoretically, a memcpy between the write batches should be sufficient
    // since the rewriting into the batch should produce the exact same byte
    // representation. Rebuilding the WriteBatchWithIndex index is still
    // necessary though, and would imply doing two passes over the batch though.
    Status s = WriteBatchInternal::Iterate(wb.GetWriteBatch(), &sp_handler,
                                           prev_boundary, curr_boundary);
    if (!s.ok()) {
      return s;
    }

    if (write_batch_.GetWriteBatch()->Count() > 0) {
      // Flush the write batch.
      s = FlushWriteBatchToDBInternal(!kPrepared);
      if (!s.ok()) {
        return s;
      }
    }

    if (!trailing_batch) {
      if (flushed_save_points_ == nullptr) {
        flushed_save_points_.reset(new autovector<GaussdbTxn::SavePoint>());
      }
      flushed_save_points_->emplace_back(unprep_seqs_);
    }

    prev_boundary = curr_boundary;
    const bool kClear = true;
    TransactionBaseImpl::InitWriteBatch(kClear);
  }

  unflushed_save_points_->clear();
  return Status::OK();
}

Status GaussdbTxn::PrepareInternal() {
  const bool kPrepared = true;
  return FlushWriteBatchToDB(kPrepared);
}

Status GaussdbTxn::CommitWithoutPrepareInternal(CommitSequenceNumber csn) {
  if (unprep_seqs_.empty()) {
    assert(log_number_ == 0);
    assert(GetId() == 0);
    return GaussdbTxn::CommitWithoutPrepareInternalWithCsn(csn);
  }

  // TODO(lth): We should optimize commit without prepare to not perform
  // a prepare under the hood.
  auto s = PrepareInternal();
  if (!s.ok()) {
    return s;
  }
  return CommitInternal(csn);
}

void GaussdbTxn::DeleteTwoPhaseTxn(bool finished) {
  if (two_phase_handle_) {
    TEST_SYNC_POINT("Before::DeleteTwoPhaseTxn");
    assert(need_two_phase_handle_);

    if (finished) {
      assert(two_phase_handle_->IsFinished());
      // do nothing, all done during commit callback
    } else {
      assert(!two_phase_handle_->IsFinished());
      two_phase_handle_->SetRollbacked();
    }

    gaussdb_->DeleteTwoPhaseHandle(two_phase_handle_);
    two_phase_handle_ = nullptr;
    TEST_SYNC_POINT("After::DeleteTwoPhaseTxn");
  }
}

Status GaussdbTxn::CommitInternal(CommitSequenceNumber csn) {
  // We take the commit-time batch and append the Commit marker.  The Memtable
  // will ignore the Commit marker in non-recovery mode
  WriteBatch* working_batch = GetCommitTimeWriteBatch();
  const bool empty = working_batch->Count() == 0;
  if (!empty) {
    ROCKS_LOG_ERROR(db_impl_->immutable_db_options().info_log,
                    "Txn[%llu] commit with data", xid_);
    return Status::Aborted("Txn commit with data, xid", name_);
  }

  // if no batches flush to db before, txn has no write, no need to flush commit
  // batch
  if (empty && unprep_seqs_.empty()) {
    ROCKS_LOG_INFO(db_impl_->immutable_db_options().info_log,
                   "Txn[%llu] has no write, no need to commit", xid_);
    return Status::OK();
  }

  assert(GetId() != kMaxSequenceNumber);
  assert(GetId() > 0);

  bool gdct_barrier_durable_in_wal = false;
  std::vector<PendingMergeRecord> gdct_barrier_records;
  auto* hotspot_mgr = db_impl_->GetHotspotManager();
  if (validation_csn_ != kInvalidCsn && hotspot_mgr != nullptr &&
      hotspot_mgr->IsGDCTBarrierWALPersistEnabled() &&
      !pending_gdct_fast_path_deletes_.empty()) {
    gdct_barrier_records.reserve(pending_gdct_fast_path_deletes_.size());
    const SequenceNumber publish_lsn = CalcMaxUnprepSeqBarrier();
    for (const auto& pending : pending_gdct_fast_path_deletes_) {
      PendingMergeRecord record;
      record.gdct_key = pending.gdct_key;
      record.scan_min_csn = merge_scan_min_csn_;
      record.publish_lsn = publish_lsn;
      gdct_barrier_records.push_back(record);
    }
  }

  Status s = WriteBatchInternal::MarkCommitXIDAndCSNAndLSN(working_batch, name_,
                                                           csn, unprep_seqs_);
  assert(s.ok());
  if (!gdct_barrier_records.empty()) {
    s = hotspot_mgr->AppendBarrierCommitLogData(
        working_batch, xid_, static_cast<uint64_t>(csn), gdct_barrier_records);
    if (!s.ok()) {
      return s;
    }
    gdct_barrier_durable_in_wal = true;
  }

  // set committing to delay checkpoint to prevent txn state loss because below
  // concurrency:
  //  1. txn1 write commit log: lsn1
  //  2. checkpoint redo: lsn2 > lsn1
  //  3. checkpoint csnlog(not include txn1's commit csnlog)
  //  4. checkpoint finish
  //  5. crash
  //  6. after recover, txn1 commit state is lost
  if (two_phase_handle_) {
    assert(need_two_phase_handle_);
    assert(prepare_log_number_);
    two_phase_handle_->SetCommitting();
  }

  const size_t ONE_BATCH = 1;
  const uint64_t NO_REF_LOG = 0;
  const bool DISABLE_MEMTABLE = true;

  GaussdbTxnCommitPreReleaseCallback update_lsn_log(
      gaussdb_, db_impl_, unprep_seqs_, 0, true, csn, false, two_phase_handle_);

  uint64_t seq_used = kMaxSequenceNumber;
  // Since the prepared batch is directly written to memtable, there is
  // already a connection between the memtable and its WAL, so there is no
  // need to redundantly reference the log that contains the prepared data.
  s = db_impl_->WriteImpl(meta_write_options, working_batch, nullptr, nullptr,
                          NO_REF_LOG, DISABLE_MEMTABLE, &seq_used,
                          ONE_BATCH, &update_lsn_log);
  assert(!s.ok() || seq_used != kMaxSequenceNumber);
  if (!s.ok()) {
    DeleteTwoPhaseTxn(false);
    return s;
  }
  // for delta HUST
  // Phase 2 of GDCT two-phase publish: now that the commit CSN is durable,
  // publish the pending merge record to GlobalDeleteCountTable.
  if (validation_csn_ != kInvalidCsn) {
    if (hotspot_mgr) {
      s = hotspot_mgr->OnCUCommit(xid_, static_cast<uint64_t>(csn),
                                  gdct_barrier_durable_in_wal);
      if (!s.ok()) {
        return s;
      }
    }
  }

  InvariantCheckAfterDBWrite(WriteDBReason::Commit, csn);

  // after commit, delete two_phase_handle_ and associate two phase txn file
  // if any
  // no need to unset delay ckpt, because already unset in commit callback
  DeleteTwoPhaseTxn(true);

  unprep_seqs_.clear();
  flushed_save_points_.reset(nullptr);
  unflushed_save_points_.reset(nullptr);
  return s;
}

Status GaussdbTxn::WriteRollbackKeys(const LockTracker& lock_tracker,
                                     WriteBatchWithIndex* rollback_batch,
                                     ReadCallback* callback,
                                     const ReadOptions& roptions) {
  // This assertion can be removed when range lock is supported.
  assert(lock_tracker.IsPointLockSupported());
  const auto& cf_map = *gaussdb_->GetCFHandleMap();
  auto WriteRollbackKey = [&](const std::string& key, uint32_t cfid) {
    const auto& cf_handle = cf_map.at(cfid);
    PinnableSlice pinnable_val;
    bool not_used;
    DBImpl::GetImplOptions get_impl_options;
    get_impl_options.column_family = cf_handle;
    get_impl_options.value = &pinnable_val;
    get_impl_options.value_found = &not_used;
    get_impl_options.callback = callback;
    auto s = db_impl_->GetImpl(roptions, key, get_impl_options);

    if (s.ok()) {
      s = rollback_batch->Put(cf_handle, key, pinnable_val);
      assert(s.ok());
    } else if (s.IsNotFound()) {
      if (gaussdb_->ShouldRollbackWithSingleDelete(cf_handle, key)) {
        s = rollback_batch->SingleDelete(cf_handle, key);
      } else {
        s = rollback_batch->Delete(cf_handle, key);
      }
      assert(s.ok());
    } else {
      return s;
    }

    return Status::OK();
  };

  std::unique_ptr<LockTracker::ColumnFamilyIterator> cf_it(
      lock_tracker.GetColumnFamilyIterator());
  assert(cf_it != nullptr);
  while (cf_it->HasNext()) {
    ColumnFamilyId cf = cf_it->Next();
    std::unique_ptr<LockTracker::KeyIterator> key_it(
        lock_tracker.GetKeyIterator(cf));
    assert(key_it != nullptr);
    while (key_it->HasNext()) {
      const std::string& key = key_it->Next();
      auto s = WriteRollbackKey(key, cf);
      if (!s.ok()) {
        return s;
      }
    }
  }

  for (const auto& cfkey : untracked_keys_) {
    const auto cfid = cfkey.first;
    const auto& keys = cfkey.second;
    for (const auto& key : keys) {
      auto s = WriteRollbackKey(key, cfid);
      if (!s.ok()) {
        return s;
      }
    }
  }

  return Status::OK();
}

Status GaussdbTxn::RollbackInternal() {
  if (unprep_seqs_.empty()) {
    // for delta HUST, rollback logic
    if (validation_csn_ != kInvalidCsn) {
      auto* hotspot_mgr = db_impl_->GetHotspotManager();
      if (hotspot_mgr) {
        hotspot_mgr->OnCURollback(xid_);
      }
    }
    ROCKS_LOG_INFO(db_impl_->immutable_db_options().info_log,
                   "Txn[%llu] has no write, no need to rollback", xid_);
    return Status::OK();
  }

  assert(GetId() != kMaxSequenceNumber);
  assert(GetId() > 0);
  Status s;

  const bool DISABLE_MEMTABLE = true;
  WriteBatch empty_batch;
  const size_t ONE_BATCH = 1;
  const uint64_t NO_REF_LOG = 0;
  s = empty_batch.PutLogData(Slice());
  assert(s.ok());
  // Use Rollback marker as a batch separator
  s = WriteBatchInternal::MarkRollbackXIDAndLSN(&empty_batch, name_,
                                                unprep_seqs_);
  assert(s.ok());

  GaussdbTxnCommitPreReleaseCallback update_csn_log_to_aborted(
      gaussdb_, db_impl_, unprep_seqs_, 0, true, kInvalidCsn, true,
      two_phase_handle_);

  SequenceNumber seq_used = kMaxSequenceNumber;
  // there is no need to allocate sequence number to rollback only batch
  s = db_impl_->WriteImpl(meta_write_options, &empty_batch, nullptr, nullptr,
                          NO_REF_LOG, DISABLE_MEMTABLE, &seq_used, ONE_BATCH,
                          &update_csn_log_to_aborted);
  assert(!s.ok() || seq_used != kMaxSequenceNumber);
  if (!s.ok()) {
    DeleteTwoPhaseTxn(false);
    return s;
  }
  // for delta HUST
  if (validation_csn_ != kInvalidCsn) {
    auto* hotspot_mgr = db_impl_->GetHotspotManager();
    if (hotspot_mgr) {
      hotspot_mgr->OnCURollback(xid_);
    }
  }
  InvariantCheckAfterDBWrite(WriteDBReason::Rollback);

  // after rollback, delete two_phase_handle_ and associate two phase txn files
  // if any
  DeleteTwoPhaseTxn(true);

  unprep_seqs_.clear();
  flushed_save_points_.reset(nullptr);
  unflushed_save_points_.reset(nullptr);
  return s;
}

void GaussdbTxn::Clear() {
  if (!recovered_txn_) {
    txn_db_impl_->UnLock(this, *tracked_locks_);
  } else {
    gaussdb_->UnregisterRecoveredPreparedTxn(this);
  }
  unprep_seqs_.clear();
  flushed_save_points_.reset(nullptr);
  unflushed_save_points_.reset(nullptr);
  recovered_txn_ = false;
  for (auto& it : active_iterators_) {
    auto bdit = static_cast<BaseDeltaIterator*>(it);
    bdit->Invalidate(Status::InvalidArgument(
        "Cannot use iterator after transaction has finished"));
  }
  active_iterators_.clear();
  for (auto& it : active_internal_iterators_) {
    auto bdiit = static_cast<BaseDeltaInternalIterator*>(it);
    bdiit->Invalidate(Status::InvalidArgument(
        "Cannot use iterator after transaction has finished"));
  }
  active_internal_iterators_.clear();
  untracked_keys_.clear();
  // for delta HUST, reset merge scan barrier to 0
  merge_scan_min_csn_ = 0;
  pending_gdct_fast_path_deletes_.clear();
  TransactionBaseImpl::Clear();
}

void GaussdbTxn::SetSavePoint() {
  InvariantCheckForSavePoint();

  PessimisticTransaction::SetSavePoint();
  if (unflushed_save_points_ == nullptr) {
    unflushed_save_points_.reset(new autovector<size_t>());
  }
  unflushed_save_points_->push_back(write_batch_.GetDataSize());
}

Status GaussdbTxn::RollbackToSavePoint() {
  InvariantCheckForSavePoint();

  if (unflushed_save_points_ != nullptr && unflushed_save_points_->size() > 0) {
    Status s = PessimisticTransaction::RollbackToSavePoint();
    assert(!s.IsNotFound());
    unflushed_save_points_->pop_back();
    return s;
  }

  if (flushed_save_points_ != nullptr && !flushed_save_points_->empty()) {
    return RollbackToSavePointInternal();
  }

  return Status::NotFound();
}

Status GaussdbTxn::RollbackToSavePointInternal() {
  InvariantCheckForSavePoint();

  assert(GetId() != kMaxSequenceNumber);
  assert(GetId() > 0);
  Status s;

  // 1. clear data in writebatch
  const bool kClear = true;
  TransactionBaseImpl::InitWriteBatch(kClear);

  // 1. set csn of unprep_seqs already written to db during this savepoint
  // -> CSN_ABORTED
  assert(save_points_ != nullptr && save_points_->size() > 0);
  assert(flushed_save_points_->size() > 0);
  GaussdbTxn::SavePoint& top = flushed_save_points_->back();

  // savepoint flushed no data to DB
  if (unprep_seqs_.size() == top.unprep_seqs_.size()) {
    assert(unprep_seqs_ == top.unprep_seqs_);

    write_batch_.SetSavePoint();
    s = PessimisticTransaction::RollbackToSavePoint();
    assert(s.ok());
    if (!s.ok()) {
      return s;
    }
    flushed_save_points_->pop_back();
    return s;
  }

  std::map<SequenceNumber, size_t> unprep_seqs_during_savepoint;
  if (top.unprep_seqs_.empty()) {
    unprep_seqs_during_savepoint = unprep_seqs_;
  } else {
    auto iter = unprep_seqs_.upper_bound(top.unprep_seqs_.rbegin()->first);
    assert(iter != unprep_seqs_.end());
    unprep_seqs_during_savepoint.insert(iter, unprep_seqs_.end());
  }
  assert(!unprep_seqs_during_savepoint.empty());

  const bool DISABLE_MEMTABLE = true;
  WriteBatch empty_batch;
  const size_t ONE_BATCH = 1;
  const uint64_t NO_REF_LOG = 0;
  s = empty_batch.PutLogData(Slice());
  assert(s.ok());
  // Use Rollback marker as a batch separator
  s = WriteBatchInternal::MarkRollbackToSavePointXIDAndLSN(
      &empty_batch, name_, unprep_seqs_during_savepoint);
  assert(s.ok());

  GaussdbTxnCommitPreReleaseCallback update_csn_log_to_aborted(
      gaussdb_, db_impl_, unprep_seqs_during_savepoint, 0, true, kInvalidCsn,
      true);

  SequenceNumber seq_used = kMaxSequenceNumber;
  // there is no need to allocate sequence number to rollback only batch
  s = db_impl_->WriteImpl(meta_write_options, &empty_batch, nullptr, nullptr,
                          NO_REF_LOG, DISABLE_MEMTABLE, &seq_used, ONE_BATCH,
                          &update_csn_log_to_aborted);
  assert(!s.ok() || seq_used != kMaxSequenceNumber);
  if (!s.ok()) {
    return s;
  }

  // PessimisticTransaction::RollbackToSavePoint will call also call
  // RollbackToSavepoint on write_batch_. However, write_batch_ is empty and has
  // no savepoints because this savepoint has already been flushed. Work around
  // this by setting a fake savepoint.
  write_batch_.SetSavePoint();
  s = PessimisticTransaction::RollbackToSavePoint();
  assert(s.ok());
  if (!s.ok()) {
    return s;
  }

  // set txn's unprep_seqs to top savepoint's unprep_seqs
  unprep_seqs_.swap(top.unprep_seqs_);
  flushed_save_points_->pop_back();
  // if savepoint's first write is txn's first write to DB,
  // don't track this rollbacked savepoint's log
  if (unprep_seqs_.empty()) {
    MarkLogAsHavingPrepSectionFlushed();
    log_number_ = 0;
  }

  return s;
}

Status GaussdbTxn::PopSavePoint() {
  InvariantCheckForSavePoint();

  if (unflushed_save_points_ != nullptr && unflushed_save_points_->size() > 0) {
    Status s = PessimisticTransaction::PopSavePoint();
    assert(!s.IsNotFound());
    unflushed_save_points_->pop_back();
    return s;
  }

  if (flushed_save_points_ != nullptr && !flushed_save_points_->empty()) {
    // PessimisticTransaction::PopSavePoint will call also call PopSavePoint on
    // write_batch_. However, write_batch_ is empty and has no savepoints
    // because this savepoint has already been flushed. Work around this by
    // setting a fake savepoint.
    write_batch_.SetSavePoint();
    Status s = PessimisticTransaction::PopSavePoint();
    assert(!s.IsNotFound());
    flushed_save_points_->pop_back();
    return s;
  }

  return Status::NotFound();
}

size_t GaussdbTxn::TEST_GetUnflushedSavePointsSize() const {
  return unflushed_save_points_ ? unflushed_save_points_->size() : 0;
}

size_t GaussdbTxn::TEST_GetFlushedSavePointsSize() const {
  return flushed_save_points_ ? flushed_save_points_->size() : 0;
}

void GaussdbTxn::MultiGet(const ReadOptions& options,
                          ColumnFamilyHandle* column_family,
                          const size_t num_keys, const Slice* keys,
                          PinnableSlice* values, Status* statuses,
                          const bool sorted_input) {
  if (options.snapshot_csn == kInvalidCsn || options.xmin == kInvalidXid) {
    Status s = Status::TxnSnapshotNotSet(
        "GaussdbTxn MultiGet must set snapshot_csn and xmin");
    for (size_t i = 0; i < num_keys; i++) {
      statuses[i] = s;
    }
    return;
  }

  Xid oldest_xid = gaussdb_->GetOldestXid(options.xmin);
  if (options.xmin < oldest_xid) {
    Status s = Status::TxnSnapshotTooOld(
        "xmin[" + std::to_string(options.xmin) + "] < oldestxid[" +
        std::to_string(oldest_xid) + "]");
    for (size_t i = 0; i < num_keys; i++) {
      statuses[i] = s;
    }
    return;
  }

  SequenceNumber oldest_lsn = gaussdb_->GetTruncateSequenceNumber();
  SequenceNumber snap_seq = db_impl_->GetLatestSequenceNumber();
  GaussdbTxnReadCallback callback(gaussdb_, snap_seq, options.snapshot_csn,
                                  oldest_lsn, GetUnpreparedSequenceNumbers());
  write_batch_.MultiGetFromBatchAndDB(db_, options, column_family, num_keys,
                                      keys, values, statuses, sorted_input,
                                      &callback);
  if (UNLIKELY(!callback.valid())) {
    gaussdb_->GaussdbTxnRecordTick(TXN_GET_TRY_AGAIN);
    for (size_t i = 0; i < num_keys; i++) {
      statuses[i] = Status::TryAgain();
    }
  }
}

Status GaussdbTxn::Get(const ReadOptions& options,
                       ColumnFamilyHandle* column_family, const Slice& key,
                       PinnableSlice* value) {
  if (options.snapshot_csn == kInvalidCsn || options.xmin == kInvalidXid) {
    return Status::TxnSnapshotNotSet(
        "GaussdbTxn Get must set snapshot_csn and xmin");
  }

  Xid oldest_xid = gaussdb_->GetOldestXid(options.xmin);
  if (options.xmin < oldest_xid) {
    return Status::TxnSnapshotTooOld("xmin[" + std::to_string(options.xmin) +
                                     "] < oldestxid[" +
                                     std::to_string(oldest_xid) + "]");
  }

  SequenceNumber oldest_lsn = gaussdb_->GetTruncateSequenceNumber();
  SequenceNumber snap_seq = db_impl_->GetLatestSequenceNumber();
  GaussdbTxnReadCallback callback(gaussdb_, snap_seq, options.snapshot_csn,
                                  oldest_lsn, GetUnpreparedSequenceNumbers());
  auto res = write_batch_.GetFromBatchAndDB(db_, options, column_family, key,
                                            value, &callback);
  if (LIKELY(callback.valid())) {
    return res;
  } else {
    res.PermitUncheckedError();
    gaussdb_->GaussdbTxnRecordTick(TXN_GET_TRY_AGAIN);
    return Status::TryAgain();
  }
}

Status GaussdbTxn::GetAllVersions(
    const ReadOptions& options, const Slice& key,
    std::map<SequenceNumber, CommitSequenceNumber>* versions) {
  return GetAllVersions(options, db_impl_->DefaultColumnFamily(), key,
                        versions);
}

Status GaussdbTxn::GetAllVersions(
    const ReadOptions& options, ColumnFamilyHandle* column_family,
    const Slice& key,
    std::map<SequenceNumber, CommitSequenceNumber>* versions) {
  SequenceNumber oldest_lsn = gaussdb_->GetTruncateSequenceNumber();
  GetAllVersionsCallback callback(gaussdb_, oldest_lsn,
                                  GetUnpreparedSequenceNumbers(), versions);
  std::string value;
  PinnableSlice pinnable_val(&value);
  auto res = write_batch_.GetFromBatchAndDB(db_, options, column_family, key,
                                            &pinnable_val, &callback);
  if (LIKELY(callback.valid())) {
    return res.IsNotFound() ? Status::OK() : res;
  } else {
    res.PermitUncheckedError();
    gaussdb_->GaussdbTxnRecordTick(TXN_GET_TRY_AGAIN);
    return Status::TryAgain();
  }
}

namespace {
static void CleanupGaussdbTxnWBWIIterator(void* arg1, void* arg2) {
  auto txn = reinterpret_cast<GaussdbTxn*>(arg1);
  auto iter = reinterpret_cast<Iterator*>(arg2);
  txn->RemoveActiveIterator(iter);
}
}  // anonymous namespace

Iterator* GaussdbTxn::GetIterator(const ReadOptions& options) {
  return GetIterator(options, gaussdb_->DefaultColumnFamily());
}

Iterator* GaussdbTxn::GetIterator(const ReadOptions& options,
                                  ColumnFamilyHandle* column_family) {
  if (options.snapshot_csn == kInvalidCsn || options.xmin == kInvalidXid) {
    return NewErrorIterator(Status::TxnSnapshotNotSet());
  }

  Xid oldest_xid = gaussdb_->GetOldestXid(options.xmin);
  if (options.xmin < oldest_xid) {
    return NewErrorIterator(Status::TxnSnapshotTooOld(
        "xmin[" + std::to_string(options.xmin) + "] < oldestxid[" +
        std::to_string(oldest_xid) + "]"));
  }

  // Make sure to get iterator from GaussdbTxnDB, not the root db.
  Iterator* db_iter = gaussdb_->NewIterator(options, column_family, this);
  assert(db_iter);

  auto iter =
      write_batch_.NewIteratorWithBase(column_family, db_iter, &options);
  active_iterators_.push_back(iter);
  iter->RegisterCleanup(CleanupGaussdbTxnWBWIIterator, this, iter);
  return iter;
}

Status GaussdbTxn::ValidateSnapshot(ColumnFamilyHandle* column_family,
                                    const Slice& key,
                                    SequenceNumber* tracked_at_seq) {
  assert(validation_csn_ != kInvalidCsn);

  // tracked_at_seq is either max or the last snapshot with which this key was
  // trackeed so there is no need to apply the IsInSnapshot to this comparison
  // here as tracked_at_seq is not a prepare seq.
  if (*tracked_at_seq <= validation_csn_) {
    // If the key has been previous validated at a sequence number earlier
    // than the curent snapshot's sequence number, we already know it has not
    // been modified.
    return Status::OK();
  }

  // store validation_csn_(CommitSequenceNumber=uint64_t) to
  // tracked_at_seq(SequenceNumber=uint64_t) for above optimization
  *tracked_at_seq = validation_csn_;

  ColumnFamilyHandle* cfh =
      column_family ? column_family : db_impl_->DefaultColumnFamily();

  GetLatestCommittedCsnReadCallback callback(gaussdb_, unprep_seqs_);

  const static ReadOptions ConstReadOptions;
  std::string value;
  PinnableSlice pinnable_val(&value);
  assert(!pinnable_val.IsPinned());
  Status s = write_batch_.GetFromBatchAndDB(db_, ConstReadOptions, cfh, key,
                                            &pinnable_val, &callback);

  if (s.IsNotFound() || s.ok()) {
    CommitSequenceNumber latest_commmited_csn =
        callback.GetLatestCommittedCsn();
    // can not find any committed version after lock this key
    if (latest_commmited_csn == kInvalidCsn) {
      return Status::OK();
    }

    // committed version whose csn > validate snapshot csn, find conflict
    if (latest_commmited_csn >= validation_csn_) {
      return Status::TxnConcurrentUpdate(
          "Found conflict by snapshot validation");
    }
  }
  return s;
}

const std::map<SequenceNumber, size_t>&
GaussdbTxn::GetUnpreparedSequenceNumbers() const {
  return !derived_txn_ ? unprep_seqs_ : base_txn_unprep_seqs_;
}

const std::map<SequenceNumber, size_t>&
GaussdbTxn::TEST_GetUnpreparedSequenceNumbers() const {
  return GetUnpreparedSequenceNumbers();
}

Status GaussdbTxn::SetName(const TransactionName& name) {
  Xid tmp_xid = kInvalidXid;
  Status s = ParseXid(Slice(name), tmp_xid);
  if (!s.ok()) {
    return s;
  }

  s = PessimisticTransaction::SetName(name);
  if (s.ok()) {
    xid_ = tmp_xid;
  }
  return s;
}

Status GaussdbTxn::Commit() {
  return Status::NotSupported(
      "commit without external commit sequence number not supported in gaussdb "
      "txn");
}

Status GaussdbTxn::CommitWithCsn(CommitSequenceNumber csn) {
  bool commit_without_prepare = false;
  bool commit_prepared = false;

  if (IsExpired()) {
    return Status::Expired();
  }

  if (expiration_time_ > 0) {
    // we must atomicaly compare and exchange the state here because at
    // this state in the transaction it is possible for another thread
    // to change our state out from under us in the even that we expire and have
    // our locks stolen. In this case the only valid state is STARTED because
    // a state of PREPARED would have a cleared expiration_time_.
    TransactionState expected = STARTED;
    commit_without_prepare = std::atomic_compare_exchange_strong(
        &txn_state_, &expected, AWAITING_COMMIT);
    TEST_SYNC_POINT("TransactionTest::ExpirableTransactionDataRace:1");
  } else if (txn_state_ == PREPARED) {
    // expiration and lock stealing is not a concern
    commit_prepared = true;
  } else if (txn_state_ == STARTED) {
    // expiration and lock stealing is not a concern
    if (skip_prepare_) {
      commit_without_prepare = true;
    } else {
      return Status::TxnNotPrepared();
    }
  }

  Status s;
  if (commit_without_prepare) {
    assert(!commit_prepared);
    if (WriteBatchInternal::Count(GetCommitTimeWriteBatch()) > 0) {
      s = Status::InvalidArgument(
          "Commit-time batch contains values that will not be committed.");
    } else {
      txn_state_.store(AWAITING_COMMIT);
      s = CommitWithoutPrepareInternal(csn);
      if (!s.ok()) {
        ROCKS_LOG_WARN(db_impl_->immutable_db_options().info_log,
                       "CommitWithoutPrepareInternal write failed");
        return s;
      }

      MarkLogAsHavingPrepSectionFlushed();
      if (!name_.empty()) {
        txn_db_impl_->UnregisterTransaction(this);
      }

      Clear();
      txn_state_.store(COMMITTED);
    }
  } else if (commit_prepared) {
    txn_state_.store(AWAITING_COMMIT);

    s = CommitInternal(csn);

    if (!s.ok()) {
      ROCKS_LOG_WARN(db_impl_->immutable_db_options().info_log,
                     "Commit write failed");
      return s;
    }

    // FindObsoleteFiles must now look to the memtables
    // to determine what prep logs must be kept around,
    // not the prep section heap.
    InvariantCheckForLogNumber();
    MarkLogAsHavingPrepSectionFlushed();
    txn_db_impl_->UnregisterTransaction(this);

    Clear();
    txn_state_.store(COMMITTED);
  } else if (txn_state_ == LOCKS_STOLEN) {
    s = Status::Expired();
  } else if (txn_state_ == COMMITTED) {
    s = Status::InvalidArgument("Transaction has already been committed.");
  } else if (txn_state_ == ROLLEDBACK) {
    s = Status::InvalidArgument("Transaction has already been rolledback.");
  } else {
    s = Status::InvalidArgument("Transaction is not in state for commit.");
  }

  return s;
}

Status GaussdbTxn::Rollback() {
  Status s;
  if (txn_state_ == PREPARED) {
    txn_state_.store(AWAITING_ROLLBACK);

    s = RollbackInternal();

    if (s.ok()) {
      // we do not need to keep our prepared section around
      InvariantCheckForLogNumber();
      MarkLogAsHavingPrepSectionFlushed();
      Clear();
      txn_state_.store(ROLLEDBACK);
    }
  } else if (txn_state_ == STARTED) {
    if (log_number_ > 0) {
      assert(txn_db_impl_->GetTxnDBOptions().write_policy == GAUSSDB);
      assert(GetId() > 0);
      s = RollbackInternal();

      if (s.ok()) {
        MarkLogAsHavingPrepSectionFlushed();
      }
    }
    // prepare couldn't have taken place
    Clear();
  } else if (txn_state_ == COMMITTED) {
    s = Status::InvalidArgument("This transaction has already been committed.");
  } else {
    s = Status::InvalidArgument(
        "Two phase transaction is not in state for rollback.");
  }

  return s;
}

Status GaussdbTxn::SetCsnForValidation(CommitSequenceNumber csn) {
  if (csn < validation_csn_) {
    return Status::InvalidArgument("Cannot decrease csn for validation");
  }
  validation_csn_ = csn;
  return Status::OK();
}

CommitSequenceNumber GaussdbTxn::GetValidationCsn() { return validation_csn_; }

void GaussdbTxn::ClearSnapshot() {
  validation_csn_ = kInvalidCsn;
  // for delta HUST
  merge_scan_min_csn_ = 0;
  pending_gdct_fast_path_deletes_.clear();
}

Status GaussdbTxn::FlushWriteBufferToDB() { return FlushWriteBatchToDB(false); }

Status GaussdbTxn::CommitWithoutPrepareInternalWithCsn(
    CommitSequenceNumber csn) {
  // For each duplicate key we account for a new sub-batch
  const size_t batch_cnt = GetWriteBatch()->SubBatchCnt();
  Status s =
      CommitBatchInternal(GetWriteBatch()->GetWriteBatch(), batch_cnt, csn);
  if (!s.ok()) {
    return s;
  }

  // for delta HUST
  // When a delta-merge txn commits without any prior flushed batches, its
  // merge deletes go through the commit-with-data path directly. The GDCT
  // tombstone interception already happened during WriteImpl, so we must
  // publish the committed barrier here as well instead of relying on the
  // prepared-commit path only.
  if (validation_csn_ != kInvalidCsn) {
    auto* hotspot_mgr = db_impl_->GetHotspotManager();
    if (hotspot_mgr) {
      const bool gdct_barrier_durable_in_wal =
          hotspot_mgr->IsGDCTBarrierWALPersistEnabled() &&
          !pending_gdct_fast_path_deletes_.empty();
      s = hotspot_mgr->OnCUCommit(xid_, static_cast<uint64_t>(csn),
                                  gdct_barrier_durable_in_wal);
      if (!s.ok()) {
        return s;
      }
    }
  }
  return s;
}

Status GaussdbTxn::CommitBatchInternal(WriteBatch* batch, size_t batch_cnt,
                                       CommitSequenceNumber csn) {
  return gaussdb_->WriteInternal(write_options_, batch, batch_cnt, this, csn);
}

Status GaussdbTxn::CommitWithoutPrepareInternal() {
  return Status::NotSupported(
      "commit without external commit sequence number not supported in gaussdb "
      "txn");
}

Status GaussdbTxn::CommitBatchInternal([[maybe_unused]]WriteBatch* batch,
                                       [[maybe_unused]]size_t batch_cnt) {
  return Status::NotSupported(
      "commit without external commit sequence number not supported in gaussdb "
      "txn");
}

Status GaussdbTxn::CommitInternal() {
  return Status::NotSupported(
      "commit without external commit sequence number not supported in gaussdb "
      "txn");
}

void GaussdbTxn::InvariantCheckForCsnlog(
    [[maybe_unused]]const std::map<SequenceNumber, size_t>& unprepare_seqs,
    [[maybe_unused]]CommitSequenceNumber expect_csn) {
#ifndef NDEUBG
  CommitSequenceNumber get_csn;
  Status s;
  for (auto seqs : unprep_seqs_) {
    SequenceNumber seq_start = seqs.first;
    size_t batch_cnt = seqs.second;
    for (size_t i = 0; i < batch_cnt; i++) {
      s = gaussdb_->GetCommitSeqeunceNumber(seq_start + i, get_csn);
      assert(s.ok());
      assert(expect_csn == get_csn);
    }
  }
#endif
}

void GaussdbTxn::InvariantCheckAfterDBWrite([[maybe_unused]]WriteDBReason writeDBReason,
                                            [[maybe_unused]]CommitSequenceNumber csn) {
#ifndef NDEBUG
  switch (writeDBReason) {
    case WriteDBReason::Write:
      break;

    case WriteDBReason::Prepare:
      InvariantCheckForCsnlog(unprep_seqs_,
                              PackXidAndCommitInProgress(xid_));
      break;

    case WriteDBReason::Commit:
      InvariantCheckForCsnlog(unprep_seqs_, csn);
      break;

    case WriteDBReason::Rollback:
      InvariantCheckForCsnlog(unprep_seqs_, COMMITSEQNO_ABORTED);
      break;

    default:
      assert(false);
  }
#endif
}

Status GaussdbTxn::TEST_Crash() {
  if (unprep_seqs_.empty()) {
    return Status::OK();
  }

  // if keep wal log, set csn to COMMITSEQNO_INPROGRESS to test csnlog can
  // recover from wal
  Status s;
  if (db_impl_->immutable_db_options().txndb_keep_min_log_policy ==
          TxnDBKeepMinLogPolicy::kKeepEarliestPrepareLog ||
      db_impl_->immutable_db_options().txndb_keep_min_log_policy ==
          TxnDBKeepMinLogPolicy::kKeepEarliestWalLog) {
    std::vector<SequenceNumber> unprepare_seqs;
    for (const auto& iter : unprep_seqs_) {
      for (size_t i = 0; i < iter.second; i++) {
        unprepare_seqs.emplace_back(iter.first + i);
      }
    }
    s = db_impl_->lsn_csn_log_.CSNLogSetCommitSeqNo(
        unprepare_seqs.data(), unprepare_seqs.size(), COMMITSEQNO_INPROGRESS);
  }
  if (s.ok()) {
    unprep_seqs_.clear();
  }

  return s;
}

void GaussdbTxn::MarkLogAsHavingPrepSectionFlushed() {
  if (db_impl_->immutable_db_options().txndb_keep_min_log_policy ==
      TxnDBKeepMinLogPolicy::kDoNotKeepLog) {
    // do nothing
  } else if (db_impl_->immutable_db_options().txndb_keep_min_log_policy ==
             TxnDBKeepMinLogPolicy::kKeepEarliestPrepareLog) {
    if (prepare_log_number_ > 0) {
      db_impl_->logs_with_prep_tracker()->MarkLogAsHavingPrepSectionFlushed(
          prepare_log_number_);
    }
  } else {
    // TxnDBKeepMinLogPolicy::kKeepEarliestWalLog
    if (log_number_ > 0) {
      db_impl_->logs_with_prep_tracker()->MarkLogAsHavingPrepSectionFlushed(
          log_number_);
    }
  }
}

namespace {
static void CleanupGaussdbTxnWBWIInternalIterator(void* arg1, void* arg2) {
  auto txn = reinterpret_cast<GaussdbTxn*>(arg1);
  auto iter = reinterpret_cast<BaseInternalIterator*>(arg2);
  txn->RemoveActiveInternalIterator(iter);
}
}  // anonymous namespace

BaseInternalIterator* GaussdbTxn::GetInternalIterator(
    const ReadOptions& read_options) {
  return GetInternalIterator(read_options, gaussdb_->DefaultColumnFamily());
}

BaseInternalIterator* GaussdbTxn::GetInternalIterator(
    const ReadOptions& read_options, ColumnFamilyHandle* column_family) {
  BaseInternalIterator* db_iter =
      gaussdb_->NewInternalIterator(read_options, column_family);
  if (!db_iter) {
    return nullptr;
  }

  auto iter = write_batch_.NewIternalIteratorWithBase(column_family, db_iter,
                                                      &read_options);
  if (!iter) {
    delete db_iter;
    return nullptr;
  }

  iter->RegisterCleanup(CleanupGaussdbTxnWBWIInternalIterator, this, iter);
  return iter;
}

Status GaussdbTxn::GetLastVisibleEntry(const ReadOptions& read_options,
                                       ColumnFamilyHandle* column_family,
                                       std::string* value, uint64_t* optional) {
  assert(value && optional);
  value->clear();
  *optional = kInvalidCsn;
  Status s;

  std::unique_ptr<BaseInternalIterator> iter(GetInternalIterator(read_options, column_family));
  if (!iter) {
    return Status::Aborted("GetInternalIterator failed");
  }

  SequenceNumber oldest_lsn = gaussdb_->GetOldestSequenceNumber();
  bool zero_csn_maybe_aborted =
      gaussdb_->db_impl_->immutable_db_options().txndb_keep_min_log_policy !=
      TxnDBKeepMinLogPolicy::kKeepEarliestWalLog;
  bool xid_in_progress = false;
  bool commit_in_progress = false;
  uint64_t xid = 0;
  // TODO(ljj): support merge/singledelete etc
  iter->SeekToFirst();
  for (; iter->Valid(); iter->Next()) {
    KVEntry entry = iter->Entry();
    if (entry.sequence == kMaxSequenceNumber) {
      // key in writebatch, written by this txn
      if (entry.type == kTypeDeletion || entry.type == kTypeSingleDeletion) {
        // this txn delete key at last, return not found
        return Status::NotFound();
      }
      *value = entry.value.ToString();
      *optional = 0;
      return Status::OK();
    }

    // key in column family
    assert(entry.sequence != kMaxSequenceNumber);
    if (entry.sequence == 0) {
      // key's sequence is zero out, visable
      *value = entry.value.ToString();
      *optional = COMMITSEQNO_FROZEN;
      return Status::OK();
    }
    CommitSequenceNumber csn = kInvalidCsn;
    s = gaussdb_->GetCommitSeqeunceNumber(entry.sequence, csn);
    if (!s.ok()) {
      return s;
    }

    if (!CSNIsValid(csn)) {
      assert(false);
      return Status::Aborted("get invalid csn");
    } else if (CSNIsAborted(csn)) {
      // ignore aborted
      continue;
    } else if (CSNIsInprogress(csn)) {
      if (!IsInUnprepareSeqs(unprep_seqs_, entry.sequence)) {
        // writen by other txn
        if (zero_csn_maybe_aborted && entry.sequence < oldest_lsn) {
          // ignore aborted
          continue;
        }
        xid = UnpackXidInProgress(csn);
        xid_in_progress = true;
        if (entry.type == kTypeDeletion || entry.type == kTypeSingleDeletion) {
          // ignore delete and get previous entry
          continue;
        }
        *value = entry.value.ToString();
        *optional = xid;
        return Status::VisibleEntry(Status::kXidInProgress);
      }
      // written by this txn
      if (entry.type == kTypeDeletion || entry.type == kTypeSingleDeletion) {
        // this txn delete key at last, return not found
        return Status::NotFound();
      }
      *value = entry.value.ToString();
      *optional = 0;
      return Status::OK();
    } else if (CSNIsCommitting(csn)) {
      Xid key_xid = UnpackXidCommitInProgress(csn);
      if (key_xid != xid_) {
        // written other txn
        xid = key_xid;
        commit_in_progress = true;
        if (entry.type == kTypeDeletion || entry.type == kTypeSingleDeletion) {
          // ignore delete and get previous entry
          continue;
        }
        *value = entry.value.ToString();
        *optional = xid;
        return Status::VisibleEntry(Status::kCommitInProgress);
      }
      // written by this txn
      if (entry.type == kTypeDeletion || entry.type == kTypeSingleDeletion) {
        // this txn delete key at last, return not found
        return Status::NotFound();
      }
      *value = entry.value.ToString();
      *optional = 0;
      return Status::OK();
    } else {
      // written by other txn
      if (entry.type == kTypeDeletion || entry.type == kTypeSingleDeletion) {
        // ignore delete
        continue;
      }
      *value = entry.value.ToString();
      if (xid_in_progress) {
        *optional = xid;
        return Status::VisibleEntry(Status::kXidInProgress);
      }
      if (commit_in_progress) {
        *optional = xid;
        return Status::VisibleEntry(Status::kCommitInProgress);
      }
      *optional = GetCSN(csn);
      return Status::OK();
    }
  }

  s = iter->status();
  return s.ok() ? Status::NotFound() : s;
}

Status GaussdbTxn::GetLastVisibleEntry(const ReadOptions& read_options,
                                       std::string* value, uint64_t* optional) {
  return GetLastVisibleEntry(read_options, gaussdb_->DefaultColumnFamily(),
                             value, optional);
}

Status GaussdbTxn::LockForUpdate(ColumnFamilyHandle* column_family,
                                 const Slice& key, int64_t lock_timeout) {
  assert(tracked_locks_->IsPointLockSupported());
  uint32_t cfh_id = GetColumnFamilyID(column_family);
  std::string key_str = key.ToString();

  PointLockStatus status = tracked_locks_->GetPointLockStatus(cfh_id, key_str);
  if (status.locked) {
    return Status::Conflict(key.ToString() + " is locked before");
  }
  // Lock this key if this transactions hasn't already locked it
  int64_t prev_lock_timeout = GetLockTimeout() / 1000;
  if (prev_lock_timeout != lock_timeout) {
    SetLockTimeout(lock_timeout);
  }
  Status s = txn_db_impl_->TryLock(this, cfh_id, key_str, true);
  if (prev_lock_timeout != lock_timeout) {
    SetLockTimeout(prev_lock_timeout);
  }

  if (!s.ok()) {
    return s;
  }

  // We must track all the locked keys so that we can unlock them later.
  PointLockRequest r{cfh_id, key.ToString(),
                     db_impl_->GetLatestSequenceNumber(), true, true};
  tracked_locks_->Track(r);

  if (save_points_ != nullptr && !save_points_->empty()) {
    save_points_->top().new_locks_->Track(r);
  }

  return Status::OK();
}

Status GaussdbTxn::LockForUpdate(const Slice& key, int64_t lock_timeout) {
  return LockForUpdate(gaussdb_->DefaultColumnFamily(), key, lock_timeout);
}

Status GaussdbTxn::UnlockForUpdate(ColumnFamilyHandle* column_family,
                                   const Slice& key) {
  PointLockRequest r;
  r.column_family_id = GetColumnFamilyID(column_family);
  r.key = key.ToString();
  r.read_only = true;

  UntrackStatus s = tracked_locks_->Untrack(r);
  if (s == UntrackStatus::REMOVED) {
    txn_db_impl_->UnLock(this, r.column_family_id, key.ToString());
    return Status::OK();
  } else {
    return Status::NotFound(key.ToString() + " is not locked");
  }
}

Status GaussdbTxn::UnlockForUpdate(const Slice& key) {
  return UnlockForUpdate(gaussdb_->DefaultColumnFamily(), key);
}

Status GaussdbTxn::ValidateCSN(ColumnFamilyHandle* column_family,
                               const Slice& key) {
  if (validation_csn_ != kInvalidCsn) {
    SequenceNumber default_track_seq = kMaxSequenceNumber;
    return ValidateSnapshot(column_family, key, &default_track_seq);
  }

  return Status::OK();
}

Status GaussdbTxn::PutUnlock(ColumnFamilyHandle* column_family,
                             const Slice& key, const Slice& value) {
  TransactionBaseImpl::DisableIndexing();
  Status s = HandleWrite([&]() {
    return TransactionBaseImpl::PutUnlock(column_family, key, value);
  });
  TransactionBaseImpl::EnableIndexing();
  return s;
}

Status GaussdbTxn::PutUnlock(const Slice& key, const Slice& value) {
  return PutUnlock(db_impl_->DefaultColumnFamily(), key, value);
}

Status GaussdbTxn::DeleteUnlock(ColumnFamilyHandle* column_family,
                                const Slice& key) {
  Status s = ValidateCSN(column_family, key);
  if (!s.ok()) {
    return s;
  }

  return HandleWrite(
      [&]() { return TransactionBaseImpl::DeleteUnlock(column_family, key); });
}

Status GaussdbTxn::DeleteUnlock(const Slice& key) {
  return DeleteUnlock(db_impl_->DefaultColumnFamily(), key);
}

Status GaussdbTxn::FetchAddSequenceNumberForBulkLoad(uint64_t &seqno) {
  seqno = gaussdb_->FetchAddLastAllocatedSequence(1);
  seqno += 1;
  // put seqno into unprepare_seq_ for map csn in prepare and commit phase
  unprep_seqs_[seqno] = 1;

  std::vector<SequenceNumber> unprepare_seqs;
  unprepare_seqs.emplace_back(seqno);
  gaussdb_->AddWritten(unprepare_seqs, xid_);
  return Status::OK();
}

}  // namespace ROCKSDB_NAMESPACE
