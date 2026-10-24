#include "delta/hotspot_manager.h"

#include <algorithm>
#include <chrono>
#include <cinttypes>
#include <cstring>
#include <unordered_map>
#include <unordered_set>

#include "delta/delta_cuid_collector.h"
#include "delta/delta_key.h"
#include "delta/diag_log.h"
#include "db/column_family.h"
#include "db/db_impl/db_impl.h"
#include "db/dbformat.h"
#include "db/version_edit.h"
#include "logging/logging.h"
#include "rocksdb/db.h"
#include "rocksdb/env.h"
#include "rocksdb/metadata.h"
#include "rocksdb/write_batch.h"
#include "util/coding.h"
#include "utilities/transactions/gaussdb/gaussdb_txn_db.h"

namespace ROCKSDB_NAMESPACE {

namespace {

constexpr char kGDCTBarrierLogDataMagic[] = "GDCTBARR1";
constexpr size_t kGDCTBarrierLogDataMagicSize =
    sizeof(kGDCTBarrierLogDataMagic) - 1;

enum class GDCTBarrierLogDataType : uint32_t {
  kRecoveryBegin = 1,
  kRecoveryEnd = 2,
  kCommit = 3,
};

struct GDCTRecoveryInterceptContext {
  Xid xid = kInvalidXid;
  uint64_t scan_min_csn = 0;
  std::vector<GDCTKey> keys;
  bool valid = false;
};

thread_local GDCTRecoveryInterceptContext tls_gdct_recovery_intercept_ctx;

bool ContainsGDCTKey(const std::vector<GDCTKey>& keys, const GDCTKey& key) {
  return std::find(keys.begin(), keys.end(), key) != keys.end();
}

void PutGDCTBarrierLogDataHeader(std::string* dst,
                                 GDCTBarrierLogDataType type) {
  dst->append(kGDCTBarrierLogDataMagic, kGDCTBarrierLogDataMagicSize);
  PutVarint32(dst, static_cast<uint32_t>(type));
}

bool GetGDCTBarrierLogDataHeader(Slice* src, GDCTBarrierLogDataType* type) {
  if (src->size() < kGDCTBarrierLogDataMagicSize ||
      memcmp(src->data(), kGDCTBarrierLogDataMagic,
             kGDCTBarrierLogDataMagicSize) != 0) {
    return false;
  }
  src->remove_prefix(kGDCTBarrierLogDataMagicSize);
  uint32_t raw_type = 0;
  if (!GetVarint32(src, &raw_type)) {
    return false;
  }
  switch (static_cast<GDCTBarrierLogDataType>(raw_type)) {
    case GDCTBarrierLogDataType::kRecoveryBegin:
    case GDCTBarrierLogDataType::kRecoveryEnd:
    case GDCTBarrierLogDataType::kCommit:
      *type = static_cast<GDCTBarrierLogDataType>(raw_type);
      return true;
  }
  return false;
}

std::string NormalizeFileName(const std::string& path) {
  const size_t pos = path.find_last_of('/');
  if (pos == std::string::npos) {
    return path;
  }
  return path.substr(pos + 1);
}

bool DecodeGDCTCUIDBlobStrict(const std::string& blob,
                              std::vector<GDCTSSTFileRef>* refs) {
  if (refs == nullptr) {
    return false;
  }
  refs->clear();
  if (blob.size() < sizeof(uint32_t)) {
    return false;
  }
  uint32_t count = 0;
  memcpy(&count, blob.data(), sizeof(count));
  const size_t payload_size = blob.size() - sizeof(uint32_t);
  constexpr size_t kEntrySize = sizeof(uint64_t) + sizeof(uint64_t);
  if (payload_size % kEntrySize != 0 || payload_size / kEntrySize != count) {
    return false;
  }
  *refs = DeserializeGDCTSSTFileRefs(blob);
  return refs->size() == count;
}

// Thread-local intercept context.
thread_local GDCTInterceptContext tls_gdct_intercept_ctx;

}  // namespace

GDCTInterceptContext& GetGDCTInterceptContext() {
  return tls_gdct_intercept_ctx;
}

// --- Constructor ---

HotspotManager::HotspotManager(const ImmutableDBOptions& db_options,
                               const DeltaOptions& delta_options,
                               const std::string& data_dir,
                               const std::string& delta_cf_name,
                               const InternalKeyComparator* internal_comparator)
    : env_(db_options.env),
      info_log_(db_options.info_log),
      data_dir_(data_dir),
      delta_cf_name_(delta_cf_name),
      internal_comparator_(internal_comparator),
      delta_options_(delta_options),
      delete_table_(delta_options_.sharding_count == 0
                        ? 1
                        : delta_options_.sharding_count) {
  env_->CreateDirIfMissing(data_dir_);
  DiagLogOpen((data_dir_ + "/delta_diag.log").c_str());
  LifecycleLogOpen((data_dir_ + "/hotsst_lifecycle.log").c_str());
}

HotspotManager::~HotspotManager() = default;

void HotspotManager::SetGaussdbTxnDB(GaussdbTxnDB* db) {
  exact_gc_ready_.store(false, std::memory_order_release);
  gaussdb_txn_db_ = db;
  ColumnFamilyData* delta_cfd = nullptr;
  if (gaussdb_txn_db_ != nullptr) {
    auto* db_impl =
        static_cast_with_check<DBImpl>(gaussdb_txn_db_->GetRootDB());
    delta_cfd = GetDeltaColumnFamilyData(db_impl);
  }
  LoadManifestStateFromColumnFamily(delta_cfd);
  RecoverLiveFileRefs();
  // Publish the transaction/CSNLog context even when an older or externally
  // ingested SST lacks gdct_cuids. Exact GC has its own live-data proof and
  // must not inherit the legacy barrier's all-file-reference prerequisite.
  exact_gc_ready_.store(db != nullptr, std::memory_order_release);
  if (db != nullptr) MarkPruneDirty();
}

void HotspotManager::LoadManifestStateFromColumnFamily(
    ColumnFamilyData* cfd) {
  delete_table_.Clear();
  if (cfd == nullptr || !cfd->IsDeltaColumnFamily() ||
      cfd->gdct_manifest_table() == nullptr) {
    return;
  }
  for (const auto& entry : cfd->gdct_manifest_table()->GetAllEntries()) {
    for (const auto& barrier : entry.committed_barriers) {
      delete_table_.PublishCommittedRecord(entry.key, barrier.scan_min_csn,
                                           barrier.publish_csn,
                                           barrier.publish_lsn);
    }
  }
}

void HotspotManager::SetScheduleDeltaWorkCallback(
    std::function<void()> callback) {
  schedule_delta_work_callback_ = std::move(callback);
}

bool HotspotManager::HasPendingGDCTFlush() const {
  if (!exact_gc_ready_.load(std::memory_order_acquire)) {
    return false;
  }
  return prune_completed_epoch_.load(std::memory_order_acquire) <
         prune_requested_epoch_.load(std::memory_order_acquire);
}

// --- Key extraction ---

bool HotspotManager::ExtractGDCTKey(const Slice& key,
                                    GDCTKey* gdct_key) const {
  if (gdct_key == nullptr) return false;
  uint32_t dbid = 0, relid = 0;
  uint64_t cuid = 0;
  if (!TryParseDeltaBinaryKeyPrefix(key, &dbid, &relid, &cuid)) return false;
  gdct_key->cuid = cuid;
  return true;
}

uint64_t HotspotManager::ExtractCUID(const Slice& key) const {
  GDCTKey gdct_key;
  if (!ExtractGDCTKey(key, &gdct_key)) return 0;
  return gdct_key.cuid;
}

// --- CSNLog lookup ---

uint64_t HotspotManager::LookupRowCsn(SequenceNumber put_seq) const {
  if (gaussdb_txn_db_ == nullptr) return 0;

  lookup_row_csn_calls_.fetch_add(1, std::memory_order_relaxed);
  CommitSequenceNumber csn = 0;
  Status s = gaussdb_txn_db_->GetCommitSeqeunceNumber(put_seq, csn);
  if (!s.ok()) {
    lookup_row_csn_failures_.fetch_add(1, std::memory_order_relaxed);
    return 0;
  }
  if (CSNIsAborted(csn) || CSNIsInprogress(csn) || CSNIsCommitting(csn)) {
    lookup_row_csn_failures_.fetch_add(1, std::memory_order_relaxed);
    return 0;
  }
  // Frozen = system initial data, always visible. Treat as CSN=1 so it can
  // be covered by any barrier with scan_min_csn > 1.
  return CSNIsFrozen(csn) ? 1 : GetCSN(csn);
}

// --- Read / compaction paths ---

bool HotspotManager::ShouldHideForRead(const Slice& key,
                                       SequenceNumber put_seq,
                                       uint64_t reader_snap_csn) const {
  GDCTKey gdct_key;
  GDCTReadBarrierSummary summary;
  if (ExtractGDCTKey(key, &gdct_key)) {
    summary = GetReadBarrierSummary(gdct_key, reader_snap_csn);
  }
  return ShouldHideForRead(summary, put_seq);
}

GDCTReadBarrierSummary HotspotManager::GetReadBarrierSummary(
    const GDCTKey& key, uint64_t reader_snap_csn) const {
  return delete_table_.GetReadBarrierSummary(key, reader_snap_csn);
}

bool HotspotManager::ShouldHideForRead(
    const GDCTReadBarrierSummary& summary, SequenceNumber put_seq) const {
  if (!summary.MayHide()) return false;
  read_visibility_checks_.fetch_add(1, std::memory_order_relaxed);
  read_slow_path_checks_.fetch_add(1, std::memory_order_relaxed);
  uint64_t row_csn = LookupRowCsn(put_seq);
  if (row_csn == 0) return false;
  return summary.ShouldHide(row_csn);
}

bool HotspotManager::ShouldDropDuringCompaction(const Slice& key,
                                                SequenceNumber put_seq) const {
  // New databases use exact deletes. Do not consult transaction state (or
  // log an oldest-LSN recomputation) for every value when no legacy barrier
  // exists. In particular, physical file tracking alone is not a barrier.
  if (!delete_table_.HasCommittedBarriers()) return false;
  compaction_visibility_checks_.fetch_add(1, std::memory_order_relaxed);
  GDCTKey gdct_key;
  if (!ExtractGDCTKey(key, &gdct_key)) return false;
  const SequenceNumber oldest_sequence_number =
      gaussdb_txn_db_ == nullptr
          ? 0
          : gaussdb_txn_db_->GetOldestSequenceNumber(/*calc=*/true);
  if (!delete_table_.MayDropForCompaction(
          gdct_key, oldest_sequence_number))
    return false;
  compaction_slow_path_checks_.fetch_add(1, std::memory_order_relaxed);
  // Slow path: need row_csn from CSNLog
  uint64_t row_csn = LookupRowCsn(put_seq);
  if (row_csn == 0) return false;
  return delete_table_.ShouldDropDuringCompaction(gdct_key, row_csn,
                                                  oldest_sequence_number);
}

// --- SST tracking ---

void HotspotManager::ApplyNewSSTToGDCT(uint64_t file_id,
                                        const std::string& cuid_blob) {
  const auto refs = DeserializeGDCTSSTFileRefs(cuid_blob);
  if (refs.empty()) {
    return;
  }

  for (const auto& ref : refs) {
    GDCTFileRef file_ref;
    file_ref.file_id = file_id;
    file_ref.min_seq = ref.min_seq;
    delete_table_.ApplyFlushChange(ref.key, file_ref);
  }
}

void HotspotManager::RemoveSSTFromGDCT(uint64_t file_id,
                                        const std::string& cuid_blob) {
  const auto refs = DeserializeGDCTSSTFileRefs(cuid_blob);
  if (refs.empty()) {
    return;
  }

  std::vector<GDCTKey> keys;
  keys.reserve(refs.size());
  for (const auto& ref : refs) {
    keys.push_back(ref.key);
  }
  Status s = PersistFileRefDelta(file_id, keys, GDCTFileRefDeltaOp::kDel);
  if (!s.ok()) {
    ROCKS_LOG_WARN(info_log_,
                   "[GDCT] Failed to persist file_ref del for file=%" PRIu64
                   ": %s",
                   file_id, s.ToString().c_str());
    return;
  }
  const std::vector<uint64_t> file_ids{file_id};
  for (const auto& k : keys) {
    delete_table_.UntrackFiles(k, file_ids);
  }
  MarkPruneDirty();
}

void HotspotManager::ApplySSTRemovalToGDCT(
    uint64_t file_id, const std::string& cuid_blob) {
  const auto refs = DeserializeGDCTSSTFileRefs(cuid_blob);
  if (refs.empty()) {
    return;
  }
  const std::vector<uint64_t> file_ids{file_id};
  for (const auto& ref : refs) {
    delete_table_.UntrackFiles(ref.key, file_ids);
  }
  MarkPruneDirty();
}

bool HotspotManager::TrackPhysicalUnit(const Slice& key, uint64_t phys_id) {
  GDCTKey gdct_key;
  if (!ExtractGDCTKey(key, &gdct_key)) return false;
  return delete_table_.TrackPhysicalUnit(gdct_key, phys_id);
}

// --- Two-phase GDCT intercept ---

Status HotspotManager::InterceptDelete(const Slice& key) {
  const GDCTInterceptContext& ctx = tls_gdct_intercept_ctx;
  const GDCTRecoveryInterceptContext& recovery_ctx =
      tls_gdct_recovery_intercept_ctx;
  if (!ctx.valid && !recovery_ctx.valid) {
    return Status::NotSupported("GDCT intercept context not set");
  }

  GDCTKey gdct_key;
  if (!ExtractGDCTKey(key, &gdct_key)) {
    return Status::NotSupported("not a delta key");
  }
  const Xid xid = ctx.valid ? ctx.xid : recovery_ctx.xid;
  const uint64_t scan_min_csn =
      ctx.valid ? ctx.scan_min_csn : recovery_ctx.scan_min_csn;
  if (!ctx.valid && !ContainsGDCTKey(recovery_ctx.keys, gdct_key)) {
    return Status::NotSupported("not a recovered GDCT fast-path key");
  }

  // Record pending merge for this xid + cuid.
  std::lock_guard<std::mutex> lock(pending_merges_mutex_);
  auto& records = pending_merges_[xid];

  // Check if we already have a record for this cuid; if so, update max.
  bool found = false;
  for (auto& rec : records) {
    if (rec.gdct_key == gdct_key) {
      rec.scan_min_csn = scan_min_csn;
      found = true;
      break;
    }
  }
  if (!found) {
    PendingMergeRecord rec;
    rec.gdct_key = gdct_key;
    rec.scan_min_csn = scan_min_csn;
    records.push_back(rec);
  }

  if (ctx.valid) {
    tls_gdct_intercept_ctx.intercepted_delete = true;
  }
  gdct_intercepted_delete_records_.fetch_add(1, std::memory_order_relaxed);

  return Status::OK();
}

void HotspotManager::RecordGDCTDeleteFastPath(bool new_marker,
                                              bool skipped_lock) {
  gdct_delete_fast_path_rows_.fetch_add(1, std::memory_order_relaxed);
  if (new_marker) {
    gdct_delete_fast_path_markers_.fetch_add(1, std::memory_order_relaxed);
    gdct_delete_fast_path_cuids_.fetch_add(1, std::memory_order_relaxed);
  }
  if (skipped_lock) {
    gdct_delete_fast_path_skipped_locks_.fetch_add(
        1, std::memory_order_relaxed);
  }
}

void HotspotManager::UpdatePendingMergePublishLSN(Xid xid,
                                                  SequenceNumber publish_lsn) {
  std::lock_guard<std::mutex> lock(pending_merges_mutex_);
  auto it = pending_merges_.find(xid);
  if (it == pending_merges_.end()) {
    return;
  }
  for (auto& rec : it->second) {
    rec.publish_lsn = std::max(rec.publish_lsn, publish_lsn);
  }
}

Status HotspotManager::AppendBarrierRecoveryBeginLogData(
    WriteBatch* batch, Xid xid, uint64_t scan_min_csn,
    const std::vector<GDCTKey>& keys) {
  if (batch == nullptr || keys.empty()) {
    return Status::OK();
  }
  std::string blob;
  PutGDCTBarrierLogDataHeader(&blob, GDCTBarrierLogDataType::kRecoveryBegin);
  PutVarint64(&blob, xid);
  PutVarint64(&blob, scan_min_csn);
  PutVarint32(&blob, static_cast<uint32_t>(keys.size()));
  for (const auto& key : keys) {
    PutVarint64(&blob, key.cuid);
  }
  return batch->PutLogData(Slice(blob));
}

Status HotspotManager::AppendBarrierRecoveryEndLogData(WriteBatch* batch) {
  if (batch == nullptr) {
    return Status::OK();
  }
  std::string blob;
  PutGDCTBarrierLogDataHeader(&blob, GDCTBarrierLogDataType::kRecoveryEnd);
  return batch->PutLogData(Slice(blob));
}

Status HotspotManager::AppendBarrierCommitLogData(
    WriteBatch* batch, Xid xid, uint64_t publish_csn,
    const std::vector<PendingMergeRecord>& pending) {
  if (batch == nullptr || pending.empty()) {
    return Status::OK();
  }
  std::string blob;
  PutGDCTBarrierLogDataHeader(&blob, GDCTBarrierLogDataType::kCommit);
  PutVarint64(&blob, xid);
  PutVarint64(&blob, publish_csn);
  PutVarint32(&blob, static_cast<uint32_t>(pending.size()));
  for (const auto& rec : pending) {
    PutVarint64(&blob, rec.gdct_key.cuid);
    PutVarint64(&blob, rec.scan_min_csn);
    PutVarint64(&blob, rec.publish_lsn);
  }
  Status s = batch->PutLogData(Slice(blob));
  if (s.ok()) {
    journal_append_batches_.fetch_add(1, std::memory_order_relaxed);
    journal_appended_records_.fetch_add(pending.size(),
                                        std::memory_order_relaxed);
  }
  return s;
}

Status HotspotManager::ApplyBarrierLogData(
    DBImpl* db_impl, const Slice& blob, SequenceNumber fallback_publish_lsn) {
  // Old CU-wide barriers have already discarded individual deleted keys. They
  // cannot be converted to exact deletion sets without an external migration.
  if (blob.starts_with(Slice("GDCTBARR1")) ||
      blob.starts_with(Slice("GDCTBARR2"))) {
    return Status::NotSupported(
        "legacy GDCT range barriers cannot be reconstructed as exact deletes");
  }
  Slice input = blob;
  GDCTBarrierLogDataType type;
  if (!GetGDCTBarrierLogDataHeader(&input, &type)) {
    return Status::OK();
  }

  if (type == GDCTBarrierLogDataType::kRecoveryEnd) {
    tls_gdct_recovery_intercept_ctx.valid = false;
    tls_gdct_recovery_intercept_ctx.keys.clear();
    tls_gdct_recovery_intercept_ctx.xid = kInvalidXid;
    tls_gdct_recovery_intercept_ctx.scan_min_csn = 0;
    return Status::OK();
  }

  uint64_t raw_xid = 0;
  if (!GetVarint64(&input, &raw_xid)) {
    return Status::Corruption("truncated GDCT barrier log data xid");
  }
  const Xid xid = raw_xid;

  if (type == GDCTBarrierLogDataType::kRecoveryBegin) {
    uint64_t scan_min_csn = 0;
    uint32_t count = 0;
    if (!GetVarint64(&input, &scan_min_csn) || !GetVarint32(&input, &count)) {
      return Status::Corruption("truncated GDCT barrier recovery begin");
    }
    std::vector<GDCTKey> keys;
    keys.reserve(count);
    for (uint32_t i = 0; i < count; ++i) {
      uint64_t cuid = 0;
      if (!GetVarint64(&input, &cuid)) {
        return Status::Corruption("truncated GDCT barrier recovery key");
      }
      GDCTKey key;
      key.cuid = cuid;
      keys.push_back(key);
    }
    tls_gdct_recovery_intercept_ctx.xid = xid;
    tls_gdct_recovery_intercept_ctx.scan_min_csn = scan_min_csn;
    tls_gdct_recovery_intercept_ctx.keys = std::move(keys);
    tls_gdct_recovery_intercept_ctx.valid = true;
    return Status::OK();
  }

  assert(type == GDCTBarrierLogDataType::kCommit);
  uint64_t publish_csn = 0;
  uint32_t count = 0;
  if (!GetVarint64(&input, &publish_csn) || !GetVarint32(&input, &count)) {
    return Status::Corruption("truncated GDCT barrier commit");
  }
  std::vector<GDCTJournalRecord> records;
  records.reserve(count);
  VersionEdit edit;
  for (uint32_t i = 0; i < count; ++i) {
    uint64_t cuid = 0;
    uint64_t scan_min_csn = 0;
    uint64_t publish_lsn = 0;
    if (!GetVarint64(&input, &cuid) ||
        !GetVarint64(&input, &scan_min_csn) ||
        !GetVarint64(&input, &publish_lsn)) {
      return Status::Corruption("truncated GDCT barrier commit record");
    }
    if (publish_lsn == kDisableGlobalSequenceNumber) {
      publish_lsn = fallback_publish_lsn;
    }
    edit.AddGDCTBarrier(cuid, scan_min_csn, publish_csn, publish_lsn);

    GDCTJournalRecord record;
    record.record_type = GDCTRecordType::kMergeCommit;
    record.key.cuid = cuid;
    record.scan_min_csn = scan_min_csn;
    record.publish_csn = publish_csn;
    record.publish_lsn = publish_lsn;
    records.push_back(record);
  }

  ColumnFamilyData* delta_cfd = GetDeltaColumnFamilyData(db_impl);
  if (delta_cfd == nullptr || delta_cfd->IsDropped()) {
    return Status::NotFound("delta column family not found for GDCT");
  }
  Status s = delta_cfd->ApplyGDCTManifestRecords(edit);
  if (!s.ok()) {
    return s;
  }
  AddManifestCheckpointPending(records);

  bool published_any = false;
  for (const auto& record : records) {
    delete_table_.PublishCommittedRecord(record.key, record.scan_min_csn,
                                         record.publish_csn,
                                         record.publish_lsn);
    published_any = true;
  }
  {
    std::lock_guard<std::mutex> lock(pending_merges_mutex_);
    pending_merges_.erase(xid);
  }
  tls_gdct_recovery_intercept_ctx.valid = false;
  tls_gdct_recovery_intercept_ctx.keys.clear();
  tls_gdct_recovery_intercept_ctx.xid = kInvalidXid;
  tls_gdct_recovery_intercept_ctx.scan_min_csn = 0;
  if (published_any) {
    MarkPruneDirty();
  }
  return Status::OK();
}

Status HotspotManager::PersistBarrierAddsGroupCommit(
    DBImpl* db_impl, ColumnFamilyData* delta_cfd, Xid xid,
    uint64_t publish_csn, const std::vector<PendingMergeRecord>& pending) {
  if (pending.empty()) {
    return Status::OK();
  }

  auto request = std::make_shared<GDCTManifestCommitRequest>();
  request->xid = xid;
  request->publish_csn = publish_csn;
  request->pending = pending;

  bool enqueued = false;
  for (;;) {
    bool run_leader = false;
    {
      std::unique_lock<std::mutex> lock(gdct_manifest_commit_mutex_);
      if (!enqueued) {
        gdct_manifest_commit_queue_.push_back(request);
        enqueued = true;
      }
      if (request->done) {
        return request->status;
      }
      if (!gdct_manifest_commit_in_progress_) {
        gdct_manifest_commit_in_progress_ = true;
        run_leader = true;
      } else {
        gdct_manifest_commit_cv_.notify_all();
        gdct_manifest_commit_cv_.wait(lock, [&] {
          return request->done || !gdct_manifest_commit_in_progress_;
        });
        if (request->done) {
          return request->status;
        }
      }
    }

    if (run_leader) {
      RunBarrierAddManifestGroupCommit(db_impl, delta_cfd).PermitUncheckedError();
    }
  }
}

Status HotspotManager::RunBarrierAddManifestGroupCommit(
    DBImpl* db_impl, ColumnFamilyData* delta_cfd) {
  std::vector<std::shared_ptr<GDCTManifestCommitRequest>> batch;
  size_t record_count = 0;
  const uint32_t max_records =
      delta_options_.gdct_manifest_group_commit_records == 0
          ? 1
          : delta_options_.gdct_manifest_group_commit_records;

  {
    std::unique_lock<std::mutex> lock(gdct_manifest_commit_mutex_);
    auto queued_record_count = [&] {
      size_t count = 0;
      for (const auto& request : gdct_manifest_commit_queue_) {
        count += request->pending.size();
      }
      return count;
    };

    const uint64_t wait_us =
        delta_options_.gdct_manifest_group_commit_wait_us;
    if (wait_us > 0 && queued_record_count() < max_records) {
      gdct_manifest_commit_cv_.wait_for(
          lock, std::chrono::microseconds(wait_us),
          [&] { return queued_record_count() >= max_records; });
    }

    while (!gdct_manifest_commit_queue_.empty()) {
      auto request = gdct_manifest_commit_queue_.front();
      const size_t request_records = request->pending.size();
      if (!batch.empty() && record_count + request_records > max_records) {
        break;
      }
      gdct_manifest_commit_queue_.pop_front();
      batch.push_back(request);
      record_count += request_records;
      if (record_count >= max_records) {
        break;
      }
    }
  }

  Status s;
  if (record_count > 0) {
    VersionEdit edit;
    for (const auto& request : batch) {
      for (const auto& rec : request->pending) {
        edit.AddGDCTBarrier(rec.gdct_key.cuid, rec.scan_min_csn,
                            request->publish_csn, rec.publish_lsn);
      }
    }
    s = db_impl->ApplyGDCTManifestEdit(delta_cfd, &edit);
    gdct_manifest_barrier_add_batches_.fetch_add(1,
                                                 std::memory_order_relaxed);
    gdct_manifest_barrier_add_records_.fetch_add(
        record_count, std::memory_order_relaxed);
    if (batch.size() > 1) {
      gdct_manifest_barrier_add_waiters_.fetch_add(
          static_cast<uint64_t>(batch.size() - 1),
          std::memory_order_relaxed);
    }
  }

  {
    std::lock_guard<std::mutex> lock(gdct_manifest_commit_mutex_);
    for (auto& request : batch) {
      request->status = s;
      request->done = true;
    }
    gdct_manifest_commit_in_progress_ = false;
  }
  gdct_manifest_commit_cv_.notify_all();
  return s;
}

Status HotspotManager::ApplyBarrierAddsToManifestTable(
    ColumnFamilyData* delta_cfd, uint64_t publish_csn,
    const std::vector<PendingMergeRecord>& pending,
    bool track_manifest_checkpoint) {
  if (pending.empty()) {
    return Status::OK();
  }
  if (delta_cfd == nullptr || delta_cfd->IsDropped() ||
      !delta_cfd->IsDeltaColumnFamily()) {
    return Status::NotFound("delta column family not found for GDCT");
  }

  VersionEdit edit;
  std::vector<GDCTJournalRecord> records;
  if (track_manifest_checkpoint) {
    records.reserve(pending.size());
  }
  for (const auto& rec : pending) {
    edit.AddGDCTBarrier(rec.gdct_key.cuid, rec.scan_min_csn, publish_csn,
                        rec.publish_lsn);
    if (track_manifest_checkpoint) {
      GDCTJournalRecord record;
      record.record_type = GDCTRecordType::kMergeCommit;
      record.key = rec.gdct_key;
      record.scan_min_csn = rec.scan_min_csn;
      record.publish_csn = publish_csn;
      record.publish_lsn = rec.publish_lsn;
      records.push_back(record);
    }
  }
  Status s = delta_cfd->ApplyGDCTManifestRecords(edit);
  if (s.ok() && track_manifest_checkpoint) {
    AddManifestCheckpointPending(records);
  }
  return s;
}

Status HotspotManager::OnCUCommit(Xid xid, uint64_t publish_csn,
                                  bool barrier_durable_in_wal) {
  std::vector<PendingMergeRecord> pending;
  {
    std::lock_guard<std::mutex> lock(pending_merges_mutex_);
    auto it = pending_merges_.find(xid);
    if (it == pending_merges_.end()) {
      return Status::OK();
    }
    pending = it->second;
  }

  if (gaussdb_txn_db_ == nullptr) {
    return Status::InvalidArgument("GaussdbTxnDB not attached");
  }

  auto* db_impl = static_cast_with_check<DBImpl>(gaussdb_txn_db_->GetRootDB());
  if (db_impl == nullptr || db_impl->GetVersionSet() == nullptr) {
    return Status::InvalidArgument("DBImpl not ready for GDCT manifest edit");
  }
  auto* delta_cfd = GetDeltaColumnFamilyData(db_impl);
  if (delta_cfd == nullptr || delta_cfd->IsDropped()) {
    return Status::NotFound("delta column family not found for GDCT");
  }

  // In the WAL-persisted mode, the commit record and GDCT barrier LogData are
  // durable in the same WAL/XLOG batch. MANIFEST is only a checkpoint target.
  Status s = barrier_durable_in_wal && IsGDCTBarrierWALPersistEnabled()
                 ? ApplyBarrierAddsToManifestTable(
                       delta_cfd, publish_csn, pending,
                       /*track_manifest_checkpoint=*/true)
                 : PersistBarrierAddsGroupCommit(db_impl, delta_cfd, xid,
                                                 publish_csn, pending);
  if (!s.ok()) {
    ROCKS_LOG_ERROR(info_log_,
                    "[GDCT] OnCUCommit: barrier persist failed for xid=%" PRIu64
                    ": %s",
                    xid, s.ToString().c_str());
    return s;
  }

  bool published_any = false;
  for (const auto& rec : pending) {
    delete_table_.PublishCommittedRecord(rec.gdct_key, rec.scan_min_csn,
                                         publish_csn, rec.publish_lsn);
    gdct_committed_barriers_.fetch_add(1, std::memory_order_relaxed);
    published_any = true;

    DiagLogf("[GDCT] OnCUCommit xid=%" PRIu64 " cuid=%" PRIu64
             " scan_min_csn=%" PRIu64 " publish_csn=%" PRIu64
             " publish_lsn=%" PRIu64 "\n",
             xid, rec.gdct_key.cuid, rec.scan_min_csn, publish_csn,
             rec.publish_lsn);
  }

  {
    std::lock_guard<std::mutex> lock(pending_merges_mutex_);
    pending_merges_.erase(xid);
  }

  if (published_any) {
    MarkPruneDirty();
  }
  return Status::OK();
}

void HotspotManager::OnCURollback(Xid xid) {
  std::lock_guard<std::mutex> lock(pending_merges_mutex_);
  pending_merges_.erase(xid);
}

ColumnFamilyData* HotspotManager::GetDeltaColumnFamilyData(DBImpl* db_impl) const {
  if (db_impl == nullptr || db_impl->GetVersionSet() == nullptr ||
      db_impl->GetVersionSet()->GetColumnFamilySet() == nullptr) {
    return nullptr;
  }
  ColumnFamilyData* cfd =
      db_impl->GetVersionSet()->GetColumnFamilySet()->GetColumnFamily(
      delta_cf_name_);
  if (cfd == nullptr || !cfd->IsDeltaColumnFamily()) {
    return nullptr;
  }
  return cfd;
}

Status HotspotManager::PersistFileRefDelta(uint64_t file_id,
                                           const std::vector<GDCTKey>& keys,
                                           GDCTFileRefDeltaOp op) {
  if (gaussdb_txn_db_ == nullptr) {
    return Status::InvalidArgument("GaussdbTxnDB not attached");
  }
  auto* db_impl = static_cast_with_check<DBImpl>(gaussdb_txn_db_->GetRootDB());
  auto* delta_cfd = GetDeltaColumnFamilyData(db_impl);
  if (delta_cfd == nullptr || delta_cfd->IsDropped()) {
    return Status::NotFound("delta column family not found for GDCT");
  }

  std::vector<std::pair<uint64_t, SequenceNumber>> cuid_min_seqs;
  cuid_min_seqs.reserve(keys.size());
  for (const auto& key : keys) {
    cuid_min_seqs.emplace_back(key.cuid, 0);
  }

  VersionEdit edit;
  edit.AddGDCTFileRefDelta(file_id, op, std::move(cuid_min_seqs));
  return db_impl->ApplyGDCTManifestEdit(delta_cfd, &edit);
}

void HotspotManager::AddManifestCheckpointPending(
    const std::vector<GDCTJournalRecord>& records) {
  if (records.empty()) {
    return;
  }
  std::lock_guard<std::mutex> lock(gdct_manifest_checkpoint_mutex_);
  gdct_manifest_checkpoint_pending_.insert(
      gdct_manifest_checkpoint_pending_.end(), records.begin(), records.end());
}

void HotspotManager::RemoveManifestCheckpointPending(
    const std::vector<GDCTJournalRecord>& records) {
  if (records.empty()) {
    return;
  }
  std::lock_guard<std::mutex> lock(gdct_manifest_checkpoint_mutex_);
  gdct_manifest_checkpoint_pending_.erase(
      std::remove_if(gdct_manifest_checkpoint_pending_.begin(),
                     gdct_manifest_checkpoint_pending_.end(),
                     [&records](const GDCTJournalRecord& pending) {
                       return std::any_of(
                           records.begin(), records.end(),
                           [&pending](const GDCTJournalRecord& erased) {
                             return pending.key == erased.key &&
                                    pending.scan_min_csn ==
                                        erased.scan_min_csn &&
                                    pending.publish_csn ==
                                        erased.publish_csn &&
                                    pending.publish_lsn ==
                                        erased.publish_lsn;
                           });
                     }),
      gdct_manifest_checkpoint_pending_.end());
}

Status HotspotManager::CheckpointBarrierStateToManifest(DBImpl* db_impl) {
  snapshot_schedule_calls_.fetch_add(1, std::memory_order_relaxed);
  if (!IsGDCTBarrierWALPersistEnabled()) {
    return Status::OK();
  }
  if (db_impl == nullptr) {
    return Status::InvalidArgument("DBImpl not ready for GDCT checkpoint");
  }
  auto* delta_cfd = GetDeltaColumnFamilyData(db_impl);
  if (delta_cfd == nullptr || delta_cfd->IsDropped()) {
    return Status::OK();
  }

  std::vector<GDCTJournalRecord> records;
  {
    std::lock_guard<std::mutex> lock(gdct_manifest_checkpoint_mutex_);
    records = gdct_manifest_checkpoint_pending_;
  }
  if (records.empty()) {
    return Status::OK();
  }

  VersionEdit edit;
  for (const auto& record : records) {
    edit.AddGDCTBarrier(record.key.cuid, record.scan_min_csn,
                        record.publish_csn, record.publish_lsn);
  }
  Status s = db_impl->ApplyGDCTManifestEdit(delta_cfd, &edit);
  if (!s.ok()) {
    return s;
  }

  snapshot_rotate_calls_.fetch_add(1, std::memory_order_relaxed);
  {
    std::lock_guard<std::mutex> lock(gdct_manifest_checkpoint_mutex_);
    gdct_manifest_checkpoint_pending_.erase(
        std::remove_if(gdct_manifest_checkpoint_pending_.begin(),
                       gdct_manifest_checkpoint_pending_.end(),
                       [&records](const GDCTJournalRecord& pending) {
                         return std::any_of(
                             records.begin(), records.end(),
                             [&pending](const GDCTJournalRecord& flushed) {
                               return pending.key == flushed.key &&
                                      pending.scan_min_csn ==
                                          flushed.scan_min_csn &&
                                      pending.publish_csn ==
                                          flushed.publish_csn &&
                                      pending.publish_lsn ==
                                          flushed.publish_lsn;
                             });
                       }),
        gdct_manifest_checkpoint_pending_.end());
  }
  return Status::OK();
}

Status HotspotManager::PersistBarrierErases(
    const std::vector<GDCTJournalRecord>& erased) {
  if (erased.empty()) {
    return Status::OK();
  }
  if (gaussdb_txn_db_ == nullptr) {
    return Status::InvalidArgument("GaussdbTxnDB not attached");
  }
  auto* db_impl = static_cast_with_check<DBImpl>(gaussdb_txn_db_->GetRootDB());
  auto* delta_cfd = GetDeltaColumnFamilyData(db_impl);
  if (delta_cfd == nullptr || delta_cfd->IsDropped()) {
    return Status::NotFound("delta column family not found for GDCT");
  }

  VersionEdit edit;
  for (const auto& record : erased) {
    edit.EraseGDCTBarrier(record.key.cuid, record.scan_min_csn,
                          record.publish_csn, record.publish_lsn);
  }
  Status s = db_impl->ApplyGDCTManifestEdit(delta_cfd, &edit);
  if (s.ok()) {
    RemoveManifestCheckpointPending(erased);
  }
  return s;
}

void HotspotManager::RecoverLiveFileRefs() {
  live_file_refs_ready_.store(false, std::memory_order_release);
  if (gaussdb_txn_db_ == nullptr || !delete_table_.HasCommittedBarriers()) {
    return;
  }

  auto* db_impl =
      static_cast_with_check<DBImpl>(gaussdb_txn_db_->GetRootDB());
  ColumnFamilyData* delta_cfd = GetDeltaColumnFamilyData(db_impl);
  if (delta_cfd == nullptr) {
    return;
  }
  std::unique_ptr<ColumnFamilyHandle> delta_cf =
      db_impl->GetColumnFamilyHandleUnlocked(delta_cfd->GetID());
  if (delta_cf == nullptr) {
    return;
  }

  const auto snapshot = delete_table_.GetAllEntries();
  delete_table_.Clear();
  for (const auto& entry : snapshot) {
    for (const auto& barrier : entry.committed_barriers) {
      delete_table_.PublishCommittedRecord(entry.key, barrier.scan_min_csn,
                                           barrier.publish_csn,
                                           barrier.publish_lsn);
    }
  }

  TablePropertiesCollection props;
  Status s = db_impl->GetPropertiesOfAllTables(delta_cf.get(), &props);
  if (!s.ok()) {
    ROCKS_LOG_WARN(info_log_,
                   "[GDCT] Failed to scan live table properties for file_ref recovery: %s",
                   s.ToString().c_str());
    return;
  }

  ColumnFamilyMetaData cf_meta;
  db_impl->GetColumnFamilyMetaData(delta_cf.get(), &cf_meta);
  std::unordered_map<std::string, uint64_t> live_file_numbers;
  std::unordered_set<uint64_t> live_file_ids;
  for (const auto& level : cf_meta.levels) {
    for (const auto& file : level.files) {
      live_file_numbers[file.name] = file.file_number;
      live_file_numbers[NormalizeFileName(file.name)] = file.file_number;
      live_file_ids.insert(file.file_number);
    }
  }

  bool complete = true;
  std::unordered_set<uint64_t> files_with_valid_properties;
  for (const auto& kv : props) {
    auto file_it = live_file_numbers.find(kv.first);
    if (file_it == live_file_numbers.end()) {
      file_it = live_file_numbers.find(NormalizeFileName(kv.first));
    }
    if (file_it == live_file_numbers.end()) {
      continue;
    }

    const uint64_t file_id = file_it->second;
    auto prop_it = kv.second->user_collected_properties.find(
        kGDCTCUIDsPropertyKey);
    if (prop_it == kv.second->user_collected_properties.end()) {
      complete = false;
      ROCKS_LOG_WARN(info_log_,
                     "[GDCT] Live SST %" PRIu64
                     " is missing gdct_cuids; file_ref recovery incomplete",
                     file_id);
      continue;
    }

    std::vector<GDCTSSTFileRef> refs;
    if (!DecodeGDCTCUIDBlobStrict(prop_it->second, &refs)) {
      complete = false;
      ROCKS_LOG_WARN(info_log_,
                     "[GDCT] Live SST %" PRIu64
                     " has invalid gdct_cuids; file_ref recovery incomplete",
                     file_id);
      continue;
    }

    for (const auto& ref : refs) {
      GDCTFileRef file_ref;
      file_ref.file_id = file_id;
      file_ref.min_seq = ref.min_seq;
      delete_table_.ApplyFlushChange(ref.key, file_ref);
    }
    files_with_valid_properties.insert(file_id);
  }

  for (uint64_t file_id : live_file_ids) {
    if (files_with_valid_properties.find(file_id) ==
        files_with_valid_properties.end()) {
      complete = false;
      ROCKS_LOG_WARN(info_log_,
                     "[GDCT] Live SST %" PRIu64
                     " was not returned by table-property scan; file_ref recovery incomplete",
                     file_id);
    }
  }

  if (!complete) {
    ROCKS_LOG_WARN(info_log_,
                   "[GDCT] Live file_ref recovery is incomplete; barrier pruning is disabled");
    return;
  }

  live_file_refs_ready_.store(true, std::memory_order_release);
  MarkPruneDirty();
}

void HotspotManager::PruneObsoleteBarriersIfNeeded() {
  while (HasPendingGDCTFlush()) {
    const uint64_t requested_epoch =
        prune_requested_epoch_.load(std::memory_order_acquire);
    SequenceNumber min_unflushed_seq = 0;
    if (gaussdb_txn_db_ != nullptr) {
      auto* db_impl =
          static_cast_with_check<DBImpl>(gaussdb_txn_db_->GetRootDB());
      ColumnFamilyData* cfd = GetDeltaColumnFamilyData(db_impl);
      if (cfd != nullptr) {
        Status gc_status = db_impl->PruneGDCTExactDeletes(cfd);
        if (!gc_status.ok()) {
          ROCKS_LOG_WARN(info_log_, "[GDCT] Exact-delete GC deferred: %s",
                         gc_status.ToString().c_str());
        }
        if (delete_table_.HasCommittedBarriers()) {
          SuperVersion* sv = db_impl->GetAndRefSuperVersion(cfd);
          if (sv != nullptr) {
            min_unflushed_seq = db_impl->GetEarliestMemTableSequenceNumber(
                sv, /*include_history=*/false);
            db_impl->ReturnAndCleanupSuperVersion(cfd, sv);
          }
        }
      }
    }

    if (live_file_refs_ready_.load(std::memory_order_acquire)) {
      const auto erased =
          delete_table_.GetObsoleteBarrierRecords(min_unflushed_seq);
      if (!erased.empty()) {
        Status s = PersistBarrierErases(erased);
        if (!s.ok()) {
          ROCKS_LOG_WARN(info_log_,
                         "[GDCT] Failed to persist barrier erase records: %s",
                         s.ToString().c_str());
          return;
        }
        for (const auto& record : erased) {
          delete_table_.EraseCommittedBarrier(record.key, record.scan_min_csn,
                                              record.publish_csn,
                                              record.publish_lsn);
        }
      }
    }

    const uint64_t latest_epoch =
        prune_requested_epoch_.load(std::memory_order_acquire);
    if (latest_epoch == requested_epoch) {
      prune_completed_epoch_.store(requested_epoch, std::memory_order_release);
      return;
    }
  }
}

GDCTRuntimeStats HotspotManager::GetRuntimeStats() const {
  GDCTRuntimeStats stats;
  stats.read_visibility_checks =
    read_visibility_checks_.load(std::memory_order_relaxed);
  stats.read_slow_path_checks =
    read_slow_path_checks_.load(std::memory_order_relaxed);
  stats.compaction_visibility_checks =
    compaction_visibility_checks_.load(std::memory_order_relaxed);
  stats.compaction_slow_path_checks =
    compaction_slow_path_checks_.load(std::memory_order_relaxed);
  stats.lookup_row_csn_calls =
    lookup_row_csn_calls_.load(std::memory_order_relaxed);
  stats.lookup_row_csn_failures =
    lookup_row_csn_failures_.load(std::memory_order_relaxed);
  stats.journal_append_batches =
      journal_append_batches_.load(std::memory_order_relaxed);
  stats.journal_appended_records =
      journal_appended_records_.load(std::memory_order_relaxed);
  stats.journal_sync_calls =
      journal_sync_calls_.load(std::memory_order_relaxed);
  stats.snapshot_schedule_calls =
      snapshot_schedule_calls_.load(std::memory_order_relaxed);
  stats.snapshot_rotate_calls =
      snapshot_rotate_calls_.load(std::memory_order_relaxed);
  stats.gdct_delete_fast_path_rows =
      gdct_delete_fast_path_rows_.load(std::memory_order_relaxed);
  stats.gdct_delete_fast_path_markers =
      gdct_delete_fast_path_markers_.load(std::memory_order_relaxed);
  stats.gdct_delete_fast_path_cuids =
      gdct_delete_fast_path_cuids_.load(std::memory_order_relaxed);
  stats.gdct_delete_fast_path_skipped_locks =
      gdct_delete_fast_path_skipped_locks_.load(std::memory_order_relaxed);
  stats.gdct_intercepted_delete_records =
      gdct_intercepted_delete_records_.load(std::memory_order_relaxed);
  stats.gdct_committed_barriers =
      gdct_committed_barriers_.load(std::memory_order_relaxed);
  stats.gdct_manifest_barrier_add_batches =
      gdct_manifest_barrier_add_batches_.load(std::memory_order_relaxed);
  stats.gdct_manifest_barrier_add_records =
      gdct_manifest_barrier_add_records_.load(std::memory_order_relaxed);
  stats.gdct_manifest_barrier_add_waiters =
      gdct_manifest_barrier_add_waiters_.load(std::memory_order_relaxed);
  return stats;
}

uint64_t HotspotManager::ApproximateMemoryUsage() const {
  return delete_table_.ApproximateMemoryUsage();
}

void HotspotManager::MarkPruneDirty() {
  prune_requested_epoch_.fetch_add(1, std::memory_order_acq_rel);
  if (schedule_delta_work_callback_) {
    schedule_delta_work_callback_();
  }
}

}  // namespace ROCKSDB_NAMESPACE
