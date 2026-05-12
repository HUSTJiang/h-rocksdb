#include "delta/hotspot_manager.h"

#include <algorithm>
#include "delta/delta_cuid_collector.h"
#include <cinttypes>
#include <cstring>

#include "delta/diag_log.h"
#include "db/delta_l0.h"
#include "db/dbformat.h"
#include "logging/logging.h"
#include "rocksdb/env.h"
#include "util/coding.h"
#include "util/crc32c.h"
#include "utilities/transactions/gaussdb/gaussdb_txn_db.h"

namespace ROCKSDB_NAMESPACE {

namespace {

// WAL format v4: LSN-barrier driven (scan_seq_barrier + commit_csn).
constexpr char kGDCTLogMagic[8] = {'G', 'D', 'C', 'T', 'V', '4', '\r', '\n'};
constexpr size_t kGDCTLogMagicSize = sizeof(kGDCTLogMagic);
// payload: 1 (type) + 8*5 (dbid, tableid, cuid, scan_seq_barrier, commit_csn)
constexpr size_t kGDCTWalPayloadSize = 1 + sizeof(uint64_t) * 5;
constexpr size_t kGDCTWalRecordSize = kGDCTWalPayloadSize + sizeof(uint32_t);

void EncodeWalRecord(const GDCTDeleteRecord& record, std::string* out) {
  out->clear();
  out->reserve(kGDCTWalRecordSize);
  out->push_back(static_cast<char>(record.record_type));

  char buf[sizeof(uint64_t)] = {};
  EncodeFixed64(buf, record.key.dbid);   out->append(buf, sizeof(buf));
  EncodeFixed64(buf, record.key.tableid); out->append(buf, sizeof(buf));
  EncodeFixed64(buf, record.key.cuid);   out->append(buf, sizeof(buf));
  EncodeFixed64(buf, record.scan_seq_barrier); out->append(buf, sizeof(buf));
  EncodeFixed64(buf, record.commit_csn);       out->append(buf, sizeof(buf));

  const uint32_t checksum =
      crc32c::Mask(crc32c::Value(out->data(), out->size()));
  char cs_buf[sizeof(uint32_t)] = {};
  EncodeFixed32(cs_buf, checksum);
  out->append(cs_buf, sizeof(cs_buf));
}

bool DecodeWalRecord(const Slice& raw, GDCTDeleteRecord* record) {
  if (raw.size() != kGDCTWalRecordSize) {
    return false;
  }
  const uint32_t expected =
      DecodeFixed32(raw.data() + kGDCTWalPayloadSize);
  const uint32_t actual =
      crc32c::Mask(crc32c::Value(raw.data(), kGDCTWalPayloadSize));
  if (expected != actual) {
    return false;
  }

  const char* p = raw.data();
  record->record_type = static_cast<GDCTRecordType>(
      static_cast<uint8_t>(p[0]));
  p += 1;
  record->key.dbid    = DecodeFixed64(p); p += 8;
  record->key.tableid = DecodeFixed64(p); p += 8;
  record->key.cuid    = DecodeFixed64(p); p += 8;
  record->scan_seq_barrier      = DecodeFixed64(p); p += 8;
  record->commit_csn            = DecodeFixed64(p);

    return record->record_type == GDCTRecordType::kMergeCommit ||
      record->record_type == GDCTRecordType::kPrunedCutoff;
}

// Thread-local intercept context written by GaussdbTxn before WriteImpl.
thread_local GDCTInterceptContext tls_gdct_intercept_ctx;

}  // namespace

// Expose the TLS context so gaussdb_txn.cc can write it directly.
GDCTInterceptContext& GetGDCTInterceptContext() {
  return tls_gdct_intercept_ctx;
}

HotspotManager::HotspotManager(const ImmutableOptions& options,
                               const std::string& data_dir,
                               const std::string& delta_cf_name,
                               const InternalKeyComparator* internal_comparator)
    : options_(&options),
      data_dir_(data_dir),
      delta_cf_name_(delta_cf_name),
      internal_comparator_(internal_comparator),
      delta_options_(options.delta_options),
      delete_table_(delta_options_.sharding_count == 0
                        ? 1
                        : delta_options_.sharding_count) {
  options_->env->CreateDirIfMissing(data_dir_);
  DiagLogOpen((data_dir_ + "/delta_diag.log").c_str());
  LifecycleLogOpen((data_dir_ + "/hotsst_lifecycle.log").c_str());
  DiagLogf("[INFO] GDCT v4 (LSN-Barrier) HotspotManager initialized, shards=%u\n",
           delta_options_.sharding_count == 0 ? 1
                                              : delta_options_.sharding_count);
  RecoverGDCT();
  InitGDCTLog();
}

bool HotspotManager::ExtractGDCTKey(const Slice& key, GDCTKey* gdct_key) const {
  if (gdct_key == nullptr) {
    return false;
  }
  uint32_t dbid = 0;
  uint32_t relid = 0;
  uint64_t cuid = 0;
  if (!TryParseDeltaBinaryKeyPrefix(key, &dbid, &relid, &cuid)) {
    return false;
  }
  gdct_key->dbid    = dbid;
  gdct_key->tableid = relid;
  gdct_key->cuid    = cuid;
  return true;
}

uint64_t HotspotManager::ExtractCUID(const Slice& key) const {
  GDCTKey gdct_key;
  if (!ExtractGDCTKey(key, &gdct_key)) {
    return 0;
  }
  return gdct_key.cuid;
}

bool HotspotManager::ShouldHideForRead(const Slice& key,
                                       SequenceNumber put_seq,
                                       uint64_t reader_snap_csn) const {
  GDCTKey gdct_key;
  if (!ExtractGDCTKey(key, &gdct_key)) {
    return false;
  }
  return delete_table_.ShouldHideForRead(gdct_key, put_seq,
                                         reader_snap_csn);
}

bool HotspotManager::ShouldDropDuringCompaction(
    const Slice& key, SequenceNumber put_seq,
    uint64_t oldest_active_reader_snap_csn) const {
  GDCTKey gdct_key;
  if (!ExtractGDCTKey(key, &gdct_key)) {
    return false;
  }
  return delete_table_.ShouldDropDuringCompaction(
      gdct_key, put_seq, oldest_active_reader_snap_csn);
}

void HotspotManager::ApplyNewSSTToGDCT(uint64_t file_id,
                                        const std::string& cuid_blob) {
  const auto keys = DeserializeGDCTCUIDs(cuid_blob);
  GDCTFileRef file_ref;
  file_ref.file_id = file_id;
  for (const auto& k : keys) {
    delete_table_.ApplyFlushChange(k, file_ref);
  }
}

void HotspotManager::RemoveSSTFromGDCT(uint64_t file_id,
                                        const std::string& cuid_blob) {
  const auto keys = DeserializeGDCTCUIDs(cuid_blob);
  const std::vector<uint64_t> file_ids{file_id};
  for (const auto& k : keys) {
    delete_table_.UntrackFiles(k, file_ids);
  }
}

bool HotspotManager::TrackPhysicalUnit(const Slice& key, uint64_t phys_id) {
  GDCTKey gdct_key;
  if (!ExtractGDCTKey(key, &gdct_key)) {
    return false;
  }
  return delete_table_.TrackPhysicalUnit(gdct_key, phys_id);
}

// Phase 1 of GDCT: intercept the Delete during WriteImpl and materialize the
// newest pending barrier immediately.
// The TLS context must be set by GaussdbTxn before calling WriteImpl.
Status HotspotManager::InterceptDelete(const Slice& key) {
  const GDCTInterceptContext& ctx = tls_gdct_intercept_ctx;
  if (!ctx.valid) {
    // No TLS context: not a GDCT-tracked transaction; fall back to tombstone.
    return Status::NotSupported("GDCT intercept context not set");
  }

  GDCTKey gdct_key;
  if (!ExtractGDCTKey(key, &gdct_key)) {
    return Status::NotSupported("GDCT key not found");
  }

  delete_table_.SetPendingRecord(gdct_key, ctx.scan_seq_barrier);

  std::lock_guard<std::mutex> lock(pending_merges_mutex_);
  auto it = pending_merges_.find(ctx.xid);
  if (it == pending_merges_.end()) {
    PendingMergeRecord rec;
    rec.gdct_key         = gdct_key;
    rec.scan_seq_barrier = ctx.scan_seq_barrier;
    pending_merges_[ctx.xid] = rec;
  } else {
    // If multiple merges happen in the same txn for the same cuid, we keep the max barrier.
    if (ctx.scan_seq_barrier > it->second.scan_seq_barrier) {
      it->second.scan_seq_barrier = ctx.scan_seq_barrier;
    }
  }

  DiagLogf("[GDCT] InterceptDelete xid=%" PRIu64 " cuid=%" PRIu64
           " barrier_seq=%" PRIu64 "\n",
           ctx.xid, gdct_key.cuid, ctx.scan_seq_barrier);
  return Status::OK();
}

// Commit: persist the record and attach commit_csn to the existing barrier.
void HotspotManager::OnCUCommit(Xid xid, uint64_t commit_csn) {
  PendingMergeRecord pending;
  {
    std::lock_guard<std::mutex> lock(pending_merges_mutex_);
    auto it = pending_merges_.find(xid);
    if (it == pending_merges_.end()) {
      return;  // nothing to publish (no Delete was intercepted)
    }
    pending = it->second;
    pending_merges_.erase(it);
  }

  GDCTDeleteRecord wal_record;
  wal_record.record_type      = GDCTRecordType::kMergeCommit;
  wal_record.key              = pending.gdct_key;
  wal_record.scan_seq_barrier = pending.scan_seq_barrier;
  wal_record.commit_csn       = commit_csn;

  // Write to WAL first, then publish in-memory.
  Status s = PersistDelete(wal_record, /*sync=*/true);
  if (!s.ok()) {
    ROCKS_LOG_ERROR(options_->info_log,
                    "[HotspotManager] OnCUCommit: failed to persist GDCT WAL "
                    "for xid=%" PRIu64 ": %s",
                    xid, s.ToString().c_str());
    // 这里如果写入 WAL 失败后的处理？
  }

  delete_table_.PublishCommittedRecord(pending.gdct_key,
                                       pending.scan_seq_barrier,
                                       commit_csn);

  DiagLogf("[GDCT] OnCUCommit xid=%" PRIu64 " cuid=%" PRIu64
           " commit_csn=%" PRIu64 "\n",
           xid, pending.gdct_key.cuid, commit_csn);
}

// Rollback: discard pending state and clear the uncommitted barrier.
void HotspotManager::OnCURollback(Xid xid) {
  std::lock_guard<std::mutex> lock(pending_merges_mutex_);
  auto it = pending_merges_.find(xid);
  if (it == pending_merges_.end()) {
    return;
  }
  delete_table_.ClearPendingRecord(it->second.gdct_key);
  pending_merges_.erase(it);
}

// ---------- WAL internals ----------

Status HotspotManager::InitGDCTLog() {
  std::lock_guard<std::mutex> lock(gdct_log_mutex_);
  return InitGDCTLogLocked();
}

Status HotspotManager::InitGDCTLogLocked() {
  if (gdct_log_writer_) {
    return Status::OK();
  }

  std::string log_dir = data_dir_ + "/hot_shared_";
  options_->env->CreateDirIfMissing(log_dir);
  std::string log_path = log_dir + "/gdct.log";

  EnvOptions env_options;
  Status s =
      options_->env->ReopenWritableFile(log_path, &gdct_log_writer_, env_options);
  if (s.IsNotSupported()) {
    s = options_->env->NewWritableFile(log_path, &gdct_log_writer_, env_options);
  }
  if (!s.ok()) {
    ROCKS_LOG_ERROR(options_->info_log,
                    "[HotspotManager] Failed to open GDCT log file: %s",
                    s.ToString().c_str());
    return s;
  }

  uint64_t file_size = 0;
  s = options_->env->GetFileSize(log_path, &file_size);
  if (!s.ok()) {
    return s;
  }
  if (file_size == 0) {
    s = gdct_log_writer_->Append(Slice(kGDCTLogMagic, kGDCTLogMagicSize));
    if (s.ok()) {
      s = gdct_log_writer_->Sync();
    }
  }
  return s;
}

Status HotspotManager::FlushGDCTLogBuffer() {
  if (pending_gdct_records_.load(std::memory_order_relaxed) == 0) {
    return Status::OK();
  }

  std::vector<GDCTDeleteRecord> local_buffer;
  {
    std::lock_guard<std::mutex> lock(gdct_append_mutex_);
    if (gdct_append_buffer_.empty()) {
      pending_gdct_records_.store(0, std::memory_order_relaxed);
      return Status::OK();
    }
    local_buffer = std::move(gdct_append_buffer_);
    gdct_append_buffer_.clear();
    pending_gdct_records_.store(0, std::memory_order_relaxed);
  }

  last_gdct_flush_time_us_.store(options_->env->NowMicros(),
                                 std::memory_order_relaxed);

  std::lock_guard<std::mutex> lock(gdct_log_mutex_);
  if (!gdct_log_writer_) {
    Status init = InitGDCTLogLocked();
    if (!init.ok()) {
      return init;
    }
  }

  Status s;
  for (const auto& record : local_buffer) {
    s = AppendWalRecordLocked(record);
    if (!s.ok()) {
      return s;
    }
  }
  return gdct_log_writer_->Sync();
}

Status HotspotManager::AppendWalRecordLocked(const GDCTDeleteRecord& record) {
  std::string encoded;
  EncodeWalRecord(record, &encoded);
  return gdct_log_writer_->Append(Slice(encoded));
}

Status HotspotManager::PersistDelete(const GDCTDeleteRecord& record,
                                     bool sync) {
  if (sync) {
    Status flush = FlushGDCTLogBuffer();
    if (!flush.ok()) {
      return flush;
    }

    std::lock_guard<std::mutex> lock(gdct_log_mutex_);
    if (!gdct_log_writer_) {
      Status init = InitGDCTLogLocked();
      if (!init.ok()) {
        return init;
      }
    }

    Status s = AppendWalRecordLocked(record);
    if (s.ok()) {
      s = gdct_log_writer_->Sync();
    }
    return s;
  }

  {
    std::lock_guard<std::mutex> lock(gdct_append_mutex_);
    gdct_append_buffer_.push_back(record);
  }
  pending_gdct_records_.fetch_add(1, std::memory_order_relaxed);
  return Status::OK();
}

void HotspotManager::RecoverGDCT() {
  std::string log_dir  = data_dir_ + "/hot_shared_";
  std::string log_path = log_dir + "/gdct.log";

  std::unique_ptr<SequentialFile> file;
  EnvOptions env_options;
  Status s = options_->env->NewSequentialFile(log_path, &file, env_options);
  if (!s.ok()) {
    if (!s.IsNotFound()) {
      ROCKS_LOG_WARN(options_->info_log,
                     "[HotspotManager] Failed to open GDCT log for recovery: %s",
                     s.ToString().c_str());
    }
    return;
  }

  char magic_buffer[kGDCTLogMagicSize] = {};
  Slice magic_result;
  s = file->Read(kGDCTLogMagicSize, &magic_result, magic_buffer);
  if (!s.ok() || magic_result.size() < kGDCTLogMagicSize) {
    return;
  }
  if (std::memcmp(magic_result.data(), kGDCTLogMagic, kGDCTLogMagicSize) != 0) {
    ROCKS_LOG_WARN(options_->info_log,
                   "[HotspotManager] GDCT log magic mismatch (old format?). "
                   "Recovery skipped.");
    return;
  }

  size_t recovered_count = 0;
  char buffer[kGDCTWalRecordSize] = {};
  Slice result;
  while (true) {
    s = file->Read(kGDCTWalRecordSize, &result, buffer);
    if (!s.ok() || result.size() < kGDCTWalRecordSize) {
      break;
    }

    GDCTDeleteRecord record;
    if (!DecodeWalRecord(result, &record)) {
      ROCKS_LOG_WARN(options_->info_log,
                     "[HotspotManager] Corrupted GDCT WAL record. Stop replay.");
      break;
    }

    if (record.record_type == GDCTRecordType::kMergeCommit) {
      delete_table_.PublishCommittedRecord(record.key, record.scan_seq_barrier,
                                           record.commit_csn);
    } else if (record.record_type == GDCTRecordType::kPrunedCutoff) {
      // Legacy record from the old multi-record/pruned-cutoff design.
      // The single-entry model no longer emits or relies on this record type.
    }
    ++recovered_count;
  }

  ROCKS_LOG_INFO(options_->info_log,
                 "[HotspotManager] Recovered %zu CUID delete records from "
                 "GDCT log (v4).",
                 recovered_count);
}

void HotspotManager::CompactAndFlushGDCTLogIfNeeded() {
  const uint64_t oldest =
      oldest_active_reader_snap_csn_.load(std::memory_order_acquire);
  if (oldest > 0) {
    delete_table_.PruneObsoleteRecords(oldest);
  }

  uint64_t now = options_->env->NowMicros();
  if (pending_gdct_records_.load(std::memory_order_relaxed) <
          delta_options_.gdct_flush_threshold_records &&
      now - last_gdct_flush_time_us_.load(std::memory_order_relaxed) <
          delta_options_.gdct_flush_interval_us) {
    return;
  }

  Status flush = FlushGDCTLogBuffer();
  if (!flush.ok()) {
    return;
  }

  if (now - last_gdct_compact_time_us_.load(std::memory_order_relaxed) <
      delta_options_.gdct_compact_interval_us) {
    return;
  }
  last_gdct_compact_time_us_.store(now, std::memory_order_relaxed);

  std::string log_dir  = data_dir_ + "/hot_shared_";
  std::string log_path = log_dir + "/gdct.log";

  uint64_t file_size = 0;
  Status s = options_->env->GetFileSize(log_path, &file_size);
  if (!s.ok() || file_size < delta_options_.gdct_log_compact_size) {
    return;
  }

  ROCKS_LOG_INFO(options_->info_log,
                 "[HotspotManager] GDCT log size %" PRIu64
                 " bytes, starting compaction.",
                 file_size);

  std::string new_log_path = log_dir + "/gdct.log.new";
  std::unique_ptr<WritableFile> new_writer;
  EnvOptions env_options;
  s = options_->env->NewWritableFile(new_log_path, &new_writer, env_options);
  if (!s.ok()) {
    return;
  }

  s = new_writer->Append(Slice(kGDCTLogMagic, kGDCTLogMagicSize));
  if (!s.ok()) {
    return;
  }

  auto deleted_records = delete_table_.GetAllDeleteRecords();
  for (const auto& record : deleted_records) {
    std::string encoded;
    EncodeWalRecord(record, &encoded);
    s = new_writer->Append(Slice(encoded));
    if (!s.ok()) {
      break;
    }
  }

  if (s.ok()) s = new_writer->Sync();
  if (s.ok()) s = new_writer->Close();
  else        new_writer->Close();
  if (!s.ok()) {
    return;
  }

  std::lock_guard<std::mutex> lock(gdct_log_mutex_);
  if (gdct_log_writer_) {
    gdct_log_writer_->Close();
    gdct_log_writer_.reset();
  }

  s = options_->env->RenameFile(new_log_path, log_path);
  if (!s.ok()) {
    ROCKS_LOG_WARN(options_->info_log,
                   "[HotspotManager] Failed to swap compacted GDCT log: %s",
                   s.ToString().c_str());
    return;
  }

  Status reopen = options_->env->ReopenWritableFile(
      log_path, &gdct_log_writer_, env_options);
  if (reopen.IsNotSupported()) {
    reopen = options_->env->NewWritableFile(log_path, &gdct_log_writer_,
                                            env_options);
  }
  if (!reopen.ok()) {
    ROCKS_LOG_WARN(options_->info_log,
                   "[HotspotManager] Failed to reopen compacted GDCT log: %s",
                   reopen.ToString().c_str());
    return;
  }

  ROCKS_LOG_INFO(options_->info_log,
                 "[HotspotManager] Successfully compacted GDCT log.");
}

}  // namespace ROCKSDB_NAMESPACE
