#include "delta/hotspot_manager.h"

#include <algorithm>
#include <array>
#include <cinttypes>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <unordered_map>

#include "delta/delta_cuid_collector.h"
#include "delta/diag_log.h"
#include "db/column_family.h"
#include "db/delta_l0.h"
#include "db/db_impl/db_impl.h"
#include "db/dbformat.h"
#include "db/log_reader.h"
#include "db/version_edit.h"
#include "file/file_util.h"
#include "file/filename.h"
#include "logging/logging.h"
#include "rocksdb/db.h"
#include "rocksdb/env.h"
#include "rocksdb/metadata.h"
#include "util/coding.h"
#include "util/crc32c.h"
#include "utilities/transactions/gaussdb/gaussdb_txn_db.h"

namespace ROCKSDB_NAMESPACE {

namespace {

// Journal format: state+journal based persistence.
constexpr char kGDCTJournalMagic[8] = {'G', 'D', 'C', 'T', 'J', '2', '\r', '\n'};
constexpr char kGDCTStateMagic[8] = {'G', 'D', 'C', 'T', 'S', '2', '\r', '\n'};
constexpr size_t kMagicSize = 8;
constexpr char kGDCTCurrentFileName[] = "gdct.current";
constexpr char kGDCTStateFilePrefix[] = "gdct.state.";
constexpr char kGDCTJournalFilePrefix[] = "gdct.journal.";
constexpr char kGDCTTmpSuffix[] = ".tmp";
constexpr uint64_t kGDCTStateRotateRecordThreshold = 32;
constexpr uint64_t kGDCTStateRotateByteThreshold = 64 * 1024;
constexpr uint64_t kGDCTMinSnapshotIntervalMicros = 2 * 1000 * 1000;
constexpr size_t kGDCTKeyEncodedSize = sizeof(uint64_t);
constexpr size_t kBarrierEncodedSize = kGDCTKeyEncodedSize + 3 * sizeof(uint64_t);
constexpr size_t kStateEntryHeaderSize = kGDCTKeyEncodedSize + sizeof(uint32_t);
constexpr size_t kJournalV2HeaderSize = 1 + sizeof(uint32_t);
constexpr size_t kJournalV2ChecksumSize = sizeof(uint32_t);

std::string JournalPath(const std::string& dir, uint64_t sequence) {
  return dir + "/" + kGDCTJournalFilePrefix + std::to_string(sequence);
}

std::string StatePath(const std::string& dir, uint64_t sequence) {
  return dir + "/" + kGDCTStateFilePrefix + std::to_string(sequence);
}

std::string CurrentPath(const std::string& dir) {
  return dir + "/" + kGDCTCurrentFileName;
}

void AppendFixed32To(std::string* out, uint32_t value) {
  char buf[4];
  EncodeFixed32(buf, value);
  out->append(buf, sizeof(buf));
}

void AppendFixed64To(std::string* out, uint64_t value) {
  char buf[8];
  EncodeFixed64(buf, value);
  out->append(buf, sizeof(buf));
}

void AppendGDCTKeyTo(std::string* out, const GDCTKey& key) {
  AppendFixed64To(out, key.cuid);
}

bool DecodeGDCTKey(const char** p, const char* limit, GDCTKey* key) {
  if (limit - *p < static_cast<ptrdiff_t>(kGDCTKeyEncodedSize)) {
    return false;
  }
  key->cuid = DecodeFixed64(*p);
  *p += sizeof(uint64_t);
  return true;
}

std::string NormalizeFileName(const std::string& path) {
  const size_t pos = path.find_last_of('/');
  if (pos == std::string::npos) {
    return path;
  }
  return path.substr(pos + 1);
}

Status ReadEntireFile(Env* env, const std::string& path, std::string* out) {
  out->clear();
  std::unique_ptr<SequentialFile> file;
  EnvOptions env_options;
  Status s = env->NewSequentialFile(path, &file, env_options);
  if (!s.ok()) {
    return s;
  }

  char scratch[4096];
  Slice result;
  while (true) {
    s = file->Read(sizeof(scratch), &result, scratch);
    if (!s.ok()) {
      return s;
    }
    if (result.empty()) {
      break;
    }
    out->append(result.data(), result.size());
    if (result.size() < sizeof(scratch)) {
      break;
    }
  }
  return Status::OK();
}

Status WriteFileAtomically(Env* env, const std::string& path,
                           const std::string& contents) {
  const std::string tmp_path = path + kGDCTTmpSuffix;
  EnvOptions env_options;
  std::unique_ptr<WritableFile> file;
  env->DeleteFile(tmp_path).PermitUncheckedError();
  Status s = env->NewWritableFile(tmp_path, &file, env_options);
  if (!s.ok()) {
    return s;
  }
  s = file->Append(Slice(contents));
  if (s.ok()) {
    s = file->Sync();
  }
  Status close_status = file->Close();
  if (s.ok()) {
    s = close_status;
  }
  if (!s.ok()) {
    env->DeleteFile(tmp_path).PermitUncheckedError();
    return s;
  }

  env->DeleteFile(path).PermitUncheckedError();
  s = env->RenameFile(tmp_path, path);
  if (!s.ok()) {
    env->DeleteFile(tmp_path).PermitUncheckedError();
  }
  return s;
}

void EncodeStateSnapshot(const std::vector<GDCTSnapshotEntry>& entries,
                         std::string* out) {
  std::string payload;
  AppendFixed32To(&payload, static_cast<uint32_t>(entries.size()));
  for (const auto& entry : entries) {
    AppendGDCTKeyTo(&payload, entry.key);
    AppendFixed32To(&payload,
                    static_cast<uint32_t>(entry.committed_barriers.size()));
    for (const auto& barrier : entry.committed_barriers) {
      AppendFixed64To(&payload, barrier.scan_min_csn);
      AppendFixed64To(&payload, barrier.publish_csn);
      AppendFixed64To(&payload, barrier.publish_lsn);
    }
  }

  out->clear();
  out->reserve(kMagicSize + payload.size() + sizeof(uint32_t));
  out->append(kGDCTStateMagic, kMagicSize);
  out->append(payload);
  AppendFixed32To(out,
                  crc32c::Mask(crc32c::Value(payload.data(), payload.size())));
}

bool DecodeStateSnapshot(const std::string& encoded,
                         std::vector<GDCTSnapshotEntry>* entries) {
  entries->clear();
  if (encoded.size() < kMagicSize + sizeof(uint32_t)) {
    return false;
  }
  if (std::memcmp(encoded.data(), kGDCTStateMagic, kMagicSize) != 0) {
    return false;
  }

  const size_t payload_size = encoded.size() - kMagicSize - sizeof(uint32_t);
  const char* payload = encoded.data() + kMagicSize;
  const uint32_t expected_checksum =
      DecodeFixed32(encoded.data() + kMagicSize + payload_size);
  const uint32_t actual_checksum =
      crc32c::Mask(crc32c::Value(payload, payload_size));
  if (expected_checksum != actual_checksum) {
    return false;
  }

  const char* p = payload;
  const char* limit = payload + payload_size;
  if (limit - p < 4) {
    return false;
  }
  const uint32_t entry_count = DecodeFixed32(p);
  p += 4;
  entries->reserve(entry_count);
  for (uint32_t index = 0; index < entry_count; ++index) {
    if (limit - p < static_cast<ptrdiff_t>(kStateEntryHeaderSize)) {
      return false;
    }
    GDCTSnapshotEntry entry;
    if (!DecodeGDCTKey(&p, limit, &entry.key)) {
      return false;
    }
    const uint32_t barrier_count = DecodeFixed32(p);
    p += 4;
    if (limit - p < static_cast<ptrdiff_t>(barrier_count) * 24) {
      return false;
    }
    entry.committed_barriers.reserve(barrier_count);
    for (uint32_t barrier_index = 0; barrier_index < barrier_count;
         ++barrier_index) {
      GDCTBarrier barrier;
      barrier.scan_min_csn = DecodeFixed64(p);
      p += 8;
      barrier.publish_csn = DecodeFixed64(p);
      p += 8;
      barrier.publish_lsn = DecodeFixed64(p);
      p += 8;
      entry.committed_barriers.push_back(barrier);
    }
    entries->push_back(std::move(entry));
  }

  return p == limit;
}

void EncodeJournalRecord(const GDCTJournalRecord& record, std::string* out) {
  std::string payload;
  switch (record.record_type) {
    case GDCTRecordType::kMergeCommit:
    case GDCTRecordType::kBarrierErase:
      AppendGDCTKeyTo(&payload, record.key);
      AppendFixed64To(&payload, record.scan_min_csn);
      AppendFixed64To(&payload, record.publish_csn);
      AppendFixed64To(&payload, record.publish_lsn);
      break;
    case GDCTRecordType::kFileRefAdd:
    case GDCTRecordType::kFileRefDel:
      AppendFixed64To(&payload, record.file_id);
      AppendFixed32To(&payload,
                      static_cast<uint32_t>(record.file_ref_keys.size()));
      for (const auto& key : record.file_ref_keys) {
        AppendGDCTKeyTo(&payload, key);
      }
      break;
    case GDCTRecordType::kStateSnapshotMarker:
      break;
  }

  out->clear();
  out->reserve(kJournalV2HeaderSize + payload.size() + kJournalV2ChecksumSize);
  out->push_back(static_cast<char>(record.record_type));
  AppendFixed32To(out, static_cast<uint32_t>(payload.size()));
  out->append(payload);
  AppendFixed32To(out,
                  crc32c::Mask(crc32c::Value(out->data(), out->size())));
}

bool DecodeJournalRecordV2(const Slice& raw, GDCTJournalRecord* record) {
  if (raw.size() < kJournalV2HeaderSize + kJournalV2ChecksumSize) {
    return false;
  }

  const uint32_t payload_size = DecodeFixed32(raw.data() + 1);
  if (raw.size() != kJournalV2HeaderSize + payload_size +
                        kJournalV2ChecksumSize) {
    return false;
  }

  const uint32_t expected_checksum =
      DecodeFixed32(raw.data() + raw.size() - kJournalV2ChecksumSize);
  const uint32_t actual_checksum = crc32c::Mask(
      crc32c::Value(raw.data(), raw.size() - kJournalV2ChecksumSize));
  if (expected_checksum != actual_checksum) {
    return false;
  }

  record->record_type =
      static_cast<GDCTRecordType>(static_cast<uint8_t>(raw.data()[0]));
  record->key = GDCTKey{};
  record->scan_min_csn = 0;
  record->publish_csn = 0;
  record->publish_lsn = 0;
  record->file_id = 0;
  record->file_ref_keys.clear();

  const char* p = raw.data() + kJournalV2HeaderSize;
  const char* limit = p + payload_size;
  switch (record->record_type) {
    case GDCTRecordType::kMergeCommit:
    case GDCTRecordType::kBarrierErase:
      if (payload_size != kBarrierEncodedSize) {
        return false;
      }
      if (!DecodeGDCTKey(&p, limit, &record->key)) {
        return false;
      }
      record->scan_min_csn = DecodeFixed64(p);
      p += 8;
      record->publish_csn = DecodeFixed64(p);
      p += 8;
      record->publish_lsn = DecodeFixed64(p);
      p += 8;
      break;
    case GDCTRecordType::kFileRefAdd:
    case GDCTRecordType::kFileRefDel: {
      if (limit - p < static_cast<ptrdiff_t>(sizeof(uint64_t) + sizeof(uint32_t))) {
        return false;
      }
      record->file_id = DecodeFixed64(p);
      p += 8;
      const uint32_t key_count = DecodeFixed32(p);
      p += 4;
      if (limit - p != static_cast<ptrdiff_t>(key_count) *
                           static_cast<ptrdiff_t>(kGDCTKeyEncodedSize)) {
        return false;
      }
      record->file_ref_keys.reserve(key_count);
      for (uint32_t index = 0; index < key_count; ++index) {
        GDCTKey key;
        if (!DecodeGDCTKey(&p, limit, &key)) {
          return false;
        }
        record->file_ref_keys.push_back(key);
      }
      break;
    }
    case GDCTRecordType::kStateSnapshotMarker:
      if (payload_size != 0) {
        return false;
      }
      break;
  }
  return p == limit;
}

// Thread-local intercept context.
thread_local GDCTInterceptContext tls_gdct_intercept_ctx;

}  // namespace

GDCTInterceptContext& GetGDCTInterceptContext() {
  return tls_gdct_intercept_ctx;
}

// --- Constructor ---

HotspotManager::HotspotManager(const ImmutableOptions& options,
                               const std::string& data_dir,
                               const std::string& delta_cf_name,
                               const InternalKeyComparator* internal_comparator)
    : env_(options.env),
      info_log_(options.info_log),
      data_dir_(data_dir),
      delta_cf_name_(delta_cf_name),
      internal_comparator_(internal_comparator),
      delta_options_(options.delta_options),
      delete_table_(delta_options_.sharding_count == 0
                        ? 1
                        : delta_options_.sharding_count) {
  env_->CreateDirIfMissing(data_dir_);
  DiagLogOpen((data_dir_ + "/delta_diag.log").c_str());
  LifecycleLogOpen((data_dir_ + "/hotsst_lifecycle.log").c_str());
}

HotspotManager::~HotspotManager() = default;

void HotspotManager::SetGaussdbTxnDB(GaussdbTxnDB* db) {
  gaussdb_txn_db_ = db;
  ReplayManifestState().PermitUncheckedError();
  RecoverLiveFileRefs();
}

void HotspotManager::SetScheduleDeltaWorkCallback(
    std::function<void()> callback) {
  schedule_delta_work_callback_ = std::move(callback);
}

bool HotspotManager::HasPendingGDCTFlush() const {
  if (!live_file_refs_ready_.load(std::memory_order_acquire)) {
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
  read_visibility_checks_.fetch_add(1, std::memory_order_relaxed);
  GDCTKey gdct_key;
  if (!ExtractGDCTKey(key, &gdct_key)) return false;
  // for delta HUST: fast path - only check publish_csn before CSNLog lookup
  if (!delete_table_.MayHideForReader(gdct_key, reader_snap_csn))
    return false;
  read_slow_path_checks_.fetch_add(1, std::memory_order_relaxed);
  // Slow path: need row_csn from CSNLog
  uint64_t row_csn = LookupRowCsn(put_seq);
  if (row_csn == 0) return false;
  return delete_table_.ShouldHideForRead(gdct_key, row_csn, reader_snap_csn);
}

bool HotspotManager::ShouldDropDuringCompaction(const Slice& key,
                                                SequenceNumber put_seq) const {
  compaction_visibility_checks_.fetch_add(1, std::memory_order_relaxed);
  GDCTKey gdct_key;
  if (!ExtractGDCTKey(key, &gdct_key)) return false;
  if (!delete_table_.MayDropForCompaction(
          gdct_key, gaussdb_txn_db_ == nullptr
                        ? 0
                        : gaussdb_txn_db_->GetOldestSequenceNumber()))
    return false;
  compaction_slow_path_checks_.fetch_add(1, std::memory_order_relaxed);
  // Slow path: need row_csn from CSNLog
  uint64_t row_csn = LookupRowCsn(put_seq);
  if (row_csn == 0) return false;
  const SequenceNumber oldest_sequence_number =
      gaussdb_txn_db_ == nullptr ? 0 : gaussdb_txn_db_->GetOldestSequenceNumber();
  return delete_table_.ShouldDropDuringCompaction(gdct_key, row_csn,
                                                  oldest_sequence_number);
}

// --- SST tracking ---

void HotspotManager::ApplyNewSSTToGDCT(uint64_t file_id,
                                        const std::string& cuid_blob) {
  const auto keys = DeserializeGDCTCUIDs(cuid_blob);
  if (keys.empty()) {
    return;
  }

  GDCTFileRef file_ref;
  file_ref.file_id = file_id;
  for (const auto& k : keys) {
    delete_table_.ApplyFlushChange(k, file_ref);
  }
}

void HotspotManager::RemoveSSTFromGDCT(uint64_t file_id,
                                        const std::string& cuid_blob) {
  const auto keys = DeserializeGDCTCUIDs(cuid_blob);
  if (keys.empty()) {
    return;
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

bool HotspotManager::TrackPhysicalUnit(const Slice& key, uint64_t phys_id) {
  GDCTKey gdct_key;
  if (!ExtractGDCTKey(key, &gdct_key)) return false;
  return delete_table_.TrackPhysicalUnit(gdct_key, phys_id);
}

// --- Two-phase GDCT intercept ---

Status HotspotManager::InterceptDelete(const Slice& key) {
  const GDCTInterceptContext& ctx = tls_gdct_intercept_ctx;
  if (!ctx.valid) {
    return Status::NotSupported("GDCT intercept context not set");
  }

  GDCTKey gdct_key;
  if (!ExtractGDCTKey(key, &gdct_key)) {
    return Status::NotSupported("not a delta key");
  }

  // Record pending merge for this xid + cuid.
  std::lock_guard<std::mutex> lock(pending_merges_mutex_);
  auto& records = pending_merges_[ctx.xid];

  // Check if we already have a record for this cuid; if so, update max.
  bool found = false;
  for (auto& rec : records) {
    if (rec.gdct_key == gdct_key) {
      rec.scan_min_csn = ctx.scan_min_csn;
      found = true;
      break;
    }
  }
  if (!found) {
    PendingMergeRecord rec;
    rec.gdct_key = gdct_key;
    rec.scan_min_csn = ctx.scan_min_csn;
    records.push_back(rec);
  }

  tls_gdct_intercept_ctx.intercepted_delete = true;

  return Status::OK();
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

Status HotspotManager::OnCUCommit(Xid xid, uint64_t publish_csn) {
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
  auto* delta_cfd = db_impl->GetVersionSet()->GetColumnFamilySet()->GetColumnFamily(
      delta_cf_name_);
  if (delta_cfd == nullptr || delta_cfd->IsDropped()) {
    return Status::NotFound("delta column family not found for GDCT");
  }

  VersionEdit edit;
  // for delta HUST
  // Stage committed barriers as MANIFEST metadata first. In-memory publish
  // happens only after LogAndApply succeeds.
  for (const auto& rec : pending) {
    edit.AddGDCTBarrier(rec.gdct_key.cuid, rec.scan_min_csn, publish_csn,
                        rec.publish_lsn);
  }

  Status s = db_impl->ApplyGDCTManifestEdit(delta_cfd, &edit);
  if (!s.ok()) {
    ROCKS_LOG_ERROR(info_log_,
                    "[GDCT] OnCUCommit: manifest persist failed for xid=%" PRIu64
                    ": %s",
                    xid, s.ToString().c_str());
    return s;
  }

  bool published_any = false;
  for (const auto& rec : pending) {
    delete_table_.PublishCommittedRecord(rec.gdct_key, rec.scan_min_csn,
                                         publish_csn, rec.publish_lsn);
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
  return db_impl->GetVersionSet()->GetColumnFamilySet()->GetColumnFamily(
      delta_cf_name_);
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

  std::vector<uint64_t> cuids;
  cuids.reserve(keys.size());
  for (const auto& key : keys) {
    cuids.push_back(key.cuid);
  }

  VersionEdit edit;
  edit.AddGDCTFileRefDelta(file_id, op, std::move(cuids));
  return db_impl->ApplyGDCTManifestEdit(delta_cfd, &edit);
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
  return db_impl->ApplyGDCTManifestEdit(delta_cfd, &edit);
}

Status HotspotManager::ReplayManifestState() {
  if (gaussdb_txn_db_ == nullptr) {
    return Status::InvalidArgument("GaussdbTxnDB not attached");
  }
  auto* db_impl = static_cast_with_check<DBImpl>(gaussdb_txn_db_->GetRootDB());
  auto* delta_cfd = GetDeltaColumnFamilyData(db_impl);
  if (db_impl == nullptr || delta_cfd == nullptr || delta_cfd->IsDropped()) {
    return Status::OK();
  }

  const uint64_t manifest_number = db_impl->GetVersionSet()->manifest_file_number();
  if (manifest_number == 0) {
    return Status::OK();
  }

  const std::string manifest_path =
      DescriptorFileName(db_impl->GetName(), manifest_number);
  std::unique_ptr<FSSequentialFile> file;
  IOStatus io_s =
      db_impl->immutable_db_options().fs->NewSequentialFile(
          manifest_path, FileOptions(), &file, nullptr);
  if (!io_s.ok()) {
    return io_s;
  }

  delete_table_.Clear();
  auto file_reader = std::make_unique<SequentialFileReader>(
      std::move(file), manifest_path, /*io_tracer=*/nullptr);
  VersionSet::LogReporter reporter;
  Status log_read_status;
  reporter.status = &log_read_status;
  log::Reader reader(nullptr, std::move(file_reader), &reporter,
                     true /* checksum */, 0 /* log_number */);

  Slice record;
  std::string scratch;
  while (reader.ReadRecord(&record, &scratch) && log_read_status.ok()) {
    VersionEdit edit;
    Status s = edit.DecodeFrom(record);
    if (!s.ok()) {
      return s;
    }
    if (edit.GetColumnFamily() != delta_cfd->GetID()) {
      continue;
    }
    for (const auto& barrier : edit.GetGDCTBarrierAdds()) {
      GDCTKey key;
      key.cuid = barrier.cuid;
      delete_table_.PublishCommittedRecord(key, barrier.scan_min_csn,
                                           barrier.publish_csn,
                                           barrier.publish_lsn);
    }
    for (const auto& barrier : edit.GetGDCTBarrierErases()) {
      GDCTKey key;
      key.cuid = barrier.cuid;
      delete_table_.EraseCommittedBarrier(key, barrier.scan_min_csn,
                                          barrier.publish_csn,
                                          barrier.publish_lsn);
    }
  }
  return log_read_status;
}

// --- Persistence (state + journal) ---

Status HotspotManager::InitPersistence() {
  std::string dir = SharedDataDir();
  env_->CreateDirIfMissing(dir);

  return ReopenJournalWriter(journal_sequence_, true);
}

void HotspotManager::StartSnapshotWorker() {
  snapshot_worker_ = std::thread(&HotspotManager::SnapshotWorkerMain, this);
}

void HotspotManager::StopSnapshotWorker() {
  {
    std::lock_guard<std::mutex> lock(snapshot_mutex_);
    snapshot_worker_shutdown_ = true;
    snapshot_requested_ = true;
  }
  snapshot_cv_.notify_all();
  if (snapshot_worker_.joinable()) {
    snapshot_worker_.join();
  }

  // Best effort final rotation on shutdown if enough journal pressure built up
  // while the async worker was rate-limiting.
  RotateStateSnapshot().PermitUncheckedError();
}

void HotspotManager::ScheduleStateSnapshot() {
  snapshot_schedule_calls_.fetch_add(1, std::memory_order_relaxed);
  {
    std::lock_guard<std::mutex> lock(snapshot_mutex_);
    snapshot_requested_ = true;
  }
  snapshot_cv_.notify_one();
}

void HotspotManager::MaybeScheduleStateSnapshot() {
  {
    std::lock_guard<std::mutex> lock(journal_mutex_);
    if (!ShouldRotateStateSnapshot()) {
      return;
    }
  }
  ScheduleStateSnapshot();
}

void HotspotManager::SnapshotWorkerMain() {
  std::unique_lock<std::mutex> lock(snapshot_mutex_);
  while (!snapshot_worker_shutdown_) {
    snapshot_cv_.wait(lock, [this] {
      return snapshot_worker_shutdown_ || snapshot_requested_;
    });
    if (snapshot_worker_shutdown_) {
      break;
    }

    const uint64_t now_micros = env_->NowMicros();
    const uint64_t last_micros = last_snapshot_micros_.load(std::memory_order_acquire);
    if (last_micros != 0 &&
        now_micros < last_micros + kGDCTMinSnapshotIntervalMicros) {
      const uint64_t sleep_micros =
          last_micros + kGDCTMinSnapshotIntervalMicros - now_micros;
      snapshot_cv_.wait_for(lock, std::chrono::microseconds(sleep_micros),
                            [this] { return snapshot_worker_shutdown_; });
      continue;
    }

    snapshot_requested_ = false;
    lock.unlock();
    Status s = RotateStateSnapshot();
    if (!s.ok()) {
      ROCKS_LOG_WARN(info_log_,
                     "[GDCT] Async state snapshot rotation failed: %s",
                     s.ToString().c_str());
    }
    last_snapshot_micros_.store(env_->NowMicros(), std::memory_order_release);
    lock.lock();
  }
}

Status HotspotManager::AppendJournalRecord(const GDCTJournalRecord& record) {
  std::string encoded;
  EncodeJournalRecord(record, &encoded);
  Status s = journal_writer_->Append(Slice(encoded));
  if (s.ok()) {
    ++journal_record_count_;
    journal_bytes_ += encoded.size();
  }
  return s;
}

Status HotspotManager::AppendJournalRecords(
    const std::vector<GDCTJournalRecord>& records) {
  if (records.empty()) {
    return Status::OK();
  }

  journal_append_batches_.fetch_add(1, std::memory_order_relaxed);
  journal_appended_records_.fetch_add(records.size(), std::memory_order_relaxed);

  std::lock_guard<std::mutex> lock(journal_mutex_);
  if (!journal_writer_) {
    Status s = InitPersistence();
    if (!s.ok()) {
      return s;
    }
  }

  for (const auto& record : records) {
    Status s = AppendJournalRecord(record);
    if (!s.ok()) {
      return s;
    }
  }
  return SyncJournal();
}

Status HotspotManager::SyncJournal() {
  if (!journal_writer_) return Status::IOError("journal not open");
  journal_sync_calls_.fetch_add(1, std::memory_order_relaxed);
  return journal_writer_->Sync();
}

void HotspotManager::RecoverGDCT() {
  delete_table_.Clear();
  journal_sequence_ = 0;
  journal_record_count_ = 0;
  journal_bytes_ = 0;
  live_file_refs_ready_.store(false, std::memory_order_release);

  const std::string dir = SharedDataDir();
  std::string current_contents;
  Status s = ReadEntireFile(env_, CurrentPath(dir), &current_contents);
  if (s.ok()) {
    char* end = nullptr;
    const uint64_t sequence = std::strtoull(current_contents.c_str(), &end, 10);
    if (end != current_contents.c_str()) {
      RecoverFromCurrentStateAndJournal(sequence);
      journal_sequence_ = sequence;
    }
  } else {
    size_t recovered = 0;
    RecoverJournalFile(JournalPath(dir, 0), &recovered);
    if (recovered > 0) {
      ROCKS_LOG_INFO(info_log_,
                     "[GDCT] Recovered %zu records from legacy journal.",
                     recovered);
    }
  }

  if (gaussdb_txn_db_ != nullptr) {
    RecoverLiveFileRefs();
  }
}

void HotspotManager::RecoverFromCurrentStateAndJournal(uint64_t sequence) {
  const std::string dir = SharedDataDir();
  const std::string state_path = StatePath(dir, sequence);
  std::string state_contents;
  Status s = ReadEntireFile(env_, state_path, &state_contents);
  if (s.ok()) {
    std::vector<GDCTSnapshotEntry> entries;
    if (DecodeStateSnapshot(state_contents, &entries)) {
      delete_table_.Clear();
      for (const auto& entry : entries) {
        for (const auto& barrier : entry.committed_barriers) {
          delete_table_.PublishCommittedRecord(entry.key, barrier.scan_min_csn,
                                               barrier.publish_csn,
                                               barrier.publish_lsn);
        }
      }
    } else {
      ROCKS_LOG_WARN(info_log_,
                     "[GDCT] Failed to decode state snapshot: %s",
                     state_path.c_str());
      delete_table_.Clear();
    }
  }

  size_t recovered = 0;
  RecoverJournalFile(JournalPath(dir, sequence), &recovered);
  ROCKS_LOG_INFO(info_log_,
                 "[GDCT] Recovered %zu journal records from sequence=%" PRIu64,
                 recovered, sequence);
}

void HotspotManager::RecoverJournalFile(const std::string& journal_path,
                                        size_t* recovered) {
  if (recovered != nullptr) {
    *recovered = 0;
  }

  std::string contents;
  Status s = ReadEntireFile(env_, journal_path, &contents);
  if (!s.ok()) {
    return;
  }
  if (contents.size() < kMagicSize ||
      std::memcmp(contents.data(), kGDCTJournalMagic, kMagicSize) != 0) {
    ROCKS_LOG_WARN(info_log_,
                   "[GDCT] Journal magic mismatch, skipping recovery: %s",
                   journal_path.c_str());
    return;
  }

  size_t offset = kMagicSize;
  while (offset + kJournalV2HeaderSize + kJournalV2ChecksumSize <=
         contents.size()) {
    const uint32_t payload_size = DecodeFixed32(contents.data() + offset + 1);
    const size_t record_size =
        kJournalV2HeaderSize + payload_size + kJournalV2ChecksumSize;
    if (offset + record_size > contents.size()) {
      break;
    }

      GDCTJournalRecord record;
    if (!DecodeJournalRecordV2(
            Slice(contents.data() + offset, record_size), &record)) {
      break;
    }
    delete_table_.ApplyRecoveredRecord(record);
    offset += record_size;
    if (recovered != nullptr) {
      ++(*recovered);
    }
  }
}

void HotspotManager::RecoverLiveFileRefs() {
  live_file_refs_ready_.store(false, std::memory_order_release);
  if (gaussdb_txn_db_ == nullptr) {
    return;
  }

  ColumnFamilyHandle* delta_cf =
      gaussdb_txn_db_->FindColumnFamilyHandleByName(delta_cf_name_);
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
  Status s = gaussdb_txn_db_->GetPropertiesOfAllTables(delta_cf, &props);
  if (!s.ok()) {
    ROCKS_LOG_WARN(info_log_,
                   "[GDCT] Failed to scan live table properties for file_ref recovery: %s",
                   s.ToString().c_str());
    return;
  }

  ColumnFamilyMetaData cf_meta;
  gaussdb_txn_db_->GetColumnFamilyMetaData(delta_cf, &cf_meta);
  std::unordered_map<std::string, uint64_t> live_file_numbers;
  for (const auto& level : cf_meta.levels) {
    for (const auto& file : level.files) {
      live_file_numbers[file.name] = file.file_number;
      live_file_numbers[NormalizeFileName(file.name)] = file.file_number;
    }
  }

  for (const auto& kv : props) {
    auto prop_it = kv.second->user_collected_properties.find(
        kGDCTCUIDsPropertyKey);
    if (prop_it == kv.second->user_collected_properties.end()) {
      continue;
    }

    auto file_it = live_file_numbers.find(kv.first);
    if (file_it == live_file_numbers.end()) {
      file_it = live_file_numbers.find(NormalizeFileName(kv.first));
    }
    if (file_it == live_file_numbers.end()) {
      continue;
    }

    GDCTFileRef file_ref;
    file_ref.file_id = file_it->second;
    for (const auto& key : DeserializeGDCTCUIDs(prop_it->second)) {
      delete_table_.ApplyFlushChange(key, file_ref);
    }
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
      ColumnFamilyHandle* delta_cf_handle =
          gaussdb_txn_db_->FindColumnFamilyHandleByName(delta_cf_name_);
      if (delta_cf_handle != nullptr) {
        auto* db_impl = static_cast_with_check<DBImpl>(
            gaussdb_txn_db_->GetRootDB());
        auto* cfd =
            static_cast_with_check<ColumnFamilyHandleImpl>(delta_cf_handle)
                ->cfd();
        SuperVersion* sv = db_impl->GetAndRefSuperVersion(cfd);
        if (sv != nullptr) {
          min_unflushed_seq =
              db_impl->GetEarliestMemTableSequenceNumber(
                  sv, /*include_history=*/false);
          db_impl->CleanupSuperVersion(sv);
        }
      }
    }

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

    const uint64_t latest_epoch =
        prune_requested_epoch_.load(std::memory_order_acquire);
    if (latest_epoch == requested_epoch) {
      prune_completed_epoch_.store(requested_epoch, std::memory_order_release);
      return;
    }
  }
}

Status HotspotManager::WriteStateSnapshot(uint64_t sequence) {
  std::string encoded;
  EncodeStateSnapshot(delete_table_.GetAllEntries(), &encoded);
  return WriteFileAtomically(env_, StatePath(SharedDataDir(), sequence),
                             encoded);
}

Status HotspotManager::WriteCurrentSequence(uint64_t sequence) {
  return WriteFileAtomically(env_, CurrentPath(SharedDataDir()),
                             std::to_string(sequence));
}

Status HotspotManager::ReopenJournalWriter(uint64_t sequence,
                                           bool write_magic) {
  const std::string path = JournalPath(SharedDataDir(), sequence);
  EnvOptions env_options;
  journal_writer_.reset();
  Status s = env_->ReopenWritableFile(path, &journal_writer_, env_options);
  if (s.IsNotSupported()) {
    s = env_->NewWritableFile(path, &journal_writer_, env_options);
  }
  if (!s.ok()) {
    ROCKS_LOG_ERROR(info_log_,
                    "[GDCT] Failed to open journal: %s", s.ToString().c_str());
    return s;
  }

  uint64_t file_size = 0;
  s = env_->GetFileSize(path, &file_size);
  if (!s.ok()) {
    return s;
  }
  journal_sequence_ = sequence;
  journal_record_count_ = 0;
  journal_bytes_ = file_size;
  if (write_magic && file_size == 0) {
    s = journal_writer_->Append(Slice(kGDCTJournalMagic, kMagicSize));
    if (s.ok()) {
      s = journal_writer_->Sync();
    }
    if (!s.ok()) {
      return s;
    }
    journal_bytes_ = kMagicSize;
  }
  return Status::OK();
}

bool HotspotManager::ShouldRotateStateSnapshot() const {
  return journal_record_count_ >= kGDCTStateRotateRecordThreshold ||
         journal_bytes_ >= kGDCTStateRotateByteThreshold;
}

Status HotspotManager::RotateStateSnapshot() {
  std::lock_guard<std::mutex> lock(journal_mutex_);
  if (!ShouldRotateStateSnapshot()) {
    return Status::OK();
  }

  snapshot_rotate_calls_.fetch_add(1, std::memory_order_relaxed);

  const uint64_t next_sequence = journal_sequence_ + 1;
  Status s = WriteStateSnapshot(next_sequence);
  if (!s.ok()) {
    return s;
  }
  s = WriteCurrentSequence(next_sequence);
  if (!s.ok()) {
    return s;
  }

  const uint64_t old_sequence = journal_sequence_;
  if (journal_writer_ != nullptr) {
    s = journal_writer_->Close();
    if (!s.ok()) {
      return s;
    }
  }

  s = ReopenJournalWriter(next_sequence, true);
  if (!s.ok()) {
    return s;
  }

  GDCTJournalRecord marker;
  marker.record_type = GDCTRecordType::kStateSnapshotMarker;
  s = AppendJournalRecord(marker);
  if (s.ok()) {
    s = SyncJournal();
  }
  if (!s.ok()) {
    return s;
  }

    env_->DeleteFile(StatePath(SharedDataDir(), old_sequence))
      .PermitUncheckedError();
    env_->DeleteFile(JournalPath(SharedDataDir(), old_sequence))
      .PermitUncheckedError();
  return Status::OK();
}

std::string HotspotManager::SharedDataDir() const {
  return data_dir_ + "/hot_shared_";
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
