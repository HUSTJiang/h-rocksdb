#include "delta/global_delete_count_table.h"

#include <algorithm>
#include <mutex>

namespace {

using ROCKSDB_NAMESPACE::GDCTDeleteRecord;
using ROCKSDB_NAMESPACE::GDCTEntry;
using ROCKSDB_NAMESPACE::GDCTFileRef;
using ROCKSDB_NAMESPACE::GDCTKey;
using ROCKSDB_NAMESPACE::GDCTRecord;
using ROCKSDB_NAMESPACE::GDCTRecordType;
using ROCKSDB_NAMESPACE::SequenceNumber;

template <typename VectorType>
auto FindFileRef(VectorType& refs, uint64_t file_id) {
  return std::lower_bound(
      refs.begin(), refs.end(), file_id,
      [](const GDCTFileRef& ref, uint64_t id) { return ref.file_id < id; });
}

void RecomputeRefCount(GDCTEntry* entry) {
  entry->ref_count = static_cast<int32_t>(entry->file_refs.size());
}

void UpsertFileRef(GDCTEntry* entry, const GDCTFileRef& file_ref) {
  auto it = FindFileRef(entry->file_refs, file_ref.file_id);
  if (it == entry->file_refs.end() || it->file_id != file_ref.file_id) {
    entry->file_refs.insert(it, file_ref);
  }
  RecomputeRefCount(entry);
}

void RemoveFileRef(GDCTEntry* entry, uint64_t file_id) {
  auto it = FindFileRef(entry->file_refs, file_id);
  if (it != entry->file_refs.end() && it->file_id == file_id) {
    entry->file_refs.erase(it);
    RecomputeRefCount(entry);
  }
}

}  // namespace

namespace ROCKSDB_NAMESPACE {

GlobalDeleteCountTable::GlobalDeleteCountTable(size_t num_shards)
    : shards_(num_shards == 0 ? 1 : num_shards) {}

bool GlobalDeleteCountTable::TrackPhysicalUnit(const GDCTKey& key,
                                               uint64_t phys_id) {
  GDCTFileRef file_ref;
  file_ref.file_id = phys_id;
  return TrackPhysicalUnit(key, file_ref);
}

bool GlobalDeleteCountTable::TrackPhysicalUnit(const GDCTKey& key,
                                               const GDCTFileRef& file_ref) {
  auto& shard = GetShard(key);
  std::unique_lock<std::shared_mutex> lock(shard.mutex);
  auto& entry = shard.table[key];

  auto it = FindFileRef(entry.file_refs, file_ref.file_id);
  if (it == entry.file_refs.end() || it->file_id != file_ref.file_id) {
    entry.file_refs.insert(it, file_ref);
    RecomputeRefCount(&entry);
    return true;
  }
  return false;
}

void GlobalDeleteCountTable::ResetTracking(const GDCTKey& key) {
  auto& shard = GetShard(key);
  std::unique_lock<std::shared_mutex> lock(shard.mutex);
  auto it = shard.table.find(key);
  if (it != shard.table.end()) {
    it->second.ref_count = 0;
    it->second.file_refs.clear();
  }
}

void GlobalDeleteCountTable::UntrackFiles(
    const GDCTKey& key, const std::vector<uint64_t>& file_ids) {
  auto& shard = GetShard(key);
  std::unique_lock<std::shared_mutex> lock(shard.mutex);
  auto it = shard.table.find(key);
  if (it == shard.table.end()) return;

  auto& entry = it->second;
  for (uint64_t fid : file_ids) {
    RemoveFileRef(&entry, fid);
  }
  if (entry.Empty()) {
    shard.table.erase(it);
  }
}

void GlobalDeleteCountTable::ApplyCompactionChange(
    const GDCTKey& key, int32_t input_count, int32_t output_count,
    const std::vector<uint64_t>& input_files, uint64_t output_file) {
  std::vector<GDCTFileRef> output_files;
  if (output_file != 0) {
    GDCTFileRef file_ref;
    file_ref.file_id = output_file;
    output_files.push_back(file_ref);
  }
  ApplyCompactionChange(key, input_files, output_files);
  (void)input_count;
  (void)output_count;
}

void GlobalDeleteCountTable::ApplyCompactionChange(
    const GDCTKey& key, const std::vector<uint64_t>& input_files,
    const std::vector<GDCTFileRef>& output_files) {
  auto& shard = GetShard(key);
  std::unique_lock<std::shared_mutex> lock(shard.mutex);
  auto it = shard.table.find(key);

  if (it == shard.table.end()) {
    if (!output_files.empty()) {
      auto& new_entry = shard.table[key];
      for (const auto& output : output_files) {
        UpsertFileRef(&new_entry, output);
      }
    }
    return;
  }

  auto& entry = it->second;
  for (uint64_t fid : input_files) {
    RemoveFileRef(&entry, fid);
  }
  for (const auto& output : output_files) {
    UpsertFileRef(&entry, output);
  }
  // GC: if the entry has no more file references and no active delete
  // records, it is fully reclaimed.
  if (entry.Empty()) {
    shard.table.erase(it);
  }
}

void GlobalDeleteCountTable::ApplyFlushChange(const GDCTKey& key,
                                              uint64_t output_file) {
  GDCTFileRef file_ref;
  file_ref.file_id = output_file;
  ApplyFlushChange(key, file_ref);
}

void GlobalDeleteCountTable::ApplyFlushChange(const GDCTKey& key,
                                              const GDCTFileRef& output_file) {
  auto& shard = GetShard(key);
  std::unique_lock<std::shared_mutex> lock(shard.mutex);
  // Use operator[] to create the entry if it does not exist yet.
  // This is the primary mechanism by which flush populates GDCT with
  // cuid → SST file mappings for cuids that have no delete record yet.
  auto& entry = shard.table[key];
  UpsertFileRef(&entry, output_file);
}

bool GlobalDeleteCountTable::PublishCommittedRecord(
    const GDCTKey& key, SequenceNumber scan_seq_barrier, uint64_t commit_csn) {
  auto& shard = GetShard(key);
  std::unique_lock<std::shared_mutex> lock(shard.mutex);
  auto& entry = shard.table[key];

  // Insert maintaining ascending order by commit_csn.
  auto it = std::lower_bound(
      entry.active_records.begin(), entry.active_records.end(), commit_csn,
      [](const GDCTRecord& rec, uint64_t csn) { return rec.commit_csn < csn; });

  if (it == entry.active_records.end() || it->commit_csn != commit_csn) {
    entry.active_records.insert(it, GDCTRecord{scan_seq_barrier, commit_csn});
  } else {
    // If multiple merges somehow get the same commit_csn, keep the max barrier.
    if (scan_seq_barrier > it->scan_seq_barrier) {
      it->scan_seq_barrier = scan_seq_barrier;
    }
  }
  return true;
}

void GlobalDeleteCountTable::PruneObsoleteRecords(
    uint64_t oldest_active_reader_snap_csn) {
  for (auto& shard : shards_) {
    std::unique_lock<std::shared_mutex> lock(shard.mutex);
    for (auto it = shard.table.begin(); it != shard.table.end();) {
      auto& entry = it->second;

      // Prune those whose commit_csn <= oldest_active_reader_snap_csn:
      // every current and future reader has CSN > commit_csn, so the record
      // has already hidden everything it will ever need to hide.
      auto erase_end = entry.active_records.begin();
      while (erase_end != entry.active_records.end() &&
             erase_end->commit_csn <= oldest_active_reader_snap_csn) {
        if (erase_end->scan_seq_barrier >
            entry.max_pruned_scan_seq_barrier) {
          entry.max_pruned_scan_seq_barrier = erase_end->scan_seq_barrier;
        }
        ++erase_end;
      }

      if (erase_end != entry.active_records.begin()) {
        entry.active_records.erase(entry.active_records.begin(), erase_end);
      }

      if (entry.Empty()) {
        it = shard.table.erase(it);
      } else {
        ++it;
      }
    }
  }
}

bool GlobalDeleteCountTable::ShouldHideForRead(const GDCTKey& key,
                                               SequenceNumber put_seq,
                                               uint64_t reader_snap_csn) const {
  const auto& shard = GetShard(key);
  std::shared_lock<std::shared_mutex> lock(shard.mutex);
  auto it = shard.table.find(key);
  if (it == shard.table.end()) {
    return false;
  }

  const auto& entry = it->second;

  // Fast-path: pruned watermarks cover this Put entirely.
  if (put_seq <= entry.max_pruned_scan_seq_barrier) {
    return true;
  }

  for (const auto& rec : entry.active_records) {
    // Records are sorted by commit_csn ascending. Once commit_csn exceeds
    // the reader's snapshot CSN the delete hasn't been "seen" yet — stop.
    if (rec.commit_csn > reader_snap_csn) {
      break;
    }
    if (put_seq <= rec.scan_seq_barrier) {
      return true;
    }
  }
  return false;
}

bool GlobalDeleteCountTable::ShouldDropDuringCompaction(
    const GDCTKey& key, SequenceNumber put_seq,
    uint64_t oldest_active_reader_snap_csn) const {
  const auto& shard = GetShard(key);
  std::shared_lock<std::shared_mutex> lock(shard.mutex);
  auto it = shard.table.find(key);
  if (it == shard.table.end()) {
    return false;
  }

  const auto& entry = it->second;

  if (put_seq <= entry.max_pruned_scan_seq_barrier) {
    return true;
  }

  for (const auto& rec : entry.active_records) {
    if (rec.commit_csn > oldest_active_reader_snap_csn) {
      break;
    }
    if (put_seq <= rec.scan_seq_barrier) {
      return true;
    }
  }
  return false;
}

std::vector<GDCTDeleteRecord> GlobalDeleteCountTable::GetAllDeleteRecords()
    const {
  std::vector<GDCTDeleteRecord> result;
  for (const auto& shard : shards_) {
    std::shared_lock<std::shared_mutex> lock(shard.mutex);
    for (const auto& kv : shard.table) {
      const auto& key = kv.first;
      const auto& entry = kv.second;
      // Persist pruned watermarks as a synthetic kPrunedCutoff record so that
      // after a WAL compaction the fast-path still works on recovery.
      if (entry.max_pruned_scan_seq_barrier > 0) {
        GDCTDeleteRecord r;
        r.record_type = GDCTRecordType::kPrunedCutoff;
        r.key = key;
        r.scan_seq_barrier = entry.max_pruned_scan_seq_barrier;
        result.push_back(r);
      }
      for (const auto& rec : entry.active_records) {
        GDCTDeleteRecord r;
        r.record_type = GDCTRecordType::kMergeCommit;
        r.key = key;
        r.scan_seq_barrier = rec.scan_seq_barrier;
        r.commit_csn = rec.commit_csn;
        result.push_back(r);
      }
    }
  }
  std::sort(result.begin(), result.end(),
            [](const GDCTDeleteRecord& lhs, const GDCTDeleteRecord& rhs) {
              if (lhs.key < rhs.key) return true;
              if (rhs.key < lhs.key) return false;
              if (lhs.record_type != rhs.record_type) {
                return static_cast<uint8_t>(lhs.record_type) <
                       static_cast<uint8_t>(rhs.record_type);
              }
              return lhs.commit_csn < rhs.commit_csn;
            });
  return result;
}

int GlobalDeleteCountTable::GetRefCount(const GDCTKey& key) const {
  const auto& shard = GetShard(key);
  std::shared_lock<std::shared_mutex> lock(shard.mutex);
  auto it = shard.table.find(key);
  if (it != shard.table.end()) {
    return it->second.GetRefCount();
  }
  return 0;
}

bool GlobalDeleteCountTable::IsTracked(const GDCTKey& key) const {
  const auto& shard = GetShard(key);
  std::shared_lock<std::shared_mutex> lock(shard.mutex);
  return shard.table.find(key) != shard.table.end();
}

}  // namespace ROCKSDB_NAMESPACE
