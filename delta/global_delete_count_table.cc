#include "delta/global_delete_count_table.h"

#include <algorithm>
#include <mutex>

namespace {

using ROCKSDB_NAMESPACE::GDCTEntry;
using ROCKSDB_NAMESPACE::GDCTFileRef;
using ROCKSDB_NAMESPACE::GDCTKey;
using ROCKSDB_NAMESPACE::GDCTJournalRecord;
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
  } else {
    it->min_seq = std::min(it->min_seq, file_ref.min_seq);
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

// --- File tracking ---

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
    if (it->second.Empty()) {
      shard.table.erase(it);
    }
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

bool GlobalDeleteCountTable::IsTracked(const GDCTKey& key) const {
  const auto& shard = GetShard(key);
  std::shared_lock<std::shared_mutex> lock(shard.mutex);
  return shard.table.find(key) != shard.table.end();
}

// --- Barrier lifecycle ---

bool GlobalDeleteCountTable::PublishCommittedRecord(
    const GDCTKey& key, uint64_t scan_min_csn, uint64_t publish_csn,
    SequenceNumber publish_lsn) {
  auto& shard = GetShard(key);
  std::unique_lock<std::shared_mutex> lock(shard.mutex);
  auto& entry = shard.table[key];

  auto existing = std::find_if(
      entry.committed_barriers.begin(), entry.committed_barriers.end(),
      [scan_min_csn, publish_csn, publish_lsn](const GDCTBarrier& barrier) {
        return barrier.scan_min_csn == scan_min_csn &&
               barrier.publish_csn == publish_csn &&
               barrier.publish_lsn == publish_lsn;
      });
  if (existing != entry.committed_barriers.end()) {
    return false;
  }

  GDCTBarrier barrier;
  barrier.scan_min_csn = scan_min_csn;
  barrier.publish_csn = publish_csn;
  barrier.publish_lsn = publish_lsn;
  auto insert_pos = std::upper_bound(
      entry.committed_barriers.begin(), entry.committed_barriers.end(),
      publish_csn,
      [](uint64_t csn, const GDCTBarrier& b) { return csn < b.publish_csn; });
  entry.committed_barriers.insert(insert_pos, barrier);
  return true;
}

std::vector<GDCTJournalRecord> GlobalDeleteCountTable::PruneObsoleteRecords(
    SequenceNumber min_unflushed_seq) {
  std::vector<GDCTJournalRecord> erased;
  for (auto& shard : shards_) {
    std::unique_lock<std::shared_mutex> lock(shard.mutex);
    for (auto it = shard.table.begin(); it != shard.table.end();) {
      auto& entry = it->second;
      auto keep_begin = std::remove_if(
          entry.committed_barriers.begin(), entry.committed_barriers.end(),
          [&entry, min_unflushed_seq](const GDCTBarrier& barrier) {
            if (min_unflushed_seq <= barrier.publish_lsn) {
              return false;
            }
            for (const auto& file_ref : entry.file_refs) {
              if (file_ref.min_seq <= barrier.publish_lsn) {
                return false;
              }
            }
            return true;
          });
      for (auto barrier_it = keep_begin;
           barrier_it != entry.committed_barriers.end(); ++barrier_it) {
          GDCTJournalRecord record;
          record.record_type = GDCTRecordType::kBarrierErase;
          record.key = it->first;
          record.scan_min_csn = barrier_it->scan_min_csn;
          record.publish_csn = barrier_it->publish_csn;
          record.publish_lsn = barrier_it->publish_lsn;
          erased.push_back(record);
      }
      entry.committed_barriers.erase(keep_begin, entry.committed_barriers.end());
      if (entry.Empty()) {
        it = shard.table.erase(it);
      } else {
        ++it;
      }
    }
  }
  return erased;
}

std::vector<GDCTJournalRecord> GlobalDeleteCountTable::GetObsoleteBarrierRecords(
    SequenceNumber min_unflushed_seq) const {
  std::vector<GDCTJournalRecord> erased;
  for (const auto& shard : shards_) {
    std::shared_lock<std::shared_mutex> lock(shard.mutex);
    for (const auto& kv : shard.table) {
      const auto& entry = kv.second;
      for (const auto& barrier : entry.committed_barriers) {
        if (min_unflushed_seq <= barrier.publish_lsn) {
          continue;
        }
        bool blocked = false;
        for (const auto& file_ref : entry.file_refs) {
          if (file_ref.min_seq <= barrier.publish_lsn) {
            blocked = true;
            break;
          }
        }
        if (blocked) {
          continue;
        }
        GDCTJournalRecord record;
        record.record_type = GDCTRecordType::kBarrierErase;
        record.key = kv.first;
        record.scan_min_csn = barrier.scan_min_csn;
        record.publish_csn = barrier.publish_csn;
        record.publish_lsn = barrier.publish_lsn;
        erased.push_back(record);
      }
    }
  }
  return erased;
}

// --- Visibility checks ---

bool GlobalDeleteCountTable::MayHideForReader(
    const GDCTKey& key, uint64_t reader_snap_csn) const {
  const auto& shard = GetShard(key);
  std::shared_lock<std::shared_mutex> lock(shard.mutex);
  auto it = shard.table.find(key);
  if (it == shard.table.end()) return false;

  const auto& entry = it->second;
  for (const auto& barrier : entry.committed_barriers) {
    if (reader_snap_csn > barrier.publish_csn) {
      return true;  // publish_csn condition met; need row_csn to decide
    }
  }
  return false;
}

bool GlobalDeleteCountTable::ShouldHideForRead(
    const GDCTKey& key, uint64_t row_csn, uint64_t reader_snap_csn) const {
  const auto& shard = GetShard(key);
  std::shared_lock<std::shared_mutex> lock(shard.mutex);
  auto it = shard.table.find(key);
  if (it == shard.table.end()) return false;

  const auto& entry = it->second;
  for (const auto& barrier : entry.committed_barriers) {
    if (reader_snap_csn <= barrier.publish_csn) continue;
    if (row_csn >= barrier.scan_min_csn) continue;
    return true;
  }
  return false;
}

bool GlobalDeleteCountTable::MayDropForCompaction(
    const GDCTKey& key, SequenceNumber oldest_sequence_number) const {
  const auto& shard = GetShard(key);
  std::shared_lock<std::shared_mutex> lock(shard.mutex);
  auto it = shard.table.find(key);
  if (it == shard.table.end()) return false;

  const auto& entry = it->second;
  for (const auto& barrier : entry.committed_barriers) {
    if (oldest_sequence_number > barrier.publish_lsn) {
      return true;
    }
  }
  return false;
}

bool GlobalDeleteCountTable::ShouldDropDuringCompaction(
    const GDCTKey& key, uint64_t row_csn,
    SequenceNumber oldest_sequence_number) const {
  const auto& shard = GetShard(key);
  std::shared_lock<std::shared_mutex> lock(shard.mutex);
  auto it = shard.table.find(key);
  if (it == shard.table.end()) return false;

  const auto& entry = it->second;
  for (const auto& barrier : entry.committed_barriers) {
    if (oldest_sequence_number <= barrier.publish_lsn) continue;
    if (row_csn >= barrier.scan_min_csn) continue;
    return true;
  }
  return false;
}

// --- Snapshot / persistence helpers ---

std::vector<GDCTJournalRecord> GlobalDeleteCountTable::GetAllCommittedBarriers()
    const {
  std::vector<GDCTJournalRecord> result;
  for (const auto& shard : shards_) {
    std::shared_lock<std::shared_mutex> lock(shard.mutex);
    for (const auto& kv : shard.table) {
      for (const auto& barrier : kv.second.committed_barriers) {
        GDCTJournalRecord r;
        r.record_type = GDCTRecordType::kMergeCommit;
        r.key = kv.first;
        r.scan_min_csn = barrier.scan_min_csn;
        r.publish_csn = barrier.publish_csn;
        r.publish_lsn = barrier.publish_lsn;
        result.push_back(r);
      }
    }
  }
  return result;
}

std::vector<GDCTSnapshotEntry> GlobalDeleteCountTable::GetAllEntries() const {
  std::vector<GDCTSnapshotEntry> result;
  for (const auto& shard : shards_) {
    std::shared_lock<std::shared_mutex> lock(shard.mutex);
    result.reserve(result.size() + shard.table.size());
    for (const auto& kv : shard.table) {
      GDCTSnapshotEntry entry;
      entry.key = kv.first;
      entry.committed_barriers = kv.second.committed_barriers;
      result.push_back(std::move(entry));
    }
  }
  return result;
}

uint64_t GlobalDeleteCountTable::ApproximateMemoryUsage() const {
  uint64_t bytes = 0;
  for (const auto& shard : shards_) {
    std::shared_lock<std::shared_mutex> lock(shard.mutex);
    bytes += sizeof(shard);
    bytes += shard.table.size() *
             (sizeof(std::pair<const GDCTKey, GDCTEntry>) + sizeof(void*) * 2);
    bytes += shard.table.bucket_count() * sizeof(void*);
    for (const auto& kv : shard.table) {
      const auto& entry = kv.second;
      bytes += entry.committed_barriers.capacity() * sizeof(GDCTBarrier);
      bytes += entry.file_refs.capacity() * sizeof(GDCTFileRef);
    }
  }
  return bytes;
}

int GlobalDeleteCountTable::GetRefCount(const GDCTKey& key) const {
  const auto& shard = GetShard(key);
  std::shared_lock<std::shared_mutex> lock(shard.mutex);
  auto it = shard.table.find(key);
  if (it != shard.table.end()) return it->second.GetRefCount();
  return 0;
}

void GlobalDeleteCountTable::Clear() {
  for (auto& shard : shards_) {
    std::unique_lock<std::shared_mutex> lock(shard.mutex);
    shard.table.clear();
  }
}

void GlobalDeleteCountTable::ApplyRecoveredRecord(
    const GDCTJournalRecord& record) {
  switch (record.record_type) {
    case GDCTRecordType::kMergeCommit:
      PublishCommittedRecord(record.key, record.scan_min_csn,
                             record.publish_csn, record.publish_lsn);
      break;
    case GDCTRecordType::kBarrierErase:
      EraseCommittedBarrier(record.key, record.scan_min_csn,
                            record.publish_csn, record.publish_lsn);
      break;
    case GDCTRecordType::kFileRefAdd:
      if (record.file_ref_keys.empty()) {
        ApplyFlushChange(record.key, GDCTFileRef{record.file_id, 0});
      } else {
        for (const auto& key : record.file_ref_keys) {
          ApplyFlushChange(key, GDCTFileRef{record.file_id, 0});
        }
      }
      break;
    case GDCTRecordType::kFileRefDel:
      if (record.file_ref_keys.empty()) {
        UntrackFiles(record.key, {record.file_id});
      } else {
        for (const auto& key : record.file_ref_keys) {
          UntrackFiles(key, {record.file_id});
        }
      }
      break;
    case GDCTRecordType::kStateSnapshotMarker:
      break;
  }
}

// --- Compaction/Flush file ref management ---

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
  if (entry.Empty()) {
    shard.table.erase(it);
  }
}

void GlobalDeleteCountTable::ApplyFlushChange(const GDCTKey& key,
                                              const GDCTFileRef& output_file) {
  auto& shard = GetShard(key);
  std::unique_lock<std::shared_mutex> lock(shard.mutex);
  auto& entry = shard.table[key];
  UpsertFileRef(&entry, output_file);
}

bool GlobalDeleteCountTable::EraseCommittedBarrier(const GDCTKey& key,
                                                   uint64_t scan_min_csn,
                                                   uint64_t publish_csn,
                                                   SequenceNumber publish_lsn) {
  auto& shard = GetShard(key);
  std::unique_lock<std::shared_mutex> lock(shard.mutex);
  auto it = shard.table.find(key);
  if (it == shard.table.end()) {
    return false;
  }

  auto& barriers = it->second.committed_barriers;
  auto barrier_it = std::find_if(
      barriers.begin(), barriers.end(),
      [scan_min_csn, publish_csn, publish_lsn](const GDCTBarrier& barrier) {
        return barrier.scan_min_csn == scan_min_csn &&
               barrier.publish_lsn == publish_lsn &&
               barrier.publish_csn == publish_csn;
      });
  if (barrier_it == barriers.end()) {
    return false;
  }
  barriers.erase(barrier_it);
  if (it->second.Empty()) {
    shard.table.erase(it);
  }
  return true;
}

}  // namespace ROCKSDB_NAMESPACE
