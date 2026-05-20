#include "db/compaction/compaction_picker_hash.h"

#include <sys/stat.h>

#include <algorithm>
#include <limits>
#include <string>
#include <utility>
#include <vector>

#include "db/column_family.h"
#include "logging/log_buffer.h"
#include "logging/logging.h"
#include "rocksdb/utilities/options_type.h"
#include "util/hash_tree_routing.h"

namespace ROCKSDB_NAMESPACE {
namespace {
class HashCompactionBuilder {
 public:
  HashCompactionBuilder(const std::string& cf_name,
                        VersionStorageInfo* vstorage,
                        CompactionPicker* compaction_picker,
                        LogBuffer* log_buffer,
                        const MutableCFOptions& mutable_cf_options,
                        const ImmutableOptions& ioptions,
                        const MutableDBOptions& mutable_db_options)
      : cf_name_(cf_name),
        vstorage_(vstorage),
        picker_(compaction_picker),
        log_buffer_(log_buffer),
        mutable_cf_options_(mutable_cf_options),
        ioptions_(ioptions),
        mutable_db_options_(mutable_db_options) {}

  Compaction* PickCompaction();

 private:
  struct HashBucket {
    HashBucket(const uint32_t _partition_id, const uint32_t _logical_level,
               const std::vector<FileMetaData*>* _files)
        : partition_id(_partition_id),
          logical_level(_logical_level),
          files(_files) {}

    uint32_t partition_id;
    uint32_t logical_level;
    const std::vector<FileMetaData*>* files;

    size_t file_count() const { return files == nullptr ? 0 : files->size(); }
  };

  struct LastLevelOverlap {
    std::vector<FileMetaData*> files;
    bool has_being_compacted = false;
  };

  Compaction* PickScatterCompaction(const HashBucket& b) const;
  Compaction* PickLevelStyleCompaction(const HashBucket& b) const;
  bool TrySelectOldestFiles(const HashBucket& b,
                            CompactionInputFiles* compaction_inputs) const;

  // Compute the fanout child partition IDs for a given parent partition
  std::vector<uint32_t> ComputeChildPartitionIds(uint32_t logical_level,
                                                 uint32_t partition_id) const;

  // Find L6 files that overlap with the given key range in the specified
  // child partitions
  LastLevelOverlap FindOverlappingLastLevelFiles(
      const std::vector<uint32_t>& child_partition_ids,
      const InternalKey& smallest, const InternalKey& largest) const;

  const std::string& cf_name_;
  VersionStorageInfo* vstorage_;
  CompactionPicker* picker_;
  LogBuffer* log_buffer_;
  const MutableCFOptions& mutable_cf_options_;
  const ImmutableOptions& ioptions_;
  const MutableDBOptions& mutable_db_options_;
  std::vector<HashBucket> hash_buckets_;

  std::vector<HashBucket> CalculateHashBuckets() const;
};

std::vector<HashCompactionBuilder::HashBucket>
HashCompactionBuilder::CalculateHashBuckets() const {
  const auto& files_by_partition = vstorage_->FilesByPartition();
  const uint32_t max_logical_level =
      static_cast<uint32_t>(std::max(0, ioptions_.num_levels - 1));

  std::vector<HashBucket> ret;
  ret.reserve(files_by_partition.size());
  for (const auto& [partition_id, files] : files_by_partition) {
    const uint32_t logical_level =
        HashTreeRouting::PartitionLevel(partition_id);
    if (logical_level >= max_logical_level ||
        files.size() < ioptions_.hash_fanout) {
      continue;
    }

    ret.emplace_back(partition_id, logical_level, &files);
  }

  // Sort buckets for legal drain mode:
  // 1) deeper logical level first;
  // 2) larger backlog groups first (files / fanout);
  // 3) then larger raw file count.
  // This preserves fanout-sized compaction semantics while draining hotspots
  // more aggressively.
  const size_t fanout = static_cast<size_t>(ioptions_.hash_fanout);
  std::sort(ret.begin(), ret.end(), [fanout](const auto& a, const auto& b) {
    if (a.logical_level != b.logical_level) {
      return a.logical_level > b.logical_level;
    }
    const size_t a_groups = a.file_count() / fanout;
    const size_t b_groups = b.file_count() / fanout;
    if (a_groups != b_groups) {
      return a_groups > b_groups;
    }
    if (a.file_count() != b.file_count()) {
      return a.file_count() > b.file_count();
    }
    return a.partition_id < b.partition_id;
  });

  return ret;
}

bool HashCompactionBuilder::TrySelectOldestFiles(
    const HashBucket& b, CompactionInputFiles* compaction_inputs) const {
  assert(compaction_inputs != nullptr);
  assert(b.files != nullptr);

  const auto& files = *b.files;
  if (files.size() < ioptions_.hash_fanout) {
    return false;
  }

  compaction_inputs->level = 0;
  compaction_inputs->files.clear();
  compaction_inputs->files.reserve(ioptions_.hash_fanout);

  // FilesByPartition() stores non-bottom hash partitions newest-first
  // (epoch desc). FIFO compaction needs the oldest files, which live at the
  // tail of the partition vector.
  // TODO 目前按 sst epoch 排序，recover 时会统一分配 epoch 导致失去顺序？
  for (size_t i = 0; i < ioptions_.hash_fanout; ++i) {
    FileMetaData* f = files[files.size() - 1 - i];
    if (f->being_compacted) {
      compaction_inputs->files.clear();
      return false;
    }
    compaction_inputs->files.emplace_back(f);
  }
  return true;
}

std::vector<uint32_t> HashCompactionBuilder::ComputeChildPartitionIds(
    const uint32_t logical_level, const uint32_t partition_id) const {
  const uint32_t fanout = ioptions_.hash_fanout;
  const uint32_t child_level = logical_level + 1;
  const uint32_t parent_bucket =
      HashTreeRouting::PartitionBucketIndex(partition_id);

  std::vector<uint32_t> children;
  children.reserve(fanout);
  for (uint32_t i = 0; i < fanout; i++) {
    children.push_back(HashTreeRouting::EncodePartitionId(
        child_level, parent_bucket * fanout + i));
  }
  return children;
}

HashCompactionBuilder::LastLevelOverlap
HashCompactionBuilder::FindOverlappingLastLevelFiles(
    const std::vector<uint32_t>& child_partition_ids,
    const InternalKey& smallest, const InternalKey& largest) const {
  LastLevelOverlap overlap;
  const auto& files_by_partition = vstorage_->FilesByPartition();
  const Comparator* ucmp = picker_->icmp()->user_comparator();

  for (uint32_t pid : child_partition_ids) {
    auto it = files_by_partition.find(pid);
    if (it == files_by_partition.end()) {
      continue;
    }

    for (FileMetaData* f : it->second) {
      // Check key range overlap
      if (ucmp->CompareWithoutTimestamp(f->smallest.user_key(),
                                        largest.user_key()) > 0) {
        break;  // bottom partition is ordered by key range
      }
      if (ucmp->CompareWithoutTimestamp(f->largest.user_key(),
                                        smallest.user_key()) < 0) {
        continue;  // file is entirely before the range
      }
      if (f->being_compacted) {
        overlap.has_being_compacted = true;
        return overlap;
      }
      overlap.files.push_back(f);
    }
  }
  return overlap;
}

Compaction* HashCompactionBuilder::PickScatterCompaction(
    const HashBucket& b) const {
  // L0~L(max-2) scatter compaction: take fanout files from FIFO head,
  // output one SST per child partition at next level.
  CompactionInputFiles compaction_inputs;
  if (!TrySelectOldestFiles(b, &compaction_inputs)) {
    ROCKS_LOG_BUFFER(
        log_buffer_,
        "[%s] HashCompact scatter: partition %u blocked, oldest %u files "
        "include file(s) being compacted",
        cf_name_.c_str(), b.partition_id, ioptions_.hash_fanout);
    return nullptr;
  }

  // Compute target child partition IDs
  auto child_ids = ComputeChildPartitionIds(b.logical_level, b.partition_id);

  ROCKS_LOG_BUFFER(log_buffer_,
                   "[%s] HashCompact scatter: partition %u, logical level %u "
                   "-> %zu children",
                   cf_name_.c_str(), b.partition_id, b.logical_level,
                   child_ids.size());

  const uint64_t base_target_file_size = MaxFileSizeForLevel(
      mutable_cf_options_, 0, ioptions_.compaction_style,
      vstorage_->base_level(), ioptions_.level_compaction_dynamic_level_bytes);
  uint64_t boosted_target_file_size = base_target_file_size;
  if (ioptions_.hash_fanout > 1 &&
      base_target_file_size <=
          std::numeric_limits<uint64_t>::max() / ioptions_.hash_fanout) {
    // Keep hash scatter outputs coarser to avoid small-SST amplification
    // caused by frequent partition-boundary splits.
    boosted_target_file_size =
        base_target_file_size * ioptions_.hash_fanout;
  }

  auto* c = new Compaction(
      vstorage_, ioptions_, mutable_cf_options_, mutable_db_options_,
      {compaction_inputs}, 0, boosted_target_file_size,
      mutable_cf_options_.max_compaction_bytes, 0,
      GetCompressionType(vstorage_, mutable_cf_options_, 0, 1,
                         true /* enable_compression */),
      GetCompressionOptions(mutable_cf_options_, vstorage_, 0,
                            true /* enable_compression */),
      Temperature::kUnknown,
      /* max_subcompactions */ 0, /* grandparents */ {},
      /* is manual */ false,
      /* trim_ts */ "", 1.0, false /* deletion_compaction */,
      /* l0_files_might_overlap */ true, CompactionReason::kHashCompaction,
      BlobGarbageCollectionPolicy::kUseDefault, -1,
      /* is_hash_scatter_compaction */ true,
      /* is_hash_level_compaction */ false, std::move(child_ids),
      b.logical_level);

  return c;
}

Compaction* HashCompactionBuilder::PickLevelStyleCompaction(
    const HashBucket& b) const {
  // L(max-1) → L(max) level-style compaction: take fanout files from FIFO
  // head, find overlapping files in L(max) child partitions, merge all.
  const int max_logical_level = ioptions_.num_levels - 1;

  CompactionInputFiles input_penultimate;
  if (!TrySelectOldestFiles(b, &input_penultimate)) {
    ROCKS_LOG_BUFFER(
        log_buffer_,
        "[%s] HashCompact level-style: partition %u blocked, oldest %u files "
        "include file(s) being compacted",
        cf_name_.c_str(), b.partition_id, ioptions_.hash_fanout);
    return nullptr;
  }

  // Compute the key range of the input files
  InternalKey smallest, largest;
  for (const auto* f : input_penultimate.files) {
    if (!smallest.Valid() ||
        picker_->icmp()->Compare(f->smallest, smallest) < 0) {
      smallest = f->smallest;
    }
    if (!largest.Valid() || picker_->icmp()->Compare(f->largest, largest) > 0) {
      largest = f->largest;
    }
  }

  // Find child partitions at last level
  auto child_ids = ComputeChildPartitionIds(b.logical_level, b.partition_id);

  // Find overlapping files in those child partitions
  auto [files, has_being_compacted] =
      FindOverlappingLastLevelFiles(child_ids, smallest, largest);

  if (has_being_compacted) {
    ROCKS_LOG_BUFFER(log_buffer_,
                     "[%s] HashCompact level-style: partition %u skipped, "
                     "L%d overlap file being compacted",
                     cf_name_.c_str(), b.partition_id, max_logical_level);
    return nullptr;
  }

  CompactionInputFiles merged_inputs;
  merged_inputs.level = 0;
  merged_inputs.files.reserve(files.size() + input_penultimate.files.size());
  merged_inputs.files.insert(merged_inputs.files.end(), files.begin(),
                             files.end());
  merged_inputs.files.insert(merged_inputs.files.end(),
                             input_penultimate.files.begin(),
                             input_penultimate.files.end());

  ROCKS_LOG_BUFFER(log_buffer_,
                   "[%s] HashCompact level-style: partition %u, L%u -> L%d, "
                   "%zu input + %zu overlap files",
                   cf_name_.c_str(), b.partition_id, b.logical_level,
                   max_logical_level, input_penultimate.files.size(),
                   files.size());

  const uint64_t base_target_file_size = MaxFileSizeForLevel(
      mutable_cf_options_, 0, ioptions_.compaction_style,
      vstorage_->base_level(), ioptions_.level_compaction_dynamic_level_bytes);
  uint64_t boosted_target_file_size = base_target_file_size;
  if (ioptions_.hash_fanout > 1 &&
      base_target_file_size <=
          std::numeric_limits<uint64_t>::max() / ioptions_.hash_fanout) {
    // Bottom hash level-style output does not participate in KSE epoch math.
    // A larger file target helps reduce bottom tiny SST count/metadata overhead.
    boosted_target_file_size =
        base_target_file_size * ioptions_.hash_fanout;
  }

  auto* c = new Compaction(
      vstorage_, ioptions_, mutable_cf_options_, mutable_db_options_,
      {std::move(merged_inputs)}, 0, boosted_target_file_size,
      mutable_cf_options_.max_compaction_bytes, 0,
      GetCompressionType(vstorage_, mutable_cf_options_, 0, 1,
                         true /* enable_compression */),
      GetCompressionOptions(mutable_cf_options_, vstorage_, 0,
                            true /* enable_compression */),
      Temperature::kUnknown,
      /* max_subcompactions */ 0, /* grandparents */ {},
      /* is manual */ false,
      /* trim_ts */ "", 1.0, false /* deletion_compaction */,
      /* l0_files_might_overlap */ true, CompactionReason::kHashCompaction,
      BlobGarbageCollectionPolicy::kUseDefault, -1,
      /* is_hash_scatter_compaction */ false,
      /* is_hash_level_compaction */ true, std::move(child_ids),
      b.logical_level);

  return c;
}

Compaction* HashCompactionBuilder::PickCompaction() {
  hash_buckets_ = CalculateHashBuckets();
  if (hash_buckets_.empty()) {
    ROCKS_LOG_BUFFER(log_buffer_, "[%s] HashCompact: nothing to do\n",
                     cf_name_.c_str());
    return nullptr;
  }

  const auto num_hash_levels = static_cast<uint32_t>(ioptions_.num_levels - 1);

  for (HashBucket& b : hash_buckets_) {
    assert(b.logical_level < num_hash_levels);

    Compaction* c = nullptr;
    if (b.logical_level == num_hash_levels - 1) {
      // Penultimate level → last level: level-style compaction
      c = PickLevelStyleCompaction(b);
    } else {
      // L0 ~ L(max-2): scatter compaction
      c = PickScatterCompaction(b);
    }

    if (c != nullptr) {
      picker_->RegisterCompaction(c);
      vstorage_->ComputeCompactionScore(ioptions_, mutable_cf_options_);
      return c;
    }
  }

  return nullptr;
}

}  // namespace

Compaction* HashCompactionPicker::PickCompaction(
    const std::string& cf_name, const MutableCFOptions& mutable_cf_options,
    const MutableDBOptions& mutable_db_options, VersionStorageInfo* vstorage,
    LogBuffer* log_buffer) {
  HashCompactionBuilder builder(cf_name, vstorage, this, log_buffer,
                                mutable_cf_options, ioptions_,
                                mutable_db_options);
  return builder.PickCompaction();
}

bool HashCompactionPicker::NeedsCompaction(
    const VersionStorageInfo* vstorage) const {
  if (vstorage->CompactionScore(0) >= 1) {
    return true;
  }
  // Global excess epoch check: excess > 0 means flush backlog exists
  if (vstorage->l0_delay_trigger_count() > 0) {
    return true;
  }
  // Global pending bytes check
  if (vstorage->estimated_compaction_needed_bytes() > 0) {
    return true;
  }
  if (!vstorage->FilesMarkedForPeriodicCompaction().empty()) {
    return true;
  }
  if (!vstorage->FilesMarkedForCompaction().empty()) {
    return true;
  }
  return false;
}

}  // namespace ROCKSDB_NAMESPACE
