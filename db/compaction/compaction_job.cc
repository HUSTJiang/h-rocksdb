//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include "db/compaction/compaction_job.h"

#include <algorithm>
#include <cinttypes>
#include <limits>
#include <memory>
#include <optional>
#include <set>
#include <unordered_map>
#include <utility>
#include <vector>

#include "db/blob/blob_counting_iterator.h"
#include "db/blob/blob_file_addition.h"
#include "db/blob/blob_file_builder.h"
#include "db/builder.h"
#include "db/compaction/clipping_iterator.h"
#include "db/compaction/compaction_state.h"
#include "db/delta_l0.h"
#include "delta/delta_cuid_collector.h"
#include "delta/hotspot_manager.h"
#include "db/db_impl/db_impl.h"
#include "db/dbformat.h"
#include "db/error_handler.h"
#include "db/event_helpers.h"
#include "db/hash_compaction_util.h"
#include "db/history_trimming_iterator.h"
#include "db/log_writer.h"
#include "db/merge_helper.h"
#include "db/range_del_aggregator.h"
#include "db/table_cache.h"
#include "db/version_edit.h"
#include "db/version_set.h"
#include "file/filename.h"
#include "file/read_write_util.h"
#include "file/sst_file_manager_impl.h"
#include "file/writable_file_writer.h"
#include "logging/log_buffer.h"
#include "logging/logging.h"
#include "monitoring/iostats_context_imp.h"
#include "monitoring/thread_status_util.h"
#include "options/configurable_helper.h"
#include "options/options_helper.h"
#include "port/port.h"
#include "rocksdb/db.h"
#include "rocksdb/env.h"
#include "rocksdb/options.h"
#include "rocksdb/statistics.h"
#include "rocksdb/status.h"
#include "rocksdb/table.h"
#include "rocksdb/utilities/options_type.h"
#include "table/block_based/block.h"
#include "table/block_based/block_based_table_reader.h"
#include "table/table_builder.h"
#include "table/unique_id_impl.h"
#include "test_util/sync_point.h"
#include "util/hash_cuckoo_filter_manager.h"
#include "util/hash_key_adapter.h"
#include "util/hash_tree_routing.h"
#include "util/stop_watch.h"
#include "util/thread_guard.h"
#include "util/vector_iterator.h"

namespace ROCKSDB_NAMESPACE {

const char* GetCompactionReasonString(CompactionReason compaction_reason) {
  switch (compaction_reason) {
    case CompactionReason::kUnknown:
      return "Unknown";
    case CompactionReason::kLevelL0FilesNum:
      return "LevelL0FilesNum";
    case CompactionReason::kLevelMaxLevelSize:
      return "LevelMaxLevelSize";
    case CompactionReason::kUniversalSizeAmplification:
      return "UniversalSizeAmplification";
    case CompactionReason::kUniversalSizeRatio:
      return "UniversalSizeRatio";
    case CompactionReason::kUniversalSortedRunNum:
      return "UniversalSortedRunNum";
    case CompactionReason::kFIFOMaxSize:
      return "FIFOMaxSize";
    case CompactionReason::kFIFOReduceNumFiles:
      return "FIFOReduceNumFiles";
    case CompactionReason::kFIFOTtl:
      return "FIFOTtl";
    case CompactionReason::kHashCompaction:
      return "HashCompaction";
    case CompactionReason::kManualCompaction:
      return "ManualCompaction";
    case CompactionReason::kFilesMarkedForCompaction:
      return "FilesMarkedForCompaction";
    case CompactionReason::kBottommostFiles:
      return "BottommostFiles";
    case CompactionReason::kTtl:
      return "Ttl";
    case CompactionReason::kFlush:
      return "Flush";
    case CompactionReason::kExternalSstIngestion:
      return "ExternalSstIngestion";
    case CompactionReason::kPeriodicCompaction:
      return "PeriodicCompaction";
    case CompactionReason::kChangeTemperature:
      return "ChangeTemperature";
    case CompactionReason::kForcedBlobGC:
      return "ForcedBlobGC";
    case CompactionReason::kRoundRobinTtl:
      return "RoundRobinTtl";
    case CompactionReason::kRefitLevel:
      return "RefitLevel";
    case CompactionReason::kNumOfReasons:
      // fall through
    default:
      assert(false);
      return "Invalid";
  }
}

const char* GetCompactionPenultimateOutputRangeTypeString(
    Compaction::PenultimateOutputRangeType range_type) {
  switch (range_type) {
    case Compaction::PenultimateOutputRangeType::kNotSupported:
      return "NotSupported";
    case Compaction::PenultimateOutputRangeType::kFullRange:
      return "FullRange";
    case Compaction::PenultimateOutputRangeType::kNonLastRange:
      return "NonLastRange";
    case Compaction::PenultimateOutputRangeType::kDisabled:
      return "Disabled";
    default:
      assert(false);
      return "Invalid";
  }
}

namespace {

struct HashPathLocationContext {
  std::vector<uint32_t> sst_counts;
  uint16_t current_epoch = 0;
};

// Cache per-hash-path KSE location context for the lifetime of one compaction
// job. The context only depends on input VersionStorageInfo and hash path.
class HashPathLocationCache {
 public:
  explicit HashPathLocationCache(const VersionStorageInfo& storage_info)
      : storage_info_(storage_info),
        fanout_(storage_info.hash_fanout()),
        num_hash_levels_(storage_info.num_levels() - 1),
        deepest_hash_level_(num_hash_levels_ > 0 ? num_hash_levels_ - 1 : 0) {}

  const HashPathLocationContext& Get(const uint32_t hash_value) {
    const uint32_t path_key = HashTreeRouting::GlobalPartitionIndex(
        fanout_, static_cast<uint32_t>(deepest_hash_level_), hash_value);
    const auto it = contexts_.find(path_key);
    if (it != contexts_.end()) {
      return it->second;
    }

    HashPathLocationContext context;
    context.sst_counts = KSEHelper::ComputeSSTCountsFromVersionStorage(
        fanout_, num_hash_levels_, storage_info_, hash_value);
    context.current_epoch =
        KSEHelper::ComputeEpoch(fanout_, num_hash_levels_, context.sst_counts);
    return contexts_.emplace(path_key, std::move(context)).first->second;
  }

 private:
  const VersionStorageInfo& storage_info_;
  const uint32_t fanout_;
  const int num_hash_levels_;
  const int deepest_hash_level_;
  std::unordered_map<uint32_t, HashPathLocationContext> contexts_;
};

bool HashFilterEntryBelongsToCompactedInputs(
    const VersionStorageInfo& storage_info, const uint32_t hash_value,
    const uint32_t input_logical_level, const uint32_t compacted_file_count,
    const KSE& kse, HashPathLocationCache* path_cache) {
  const int num_hash_levels = storage_info.num_levels() - 1;
  if (num_hash_levels <= 0 ||
      input_logical_level >= static_cast<uint32_t>(num_hash_levels)) {
    return false;
  }

  std::vector<uint32_t> sst_counts;
  uint16_t current_epoch = 0;
  if (path_cache != nullptr) {
    const auto& context = path_cache->Get(hash_value);
    sst_counts = context.sst_counts;
    current_epoch = context.current_epoch;
  } else {
    sst_counts = KSEHelper::ComputeSSTCountsFromVersionStorage(
        storage_info.hash_fanout(), num_hash_levels, storage_info, hash_value);
    current_epoch = KSEHelper::ComputeEpoch(storage_info.hash_fanout(),
                                            num_hash_levels, sst_counts);
  }

  const auto location = KSEHelper::Locate(storage_info.hash_fanout(),
                                          num_hash_levels, kse, current_epoch,
                                          sst_counts);
  return !location.is_bottom &&
         static_cast<uint32_t>(location.level) == input_logical_level &&
         location.sst_index < compacted_file_count;
}

bool TryComputeHashCompactionOutputKSE(
    const VersionStorageInfo& storage_info, const uint32_t hash_value,
    const uint32_t output_logical_level, HashPathLocationCache* path_cache,
    KSE* kse_out, const uint32_t output_sst_ordinal = 0) {
  assert(kse_out != nullptr);
  const int num_hash_levels = storage_info.num_levels() - 1;
  if (num_hash_levels <= 0 ||
      output_logical_level >= static_cast<uint32_t>(num_hash_levels)) {
    return false;
  }

  std::vector<uint32_t> sst_counts;
  uint16_t current_epoch = 0;
  if (path_cache != nullptr) {
    const auto& context = path_cache->Get(hash_value);
    sst_counts = context.sst_counts;
    current_epoch = context.current_epoch;
  } else {
    sst_counts = KSEHelper::ComputeSSTCountsFromVersionStorage(
        storage_info.hash_fanout(), num_hash_levels, storage_info, hash_value);
    current_epoch = KSEHelper::ComputeEpoch(storage_info.hash_fanout(),
                                            num_hash_levels, sst_counts);
  }

  if (output_logical_level >= sst_counts.size()) {
    return false;
  }

  uint64_t cumulative = 0;
  uint64_t power = 1;
  uint64_t output_level_power = 1;
  for (uint32_t level = 0; level <= output_logical_level; ++level) {
    if (level == output_logical_level) {
      output_level_power = power;
    }
    cumulative += static_cast<uint64_t>(sst_counts[level]) * power;
    if (level != output_logical_level) {
      power *= storage_info.hash_fanout();
    }
  }

  const uint64_t effective_output_sst_index =
      static_cast<uint64_t>(sst_counts[output_logical_level]) +
      output_sst_ordinal;
  const uint64_t output_offset =
      effective_output_sst_index * output_level_power;

  const uint32_t one_round =
      KSEHelper::OneRound(storage_info.hash_fanout(), num_hash_levels);
  const uint32_t delta =
      static_cast<uint32_t>(cumulative - output_offset) & (one_round - 1);
  *kse_out =
      KSE(static_cast<uint16_t>(static_cast<uint32_t>(current_epoch) - delta));
  return true;
}

struct HashBlockRoutingSegment {
  enum class Kind {
    kDataBlock,
    kVector,
  };

  Kind kind = Kind::kDataBlock;
  size_t input_index = 0;
  BlockHandle handle;
  InternalKey smallest;
  InternalKey largest;
  bool bounds_are_exact = false;
  bool is_source_file = false;
  uint64_t estimated_keys = 0;
  std::vector<std::string> keys;
  std::vector<std::string> values;

  Slice SmallestKey() const { return smallest.Encode(); }
  Slice LargestKey() const { return largest.Encode(); }
};

struct HashBlockRoutingInputFile {
  FileMetaData* file = nullptr;
  CacheHandleGuard<TableReader> table_handle;
  BlockBasedTable* table = nullptr;
  bool is_source_file = false;
  uint64_t data_block_count = 0;
};

struct HashBlockRoutingChildPlan {
  uint32_t partition_id = 0;
  std::vector<HashBlockRoutingSegment> segments;
};

struct HashBlockRoutingMergeChild {
  std::unique_ptr<InternalIterator> iter;
  std::vector<const HashBlockRoutingSegment*> segments;
  size_t segment_pos = 0;
  size_t input_index = 0;
  bool is_source_file = false;
};

bool IsHashBlockRoutingValueTypeSupported(const ValueType type) {
  return type == kTypeValue || type == kTypeDeletion ||
         type == kTypeSingleDeletion || type == kTypeWideColumnEntity;
}

uint32_t HashBlockRoute(const uint32_t fanout, const uint32_t logical_level,
                        const InternalKey& key) {
  const Slice user_key = key.user_key();
  if (!HashKeyAdapter::IsValidStoredUserKey(user_key)) {
    return 0;
  }
  return HashTreeRouting::GlobalPartitionIndex(
      fanout, logical_level, HashKeyAdapter::ExtractHashValue(user_key));
}

Status OpenHashBlockRoutingTable(
    ColumnFamilyData* cfd, const FileOptions& file_options,
    const ReadOptions& read_options, FileMetaData* file,
    const std::shared_ptr<const SliceTransform>& prefix_extractor,
    HashBlockRoutingInputFile* input) {
  assert(cfd != nullptr);
  assert(file != nullptr);
  assert(input != nullptr);
  TableCache* table_cache = cfd->table_cache();
  if (table_cache == nullptr) {
    return Status::NotSupported("hash block routing requires table cache");
  }

  TableCache::TypedHandle* handle = nullptr;
  Status s = table_cache->FindTable(
      read_options, file_options, cfd->internal_comparator(), *file, &handle,
      prefix_extractor, false /* no_io */, false /* record_read_stats */,
      nullptr /* file_read_hist */, true /* skip_filters */,
      static_cast<int>(file->logical_level),
      true /* prefetch_index_and_filter_in_cache */,
      0 /* max_file_size_for_l0_meta_pin */, file->temperature);
  if (!s.ok()) {
    if (handle != nullptr) {
      table_cache->get_cache().Release(handle);
    }
    return s;
  }
  if (handle == nullptr) {
    return Status::Corruption("hash block routing table handle missing");
  }

  input->table_handle = table_cache->get_cache().Guard(handle);
  input->file = file;
  input->table = static_cast<BlockBasedTable*>(input->table_handle.GetValue());
  if (input->table == nullptr) {
    return Status::NotSupported("hash block routing requires block-based table");
  }
  return Status::OK();
}

Status AddHashFallbackSegment(HashBlockRoutingChildPlan* child,
                              const size_t input_index,
                              std::vector<std::string>* keys,
                              std::vector<std::string>* values,
                              bool is_source_file) {
  assert(child != nullptr);
  assert(keys != nullptr);
  assert(values != nullptr);
  if (keys->empty()) {
    return Status::OK();
  }
  if (keys->size() != values->size()) {
    return Status::Corruption("hash block routing fallback segment mismatch");
  }

  HashBlockRoutingSegment segment;
  segment.kind = HashBlockRoutingSegment::Kind::kVector;
  segment.input_index = input_index;
  segment.is_source_file = is_source_file;
  segment.keys = std::move(*keys);
  segment.values = std::move(*values);
  segment.estimated_keys = segment.keys.size();
  segment.bounds_are_exact = true;
  segment.smallest.DecodeFrom(Slice(segment.keys.front()));
  segment.largest.DecodeFrom(Slice(segment.keys.back()));
  if (!segment.smallest.Valid() || !segment.largest.Valid()) {
    return Status::Corruption("hash block routing fallback key is invalid");
  }
  child->segments.emplace_back(std::move(segment));
  keys->clear();
  values->clear();
  return Status::OK();
}

uint64_t HashBlockRoutingCeilDiv(uint64_t numerator, uint64_t denominator) {
  if (denominator == 0) {
    return 0;
  }
  return (numerator + denominator - 1) / denominator;
}

Status PopulateHashBlockRoutingPlan(
    const ReadOptions& read_options, const uint32_t fanout,
    const uint32_t output_logical_level, const InternalKeyComparator& icmp,
    std::vector<HashBlockRoutingInputFile>* inputs,
    std::unordered_map<uint32_t, size_t>* child_index,
    std::vector<HashBlockRoutingChildPlan>* children) {
  assert(inputs != nullptr);
  assert(child_index != nullptr);
  assert(children != nullptr);

  struct LocalInputPlan {
    std::vector<HashBlockRoutingChildPlan> children;
    Status status;
  };

  std::vector<LocalInputPlan> local_plans(inputs->size());
  for (auto& local_plan : local_plans) {
    local_plan.children.reserve(children->size());
    for (const auto& child : *children) {
      HashBlockRoutingChildPlan local_child;
      local_child.partition_id = child.partition_id;
      local_plan.children.emplace_back(std::move(local_child));
    }
  }

  auto scan_input = [&](const size_t input_index) {
    auto cleanup_guard = MakeThreadCleanupScopeGuard();
    auto& input = (*inputs)[input_index];
    auto& local_plan = local_plans[input_index];
    Status s = input.table->VisitDataBlocks(
        read_options, TableReaderCaller::kCompaction,
        input.file != nullptr ? &input.file->smallest : nullptr,
        input.file != nullptr ? &input.file->largest : nullptr,
        [&](const BlockBasedTable::DataBlockInfo& raw_info) {
          BlockBasedTable::DataBlockInfo info = raw_info;
          auto ensure_exact_bounds = [&]() {
            if (info.bounds_are_exact) {
              return Status::OK();
            }
            Status bounds_status = input.table->ReadDataBlockBoundsForCompaction(
                read_options, info.handle, &info.smallest, &info.largest);
            if (!bounds_status.ok()) {
              return bounds_status;
            }
            info.bounds_are_exact = true;
            return Status::OK();
          };

          if (!info.smallest.Valid() || !info.largest.Valid() ||
              !HashKeyAdapter::IsValidStoredUserKey(
                  info.smallest.user_key()) ||
              !HashKeyAdapter::IsValidStoredUserKey(
                  info.largest.user_key()) ||
              icmp.Compare(info.smallest, info.largest) > 0) {
            Status bounds_status = ensure_exact_bounds();
            if (!bounds_status.ok()) {
              return bounds_status;
            }
          }
          if (!info.smallest.Valid() || !info.largest.Valid()) {
            return Status::Corruption("hash block routing block key invalid");
          }
          InternalKey smallest = info.smallest;
          InternalKey largest = info.largest;
          if (input.file != nullptr) {
            if (icmp.Compare(smallest, input.file->smallest) < 0) {
              smallest = input.file->smallest;
            }
            if (icmp.Compare(largest, input.file->largest) > 0) {
              largest = input.file->largest;
            }
          }
          if (!HashKeyAdapter::IsValidStoredUserKey(smallest.user_key()) ||
              !HashKeyAdapter::IsValidStoredUserKey(largest.user_key())) {
            Status bounds_status = ensure_exact_bounds();
            if (!bounds_status.ok()) {
              return bounds_status;
            }
            smallest = info.smallest;
            largest = info.largest;
            if (input.file != nullptr) {
              if (icmp.Compare(smallest, input.file->smallest) < 0) {
                smallest = input.file->smallest;
              }
              if (icmp.Compare(largest, input.file->largest) > 0) {
                largest = input.file->largest;
              }
            }
            if (!HashKeyAdapter::IsValidStoredUserKey(smallest.user_key()) ||
                !HashKeyAdapter::IsValidStoredUserKey(largest.user_key())) {
              return Status::Corruption(
                  "hash block routing encountered an invalid hash prefix");
            }
          }
          if (icmp.Compare(smallest, largest) > 0) {
            return Status::Corruption("hash block routing block range inverted");
          }

          // Routing candidates must use exact block bounds so a cross-child
          // block is not assigned to the wrong child before fallback splitting.
          if (!info.bounds_are_exact) {
            Status bounds_status = ensure_exact_bounds();
            if (!bounds_status.ok()) {
              return bounds_status;
            }
            smallest = info.smallest;
            largest = info.largest;
            if (input.file != nullptr) {
              if (icmp.Compare(smallest, input.file->smallest) < 0) {
                smallest = input.file->smallest;
              }
              if (icmp.Compare(largest, input.file->largest) > 0) {
                largest = input.file->largest;
              }
            }
            if (!HashKeyAdapter::IsValidStoredUserKey(smallest.user_key()) ||
                !HashKeyAdapter::IsValidStoredUserKey(largest.user_key())) {
              return Status::Corruption(
                  "hash block routing encountered an invalid hash prefix");
            }
            if (icmp.Compare(smallest, largest) > 0) {
              return Status::Corruption(
                  "hash block routing block range inverted");
            }
          }
          ++input.data_block_count;

          const uint32_t route_min =
              HashBlockRoute(fanout, output_logical_level, smallest);
          const uint32_t route_max =
              HashBlockRoute(fanout, output_logical_level, largest);
          auto min_child = child_index->find(route_min);
          auto max_child = child_index->find(route_max);
          if (!info.bounds_are_exact &&
              (route_min != route_max || min_child == child_index->end() ||
               max_child == child_index->end())) {
            Status bounds_status = ensure_exact_bounds();
            if (!bounds_status.ok()) {
              return bounds_status;
            }
            smallest = info.smallest;
            largest = info.largest;
            if (input.file != nullptr) {
              if (icmp.Compare(smallest, input.file->smallest) < 0) {
                smallest = input.file->smallest;
              }
              if (icmp.Compare(largest, input.file->largest) > 0) {
                largest = input.file->largest;
              }
            }
            if (!HashKeyAdapter::IsValidStoredUserKey(smallest.user_key()) ||
                !HashKeyAdapter::IsValidStoredUserKey(largest.user_key())) {
              return Status::Corruption(
                  "hash block routing encountered an invalid hash prefix");
            }
          }
          const uint32_t refined_route_min =
              HashBlockRoute(fanout, output_logical_level, smallest);
          const uint32_t refined_route_max =
              HashBlockRoute(fanout, output_logical_level, largest);
          min_child = child_index->find(refined_route_min);
          max_child = child_index->find(refined_route_max);
          if (refined_route_min == refined_route_max &&
              min_child != child_index->end() &&
              max_child != child_index->end()) {
            HashBlockRoutingSegment segment;
            segment.kind = HashBlockRoutingSegment::Kind::kDataBlock;
            segment.input_index = input_index;
            segment.handle = info.handle;
            segment.smallest = smallest;
            segment.largest = largest;
            segment.bounds_are_exact = info.bounds_are_exact;
            segment.is_source_file = input.is_source_file;
            local_plan.children[min_child->second].segments.emplace_back(
                std::move(segment));
            return Status::OK();
          }

          Status block_status;
          std::unique_ptr<InternalIterator> block_iter(
              input.table->NewDataBlockIteratorForCompaction(
                  read_options, info.handle, &block_status));
          if (!block_status.ok()) {
            return block_status;
          }
          if (block_iter == nullptr) {
            return Status::Corruption("hash block routing block iterator null");
          }

          uint32_t current_child = 0;
          bool has_current_child = false;
          std::vector<std::string> keys;
          std::vector<std::string> values;
          for (block_iter->SeekToFirst(); block_iter->Valid();
               block_iter->Next()) {
            ParsedInternalKey ikey;
            Status parse_status =
                ParseInternalKey(block_iter->key(), &ikey,
                                 false /* log_err_key */);
            if (!parse_status.ok()) {
              return parse_status;
            }
            if (!HashKeyAdapter::IsValidStoredUserKey(ikey.user_key)) {
              return Status::Corruption(
                  "hash block routing encountered an invalid hash prefix");
            }
            const uint32_t route = HashTreeRouting::GlobalPartitionIndex(
                fanout, output_logical_level,
                HashKeyAdapter::ExtractHashValue(ikey.user_key));
            auto child_it = child_index->find(route);
            if (child_it == child_index->end()) {
              return Status::Corruption("hash block routing route missing");
            }
            if (has_current_child && route != current_child) {
              Status add_status = AddHashFallbackSegment(
                  &local_plan.children[child_index->at(current_child)],
                  input_index,
                  &keys, &values, input.is_source_file);
              if (!add_status.ok()) {
                return add_status;
              }
            }
            current_child = route;
            has_current_child = true;
            keys.emplace_back(block_iter->key().data(), block_iter->key().size());
            values.emplace_back(block_iter->value().data(),
                                block_iter->value().size());
          }
          if (!block_iter->status().ok()) {
            return block_iter->status();
          }
          if (has_current_child) {
            return AddHashFallbackSegment(
                &local_plan.children[child_index->at(current_child)],
                input_index,
                &keys, &values, input.is_source_file);
          }
          return Status::OK();
        });
    local_plan.status = s;
  };

  std::vector<port::Thread> scan_threads;
  scan_threads.reserve(inputs->size() > 0 ? inputs->size() - 1 : 0);
  for (size_t input_index = 1; input_index < inputs->size(); ++input_index) {
    scan_threads.emplace_back(scan_input, input_index);
  }
  if (!inputs->empty()) {
    scan_input(0);
  }
  for (auto& thread : scan_threads) {
    thread.join();
  }

  for (auto& local_plan : local_plans) {
    if (!local_plan.status.ok()) {
      return local_plan.status;
    }
    for (size_t child_pos = 0; child_pos < children->size(); ++child_pos) {
      auto& dst = (*children)[child_pos].segments;
      auto& src = local_plan.children[child_pos].segments;
      for (auto& segment : src) {
        dst.emplace_back(std::move(segment));
      }
    }
  }

  for (auto& child : *children) {
    for (auto& segment : child.segments) {
      if (segment.kind == HashBlockRoutingSegment::Kind::kDataBlock &&
          segment.input_index < inputs->size()) {
        const auto& input = (*inputs)[segment.input_index];
        if (input.file != nullptr && input.data_block_count > 0) {
          segment.estimated_keys = std::max<uint64_t>(
              1, HashBlockRoutingCeilDiv(input.file->num_entries,
                                         input.data_block_count));
        }
      }
    }
  }

  return Status::OK();
}

size_t EstimateHashBlockRoutingChildKeys(
    const HashBlockRoutingChildPlan& child) {
  uint64_t estimate = 0;
  for (const auto& segment : child.segments) {
    estimate += segment.estimated_keys;
    if (estimate > static_cast<uint64_t>(std::numeric_limits<size_t>::max())) {
      return std::numeric_limits<size_t>::max();
    }
  }
  return static_cast<size_t>(estimate);
}

std::unique_ptr<InternalIterator> NewHashBlockRoutingSegmentIterator(
    const HashBlockRoutingSegment& segment,
    const std::vector<HashBlockRoutingInputFile>& inputs,
    const ReadOptions& read_options, const CompareInterface* icmp,
    Status* status) {
  assert(status != nullptr);
  *status = Status::OK();
  if (segment.kind == HashBlockRoutingSegment::Kind::kVector) {
    return std::unique_ptr<InternalIterator>(
        new VectorIterator(segment.keys, segment.values, icmp));
  }

  if (segment.input_index >= inputs.size() ||
      inputs[segment.input_index].table == nullptr) {
    *status = Status::Corruption("hash block routing input missing");
    return nullptr;
  }
  Status block_status;
  std::unique_ptr<InternalIterator> iter(
      inputs[segment.input_index].table->NewDataBlockIteratorForCompaction(
          read_options, segment.handle, &block_status));
  if (!block_status.ok()) {
    *status = block_status;
    return nullptr;
  }
  if (iter == nullptr) {
    *status = Status::Corruption("hash block routing block iterator missing");
    return nullptr;
  }
  return iter;
}

}  // namespace

CompactionJob::CompactionJob(
    int job_id, Compaction* compaction, const ImmutableDBOptions& db_options,
    const MutableDBOptions& mutable_db_options, const FileOptions& file_options,
    VersionSet* versions, const std::atomic<bool>* shutting_down,
    LogBuffer* log_buffer, FSDirectory* db_directory,
    FSDirectory* output_directory, FSDirectory* blob_output_directory,
    Statistics* stats, InstrumentedMutex* db_mutex,
    ErrorHandler* db_error_handler,
    std::vector<SequenceNumber> existing_snapshots,
    SequenceNumber earliest_write_conflict_snapshot,
    const SnapshotChecker* snapshot_checker, JobContext* job_context,
    std::shared_ptr<Cache> table_cache, EventLogger* event_logger,
    bool paranoid_file_checks, bool measure_io_stats, const std::string& dbname,
    CompactionJobStats* compaction_job_stats, Env::Priority thread_pri,
    const std::shared_ptr<IOTracer>& io_tracer,
    const std::atomic<bool>& manual_compaction_canceled,
    const std::string& db_id, const std::string& db_session_id,
    std::string full_history_ts_low, std::string trim_ts,
    BlobFileCompletionCallback* blob_callback, int* bg_compaction_scheduled,
    int* bg_bottom_compaction_scheduled)
    : compact_(new CompactionState(compaction)),
      compaction_stats_(compaction->compaction_reason(), 1),
      db_options_(db_options),
      mutable_db_options_copy_(mutable_db_options),
      log_buffer_(log_buffer),
      output_directory_(output_directory),
      stats_(stats),
      bottommost_level_(false),
      write_hint_(Env::WLTH_NOT_SET),
      compaction_job_stats_(compaction_job_stats),
      job_id_(job_id),
      dbname_(dbname),
      db_id_(db_id),
      db_session_id_(db_session_id),
      file_options_(file_options),
      env_(db_options.env),
      io_tracer_(io_tracer),
      fs_(db_options.fs, io_tracer),
      file_options_for_read_(
          fs_->OptimizeForCompactionTableRead(file_options, db_options_)),
      versions_(versions),
      shutting_down_(shutting_down),
      manual_compaction_canceled_(manual_compaction_canceled),
      db_directory_(db_directory),
      blob_output_directory_(blob_output_directory),
      db_mutex_(db_mutex),
      db_error_handler_(db_error_handler),
      existing_snapshots_(std::move(existing_snapshots)),
      earliest_write_conflict_snapshot_(earliest_write_conflict_snapshot),
      snapshot_checker_(snapshot_checker),
      job_context_(job_context),
      table_cache_(std::move(table_cache)),
      event_logger_(event_logger),
      paranoid_file_checks_(paranoid_file_checks),
      measure_io_stats_(measure_io_stats),
      thread_pri_(thread_pri),
      full_history_ts_low_(std::move(full_history_ts_low)),
      trim_ts_(std::move(trim_ts)),
      blob_callback_(blob_callback),
      extra_num_subcompaction_threads_reserved_(0),
      bg_compaction_scheduled_(bg_compaction_scheduled),
      bg_bottom_compaction_scheduled_(bg_bottom_compaction_scheduled) {
  assert(compaction_job_stats_ != nullptr);
  assert(log_buffer_ != nullptr);

  const auto* cfd = compact_->compaction->column_family_data();
  ThreadStatusUtil::SetColumnFamily(cfd, cfd->ioptions()->env,
                                    db_options_.enable_thread_tracking);
  ThreadStatusUtil::SetThreadOperation(ThreadStatus::OP_COMPACTION);
  ReportStartedCompaction(compaction);
}

CompactionJob::~CompactionJob() {
  if (compact_ != nullptr) {
    CleanupCompaction();
  }
  ThreadStatusUtil::ResetThreadStatus();
}

void CompactionJob::ReportStartedCompaction(Compaction* compaction) {
  const auto* cfd = compact_->compaction->column_family_data();
  ThreadStatusUtil::SetColumnFamily(cfd, cfd->ioptions()->env,
                                    db_options_.enable_thread_tracking);

  ThreadStatusUtil::SetThreadOperationProperty(ThreadStatus::COMPACTION_JOB_ID,
                                               job_id_);

  ThreadStatusUtil::SetThreadOperationProperty(
      ThreadStatus::COMPACTION_INPUT_OUTPUT_LEVEL,
      (static_cast<uint64_t>(compact_->compaction->start_level()) << 32) +
          compact_->compaction->output_level());

  // In the current design, a CompactionJob is always created
  // for non-trivial compaction.
  assert(compaction->IsTrivialMove() == false ||
         compaction->is_manual_compaction() == true);

  ThreadStatusUtil::SetThreadOperationProperty(
      ThreadStatus::COMPACTION_PROP_FLAGS,
      compaction->is_manual_compaction() +
          (compaction->deletion_compaction() << 1));

  ThreadStatusUtil::SetThreadOperationProperty(
      ThreadStatus::COMPACTION_TOTAL_INPUT_BYTES,
      compaction->CalculateTotalInputSize());

  IOSTATS_RESET(bytes_written);
  IOSTATS_RESET(bytes_read);
  ThreadStatusUtil::SetThreadOperationProperty(
      ThreadStatus::COMPACTION_BYTES_WRITTEN, 0);
  ThreadStatusUtil::SetThreadOperationProperty(
      ThreadStatus::COMPACTION_BYTES_READ, 0);

  // Set the thread operation after operation properties
  // to ensure GetThreadList() can always show them all together.
  ThreadStatusUtil::SetThreadOperation(ThreadStatus::OP_COMPACTION);

  compaction_job_stats_->is_manual_compaction =
      compaction->is_manual_compaction();
  compaction_job_stats_->is_full_compaction = compaction->is_full_compaction();
}

void CompactionJob::Prepare() {
  AutoThreadOperationStageUpdater stage_updater(
      ThreadStatus::STAGE_COMPACTION_PREPARE);

  // Generate file_levels_ for compaction before making Iterator
  auto* c = compact_->compaction;
  ColumnFamilyData* cfd = c->column_family_data();
  assert(cfd != nullptr);
  assert(cfd->current()->storage_info()->NumLevelFiles(
             compact_->compaction->level()) > 0);

  write_hint_ = cfd->CalculateSSTWriteHint(c->output_level());
  bottommost_level_ = c->bottommost_level();

  if (c->ShouldFormSubcompactions()) {
    StopWatch sw(db_options_.clock, stats_, SUBCOMPACTION_SETUP_TIME);
    GenSubcompactionBoundaries();
  }
  if (boundaries_.size() > 1) {
    for (size_t i = 0; i <= boundaries_.size(); i++) {
      compact_->sub_compact_states.emplace_back(
          c, (i != 0) ? std::optional<Slice>(boundaries_[i - 1]) : std::nullopt,
          (i != boundaries_.size()) ? std::optional<Slice>(boundaries_[i])
                                    : std::nullopt,
          static_cast<uint32_t>(i));
      // assert to validate that boundaries don't have same user keys (without
      // timestamp part).
      assert(i == 0 || i == boundaries_.size() ||
             cfd->user_comparator()->CompareWithoutTimestamp(
                 boundaries_[i - 1], boundaries_[i]) < 0);
    }
    RecordInHistogram(stats_, NUM_SUBCOMPACTIONS_SCHEDULED,
                      compact_->sub_compact_states.size());
  } else {
    compact_->sub_compact_states.emplace_back(c, std::nullopt, std::nullopt,
                                              /*sub_job_id*/ 0);
  }

  // collect all seqno->time information from the input files which will be used
  // to encode seqno->time to the output files.
  uint64_t preserve_time_duration =
      std::max(c->immutable_options()->preserve_internal_time_seconds,
               c->immutable_options()->preclude_last_level_data_seconds);

  if (preserve_time_duration > 0) {
    // setup seqno_time_mapping_
    seqno_time_mapping_.SetMaxTimeDuration(preserve_time_duration);
    for (const auto& each_level : *c->inputs()) {
      for (const auto& fmd : each_level.files) {
        std::shared_ptr<const TableProperties> tp;
        Status s = cfd->current()->GetTableProperties(&tp, fmd, nullptr);
        if (s.ok()) {
          seqno_time_mapping_.Add(tp->seqno_to_time_mapping)
              .PermitUncheckedError();
          seqno_time_mapping_.Add(fmd->fd.smallest_seqno,
                                  fmd->oldest_ancester_time);
        }
      }
    }

    auto status = seqno_time_mapping_.Sort();
    if (!status.ok()) {
      ROCKS_LOG_WARN(db_options_.info_log,
                     "Invalid sequence number to time mapping: Status: %s",
                     status.ToString().c_str());
    }
    int64_t _current_time = 0;
    status = db_options_.clock->GetCurrentTime(&_current_time);
    if (!status.ok()) {
      ROCKS_LOG_WARN(db_options_.info_log,
                     "Failed to get current time in compaction: Status: %s",
                     status.ToString().c_str());
      // preserve all time information
      preserve_time_min_seqno_ = 0;
      preclude_last_level_min_seqno_ = 0;
    } else {
      seqno_time_mapping_.TruncateOldEntries(_current_time);
      uint64_t preserve_time =
          static_cast<uint64_t>(_current_time) > preserve_time_duration
              ? _current_time - preserve_time_duration
              : 0;
      preserve_time_min_seqno_ =
          seqno_time_mapping_.GetOldestSequenceNum(preserve_time);
      if (c->immutable_options()->preclude_last_level_data_seconds > 0) {
        uint64_t preclude_last_level_time =
            static_cast<uint64_t>(_current_time) >
                    c->immutable_options()->preclude_last_level_data_seconds
                ? _current_time -
                      c->immutable_options()->preclude_last_level_data_seconds
                : 0;
        preclude_last_level_min_seqno_ =
            seqno_time_mapping_.GetOldestSequenceNum(preclude_last_level_time);
      }
    }
  }
}

uint64_t CompactionJob::GetSubcompactionsLimit() {
  return extra_num_subcompaction_threads_reserved_ +
         std::max(
             std::uint64_t(1),
             static_cast<uint64_t>(compact_->compaction->max_subcompactions()));
}

void CompactionJob::AcquireSubcompactionResources(
    int num_extra_required_subcompactions) {
  TEST_SYNC_POINT("CompactionJob::AcquireSubcompactionResources:0");
  TEST_SYNC_POINT("CompactionJob::AcquireSubcompactionResources:1");
  int max_db_compactions =
      DBImpl::GetBGJobLimits(
          mutable_db_options_copy_.max_background_flushes,
          mutable_db_options_copy_.max_background_compactions,
          mutable_db_options_copy_.max_background_jobs,
          versions_->GetColumnFamilySet()
              ->write_controller()
              ->NeedSpeedupCompaction())
          .max_compactions;
  InstrumentedMutexLock l(db_mutex_);
  // Apply min function first since We need to compute the extra subcompaction
  // against compaction limits. And then try to reserve threads for extra
  // subcompactions. The actual number of reserved threads could be less than
  // the desired number.
  int available_bg_compactions_against_db_limit =
      std::max(max_db_compactions - *bg_compaction_scheduled_ -
                   *bg_bottom_compaction_scheduled_,
               0);
  // Reservation only supports backgrdoun threads of which the priority is
  // between BOTTOM and HIGH. Need to degrade the priority to HIGH if the
  // origin thread_pri_ is higher than that. Similar to ReleaseThreads().
  extra_num_subcompaction_threads_reserved_ =
      env_->ReserveThreads(std::min(num_extra_required_subcompactions,
                                    available_bg_compactions_against_db_limit),
                           std::min(thread_pri_, Env::Priority::HIGH));

  // Update bg_compaction_scheduled_ or bg_bottom_compaction_scheduled_
  // depending on if this compaction has the bottommost priority
  if (thread_pri_ == Env::Priority::BOTTOM) {
    *bg_bottom_compaction_scheduled_ +=
        extra_num_subcompaction_threads_reserved_;
  } else {
    *bg_compaction_scheduled_ += extra_num_subcompaction_threads_reserved_;
  }
}

void CompactionJob::ShrinkSubcompactionResources(uint64_t num_extra_resources) {
  // Do nothing when we have zero resources to shrink
  if (num_extra_resources == 0) return;
  db_mutex_->Lock();
  // We cannot release threads more than what we reserved before
  int extra_num_subcompaction_threads_released = env_->ReleaseThreads(
      (int)num_extra_resources, std::min(thread_pri_, Env::Priority::HIGH));
  // Update the number of reserved threads and the number of background
  // scheduled compactions for this compaction job
  extra_num_subcompaction_threads_reserved_ -=
      extra_num_subcompaction_threads_released;
  // TODO (zichen): design a test case with new subcompaction partitioning
  // when the number of actual partitions is less than the number of planned
  // partitions
  assert(extra_num_subcompaction_threads_released == (int)num_extra_resources);
  // Update bg_compaction_scheduled_ or bg_bottom_compaction_scheduled_
  // depending on if this compaction has the bottommost priority
  if (thread_pri_ == Env::Priority::BOTTOM) {
    *bg_bottom_compaction_scheduled_ -=
        extra_num_subcompaction_threads_released;
  } else {
    *bg_compaction_scheduled_ -= extra_num_subcompaction_threads_released;
  }
  db_mutex_->Unlock();
  TEST_SYNC_POINT("CompactionJob::ShrinkSubcompactionResources:0");
}

void CompactionJob::ReleaseSubcompactionResources() {
  if (extra_num_subcompaction_threads_reserved_ == 0) {
    return;
  }
  {
    InstrumentedMutexLock l(db_mutex_);
    // The number of reserved threads becomes larger than 0 only if the
    // compaction prioity is round robin and there is no sufficient
    // sub-compactions available

    // The scheduled compaction must be no less than 1 + extra number
    // subcompactions using acquired resources since this compaction job has not
    // finished yet
    assert(*bg_bottom_compaction_scheduled_ >=
               1 + extra_num_subcompaction_threads_reserved_ ||
           *bg_compaction_scheduled_ >=
               1 + extra_num_subcompaction_threads_reserved_);
  }
  ShrinkSubcompactionResources(extra_num_subcompaction_threads_reserved_);
}

struct RangeWithSize {
  Range range;
  uint64_t size;

  RangeWithSize(const Slice& a, const Slice& b, uint64_t s = 0)
      : range(a, b), size(s) {}
};

void CompactionJob::GenSubcompactionBoundaries() {
  // The goal is to find some boundary keys so that we can evenly partition
  // the compaction input data into max_subcompactions ranges.
  // For every input file, we ask TableReader to estimate 128 anchor points
  // that evenly partition the input file into 128 ranges and the range
  // sizes. This can be calculated by scanning index blocks of the file.
  // Once we have the anchor points for all the input files, we merge them
  // together and try to find keys dividing ranges evenly.
  // For example, if we have two input files, and each returns following
  // ranges:
  //   File1: (a1, 1000), (b1, 1200), (c1, 1100)
  //   File2: (a2, 1100), (b2, 1000), (c2, 1000)
  // We total sort the keys to following:
  //  (a1, 1000), (a2, 1100), (b1, 1200), (b2, 1000), (c1, 1100), (c2, 1000)
  // We calculate the total size by adding up all ranges' size, which is 6400.
  // If we would like to partition into 2 subcompactions, the target of the
  // range size is 3200. Based on the size, we take "b1" as the partition key
  // since the first three ranges would hit 3200.
  //
  // Note that the ranges are actually overlapping. For example, in the example
  // above, the range ending with "b1" is overlapping with the range ending with
  // "b2". So the size 1000+1100+1200 is an underestimation of data size up to
  // "b1". In extreme cases where we only compact N L0 files, a range can
  // overlap with N-1 other ranges. Since we requested a relatively large number
  // (128) of ranges from each input files, even N range overlapping would
  // cause relatively small inaccuracy.

  auto* c = compact_->compaction;
  if (c->max_subcompactions() <= 1 &&
      !(c->immutable_options()->compaction_pri == kRoundRobin &&
        c->immutable_options()->compaction_style == kCompactionStyleLevel)) {
    return;
  }
  auto* cfd = c->column_family_data();
  const Comparator* cfd_comparator = cfd->user_comparator();
  const InternalKeyComparator& icomp = cfd->internal_comparator();

  auto* v = compact_->compaction->input_version();
  int base_level = v->storage_info()->base_level();
  InstrumentedMutexUnlock unlock_guard(db_mutex_);

  uint64_t total_size = 0;
  std::vector<TableReader::Anchor> all_anchors;
  int start_lvl = c->start_level();
  int out_lvl = c->output_level();

  for (size_t lvl_idx = 0; lvl_idx < c->num_input_levels(); lvl_idx++) {
    int lvl = c->level(lvl_idx);
    if (lvl >= start_lvl && lvl <= out_lvl) {
      const LevelFilesBrief* flevel = c->input_levels(lvl_idx);
      size_t num_files = flevel->num_files;

      if (num_files == 0) {
        continue;
      }

      for (size_t i = 0; i < num_files; i++) {
        FileMetaData* f = flevel->files[i].file_metadata;
        std::vector<TableReader::Anchor> my_anchors;
        Status s = cfd->table_cache()->ApproximateKeyAnchors(
            ReadOptions(), icomp, *f, my_anchors);
        if (!s.ok() || my_anchors.empty()) {
          my_anchors.emplace_back(f->largest.user_key(), f->fd.GetFileSize());
        }
        for (auto& ac : my_anchors) {
          // Can be optimize to avoid this loop.
          total_size += ac.range_size;
        }

        all_anchors.insert(all_anchors.end(), my_anchors.begin(),
                           my_anchors.end());
      }
    }
  }
  // Here we total sort all the anchor points across all files and go through
  // them in the sorted order to find partitioning boundaries.
  // Not the most efficient implementation. A much more efficient algorithm
  // probably exists. But they are more complex. If performance turns out to
  // be a problem, we can optimize.
  std::sort(
      all_anchors.begin(), all_anchors.end(),
      [cfd_comparator](TableReader::Anchor& a, TableReader::Anchor& b) -> bool {
        return cfd_comparator->CompareWithoutTimestamp(a.user_key, b.user_key) <
               0;
      });

  // Remove duplicated entries from boundaries.
  all_anchors.erase(
      std::unique(all_anchors.begin(), all_anchors.end(),
                  [cfd_comparator](TableReader::Anchor& a,
                                   TableReader::Anchor& b) -> bool {
                    return cfd_comparator->CompareWithoutTimestamp(
                               a.user_key, b.user_key) == 0;
                  }),
      all_anchors.end());

  // Get the number of planned subcompactions, may update reserve threads
  // and update extra_num_subcompaction_threads_reserved_ for round-robin
  uint64_t num_planned_subcompactions;
  if (c->immutable_options()->compaction_pri == kRoundRobin &&
      c->immutable_options()->compaction_style == kCompactionStyleLevel) {
    // For round-robin compaction prioity, we need to employ more
    // subcompactions (may exceed the max_subcompaction limit). The extra
    // subcompactions will be executed using reserved threads and taken into
    // account bg_compaction_scheduled or bg_bottom_compaction_scheduled.

    // Initialized by the number of input files
    num_planned_subcompactions = static_cast<uint64_t>(c->num_input_files(0));
    uint64_t max_subcompactions_limit = GetSubcompactionsLimit();
    if (max_subcompactions_limit < num_planned_subcompactions) {
      // Assert two pointers are not empty so that we can use extra
      // subcompactions against db compaction limits
      assert(bg_bottom_compaction_scheduled_ != nullptr);
      assert(bg_compaction_scheduled_ != nullptr);
      // Reserve resources when max_subcompaction is not sufficient
      AcquireSubcompactionResources(
          (int)(num_planned_subcompactions - max_subcompactions_limit));
      // Subcompactions limit changes after acquiring additional resources.
      // Need to call GetSubcompactionsLimit() again to update the number
      // of planned subcompactions
      num_planned_subcompactions =
          std::min(num_planned_subcompactions, GetSubcompactionsLimit());
    } else {
      num_planned_subcompactions = max_subcompactions_limit;
    }
  } else {
    num_planned_subcompactions = GetSubcompactionsLimit();
  }

  TEST_SYNC_POINT_CALLBACK("CompactionJob::GenSubcompactionBoundaries:0",
                           &num_planned_subcompactions);
  if (num_planned_subcompactions == 1) return;

  // Group the ranges into subcompactions
  uint64_t target_range_size = std::max(
      total_size / num_planned_subcompactions,
      MaxFileSizeForLevel(
          *(c->mutable_cf_options()), out_lvl,
          c->immutable_options()->compaction_style, base_level,
          c->immutable_options()->level_compaction_dynamic_level_bytes));

  if (target_range_size >= total_size) {
    return;
  }

  uint64_t next_threshold = target_range_size;
  uint64_t cumulative_size = 0;
  uint64_t num_actual_subcompactions = 1U;
  for (TableReader::Anchor& anchor : all_anchors) {
    cumulative_size += anchor.range_size;
    if (cumulative_size > next_threshold) {
      next_threshold += target_range_size;
      num_actual_subcompactions++;
      boundaries_.push_back(anchor.user_key);
    }
    if (num_actual_subcompactions == num_planned_subcompactions) {
      break;
    }
  }
  TEST_SYNC_POINT_CALLBACK("CompactionJob::GenSubcompactionBoundaries:1",
                           &num_actual_subcompactions);
  // Shrink extra subcompactions resources when extra resrouces are acquired
  ShrinkSubcompactionResources(
      std::min((int)(num_planned_subcompactions - num_actual_subcompactions),
               extra_num_subcompaction_threads_reserved_));
}

Status CompactionJob::Run() {
  AutoThreadOperationStageUpdater stage_updater(
      ThreadStatus::STAGE_COMPACTION_RUN);
  TEST_SYNC_POINT("CompactionJob::Run():Start");
  log_buffer_->FlushBufferToLog();
  LogCompaction();

  const size_t num_threads = compact_->sub_compact_states.size();
  assert(num_threads > 0);
  const uint64_t start_micros = db_options_.clock->NowMicros();

  // Launch a thread for each of subcompactions 1...num_threads-1
  std::function<void(SubcompactionState*)> sub_compact_in_thread =
      [this](SubcompactionState* sub_compact) {
        auto cleanupGuard = MakeThreadCleanupScopeGuard();
        this->ProcessKeyValueCompaction(sub_compact);
      };
  std::vector<port::Thread> thread_pool;
  thread_pool.reserve(num_threads - 1);
  for (size_t i = 1; i < compact_->sub_compact_states.size(); i++) {
    thread_pool.emplace_back(sub_compact_in_thread,
                             &compact_->sub_compact_states[i]);
  }

  // Always schedule the first subcompaction (whether or not there are also
  // others) in the current thread to be efficient with resources
  ProcessKeyValueCompaction(&compact_->sub_compact_states[0]);

  // Wait for all other threads (if there are any) to finish execution
  for (auto& thread : thread_pool) {
    thread.join();
  }

  compaction_stats_.SetMicros(db_options_.clock->NowMicros() - start_micros);

  for (auto& state : compact_->sub_compact_states) {
    compaction_stats_.AddCpuMicros(state.compaction_job_stats.cpu_micros);
    state.RemoveLastEmptyOutput();
  }

  RecordTimeToHistogram(stats_, COMPACTION_TIME,
                        compaction_stats_.stats.micros);
  RecordTimeToHistogram(stats_, COMPACTION_CPU_TIME,
                        compaction_stats_.stats.cpu_micros);

  TEST_SYNC_POINT("CompactionJob::Run:BeforeVerify");

  // Check if any thread encountered an error during execution
  Status status;
  IOStatus io_s;
  bool wrote_new_blob_files = false;

  for (const auto& state : compact_->sub_compact_states) {
    if (!state.status.ok()) {
      status = state.status;
      io_s = state.io_status;
      break;
    }

    if (state.Current().HasBlobFileAdditions()) {
      wrote_new_blob_files = true;
    }
  }

  if (io_status_.ok()) {
    io_status_ = io_s;
  }
  if (status.ok()) {
    constexpr IODebugContext* dbg = nullptr;

    if (output_directory_) {
      io_s = output_directory_->FsyncWithDirOptions(
          IOOptions(), dbg,
          DirFsyncOptions(DirFsyncOptions::FsyncReason::kNewFileSynced));
    }

    if (io_s.ok() && wrote_new_blob_files && blob_output_directory_ &&
        blob_output_directory_ != output_directory_) {
      io_s = blob_output_directory_->FsyncWithDirOptions(
          IOOptions(), dbg,
          DirFsyncOptions(DirFsyncOptions::FsyncReason::kNewFileSynced));
    }
  }
  if (io_status_.ok()) {
    io_status_ = io_s;
  }
  if (status.ok()) {
    status = io_s;
  }
  if (status.ok()) {
    thread_pool.clear();
    std::vector<const CompactionOutputs::Output*> files_output;
    for (const auto& state : compact_->sub_compact_states) {
      for (const auto& output : state.GetOutputs()) {
        files_output.emplace_back(&output);
      }
    }
    ColumnFamilyData* cfd = compact_->compaction->column_family_data();
    auto& prefix_extractor =
        compact_->compaction->mutable_cf_options()->prefix_extractor;
    std::atomic<size_t> next_file_idx(0);
    auto verify_table = [&](Status& output_status) {
      while (true) {
        size_t file_idx = next_file_idx.fetch_add(1);
        if (file_idx >= files_output.size()) {
          break;
        }
        // Verify that the table is usable
        // We set for_compaction to false and don't
        // OptimizeForCompactionTableRead here because this is a special case
        // after we finish the table building No matter whether
        // use_direct_io_for_flush_and_compaction is true, we will regard this
        // verification as user reads since the goal is to cache it here for
        // further user reads
        ReadOptions read_options;
        InternalIterator* iter = cfd->table_cache()->NewIterator(
            read_options, file_options_, cfd->internal_comparator(),
            files_output[file_idx]->meta, /*range_del_agg=*/nullptr,
            prefix_extractor,
            /*table_reader_ptr=*/nullptr,
            cfd->internal_stats()->GetFileReadHist(
                compact_->compaction->output_level()),
            TableReaderCaller::kCompactionRefill, /*arena=*/nullptr,
            /*skip_filters=*/false, compact_->compaction->output_level(),
            MaxFileSizeForL0MetaPin(
                *compact_->compaction->mutable_cf_options()),
            /*smallest_compaction_key=*/nullptr,
            /*largest_compaction_key=*/nullptr,
            /*allow_unprepared_value=*/false);
        auto s = iter->status();

        if (s.ok() && paranoid_file_checks_) {
          OutputValidator validator(cfd->internal_comparator(),
                                    /*_enable_order_check=*/true,
                                    /*_enable_hash=*/true);
          for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
            s = validator.Add(iter->key(), iter->value());
            if (!s.ok()) {
              break;
            }
          }
          if (s.ok()) {
            s = iter->status();
          }
          if (s.ok() &&
              !validator.CompareValidator(files_output[file_idx]->validator)) {
            s = Status::Corruption("Paranoid checksums do not match");
          }
        }

        delete iter;

        if (!s.ok()) {
          output_status = s;
          break;
        }
      }
    };
    auto verify_table_in_thread = [&](Status& output_status) {
      auto cleanupGuard = MakeThreadCleanupScopeGuard();
      verify_table(output_status);
    };
    for (size_t i = 1; i < compact_->sub_compact_states.size(); i++) {
      thread_pool.emplace_back(
          verify_table_in_thread,
          std::ref(compact_->sub_compact_states[i].status));
    }
    verify_table(compact_->sub_compact_states[0].status);
    for (auto& thread : thread_pool) {
      thread.join();
    }

    for (const auto& state : compact_->sub_compact_states) {
      if (!state.status.ok()) {
        status = state.status;
        break;
      }
    }
  }

  ReleaseSubcompactionResources();
  TEST_SYNC_POINT("CompactionJob::ReleaseSubcompactionResources:0");
  TEST_SYNC_POINT("CompactionJob::ReleaseSubcompactionResources:1");

  TablePropertiesCollection tp;
  for (const auto& state : compact_->sub_compact_states) {
    for (const auto& output : state.GetOutputs()) {
      auto fn =
          TableFileName(state.compaction->immutable_options()->cf_paths,
                        output.meta.fd.GetNumber(), output.meta.fd.GetPathId());
      tp[fn] = output.table_properties;
    }
  }
  compact_->compaction->SetOutputTableProperties(std::move(tp));

  // Finish up all book-keeping to unify the subcompaction results
  compact_->AggregateCompactionStats(compaction_stats_, *compaction_job_stats_);
  UpdateCompactionStats();

  RecordCompactionIOStats();
  LogFlush(db_options_.info_log);
  TEST_SYNC_POINT("CompactionJob::Run():End");

  compact_->status = status;
  return status;
}

Status CompactionJob::Install(const MutableCFOptions& mutable_cf_options) {
  assert(compact_);

  AutoThreadOperationStageUpdater stage_updater(
      ThreadStatus::STAGE_COMPACTION_INSTALL);
  db_mutex_->AssertHeld();
  Status status = compact_->status;

  ColumnFamilyData* cfd = compact_->compaction->column_family_data();
  assert(cfd);

  int output_level = compact_->compaction->output_level();
  cfd->internal_stats()->AddCompactionStats(output_level, thread_pri_,
                                            compaction_stats_);

  // Keep Delta file-reference installation atomic with the compaction edit.
  TEST_SYNC_POINT_CALLBACK("CompactionJob::GDCT:BeforeInstallResults",
                           &status);

  if (status.ok()) {
    status = InstallCompactionResults(mutable_cf_options);
  }
  if (!versions_->io_status().ok()) {
    io_status_ = versions_->io_status();
  }

  VersionStorageInfo::LevelSummaryStorage tmp;
  auto vstorage = cfd->current()->storage_info();
  const auto& stats = compaction_stats_.stats;

  double read_write_amp = 0.0;
  double write_amp = 0.0;
  double bytes_read_per_sec = 0;
  double bytes_written_per_sec = 0;

  const uint64_t bytes_read_non_output_and_blob =
      stats.bytes_read_non_output_levels + stats.bytes_read_blob;
  const uint64_t bytes_read_all =
      stats.bytes_read_output_level + bytes_read_non_output_and_blob;
  const uint64_t bytes_written_all =
      stats.bytes_written + stats.bytes_written_blob;

  if (bytes_read_non_output_and_blob > 0) {
    read_write_amp = (bytes_written_all + bytes_read_all) /
                     static_cast<double>(bytes_read_non_output_and_blob);
    write_amp =
        bytes_written_all / static_cast<double>(bytes_read_non_output_and_blob);
  }
  if (stats.micros > 0) {
    bytes_read_per_sec = bytes_read_all / static_cast<double>(stats.micros);
    bytes_written_per_sec =
        bytes_written_all / static_cast<double>(stats.micros);
  }

  const std::string& column_family_name = cfd->GetName();

  constexpr double kMB = 1048576.0;

  ROCKS_LOG_BUFFER(
      log_buffer_,
      "[%s] compacted to: %s, MB/sec: %.1f rd, %.1f wr, level %d, "
      "files in(%d, %d) out(%d +%d blob) "
      "MB in(%.1f, %.1f +%.1f blob) out(%.1f +%.1f blob), "
      "read-write-amplify(%.1f) write-amplify(%.1f) %s, records in: %" PRIu64
      ", records dropped: %" PRIu64 " output_compression: %s\n",
      column_family_name.c_str(), vstorage->LevelSummary(&tmp),
      bytes_read_per_sec, bytes_written_per_sec,
      compact_->compaction->output_level(),
      stats.num_input_files_in_non_output_levels,
      stats.num_input_files_in_output_level, stats.num_output_files,
      stats.num_output_files_blob, stats.bytes_read_non_output_levels / kMB,
      stats.bytes_read_output_level / kMB, stats.bytes_read_blob / kMB,
      stats.bytes_written / kMB, stats.bytes_written_blob / kMB, read_write_amp,
      write_amp, status.ToString().c_str(), stats.num_input_records,
      stats.num_dropped_records,
      CompressionTypeToString(compact_->compaction->output_compression())
          .c_str());

  const auto& blob_files = vstorage->GetBlobFiles();
  if (!blob_files.empty()) {
    assert(blob_files.front());
    assert(blob_files.back());

    ROCKS_LOG_BUFFER(
        log_buffer_,
        "[%s] Blob file summary: head=%" PRIu64 ", tail=%" PRIu64 "\n",
        column_family_name.c_str(), blob_files.front()->GetBlobFileNumber(),
        blob_files.back()->GetBlobFileNumber());
  }

  if (compaction_stats_.has_penultimate_level_output) {
    ROCKS_LOG_BUFFER(
        log_buffer_,
        "[%s] has Penultimate Level output: %" PRIu64
        ", level %d, number of files: %" PRIu64 ", number of records: %" PRIu64,
        column_family_name.c_str(),
        compaction_stats_.penultimate_level_stats.bytes_written,
        compact_->compaction->GetPenultimateLevel(),
        compaction_stats_.penultimate_level_stats.num_output_files,
        compaction_stats_.penultimate_level_stats.num_output_records);
  }

  UpdateCompactionJobStats(stats);

  auto stream = event_logger_->LogToBuffer(log_buffer_, 8192);
  stream << "job" << job_id_ << "event"
         << "compaction_finished"
         << "compaction_time_micros" << stats.micros
         << "compaction_time_cpu_micros" << stats.cpu_micros << "output_level"
         << compact_->compaction->output_level() << "num_output_files"
         << stats.num_output_files << "total_output_size"
         << stats.bytes_written;

  if (stats.num_output_files_blob > 0) {
    stream << "num_blob_output_files" << stats.num_output_files_blob
           << "total_blob_output_size" << stats.bytes_written_blob;
  }

  stream << "num_input_records" << stats.num_input_records
         << "num_output_records" << stats.num_output_records
         << "num_subcompactions" << compact_->sub_compact_states.size()
         << "output_compression"
         << CompressionTypeToString(compact_->compaction->output_compression());

  stream << "num_single_delete_mismatches"
         << compaction_job_stats_->num_single_del_mismatch;
  stream << "num_single_delete_fallthrough"
         << compaction_job_stats_->num_single_del_fallthru;

  if (measure_io_stats_) {
    stream << "file_write_nanos" << compaction_job_stats_->file_write_nanos;
    stream << "file_range_sync_nanos"
           << compaction_job_stats_->file_range_sync_nanos;
    stream << "file_fsync_nanos" << compaction_job_stats_->file_fsync_nanos;
    stream << "file_prepare_write_nanos"
           << compaction_job_stats_->file_prepare_write_nanos;
  }

  stream << "lsm_state";
  stream.StartArray();
  for (int level = 0; level < vstorage->num_levels(); ++level) {
    stream << vstorage->NumLevelFiles(level);
  }
  stream.EndArray();

  if (!blob_files.empty()) {
    assert(blob_files.front());
    stream << "blob_file_head" << blob_files.front()->GetBlobFileNumber();

    assert(blob_files.back());
    stream << "blob_file_tail" << blob_files.back()->GetBlobFileNumber();
  }

  if (compaction_stats_.has_penultimate_level_output) {
    InternalStats::CompactionStats& pl_stats =
        compaction_stats_.penultimate_level_stats;
    stream << "penultimate_level_num_output_files" << pl_stats.num_output_files;
    stream << "penultimate_level_bytes_written" << pl_stats.bytes_written;
    stream << "penultimate_level_num_output_records"
           << pl_stats.num_output_records;
    stream << "penultimate_level_num_output_files_blob"
           << pl_stats.num_output_files_blob;
    stream << "penultimate_level_bytes_written_blob"
           << pl_stats.bytes_written_blob;
  }

  CleanupCompaction();
  return status;
}

void CompactionJob::NotifyOnSubcompactionBegin(
    SubcompactionState* sub_compact) {
  Compaction* c = compact_->compaction;

  if (db_options_.listeners.empty()) {
    return;
  }
  if (shutting_down_->load(std::memory_order_acquire)) {
    return;
  }
  if (c->is_manual_compaction() &&
      manual_compaction_canceled_.load(std::memory_order_acquire)) {
    return;
  }

  sub_compact->notify_on_subcompaction_completion = true;

  SubcompactionJobInfo info{};
  sub_compact->BuildSubcompactionJobInfo(info);
  info.job_id = static_cast<int>(job_id_);
  info.thread_id = env_->GetThreadID();

  for (const auto& listener : db_options_.listeners) {
    listener->OnSubcompactionBegin(info);
  }
  info.status.PermitUncheckedError();
}

void CompactionJob::NotifyOnSubcompactionCompleted(
    SubcompactionState* sub_compact) {
  if (db_options_.listeners.empty()) {
    return;
  }
  if (shutting_down_->load(std::memory_order_acquire)) {
    return;
  }

  if (sub_compact->notify_on_subcompaction_completion == false) {
    return;
  }

  SubcompactionJobInfo info{};
  sub_compact->BuildSubcompactionJobInfo(info);
  info.job_id = static_cast<int>(job_id_);
  info.thread_id = env_->GetThreadID();

  for (const auto& listener : db_options_.listeners) {
    listener->OnSubcompactionCompleted(info);
  }
}

bool CompactionJob::TryProcessHashBlockRoutingCompaction(
    SubcompactionState* sub_compact, uint64_t prev_cpu_micros) {
  assert(sub_compact != nullptr);
  const Compaction* compaction = sub_compact->compaction;
  assert(compaction != nullptr);
  ColumnFamilyData* cfd = compaction->column_family_data();
  assert(cfd != nullptr);

  auto reject = [&](const char* reason) {
    (void)reason;
    return false;
  };

  if (compaction->compaction_reason() != CompactionReason::kHashCompaction ||
      !UsesHashCompaction(cfd)) {
    return false;
  }
  if (sub_compact->start.has_value() || sub_compact->end.has_value()) {
    return reject("subcompaction-boundary");
  }
  if (cfd->ioptions()->compaction_filter != nullptr ||
      cfd->ioptions()->compaction_filter_factory != nullptr ||
      cfd->ioptions()->merge_operator != nullptr ||
      cfd->user_comparator()->timestamp_size() != 0 || !trim_ts_.empty() ||
      compaction->DoesInputReferenceBlobFiles()) {
    return reject("unsupported-cf-feature");
  }
  if (snapshot_checker_ != nullptr) {
    return reject("snapshot-checker");
  }
  if (cfd->table_cache() == nullptr ||
      !cfd->table_cache()->IsBlockBasedTableFactory()) {
    return reject("non-block-based-table");
  }

  const uint32_t fanout = cfd->ioptions()->hash_fanout;
  if (!HashTreeRouting::IsValidFanout(fanout)) {
    return reject("invalid-fanout");
  }
  const uint32_t input_logical_level = compaction->hash_input_logical_level();
  const uint32_t bottom_logical_level =
      static_cast<uint32_t>(std::max(0, cfd->ioptions()->num_levels - 1));
  if (input_logical_level + 1 > bottom_logical_level) {
    return reject("bottom-self-compaction");
  }
  const uint32_t output_logical_level = input_logical_level + 1;
  const bool is_scatter = compaction->is_hash_scatter_compaction();
  const bool is_penultimate =
      !is_scatter && compaction->is_hash_level_compaction() &&
      input_logical_level + 1 == bottom_logical_level;
  if (!is_scatter && !is_penultimate) {
    return reject("not-scatter-or-penultimate");
  }
  if (is_scatter && input_logical_level + 1 >= bottom_logical_level) {
    return reject("scatter-targets-bottom");
  }
  if (compaction->hash_target_partition_ids().size() != fanout ||
      compaction->num_input_levels() != 1) {
    return reject("shape-targets-or-input-levels");
  }
  if (is_scatter && compaction->num_input_files(0) != fanout) {
    return reject("scatter-input-count");
  }

  const auto* input_files = compaction->inputs(0);
  if (input_files == nullptr) {
    return reject("missing-input-files");
  }
  bool have_source_partition = false;
  uint32_t source_partition_id = 0;
  uint32_t source_file_count = 0;
  for (FileMetaData* file : *input_files) {
    if (file == nullptr || file->num_range_deletions != 0 ||
        file->compensated_range_deletion_size != 0 ||
        !HashKeyAdapter::IsValidStoredUserKey(file->smallest.user_key()) ||
        !HashKeyAdapter::IsValidStoredUserKey(file->largest.user_key())) {
      return reject("unsupported-file-metadata");
    }

    if (file->logical_level == input_logical_level) {
      const uint32_t smallest_partition = HashTreeRouting::GlobalPartitionIndex(
          fanout, input_logical_level,
          HashKeyAdapter::ExtractHashValue(file->smallest.user_key()));
      const uint32_t largest_partition = HashTreeRouting::GlobalPartitionIndex(
          fanout, input_logical_level,
          HashKeyAdapter::ExtractHashValue(file->largest.user_key()));
      if (smallest_partition != largest_partition) {
        return reject("input-file-crosses-source-partition");
      }
      if (!have_source_partition) {
        source_partition_id = smallest_partition;
        have_source_partition = true;
      } else if (source_partition_id != smallest_partition) {
        return reject("mixed-source-partitions");
      }
      ++source_file_count;
      continue;
    }

    if (!is_penultimate || file->logical_level != bottom_logical_level) {
      return reject("unexpected-input-logical-level");
    }
    const uint32_t smallest_partition = HashTreeRouting::GlobalPartitionIndex(
        fanout, bottom_logical_level,
        HashKeyAdapter::ExtractHashValue(file->smallest.user_key()));
    const uint32_t largest_partition = HashTreeRouting::GlobalPartitionIndex(
        fanout, bottom_logical_level,
        HashKeyAdapter::ExtractHashValue(file->largest.user_key()));
    if (smallest_partition != largest_partition) {
      return reject("bottom-file-crosses-partition");
    }
  }
  if (!have_source_partition || source_file_count != fanout) {
    return reject("source-shape");
  }

  ReadOptions read_options;
  read_options.verify_checksums = true;
  read_options.fill_cache = false;
  read_options.rate_limiter_priority = GetRateLimiterPriority();
  read_options.total_order_seek = true;
  read_options.ioType = static_cast<uint8_t>(rocksdb::IOType::kData);

  std::vector<HashBlockRoutingInputFile> inputs;
  inputs.reserve(input_files->size());
  const auto& prefix_extractor =
      compaction->mutable_cf_options()->prefix_extractor;
  for (FileMetaData* file : *input_files) {
    inputs.emplace_back();
    Status s = OpenHashBlockRoutingTable(cfd, file_options_for_read_,
                                         read_options, file, prefix_extractor,
                                         &inputs.back());
    if (!s.ok()) {
      return reject("open-table-failed");
    }
    inputs.back().is_source_file = file->logical_level == input_logical_level;
  }

  std::vector<HashBlockRoutingChildPlan> children;
  children.reserve(compaction->hash_target_partition_ids().size());
  std::unordered_map<uint32_t, size_t> child_index;
  for (uint32_t partition_id : compaction->hash_target_partition_ids()) {
    if (HashTreeRouting::PartitionLevel(partition_id) !=
        output_logical_level) {
      return reject("target-level-mismatch");
    }
    child_index.emplace(partition_id, children.size());
    HashBlockRoutingChildPlan child;
    child.partition_id = partition_id;
    children.emplace_back(std::move(child));
  }
  if (child_index.size() != children.size()) {
    return reject("duplicate-target-partitions");
  }

  Status plan_status = PopulateHashBlockRoutingPlan(
      read_options, fanout, output_logical_level, cfd->internal_comparator(),
      &inputs, &child_index, &children);
  if (!plan_status.ok()) {
    return reject("plan-failed");
  }

  NotifyOnSubcompactionBegin(sub_compact);
  sub_compact->hash_filter_delta = std::make_shared<HashFilterDelta>();
  const VersionStorageInfo* input_storage_info =
      compaction->input_version()->storage_info();
  if (input_storage_info == nullptr) {
    sub_compact->status = Status::Corruption(
        "hash block routing missing input version storage info");
    NotifyOnSubcompactionCompleted(sub_compact);
    return true;
  }
  const uint32_t compacted_file_count = source_file_count;
  const Slice empty_next_key;
  const bool can_elide_bottom_deletions =
      is_penultimate && !compaction->immutable_options()->allow_ingest_behind;
  const bool visible_at_tip = existing_snapshots_.empty();
  const SequenceNumber earliest_snapshot =
      visible_at_tip ? kMaxSequenceNumber : existing_snapshots_.front();

  struct HashBlockRoutingChildResult {
    std::unique_ptr<SubcompactionState> state;
    CompactionIterationStats cleanup_stats;
    Status status;
  };

  std::vector<HashBlockRoutingChildResult> child_results(children.size());
  for (auto& result : child_results) {
    result.state = std::make_unique<SubcompactionState>(
        compact_->compaction, std::nullopt, std::nullopt,
        sub_compact->sub_job_id);
    result.state->hash_filter_delta = std::make_shared<HashFilterDelta>();
  }

  auto process_child = [&](const size_t child_pos) {
    auto cleanup_guard = MakeThreadCleanupScopeGuard();
    HashBlockRoutingChildResult& result = child_results[child_pos];
    SubcompactionState* child_state = result.state.get();
    CompactionOutputs& outputs = child_state->Current();
    const HashBlockRoutingChildPlan& child = children[child_pos];
    HashPathLocationCache hash_path_location_cache(*input_storage_info);
    const auto input_filter_state =
        compaction->input_version()->hash_filter_state();
    const auto source_filter_view =
        input_filter_state == nullptr
            ? HashFilterVersionState::ImmutablePartitionLookupView{}
            : input_filter_state->GetImmutablePartitionLookupView(
                  source_partition_id);
    const size_t metadata_reserve = EstimateHashBlockRoutingChildKeys(child);
    if (child_state->hash_filter_delta != nullptr) {
      child_state->hash_filter_delta->ReserveDeletes(source_partition_id,
                                                     metadata_reserve);
      if (output_logical_level < bottom_logical_level &&
          cfd->ioptions()->hash_cuckoo_filter_enabled) {
        child_state->hash_filter_delta->ReserveUpserts(child.partition_id,
                                                       metadata_reserve);
      }
    }

    Status status;
    if (child.segments.empty()) {
      result.status = Status::OK();
      child_state->status = Status::OK();
      return;
    }

    auto consume_key_metadata = [&](const ParsedInternalKey& ikey,
                                    const Slice& value,
                                    const uint32_t hash_value,
                                    const size_t input_index,
                                    const bool is_source_file, KSE* kse_out,
                                    bool* has_kse_out,
                                    bool* source_entry_stale_out) {
      (void)input_index;
      assert(kse_out != nullptr);
      assert(has_kse_out != nullptr);
      assert(source_entry_stale_out != nullptr);
      *has_kse_out = false;
      *source_entry_stale_out = false;
      if (is_source_file) {
        const uint64_t filter_key = HashKeyAdapter::MakeFilterKey(hash_value);
        if (auto* filter_mgr = cfd->hash_cuckoo_filter_mgr();
            filter_mgr != nullptr) {
          KSE kse;
          uint16_t source_block_ordinal = kHashInvalidBlockOrdinal;
          if (filter_mgr->LookupInFilter(
                  source_filter_view, filter_key, &kse,
                  &source_block_ordinal) == HashFilterLookupResult::kHit) {
            if (HashFilterEntryBelongsToCompactedInputs(
                    *input_storage_info, hash_value, input_logical_level,
                    compacted_file_count, kse, &hash_path_location_cache)) {
              child_state->hash_filter_delta->AddDeleteIfMatch(
                  source_partition_id, filter_key,
                  HashFilterEntry(kse, source_block_ordinal),
                  /*no_older_same_hash_route=*/true);
              *kse_out = kse;
              *has_kse_out = true;
            } else {
              *source_entry_stale_out = true;
            }
          }
        }
      }
      child_state->compaction_job_stats.num_input_records++;
      if (ikey.type == kTypeDeletion || ikey.type == kTypeSingleDeletion) {
        child_state->compaction_job_stats.num_input_deletion_records++;
      }
      child_state->compaction_job_stats.total_input_raw_key_bytes +=
          ikey.user_key.size() + kNumInternalBytes;
      child_state->compaction_job_stats.total_input_raw_value_bytes +=
          value.size();
      return Status::OK();
    };

    auto write_key = [&](const Slice& key, const Slice& value,
                         const ParsedInternalKey& ikey,
                         const uint32_t hash_value, const KSE& kse,
                         const bool has_kse,
                         const bool source_entry_stale,
                         const uint32_t child_partition_id) {
      if (!HashKeyAdapter::IsValidStoredUserKey(ikey.user_key) ||
          !IsHashBlockRoutingValueTypeSupported(ikey.type)) {
        return Status::Corruption(
            "hash block routing encountered an invalid key");
      }
      const uint32_t routed_partition = HashTreeRouting::GlobalPartitionIndex(
          fanout, output_logical_level, hash_value);
      if (routed_partition != child_partition_id) {
        return Status::Corruption("hash block routing key escaped child");
      }

      Status s = outputs.AddHashRoutingKeyValue(key, value, ikey);
      if (!s.ok()) {
        return s;
      }

      if (output_logical_level < bottom_logical_level &&
          cfd->ioptions()->hash_cuckoo_filter_enabled) {
        KSE route_kse = kse;
        const bool has_route_kse =
            has_kse || TryComputeHashCompactionOutputKSE(
                           *input_storage_info, hash_value,
                           output_logical_level, &hash_path_location_cache,
                           &route_kse);
        const uint64_t filter_key = HashKeyAdapter::MakeFilterKey(hash_value);
        uint16_t block_ordinal = kHashInvalidBlockOrdinal;
        bool route_entry_added = true;
        bool hash_collision = false;
        if (has_route_kse) {
          block_ordinal = outputs.AddHashRouteEntryForKey(
              key, child_partition_id, hash_value, route_kse.value,
              &route_entry_added, &hash_collision);
        } else {
          return Status::Corruption(
              "hash block routing output key missing route-shard KSE");
        }
        if (!source_entry_stale && route_entry_added) {
          child_state->hash_filter_delta->AddUpsert(
              child_partition_id, filter_key,
              HashFilterEntry(route_kse, block_ordinal));
        }
        if (hash_collision) {
          child_state->hash_filter_delta->RecordHashCollision(
              child_partition_id, filter_key);
        }
      }

      return Status::OK();
    };

    struct PendingKey {
      std::string key;
      std::string value;
      SequenceNumber sequence = 0;
      ValueType type = kTypeValue;
      uint32_t hash_value = 0;
      KSE kse;
      bool has_kse = false;
      bool source_entry_stale = false;
      uint32_t child_partition_id = 0;
    };

    std::vector<PendingKey> cleanup_group;
    std::vector<size_t> retained_cleanup_entries;
    size_t cleanup_group_size = 0;
    bool cleanup_group_has_single_delete = false;

    auto find_earliest_visible_snapshot =
        [&](const SequenceNumber sequence, SequenceNumber* prev_snapshot) {
          assert(prev_snapshot != nullptr);
          auto snapshots_iter = std::lower_bound(existing_snapshots_.begin(),
                                                 existing_snapshots_.end(),
                                                 sequence);
          if (snapshots_iter == existing_snapshots_.begin()) {
            *prev_snapshot = 0;
          } else {
            *prev_snapshot = *std::prev(snapshots_iter);
          }
          return snapshots_iter != existing_snapshots_.end()
                     ? *snapshots_iter
                     : kMaxSequenceNumber;
        };

    auto emit_pending_key = [&](const PendingKey& pending) {
      ParsedInternalKey pending_ikey(ExtractUserKey(Slice(pending.key)),
                                     pending.sequence, pending.type);
      return write_key(Slice(pending.key), Slice(pending.value), pending_ikey,
                       pending.hash_value, pending.kse, pending.has_kse,
                       pending.source_entry_stale,
                       pending.child_partition_id);
    };

    auto flush_cleanup_group = [&]() {
      if (cleanup_group_size == 0) {
        return Status::OK();
      }

      if (cleanup_group_has_single_delete) {
        for (size_t i = 0; i < cleanup_group_size; ++i) {
          Status s = emit_pending_key(cleanup_group[i]);
          if (!s.ok()) {
            return s;
          }
        }
        cleanup_group_size = 0;
        cleanup_group_has_single_delete = false;
        return Status::OK();
      }

      retained_cleanup_entries.clear();
      retained_cleanup_entries.reserve(cleanup_group_size);
      SequenceNumber last_snapshot = 0;
      bool have_last_snapshot = false;
      for (size_t i = 0; i < cleanup_group_size; ++i) {
        const PendingKey& pending = cleanup_group[i];
        SequenceNumber prev_snapshot = 0;
        const SequenceNumber current_snapshot =
            visible_at_tip ? earliest_snapshot
                           : find_earliest_visible_snapshot(pending.sequence,
                                                            &prev_snapshot);
        if (have_last_snapshot &&
            (last_snapshot == current_snapshot ||
             (last_snapshot > 0 && last_snapshot < current_snapshot))) {
          ++result.cleanup_stats.num_record_drop_hidden;
          ++child_state->compaction_job_stats.num_records_replaced;
          last_snapshot = current_snapshot;
          continue;
        }
        retained_cleanup_entries.push_back(i);
        last_snapshot = current_snapshot;
        have_last_snapshot = true;
      }

      for (size_t retained_pos = 0;
           retained_pos < retained_cleanup_entries.size();
           ++retained_pos) {
        const PendingKey& pending =
            cleanup_group[retained_cleanup_entries[retained_pos]];
        if (can_elide_bottom_deletions && pending.type == kTypeDeletion &&
            pending.sequence <= earliest_snapshot &&
            retained_pos + 1 == retained_cleanup_entries.size()) {
          ++result.cleanup_stats.num_record_drop_obsolete;
          ++child_state->compaction_job_stats.num_expired_deletion_records;
          continue;
        }
        Status s = emit_pending_key(pending);
        if (!s.ok()) {
          return s;
        }
      }

      cleanup_group_size = 0;
      cleanup_group_has_single_delete = false;
      return Status::OK();
    };

    auto emit_key = [&](const Slice& key, const Slice& value,
                        const uint32_t child_partition_id,
                        const size_t input_index,
                        const bool is_source_file) {
      ParsedInternalKey ikey;
      Status s = ParseInternalKey(key, &ikey, false /* log_err_key */);
      if (!s.ok()) {
        return s;
      }
      if (!HashKeyAdapter::IsValidStoredUserKey(ikey.user_key) ||
          !IsHashBlockRoutingValueTypeSupported(ikey.type)) {
        return Status::Corruption(
            "hash block routing encountered an invalid key");
      }
      const uint32_t hash_value =
          HashKeyAdapter::ExtractHashValue(ikey.user_key);
      const uint32_t routed_partition = HashTreeRouting::GlobalPartitionIndex(
          fanout, output_logical_level, hash_value);
      if (routed_partition != child_partition_id) {
        return Status::Corruption("hash block routing key escaped child");
      }

      KSE kse;
      bool has_kse = false;
      bool source_entry_stale = false;
      s = consume_key_metadata(ikey, value, hash_value, input_index,
                               is_source_file, &kse, &has_kse,
                               &source_entry_stale);
      if (!s.ok()) {
        return s;
      }

      if (cleanup_group_size != 0 &&
          !cfd->user_comparator()->EqualWithoutTimestamp(
              ExtractUserKey(Slice(cleanup_group[0].key)), ikey.user_key)) {
        s = flush_cleanup_group();
        if (!s.ok()) {
          return s;
        }
      }
      if (cleanup_group_size == cleanup_group.size()) {
        cleanup_group.emplace_back();
      }

      PendingKey& pending = cleanup_group[cleanup_group_size++];
      pending.key.assign(key.data(), key.size());
      pending.value.assign(value.data(), value.size());
      pending.sequence = ikey.sequence;
      pending.type = ikey.type;
      pending.hash_value = hash_value;
      pending.kse = kse;
      pending.has_kse = has_kse;
      pending.source_entry_stale = source_entry_stale;
      pending.child_partition_id = child_partition_id;
      cleanup_group_has_single_delete =
          cleanup_group_has_single_delete || ikey.type == kTypeSingleDeletion;
      return Status::OK();
    };

    auto emit_iterator = [&](InternalIterator* iter,
                             const uint32_t child_partition_id,
                             const size_t input_index,
                             const bool is_source_file) {
      assert(iter != nullptr);
      for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
        Status s = emit_key(iter->key(), iter->value(), child_partition_id,
                            input_index, is_source_file);
        if (!s.ok()) {
          return s;
        }
        if (manual_compaction_canceled_.load(std::memory_order_relaxed)) {
          return Status::Incomplete(Status::SubCode::kManualCompactionPaused);
        }
        if (shutting_down_->load(std::memory_order_relaxed)) {
          return Status::ShutdownInProgress("Database shutdown");
        }
      }
      return iter->status();
    };

    auto emit_segment = [&](const HashBlockRoutingSegment& segment,
                            const uint32_t child_partition_id) {
      Status iter_status;
      std::unique_ptr<InternalIterator> iter =
          NewHashBlockRoutingSegmentIterator(segment, inputs, read_options,
                                             &cfd->internal_comparator(),
                                             &iter_status);
      if (!iter_status.ok()) {
        return iter_status;
      }
      if (iter == nullptr) {
        return Status::Corruption(
            "hash block routing segment iterator missing");
      }
      return emit_iterator(iter.get(), child_partition_id, segment.input_index,
                           segment.is_source_file);
    };

    auto emit_non_overlapping_segment =
        [&](const HashBlockRoutingSegment& segment,
            const uint32_t child_partition_id) {
          return emit_segment(segment, child_partition_id);
        };

    auto require_segment_bounds_exact =
        [&](const HashBlockRoutingSegment& segment) {
      if (segment.kind != HashBlockRoutingSegment::Kind::kDataBlock ||
          segment.bounds_are_exact) {
        return Status::OK();
      }
      return Status::Corruption(
          "hash block routing segment bounds are not exact");
    };

    struct HashBlockRoutingWindowSegment {
      const HashBlockRoutingSegment* segment = nullptr;
      size_t stream_index = 0;
    };
    std::vector<HashBlockRoutingMergeChild> merge_children;

    auto emit_key_level_merge_segments = [&](
                                             const std::vector<
                                                 HashBlockRoutingWindowSegment>&
                                                 window,
                                             const uint32_t child_partition_id) {
      merge_children.clear();
      merge_children.reserve(std::min<size_t>(window.size(), inputs.size()));
      for (const auto& window_segment : window) {
        if (window_segment.segment == nullptr) {
          return Status::Corruption("hash block routing window segment missing");
        }
        const HashBlockRoutingSegment& segment = *window_segment.segment;
        HashBlockRoutingMergeChild* merge_child = nullptr;
        for (auto& candidate : merge_children) {
          if (candidate.input_index == segment.input_index) {
            merge_child = &candidate;
            break;
          }
        }
        if (merge_child == nullptr) {
          HashBlockRoutingMergeChild merge_child_tmp;
          merge_child_tmp.input_index = segment.input_index;
          merge_child_tmp.is_source_file = segment.is_source_file;
          merge_children.emplace_back(std::move(merge_child_tmp));
          merge_child = &merge_children.back();
        }
        merge_child->segments.push_back(&segment);
      }

      auto open_current_segment = [&](HashBlockRoutingMergeChild* merge_child) {
        assert(merge_child != nullptr);
        merge_child->iter.reset();
        while (merge_child->segment_pos < merge_child->segments.size()) {
          const HashBlockRoutingSegment& segment =
              *merge_child->segments[merge_child->segment_pos];
          Status iter_status;
          std::unique_ptr<InternalIterator> iter =
              NewHashBlockRoutingSegmentIterator(segment, inputs, read_options,
                                                 &cfd->internal_comparator(),
                                                 &iter_status);
          if (!iter_status.ok()) {
            return iter_status;
          }
          if (iter == nullptr) {
            return Status::Corruption(
                "hash block routing segment iterator missing");
          }
          iter->SeekToFirst();
          if (!iter->Valid()) {
            Status empty_iter_status = iter->status();
            if (!empty_iter_status.ok()) {
              return empty_iter_status;
            }
            ++merge_child->segment_pos;
            continue;
          }
          merge_child->iter = std::move(iter);
          return Status::OK();
        }
        return Status::OK();
      };

      for (auto& merge_child : merge_children) {
        Status s = open_current_segment(&merge_child);
        if (!s.ok()) {
          return s;
        }
      }

      const auto& icmp = cfd->internal_comparator();
      for (;;) {
        size_t merge_child_index = merge_children.size();
        for (size_t i = 0; i < merge_children.size(); ++i) {
          const auto& candidate = merge_children[i];
          if (candidate.iter == nullptr || !candidate.iter->Valid()) {
            continue;
          }
          if (merge_child_index == merge_children.size() ||
              icmp.Compare(candidate.iter->key(),
                           merge_children[merge_child_index].iter->key()) < 0) {
            merge_child_index = i;
          }
        }
        if (merge_child_index == merge_children.size()) {
          break;
        }

        HashBlockRoutingMergeChild& merge_child =
            merge_children[merge_child_index];
        Status s = emit_key(merge_child.iter->key(),
                            merge_child.iter->value(), child_partition_id,
                            merge_child.input_index,
                            merge_child.is_source_file);
        if (!s.ok()) {
          return s;
        }
        if (manual_compaction_canceled_.load(std::memory_order_relaxed)) {
          return Status::Incomplete(Status::SubCode::kManualCompactionPaused);
        }
        if (shutting_down_->load(std::memory_order_relaxed)) {
          return Status::ShutdownInProgress("Database shutdown");
        }
        merge_child.iter->Next();
        if (merge_child.iter->Valid()) {
          continue;
        }
        s = merge_child.iter->status();
        if (!s.ok()) {
          return s;
        }
        ++merge_child.segment_pos;
        s = open_current_segment(&merge_child);
        if (!s.ok()) {
          return s;
        }
      }
      return Status::OK();
    };

    struct HashBlockRoutingChildStream {
      std::vector<const HashBlockRoutingSegment*> segments;
      size_t pos = 0;
      size_t input_index = 0;

      const HashBlockRoutingSegment* Current() const {
        return pos < segments.size() ? segments[pos] : nullptr;
      }
    };

    std::vector<HashBlockRoutingChildStream> streams;
    streams.reserve(std::min(child.segments.size(), inputs.size()));
    std::vector<size_t> input_to_stream(inputs.size(),
                                        std::numeric_limits<size_t>::max());
    for (const auto& segment : child.segments) {
      status = require_segment_bounds_exact(segment);
      if (!status.ok()) {
        break;
      }
      if (segment.input_index >= inputs.size()) {
        status = Status::Corruption("hash block routing input missing");
        break;
      }
      size_t stream_index = input_to_stream[segment.input_index];
      if (stream_index == std::numeric_limits<size_t>::max()) {
        stream_index = streams.size();
        input_to_stream[segment.input_index] = stream_index;
        HashBlockRoutingChildStream stream;
        stream.input_index = segment.input_index;
        streams.emplace_back(std::move(stream));
      }
      streams[stream_index].segments.push_back(&segment);
    }

    auto pick_min_stream = [&]() {
      const auto& icmp = cfd->internal_comparator();
      size_t min_stream = streams.size();
      for (size_t stream_index = 0; stream_index < streams.size();
           ++stream_index) {
        const HashBlockRoutingSegment* candidate =
            streams[stream_index].Current();
        if (candidate == nullptr) {
          continue;
        }
        if (min_stream == streams.size()) {
          min_stream = stream_index;
          continue;
        }
        const HashBlockRoutingSegment* current =
            streams[min_stream].Current();
        assert(current != nullptr);
        int cmp = icmp.Compare(candidate->SmallestKey(),
                               current->SmallestKey());
        if (cmp == 0) {
          cmp = icmp.Compare(candidate->LargestKey(), current->LargestKey());
        }
        if (cmp < 0) {
          min_stream = stream_index;
        }
      }
      return min_stream;
    };

    if (status.ok()) {
      status = OpenCompactionOutputFile(child_state, outputs);
    }
    if (status.ok()) {
      if (output_logical_level < bottom_logical_level) {
        outputs.ReserveHashRouteEntries(child.partition_id, metadata_reserve);
      }

      const auto& icmp = cfd->internal_comparator();
      std::vector<HashBlockRoutingWindowSegment> window;
      window.reserve(streams.size());
      std::string window_max;
      while (status.ok()) {
        const size_t first_stream = pick_min_stream();
        if (first_stream == streams.size()) {
          break;
        }

        window.clear();
        const HashBlockRoutingSegment* first =
            streams[first_stream].Current();
        assert(first != nullptr);
        window_max.assign(first->LargestKey().data(),
                          first->LargestKey().size());
        window.push_back({first, first_stream});
        ++streams[first_stream].pos;

        for (;;) {
          const size_t next_stream = pick_min_stream();
          if (next_stream == streams.size()) {
            break;
          }
          const HashBlockRoutingSegment* next =
              streams[next_stream].Current();
          assert(next != nullptr);
          if (icmp.Compare(next->SmallestKey(), Slice(window_max)) > 0) {
            break;
          }
          window.push_back({next, next_stream});
          if (icmp.Compare(next->LargestKey(), Slice(window_max)) > 0) {
            window_max.assign(next->LargestKey().data(),
                              next->LargestKey().size());
          }
          ++streams[next_stream].pos;
        }

        if (window.size() == 1) {
          status = emit_non_overlapping_segment(*window[0].segment,
                                                child.partition_id);
        } else {
          status = emit_key_level_merge_segments(window, child.partition_id);
        }
      }
    }

    if (status.ok()) {
      status = flush_cleanup_group();
    }
    if (outputs.HasBuilder()) {
      status = FinishCompactionOutputFile(status, child_state, outputs,
                                          empty_next_key, nullptr, nullptr);
    }
    child_state->status = status;
    result.status = status;
  };

  std::vector<port::Thread> child_threads;
  child_threads.reserve(children.size() > 0 ? children.size() - 1 : 0);
  for (size_t i = 1; i < children.size(); ++i) {
    child_threads.emplace_back(process_child, i);
  }
  if (!children.empty()) {
    process_child(0);
  }
  for (auto& thread : child_threads) {
    thread.join();
  }

  Status status;
  for (const auto& result : child_results) {
    if (!result.status.ok()) {
      status = result.status;
      break;
    }
  }

  if (status.ok()) {
    for (auto& result : child_results) {
      SubcompactionState* child_state = result.state.get();
      RecordDroppedKeys(result.cleanup_stats, nullptr);
      sub_compact->compaction_job_stats.Add(child_state->compaction_job_stats);
      if (sub_compact->io_status.ok()) {
        sub_compact->io_status = child_state->io_status;
      }
      if (sub_compact->hash_filter_delta && child_state->hash_filter_delta &&
          !child_state->hash_filter_delta->empty()) {
        sub_compact->hash_filter_delta->MergeFrom(
            std::move(*child_state->hash_filter_delta));
      }
      sub_compact->MergeFinishedOutputsFrom(std::move(*child_state));
    }
  } else {
    for (auto& result : child_results) {
      if (result.state != nullptr) {
        result.state->status = status;
        result.state->Cleanup(table_cache_.get());
      }
    }
  }

  if (status.ok() && cfd->IsDropped()) {
    status = Status::ColumnFamilyDropped(
        "Column family dropped during compaction");
  }
  sub_compact->compaction_job_stats.cpu_micros =
      db_options_.clock->CPUMicros() - prev_cpu_micros;
  sub_compact->status = status;

  NotifyOnSubcompactionCompleted(sub_compact);
  return true;
}

void CompactionJob::ProcessKeyValueCompaction(SubcompactionState* sub_compact) {
  assert(sub_compact);
  assert(sub_compact->compaction);

  if (db_options_.compaction_service) {
    CompactionServiceJobStatus comp_status =
        ProcessKeyValueCompactionWithCompactionService(sub_compact);
    if (comp_status == CompactionServiceJobStatus::kSuccess ||
        comp_status == CompactionServiceJobStatus::kFailure) {
      return;
    }
    // fallback to local compaction
    assert(comp_status == CompactionServiceJobStatus::kUseLocal);
  }

  uint64_t prev_cpu_micros = db_options_.clock->CPUMicros();

  if (TryProcessHashBlockRoutingCompaction(sub_compact, prev_cpu_micros)) {
    return;
  }

  ColumnFamilyData* cfd = sub_compact->compaction->column_family_data();

  // Hash compaction state
  const bool is_hash_compaction =
      sub_compact->compaction->compaction_reason() ==
          CompactionReason::kHashCompaction &&
      UsesHashCompaction(cfd);
  int output_logical_level = 0;
  uint32_t input_logical_level = 0;
  uint32_t bottom_logical_level = 0;
  uint32_t compacted_hash_input_file_count = 0;
  uint32_t hash_fanout = 0;
  const VersionStorageInfo* input_storage_info = nullptr;
  std::unique_ptr<HashPathLocationCache> hash_path_location_cache;
  if (is_hash_compaction) {
    input_logical_level = sub_compact->compaction->hash_input_logical_level();
    bottom_logical_level =
        static_cast<uint32_t>(std::max(0, cfd->ioptions()->num_levels - 1));
    output_logical_level =
        static_cast<int>(std::min(input_logical_level + 1,
                                  bottom_logical_level));
    hash_fanout = cfd->ioptions()->hash_fanout;
    input_storage_info =
        sub_compact->compaction->input_version()->storage_info();
    if (input_storage_info != nullptr) {
      hash_path_location_cache =
          std::make_unique<HashPathLocationCache>(*input_storage_info);
    }
    for (const auto* f : *sub_compact->compaction->inputs(0)) {
      if (f->logical_level == input_logical_level) {
        ++compacted_hash_input_file_count;
      }
    }
    if (cfd->hash_cuckoo_filter_mgr() &&
        output_logical_level > static_cast<int>(input_logical_level)) {
      sub_compact->hash_filter_delta = std::make_shared<HashFilterDelta>();
    }
    if (!HashTreeRouting::IsValidLevel(hash_fanout, input_logical_level) ||
        !HashTreeRouting::IsValidLevel(
            hash_fanout, static_cast<uint32_t>(output_logical_level)) ||
        !HashTreeRouting::IsValidLevel(hash_fanout, bottom_logical_level)) {
      sub_compact->status = Status::Corruption(
          "hash compaction has invalid logical-level geometry");
      return;
    }
  }

  // Create compaction filter and fail the compaction if
  // IgnoreSnapshots() = false because it is not supported anymore
  const CompactionFilter* compaction_filter =
      cfd->ioptions()->compaction_filter;
  std::unique_ptr<CompactionFilter> compaction_filter_from_factory = nullptr;
  if (compaction_filter == nullptr) {
    compaction_filter_from_factory =
        sub_compact->compaction->CreateCompactionFilter();
    compaction_filter = compaction_filter_from_factory.get();
  }
  if (compaction_filter != nullptr && !compaction_filter->IgnoreSnapshots()) {
    sub_compact->status = Status::NotSupported(
        "CompactionFilter::IgnoreSnapshots() = false is not supported "
        "anymore.");
    return;
  }

  NotifyOnSubcompactionBegin(sub_compact);

  auto range_del_agg = std::make_unique<CompactionRangeDelAggregator>(
      &cfd->internal_comparator(), existing_snapshots_, &full_history_ts_low_,
      &trim_ts_);

  // TODO: since we already use C++17, should use
  // std::optional<const Slice> instead.
  const std::optional<Slice> start = sub_compact->start;
  const std::optional<Slice> end = sub_compact->end;

  std::optional<Slice> start_without_ts;
  std::optional<Slice> end_without_ts;

  ReadOptions read_options;
  read_options.verify_checksums = true;
  read_options.fill_cache = false;
  read_options.rate_limiter_priority = GetRateLimiterPriority();
  // Compaction iterators shouldn't be confined to a single prefix.
  // Compactions use Seek() for
  // (a) concurrent compactions,
  // (b) CompactionFilter::Decision::kRemoveAndSkipUntil.
  read_options.total_order_seek = true;

  // Remove the timestamps from boundaries because boundaries created in
  // GenSubcompactionBoundaries doesn't strip away the timestamp.
  size_t ts_sz = cfd->user_comparator()->timestamp_size();
  if (start.has_value()) {
    read_options.iterate_lower_bound = &start.value();
    if (ts_sz > 0) {
      start_without_ts = StripTimestampFromUserKey(start.value(), ts_sz);
      read_options.iterate_lower_bound = &start_without_ts.value();
    }
  }
  if (end.has_value()) {
    read_options.iterate_upper_bound = &end.value();
    if (ts_sz > 0) {
      end_without_ts = StripTimestampFromUserKey(end.value(), ts_sz);
      read_options.iterate_upper_bound = &end_without_ts.value();
    }
  }

  // Although the v2 aggregator is what the level iterator(s) know about,
  // the AddTombstones calls will be propagated down to the v1 aggregator.
  std::unique_ptr<InternalIterator> raw_input(versions_->MakeInputIterator(
      read_options, sub_compact->compaction, range_del_agg.get(),
      file_options_for_read_, start, end));
  InternalIterator* input = raw_input.get();

  IterKey start_ikey;
  IterKey end_ikey;
  Slice start_slice;
  Slice end_slice;
  Slice start_user_key{};
  Slice end_user_key{};

  static constexpr char kMaxTs[] =
      "\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff";
  Slice ts_slice;
  std::string max_ts;
  if (ts_sz > 0) {
    if (ts_sz <= strlen(kMaxTs)) {
      ts_slice = Slice(kMaxTs, ts_sz);
    } else {
      max_ts = std::string(ts_sz, '\xff');
      ts_slice = Slice(max_ts);
    }
  }

  if (start.has_value()) {
    start_ikey.SetInternalKey(start.value(), kMaxSequenceNumber,
                              kValueTypeForSeek);
    if (ts_sz > 0) {
      start_ikey.UpdateInternalKey(kMaxSequenceNumber, kValueTypeForSeek,
                                   &ts_slice);
    }
    start_slice = start_ikey.GetInternalKey();
    start_user_key = start_ikey.GetUserKey();
  }
  if (end.has_value()) {
    end_ikey.SetInternalKey(end.value(), kMaxSequenceNumber, kValueTypeForSeek);
    if (ts_sz > 0) {
      end_ikey.UpdateInternalKey(kMaxSequenceNumber, kValueTypeForSeek,
                                 &ts_slice);
    }
    end_slice = end_ikey.GetInternalKey();
    end_user_key = end_ikey.GetUserKey();
  }

  std::unique_ptr<InternalIterator> clip;
  if (start.has_value() || end.has_value()) {
    clip = std::make_unique<ClippingIterator>(
        raw_input.get(), start.has_value() ? &start_slice : nullptr,
        end.has_value() ? &end_slice : nullptr, &cfd->internal_comparator());
    input = clip.get();
  }

  std::unique_ptr<InternalIterator> blob_counter;

  if (sub_compact->compaction->DoesInputReferenceBlobFiles()) {
    BlobGarbageMeter* meter = sub_compact->Current().CreateBlobGarbageMeter();
    blob_counter = std::make_unique<BlobCountingIterator>(input, meter);
    input = blob_counter.get();
  }

  std::unique_ptr<InternalIterator> trim_history_iter;
  if (ts_sz > 0 && !trim_ts_.empty()) {
    trim_history_iter = std::make_unique<HistoryTrimmingIterator>(
        input, cfd->user_comparator(), trim_ts_);
    input = trim_history_iter.get();
  }

  input->SeekToFirst();

  AutoThreadOperationStageUpdater stage_updater(
      ThreadStatus::STAGE_COMPACTION_PROCESS_KV);

  // I/O measurement variables
  PerfLevel prev_perf_level = PerfLevel::kEnableTime;
  const uint64_t kRecordStatsEvery = 1000;
  uint64_t prev_write_nanos = 0;
  uint64_t prev_fsync_nanos = 0;
  uint64_t prev_range_sync_nanos = 0;
  uint64_t prev_prepare_write_nanos = 0;
  uint64_t prev_cpu_write_nanos = 0;
  uint64_t prev_cpu_read_nanos = 0;
  if (measure_io_stats_) {
    prev_perf_level = GetPerfLevel();
    SetPerfLevel(PerfLevel::kEnableTimeAndCPUTimeExceptForMutex);
    prev_write_nanos = IOSTATS(write_nanos);
    prev_fsync_nanos = IOSTATS(fsync_nanos);
    prev_range_sync_nanos = IOSTATS(range_sync_nanos);
    prev_prepare_write_nanos = IOSTATS(prepare_write_nanos);
    prev_cpu_write_nanos = IOSTATS(cpu_write_nanos);
    prev_cpu_read_nanos = IOSTATS(cpu_read_nanos);
  }

  MergeHelper merge(
      env_, cfd->user_comparator(), cfd->ioptions()->merge_operator.get(),
      compaction_filter, db_options_.info_log.get(),
      false /* internal key corruption is expected */,
      existing_snapshots_.empty() ? 0 : existing_snapshots_.back(),
      snapshot_checker_, compact_->compaction->level(), db_options_.stats);

  const MutableCFOptions* mutable_cf_options =
      sub_compact->compaction->mutable_cf_options();
  assert(mutable_cf_options);

  std::vector<std::string> blob_file_paths;

  // TODO: BlobDB to support output_to_penultimate_level compaction, which needs
  //  2 builders, so may need to move to `CompactionOutputs`
  std::unique_ptr<BlobFileBuilder> blob_file_builder(
      (mutable_cf_options->enable_blob_files &&
       sub_compact->compaction->output_level() >=
           mutable_cf_options->blob_file_starting_level)
          ? new BlobFileBuilder(
                versions_, fs_.get(),
                sub_compact->compaction->immutable_options(),
                mutable_cf_options, &file_options_, db_id_, db_session_id_,
                job_id_, cfd->GetID(), cfd->GetName(), Env::IOPriority::IO_LOW,
                write_hint_, io_tracer_, blob_callback_,
                BlobFileCreationReason::kCompaction, &blob_file_paths,
                sub_compact->Current().GetBlobFileAdditionsPtr())
          : nullptr);

  TEST_SYNC_POINT("CompactionJob::Run():Inprogress");
  TEST_SYNC_POINT_CALLBACK(
      "CompactionJob::Run():PausingManualCompaction:1",
      reinterpret_cast<void*>(
          const_cast<std::atomic<bool>*>(&manual_compaction_canceled_)));

  const std::string* const full_history_ts_low =
      full_history_ts_low_.empty() ? nullptr : &full_history_ts_low_;
  const SequenceNumber job_snapshot_seq =
      job_context_ ? job_context_->GetJobSnapshotSequence()
                   : kMaxSequenceNumber;
  HotspotManager* hotspot_manager = db_options_.hotspot_manager.get();
  const bool enable_gdct_compaction_drop =
      hotspot_manager != nullptr &&
      hotspot_manager->IsDeltaColumnFamily(cfd->GetName());

  auto c_iter = std::make_unique<CompactionIterator>(
      input, cfd->user_comparator(), &merge, versions_->LastSequence(),
      &existing_snapshots_, earliest_write_conflict_snapshot_, job_snapshot_seq,
      snapshot_checker_, env_, ShouldReportDetailedTime(env_, stats_),
      /*expect_valid_internal_key=*/true, range_del_agg.get(),
      blob_file_builder.get(), db_options_.allow_data_in_errors,
      db_options_.enforce_single_del_contracts, manual_compaction_canceled_,
      sub_compact->compaction, compaction_filter, shutting_down_,
      db_options_.info_log, full_history_ts_low, preserve_time_min_seqno_,
      preclude_last_level_min_seqno_,
      enable_gdct_compaction_drop ? hotspot_manager : nullptr,
      enable_gdct_compaction_drop);
  c_iter->SeekToFirst();

  // Assign range delete aggregator to the target output level, which makes sure
  // it only output to single level
  sub_compact->AssignRangeDelAggregator(std::move(range_del_agg));

  const auto& c_iter_stats = c_iter->iter_stats();

  // define the open and close functions for the compaction files, which will be
  // used open/close output files when needed.
  const CompactionFileOpenFunc open_file_func =
      [this, sub_compact](CompactionOutputs& outputs) {
        return this->OpenCompactionOutputFile(sub_compact, outputs);
      };

  const CompactionFileCloseFunc close_file_func =
      [this, sub_compact, start_user_key, end_user_key](
          CompactionOutputs& outputs, const Status& status,
          const Slice& next_table_min_key) {
        return this->FinishCompactionOutputFile(
            status, sub_compact, outputs, next_table_min_key,
            sub_compact->start.has_value() ? &start_user_key : nullptr,
            sub_compact->end.has_value() ? &end_user_key : nullptr);
      };

  Status status;
  std::unordered_map<uint32_t, std::unordered_map<uint64_t, uint32_t>>
      hash_output_file_ordinals;
  const auto hash_output_file_ordinal =
      [&hash_output_file_ordinals](const uint32_t partition_id,
                                   const uint64_t file_number) {
        auto& file_ordinals = hash_output_file_ordinals[partition_id];
        const auto it = file_ordinals.find(file_number);
        if (it != file_ordinals.end()) {
          return it->second;
        }
        const uint32_t ordinal =
            static_cast<uint32_t>(file_ordinals.size());
        file_ordinals.emplace(file_number, ordinal);
        return ordinal;
      };
  TEST_SYNC_POINT_CALLBACK(
      "CompactionJob::ProcessKeyValueCompaction()::Processing",
      reinterpret_cast<void*>(
          const_cast<Compaction*>(sub_compact->compaction)));
  while (status.ok() && !cfd->IsDropped() && c_iter->Valid()) {
    // Invariant: c_iter.status() is guaranteed to be OK if c_iter->Valid()
    // returns true.
    assert(!end.has_value() || cfd->user_comparator()->Compare(
                                   c_iter->user_key(), end.value()) < 0);

    if (c_iter_stats.num_input_records % kRecordStatsEvery ==
        kRecordStatsEvery - 1) {
      RecordDroppedKeys(c_iter_stats, &sub_compact->compaction_job_stats);
      c_iter->ResetRecordCounts();
      RecordCompactionIOStats();
    }

    // A hash Index CF stores physical keys, and the output comparator assumes
    // that those keys are already in physical order. Reject a bad physical
    // key before it reaches AddToOutput; otherwise the table builder can hit
    // its key-order assertion or publish an unusable SST.
    if (is_hash_compaction && !c_iter->IsDeleteRangeSentinelKey() &&
        !HashKeyAdapter::IsValidStoredUserKey(c_iter->user_key())) {
      status = Status::Corruption(
          "hash compaction encountered an invalid stored hash prefix");
      break;
    }

    // Add current compaction_iterator key to target compaction output, if the
    // output file needs to be close or open, it will call the `open_file_func`
    // and `close_file_func`.
    // TODO: it would be better to have the compaction file open/close moved
    // into `CompactionOutputs` which has the output file information.
    status = sub_compact->AddToOutput(*c_iter, open_file_func, close_file_func);
    if (!status.ok()) {
      break;
    }

    if (is_hash_compaction && cfd->ioptions()->hash_cuckoo_filter_enabled &&
        !c_iter->IsDeleteRangeSentinelKey()) {
      if (const Slice user_key = c_iter->user_key();
          HashKeyAdapter::IsValidStoredUserKey(user_key)) {
        const auto hash_value = HashKeyAdapter::ExtractHashValue(user_key);
        const auto filter_key = HashKeyAdapter::MakeFilterKey(hash_value);
        const auto source_partition_id = HashTreeRouting::GlobalPartitionIndex(
            hash_fanout, input_logical_level, hash_value);
        uint32_t destination_partition_id = 0;
        KSE route_kse;
        bool has_route_kse = false;
        uint16_t block_ordinal = kHashInvalidBlockOrdinal;
        bool route_entry_added = true;
        bool hash_collision = false;
        if (static_cast<uint32_t>(output_logical_level) <
            bottom_logical_level) {
          destination_partition_id = HashTreeRouting::GlobalPartitionIndex(
              hash_fanout, static_cast<uint32_t>(output_logical_level),
              hash_value);
          FileMetaData* output_meta = sub_compact->Current().GetMetaData();
          if (input_storage_info != nullptr && output_meta != nullptr &&
              TryComputeHashCompactionOutputKSE(
                  *input_storage_info, hash_value,
                  static_cast<uint32_t>(output_logical_level),
                  hash_path_location_cache.get(), &route_kse,
                  hash_output_file_ordinal(destination_partition_id,
                                           output_meta->fd.GetNumber()))) {
            has_route_kse = true;
            block_ordinal =
                sub_compact->Current().AddHashRouteEntryForKey(
                    c_iter->key(), destination_partition_id, hash_value,
                    route_kse.value, &route_entry_added, &hash_collision);
          }
          if (!has_route_kse) {
            status = Status::Corruption(
                "hash compaction output key missing route-shard KSE");
            break;
          }
        }

        if (sub_compact->hash_filter_delta != nullptr) {
          auto* filter_mgr = cfd->hash_cuckoo_filter_mgr();
          KSE kse;
          uint16_t source_block_ordinal = kHashInvalidBlockOrdinal;
          const bool source_matches = filter_mgr != nullptr &&
              filter_mgr->LookupInFilter(
                  sub_compact->compaction->input_version()
                      ->hash_filter_state(),
                  source_partition_id, filter_key,
                  &kse, &source_block_ordinal) ==
                      HashFilterLookupResult::kHit &&
              input_storage_info != nullptr &&
              HashFilterEntryBelongsToCompactedInputs(
                  *input_storage_info, hash_value, input_logical_level,
                  compacted_hash_input_file_count, kse,
                  hash_path_location_cache.get());
          if (source_matches) {
            sub_compact->hash_filter_delta->AddDeleteIfMatch(
                source_partition_id, filter_key,
                HashFilterEntry(kse, source_block_ordinal),
                /*no_older_same_hash_route=*/true);
          }
          if (has_route_kse && route_entry_added &&
              static_cast<uint32_t>(output_logical_level) <
                  bottom_logical_level) {
            sub_compact->hash_filter_delta->AddUpsert(
                destination_partition_id, filter_key,
                HashFilterEntry(route_kse, block_ordinal));
          }
          if (hash_collision) {
            sub_compact->hash_filter_delta->RecordHashCollision(
                destination_partition_id, filter_key);
          }
        }
      } else {
        status = Status::Corruption(
            "hash compaction encountered an invalid stored hash prefix");
        break;
      }
    }

    TEST_SYNC_POINT_CALLBACK(
        "CompactionJob::Run():PausingManualCompaction:2",
        reinterpret_cast<void*>(
            const_cast<std::atomic<bool>*>(&manual_compaction_canceled_)));
    c_iter->Next();
    if (c_iter->status().IsManualCompactionPaused()) {
      break;
    }
  }

  sub_compact->compaction_job_stats.num_blobs_read =
      c_iter_stats.num_blobs_read;
  sub_compact->compaction_job_stats.total_blob_bytes_read =
      c_iter_stats.total_blob_bytes_read;
  sub_compact->compaction_job_stats.num_input_deletion_records =
      c_iter_stats.num_input_deletion_records;
  sub_compact->compaction_job_stats.num_corrupt_keys =
      c_iter_stats.num_input_corrupt_records;
  sub_compact->compaction_job_stats.num_single_del_fallthru =
      c_iter_stats.num_single_del_fallthru;
  sub_compact->compaction_job_stats.num_single_del_mismatch =
      c_iter_stats.num_single_del_mismatch;
  sub_compact->compaction_job_stats.total_input_raw_key_bytes +=
      c_iter_stats.total_input_raw_key_bytes;
  sub_compact->compaction_job_stats.total_input_raw_value_bytes +=
      c_iter_stats.total_input_raw_value_bytes;

  RecordTick(stats_, FILTER_OPERATION_TOTAL_TIME,
             c_iter_stats.total_filter_time);

  if (c_iter_stats.num_blobs_relocated > 0) {
    RecordTick(stats_, BLOB_DB_GC_NUM_KEYS_RELOCATED,
               c_iter_stats.num_blobs_relocated);
  }
  if (c_iter_stats.total_blob_bytes_relocated > 0) {
    RecordTick(stats_, BLOB_DB_GC_BYTES_RELOCATED,
               c_iter_stats.total_blob_bytes_relocated);
  }

  RecordDroppedKeys(c_iter_stats, &sub_compact->compaction_job_stats);
  RecordCompactionIOStats();

  if (status.ok() && cfd->IsDropped()) {
    status =
        Status::ColumnFamilyDropped("Column family dropped during compaction");
  }
  if ((status.ok() || status.IsColumnFamilyDropped()) &&
      shutting_down_->load(std::memory_order_relaxed)) {
    status = Status::ShutdownInProgress("Database shutdown");
  }
  if ((status.ok() || status.IsColumnFamilyDropped()) &&
      (manual_compaction_canceled_.load(std::memory_order_relaxed))) {
    status = Status::Incomplete(Status::SubCode::kManualCompactionPaused);
  }
  if (status.ok()) {
    status = input->status();
  }
  if (status.ok()) {
    status = c_iter->status();
  }

  // Call FinishCompactionOutputFile() even if status is not ok: it needs to
  // close the output files. Open file function is also passed, in case there's
  // only range-dels, no file was opened, to save the range-dels, it need to
  // create a new output file.
  status = sub_compact->CloseCompactionFiles(status, open_file_func,
                                             close_file_func);

  if (blob_file_builder) {
    if (status.ok()) {
      status = blob_file_builder->Finish();
    } else {
      blob_file_builder->Abandon(status);
    }
    blob_file_builder.reset();
    sub_compact->Current().UpdateBlobStats();
  }

  sub_compact->compaction_job_stats.cpu_micros =
      db_options_.clock->CPUMicros() - prev_cpu_micros;

  if (measure_io_stats_) {
    sub_compact->compaction_job_stats.file_write_nanos +=
        IOSTATS(write_nanos) - prev_write_nanos;
    sub_compact->compaction_job_stats.file_fsync_nanos +=
        IOSTATS(fsync_nanos) - prev_fsync_nanos;
    sub_compact->compaction_job_stats.file_range_sync_nanos +=
        IOSTATS(range_sync_nanos) - prev_range_sync_nanos;
    sub_compact->compaction_job_stats.file_prepare_write_nanos +=
        IOSTATS(prepare_write_nanos) - prev_prepare_write_nanos;
    sub_compact->compaction_job_stats.cpu_micros -=
        (IOSTATS(cpu_write_nanos) - prev_cpu_write_nanos +
         IOSTATS(cpu_read_nanos) - prev_cpu_read_nanos) /
        1000;
    if (prev_perf_level != PerfLevel::kEnableTimeAndCPUTimeExceptForMutex) {
      SetPerfLevel(prev_perf_level);
    }
  }
#ifdef ROCKSDB_ASSERT_STATUS_CHECKED
  if (!status.ok()) {
    if (c_iter) {
      c_iter->status().PermitUncheckedError();
    }
    if (input) {
      input->status().PermitUncheckedError();
    }
  }
#endif  // ROCKSDB_ASSERT_STATUS_CHECKED

  blob_counter.reset();
  clip.reset();
  raw_input.reset();
  sub_compact->status = status;
  NotifyOnSubcompactionCompleted(sub_compact);
}

uint64_t CompactionJob::GetCompactionId(SubcompactionState* sub_compact) const {
  return (uint64_t)job_id_ << 32 | sub_compact->sub_job_id;
}

void CompactionJob::RecordDroppedKeys(
    const CompactionIterationStats& c_iter_stats,
    CompactionJobStats* compaction_job_stats) {
  if (c_iter_stats.num_record_drop_user > 0) {
    RecordTick(stats_, COMPACTION_KEY_DROP_USER,
               c_iter_stats.num_record_drop_user);
  }
  if (c_iter_stats.num_record_drop_hidden > 0) {
    RecordTick(stats_, COMPACTION_KEY_DROP_NEWER_ENTRY,
               c_iter_stats.num_record_drop_hidden);
    if (compaction_job_stats) {
      compaction_job_stats->num_records_replaced +=
          c_iter_stats.num_record_drop_hidden;
    }
  }
  if (c_iter_stats.num_record_drop_obsolete > 0) {
    RecordTick(stats_, COMPACTION_KEY_DROP_OBSOLETE,
               c_iter_stats.num_record_drop_obsolete);
    if (compaction_job_stats) {
      compaction_job_stats->num_expired_deletion_records +=
          c_iter_stats.num_record_drop_obsolete;
    }
  }
  if (c_iter_stats.num_record_drop_aborted > 0) {
    RecordTick(stats_, COMPACTION_KEY_DROP_ABORTED,
               c_iter_stats.num_record_drop_aborted);
    if (compaction_job_stats) {
      compaction_job_stats->num_records_aborted +=
          c_iter_stats.num_record_drop_aborted;
    }
  }
  if (c_iter_stats.num_record_drop_range_del > 0) {
    RecordTick(stats_, COMPACTION_KEY_DROP_RANGE_DEL,
               c_iter_stats.num_record_drop_range_del);
  }
  if (c_iter_stats.num_range_del_drop_obsolete > 0) {
    RecordTick(stats_, COMPACTION_RANGE_DEL_DROP_OBSOLETE,
               c_iter_stats.num_range_del_drop_obsolete);
  }
  if (c_iter_stats.num_optimized_del_drop_obsolete > 0) {
    RecordTick(stats_, COMPACTION_OPTIMIZED_DEL_DROP_OBSOLETE,
               c_iter_stats.num_optimized_del_drop_obsolete);
  }
}

Status CompactionJob::FinishCompactionOutputFile(
    const Status& input_status, SubcompactionState* sub_compact,
    CompactionOutputs& outputs, const Slice& next_table_min_key,
    const Slice* comp_start_user_key, const Slice* comp_end_user_key) {
  AutoThreadOperationStageUpdater stage_updater(
      ThreadStatus::STAGE_COMPACTION_SYNC_FILE);
  assert(sub_compact != nullptr);
  assert(outputs.HasBuilder());

  FileMetaData* meta = outputs.GetMetaData();
  uint64_t output_number = meta->fd.GetNumber();
  assert(output_number != 0);

  ColumnFamilyData* cfd = sub_compact->compaction->column_family_data();
  std::string file_checksum = kUnknownFileChecksum;
  std::string file_checksum_func_name = kUnknownFileChecksumFuncName;

  // Check for iterator errors
  Status s = input_status;

  // Add range tombstones
  auto earliest_snapshot = kMaxSequenceNumber;
  if (existing_snapshots_.size() > 0) {
    earliest_snapshot = existing_snapshots_[0];
  }
  if (s.ok()) {
    CompactionIterationStats range_del_out_stats;
    // if the compaction supports per_key_placement, only output range dels to
    // the penultimate level.
    // Note: Use `bottommost_level_ = true` for both bottommost and
    // output_to_penultimate_level compaction here, as it's only used to decide
    // if range dels could be dropped.
    if (outputs.HasRangeDel()) {
      s = outputs.AddRangeDels(comp_start_user_key, comp_end_user_key,
                               range_del_out_stats, bottommost_level_,
                               cfd->internal_comparator(), earliest_snapshot,
                               next_table_min_key, full_history_ts_low_);
    }
    RecordDroppedKeys(range_del_out_stats, &sub_compact->compaction_job_stats);
    TEST_SYNC_POINT("CompactionJob::FinishCompactionOutputFile1");
  }

  const uint64_t current_entries = outputs.NumEntries();

  s = outputs.Finish(s, seqno_time_mapping_);

  if (s.ok()) {
    // With accurate smallest and largest key, we can get a slightly more
    // accurate oldest ancester time.
    // This makes oldest ancester time in manifest more accurate than in
    // table properties. Not sure how to resolve it.
    if (meta->smallest.size() > 0 && meta->largest.size() > 0) {
      uint64_t refined_oldest_ancester_time;
      Slice new_smallest = meta->smallest.user_key();
      Slice new_largest = meta->largest.user_key();
      if (!new_largest.empty() && !new_smallest.empty()) {
        refined_oldest_ancester_time =
            sub_compact->compaction->MinInputFileOldestAncesterTime(
                &(meta->smallest), &(meta->largest));
        if (refined_oldest_ancester_time !=
            std::numeric_limits<uint64_t>::max()) {
          meta->oldest_ancester_time = refined_oldest_ancester_time;
        }
      }
    }
  }

  // Finish and check for file errors
  IOStatus io_s = outputs.WriterSyncClose(s, db_options_.clock, stats_,
                                          db_options_.use_fsync);

  if (s.ok() && io_s.ok()) {
    file_checksum = meta->file_checksum;
    file_checksum_func_name = meta->file_checksum_func_name;
  }

  if (s.ok()) {
    s = io_s;
  }
  if (sub_compact->io_status.ok()) {
    sub_compact->io_status = io_s;
    // Since this error is really a copy of the
    // "normal" status, it does not also need to be checked
    sub_compact->io_status.PermitUncheckedError();
  }

  TableProperties tp;
  if (s.ok()) {
    tp = outputs.GetTableProperties();
  }

  if (s.ok() && current_entries == 0 && tp.num_range_deletions == 0) {
    // If there is nothing to output, no necessary to generate a sst file.
    // This happens when the output level is bottom level, at the same time
    // the sub_compact output nothing.
    std::string fname =
        TableFileName(sub_compact->compaction->immutable_options()->cf_paths,
                      meta->fd.GetNumber(), meta->fd.GetPathId());

    // TODO(AR) it is not clear if there are any larger implications if
    // DeleteFile fails here
    Status ds = env_->DeleteFile(fname);
    if (!ds.ok()) {
      ROCKS_LOG_WARN(
          db_options_.info_log,
          "[%s] [JOB %d] Unable to remove SST file for table #%" PRIu64
          " at bottom level%s",
          cfd->GetName().c_str(), job_id_, output_number,
          meta->marked_for_compaction ? " (need compaction)" : "");
    }

    // Also need to remove the file from outputs, or it will be added to the
    // VersionEdit.
    outputs.RemoveLastOutput();
    meta = nullptr;
  }

  if (s.ok() && (current_entries > 0 || tp.num_range_deletions > 0)) {
    // Output to event logger and fire events.
    outputs.UpdateTableProperties();
    ROCKS_LOG_INFO(db_options_.info_log,
                   "[%s] [JOB %d] Generated table #%" PRIu64 ": %" PRIu64
                   " keys, %" PRIu64 " bytes%s, temperature: %s",
                   cfd->GetName().c_str(), job_id_, output_number,
                   current_entries, meta->fd.file_size,
                   meta->marked_for_compaction ? " (need compaction)" : "",
                   temperature_to_string[meta->temperature].c_str());
  }
  std::string fname;
  FileDescriptor output_fd;
  uint64_t oldest_blob_file_number = kInvalidBlobFileNumber;
  Status status_for_listener = s;
  if (meta != nullptr) {
    fname = GetTableFileName(meta->fd.GetNumber());
    output_fd = meta->fd;
    oldest_blob_file_number = meta->oldest_blob_file_number;
  } else {
    fname = "(nil)";
    if (s.ok()) {
      status_for_listener = Status::Aborted("Empty SST file not kept");
    }
  }
  EventHelpers::LogAndNotifyTableFileCreationFinished(
      event_logger_, cfd->ioptions()->listeners, dbname_, cfd->GetName(), fname,
      job_id_, output_fd, oldest_blob_file_number, tp,
      TableFileCreationReason::kCompaction, status_for_listener, file_checksum,
      file_checksum_func_name);

  // Report new file to SstFileManagerImpl
  auto sfm =
      static_cast<SstFileManagerImpl*>(db_options_.sst_file_manager.get());
  if (sfm && meta != nullptr && meta->fd.GetPathId() == 0) {
    Status add_s = sfm->OnAddFile(fname);
    if (!add_s.ok() && s.ok()) {
      s = add_s;
    }
    if (sfm->IsMaxAllowedSpaceReached()) {
      // TODO(ajkr): should we return OK() if max space was reached by the final
      // compaction output file (similarly to how flush works when full)?
      s = Status::SpaceLimit("Max allowed space was reached");
      TEST_SYNC_POINT(
          "CompactionJob::FinishCompactionOutputFile:MaxAllowedSpaceReached");
      InstrumentedMutexLock l(db_mutex_);
      db_error_handler_->SetBGError(s, BackgroundErrorReason::kCompaction);
    }
  }

  outputs.ResetBuilder();
  return s;
}

Status CompactionJob::InstallCompactionResults(
    const MutableCFOptions& mutable_cf_options) {
  assert(compact_);

  db_mutex_->AssertHeld();

  auto* compaction = compact_->compaction;
  assert(compaction);

  {
    Compaction::InputLevelSummaryBuffer inputs_summary;
    if (compaction_stats_.has_penultimate_level_output) {
      ROCKS_LOG_BUFFER(
          log_buffer_,
          "[%s] [JOB %d] Compacted %s => output_to_penultimate_level: %" PRIu64
          " bytes + last: %" PRIu64 " bytes. Total: %" PRIu64 " bytes",
          compaction->column_family_data()->GetName().c_str(), job_id_,
          compaction->InputLevelSummary(&inputs_summary),
          compaction_stats_.penultimate_level_stats.bytes_written,
          compaction_stats_.stats.bytes_written,
          compaction_stats_.TotalBytesWritten());
    } else {
      ROCKS_LOG_BUFFER(log_buffer_,
                       "[%s] [JOB %d] Compacted %s => %" PRIu64 " bytes",
                       compaction->column_family_data()->GetName().c_str(),
                       job_id_, compaction->InputLevelSummary(&inputs_summary),
                       compaction_stats_.TotalBytesWritten());
    }
  }

  VersionEdit* const edit = compaction->edit();
  assert(edit);

  std::shared_ptr<HashFilterDelta> hash_filter_delta;
  if (UsesHashCompaction(compaction->column_family_data()) &&
      compaction->column_family_data()->hash_cuckoo_filter_mgr()) {
    hash_filter_delta = std::make_shared<HashFilterDelta>();
  }

  // Add compaction inputs
  compaction->AddInputDeletions(edit);

  std::vector<std::pair<uint64_t, std::string>> gdct_added_ssts;

  std::unordered_map<uint64_t, BlobGarbageMeter::BlobStats> blob_total_garbage;

  for (auto& sub_compact : compact_->sub_compact_states) {
    sub_compact.AddOutputsEdit(edit);
    if (hash_filter_delta && sub_compact.hash_filter_delta &&
        !sub_compact.hash_filter_delta->empty()) {
      hash_filter_delta->MergeFrom(std::move(*sub_compact.hash_filter_delta));
    }

    if (compaction->column_family_data()->IsGDCTEnabled()) {
      for (const auto& output : sub_compact.GetOutputs()) {
        if (output.table_properties == nullptr) {
          continue;
        }
        const auto it =
            output.table_properties->user_collected_properties.find(
                kGDCTCUIDsPropertyKey);
        if (it == output.table_properties->user_collected_properties.end()) {
          continue;
        }
        std::vector<std::pair<uint64_t, SequenceNumber>> cuid_min_seqs;
        for (const auto& ref : DeserializeGDCTSSTFileRefs(it->second)) {
          cuid_min_seqs.emplace_back(ref.key.cuid, ref.min_seq);
        }
        edit->AddGDCTFileRefDelta(output.meta.fd.GetNumber(),
                                  GDCTFileRefDeltaOp::kAdd,
                                  std::move(cuid_min_seqs));
        gdct_added_ssts.emplace_back(output.meta.fd.GetNumber(), it->second);
      }
    }

    for (const auto& blob : sub_compact.Current().GetBlobFileAdditions()) {
      edit->AddBlobFile(blob);
    }

    if (sub_compact.Current().GetBlobGarbageMeter()) {
      const auto& flows = sub_compact.Current().GetBlobGarbageMeter()->flows();

      for (const auto& pair : flows) {
        const uint64_t blob_file_number = pair.first;
        const BlobGarbageMeter::BlobInOutFlow& flow = pair.second;

        assert(flow.IsValid());
        if (flow.HasGarbage()) {
          blob_total_garbage[blob_file_number].Add(flow.GetGarbageCount(),
                                                   flow.GetGarbageBytes());
        }
      }
    }
  }

  for (const auto& pair : blob_total_garbage) {
    const uint64_t blob_file_number = pair.first;
    const BlobGarbageMeter::BlobStats& stats = pair.second;

    edit->AddBlobFileGarbage(blob_file_number, stats.GetCount(),
                             stats.GetBytes());
  }

  if (hash_filter_delta && !hash_filter_delta->empty()) {
    hash_filter_delta->MarkFromCompaction();
    edit->SetHashFilterDelta(std::move(hash_filter_delta));
  }

  if ((compaction->compaction_reason() ==
           CompactionReason::kLevelMaxLevelSize ||
       compaction->compaction_reason() == CompactionReason::kRoundRobinTtl) &&
      compaction->immutable_options()->compaction_pri == kRoundRobin) {
    int start_level = compaction->start_level();
    if (start_level > 0) {
      auto vstorage = compaction->input_version()->storage_info();
      edit->AddCompactCursor(start_level,
                             vstorage->GetNextCompactCursor(
                                 start_level, compaction->num_input_files(0)));
    }
  }

  // Persist a directory generation produced before this L0->L0 rewrite. This
  // keeps recovery from falling back to a stale pre-split directory snapshot.
  if (compaction->start_level() == 0 && compaction->output_level() == 0 &&
      compaction->column_family_data()->IsDeltaL0PartitionEnabled()) {
    DeltaL0PartitionDirectory* const directory =
        compaction->column_family_data()->delta_l0_partition_directory();
    const VersionStorageInfo* const vstorage =
        compaction->input_version() == nullptr
            ? nullptr
            : compaction->input_version()->storage_info();
    Slice persisted_snapshot;
    if (vstorage != nullptr && vstorage->HasDeltaL0PartitionSnapshot()) {
      persisted_snapshot = Slice(vstorage->GetDeltaL0PartitionSnapshot());
    }
    if (directory != nullptr &&
        directory->NeedsSnapshotPersist(persisted_snapshot)) {
      edit->SetDeltaL0PartitionSnapshot(directory->EncodeSnapshot());
    }
  }

  Status s = versions_->LogAndApply(compaction->column_family_data(),
                                    mutable_cf_options, edit, db_mutex_,
                                    db_directory_);
  if (!s.ok()) {
    return s;
  }
  if (auto* hotspot_manager = db_options_.hotspot_manager.get()) {
    if (hotspot_manager->IsDeltaColumnFamily(
            compaction->column_family_data()->GetName())) {
      for (const auto& [file_id, cuid_blob] : gdct_added_ssts) {
        hotspot_manager->ApplyNewSSTToGDCT(file_id, cuid_blob);
      }
    }
  }
  return s;
}

void CompactionJob::RecordCompactionIOStats() {
  RecordTick(stats_, COMPACT_READ_BYTES, IOSTATS(bytes_read));
  RecordTick(stats_, COMPACT_WRITE_BYTES, IOSTATS(bytes_written));
  CompactionReason compaction_reason =
      compact_->compaction->compaction_reason();
  if (compaction_reason == CompactionReason::kFilesMarkedForCompaction) {
    RecordTick(stats_, COMPACT_READ_BYTES_MARKED, IOSTATS(bytes_read));
    RecordTick(stats_, COMPACT_WRITE_BYTES_MARKED, IOSTATS(bytes_written));
  } else if (compaction_reason == CompactionReason::kPeriodicCompaction) {
    RecordTick(stats_, COMPACT_READ_BYTES_PERIODIC, IOSTATS(bytes_read));
    RecordTick(stats_, COMPACT_WRITE_BYTES_PERIODIC, IOSTATS(bytes_written));
  } else if (compaction_reason == CompactionReason::kTtl) {
    RecordTick(stats_, COMPACT_READ_BYTES_TTL, IOSTATS(bytes_read));
    RecordTick(stats_, COMPACT_WRITE_BYTES_TTL, IOSTATS(bytes_written));
  }
  ThreadStatusUtil::IncreaseThreadOperationProperty(
      ThreadStatus::COMPACTION_BYTES_READ, IOSTATS(bytes_read));
  IOSTATS_RESET(bytes_read);
  ThreadStatusUtil::IncreaseThreadOperationProperty(
      ThreadStatus::COMPACTION_BYTES_WRITTEN, IOSTATS(bytes_written));
  IOSTATS_RESET(bytes_written);
}

Status CompactionJob::OpenCompactionOutputFile(SubcompactionState* sub_compact,
                                               CompactionOutputs& outputs) {
  assert(sub_compact != nullptr);

  // no need to lock because VersionSet::next_file_number_ is atomic
  uint64_t file_number = versions_->NewFileNumber();
  std::string fname = GetTableFileName(file_number);
  // Fire events.
  ColumnFamilyData* cfd = sub_compact->compaction->column_family_data();
  EventHelpers::NotifyTableFileCreationStarted(
      cfd->ioptions()->listeners, dbname_, cfd->GetName(), fname, job_id_,
      TableFileCreationReason::kCompaction);
  // Make the output file
  std::unique_ptr<FSWritableFile> writable_file;
#ifndef NDEBUG
  bool syncpoint_arg = file_options_.use_direct_writes;
  TEST_SYNC_POINT_CALLBACK("CompactionJob::OpenCompactionOutputFile",
                           &syncpoint_arg);
#endif

  // Pass temperature of the last level files to FileSystem.
  FileOptions fo_copy = file_options_;
  Temperature temperature = sub_compact->compaction->output_temperature();
  // only set for the last level compaction and also it's not output to
  // penultimate level (when preclude_last_level feature is enabled)
  if (temperature == Temperature::kUnknown &&
      sub_compact->compaction->is_last_level() &&
      !sub_compact->IsCurrentPenultimateLevel()) {
    temperature =
        sub_compact->compaction->mutable_cf_options()->last_level_temperature;
  }
  fo_copy.temperature = temperature;

  Status s;
  IOStatus io_s = NewWritableFile(fs_.get(), fname, &writable_file, fo_copy);
  s = io_s;
  if (sub_compact->io_status.ok()) {
    sub_compact->io_status = io_s;
    // Since this error is really a copy of the io_s that is checked below as s,
    // it does not also need to be checked.
    sub_compact->io_status.PermitUncheckedError();
  }
  if (!s.ok()) {
    ROCKS_LOG_ERROR(
        db_options_.info_log,
        "[%s] [JOB %d] OpenCompactionOutputFiles for table #%" PRIu64
        " fails at NewWritableFile with status %s",
        sub_compact->compaction->column_family_data()->GetName().c_str(),
        job_id_, file_number, s.ToString().c_str());
    LogFlush(db_options_.info_log);
    EventHelpers::LogAndNotifyTableFileCreationFinished(
        event_logger_, cfd->ioptions()->listeners, dbname_, cfd->GetName(),
        fname, job_id_, FileDescriptor(), kInvalidBlobFileNumber,
        TableProperties(), TableFileCreationReason::kCompaction, s,
        kUnknownFileChecksum, kUnknownFileChecksumFuncName);
    return s;
  }

  // Try to figure out the output file's oldest ancester time.
  int64_t temp_current_time = 0;
  auto get_time_status = db_options_.clock->GetCurrentTime(&temp_current_time);
  // Safe to proceed even if GetCurrentTime fails. So, log and proceed.
  if (!get_time_status.ok()) {
    ROCKS_LOG_WARN(db_options_.info_log,
                   "Failed to get current time. Status: %s",
                   get_time_status.ToString().c_str());
  }
  uint64_t current_time = static_cast<uint64_t>(temp_current_time);
  InternalKey tmp_start, tmp_end;
  if (sub_compact->start.has_value()) {
    tmp_start.SetMinPossibleForUserKey(sub_compact->start.value());
  }
  if (sub_compact->end.has_value()) {
    tmp_end.SetMinPossibleForUserKey(sub_compact->end.value());
  }
  uint64_t oldest_ancester_time =
      sub_compact->compaction->MinInputFileOldestAncesterTime(
          sub_compact->start.has_value() ? &tmp_start : nullptr,
          sub_compact->end.has_value() ? &tmp_end : nullptr);
  if (oldest_ancester_time == std::numeric_limits<uint64_t>::max()) {
    oldest_ancester_time = current_time;
  }

  // Initialize a SubcompactionState::Output and add it to sub_compact->outputs
  uint64_t epoch_number = sub_compact->compaction->MinInputFileEpochNumber();
  const uint32_t bottom_logical_level =
      static_cast<uint32_t>(std::max(0, cfd->ioptions()->num_levels - 1));
  const bool hash_compaction_output =
      sub_compact->compaction->compaction_reason() ==
          CompactionReason::kHashCompaction &&
      UsesHashCompaction(cfd);
  uint32_t output_logical_level = 0;
  {
    FileMetaData meta;
    meta.fd = FileDescriptor(file_number,
                             sub_compact->compaction->output_path_id(), 0);
    meta.oldest_ancester_time = oldest_ancester_time;
    meta.file_creation_time = current_time;
    meta.epoch_number = epoch_number;
    meta.temperature = temperature;
    // Set logical_level for hash compaction output files
    if (hash_compaction_output) {
      output_logical_level = std::min(
          sub_compact->compaction->hash_input_logical_level() + 1,
          bottom_logical_level);
      meta.logical_level = output_logical_level;
    }
    assert(!db_id_.empty());
    assert(!db_session_id_.empty());
    s = GetSstInternalUniqueId(db_id_, db_session_id_, meta.fd.GetNumber(),
                               &meta.unique_id);
    if (!s.ok()) {
      ROCKS_LOG_ERROR(db_options_.info_log,
                      "[%s] [JOB %d] file #%" PRIu64
                      " failed to generate unique id: %s.",
                      cfd->GetName().c_str(), job_id_, meta.fd.GetNumber(),
                      s.ToString().c_str());
      return s;
    }

    outputs.AddOutput(std::move(meta), cfd->internal_comparator(),
                      sub_compact->compaction->mutable_cf_options()
                          ->check_flush_compaction_key_order,
                      paranoid_file_checks_);
  }

  writable_file->SetIOPriority(GetRateLimiterPriority());
  writable_file->SetWriteLifeTimeHint(write_hint_);
  FileTypeSet tmp_set = db_options_.checksum_handoff_file_types;
  writable_file->SetPreallocationBlockSize(static_cast<size_t>(
      sub_compact->compaction->OutputFilePreallocationSize()));
  const auto& listeners =
      sub_compact->compaction->immutable_options()->listeners;
  outputs.AssignFileWriter(new WritableFileWriter(
      std::move(writable_file), fname, fo_copy, db_options_.clock, io_tracer_,
      db_options_.stats, listeners, db_options_.file_checksum_gen_factory.get(),
      tmp_set.Contains(FileType::kTableFile), false));

  TableBuilderOptions tboptions(
      *cfd->ioptions(), *(sub_compact->compaction->mutable_cf_options()),
      cfd->internal_comparator(), cfd->int_tbl_prop_collector_factories(),
      sub_compact->compaction->output_compression(),
      sub_compact->compaction->output_compression_opts(), cfd->GetID(),
      cfd->GetName(), sub_compact->compaction->output_level(),
      bottommost_level_, TableFileCreationReason::kCompaction,
      0 /* oldest_key_time */, current_time, db_id_, db_session_id_,
      sub_compact->compaction->max_output_file_size(), file_number,
      hash_compaction_output && cfd->ioptions()->hash_cuckoo_filter_enabled &&
          output_logical_level < bottom_logical_level);

  outputs.NewBuilder(tboptions);
  if (hash_compaction_output &&
      cfd->ioptions()->hash_cuckoo_filter_enabled &&
      output_logical_level < bottom_logical_level) {
    outputs.RequireHashRouteShardForPointKeys();
  }

  LogFlush(db_options_.info_log);
  return s;
}

void CompactionJob::CleanupCompaction() {
  for (SubcompactionState& sub_compact : compact_->sub_compact_states) {
    sub_compact.Cleanup(table_cache_.get());
  }
  delete compact_;
  compact_ = nullptr;
}

namespace {
void CopyPrefix(const Slice& src, size_t prefix_length, std::string* dst) {
  assert(prefix_length > 0);
  size_t length = src.size() > prefix_length ? prefix_length : src.size();
  dst->assign(src.data(), length);
}
}  // namespace

void CompactionJob::UpdateCompactionStats() {
  assert(compact_);

  Compaction* compaction = compact_->compaction;
  compaction_stats_.stats.num_input_files_in_non_output_levels = 0;
  compaction_stats_.stats.num_input_files_in_output_level = 0;
  for (int input_level = 0;
       input_level < static_cast<int>(compaction->num_input_levels());
       ++input_level) {
    if (compaction->level(input_level) != compaction->output_level()) {
      UpdateCompactionInputStatsHelper(
          &compaction_stats_.stats.num_input_files_in_non_output_levels,
          &compaction_stats_.stats.bytes_read_non_output_levels, input_level);
    } else {
      UpdateCompactionInputStatsHelper(
          &compaction_stats_.stats.num_input_files_in_output_level,
          &compaction_stats_.stats.bytes_read_output_level, input_level);
    }
  }

  assert(compaction_job_stats_);
  compaction_stats_.stats.bytes_read_blob =
      compaction_job_stats_->total_blob_bytes_read;

  compaction_stats_.stats.num_dropped_records =
      compaction_stats_.DroppedRecords();
}

void CompactionJob::UpdateCompactionInputStatsHelper(int* num_files,
                                                     uint64_t* bytes_read,
                                                     int input_level) {
  const Compaction* compaction = compact_->compaction;
  auto num_input_files = compaction->num_input_files(input_level);
  *num_files += static_cast<int>(num_input_files);

  for (size_t i = 0; i < num_input_files; ++i) {
    const auto* file_meta = compaction->input(input_level, i);
    *bytes_read += file_meta->fd.GetFileSize();
    compaction_stats_.stats.num_input_records +=
        static_cast<uint64_t>(file_meta->num_entries);
  }
}

void CompactionJob::UpdateCompactionJobStats(
    const InternalStats::CompactionStats& stats) const {
  compaction_job_stats_->elapsed_micros = stats.micros;

  // input information
  compaction_job_stats_->total_input_bytes =
      stats.bytes_read_non_output_levels + stats.bytes_read_output_level;
  compaction_job_stats_->num_input_records = stats.num_input_records;
  compaction_job_stats_->num_input_files =
      stats.num_input_files_in_non_output_levels +
      stats.num_input_files_in_output_level;
  compaction_job_stats_->num_input_files_at_output_level =
      stats.num_input_files_in_output_level;

  // output information
  compaction_job_stats_->total_output_bytes = stats.bytes_written;
  compaction_job_stats_->total_output_bytes_blob = stats.bytes_written_blob;
  compaction_job_stats_->num_output_records = stats.num_output_records;
  compaction_job_stats_->num_output_files = stats.num_output_files;
  compaction_job_stats_->num_output_files_blob = stats.num_output_files_blob;

  if (stats.num_output_files > 0) {
    CopyPrefix(compact_->SmallestUserKey(),
               CompactionJobStats::kMaxPrefixLength,
               &compaction_job_stats_->smallest_output_key_prefix);
    CopyPrefix(compact_->LargestUserKey(), CompactionJobStats::kMaxPrefixLength,
               &compaction_job_stats_->largest_output_key_prefix);
  }
}

void CompactionJob::LogCompaction() {
  Compaction* compaction = compact_->compaction;
  ColumnFamilyData* cfd = compaction->column_family_data();

  // Let's check if anything will get logged. Don't prepare all the info if
  // we're not logging
  if (db_options_.info_log_level <= InfoLogLevel::INFO_LEVEL) {
    Compaction::InputLevelSummaryBuffer inputs_summary;
    ROCKS_LOG_INFO(
        db_options_.info_log, "[%s] [JOB %d] Compacting %s, score %.2f",
        cfd->GetName().c_str(), job_id_,
        compaction->InputLevelSummary(&inputs_summary), compaction->score());
    char scratch[2345];
    compaction->Summary(scratch, sizeof(scratch));
    ROCKS_LOG_INFO(db_options_.info_log, "[%s]: Compaction start summary: %s\n",
                   cfd->GetName().c_str(), scratch);
    // build event logger report
    auto stream = event_logger_->Log();
    stream << "job" << job_id_ << "event"
           << "compaction_started"
           << "compaction_reason"
           << GetCompactionReasonString(compaction->compaction_reason());
    for (size_t i = 0; i < compaction->num_input_levels(); ++i) {
      stream << ("files_L" + std::to_string(compaction->level(i)));
      stream.StartArray();
      for (auto f : *compaction->inputs(i)) {
        stream << f->fd.GetNumber();
      }
      stream.EndArray();
    }
    stream << "score" << compaction->score() << "input_data_size"
           << compaction->CalculateTotalInputSize() << "oldest_snapshot_seqno"
           << (existing_snapshots_.empty()
                   ? int64_t{-1}  // Use -1 for "none"
                   : static_cast<int64_t>(existing_snapshots_[0]));
    if (compaction->SupportsPerKeyPlacement()) {
      stream << "preclude_last_level_min_seqno"
             << preclude_last_level_min_seqno_;
      stream << "penultimate_output_level" << compaction->GetPenultimateLevel();
      stream << "penultimate_output_range"
             << GetCompactionPenultimateOutputRangeTypeString(
                    compaction->GetPenultimateOutputRangeType());

      if (compaction->GetPenultimateOutputRangeType() ==
          Compaction::PenultimateOutputRangeType::kDisabled) {
        ROCKS_LOG_WARN(
            db_options_.info_log,
            "[%s] [JOB %d] Penultimate level output is disabled, likely "
            "because of the range conflict in the penultimate level",
            cfd->GetName().c_str(), job_id_);
      }
    }
  }
}

std::string CompactionJob::GetTableFileName(uint64_t file_number) {
  return TableFileName(compact_->compaction->immutable_options()->cf_paths,
                       file_number, compact_->compaction->output_path_id());
}

Env::IOPriority CompactionJob::GetRateLimiterPriority() {
  if (versions_ && versions_->GetColumnFamilySet() &&
      versions_->GetColumnFamilySet()->write_controller()) {
    WriteController* write_controller =
        versions_->GetColumnFamilySet()->write_controller();
    if (write_controller->NeedsDelay() || write_controller->IsStopped()) {
      return Env::IO_USER;
    }
  }

  return Env::IO_LOW;
}

}  // namespace ROCKSDB_NAMESPACE
