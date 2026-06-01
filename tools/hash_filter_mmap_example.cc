// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the COPYING file
// in the root directory) and Apache 2.0 License.

#include <algorithm>
#include <chrono>
#include <atomic>
#include <cerrno>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <limits>
#include <memory>
#include <mutex>
#include <random>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "db/column_family.h"
#include "db/db_impl/db_impl.h"
#include "db/version_set.h"
#include "file/file_util.h"
#include "rocksdb/convenience.h"
#include "rocksdb/db.h"
#include "rocksdb/options.h"
#include "rocksdb/slice.h"
#include "rocksdb/statistics.h"
#include "rocksdb/status.h"
#include "rocksdb/table.h"
#include "rocksdb/write_batch.h"
#include "test_util/sync_point.h"
#include "util/hash_cuckoo_filter_manager.h"
#include "util/hash_filter_types.h"
#include "util/hash_key_adapter.h"
#include "util/hash_tree_routing.h"

namespace ROCKSDB_NAMESPACE {

namespace {

constexpr uint32_t kResidentPartitionCount = 8;
constexpr uint32_t kCyclePartitionCount = 9;

struct ModelEntry {
  bool present = false;
  std::string value;
};

struct StressConfig {
  std::string db_path = "hash_filter_mmap_pressure_db";
  uint32_t num_keys = 16384;
  uint32_t rounds = 48;
  uint32_t ops_per_round = 4096;
  uint32_t random_reads_per_round = 8192;
  uint32_t background_reader_threads = 12;
  uint32_t background_reads_per_burst = 2048;
  uint32_t pinned_key_count = 128;
  uint32_t real_read_percent = 0;
  uint32_t full_verify_every = 4;
  uint32_t compact_every = 1;
  uint64_t seed = 12345;
  uint32_t hash_fanout = 16;
  uint32_t num_levels = 2;
  uint32_t hash_cuckoo_capacity = 4096;
  uint64_t resident_budget_bytes = 0;
  uint64_t write_buffer_bytes = 32ULL * 1024ULL;
  uint64_t target_file_size_bytes = 32ULL * 1024ULL;
  uint64_t block_cache_bytes = 8ULL * 1024ULL * 1024ULL;
  uint32_t max_background_jobs = 2;
  bool reopen_verification = true;
  bool require_cold_materialization = false;
  bool exercise_index_cf = false;
  bool index_cf_use_mmap = true;
};

struct PressureCounters {
  std::atomic<uint64_t> write_ops{0};
  std::atomic<uint64_t> delete_ops{0};
  std::atomic<uint64_t> initial_put_ops{0};
  std::atomic<uint64_t> foreground_read_ops{0};
  std::atomic<uint64_t> foreground_ghost_read_ops{0};
  std::atomic<uint64_t> background_read_ops{0};
  std::atomic<uint64_t> background_ghost_read_ops{0};
  std::atomic<uint64_t> snapshot_validation_read_ops{0};
  std::atomic<uint64_t> snapshot_validation_ghost_read_ops{0};
  std::atomic<uint64_t> flushes{0};
  std::atomic<uint64_t> compaction_waits{0};
  std::atomic<uint64_t> cold_update_attempts{0};
  std::atomic<uint64_t> cold_update_materializations{0};
  std::atomic<uint64_t> cold_load_attempts{0};
};

struct StateSummary {
  uint64_t generation = 0;
  size_t resident_partitions = 0;
  size_t runtime_partitions = 0;
  size_t hot = 0;
  size_t warm = 0;
  size_t cold = 0;
  size_t loading = 0;
  size_t evicting = 0;
  size_t unavailable = 0;
  size_t base_loaded = 0;
  uint64_t resident_bytes = 0;
  uint64_t resident_entries = 0;
};

struct CycleTarget {
  uint32_t partition_id = 0;
  uint32_t key_index = 0;
};

struct ProbeRouteExpectation {
  bool valid = false;
  uint64_t file_number = 0;
  int level = -1;
  uint32_t sst_index = 0;
  bool is_bottom = false;
};

struct ProbeTraceContext {
  DB* db = nullptr;
  ColumnFamilyHandle* column_family = nullptr;
  std::string key;
  ProbeRouteExpectation expected;
  std::vector<uint64_t> actual_file_numbers;
};

thread_local ProbeTraceContext* g_probe_trace_context = nullptr;

class ProbeTraceScope {
 public:
  explicit ProbeTraceScope(ProbeTraceContext* context)
      : previous_(g_probe_trace_context) {
    g_probe_trace_context = context;
  }

  ProbeTraceScope(const ProbeTraceScope&) = delete;
  ProbeTraceScope& operator=(const ProbeTraceScope&) = delete;

  ~ProbeTraceScope() { g_probe_trace_context = previous_; }

 private:
  ProbeTraceContext* previous_;
};

bool ParseUInt64(const std::string& text, uint64_t* value) {
  if (value == nullptr) {
    return false;
  }
  errno = 0;
  char* end = nullptr;
  const unsigned long long parsed = std::strtoull(text.c_str(), &end, 10);
  if (errno != 0 || end == text.c_str() || *end != '\0') {
    return false;
  }
  *value = static_cast<uint64_t>(parsed);
  return true;
}

bool ParseUInt32(const std::string& text, uint32_t* value) {
  uint64_t parsed = 0;
  if (!ParseUInt64(text, &parsed) ||
      parsed > std::numeric_limits<uint32_t>::max()) {
    return false;
  }
  *value = static_cast<uint32_t>(parsed);
  return true;
}

bool ConsumeFlag(const std::string& arg, const std::string& name,
                 std::string* value) {
  const std::string prefix = "--" + name + "=";
  if (arg.rfind(prefix, 0) != 0) {
    return false;
  }
  if (value != nullptr) {
    *value = arg.substr(prefix.size());
  }
  return true;
}

ColumnFamilyData* GetColumnFamilyData(DB* db,
                                      ColumnFamilyHandle* column_family = nullptr);
Status GetValue(DB* db, const ReadOptions& read_options,
                ColumnFamilyHandle* column_family, const Slice& key,
                std::string* value);

[[maybe_unused]] const FileMetaData* FindBottomLevelFileForTrace(
    const std::vector<FileMetaData*>& files, const Comparator* user_comparator,
    const Slice& user_key) {
  if (files.empty()) {
    return nullptr;
  }

  const auto it = std::lower_bound(
      files.begin(), files.end(), user_key,
      [user_comparator](const FileMetaData* file, const Slice& target_key) {
        return user_comparator->CompareWithoutTimestamp(
                   file->largest.user_key(), target_key) < 0;
      });
  if (it == files.end()) {
    return nullptr;
  }

  return user_comparator->CompareWithoutTimestamp((*it)->smallest.user_key(),
                                                  user_key) <= 0
             ? *it
             : nullptr;
}

[[maybe_unused]] HashFilterLookupResult LookupInFilterForTrace(
    const HashCuckooFilterManager* filter_mgr,
    const std::shared_ptr<HashFilterVersionState>& state,
    const uint32_t partition_id, const uint64_t filter_key, KSE* kse) {
  if (state == nullptr) {
    return HashFilterLookupResult::kUnavailable;
  }

  const bool generation_store_enabled =
      filter_mgr != nullptr && filter_mgr->IsGenerationStoreEnabled();
  if (!generation_store_enabled) {
    if (state->HasUnavailablePartitions() &&
        state->IsPartitionUnavailable(partition_id)) {
      return HashFilterLookupResult::kUnavailable;
    }

    const auto* base_filter = state->FindPartitionBaseFilter(partition_id);
    if (base_filter == nullptr || *base_filter == nullptr) {
      return HashFilterLookupResult::kMiss;
    }

    const auto s = (*base_filter)->Contain(filter_key, kse);
    return s == cuckoofilter::Ok ? HashFilterLookupResult::kHit
                                 : HashFilterLookupResult::kMiss;
  }

  if (state->HasUnavailablePartitions() &&
      state->IsPartitionUnavailable(partition_id)) {
    return HashFilterLookupResult::kUnavailable;
  }
  if (state->IsPartitionLoading(partition_id)) {
    return HashFilterLookupResult::kUnavailable;
  }

  const auto* base_filter = state->FindPartitionBaseFilter(partition_id);
  if (base_filter == nullptr || *base_filter == nullptr) {
    const auto* runtime_state = state->FindPartitionRuntimeState(partition_id);
    if (runtime_state != nullptr &&
        (runtime_state->residency_state ==
             HashFilterPartitionResidencyState::kCold ||
         runtime_state->residency_state ==
             HashFilterPartitionResidencyState::kEvicting) &&
        !state->IsPartitionUnavailable(partition_id)) {
      return HashFilterLookupResult::kUnavailable;
    }
    return HashFilterLookupResult::kMiss;
  }

  const auto s = (*base_filter)->Contain(filter_key, kse);
  return s == cuckoofilter::Ok ? HashFilterLookupResult::kHit
                               : HashFilterLookupResult::kMiss;
}

#ifndef NDEBUG
ProbeRouteExpectation ComputeExpectedProbeRoute(
    DB* db, ColumnFamilyHandle* column_family, const Version* version,
    const std::string& key) {
  ProbeRouteExpectation expectation;
  if (db == nullptr || version == nullptr) {
    return expectation;
  }

  ColumnFamilyData* cfd = GetColumnFamilyData(db, column_family);
  if (cfd == nullptr) {
    return expectation;
  }

  const VersionStorageInfo* storage_info = version->storage_info();
  if (storage_info == nullptr) {
    return expectation;
  }

  auto* filter_mgr = cfd->hash_cuckoo_filter_mgr();
  const auto hash_filter_state = version->hash_filter_state();
  if (filter_mgr == nullptr || !hash_filter_state) {
    return expectation;
  }

  const uint32_t hash_value = HashKeyAdapter::GetHashValue(Slice(key));
  const uint64_t filter_key = HashKeyAdapter::MakeFilterKey(hash_value);
  const int num_hash_levels = storage_info->num_levels() - 1;
  if (num_hash_levels <= 0) {
    return expectation;
  }

  const std::vector<uint32_t> sst_counts =
      KSEHelper::ComputeSSTCountsFromVersionStorage(
          storage_info->hash_fanout(), num_hash_levels, *storage_info,
          hash_value);
  const uint16_t current_epoch = KSEHelper::ComputeEpoch(
      storage_info->hash_fanout(), num_hash_levels, sst_counts);

  KSE kse{};
  bool saw_hit = false;
  for (int logical_level = 0; logical_level < num_hash_levels;
       ++logical_level) {
    const uint32_t partition_id = HashTreeRouting::GlobalPartitionIndex(
        storage_info->hash_fanout(), static_cast<uint32_t>(logical_level),
        hash_value);
    const auto lookup = LookupInFilterForTrace(filter_mgr, hash_filter_state,
                                               partition_id, filter_key, &kse);
    if (lookup == HashFilterLookupResult::kUnavailable) {
      return expectation;
    }
    if (lookup != HashFilterLookupResult::kHit) {
      continue;
    }

    const auto located = KSEHelper::Locate(storage_info->hash_fanout(),
                                           num_hash_levels, kse, current_epoch,
                                           sst_counts);
    expectation.level = located.level;
    expectation.sst_index = located.sst_index;
    expectation.is_bottom = located.is_bottom;
    saw_hit = true;
    break;
  }

  if (!saw_hit) {
    return expectation;
  }

  const auto& files_by_partition = storage_info->FilesByPartition();
  if (expectation.is_bottom) {
    const uint32_t bottom_partition_id = HashTreeRouting::GlobalPartitionIndex(
        storage_info->hash_fanout(),
        static_cast<uint32_t>(num_hash_levels), hash_value);
    const auto it = files_by_partition.find(bottom_partition_id);
    if (it == files_by_partition.end() || it->second.empty()) {
      return expectation;
    }
    const FileMetaData* file = FindBottomLevelFileForTrace(
        it->second, cfd->user_comparator(), Slice(key));
    if (file == nullptr) {
      return expectation;
    }
    expectation.file_number = file->fd.GetNumber();
    expectation.valid = true;
    expectation.level = num_hash_levels;
    return expectation;
  }

  const uint32_t located_partition_id = HashTreeRouting::GlobalPartitionIndex(
      storage_info->hash_fanout(), static_cast<uint32_t>(expectation.level),
      hash_value);
  const auto it = files_by_partition.find(located_partition_id);
  if (it == files_by_partition.end() ||
      expectation.sst_index >= it->second.size()) {
    return expectation;
  }

  const size_t array_index = it->second.size() - 1 - expectation.sst_index;
  const FileMetaData* file = it->second[array_index];
  if (file == nullptr) {
    return expectation;
  }

  expectation.file_number = file->fd.GetNumber();
  expectation.valid = true;
  return expectation;
}
#endif

std::string FormatProbeSequence(const ProbeTraceContext& trace) {
  std::ostringstream oss;
  oss << "[";
  for (size_t i = 0; i < trace.actual_file_numbers.size(); ++i) {
    if (i > 0) {
      oss << ",";
    }
    oss << "#" << trace.actual_file_numbers[i];
  }
  oss << "]";
  return oss.str();
}

Status GetValueWithProbeTrace(DB* db, const ReadOptions& read_options,
                              ColumnFamilyHandle* column_family,
                              const Slice& key, ProbeTraceContext* trace,
                              std::string* value) {
  if (trace != nullptr) {
    trace->db = db;
    trace->column_family = column_family;
    trace->key = key.ToString();
    trace->expected = ProbeRouteExpectation{};
    trace->actual_file_numbers.clear();
  }

  ProbeTraceScope probe_scope(trace);
  return GetValue(db, read_options, column_family, key, value);
}

void DumpKeyTrace(DB* db, const std::string& stage, const std::string& key,
                  const ModelEntry& expected, const Status& actual_status,
                  const std::string& actual_value,
                  ColumnFamilyHandle* column_family = nullptr,
                  const ProbeTraceContext* trace = nullptr);

Status ValidateProbeRoute(const std::string& stage, DB* db,
                          ColumnFamilyHandle* column_family,
                          const std::string& key, const ModelEntry& expected,
                          const Status& actual_status,
                          const std::string& actual_value,
                          const ProbeTraceContext* trace) {
  if (!expected.present || trace == nullptr || !trace->expected.valid ||
      trace->actual_file_numbers.empty()) {
    return Status::OK();
  }

  const uint64_t actual_file_number = trace->actual_file_numbers.back();
  if (actual_file_number == trace->expected.file_number) {
    return Status::OK();
  }

  DumpKeyTrace(db, stage, key, expected, actual_status, actual_value,
               column_family, trace);
  std::cerr << "[" << stage << "] probe route mismatch expected_file=#"
            << trace->expected.file_number << " expected_level="
            << trace->expected.level << " expected_sst_index="
            << trace->expected.sst_index << " expected_is_bottom="
            << trace->expected.is_bottom << " actual_sequence="
            << FormatProbeSequence(*trace) << "\n";
  std::cerr.flush();
  return Status::Corruption("probe route mismatch for key " + key);
}

uint64_t ComputeResidentBudgetBytes(const StressConfig& config) {
  if (config.resident_budget_bytes != 0) {
    return config.resident_budget_bytes;
  }

  const CuckooFilter probe(config.hash_cuckoo_capacity);
  const uint64_t partition_bytes = ApproximateCuckooFilterMemoryUsage(probe);
  // Keep room for eight resident partitions plus a small transient buffer so a
  // ninth partition can be loaded, evicting one of the existing residents.
  return partition_bytes * (kResidentPartitionCount * 4 + 1) / 4;
}

Status MakeUserKeyForPartition(uint32_t fanout, uint32_t partition_id,
                               const std::string& prefix,
                               uint64_t ordinal, std::string* user_key) {
  if (user_key == nullptr) {
    return Status::InvalidArgument("user key output is null");
  }

  for (uint64_t suffix = 0; suffix < 1000000ULL; ++suffix) {
    const std::string candidate = prefix + std::to_string(ordinal) + "_" +
                                  std::to_string(suffix);
    const uint32_t hash_value = HashKeyAdapter::GetHashValue(Slice(candidate));
    if (HashTreeRouting::GlobalPartitionIndex(fanout, /*level=*/0,
                                              hash_value) == partition_id) {
      *user_key = candidate;
      return Status::OK();
    }
  }

  return Status::Corruption("unable to synthesize key for partition");
}

void PrintUsage(const char* argv0) {
  std::cerr
      << "Usage: " << argv0
      << " [--db_path=PATH] [--num_keys=N] [--rounds=N] [--ops_per_round=N]"
         " [--random_reads_per_round=N] [--full_verify_every=N]"
         " [--compact_every=N] [--seed=N] [--resident_budget_kb=N]"
         " [--write_buffer_kb=N] [--target_file_kb=N] [--cache_mb=N]"
         " [--capacity=N] [--fanout=N] [--num_levels=N]"
         " [--background_jobs=N] [--background_reader_threads=N]"
         " [--background_reads_per_burst=N] [--pinned_key_count=N]"
         " [--real_read_percent=N]"
         " [--require_cold_materialization] [--exercise_index_cf]"
         " [--index_cf_no_mmap]"
         " [--no_reopen]\n";
}

Status DestroyPathIfExists(const std::string& path) {
  Status s = DestroyDir(Env::Default(), path);
  if (s.IsNotFound()) {
    return Status::OK();
  }
  return s;
}

Status CleanTestEnvironment(const StressConfig& config) {
  Status s = DestroyPathIfExists(config.db_path);
  if (!s.ok() && !s.IsNotFound()) {
    return s;
  }
  return Status::OK();
}

ColumnFamilyData* GetColumnFamilyData(DB* db,
                                      ColumnFamilyHandle* column_family) {
  auto* db_impl = static_cast<DBImpl*>(db);
  if (db_impl == nullptr) {
    return nullptr;
  }
  if (column_family == nullptr) {
    auto cfh = db_impl->GetColumnFamilyHandleUnlocked(0);
    if (cfh == nullptr) {
      return nullptr;
    }
    auto* cfh_impl = static_cast<ColumnFamilyHandleImpl*>(cfh.get());
    return cfh_impl == nullptr ? nullptr : cfh_impl->cfd();
  }

  auto* cfh_impl = static_cast<ColumnFamilyHandleImpl*>(column_family);
  return cfh_impl == nullptr ? nullptr : cfh_impl->cfd();
}

void PutInWriteBatch(WriteBatch* batch, ColumnFamilyHandle* column_family,
                     const Slice& key, const Slice& value) {
  if (column_family == nullptr) {
    batch->Put(key, value);
    return;
  }
  batch->Put(column_family, key, value);
}

void DeleteInWriteBatch(WriteBatch* batch, ColumnFamilyHandle* column_family,
                        const Slice& key) {
  if (column_family == nullptr) {
    batch->Delete(key);
    return;
  }
  batch->Delete(column_family, key);
}

Status GetValue(DB* db, const ReadOptions& read_options,
                ColumnFamilyHandle* column_family, const Slice& key,
                std::string* value) {
  if (column_family == nullptr) {
    return db->Get(read_options, key, value);
  }
  return db->Get(read_options, column_family, key, value);
}

Status FlushDatabase(DB* db, const FlushOptions& flush_options,
                     ColumnFamilyHandle* column_family) {
  if (column_family == nullptr) {
    return db->Flush(flush_options);
  }
  return db->Flush(flush_options, column_family);
}

Status BuildOptions(const StressConfig& config, bool index_cf,
                    Options* options) {
  if (options == nullptr) {
    return Status::InvalidArgument("options is null");
  }

  options->create_if_missing = true;
  options->error_if_exists = false;
  options->env = Env::Default();
  options->statistics = CreateDBStatistics();
  options->statistics->set_stats_level(StatsLevel::kExceptTimeForMutex);
  options->db_paths.clear();
  options->db_paths.emplace_back(config.db_path, 0);

  options->num_levels = static_cast<int>(config.num_levels);
    options->hash_fanout = index_cf ? config.hash_fanout : 0;
    options->hash_cuckoo_filter_enabled = index_cf;
    options->hash_filter_mmap_enabled =
      index_cf && config.index_cf_use_mmap;
    options->hash_cuckoo_filter_capacity = config.hash_cuckoo_capacity;
    options->hash_filter_max_resident_filter_bytes =
      index_cf ? ComputeResidentBudgetBytes(config) : 0;
    options->hash_filter_min_residency_time_micros = 0;

  options->compression = kNoCompression;
  options->compaction_style = kCompactionStyleLevel;
  options->level_compaction_dynamic_level_bytes = true;
  options->disable_auto_compactions = false;
  options->write_buffer_size = config.write_buffer_bytes;
  options->target_file_size_base = config.target_file_size_bytes;
  options->max_write_buffer_number = 4;
  options->min_write_buffer_number_to_merge = 1;
  options->level0_file_num_compaction_trigger = 16;
  options->max_background_jobs = static_cast<int>(config.max_background_jobs);

  BlockBasedTableOptions table_options;
  table_options.block_cache = NewLRUCache(config.block_cache_bytes);
  options->table_factory.reset(NewBlockBasedTableFactory(table_options));

  return Status::OK();
}

std::string MakeGhostKey(uint32_t index) {
  return "pressure-missing-" + std::to_string(index);
}

std::string MakeValue(uint64_t round, uint64_t op_index, uint32_t key_index,
                      uint64_t salt) {
  std::string value = "round=" + std::to_string(round) + "|op=" +
                      std::to_string(op_index) + "|key=" +
                      std::to_string(key_index) + "|salt=" +
                      std::to_string(salt) + "|";
  const char fill = static_cast<char>('a' + ((round + op_index + key_index +
                                              salt) % 26));
  while (value.size() < 192) {
    value.push_back(fill);
  }
  return value;
}

std::shared_ptr<HashFilterVersionState> GetCurrentHashFilterState(
    DB* db, ColumnFamilyHandle* column_family = nullptr) {
  ColumnFamilyData* cfd = GetColumnFamilyData(db, column_family);
  if (cfd == nullptr || cfd->current() == nullptr) {
    return nullptr;
  }
  return cfd->current()->hash_filter_state();
}

Status SummarizeHashFilterState(DB* db, const char* stage,
                                StateSummary* summary,
                                ColumnFamilyHandle* column_family = nullptr) {
  if (db == nullptr || summary == nullptr) {
    return Status::InvalidArgument("summary inputs are null");
  }

  const auto state = GetCurrentHashFilterState(db, column_family);
  if (!state) {
    return Status::Corruption("hash filter state is null");
  }

  summary->generation = state->generation;
  summary->resident_partitions = state->partitions.size();
  summary->runtime_partitions = state->partition_runtime_states.size();
  summary->hot = summary->warm = summary->cold = summary->loading =
      summary->evicting = summary->unavailable = summary->base_loaded = 0;
  for (const auto& [partition_id, runtime] : state->partition_runtime_states) {
    (void)partition_id;
    switch (runtime.residency_state) {
      case HashFilterPartitionResidencyState::kHot:
        ++summary->hot;
        break;
      case HashFilterPartitionResidencyState::kWarm:
        ++summary->warm;
        break;
      case HashFilterPartitionResidencyState::kLoading:
        ++summary->loading;
        break;
      case HashFilterPartitionResidencyState::kEvicting:
        ++summary->evicting;
        break;
      case HashFilterPartitionResidencyState::kCold:
        ++summary->cold;
        break;
      case HashFilterPartitionResidencyState::kUnavailable:
        ++summary->unavailable;
        break;
    }
    if (runtime.base_loaded) {
      ++summary->base_loaded;
    }
  }

  const HashFilterMemoryStats memory_stats =
      HashCuckooFilterManager::GetVersionStateMemoryStats(state);
  summary->resident_bytes = memory_stats.filter_bytes;
  summary->resident_entries = memory_stats.filter_entries;

  std::cout << "[" << stage << "] generation=" << summary->generation
            << " resident_partitions=" << summary->resident_partitions
            << " runtime_partitions=" << summary->runtime_partitions
            << " hot=" << summary->hot << " warm=" << summary->warm
            << " cold=" << summary->cold << " loading=" << summary->loading
            << " evicting=" << summary->evicting
            << " unavailable=" << summary->unavailable
            << " base_loaded=" << summary->base_loaded
            << " resident_bytes=" << summary->resident_bytes
            << " resident_entries=" << summary->resident_entries << "\n";
  return Status::OK();
}

void DumpKeyTrace(DB* db, const std::string& stage, const std::string& key,
                  const ModelEntry& expected, const Status& actual_status,
                  const std::string& actual_value,
                  ColumnFamilyHandle* column_family,
                  const ProbeTraceContext* trace) {
  ColumnFamilyData* cfd = GetColumnFamilyData(db, column_family);
  if (cfd == nullptr || cfd->current() == nullptr) {
    std::cerr << "[" << stage << "] trace unavailable: no current version\n";
    std::cerr.flush();
    return;
  }

  const Version* version = cfd->current();
  const VersionStorageInfo* storage_info = version->storage_info();
  if (storage_info == nullptr) {
    std::cerr << "[" << stage << "] trace unavailable: no storage info\n";
    std::cerr.flush();
    return;
  }

  const uint32_t hash_value = HashKeyAdapter::GetHashValue(Slice(key));
  const uint64_t filter_key = HashKeyAdapter::MakeFilterKey(hash_value);
  const int num_hash_levels = storage_info->num_levels() - 1;

  std::cerr << "[" << stage << "] trace key=" << key
            << " expected_present=" << expected.present
            << " actual_status=" << actual_status.ToString()
            << " actual_value_size=" << actual_value.size()
            << " version=" << version->version_number()
            << " hash=" << hash_value
            << " fanout=" << storage_info->hash_fanout()
            << " levels=" << storage_info->num_levels() << "\n";

  const auto hash_filter_state = version->hash_filter_state();
  auto* filter_mgr = cfd->hash_cuckoo_filter_mgr();
  if (hash_filter_state) {
    std::cerr << "[" << stage << "] hash_filter_state generation="
              << hash_filter_state->generation
              << " partitions=" << hash_filter_state->partitions.size()
              << " runtime_partitions="
              << hash_filter_state->partition_runtime_states.size()
              << " inexact=" << hash_filter_state->inexact_miss_partitions.size()
              << " unavailable="
              << hash_filter_state->unavailable_partitions.size() << "\n";
  } else {
    std::cerr << "[" << stage << "] hash_filter_state=null\n";
  }

  if (num_hash_levels <= 0) {
    return;
  }

  std::vector<uint32_t> sst_counts = KSEHelper::ComputeSSTCountsFromVersionStorage(
      storage_info->hash_fanout(), num_hash_levels, *storage_info, hash_value);
  const uint16_t current_epoch =
      KSEHelper::ComputeEpoch(storage_info->hash_fanout(), num_hash_levels,
                              sst_counts);

  std::cerr << "[" << stage << "] sst_counts=[";
  for (size_t i = 0; i < sst_counts.size(); ++i) {
    if (i > 0) {
      std::cerr << ",";
    }
    std::cerr << sst_counts[i];
  }
  std::cerr << "] current_epoch=" << current_epoch << "\n";

  for (int logical_level = 0; logical_level < num_hash_levels; ++logical_level) {
    const uint32_t partition_id = HashTreeRouting::GlobalPartitionIndex(
        storage_info->hash_fanout(), static_cast<uint32_t>(logical_level),
        hash_value);
    std::cerr << "[" << stage << "] level=" << logical_level
              << " partition=" << partition_id;

    if (hash_filter_state && filter_mgr != nullptr) {
      KSE kse{};
      const auto lookup = filter_mgr->LookupInFilter(hash_filter_state,
                                                     partition_id, filter_key,
                                                     &kse);
      std::cerr << " filter_lookup=" << static_cast<int>(lookup)
                << " kse=" << kse.value
                << " miss_auth="
                << hash_filter_state->IsPartitionMissAuthoritative(
                       partition_id)
                << " bucket_auth="
                << hash_filter_state->IsBucketMissAuthoritative(partition_id,
                                                               filter_key);
      if (lookup == HashFilterLookupResult::kHit) {
        const auto located =
            KSEHelper::Locate(storage_info->hash_fanout(), num_hash_levels,
                              kse, current_epoch, sst_counts);
        std::cerr << " located_level=" << located.level
                  << " located_sst=" << located.sst_index
                  << " is_bottom=" << located.is_bottom;
      }
    }

    const auto& files_by_partition = storage_info->FilesByPartition();
    const auto it = files_by_partition.find(partition_id);
    if (it == files_by_partition.end() || it->second.empty()) {
      std::cerr << " files=none\n";
      continue;
    }

    std::cerr << " files=";
    for (size_t i = 0; i < it->second.size(); ++i) {
      const FileMetaData* file = it->second[i];
      if (i > 0) {
        std::cerr << " |";
      }
      std::cerr << "#" << file->fd.GetNumber()
                << "(lvl=" << file->logical_level
                << ",epoch=" << file->epoch_number
                << ",seq=" << file->fd.smallest_seqno << "-"
                << file->fd.largest_seqno << ",size="
                << file->fd.GetFileSize() << ")";
    }
    std::cerr << "\n";
  }

  const uint32_t bottom_level = static_cast<uint32_t>(num_hash_levels);
  const uint32_t bottom_partition_id = HashTreeRouting::GlobalPartitionIndex(
      storage_info->hash_fanout(), bottom_level, hash_value);
  const auto& files_by_partition = storage_info->FilesByPartition();
  const auto bottom_it = files_by_partition.find(bottom_partition_id);
  std::cerr << "[" << stage << "] bottom partition=" << bottom_partition_id;
  if (bottom_it == files_by_partition.end() || bottom_it->second.empty()) {
    std::cerr << " files=none\n";
    return;
  }

  std::cerr << " files=";
  for (size_t i = 0; i < bottom_it->second.size(); ++i) {
    const FileMetaData* file = bottom_it->second[i];
    if (i > 0) {
      std::cerr << " |";
    }
    std::cerr << "#" << file->fd.GetNumber()
              << "(lvl=" << file->logical_level
              << ",epoch=" << file->epoch_number
              << ",seq=" << file->fd.smallest_seqno << "-"
              << file->fd.largest_seqno << ",size="
              << file->fd.GetFileSize() << ")";
  }
  std::cerr << "\n";

  if (trace != nullptr) {
    std::cerr << "[" << stage << "] actual_probe_sequence="
              << FormatProbeSequence(*trace);
    if (trace->expected.valid) {
      std::cerr << " expected_file=#" << trace->expected.file_number
                << " expected_level=" << trace->expected.level
                << " expected_sst_index=" << trace->expected.sst_index
                << " expected_is_bottom=" << trace->expected.is_bottom;
    }
    std::cerr << "\n";
  }
  std::cerr.flush();
}

Status BuildKeyCatalog(const StressConfig& config, std::vector<std::string>* keys,
                       std::vector<std::string>* ghost_keys,
                       std::unordered_map<uint32_t, std::vector<uint32_t>>*
                           partition_to_keys,
                       std::vector<uint32_t>* cycle_partition_ids) {
  if (keys == nullptr || ghost_keys == nullptr || partition_to_keys == nullptr ||
      cycle_partition_ids == nullptr) {
    return Status::InvalidArgument("key catalog inputs are null");
  }

  keys->clear();
  ghost_keys->clear();
  partition_to_keys->clear();
  cycle_partition_ids->clear();
  keys->reserve(config.num_keys);
  ghost_keys->reserve(config.num_keys);
  cycle_partition_ids->reserve(kCyclePartitionCount);
  for (uint32_t partition_id = 0; partition_id < kCyclePartitionCount;
       ++partition_id) {
    cycle_partition_ids->push_back(partition_id);
  }

  std::vector<uint32_t> per_partition_counts(kCyclePartitionCount,
                                             config.num_keys /
                                                 kCyclePartitionCount);
  for (uint32_t i = 0; i < config.num_keys % kCyclePartitionCount; ++i) {
    ++per_partition_counts[i];
  }
  std::vector<uint32_t> per_partition_ordinals(kCyclePartitionCount, 0);

  while (keys->size() < config.num_keys) {
    bool advanced = false;
    for (const uint32_t partition_id : *cycle_partition_ids) {
      if (per_partition_ordinals[partition_id] >= per_partition_counts[partition_id]) {
        continue;
      }

      const uint64_t ordinal = per_partition_ordinals[partition_id];
      std::string key;
      Status s = MakeUserKeyForPartition(
          config.hash_fanout, partition_id,
          "pressure-partition-" + std::to_string(partition_id) + "-", ordinal,
          &key);
      if (!s.ok()) {
        return s;
      }

      const uint32_t key_index = static_cast<uint32_t>(keys->size());
      keys->push_back(std::move(key));
      (*partition_to_keys)[partition_id].push_back(key_index);
      ++per_partition_ordinals[partition_id];
      advanced = true;

      if (keys->size() >= config.num_keys) {
        break;
      }
    }

    if (!advanced) {
      break;
    }
  }

  if (keys->size() != config.num_keys) {
    return Status::Corruption("failed to synthesize enough keys for cycle partitions");
  }

  for (uint32_t index = 0; index < config.num_keys; ++index) {
    ghost_keys->push_back(MakeGhostKey(index));
  }

  return Status::OK();
}

Status FlushAndWait(DB* db, ColumnFamilyHandle* column_family = nullptr);

Status WriteModelBatch(DB* db, const std::vector<std::string>& keys,
                       std::vector<ModelEntry>* model, uint32_t write_begin,
                       uint32_t write_end, uint64_t round,
                       std::mt19937_64* rng, uint32_t ops_per_round,
                       std::atomic<uint64_t>* write_ops = nullptr,
                       std::atomic<uint64_t>* delete_ops = nullptr,
                       ColumnFamilyHandle* column_family = nullptr) {
  if (db == nullptr || model == nullptr || rng == nullptr) {
    return Status::InvalidArgument("write inputs are null");
  }
  if (keys.empty() || model->size() != keys.size() || write_end <= write_begin ||
      write_end > keys.size()) {
    return Status::InvalidArgument("model/key size mismatch");
  }

  std::uniform_int_distribution<uint32_t> key_dist(write_begin,
                                                    write_end - 1);
  std::uniform_int_distribution<uint32_t> action_dist(0, 99);

  WriteBatch batch;
  for (uint32_t op_index = 0; op_index < ops_per_round; ++op_index) {
    const uint32_t key_index = key_dist(*rng);
    const uint32_t action = action_dist(*rng);
    if (action < 70U) {
      const std::string value = MakeValue(round, op_index, key_index, (*rng)());
      PutInWriteBatch(&batch, column_family, keys[key_index], value);
      (*model)[key_index].present = true;
      (*model)[key_index].value = value;
      if (write_ops != nullptr) {
        write_ops->fetch_add(1, std::memory_order_relaxed);
      }
      continue;
    }

    DeleteInWriteBatch(&batch, column_family, keys[key_index]);
    (*model)[key_index].present = false;
    (*model)[key_index].value.clear();
    if (delete_ops != nullptr) {
      delete_ops->fetch_add(1, std::memory_order_relaxed);
    }
  }

  WriteOptions write_options;
  write_options.sync = false;
  return db->Write(write_options, &batch);
}

Status WriteInitialPopulation(
  DB* db, const std::vector<std::string>& keys,
  const std::unordered_map<uint32_t, std::vector<uint32_t>>& partition_to_keys,
  const std::vector<uint32_t>& cycle_partition_ids,
  std::vector<ModelEntry>* model,
  std::atomic<uint64_t>* initial_put_ops = nullptr,
  std::atomic<uint64_t>* flush_ops = nullptr,
  ColumnFamilyHandle* column_family = nullptr) {
  if (db == nullptr || model == nullptr) {
    return Status::InvalidArgument("initial population inputs are null");
  }
  if (keys.empty() || model->size() != keys.size()) {
    return Status::InvalidArgument("initial population catalog mismatch");
  }
  if (cycle_partition_ids.empty()) {
    return Status::InvalidArgument("initial population partition order is empty");
  }

  for (const uint32_t partition_id : cycle_partition_ids) {
    const auto partition_it = partition_to_keys.find(partition_id);
    if (partition_it == partition_to_keys.end() || partition_it->second.empty()) {
      return Status::Corruption("missing keys for cycle partition");
    }

    WriteBatch batch;
    for (size_t ordinal = 0; ordinal < partition_it->second.size(); ++ordinal) {
      const uint32_t key_index = partition_it->second[ordinal];
      const std::string value = MakeValue(
          /*round=*/0, /*op_index=*/static_cast<uint64_t>(ordinal),
          key_index, /*salt=*/partition_id + ordinal + 1);
        PutInWriteBatch(&batch, column_family, keys[key_index], value);
      (*model)[key_index].present = true;
      (*model)[key_index].value = value;
      if (initial_put_ops != nullptr) {
        initial_put_ops->fetch_add(1, std::memory_order_relaxed);
      }
    }

    WriteOptions write_options;
    write_options.sync = false;
    Status s = db->Write(write_options, &batch);
    if (!s.ok()) {
      return s;
    }

    s = FlushAndWait(db, column_family);
    if (!s.ok()) {
      return s;
    }
    if (flush_ops != nullptr) {
      flush_ops->fetch_add(1, std::memory_order_relaxed);
    }
  }

  return Status::OK();
}

Status FlushAndWait(DB* db, ColumnFamilyHandle* column_family) {
  if (db == nullptr) {
    return Status::InvalidArgument("db is null");
  }
  FlushOptions flush_options;
  flush_options.wait = true;
  return FlushDatabase(db, flush_options, column_family);
}

Status WaitForBackgroundCompactions(DB* db) {
  if (db == nullptr) {
    return Status::InvalidArgument("db is null");
  }
  auto* db_impl = static_cast<DBImpl*>(db);
  return db_impl->WaitForCompact();
}

Status VerifyKey(DB* db, const std::string& key, const ModelEntry& expected,
                 ColumnFamilyHandle* column_family = nullptr) {
  if (db == nullptr) {
    return Status::InvalidArgument("db is null");
  }

  ReadOptions read_options;
  read_options.fill_cache = false;
  std::string value;
  ProbeTraceContext trace;
  const Status s =
      GetValueWithProbeTrace(db, read_options, column_family, key, &trace,
                             &value);
  if (!expected.present) {
    if (!s.IsNotFound()) {
      DumpKeyTrace(db, "verify", key, expected, s, value, column_family,
                   &trace);
      return Status::Corruption("expected NotFound for deleted key");
    }
    return Status::OK();
  }

  if (!s.ok()) {
    DumpKeyTrace(db, "verify", key, expected, s, value, column_family, &trace);
    return Status::Corruption("expected readable key " + key +
                              ", got " + s.ToString());
  }
  if (value != expected.value) {
    DumpKeyTrace(db, "verify", key, expected, s, value, column_family, &trace);
    return Status::Corruption("value mismatch for key " + key +
                              ": expected=" + expected.value +
                              " got=" + value);
  }
  return ValidateProbeRoute("verify", db, column_family, key, expected, s,
                            value, &trace);
}

Status VerifyFullState(DB* db, const std::vector<std::string>& keys,
                       const std::vector<std::string>& ghost_keys,
                       const std::vector<ModelEntry>& model,
                       ColumnFamilyHandle* column_family = nullptr) {
  if (db == nullptr) {
    return Status::InvalidArgument("db is null");
  }
  if (keys.size() != model.size()) {
    return Status::InvalidArgument("keys/model size mismatch");
  }

  for (size_t i = 0; i < keys.size(); ++i) {
    Status s = VerifyKey(db, keys[i], model[i], column_family);
    if (!s.ok()) {
      return s;
    }
  }

  ReadOptions read_options;
  read_options.fill_cache = false;
  for (const auto& ghost_key : ghost_keys) {
    std::string value;
    const Status s = GetValue(db, read_options, column_family, ghost_key,
                              &value);
    if (!s.IsNotFound()) {
      return Status::Corruption("expected ghost key to be NotFound");
    }
  }

  return Status::OK();
}

Status RunRandomReadPressure(DB* db, const std::vector<std::string>& keys,
                             const std::vector<std::string>& ghost_keys,
                             const std::vector<ModelEntry>& model,
                             std::mt19937_64* rng, uint32_t key_limit,
                             uint32_t random_reads_per_round,
                             uint32_t real_read_percent,
                             bool validate_reads,
                             const Snapshot* snapshot = nullptr,
                             std::atomic<uint64_t>* real_read_ops = nullptr,
                             std::atomic<uint64_t>* ghost_read_ops = nullptr,
                             ColumnFamilyHandle* column_family = nullptr) {
  if (db == nullptr || rng == nullptr) {
    return Status::InvalidArgument("random read inputs are null");
  }
  if (keys.empty() || model.size() != keys.size() || ghost_keys.empty() ||
      key_limit == 0 || key_limit > keys.size() || real_read_percent > 100) {
    return Status::InvalidArgument("random read catalog is empty");
  }

  ReadOptions read_options;
  read_options.fill_cache = false;
  read_options.snapshot = snapshot;
  std::uniform_int_distribution<uint32_t> key_dist(0, key_limit - 1);
  std::uniform_int_distribution<uint32_t> ghost_dist(
      0, static_cast<uint32_t>(ghost_keys.size() - 1));
  std::uniform_int_distribution<uint32_t> mode_dist(0, 99);

  for (uint32_t i = 0; i < random_reads_per_round; ++i) {
    const bool use_real_key = mode_dist(*rng) < real_read_percent;
    if (use_real_key) {
      const uint32_t key_index = key_dist(*rng);
      std::string value;
      Status s;
      ProbeTraceContext trace;
      if (validate_reads) {
        s = GetValueWithProbeTrace(db, read_options, column_family,
                                   keys[key_index], &trace, &value);
      } else {
        s = GetValue(db, read_options, column_family, keys[key_index], &value);
      }
      if (real_read_ops != nullptr) {
        real_read_ops->fetch_add(1, std::memory_order_relaxed);
      }
      if (validate_reads) {
        if (model[key_index].present) {
          if (!s.ok() || value != model[key_index].value) {
            DumpKeyTrace(db, "random", keys[key_index], model[key_index], s,
                         value, column_family, &trace);
            return Status::Corruption(
                "random read returned wrong value for key " +
                keys[key_index] + ": status=" + s.ToString() +
                " expected=" + model[key_index].value + " got=" + value);
          }
          Status route_status = ValidateProbeRoute(
              "random", db, column_family, keys[key_index],
              model[key_index], s, value, &trace);
          if (!route_status.ok()) {
            return route_status;
          }
        } else if (!s.IsNotFound()) {
          DumpKeyTrace(db, "random", keys[key_index], model[key_index], s,
                       value, column_family, &trace);
          return Status::Corruption("random read should be NotFound for key " +
                                    keys[key_index] + ", status=" +
                                    s.ToString());
        }
      }
      continue;
    }

    std::string value;
    const uint32_t ghost_index = ghost_dist(*rng);
    Status s;
    ProbeTraceContext trace;
    if (validate_reads) {
      s = GetValueWithProbeTrace(db, read_options, column_family,
                                 ghost_keys[ghost_index], &trace, &value);
    } else {
      s = GetValue(db, read_options, column_family, ghost_keys[ghost_index],
                   &value);
    }
    if (ghost_read_ops != nullptr) {
      ghost_read_ops->fetch_add(1, std::memory_order_relaxed);
    }
    if (validate_reads && !s.IsNotFound()) {
      DumpKeyTrace(db, "random-ghost", ghost_keys[ghost_index], {}, s, value,
                   column_family, &trace);
      return Status::Corruption("ghost read should be NotFound, status=" +
                                s.ToString() + " value=" + value);
    }
  }

  return Status::OK();
}

Status RunPinnedReadPressure(DB* db, const std::vector<std::string>& keys,
                             const std::vector<std::string>& ghost_keys,
                             const std::vector<ModelEntry>& model,
                             std::mt19937_64* rng, uint32_t pinned_key_count,
                             uint32_t random_reads_per_round,
                             uint32_t real_read_percent,
                             bool validate_reads,
                             const Snapshot* snapshot = nullptr,
                             std::atomic<uint64_t>* real_read_ops = nullptr,
                             std::atomic<uint64_t>* ghost_read_ops = nullptr,
                             ColumnFamilyHandle* column_family = nullptr) {
  return RunRandomReadPressure(db, keys, ghost_keys, model, rng,
                               pinned_key_count, random_reads_per_round,
                               real_read_percent, validate_reads,
                               snapshot, real_read_ops, ghost_read_ops,
                               column_family);
}

Status RunSnapshotValidationBurst(
    DB* db, const std::vector<std::string>& keys,
    const std::vector<std::string>& ghost_keys,
    const std::vector<ModelEntry>& model, std::mt19937_64* rng,
    uint32_t pinned_key_count, uint32_t random_reads_per_round,
    uint32_t real_read_percent, ColumnFamilyHandle* column_family = nullptr,
    std::atomic<uint64_t>* real_read_ops = nullptr,
    std::atomic<uint64_t>* ghost_read_ops = nullptr) {
  if (db == nullptr || rng == nullptr) {
    return Status::InvalidArgument("snapshot validation inputs are null");
  }

  const Snapshot* snapshot = db->GetSnapshot();
  if (snapshot == nullptr) {
    return Status::Corruption("failed to acquire validation snapshot");
  }

  Status s = RunPinnedReadPressure(db, keys, ghost_keys, model, rng,
                                   pinned_key_count, random_reads_per_round,
                                   real_read_percent,
                                   true /* validate_reads */, snapshot,
                                   real_read_ops, ghost_read_ops,
                                   column_family);
  db->ReleaseSnapshot(snapshot);
  return s;
}

Status RunSnapshotValidationChecks(
    DB* db, const StressConfig& config, const std::vector<std::string>& keys,
    const std::vector<std::string>& ghost_keys,
    const std::vector<ModelEntry>& model, std::mt19937_64* rng,
    const char* stage, ColumnFamilyHandle* column_family = nullptr,
    PressureCounters* counters = nullptr) {
  if (db == nullptr || rng == nullptr || stage == nullptr) {
    return Status::InvalidArgument("snapshot validation inputs are null");
  }
  if (config.background_reads_per_burst == 0) {
    return Status::InvalidArgument(
        "background_reads_per_burst must be > 0 for validation");
  }

  const uint32_t validation_reads = std::max<uint32_t>(
      128U, config.background_reads_per_burst / 4U);
  std::cout << "[" << stage << "] snapshot validation burst real_reads="
            << validation_reads << " ghost_reads=" << validation_reads
            << "\n";

  Status s = RunSnapshotValidationBurst(
      db, keys, ghost_keys, model, rng, config.pinned_key_count,
      validation_reads, 100 /* real_read_percent */, column_family,
      counters != nullptr ? &counters->snapshot_validation_read_ops : nullptr,
      nullptr);
  if (!s.ok()) {
    return s;
  }

  return RunSnapshotValidationBurst(
      db, keys, ghost_keys, model, rng, config.pinned_key_count,
      validation_reads, 0 /* real_read_percent */, column_family, nullptr,
      counters != nullptr ? &counters->snapshot_validation_ghost_read_ops
                          : nullptr);
}

std::vector<CycleTarget> SelectCycleTargets(
    const HashFilterVersionState& state,
    const std::vector<uint32_t>& cycle_partition_ids,
    const std::unordered_map<uint32_t, std::vector<uint32_t>>&
        partition_to_keys,
    const std::vector<ModelEntry>& model, uint32_t stable_key_limit,
    uint64_t round) {
  struct Candidate {
    uint32_t partition_id;
    double residency_score;
    uint64_t last_touch_micros;
    int residency_rank;
  };

  std::vector<Candidate> candidates;
  candidates.reserve(cycle_partition_ids.size());
  for (const uint32_t partition_id : cycle_partition_ids) {
    const auto* runtime = state.FindPartitionRuntimeState(partition_id);
    if (runtime == nullptr) {
      continue;
    }
    if (runtime->residency_state ==
            HashFilterPartitionResidencyState::kUnavailable ||
        runtime->residency_state ==
            HashFilterPartitionResidencyState::kLoading ||
        runtime->residency_state ==
            HashFilterPartitionResidencyState::kEvicting) {
      continue;
    }
    const auto partition_it = partition_to_keys.find(partition_id);
    if (partition_it == partition_to_keys.end() || partition_it->second.empty()) {
      continue;
    }

    bool has_present_key = false;
    for (uint32_t key_index : partition_it->second) {
      if (key_index < model.size() && model[key_index].present) {
        has_present_key = true;
        break;
      }
    }
    if (!has_present_key) {
      continue;
    }

    candidates.push_back(
        Candidate{partition_id, runtime->residency_score,
                  runtime->LastTouchMicros(),
                  runtime->residency_state ==
                          HashFilterPartitionResidencyState::kCold
                      ? 0
                      : 1});
  }

  std::sort(candidates.begin(), candidates.end(),
            [](const Candidate& lhs, const Candidate& rhs) {
              if (lhs.residency_rank != rhs.residency_rank) {
                return lhs.residency_rank < rhs.residency_rank;
              }
              if (lhs.residency_score != rhs.residency_score) {
                return lhs.residency_score < rhs.residency_score;
              }
              if (lhs.last_touch_micros != rhs.last_touch_micros) {
                return lhs.last_touch_micros < rhs.last_touch_micros;
              }
              return lhs.partition_id < rhs.partition_id;
            });

  if (candidates.empty()) {
    return {};
  }

  const auto& candidate = candidates.front();
  const auto partition_it = partition_to_keys.find(candidate.partition_id);
  if (partition_it == partition_to_keys.end() || partition_it->second.empty()) {
    return {};
  }

  std::vector<uint32_t> present_keys;
  present_keys.reserve(partition_it->second.size());
  for (uint32_t key_index : partition_it->second) {
    if (key_index < model.size() && model[key_index].present &&
        key_index < stable_key_limit) {
      present_keys.push_back(key_index);
    }
  }
  if (present_keys.empty()) {
    for (uint32_t key_index : partition_it->second) {
      if (key_index < model.size() && model[key_index].present) {
        present_keys.push_back(key_index);
      }
    }
  }
  if (present_keys.empty()) {
    return {};
  }

  const size_t start =
      static_cast<size_t>((round + candidate.partition_id) %
                          present_keys.size());
  const uint32_t chosen_key_index = present_keys[start];

  std::vector<CycleTarget> targets;
  targets.push_back(CycleTarget{candidate.partition_id, chosen_key_index});
  return targets;
}

Status MaterializeCycleTargets(
    DB* db, const StressConfig& config, const std::vector<std::string>& keys,
    std::vector<ModelEntry>* model,
    const std::vector<uint32_t>& cycle_partition_ids,
    const std::unordered_map<uint32_t, std::vector<uint32_t>>&
        partition_to_keys,
    uint64_t round, std::mt19937_64* rng, const char* stage,
    bool* materialized, std::atomic<uint64_t>* attempts = nullptr,
    std::atomic<uint64_t>* materializations = nullptr,
    std::atomic<uint64_t>* write_ops = nullptr,
  PressureCounters* counters = nullptr,
  ColumnFamilyHandle* column_family = nullptr) {
  if (db == nullptr || model == nullptr || rng == nullptr ||
      materialized == nullptr) {
    return Status::InvalidArgument("materialization inputs are null");
  }
  *materialized = false;

  std::vector<CycleTarget> targets;
  constexpr uint32_t kMaxSelectionAttempts = 8;
  for (uint32_t attempt = 0; attempt < kMaxSelectionAttempts; ++attempt) {
    const auto state = GetCurrentHashFilterState(db, column_family);
    if (!state) {
      return Status::Corruption("hash filter state is null");
    }

    const uint32_t stable_key_limit = std::min<uint32_t>(
        config.pinned_key_count, static_cast<uint32_t>(keys.size()));
    targets = SelectCycleTargets(*state, cycle_partition_ids, partition_to_keys,
                                 *model, stable_key_limit, round);
    if (!targets.empty()) {
      break;
    }
    if (attempt + 1 < kMaxSelectionAttempts) {
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
  }
  if (targets.empty()) {
    std::cout << "[" << stage
              << "] no cycle targets available for targeted materialization\n";
    return Status::OK();
  }

  if (attempts != nullptr) {
    attempts->fetch_add(targets.size(), std::memory_order_relaxed);
  }

  const auto state = GetCurrentHashFilterState(db, column_family);
  if (!state) {
    return Status::Corruption("hash filter state is null");
  }
  const auto& target = targets.front();
  const auto before_state = state->GetPartitionState(target.partition_id);

  WriteBatch batch;
  const std::string value =
      MakeValue(round, /*op_index=*/0, target.key_index, (*rng)());
  if (target.key_index < model->size()) {
    (*model)[target.key_index].present = true;
    (*model)[target.key_index].value = value;
  }
  PutInWriteBatch(&batch, column_family, keys[target.key_index], value);
  if (write_ops != nullptr) {
    write_ops->fetch_add(1, std::memory_order_relaxed);
  }

  WriteOptions write_options;
  write_options.sync = false;
  Status s = db->Write(write_options, &batch);
  if (!s.ok()) {
    return s;
  }

  s = FlushAndWait(db, column_family);
  if (!s.ok()) {
    return s;
  }
  if (counters != nullptr) {
    counters->flushes.fetch_add(1, std::memory_order_relaxed);
  }

  s = WaitForBackgroundCompactions(db);
  if (!s.ok()) {
    return s;
  }
  if (counters != nullptr) {
    counters->compaction_waits.fetch_add(1, std::memory_order_relaxed);
  }

  const auto after_state = GetCurrentHashFilterState(db, column_family);
  if (!after_state) {
    return Status::Corruption(
        "hash filter state disappeared during targeted materialization");
  }

  const auto after = after_state->GetPartitionState(target.partition_id);
  const bool before_was_cold =
      before_state.runtime.residency_state ==
      HashFilterPartitionResidencyState::kCold;
  const bool became_hot = after.HasReadableView() &&
                          after.runtime.residency_state !=
                              HashFilterPartitionResidencyState::kCold;
  const bool saw_new_materialization = before_was_cold && became_hot;
  if (saw_new_materialization) {
    if (materializations != nullptr) {
      materializations->fetch_add(1, std::memory_order_relaxed);
    }
    std::cout << "[" << stage << "] cold partition materialized by update: "
              << "partition=" << target.partition_id
              << " key_index=" << target.key_index << " before="
              << static_cast<int>(before_state.runtime.residency_state)
              << " after=" << static_cast<int>(after.runtime.residency_state)
              << " readable=" << after.HasReadableView() << "\n";
  }

  *materialized = saw_new_materialization;
  return Status::OK();
}

Status ForceColdPartitionAndUpdate(
    DB* db, const StressConfig& config, const std::vector<std::string>& keys,
    std::vector<ModelEntry>* model,
    const std::vector<uint32_t>& cycle_partition_ids,
    const std::unordered_map<uint32_t, std::vector<uint32_t>>&
        partition_to_keys,
    uint32_t write_begin, uint32_t write_end, std::mt19937_64* rng,
    bool* saw_cold_partition, bool* saw_cycle_materialization,
  PressureCounters* counters,
  ColumnFamilyHandle* column_family = nullptr) {
  if (db == nullptr || model == nullptr || rng == nullptr ||
      saw_cold_partition == nullptr || saw_cycle_materialization == nullptr ||
      counters == nullptr) {
    return Status::InvalidArgument("force materialization inputs are null");
  }

  constexpr uint32_t kMaxColdPressureAttempts = 16;
  for (uint32_t attempt = 0; attempt < kMaxColdPressureAttempts; ++attempt) {
    std::this_thread::sleep_for(std::chrono::milliseconds(25));

    StateSummary summary;
    Status s = SummarizeHashFilterState(db, "force-cold", &summary,
                                        column_family);
    if (!s.ok()) {
      return s;
    }
    if (summary.cold > 0) {
      *saw_cold_partition = true;
    }

    bool materialized = false;
    s = MaterializeCycleTargets(
        db, config, keys, model, cycle_partition_ids, partition_to_keys,
        /*round=*/1000 + attempt, rng, "force-cold", &materialized,
        &counters->cold_update_attempts,
        &counters->cold_update_materializations, &counters->write_ops,
        counters, column_family);
    if (!s.ok()) {
      return s;
    }
    if (materialized) {
      *saw_cold_partition = true;
      *saw_cycle_materialization = true;
      return Status::OK();
    }

    Status churn = WriteModelBatch(db, keys, model, write_begin, write_end,
                                   /*round=*/1000 + attempt, rng,
                                   /*ops_per_round=*/config.ops_per_round,
                                   &counters->write_ops, &counters->delete_ops,
                                   column_family);
    if (!churn.ok()) {
      return churn;
    }

    s = FlushAndWait(db, column_family);
    if (!s.ok()) {
      return s;
    }
    counters->flushes.fetch_add(1, std::memory_order_relaxed);

    s = WaitForBackgroundCompactions(db);
    if (!s.ok()) {
      return s;
    }
    counters->compaction_waits.fetch_add(1, std::memory_order_relaxed);
  }

  return Status::Corruption(
      "failed to force a cold partition materialization under pressure");
}

Status OpenDatabase(const StressConfig& config, const Options& options,
                    std::unique_ptr<DB>* db) {
  if (db == nullptr) {
    return Status::InvalidArgument("db output is null");
  }
  DB* raw = nullptr;
  Status s = DB::Open(options, config.db_path, &raw);
  if (!s.ok()) {
    return s;
  }
  db->reset(raw);
  return Status::OK();
}

Status CreateIndexColumnFamily(const StressConfig& config, DB* db,
                               ColumnFamilyHandle** column_family) {
  if (db == nullptr || column_family == nullptr) {
    return Status::InvalidArgument("index column family inputs are null");
  }

  Options index_options;
  Status s = BuildOptions(config, true, &index_options);
  if (!s.ok()) {
    return s;
  }

  ColumnFamilyOptions index_cf_options(index_options);
  return db->CreateColumnFamily(index_cf_options, "index", column_family);
}

Status RunNativeSmokeTest(const StressConfig& config) {
  if (config.num_keys == 0 || config.rounds == 0 ||
      config.ops_per_round == 0 || config.random_reads_per_round == 0) {
    return Status::InvalidArgument("stress configuration is invalid");
  }
  if (config.hash_fanout < 2 ||
      (config.hash_fanout & (config.hash_fanout - 1)) != 0) {
    return Status::InvalidArgument("hash_fanout must be a power of two >= 2");
  }
  if (config.num_levels < 2) {
    return Status::InvalidArgument("num_levels must be >= 2");
  }
  if (config.num_keys < kCyclePartitionCount) {
    return Status::InvalidArgument("num_keys must be at least 9");
  }
  if (config.hash_fanout < kCyclePartitionCount) {
    return Status::InvalidArgument("hash_fanout must be at least 9");
  }
  if (config.real_read_percent > 100) {
    return Status::InvalidArgument("real_read_percent must be in [0, 100]");
  }
  if (config.pinned_key_count == 0 || config.pinned_key_count >= config.num_keys) {
    return Status::InvalidArgument("pinned_key_count must be in (0, num_keys)");
  }

  Status s = CleanTestEnvironment(config);
  if (!s.ok()) {
    return s;
  }

  Options options;
  s = BuildOptions(config, false, &options);
  if (!s.ok()) {
    return s;
  }

  std::unique_ptr<DB> db;
  s = OpenDatabase(config, options, &db);
  if (!s.ok()) {
    return s;
  }

  std::vector<std::string> keys;
  std::vector<std::string> ghost_keys;
  std::unordered_map<uint32_t, std::vector<uint32_t>> partition_to_keys;
  std::vector<uint32_t> cycle_partition_ids;
  s = BuildKeyCatalog(config, &keys, &ghost_keys, &partition_to_keys,
                      &cycle_partition_ids);
  if (!s.ok()) {
    return s;
  }

  std::cout << "key catalog: keys=" << keys.size()
            << " ghost_keys=" << ghost_keys.size()
            << " partition_buckets=" << partition_to_keys.size()
            << " cycle_partitions=" << cycle_partition_ids.size() << "\n";

  std::vector<ModelEntry> model(config.num_keys);
  std::mt19937_64 rng(config.seed);
  PressureCounters counters;

  const uint64_t resident_budget_bytes = ComputeResidentBudgetBytes(config);
  std::cout << "resident budget bytes=" << resident_budget_bytes
            << " native_path=true\n";

  s = WriteInitialPopulation(db.get(), keys, partition_to_keys,
                             cycle_partition_ids, &model,
                             &counters.initial_put_ops, &counters.flushes);
  if (!s.ok()) {
    return s;
  }

  s = WaitForBackgroundCompactions(db.get());
  if (!s.ok()) {
    return s;
  }

  for (uint32_t round = 1; round <= config.rounds; ++round) {
    const uint32_t churn_write_end = std::max(
        config.pinned_key_count + 1,
        static_cast<uint32_t>((config.num_keys * 3) / 4));
    s = WriteModelBatch(db.get(), keys, &model, config.pinned_key_count,
                        churn_write_end, round, &rng, config.ops_per_round,
                        &counters.write_ops, &counters.delete_ops);
    if (!s.ok()) {
      return s;
    }

    s = FlushAndWait(db.get());
    if (!s.ok()) {
      return s;
    }
    counters.flushes.fetch_add(1, std::memory_order_relaxed);

    if (config.compact_every != 0 && round % config.compact_every == 0) {
      s = WaitForBackgroundCompactions(db.get());
      if (!s.ok()) {
        return s;
      }
      counters.compaction_waits.fetch_add(1, std::memory_order_relaxed);
    }

    s = RunRandomReadPressure(db.get(), keys, ghost_keys, model, &rng,
                              config.pinned_key_count,
                              config.random_reads_per_round,
                              config.real_read_percent,
                              true /* validate_reads */, nullptr,
                              &counters.foreground_read_ops,
                              &counters.foreground_ghost_read_ops);
    if (!s.ok()) {
      return s;
    }

    if (config.real_read_percent > 0 && config.full_verify_every != 0 &&
        round % config.full_verify_every == 0) {
      s = VerifyFullState(db.get(), keys, ghost_keys, model);
      if (!s.ok()) {
        return s;
      }
    }
  }

  if (config.reopen_verification) {
    db.reset();
    s = BuildOptions(config, false, &options);
    if (!s.ok()) {
      return s;
    }

    s = OpenDatabase(config, options, &db);
    if (!s.ok()) {
      return s;
    }

    s = VerifyFullState(db.get(), keys, ghost_keys, model);
    if (!s.ok()) {
      return s;
    }
  }

  db.reset();

  s = DestroyPathIfExists(config.db_path);
  if (!s.ok()) {
    return s;
  }

  std::cout << "native smoke test completed successfully\n";
  return Status::OK();
}

Status RunStressPhase(DB* db, const StressConfig& config,
            const std::vector<std::string>& keys,
            const std::vector<std::string>& ghost_keys,
            const std::vector<uint32_t>& cycle_partition_ids,
            const std::unordered_map<uint32_t, std::vector<uint32_t>>&
              partition_to_keys,
            std::vector<ModelEntry>* model, std::mt19937_64* rng,
            bool* saw_cold_partition,
            bool* saw_cycle_materialization,
            PressureCounters* counters,
            ColumnFamilyHandle* column_family = nullptr) {
  if (db == nullptr || model == nullptr || rng == nullptr ||
      saw_cold_partition == nullptr ||
      saw_cycle_materialization == nullptr ||
      counters == nullptr) {
    return Status::InvalidArgument("stress inputs are null");
  }
  if (config.pinned_key_count == 0 || config.pinned_key_count >= config.num_keys) {
    return Status::InvalidArgument("pinned_key_count must be in (0, num_keys)");
  }
  const uint32_t churn_write_end = std::max(
      config.pinned_key_count + 1,
      static_cast<uint32_t>((config.num_keys * 3) / 4));
  if (churn_write_end > config.num_keys) {
    return Status::InvalidArgument("derived churn range is invalid");
  }

  Status s = WriteInitialPopulation(db, keys, partition_to_keys,
                                     cycle_partition_ids, model,
                                     &counters->initial_put_ops,
                                     &counters->flushes, column_family);
  if (!s.ok()) {
    return s;
  }
  s = WaitForBackgroundCompactions(db);
  if (!s.ok()) {
    return s;
  }
  counters->compaction_waits.fetch_add(1, std::memory_order_relaxed);

  std::atomic<bool> stop_background_readers{false};
  std::mutex background_error_mu;
  Status background_error = Status::OK();
  std::vector<std::thread> background_readers;
  auto finish_background_readers = [&]() {
    stop_background_readers.store(true, std::memory_order_relaxed);
    for (auto& reader : background_readers) {
      if (reader.joinable()) {
        reader.join();
      }
    }
  };
  if (config.background_reader_threads > 0) {
    background_readers.reserve(config.background_reader_threads);
    for (uint32_t reader_index = 0;
         reader_index < config.background_reader_threads; ++reader_index) {
      background_readers.emplace_back([&, reader_index]() {
        std::mt19937_64 local_rng(config.seed + 7919ULL * (reader_index + 1));
        while (!stop_background_readers.load(std::memory_order_relaxed)) {
          const Snapshot* snapshot = db->GetSnapshot();
          Status local_status = RunPinnedReadPressure(
              db, keys, ghost_keys, *model, &local_rng, config.pinned_key_count,
            config.background_reads_per_burst, config.real_read_percent,
            false /* validate_reads */,
            snapshot,
            &counters->background_read_ops,
            &counters->background_ghost_read_ops, column_family);
          db->ReleaseSnapshot(snapshot);
          if (!local_status.ok()) {
            std::lock_guard<std::mutex> lock(background_error_mu);
            if (background_error.ok()) {
              background_error = local_status;
            }
            stop_background_readers.store(true, std::memory_order_relaxed);
            return;
          }
          std::this_thread::yield();
        }
      });
    }
  }

  StateSummary summary;
  s = SummarizeHashFilterState(db, "initial", &summary, column_family);
  if (!s.ok()) {
    finish_background_readers();
    return s;
  }
  if (summary.cold > 0) {
    *saw_cold_partition = true;
  }

  bool materialized = false;
  s = MaterializeCycleTargets(db, config, keys, model, cycle_partition_ids,
                              partition_to_keys, /*round=*/0, rng, "initial",
                              &materialized,
                              &counters->cold_update_attempts,
                              &counters->cold_update_materializations,
                              &counters->write_ops, counters,
                              column_family);
  if (!s.ok()) {
    finish_background_readers();
    return s;
  }
  if (materialized) {
    *saw_cycle_materialization = true;
  }

  for (uint32_t round = 1; round <= config.rounds; ++round) {
    s = WriteModelBatch(db, keys, model, config.pinned_key_count,
              churn_write_end, round, rng, config.ops_per_round,
              &counters->write_ops,
                        &counters->delete_ops, column_family);
    if (!s.ok()) {
      finish_background_readers();
      return s;
    }

    s = FlushAndWait(db, column_family);
    if (!s.ok()) {
      finish_background_readers();
      return s;
    }
    counters->flushes.fetch_add(1, std::memory_order_relaxed);

    if (config.compact_every != 0 && round % config.compact_every == 0) {
      s = WaitForBackgroundCompactions(db);
      if (!s.ok()) {
        finish_background_readers();
        return s;
      }
      counters->compaction_waits.fetch_add(1, std::memory_order_relaxed);
    }

    const std::string stage = "round " + std::to_string(round);
    s = SummarizeHashFilterState(db, stage.c_str(), &summary, column_family);
    if (!s.ok()) {
      finish_background_readers();
      return s;
    }
    if (summary.cold > 0) {
      *saw_cold_partition = true;
    }

    materialized = false;
    s = MaterializeCycleTargets(db, config, keys, model, cycle_partition_ids,
                                partition_to_keys, round, rng, stage.c_str(),
                                &materialized,
                                &counters->cold_update_attempts,
                                &counters->cold_update_materializations,
                                &counters->write_ops, counters,
                                column_family);
    if (!s.ok()) {
      finish_background_readers();
      return s;
    }
    if (materialized) {
      *saw_cycle_materialization = true;
    }

    s = RunRandomReadPressure(db, keys, ghost_keys, *model, rng,
                              config.pinned_key_count,
                              config.random_reads_per_round,
                              config.real_read_percent,
                              true /* validate_reads */, nullptr,
                              &counters->foreground_read_ops,
                              &counters->foreground_ghost_read_ops,
                              column_family);
    if (!s.ok()) {
      finish_background_readers();
      return s;
    }

    if (config.real_read_percent > 0 && config.full_verify_every != 0 &&
        round % config.full_verify_every == 0) {
      s = VerifyFullState(db, keys, ghost_keys, *model, column_family);
      if (!s.ok()) {
        finish_background_readers();
        return s;
      }
    }

    if (config.index_cf_use_mmap && column_family != nullptr) {
      std::vector<ModelEntry> validation_model = *model;
      s = RunSnapshotValidationChecks(db, config, keys, ghost_keys,
                                      validation_model, rng, stage.c_str(),
                                      column_family, counters);
      if (!s.ok()) {
        finish_background_readers();
        return s;
      }
    }
  }

  s = WaitForBackgroundCompactions(db);
  if (!s.ok()) {
    finish_background_readers();
    return s;
  }
  counters->compaction_waits.fetch_add(1, std::memory_order_relaxed);

  if (config.require_cold_materialization &&
      counters->cold_update_materializations.load(std::memory_order_relaxed) ==
          0) {
    Status force_status = ForceColdPartitionAndUpdate(
        db, config, keys, model, cycle_partition_ids, partition_to_keys,
        config.pinned_key_count, churn_write_end, rng, saw_cold_partition,
      saw_cycle_materialization, counters, column_family);
    if (!force_status.ok()) {
      finish_background_readers();
      return force_status;
    }
  }

  finish_background_readers();
  if (!background_error.ok()) {
      return background_error;
  }

  s = VerifyFullState(db, keys, ghost_keys, *model, column_family);
  if (!s.ok()) {
    return s;
  }

  const uint64_t foreground_reads =
      counters->foreground_read_ops.load(std::memory_order_relaxed) +
      counters->foreground_ghost_read_ops.load(std::memory_order_relaxed);
  const uint64_t background_reads =
      counters->background_read_ops.load(std::memory_order_relaxed) +
      counters->background_ghost_read_ops.load(std::memory_order_relaxed);
  const uint64_t total_writes =
      counters->initial_put_ops.load(std::memory_order_relaxed) +
      counters->write_ops.load(std::memory_order_relaxed) +
      counters->delete_ops.load(std::memory_order_relaxed);

  if (foreground_reads <
      static_cast<uint64_t>(config.rounds) * config.random_reads_per_round) {
    return Status::Corruption("foreground random read count too low");
  }
  if (background_reads <
      static_cast<uint64_t>(config.background_reader_threads) *
          config.background_reads_per_burst) {
    return Status::Corruption("background read pressure was not exercised enough");
  }
  if (total_writes < static_cast<uint64_t>(config.num_keys) +
                         static_cast<uint64_t>(config.rounds) *
                             config.ops_per_round) {
    return Status::Corruption("write pressure was not exercised enough");
  }
  if (config.require_cold_materialization &&
      counters->cold_update_attempts.load(std::memory_order_relaxed) == 0) {
    return Status::Corruption("cold update was never attempted");
  }
  if (config.require_cold_materialization &&
      (counters->cold_update_materializations.load(std::memory_order_relaxed) ==
           0 ||
       !*saw_cold_partition)) {
    return Status::Corruption(
        "cold partition update/materialization was not actually triggered");
  }
  return Status::OK();
}

Status ReopenAndVerify(const StressConfig& config,
             const std::vector<std::string>& keys,
             const std::vector<std::string>& ghost_keys,
             const std::vector<uint32_t>& cycle_partition_ids,
             const std::unordered_map<uint32_t, std::vector<uint32_t>>&
               partition_to_keys,
             std::vector<ModelEntry>* model, std::mt19937_64* rng,
             bool use_index_cf = false) {
  if (model == nullptr || rng == nullptr) {
    return Status::InvalidArgument("reopen inputs are null");
  }

  Options reopen_options;
  Status s = BuildOptions(config, false, &reopen_options);
  if (!s.ok()) {
    return s;
  }

  std::unique_ptr<DB> db;
  ColumnFamilyHandle* active_column_family = nullptr;
  ColumnFamilyHandle* default_column_family = nullptr;
  ColumnFamilyHandle* reopened_index_column_family = nullptr;
  if (!use_index_cf) {
    s = OpenDatabase(config, reopen_options, &db);
    if (!s.ok()) {
      return s;
    }
  } else {
    Options index_options;
    s = BuildOptions(config, true, &index_options);
    if (!s.ok()) {
      return s;
    }

    std::vector<ColumnFamilyDescriptor> column_families;
    column_families.emplace_back(kDefaultColumnFamilyName,
                                 ColumnFamilyOptions(reopen_options));
    column_families.emplace_back("index", ColumnFamilyOptions(index_options));
    std::vector<ColumnFamilyHandle*> reopened_handles;
    DB* raw = nullptr;
    s = DB::Open(reopen_options, config.db_path, column_families,
                 &reopened_handles, &raw);
    if (!s.ok()) {
      return s;
    }
    db.reset(raw);
    if (reopened_handles.size() < 2) {
      return Status::Corruption("reopen did not return both column families");
    }
    default_column_family = reopened_handles[0];
    reopened_index_column_family = reopened_handles[1];
    active_column_family = reopened_index_column_family;
  }

  StateSummary summary;
  s = SummarizeHashFilterState(db.get(), "reopen", &summary,
                               active_column_family);
  if (!s.ok()) {
    if (reopened_index_column_family != nullptr) {
      db->DestroyColumnFamilyHandle(reopened_index_column_family);
    }
    if (default_column_family != nullptr) {
      db->DestroyColumnFamilyHandle(default_column_family);
    }
    return s;
  }

  bool materialized = false;
  s = MaterializeCycleTargets(db.get(), config, keys, model,
                              cycle_partition_ids, partition_to_keys,
                              /*round=*/0, rng, "reopen", &materialized,
                              nullptr, nullptr, nullptr, nullptr,
                              active_column_family);
  if (!s.ok()) {
    if (reopened_index_column_family != nullptr) {
      db->DestroyColumnFamilyHandle(reopened_index_column_family);
    }
    if (default_column_family != nullptr) {
      db->DestroyColumnFamilyHandle(default_column_family);
    }
    return s;
  }

  s = RunRandomReadPressure(db.get(), keys, ghost_keys, *model, rng,
                            config.pinned_key_count,
                            config.random_reads_per_round,
                            config.real_read_percent,
                            true /* validate_reads */, nullptr, nullptr,
                            nullptr, active_column_family);
  if (!s.ok()) {
    if (reopened_index_column_family != nullptr) {
      db->DestroyColumnFamilyHandle(reopened_index_column_family);
    }
    if (default_column_family != nullptr) {
      db->DestroyColumnFamilyHandle(default_column_family);
    }
    return s;
  }

  if (config.index_cf_use_mmap && active_column_family != nullptr) {
    std::vector<ModelEntry> validation_model = *model;
    s = RunSnapshotValidationChecks(db.get(), config, keys, ghost_keys,
                                    validation_model, rng, "reopen",
                                    active_column_family, nullptr);
    if (!s.ok()) {
      if (reopened_index_column_family != nullptr) {
        db->DestroyColumnFamilyHandle(reopened_index_column_family);
      }
      if (default_column_family != nullptr) {
        db->DestroyColumnFamilyHandle(default_column_family);
      }
      return s;
    }
  }

  s = VerifyFullState(db.get(), keys, ghost_keys, *model, active_column_family);
  if (reopened_index_column_family != nullptr) {
    db->DestroyColumnFamilyHandle(reopened_index_column_family);
  }
  if (default_column_family != nullptr) {
    db->DestroyColumnFamilyHandle(default_column_family);
  }
  return s;
}

Status RunPressureStressTest(const StressConfig& config,
                             bool use_index_cf) {
  if (config.num_keys == 0 || config.rounds == 0 ||
      config.ops_per_round == 0 || config.random_reads_per_round == 0) {
    return Status::InvalidArgument("stress configuration is invalid");
  }
  if (config.hash_fanout < 2 || (config.hash_fanout & (config.hash_fanout - 1)) != 0) {
    return Status::InvalidArgument("hash_fanout must be a power of two >= 2");
  }
  if (config.num_levels < 2) {
    return Status::InvalidArgument("num_levels must be >= 2");
  }
  if (config.num_keys < kCyclePartitionCount) {
    return Status::InvalidArgument("num_keys must be at least 9");
  }
  if (config.hash_fanout < kCyclePartitionCount) {
    return Status::InvalidArgument("hash_fanout must be at least 9");
  }
  if (config.background_reads_per_burst == 0) {
    return Status::InvalidArgument("background_reads_per_burst must be > 0");
  }
  if (config.real_read_percent > 100) {
    return Status::InvalidArgument("real_read_percent must be in [0, 100]");
  }
  if (config.pinned_key_count == 0 || config.pinned_key_count >= config.num_keys) {
    return Status::InvalidArgument("pinned_key_count must be in (0, num_keys)");
  }

  Status s = CleanTestEnvironment(config);
  if (!s.ok()) {
    return s;
  }

  Options options;
  s = BuildOptions(config, false, &options);
  if (!s.ok()) {
    return s;
  }

  std::unique_ptr<DB> db;
  s = OpenDatabase(config, options, &db);
  if (!s.ok()) {
    return s;
  }

  ColumnFamilyHandle* index_column_family = nullptr;
  if (use_index_cf) {
    s = CreateIndexColumnFamily(config, db.get(), &index_column_family);
    if (!s.ok()) {
      return s;
    }
  }

  std::vector<std::string> keys;
  std::vector<std::string> ghost_keys;
  std::unordered_map<uint32_t, std::vector<uint32_t>> partition_to_keys;
  std::vector<uint32_t> cycle_partition_ids;
  s = BuildKeyCatalog(config, &keys, &ghost_keys, &partition_to_keys,
                      &cycle_partition_ids);
  if (!s.ok()) {
    return s;
  }

  std::cout << "key catalog: keys=" << keys.size()
            << " ghost_keys=" << ghost_keys.size()
            << " partition_buckets=" << partition_to_keys.size()
            << " cycle_partitions=" << cycle_partition_ids.size() << "\n";

  std::vector<ModelEntry> model(config.num_keys);
  std::mt19937_64 rng(config.seed);
  PressureCounters counters;
  const uint64_t resident_budget_bytes = ComputeResidentBudgetBytes(config);
  std::cout << "resident budget bytes=" << resident_budget_bytes
            << " resident_partition_target=" << kResidentPartitionCount
            << " cycle_partition_count=" << kCyclePartitionCount << "\n";

#ifndef NDEBUG
  SyncPoint::GetInstance()->SetCallBack(
      "HashCuckooFilterManager::LoadPartitionFromGenerationStore:AfterBegin",
      [&](void*) {
        counters.cold_load_attempts.fetch_add(1, std::memory_order_relaxed);
      });
  SyncPoint::GetInstance()->SetCallBack(
      "Version::Get::Begin", [&](void* arg) {
        if (g_probe_trace_context == nullptr) {
          return;
        }
        const auto* version = static_cast<const Version*>(arg);
        if (version == nullptr) {
          return;
        }
        g_probe_trace_context->expected = ComputeExpectedProbeRoute(
            g_probe_trace_context->db, g_probe_trace_context->column_family,
            version, g_probe_trace_context->key);
      });
  SyncPoint::GetInstance()->SetCallBack(
      "Version::Get::ProbeFile", [&](void* arg) {
        if (g_probe_trace_context == nullptr) {
          return;
        }
        const auto* file_meta = static_cast<const FileMetaData*>(arg);
        if (file_meta == nullptr) {
          return;
        }
        g_probe_trace_context->actual_file_numbers.push_back(
            file_meta->fd.GetNumber());
      });
  SyncPoint::GetInstance()->EnableProcessing();
#endif

  bool saw_cold_partition = false;
  bool saw_cycle_materialization = false;
  s = RunStressPhase(db.get(), config, keys, ghost_keys, cycle_partition_ids,
                     partition_to_keys, &model, &rng, &saw_cold_partition,
                     &saw_cycle_materialization, &counters,
                     index_column_family);
#ifndef NDEBUG
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
#endif
  if (!s.ok()) {
    if (index_column_family != nullptr) {
      db->DestroyColumnFamilyHandle(index_column_family);
    }
    return s;
  }

  if (!saw_cold_partition) {
    std::cout << "stress workload did not observe a cold partition; "
              << "continuing because correctness is the primary check\n";
  }
  if (!saw_cycle_materialization) {
    std::cout
        << "stress workload did not trigger a cold-partition materialization; "
        << "continuing because correctness is the primary check\n";
  }

  std::cout << "pressure counters: initial_put_ops="
            << counters.initial_put_ops.load(std::memory_order_relaxed)
            << " write_ops=" << counters.write_ops.load(std::memory_order_relaxed)
            << " delete_ops=" << counters.delete_ops.load(std::memory_order_relaxed)
            << " foreground_read_ops="
            << counters.foreground_read_ops.load(std::memory_order_relaxed)
            << " foreground_ghost_read_ops="
            << counters.foreground_ghost_read_ops.load(std::memory_order_relaxed)
            << " background_read_ops="
            << counters.background_read_ops.load(std::memory_order_relaxed)
            << " background_ghost_read_ops="
            << counters.background_ghost_read_ops.load(std::memory_order_relaxed)
            << " snapshot_validation_read_ops="
            << counters.snapshot_validation_read_ops.load(
                   std::memory_order_relaxed)
            << " snapshot_validation_ghost_read_ops="
            << counters.snapshot_validation_ghost_read_ops.load(
                   std::memory_order_relaxed)
            << " flushes=" << counters.flushes.load(std::memory_order_relaxed)
            << " compaction_waits="
            << counters.compaction_waits.load(std::memory_order_relaxed)
            << " cold_update_attempts="
            << counters.cold_update_attempts.load(std::memory_order_relaxed)
            << " cold_update_materializations="
            << counters.cold_update_materializations.load(
                   std::memory_order_relaxed)
            << " cold_load_attempts="
            << counters.cold_load_attempts.load(std::memory_order_relaxed)
            << "\n";

  if (config.reopen_verification) {
    if (index_column_family != nullptr) {
      db->DestroyColumnFamilyHandle(index_column_family);
      index_column_family = nullptr;
    }
    db.reset();
    s = ReopenAndVerify(config, keys, ghost_keys, cycle_partition_ids,
                        partition_to_keys, &model, &rng, use_index_cf);
    if (!s.ok()) {
      return s;
    }
  }

  if (index_column_family != nullptr) {
    db->DestroyColumnFamilyHandle(index_column_family);
    index_column_family = nullptr;
  }

  db.reset();

  s = DestroyPathIfExists(config.db_path);
  if (!s.ok()) {
    return s;
  }

  std::cout << "stress test completed successfully\n";
  return Status::OK();
}

bool ParseArguments(int argc, char** argv, StressConfig* config) {
  if (config == nullptr) {
    return false;
  }

  for (int i = 1; i < argc; ++i) {
    const std::string arg(argv[i]);
    if (arg == "--help" || arg == "-h") {
      PrintUsage(argv[0]);
      return false;
    }

    std::string value;
    if (ConsumeFlag(arg, "db_path", &value)) {
      config->db_path = value;
      continue;
    }
    if (ConsumeFlag(arg, "num_keys", &value)) {
      if (!ParseUInt32(value, &config->num_keys)) {
        return false;
      }
      continue;
    }
    if (ConsumeFlag(arg, "rounds", &value)) {
      if (!ParseUInt32(value, &config->rounds)) {
        return false;
      }
      continue;
    }
    if (ConsumeFlag(arg, "ops_per_round", &value)) {
      if (!ParseUInt32(value, &config->ops_per_round)) {
        return false;
      }
      continue;
    }
    if (ConsumeFlag(arg, "random_reads_per_round", &value)) {
      if (!ParseUInt32(value, &config->random_reads_per_round)) {
        return false;
      }
      continue;
    }
    if (ConsumeFlag(arg, "full_verify_every", &value)) {
      if (!ParseUInt32(value, &config->full_verify_every)) {
        return false;
      }
      continue;
    }
    if (ConsumeFlag(arg, "compact_every", &value)) {
      if (!ParseUInt32(value, &config->compact_every)) {
        return false;
      }
      continue;
    }
    if (ConsumeFlag(arg, "seed", &value)) {
      if (!ParseUInt64(value, &config->seed)) {
        return false;
      }
      continue;
    }
    if (ConsumeFlag(arg, "resident_budget_kb", &value)) {
      if (!ParseUInt64(value, &config->resident_budget_bytes)) {
        return false;
      }
      config->resident_budget_bytes *= 1024ULL;
      continue;
    }
    if (ConsumeFlag(arg, "write_buffer_kb", &value)) {
      if (!ParseUInt64(value, &config->write_buffer_bytes)) {
        return false;
      }
      config->write_buffer_bytes *= 1024ULL;
      continue;
    }
    if (ConsumeFlag(arg, "target_file_kb", &value)) {
      if (!ParseUInt64(value, &config->target_file_size_bytes)) {
        return false;
      }
      config->target_file_size_bytes *= 1024ULL;
      continue;
    }
    if (ConsumeFlag(arg, "cache_mb", &value)) {
      if (!ParseUInt64(value, &config->block_cache_bytes)) {
        return false;
      }
      config->block_cache_bytes *= 1024ULL * 1024ULL;
      continue;
    }
    if (ConsumeFlag(arg, "capacity", &value)) {
      if (!ParseUInt32(value, &config->hash_cuckoo_capacity)) {
        return false;
      }
      continue;
    }
    if (ConsumeFlag(arg, "fanout", &value)) {
      if (!ParseUInt32(value, &config->hash_fanout)) {
        return false;
      }
      continue;
    }
    if (ConsumeFlag(arg, "num_levels", &value)) {
      if (!ParseUInt32(value, &config->num_levels)) {
        return false;
      }
      continue;
    }
    if (ConsumeFlag(arg, "background_jobs", &value)) {
      if (!ParseUInt32(value, &config->max_background_jobs)) {
        return false;
      }
      continue;
    }
    if (ConsumeFlag(arg, "background_reader_threads", &value)) {
      if (!ParseUInt32(value, &config->background_reader_threads)) {
        return false;
      }
      continue;
    }
    if (ConsumeFlag(arg, "background_reads_per_burst", &value)) {
      if (!ParseUInt32(value, &config->background_reads_per_burst)) {
        return false;
      }
      continue;
    }
    if (ConsumeFlag(arg, "pinned_key_count", &value)) {
      if (!ParseUInt32(value, &config->pinned_key_count)) {
        return false;
      }
      continue;
    }
    if (ConsumeFlag(arg, "real_read_percent", &value)) {
      if (!ParseUInt32(value, &config->real_read_percent) ||
          config->real_read_percent > 100) {
        return false;
      }
      continue;
    }
    if (arg == "--require_cold_materialization") {
      config->require_cold_materialization = true;
      continue;
    }
    if (arg == "--exercise_index_cf") {
      config->exercise_index_cf = true;
      continue;
    }
    if (arg == "--index_cf_no_mmap") {
      config->index_cf_use_mmap = false;
      continue;
    }
    if (arg == "--no_reopen" || arg == "--no-reopen") {
      config->reopen_verification = false;
      continue;
    }

    std::cerr << "unknown argument: " << arg << "\n";
    PrintUsage(argv[0]);
    return false;
  }

  return true;
}

}  // namespace

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  using namespace ROCKSDB_NAMESPACE;

  StressConfig config;
  if (!ParseArguments(argc, argv, &config)) {
    return 1;
  }

  Status s = RunNativeSmokeTest(config);
  if (!s.ok()) {
    std::cerr << "hash filter mmap native smoke test failed: "
              << s.ToString() << "\n";
    return 1;
  }

  if (config.exercise_index_cf) {
    StressConfig index_config = config;
    index_config.db_path = config.db_path + ".index";
    std::cout << "index CF stress mmap_enabled="
              << index_config.index_cf_use_mmap << "\n";
    s = RunPressureStressTest(index_config, true);
    if (!s.ok()) {
      std::cerr << "hash filter mmap index CF stress test failed: "
                << s.ToString() << "\n";
      return 1;
    }
  }
  return 0;
}
