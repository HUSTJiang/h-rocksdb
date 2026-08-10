#pragma once

#include <cassert>
#include <cstdint>
#include <string>

#include "db/column_family.h"
#include "db/kv_checksum.h"
#include "rocksdb/sst_partitioner.h"
#include "util/cast_util.h"
#include "util/hash_key_adapter.h"
#include "util/hash_tree_routing.h"

namespace ROCKSDB_NAMESPACE {

inline bool IsIndexColumnFamilyName(const std::string& cf_name) {
  return cf_name == "index";
}

inline bool IsIndexCF(const ColumnFamilyData* cfd) {
  return cfd != nullptr && IsIndexColumnFamilyName(cfd->GetName());
}

// This predicate only validates an option value. It intentionally does not
// mean that a CF uses hash compaction; that decision must go through the
// ColumnFamilyData/Handle overload below, which includes the Index CF gate.
inline bool IsValidHashCompactionFanout(const uint32_t hash_fanout) {
  return HashTreeRouting::IsValidFanout(hash_fanout);
}

inline bool IsValidHashCompactionOptions(const ColumnFamilyOptions& options) {
  return HashTreeRouting::IsValidLayout(options.hash_fanout,
                                        options.num_levels);
}

inline bool UsesHashCompaction(const ColumnFamilyData* cfd) {
  return IsIndexCF(cfd) &&
         HashTreeRouting::IsValidLayout(cfd->ioptions()->hash_fanout,
                                        cfd->ioptions()->num_levels);
}

inline bool UsesHashCompaction(ColumnFamilyHandle* column_family) {
  if (column_family == nullptr) {
    return false;
  }
  auto* cfh = static_cast_with_check<ColumnFamilyHandleImpl>(column_family);
  return UsesHashCompaction(cfh->cfd());
}

inline std::string HashManifestComparatorName(
    const std::string& logical_comparator_name, const uint32_t hash_fanout) {
  return "rocksdb.HashPrefixLayoutV1(fanout=" +
         std::to_string(hash_fanout) + ",logical=" +
         logical_comparator_name + ")";
}

inline std::string ManifestComparatorName(const ColumnFamilyData* cfd) {
  assert(cfd != nullptr);
  const std::string logical_name = cfd->logical_user_comparator()->Name();
  return UsesHashCompaction(cfd)
             ? HashManifestComparatorName(logical_name,
                                          cfd->ioptions()->hash_fanout)
             : logical_name;
}

inline std::string ManifestComparatorNameForOptions(
    const std::string& cf_name, const ColumnFamilyOptions& options) {
  const std::string logical_name = options.comparator->Name();
  return IsIndexColumnFamilyName(cf_name) &&
                 IsValidHashCompactionOptions(options)
             ? HashManifestComparatorName(logical_name, options.hash_fanout)
             : logical_name;
}

// Hash compaction options are only meaningful for the index column family.
// For any other CF name, strip the hash-specific fields before validation so
// they behave like unsupported no-ops instead of changing validation results.
inline ColumnFamilyOptions StripHashCompactionOptions(
    const ColumnFamilyOptions& cf_options) {
  ColumnFamilyOptions result = cf_options;
  result.hash_fanout = 0;
  result.hash_cuckoo_filter_enabled = false;
  result.hash_cuckoo_filter_capacity = 0;
  result.hash_overflow_bitset_capacity = 0;
  result.hash_filter_mmap_enabled = false;
  result.hash_filter_max_resident_filter_bytes = 0;
  result.hash_filter_min_residency_time_micros = 0;
  if (result.sst_partitioner_factory != nullptr &&
      result.sst_partitioner_factory
              ->CheckedCast<SstPartitionerHashPrefixFactory>() != nullptr) {
    result.sst_partitioner_factory = nullptr;
  }
  return result;
}

inline ColumnFamilyOptions ValidationOptionsForCFName(
    const ImmutableDBOptions& db_options, const ColumnFamilyOptions& cf_options,
    const std::string& cf_name) {
  if (IsIndexColumnFamilyName(cf_name)) {
    return SanitizeOptionsForCFName(db_options, cf_options, cf_name);
  }
  return StripHashCompactionOptions(cf_options);
}

inline Slice MaybeHashPrefixLookupKey(const ColumnFamilyData* cfd,
                                      const Slice& key,
                                      std::string* hash_prefixed_key) {
  if (!UsesHashCompaction(cfd)) {
    return key;
  }
  assert(hash_prefixed_key != nullptr);
  HashKeyAdapter::MakeStoredUserKey(hash_prefixed_key, key);
  return Slice(*hash_prefixed_key);
}

inline Slice MaybeGetMemTableKey(const ColumnFamilyData* cfd, const Slice& key,
                                 std::string* hash_prefixed_key) {
  if (!UsesHashCompaction(cfd)) {
    return key;
  }
  assert(hash_prefixed_key != nullptr);
  HashKeyAdapter::MakeStoredUserKey(hash_prefixed_key, key);
  return Slice(*hash_prefixed_key);
}

inline Slice PrepareMemTableKey(const ColumnFamilyData* cfd, const Slice& key,
                                std::string* hash_prefixed_key,
                                ProtectionInfoKVOS64* kv_prot_info) {
  const Slice memtable_key = MaybeGetMemTableKey(cfd, key, hash_prefixed_key);
  if (kv_prot_info != nullptr && (memtable_key.size() != key.size() ||
                                  memtable_key.data() != key.data())) {
    kv_prot_info->UpdateK(key, memtable_key);
  }
  return memtable_key;
}

}  // namespace ROCKSDB_NAMESPACE
