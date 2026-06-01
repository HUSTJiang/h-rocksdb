#pragma once

#include <cstdint>
#include <unordered_map>
#include <vector>

#include "delta/global_delete_count_table.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/table_properties.h"

namespace ROCKSDB_NAMESPACE {

// SST user_collected_properties key for the serialized GDCT per-cuid minimum
// sequence map.
// Format: [count:uint32_le][(cuid:uint64_le)(min_seq:uint64_le)]...
// Each entry is 16 bytes; total size = 4 + count * 16.
static constexpr const char* kGDCTCUIDsPropertyKey = "gdct_cuids";

struct GDCTSSTFileRef {
  GDCTKey key;
  SequenceNumber min_seq = 0;
};

// Per-SST collector that accumulates the minimum sequence number for each
// cuid seen during SST construction, then serializes it to
// user_collected_properties["gdct_cuids"] in Finish().
//
// This data is used by HotspotManager to maintain GDCT file-level reference
// counts: ApplyNewSSTToGDCT() on flush/compaction output, and
// RemoveSSTFromGDCT() when an obsolete SST is physically deleted.
class DeltaCUIDCollector : public TablePropertiesCollector {
 public:
  Status AddUserKey(const Slice& key, const Slice& value, EntryType type,
                    SequenceNumber seq, uint64_t file_size) override;

  Status Finish(UserCollectedProperties* properties) override;

  const char* Name() const override { return "DeltaCUIDCollector"; }

 UserCollectedProperties GetReadableProperties() const override { return {}; }

 private:
  std::unordered_map<GDCTKey, SequenceNumber, GDCTKeyHash> min_seq_by_key_;
};

// Factory that creates one DeltaCUIDCollector per SST build.
// Register this in the delta CF's table_properties_collector_factories;
// column_family.cc injects it automatically when hotspot_manager is set.
class DeltaCUIDCollectorFactory : public TablePropertiesCollectorFactory {
 public:
  TablePropertiesCollector* CreateTablePropertiesCollector(
      TablePropertiesCollectorFactory::Context /*ctx*/) override {
    return new DeltaCUIDCollector();
  }

  const char* Name() const override { return "DeltaCUIDCollectorFactory"; }
};

// Deserialize a gdct_cuids blob (written by DeltaCUIDCollector::Finish) back
// to a vector of per-cuid minimum-sequence records. Returns empty vector on
// any format error.
std::vector<GDCTSSTFileRef> DeserializeGDCTSSTFileRefs(const std::string& blob);

}  // namespace ROCKSDB_NAMESPACE
