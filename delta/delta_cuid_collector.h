#pragma once

#include <cstdint>
#include <unordered_set>
#include <vector>

#include "delta/global_delete_count_table.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/table_properties.h"

namespace ROCKSDB_NAMESPACE {

// SST user_collected_properties key for the serialized GDCT CUID set.
// Format: [count:uint32_le][(dbid:uint32_le)(tableid:uint32_le)(cuid:uint64_le)]...
// Each entry is 16 bytes; total size = 4 + count * 16.
static constexpr const char* kGDCTCUIDsPropertyKey = "gdct_cuids";

// Per-SST collector that accumulates the full set of (dbid, tableid, cuid)
// triples seen during SST construction, then serializes them to
// user_collected_properties["gdct_cuids"] in Finish().
//
// This data is used by HotspotManager to maintain GDCT file-level reference
// counts: ApplyNewSSTToGDCT() on flush/compaction output, and
// RemoveSSTFromGDCT() on compaction input deref.
class DeltaCUIDCollector : public TablePropertiesCollector {
 public:
  Status AddUserKey(const Slice& key, const Slice& value, EntryType type,
                    SequenceNumber seq, uint64_t file_size) override;

  Status Finish(UserCollectedProperties* properties) override;

  const char* Name() const override { return "DeltaCUIDCollector"; }

  UserCollectedProperties GetReadableProperties() const override { return {}; }

 private:
  struct KeyHash {
    size_t operator()(const GDCTKey& k) const { return GDCTKeyHash{}(k); }
  };
  struct KeyEq {
    bool operator()(const GDCTKey& a, const GDCTKey& b) const {
      return a == b;
    }
  };
  std::unordered_set<GDCTKey, KeyHash, KeyEq> keys_;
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
// to a vector of GDCTKeys.  Returns empty vector on any format error.
std::vector<GDCTKey> DeserializeGDCTCUIDs(const std::string& blob);

}  // namespace ROCKSDB_NAMESPACE
