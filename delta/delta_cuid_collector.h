#pragma once

#include <array>
#include <cstdint>
#include <map>
#include <string>
#include <unordered_map>
#include <vector>

#include "delta/global_delete_count_table.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/table_properties.h"

namespace ROCKSDB_NAMESPACE {

static constexpr const char* kGDCTCUIDsPropertyKey = "gdct_cuids";
static constexpr const char* kGDCTNamespacesPropertyKey = "gdct_namespaces_v1";
using GDCTNamespaceSequences = std::map<std::string, SequenceNumber>;

struct GDCTSSTFileRef {
  GDCTKey key;
  SequenceNumber min_seq = 0;
};

class DeltaCUIDCollector : public TablePropertiesCollector {
 public:
  Status AddUserKey(const Slice& key, const Slice& value, EntryType type,
                    SequenceNumber seq, uint64_t file_size) override;

  Status Finish(UserCollectedProperties* properties) override;

  const char* Name() const override { return "DeltaCUIDCollector"; }

  UserCollectedProperties GetReadableProperties() const override { return {}; }

 private:
  GDCTNamespaceSequences min_seq_by_namespace_;
  std::array<char, 16> last_namespace_{};
  SequenceNumber* last_minimum_ = nullptr;
};

class DeltaCUIDCollectorFactory : public TablePropertiesCollectorFactory {
 public:
  TablePropertiesCollector* CreateTablePropertiesCollector(
      TablePropertiesCollectorFactory::Context /*ctx*/) override {
    return new DeltaCUIDCollector();
  }

  const char* Name() const override { return "DeltaCUIDCollectorFactory"; }
};

std::vector<GDCTSSTFileRef> DeserializeGDCTSSTFileRefs(const std::string& blob);
Status DecodeGDCTNamespaceSequences(const Slice& encoded,
                                   GDCTNamespaceSequences* sequences);

}  // namespace ROCKSDB_NAMESPACE
