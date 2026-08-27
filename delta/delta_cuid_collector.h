#pragma once

#include <cstdint>
#include <string>
#include <unordered_map>
#include <vector>

#include "delta/global_delete_count_table.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/table_properties.h"

namespace ROCKSDB_NAMESPACE {

static constexpr const char* kGDCTCUIDsPropertyKey = "gdct_cuids";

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
  std::unordered_map<GDCTKey, SequenceNumber, GDCTKeyHash> min_seq_by_key_;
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

// Strict decoder for restore/ingestion paths. In addition to validating the
// encoded length, it requires the CUIDs to be strictly increasing, which is
// the canonical representation emitted by DeltaCUIDCollector.
Status DeserializeGDCTSSTFileRefsStrict(const std::string& blob,
                                        std::vector<GDCTSSTFileRef>* refs);

}  // namespace ROCKSDB_NAMESPACE
