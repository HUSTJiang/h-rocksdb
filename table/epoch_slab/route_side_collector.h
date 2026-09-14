#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "db/table_properties_collector.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/status.h"
#include "table/epoch_slab/route_side_block.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {

class RouteSideCollectorResolver {
 public:
  virtual ~RouteSideCollectorResolver() = default;
  virtual const Comparator* user_comparator() const = 0;
  virtual Status ResolvePoint(uint32_t cf_id, const Slice& user_key,
                              uint64_t* route,
                              RouteSidePointRecord* record) = 0;
  virtual Status SplitRange(uint32_t cf_id, const Slice& begin,
                            const Slice& end, uint64_t sequence,
                            std::vector<RouteSideRangeRecord>* fragments) = 0;
  virtual Status FinalizeSections(uint64_t file_number, bool is_flush_output,
                                  std::vector<RouteSideSection>* sections) = 0;
};

class RouteSideBlockCollector final : public IntTblPropCollector {
 public:
  RouteSideBlockCollector(std::shared_ptr<RouteSideCollectorResolver> resolver,
                          uint32_t cf_id, uint64_t file_number)
      : resolver_(std::move(resolver)), cf_id_(cf_id), file_number_(file_number) {}
  void SetOutputFileNumber(uint64_t file_number) { file_number_ = file_number; }
  void SetIsFlushOutput(bool is_flush_output) { is_flush_output_ = is_flush_output; }
  void SetEmitPointSections(bool emit) { emit_point_sections_ = emit; }
  void SetEmitRangeSections(bool emit) { emit_range_sections_ = emit; }
  uint64_t output_file_number() const { return file_number_; }
  Status InternalAdd(const Slice& key, const Slice& value,
                     uint64_t file_size) override;
  void BlockAdd(uint64_t, uint64_t, uint64_t) override {}
  Status Finish(UserCollectedProperties* properties) override;
  const char* Name() const override { return "RouteSideBlockCollector"; }
  UserCollectedProperties GetReadableProperties() const override;

 private:
  std::shared_ptr<RouteSideCollectorResolver> resolver_;
  uint32_t cf_id_ = 0;
  uint64_t file_number_ = 0;
  bool is_flush_output_ = false;
  bool emit_point_sections_ = true;
  bool emit_range_sections_ = true;
  bool poisoned_ = false;
  bool finished_ = false;
  std::string finished_bytes_;
  bool have_last_user_key_ = false;
  std::string last_user_key_;
  std::vector<RouteSideSection> sections_;
  // Section lookup is on the flush/compaction hot path (one call per point).
  // Keep route/kind -> vector index so collecting a large SST stays linear in
  // the number of records rather than multiplying by the number of routes.
  std::unordered_map<uint64_t, size_t> point_section_index_;
  std::unordered_map<uint64_t, size_t> range_section_index_;
};

class RouteSideBlockCollectorFactory final : public IntTblPropCollectorFactory {
 public:
  RouteSideBlockCollectorFactory(std::shared_ptr<RouteSideCollectorResolver> resolver,
                                 uint64_t file_number = 0)
      : resolver_(std::move(resolver)), file_number_(file_number) {}
  void SetOutputFileNumber(uint64_t file_number) { file_number_ = file_number; }
  IntTblPropCollector* CreateIntTblPropCollector(uint32_t cf_id, int) override {
    return new RouteSideBlockCollector(resolver_, cf_id, file_number_);
  }
  const char* Name() const override { return "RouteSideBlockCollector"; }
 private:
  std::shared_ptr<RouteSideCollectorResolver> resolver_;
  uint64_t file_number_ = 0;
};

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
