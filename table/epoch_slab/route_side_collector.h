#pragma once

#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <set>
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

// Optional in-memory handoff for finalized side sections. A flush publishes
// its delta immediately after the SST build, so decoding the encoded table
// property back into sections is pure overhead; the collector moves its
// already-finalized sections here instead. Only file numbers explicitly
// armed by the caller are retained, and Take erases both the arm and the
// payload, so a build that is abandoned (or a lane that publishes nothing)
// cannot accumulate entries.
class RouteSideSectionSink {
 public:
  void Arm(uint64_t file_number) {
    std::lock_guard<std::mutex> l(mu_);
    armed_.insert(file_number);
  }
  void Publish(uint64_t file_number, std::vector<RouteSideSection> sections) {
    std::lock_guard<std::mutex> l(mu_);
    if (armed_.count(file_number) == 0) return;
    ready_[file_number] = std::move(sections);
  }
  bool Take(uint64_t file_number, std::vector<RouteSideSection>* out) {
    std::lock_guard<std::mutex> l(mu_);
    armed_.erase(file_number);
    auto it = ready_.find(file_number);
    if (it == ready_.end()) return false;
    if (out != nullptr) *out = std::move(it->second);
    ready_.erase(it);
    return true;
  }

 private:
  std::mutex mu_;
  std::set<uint64_t> armed_;
  std::map<uint64_t, std::vector<RouteSideSection>> ready_;
};

class RouteSideBlockCollector final : public IntTblPropCollector {
 public:
  RouteSideBlockCollector(std::shared_ptr<RouteSideCollectorResolver> resolver,
                          uint32_t cf_id, uint64_t file_number,
                          std::shared_ptr<RouteSideSectionSink> sink = nullptr)
      : resolver_(std::move(resolver)),
        section_sink_(std::move(sink)),
        cf_id_(cf_id),
        file_number_(file_number) {}
  void SetOutputFileNumber(uint64_t file_number) { file_number_ = file_number; }
  void SetIsFlushOutput(bool is_flush_output) { is_flush_output_ = is_flush_output; }
  void SetEmitPointSections(bool emit) { emit_point_sections_ = emit; }
  void SetEmitRangeSections(bool emit) { emit_range_sections_ = emit; }
  Status InternalAdd(const Slice& key, const Slice& value,
                     uint64_t file_size) override;
  void BlockAdd(uint64_t, uint64_t, uint64_t) override {}
  Status Finish(UserCollectedProperties* properties) override;
  const char* Name() const override { return "RouteSideBlockCollector"; }
  UserCollectedProperties GetReadableProperties() const override;

 private:
  std::shared_ptr<RouteSideCollectorResolver> resolver_;
  std::shared_ptr<RouteSideSectionSink> section_sink_;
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
  // Set when a finished collector moved its sections into the sink; the
  // readable-properties diagnostic then reports this instead of the (now
  // empty) member vector.
  size_t finalized_section_count_ = 0;
  // Section lookup is on the flush/compaction hot path (one call per point).
  // Keep route/kind -> vector index so collecting a large SST stays linear in
  // the number of records rather than multiplying by the number of routes.
  std::unordered_map<uint64_t, size_t> point_section_index_;
  std::unordered_map<uint64_t, size_t> range_section_index_;
  // One-entry route -> point-section cache: output keys are route-ordered, so
  // consecutive records normally land in the same section and skip the map
  // lookup.
  bool have_last_point_section_ = false;
  uint64_t last_point_section_route_ = 0;
  size_t last_point_section_index_ = 0;
};

class RouteSideBlockCollectorFactory final : public IntTblPropCollectorFactory {
 public:
  RouteSideBlockCollectorFactory(std::shared_ptr<RouteSideCollectorResolver> resolver,
                                 uint64_t file_number = 0)
      : resolver_(std::move(resolver)), file_number_(file_number) {}
  void SetSectionSink(std::shared_ptr<RouteSideSectionSink> sink) {
    section_sink_ = std::move(sink);
  }
  IntTblPropCollector* CreateIntTblPropCollector(uint32_t cf_id, int) override {
    return new RouteSideBlockCollector(resolver_, cf_id, file_number_,
                                       section_sink_);
  }
  const char* Name() const override { return "RouteSideBlockCollector"; }
 private:
  std::shared_ptr<RouteSideCollectorResolver> resolver_;
  std::shared_ptr<RouteSideSectionSink> section_sink_;
  uint64_t file_number_ = 0;
};

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
