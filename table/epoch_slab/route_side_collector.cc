#include "table/epoch_slab/route_side_collector.h"

#include <algorithm>
#include <iterator>

#include "db/dbformat.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {

Status RouteSideBlockCollector::InternalAdd(const Slice& key,
                                             const Slice& value, uint64_t) {
  if (poisoned_) return Status::OK();
  ParsedInternalKey ikey;
  Status s = ParseInternalKey(key, &ikey, false);
  if (!s.ok() || resolver_ == nullptr) { poisoned_ = true; return Status::OK(); }
  if (ikey.type == kTypeRangeDeletion) {
    if (!emit_range_sections_) return Status::OK();
    std::vector<RouteSideRangeRecord> fragments;
    s = resolver_->SplitRange(cf_id_, ikey.user_key, value, ikey.sequence,
                              &fragments);
    if (!s.ok()) { poisoned_ = true; return Status::OK(); }
    for (auto& f : fragments) {
      const uint64_t route = f.route;
      auto index = range_section_index_.find(route);
      if (index == range_section_index_.end()) {
        RouteSideSection section;
        section.route = route;
        section.kind = kRouteSideRangeFragment;
        section.complete = true;
        sections_.push_back(std::move(section));
        const size_t new_index = sections_.size() - 1;
        range_section_index_.emplace(route, new_index);
        index = range_section_index_.find(route);
      }
      sections_[index->second].ranges.push_back(std::move(f));
    }
    return Status::OK();
  }
  if (have_last_user_key_ && resolver_->user_comparator() != nullptr &&
      resolver_->user_comparator()->Compare(ikey.user_key,
                                            Slice(last_user_key_)) == 0) {
    return Status::OK();
  }
  have_last_user_key_ = true;
  last_user_key_.assign(ikey.user_key.data(), ikey.user_key.size());
  uint64_t route = 0;
  RouteSidePointRecord record;
  if (!emit_point_sections_) return Status::OK();
  s = resolver_->ResolvePoint(cf_id_, ikey.user_key, &route, &record);
  if (!s.ok() || record.fingerprint == 0) {
    poisoned_ = true;
    return Status::OK();
  }
  size_t section_index = 0;
  if (have_last_point_section_ && last_point_section_route_ == route) {
    section_index = last_point_section_index_;
  } else {
    auto index = point_section_index_.find(route);
    if (index == point_section_index_.end()) {
      RouteSideSection section;
      section.route = route;
      section.kind = kRouteSidePoint5B;
      section.complete = true;
      sections_.push_back(std::move(section));
      section_index = sections_.size() - 1;
      point_section_index_.emplace(route, section_index);
    } else {
      section_index = index->second;
    }
    have_last_point_section_ = true;
    last_point_section_route_ = route;
    last_point_section_index_ = section_index;
  }
  sections_[section_index].points.push_back(record);
  return Status::OK();
}

Status RouteSideBlockCollector::Finish(UserCollectedProperties* properties) {
  if (properties == nullptr) return Status::InvalidArgument("null properties");
  if (finished_) {
    if (!finished_bytes_.empty()) {
      (*properties)[kRouteSideBlockPropertyName] = finished_bytes_;
    }
    return Status::OK();
  }
  if (poisoned_) {
    return Status::Corruption("route side collector poisoned");
  }
  if (!emit_point_sections_ && !emit_range_sections_) return Status::OK();
  // A non-bottom output with no point/range records has no route scope and
  // therefore has no valid route-side container. Bottom outputs are handled
  // by the same early return above; neither case fabricates a route.
  if (sections_.empty()) return Status::OK();
  std::vector<uint64_t> routes;
  for (const auto& section : sections_) routes.push_back(section.route);
  std::sort(routes.begin(), routes.end());
  routes.erase(std::unique(routes.begin(), routes.end()), routes.end());
  for (uint64_t route : routes) {
    std::vector<uint8_t> required_kinds;
    if (emit_point_sections_) required_kinds.push_back(kRouteSidePoint5B);
    if (emit_range_sections_) required_kinds.push_back(kRouteSideRangeFragment);
    for (uint8_t kind : required_kinds) {
      auto it = std::find_if(sections_.begin(), sections_.end(),
                             [&](const RouteSideSection& x) {
                               return x.route == route && x.kind == kind;
                             });
      if (it == sections_.end()) {
        RouteSideSection empty;
        empty.route = route;
        empty.kind = kind;
        empty.complete = true;
        sections_.push_back(std::move(empty));
      }
    }
  }
  std::sort(sections_.begin(), sections_.end(),
            [](const RouteSideSection& a, const RouteSideSection& b) {
              if (a.route != b.route) return a.route < b.route;
              return a.kind < b.kind;
            });
  if (resolver_ == nullptr) return Status::Corruption("route side: missing resolver");
  const Comparator* user_comparator = resolver_->user_comparator();
  if (user_comparator == nullptr)
    return Status::Corruption("route side: missing user comparator");
  // Normalize range evidence in the existing output pass. This merges
  // only equal-sequence overlap/adjacency, preserving ordering semantics.
  for (auto& section : sections_) {
    if (section.kind != kRouteSideRangeFragment) continue;
    Status normalized = NormalizeRouteSideRanges(
        section.route, *user_comparator, &section.ranges);
    if (!normalized.ok()) {
      return normalized;
    }
  }
  Status finalize = resolver_->FinalizeSections(file_number_, is_flush_output_,
                                                &sections_);
  if (!finalize.ok()) {
    return finalize;
  }
  std::sort(sections_.begin(), sections_.end(),
            [](const RouteSideSection& a, const RouteSideSection& b) {
              if (a.route != b.route) return a.route < b.route;
              return a.kind < b.kind;
            });
  std::string bytes;
  Status s = EncodeRouteSideBlock(sections_, cf_id_, file_number_,
                                  *user_comparator, &bytes);
  if (!s.ok()) {
    return s;
  }
  finished_bytes_ = std::move(bytes);
  finished_ = true;
  finalized_section_count_ = sections_.size();
  if (section_sink_ != nullptr) {
    // Hand the in-memory sections to an armed consumer instead of making it
    // decode the just-encoded property. Not armed: the encoded property
    // stays the sole (on-disk) source, exactly as before.
    section_sink_->Publish(file_number_, std::move(sections_));
    sections_.clear();
  }
  properties->insert({kRouteSideBlockPropertyName, finished_bytes_});
  return Status::OK();
}

UserCollectedProperties RouteSideBlockCollector::GetReadableProperties() const {
  return {{kRouteSideBlockPropertyName,
            "sections=" +
                std::to_string(finished_ ? finalized_section_count_
                                         : sections_.size()) +
                (poisoned_ ? " POISONED" : "")}};
}

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
