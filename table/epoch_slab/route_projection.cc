#include "table/epoch_slab/route_projection.h"

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <map>
#include <set>
#include <unordered_set>

namespace ROCKSDB_NAMESPACE {
namespace epoch {

Status LiveSstSideBlocks::LoadRoute(
    uint64_t route,
    const std::vector<std::pair<uint64_t, uint64_t>>& files,
    const std::set<uint64_t>& range_only_files,
    CollectionResult* out) const {
  if (out == nullptr || loader_ == nullptr) {
    return Status::InvalidArgument("live side blocks: invalid loader/output");
  }
  out->inputs.clear();
  out->range_gap = false;
  out->point_evidence_lost = false;
  // The caller supplies Version/FIFO order. File numbers are opaque and are
  // never used to infer recency.
  uint64_t order = 0;
  for (const auto& file : files) {
    if (file.first == 0) {
      return Status::InvalidArgument("live side blocks: zero file");
    }
    const bool range_only = range_only_files.count(file.first) != 0;
    std::vector<RouteSideSection> sections;
    Status s = loader_(file.first, &sections);
    if (!s.ok()) {
      // Missing or undecodable evidence. A range-only source (the independent
      // tombstone lane) is never required to own a point side block, so its
      // loss is a range-plane evidence gap: the route keeps its point fast
      // path but must never read a Cuckoo miss as an authoritative miss
      // (docs "统一套件重建接口" step 2 and "Reopen"). Any other source is
      // point-evidence loss and makes this candidate unusable. A genuine read
      // failure (I/O, checksum of the table itself) is neither: it is
      // reported to the caller as-is.
      if (!s.IsNotFound() && !s.IsCorruption()) return s;
      if (range_only) {
        out->range_gap = true;
        continue;
      }
      out->point_evidence_lost = true;
      out->inputs.clear();
      return Status::OK();
    }
    RouteProjectionInput input;
    input.route = route;
    input.file_number = file.first;
    input.order = order++;
    input.generation = file.second;
    for (auto& section : sections) {
      if (section.route != route) continue;
      if (!section.complete) {
        if (range_only) {
          out->range_gap = true;
          continue;
        }
        out->point_evidence_lost = true;
        out->inputs.clear();
        return Status::OK();
      }
      input.side_sections.push_back(std::move(section));
    }
    // A multi-route SST may legitimately have no section for this route.
    // It is not part of this route's live source and must not manufacture an
    // empty projection input or be treated as corruption. A decodable block
    // that simply lacks this route's section is likewise *not* evidence loss:
    // the collector fabricates an empty section for every route it touches, so
    // an absent section means this file carries nothing for this route (no
    // point record and no range fragment), which is a fact, not a gap.
    if (input.side_sections.empty()) continue;
    out->inputs.push_back(std::move(input));
  }
  return Status::OK();
}

Status LiveSstSideBlocks::LoadRoute(
    uint64_t route,
    const std::vector<std::pair<uint64_t, uint64_t>>& files,
    std::vector<RouteProjectionInput>* inputs) const {
  if (inputs == nullptr) {
    return Status::InvalidArgument("live side blocks: invalid loader/output");
  }
  CollectionResult result;
  Status s = LoadRoute(route, files, /*range_only_files=*/{}, &result);
  if (!s.ok()) return s;
  if (result.point_evidence_lost) {
    return Status::Corruption("live side blocks: unusable point evidence");
  }
  *inputs = std::move(result.inputs);
  return Status::OK();
}
uint64_t RouteRangeEvidence::CoveringSequence(const Slice& key,
                                               const Comparator& ucmp,
                                               uint64_t snapshot) const {
  uint64_t newest = 0;
  for (const auto& f : fragments) {
    if (f.sequence > snapshot) continue;
    bool covered = false;
    switch (f.shape) {
      case RouteSideRangeShape::kFullRoute: covered = true; break;
      case RouteSideRangeShape::kPrefix:
        covered = ucmp.Compare(key, Slice(f.end)) < 0; break;
      case RouteSideRangeShape::kSuffix:
        covered = ucmp.Compare(key, Slice(f.start)) >= 0; break;
      case RouteSideRangeShape::kInterior:
        covered = ucmp.Compare(key, Slice(f.start)) >= 0 &&
                  ucmp.Compare(key, Slice(f.end)) < 0;
        break;
    }
    if (covered && f.sequence > newest) newest = f.sequence;
  }
  return newest;
}

Status FreshRouteProjectionBuilder::Build(
    const std::vector<RouteProjectionInput>& inputs,
    std::shared_ptr<const RouteProjection>* output) {
  if (output == nullptr) {
    return Status::InvalidArgument("route projection: null output");
  }
  output->reset();
  auto projection = std::make_shared<RouteProjection>();
  auto range = std::make_shared<RouteRangeEvidence>();
  if (inputs.empty()) {
    // An empty route still owns a valid, trusted lookup image. Keeping an
    // empty Cuckoo lets reads classify misses authoritatively instead of
    // falling back merely because this route has no point records.
    projection->cuckoo = std::make_shared<const RouteHandleIndex>(
        hash_seed_, 1);
    auto location = std::make_shared<RouteLocationPlane>();
    location->locator = std::make_shared<const LocatorDirectory>();
    location->refs = std::make_shared<const HandleRefTable>();
    projection->location = std::move(location);
    projection->range = range;
    projection->capacity = 1;
    *output = std::move(projection);
    return Status::OK();
  }
  if (user_comparator_ == nullptr) {
    return Status::InvalidArgument("route projection: missing comparator");
  }
  const uint64_t route = inputs.front().route;
  uint64_t capacity = std::max<uint64_t>(1, inputs.front().capacity);
  auto index = std::make_shared<RouteHandleIndex>(hash_seed_, capacity);
  std::vector<RouteHandleIndex::CompactChange> changes;
  // Latest point operations selected by the fresh-build arbitration. These
  // feed the bounded location plane after collision resolution; raw physical
  // side records must never be counted directly because older live files can
  // still contain shadowed operations.
  struct SelectedLocation {
    Handle handle = kHandleNull;
    uint64_t file_number = 0;
    uint64_t order = 0;
  };
  std::vector<SelectedLocation> selected_locations;
  bool location_complete = true;
  std::vector<RouteHandleIndex::InsertFailure> failures;
  // One Cuckoo slot represents one compact identity.  The Version/FIFO
  // ordering of `inputs` is newest-first, so the first point record for an
  // identity is the sole resident representative.  Other full keys that
  // happen to share the compact identity are deliberately not materialized
  // in metadata; a candidate miss is resolved by the normal route fallback.
  std::unordered_set<uint32_t> seen_identities;
  seen_identities.reserve(1024);
  auto dirty = std::make_shared<DirtyBucketBitset>(index->bucket_count());
  bool have_dirty = false;
  uint64_t previous_order = 0;
  bool first_input = true;
  for (const auto& input : inputs) {
    if (input.route != route) {
      return Status::InvalidArgument("route projection: mixed routes");
    }
    if (input.file_number == 0)
      return Status::InvalidArgument("route projection: missing source file");
    if (!first_input && input.order <= previous_order) {
      return Status::InvalidArgument(
          "route projection: Version order must be unique and ascending");
    }
    first_input = false;
    previous_order = input.order;
    if (input.capacity != 0 && input.capacity != capacity)
      return Status::InvalidArgument("route projection: inconsistent capacity");
    projection->generation = std::max(projection->generation, input.generation);
    bool saw_section = false;
    uint8_t seen_kind_mask = 0;
    for (const auto& section : input.side_sections) {
      if (section.route != route) return Status::Corruption("route projection: section route mismatch");
      if (!section.complete) return Status::Corruption("route projection: incomplete section");
      if (section.kind < kRouteSidePoint5B ||
          section.kind > kRouteSideDirtyIdentity) {
        return Status::Corruption("route projection: unknown section kind");
      }
      saw_section = true;
      const uint8_t kind_bit = static_cast<uint8_t>(1u << section.kind);
      if ((seen_kind_mask & kind_bit) != 0) {
        return Status::Corruption(
            "route projection: duplicate side section kind");
      }
      seen_kind_mask |= kind_bit;
      if (section.kind == kRouteSidePoint5B) {
        for (const auto& record : section.points) {
          if (record.handle_code <= kHandleCodeMarker)
            return Status::Corruption("route projection: invalid point code");
          const uint32_t identity =
              (static_cast<uint32_t>(record.fingerprint) << 16) | record.aux;
          if (!seen_identities.insert(identity).second) {
            continue;
          }
          changes.push_back(RouteHandleIndex::CompactChange{
              record.fingerprint, record.aux,
              DecodeHandleCode(record.handle_code)});
          selected_locations.emplace_back(
              SelectedLocation{DecodeHandleCode(record.handle_code),
                               input.file_number, input.order});
        }
      } else if (section.kind == kRouteSideRangeFragment) {
        for (const auto& fragment : section.ranges) {
          RouteRangeEvidence::Fragment f;
          f.shape = fragment.shape; f.start = fragment.start; f.end = fragment.end;
          f.sequence = fragment.sequence; range->fragments.push_back(std::move(f));
        }
      } else if (section.kind == kRouteSideDirtyIdentity) {
        for (const auto& identity : section.dirty) {
          uint64_t b1 = 0;
          uint64_t b2 = 0;
          RouteHandleIndex::CandidateBucketsFor(
              index->bucket_count(), identity.fingerprint, identity.aux,
              &b1, &b2);
          if (index->bucket_count() != 0) {
            dirty->MarkPair(b1, b2);
            have_dirty = true;
          }
        }
        projection->trust = RouteTrustState::kPartiallyUntrusted;
      } else {
        return Status::Corruption("route projection: unknown section kind");
      }
    }
    // A route section is allowed to contain only ranges (for example a
    // bottom/tombstone-only output) or only points.  The collector/decoder
    // already validates section shape; requiring both here would reject the
    // protocol's explicit empty-consumer semantics.  An input with no
    // sections is still invalid because it cannot contribute evidence and
    // usually indicates a stale or mismatched file-set enumeration.
    if (!saw_section) {
      return Status::Corruption("route projection: empty source section");
    }
  }

  RouteHandleIndex::ApplyContext ctx;
  ctx.failures = &failures;
  ctx.identities_unique = true;
  // The resident table holds at most `Capacity()` identities. A route whose
  // live evidence exceeds its committed tier (for example a bulked recovery
  // flush of a cold route) cannot admit the overflow: attempting the insert
  // would pay a failed relocation search per key for no gain. Admit up to the
  // tier and classify every remaining identity dirty on its candidate pair so
  // reads fall back locally instead of trusting an absent entry.
  const size_t insertable =
      index->Capacity() >= changes.size()
          ? changes.size()
          : static_cast<size_t>(index->Capacity());
  std::vector<RouteHandleIndex::CompactChange> admitted(
      changes.begin(), changes.begin() + static_cast<long>(insertable));
  Status s = index->ApplyCompact(admitted, &ctx);
  if (!s.ok()) return s;
  if (insertable < changes.size()) {
    for (size_t i = insertable; i < changes.size(); ++i) {
      uint64_t b1 = 0;
      uint64_t b2 = 0;
      RouteHandleIndex::CandidateBucketsFor(
          index->bucket_count(), changes[i].fingerprint, changes[i].aux, &b1,
          &b2);
      dirty->MarkPair(b1, b2);
      have_dirty = true;
    }
  }
  if (!failures.empty()) {
    for (const auto& f : failures) { dirty->MarkPair(f.first_bucket, f.second_bucket); }
    have_dirty = true;
    projection->trust = RouteTrustAfterDirty(dirty->PopCount(), index->bucket_count());
  }
  if (have_dirty) {
    projection->dirty_buckets = std::move(dirty);
    projection->trust = RouteTrustAfterDirty(
        projection->dirty_buckets->PopCount(), index->bucket_count());
  }
  // Full-key collisions intentionally have no resident side table.  The
  // representative candidate is validated against its SST; a loser simply
  // takes the route-local fallback path.

  // Build the bounded location plane only from latest operations selected
  // above. Multiple latest keys may share a handle and contribute multiple
  // refs. During relocation, physical evidence for that handle may occur in
  // more than one live SST; Version order selects its current locator.
  std::map<Handle, std::pair<uint64_t, uint64_t>> current;
  Handle max_handle = kHandleNull;
  std::vector<Handle> increments;
  increments.reserve(selected_locations.size());
  for (const auto& selected : selected_locations) {
    const Handle handle = selected.handle;
    const uint64_t file = selected.file_number;
    if (handle == kHandleNull || handle > kHandleMax || file == 0) {
      return Status::Corruption("route projection: invalid selected location");
    }
    auto inserted = current.emplace(handle, std::make_pair(selected.order, file));
    if (!inserted.second) {
      // Two live files of one route must never carry the same handle: a later
      // sink retires the (shared) handle from the locator and can then clear
      // the resident entry of a key whose newest record lives in the other
      // live file, producing a false authoritative miss. Diagnostic only
      // (env-gated, off in production), retained to catch a regression of the
      // claim lifetime contract.
      if (inserted.first->second.second != file &&
          getenv("EPOCH_VERIFY_HANDLE_EXCLUSIVE") != nullptr) {
        std::fprintf(
            stderr,
            "epoch handle exclusivity violation: route=%llu handle=%u "
            "files=%llu,%llu\n",
            static_cast<unsigned long long>(route),
            static_cast<unsigned>(handle),
            static_cast<unsigned long long>(inserted.first->second.second),
            static_cast<unsigned long long>(file));
      }
      if (selected.order < inserted.first->second.first) {
        inserted.first->second = std::make_pair(selected.order, file);
      }
    }
    max_handle = std::max(max_handle, handle);
    increments.push_back(handle);
  }
  std::vector<LocatorDirectory::ImageEntry> image;
  image.reserve(current.size());
  for (const auto& item : current) {
    image.push_back(LocatorDirectory::ImageEntry{
        item.first, item.second.second, HandleLocatorState::kFile});
  }
  auto location = std::make_shared<RouteLocationPlane>();
  auto locator = std::make_shared<LocatorDirectory>();
  Status ls = LocatorDirectory().InstallImage(
      max_handle, image, projection->generation, locator.get());
  if (!ls.ok()) return ls;
  HandleRefTable refs;
  ls = HandleRefTable().ApplyBatch(max_handle, increments, {}, &refs);
  if (!ls.ok()) return ls;
  location->locator = std::move(locator);
  location->refs = std::make_shared<const HandleRefTable>(std::move(refs));
  location->complete = location_complete;
  projection->location = std::move(location);
  // Reuse the exact comparator-aware normalization used by the collector
  // and decoder. This is the sole route-range normalization rule.
  std::vector<RouteSideRangeRecord> route_ranges;
  route_ranges.reserve(range->fragments.size());
  for (const auto& f : range->fragments) {
    RouteSideRangeRecord r;
    r.route = route;
    r.shape = f.shape;
    r.start = f.start;
    r.end = f.end;
    r.sequence = f.sequence;
    route_ranges.push_back(std::move(r));
  }
  Status normalized = NormalizeRouteSideRanges(route, *user_comparator_,
                                               &route_ranges);
  if (!normalized.ok()) return normalized;
  range->fragments.clear();
  range->fragments.reserve(route_ranges.size());
  for (const auto& r : route_ranges) {
    RouteRangeEvidence::Fragment f;
    f.shape = r.shape;
    f.start = r.start;
    f.end = r.end;
    f.sequence = r.sequence;
    range->fragments.push_back(std::move(f));
  }
  projection->cuckoo = std::move(index);
  projection->range = std::move(range);
  projection->capacity = capacity;
  *output = std::move(projection);
  return Status::OK();
}

Status DeltaRouteProjectionBuilder::Build(
    const std::vector<RouteProjectionInput>& inputs,
    std::shared_ptr<const RouteProjection>* output) {
  if (output == nullptr || base_ == nullptr ||
      base_->location == nullptr || base_->location->locator == nullptr ||
      base_->location->refs == nullptr || user_comparator_ == nullptr) {
    return Status::InvalidArgument("delta projection: missing base");
  }
  auto next = std::make_shared<RouteProjection>(*base_);
  const uint64_t locator_generation = base_->location->locator->generation();
  const uint64_t effective_generation =
      std::max(generation_, locator_generation + 1);
  auto index = base_->cuckoo != nullptr ? base_->cuckoo->Clone() : nullptr;
  std::vector<RouteHandleIndex::CompactChange> changes;
  std::vector<HandleRemap> remaps;
  std::vector<Handle> increments;
  std::unordered_set<uint32_t> seen_identities;
  auto dirty = index == nullptr
                   ? std::shared_ptr<DirtyBucketBitset>()
                   : (next->dirty_buckets != nullptr
                          ? std::make_shared<DirtyBucketBitset>(
                                *next->dirty_buckets)
                          : std::make_shared<DirtyBucketBitset>(
                                index->bucket_count()));
  const uint64_t route = inputs.empty() ? 0 : inputs.front().route;
  for (const auto& input : inputs) {
    if (input.route != route) {
      return Status::InvalidArgument("delta projection: mixed routes");
    }
    for (const auto& section : input.side_sections) {
      if (section.route != input.route || !section.complete) {
        return Status::Corruption("delta projection: invalid section");
      }
      if (section.kind == kRouteSidePoint5B) {
        for (const auto& point : section.points) {
          if (point.handle_code <= kHandleCodeMarker) {
            return Status::Corruption("delta projection: invalid handle");
          }
          const Handle handle = DecodeHandleCode(point.handle_code);
          RouteHandleIndex::CompactChange change{point.fingerprint, point.aux,
                                                 handle};
          const uint32_t identity =
              (static_cast<uint32_t>(point.fingerprint) << 16) | point.aux;
          if (!seen_identities.insert(identity).second) {
            // A repeated identity is expected when an update supersedes an
            // older live SST. The first (newest) record remains the sole
            // representative; do not mark the pair dirty or retain a
            // collision side structure.
            continue;
          }
          changes.push_back(change);
          remaps.push_back(HandleRemap{handle, input.file_number});
          increments.push_back(handle);
        }
      } else if (section.kind == kRouteSideDirtyIdentity) {
        for (const auto& point : section.dirty) {
          if (index == nullptr) continue;
          uint64_t b1 = 0, b2 = 0;
          RouteHandleIndex::CandidateBucketsFor(
              index->bucket_count(), point.fingerprint, point.aux, &b1, &b2);
          dirty->MarkPair(b1, b2);
        }
      }
    }
  }
  std::vector<RouteHandleIndex::InsertFailure> failures;
  Status s;
  if (index != nullptr) {
    RouteHandleIndex::ApplyContext context;
    context.failures = &failures;
    context.identities_unique = true;
    // Same admission bound as the fresh builder: a full route table cannot
    // hold the new identities, so admit only the free tier entries and mark
    // the overflow's candidate pairs dirty rather than paying a failed
    // relocation search per key.
    const uint64_t resident = index->NumEntries();
    const uint64_t capacity = index->Capacity();
    size_t insertable = changes.size();
    if (resident >= capacity) {
      insertable = 0;
    } else if (changes.size() > capacity - resident) {
      insertable = static_cast<size_t>(capacity - resident);
    }
    std::vector<RouteHandleIndex::CompactChange> admitted(
        changes.begin(), changes.begin() + static_cast<long>(insertable));
    s = index->ApplyCompact(admitted, &context);
    if (!s.ok()) return s;
    for (size_t i = insertable; i < changes.size(); ++i) {
      uint64_t b1 = 0;
      uint64_t b2 = 0;
      RouteHandleIndex::CandidateBucketsFor(
          index->bucket_count(), changes[i].fingerprint, changes[i].aux, &b1,
          &b2);
      dirty->MarkPair(b1, b2);
    }
    for (const auto& failure : failures) {
      dirty->MarkPair(failure.first_bucket, failure.second_bucket);
    }
  }
  const uint32_t max_handle = std::max<uint32_t>(
      base_->location->locator->size(),
      increments.empty() ? 0 : *std::max_element(increments.begin(), increments.end()));
  std::sort(remaps.begin(), remaps.end(),
            [](const HandleRemap& a, const HandleRemap& b) {
              return a.handle < b.handle;
            });
  remaps.erase(std::unique(remaps.begin(), remaps.end(),
                           [](const HandleRemap& a, const HandleRemap& b) {
                             return a.handle == b.handle &&
                                    a.file_number == b.file_number;
                           }),
               remaps.end());
  auto locator = std::make_shared<LocatorDirectory>();
  s = base_->location->locator->ExtendAndRemap(
      max_handle, remaps, effective_generation, locator.get());
  if (!s.ok()) return s;
  HandleRefTable refs;
  s = base_->location->refs->ApplyBatch(max_handle, increments, {}, &refs);
  if (!s.ok()) return s;
  auto location = std::make_shared<RouteLocationPlane>(*base_->location);
  location->locator = std::move(locator);
  location->refs = std::make_shared<const HandleRefTable>(std::move(refs));
  next->location = std::move(location);
  next->cuckoo = std::move(index);
  // Flush publication carries only the records produced by this flush. The
  // cloned Cuckoo already retains the prior physical evidence; capacity
  // changes that need a complete compact image must use a fresh live-SST
  // rebuild rather than making the flush copy and sort historical entries.
  next->generation = effective_generation;
  if (next->cuckoo == nullptr) {
    next->trust = RouteTrustState::kUntrusted;
    next->dirty_buckets.reset();
    next->capacity = 0;
  } else if (!failures.empty() || dirty->PopCount() != 0) {
    next->dirty_buckets = std::move(dirty);
    next->trust = RouteTrustAfterDirty(next->dirty_buckets->PopCount(),
                                       next->cuckoo->bucket_count());
  }
  auto range_evidence = next->range != nullptr
                            ? std::make_shared<RouteRangeEvidence>(*next->range)
                            : std::make_shared<RouteRangeEvidence>();
  std::vector<RouteSideRangeRecord> ranges;
  for (const auto& input : inputs) {
    for (const auto& section : input.side_sections) {
      if (section.kind != kRouteSideRangeFragment) continue;
      for (const auto& range : section.ranges) ranges.push_back(range);
    }
  }
  Status normalized = NormalizeRouteSideRanges(
      inputs.empty() ? 0 : inputs.front().route, *user_comparator_, &ranges);
  if (!normalized.ok()) return normalized;
  for (const auto& range : ranges) {
    range_evidence->fragments.push_back(RouteRangeEvidence::Fragment{
        range.shape, range.start, range.end, range.sequence});
  }
  next->range = std::move(range_evidence);
  return (*output = std::move(next)), Status::OK();
}

// Projection builders are introduced in later S1 tasks.  This translation
// unit intentionally contains no runtime policy; the public immutable data
// model lives in route_projection.h.
}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
