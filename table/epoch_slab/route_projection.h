#pragma once

#include <cstdint>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <utility>
#include <vector>
#include <functional>

#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/comparator.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "table/epoch_slab/handle_types.h"
#include "table/epoch_slab/route_side_block.h"
#include "table/epoch_slab/route_handle_index.h"
#include "table/epoch_slab/route_handle_locator.h"
#include "table/epoch_slab/slab_trust.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {

// Immutable route range evidence.  Fragments are already route-clipped and
// merged by the worker; readers only perform a covering lookup.
struct RouteRangeEvidence {
  struct Fragment {
    RouteSideRangeShape shape = RouteSideRangeShape::kInterior;
    std::string start;
    std::string end;
    uint64_t sequence = 0;
  };
  std::vector<Fragment> fragments;
  // Lookup order is a derived, immutable view. It is kept separate from
  // `fragments` so the latter remains the exact SST evidence ordering while
  // latest-read queries can seek by predecessor instead of scanning every
  // route fragment.
  std::vector<Fragment> lookup_fragments;
  bool complete = true;

  uint64_t CoveringSequence(const Slice& key, const Comparator& ucmp,
                            uint64_t snapshot) const;
};

struct RoutePointOperation {
  uint16_t fingerprint = 0;
  uint16_t aux = 0;
  Handle handle = kHandleNull;
  uint64_t file_number = 0;
  bool point_tombstone = false;
};

// Immutable location plane paired with the route-local Cuckoo evidence. It
// contains only bounded physical handle facts, never a key ownership image.
struct RouteLocationPlane {
  std::shared_ptr<const LocatorDirectory> locator;
  std::shared_ptr<const HandleRefTable> refs;
  // Handles whose latest physical state is retired. This is bounded by the
  // 8-bit handle namespace and is not a per-key structure.
  std::vector<Handle> retired;
  bool complete = true;
};

struct RouteProjection {
  RouteTrustState trust = RouteTrustState::kAvailable;
  std::shared_ptr<const RouteHandleIndex> cuckoo;
  std::shared_ptr<const RouteRangeEvidence> range;
  std::shared_ptr<const DirtyBucketBitset> dirty_buckets;
  std::shared_ptr<const RouteLocationPlane> location;
  uint64_t generation = 0;
  uint64_t capacity = 0;

  bool point_fast_path() const {
    return trust != RouteTrustState::kUntrusted && cuckoo != nullptr;
  }
  bool range_complete() const {
    return range != nullptr && range->complete;
  }
  bool location_complete() const {
    return location != nullptr && location->complete &&
           location->locator != nullptr && location->refs != nullptr;
  }
};

struct RouteProjectionInput {
  uint64_t route = 0;
  // Source identity is carried only while building a projection. `order` is
  // the caller supplied Version order (smaller means newer); file numbers
  // are opaque and never used as a recency surrogate.
  uint64_t file_number = 0;
  uint64_t order = 0;
  uint64_t generation = 0;
  uint64_t capacity = 0;
  std::vector<RouteSideSection> side_sections;
};

// Version-ordered live SST side-block source shared by recovery and explicit
// trust-loss repair. It carries no full-key history or owner image.
class LiveSstSideBlocks {
 public:
  using Loader = std::function<Status(
      uint64_t file_number, std::vector<RouteSideSection>* sections)>;

  explicit LiveSstSideBlocks(Loader loader) : loader_(std::move(loader)) {}

  // Result of one route's ordered collection (docs/epoch_simple_unified_design.md
  // "统一套件重建接口" step 1). Collection never fails for evidence reasons:
  // missing or damaged evidence is reported per route so the caller can answer
  // "unusable / must fall back" (step 4) instead of guessing an owner.
  struct CollectionResult {
    std::vector<RouteProjectionInput> inputs;
    // A range-only source (the tombstone lane) supplied no usable section for
    // this route: the range plane is incomplete, so a Cuckoo miss must not be
    // read as an authoritative miss.
    bool range_gap = false;
    // A non-bottom point source supplied no usable section for this route: its
    // point evidence is unusable and the route must keep its old projection or
    // serve the route-local fallback.
    bool point_evidence_lost = false;
  };

  // General form used by the unified rebuild interface. `range_only_files`
  // names sources that contribute range evidence only; they are never required
  // to own a point side block, so a missing or undecodable section there is a
  // range-plane gap rather than point-evidence loss. Bottom SSTs never appear
  // in `files` at all (step 2). Each `files` entry is (file_number, generation)
  // in the caller's Version/FIFO order, newest first.
  Status LoadRoute(
      uint64_t route,
      const std::vector<std::pair<uint64_t, uint64_t>>& files,
      const std::set<uint64_t>& range_only_files,
      CollectionResult* out) const;

  // Narrow form: every listed file is treated as a point source, and unusable
  // point evidence is reported as Corruption.
  Status LoadRoute(
      uint64_t route,
      const std::vector<std::pair<uint64_t, uint64_t>>& files,
      std::vector<RouteProjectionInput>* inputs) const;

 private:
  Loader loader_;
};

// Unified output contract for resident re-layout and live-SST fresh build.
// Implementations must publish only immutable objects and never retain key
// lists or history in this interface.
class RouteProjectionBuilder {
 public:
  virtual ~RouteProjectionBuilder() = default;
  virtual Status Build(const std::vector<RouteProjectionInput>& inputs,
                       std::shared_ptr<const RouteProjection>* output) = 0;
};

class FreshRouteProjectionBuilder final : public RouteProjectionBuilder {
 public:
  FreshRouteProjectionBuilder(uint32_t cf_id, uint64_t hash_seed,
                              const Comparator* user_comparator)
      : cf_id_(cf_id),
        hash_seed_(hash_seed),
        user_comparator_(user_comparator) {}
  Status Build(const std::vector<RouteProjectionInput>& inputs,
               std::shared_ptr<const RouteProjection>* output) override;
 private:
  uint32_t cf_id_;
  uint64_t hash_seed_;
  const Comparator* user_comparator_ = nullptr;
};

// Incremental online publication from worker-produced side sections. This
// builder never reads an SST and never accepts full-key history. Newly
// ambiguous compact groups are marked dirty for sparse fresh repair.
class DeltaRouteProjectionBuilder final : public RouteProjectionBuilder {
 public:
  DeltaRouteProjectionBuilder(uint32_t cf_id, uint64_t hash_seed,
                              const Comparator* user_comparator,
                              std::shared_ptr<const RouteProjection> base,
                              uint64_t generation)
      : cf_id_(cf_id),
        hash_seed_(hash_seed),
        user_comparator_(user_comparator),
        base_(std::move(base)),
        generation_(generation) {}

  Status Build(const std::vector<RouteProjectionInput>& inputs,
               std::shared_ptr<const RouteProjection>* output) override;

 private:
  uint32_t cf_id_;
  uint64_t hash_seed_;
  const Comparator* user_comparator_ = nullptr;
  std::shared_ptr<const RouteProjection> base_;
  uint64_t generation_ = 0;
};

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
