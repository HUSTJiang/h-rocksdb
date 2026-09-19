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
  bool complete = true;

  uint64_t CoveringSequence(const Slice& key, const Comparator& ucmp,
                            uint64_t snapshot) const;
};

// Immutable location plane paired with the route-local Cuckoo evidence. It
// contains only bounded physical handle facts, never a key ownership image.
struct RouteLocationPlane {
  std::shared_ptr<const LocatorDirectory> locator;
  std::shared_ptr<const HandleRefTable> refs;
  bool complete = true;
};

// Append log for flush-produced identities. A flush output carries one handle
// per (file, route), so its point evidence can be published without cloning
// the route Cuckoo core: reads probe the overlay first and fall back to the
// Cuckoo on a miss. Compaction (scatter/sink) and the entry threshold
// materialize the overlay back into the core. Entries are always live handles
// (a flush tombstone names its output file exactly like a value record); the
// SST-level full-key check arbitrates every overlay hit.
struct RouteOverlay {
  struct Entry {
    uint16_t fingerprint = 0;
    uint16_t aux = 0;
    Handle handle = kHandleNull;
  };
  // Insertion-ordered unique identities; a repeated identity updates the
  // existing entry in place (newest wins).
  std::vector<Entry> entries;
  // Open-addressed index: slots[i] holds an entry index + 1, 0 = empty.
  // Power-of-two sized; rebuilt on every extension.
  std::vector<uint32_t> slots;
  uint32_t mask = 0;

  size_t size() const { return entries.size(); }
  const Entry* Find(uint16_t fingerprint, uint16_t aux) const;
};

struct RouteProjection {
  RouteTrustState trust = RouteTrustState::kAvailable;
  std::shared_ptr<const RouteHandleIndex> cuckoo;
  std::shared_ptr<const RouteRangeEvidence> range;
  std::shared_ptr<const DirtyBucketBitset> dirty_buckets;
  std::shared_ptr<const RouteLocationPlane> location;
  // Newest flush evidence not yet folded into `cuckoo` (nullptr when empty).
  std::shared_ptr<const RouteOverlay> overlay;
  uint64_t generation = 0;
  uint64_t capacity = 0;
  // Distinct point identities carried by the live source files at build
  // time (identity insertions attempted, before capacity admission). The
  // capacity monitor uses it to size a repair above a tier that cannot hold
  // the route's live evidence instead of republishing the same overflow; 0
  // for projections built before this field existed.
  uint64_t evidence_identities = 0;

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
  // Live point identities carried by this projection: resident Cuckoo entries
  // (markers are damage seals, not identities) plus pending overlay entries.
  uint64_t live_point_entries() const {
    uint64_t live = 0;
    if (cuckoo != nullptr) {
      const uint64_t entries = cuckoo->NumEntries();
      const uint64_t markers = cuckoo->MarkerSlots();
      live = entries >= markers ? entries - markers : 0;
    }
    if (overlay != nullptr) live += overlay->size();
    return live;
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
  FreshRouteProjectionBuilder(uint64_t hash_seed,
                              const Comparator* user_comparator)
      : hash_seed_(hash_seed), user_comparator_(user_comparator) {}
  Status Build(const std::vector<RouteProjectionInput>& inputs,
               std::shared_ptr<const RouteProjection>* output) override;
 private:
  uint64_t hash_seed_;
  const Comparator* user_comparator_ = nullptr;
};

// Incremental online publication from worker-produced side sections. This
// builder never reads an SST and never accepts full-key history. Newly
// ambiguous compact groups are marked dirty for sparse fresh repair.
class DeltaRouteProjectionBuilder final : public RouteProjectionBuilder {
 public:
  // `reuse_base_core` mutates the base route's Cuckoo core in place instead
  // of cloning it. It is only legal when the base projection is private to
  // the current install batch (never published, no other reader), which the
  // caller proves by tracking batch-private routes; it removes the full-table
  // copy a clone would pay on every delta of the same batch.
  DeltaRouteProjectionBuilder(uint64_t hash_seed,
                              const Comparator* user_comparator,
                              std::shared_ptr<const RouteProjection> base,
                              uint64_t generation, bool reuse_base_core = false)
      : hash_seed_(hash_seed),
        user_comparator_(user_comparator),
        base_(std::move(base)),
        generation_(generation),
        reuse_base_core_(reuse_base_core) {}

  Status Build(const std::vector<RouteProjectionInput>& inputs,
               std::shared_ptr<const RouteProjection>* output) override;

 private:
  uint64_t hash_seed_;
  const Comparator* user_comparator_ = nullptr;
  std::shared_ptr<const RouteProjection> base_;
  uint64_t generation_ = 0;
  bool reuse_base_core_ = false;
};

// Overlay materialization threshold: a route keeps at most this many pending
// flush identities before the next publication folds them into the Cuckoo.
// At the observed flush cadence (one delta per route per flush) this
// amortizes one core clone over many flushes while bounding overlay size.
constexpr uint64_t kRouteOverlayMaterializeEntries = 32768;
// Routes below this capacity keep the plain delta builder: the core is small
// enough that an overlay would only add indirection.
constexpr uint64_t kRouteOverlayMinCapacity = 4096;

// Folds `base.overlay` into a Cuckoo core and drops the overlay. `reuse_core`
// has the same contract as DeltaRouteProjectionBuilder's flag. The location
// plane is shared unchanged (overlay handles are already in the locator).
Status MaterializeRouteOverlay(const RouteProjection& base, bool reuse_core,
                               uint64_t generation,
                               std::shared_ptr<const RouteProjection>* output);

// Appends one flush delta's point sections to `base`'s overlay without
// touching the Cuckoo core. Preconditions: `base` has a complete location
// plane and the input carries no kRouteSideDirtyIdentity section (dirty
// identities must be arbitrated against the core; the caller materializes
// first). Range fragments are folded exactly like the delta builder does.
Status AppendRouteOverlay(const RouteProjection& base,
                          const RouteProjectionInput& input,
                          const Comparator* user_comparator,
                          uint64_t generation,
                          std::shared_ptr<const RouteProjection>* output);

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
