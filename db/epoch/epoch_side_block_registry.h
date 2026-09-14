// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).
//
// Epoch side-block claim registry (docs/file_level_delta_metadata_design.md
// G3-2): the route-side collector resolver and claim coordinator owned by the
// epoch engine.
//
// Two sealing modes (selected per file by the builder hook):
//   * flush/recovery outputs claim one handle per served route. Claims are
//     computed against the published route state at SST-build time (outside
//     the install gate) by mirroring the writer's recycled-lowest-first +
//     cursor choice, so the flush install can adopt them verbatim into
//     ApplyFlush (whose payload then records exactly the sealed handles).
//   * compaction outputs claim one output-exclusive handle per served route
//     instead of copying a resident input handle: a handle shared by two
//     live files would let a later fresh rebuild resolve it to the wrong
//     file. Residency is still probed per section (bounded to that route's
//     Cuckoo and that section's keys) and unresolvable sections keep the
//     dirty/omitted treatment. The install publishes the claimed handle as
//     the output's locator entry and consumes the claim; a claim failure
//     falls back to the probed witness so evidence is never dropped.
//
// Claim/install coordination without stalling builds:
//   * claims are registered under a dedicated mutex (never the DB mutex;
//     builder threads must never block on the writer gate);
//   * the install gate adopts claims verbatim (borrow-then-consume: prebuilt
//     applies peek, exactly one successful install consumes);
//   * the gate steers allocations around outstanding claims
//     (the `reserved` set), so a claim can never collide with a racing
//     install in either direction;
//   * abandoned builds release their files' claims (the cursor stays
//     monotonic: a leaked claim only costs namespace, never correctness).
//
// Fail-safety: every internal inconsistency (unknown file, frozen route,
// namespace exhaustion, unresolvable compaction key) resolves to omission
// (+ dirty buckets + counters), and an unusable file to whole-block poison.
// Readers treat poison/missing blocks as absent metadata. Never a wrong
// read, never a forked online/recovery image.

#pragma once

#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/comparator.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "table/epoch_slab/route_side_collector.h"
#include "table/epoch_slab/handle_types.h"
#include "table/epoch_slab/slab_types.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {

class EpochSnapshot;
class PartitionMap;

// Engine-provided dependencies (all thread-safe; snapshot_fn is a lock-free
// atomic load of the published snapshot).
struct SideBlockRegistryDeps {
  const PartitionMap* partition_map = nullptr;
  const Comparator* user_comparator = nullptr;
  uint64_t slab_hash_seed = 0;
  std::function<std::shared_ptr<const EpochSnapshot>()> snapshot_fn;
};

class EpochSideBlockRegistry : public RouteSideCollectorResolver {
 public:
  explicit EpochSideBlockRegistry(SideBlockRegistryDeps deps);

  const Comparator* user_comparator() const override {
    return deps_.user_comparator;
  }

  Status ResolvePoint(uint32_t cf_id, const Slice& user_key,
                      uint64_t* route,
                      RouteSidePointRecord* record) override;
  Status SplitRange(uint32_t cf_id, const Slice& begin, const Slice& end,
                    uint64_t sequence,
                    std::vector<RouteSideRangeRecord>* fragments) override;
  Status FinalizeSections(uint64_t file_number, bool is_flush_output,
                          std::vector<RouteSideSection>* sections) override;

  // ---- install-gate coordination (writer gate held) ----

  // Copies this route's claims for `files` (file -> handle) plus the route's
  // full outstanding-claim set (allocation exclusion) in one atomic
  // snapshot. Borrow semantics: successful installs must ConsumeClaims;
  // fallbacks and aborts leave the registry untouched.
  void PeekAdoption(uint64_t route, const std::vector<uint64_t>& files,
                    std::map<uint64_t, Handle>* preclaimed,
                    std::set<Handle>* reserved);
  // Erases this route's claims for `files` after a successful install and
  // unmarks their handles as outstanding.
  void ConsumeClaims(uint64_t route, const std::vector<uint64_t>& files);
  // True when `route` has at least one sealed-but-uninstalled claim.
  // Namespace reassignments (rebase) must not run while this holds: sealed
  // side-block bytes name the claimed handles, so a rebase would fork the
  // online image from recovery replay (which validates recorded handles
  // against the rebased cursor). The engine defers the rebase instead; the
  // flush aborts through the existing retry machinery and succeeds once
  // in-flight builds install.
  bool HasOutstandingClaims(uint64_t route);
  // Erases every claim of `file` (abandoned build output). Cursor floors
  // stay monotonic.
  void ReleaseFile(uint64_t file_number);
  // Raises the claim floor from a replayed/recorded adoption (recovery
  // replay has no live claims; the floor keeps post-recovery fresh claims
  // above every adopted handle).
  void NoteAdopted(uint64_t route, Handle handle);

  struct Counters {
    uint64_t sealed_files = 0;
    uint64_t claimed_handles = 0;
    uint64_t probe_hits = 0;
    uint64_t omitted_entries = 0;
    uint64_t poisoned_files = 0;
    uint64_t consumed_claims = 0;
    uint64_t released_files = 0;
  };
  Counters counters() const;

 private:
  // Claims the lowest free handle for a file/route pair above the route's
  // recovery floor.
  Handle ClaimHandleLocked(uint64_t file_number, uint16_t route);
  SideBlockRegistryDeps deps_;
  mutable std::mutex mu_;
  // Outstanding claims: file -> (route -> handle).
  std::map<uint64_t, std::map<uint16_t, Handle>> claims_;
  // Per-route outstanding claimed handles (install-time exclusion set).
  std::map<uint64_t, std::set<Handle>> outstanding_;
  // Per-route recovery floor (max handle adopted from live SST side blocks + 1).
  std::map<uint64_t, uint64_t> floor_;
  Counters counters_;
};

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
