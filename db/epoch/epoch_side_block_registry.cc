// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).

#include "db/epoch/epoch_side_block_registry.h"

#include <algorithm>

#include "db/epoch/epoch_partition_index.h"
#include "db/epoch/epoch_types.h"
#include "db/epoch/partition_map.h"
#include "table/epoch_slab/route_handle_index.h"
#include "table/epoch_slab/route_handle_locator.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {

EpochSideBlockRegistry::EpochSideBlockRegistry(SideBlockRegistryDeps deps)
    : deps_(std::move(deps)) {}

Status EpochSideBlockRegistry::ResolvePoint(
    uint32_t cf_id, const Slice& user_key, uint64_t* route,
    RouteSidePointRecord* record) {
  if (route == nullptr || record == nullptr) {
    return Status::InvalidArgument("route side: null point output");
  }
  if (deps_.partition_map == nullptr) {
    return Status::Corruption("route side: point identity unavailable");
  }
  *route = deps_.partition_map->AssignStableRoute(user_key);
  if (*route >= deps_.partition_map->BottomRangeCount()) {
    return Status::Corruption("route side: point route unavailable");
  }
  // Flush/compaction collectors call this once per distinct user key. Keep
  // the CF-id prefix in a thread-local scratch buffer so the hot path does
  // not allocate a temporary std::string for every record.
  thread_local SlabLookupKeyScratch scratch;
  const Slice& slab = scratch.Make(cf_id, user_key);
  const SlabKeyHash hash = SlabHash(slab, deps_.slab_hash_seed);
  record->fingerprint = HandleFingerprint(hash.high64);
  record->aux = HandleAuxBits(hash.high64);
  record->hash = hash;
  // Handle assignment is intentionally deferred to FinalizeSections, where
  // the output file and flush/compaction mode are known.
  record->handle_code = kHandleCodeEmpty;
  return Status::OK();
}

Status EpochSideBlockRegistry::FinalizeSections(
    uint64_t file_number, bool is_flush_output,
    std::vector<RouteSideSection>* sections) {
  if (sections == nullptr || file_number == 0)
    return Status::InvalidArgument("route side: invalid finalize context");
  const std::shared_ptr<const EpochSnapshot> snapshot =
      deps_.snapshot_fn != nullptr ? deps_.snapshot_fn() : nullptr;
  std::lock_guard<std::mutex> l(mu_);
  std::map<uint64_t, std::vector<RouteSidePointRecord>> dirty_by_route;
  for (auto& section : *sections) {
    if (section.kind != kRouteSidePoint5B) continue;
    if (is_flush_output) {
      const Handle h = ClaimHandleLocked(
          file_number, static_cast<uint16_t>(section.route));
      if (h == kHandleNull) {
        // Handle retirement on file death (docs section 9) keeps active
        // handles equal to live point SSTs, but a single route under
        // concentrated write pressure (GaussDB single-table: every table
        // hashes or orders onto one route) can still exceed the 8-bit
        // namespace before compaction retires files. That is a capacity
        // condition, not corruption: degrade the whole section to dirty
        // identities exactly like the compaction branch, so reads take the
        // route-local fallback and the capacity monitor's rebuild can
        // reclaim the records once the namespace frees up. Failing the SST
        // here would poison the DB ("table properties collector failed").
        assert(false && "flush handle namespace exhausted");
        if (!section.points.empty()) {
          auto& dirty = dirty_by_route[section.route];
          dirty.insert(dirty.end(), section.points.begin(),
                       section.points.end());
          section.points.clear();
        }
        continue;
      }
      for (auto& r : section.points) r.handle_code = EncodeHandleCode(h);
    } else {
      auto& dirty = dirty_by_route[section.route];
      std::vector<RouteSidePointRecord> resolved;
      resolved.reserve(section.points.size());
      // A compaction output is one physical SST for this route, so its point
      // records all name one output-exclusive locator handle.  The handle is
      // claimed from the live-checked registry (lowest free handle that no
      // published locator entry still names); it is never copied from
      // another live file's resident handle.  A shared handle would let a
      // later fresh rebuild resolve it to a different live file, turning
      // this output's entries into full-key-miss phantoms.
      // Residency is still probed bounded to this route's Cuckoo and this
      // section's keys (usually the first key hits): an output with no
      // resident identity keeps the dirty/omitted treatment.
      // NOTE (D-004 simple model): ProbeHandle never returns kExactHit;
      // every physical hit is kCandidate and the SST-level full-key check
      // arbitrates. A candidate is therefore a valid residency witness.
      Handle probe_witness = kHandleNull;
      if (snapshot != nullptr) {
        const RouteState* state = snapshot->route_state(section.route);
        if (state != nullptr && state->projection != nullptr &&
            state->projection->cuckoo != nullptr) {
          const RouteOverlay* overlay = state->projection->overlay.get();
          for (const auto& candidate : section.points) {
            // Pending flush identities shadow the Cuckoo core and are valid
            // residency witnesses exactly like a core hit.
            if (overlay != nullptr) {
              const RouteOverlay::Entry* hit = overlay->Find(
                  candidate.fingerprint, candidate.aux);
              if (hit != nullptr && hit->handle != kHandleNull) {
                probe_witness = hit->handle;
                break;
              }
            }
            const HandleProbe probe = state->projection->cuckoo->ProbeHandle(
                candidate.hash);
            if ((probe.kind == HandleProbe::Kind::kExactHit ||
                 probe.kind == HandleProbe::Kind::kCandidate) &&
                probe.handle != kHandleNull) {
              probe_witness = probe.handle;
              break;
            }
          }
        }
      }
      Handle section_handle = kHandleNull;
      if (probe_witness != kHandleNull) {
        section_handle = ClaimHandleLocked(
            file_number, static_cast<uint16_t>(section.route));
        // Namespace exhaustion: emit the sealed evidence as dirty/omitted
        // records instead of borrowing the probed witness handle. Reusing a
        // live file's handle would make two live SSTs share it, and a later
        // sink retiring the handle would clear resident entries of keys whose
        // newest records live in the other file (authoritative false miss).
        // The registry reserves an exclusive image again after the next
        // rebase/GC; dirty records stay correct through the fallback path.
      }
      for (auto& record : section.points) {
        if (section_handle != kHandleNull) {
          record.handle_code = EncodeHandleCode(section_handle);
          resolved.push_back(record);
        } else {
          dirty.push_back(record);
        }
      }
      section.points.swap(resolved);
    }
  }
  for (auto& item : dirty_by_route) {
    if (item.second.empty()) continue;
    RouteSideSection dirty;
    dirty.route = item.first;
    dirty.kind = kRouteSideDirtyIdentity;
    dirty.complete = true;
    dirty.dirty = std::move(item.second);
    std::sort(dirty.dirty.begin(), dirty.dirty.end(),
              [](const RouteSidePointRecord& a, const RouteSidePointRecord& b) {
                if (a.fingerprint != b.fingerprint)
                  return a.fingerprint < b.fingerprint;
                return a.aux < b.aux;
              });
    dirty.dirty.erase(std::unique(dirty.dirty.begin(), dirty.dirty.end(),
                                  [](const RouteSidePointRecord& a,
                                     const RouteSidePointRecord& b) {
                                    return a.fingerprint == b.fingerprint &&
                                           a.aux == b.aux;
                                  }),
                      dirty.dirty.end());
    sections->push_back(std::move(dirty));
  }
  return Status::OK();
}

Status EpochSideBlockRegistry::SplitRange(
    uint32_t /*cf_id*/, const Slice& begin, const Slice& end,
    uint64_t sequence, std::vector<RouteSideRangeRecord>* fragments) {
  if (fragments == nullptr || deps_.user_comparator == nullptr) {
    return Status::InvalidArgument("route side: invalid range tombstone");
  }
  // An empty endpoint denotes an open side and is ordered in the route-key
  // domain (bytewise) instead of by the CF comparator: the managed CF's
  // comparator is GaussDB's packed index comparator, which is undefined for
  // keys shorter than its metadata prefix (it asserts / reads past the end).
  // The empty slice is the smallest possible bound, so the decision below
  // stays exact for the open-side convention while no short key ever reaches
  // the comparator. Tombstones with empty endpoints can still show up in SSTs
  // ingested from other engines, so this stays reachable even though the write
  // path rejects empty bounds.
  if (begin.empty() && end.empty()) {
    return Status::InvalidArgument("route side: invalid range tombstone");
  }
  if (!begin.empty() && !end.empty() &&
      deps_.user_comparator->Compare(begin, end) >= 0) {
    return Status::InvalidArgument("route side: invalid range tombstone");
  }
  fragments->clear();
  if (deps_.partition_map == nullptr) {
    return Status::Corruption("route side: partition map unavailable");
  }
  const PartitionMap& map = *deps_.partition_map;
  // Route boundaries are synthetic prefix-domain strings, not stored CF keys.
  // Compare them bytewise against the route keys of the tombstone endpoints
  // (the same domain AssignBottom routes in); handing them to the user
  // comparator is invalid for structured comparators (for example GaussDB's
  // packed-key comparator asserts on short keys).
  const std::string begin_route = map.RouteKeyFor(begin).ToString();
  const std::string end_route = map.RouteKeyFor(end).ToString();
  auto le = [](const Slice& a, const std::string& b) {
    return a.compare(Slice(b)) <= 0;
  };
  auto ge = [](const Slice& a, const std::string& b) {
    return a.compare(Slice(b)) >= 0;
  };
  // GaussDB no-cross-table contract: same route keys (or the packed
  // whole-relation shape [P, P+1) handled by SingleRouteRange) mean only one
  // route can contribute fragments. Ordered routers keep the
  // boundary clipping; route-assignment-overriding (table-hash) routers have
  // no key-range boundaries, so the endpoints themselves are the whole
  // coverage. The generic loop below remains the fallback for non-GaussDB
  // routers and for genuine contract violations (for example whole-database
  // ranges). docs/epoch_gaussdb_single_table_read_design.md section 5 (O2).
  uint64_t single_route = 0;
  if (map.SingleRouteRange(begin, end, &single_route)) {
    RouteSideRangeRecord f;
    f.route = single_route;
    f.sequence = sequence;
    if (map.mode() == PathAssignmentMode::kOrderedPrefix) {
      const KeyRange& kr = map.BottomRange(single_route);
      const bool at_left =
          kr.has_smallest && le(Slice(begin_route), kr.smallest);
      const bool at_right =
          kr.has_largest && ge(Slice(end_route), kr.largest_exclusive);
      if (at_left && at_right) {
        f.shape = RouteSideRangeShape::kFullRoute;
      } else if (at_left) {
        f.shape = RouteSideRangeShape::kPrefix;
        f.end = end.ToString();
      } else if (at_right) {
        f.shape = RouteSideRangeShape::kSuffix;
        f.start = begin.ToString();
      } else {
        f.shape = RouteSideRangeShape::kInterior;
        f.start = begin.ToString();
        f.end = end.ToString();
      }
    } else if (begin.empty() && end.empty()) {
      f.shape = RouteSideRangeShape::kFullRoute;
    } else if (begin.empty()) {
      f.shape = RouteSideRangeShape::kPrefix;
      f.end = end.ToString();
    } else if (end.empty()) {
      f.shape = RouteSideRangeShape::kSuffix;
      f.start = begin.ToString();
    } else {
      f.shape = RouteSideRangeShape::kInterior;
      f.start = begin.ToString();
      f.end = end.ToString();
    }
    fragments->push_back(std::move(f));
    return Status::OK();
  }
  if (map.route_assignment_overridden()) {
    // Table-hash routes have no key-range boundaries, so the generic
    // boundary loop below cannot decide route membership. A contract
    // violation (cross-table range) falls back to an unclipped fragment on
    // every route: DeleteRange removes every key in [begin,end) regardless
    // of table, so this is the correct conservative answer.
    for (uint64_t route = 0; route < map.BottomRangeCount(); ++route) {
      RouteSideRangeRecord f;
      f.route = route;
      f.sequence = sequence;
      if (begin.empty() && end.empty()) {
        f.shape = RouteSideRangeShape::kFullRoute;
      } else if (begin.empty()) {
        f.shape = RouteSideRangeShape::kPrefix;
        f.end = end.ToString();
      } else if (end.empty()) {
        f.shape = RouteSideRangeShape::kSuffix;
        f.start = begin.ToString();
      } else {
        f.shape = RouteSideRangeShape::kInterior;
        f.start = begin.ToString();
        f.end = end.ToString();
      }
      fragments->push_back(std::move(f));
    }
    return Status::OK();
  }
  for (uint64_t route = 0; route < map.BottomRangeCount(); ++route) {
    const KeyRange& kr = map.BottomRange(route);
    // The route is entirely at/after the tombstone end only when it has a
    // lower bound to compare against; the route is entirely before the
    // tombstone begin only when it has an upper bound. Guarding these with
    // the opposite flag reads the empty placeholder of an open-ended range
    // (last route has no largest, first route has no smallest) and wrongly
    // drops the route: an open-ended last route must never be skipped.
    const bool before = kr.has_smallest && le(Slice(end_route), kr.smallest);
    const bool after =
        kr.has_largest && ge(Slice(begin_route), kr.largest_exclusive);
    if (before || after) continue;
    const bool at_left = kr.has_smallest && le(Slice(begin_route), kr.smallest);
    const bool at_right =
        kr.has_largest && ge(Slice(end_route), kr.largest_exclusive);
    // Only real tombstone endpoints are persisted: when a side is clipped by
    // the route boundary the shape records that fact, and the synthetic
    // boundary itself never enters a stored fragment.
    RouteSideRangeRecord f;
    f.route = route;
    f.sequence = sequence;
    if (at_left && at_right) {
      f.shape = RouteSideRangeShape::kFullRoute;
    } else if (at_left) {
      f.shape = RouteSideRangeShape::kPrefix;
      f.end = end.ToString();
    } else if (at_right) {
      f.shape = RouteSideRangeShape::kSuffix;
      f.start = begin.ToString();
    } else {
      f.shape = RouteSideRangeShape::kInterior;
      f.start = begin.ToString();
      f.end = end.ToString();
    }
    fragments->push_back(std::move(f));
  }
  return Status::OK();
}

Handle EpochSideBlockRegistry::ClaimHandleLocked(uint64_t file_number,
                                                 uint16_t route) {
  const auto fit = claims_.find(file_number);
  if (fit != claims_.end()) {
    const auto rit = fit->second.find(route);
    if (rit != fit->second.end()) return rit->second;  // idempotent reseal
  }
  std::set<Handle>& taken = outstanding_[route];
  // A reclaimed handle may only be reused when no live projection still
  // references it. The outstanding set covers sealed-but-uninstalled claims;
  // handles already adopted by the published projection are still live and
  // are excluded by consulting that projection's locator (lock-free atomic
  // snapshot load). Retired locator entries are not live and therefore
  // recyclable, which keeps the 8-bit namespace from monotonically
  // exhausting over long runs.
  const LocatorDirectory* live_locator = nullptr;
  if (deps_.snapshot_fn != nullptr) {
    std::shared_ptr<const EpochSnapshot> snap = deps_.snapshot_fn();
    if (snap != nullptr) {
      const RouteState* state = snap->route_state(route);
      if (state != nullptr && state->projection != nullptr &&
          state->projection->location != nullptr) {
        live_locator = state->projection->location->locator.get();
      }
    }
  }
  auto handle_is_live = [live_locator](Handle h) {
    return live_locator != nullptr && h <= live_locator->size() &&
           live_locator->Get(h).state == HandleLocatorState::kFile;
  };
  // Recycled lowest-first, mirroring the writer (ApplyFlush): the claim must
  // name the handle the install would allocate for this source.
  // Fresh above the high-water mark: the published cursor floored at the
  // replay floor (post-recovery adopted handles) and at the claim cursor
  // (outstanding fresh claims), skipping taken values.
  uint64_t cursor = 1;
  const auto fl = floor_.find(route);
  if (fl != floor_.end()) cursor = std::max(cursor, fl->second);
  while (cursor <= kHandleMax) {
    const Handle h = static_cast<Handle>(cursor);
    if (taken.find(h) == taken.end() && !handle_is_live(h)) {
      claims_[file_number][route] = h;
      taken.insert(h);
      return h;
    }
    ++cursor;
  }
  // Namespace exhaustion: no handle can be issued. The caller publishes the
  // route's evidence in the dirty/omitted form (or refuses a flush output and
  // lets the caller degrade it) while a later rebase restores the namespace.
  return kHandleNull;
}

void EpochSideBlockRegistry::ConsumeClaims(
    uint64_t route, const std::vector<uint64_t>& files) {
  std::lock_guard<std::mutex> l(mu_);
  const uint16_t r = static_cast<uint16_t>(route);
  auto oit = outstanding_.find(route);
  for (uint64_t file_number : files) {
    const auto fit = claims_.find(file_number);
    if (fit == claims_.end()) continue;
    const auto rit = fit->second.find(r);
    if (rit == fit->second.end()) continue;
    if (oit != outstanding_.end()) oit->second.erase(rit->second);
    fit->second.erase(rit);
    if (fit->second.empty()) claims_.erase(fit);
  }
  if (oit != outstanding_.end() && oit->second.empty()) {
    outstanding_.erase(oit);
  }
}

void EpochSideBlockRegistry::ReleaseFile(uint64_t file_number) {
  std::lock_guard<std::mutex> l(mu_);
  const auto fit = claims_.find(file_number);
  if (fit == claims_.end()) return;
  for (const auto& rc : fit->second) {
    const auto oit = outstanding_.find(rc.first);
    if (oit != outstanding_.end()) {
      oit->second.erase(rc.second);
      if (oit->second.empty()) outstanding_.erase(oit);
    }
  }
  claims_.erase(fit);
}

void EpochSideBlockRegistry::NoteAdopted(uint64_t route, Handle handle) {
  if (handle == kHandleNull || handle > kHandleMax) return;
  std::lock_guard<std::mutex> l(mu_);
  uint64_t& floor = floor_[route];
  floor = std::max(floor, static_cast<uint64_t>(handle) + 1);
}

Handle EpochSideBlockRegistry::ClaimHandleForRebuild(uint64_t file_number,
                                                     uint64_t route) {
  if (file_number == 0 || route > 0xffff) return kHandleNull;
  std::lock_guard<std::mutex> l(mu_);
  return ClaimHandleLocked(file_number, static_cast<uint16_t>(route));
}

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
