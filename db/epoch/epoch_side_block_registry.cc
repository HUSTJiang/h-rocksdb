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
        // Flush is the sole lifecycle-enter boundary. A missing claim is a
        // capacity/frozen-route failure, not dirty evidence: publishing an
        // SST without its point handles would make recovery unable to adopt
        // the enter operation. Abort the build so the caller can retry after
        // capacity/rebase progress, while leaving the old projection intact.
        return Status::Aborted("route side: flush handle claim failed");
      } else {
        for (auto& r : section.points) r.handle_code = EncodeHandleCode(h);
      }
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
          for (const auto& candidate : section.points) {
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
        if (section_handle == kHandleNull) {
          // Namespace exhaustion: keep the sealed evidence publishable with
          // the probed witness instead of dropping the point section. The
          // registry reserves the exclusive image again after the next
          // rebase/GC; this degraded path never changes read correctness.
          section_handle = probe_witness;
        }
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
  if (fragments == nullptr || deps_.user_comparator == nullptr ||
      deps_.user_comparator->Compare(begin, end) >= 0) {
    return Status::InvalidArgument("route side: invalid range tombstone");
  }
  fragments->clear();
  if (deps_.partition_map == nullptr) {
    return Status::Corruption("route side: partition map unavailable");
  }
  const PartitionMap& map = *deps_.partition_map;
  for (uint64_t route = 0; route < map.BottomRangeCount(); ++route) {
    const KeyRange& kr = map.BottomRange(route);
    const Comparator* cmp = deps_.user_comparator;
    // The route is entirely at/after the tombstone end only when it has a
    // lower bound to compare against; the route is entirely before the
    // tombstone begin only when it has an upper bound. Guarding these with
    // the opposite flag reads the empty placeholder of an open-ended range
    // (last route has no largest, first route has no smallest) and wrongly
    // drops the route: an open-ended last route must never be skipped.
    const bool before =
        kr.has_smallest && cmp->Compare(end, Slice(kr.smallest)) <= 0;
    const bool after =
        kr.has_largest && cmp->Compare(begin, Slice(kr.largest_exclusive)) >= 0;
    if (before || after) continue;
    std::string start = begin.ToString();
    std::string finish = end.ToString();
    if (kr.has_smallest && cmp->Compare(Slice(start), Slice(kr.smallest)) < 0)
      start = kr.smallest;
    if (kr.has_largest &&
        cmp->Compare(Slice(finish), Slice(kr.largest_exclusive)) > 0)
      finish = kr.largest_exclusive;
    if (cmp->Compare(Slice(start), Slice(finish)) >= 0) continue;
    RouteSideRangeRecord f;
    f.route = route;
    f.sequence = sequence;
    const bool at_left = kr.has_smallest &&
                         cmp->Compare(Slice(start), Slice(kr.smallest)) == 0;
    const bool at_right =
        kr.has_largest &&
        cmp->Compare(Slice(finish), Slice(kr.largest_exclusive)) == 0;
    if (at_left && at_right) {
      f.shape = RouteSideRangeShape::kFullRoute;
    } else if (at_left) {
      f.shape = RouteSideRangeShape::kPrefix;
      f.end = finish;
    } else if (at_right) {
      f.shape = RouteSideRangeShape::kSuffix;
      f.start = start;
    } else {
      f.shape = RouteSideRangeShape::kInterior;
      f.start = start;
      f.end = finish;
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
  // Namespace exhaustion: no handle can be issued. The caller omits the
  // route's live entries (+ dirty + counters); the install then allocates
  // while recovery rebuilds omitted keys from live SST evidence.
  return kHandleNull;
}

void EpochSideBlockRegistry::PeekAdoption(
    uint64_t route, const std::vector<uint64_t>& files,
    std::map<uint64_t, Handle>* preclaimed, std::set<Handle>* reserved) {
  preclaimed->clear();
  reserved->clear();
  std::lock_guard<std::mutex> l(mu_);
  const auto oit = outstanding_.find(route);
  if (oit != outstanding_.end()) *reserved = oit->second;
  for (uint64_t file_number : files) {
    const auto fit = claims_.find(file_number);
    if (fit == claims_.end()) continue;
    const auto rit = fit->second.find(static_cast<uint16_t>(route));
    if (rit == fit->second.end()) continue;
    (*preclaimed)[file_number] = rit->second;
  }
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
    ++counters_.consumed_claims;
    fit->second.erase(rit);
    if (fit->second.empty()) claims_.erase(fit);
  }
  if (oit != outstanding_.end() && oit->second.empty()) {
    outstanding_.erase(oit);
  }
}

bool EpochSideBlockRegistry::HasOutstandingClaims(uint64_t route) {
  std::lock_guard<std::mutex> l(mu_);
  const auto oit = outstanding_.find(route);
  return oit != outstanding_.end() && !oit->second.empty();
}

void EpochSideBlockRegistry::ReleaseFile(uint64_t file_number) {  std::lock_guard<std::mutex> l(mu_);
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
  ++counters_.released_files;
}

void EpochSideBlockRegistry::NoteAdopted(uint64_t route, Handle handle) {
  if (handle == kHandleNull || handle > kHandleMax) return;
  std::lock_guard<std::mutex> l(mu_);
  uint64_t& floor = floor_[route];
  floor = std::max(floor, static_cast<uint64_t>(handle) + 1);
}

EpochSideBlockRegistry::Counters EpochSideBlockRegistry::counters() const {
  std::lock_guard<std::mutex> l(mu_);
  return counters_;
}

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
