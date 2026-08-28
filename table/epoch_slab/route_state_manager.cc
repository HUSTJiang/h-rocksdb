// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).

#include "table/epoch_slab/route_state_manager.h"

#include <algorithm>
#include <unordered_map>
#include <unordered_set>

namespace ROCKSDB_NAMESPACE {
namespace epoch {

namespace {
using KeyEntryList = std::vector<RouteKeyEntry>;
using TombstoneList = std::vector<RouteTombstone>;

// Deduplicates a raw entry stream keeping the last kse per key, preserving
// first-appearance order.
std::vector<RouteKeyEntry> DedupEntries(const KeyEntryList& raw) {
  std::vector<RouteKeyEntry> result;
  result.reserve(raw.size());
  std::unordered_map<std::string, size_t> index;
  index.reserve(raw.size() * 2 + 1);
  for (const auto& entry : raw) {
    auto it = index.find(entry.key);
    if (it == index.end()) {
      index.emplace(entry.key, result.size());
      result.push_back(entry);
    } else {
      result[it->second].kse = entry.kse;
    }
  }
  return result;
}

uint64_t CapacityForEntries(size_t entries) {
  // RouteLatestIndex reserves 80% usable slots from the requested entry
  // count; keep generous headroom so ordinary flushes never rebuild.
  return entries * 4 + 64;
}

std::shared_ptr<RouteLatestIndex> BuildCuckooInternal(
    const std::vector<RouteKeyEntry>& raw, uint64_t hash_seed,
    uint64_t reserve_hint, bool* out_trusted) {
  const std::vector<RouteKeyEntry> deduped = DedupEntries(raw);
  auto index = std::make_shared<RouteLatestIndex>(
      hash_seed,
      reserve_hint == 0 ? CapacityForEntries(deduped.size()) : reserve_hint);
  *out_trusted = true;
  if (!deduped.empty()) {
    std::vector<RouteLatestIndex::Change> changes;
    changes.reserve(deduped.size());
    for (const auto& entry : deduped) {
      changes.push_back(RouteLatestIndex::Change{entry.key, entry.kse, false,
                                                 false, false});
    }
    Status s = index->Apply(changes);
    if (!s.ok()) {
      // Some keys failed to insert -> cuckoo is incomplete -> untrusted.
      *out_trusted = false;
    }
    s.PermitUncheckedError();
  }
  return index;
}
}  // namespace

std::shared_ptr<RouteLatestIndex> RouteStateManager::BuildCuckoo(
    const std::vector<RouteKeyEntry>& raw_entries, uint64_t hash_seed,
    uint64_t reserve_hint) {
  bool trusted = false;
  return BuildCuckooInternal(raw_entries, hash_seed, reserve_hint, &trusted);
}

Status RouteStateManager::ApplyFlush(
    const RouteState* old_state, std::vector<RouteKeyEntry> inserts,
    std::vector<RouteTombstone> tombstones, uint64_t hash_seed,
    std::shared_ptr<const RouteState>* out) {
  KeyEntryList raw;
  TombstoneList tombs;
  uint64_t shift = 0;
  (void)hash_seed;
  std::shared_ptr<RouteLatestIndex> cuckoo;

  if (old_state != nullptr) {
    raw = *old_state->keys;
    tombs = *old_state->tombstones;
    shift = old_state->sink_shift;
    cuckoo = old_state->cuckoo->Clone();
  }

  // Determine which inserts are genuinely new (capacity accounting).
  size_t new_entries = 0;
  for (const auto& insert : inserts) {
    const SlabKeyHash hash = SlabHash(insert.key, hash_seed);
    const bool have =
        cuckoo != nullptr && cuckoo->Lookup(insert.key, hash).found;
    if (!have) new_entries++;
  }

  const uint64_t capacity_limit =
      cuckoo == nullptr
          ? 0
          : cuckoo->SlotCount() * kLoadFactorPct / 100;
  bool needs_rebuild = (cuckoo == nullptr ||
                        cuckoo->NumEntries() + new_entries > capacity_limit);
  // Once a route has lost an entry, it remains unusable until an explicit
  // authoritative rebuild. A successful later delta must not clear that
  // state, otherwise a false-negative can re-enter the fast path.
  bool trusted = old_state == nullptr || old_state->cuckoo_trusted;

  if (needs_rebuild) {
    // Rebuild a larger table that contains the whole batch.
    for (const auto& insert : inserts) {
      raw.push_back(insert);
    }
    bool rebuilt_trusted = true;
    cuckoo = BuildCuckooInternal(raw, hash_seed, 0, &rebuilt_trusted);
    trusted = trusted && rebuilt_trusted;
  } else {
    std::vector<RouteLatestIndex::Change> changes;
    changes.reserve(inserts.size());
    for (const auto& insert : inserts) {
      changes.push_back(RouteLatestIndex::Change{insert.key, insert.kse, false,
                                                 false, false});
    }
    Status s = cuckoo->Apply(changes);
    if (!s.ok()) {
      // Insert failed - some keys couldn't be added -> false negatives possible.
      trusted = false;
    }
    for (const auto& insert : inserts) {
      raw.push_back(insert);
    }
  }

  if (!tombstones.empty()) {
    tombs.insert(tombs.end(), tombstones.begin(), tombstones.end());
  }

  auto state = std::make_shared<RouteState>();
  state->keys = std::make_shared<const KeyEntryList>(std::move(raw));
  state->cuckoo = std::move(cuckoo);
  state->tombstones = std::make_shared<const TombstoneList>(std::move(tombs));
  state->sink_shift = shift;
  state->cuckoo_trusted = trusted;
  *out = std::move(state);
  return Status::OK();
}

Status RouteStateManager::ApplyKseRewrites(
    const RouteState* old_state, std::vector<RouteKeyEntry> rewritten,
    uint64_t hash_seed, std::shared_ptr<const RouteState>* out) {
  (void)hash_seed;
  if (old_state == nullptr) return Status::OK();
  if (rewritten.empty()) {
    *out = std::make_shared<const RouteState>(*old_state);
    return Status::OK();
  }
  KeyEntryList raw = *old_state->keys;
  TombstoneList tombs = *old_state->tombstones;
  const uint64_t shift = old_state->sink_shift;
  std::shared_ptr<RouteLatestIndex> cuckoo = old_state->cuckoo->Clone();
  std::vector<RouteLatestIndex::Change> changes;
  changes.reserve(rewritten.size());
  for (const auto& entry : rewritten) {
    changes.push_back(
        RouteLatestIndex::Change{entry.key, entry.kse, false, false, false});
    raw.push_back(entry);
  }
  Status s = cuckoo->Apply(changes);
  bool trusted = old_state->cuckoo_trusted;
  if (!s.ok()) {
    // Rewrite failed, mark as untrusted but continue.
    trusted = false;
  }
  auto state = std::make_shared<RouteState>();
  state->keys = std::make_shared<const KeyEntryList>(std::move(raw));
  state->tombstones = std::make_shared<const TombstoneList>(std::move(tombs));
  state->cuckoo = std::move(cuckoo);
  state->sink_shift = shift;
  state->cuckoo_trusted = trusted;
  *out = std::move(state);
  return Status::OK();
}

Status RouteStateManager::ApplySink(
    const RouteState* old_state, const std::vector<std::string>& delete_keys,
    uint64_t shift_delta, uint64_t hash_seed,
    std::shared_ptr<const RouteState>* out) {
  // A logical-empty sink still advances the route epoch.  Materialize an
  // empty state when the route has never held a Cuckoo entry so recovery and
  // subsequent flush KSE assignment observe the same sink shift.
  if (old_state == nullptr) {
    auto state = std::make_shared<RouteState>();
    state->keys = std::make_shared<const KeyEntryList>();
    state->tombstones = std::make_shared<const TombstoneList>();
    state->cuckoo = BuildCuckoo({}, hash_seed, 0);
    state->sink_shift = shift_delta;
    state->cuckoo_trusted = true;
    *out = std::move(state);
    return Status::OK();
  }
  (void)hash_seed;

  KeyEntryList raw = *old_state->keys;
  TombstoneList tombs = *old_state->tombstones;
  const uint64_t shift = old_state->sink_shift + shift_delta;
  std::shared_ptr<RouteLatestIndex> cuckoo = old_state->cuckoo->Clone();

  bool trusted = old_state->cuckoo_trusted;
  if (!delete_keys.empty()) {
    std::unordered_set<std::string> doomed(delete_keys.begin(),
                                           delete_keys.end());
    std::vector<RouteLatestIndex::Change> changes;
    changes.reserve(delete_keys.size());
    for (const auto& key : delete_keys) {
      changes.push_back(RouteLatestIndex::Change{key, 0, true, false, false});
    }
    Status s = cuckoo->Apply(changes);
    if (!s.ok()) {
      // Deletion failed, mark as untrusted.
      trusted = false;
    }
    // Compact the raw stream; latest-wins keeps the survivor kse.
    KeyEntryList kept;
    kept.reserve(raw.size());
    for (auto& entry : raw) {
      if (doomed.count(entry.key) != 0) continue;
      kept.push_back(std::move(entry));
    }
    raw.swap(kept);
  }

  auto state = std::make_shared<RouteState>();
  state->keys = std::make_shared<const KeyEntryList>(std::move(raw));
  state->cuckoo = std::move(cuckoo);
  state->tombstones = std::make_shared<const TombstoneList>(std::move(tombs));
  state->sink_shift = shift;
  state->cuckoo_trusted = trusted;
  *out = std::move(state);
  return Status::OK();
}

RouteStateStats RouteStateManager::EstimateStats(
    const std::vector<std::shared_ptr<const RouteState>>& states) const {
  RouteStateStats stats;
  stats.routes = states.size();
  for (const auto& state : states) {
    if (state == nullptr) continue;
    stats.entries += state->cuckoo == nullptr ? 0 : state->cuckoo->NumEntries();
    stats.tombstones += state->tombstones->size();
    stats.cuckoo_slot_bytes +=
        state->cuckoo == nullptr ? 0 : state->cuckoo->SlotBytes();
  }
  return stats;
}

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
