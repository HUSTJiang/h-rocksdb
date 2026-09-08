// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).

#include "table/epoch_slab/route_state_manager.h"

#include <algorithm>
#include <cstring>
#include <optional>
#include <unordered_set>

namespace ROCKSDB_NAMESPACE {
namespace epoch {

namespace {
using KeyEntryList = std::vector<RouteKeyEntry>;
using TombstoneList = std::vector<RouteTombstone>;

uint64_t CeilDiv(uint64_t a, uint64_t b) { return (a + b - 1) / b; }

// Marks the given candidate bucket pairs dirty and applies the trust
// transition (docs/epoch_get_and_cuckoo_capacity_design.md section 6.4,
// docs/route_cuckoo_collision_and_shrink_design.md section 4): republishes
// Untrusted once the 40% dirty ratio is reached. On Untrusted the Cuckoo and
// its token are dropped; a previous generation's token is retired by the
// caller's publication transaction and a fresh build's reservation is
// released when its dropped shared_ptr dies.
RouteTrustState MarkDirtyAndTrust(
    const std::vector<std::pair<uint64_t, uint64_t>>& bucket_pairs,
    const std::shared_ptr<DirtyBucketBitset>& bitset,
    std::shared_ptr<RouteLatestIndex>* cuckoo,
    std::shared_ptr<CapacityToken>* token, RouteApplyInfo* info) {
  for (const auto& pair : bucket_pairs) {
    bitset->Mark(pair.first);
    bitset->Mark(pair.second);
  }
  const uint64_t dirty_count = bitset->PopCount();
  info->new_dirty_buckets = dirty_count;
  const RouteTrustState next =
      RouteTrustAfterDirty(dirty_count, bitset->bucket_count(),
                           /*threshold_pct=*/40);
  if (next == RouteTrustState::kUntrusted) {
    cuckoo->reset();
    token->reset();
    info->became_untrusted = true;
  }
  return next;
}

// Builds a private copy of the dirty bitset for the given table's bucket
// space, preserving previously marked buckets of the same generation.
std::shared_ptr<DirtyBucketBitset> DirtySetFor(
    const RouteState* old_state, const RouteLatestIndex* cuckoo) {
  if (old_state != nullptr && old_state->dirty_buckets != nullptr &&
      old_state->cuckoo != nullptr &&
      old_state->cuckoo->bucket_count() == cuckoo->bucket_count()) {
    return std::make_shared<DirtyBucketBitset>(*old_state->dirty_buckets);
  }
  return std::make_shared<DirtyBucketBitset>(cuckoo->bucket_count());
}

std::shared_ptr<CapacityToken> ReserveInitial(const RouteCapacityEnv& env,
                                              uint64_t route,
                                              uint64_t capacity) {
  if (env.reserve != nullptr) return env.reserve(route, capacity);
  return CapacityToken::MakeUnmanaged(route, capacity);
}

// Lazily scans the canonical live-key image the first time an ambiguous
// change needs update-vs-new-key classification; later queries are map
// lookups. The image is keyed by the 128-bit hash identity the index uses
// for collision ownership. Batches that discover ambiguous changes
// therefore scan the canonical image exactly once (docs
// route_cuckoo_collision_and_shrink_design.md section 4).
class LazyLiveImage {
 public:
  LazyLiveImage(const RouteState* old_state, uint64_t hash_seed,
                uint64_t* scan_counter)
      : old_state_(old_state), hash_seed_(hash_seed),
        scan_counter_(scan_counter) {}

  bool operator()(const std::string& identity, KSE* kse) {
    if (!image_.has_value()) {
      image_.emplace();
      if (old_state_ != nullptr) {
        std::unordered_map<std::string, KSE> live;
        RouteStateManager::CollectLiveKeys(*old_state_, &live);
        for (const auto& item : live) {
          const SlabKeyHash hash = SlabHash(item.first, hash_seed_);
          std::string hash_identity(sizeof(hash.low64) + sizeof(hash.high64),
                                    '\0');
          std::memcpy(hash_identity.data(), &hash.low64, sizeof(hash.low64));
          std::memcpy(hash_identity.data() + sizeof(hash.low64), &hash.high64,
                      sizeof(hash.high64));
          image_->emplace(std::move(hash_identity), item.second);
        }
      }
      if (scan_counter_ != nullptr) ++*scan_counter_;
    }
    const auto it = image_->find(identity);
    if (it == image_->end()) return false;
    *kse = it->second;
    return true;
  }

 private:
  const RouteState* old_state_;
  uint64_t hash_seed_;
  uint64_t* scan_counter_;
  std::optional<std::unordered_map<std::string, KSE>> image_;
};

}  // namespace

std::shared_ptr<RouteLatestIndex> RouteStateManager::BuildCuckoo(
    const std::vector<RouteKeyEntry>& raw_entries, uint64_t hash_seed,
    uint64_t capacity,
    std::vector<RouteLatestIndex::InsertFailure>* failures) {
  auto index =
      std::make_shared<RouteLatestIndex>(hash_seed,
                                         std::max<uint64_t>(64, capacity));
  if (!raw_entries.empty()) {
    std::vector<RouteLatestIndex::Change> changes;
    changes.reserve(raw_entries.size());
    // Identity -> KSE image of the batch itself: a full build knows every
    // live identity, so ambiguous ownership questions are answered exactly
    // and no group ever enters the pending state (docs section 4).
    std::unordered_map<std::string, KSE> image;
    image.reserve(raw_entries.size() * 2 + 1);
    for (const auto& entry : raw_entries) {
      changes.push_back(
          RouteLatestIndex::Change{entry.key, entry.kse, false, false, false});
      const SlabKeyHash hash = SlabHash(entry.key, hash_seed);
      std::string identity(sizeof(hash.low64) + sizeof(hash.high64), '\0');
      std::memcpy(identity.data(), &hash.low64, sizeof(hash.low64));
      std::memcpy(identity.data() + sizeof(hash.low64), &hash.high64,
                  sizeof(hash.high64));
      image.emplace(std::move(identity), entry.kse);
    }
    std::function<bool(const std::string&, KSE*)> is_live =
        [&image](const std::string& identity, KSE* kse) {
          const auto it = image.find(identity);
          if (it == image.end()) return false;
          *kse = it->second;
          return true;
        };
    RouteLatestIndex::ApplyContext ctx;
    ctx.failures = failures;
    ctx.is_live = &is_live;
    Status s = index->Apply(changes, &ctx);
    if (!s.ok()) {
      // Unattributable failure (structural): the caller must publish
      // Untrusted and discard the index.
      s.PermitUncheckedError();
      return nullptr;
    }
  }
  return index;
}

void RouteStateManager::AppendRingDelta(
    const RouteState* old_state, uint64_t to_generation,
    std::vector<RouteCuckooChange> changes, RouteState* out) {
  auto node = std::make_shared<RouteDeltaNode>();
  node->changes = std::move(changes);
  node->to_generation = to_generation;
  auto chain = std::make_shared<RouteDeltaChain>();
  chain->nodes.push_back(std::move(node));
  if (old_state != nullptr && old_state->delta_tail != nullptr) {
    // Suffix-share the retained history (pointer copies only): the fresh
    // chain object keeps at most kRouteDeltaRingMax - 1 older nodes, so
    // total retention stays flat while older snapshots keep their exact
    // chains. Shared node objects are never mutated.
    const auto& prev = old_state->delta_tail->nodes;
    const size_t keep =
        std::min(prev.size(), static_cast<size_t>(kRouteDeltaRingMax - 1));
    chain->nodes.insert(chain->nodes.end(), prev.begin(),
                        prev.begin() + keep);
  }
  out->delta_tail = std::move(chain);
}

Status RouteStateManager::ApplyFlush(const RouteState* old_state,
                                     std::vector<RouteKeyEntry> inserts,
                                     std::vector<RouteTombstone> tombstones,
                                     uint64_t route,
                                     std::shared_ptr<const RouteState>* out,
                                     RouteApplyInfo* info) {
  RouteApplyInfo local_info;
  if (info == nullptr) info = &local_info;
  *info = RouteApplyInfo();

  auto state = std::make_shared<RouteState>();
  const uint64_t new_generation =
      (old_state != nullptr ? old_state->generation : 0) + 1;
  state->generation = new_generation;
  state->sink_shift = old_state != nullptr ? old_state->sink_shift : 0;

  // ---- canonical key log: append one node, share all previous chunks
  // (docs section 15.6: O(keys of this batch)) ----
  {
    auto appended =
        std::make_shared<const KeyEntryList>(std::move(inserts));
    auto node = std::make_shared<RouteKeyLogNode>();
    node->appended = std::move(appended);
    node->generation = new_generation;
    node->cumulative =
        (old_state != nullptr && old_state->keys != nullptr
             ? old_state->keys->cumulative
             : 0) +
        node->appended->size();
    if (old_state != nullptr) node->prev = old_state->keys;
    state->keys = std::move(node);
  }
  // The cuckoo changes are derived from the published log node, not from
  // the (moved-from) local vector.
  const std::vector<RouteKeyEntry>& applied_inserts = *state->keys->appended;

  // ---- tombstone log ----
  if (!tombstones.empty()) {
    auto list =
        std::make_shared<const TombstoneList>(std::move(tombstones));
    auto node = std::make_shared<RouteTombstoneLogNode>();
    node->tombstones = std::move(list);
    node->generation = new_generation;
    node->cumulative =
        (old_state != nullptr && old_state->tombstones != nullptr
             ? old_state->tombstones->cumulative
             : 0) +
        node->tombstones->size();
    if (old_state != nullptr) node->prev = old_state->tombstones;
    state->tombstones = std::move(node);
  } else {
    state->tombstones =
        old_state != nullptr ? old_state->tombstones : nullptr;
  }

  // Canonical live-key image for collision ownership classification; the
  // scan happens lazily, at most once per batch (docs section 4).
  LazyLiveImage live_image(old_state, hash_seed_, &canonical_image_scans_);
  std::function<bool(const std::string&, KSE*)> is_live =
      [&live_image](const std::string& identity, KSE* kse) {
        return live_image(identity, kse);
      };

  // ---- Cuckoo delta ----
  std::vector<RouteCuckooChange> ring_changes;

  if (old_state != nullptr && old_state->cuckoo == nullptr) {
    // Untrusted stays Untrusted through successful deltas; only a full
    // Manifest rebuild returns a route to Available (docs section 6.4).
    state->trust_state = RouteTrustState::kUntrusted;
    // Record the attempted inserts so a later rebuild catch-up can apply
    // them to the freshly built table.
    ring_changes.reserve(applied_inserts.size());
    for (const auto& insert : applied_inserts) {
      ring_changes.push_back(RouteCuckooChange{insert.key, insert.kse, false});
    }
  } else if (old_state == nullptr) {
    // First touch: fund and build the initial table (docs section 7.1).
    const uint64_t capacity = env_.initial_capacity;
    std::shared_ptr<CapacityToken> token =
        ReserveInitial(env_, route, capacity);
    if (token == nullptr) {
      // Shared budget exhausted: publish a keys-only Untrusted state; the
      // capacity monitor rebuilds the route once capacity frees up.
      info->admission_denied = true;
      state->trust_state = RouteTrustState::kUntrusted;
    } else {
      std::vector<RouteLatestIndex::InsertFailure> failures;
      auto cuckoo = BuildCuckoo(*state->keys->appended, hash_seed_, capacity,
                                &failures);
      if (cuckoo == nullptr) {
        info->admission_denied = true;
        state->trust_state = RouteTrustState::kUntrusted;
      } else {
        info->built_initial_table = true;
        state->cuckoo = cuckoo;
        state->cuckoo_token = token;
        state->cuckoo_capacity = capacity;
        if (!failures.empty()) {
          info->insert_failed = true;
          std::vector<std::pair<uint64_t, uint64_t>> pairs;
          pairs.reserve(failures.size());
          for (const auto& failure : failures) {
            pairs.emplace_back(failure.first_bucket, failure.second_bucket);
          }
          auto bitset = DirtySetFor(nullptr, cuckoo.get());
          state->trust_state =
              MarkDirtyAndTrust(pairs, bitset, &cuckoo, &token, info);
          if (state->trust_state == RouteTrustState::kUntrusted) {
            state->cuckoo = nullptr;
            state->cuckoo_token = nullptr;
            state->cuckoo_capacity = 0;
          } else {
            state->dirty_buckets = std::move(bitset);
          }
        } else {
          state->trust_state = RouteTrustState::kAvailable;
        }
      }
    }
  } else {
    // Incremental apply to the current generation (docs section 8.1: only
    // the keys of this delta are touched; no route-wide rebuild and no
    // resize inside the publication transaction, docs section 8.2).
    auto cuckoo = old_state->cuckoo->Clone();
    auto token = old_state->cuckoo_token;
    state->trust_state = old_state->trust_state;
    state->cuckoo_capacity = old_state->cuckoo_capacity;
    state->dirty_buckets = old_state->dirty_buckets;
    if (!applied_inserts.empty()) {
      std::vector<RouteLatestIndex::Change> changes;
      changes.reserve(applied_inserts.size());
      ring_changes.reserve(applied_inserts.size());
      for (const auto& insert : applied_inserts) {
        changes.push_back(RouteLatestIndex::Change{insert.key, insert.kse,
                                                   false, false, false});
        ring_changes.push_back(
            RouteCuckooChange{insert.key, insert.kse, false});
      }
      std::vector<RouteLatestIndex::InsertFailure> failures;
      std::vector<CollisionGroupId> pendings;
      RouteLatestIndex::ApplyContext ctx;
      ctx.failures = &failures;
      ctx.pending_discovered = &pendings;
      ctx.is_live = &is_live;
      Status s = cuckoo->Apply(changes, &ctx);
      if (!s.ok()) {
        // Unattributable failure: the whole route loses trust
        // (docs section 6.2).
        state->trust_state = RouteTrustState::kUntrusted;
        cuckoo.reset();
        token.reset();
        state->cuckoo = nullptr;
        state->cuckoo_token = nullptr;
        state->cuckoo_capacity = 0;
        state->dirty_buckets = nullptr;
        info->became_untrusted = true;
      } else if (!failures.empty() || !pendings.empty()) {
        info->insert_failed = !failures.empty();
        info->collision_pending_groups = pendings.size();
        std::vector<std::pair<uint64_t, uint64_t>> pairs;
        pairs.reserve(failures.size() + pendings.size());
        for (const auto& failure : failures) {
          pairs.emplace_back(failure.first_bucket, failure.second_bucket);
        }
        for (const auto& group : pendings) {
          // Both buckets of a pending collision group force the route-local
          // fallback until a full build resolves the group (docs section 4).
          pairs.emplace_back(group.low_bucket, group.high_bucket);
        }
        auto bitset = DirtySetFor(old_state, cuckoo.get());
        state->trust_state =
            MarkDirtyAndTrust(pairs, bitset, &cuckoo, &token, info);
        if (state->trust_state == RouteTrustState::kUntrusted) {
          state->cuckoo = nullptr;
          state->cuckoo_token = nullptr;
          state->cuckoo_capacity = 0;
          state->dirty_buckets = nullptr;
        } else {
          // Dirty set is the union with the previous one; dirty bits are
          // never cleared by successful deltas (docs section 6.4).
          state->dirty_buckets = std::move(bitset);
          state->cuckoo = std::move(cuckoo);
          state->cuckoo_token = std::move(token);
        }
      } else {
        state->cuckoo = std::move(cuckoo);
        state->cuckoo_token = std::move(token);
      }
    } else {
      state->cuckoo = std::move(cuckoo);
      state->cuckoo_token = std::move(token);
    }
  }

  AppendRingDelta(old_state, new_generation, std::move(ring_changes),
                  state.get());
  *out = std::move(state);
  return Status::OK();
}

Status RouteStateManager::ApplySink(const RouteState* old_state,
                                    const std::vector<std::string>& delete_keys,
                                    uint64_t shift_delta, uint64_t route,
                                    std::shared_ptr<const RouteState>* out,
                                    RouteApplyInfo* info) {
  RouteApplyInfo local_info;
  if (info == nullptr) info = &local_info;
  *info = RouteApplyInfo();

  auto state = std::make_shared<RouteState>();
  const uint64_t new_generation =
      (old_state != nullptr ? old_state->generation : 0) + 1;
  state->generation = new_generation;
  state->sink_shift = (old_state != nullptr ? old_state->sink_shift : 0) +
                      shift_delta;
  state->tombstones = old_state != nullptr ? old_state->tombstones : nullptr;
  state->keys = old_state != nullptr ? old_state->keys : nullptr;
  state->trust_state =
      old_state != nullptr
          ? old_state->trust_state
          : RouteTrustState::kAvailable;

  // Live entries actually removed from the resident Cuckoo decide whether
  // this sink creates a shrink opportunity (docs section 7). A key that is
  // not resident (already sunk, or never inserted) is not a deletion.
  uint64_t deleted_live = 0;
  std::unordered_set<std::string> unique_deletes;
  unique_deletes.reserve(delete_keys.size() * 2 + 1);
  if (old_state != nullptr && old_state->cuckoo != nullptr) {
    for (const auto& key : delete_keys) {
      if (!unique_deletes.insert(key).second) continue;
      const SlabKeyHash hash = SlabHash(key, hash_seed_);
      if (old_state->cuckoo->Lookup(key, hash).found) ++deleted_live;
    }
  } else {
    for (const auto& key : delete_keys) unique_deletes.insert(key);
  }
  info->sink_deleted_live_entries = deleted_live;

  std::vector<RouteCuckooChange> ring_changes;
  const std::vector<std::string>& applied_deletes = delete_keys;

  // Sink deletions are canonical history even for untrusted routes; rebuilds
  // must not resurrect keys already sunk to bottom.
  if (!delete_keys.empty()) {
    auto key_node = std::make_shared<RouteKeyLogNode>();
    key_node->deleted =
        std::make_shared<const std::vector<std::string>>(delete_keys);
    key_node->generation = new_generation;
    key_node->cumulative =
        (old_state != nullptr && old_state->keys != nullptr)
            ? old_state->keys->cumulative
            : 0;
    key_node->prev = state->keys;
    state->keys = std::move(key_node);
  }

  // Canonical live-key image for ownership-checked cuckoo removals; the
  // scan happens lazily, at most once per batch (docs section 4).
  LazyLiveImage live_image(old_state, hash_seed_, &canonical_image_scans_);
  std::function<bool(const std::string&, KSE*)> is_live =
      [&live_image](const std::string& identity, KSE* kse) {
        return live_image(identity, kse);
      };

  if (old_state == nullptr) {
    // A logical-empty sink on a fresh route materializes the initial state
    // so recovery and later flush KSE assignment observe the same shift.
    const uint64_t capacity = env_.initial_capacity;
    auto token = ReserveInitial(env_, route, capacity);
    if (token == nullptr) {
      info->admission_denied = true;
      state->trust_state = RouteTrustState::kUntrusted;
    } else {
      auto cuckoo = BuildCuckoo({}, hash_seed_, capacity, nullptr);
      if (cuckoo == nullptr) {
        info->admission_denied = true;
        state->trust_state = RouteTrustState::kUntrusted;
      } else {
        state->cuckoo = std::move(cuckoo);
        state->cuckoo_token = std::move(token);
        state->cuckoo_capacity = capacity;
        state->trust_state = RouteTrustState::kAvailable;
      }
    }
  } else if (old_state->cuckoo != nullptr && !applied_deletes.empty()) {
    auto cuckoo = old_state->cuckoo->Clone();
    std::vector<RouteLatestIndex::Change> changes;
    changes.reserve(applied_deletes.size());
    ring_changes.reserve(applied_deletes.size());
    for (const auto& key : applied_deletes) {
      changes.push_back(RouteLatestIndex::Change{key, 0, true, false, false});
      ring_changes.push_back(RouteCuckooChange{key, 0, true});
    }
    RouteLatestIndex::ApplyContext ctx;
    ctx.is_live = &is_live;
    Status s = cuckoo->Apply(changes, &ctx);
    if (!s.ok()) {
      // Unattributable deletion failure: whole-route trust loss.
      s.PermitUncheckedError();
      state->trust_state = RouteTrustState::kUntrusted;
    } else {
      state->cuckoo = std::move(cuckoo);
      state->cuckoo_token = old_state->cuckoo_token;
      state->cuckoo_capacity = old_state->cuckoo_capacity;
      state->dirty_buckets = old_state->dirty_buckets;
    }
  } else {
    // Untrusted route or empty delete set: nothing to remove from a
    // resident Cuckoo. For an Untrusted route the canonical log keeps the
    // stale entries - their KSEs resolve to the bottom level the sink just
    // refreshed, so lookups stay correct - while the Manifest delta still
    // records the complete shift (docs sections 12.1 and 12.3).
    state->cuckoo = old_state->cuckoo;
    state->cuckoo_token = old_state->cuckoo_token;
    state->cuckoo_capacity = old_state->cuckoo_capacity;
    state->dirty_buckets = old_state->dirty_buckets;
  }

  // Shrink hint (docs section 7): only a successfully published sink that
  // actually deleted live entries from the resident Cuckoo creates one. The
  // monitor re-validates every capacity condition against a fresh snapshot
  // before it schedules the shrink build.
  if (state->trust_state == RouteTrustState::kAvailable &&
      state->cuckoo != nullptr && deleted_live > 0) {
    const uint64_t post_sink_live =
        old_state->cuckoo->NumEntries() > deleted_live
            ? old_state->cuckoo->NumEntries() - deleted_live
            : 0;
    info->shrink_hint_created = true;
    info->shrink_hint = ShrinkHint{route, new_generation,
                                   state->cuckoo_capacity, post_sink_live,
                                   deleted_live};
  }

  AppendRingDelta(old_state, new_generation, std::move(ring_changes),
                  state.get());
  *out = std::move(state);
  return Status::OK();
}

Status RouteStateManager::ApplyRecoveryDelta(
    const RouteState* old_state, const std::vector<RouteKeyEntry>* inserts,
    const std::vector<std::string>* deletes,
    const std::vector<RouteTombstone>* tombstones, uint64_t shift_delta,
    uint64_t route, std::shared_ptr<const RouteState>* out) {
  (void)route;
  auto state = std::make_shared<RouteState>();
  const uint64_t new_generation =
      (old_state != nullptr ? old_state->generation : 0) + 1;
  state->generation = new_generation;
  state->sink_shift = (old_state != nullptr ? old_state->sink_shift : 0) +
                      shift_delta;
  state->keys = old_state != nullptr ? old_state->keys : nullptr;
  state->tombstones = old_state != nullptr ? old_state->tombstones : nullptr;

  if (inserts != nullptr && !inserts->empty()) {
    auto appended =
        std::make_shared<const KeyEntryList>(*inserts);
    auto node = std::make_shared<RouteKeyLogNode>();
    node->appended = std::move(appended);
    node->generation = new_generation;
    node->cumulative =
        (state->keys != nullptr ? state->keys->cumulative : 0) +
        node->appended->size();
    node->prev = state->keys;
    state->keys = std::move(node);
  }
  if (deletes != nullptr && !deletes->empty()) {
    auto marked = std::make_shared<const std::vector<std::string>>(*deletes);
    auto node = std::make_shared<RouteKeyLogNode>();
    node->deleted = std::move(marked);
    node->generation = new_generation;
    node->cumulative = state->keys != nullptr ? state->keys->cumulative : 0;
    node->prev = state->keys;
    state->keys = std::move(node);
  }
  if (tombstones != nullptr && !tombstones->empty()) {
    auto list = std::make_shared<const TombstoneList>(*tombstones);
    auto node = std::make_shared<RouteTombstoneLogNode>();
    node->tombstones = std::move(list);
    node->generation = new_generation;
    node->prev = state->tombstones;
    state->tombstones = std::move(node);
  }
  *out = std::move(state);
  return Status::OK();
}

Status RouteStateManager::BuildInitialCuckoo(
    uint64_t route, const RouteState* canonical,
    const std::vector<RouteKeyEntry>& live_keys,
    std::shared_ptr<const RouteState>* out, uint64_t min_capacity) {
  auto state = std::make_shared<RouteState>(*canonical);
  // A fresh build either covers every live key (Available + clean bitset) or
  // publishes Untrusted without a table; a stale dirty bitset of the source
  // generation is never carried over.
  state->dirty_buckets = nullptr;
  const uint64_t capacity =
      std::max(min_capacity, BuildCapacityFor(live_keys.size()));
  auto token = ReserveInitial(env_, route, capacity);
  if (token == nullptr) {
    state->trust_state = RouteTrustState::kUntrusted;
    *out = std::move(state);
    return Status::OK();
  }
  std::vector<RouteLatestIndex::InsertFailure> failures;
  auto cuckoo = BuildCuckoo(live_keys, hash_seed_, capacity, &failures);
  if (cuckoo == nullptr || !failures.empty()) {
    // Unattributable fresh-build failure: publish Untrusted rather than a
    // table that could produce false negatives (docs section 8.2).
    state->trust_state = RouteTrustState::kUntrusted;
    *out = std::move(state);
    return Status::OK();
  }
  state->cuckoo = std::move(cuckoo);
  state->cuckoo_token = std::move(token);
  state->cuckoo_capacity = capacity;
  state->trust_state = RouteTrustState::kAvailable;
  *out = std::move(state);
  return Status::OK();
}

Status RouteStateManager::ApplyTrustLoss(
    const RouteState* old_state, uint64_t route,
    std::shared_ptr<const RouteState>* out) {
  (void)route;
  auto state = std::make_shared<RouteState>();
  if (old_state != nullptr) {
    state->keys = old_state->keys;
    state->tombstones = old_state->tombstones;
    state->sink_shift = old_state->sink_shift;
  }
  state->trust_state = RouteTrustState::kUntrusted;
  state->generation = (old_state != nullptr ? old_state->generation : 0) + 1;
  AppendRingDelta(old_state, state->generation, {}, state.get());
  *out = std::move(state);
  return Status::OK();
}

void RouteStateManager::CollectLiveKeys(
    const RouteState& state, std::unordered_map<std::string, KSE>* out) {
  out->clear();
  struct Live {
    KSE kse;
    uint64_t generation;
    bool alive;
  };
  std::unordered_map<std::string, Live> latest;
  latest.reserve((state.keys == nullptr ? 0 : state.keys->cumulative) / 2 + 1);
  // Walk newest -> oldest. The chunk chain is anchored by state.keys, so
  // the raw-pointer walk keeps every node alive for the whole call.
  for (const RouteKeyLogNode* node = state.keys.get(); node != nullptr;
       node = node->prev.get()) {
    const uint64_t generation = node->generation;
    if (node->deleted != nullptr) {
      for (const auto& key : *node->deleted) {
        auto it = latest.find(key);
        if (it == latest.end()) {
          latest.emplace(key, Live{0, generation, false});
        } else if (it->second.generation <= generation) {
          it->second = Live{0, generation, false};
        }
        // else: a newer node already re-appended the key; keep it.
      }
    }
    if (node->appended != nullptr) {
      for (const auto& entry : *node->appended) {
        auto it = latest.find(entry.key);
        if (it == latest.end()) {
          latest.emplace(entry.key, Live{entry.kse, generation, true});
        } else if (it->second.generation <= generation) {
          it->second = Live{entry.kse, generation, true};
        }
      }
    }
  }
  out->reserve(latest.size());
  for (const auto& item : latest) {
    if (item.second.alive) out->emplace(item.first, item.second.kse);
  }
}

std::vector<RouteKeyEntry> RouteStateManager::DedupLiveKeys(
    const RouteState& state) {
  std::unordered_map<std::string, KSE> live;
  CollectLiveKeys(state, &live);
  std::vector<RouteKeyEntry> result;
  result.reserve(live.size());
  for (const auto& item : live) {
    result.push_back(RouteKeyEntry{item.first, item.second});
  }
  return result;
}

std::shared_ptr<const RouteState> RouteStateManager::CompactKeyLog(
    const RouteState& state) {
  auto result = std::make_shared<RouteState>(state);
  auto node = std::make_shared<RouteKeyLogNode>();
  node->appended =
      std::make_shared<const KeyEntryList>(DedupLiveKeys(state));
  node->generation = state.generation;
  node->cumulative = node->appended->size();
  result->keys = std::move(node);
  return result;
}

uint64_t RouteStateManager::RequiredCapacityFor(uint64_t unique_keys,
                                                uint32_t load_factor_pct) {
  if (load_factor_pct == 0) load_factor_pct = 90;
  return CeilDiv(unique_keys * 100, load_factor_pct);
}

uint64_t RouteStateManager::RoundUpCapacity(uint64_t required) const {
  uint64_t tier = env_.initial_capacity == 0 ? 65536 : env_.initial_capacity;
  const uint64_t factor = env_.growth_factor == 0 ? 2 : env_.growth_factor;
  while (tier < required) {
    if (tier > (1ull << 62) / factor) {
      return tier;  // overflow guard; the reservation will fail on budget
    }
    tier *= factor;
  }
  return tier;
}

uint64_t RouteStateManager::NextGrowCapacity(uint64_t current_capacity) const {
  const uint64_t factor = env_.growth_factor == 0 ? 2 : env_.growth_factor;
  if (current_capacity == 0) {
    return env_.initial_capacity == 0 ? 65536 : env_.initial_capacity;
  }
  if (current_capacity > (1ull << 62) / factor) return current_capacity;
  return current_capacity * factor;
}

uint64_t RouteStateManager::BuildCapacityFor(uint64_t unique_keys) const {
  return RoundUpCapacity(
      RequiredCapacityFor(unique_keys, env_.target_load_factor_pct));
}

uint64_t RouteStateManager::ShrinkTargetCapacity(uint64_t current_capacity,
                                                 uint64_t live_entries) const {
  const uint64_t c0 =
      env_.initial_capacity == 0 ? 65536 : env_.initial_capacity;
  if (current_capacity <= c0) return 0;
  // Strict trigger: exactly 35% does not shrink (docs section 6).
  if (live_entries * 100 >= current_capacity * 35) return 0;
  // The smallest legal power-of-two sub-tier Ccurrent/2^k whose load stays
  // at most 70%; halving never drops below C0 (docs section 6). One sink
  // may merge several tiers; the next sink is a separate opportunity.
  uint64_t target = current_capacity;
  while (target / 2 >= c0 && live_entries * 100 <= (target / 2) * 70) {
    target /= 2;
  }
  if (target == current_capacity) return 0;
  return target;
}

RouteStateStats RouteStateManager::EstimateStats(
    const std::vector<std::shared_ptr<const RouteState>>& states) const {
  RouteStateStats stats;
  stats.routes = states.size();
  for (const auto& state : states) {
    if (state == nullptr) continue;
    stats.entries += state->cuckoo == nullptr ? 0 : state->cuckoo->NumEntries();
    for (const RouteTombstoneLogNode* node = state->tombstones.get();
         node != nullptr; node = node->prev.get()) {
      stats.tombstones += node->tombstones->size();
    }
    stats.cuckoo_slot_bytes +=
        state->cuckoo == nullptr ? 0 : state->cuckoo->SlotBytes();
    stats.resident_capacity += state->cuckoo_capacity;
    stats.dirty_buckets +=
        state->dirty_buckets == nullptr ? 0 : state->dirty_buckets->PopCount();
    switch (state->trust_state) {
      case RouteTrustState::kAvailable:
        stats.routes_available++;
        break;
      case RouteTrustState::kPartiallyUntrusted:
        stats.routes_partially_untrusted++;
        break;
      case RouteTrustState::kUntrusted:
        stats.routes_untrusted++;
        break;
    }
  }
  return stats;
}

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
