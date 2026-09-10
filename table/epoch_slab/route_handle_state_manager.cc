// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).
//
// Handle-locator per-route state builders
// (docs/handle_locator_design.md sections 6, 8, 11, 13 and 14). See the
// header for the contract of every entry point. The canonical key log,
// tombstone log and sink shift are shared through the
// RouteStateManager statics; in handle mode RouteKeyEntry.kse carries the
// key's 1-based handle.

#include "table/epoch_slab/route_handle_state_manager.h"

#include <algorithm>
#include <cinttypes>
#include <cstdio>
#include <cstring>
#include <functional>
#include <map>
#include <unordered_map>
#include <unordered_set>
#include <utility>

#include "table/epoch_slab/slab_trust.h"
#include "table/epoch_slab/slab_types.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {
namespace {

// 128-bit identity of a slab key: the collision-ownership key the index
// uses when classifying ambiguous fingerprint matches (mirrors the KSE
// route table).
std::string HashIdentityOf(const std::string& slab_key, uint64_t hash_seed) {
  const SlabKeyHash hash = SlabHash(slab_key, hash_seed);
  std::string identity(sizeof(hash.low64) + sizeof(hash.high64), '\0');
  std::memcpy(identity.data(), &hash.low64, sizeof(hash.low64));
  std::memcpy(identity.data() + sizeof(hash.low64), &hash.high64,
              sizeof(hash.high64));
  return identity;
}

// hash128 ordering shared by every payload key list (the Manifest codec and
// the replay fold compare in this order).
bool Hash128LessKey(const std::string& a, const std::string& b,
                    uint64_t hash_seed) {
  const SlabKeyHash ha = SlabHash(a, hash_seed);
  const SlabKeyHash hb = SlabHash(b, hash_seed);
  if (ha.low64 != hb.low64) return ha.low64 < hb.low64;
  if (ha.high64 != hb.high64) return ha.high64 < hb.high64;
  return a < b;
}

void SortKeyUpdates(std::vector<HandleKeyUpdate>* updates, uint64_t hash_seed) {
  // Decorate-sort-undecorate: one hash per key instead of one per
  // comparison. The order is bit-identical to Hash128LessKey
  // ((low64, high64, key) lexicographic; key compare only on a 128-bit
  // tie), so the Manifest codec contract is unchanged.
  const size_t n = updates->size();
  if (n < 2) return;
  std::vector<SlabKeyHash> hashes;
  hashes.reserve(n);
  for (const auto& u : *updates) hashes.push_back(SlabHash(u.key, hash_seed));
  std::vector<size_t> order(n);
  for (size_t i = 0; i < n; ++i) order[i] = i;
  std::sort(order.begin(), order.end(), [&](size_t a, size_t b) {
    const SlabKeyHash& ha = hashes[a];
    const SlabKeyHash& hb = hashes[b];
    if (ha.low64 != hb.low64) return ha.low64 < hb.low64;
    if (ha.high64 != hb.high64) return ha.high64 < hb.high64;
    return (*updates)[a].key < (*updates)[b].key;
  });
  std::vector<HandleKeyUpdate> sorted;
  sorted.reserve(n);
  for (size_t i : order) sorted.push_back(std::move((*updates)[i]));
  *updates = std::move(sorted);
}

void SortDeletedKeys(std::vector<std::string>* keys, uint64_t hash_seed) {
  const size_t n = keys->size();
  if (n < 2) return;
  std::vector<SlabKeyHash> hashes;
  hashes.reserve(n);
  for (const auto& k : *keys) hashes.push_back(SlabHash(k, hash_seed));
  std::vector<size_t> order(n);
  for (size_t i = 0; i < n; ++i) order[i] = i;
  std::sort(order.begin(), order.end(), [&](size_t a, size_t b) {
    const SlabKeyHash& ha = hashes[a];
    const SlabKeyHash& hb = hashes[b];
    if (ha.low64 != hb.low64) return ha.low64 < hb.low64;
    if (ha.high64 != hb.high64) return ha.high64 < hb.high64;
    return (*keys)[a] < (*keys)[b];
  });
  std::vector<std::string> sorted;
  sorted.reserve(n);
  for (size_t i : order) sorted.push_back(std::move((*keys)[i]));
  *keys = std::move(sorted);
}

// Obtain the writer images carried by the immutable snapshot.  Missing images
// are not repaired by walking the canonical log on an online write: that was
// the old writer path's hidden O(live-key-history) cost.  Recovery/rebase are
// the only places allowed to materialize a fresh image.
void SeedWriterImages(const RouteState* state, const RouteHandleState* handle,
                      uint64_t hash_seed,
                      std::shared_ptr<const OwnerDirectory>* owners_out,
                      std::shared_ptr<const FileHandleDirectory>* files_out) {
  (void)state;
  (void)hash_seed;
  if (owners_out == nullptr || files_out == nullptr) return;
  if (handle != nullptr && handle->owners != nullptr &&
      handle->file_handles != nullptr) {
    *owners_out = handle->owners;
    *files_out = handle->file_handles;
    return;
  }
  if (handle != nullptr) {
    *owners_out = nullptr;
    *files_out = nullptr;
    return;
  }
  OwnerDirectory owners;
  FileHandleDirectory files;
  *owners_out = std::make_shared<const OwnerDirectory>(std::move(owners));
  *files_out = std::make_shared<const FileHandleDirectory>(std::move(files));
}

// Funds an unmanaged standalone generation when the environment carries no
// shared coordinator (unit tests, recovery pre-admission).
std::shared_ptr<CapacityToken> ReserveHandleInitial(const RouteCapacityEnv& env,
                                                    uint64_t route,
                                                    uint64_t capacity) {
  if (env.reserve != nullptr) return env.reserve(route, capacity);
  return CapacityToken::MakeUnmanaged(route, capacity);
}

// 128-bit key identity as a value type (KeyIdentity, KeyIdentityHash,
// IdentityOfHash, IdentityOfString) lives in table/epoch_slab/slab_types.h
// so batch code across TUs shares one type without per-key allocation.

/*
class PreBatchOracle {
 public:
  PreBatchOracle(const RouteState* old_state,
                 const RouteHandleState* old_handle, uint64_t hash_seed)
      : old_state_(old_state),
        old_handle_(old_handle),
        hash_seed_(hash_seed) {
    if (old_handle_ != nullptr) {
      index_ = old_handle_->index;
      bloom_ = &old_handle_->live_bloom;
    }
    if (old_state_ != nullptr) {
      dirty_ = old_state_->dirty_buckets;
    }
  }

  enum Verdict { kLive, kAbsent, kDeferred };

  // Core probe on a pre-hashed batch key. Decided answers are memoized;
  // undecidable identities accumulate for Resolve().
  Verdict ProbeHash(const SlabKeyHash& hash) {
    const KeyIdentity id = IdentityOfHash(hash);
    const auto decided = answers_.find(id);
    if (decided != answers_.end()) {
      ++decided_;
      return decided->second.first ? kLive : kAbsent;
    }
    if (old_state_ == nullptr && old_handle_ == nullptr) {
      // First touch: no canonical log predates this publication, so no
      // batch key can be live.
      answers_.emplace(id, std::make_pair(false, kHandleNull));
      ++decided_;
      return kAbsent;
    }
    if (index_ != nullptr && index_->bucket_count() != 0) {
      uint64_t b1 = 0;
      uint64_t b2 = 0;
      index_->CandidateBuckets(hash, &b1, &b2);
      const uint64_t nb = index_->bucket_count();
      // A geometry-mismatched dirty set is never tested (conservative
      // defer); Test() would assert on out-of-range buckets.
      const bool clean =
          b1 < nb && b2 < nb &&
          (dirty_ == nullptr || dirty_->bucket_count() != nb ||
           (!dirty_->Test(b1) && !dirty_->Test(b2)));
      if (clean) {
        const RouteHandleIndex::GroupProbe probe = index_->Probe(hash, b1, b2);
        if (probe.kind == RouteHandleIndex::GroupProbe::Kind::kExactGroup) {
          // Side directory is authoritative (hit or miss).
          answers_.emplace(id, std::make_pair(probe.found, probe.handle));
          ++decided_;
          return probe.found ? kLive : kAbsent;
        }
        if (probe.kind == RouteHandleIndex::GroupProbe::Kind::kPhysical &&
            !probe.found) {
          // Authoritative clean miss: with no group, at most one live key
          // exists per (fingerprint, pair) class, and an unplaced key's
          // pair is always dirty - so a clean-pair miss proves absence.
          answers_.emplace(id, std::make_pair(false, kHandleNull));
          ++decided_;
          return kAbsent;
        }
      }
    }
    deferred_.push_back(id);
    return kDeferred;
  }

  bool NeedsResolve() const { return !deferred_.empty(); }

  // Bloom-gated restricted canonical resolution for every deferred
  // identity. Bloom-negative keys are proven absent without a walk; the
  // walk itself mirrors CollectLiveHandles newest-first with early exit.
  // With an unknown gate (null/empty bloom) exactly one full canonical
  // image is built - the old behavior - and kept for the state bloom heal.
  void Resolve(RouteApplyInfo* info) {
    if (deferred_.empty()) return;
    if (info != nullptr) info->prebatch_deferred += deferred_.size();
    std::unordered_set<KeyIdentity, KeyIdentityHash> wanted;
    for (const auto& id : deferred_) {
      if (answers_.count(id) != 0) continue;
      if (bloom_ != nullptr && !bloom_->empty() &&
          !RouteLiveBloomMayContainHash(*bloom_, id.lo, id.hi)) {
        answers_.emplace(id, std::make_pair(false, kHandleNull));
      } else {
        wanted.insert(id);
      }
    }
    deferred_.clear();
    if (wanted.empty()) return;
    if (info != nullptr) info->prebatch_walks += 1;
    if (bloom_ == nullptr || bloom_->empty()) {
      healed_.clear();
      if (old_state_ != nullptr) {
        HandleStateManager::CollectLiveHandles(*old_state_, &healed_);
      }
      healed_valid_ = true;
      // One rehash of the full image (same total as the old lazy image),
      // then O(1) per wanted identity.
      std::unordered_map<KeyIdentity, Handle, KeyIdentityHash> by_identity;
      by_identity.reserve(healed_.size() * 2 + 1);
      for (const auto& item : healed_) {
        by_identity.emplace(
            IdentityOfHash(SlabHash(item.first, hash_seed_)), item.second);
      }
      for (const auto& id : wanted) {
        const auto it = by_identity.find(id);
        if (it == by_identity.end()) {
          answers_.emplace(id, std::make_pair(false, kHandleNull));
        } else {
          answers_.emplace(id, std::make_pair(true, it->second));
        }
      }
      return;
    }
    ResolveViaWalk(wanted);
  }

  // Exact post-Resolve lookup for the index Apply is_live callback.
  // Unknown identities (never probed: unreachable for batch-driven Apply)
  // answer false, the conservative direction (pending/dirty path, never
  // corrupt and never a wrong refcount).
  bool Lookup(const std::string& identity, Handle* handle) const {
    KeyIdentity id;
    if (!IdentityOfString(identity, &id)) return false;
    return LookupHash(id, handle);
  }
  // Allocation-free lookup when the caller already holds the hash.
  bool LookupHash(const KeyIdentity& id, Handle* handle) const {
    const auto it = answers_.find(id);
    if (it == answers_.end() || !it->second.first) return false;
    if (handle != nullptr) *handle = it->second.second;
    return true;
  }
  static KeyIdentity HashIdentity(const SlabKeyHash& hash) {
    return IdentityOfHash(hash);
  }

  // Full pre-batch image, valid only when HealAvailable() is true: the
  // caller must populate the state's live bloom from it (plus the batch).
  bool HealAvailable() const { return healed_valid_; }
  const std::unordered_map<std::string, Handle>& healed_image() const {
    return healed_;
  }
  // Batch keys decided through the resident index (diagnostics).
  uint64_t decided_count() const { return decided_; }

 private:
  void ResolveViaWalk(
      const std::unordered_set<KeyIdentity, KeyIdentityHash>& wanted) {
    if (old_state_ == nullptr) {
      for (const auto& id : wanted) {
        answers_.emplace(id, std::make_pair(false, kHandleNull));
      }
      return;
    }
    // Newest-first mirror of CollectLiveHandles (point deletes suppress,
    // the later append wins within and across nodes, range tombstones are
    // ignored exactly like the full fold): the first (newest) mention of a
    // wanted identity decides it, so the walk stops as soon as every
    // wanted identity has resolved.
    std::vector<const RouteKeyLogNode*> chain;
    for (const RouteKeyLogNode* node = old_state_->keys.get(); node != nullptr;
         node = node->prev.get()) {
      chain.push_back(node);
    }
    std::unordered_set<KeyIdentity, KeyIdentityHash> seen;
    seen.reserve(wanted.size() * 2 + 1);
    for (const RouteKeyLogNode* node : chain) {
      // Within a node the append wins over the delete (CollectLiveHandles
      // erases first, then sets), so the reversed appends are consulted
      // before the markers.
      if (node->appended != nullptr) {
        for (auto it = node->appended->rbegin();
             it != node->appended->rend(); ++it) {
          if (seen.size() >= wanted.size()) break;
          const KeyIdentity id =
              IdentityOfHash(SlabHash(it->key, hash_seed_));
          if (wanted.count(id) != 0 && seen.insert(id).second) {
            answers_.emplace(id, std::make_pair(
                                     true, static_cast<Handle>(it->kse)));
          }
        }
      }
      if (node->deleted != nullptr) {
        for (const auto& key : *node->deleted) {
          if (seen.size() >= wanted.size()) break;
          const KeyIdentity id =
              IdentityOfHash(SlabHash(key, hash_seed_));
          if (wanted.count(id) != 0 && seen.insert(id).second) {
            answers_.emplace(id, std::make_pair(false, kHandleNull));
          }
        }
      }
      if (seen.size() >= wanted.size()) break;
    }
    for (const auto& id : wanted) {
      if (seen.count(id) == 0) {
        answers_.emplace(id, std::make_pair(false, kHandleNull));
      }
    }
  }

  const RouteState* old_state_;
  const RouteHandleState* old_handle_;
  uint64_t hash_seed_;
  std::shared_ptr<const RouteHandleIndex> index_;
  std::shared_ptr<const DirtyBucketBitset> dirty_;
  const std::vector<std::shared_ptr<const RouteLiveBloom>>* bloom_ = nullptr;
  std::unordered_map<KeyIdentity, std::pair<bool, Handle>, KeyIdentityHash>
      answers_;
  std::vector<KeyIdentity> deferred_;
  uint64_t decided_ = 0;
  bool healed_valid_ = false;
  std::unordered_map<std::string, Handle> healed_;
};
*/

// Builds a dirty bitset over `index`'s bucket space, preserving buckets
// already marked by the previous state of the same geometry.
std::shared_ptr<DirtyBucketBitset> HandleDirtySetFor(const RouteState* old_state,
                                                     const RouteHandleIndex* index) {
  if (old_state != nullptr && old_state->dirty_buckets != nullptr &&
      old_state->handle != nullptr && old_state->handle->index != nullptr &&
      old_state->handle->index->bucket_count() == index->bucket_count()) {
    return std::make_shared<DirtyBucketBitset>(*old_state->dirty_buckets);
  }
  return std::make_shared<DirtyBucketBitset>(index->bucket_count());
}

// Marks the failed/pending bucket pairs dirty and derives the trust state
// (40% dirty threshold, docs sections 5.2/5.3). On Untrusted the table and
// its token are dropped.
RouteTrustState MarkHandleDirtyAndTrust(
    const std::vector<std::pair<uint64_t, uint64_t>>& bucket_pairs,
    const std::shared_ptr<DirtyBucketBitset>& bitset,
    std::shared_ptr<RouteHandleIndex>* index,
    std::shared_ptr<CapacityToken>* token, RouteApplyInfo* info) {
  for (const auto& pair : bucket_pairs) {
    if (pair.first < bitset->bucket_count()) bitset->Mark(pair.first);
    if (pair.second < bitset->bucket_count()) bitset->Mark(pair.second);
  }
  const uint64_t dirty_count = bitset->PopCount();
  if (info != nullptr) info->new_dirty_buckets = dirty_count;
  const RouteTrustState next = RouteTrustAfterDirty(
      dirty_count, bitset->bucket_count(), /*threshold_pct=*/40);
  if (next == RouteTrustState::kUntrusted) {
    index->reset();
    token->reset();
    if (info != nullptr) info->became_untrusted = true;
  }
  return next;
}

// Trust/bucket geometry carried by one recorded replay application.
struct ReplayTrust {
  RouteTrustState trust_state = RouteTrustState::kAvailable;
  uint64_t bucket_count = 0;
  std::vector<uint64_t> new_dirty_buckets;
};

// Completes one recorded application: with `defer_index` only the geometry
// metadata folds (recovery pass 2 funds once per route); otherwise the
// table is rebuilt from the full folded live image and validated.
Status FinishReplayIndex(
    uint64_t hash_seed, const RouteCapacityEnv& env, uint64_t route,
    const RouteState* old_state,
    const std::unordered_map<std::string, Handle>& image, uint64_t capacity,
    const ReplayTrust& post, RouteHandleState* handle,
    std::shared_ptr<CapacityToken>* token_out, uint64_t* capacity_val_out,
    std::shared_ptr<const DirtyBucketBitset>* dirty_out,
    RouteTrustState* trust_out, uint64_t* capacity_out, bool defer_index) {
  handle->recorded_bucket_count = post.bucket_count;
  if (post.trust_state == RouteTrustState::kUntrusted) {
    *trust_out = RouteTrustState::kUntrusted;
    handle->index.reset();
    *token_out = nullptr;
    *dirty_out = nullptr;
    *capacity_val_out = 0;
    *capacity_out = 0;
    return Status::OK();
  }
  if (defer_index) {
    // Metadata-only fold: trust carries over, the table (and any funding)
    // waits for BuildInitialHandleState.
    *trust_out = post.trust_state;
    handle->index.reset();
    *token_out = nullptr;
    *dirty_out = nullptr;
    *capacity_val_out = 0;
    *capacity_out = 0;
    return Status::OK();
  }
  std::vector<std::pair<std::string, Handle>> ordered;
  ordered.reserve(image.size());
  for (const auto& item : image) {
    ordered.emplace_back(item.first, item.second);
  }
  std::sort(ordered.begin(), ordered.end(),
            [hash_seed](const std::pair<std::string, Handle>& a,
                        const std::pair<std::string, Handle>& b) {
              return Hash128LessKey(a.first, b.first, hash_seed);
            });
  std::vector<RouteHandleIndex::InsertFailure> failures;
  auto index = HandleStateManager::BuildHandleCuckoo(ordered, hash_seed,
                                                     capacity, &failures);
  std::shared_ptr<CapacityToken> token = index != nullptr
                                             ? ReserveHandleInitial(env, route, capacity)
                                             : nullptr;
  if (index == nullptr || token == nullptr) {
    *trust_out = RouteTrustState::kUntrusted;
    handle->index.reset();
    *token_out = nullptr;
    *dirty_out = nullptr;
    *capacity_val_out = 0;
    *capacity_out = 0;
    return Status::OK();
  }
  *trust_out = RouteTrustState::kAvailable;
  std::shared_ptr<DirtyBucketBitset> bitset =
      std::make_shared<DirtyBucketBitset>(index->bucket_count());
  if (old_state != nullptr && old_state->dirty_buckets != nullptr &&
      old_state->handle != nullptr && old_state->handle->index != nullptr &&
      old_state->handle->index->bucket_count() == index->bucket_count()) {
    for (uint64_t b = 0; b < index->bucket_count(); ++b) {
      if (old_state->dirty_buckets->Test(b)) bitset->Mark(b);
    }
  }
  for (const uint64_t b : post.new_dirty_buckets) {
    if (b < index->bucket_count()) bitset->Mark(b);
  }
  std::vector<std::pair<uint64_t, uint64_t>> pairs;
  pairs.reserve(failures.size());
  for (const auto& failure : failures) {
    pairs.emplace_back(failure.first_bucket, failure.second_bucket);
  }
  if (!pairs.empty()) {
    RouteApplyInfo dummy;
    *trust_out = MarkHandleDirtyAndTrust(pairs, bitset, &index, &token,
                                         &dummy);
  }
  if (*trust_out == RouteTrustState::kUntrusted) {
    handle->index.reset();
    *token_out = nullptr;
    *dirty_out = nullptr;
    *capacity_val_out = 0;
    *capacity_out = 0;
    return Status::OK();
  }
  if (bitset->PopCount() != 0) {
    *trust_out = RouteTrustState::kPartiallyUntrusted;
    *dirty_out = std::move(bitset);
  } else {
    *dirty_out = nullptr;
  }
  handle->index = std::move(index);
  handle->recorded_bucket_count = handle->index->bucket_count();
  *token_out = std::move(token);
  *capacity_val_out = capacity;
  *capacity_out = capacity;
  return Status::OK();
}

// One link of the bounded catch-up ring (mirrors the KSE path): the engine
// replays nodes newer than a rebuild's captured generation.
void AppendHandleRingDelta(const RouteState* old_state, uint64_t to_generation,
                           std::vector<RouteCuckooChange> changes,
                           RouteState* state) {
  auto node = std::make_shared<RouteDeltaNode>();
  node->changes = std::move(changes);
  node->to_generation = to_generation;
  auto chain = std::make_shared<RouteDeltaChain>();
  chain->nodes.push_back(std::move(node));
  if (old_state != nullptr && old_state->delta_tail != nullptr) {
    // Suffix-share the retained history (see
    // RouteStateManager::AppendRingDelta): at most kRouteDeltaRingMax - 1
    // older nodes by pointer copy; shared nodes are never mutated.
    const auto& prev = old_state->delta_tail->nodes;
    const size_t keep =
        std::min(prev.size(), static_cast<size_t>(kRouteDeltaRingMax - 1));
    chain->nodes.insert(chain->nodes.end(), prev.begin(),
                        prev.begin() + keep);
  }
  state->delta_tail = std::move(chain);
}

// A replay record whose base_generation does not match: the chain is
// broken. The canonical log survives, the route freezes (Untrusted, no
// table, poisoned) and the locator/refs/cursor carry over untouched.
void PublishHandleSkip(const RouteState* old_state, uint64_t route,
                       std::shared_ptr<const RouteState>* out) {
  (void)route;
  auto state = old_state != nullptr ? std::make_shared<RouteState>(*old_state)
                                    : std::make_shared<RouteState>();
  if (state->handle != nullptr) {
    auto handle = std::make_shared<RouteHandleState>(*state->handle);
    handle->index.reset();
    handle->replay_poisoned = true;
    if (handle->locator == nullptr) {
      handle->locator = std::make_shared<const LocatorDirectory>();
    }
    if (handle->refs == nullptr) {
      handle->refs = std::make_shared<const HandleRefTable>();
    }
    state->handle = std::move(handle);
  } else {
    auto handle = std::make_shared<RouteHandleState>();
    handle->locator = std::make_shared<const LocatorDirectory>();
    handle->refs = std::make_shared<const HandleRefTable>();
    handle->replay_poisoned = true;
    state->handle = std::move(handle);
  }
  state->generation += 1;
  state->trust_state = RouteTrustState::kUntrusted;
  state->dirty_buckets = nullptr;
  state->cuckoo_token = nullptr;
  state->cuckoo_capacity = 0;
  *out = std::move(state);
}

}  // namespace

// ---------------------------------------------------------------------------
// Live publications
// ---------------------------------------------------------------------------

Status HandleStateManager::ApplyFlush(
    const RouteState* old_state, std::vector<FlushSource> sources,
    std::vector<RouteTombstone> tombstones, uint64_t route,
    uint64_t watermark, std::shared_ptr<const RouteState>* out,
    HandleFlushPayload* payload, RouteApplyInfo* info) {
  if (out == nullptr || payload == nullptr) {
    return Status::InvalidArgument("handle flush: null out/payload");
  }
  RouteApplyInfo scratch;
  if (info == nullptr) info = &scratch;
  const RouteHandleState* old_handle =
      old_state != nullptr ? old_state->handle.get() : nullptr;
  if (old_handle != nullptr && old_handle->replay_poisoned) {
    // Frozen chain: never allocate onto an image the log cannot vouch for.
    return ApplyFlushFrozenLocked(old_state, old_handle, sources, tombstones,
                                  route, out, payload);
  }
  struct Allocation {
    Handle handle = kHandleNull;
    uint64_t file_number = 0;
    std::vector<std::string> keys;
  };
  const Handle cursor = old_handle != nullptr ? old_handle->next_handle : 1;
  for (const auto& source : sources) {
    if (source.file_number == 0) {
      return Status::InvalidArgument(
          "handle flush: source without a physical file (route " +
          std::to_string(route) + ")");
    }
  }
  if (!sources.empty() &&
      static_cast<uint64_t>(cursor) + sources.size() - 1 > kHandleMax) {
    // Namespace exhaustion: the engine rebases (dense reassignment) before
    // retrying. State stays untouched.
    return Status::Aborted("handle flush: handle namespace exhausted (route " +
                           std::to_string(route) + " cursor " +
                           std::to_string(cursor) + " sources " +
                           std::to_string(sources.size()) + ")");
  }
  std::vector<Allocation> allocations;
  allocations.reserve(sources.size());
  Handle next_handle = cursor;
  for (auto& source : sources) {
    Allocation allocation;
    allocation.handle = next_handle++;
    allocation.file_number = source.file_number;
    allocation.keys = std::move(source.keys);
    allocations.push_back(std::move(allocation));
  }

  // Same-batch duplicates (a rolled PreStage window may flush the same user
  // key twice through different slot files): the newest occurrence (first)
  // wins the handle; later copies would double-count refcounts and log
  // entries.
  {
    std::unordered_set<std::string> seen_keys;
    for (auto& allocation : allocations) {
      allocation.keys.erase(
          std::remove_if(allocation.keys.begin(), allocation.keys.end(),
                         [&seen_keys](const std::string& key) {
                           return !seen_keys.insert(key).second;
                         }),
          allocation.keys.end());
    }
  }

  // ---- canonical log: keys carry handles ----
  std::vector<RouteKeyEntry> log_inserts;
  std::vector<RouteCuckooChange> ring_changes;
  for (const auto& allocation : allocations) {
    for (const auto& key : allocation.keys) {
      log_inserts.push_back(RouteKeyEntry{key, allocation.handle});
      ring_changes.push_back(RouteCuckooChange{key, allocation.handle, false});
    }
  }
  std::shared_ptr<const RouteState> log_state;
  Status log_status = RouteStateManager::ApplyRecoveryDelta(
      old_state, log_inserts.empty() ? nullptr : &log_inserts, nullptr,
      tombstones.empty() ? nullptr : &tombstones, /*shift_delta=*/0, route,
      &log_state);
  if (!log_status.ok()) return log_status;
  auto state = std::make_shared<RouteState>(*log_state);
  // ApplyRecoveryDelta leaves a clean shell (generation/keys/tombstones/
  // shift only); the handle generation below fills trust, capacity, the
  // index, the locator and the refcounts.

  auto new_handle_state = std::make_shared<RouteHandleState>();
  new_handle_state->next_handle = next_handle;
  if (old_handle != nullptr) {
    new_handle_state->recorded_bucket_count =
        old_handle->recorded_bucket_count;
  }

  const bool had_index =
      old_handle != nullptr && old_handle->index != nullptr;
  if (old_state != nullptr && !had_index) {
    // Untrusted stays Untrusted through successful deltas; only a full
    // rebuild (or a rebase) returns a route to Available: the log_state
    // shell defaults to Available, so the carry-over must be explicit.
    state->trust_state = RouteTrustState::kUntrusted;
    state->cuckoo_token = nullptr;
    state->cuckoo_capacity = 0;
  }
  std::shared_ptr<CapacityToken> token =
      old_state != nullptr ? old_state->cuckoo_token : nullptr;
  uint64_t capacity =
      old_state != nullptr ? old_state->cuckoo_capacity : 0;

  if (!had_index && old_handle == nullptr) {
    // First touch: fund and build the initial table.
    capacity = env_.initial_capacity == 0 ? 65536 : env_.initial_capacity;
    token = ReserveHandleInitial(env_, route, capacity);
    if (token == nullptr) {
      // Shared budget exhausted: publish log + locator without an index;
      // the route stays Untrusted until the capacity monitor funds it.
      info->admission_denied = true;
      state->trust_state = RouteTrustState::kUntrusted;
      state->cuckoo_token = nullptr;
      state->cuckoo_capacity = 0;
    }
  }

  std::shared_ptr<RouteHandleIndex> index;
  if (state->trust_state != RouteTrustState::kUntrusted) {
    if (had_index) {
      index = old_handle->index->Clone();
      state->trust_state = old_state->trust_state;
      state->dirty_buckets = old_state->dirty_buckets;
    } else if (token != nullptr) {
      // Funded first touch: the table starts empty and this batch fills it.
      std::vector<std::pair<std::string, Handle>> empty;
      index = BuildHandleCuckoo(empty, hash_seed_, capacity, nullptr);
      if (index == nullptr) {
        info->admission_denied = true;
        state->trust_state = RouteTrustState::kUntrusted;
        token.reset();
        capacity = 0;
      } else {
        info->built_initial_table = true;
        state->trust_state = RouteTrustState::kAvailable;
      }
    }
  }

  // Locator + refcounts advance on every flush, with or without an index
  // (uniform allocation keeps key -> file truth across trust loss).
  std::shared_ptr<const LocatorDirectory> locator_base =
      old_handle != nullptr && old_handle->locator != nullptr
          ? old_handle->locator
          : std::make_shared<const LocatorDirectory>();
  std::shared_ptr<const HandleRefTable> refs_base =
      old_handle != nullptr && old_handle->refs != nullptr
          ? old_handle->refs
          : std::make_shared<const HandleRefTable>();
  LocatorDirectory locator = *locator_base;
  HandleRefTable refs = *refs_base;

  std::shared_ptr<const OwnerDirectory> owners_base;
  std::shared_ptr<const FileHandleDirectory> files_base;
  SeedWriterImages(old_state, old_handle, hash_seed_, &owners_base,
                   &files_base);
  if (old_handle != nullptr &&
      (owners_base == nullptr || files_base == nullptr)) {
    // A poisoned/legacy image cannot be guessed safely on the online path.
    // Ask the engine to take its explicit rebase path instead of performing a
    // hidden canonical-history walk here.
    return Status::Aborted(
        "handle flush: writer owner image unavailable; rebase required");
  }
  OwnerDirectory owners = owners_base != nullptr ? *owners_base : OwnerDirectory();
  FileHandleDirectory files =
      files_base != nullptr ? *files_base : FileHandleDirectory();

  // Buckets this publication newly marks dirty (Manifest payload + replay).
  std::vector<uint64_t> new_dirty_buckets;
  // Resolve ownership through the writer image.  This is a direct
  // identity/exact-key lookup and never walks the canonical history on the
  // online path.
  std::vector<KeyIdentity> batch_identities;
  std::vector<Handle> previous_handles;
  bool identity_collision = false;
  std::unordered_map<KeyIdentity, std::string, KeyIdentityHash>
      batch_identity_keys;
  batch_identities.reserve(log_inserts.size());
  previous_handles.reserve(log_inserts.size());
  for (const auto& allocation : allocations) {
    for (const auto& key : allocation.keys) {
      const KeyIdentity identity = IdentityOfHash(SlabHash(key, hash_seed_));
      batch_identities.push_back(identity);
      if (owners.HasCollision(identity, key)) identity_collision = true;
      auto batch_key = batch_identity_keys.emplace(identity, key);
      if (!batch_key.second && batch_key.first->second != key) {
        identity_collision = true;
      }
      const OwnerRecord* owner = owners.Lookup(identity, key);
      previous_handles.push_back(owner != nullptr ? owner->handle : kHandleNull);
    }
  }
  if (identity_collision) {
    // A collision in the exact owner image cannot be represented by the
    // reader Cuckoo's identity-only callback.  Keep the physical owner
    // truth, but publish this route Untrusted so fallback/rebase remains
    // authoritative instead of guessing an owner.
    state->trust_state = RouteTrustState::kUntrusted;
    state->dirty_buckets = nullptr;
    index.reset();
    token.reset();
    capacity = 0;
    info->became_untrusted = true;
  } else if (index != nullptr && !allocations.empty()) {
    std::function<bool(const std::string&, Handle*)> is_live =
        [&owners](const std::string& identity, Handle* handle) {
          KeyIdentity id;
          if (!IdentityOfString(identity, &id)) return false;
          return owners.LookupIdentity(id, handle);
        };
    std::vector<RouteHandleIndex::Change> changes;
    changes.reserve(log_inserts.size());
    for (const auto& allocation : allocations) {
      for (const auto& key : allocation.keys) {
        changes.push_back(
            RouteHandleIndex::Change{key, allocation.handle, false});
      }
    }
    std::vector<RouteHandleIndex::InsertFailure> failures;
    std::vector<CollisionGroupId> pendings;
    RouteHandleIndex::ApplyContext ctx;
    ctx.failures = &failures;
    ctx.pending_discovered = &pendings;
    ctx.is_live = &is_live;
    Status s = index->Apply(changes, &ctx);
    if (!s.ok()) {
      // Unattributable failure: the whole route loses trust.
      state->trust_state = RouteTrustState::kUntrusted;
      index.reset();
      token.reset();
      capacity = 0;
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
        pairs.emplace_back(group.low_bucket, group.high_bucket);
      }
      new_dirty_buckets.reserve(pairs.size() * 2);
      for (const auto& pair : pairs) {
        new_dirty_buckets.push_back(pair.first);
        new_dirty_buckets.push_back(pair.second);
      }
      std::sort(new_dirty_buckets.begin(), new_dirty_buckets.end());
      new_dirty_buckets.erase(
          std::unique(new_dirty_buckets.begin(), new_dirty_buckets.end()),
          new_dirty_buckets.end());
      auto bitset = HandleDirtySetFor(old_state, index.get());
      std::shared_ptr<RouteHandleIndex> shared_index = std::move(index);
      state->trust_state =
          MarkHandleDirtyAndTrust(pairs, bitset, &shared_index, &token, info);
      if (state->trust_state == RouteTrustState::kUntrusted) {
        state->cuckoo_token = nullptr;
        state->cuckoo_capacity = 0;
        state->dirty_buckets = nullptr;
        index.reset();
        token.reset();
        capacity = 0;
      } else {
        state->dirty_buckets = std::move(bitset);
        new_handle_state->index = std::move(shared_index);
      }
    } else {
      new_handle_state->index = std::move(index);
    }
  } else if (index != nullptr) {
    // Key-less publication (tombstone-only or file-less route): the funded
    // table carries over unchanged.
    new_handle_state->index = std::move(index);
  }
  if (new_handle_state->index != nullptr) {
    // Geometry memory stays in sync with the resident table: every payload
    // writer (and the replay checker) must observe a single lineage, so a
    // freshly built table updates the recorded count here.
    new_handle_state->recorded_bucket_count =
        new_handle_state->index->bucket_count();
  }
  state->cuckoo_token = token;
  state->cuckoo_capacity = capacity;

  if (!allocations.empty()) {
    std::vector<HandleRemap> remaps;
    std::vector<Handle> inc;
    std::vector<Handle> dec;
    remaps.reserve(allocations.size());
    for (const auto& allocation : allocations) {
      remaps.push_back(
          HandleRemap{allocation.handle, allocation.file_number, false});
      for (size_t i = 0; i < allocation.keys.size(); ++i) {
        inc.push_back(allocation.handle);
      }
    }
    dec.reserve(previous_handles.size());
    for (Handle prev : previous_handles) {
      if (prev != kHandleNull) dec.push_back(prev);
    }
    LocatorDirectory next_locator;
    Status s = locator.ExtendAndRemap(next_handle - 1, remaps,
                                      state->generation, &next_locator);
    if (!s.ok()) return s;
    locator = std::move(next_locator);
    HandleRefTable next_refs;
    s = refs.ApplyBatch(next_handle - 1, inc, dec, &next_refs);
    if (!s.ok()) return s;
    refs = std::move(next_refs);
  }
  new_handle_state->locator =
      std::make_shared<const LocatorDirectory>(std::move(locator));
  new_handle_state->refs =
      std::make_shared<const HandleRefTable>(std::move(refs));
  // Advance writer-only owner and reverse images from the same allocation
  // facts.  A logical enter replaces the current owner for an exact key;
  // stale reverse entries are pruned only when no owner still references the
  // old handle/file pair, so a handle shared by many keys remains visible.
  if (!allocations.empty() || owners_base != nullptr) {
    std::vector<OwnerRecord> owner_enters;
    owner_enters.reserve(log_inserts.size());
    for (const auto& allocation : allocations) {
      for (const auto& key : allocation.keys) {
        owner_enters.push_back(OwnerRecord{
            IdentityOfHash(SlabHash(key, hash_seed_)), key, allocation.handle,
            allocation.file_number, state->generation});
      }
    }
    OwnerDirectory next_owners;
    Status owner_status = owners.Apply(owner_enters, {}, {}, &next_owners);
    if (!owner_status.ok()) return owner_status;
    std::vector<FileHandleChange> file_changes;
    std::set<std::pair<uint64_t, Handle>> old_pairs;
    for (size_t i = 0; i < previous_handles.size(); ++i) {
      const Handle prev = previous_handles[i];
      if (prev == kHandleNull) continue;
      const OwnerRecord* previous =
          owners.Lookup(batch_identities[i], log_inserts[i].key);
      if (previous != nullptr && previous->file_number != 0) {
        old_pairs.emplace(previous->file_number, prev);
      }
    }
    for (const auto& pair : old_pairs) {
      std::vector<std::string> still_live;
      next_owners.CollectByHandle(pair.second, pair.first, &still_live);
      if (still_live.empty()) {
        file_changes.push_back(FileHandleChange{pair.first, pair.second,
                                                false});
      }
    }
    for (const auto& allocation : allocations) {
      if (allocation.keys.empty()) continue;
      file_changes.push_back(
          FileHandleChange{allocation.file_number, allocation.handle, true});
    }
    FileHandleDirectory next_files;
    Status file_status = files.Apply(file_changes, &next_files);
    if (!file_status.ok()) return file_status;
    owners = std::move(next_owners);
    files = std::move(next_files);
  }
  new_handle_state->owners =
      std::make_shared<const OwnerDirectory>(std::move(owners));
  new_handle_state->file_handles =
      std::make_shared<const FileHandleDirectory>(std::move(files));
    // Carry the add-only live gate: the batch identities join the carried
  // segments (or heal the gate from the oracle's full image when it
  // rebuilt one). Tombstone-only publications carry the gate unchanged;
  // deletes only ever leave stale bits, which is the safe direction.
  {
    const std::vector<std::shared_ptr<const RouteLiveBloom>> kNoBloom;
    const auto& src_bloom =
        old_handle != nullptr ? old_handle->live_bloom : kNoBloom;
    const uint64_t src_adds =
        old_handle != nullptr ? old_handle->live_bloom_adds : 0;
    if (!batch_identities.empty()) {
      RouteLiveBloomAddBatch(src_bloom, src_adds,
                             /*is_fresh_route=*/old_handle == nullptr,
                             batch_identities,
                             &new_handle_state->live_bloom,
                             &new_handle_state->live_bloom_adds);
    } else if (old_handle != nullptr) {
      new_handle_state->live_bloom = src_bloom;
      new_handle_state->live_bloom_adds = src_adds;
    }
  }
  state->handle = std::move(new_handle_state);

  // Manifest payload: allocations ascend by construction; keys sort into
  // hash128 order.
  payload->route = route;
  payload->base_generation = state->generation - 1;
  payload->allocations.reserve(allocations.size());
  for (const auto& allocation : allocations) {
    HandleAllocRecord record;
    record.handle = allocation.handle;
    record.file_number = allocation.file_number;
    payload->allocations.push_back(record);
  }
  payload->key_updates.reserve(log_inserts.size());
  for (const auto& entry : log_inserts) {
    HandleKeyUpdate update;
    update.key = entry.key;
    update.handle = static_cast<Handle>(entry.kse);
    payload->key_updates.push_back(std::move(update));
  }
  SortKeyUpdates(&payload->key_updates, hash_seed_);
  payload->tombstones = std::move(tombstones);
  payload->new_dirty_buckets = std::move(new_dirty_buckets);
  payload->trust_state = state->trust_state;
  // Checker formula (see ApplyRecordedScatter): the resident table wins,
  // otherwise the recorded geometry. A null index never means zero buckets.
  payload->bucket_count = state->handle->index != nullptr
                              ? state->handle->index->bucket_count()
                              : state->handle->recorded_bucket_count;
  payload->cuckoo_capacity = state->cuckoo_capacity;
  payload->checksum = 0;  // wire field, filled by EncodeRecords

  AppendHandleRingDelta(old_state, state->generation, std::move(ring_changes),
                        state.get());
  (void)watermark;
  *out = std::move(state);
  return Status::OK();
}

Status HandleStateManager::ApplyFlushFrozenLocked(
    const RouteState* old_state, const RouteHandleState* old_handle,
    const std::vector<FlushSource>& sources,
    const std::vector<RouteTombstone>& tombstones, uint64_t route,
    std::shared_ptr<const RouteState>* out, HandleFlushPayload* payload) {
  // Frozen chain (replay skipped a record): log-only publication. Keys
  // carry the null handle, the locator and cursor do not move, and no
  // table is ever built from this log (BuildInitialHandleState and the
  // monitor refuse poisoned routes). RebaseRoute re-resolves every key
  // against the physical files and heals the route; until then all reads
  // take the correct fallback path.
  std::vector<RouteKeyEntry> frozen_inserts;
  std::vector<RouteCuckooChange> frozen_ring;
  for (const auto& source : sources) {
    for (const auto& key : source.keys) {
      frozen_inserts.push_back(RouteKeyEntry{key, 0});
      frozen_ring.push_back(RouteCuckooChange{key, 0, false});
    }
  }
  std::shared_ptr<const RouteState> log_state;
  Status log_status = RouteStateManager::ApplyRecoveryDelta(
      old_state, frozen_inserts.empty() ? nullptr : &frozen_inserts, nullptr,
      tombstones.empty() ? nullptr : &tombstones, /*shift_delta=*/0, route,
      &log_state);
  if (!log_status.ok()) return log_status;
  auto state = std::make_shared<RouteState>(*log_state);
  auto frozen =
      old_handle != nullptr ? std::make_shared<RouteHandleState>(*old_handle)
                            : std::make_shared<RouteHandleState>();
  if (old_handle != nullptr && !sources.empty()) {
    // The frozen log still grows the live set: the carried gate must learn
    // the batch identities (add-only stays the safe direction).
    std::vector<KeyIdentity> gate_ids;
    gate_ids.reserve(frozen_inserts.size());
    for (const auto& entry : frozen_inserts) {
      gate_ids.push_back(IdentityOfHash(SlabHash(entry.key, hash_seed_)));
    }
    RouteLiveBloomAddBatch(frozen->live_bloom, frozen->live_bloom_adds,
                           /*is_fresh_route=*/false, gate_ids,
                           &frozen->live_bloom, &frozen->live_bloom_adds);
  }
  if (frozen->locator == nullptr) {
    frozen->locator = std::make_shared<const LocatorDirectory>();
  }
  if (frozen->refs == nullptr) {
    frozen->refs = std::make_shared<const HandleRefTable>();
  }
  frozen->index.reset();
  frozen->replay_poisoned = true;
  state->handle = std::move(frozen);
  state->trust_state = RouteTrustState::kUntrusted;
  state->dirty_buckets = nullptr;
  state->cuckoo_token = nullptr;
  state->cuckoo_capacity = 0;
  payload->route = route;
  payload->base_generation = state->generation - 1;
  payload->allocations.clear();
  payload->key_updates.clear();
  payload->key_updates.reserve(frozen_inserts.size());
  for (const auto& entry : frozen_inserts) {
    payload->key_updates.push_back(HandleKeyUpdate{entry.key, kHandleNull});
  }
  SortKeyUpdates(&payload->key_updates, hash_seed_);
  payload->tombstones = tombstones;
  payload->new_dirty_buckets.clear();
  payload->trust_state = RouteTrustState::kUntrusted;
  payload->bucket_count = 0;
  payload->cuckoo_capacity = 0;
  payload->checksum = 0;
  AppendHandleRingDelta(old_state, state->generation, std::move(frozen_ring),
                        state.get());
  *out = std::move(state);
  return Status::OK();
}

Status HandleStateManager::ApplyFlushFrozen(
    const RouteState* old_state, const std::vector<FlushSource>& sources,
    const std::vector<RouteTombstone>& tombstones, uint64_t route,
    std::shared_ptr<const RouteState>* out, HandleFlushPayload* payload) {
  if (out == nullptr || payload == nullptr) {
    return Status::InvalidArgument("handle frozen flush: null out/payload");
  }
  const RouteHandleState* old_handle =
      old_state != nullptr ? old_state->handle.get() : nullptr;
  return ApplyFlushFrozenLocked(old_state, old_handle, sources, tombstones,
                                route, out, payload);
}

Status HandleStateManager::ApplyScatterRemap(
    const RouteState* old_state, std::vector<HandleRemap> remaps,
    uint64_t route, uint64_t watermark,
    std::shared_ptr<const RouteState>* out, HandleScatterPayload* payload) {
  if (out == nullptr || payload == nullptr) {
    return Status::InvalidArgument("handle scatter: null out/payload");
  }
  std::sort(remaps.begin(), remaps.end(),
            [](const HandleRemap& a, const HandleRemap& b) {
              return a.handle < b.handle;
            });

  std::shared_ptr<const RouteState> log_state;
  Status log_status = RouteStateManager::ApplyRecoveryDelta(
      old_state, nullptr, nullptr, nullptr, /*shift_delta=*/0, route,
      &log_state);
  if (!log_status.ok()) return log_status;
  auto state = std::make_shared<RouteState>(*log_state);
  // Scatter preserves trust, dirt, capacity and the index: carry the
  // generation's accounting over untouched (ApplyRecoveryDelta returns a
  // clean shell).
  if (old_state != nullptr) {
    state->trust_state = old_state->trust_state;
    state->dirty_buckets = old_state->dirty_buckets;
    state->cuckoo_token = old_state->cuckoo_token;
    state->cuckoo_capacity = old_state->cuckoo_capacity;
  }

  const RouteHandleState* old_handle =
      old_state != nullptr ? old_state->handle.get() : nullptr;
  if (old_handle == nullptr || old_handle->locator == nullptr) {
    return Status::Corruption("handle scatter: route without a locator");
  }
  auto new_handle_state = std::make_shared<RouteHandleState>(*old_handle);
  new_handle_state->recorded_bucket_count = old_handle->recorded_bucket_count;
  LocatorDirectory next_locator;
  Status s = old_handle->locator->ApplyRemap(remaps, state->generation,
                                             &next_locator);
  if (!s.ok()) return s;
  new_handle_state->locator =
      std::make_shared<const LocatorDirectory>(std::move(next_locator));
  // Physical scatter remaps update only writer owner/reverse images.  The
  // Cuckoo payload and refcounts remain untouched.
  if (old_handle->owners == nullptr || old_handle->file_handles == nullptr) {
    return Status::Aborted(
        "handle scatter: writer owner image unavailable; rebase required");
  }
  {
    std::vector<OwnerRelocate> relocates;
    std::vector<FileHandleChange> changes;
    relocates.reserve(remaps.size());
    changes.reserve(remaps.size() * 2);
    for (const auto& remap : remaps) {
      const HandleLocatorEntry& old_loc = old_handle->locator->Get(remap.handle);
      if (old_loc.state != HandleLocatorState::kFile ||
          old_loc.file_number == 0) {
        continue;
      }
      const uint64_t target = remap.empty ? 0 : remap.file_number;
      relocates.push_back(
          OwnerRelocate{remap.handle, old_loc.file_number, target});
      changes.push_back(
          FileHandleChange{old_loc.file_number, remap.handle, false});
      if (target != 0) {
        changes.push_back(FileHandleChange{target, remap.handle, true});
      }
    }
    OwnerDirectory next_owners;
    Status os = old_handle->owners->Apply({}, {}, relocates, &next_owners);
    if (!os.ok()) return os;
    FileHandleDirectory next_files;
    Status fs = old_handle->file_handles->Apply(changes, &next_files);
    if (!fs.ok()) return fs;
    new_handle_state->owners =
        std::make_shared<const OwnerDirectory>(std::move(next_owners));
    new_handle_state->file_handles =
        std::make_shared<const FileHandleDirectory>(std::move(next_files));
  }
  state->handle = std::move(new_handle_state);

  payload->route = route;
  payload->base_generation = state->generation - 1;
  payload->remaps.reserve(remaps.size());
  for (const auto& remap : remaps) {
    HandleRemapRecord record;
    record.handle = remap.handle;
    record.file_number = remap.file_number;
    record.empty = remap.empty;
    payload->remaps.push_back(record);
  }
  payload->new_dirty_buckets.clear();
  payload->trust_state = state->trust_state;
  payload->bucket_count =
      state->handle->index != nullptr
          ? state->handle->index->bucket_count()
          : old_handle->recorded_bucket_count;
  payload->checksum = 0;  // wire field, filled by EncodeRecords

  AppendHandleRingDelta(old_state, state->generation, {}, state.get());
  (void)watermark;
  *out = std::move(state);
  return Status::OK();
}

Status HandleStateManager::ApplySink(const RouteState* old_state,
                                     const std::vector<std::string>& delete_keys,
                                     uint64_t shift_delta, uint64_t route,
                                     uint64_t watermark,
                                     std::shared_ptr<const RouteState>* out,
                                     HandleSinkPayload* payload,
                                     RouteApplyInfo* info,
                                     const std::set<uint64_t>* consumed_files) {
  if (out == nullptr || payload == nullptr) {
    return Status::InvalidArgument("handle sink: null out/payload");
  }
  RouteApplyInfo scratch;
  if (info == nullptr) info = &scratch;
  const RouteHandleState* old_handle =
      old_state != nullptr ? old_state->handle.get() : nullptr;

  // Deduplicate exact keys.  Identity collisions remain explicit in the
  // owner vector and must never cause one unrelated key's delete to vanish.
  std::vector<std::string> unique_deletes;
  {
    std::unordered_set<std::string> seen;
    unique_deletes.reserve(delete_keys.size());
    for (const auto& key : delete_keys) {
      if (seen.insert(key).second) unique_deletes.push_back(key);
    }
  }

  std::shared_ptr<const OwnerDirectory> owners_base;
  std::shared_ptr<const FileHandleDirectory> files_base;
  SeedWriterImages(old_state, old_handle, hash_seed_, &owners_base,
                   &files_base);
  if (old_handle != nullptr &&
      (owners_base == nullptr || files_base == nullptr)) {
    if (!old_handle->replay_poisoned) {
      return Status::Aborted(
          "handle sink: writer owner image unavailable; rebase required");
    }
    owners_base = std::make_shared<const OwnerDirectory>();
    files_base = std::make_shared<const FileHandleDirectory>();
  }
  OwnerDirectory owners =
      owners_base != nullptr ? *owners_base : OwnerDirectory();
  std::vector<KeyIdentity> delete_ids;
  bool identity_collision = false;
  std::unordered_map<KeyIdentity, std::string, KeyIdentityHash>
      delete_identity_keys;
  if (!unique_deletes.empty()) {
    delete_ids.reserve(unique_deletes.size());
    for (const auto& key : unique_deletes) {
      const SlabKeyHash h = SlabHash(key, hash_seed_);
      const KeyIdentity id = IdentityOfHash(h);
      auto known = delete_identity_keys.emplace(id, key);
      if (!known.second && known.first->second != key) {
        identity_collision = true;
      }
      if (owners.HasCollision(id, key)) identity_collision = true;
      delete_ids.push_back(id);
      (void)h;
    }
  }
  // Staleness filter for worker-precomputed listings (section 7.3): a key
  // whose CURRENT handle resolves to a live file outside the consumed set
  // was re-written by a racing flush after the listing and must survive.
  // Unresolvable keys (null handle, missing/short locator) keep today's
  // behavior and are applied: only a positively-surviving key is skipped.
  // Fresh install-time listings never trip this (same-state predicate);
  // replay passes consumed_files == nullptr (verbatim).
  std::vector<std::string> applied_deletes;
  // Identity carried alongside each applied delete: the filter index i
  // aligns with delete_ids, so downstream lookups reuse the hash computed
  // once above instead of rehashing every key.
  std::vector<KeyIdentity> applied_ids;
  {
    applied_deletes.reserve(unique_deletes.size());
    applied_ids.reserve(unique_deletes.size());
    const LocatorDirectory* locator =
        old_handle != nullptr ? old_handle->locator.get() : nullptr;
    for (size_t i = 0; i < unique_deletes.size(); ++i) {
      bool survives = false;
      const OwnerRecord* owner = owners.Lookup(delete_ids[i], unique_deletes[i]);
      if (consumed_files != nullptr && locator != nullptr && owner != nullptr) {
        if (owner->handle != kHandleNull && owner->handle <= locator->size()) {
          const HandleLocatorEntry& le = locator->Get(owner->handle);
          if (le.state == HandleLocatorState::kFile &&
              consumed_files->count(le.file_number) == 0) {
            survives = true;
          }
        }
      }
      if (!survives) {
        applied_ids.push_back(delete_ids[i]);
        applied_deletes.push_back(std::move(unique_deletes[i]));
      }
    }
  }

  std::shared_ptr<const RouteState> log_state;
  Status log_status = RouteStateManager::ApplyRecoveryDelta(
      old_state, nullptr,
      applied_deletes.empty() ? nullptr : &applied_deletes, nullptr, shift_delta,
      route, &log_state);
  if (!log_status.ok()) return log_status;
  auto state = std::make_shared<RouteState>(*log_state);

  auto new_handle_state = std::make_shared<RouteHandleState>();
  new_handle_state->next_handle =
      old_handle != nullptr ? old_handle->next_handle : 1;
  if (old_handle != nullptr) {
    new_handle_state->recorded_bucket_count =
        old_handle->recorded_bucket_count;
  }

  if (old_handle != nullptr && old_handle->replay_poisoned) {
    // Frozen chain: the deletions and the shift are safe canonical-log
    // history; the locator/refs/retire machinery stays out of the picture.
    auto frozen = std::make_shared<RouteHandleState>(*old_handle);
    frozen->index.reset();
    frozen->replay_poisoned = true;
    state->handle = std::move(frozen);
    state->trust_state = RouteTrustState::kUntrusted;
    state->dirty_buckets = nullptr;
    state->cuckoo_token = nullptr;
    state->cuckoo_capacity = 0;
    payload->route = route;
    payload->base_generation = state->generation - 1;
    payload->deleted_keys = applied_deletes;
    SortDeletedKeys(&payload->deleted_keys, hash_seed_);
    payload->retired_handles.clear();
    payload->new_dirty_buckets.clear();
    payload->trust_state = RouteTrustState::kUntrusted;
    payload->bucket_count = 0;
    payload->cuckoo_capacity = 0;
    payload->sink_shift_delta = shift_delta;
    payload->checksum = 0;
    std::vector<RouteCuckooChange> frozen_ring;
    for (const auto& key : applied_deletes) {
      frozen_ring.push_back(RouteCuckooChange{key, 0, true});
    }
    AppendHandleRingDelta(old_state, state->generation,
                          std::move(frozen_ring), state.get());
    (void)watermark;
    *out = std::move(state);
    return Status::OK();
  }

  std::vector<RouteCuckooChange> ring_changes;
  std::vector<Handle> dec;
  uint64_t deleted_live = 0;

  // Delete decs + ring over the APPLIED set, reusing the writer owner image.
  {
    dec.reserve(applied_deletes.size());
    for (size_t i = 0; i < applied_deletes.size(); ++i) {
      const OwnerRecord* owner =
          owners.Lookup(applied_ids[i], applied_deletes[i]);
      if (owner != nullptr && owner->handle != kHandleNull) {
        ++deleted_live;
        dec.push_back(owner->handle);
      }
      ring_changes.push_back(RouteCuckooChange{applied_deletes[i], 0, true});
    }
  }
  if (identity_collision) {
    state->trust_state = RouteTrustState::kUntrusted;
    state->cuckoo_token = nullptr;
    state->cuckoo_capacity = 0;
    state->dirty_buckets = nullptr;
    info->became_untrusted = true;
  } else if (old_handle != nullptr && old_handle->index != nullptr &&
      !applied_deletes.empty()) {
    std::function<bool(const std::string&, Handle*)> is_live =
        [&owners](const std::string& identity, Handle* handle) {
          KeyIdentity id;
          if (!IdentityOfString(identity, &id)) return false;
          return owners.LookupIdentity(id, handle);
        };
    auto index = old_handle->index->Clone();
    std::vector<RouteHandleIndex::Change> changes;
    changes.reserve(applied_deletes.size());
    for (const auto& key : applied_deletes) {
      changes.push_back(RouteHandleIndex::Change{key, kHandleNull, true});
    }
    RouteHandleIndex::ApplyContext ctx;
    ctx.is_live = &is_live;
    Status s = index->Apply(changes, &ctx);
    if (!s.ok()) {
      s.PermitUncheckedError();
      state->trust_state = RouteTrustState::kUntrusted;
      index.reset();
      state->cuckoo_token = nullptr;
      state->cuckoo_capacity = 0;
      state->dirty_buckets = nullptr;
      info->became_untrusted = true;
    } else {
      new_handle_state->index = std::move(index);
      state->trust_state = old_state->trust_state;
      state->dirty_buckets = old_state->dirty_buckets;
      state->cuckoo_token = old_state->cuckoo_token;
      state->cuckoo_capacity = old_state->cuckoo_capacity;
    }
  } else if (old_handle != nullptr && old_handle->index != nullptr) {
    // Delete-less sink (drained-handle retire only): the resident table
    // carries over untouched, with trust, dirt, token and capacity. (The
    // branch above only runs when deletes exist; without this arm a
    // retire-only publication would silently drop a healthy index while
    // reporting Available.)
    new_handle_state->index = old_handle->index;
    state->trust_state = old_state->trust_state;
    state->dirty_buckets = old_state->dirty_buckets;
    state->cuckoo_token = old_state->cuckoo_token;
    state->cuckoo_capacity = old_state->cuckoo_capacity;
  } else {
    // No resident table: trust and geometry carry over untouched.
    if (old_state != nullptr) {
      state->trust_state = old_state->trust_state;
      state->dirty_buckets = old_state->dirty_buckets;
      state->cuckoo_token = old_state->cuckoo_token;
      state->cuckoo_capacity = old_state->cuckoo_capacity;
    } else {
      state->trust_state = RouteTrustState::kAvailable;
    }
  }
  info->sink_deleted_live_entries = deleted_live;

  std::vector<Handle> retired;
  // Scan unconditionally: earlier publications may already have drained
  // handles to zero (key moves), and a sink publication is the lazy point
  // where such handles retire. The Manifest replay recomputes the same set
  // from the folded refcounts, so an empty dec batch still validates.
  if (old_handle != nullptr && old_handle->refs != nullptr &&
      old_handle->locator != nullptr) {
    HandleRefTable next_refs;
    Status s = old_handle->refs->ApplyBatch(
        std::max(static_cast<uint32_t>(old_handle->refs->size()),
                 old_handle->locator->size()),
        {}, dec, &next_refs);
    if (!s.ok()) return s;
    new_handle_state->refs =
        std::make_shared<const HandleRefTable>(std::move(next_refs));
    const LocatorDirectory& base_locator = *old_handle->locator;
    std::vector<Handle> drained;
    for (Handle h = 1; h <= base_locator.size(); ++h) {
      const HandleLocatorEntry& entry = base_locator.Get(h);
      if (entry.state == HandleLocatorState::kFile ||
          entry.state == HandleLocatorState::kEmpty) {
        bool should_retire = false;
        // Retire if refcount drops to zero
        if (new_handle_state->refs->Get(h) == 0) {
          should_retire = true;
        }
        // Also retire if handle points to a consumed file, even if refcount > 0
        if (consumed_files != nullptr && entry.state == HandleLocatorState::kFile &&
            consumed_files->count(entry.file_number) > 0) {
          should_retire = true;
        }
        if (should_retire) {
          // Handles already retired by an earlier publication are kRetired,
          // not kFile/kEmpty, so only newly drained ones surface here.
          drained.push_back(h);
        }
      }
    }
    if (!drained.empty()) {
      LocatorDirectory next_locator;
      s = base_locator.Retire(drained, state->generation, &next_locator);
      if (!s.ok()) return s;
      new_handle_state->locator =
          std::make_shared<const LocatorDirectory>(std::move(next_locator));
      retired = std::move(drained);
    } else {
      new_handle_state->locator = old_handle->locator;
    }
  } else if (old_handle != nullptr) {
    new_handle_state->locator = old_handle->locator;
    new_handle_state->refs = old_handle->refs;
  }
  if (new_handle_state->index != nullptr) {
    // A cloned resident table carries its geometry into the recorded count
    // (same single-lineage rule as the flush path).
    new_handle_state->recorded_bucket_count =
        new_handle_state->index->bucket_count();
  }
  if (old_handle != nullptr) {
    // Deletes only leave stale bits (safe direction): carry the gate.
    new_handle_state->live_bloom = old_handle->live_bloom;
    new_handle_state->live_bloom_adds = old_handle->live_bloom_adds;
  }
  // Apply conditional owner exits and reverse-file cleanup from the same
  // delete/retire facts.  An expected-file mismatch is a no-op, which makes
  // racing flushes safe without consulting canonical history.
  if (owners_base != nullptr) {
    std::vector<OwnerExit> exits;
    exits.reserve(applied_deletes.size());
    for (size_t i = 0; i < applied_deletes.size(); ++i) {
      const OwnerRecord* owner =
          owners.Lookup(applied_ids[i], applied_deletes[i]);
      if (owner == nullptr) continue;
      exits.push_back(OwnerExit{applied_ids[i], applied_deletes[i],
                                owner->handle, owner->file_number});
    }
    OwnerDirectory next_owners;
    Status os = owners.Apply({}, exits, {}, &next_owners);
    if (!os.ok()) return os;
    FileHandleDirectory files =
        files_base != nullptr ? *files_base : FileHandleDirectory();
    std::vector<FileHandleChange> changes;
    for (const auto& exit : exits) {
      std::vector<std::string> remain;
      next_owners.CollectByHandle(exit.expected_handle, exit.expected_file,
                                  &remain);
      if (remain.empty()) {
        changes.push_back(FileHandleChange{exit.expected_file,
                                           exit.expected_handle, false});
      }
    }
    for (Handle h : retired) {
      const HandleLocatorEntry& loc = old_handle->locator->Get(h);
      if (loc.state == HandleLocatorState::kFile && loc.file_number != 0) {
        changes.push_back(FileHandleChange{loc.file_number, h, false});
      }
    }
    FileHandleDirectory next_files;
    Status fs = files.Apply(changes, &next_files);
    if (!fs.ok()) return fs;
    new_handle_state->owners =
        std::make_shared<const OwnerDirectory>(std::move(next_owners));
    new_handle_state->file_handles =
        std::make_shared<const FileHandleDirectory>(std::move(next_files));
  }
  state->handle = std::move(new_handle_state);

  payload->route = route;
  payload->base_generation = state->generation - 1;
  payload->deleted_keys = std::move(applied_deletes);
  SortDeletedKeys(&payload->deleted_keys, hash_seed_);
  payload->retired_handles = std::move(retired);
  payload->sink_shift_delta = shift_delta;
  payload->trust_state = state->trust_state;
  // Checker formula (see ApplyRecordedScatter): the resident table wins,
  // otherwise the recorded geometry. An index-less sink (e.g. no resident
  // table while trust carries over) must not reset the geometry to zero.
  payload->bucket_count = state->handle->index != nullptr
                              ? state->handle->index->bucket_count()
                              : state->handle->recorded_bucket_count;
  payload->cuckoo_capacity = state->cuckoo_capacity;
  payload->new_dirty_buckets.clear();
  payload->checksum = 0;  // wire field, filled by EncodeRecords

  // Shrink hint (docs section 7): only a successfully published sink that
  // deleted live entries from the resident index creates one; the monitor
  // re-validates every capacity condition against a fresh snapshot.
  if (state->trust_state == RouteTrustState::kAvailable &&
      state->handle != nullptr && state->handle->index != nullptr &&
      deleted_live > 0) {
    const uint64_t pre_live = old_handle != nullptr &&
                                      old_handle->index != nullptr
                                  ? old_handle->index->NumEntries()
                                  : 0;
    const uint64_t post_sink_live =
        pre_live > deleted_live ? pre_live - deleted_live : 0;
    info->shrink_hint_created = true;
    info->shrink_hint = ShrinkHint{route, state->generation,
                                   state->cuckoo_capacity, post_sink_live,
                                   deleted_live};
  }

  AppendHandleRingDelta(old_state, state->generation, std::move(ring_changes),
                        state.get());
  (void)watermark;
  *out = std::move(state);
  return Status::OK();
}

// ---------------------------------------------------------------------------
// Manifest replay (verbatim, generation-validated)
// ---------------------------------------------------------------------------

Status HandleStateManager::ApplyRecordedFlush(
    const RouteState* old_state, const HandleFlushPayload& payload,
    const std::set<uint64_t>& live_files, uint64_t route,
    uint64_t min_capacity, std::shared_ptr<const RouteState>* out,
    uint64_t* capacity_out, bool defer_index) {
  (void)live_files;
  if (out == nullptr || capacity_out == nullptr) {
    return Status::InvalidArgument("handle replay: null out/capacity_out");
  }
  *capacity_out = 0;
  const uint64_t current = old_state != nullptr ? old_state->generation : 0;
  if (payload.base_generation != current) {
    PublishHandleSkip(old_state, route, out);
    return Status::OK();
  }
  const RouteHandleState* old_handle =
      old_state != nullptr ? old_state->handle.get() : nullptr;
  if (old_handle != nullptr && old_handle->replay_poisoned) {
    // The chain is already broken: fold this record into the canonical log
    // with null handles only; the route stays frozen until a rebase heals
    // it (mirrors the live ApplyFlush frozen branch).
    std::vector<RouteKeyEntry> inserts;
    std::vector<RouteCuckooChange> ring;
    for (const auto& update : payload.key_updates) {
      inserts.push_back(RouteKeyEntry{update.key, 0});
      ring.push_back(RouteCuckooChange{update.key, 0, false});
    }
    std::shared_ptr<const RouteState> log_state;
    Status log_status = RouteStateManager::ApplyRecoveryDelta(
        old_state, inserts.empty() ? nullptr : &inserts, nullptr,
        payload.tombstones.empty() ? nullptr : &payload.tombstones,
        /*shift_delta=*/0, route, &log_state);
    if (!log_status.ok()) return log_status;
    auto state = std::make_shared<RouteState>(*log_state);
      auto frozen = std::make_shared<RouteHandleState>(*old_handle);
    frozen->index.reset();
    frozen->replay_poisoned = true;
    state->handle = std::move(frozen);
    state->trust_state = RouteTrustState::kUntrusted;
    state->dirty_buckets = nullptr;
    state->cuckoo_token = nullptr;
    state->cuckoo_capacity = 0;
    AppendHandleRingDelta(old_state, state->generation, std::move(ring),
                          state.get());
    *out = std::move(state);
    return Status::OK();
  }

  // The dense cursor chain is the replayable invariant: every allocation
  // must continue the allocator exactly where the previous publication left
  // it. A PreStage flush allocation may name a slot file that a scatter in
  // the same batch consumed: it never enters the partition index and lives
  // only transiently, so only non-zero-ness is required here (locator
  // truth is validated where it is consumed).
  Handle cursor = old_handle != nullptr ? old_handle->next_handle : 1;
  for (const auto& allocation : payload.allocations) {
    if (allocation.handle != cursor) {
      return Status::Corruption("handle replay: flush handle cursor broken");
    }
    if (allocation.file_number == 0) {
      return Status::Corruption(
          "handle replay: flush allocation without a file (route " +
          std::to_string(route) + " gen " +
          std::to_string(payload.base_generation) + " handle " +
          std::to_string(allocation.handle) + ")");
    }
    if (++cursor > static_cast<Handle>(kHandleMax + 1)) {
      return Status::Corruption("handle replay: flush cursor past namespace");
    }
  }

  std::vector<RouteKeyEntry> inserts;
  std::vector<RouteCuckooChange> ring;
  inserts.reserve(payload.key_updates.size());
  for (const auto& update : payload.key_updates) {
    if (update.handle != kHandleNull &&
        (update.handle < (cursor - payload.allocations.size()) ||
         update.handle >= cursor)) {
      return Status::Corruption("handle replay: key update outside the batch");
    }
    inserts.push_back(RouteKeyEntry{update.key, update.handle});
    ring.push_back(RouteCuckooChange{update.key, update.handle, false});
  }
  std::shared_ptr<const RouteState> log_state;
  Status log_status = RouteStateManager::ApplyRecoveryDelta(
      old_state, inserts.empty() ? nullptr : &inserts, nullptr,
      payload.tombstones.empty() ? nullptr : &payload.tombstones,
      /*shift_delta=*/0, route, &log_state);
  if (!log_status.ok()) return log_status;
  auto state = std::make_shared<RouteState>(*log_state);

  auto new_handle_state = std::make_shared<RouteHandleState>();
  new_handle_state->next_handle = cursor;
  if (old_handle != nullptr) {
    new_handle_state->recorded_bucket_count =
        old_handle->recorded_bucket_count;
  }
  std::shared_ptr<const OwnerDirectory> owners_base;
  std::shared_ptr<const FileHandleDirectory> files_base;
  SeedWriterImages(old_state, old_handle, hash_seed_, &owners_base,
                   &files_base);
  if (old_handle != nullptr &&
      (owners_base == nullptr || files_base == nullptr)) {
    return Status::Corruption(
        "handle replay: writer owner image unavailable");
  }
  OwnerDirectory owners =
      owners_base != nullptr ? *owners_base : OwnerDirectory();
  FileHandleDirectory files =
      files_base != nullptr ? *files_base : FileHandleDirectory();
  state->handle = new_handle_state;

  // Locator: extend the namespace and land every allocation on its file.
  LocatorDirectory base_locator =
      old_handle != nullptr && old_handle->locator != nullptr
          ? *old_handle->locator
          : LocatorDirectory();
  std::vector<HandleRemap> remaps;
  remaps.reserve(payload.allocations.size());
  for (const auto& allocation : payload.allocations) {
    remaps.push_back(
        HandleRemap{allocation.handle, allocation.file_number, false});
  }
  if (!remaps.empty()) {
    LocatorDirectory next_locator;
    Status s = base_locator.ExtendAndRemap(cursor - 1, remaps,
                                           state->generation, &next_locator);
    if (!s.ok()) return s;
    new_handle_state->locator =
        std::make_shared<const LocatorDirectory>(std::move(next_locator));
  } else {
    new_handle_state->locator =
        std::make_shared<const LocatorDirectory>(std::move(base_locator));
  }

  // Refcounts: every updated key moves its reference from the old handle
  // image to the new one. Recovery uses the same owner image as the live
  // writer path; it does not re-walk the canonical log per record.
  std::vector<Handle> inc;
  std::vector<Handle> dec;
  inc.reserve(payload.key_updates.size());
  for (const auto& update : payload.key_updates) {
    inc.push_back(update.handle);
  }
  std::vector<KeyIdentity> ids;
  ids.reserve(payload.key_updates.size());
  for (const auto& update : payload.key_updates) {
    const KeyIdentity id = IdentityOfHash(SlabHash(update.key, hash_seed_));
    ids.push_back(id);
    const OwnerRecord* previous = owners.Lookup(id, update.key);
    if (previous != nullptr && previous->handle != kHandleNull) {
      dec.push_back(previous->handle);
    }
  }
  RouteLiveBloomAddBatch(
      old_handle != nullptr ? old_handle->live_bloom
                            : std::vector<std::shared_ptr<const RouteLiveBloom>>{},
      old_handle != nullptr ? old_handle->live_bloom_adds : 0,
      /*is_fresh_route=*/old_state == nullptr, ids, &new_handle_state->live_bloom,
      &new_handle_state->live_bloom_adds);
  HandleRefTable base_refs =
      old_handle != nullptr && old_handle->refs != nullptr
          ? *old_handle->refs
          : HandleRefTable();
  const uint32_t ref_size =
      new_handle_state->locator != nullptr
          ? new_handle_state->locator->size()
          : base_refs.size();
  HandleRefTable next_refs;
  Status s = base_refs.ApplyBatch(std::max(base_refs.size(), ref_size), inc,
                                  dec, &next_refs);
  if (!s.ok()) return s;
  new_handle_state->refs =
      std::make_shared<const HandleRefTable>(std::move(next_refs));

  std::vector<OwnerRecord> owner_enters;
  owner_enters.reserve(payload.key_updates.size());
  std::vector<std::pair<uint64_t, Handle>> old_owner_pairs;
  old_owner_pairs.reserve(payload.key_updates.size());
  for (const auto& update : payload.key_updates) {
    if (update.handle == kHandleNull) continue;
    auto alloc_it = std::find_if(
        payload.allocations.begin(), payload.allocations.end(),
        [&](const HandleAllocRecord& alloc) {
          return alloc.handle == update.handle;
        });
    if (alloc_it == payload.allocations.end()) {
      return Status::Corruption("handle replay: key allocation missing");
    }
    const KeyIdentity identity = IdentityOfHash(SlabHash(update.key, hash_seed_));
    const OwnerRecord* previous = owners.Lookup(identity, update.key);
    if (previous != nullptr && previous->handle != kHandleNull &&
        previous->file_number != 0) {
      old_owner_pairs.emplace_back(previous->file_number, previous->handle);
    }
    owner_enters.push_back(OwnerRecord{
        identity, update.key,
        update.handle, alloc_it->file_number, state->generation});
  }
  OwnerDirectory next_owners;
  s = owners.Apply(owner_enters, {}, {}, &next_owners);
  if (!s.ok()) return s;
  std::vector<FileHandleChange> file_changes;
  std::unordered_set<Handle> used_handles;
  used_handles.reserve(payload.key_updates.size() * 2 + 1);
  for (const auto& update : payload.key_updates) {
    if (update.handle != kHandleNull) used_handles.insert(update.handle);
  }
  for (const auto& alloc : payload.allocations) {
    if (used_handles.count(alloc.handle) != 0) {
      file_changes.push_back(FileHandleChange{alloc.file_number, alloc.handle,
                                              true});
    }
  }
  for (const auto& old_pair : old_owner_pairs) {
    std::vector<std::string> still_live;
    next_owners.CollectByHandle(old_pair.second, old_pair.first, &still_live);
    if (still_live.empty()) {
      file_changes.push_back(
          FileHandleChange{old_pair.first, old_pair.second, false});
    }
  }
  FileHandleDirectory next_files;
  s = files.Apply(file_changes, &next_files);
  if (!s.ok()) return s;
  new_handle_state->owners =
      std::make_shared<const OwnerDirectory>(std::move(next_owners));
  new_handle_state->file_handles =
      std::make_shared<const FileHandleDirectory>(std::move(next_files));

  // Deferred replay folds only the metadata: the post-fold image is
  // rebuilt once per route afterwards (BuildInitialHandleState), so the
  // full canonical scan per record is skipped here (FinishReplayIndex
  // ignores the image in the deferred branch).
  std::unordered_map<std::string, Handle> image;
  if (!defer_index) {
    CollectLiveHandles(*state, &image);
  }
  ReplayTrust post;
  post.trust_state = payload.trust_state;
  post.bucket_count = payload.bucket_count;
  post.new_dirty_buckets = payload.new_dirty_buckets;
  s = FinishReplayIndex(hash_seed_, env_, route, old_state, image,
                        std::max(payload.cuckoo_capacity, min_capacity), post,
                        new_handle_state.get(), &state->cuckoo_token,
                        &state->cuckoo_capacity, &state->dirty_buckets,
                        &state->trust_state, capacity_out, defer_index);
  if (!s.ok()) return s;
  AppendHandleRingDelta(old_state, state->generation, std::move(ring),
                        state.get());
  *out = std::move(state);
  return Status::OK();
}

Status HandleStateManager::ApplyRecordedScatter(
    const RouteState* old_state, const HandleScatterPayload& payload,
    const std::set<uint64_t>& live_files, uint64_t route,
    std::shared_ptr<const RouteState>* out) {
  if (out == nullptr) {
    return Status::InvalidArgument("handle replay: null out");
  }
  const uint64_t current = old_state != nullptr ? old_state->generation : 0;
  if (payload.base_generation != current) {
    PublishHandleSkip(old_state, route, out);
    return Status::OK();
  }
  const RouteHandleState* old_handle =
      old_state != nullptr ? old_state->handle.get() : nullptr;
  if (old_handle != nullptr && old_handle->replay_poisoned) {
    PublishHandleSkip(old_state, route, out);
    return Status::OK();
  }
  if (old_handle == nullptr || old_handle->locator == nullptr) {
    return Status::Corruption("handle replay: scatter without a locator");
  }
  // Scatter preserves trust, dirt, capacity and the index: the committed
  // post-conditions must equal the current ones.
  const uint64_t old_buckets =
      old_handle->index != nullptr ? old_handle->index->bucket_count()
                                   : old_handle->recorded_bucket_count;
  if (payload.trust_state !=
          (old_state != nullptr ? old_state->trust_state
                                : RouteTrustState::kAvailable) ||
      payload.bucket_count != old_buckets) {
    return Status::Corruption("handle replay: scatter changes trust");
  }
  for (const auto& remap : payload.remaps) {
    if (!remap.empty &&
        (remap.file_number == 0 ||
         live_files.count(remap.file_number) == 0)) {
      return Status::Corruption("handle replay: scatter file not live");
    }
  }

  std::shared_ptr<const RouteState> log_state;
  Status log_status = RouteStateManager::ApplyRecoveryDelta(
      old_state, nullptr, nullptr, nullptr, /*shift_delta=*/0, route,
      &log_state);
  if (!log_status.ok()) return log_status;
  auto state = std::make_shared<RouteState>(*log_state);
  state->trust_state = payload.trust_state;

  std::vector<HandleRemap> remaps;
  remaps.reserve(payload.remaps.size());
  for (const auto& r : payload.remaps) {
    remaps.push_back(HandleRemap{r.handle, r.file_number, r.empty});
  }
  LocatorDirectory next_locator;
  Status s = old_handle->locator->ApplyRemap(remaps, state->generation,
                                             &next_locator);
  if (!s.ok()) return s;
  auto new_handle_state = std::make_shared<RouteHandleState>(*old_handle);
  new_handle_state->locator =
      std::make_shared<const LocatorDirectory>(std::move(next_locator));
  if (old_handle->owners == nullptr || old_handle->file_handles == nullptr) {
    return Status::Corruption("handle replay: writer owner image unavailable");
  }
  {
    std::vector<OwnerRelocate> relocates;
    std::vector<FileHandleChange> changes;
    for (const auto& remap : remaps) {
      const HandleLocatorEntry& old_loc = old_handle->locator->Get(remap.handle);
      if (old_loc.state != HandleLocatorState::kFile ||
          old_loc.file_number == 0) {
        continue;
      }
      const uint64_t target = remap.empty ? 0 : remap.file_number;
      relocates.push_back(OwnerRelocate{remap.handle, old_loc.file_number,
                                        target});
      changes.push_back(FileHandleChange{old_loc.file_number, remap.handle,
                                         false});
      if (target != 0) {
        changes.push_back(FileHandleChange{target, remap.handle, true});
      }
    }
    OwnerDirectory next_owners;
    s = old_handle->owners->Apply({}, {}, relocates, &next_owners);
    if (!s.ok()) return s;
    FileHandleDirectory next_files;
    s = old_handle->file_handles->Apply(changes, &next_files);
    if (!s.ok()) return s;
    new_handle_state->owners =
        std::make_shared<const OwnerDirectory>(std::move(next_owners));
    new_handle_state->file_handles =
        std::make_shared<const FileHandleDirectory>(std::move(next_files));
  }
  state->handle = std::move(new_handle_state);

  AppendHandleRingDelta(old_state, state->generation, {}, state.get());
  *out = std::move(state);
  return Status::OK();
}

Status HandleStateManager::ApplyRecordedSink(
    const RouteState* old_state, const HandleSinkPayload& payload,
    const std::set<uint64_t>& live_files, uint64_t route,
    uint64_t min_capacity, std::shared_ptr<const RouteState>* out,
    uint64_t* capacity_out, bool defer_index) {
  (void)live_files;
  if (out == nullptr || capacity_out == nullptr) {
    return Status::InvalidArgument("handle replay: null out/capacity_out");
  }
  *capacity_out = 0;
  const uint64_t current = old_state != nullptr ? old_state->generation : 0;
  if (payload.base_generation != current) {
    PublishHandleSkip(old_state, route, out);
    return Status::OK();
  }
  const RouteHandleState* old_handle =
      old_state != nullptr ? old_state->handle.get() : nullptr;
  // Retired handles arrive ascending (fold and live emission both sort);
  // Retire requires the same order.
  for (size_t i = 1; i < payload.retired_handles.size(); ++i) {
    if (payload.retired_handles[i - 1] >= payload.retired_handles[i]) {
      return Status::Corruption("handle replay: retired handles not sorted");
    }
  }

  std::shared_ptr<const RouteState> log_state;
  Status log_status = RouteStateManager::ApplyRecoveryDelta(
      old_state, nullptr,
      payload.deleted_keys.empty() ? nullptr : &payload.deleted_keys, nullptr,
      payload.sink_shift_delta, route, &log_state);
  if (!log_status.ok()) return log_status;
  auto state = std::make_shared<RouteState>(*log_state);

  if (old_handle != nullptr && old_handle->replay_poisoned) {
    // The deletions and the shift are safe canonical-log history; the
    // frozen locator/refs/retire machinery stays out of the picture.
    auto frozen = std::make_shared<RouteHandleState>(*old_handle);
    frozen->index.reset();
    frozen->replay_poisoned = true;
    state->handle = std::move(frozen);
    state->trust_state = RouteTrustState::kUntrusted;
    state->dirty_buckets = nullptr;
    state->cuckoo_token = nullptr;
    state->cuckoo_capacity = 0;
    std::vector<RouteCuckooChange> frozen_ring;
    for (const auto& key : payload.deleted_keys) {
      frozen_ring.push_back(RouteCuckooChange{key, 0, true});
    }
    AppendHandleRingDelta(old_state, state->generation,
                          std::move(frozen_ring), state.get());
    *out = std::move(state);
    return Status::OK();
  }

  auto new_handle_state = std::make_shared<RouteHandleState>();
  new_handle_state->next_handle =
      old_handle != nullptr ? old_handle->next_handle : 1;
  if (old_handle != nullptr) {
    new_handle_state->recorded_bucket_count =
        old_handle->recorded_bucket_count;
    // Deletes only leave stale bits (safe direction): carry the gate.
    new_handle_state->live_bloom = old_handle->live_bloom;
    new_handle_state->live_bloom_adds = old_handle->live_bloom_adds;
  }
  std::shared_ptr<const OwnerDirectory> owners_base;
  std::shared_ptr<const FileHandleDirectory> files_base;
  SeedWriterImages(old_state, old_handle, hash_seed_, &owners_base,
                   &files_base);
  if (old_handle != nullptr &&
      (owners_base == nullptr || files_base == nullptr)) {
    return Status::Corruption(
        "handle replay: writer owner image unavailable");
  }
  OwnerDirectory owners =
      owners_base != nullptr ? *owners_base : OwnerDirectory();
  state->handle = new_handle_state;

  // Refcounts from the pre-sink writer image: only deleted live owners move.
  std::vector<Handle> dec;
  dec.reserve(payload.deleted_keys.size());
  std::vector<KeyIdentity> delete_ids;
  delete_ids.reserve(payload.deleted_keys.size());
  for (const auto& key : payload.deleted_keys) {
    const KeyIdentity id = IdentityOfHash(SlabHash(key, hash_seed_));
    delete_ids.push_back(id);
    const OwnerRecord* owner = owners.Lookup(id, key);
    if (owner != nullptr && owner->handle != kHandleNull) {
      dec.push_back(owner->handle);
    }
  }
  HandleRefTable base_refs =
      old_handle != nullptr && old_handle->refs != nullptr
          ? *old_handle->refs
          : HandleRefTable();
  const uint32_t ref_size =
      old_handle != nullptr && old_handle->locator != nullptr
          ? old_handle->locator->size()
          : base_refs.size();
  HandleRefTable next_refs;
  Status ref_status = base_refs.ApplyBatch(std::max(base_refs.size(), ref_size),
                                           {}, dec, &next_refs);
  if (!ref_status.ok()) return ref_status;
  new_handle_state->refs =
      std::make_shared<const HandleRefTable>(std::move(next_refs));

  // Refcount-zero handles are mandatory retirements.  A sink may also retire
  // handles whose file was consumed while they still have references (the
  // live path knows the consumed-file set), but that historical consumed set
  // is not reconstructible from the final live-file set during recovery.
  // Therefore the manifest's retired_handles list is authoritative for those
  // additional entries; validate the refcount-derived mandatory subset and
  // the locator states before applying the committed list.
  LocatorDirectory base_locator =
      old_handle != nullptr && old_handle->locator != nullptr
          ? *old_handle->locator
          : LocatorDirectory();
  std::vector<Handle> zero_ref;
  for (Handle h = 1; h <= base_locator.size(); ++h) {
    const HandleLocatorEntry& entry = base_locator.Get(h);
    if (entry.state == HandleLocatorState::kFile ||
        entry.state == HandleLocatorState::kEmpty) {
      if (new_handle_state->refs->Get(h) == 0) {
        zero_ref.push_back(h);
      }
    }
  }
  for (Handle h : payload.retired_handles) {
    if (h == kHandleNull || h > base_locator.size()) {
      return Status::Corruption("handle replay: retired handle out of range");
    }
    const auto& entry = base_locator.Get(h);
    if (entry.state != HandleLocatorState::kFile &&
        entry.state != HandleLocatorState::kEmpty) {
      return Status::Corruption("handle replay: retired handle not live");
    }
  }
  if (!std::includes(payload.retired_handles.begin(),
                    payload.retired_handles.end(), zero_ref.begin(),
                    zero_ref.end())) {
    return Status::Corruption("handle replay: retired set mismatch");
  }
  std::vector<Handle> drained = payload.retired_handles;
  if (!drained.empty()) {
    LocatorDirectory next_locator;
    Status s = base_locator.Retire(drained, state->generation, &next_locator);
    if (!s.ok()) return s;
    new_handle_state->locator =
        std::make_shared<const LocatorDirectory>(std::move(next_locator));
  } else {
    new_handle_state->locator =
        std::make_shared<const LocatorDirectory>(std::move(base_locator));
  }

  if (owners_base != nullptr) {
    std::vector<OwnerExit> exits;
    exits.reserve(payload.deleted_keys.size());
    for (size_t i = 0; i < payload.deleted_keys.size(); ++i) {
      const KeyIdentity id =
          IdentityOfHash(SlabHash(payload.deleted_keys[i], hash_seed_));
      const OwnerRecord* owner = owners.Lookup(id, payload.deleted_keys[i]);
      if (owner != nullptr) {
        exits.push_back(OwnerExit{id, payload.deleted_keys[i], owner->handle,
                                  owner->file_number});
      }
    }
    OwnerDirectory next_owners;
    Status os = owners.Apply({}, exits, {}, &next_owners);
    if (!os.ok()) return os;
    FileHandleDirectory files =
        files_base != nullptr ? *files_base : FileHandleDirectory();
    std::vector<FileHandleChange> changes;
    for (const auto& exit : exits) {
      std::vector<std::string> remain;
      next_owners.CollectByHandle(exit.expected_handle, exit.expected_file,
                                  &remain);
      if (remain.empty()) {
        changes.push_back(FileHandleChange{exit.expected_file,
                                           exit.expected_handle, false});
      }
    }
    for (Handle h : drained) {
      const HandleLocatorEntry& loc = base_locator.Get(h);
      if (loc.state == HandleLocatorState::kFile && loc.file_number != 0) {
        changes.push_back(FileHandleChange{loc.file_number, h, false});
      }
    }
    FileHandleDirectory next_files;
    Status fs = files.Apply(changes, &next_files);
    if (!fs.ok()) return fs;
    new_handle_state->owners =
        std::make_shared<const OwnerDirectory>(std::move(next_owners));
    new_handle_state->file_handles =
        std::make_shared<const FileHandleDirectory>(std::move(next_files));
  }

  // Deferred replay folds only the metadata (same rule as the flush
  // path): the post-fold image is rebuilt once per route afterwards
  // (FinishReplayIndex ignores the image in the deferred branch).
  std::unordered_map<std::string, Handle> image;
  if (!defer_index) {
    CollectLiveHandles(*state, &image);
  }
  ReplayTrust post;
  post.trust_state = payload.trust_state;
  post.bucket_count = payload.bucket_count;
  post.new_dirty_buckets = payload.new_dirty_buckets;
  Status s = FinishReplayIndex(
      hash_seed_, env_, route, old_state, image,
      std::max(payload.cuckoo_capacity, min_capacity), post,
      new_handle_state.get(), &state->cuckoo_token, &state->cuckoo_capacity,
      &state->dirty_buckets, &state->trust_state, capacity_out, defer_index);
  if (!s.ok()) return s;
  std::vector<RouteCuckooChange> ring;
  ring.reserve(payload.deleted_keys.size());
  for (const auto& key : payload.deleted_keys) {
    ring.push_back(RouteCuckooChange{key, 0, true});
  }
  AppendHandleRingDelta(old_state, state->generation, std::move(ring),
                        state.get());
  *out = std::move(state);
  return Status::OK();
}

Status HandleStateManager::ApplyRecordedSnapshot(
    const RouteState* old_state, const HandleSnapshotPayload& payload,
    const std::set<uint64_t>& live_files, uint64_t route, uint64_t min_capacity,
    std::shared_ptr<const RouteState>* out, uint64_t* capacity_out,
    bool defer_index) {
  if (out == nullptr || capacity_out == nullptr) {
    return Status::InvalidArgument("handle replay: null out/capacity_out");
  }
  *capacity_out = 0;
  const uint64_t current = old_state != nullptr ? old_state->generation : 0;
  if (payload.generation < current) {
    return Status::Corruption("handle replay: snapshot older than state");
  }
  if (payload.route != route) {
    return Status::Corruption("handle replay: snapshot route mismatch");
  }
  const RouteHandleState* old_handle =
      old_state != nullptr ? old_state->handle.get() : nullptr;
  if (payload.next_handle < 1 || payload.next_handle > kHandleMax + 1) {
    return Status::Corruption("handle replay: bad snapshot cursor");
  }
  // The dense image: every kFile entry must name a live file. The codec
  // already enforced ascending handles, kFile non-zero files and states.
  std::unordered_set<Handle> imaged;
  imaged.reserve(payload.handles.size() * 2 + 1);
  Handle max_handle = kHandleNull;
  for (const auto& entry : payload.handles) {
    if (entry.state == HandleLocatorState::kFile &&
        (entry.file_number == 0 ||
         live_files.count(entry.file_number) == 0)) {
      return Status::Corruption(
          "handle replay: snapshot file not live (route " +
          std::to_string(route) + " gen " +
          std::to_string(payload.generation) + " handle " +
          std::to_string(entry.handle) + " file " +
          std::to_string(entry.file_number) + ")");
    }
    if (entry.state != HandleLocatorState::kRetired) {
      imaged.insert(entry.handle);
    }
    if (entry.handle > max_handle) max_handle = entry.handle;
  }
  if (payload.next_handle <= max_handle) {
    return Status::Corruption("handle replay: snapshot cursor behind image");
  }
  // Every live key must resolve to an imaged (non-retired) handle. The fold
  // emits unique keys; a duplicate is a committed impossibility.
  std::unordered_map<std::string, Handle> image;
  image.reserve(payload.key_updates.size() * 2 + 1);
  for (const auto& update : payload.key_updates) {
    if (imaged.count(update.handle) == 0) {
      return Status::Corruption("handle replay: key without a locator entry");
    }
    if (!image.emplace(update.key, update.handle).second) {
      return Status::Corruption("handle replay: duplicate snapshot key");
    }
  }

  // Fresh state: single-node logs holding exactly the snapshot image (the
  // snapshot supersedes all older history, like CompactKeyLog).
  auto state = std::make_shared<RouteState>();
  if (!payload.key_updates.empty()) {
    auto appended = std::make_shared<std::vector<RouteKeyEntry>>();
    appended->reserve(payload.key_updates.size());
    for (const auto& update : payload.key_updates) {
      appended->push_back(RouteKeyEntry{update.key, update.handle});
    }
    auto node = std::make_shared<RouteKeyLogNode>();
    node->appended = std::move(appended);
    node->generation = payload.generation;
    node->cumulative = node->appended->size();
    state->keys = std::move(node);
  }
  if (!payload.tombstones.empty()) {
    auto list = std::make_shared<std::vector<RouteTombstone>>(
        payload.tombstones);
    auto node = std::make_shared<RouteTombstoneLogNode>();
    node->tombstones = std::move(list);
    node->generation = payload.generation;
    state->tombstones = std::move(node);
  }
  state->sink_shift = payload.sink_shift;
  state->generation = payload.generation;

  auto new_handle_state = std::make_shared<RouteHandleState>();
  new_handle_state->next_handle =
      static_cast<Handle>(payload.next_handle);
  if (old_handle != nullptr) {
    new_handle_state->replay_poisoned = false;  // the snapshot heals
  }
  if (!payload.key_updates.empty()) {
    // The snapshot image is complete and supersedes history: open a fresh
    // live gate over it.
    std::vector<std::string> gate_ids;
    gate_ids.reserve(payload.key_updates.size());
    for (const auto& update : payload.key_updates) {
      gate_ids.push_back(HashIdentityOf(update.key, hash_seed_));
    }
    const std::vector<std::shared_ptr<const RouteLiveBloom>> kNoBloom;
    RouteLiveBloomAddBatch(kNoBloom, 0, /*is_fresh_route=*/true, gate_ids,
                           &new_handle_state->live_bloom,
                           &new_handle_state->live_bloom_adds);
  }
  if (!payload.handles.empty()) {
    // Single-stamp full-image install (no generation is consumed beyond the
    // snapshot's own): live entries and retired markers land together, so
    // the next publication's generation still strictly advances.
    std::vector<LocatorDirectory::ImageEntry> image_entries;
    image_entries.reserve(payload.handles.size());
    for (const auto& entry : payload.handles) {
      LocatorDirectory::ImageEntry image_entry;
      image_entry.handle = entry.handle;
      image_entry.file_number =
          entry.state == HandleLocatorState::kFile ? entry.file_number : 0;
      image_entry.state = entry.state;
      image_entries.push_back(image_entry);
    }
    LocatorDirectory base;
    LocatorDirectory next_locator;
    Status s = base.InstallImage(static_cast<uint32_t>(max_handle),
                                 image_entries, payload.generation,
                                 &next_locator);
    if (!s.ok()) return s;
    new_handle_state->locator =
        std::make_shared<const LocatorDirectory>(std::move(next_locator));
    std::vector<Handle> inc;
    inc.reserve(payload.key_updates.size());
    for (const auto& update : payload.key_updates) {
      inc.push_back(update.handle);
    }
    HandleRefTable next_refs;
    s = HandleRefTable().ApplyBatch(static_cast<uint32_t>(max_handle), inc, {},
                                    &next_refs);
    if (!s.ok()) return s;
    new_handle_state->refs =
        std::make_shared<const HandleRefTable>(std::move(next_refs));
  } else {
    new_handle_state->locator = std::make_shared<const LocatorDirectory>();
    new_handle_state->refs = std::make_shared<const HandleRefTable>();
  }
  {
    OwnerDirectory owners;
    FileHandleDirectory files;
    std::vector<OwnerRecord> enters;
    std::vector<FileHandleChange> changes;
    enters.reserve(payload.key_updates.size());
    changes.reserve(payload.key_updates.size());
    for (const auto& update : payload.key_updates) {
      const HandleLocatorEntry& loc =
          new_handle_state->locator->Get(update.handle);
      if (loc.state != HandleLocatorState::kFile || loc.file_number == 0) {
        return Status::Corruption("handle snapshot: key locator is not a file");
      }
      enters.push_back(OwnerRecord{
          IdentityOfHash(SlabHash(update.key, hash_seed_)), update.key,
          update.handle, loc.file_number, payload.generation});
      changes.push_back(FileHandleChange{loc.file_number, update.handle, true});
    }
    OwnerDirectory next_owners;
    Status os = owners.Apply(enters, {}, {}, &next_owners);
    if (!os.ok()) return os;
    FileHandleDirectory next_files;
    Status fs = files.Apply(changes, &next_files);
    if (!fs.ok()) return fs;
    new_handle_state->owners =
        std::make_shared<const OwnerDirectory>(std::move(next_owners));
    new_handle_state->file_handles =
        std::make_shared<const FileHandleDirectory>(std::move(next_files));
  }
  state->handle = new_handle_state;

  if (payload.trust_state == RouteTrustState::kUntrusted) {
    state->trust_state = RouteTrustState::kUntrusted;
    new_handle_state->recorded_bucket_count = payload.bucket_count;
    // No ring node: the log rewrite supersedes history exactly like
    // CompactKeyLog (catch-up replays only strictly newer generations).
    *out = std::move(state);
    return Status::OK();
  }
  if (payload.cuckoo_capacity == 0 &&
      (!image.empty() || payload.bucket_count != 0)) {
    return Status::Corruption("handle replay: trusted snapshot without tier");
  }
  ReplayTrust post;
  post.trust_state = payload.trust_state;
  post.bucket_count = payload.bucket_count;
  post.new_dirty_buckets = payload.dirty_buckets;
  // Fresh dirt: the snapshot carries the complete dirty set (the fold merged
  // the whole chain), so no old bitset is carried over.
  Status s = FinishReplayIndex(
      hash_seed_, env_, route, /*old_state=*/nullptr, image,
      std::max(payload.cuckoo_capacity, min_capacity), post,
      new_handle_state.get(), &state->cuckoo_token, &state->cuckoo_capacity,
      &state->dirty_buckets, &state->trust_state, capacity_out, defer_index);
  if (!s.ok()) return s;
  *out = std::move(state);
  return Status::OK();
}

// ---------------------------------------------------------------------------
// Recovery pass 3 and rebase
// ---------------------------------------------------------------------------

Status HandleStateManager::BuildInitialHandleState(
    uint64_t route, const RouteState* state, uint64_t min_capacity,
    std::shared_ptr<const RouteState>* out, uint64_t* capacity_out) {
  if (out == nullptr || capacity_out == nullptr) {
    return Status::InvalidArgument("handle fund: null out/capacity_out");
  }
  *capacity_out = 0;
  if (state == nullptr) return Status::Incomplete("handle fund: no state");
  if (state->handle == nullptr) {
    return Status::Incomplete("handle fund: route without handle state");
  }
  auto next = std::make_shared<RouteState>(*state);
  auto handle = std::make_shared<RouteHandleState>(*state->handle);
  if (handle->replay_poisoned) {
    // A broken generation chain must not be funded from the log: only a
    // RebaseRoute (physical re-resolution) may heal it.
    handle->index.reset();
    next->handle = std::move(handle);
    next->trust_state = RouteTrustState::kUntrusted;
    next->dirty_buckets = nullptr;
    next->cuckoo_token = nullptr;
    next->cuckoo_capacity = 0;
    *out = std::move(next);
    return Status::OK();
  }
  std::unordered_map<std::string, Handle> image;
  CollectLiveHandles(*state, &image);
  bool image_ok = true;
  for (const auto& item : image) {
    if (item.second == kHandleNull) {
      image_ok = false;  // frozen log entry: rebase-only healing
      break;
    }
  }
  const uint64_t unique = image_ok ? image.size() : 0;
  const uint64_t capacity =
      min_capacity != 0 ? min_capacity
                        : BuildCapacityFor(std::max<uint64_t>(unique, 1));
  std::shared_ptr<const RouteState> untrusted_only;
  auto publish_untrusted = [&]() {
    handle->index.reset();
    next->handle = std::move(handle);
    next->trust_state = RouteTrustState::kUntrusted;
    next->dirty_buckets = nullptr;
    next->cuckoo_token = nullptr;
    next->cuckoo_capacity = 0;
    *out = std::move(next);
    *capacity_out = 0;
    return Status::OK();
  };
  if (!image_ok) return publish_untrusted();
  std::shared_ptr<CapacityToken> token =
      ReserveHandleInitial(env_, route, capacity);
  if (token == nullptr) return publish_untrusted();
  std::vector<std::pair<std::string, Handle>> ordered;
  ordered.reserve(image.size());
  for (const auto& item : image) {
    ordered.emplace_back(item.first, item.second);
  }
  std::sort(ordered.begin(), ordered.end(),
            [this](const std::pair<std::string, Handle>& a,
                   const std::pair<std::string, Handle>& b) {
              return Hash128LessKey(a.first, b.first, hash_seed_);
            });
  std::vector<RouteHandleIndex::InsertFailure> failures;
  auto index = BuildHandleCuckoo(ordered, hash_seed_, capacity, &failures);
  if (index == nullptr || !failures.empty() ||
      index->PendingGroupCount() != 0 ||
      index->NumEntries() != image.size()) {
    return publish_untrusted();
  }
  for (const auto& item : ordered) {
    const HandleProbe probe =
        index->ProbeHandle(SlabHash(item.first, hash_seed_));
    if ((probe.kind != HandleProbe::Kind::kExactHit &&
         probe.kind != HandleProbe::Kind::kCandidate) ||
        probe.handle != item.second) {
      return publish_untrusted();
    }
  }
  handle->index = std::move(index);
  handle->recorded_bucket_count = handle->index->bucket_count();
  // Recovery pass 3 materializes the writer images once, alongside the
  // rebuilt reader index. Subsequent online flush/compaction operations use
  // these immutable directories directly.
  {
    OwnerDirectory owners;
    FileHandleDirectory files;
    std::vector<OwnerRecord> enters;
    std::vector<FileHandleChange> changes;
    enters.reserve(image.size());
    changes.reserve(image.size());
    for (const auto& item : image) {
      const HandleLocatorEntry& loc = handle->locator->Get(item.second);
      if (loc.state != HandleLocatorState::kFile || loc.file_number == 0) {
        return publish_untrusted();
      }
      enters.push_back(OwnerRecord{
          IdentityOfHash(SlabHash(item.first, hash_seed_)), item.first,
          item.second, loc.file_number, state->generation});
      changes.push_back(FileHandleChange{loc.file_number, item.second, true});
    }
    OwnerDirectory next_owners;
    Status os = owners.Apply(enters, {}, {}, &next_owners);
    if (!os.ok()) return os;
    FileHandleDirectory next_files;
    Status fs = files.Apply(changes, &next_files);
    if (!fs.ok()) return fs;
    handle->owners =
        std::make_shared<const OwnerDirectory>(std::move(next_owners));
    handle->file_handles =
        std::make_shared<const FileHandleDirectory>(std::move(next_files));
  }
  // The funded image is complete: open the live gate over it, so the first
  // post-recovery flush resolves through the index without a walk.
  {
    std::vector<std::string> gate_ids;
    gate_ids.reserve(image.size());
    for (const auto& item : image) {
      gate_ids.push_back(HashIdentityOf(item.first, hash_seed_));
    }
    const std::vector<std::shared_ptr<const RouteLiveBloom>> kNoBloom;
    RouteLiveBloomAddBatch(kNoBloom, 0, /*is_fresh_route=*/true, gate_ids,
                           &handle->live_bloom, &handle->live_bloom_adds);
  }
  next->handle = std::move(handle);
  next->trust_state = RouteTrustState::kAvailable;
  next->dirty_buckets = nullptr;
  next->cuckoo_token = std::move(token);
  next->cuckoo_capacity = capacity;
  *out = std::move(next);
  *capacity_out = capacity;
  return Status::OK();
}

bool HandleStateManager::NeedsRebase(const RouteState* state,
                                     uint32_t threshold_pct) const {
  if (state == nullptr || state->handle == nullptr) return false;
  if (state->handle->replay_poisoned) return true;
  return static_cast<uint64_t>(state->handle->next_handle) * 100 >=
         static_cast<uint64_t>(kHandleMax) * threshold_pct;
}

Status HandleStateManager::RebaseRoute(
    const RouteState* state, uint64_t route, const std::set<uint64_t>& live_files,
    std::shared_ptr<const RouteState>* out, HandleSnapshotPayload* snapshot) {
  if (out == nullptr || snapshot == nullptr) {
    return Status::InvalidArgument("handle rebase: null out/snapshot");
  }
  if (state == nullptr || state->handle == nullptr) {
    return Status::Incomplete("handle rebase: no state");
  }
  const RouteHandleState* old_handle = state->handle.get();
  std::unordered_map<std::string, Handle> image;
  CollectLiveHandles(*state, &image);

  // Group the live keys by their newest physical home. Stale-homed keys
  // (kEmpty, kRetired, missing or consumed files) consult locate_newest_;
  // a NotFound verdict means the key's newest version sits in the bottom
  // level, so it legitimately drops out of the rebuilt image.
  const LocatorDirectory* locator = old_handle->locator.get();
  std::map<uint64_t, std::vector<std::string>> by_file;
  for (const auto& item : image) {
    uint64_t file = 0;
    bool resolved = false;
    if (item.second != kHandleNull && locator != nullptr &&
        item.second <= locator->size()) {
      const HandleLocatorEntry& entry = locator->Get(item.second);
      if (entry.state == HandleLocatorState::kFile && entry.file_number != 0 &&
          live_files.count(entry.file_number) != 0) {
        file = entry.file_number;
        resolved = true;
      }
    }
    if (!resolved) {
      if (locate_newest_ == nullptr) {
        return Status::Incomplete(
            "handle rebase: stale homing without a locator (route " +
            std::to_string(route) + ")");
      }
      Status s = locate_newest_(item.first, &file);
      if (s.IsNotFound()) {
        continue;  // bottom-resident: the rebuilt image must not home it
      }
      if (!s.ok() || file == 0) {
        return Status::Incomplete("handle rebase: newest-file location failed");
      }
    }
    by_file[file].push_back(item.first);
  }

  // Dense reassignment 1..N by ascending file number.
  std::vector<std::pair<std::string, Handle>> ordered;
  std::vector<HandleRemap> remaps;
  std::vector<Handle> inc;
  std::unordered_map<std::string, Handle> new_image;
  Handle cursor = 1;
  for (auto& file_item : by_file) {
    remaps.push_back(
        HandleRemap{cursor, file_item.first, false});
    for (const auto& key : file_item.second) {
      ordered.emplace_back(key, cursor);
      inc.push_back(cursor);
      new_image.emplace(key, cursor);
    }
    ++cursor;
  }
  const uint32_t new_size = static_cast<uint32_t>(cursor - 1);
  if (new_size > kHandleMax) {
    return Status::Aborted("handle rebase: live files exceed the namespace");
  }
  if (cursor > static_cast<Handle>(kHandleMax + 1)) {
    return Status::Aborted("handle rebase: cursor past the namespace");
  }

  const uint64_t capacity =
      std::max({env_.initial_capacity == 0 ? 65536
                                            : env_.initial_capacity,
                state->cuckoo_capacity, BuildCapacityFor(new_image.size())});
  std::shared_ptr<CapacityToken> token =
      ReserveHandleInitial(env_, route, capacity);
  if (token == nullptr) {
    return Status::Incomplete("handle rebase: capacity refused");
  }
  std::sort(ordered.begin(), ordered.end(),
            [this](const std::pair<std::string, Handle>& a,
                   const std::pair<std::string, Handle>& b) {
              return Hash128LessKey(a.first, b.first, hash_seed_);
            });
  std::vector<RouteHandleIndex::InsertFailure> failures;
  auto index = BuildHandleCuckoo(ordered, hash_seed_, capacity, &failures);
  if (index == nullptr || !failures.empty() ||
      index->PendingGroupCount() != 0 ||
      index->NumEntries() != new_image.size()) {
    return Status::Incomplete("handle rebase: table build failed");
  }
  for (const auto& item : ordered) {
    const HandleProbe probe =
        index->ProbeHandle(SlabHash(item.first, hash_seed_));
    if ((probe.kind != HandleProbe::Kind::kExactHit &&
         probe.kind != HandleProbe::Kind::kCandidate) ||
        probe.handle != item.second) {
      return Status::Incomplete("handle rebase: probe validation failed");
    }
  }

  auto next = std::make_shared<RouteState>();
  // Single-node canonical log over the dense image (log rewrite exactly
  // like CompactKeyLog; the snapshot record persists it).
  if (!ordered.empty()) {
    std::vector<RouteKeyEntry> entries;
    entries.reserve(ordered.size());
    for (const auto& item : ordered) {
      entries.push_back(RouteKeyEntry{item.first, item.second});
    }
    auto shared = std::make_shared<const std::vector<RouteKeyEntry>>(
        std::move(entries));
    auto node = std::make_shared<RouteKeyLogNode>();
    node->appended = shared;
    node->generation = state->generation + 1;
    node->cumulative = shared->size();
    next->keys = std::move(node);
  }
  if (state->tombstones != nullptr) next->tombstones = state->tombstones;
  next->sink_shift = state->sink_shift;
  next->generation = state->generation + 1;

  LocatorDirectory base;
  LocatorDirectory next_locator;
  Status s = base.ExtendAndRemap(new_size, remaps, next->generation,
                                 &next_locator);
  if (!s.ok()) return s;
  HandleRefTable next_refs;
  s = HandleRefTable().ApplyBatch(new_size, inc, {}, &next_refs);
  if (!s.ok()) return s;

  auto handle = std::make_shared<RouteHandleState>();
  handle->index = std::move(index);
  handle->locator =
      std::make_shared<const LocatorDirectory>(std::move(next_locator));
  handle->refs = std::make_shared<const HandleRefTable>(std::move(next_refs));
  {
    OwnerDirectory owners;
    FileHandleDirectory files;
    std::vector<OwnerRecord> enters;
    std::vector<FileHandleChange> changes;
    enters.reserve(new_image.size());
    changes.reserve(new_image.size());
    for (const auto& item : new_image) {
      const HandleLocatorEntry& loc = handle->locator->Get(item.second);
      if (loc.state != HandleLocatorState::kFile || loc.file_number == 0) {
        return Status::Incomplete("handle rebase: owner locator missing");
      }
      enters.push_back(OwnerRecord{
          IdentityOfHash(SlabHash(item.first, hash_seed_)), item.first,
          item.second, loc.file_number, next->generation});
      changes.push_back(FileHandleChange{loc.file_number, item.second, true});
    }
    OwnerDirectory next_owners;
    s = owners.Apply(enters, {}, {}, &next_owners);
    if (!s.ok()) return s;
    FileHandleDirectory next_files;
    s = files.Apply(changes, &next_files);
    if (!s.ok()) return s;
    handle->owners =
        std::make_shared<const OwnerDirectory>(std::move(next_owners));
    handle->file_handles =
        std::make_shared<const FileHandleDirectory>(std::move(next_files));
  }
  handle->recorded_bucket_count = handle->index->bucket_count();
  handle->replay_poisoned = false;  // the rebase healed the chain
  handle->next_handle = cursor;
  // The rebuilt image is complete: open a fresh live gate over it, so the
  // next flush resolves through the index without a canonical walk.
  {
    std::vector<std::string> gate_ids;
    gate_ids.reserve(new_image.size());
    for (const auto& item : new_image) {
      gate_ids.push_back(HashIdentityOf(item.first, hash_seed_));
    }
    const std::vector<std::shared_ptr<const RouteLiveBloom>> kNoBloom;
    RouteLiveBloomAddBatch(kNoBloom, 0, /*is_fresh_route=*/true, gate_ids,
                           &handle->live_bloom, &handle->live_bloom_adds);
  }
  next->handle = std::move(handle);
  next->trust_state = RouteTrustState::kAvailable;
  next->dirty_buckets = nullptr;
  next->cuckoo_capacity = capacity;
  next->cuckoo_token = std::move(token);
  AppendHandleRingDelta(state, next->generation, {}, next.get());

  *snapshot = SnapshotOf(*next, route);
  *out = std::move(next);
  return Status::OK();
}

// ---------------------------------------------------------------------------
// Shared statics and capacity arithmetic
// ---------------------------------------------------------------------------

std::shared_ptr<RouteHandleIndex> HandleStateManager::BuildHandleCuckoo(
    const std::vector<std::pair<std::string, Handle>>& live_keys,
    uint64_t hash_seed, uint64_t capacity,
    std::vector<RouteHandleIndex::InsertFailure>* failures) {
  auto index =
      std::make_shared<RouteHandleIndex>(hash_seed,
                                         std::max<uint64_t>(64, capacity));
  if (!live_keys.empty()) {
    std::vector<RouteHandleIndex::Change> changes;
    changes.reserve(live_keys.size());
    // Identity -> handle image of the batch itself: a full build knows every
    // live identity, so ambiguous ownership questions are answered exactly
    // and no group ever enters the pending state.
    std::unordered_map<std::string, Handle> image;
    image.reserve(live_keys.size() * 2 + 1);
    for (const auto& entry : live_keys) {
      changes.push_back(
          RouteHandleIndex::Change{entry.first, entry.second, false});
      image.emplace(HashIdentityOf(entry.first, hash_seed), entry.second);
    }
    std::function<bool(const std::string&, Handle*)> is_live =
        [&image](const std::string& identity, Handle* handle) {
          const auto it = image.find(identity);
          if (it == image.end()) return false;
          *handle = it->second;
          return true;
        };
    std::vector<RouteHandleIndex::InsertFailure> scratch;
    std::vector<CollisionGroupId> pendings;
    RouteHandleIndex::ApplyContext ctx;
    ctx.failures = failures != nullptr ? failures : &scratch;
    ctx.pending_discovered = &pendings;
    ctx.is_live = &is_live;
    Status s = index->Apply(changes, &ctx);
    if (!s.ok() || !pendings.empty()) {
      s.PermitUncheckedError();
      return nullptr;
    }
  }
  return index;
}

Status HandleStateManager::ApplyTrustLoss(const RouteState* old_state,
                                          uint64_t route,
                                          std::shared_ptr<const RouteState>* out) {
  (void)route;
  if (old_state == nullptr || out == nullptr) {
    return Status::InvalidArgument("handle trust loss: null in/out");
  }
  auto state = std::make_shared<RouteState>(*old_state);
  if (state->handle != nullptr) {
    auto handle = std::make_shared<RouteHandleState>(*state->handle);
    handle->index.reset();
    state->handle = std::move(handle);
  }
  state->trust_state = RouteTrustState::kUntrusted;
  state->dirty_buckets = nullptr;
  state->cuckoo_token = nullptr;
  state->cuckoo_capacity = 0;
  state->generation += 1;
  AppendHandleRingDelta(old_state, state->generation, {}, state.get());
  *out = std::move(state);
  return Status::OK();
}

void HandleStateManager::CollectLiveHandles(
    const RouteState& state, std::unordered_map<std::string, Handle>* out) {
  out->clear();
  std::vector<const RouteKeyLogNode*> chain;
  for (const RouteKeyLogNode* node = state.keys.get(); node != nullptr;
       node = node->prev.get()) {
    chain.push_back(node);
  }
  // Oldest first: appends overwrite, delete markers remove and suppress
  // older appends of the same key.
  for (auto it = chain.rbegin(); it != chain.rend(); ++it) {
    const RouteKeyLogNode* node = *it;
    if (node->deleted != nullptr) {
      for (const auto& key : *node->deleted) out->erase(key);
    }
    if (node->appended != nullptr) {
      for (const auto& entry : *node->appended) {
        (*out)[entry.key] = static_cast<Handle>(entry.kse);
      }
    }
  }
}

Status HandleStateManager::ResolvePreBatchHandles(
    const RouteState* old_state, uint64_t hash_seed,
    const std::vector<std::string>& keys, std::vector<Handle>* handles_out) {
  if (handles_out == nullptr) {
    return Status::InvalidArgument("handle resolve: null out");
  }
  handles_out->clear();
  handles_out->reserve(keys.size());
  if (keys.empty()) return Status::OK();
  const RouteHandleState* old_handle =
      old_state != nullptr ? old_state->handle.get() : nullptr;
  std::shared_ptr<const OwnerDirectory> owners;
  std::shared_ptr<const FileHandleDirectory> files;
  SeedWriterImages(old_state, old_handle, hash_seed, &owners, &files);
  if (owners == nullptr || files == nullptr) {
    return Status::Aborted(
        "handle resolve: writer owner image unavailable; rebase required");
  }
  for (const auto& key : keys) {
    const KeyIdentity id = IdentityOfHash(SlabHash(key, hash_seed));
    const OwnerRecord* owner = owners->Lookup(id, key);
    handles_out->push_back(owner != nullptr ? owner->handle : kHandleNull);
  }
  return Status::OK();
}

uint64_t HandleStateManager::NextGrowCapacity(
    uint64_t current_capacity) const {
  const uint64_t factor = env_.growth_factor == 0 ? 2 : env_.growth_factor;
  if (current_capacity == 0) {
    return env_.initial_capacity == 0 ? 65536 : env_.initial_capacity;
  }
  if (current_capacity > (1ull << 62) / factor) return current_capacity;
  return current_capacity * factor;
}

uint64_t HandleStateManager::BuildCapacityFor(uint64_t unique_keys) const {
  const uint32_t load_pct =
      env_.target_load_factor_pct == 0 ? 90 : env_.target_load_factor_pct;
  const uint64_t required = (unique_keys * 100 + load_pct - 1) / load_pct;
  uint64_t tier = env_.initial_capacity == 0 ? 65536 : env_.initial_capacity;
  const uint64_t factor = env_.growth_factor == 0 ? 2 : env_.growth_factor;
  while (tier < required) {
    if (tier > (1ull << 62) / factor) return tier;
    tier *= factor;
  }
  return tier;
}

uint64_t HandleStateManager::ShrinkTargetCapacity(
    uint64_t current_capacity, uint64_t live_entries) const {
  const uint64_t c0 = env_.initial_capacity == 0 ? 65536 : env_.initial_capacity;
  const uint64_t factor = env_.growth_factor == 0 ? 2 : env_.growth_factor;
  if (current_capacity <= c0) return 0;
  // The smallest legal tier below the current one whose load stays inside
  // the 70% shrink band (docs section 6.2).
  std::vector<uint64_t> tiers;
  for (uint64_t t = c0; t < current_capacity; t *= factor) {
    tiers.push_back(t);
    if (t > (1ull << 62) / factor) break;
  }
  for (const uint64_t t : tiers) {
    if (live_entries * 100 <= t * 70) return t;
  }
  return 0;
}

HandleSnapshotPayload HandleStateManager::SnapshotOf(const RouteState& state,
                                                     uint64_t route) {
  HandleSnapshotPayload payload;
  payload.route = route;
  payload.generation = state.generation;
  payload.sink_shift = state.sink_shift;
  payload.cuckoo_capacity = state.cuckoo_capacity;
  payload.trust_state = state.trust_state;
  const RouteHandleState* handle = state.handle.get();
  if (handle != nullptr) {
    // Checker formula: the resident table wins, otherwise the recorded
    // geometry (a null index never means zero buckets).
    payload.bucket_count = handle->index != nullptr
                               ? handle->index->bucket_count()
                               : handle->recorded_bucket_count;
    payload.next_handle = handle->next_handle;
    if (handle->locator != nullptr) {
      for (Handle h = 1; h <= handle->locator->size(); ++h) {
        const HandleLocatorEntry& entry = handle->locator->Get(h);
        if (entry.state == HandleLocatorState::kInvalid) continue;
        payload.handles.push_back(HandleSnapshotEntry{
            h,
            entry.state == HandleLocatorState::kFile ? entry.file_number : 0,
            entry.state});
      }
    }
  } else {
    payload.next_handle = 1;
    payload.bucket_count = 0;
  }
  if (state.dirty_buckets != nullptr) {
    for (uint64_t b = 0; b < state.dirty_buckets->bucket_count(); ++b) {
      if (state.dirty_buckets->Test(b)) payload.dirty_buckets.push_back(b);
    }
  }
  for (const RouteKeyEntry& entry :
       RouteStateManager::DedupLiveKeys(state)) {
    payload.key_updates.push_back(
        HandleKeyUpdate{entry.key, static_cast<Handle>(entry.kse)});
  }
  SortKeyUpdates(&payload.key_updates, hash_seed_);
  std::vector<const RouteTombstoneLogNode*> chain;
  for (const RouteTombstoneLogNode* node = state.tombstones.get();
       node != nullptr; node = node->prev.get()) {
    chain.push_back(node);
  }
  for (auto it = chain.rbegin(); it != chain.rend(); ++it) {
    if ((*it)->tombstones != nullptr) {
      payload.tombstones.insert(payload.tombstones.end(),
                                (*it)->tombstones->begin(),
                                (*it)->tombstones->end());
    }
  }
  payload.checksum = 0;  // wire field, filled by EncodeRecords
  return payload;
}

RouteStateStats HandleStateManager::EstimateStats(
    const std::vector<std::shared_ptr<const RouteState>>& states) {
  RouteStateStats out;
  for (const auto& state_ptr : states) {
    if (state_ptr == nullptr) continue;
    const RouteState& state = *state_ptr;
    ++out.routes;
    switch (state.trust_state) {
      case RouteTrustState::kAvailable:
        ++out.routes_available;
        break;
      case RouteTrustState::kPartiallyUntrusted:
        ++out.routes_partially_untrusted;
        break;
      case RouteTrustState::kUntrusted:
        ++out.routes_untrusted;
        break;
    }
    if (state.handle != nullptr && state.handle->index != nullptr) {
      out.entries += state.handle->index->NumEntries();
      out.cuckoo_slot_bytes += state.handle->index->SlotBytes();
    }
    out.resident_capacity += state.cuckoo_capacity;
    if (state.dirty_buckets != nullptr) {
      out.dirty_buckets += state.dirty_buckets->PopCount();
    }
    std::vector<const RouteTombstoneLogNode*> chain;
    for (const RouteTombstoneLogNode* node = state.tombstones.get();
         node != nullptr; node = node->prev.get()) {
      chain.push_back(node);
    }
    for (const RouteTombstoneLogNode* node : chain) {
      if (node->tombstones != nullptr) {
        out.tombstones += node->tombstones->size();
      }
    }
  }
  return out;
}

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
