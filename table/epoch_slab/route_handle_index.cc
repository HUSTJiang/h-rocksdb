// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.

#include "table/epoch_slab/route_handle_index.h"

#include <algorithm>
#include <atomic>
#include <array>
#include <cassert>
#include <cstdio>
#include <cstdlib>
#include <cstring>

namespace ROCKSDB_NAMESPACE {
namespace epoch {

// Debug aid for chunk-pool memory accounting; inert unless the env var is set.
__attribute__((destructor)) void DumpChunkPoolStats() {
  if (std::getenv("EPOCH_CHUNK_POOL_DEBUG") == nullptr) return;
  size_t free_blocks = 0;
  size_t block_bytes = 0;
  size_t misses = 0;
  size_t released = 0;
  size_t hot_blocks = 0;
  size_t cold_blocks = 0;
  size_t madvised = 0;
  ChunkBlockPool::Stats(&free_blocks, &block_bytes, &misses, &released);
  ChunkBlockPool::RetainedStats(&hot_blocks, &cold_blocks, &madvised);
  std::fprintf(stderr,
               "CHUNK_POOL free_blocks=%zu free_bytes=%zu block_bytes=%zu "
               "misses=%zu released=%zu hot_blocks=%zu cold_blocks=%zu "
               "madvised=%zu\n",
               free_blocks, free_blocks * block_bytes, block_bytes, misses,
               released, hot_blocks, cold_blocks, madvised);
}

namespace {
std::atomic<uint64_t>& LiveInstancesCounter() {
  static std::atomic<uint64_t> counter{0};
  return counter;
}
}  // namespace

uint64_t RouteHandleIndex::DebugLiveInstances() {
  return LiveInstancesCounter().load(std::memory_order_relaxed);
}

namespace {
std::string HashKeyOf(const SlabKeyHash& hash) {
  std::string key(sizeof(hash.low64) + sizeof(hash.high64), '\0');
  std::memcpy(key.data(), &hash.low64, sizeof(hash.low64));
  std::memcpy(key.data() + sizeof(hash.low64), &hash.high64,
              sizeof(hash.high64));
  return key;
}



// Insertion-order identity dedup for the sink retire/remap loops. These sets
// are rebuilt per (task, route) and hold a few hundred entries; the
// node-based unordered_set's per-insert allocation and hashing showed up as
// >1% of the fill profile. Linear probing over a reused thread-local buffer
// keeps the same first-wins semantics with no per-call allocation. Identities
// are never 0 (callers filter fingerprint == 0), so 0 marks an empty slot.
class IdentityDedup {
 public:
  explicit IdentityDedup(size_t expected) {
    size_t cap = 16;
    while (cap < expected * 2) cap <<= 1;
    std::vector<uint32_t>& table = Scratch();
    table.assign(cap, 0);
    mask_ = cap - 1;
  }
  bool Insert(uint32_t identity) {
    std::vector<uint32_t>& table = Scratch();
    uint32_t h = identity ^ (identity >> 16);
    h *= 0x9E3779B1u;
    size_t i = h & mask_;
    while (table[i] != 0) {
      if (table[i] == identity) return false;
      i = (i + 1) & mask_;
    }
    table[i] = identity;
    return true;
  }

 private:
  static std::vector<uint32_t>& Scratch() {
    static thread_local std::vector<uint32_t> scratch;
    return scratch;
  }
  size_t mask_ = 0;
};

// Minimum bucket count (D-001 identity floor): identity strength is
// 16 + log2(B) bits, so B >= 8192 locks a 29-bit floor that no later change
// may silently lower (buckets only grow with load from here).
constexpr uint64_t kRouteBucketCountFloor = 8192;
constexpr uint64_t kRouteReserveForBucketFloor =
    (kRouteBucketCountFloor * 36) / 10;
}  // namespace

RouteHandleIndex::RouteHandleIndex(uint64_t hash_seed,
                                   uint64_t reserve_entries)
    : hash_seed_(hash_seed),
      capacity_(std::max<uint64_t>(reserve_entries,
                                   kRouteReserveForBucketFloor)),
      core_(capacity_) {
  LiveInstancesCounter().fetch_add(1, std::memory_order_relaxed);
}

RouteHandleIndex::RouteHandleIndex() {
  LiveInstancesCounter().fetch_add(1, std::memory_order_relaxed);
}

RouteHandleIndex::~RouteHandleIndex() {
  LiveInstancesCounter().fetch_sub(1, std::memory_order_relaxed);
}

std::shared_ptr<RouteHandleIndex> RouteHandleIndex::Clone() const {
  auto result = std::make_shared<RouteHandleIndex>();
  result->hash_seed_ = hash_seed_;
  result->capacity_ = capacity_;
  result->marker_slots_ = marker_slots_;
  result->core_.CopyStateFrom(core_);
  return result;
}

// Static twin of CandidateBuckets for seal/recovery paths without a resident
// table: the formulas mirror Cuckoo32Core::CandidateFirst/AlternateBucket
// exactly (route_handle_index_test locks the equivalence).
void RouteHandleIndex::CandidateBucketsFor(uint64_t bucket_count,
                                           uint16_t fingerprint, uint16_t aux,
                                           uint64_t* b1, uint64_t* b2) {
  if (bucket_count == 0) {
    *b1 = 0;
    *b2 = 0;
    return;
  }
  const uint64_t half = bucket_count / 2;
  if (half == 0) {
    *b1 = 0;
    *b2 = 0;
    return;
  }
  const uint64_t pivot_half = CuckooFastRange64(
      CuckooMixHint(static_cast<uint16_t>(fingerprint ^ kCuckooPairHintSalt)),
      half);
  const uint64_t first = pivot_half + (BucketInputFromAux(aux) % half) + 1;
  const uint64_t pivot = 2 * pivot_half;
  *b1 = first;
  *b2 = pivot >= first ? pivot - first : pivot + bucket_count - first;
}

bool RouteHandleIndex::FindPayload(const SlabKeyHash& hash,
                                   uint16_t fingerprint, uint64_t* slot_index,
                                   bool* in_stash) const {
  // The stash signature is only consumed by the (bounded) overflow probe;
  // skipping the mix on the common empty-stash table is semantics-free.
  const uint32_t signature =
      core_.StashEntries() != 0 ? Signature(hash) : 0;
  return core_.Find(BucketInputFromAux(HandleAuxBits(hash.high64)),
                    fingerprint, FingerprintMatchBits(fingerprint),
                    kFingerprintMatchMask, signature, slot_index,
                    in_stash);
}

HandleProbe RouteHandleIndex::ProbeHandle(const SlabKeyHash& hash) const {
  uint64_t b1 = 0;
  uint64_t b2 = 0;
  CandidateBuckets(hash, &b1, &b2);
  return ProbeHandle(hash, b1, b2);
}

RouteHandleIndex::GroupProbe RouteHandleIndex::Probe(
    const SlabKeyHash& hash) const {
  uint64_t b1 = 0;
  uint64_t b2 = 0;
  CandidateBuckets(hash, &b1, &b2);
  return Probe(hash, b1, b2);
}

Status RouteHandleIndex::Apply(const std::vector<Change>& changes) {
  ApplyContext ctx;
  return Apply(changes, &ctx);
}

Status RouteHandleIndex::ApplyCompact(
    const std::vector<CompactChange>& changes, ApplyContext* ctx,
    size_t limit) {
  ApplyContext local_ctx;
  if (ctx == nullptr) ctx = &local_ctx;
  if (changes.empty() || limit == 0) return Status::OK();
  if (core_.bucket_count() == 0) {
    return Status::InvalidArgument(
        "route handle index: zero-capacity compact update");
  }
  const size_t count = std::min(limit, changes.size());
  for (size_t i = 0; i < count; ++i) {
    const auto& change = changes[i];
    if (change.fingerprint == 0 || change.handle == kHandleNull ||
        change.handle > kHandleMax) {
      return Status::InvalidArgument(
          "route handle index: invalid compact change");
    }
  }

  core_.BeginMutation();
  struct MutationGuard {
    Core* core;
    ~MutationGuard() { core->EndMutation(); }
  } mutation_guard{&core_};

  // The input is Version ordered. Repeated compact identities denote the
  // same physical Cuckoo evidence class, so the first (newest) record wins.
  // Full-key collisions are intentionally handled by candidate validation and
  // route-local fallback; no resident collision table is maintained. Callers
  // that already collapsed identities (the projection builders) skip this map
  // entirely (docs 7.5.2 F1).
  const bool dedup_identities = ctx == nullptr || !ctx->identities_unique;
  std::unordered_map<uint32_t, bool> seen;
  if (dedup_identities) {
    seen.reserve(count * 2 + 1);
  }
  for (size_t change_index = 0; change_index < count; ++change_index) {
    const auto& change = changes[change_index];
    if (dedup_identities) {
      const uint32_t identity =
          CompactClassKey(core_.bucket_count(), change.fingerprint,
                          change.aux);
      if (!seen.emplace(identity, true).second) continue;
    }

    // Probe-only path: see RemapCompactHandles.
    const uint32_t signature =
        core_.StashEntries() != 0
            ? CompactSignature(change.fingerprint, change.aux)
            : 0;
    uint64_t b1 = 0;
    uint64_t b2 = 0;
    CandidateBucketsFor(core_.bucket_count(), change.fingerprint, change.aux,
                        &b1, &b2);
    uint64_t slot = 0;
    bool in_stash = false;
    const bool found = core_.FindBuckets(
        FingerprintMatchBits(change.fingerprint), kFingerprintMatchMask,
        signature, b1, b2, &slot, &in_stash);
    const uint32_t payload = Pack(change.fingerprint, change.handle);
    if (found) {
      const uint32_t prior =
          in_stash
              ? static_cast<uint32_t>(
                    core_.LoadStash(static_cast<uint32_t>(slot)))
              : core_.LoadSlot(slot);
      if (IdentityTraced(change.fingerprint, change.aux)) {
        std::fprintf(stderr,
                     "[idtrace] core-replace-slots fp=%04x aux=%04x b1=%llu "
                     "b2=%llu slot=%llu in_stash=%d prior=%u\n",
                     static_cast<unsigned>(change.fingerprint),
                     static_cast<unsigned>(change.aux),
                     static_cast<unsigned long long>(b1),
                     static_cast<unsigned long long>(b2),
                     static_cast<unsigned long long>(slot),
                     in_stash ? 1 : 0,
                     static_cast<unsigned>(UnpackHandle(prior)));
      }
      TraceIdentityEvent("core-replace", change.fingerprint, change.aux,
                         slot | (in_stash ? (1ull << 40) : 0),
                         UnpackHandle(prior));
      if (in_stash) {
        const uint32_t old =
            static_cast<uint32_t>(core_.LoadStash(static_cast<uint32_t>(slot)));
        if (IsMarkerPayload(old)) --marker_slots_;
        core_.StoreStash(static_cast<uint32_t>(slot),
                         (static_cast<uint64_t>(signature) << 32) | payload);
      } else {
        if (IsMarkerPayload(core_.LoadSlot(slot))) --marker_slots_;
        core_.StoreSlot(slot, payload);
      }
      continue;
    }

    uint64_t fail_first = 0;
    uint64_t fail_second = 0;
    if (core_.InsertPayload(BucketInputFromAux(change.aux),
                            change.fingerprint, payload, signature,
                            &fail_first, &fail_second)) {
      if (IdentityTraced(change.fingerprint, change.aux)) {
        uint64_t loc_slot = 0;
        bool loc_stash = false;
        uint32_t loc_entry = 0;
        core_.FindBuckets(FingerprintMatchBits(change.fingerprint),
                          kFingerprintMatchMask, signature, b1, b2, &loc_slot,
                          &loc_stash, &loc_entry);
        std::fprintf(stderr,
                     "[idtrace] core-insert-slots fp=%04x aux=%04x b1=%llu "
                     "b2=%llu slot=%llu in_stash=%d handle=%u\n",
                     static_cast<unsigned>(change.fingerprint),
                     static_cast<unsigned>(change.aux),
                     static_cast<unsigned long long>(b1),
                     static_cast<unsigned long long>(b2),
                     static_cast<unsigned long long>(loc_slot),
                     loc_stash ? 1 : 0,
                     static_cast<unsigned>(UnpackHandle(loc_entry)));
        TraceIdentityEvent("core-insert", change.fingerprint, change.aux,
                           loc_slot | (loc_stash ? (1ull << 40) : 0),
                           UnpackHandle(loc_entry));
      }
      core_.AddEntry();
      continue;
    }
    if (ctx->failures == nullptr) {
      return Status::Incomplete(
          "route handle cuckoo: compact insert capacity exhausted");
    }
    ctx->failures->push_back(InsertFailure{fail_first, fail_second});
  }
  return Status::OK();
}

uint64_t RouteHandleIndex::RemapCompactHandles(
    const std::vector<CompactChange>& records,
    const std::set<Handle>& consumed) {
  if (records.empty() || consumed.empty() || core_.bucket_count() == 0) {
    return 0;
  }
  core_.BeginMutation();
  struct MutationGuard {
    Core* core;
    ~MutationGuard() { core->EndMutation(); }
  } mutation_guard{&core_};
  // The retired set is an 8-bit handle namespace; a 256-bit membership map
  // answers the per-record test with one shift instead of a tree lookup on
  // the install hot path.
  std::array<uint64_t, 4> consumed_bits{};
  for (Handle h : consumed) {
    if (h <= kHandleMax) {
      consumed_bits[h >> 6] |= (1ull << (h & 63));
    }
  }
  IdentityDedup seen(records.size());
  uint64_t rewritten = 0;
  for (const auto& record : records) {
    if (record.fingerprint == 0 || record.handle == kHandleNull ||
        record.handle > kHandleMax) {
      continue;
    }
    const uint32_t identity =
        (static_cast<uint32_t>(record.fingerprint) << 16) | record.aux;
    if (!seen.Insert(identity)) continue;
    // Probe-only path: the signature is consumed only by the (bounded) stash
    // probe, so skip the mix on the common empty-stash table.
    const uint32_t signature =
        core_.StashEntries() != 0
            ? CompactSignature(record.fingerprint, record.aux)
            : 0;
    uint64_t b1 = 0;
    uint64_t b2 = 0;
    CandidateBucketsFor(core_.bucket_count(), record.fingerprint, record.aux,
                        &b1, &b2);
    uint64_t slot = 0;
    bool in_stash = false;
    uint32_t payload = 0;
    if (!core_.FindBuckets(FingerprintMatchBits(record.fingerprint),
                           kFingerprintMatchMask, signature, b1, b2, &slot,
                           &in_stash, &payload)) {
      continue;
    }
    if (in_stash) {
      payload = static_cast<uint32_t>(
          core_.LoadStash(static_cast<uint32_t>(slot)));
    }
    const Handle resident = UnpackHandle(payload);
    if (resident == kHandleNull ||
        (consumed_bits[resident >> 6] & (1ull << (resident & 63))) == 0) {
      continue;
    }
    TraceIdentityEvent("scatter-remap", record.fingerprint, record.aux, 0,
                       record.handle);
    const uint32_t replacement = Pack(record.fingerprint, record.handle);
    if (in_stash) {
      core_.StoreStash(static_cast<uint32_t>(slot),
                       (static_cast<uint64_t>(signature) << 32) | replacement);
    } else {
      core_.StoreSlot(slot, replacement);
    }
    ++rewritten;
  }
  return rewritten;
}

Status RouteHandleIndex::Apply(const std::vector<Change>& changes,
                               ApplyContext* ctx) {
  ApplyContext local_ctx;
  if (ctx == nullptr) ctx = &local_ctx;
  if (changes.empty()) return Status::OK();
  if (core_.bucket_count() == 0) {
    return Status::InvalidArgument("route handle index: zero-capacity update");
  }
  for (const auto& change : changes) {
    if (!change.remove &&
        (change.handle == kHandleNull || change.handle > kHandleMax)) {
      return Status::InvalidArgument(
          "route handle index: handle out of 8-bit namespace");
    }
  }
  core_.BeginMutation();
  struct MutationGuard {
    Core* core;
    ~MutationGuard() { core->EndMutation(); }
  } mutation_guard{&core_};

  std::vector<SlabKeyHash> hashes;
  hashes.reserve(changes.size());
  std::vector<uint16_t> auxes;
  auxes.reserve(changes.size());
  for (const auto& change : changes) {
    hashes.push_back(SlabHash(change.key, hash_seed_));
    auxes.push_back(HandleAuxBits(hashes.back().high64));
  }

  // Identity of one change (128-bit full-key hash). Upserts of the same key
  // inside one batch collapse to the last version; removes are kept in order
  // and applied individually, so an upsert-then-remove of the same key first
  // replaces the entry and then seals it with the tombstone marker.
  std::unordered_map<std::string, size_t> last_upsert;
  last_upsert.reserve(changes.size() * 2 + 1);
  for (size_t i = 0; i < changes.size(); ++i) {
    if (changes[i].remove) continue;
    last_upsert[HashKeyOf(hashes[i])] = i;
  }

  for (size_t change_index = 0; change_index < changes.size();
       ++change_index) {
    const auto& change = changes[change_index];
    const SlabKeyHash hash = hashes[change_index];
    const std::string identity = HashKeyOf(hash);
    if (!change.remove && last_upsert[identity] != change_index) {
      continue;  // superseded by a later version in this batch
    }
    const uint16_t fingerprint = Fingerprint(hash.high64);

    uint64_t index = 0;
    bool in_stash = false;
    const bool found = FindPayload(hash, fingerprint, &index, &in_stash);

    if (change.remove) {
      // Tombstone seal (D-003, index-beta DeleteWithData shape): overwrite
      // the entry with the marker payload so later probes of this class fall
      // back to the SST-level delete arbitration. Absent keys are skipped:
      // no marker is inserted for a key the table never placed. A remove
      // carrying a non-null handle seals only the entry naming that handle
      // (precise (fp, h) delete, sink merge pass) and leaves a re-homed or
      // collided entry untouched.
      if (!found) continue;
      uint32_t stored =
          in_stash ? static_cast<uint32_t>(
                         core_.LoadStash(static_cast<uint32_t>(index)))
                   : core_.LoadSlot(index);
      if (change.handle != kHandleNull &&
          UnpackHandle(stored) != change.handle) {
        continue;
      }
      const bool was_marker = IsMarkerPayload(stored);
      const uint32_t marker = MarkerPayload(fingerprint);
      if (in_stash) {
        const uint32_t signature = Signature(hash);
        core_.StoreStash(static_cast<uint32_t>(index),
                         (static_cast<uint64_t>(signature) << 32) | marker);
      } else {
        core_.StoreSlot(index, marker);
      }
      if (!was_marker) ++marker_slots_;
      continue;
    }

    if (change.handle == kHandleNull || change.handle > kHandleMax) {
      // Unreachable: validated up front; kept as a defensive invariant.
      return Status::Corruption("route handle index: bad handle in batch");
    }
    const uint32_t payload = Pack(fingerprint, change.handle);
    if (found) {
      // Blind newest-wins replace (D-004, index-beta UpsertUniqueExact
      // shape): under D-001' placement the fingerprint-matching entry in the
      // pair is this compact identity's own representative (or a benign
      // same-class duplicate), never another identity's, so the replace is an
      // upsert. Overwriting a marker resurrects the slot (marker lifecycle is
      // automatic).
      if (in_stash) {
        const uint32_t signature = Signature(hash);
        const uint32_t old = static_cast<uint32_t>(
            core_.LoadStash(static_cast<uint32_t>(index)));
        if (IsMarkerPayload(old)) --marker_slots_;
        core_.StoreStash(static_cast<uint32_t>(index),
                         (static_cast<uint64_t>(signature) << 32) | payload);
      } else {
        if (IsMarkerPayload(core_.LoadSlot(index))) --marker_slots_;
        core_.StoreSlot(index, payload);
      }
      continue;
    }
    uint64_t fail_first = 0;
    uint64_t fail_second = 0;
    if (core_.InsertPayload(BucketInputFromAux(auxes[change_index]),
                            fingerprint, payload, Signature(hash), &fail_first,
                            &fail_second)) {
      core_.AddEntry();
    } else if (ctx->failures != nullptr) {
      // Attributable failure: the whole candidate bucket pair of this key
      // cannot represent it, so both buckets are reported for dirty marking.
      // Later changes of the batch still apply, so the missing-key set is
      // exactly the failure set.
      ctx->failures->push_back(InsertFailure{fail_first, fail_second});
    } else {
      return Status::Incomplete(
          "route handle cuckoo: insert failed, capacity exhausted");
    }
  }
  return Status::OK();
}

uint64_t RouteHandleIndex::RemoveCompactHandles(
    const std::vector<CompactChange>& handles,
    const std::set<Handle>& retired) {
  if (handles.empty() || retired.empty() || core_.bucket_count() == 0) return 0;
  // 256-bit membership map for the 8-bit handle namespace (see
  // RemapCompactHandles); the per-record tree lookup dominated the sink
  // retire loop.
  std::array<uint64_t, 4> retired_bits{};
  for (Handle h : retired) {
    if (h <= kHandleMax) {
      retired_bits[h >> 6] |= (1ull << (h & 63));
    }
  }
  core_.BeginMutation();
  struct MutationGuard {
    Core* core;
    ~MutationGuard() { core->EndMutation(); }
  } mutation_guard{&core_};
  IdentityDedup seen(handles.size());
  uint64_t removed = 0;
  for (const auto& change : handles) {
    if (change.fingerprint == 0 || change.handle == kHandleNull ||
        change.handle > kHandleMax) {
      continue;
    }
    const uint32_t identity =
        (static_cast<uint32_t>(change.fingerprint) << 16) | change.aux;
    if (!seen.Insert(identity)) continue;
    uint64_t b1 = 0;
    uint64_t b2 = 0;
    CandidateBucketsFor(core_.bucket_count(), change.fingerprint, change.aux,
                        &b1, &b2);
    uint64_t slot = 0;
    bool in_stash = false;
    uint32_t entry = 0;
    if (!core_.FindBuckets(FingerprintMatchBits(change.fingerprint),
                           kFingerprintMatchMask,
                           CompactSignature(change.fingerprint, change.aux),
                           b1, b2, &slot, &in_stash, &entry)) {
      continue;
    }
    if (in_stash) {
      entry = static_cast<uint32_t>(
          core_.LoadStash(static_cast<uint32_t>(slot)));
    }
    const Handle resident = UnpackHandle(entry);
    if (entry == 0 || IsMarkerPayload(entry) ||
        (retired_bits[resident >> 6] & (1ull << (resident & 63))) == 0) {
      continue;
    }
    TraceIdentityEvent("sink-remove", change.fingerprint, change.aux, 0,
                       resident);
    if (in_stash) {
      // Keep a non-zero tombstone in the open-addressed stash chain; the
      // core treats a zero signature as reusable and continues probing.
      core_.StoreStash(static_cast<uint32_t>(slot), 1);
      core_.RemoveEntry();
      core_.RemoveStashEntry();
      ++removed;
    } else {
      // Seal the class slot with a D-003 tombstone instead of zeroing it.
      // Under D-001' placement the slot is only reachable by its own compact
      // identity class. The stored handle proves that the class's newest
      // writer was re-homed to bottom, but a later record of the same class
      // may still live in a non-bottom file. Zeroing would turn that class's
      // probe into an authoritative clean miss. The marker makes every probe
      // of the class fall back to the route walk: correct for the re-homed
      // identity (bottom serves it).
      core_.StoreSlot(slot, MarkerPayload(change.fingerprint));
      ++marker_slots_;
      ++removed;
    }
  }
  return removed;
}

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
