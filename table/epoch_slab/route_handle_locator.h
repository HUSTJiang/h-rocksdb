// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).
//
// Route-level handle -> physical file directory (docs/handle_locator_design.md
// sections 4.2, 4.3 and 13.2).
//
// The locator is a route-level map, not a per-key map:
//   route locator[handle] = {file_number, locator_generation, state}
// A direct hit is a single array index: no binary search, no epoch decode,
// no layer walk, no Bundle/Bitmap query.
//
// The directory is immutable after publication. Mutations (flush allocation,
// scatter remap, sink retire) build a new directory sharing every untouched
// 64-entry chunk with its parent, so an ordinary publication copies only the
// affected chunks. Error semantics are fixed: Get() on handle 0, beyond the
// current namespace, or on a never-assigned entry returns the kInvalid
// sentinel, never a default file number. Callers route kInvalid, kEmpty and
// kRetired uniformly into the fallback; none of them is an authoritative
// miss.

#pragma once

#include <array>
#include <cstdint>
#include <memory>
#include <vector>

#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "table/epoch_slab/handle_types.h"
#include "table/epoch_slab/route_handle_index.h"
#include "table/epoch_slab/slab_trust.h"
#include "table/epoch_slab/slab_types.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {

enum class HandleLocatorState : uint8_t {
  kInvalid = 0,  // never assigned in this view
  kFile = 1,     // locator points at a physical SST
  kEmpty = 2,    // explicit logical empty slot (scatter empty output)
  kRetired = 3,  // no live key references this handle anymore
};

struct HandleLocatorEntry {
  uint64_t file_number = 0;  // 0 unless state == kFile
  uint64_t locator_generation = 0;
  HandleLocatorState state = HandleLocatorState::kInvalid;
};

struct HandleRemap {
  Handle handle = kHandleNull;
  uint64_t file_number = 0;  // ignored when empty == true
  bool empty = false;
};

// Probabilistic live-key gate for the flush write path. One segment is
// 2^19 bits (64KB) holding up to kKeysPerSegment identities at ~1% FP;
// a route opens a new segment when the tail fills, so appends cost one
// 64KB COW copy plus O(batch) bit sets and queries touch every segment.
// Bits are add-only (deletes leave stale bits): a NEGATIVE answer proves
// absence exactly, a positive answer falls through to the canonical scan.
// An empty segment list means "unknown" (behave as all-positive); it is
// only ever populated from a full canonical image (rebase, trust rebuild,
// or the oracle's lazy heal), never synthesized incrementally.
struct RouteLiveBloom {
  static constexpr uint64_t kBits = 1ull << 19;
  static constexpr uint64_t kWords = kBits / 64;
  static constexpr uint64_t kHashes = 4;
  static constexpr uint64_t kKeysPerSegment = 50000;
  std::array<uint64_t, kWords> words;
  RouteLiveBloom() { words.fill(0); }
};

// Appends a batch of `identities` (16-byte hash128 each) to the segment
// list with a single copy-on-write on the tail segment. `is_fresh_route`
// must be true only when no live key can predate this publication (first
// touch); otherwise an empty list is carried as-is (unknown) instead of
// synthesizing a partial gate.
void RouteLiveBloomAddBatch(
    const std::vector<std::shared_ptr<const RouteLiveBloom>>& src,
    uint64_t src_adds, bool is_fresh_route,
    const std::vector<std::string>& identities,
    std::vector<std::shared_ptr<const RouteLiveBloom>>* dst,
    uint64_t* dst_adds);
// Allocation-free overload on pre-hashed identities (KeyIdentity{lo, hi});
// bit-identical to the string overload for well-formed 16-byte identities.
void RouteLiveBloomAddBatch(
    const std::vector<std::shared_ptr<const RouteLiveBloom>>& src,
    uint64_t src_adds, bool is_fresh_route,
    const std::vector<KeyIdentity>& identities,
    std::vector<std::shared_ptr<const RouteLiveBloom>>* dst,
    uint64_t* dst_adds);
// True when any segment may contain `identity` (or the gate is unknown).
bool RouteLiveBloomMayContain(
    const std::vector<std::shared_ptr<const RouteLiveBloom>>& segments,
    const std::string& identity);
// Allocation-free variant on a pre-hashed identity.
bool RouteLiveBloomMayContainHash(
    const std::vector<std::shared_ptr<const RouteLiveBloom>>& segments,
    uint64_t low64, uint64_t high64);

class LocatorDirectory {
 public:
  static constexpr uint32_t kChunkEntries = 64;
  static constexpr uint32_t kMaxHandles = 256;  // 8-bit namespace
  static constexpr uint32_t kMaxChunks = kMaxHandles / kChunkEntries;

  LocatorDirectory() = default;

  // Number of handles in the current namespace (handles are 1..size).
  uint32_t size() const { return size_; }
  uint64_t generation() const { return generation_; }

  // Fixed error semantics (design section 13.2): out-of-namespace handles
  // (including 0) and never-assigned entries yield the kInvalid sentinel.
  const HandleLocatorEntry& Get(Handle h) const {
    if (h == kHandleNull || h > size_) return kInvalidEntry();
    const auto& chunk = chunks_[(h - 1) / kChunkEntries];
    if (!chunk) return kInvalidEntry();
    return (*chunk)[(h - 1) % kChunkEntries];
  }

  // Full-image install for snapshot publications (recovery, rebase,
  // rollover fold): sets every entry's file/state in one step stamped with
  // `generation`, including kRetired markers (unlike ExtendAndRemap, which
  // can only publish kFile/kEmpty). `entries` must be unique and ascending
  // by handle; every handle must be within (0, new_size]; kFile entries
  // need a non-zero file number. A fresh directory (no generation advance
  // required: the caller owns the forward-only snapshot chain).
  struct ImageEntry {
    Handle handle = kHandleNull;
    uint64_t file_number = 0;  // meaningful iff state == kFile
    HandleLocatorState state = HandleLocatorState::kInvalid;
  };
  Status InstallImage(uint32_t new_size, const std::vector<ImageEntry>& entries,
                      uint64_t generation, LocatorDirectory* out) const;
  // Grows the namespace to `new_size` (new slots start kInvalid) and applies
  // `remaps` in one step (flush allocation). `new_generation` must exceed
  // generation(); remaps must be unique and ascending by handle, every
  // handle within the new namespace. Touched entries are stamped with
  // `new_generation`. Only touched chunks are copied.
  Status ExtendAndRemap(uint32_t new_size,
                        const std::vector<HandleRemap>& remaps,
                        uint64_t new_generation, LocatorDirectory* out) const;

  // Scatter remap: every handle keeps its identity, only the file/empty
  // target changes (design section 6.2). Same ordering/uniqueness contract
  // as ExtendAndRemap; handles must already exist. Touched entries are
  // stamped with `new_generation`. Only touched chunks are copied.
  Status ApplyRemap(const std::vector<HandleRemap>& remaps,
                    uint64_t new_generation, LocatorDirectory* out) const;

  // Sink retire: moves the handles to kRetired (design section 8.3). Handles
  // must already exist. Only touched chunks are copied.
  Status Retire(const std::vector<Handle>& handles, uint64_t new_generation,
                LocatorDirectory* out) const;

  // Test/diagnostic: chunk sharing identity. Equal pointers across
  // directories prove an untouched chunk was shared rather than copied.
  const void* ChunkIdentity(uint32_t chunk) const {
    return chunk < kMaxChunks ? chunks_[chunk].get() : nullptr;
  }

  uint64_t EstimatedBytes() const {
    uint64_t bytes = sizeof(*this);
    for (const auto& c : chunks_) {
      if (c) bytes += sizeof(HandleLocatorEntry) * kChunkEntries;
    }
    return bytes;
  }

  static const HandleLocatorEntry& kInvalidEntry() {
    static const HandleLocatorEntry invalid;
    return invalid;
  }

 private:
  using Chunk = std::array<HandleLocatorEntry, kChunkEntries>;

  // Copies chunk `chunk` (allocating a zeroed one when absent) into `out`.
  static std::shared_ptr<Chunk> DetachChunk(
      const std::array<std::shared_ptr<const Chunk>, kMaxChunks>& chunks,
      uint32_t chunk);

  std::array<std::shared_ptr<const Chunk>, kMaxChunks> chunks_{};
  uint32_t size_ = 0;
  uint64_t generation_ = 0;
};

// Per-handle live-key reference counts (design section 6.1): a new key or an
// update to a new SST increments the new handle and decrements the old one;
// a sink that truly removes a key decrements its handle; an ordinary scatter
// never touches the counts. Immutable after publication; a batch copies the
// (at most 256-word) vector once.
class HandleRefTable {
 public:
  HandleRefTable() = default;

  uint32_t size() const {
    return counts_ != nullptr ? static_cast<uint32_t>(counts_->size()) - 1 : 0;
  }

  uint32_t Get(Handle h) const {
    if (counts_ == nullptr || h >= counts_->size()) return 0;
    return (*counts_)[h];
  }

  // Applies one batch: `inc` handles gain one reference, `dec` handles lose
  // one (saturating at zero; decrementing an unreferenced handle is a caller
  // bug and fails the batch). Grows the namespace to `new_size` first.
  Status ApplyBatch(uint32_t new_size, const std::vector<Handle>& inc,
                    const std::vector<Handle>& dec, HandleRefTable* out) const;

  uint64_t EstimatedBytes() const {
    return sizeof(*this) +
           (counts_ != nullptr ? counts_->size() * sizeof(uint32_t) : 0);
  }

 private:
  // Index 0 is unused (handle 0 is null); counts_[h] is handle h's refs.
  std::shared_ptr<const std::vector<uint32_t>> counts_;
};

// Immutable per-route lookup view published through the engine snapshot
// (design section 4.2). Readers pin one EpochSnapshot and read the view
// without locks; publication replaces the whole view atomically.
struct RouteHandleView {
  uint64_t generation = 0;
  uint64_t latest_sequence_watermark = 0;
  uint8_t handle_bits = kHandleBits;  // fixed 8; kept for validation
  std::shared_ptr<const RouteHandleIndex> index;
  std::shared_ptr<const LocatorDirectory> locator;
  std::shared_ptr<const HandleRefTable> refs;
  // Non-null iff trust == kPartiallyUntrusted.
  std::shared_ptr<const DirtyBucketBitset> dirty_buckets;
  RouteTrustState trust = RouteTrustState::kAvailable;

  bool trusted() const { return trust != RouteTrustState::kUntrusted; }
};

// Writer-side per-route handle state. In handle-locator mode the engine
// keeps one of these per route inside RouteState (alongside the canonical
// key log, which stays shared with the KSE path). `index == nullptr` iff
// the route is Untrusted; the locator/refs/allocator survive trust loss so
// a later rebuild or rebase can resume from the canonical image.
struct RouteHandleState {
  std::shared_ptr<const RouteHandleIndex> index;
  std::shared_ptr<const LocatorDirectory> locator;
  std::shared_ptr<const HandleRefTable> refs;
  // Committed bucket space of the route table (0 when never funded). Survives
  // deferred recovery replay and trust loss so a later funded rebuild can
  // validate against the recorded geometry; equal to index->bucket_count()
  // whenever the index is resident.
  uint64_t recorded_bucket_count = 0;
  // Set when a Manifest replay stream broke its generation chain (a lost
  // or unreadable record): the canonical log can no longer vouch for every
  // live key, so the route is frozen (no allocations, no table) and reads
  // fall back until a RebaseRoute re-resolves every key through the
  // physical files, which heals the flag (design section 14.3).
  bool replay_poisoned = false;
  // Monotonic allocator cursor: the next fresh handle. Handles are never
  // reused by the normal path (free-list reuse is rebase-only, and rebase
  // reassigns densely from 1, resetting this cursor).
  Handle next_handle = 1;
  // Probabilistic live-key gate (see RouteLiveBloom): add-only segment
  // list, carried by copy across publications that do not rebuild the key
  // set. Empty means unknown (scan fallback), never partial.
  std::vector<std::shared_ptr<const RouteLiveBloom>> live_bloom;
  // Identities added to the tail segment (saturates at kKeysPerSegment,
  // then a fresh segment opens).
  uint64_t live_bloom_adds = 0;
};

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
