// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).
//
// Route-level handle -> physical file directory
// (docs/epoch_simple_unified_design.md sections 1 and 9).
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
// sentinel, never a default file number. Callers route kInvalid and kRetired
// uniformly into the fallback; neither is an authoritative miss.

#pragma once

#include <array>
#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>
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
  kRetired = 2,  // no live key references this handle anymore
};

struct HandleLocatorEntry {
  uint64_t file_number = 0;  // 0 unless state == kFile
  uint64_t locator_generation = 0;
  HandleLocatorState state = HandleLocatorState::kInvalid;
};

struct HandleRemap {
  Handle handle = kHandleNull;
  uint64_t file_number = 0;  // physical target of the remap
};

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
  // `generation`, including kRetired markers. `entries` must be unique and
  // ascending by handle; every handle must be within (0, new_size]; kFile
  // entries need a non-zero file number. A fresh directory (no generation
  // advance required: the caller owns the forward-only snapshot chain).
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

  // Scatter remap: every handle keeps its identity, only the physical file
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
//
// P4 evaluation (refs vs. the side-block claim registry): production reads
// never consult a count. Handle lifetime safety is owned by two other
// planes - the immutable LocatorDirectory answers "which file does handle H
// name" for reads/retire/remap, and EpochSideBlockRegistry's claims keep an
// uninstalled output from reusing a handle that a live side block still
// names. A merge is therefore *possible*: drop the counts and keep the
// locator as the only per-handle truth. It was rejected because the
// maintenance cost is already O(#handles) with a <=255-word vector (one
// allocation per route publication, measured in the noise of the projection
// build), while the ref contract is documented and directly asserted by the
// projection/refs tests; deleting it would rewrite that contract for a gain
// far below any measurable threshold. The class is kept as the documented
// per-handle occupancy record.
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
  Status ReleaseHandles(uint32_t new_size, const std::vector<Handle>& handles,
                        HandleRefTable* out) const;

 private:
  // Index 0 is unused (handle 0 is null); counts_[h] is handle h's refs.
  std::shared_ptr<const std::vector<uint32_t>> counts_;
};
}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
