// Copyright (c) 2011-present, Facebook, Inc. All rights reserved.
// Licensed under the Apache 2.0 License (see LICENSE.Apache).
#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <new>
#include <type_traits>
#include <vector>

#include "rocksdb/status.h"
#include "table/epoch_slab/read_capsule.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {

// Capacity changes never change this equivalence relation. Increasing bits
// requires complete capsule evidence, rather than enumeration of folded C.
struct ReadClassSpec {
  uint32_t permutation_seed = 0;
  uint8_t bits = 0;
  uint32_t ClassOf(uint32_t identity) const;
  uint64_t universe() const { return uint64_t{1} << bits; }
};

// Shared allocation account includes the allocator's actual chunk/control
// allocations across published, building and pinned retired images. Small
// routes allocate their actual byte count, not a minimum arena page.
class ReadProjectionArena
    : public std::enable_shared_from_this<ReadProjectionArena> {
 public:
  struct Chunk;
  std::shared_ptr<Chunk> NewChunk(size_t bytes);
  std::shared_ptr<Chunk> CloneChunk(const Chunk& source);
  void* Allocate(size_t bytes, size_t* actual);
  void Deallocate(void* pointer);
  size_t AllocationSize(const void* pointer) const;
  uint64_t live_bytes() const { return live_.load(std::memory_order_relaxed); }
  uint64_t peak_bytes() const { return peak_.load(std::memory_order_relaxed); }
  struct MigrationStats {
    uint64_t count, entries, input_bytes, output_bytes, nanoseconds;
  };
  MigrationStats migration_stats() const;
  void RecordMigration(uint64_t entries, uint64_t input_bytes,
                       uint64_t output_bytes, uint64_t nanoseconds);


 private:
  std::atomic<uint64_t> live_{0};
  std::atomic<uint64_t> peak_{0};
  std::atomic<uint64_t> migrations_{0}, migrated_entries_{0};
  std::atomic<uint64_t> migration_input_bytes_{0}, migration_output_bytes_{0};
  std::atomic<uint64_t> migration_nanoseconds_{0};
};

// Counts vector capacity throughout private builds and pinned generations,
// using the same actual allocations as image/control and packed chunks.
// Move assignment transfers the account rather than copying a whole vector.
template <class T>
struct ReadProjectionAllocator {
  using value_type = T;
  using propagate_on_container_move_assignment = std::true_type;
  using propagate_on_container_swap = std::true_type;
  std::shared_ptr<ReadProjectionArena> arena;
  size_t* allocation_bytes = nullptr;
  ReadProjectionAllocator() = default;
  explicit ReadProjectionAllocator(std::shared_ptr<ReadProjectionArena> a,
                                   size_t* actual = nullptr)
      : arena(std::move(a)), allocation_bytes(actual) {}
  template <class U>
  ReadProjectionAllocator(const ReadProjectionAllocator<U>& other)
      : arena(other.arena), allocation_bytes(other.allocation_bytes) {}
  T* allocate(size_t count) {
    if (!arena || count > SIZE_MAX / sizeof(T)) throw std::bad_alloc();
    return static_cast<T*>(arena->Allocate(count * sizeof(T), allocation_bytes));
  }
  void deallocate(T* pointer, size_t) { arena->Deallocate(pointer); }
  template <class U>
  bool operator==(const ReadProjectionAllocator<U>& other) const {
    return arena == other.arena;
  }
  template <class U>
  bool operator!=(const ReadProjectionAllocator<U>& other) const {
    return !(*this == other);
  }
};

// Bit-packed four-slot reflection buckets with independently packed dirty
// bits. The same class can be recovered from either bucket and its tag.
// Storage is shared in <=1024-byte chunks; an editor copies touched chunks.
class ReadPackedClasses {
 public:
  struct Options {
    uint32_t half_buckets = 0;
    uint64_t bucket_salt = 0;
    uint8_t handle_bits = 2;
    uint16_t relocation_limit = 64;
    uint8_t stash_limit = 8;
  };
  struct Entry {
    uint32_t class_id = 0;
    uint32_t handle = 0;  // 0 empty, 1 marker, >=2 catalog position + 2
  };
  enum class ProbeKind { kAbsent, kFound, kDirty, kUnavailable };
  struct Probe {
    ProbeKind kind = ProbeKind::kUnavailable;
    uint32_t handle = 0;
  };

  Status Initialize(const ReadClassSpec& spec, const Options& options,
                    std::shared_ptr<ReadProjectionArena> arena);
  Probe Lookup(uint32_t class_id) const;
  // Exact writer ownership lookup ignores trust; it never grants authority.
  uint32_t Owner(uint32_t class_id) const;
  // Replace only an exact current owner accepted by the local source mask.
  // Returns its old code, or zero if absent/not accepted. No insertion or
  // trust upgrade; private editors use this for remap and marker conversion.
  uint32_t Remap(uint32_t class_id, uint32_t handle,
                 const std::vector<uint8_t>& accepted);
  // No unbounded relocations. Failure retains all old entries and marks the
  // failed class's two buckets dirty; callers can still publish this image.
  // Newest-first rebuilding keeps the first owner without a separate lookup.
  bool Put(uint32_t class_id, uint32_t handle, bool replace = true);
  void Visit(const std::function<void(const Entry&)>& visitor) const;
  // No SST reads. If bounded dirty-closure transfer is impossible, result
  // remains unavailable. This never claims that omitted classes disappeared.
  Status Resize(const Options& options, ReadPackedClasses* output) const;
  uint32_t DecodeClass(uint32_t bucket, uint32_t tag) const;
  void CandidateBuckets(uint32_t class_id, uint32_t* first,
                        uint32_t* second) const;
  uint8_t tag_bits() const { return tag_bits_; }
  uint8_t handle_bits() const { return options_.handle_bits; }
  bool available() const { return available_; }
  bool has_dirty() const { return dirty_buckets_ != 0; }
  uint64_t entries() const { return entries_; }
  size_t ReferencedBytes() const;
  const ReadClassSpec& spec() const { return spec_; }
  const Options& options() const { return options_; }
  const std::shared_ptr<ReadProjectionArena>& arena() const { return arena_; }

 private:
  friend class ReadSourceProjectionEditor;
  // Only the editor can prove absence and supply zero as a replacement.
  uint32_t RewriteOwner(uint32_t class_id, uint32_t replacement,
                        const std::vector<uint8_t>& accepted);
  struct OwnerPosition {
    uint32_t bucket = 0;
    uint32_t slot = 0;
    uint32_t tag = 0;
    size_t stash = SIZE_MAX;
  };
  uint32_t LocateOwner(uint32_t class_id, OwnerPosition* position) const;
  uint64_t ReadBits(uint64_t offset, uint8_t bits) const;
  void WriteBits(uint64_t offset, uint8_t bits, uint64_t value);
  uint64_t ReadSlot(uint32_t bucket, uint32_t slot) const;
  void WriteSlot(uint32_t bucket, uint32_t slot, uint32_t tag, uint32_t handle);
  void Dirty(uint32_t bucket);
  bool IsDirty(uint32_t bucket) const;
  uint32_t Pivot(uint32_t tag) const;
  uint8_t slot_bits() const { return tag_bits_ + options_.handle_bits; }
  uint64_t dirty_offset() const;
  ReadClassSpec spec_;
  Options options_;
  std::shared_ptr<ReadProjectionArena> arena_;
  std::vector<std::shared_ptr<ReadProjectionArena::Chunk>,
              ReadProjectionAllocator<std::shared_ptr<ReadProjectionArena::Chunk>>> chunks_;
  std::vector<Entry, ReadProjectionAllocator<Entry>> stash_;
  uint64_t entries_ = 0;
  uint64_t byte_size_ = 0;
  uint32_t dirty_buckets_ = 0;
  uint8_t tag_bits_ = 0;
  bool available_ = false;
};

// An immutable reader image is sealed from a private editor and published
// with its Version. All keys here are C, never full keys or a full-I map.
class ReadSourceProjection {
 public:
  struct Namespace {
    uint32_t cf_id = 0;
    uint64_t hash_protocol_generation = 0;
    uint32_t projection_scopes = 0;
  };
  enum class State { kTrustedEmpty, kTrusted, kPartiallyTrusted, kUntrusted };
  enum class Branch {
    kCleanMiss,
    kProven,
    kHint,
    kDirty,
    kRetired,
    kUntrusted
  };
  struct Probe {
    Branch branch = Branch::kUntrusted;
    uint64_t file_number = 0;
    uint32_t canonical_position = 0;
  };
  Probe LookupIdentity(uint32_t identity) const;
  State state() const;
  bool point_complete() const { return point_complete_; }
  bool range_complete() const { return range_complete_; }
  size_t ReferencedBytes() const;
  const ReadPackedClasses& classes() const { return classes_; }
  size_t catalog_slots() const { return sources_.size(); }
  size_t canonical_sources() const { return canonical_.size(); }
  bool MatchesCanonicalFiles(const std::vector<uint64_t>& files) const;
  // A singleton proves source order, not membership. Its reader's AMQ is
  // the membership gate. Moving to multiple sources needs complete evidence.
  bool singleton() const { return singleton_; }
  bool requires_identity() const {
    return point_complete_ && range_complete_ && has_upper_points_ && !singleton_;
  }
  std::vector<uint64_t> CanonicalFiles() const;

 private:
  friend class ReadSourceProjectionEditor;
  struct Source {
    uint64_t file_number = 0;
    // Bit 0 live, bit 1 first-source proven for ALL usable classes of source.
    uint8_t flags = 0;
    // Fits in the existing 16-byte row's padding. Sealed once with the image,
    // so a point probe never scans the canonical source vector.
    uint32_t canonical_position = UINT32_MAX;
  };
  ReadPackedClasses classes_;
  Namespace namespace_;
  std::vector<Source, ReadProjectionAllocator<Source>> sources_;
  std::vector<uint32_t, ReadProjectionAllocator<uint32_t>> canonical_;
  // Pending classes are bounded, overlay-before-main, not full identities.
  std::vector<ReadPackedClasses::Entry,
              ReadProjectionAllocator<ReadPackedClasses::Entry>> overlay_;
  bool point_complete_ = false;
  bool range_complete_ = false;
  bool has_upper_points_ = false;
  bool singleton_ = false;
  size_t allocation_bytes_ = 0;
};

class ReadSourceProjectionEditor {
 public:
  struct Evidence {
    uint64_t file_number = 0;
    const ReadCapsuleView* capsule = nullptr;
    // Derived from committed placement/FIFO, not guessed from damaged meta.
    // May refine the creation span for a validated metadata-only move. Every
    // nonempty capsule segment must remain in this committed span.
    uint32_t coverage_begin = 0;
    uint32_t coverage_count = 0;
  };
  struct RouteSpec {
    ReadClassSpec classes;
    ReadPackedClasses::Options geometry;
    bool lightweight = false;
  };
  struct RebuildStats {
    uint64_t capsules_visited = 0;
    uint64_t segments_visited = 0;
    uint64_t identities_visited = 0;
  };
  // Cold recovery/refinement: one global source-order stream, each capsule
  // segment visited once and dispatched directly to its private route image.
  static Status RebuildSet(
      const ReadSourceProjection::Namespace& identity_namespace,
      const std::vector<RouteSpec>& route_specs,
      const std::vector<Evidence>& canonical_evidence,
      std::shared_ptr<ReadProjectionArena> arena,
      std::vector<std::shared_ptr<const ReadSourceProjection>>* output,
      RebuildStats* stats);
  Status Rebuild(uint32_t scope, const ReadClassSpec& spec,
                 const ReadPackedClasses::Options& options,
                 const ReadSourceProjection::Namespace& identity_namespace,
                 const std::vector<Evidence>& canonical_evidence,
                 std::shared_ptr<ReadProjectionArena> arena,
                 bool lightweight = false);
  // Always starts from a private copy. Data chunks are shared until written.
  void Begin(const std::shared_ptr<const ReadSourceProjection>& base);
  // Admit the complete catalog before migrating so capacity and handle-width
  // changes share one enumeration. A nonzero minimum grows geometrically.
  Status Flush(uint32_t scope, const std::vector<Evidence>& newest_first,
               uint32_t minimum_half_buckets = 0);
  Status Compact(uint32_t scope, const std::vector<Evidence>& consumed,
                 const std::vector<Evidence>& outputs,
                 const std::vector<uint64_t>& committed_canonical_files);
  Status Resize(const ReadPackedClasses::Options& options);
  void RequireOrderedRanges() { image_->range_complete_ = false; }
  std::shared_ptr<const ReadSourceProjection> Seal();

 private:
  uint32_t AddSource(uint64_t file_number, bool proven);
  uint32_t HandleFor(uint64_t file_number) const;
  Status EnsureHandleWidth();
  Status VisitEvidence(uint32_t scope, const Evidence& evidence,
                       const std::function<void(uint32_t)>& visitor);
  uint32_t FindClass(uint32_t class_id) const;
  void SetClass(uint32_t class_id, uint32_t handle, bool overlay);
  void MaterializeOverlay();
  void LosePointCoverage();
  void ClearProofs();
  std::shared_ptr<ReadSourceProjection> image_;
};

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
