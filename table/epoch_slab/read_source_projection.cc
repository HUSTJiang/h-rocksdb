// Copyright (c) 2011-present, Facebook, Inc. All rights reserved.
// Licensed under the Apache 2.0 License (see LICENSE.Apache).
#include "table/epoch_slab/read_source_projection.h"

#include <algorithm>
#include <array>
#include <cassert>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <new>
#include <set>

#ifdef __GLIBC__
#include <malloc.h>
#endif

#include "util/coding.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {
namespace {
constexpr size_t kChunkBytes = 1024;
constexpr size_t kOverlayLimit = 8;
constexpr uint8_t kLive = 1;
constexpr uint8_t kProven = 2;
size_t AllocationBytes(const void* pointer, [[maybe_unused]] size_t requested) {
  if (!pointer) return 0;
#ifdef __GLIBC__
  return malloc_usable_size(const_cast<void*>(pointer));
#else
  return requested;
#endif
}
template <class T>
size_t VectorBytes(const std::vector<T, ReadProjectionAllocator<T>>& vector) {
  return vector.capacity() ?
      vector.get_allocator().arena->AllocationSize(vector.data()) : 0;
}
uint8_t BitsFor(uint64_t maximum) {
  uint8_t bits = 0;
  while (maximum) {
    ++bits;
    maximum >>= 1;
  }
  return bits;
}
uint64_t Mask(uint8_t bits) {
  return bits == 64 ? ~uint64_t{0} : (uint64_t{1} << bits) - 1;
}
uint64_t Mix(uint64_t value) {
  value ^= value >> 30;
  value *= UINT64_C(0xbf58476d1ce4e5b9);
  value ^= value >> 27;
  value *= UINT64_C(0x94d049bb133111eb);
  return value ^ (value >> 31);
}
bool EvidenceBound(const ReadSourceProjectionEditor::Evidence& evidence,
                   const ReadSourceProjection::Namespace& ns) {
  if (!evidence.capsule || !evidence.coverage_count ||
      uint64_t{evidence.coverage_begin} + evidence.coverage_count >
          ns.projection_scopes)
    return false;
  const auto& binding = evidence.capsule->binding();
  return binding.file_number == evidence.file_number &&
         binding.cf_id == ns.cf_id &&
         binding.hash_protocol_generation == ns.hash_protocol_generation &&
         binding.projection_scopes == ns.projection_scopes &&
         // A metadata-only move may refine the immutable creation span.
         // The committed span cannot expand beyond the sealed evidence.
         binding.coverage_begin <= evidence.coverage_begin &&
         uint64_t{evidence.coverage_begin} + evidence.coverage_count <=
             uint64_t{binding.coverage_begin} + binding.coverage_count;
}
struct alignas(std::max_align_t) AllocationHeader {
  size_t bytes;
};
}  // namespace

struct ReadProjectionArena::Chunk {
  Chunk(std::shared_ptr<ReadProjectionArena> a, size_t size, size_t* control,
        bool clear = true)
      : arena(std::move(a)), bytes(size), control_bytes(*control) {
    data = static_cast<char*>(arena->Allocate(size, &data_bytes));
    if (clear) std::memset(data, 0, size);
  }
  ~Chunk() { arena->Deallocate(data); }
  size_t ReferencedBytes() const { return control_bytes + data_bytes; }
  std::shared_ptr<ReadProjectionArena> arena;
  char* data = nullptr;
  size_t bytes;
  size_t control_bytes;
  size_t data_bytes = 0;
};

std::shared_ptr<ReadProjectionArena::Chunk> ReadProjectionArena::NewChunk(
    size_t bytes) {
  size_t control_bytes = 0;
  auto self = shared_from_this();
  return std::allocate_shared<Chunk>(
      ReadProjectionAllocator<Chunk>(self, &control_bytes), self, bytes, &control_bytes);
}
std::shared_ptr<ReadProjectionArena::Chunk> ReadProjectionArena::CloneChunk(
    const Chunk& source) {
  size_t control_bytes = 0;
  auto self = shared_from_this();
  auto copy = std::allocate_shared<Chunk>(
      ReadProjectionAllocator<Chunk>(self, &control_bytes), self, source.bytes,
      &control_bytes, false);
  std::memcpy(copy->data, source.data, source.bytes);
  return copy;
}
void* ReadProjectionArena::Allocate(size_t bytes, size_t* actual) {
  if (bytes > SIZE_MAX - sizeof(AllocationHeader)) throw std::bad_alloc();
  void* pointer = std::malloc(bytes + sizeof(AllocationHeader));
  if (!pointer) throw std::bad_alloc();
  const size_t allocated = AllocationBytes(pointer, bytes + sizeof(AllocationHeader));
  if (actual) *actual = allocated;
  auto* header = static_cast<AllocationHeader*>(pointer);
  header->bytes = allocated;
  const uint64_t now =
      live_.fetch_add(allocated, std::memory_order_relaxed) + allocated;
  uint64_t peak = peak_.load(std::memory_order_relaxed);
  while (now > peak &&
         !peak_.compare_exchange_weak(peak, now, std::memory_order_relaxed)) {
  }
  return header + 1;
}
size_t ReadProjectionArena::AllocationSize(const void* pointer) const {
  return pointer ? (static_cast<const AllocationHeader*>(pointer) - 1)->bytes : 0;
}
void ReadProjectionArena::Deallocate(void* pointer) {
  if (pointer) {
    auto* header = static_cast<AllocationHeader*>(pointer) - 1;
    live_.fetch_sub(header->bytes, std::memory_order_relaxed);
    std::free(header);
  }
}

uint32_t ReadClassSpec::ClassOf(uint32_t identity) const {
  uint32_t value = identity ^ permutation_seed;
  value ^= value >> 16;
  value *= 0x7feb352dU;
  value ^= value >> 15;
  value *= 0x846ca68bU;
  value ^= value >> 16;
  return bits == 32 ? value : value & static_cast<uint32_t>(Mask(bits));
}

Status ReadPackedClasses::Initialize(
    const ReadClassSpec& spec, const Options& options,
    std::shared_ptr<ReadProjectionArena> arena) {
  if (spec.bits > 32 || options.half_buckets > UINT32_MAX / 2 ||
      options.handle_bits < 2 || options.handle_bits > 32 ||
      options.relocation_limit > 128 || !arena)
    return Status::InvalidArgument("Route read projection geometry");
  ReadPackedClasses image;
  image.spec_ = spec;
  image.options_ = options;
  image.arena_ = std::move(arena);
  image.chunks_ = decltype(image.chunks_)(
      ReadProjectionAllocator<std::shared_ptr<ReadProjectionArena::Chunk>>(image.arena_));
  image.stash_ = decltype(image.stash_)(ReadProjectionAllocator<Entry>(image.arena_));
  if (options.half_buckets) {
    image.tag_bits_ = BitsFor((spec.universe() - 1) / options.half_buckets);
    const uint64_t buckets = 2ULL * options.half_buckets;
    const uint64_t bits = buckets * (4ULL * image.slot_bits() + 1);
    image.byte_size_ = (bits + 7) / 8;
    const uint64_t chunks = (image.byte_size_ + kChunkBytes - 1) / kChunkBytes;
    image.chunks_.reserve(static_cast<size_t>(chunks));
    for (uint64_t offset = 0; offset < image.byte_size_; offset += kChunkBytes)
      image.chunks_.push_back(image.arena_->NewChunk(static_cast<size_t>(
          std::min<uint64_t>(kChunkBytes, image.byte_size_ - offset))));
    image.available_ = true;
  }
  *this = std::move(image);
  return Status::OK();
}

ReadProjectionArena::MigrationStats ReadProjectionArena::migration_stats() const {
  return {migrations_.load(std::memory_order_relaxed),
          migrated_entries_.load(std::memory_order_relaxed),
          migration_input_bytes_.load(std::memory_order_relaxed),
          migration_output_bytes_.load(std::memory_order_relaxed),
          migration_nanoseconds_.load(std::memory_order_relaxed)};
}
void ReadProjectionArena::RecordMigration(uint64_t entries, uint64_t input_bytes,
                                          uint64_t output_bytes, uint64_t ns) {
  migrations_.fetch_add(1, std::memory_order_relaxed);
  migrated_entries_.fetch_add(entries, std::memory_order_relaxed);
  migration_input_bytes_.fetch_add(input_bytes, std::memory_order_relaxed);
  migration_output_bytes_.fetch_add(output_bytes, std::memory_order_relaxed);
  migration_nanoseconds_.fetch_add(ns, std::memory_order_relaxed);
}

uint64_t ReadPackedClasses::ReadBits(uint64_t offset, uint8_t bits) const {
  if (bits == 0) return 0;
  const uint64_t byte = offset / 8;
  const uint8_t shift = offset % 8;
  const size_t chunk_index = static_cast<size_t>(byte / kChunkBytes);
  const size_t within = byte % kChunkBytes;
  const auto& chunk = chunks_[chunk_index];
  uint64_t word;
  if (chunk->bytes - within >= 8) {
    word = DecodeFixed64(chunk->data + within);
  } else {
    std::array<char, 8> buffer{};
    const size_t first = std::min<size_t>(8, chunk->bytes - within);
    std::memcpy(buffer.data(), chunk->data + within, first);
    if (first < 8 && chunk_index + 1 < chunks_.size())
      std::memcpy(buffer.data() + first, chunks_[chunk_index + 1]->data,
                  std::min(8 - first, chunks_[chunk_index + 1]->bytes));
    word = DecodeFixed64(buffer.data());
  }
  word >>= shift;
  if (bits + shift > 64) {
    const uint64_t next = byte + 8;
    const uint8_t high = static_cast<uint8_t>(
        chunks_[next / kChunkBytes]->data[next % kChunkBytes]);
    word |= uint64_t{high} << (64 - shift);
  }
  return word & Mask(bits);
}

void ReadPackedClasses::WriteBits(uint64_t offset, uint8_t bits,
                                  uint64_t value) {
  if (bits == 0) return;
  const uint64_t first_byte = offset / 8;
  const uint8_t first_shift = offset % 8;
  auto& first_chunk = chunks_[first_byte / kChunkBytes];
  const size_t within = first_byte % kChunkBytes;
  // Most slot updates fit in one word. Copy a shared chunk once and update
  // the packed word once, rather than testing ownership for every byte.
  // Chunk tails and slots crossing the word retain the bounded byte path.
  if (bits + first_shift <= 64 && first_chunk->bytes - within >= 8) {
    if (!first_chunk.unique()) {
      first_chunk = arena_->CloneChunk(*first_chunk);
    }
    char* target = first_chunk->data + within;
    const uint64_t mask = Mask(bits) << first_shift;
    EncodeFixed64(target, (DecodeFixed64(target) & ~mask) |
                             ((value << first_shift) & mask));
    return;
  }
  while (bits) {
    const uint64_t byte = offset / 8;
    const uint8_t shift = offset % 8;
    const uint8_t take = std::min<uint8_t>(bits, 8 - shift);
    auto& chunk = chunks_[byte / kChunkBytes];
    if (!chunk.unique()) {
      chunk = arena_->CloneChunk(*chunk);
    }
    auto* target = reinterpret_cast<uint8_t*>(chunk->data + byte % kChunkBytes);
    const uint8_t mask = static_cast<uint8_t>(Mask(take) << shift);
    *target =
        static_cast<uint8_t>((*target & ~mask) | ((value << shift) & mask));
    value >>= take;
    offset += take;
    bits -= take;
  }
}

uint64_t ReadPackedClasses::dirty_offset() const {
  return 8ULL * options_.half_buckets * slot_bits();
}
uint64_t ReadPackedClasses::ReadSlot(uint32_t bucket, uint32_t slot) const {
  return ReadBits((4ULL * bucket + slot) * slot_bits(), slot_bits());
}
void ReadPackedClasses::WriteSlot(uint32_t bucket, uint32_t slot, uint32_t tag,
                                  uint32_t handle) {
  WriteBits((4ULL * bucket + slot) * slot_bits(), slot_bits(),
            (uint64_t{tag} << options_.handle_bits) | handle);
}
void ReadPackedClasses::Dirty(uint32_t bucket) {
  if (!IsDirty(bucket)) {
    WriteBits(dirty_offset() + bucket, 1, 1);
    ++dirty_buckets_;
  }
}
bool ReadPackedClasses::IsDirty(uint32_t bucket) const {
  return ReadBits(dirty_offset() + bucket, 1) != 0;
}
uint32_t ReadPackedClasses::Pivot(uint32_t tag) const {
  return static_cast<uint32_t>(Mix(tag ^ options_.bucket_salt) %
                               options_.half_buckets);
}
void ReadPackedClasses::CandidateBuckets(uint32_t class_id, uint32_t* first,
                                         uint32_t* second) const {
  const uint32_t half = options_.half_buckets;
  assert(half);
  const uint32_t pivot = Pivot(class_id / half);
  const uint32_t buckets = 2 * half;
  const uint32_t distance = class_id % half + 1;
  // pivot < P and 1 <= distance <= P: the forward bucket is already
  // within [1, 2P). The reflected bucket needs only one wrap, not division.
  *first = pivot + distance;
  *second = pivot >= distance ? pivot - distance :
      buckets - (distance - pivot);
}
uint32_t ReadPackedClasses::DecodeClass(uint32_t bucket, uint32_t tag) const {
  const uint64_t buckets = 2ULL * options_.half_buckets;
  const uint32_t pivot = Pivot(tag);
  const uint64_t distance = bucket >= pivot ? bucket - pivot :
      buckets - (pivot - bucket);
  assert(distance);
  const uint64_t class_id = uint64_t{tag} * options_.half_buckets +
                            std::min(distance, buckets - distance) - 1;
  assert(class_id < spec_.universe());
  return static_cast<uint32_t>(class_id);
}

uint32_t ReadPackedClasses::LocateOwner(uint32_t class_id,
                                       OwnerPosition* position) const {
  if (!options_.half_buckets) return 0;
  uint32_t first, second;
  CandidateBuckets(class_id, &first, &second);
  const uint32_t tag = class_id / options_.half_buckets;
  for (uint32_t b : {first, second}) {
    const bool packed_bucket = slot_bits() <= 16;
    uint64_t packed = packed_bucket ? ReadBits(4ULL * b * slot_bits(),
                                               4 * slot_bits()) : 0;
    for (uint32_t s = 0; s < 4; ++s) {
      const uint64_t value = packed_bucket ? packed & Mask(slot_bits()) :
                                             ReadSlot(b, s);
      if (packed_bucket) packed >>= slot_bits();
      if ((value & Mask(options_.handle_bits)) != 0 &&
          value >> options_.handle_bits == tag) {
        if (position) {
          position->bucket = b;
          position->slot = s;
          position->tag = tag;
          position->stash = SIZE_MAX;
        }
        return static_cast<uint32_t>(value & Mask(options_.handle_bits));
      }
    }
    if (first == second) break;
  }
  for (size_t i = 0; i < stash_.size(); ++i)
    if (stash_[i].class_id == class_id) {
      if (position) position->stash = i;
      return stash_[i].handle;
    }
  return 0;
}
uint32_t ReadPackedClasses::Owner(uint32_t class_id) const {
  return LocateOwner(class_id, nullptr);
}
uint32_t ReadPackedClasses::Remap(uint32_t class_id, uint32_t handle,
                                 const std::vector<uint8_t>& accepted) {
  assert(handle);
  return RewriteOwner(class_id, handle, accepted);
}
uint32_t ReadPackedClasses::RewriteOwner(
    uint32_t class_id, uint32_t replacement,
    const std::vector<uint8_t>& accepted) {
  assert(replacement <= Mask(options_.handle_bits));
  OwnerPosition position;
  const uint32_t old = LocateOwner(class_id, &position);
  if (!old || old >= accepted.size() || !accepted[old]) return 0;
  if (position.stash == SIZE_MAX) {
    WriteSlot(position.bucket, position.slot, replacement ? position.tag : 0,
              replacement);
  } else if (replacement) {
    stash_[position.stash].handle = replacement;
  } else {
    stash_[position.stash] = stash_.back();
    stash_.pop_back();
  }
  if (!replacement) {
    assert(entries_ > 0);
    --entries_;
  }
  return old;
}
ReadPackedClasses::Probe ReadPackedClasses::Lookup(uint32_t class_id) const {
  if (!available_) return {};
  uint32_t first, second;
  CandidateBuckets(class_id, &first, &second);
  if (dirty_buckets_ && (IsDirty(first) || IsDirty(second)))
    return {ProbeKind::kDirty, 0};
  const uint32_t tag = class_id / options_.half_buckets;
  const uint64_t handle_mask = Mask(options_.handle_bits);
  for (uint32_t bucket : {first, second}) {
    const bool packed_bucket = slot_bits() <= 16;
    uint64_t packed = packed_bucket ? ReadBits(4ULL * bucket * slot_bits(),
                                               4 * slot_bits()) : 0;
    for (uint32_t slot = 0; slot < 4; ++slot) {
      const uint64_t value = packed_bucket ? packed & Mask(slot_bits()) :
                                             ReadSlot(bucket, slot);
      if (packed_bucket) packed >>= slot_bits();
      const uint32_t handle = static_cast<uint32_t>(value & handle_mask);
      if (handle && value >> options_.handle_bits == tag)
        return {ProbeKind::kFound, handle};
    }
    if (first == second) break;
  }
  for (const auto& entry : stash_)
    if (entry.class_id == class_id) return {ProbeKind::kFound, entry.handle};
  return {ProbeKind::kAbsent, 0};
}
bool ReadPackedClasses::Put(uint32_t class_id, uint32_t handle, bool replace) {
  assert(class_id < spec_.universe());
  assert(handle && handle <= Mask(options_.handle_bits));
  if (!options_.half_buckets) return false;
  uint32_t first, second;
  CandidateBuckets(class_id, &first, &second);
  const uint32_t tag = class_id / options_.half_buckets;
  const uint64_t handle_mask = Mask(options_.handle_bits);
  uint32_t vacant_bucket = UINT32_MAX, vacant_slot = 0;
  // Find ownership and remember a vacancy in the same bucket pass. Do not
  // insert before checking BOTH buckets and the stash: a later owner must
  // retain precedence for newest-first insert-if-absent and conditional remap.
  for (uint32_t bucket : {first, second}) {
    const bool packed_bucket = slot_bits() <= 16;
    uint64_t packed = packed_bucket ? ReadBits(4ULL * bucket * slot_bits(),
                                               4 * slot_bits()) : 0;
    for (uint32_t slot = 0; slot < 4; ++slot) {
      const uint64_t value = packed_bucket ? packed & Mask(slot_bits()) :
                                             ReadSlot(bucket, slot);
      if (packed_bucket) packed >>= slot_bits();
      if ((value & handle_mask) != 0) {
        if (value >> options_.handle_bits == tag) {
          if (replace) WriteSlot(bucket, slot, tag, handle);
          return true;
        }
      } else if (vacant_bucket == UINT32_MAX) {
        vacant_bucket = bucket;
        vacant_slot = slot;
      }
    }
    if (first == second) break;
  }
  for (auto& entry : stash_)
    if (entry.class_id == class_id) {
      if (replace) entry.handle = handle;
      return true;
    }
  if (vacant_bucket != UINT32_MAX) {
    WriteSlot(vacant_bucket, vacant_slot, tag, handle);
    ++entries_;
    return true;
  }
  struct Node {
    uint32_t bucket;
    int16_t parent;
    uint8_t parent_slot;
  };
  std::array<Node, 128> nodes;
  size_t count = 1;
  nodes[0] = {first, -1, 0};
  if (second != first) nodes[count++] = {second, -1, 0};
  for (size_t index = 0; index < count; ++index) {
    const uint32_t current = nodes[index].bucket;
    for (uint32_t s = 0; s < 4; ++s) {
      const uint64_t value = ReadSlot(current, s);
      if ((value & Mask(options_.handle_bits)) == 0) {
        size_t position = index;
        uint32_t target = s;
        while (nodes[position].parent >= 0) {
          const size_t parent = static_cast<size_t>(nodes[position].parent);
          const uint64_t old =
              ReadSlot(nodes[parent].bucket, nodes[position].parent_slot);
          WriteSlot(nodes[position].bucket, target,
                    static_cast<uint32_t>(old >> options_.handle_bits),
                    static_cast<uint32_t>(old & Mask(options_.handle_bits)));
          target = nodes[position].parent_slot;
          position = parent;
        }
        WriteSlot(nodes[position].bucket, target,
                  class_id / options_.half_buckets, handle);
        ++entries_;
        return true;
      }
    }
    // Only expand a full bucket. An occupied slot before a vacant one must
    // not trigger relocation hashing or consume the bounded search budget.
    for (uint32_t s = 0; s < 4; ++s) {
      if (count >= std::max<size_t>(2, options_.relocation_limit)) continue;
      const uint64_t value = ReadSlot(current, s);
      const uint32_t other_class = DecodeClass(
          current, static_cast<uint32_t>(value >> options_.handle_bits));
      uint32_t a, b;
      CandidateBuckets(other_class, &a, &b);
      const uint32_t alternate = a == current ? b : a;
      bool visited = false;
      for (size_t j = 0; j < count; ++j)
        if (nodes[j].bucket == alternate) visited = true;
      if (!visited)
        nodes[count++] = {alternate, static_cast<int16_t>(index),
                          static_cast<uint8_t>(s)};
    }
  }
  if (stash_.size() < options_.stash_limit) {
    stash_.push_back({class_id, handle});
    ++entries_;
    return true;
  }
  Dirty(first);
  Dirty(second);
  return false;
}
void ReadPackedClasses::Visit(
    const std::function<void(const Entry&)>& visitor) const {
  const bool packed_bucket = slot_bits() <= 16;
  const uint64_t slot_mask = Mask(slot_bits());
  for (uint32_t bucket = 0; bucket < 2ULL * options_.half_buckets; ++bucket) {
    uint64_t packed = packed_bucket ? ReadBits(4ULL * bucket * slot_bits(),
                                               4 * slot_bits()) : 0;
    for (uint32_t slot = 0; slot < 4; ++slot) {
      const uint64_t value = packed_bucket ? packed & slot_mask :
                                             ReadSlot(bucket, slot);
      if (packed_bucket) packed >>= slot_bits();
      const uint32_t handle =
          static_cast<uint32_t>(value & Mask(options_.handle_bits));
      if (handle)
        visitor({DecodeClass(bucket, static_cast<uint32_t>(
                                         value >> options_.handle_bits)),
                 handle});
    }
  }
  for (const Entry& entry : stash_) visitor(entry);
}
Status ReadPackedClasses::Resize(const Options& options,
                                 ReadPackedClasses* output) const {
  if (options.handle_bits < options_.handle_bits)
    return Status::InvalidArgument(
        "Projection handle width cannot discard catalog");
  const auto started = std::chrono::steady_clock::now();
  ReadPackedClasses image;
  Status status = image.Initialize(spec_, options, arena_);
  if (!status.ok()) return status;
  Visit([&](const Entry& entry) { image.Put(entry.class_id, entry.handle); });
  // General dirty closures may contain U classes, exceeding the O(S) resize
  // budget. No predicate chain or hidden U scan: use complete ordered fallback
  // until capsule rebuilding. Identical geometry can transfer exact buckets.
  if (dirty_buckets_) {
    if (options.half_buckets == options_.half_buckets &&
        options.bucket_salt == options_.bucket_salt) {
      for (uint32_t b = 0; b < 2ULL * options_.half_buckets; ++b)
        if (IsDirty(b)) image.Dirty(b);
    } else {
      image.available_ = false;
    }
  }
  if (!available_) image.available_ = false;
  arena_->RecordMigration(entries_, ReferencedBytes(), image.ReferencedBytes(),
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now() - started).count());
  *output = std::move(image);
  return Status::OK();
}
size_t ReadPackedClasses::ReferencedBytes() const {
  size_t bytes = VectorBytes(chunks_) + VectorBytes(stash_);
  for (const auto& chunk : chunks_) bytes += chunk->ReferencedBytes();
  return bytes;
}

ReadSourceProjection::State ReadSourceProjection::state() const {
  if (!point_complete_) return State::kUntrusted;
  if (!has_upper_points_) return State::kTrustedEmpty;
  if (singleton_) return State::kTrusted;
  if (!classes_.available()) return State::kUntrusted;
  return classes_.has_dirty() ? State::kPartiallyTrusted : State::kTrusted;
}
ReadSourceProjection::Probe ReadSourceProjection::LookupIdentity(
    uint32_t identity) const {
  if (!point_complete_ || !range_complete_) return {};
  if (!has_upper_points_) return {Branch::kCleanMiss, 0, 0};
  if (singleton_)
    return {Branch::kProven, sources_[canonical_[0] - 2].file_number, 0};
  const uint32_t class_id = classes_.spec().ClassOf(identity);
  uint32_t handle = 0;
  for (auto it = overlay_.rbegin(); it != overlay_.rend(); ++it)
    if (it->class_id == class_id) {
      handle = it->handle;
      break;
    }
  if (!handle) {
    const auto probe = classes_.Lookup(class_id);
    if (probe.kind == ReadPackedClasses::ProbeKind::kDirty)
      return {Branch::kDirty, 0, 0};
    if (probe.kind == ReadPackedClasses::ProbeKind::kUnavailable) return {};
    if (probe.kind == ReadPackedClasses::ProbeKind::kAbsent)
      return {Branch::kCleanMiss, 0, 0};
    handle = probe.handle;
  }
  if (handle < 2 || handle - 2 >= sources_.size() ||
      !(sources_[handle - 2].flags & kLive))
    return {Branch::kRetired, 0, 0};
  const Source& source = sources_[handle - 2];
  const uint32_t position = source.canonical_position;
  if (position >= canonical_.size() || canonical_[position] != handle)
    return {Branch::kRetired, 0, 0};
  return {(source.flags & kProven) ? Branch::kProven : Branch::kHint,
          source.file_number, position};
}
size_t ReadSourceProjection::ReferencedBytes() const {
  return allocation_bytes_ + classes_.ReferencedBytes() +
         VectorBytes(sources_) + VectorBytes(canonical_) +
         VectorBytes(overlay_);
}
std::vector<uint64_t> ReadSourceProjection::CanonicalFiles() const {
  std::vector<uint64_t> files;
  files.reserve(canonical_.size());
  for (uint32_t handle : canonical_)
    files.push_back(sources_[handle - 2].file_number);
  return files;
}
bool ReadSourceProjection::MatchesCanonicalFiles(
    const std::vector<uint64_t>& files) const {
  if (files.size() != canonical_.size()) return false;
  for (size_t i = 0; i < files.size(); ++i)
    if (sources_[canonical_[i] - 2].file_number != files[i]) return false;
  return true;
}

void ReadSourceProjectionEditor::Begin(
    const std::shared_ptr<const ReadSourceProjection>& base) {
  size_t actual;
  image_ = std::allocate_shared<ReadSourceProjection>(
      ReadProjectionAllocator<ReadSourceProjection>(base->classes_.arena(), &actual),
      *base);
  image_->allocation_bytes_ = actual;
}
void ReadSourceProjectionEditor::ClearProofs() {
  for (auto& source : image_->sources_) source.flags &= ~kProven;
}
void ReadSourceProjectionEditor::LosePointCoverage() {
  image_->point_complete_ = false;
  ClearProofs();
}
uint32_t ReadSourceProjectionEditor::HandleFor(uint64_t file_number) const {
  for (size_t i = 0; i < image_->sources_.size(); ++i)
    if (image_->sources_[i].file_number == file_number)
      return static_cast<uint32_t>(i + 2);
  return 0;
}
uint32_t ReadSourceProjectionEditor::AddSource(uint64_t file_number,
                                               bool proven) {
  for (size_t i = 0; i < image_->sources_.size(); ++i) {
    if (image_->sources_[i].file_number == 0) {
      image_->sources_[i] = {
          file_number, static_cast<uint8_t>(kLive | (proven ? kProven : 0))};
      return static_cast<uint32_t>(i + 2);
    }
  }
  image_->sources_.push_back(
      {file_number, static_cast<uint8_t>(kLive | (proven ? kProven : 0))});
  return static_cast<uint32_t>(image_->sources_.size() + 1);
}
Status ReadSourceProjectionEditor::EnsureHandleWidth() {
  if (image_->sources_.size() > UINT32_MAX - 2)
    return Status::NotSupported("Projection source catalog exhausted");
  const uint8_t bits =
      std::max<uint8_t>(2, BitsFor(image_->sources_.size() + 1));
  if (bits <= image_->classes_.handle_bits()) return Status::OK();
  auto options = image_->classes_.options();
  options.handle_bits = bits;
  return Resize(options);
}
Status ReadSourceProjectionEditor::VisitEvidence(
    uint32_t scope, const Evidence& evidence,
    const std::function<void(uint32_t)>& visitor) {
  const bool bound = EvidenceBound(evidence, image_->namespace_);
  if (!bound || scope < evidence.coverage_begin ||
      uint64_t{scope} >=
          uint64_t{evidence.coverage_begin} + evidence.coverage_count ||
      !evidence.capsule->Covers(scope) || !evidence.capsule->point_complete()) {
    LosePointCoverage();
    if (!bound || !evidence.capsule->Covers(scope) ||
        !evidence.capsule->range_complete())
      image_->range_complete_ = false;
    return Status::OK();  // usable Version, ordered reader fallback
  }
  if (!evidence.capsule->range_complete()) image_->range_complete_ = false;
  return evidence.capsule->Visit([&](uint32_t route, const Slice& points) {
    if (route < evidence.coverage_begin ||
        uint64_t{route} >= uint64_t{evidence.coverage_begin} + evidence.coverage_count)
      return Status::Corruption("Projection point outside committed placement");
    if (route == scope) {
      if (!points.empty()) image_->has_upper_points_ = true;
      if (image_->singleton_) return Status::OK();
      for (size_t offset = 0; offset < points.size(); offset += 4)
        visitor(image_->classes_.spec().ClassOf(
            DecodeFixed32(points.data() + offset)));
    }
    return Status::OK();
  });
}

Status ReadSourceProjectionEditor::RebuildSet(
    const ReadSourceProjection::Namespace& identity_namespace,
    const std::vector<RouteSpec>& route_specs,
    const std::vector<Evidence>& canonical_evidence,
    std::shared_ptr<ReadProjectionArena> arena,
    std::vector<std::shared_ptr<const ReadSourceProjection>>* output,
    RebuildStats* stats) {
  if (!output || !stats || !arena ||
      !identity_namespace.hash_protocol_generation ||
      !identity_namespace.projection_scopes ||
      identity_namespace.projection_scopes > 32768 ||
      route_specs.size() != identity_namespace.projection_scopes)
    return Status::InvalidArgument("Projection scoped rebuild arguments");
  *stats = {};
  std::vector<uint32_t> source_counts(route_specs.size());
  for (const auto& evidence : canonical_evidence) {
    if (!evidence.coverage_count ||
        uint64_t{evidence.coverage_begin} + evidence.coverage_count > route_specs.size())
      return Status::InvalidArgument("Projection source coverage");
    for (uint32_t scope = evidence.coverage_begin;
         scope < evidence.coverage_begin + evidence.coverage_count; ++scope)
      ++source_counts[scope];
  }
  std::vector<ReadSourceProjectionEditor> editors(route_specs.size());
  for (uint32_t scope = 0; scope < route_specs.size(); ++scope) {
    auto geometry = route_specs[scope].geometry;
    const bool lightweight = route_specs[scope].lightweight && source_counts[scope] <= 1;
    if (lightweight) geometry.half_buckets = 0;
    Status s = editors[scope].Rebuild(scope, route_specs[scope].classes,
                                      geometry,
                                      identity_namespace, {}, arena);
    if (!s.ok()) return s;
    editors[scope].image_->singleton_ = lightweight && source_counts[scope] == 1;
  }
  std::set<uint64_t> files;
  for (const auto& evidence : canonical_evidence) {
    if (!evidence.file_number || !files.insert(evidence.file_number).second ||
        !evidence.coverage_count ||
        uint64_t{evidence.coverage_begin} + evidence.coverage_count >
            route_specs.size())
      return Status::InvalidArgument("Projection source coverage/uniqueness");
    const uint32_t end = evidence.coverage_begin + evidence.coverage_count;
    const bool bound = EvidenceBound(evidence, identity_namespace);
    const bool usable = bound && evidence.capsule->point_complete();
    std::vector<uint32_t> handles;
    handles.reserve(evidence.coverage_count);
    for (uint32_t scope = evidence.coverage_begin; scope < end; ++scope) {
      auto& editor = editors[scope];
      const uint32_t handle = editor.AddSource(evidence.file_number,
                                               editor.image_->point_complete_);
      editor.image_->canonical_.push_back(handle);
      handles.push_back(handle);
      Status s = editor.EnsureHandleWidth();
      if (!s.ok()) return s;
      if (!usable) editor.LosePointCoverage();
      if (!bound || !evidence.capsule->range_complete() ||
          !evidence.capsule->Covers(scope))
        editor.image_->range_complete_ = false;
    }
    if (!usable) continue;
    ++stats->capsules_visited;
    Status s =
        evidence.capsule->Visit([&](uint32_t scope, const Slice& points) {
          ++stats->segments_visited;
          if (scope < evidence.coverage_begin || scope >= end)
            return Status::Corruption(
                "Projection capsule segment outside committed coverage");
          auto& editor = editors[scope];
          const uint32_t handle = handles[scope - evidence.coverage_begin];
          if (!points.empty()) editor.image_->has_upper_points_ = true;
          if (editor.image_->singleton_) return Status::OK();
          for (size_t offset = 0; offset < points.size(); offset += 4) {
            ++stats->identities_visited;
            const uint32_t class_id = editor.image_->classes_.spec().ClassOf(
                DecodeFixed32(points.data() + offset));
            editor.image_->classes_.Put(class_id, handle, false);
          }
          return Status::OK();
        });
    if (!s.ok()) return s;
  }
  std::vector<std::shared_ptr<const ReadSourceProjection>> images;
  images.reserve(editors.size());
  for (auto& editor : editors) {
    if (!editor.image_->point_complete_) editor.ClearProofs();
    images.push_back(editor.Seal());
  }
  *output = std::move(images);
  return Status::OK();
}
uint32_t ReadSourceProjectionEditor::FindClass(uint32_t class_id) const {
  for (auto it = image_->overlay_.rbegin(); it != image_->overlay_.rend(); ++it)
    if (it->class_id == class_id) return it->handle;
  return image_->classes_.Owner(class_id);
}
void ReadSourceProjectionEditor::MaterializeOverlay() {
  for (const auto& entry : image_->overlay_)
    image_->classes_.Put(entry.class_id, entry.handle);
  image_->overlay_.clear();
}
void ReadSourceProjectionEditor::SetClass(uint32_t class_id, uint32_t handle,
                                          bool overlay) {
  for (auto& entry : image_->overlay_)
    if (entry.class_id == class_id) {
      entry.handle = handle;
      return;
    }
  if (overlay) {
    if (image_->overlay_.size() == kOverlayLimit) MaterializeOverlay();
    image_->overlay_.push_back({class_id, handle});
  } else {
    image_->classes_.Put(class_id, handle);
  }
}

Status ReadSourceProjectionEditor::Rebuild(
    uint32_t scope, const ReadClassSpec& spec,
    const ReadPackedClasses::Options& options,
    const ReadSourceProjection::Namespace& identity_namespace,
    const std::vector<Evidence>& canonical_evidence,
    std::shared_ptr<ReadProjectionArena> arena, bool lightweight) {
  if (!arena || !identity_namespace.hash_protocol_generation ||
      !identity_namespace.projection_scopes ||
      identity_namespace.projection_scopes > 32768 ||
      scope >= identity_namespace.projection_scopes)
    return Status::InvalidArgument("Projection identity namespace");
  size_t actual;
  image_ = std::allocate_shared<ReadSourceProjection>(
      ReadProjectionAllocator<ReadSourceProjection>(arena, &actual));
  image_->allocation_bytes_ = actual;
  image_->namespace_ = identity_namespace;
  image_->sources_ = decltype(image_->sources_)(
      ReadProjectionAllocator<ReadSourceProjection::Source>(arena));
  image_->canonical_ = decltype(image_->canonical_)(ReadProjectionAllocator<uint32_t>(arena));
  image_->overlay_ = decltype(image_->overlay_)(
      ReadProjectionAllocator<ReadPackedClasses::Entry>(arena));
  auto geometry = options;
  if (lightweight && canonical_evidence.size() <= 1) geometry.half_buckets = 0;
  image_->singleton_ = lightweight && canonical_evidence.size() == 1;
  Status status = image_->classes_.Initialize(spec, geometry, std::move(arena));
  if (!status.ok()) return status;
  image_->point_complete_ = image_->range_complete_ = true;
  for (const auto& evidence : canonical_evidence) {
    if (!evidence.file_number || HandleFor(evidence.file_number))
      return Status::InvalidArgument("Projection duplicate/zero source");
    const uint32_t handle = AddSource(evidence.file_number, true);
    image_->canonical_.push_back(handle);
  }
  status = EnsureHandleWidth();
  if (!status.ok()) return status;
  for (const auto& evidence : canonical_evidence) {
    const uint32_t handle = HandleFor(evidence.file_number);
    status = VisitEvidence(scope, evidence, [&](uint32_t class_id) {
      if (!image_->singleton_) image_->classes_.Put(class_id, handle, false);
    });
    if (!status.ok()) {
      LosePointCoverage();
      return status;
    }
  }
  if (!image_->point_complete_) ClearProofs();
  return Status::OK();
}
Status ReadSourceProjectionEditor::Flush(
    uint32_t scope, const std::vector<Evidence>& newest_first,
    uint32_t minimum_half_buckets) {
  if (image_->singleton_)
    return Status::NotSupported("Singleton expansion requires complete source evidence");
  std::vector<uint32_t> batch;
  uint64_t pending_identities = 0;
  for (const auto& evidence : newest_first) {
    if (!evidence.file_number || HandleFor(evidence.file_number))
      return Status::InvalidArgument("Projection reused flush source");
    batch.push_back(AddSource(evidence.file_number, image_->point_complete_));
    if (evidence.capsule)
      pending_identities = std::min<uint64_t>(kOverlayLimit + 1,
          pending_identities + std::min<uint64_t>(kOverlayLimit + 1,
                                                 evidence.capsule->identities()));
  }
  if (image_->sources_.size() > UINT32_MAX - 2)
    return Status::NotSupported("Projection source catalog exhausted");
  auto geometry = image_->classes_.options();
  const uint8_t width = std::max<uint8_t>(2, BitsFor(image_->sources_.size() + 1));
  const bool grow = minimum_half_buckets > geometry.half_buckets;
  Status status;
  if (grow || width > geometry.handle_bits) {
    // 3/2 growth bounds cumulative migration work and spare capacity. The
    // universe bounds useful capacity; do not reserve beyond a full class set.
    if (grow) {
      const uint64_t maximum = (image_->classes_.spec().universe() * 10 + 71) / 72;
      const uint64_t geometric = uint64_t{geometry.half_buckets} +
                                 (uint64_t{geometry.half_buckets} + 1) / 2;
      geometry.half_buckets = static_cast<uint32_t>(std::max<uint64_t>(
          minimum_half_buckets, std::min(maximum, geometric)));
    }
    geometry.handle_bits = std::max(geometry.handle_bits, width);
    status = Resize(geometry);
    if (!status.ok()) return status;
  }
  image_->canonical_.insert(image_->canonical_.begin(), batch.begin(),
                            batch.end());
  // Large private batches can update the packed core directly. Cycling an
  // eight-entry overlay for every class adds a linear scan to each write
  // without saving any COW chunks. Keep it for small pending batches.
  const bool overlay = pending_identities <= kOverlayLimit;
  if (!overlay) MaterializeOverlay();
  for (size_t i = 0; i < newest_first.size(); ++i) {
    status = VisitEvidence(scope, newest_first[i], [&](uint32_t class_id) {
      // A single entering file is unconditionally the newest source of all
      // its classes. Avoid an ownership lookup whose only purpose is ordering
      // aliases across several files of the same flush batch.
      if (batch.size() == 1) {
        SetClass(class_id, batch[0], overlay);
        return;
      }
      const uint32_t current = FindClass(class_id);
      const auto it = std::find(batch.begin(), batch.begin() + i + 1, current);
      if (it == batch.begin() + i + 1) SetClass(class_id, batch[i], overlay);
    });
    if (!status.ok()) {
      LosePointCoverage();
      return status;
    }
  }
  if (!image_->point_complete_) ClearProofs();
  return Status::OK();
}
Status ReadSourceProjectionEditor::Compact(
    uint32_t scope, const std::vector<Evidence>& consumed,
    const std::vector<Evidence>& outputs,
    const std::vector<uint64_t>& committed_canonical_files) {
  if (image_->singleton_)
    return Status::NotSupported("Singleton compaction requires committed output evidence");
  std::set<uint32_t> input_handles;
  for (const Evidence& input : consumed) {
    const uint32_t handle = HandleFor(input.file_number);
    if (!handle || !(image_->sources_[handle - 2].flags & kLive) ||
        !input_handles.insert(handle).second)
      return Status::InvalidArgument(
          "Projection compaction inputs not live/unique");
  }
  // Sufficient proof: one continuous interval, outputs replacing it at the
  // same position, all other source order preserved. Other tree moves work,
  // but cannot assert authority until rebuilding evidence.
  std::vector<uint64_t> expected;
  bool seen = false, ended = false, continuous = true;
  for (uint32_t handle : image_->canonical_) {
    if (input_handles.count(handle)) {
      if (ended) continuous = false;
      if (!seen)
        for (const auto& out : outputs) expected.push_back(out.file_number);
      seen = true;
    } else {
      if (seen) ended = true;
      expected.push_back(image_->sources_[handle - 2].file_number);
    }
  }
  const bool preserve =
      seen && continuous && expected == committed_canonical_files;
  if (!preserve) ClearProofs();
  for (uint32_t handle : input_handles)
    image_->sources_[handle - 2].flags &= ~kLive;
  std::vector<uint32_t> output_handles;
  for (const auto& evidence : outputs) {
    if (!evidence.file_number || HandleFor(evidence.file_number))
      return Status::InvalidArgument("Projection reused compaction output");
    output_handles.push_back(
        AddSource(evidence.file_number, preserve && image_->point_complete_));
  }
  decltype(image_->canonical_) canonical(image_->canonical_.get_allocator());
  for (uint64_t file : committed_canonical_files) {
    const uint32_t handle = HandleFor(file);
    if (!handle || !(image_->sources_[handle - 2].flags & kLive) ||
        std::find(canonical.begin(), canonical.end(), handle) !=
            canonical.end())
      return Status::InvalidArgument("Projection committed source list");
    canonical.push_back(handle);
  }
  const size_t live_sources = static_cast<size_t>(
      std::count_if(image_->sources_.begin(), image_->sources_.end(),
                    [](const ReadSourceProjection::Source& s) {
                      return (s.flags & kLive) != 0;
                    }));
  if (canonical.size() != live_sources)
    return Status::InvalidArgument("Projection omitted live source");
  image_->canonical_ = std::move(canonical);
  Status status = EnsureHandleWidth();
  if (!status.ok()) return status;
  MaterializeOverlay();
  std::vector<uint8_t> accepted(image_->sources_.size() + 2, 0);
  for (uint32_t handle : input_handles) accepted[handle] = 1;
  for (size_t i = 0; i < outputs.size(); ++i) {
    status = VisitEvidence(scope, outputs[i], [&](uint32_t class_id) {
      const uint32_t owner = image_->classes_.Remap(class_id, output_handles[i], accepted);
      if (!owner) return;  // including concurrent flush and earlier outputs
      if (!(image_->sources_[owner - 2].flags & kProven))
        image_->sources_[output_handles[i] - 2].flags &= ~kProven;
    });
    if (!status.ok()) {
      LosePointCoverage();
      return status;
    }
  }
  // For a certified suffix, a remaining input owner rules out the
  // entire retained prefix. All outputs have already claimed their classes,
  // and no older upper file survives. An intervening flush owns its class
  // under a different code and therefore fails the same conditional update.
  // Otherwise an unvisited file might still carry an alias. Keep a marker.
  const bool erase = preserve && !ended && image_->point_complete_ &&
                     image_->classes_.available() &&
                     !image_->classes_.has_dirty() &&
                     std::all_of(input_handles.begin(), input_handles.end(),
                                 [&](uint32_t handle) {
                                   return image_->sources_[handle - 2].flags &
                                          kProven;
                                 });
  // Walk only the input evidence, including identities omitted by GC.
  // Missing evidence disables the entire projection below.
  for (const auto& input : consumed) {
    status = VisitEvidence(scope, input, [&](uint32_t class_id) {
      image_->classes_.RewriteOwner(class_id, erase ? 0 : 1, accepted);
    });
    if (!status.ok()) {
      LosePointCoverage();
      return status;
    }
  }
  if (!image_->point_complete_) {
    // A missing input capsule cannot prove that all references to its code
    // were cleared. Release the optional projection, rather than accumulate
    // retired catalog rows forever or recycle codes with dangling owners.
    auto unavailable = image_->classes_.options();
    unavailable.half_buckets = 0;
    const auto spec = image_->classes_.spec();
    const auto arena = image_->classes_.arena();
    status = image_->classes_.Initialize(spec, unavailable, arena);
    if (!status.ok()) return status;
    image_->overlay_.clear();
    ClearProofs();
  }
  for (uint32_t handle : input_handles) image_->sources_[handle - 2] = {};
  if (!image_->point_complete_) ClearProofs();
  return Status::OK();
}
Status ReadSourceProjectionEditor::Resize(
    const ReadPackedClasses::Options& options) {
  if (image_->singleton_) return Status::OK();
  if (image_->point_complete_ && !image_->has_upper_points_)
    return image_->classes_.Initialize(image_->classes_.spec(), options,
                                       image_->classes_.arena());
  MaterializeOverlay();
  ReadPackedClasses replacement;
  Status status = image_->classes_.Resize(options, &replacement);
  if (status.ok()) image_->classes_ = std::move(replacement);
  return status;
}
std::shared_ptr<const ReadSourceProjection> ReadSourceProjectionEditor::Seal() {
  static_assert(sizeof(ReadSourceProjection::Source) == 16);
  if (image_)
    for (size_t position = 0; position < image_->canonical_.size(); ++position)
      image_->sources_[image_->canonical_[position] - 2].canonical_position =
          static_cast<uint32_t>(position);
  return std::move(image_);
}

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
