// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).

#include "table/epoch_slab/route_handle_locator.h"

#include <algorithm>
#include <cstring>

namespace ROCKSDB_NAMESPACE {
namespace epoch {

namespace {
// Double-hashing over the 16-byte hash128 identity: h_i = low + i * high.
inline void BloomHashes(const std::string& identity, uint64_t* h1,
                        uint64_t* h2) {
  uint64_t low = 0;
  uint64_t high = 0;
  if (identity.size() == 2 * sizeof(uint64_t)) {
    std::memcpy(&low, identity.data(), sizeof(low));
    std::memcpy(&high, identity.data() + sizeof(low), sizeof(high));
  } else {
    // Defensive: never claim absence for malformed identities. Any fixed
    // non-zero probe pair keeps the gate conservative (may-contain).
    low = 0x9e3779b97f4a7c15ull;
    high = 0xbf58476d1ce4e5b9ull;
  }
  *h1 = low;
  *h2 = high | 1ull;  // odd step keeps all k probes distinct mod 2^19
}
}  // namespace

std::shared_ptr<LocatorDirectory::Chunk> LocatorDirectory::DetachChunk(
    const std::array<std::shared_ptr<const Chunk>, kMaxChunks>& chunks,
    uint32_t chunk) {
  if (chunks[chunk] != nullptr) {
    return std::make_shared<Chunk>(*chunks[chunk]);
  }
  return std::make_shared<Chunk>();
}

namespace {
// Validates the remap contract (design section 13.2): unique ascending
// handles, every handle inside (0, limit], and a strictly newer generation.
Status CheckRemaps(const std::vector<HandleRemap>& remaps, uint32_t limit,
                    uint64_t old_generation, uint64_t new_generation) {
  if (new_generation <= old_generation) {
    return Status::InvalidArgument(
        "locator: generation must advance on every publication");
  }
  Handle prev = kHandleNull;
  for (const auto& r : remaps) {
    if (r.handle == kHandleNull || r.handle > limit) {
      return Status::InvalidArgument("locator: remap handle out of range");
    }
    if (r.handle <= prev) {
      return Status::InvalidArgument(
          "locator: remaps must be unique and ascending");
    }
    if (!r.empty && r.file_number == 0) {
      return Status::InvalidArgument(
          "locator: kFile remap needs a non-zero file number");
    }
    prev = r.handle;
  }
  return Status::OK();
}
}  // namespace

Status LocatorDirectory::InstallImage(
    uint32_t new_size, const std::vector<ImageEntry>& entries,
    uint64_t generation, LocatorDirectory* out) const {
  if (out == nullptr) return Status::InvalidArgument("locator: null out");
  if (new_size > kMaxHandles) {
    return Status::InvalidArgument("locator: bad image namespace");
  }
  LocatorDirectory next;
  next.size_ = new_size;
  next.generation_ = generation;
  Handle prev = kHandleNull;
  uint32_t detached = kMaxChunks;  // none
  std::shared_ptr<Chunk> mutable_chunk;
  for (const auto& entry : entries) {
    if (entry.handle == kHandleNull || entry.handle > new_size ||
        entry.handle <= prev) {
      return Status::InvalidArgument(
          "locator: image entries must be unique and ascending");
    }
    if (entry.state == HandleLocatorState::kFile && entry.file_number == 0) {
      return Status::InvalidArgument(
          "locator: image kFile entry needs a file number");
    }
    prev = entry.handle;
    const uint32_t chunk = (entry.handle - 1) / kChunkEntries;
    if (chunk != detached) {
      if (mutable_chunk) {
        next.chunks_[detached] = std::move(mutable_chunk);
      }
      mutable_chunk = std::make_shared<Chunk>();
      detached = chunk;
    }
    HandleLocatorEntry stored;
    stored.file_number =
        entry.state == HandleLocatorState::kFile ? entry.file_number : 0;
    stored.locator_generation = generation;
    stored.state = entry.state;
    (*mutable_chunk)[(entry.handle - 1) % kChunkEntries] = stored;
  }
  if (mutable_chunk) {
    next.chunks_[detached] = std::move(mutable_chunk);
  }
  *out = std::move(next);
  return Status::OK();
}

Status LocatorDirectory::ExtendAndRemap(
    uint32_t new_size, const std::vector<HandleRemap>& remaps,
    uint64_t new_generation, LocatorDirectory* out) const {
  if (out == nullptr) return Status::InvalidArgument("locator: null out");
  if (new_size < size_ || new_size > kMaxHandles) {
    return Status::InvalidArgument("locator: bad namespace extension");
  }
  Status s = CheckRemaps(remaps, new_size, generation_, new_generation);
  if (!s.ok()) return s;
  LocatorDirectory next;
  next.chunks_ = chunks_;
  next.size_ = new_size;
  next.generation_ = new_generation;
  uint32_t detached = kMaxChunks;  // none
  std::shared_ptr<Chunk> mutable_chunk;
  for (const auto& r : remaps) {
    const uint32_t chunk = (r.handle - 1) / kChunkEntries;
    if (chunk != detached) {
      if (mutable_chunk) {
        next.chunks_[detached] = std::move(mutable_chunk);
      }
      mutable_chunk = DetachChunk(chunks_, chunk);
      detached = chunk;
    }
    HandleLocatorEntry entry;
    entry.file_number = r.empty ? 0 : r.file_number;
    entry.locator_generation = new_generation;
    entry.state = r.empty ? HandleLocatorState::kEmpty
                          : HandleLocatorState::kFile;
    (*mutable_chunk)[(r.handle - 1) % kChunkEntries] = entry;
  }
  if (mutable_chunk) {
    next.chunks_[detached] = std::move(mutable_chunk);
  }
  *out = std::move(next);
  return Status::OK();
}

Status LocatorDirectory::ApplyRemap(const std::vector<HandleRemap>& remaps,
                                    uint64_t new_generation,
                                    LocatorDirectory* out) const {
  if (out == nullptr) return Status::InvalidArgument("locator: null out");
  Status s = CheckRemaps(remaps, size_, generation_, new_generation);
  if (!s.ok()) return s;
  LocatorDirectory next;
  next.chunks_ = chunks_;
  next.size_ = size_;
  next.generation_ = new_generation;
  uint32_t detached = kMaxChunks;  // none
  std::shared_ptr<Chunk> mutable_chunk;
  for (const auto& r : remaps) {
    const uint32_t chunk = (r.handle - 1) / kChunkEntries;
    if (chunk != detached) {
      if (mutable_chunk) {
        next.chunks_[detached] = std::move(mutable_chunk);
      }
      mutable_chunk = DetachChunk(chunks_, chunk);
      detached = chunk;
    }
    HandleLocatorEntry entry;
    entry.file_number = r.empty ? 0 : r.file_number;
    entry.locator_generation = new_generation;
    entry.state = r.empty ? HandleLocatorState::kEmpty
                          : HandleLocatorState::kFile;
    (*mutable_chunk)[(r.handle - 1) % kChunkEntries] = entry;
  }
  if (mutable_chunk) {
    next.chunks_[detached] = std::move(mutable_chunk);
  }
  *out = std::move(next);
  return Status::OK();
}

Status LocatorDirectory::Retire(const std::vector<Handle>& handles,
                                uint64_t new_generation,
                                LocatorDirectory* out) const {
  if (out == nullptr) return Status::InvalidArgument("locator: null out");
  if (new_generation <= generation_) {
    return Status::InvalidArgument(
        "locator: generation must advance on every publication");
  }
  LocatorDirectory next;
  next.chunks_ = chunks_;
  next.size_ = size_;
  next.generation_ = new_generation;
  Handle prev = kHandleNull;
  uint32_t detached = kMaxChunks;  // none
  std::shared_ptr<Chunk> mutable_chunk;
  for (const Handle h : handles) {
    if (h == kHandleNull || h > size_) {
      return Status::InvalidArgument("locator: retire handle out of range");
    }
    if (h <= prev) {
      return Status::InvalidArgument(
          "locator: retired handles must be unique and ascending");
    }
    prev = h;
    const uint32_t chunk = (h - 1) / kChunkEntries;
    if (chunk != detached) {
      if (mutable_chunk) {
        next.chunks_[detached] = std::move(mutable_chunk);
      }
      mutable_chunk = DetachChunk(chunks_, chunk);
      detached = chunk;
    }
    HandleLocatorEntry entry;
    entry.locator_generation = new_generation;
    entry.state = HandleLocatorState::kRetired;
    (*mutable_chunk)[(h - 1) % kChunkEntries] = entry;
  }
  if (mutable_chunk) {
    next.chunks_[detached] = std::move(mutable_chunk);
  }
  *out = std::move(next);
  return Status::OK();
}

const OwnerRecord* OwnerDirectory::Lookup(
    const KeyIdentity& identity, const std::string& exact_key) const {
  const auto& chunk = chunks_[ChunkFor(identity)];
  if (chunk == nullptr) return nullptr;
  const auto it = chunk->find(identity);
  if (it == chunk->end()) return nullptr;
  for (const auto& record : it->second) {
    if (record.key == exact_key) return &record;
  }
  return nullptr;
}

bool OwnerDirectory::HasCollision(const KeyIdentity& identity,
                                  const std::string& exact_key) const {
  const auto& chunk = chunks_[ChunkFor(identity)];
  if (chunk == nullptr) return false;
  const auto it = chunk->find(identity);
  if (it == chunk->end()) return false;
  for (const auto& record : it->second) {
    if (record.key != exact_key) return true;
  }
  return false;
}

bool OwnerDirectory::LookupIdentity(const KeyIdentity& identity,
                                    Handle* handle) const {
  if (handle == nullptr) return false;
  const auto& chunk = chunks_[ChunkFor(identity)];
  if (chunk == nullptr) return false;
  const auto it = chunk->find(identity);
  if (it == chunk->end() || it->second.size() != 1) return false;
  *handle = it->second.front().handle;
  return *handle != kHandleNull;
}

void OwnerDirectory::CollectAll(std::vector<OwnerRecord>* records) const {
  if (records == nullptr) return;
  for (const auto& chunk : chunks_) {
    if (chunk == nullptr) continue;
    for (const auto& item : *chunk) {
      records->insert(records->end(), item.second.begin(), item.second.end());
    }
  }
}

void OwnerDirectory::CollectByHandle(Handle handle, uint64_t file_number,
                                     std::vector<std::string>* keys) const {
  if (keys == nullptr || handle == kHandleNull) return;
  const uint32_t bucket = static_cast<uint32_t>(
      (static_cast<uint32_t>(handle) * 0x9e3779b9u) &
      (OwnerDirectory::kChunkCount - 1));
  const auto& chunk = handle_chunks_[bucket];
  if (chunk == nullptr) return;
  const auto it = chunk->find(handle);
  if (it == chunk->end()) return;
  for (const auto& ref : it->second) {
    const OwnerRecord* record = Lookup(ref.identity, ref.key);
    if (record != nullptr &&
        (file_number == 0 || record->file_number == file_number)) {
      keys->push_back(record->key);
    }
  }
}

Status OwnerDirectory::Apply(const std::vector<OwnerRecord>& enters,
                             const std::vector<OwnerExit>& exits,
                             const std::vector<OwnerRelocate>& relocates,
                             OwnerDirectory* out) const {
  if (out == nullptr) return Status::InvalidArgument("owners: null out");
  OwnerDirectory next;
  next.chunks_ = chunks_;
  next.handle_chunks_ = handle_chunks_;
  next.size_ = size_;
  std::array<std::shared_ptr<Chunk>, kChunkCount> writable{};
  std::array<std::shared_ptr<HandleChunk>, kChunkCount> handle_writable{};
  auto mutable_chunk = [&](uint32_t index) -> Chunk* {
    if (writable[index] == nullptr) {
      writable[index] = chunks_[index] == nullptr
                            ? std::make_shared<Chunk>()
                            : std::make_shared<Chunk>(*chunks_[index]);
      next.chunks_[index] = writable[index];
    }
    return writable[index].get();
  };
  auto mutable_handle_chunk = [&](Handle handle) -> HandleChunk* {
    const uint32_t index = static_cast<uint32_t>(
        (static_cast<uint32_t>(handle) * 0x9e3779b9u) &
        (OwnerDirectory::kChunkCount - 1));
    if (handle_writable[index] == nullptr) {
      handle_writable[index] =
          handle_chunks_[index] == nullptr
              ? std::make_shared<HandleChunk>()
              : std::make_shared<HandleChunk>(*handle_chunks_[index]);
      next.handle_chunks_[index] = handle_writable[index];
    }
    return handle_writable[index].get();
  };
  auto add_handle_ref = [&](Handle handle, const KeyIdentity& identity,
                            const std::string& key) {
    if (handle == kHandleNull) return;
    HandleChunk* chunk = mutable_handle_chunk(handle);
    auto& refs = (*chunk)[handle];
    auto it = std::find_if(refs.begin(), refs.end(),
                           [&](const OwnerRef& ref) {
                             return ref.identity == identity && ref.key == key;
                           });
    if (it == refs.end()) refs.push_back(OwnerRef{identity, key});
  };
  auto remove_handle_ref = [&](Handle handle, const KeyIdentity& identity,
                               const std::string& key) {
    if (handle == kHandleNull) return;
    HandleChunk* chunk = mutable_handle_chunk(handle);
    auto it = chunk->find(handle);
    if (it == chunk->end()) return;
    auto& refs = it->second;
    refs.erase(std::remove_if(refs.begin(), refs.end(),
                              [&](const OwnerRef& ref) {
                                return ref.identity == identity &&
                                       ref.key == key;
                              }),
               refs.end());
    if (refs.empty()) chunk->erase(it);
  };
  for (const auto& enter : enters) {
    if (enter.handle == kHandleNull || enter.file_number == 0 ||
        enter.key.empty()) {
      return Status::InvalidArgument("owners: malformed logical enter");
    }
    Chunk* chunk = mutable_chunk(ChunkFor(enter.identity));
    auto& records = (*chunk)[enter.identity];
    bool replaced = false;
    for (auto& record : records) {
      if (record.key == enter.key) {
        const Handle old_handle = record.handle;
        record = enter;
        if (old_handle != enter.handle) {
          remove_handle_ref(old_handle, enter.identity, enter.key);
          add_handle_ref(enter.handle, enter.identity, enter.key);
        }
        replaced = true;
        break;
      }
    }
    if (!replaced) {
      records.push_back(enter);
      add_handle_ref(enter.handle, enter.identity, enter.key);
      ++next.size_;
    }
  }
  for (const auto& exit : exits) {
    if (exit.expected_file == 0 || exit.key.empty()) {
      return Status::InvalidArgument("owners: malformed logical exit");
    }
    Chunk* chunk = mutable_chunk(ChunkFor(exit.identity));
    auto it = chunk->find(exit.identity);
    if (it == chunk->end()) continue;
    auto& records = it->second;
    auto record = std::find_if(records.begin(), records.end(),
                               [&](const OwnerRecord& candidate) {
                                 return candidate.key == exit.key;
                               });
    if (record == records.end()) continue;
    if ((exit.expected_handle != kHandleNull &&
         record->handle != exit.expected_handle) ||
        record->file_number != exit.expected_file) {
      continue;
    }
    const Handle old_handle = record->handle;
    records.erase(record);
    remove_handle_ref(old_handle, exit.identity, exit.key);
    --next.size_;
    if (records.empty()) chunk->erase(it);
  }
  for (const auto& relocate : relocates) {
    if (relocate.handle == kHandleNull || relocate.expected_file == 0) {
      return Status::InvalidArgument("owners: malformed physical relocate");
    }
    const uint32_t hindex = static_cast<uint32_t>(
        (static_cast<uint32_t>(relocate.handle) * 0x9e3779b9u) &
        (OwnerDirectory::kChunkCount - 1));
    const auto& hchunk = next.handle_chunks_[hindex];
    if (hchunk == nullptr) continue;
    const auto hit = hchunk->find(relocate.handle);
    if (hit == hchunk->end()) continue;
    // Copy the refs because removing an owner mutates the handle chunk.
    const std::vector<OwnerRef> refs = hit->second;
    for (const auto& ref : refs) {
      Chunk* chunk = mutable_chunk(ChunkFor(ref.identity));
      auto it = chunk->find(ref.identity);
      if (it == chunk->end()) continue;
      auto record = std::find_if(it->second.begin(), it->second.end(),
                                 [&](const OwnerRecord& candidate) {
                                   return candidate.key == ref.key &&
                                          candidate.handle == relocate.handle &&
                                          candidate.file_number ==
                                              relocate.expected_file;
                                 });
      if (record == it->second.end()) continue;
      if (relocate.new_file == 0) {
        it->second.erase(record);
        remove_handle_ref(relocate.handle, ref.identity, ref.key);
        if (next.size_ == 0) {
          return Status::Corruption("owners: size underflow on relocate");
        }
        --next.size_;
      } else {
        record->file_number = relocate.new_file;
      }
      if (it->second.empty()) chunk->erase(it);
    }
  }
  *out = std::move(next);
  return Status::OK();
}

const std::vector<Handle>* FileHandleDirectory::Lookup(
    uint64_t file_number) const {
  if (file_number == 0) return nullptr;
  const auto& chunk = chunks_[ChunkFor(file_number)];
  if (chunk == nullptr) return nullptr;
  const auto it = chunk->find(file_number);
  return it == chunk->end() ? nullptr : &it->second;
}

Status FileHandleDirectory::Apply(const std::vector<FileHandleChange>& changes,
                                  FileHandleDirectory* out) const {
  if (out == nullptr) return Status::InvalidArgument("file handles: null out");
  FileHandleDirectory next;
  next.chunks_ = chunks_;
  std::array<std::shared_ptr<Chunk>, kChunkCount> writable{};
  auto mutable_chunk = [&](uint32_t index) -> Chunk* {
    if (writable[index] == nullptr) {
      writable[index] = chunks_[index] == nullptr
                            ? std::make_shared<Chunk>()
                            : std::make_shared<Chunk>(*chunks_[index]);
      next.chunks_[index] = writable[index];
    }
    return writable[index].get();
  };
  for (const auto& change : changes) {
    if (change.file_number == 0 || change.handle == kHandleNull) {
      return Status::InvalidArgument("file handles: malformed change");
    }
    Chunk* chunk = mutable_chunk(ChunkFor(change.file_number));
    auto& handles = (*chunk)[change.file_number];
    auto it = std::lower_bound(handles.begin(), handles.end(), change.handle);
    if (change.add) {
      if (it == handles.end() || *it != change.handle) {
        handles.insert(it, change.handle);
      }
    } else if (it != handles.end() && *it == change.handle) {
      handles.erase(it);
    }
    if (handles.empty()) chunk->erase(change.file_number);
  }
  *out = std::move(next);
  return Status::OK();
}

Status HandleRefTable::ApplyBatch(uint32_t new_size,
                                  const std::vector<Handle>& inc,
                                  const std::vector<Handle>& dec,
                                  HandleRefTable* out) const {
  if (out == nullptr) return Status::InvalidArgument("refs: null out");
  const uint32_t old_size = size();
  if (new_size < old_size || new_size > kHandleMax) {
    return Status::InvalidArgument("refs: bad namespace size");
  }
  auto counts = std::make_shared<std::vector<uint32_t>>(new_size + 1, 0);
  if (counts_ != nullptr) {
    std::copy(counts_->begin(), counts_->end(), counts->begin());
  }
  for (const Handle h : inc) {
    if (h == kHandleNull || h > new_size) {
      return Status::InvalidArgument("refs: inc handle out of range");
    }
    (*counts)[h] += 1;
  }
  for (const Handle h : dec) {
    if (h == kHandleNull || h > new_size || (*counts)[h] == 0) {
      return Status::InvalidArgument("refs: dec handle not referenced");
    }
    (*counts)[h] -= 1;
  }
  HandleRefTable next;
  next.counts_ = std::move(counts);
  *out = std::move(next);
  return Status::OK();
}

namespace {
// Shared segment-fill core for both RouteLiveBloomAddBatch overloads:
// hash_of(i, &h1, &h2) supplies the double-hash pair of identity i.
template <typename HashOf>
void AddIdentitiesToBloom(
    const std::vector<std::shared_ptr<const RouteLiveBloom>>& src,
    uint64_t src_adds, bool is_fresh_route, size_t n, HashOf hash_of,
    std::vector<std::shared_ptr<const RouteLiveBloom>>* dst,
    uint64_t* dst_adds) {
  *dst = src;
  *dst_adds = src_adds;
  if (n == 0) return;
  if (dst->empty()) {
    // Unknown gate on a route that may predate it: never synthesize a
    // partial gate (a missing older key would read as absent). Only a
    // first-touch route may open its first segment.
    if (!is_fresh_route) return;
    dst->push_back(std::make_shared<RouteLiveBloom>());
    *dst_adds = 0;
  }
  size_t pos = 0;
  while (pos < n) {
    if (*dst_adds >= RouteLiveBloom::kKeysPerSegment) {
      dst->push_back(std::make_shared<RouteLiveBloom>());
      *dst_adds = 0;
    }
    // One tail clone per segment fill: every fitting identity lands in the
    // same copy.
    const size_t room = static_cast<size_t>(RouteLiveBloom::kKeysPerSegment -
                                            *dst_adds);
    const size_t take = std::min(room, n - pos);
    std::shared_ptr<RouteLiveBloom> tail =
        std::make_shared<RouteLiveBloom>(*dst->back());
    for (size_t i = 0; i < take; ++i) {
      uint64_t h1 = 0;
      uint64_t h2 = 0;
      hash_of(pos + i, &h1, &h2);
      for (uint64_t k = 0; k < RouteLiveBloom::kHashes; ++k) {
        const uint64_t bit = (h1 + k * h2) & (RouteLiveBloom::kBits - 1);
        tail->words[bit >> 6] |= (1ull << (bit & 63));
      }
    }
    dst->back() = std::move(tail);
    *dst_adds += take;
    pos += take;
  }
}

}  // namespace

void RouteLiveBloomAddBatch(
    const std::vector<std::shared_ptr<const RouteLiveBloom>>& src,
    uint64_t src_adds, bool is_fresh_route,
    const std::vector<std::string>& identities,
    std::vector<std::shared_ptr<const RouteLiveBloom>>* dst,
    uint64_t* dst_adds) {
  AddIdentitiesToBloom(
      src, src_adds, is_fresh_route, identities.size(),
      [&](size_t i, uint64_t* h1, uint64_t* h2) {
        BloomHashes(identities[i], h1, h2);
      },
      dst, dst_adds);
}

void RouteLiveBloomAddBatch(
    const std::vector<std::shared_ptr<const RouteLiveBloom>>& src,
    uint64_t src_adds, bool is_fresh_route,
    const std::vector<KeyIdentity>& identities,
    std::vector<std::shared_ptr<const RouteLiveBloom>>* dst,
    uint64_t* dst_adds) {
  AddIdentitiesToBloom(
      src, src_adds, is_fresh_route, identities.size(),
      [&](size_t i, uint64_t* h1, uint64_t* h2) {
        *h1 = identities[i].lo;
        *h2 = identities[i].hi | 1ull;
      },
      dst, dst_adds);
}

bool RouteLiveBloomMayContain(
    const std::vector<std::shared_ptr<const RouteLiveBloom>>& segments,
    const std::string& identity) {
  if (segments.empty()) return true;  // unknown gate: conservative
  uint64_t h1 = 0;
  uint64_t h2 = 0;
  BloomHashes(identity, &h1, &h2);
  return RouteLiveBloomMayContainHash(segments, h1, h2);
}

bool RouteLiveBloomMayContainHash(
    const std::vector<std::shared_ptr<const RouteLiveBloom>>& segments,
    uint64_t low64, uint64_t high64) {
  if (segments.empty()) return true;  // unknown gate: conservative
  const uint64_t h1 = low64;
  const uint64_t h2 = high64 | 1ull;
  for (const auto& seg : segments) {
    bool hit = true;
    for (uint64_t i = 0; i < RouteLiveBloom::kHashes; ++i) {
      const uint64_t bit = (h1 + i * h2) & (RouteLiveBloom::kBits - 1);
      if (((seg->words[bit >> 6] >> (bit & 63)) & 1ull) == 0) {
        hit = false;
        break;
      }
    }
    if (hit) return true;
  }
  return false;
}

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
