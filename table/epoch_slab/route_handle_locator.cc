// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).

#include "table/epoch_slab/route_handle_locator.h"

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <cstring>

namespace ROCKSDB_NAMESPACE {
namespace epoch {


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
    if (r.file_number == 0) {
      return Status::InvalidArgument(
          "locator: remap needs a non-zero file number");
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
    entry.file_number = r.file_number;
    entry.locator_generation = new_generation;
    entry.state = HandleLocatorState::kFile;
    // Diagnostic only (env-gated): adopting a handle that a different live
    // file already owns would make two live SSTs share one handle and let a
    // later sink retire the handle out from under the other file's keys.
    // Production relies on the claim lifetime contract; this catches a
    // regression of it in tests/benchmarks.
    if (getenv("EPOCH_VERIFY_HANDLE_EXCLUSIVE") != nullptr) {
      const HandleLocatorEntry& prev = Get(r.handle);
      if (prev.state == HandleLocatorState::kFile &&
          prev.file_number != r.file_number) {
        std::fprintf(stderr,
                     "epoch handle exclusivity violation (adopt): handle=%u "
                     "live_file=%llu new_file=%llu gen=%llu\n",
                     static_cast<unsigned>(r.handle),
                     static_cast<unsigned long long>(prev.file_number),
                     static_cast<unsigned long long>(r.file_number),
                     static_cast<unsigned long long>(new_generation));
      }
    }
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
    entry.file_number = r.file_number;
    entry.locator_generation = new_generation;
    entry.state = HandleLocatorState::kFile;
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

Status HandleRefTable::ReleaseHandles(uint32_t new_size,
                                      const std::vector<Handle>& handles,
                                      HandleRefTable* out) const {
  if (out == nullptr) return Status::InvalidArgument("refs: null out");
  if (new_size < size() || new_size > kHandleMax) {
    return Status::InvalidArgument("refs: bad namespace size");
  }
  auto counts = std::make_shared<std::vector<uint32_t>>(new_size + 1, 0);
  if (counts_) std::copy(counts_->begin(), counts_->end(), counts->begin());
  for (Handle h : handles) {
    if (h == kHandleNull || h > new_size) {
      return Status::InvalidArgument("refs: release handle out of range");
    }
    (*counts)[h] = 0;
  }
  HandleRefTable next;
  next.counts_ = std::move(counts);
  *out = std::move(next);
  return Status::OK();
}

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
