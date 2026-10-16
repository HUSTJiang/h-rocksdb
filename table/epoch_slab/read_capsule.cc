// Copyright (c) 2011-present, Facebook, Inc. All rights reserved.
// Licensed under the Apache 2.0 License (see LICENSE.Apache).
#include "table/epoch_slab/read_capsule.h"

#include <algorithm>
#include <limits>

#ifdef ROCKSDB_MALLOC_USABLE_SIZE
#include <malloc.h>
#endif

#include "util/coding.h"
#include "util/crc32c.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {
namespace {
constexpr uint64_t kMagic = 0x3150414352545252ULL;  // RRTRCAP1, LE
constexpr size_t kHeader = 104;
size_t Allocation(const void* ptr, size_t bytes) {
#ifdef ROCKSDB_MALLOC_USABLE_SIZE
  return bytes == 0 ? 0 : malloc_usable_size(const_cast<void*>(ptr));
#else
  (void)ptr;
  return bytes;
#endif
}
uint64_t Mix(uint64_t value) {
  value = (value ^ (value >> 30)) * 0xbf58476d1ce4e5b9ULL;
  value = (value ^ (value >> 27)) * 0x94d049bb133111ebULL;
  return value ^ (value >> 31);
}
bool ValidBinding(const ReadCapsuleBinding& binding) {
  return binding.projection_scopes > 0 && binding.projection_scopes <= 32768 &&
         binding.coverage_begin <= binding.projection_scopes &&
         binding.coverage_count <=
             binding.projection_scopes - binding.coverage_begin &&
         binding.format_generation != 0 &&
         binding.range_offset <=
             std::numeric_limits<uint64_t>::max() - binding.range_length &&
         (binding.range_length != 0 ||
          (binding.range_offset == 0 && binding.range_checksum == 0));
}
bool SameBinding(const ReadCapsuleBinding& a, const ReadCapsuleBinding& b) {
  return a.cf_id == b.cf_id && a.file_number == b.file_number &&
         a.format_generation == b.format_generation &&
         a.hash_protocol_generation == b.hash_protocol_generation &&
         a.logical_level == b.logical_level &&
         a.logical_partition == b.logical_partition &&
         a.fifo_lineage == b.fifo_lineage &&
         a.projection_scopes == b.projection_scopes &&
         a.coverage_begin == b.coverage_begin &&
         a.coverage_count == b.coverage_count &&
         a.range_offset == b.range_offset && a.range_length == b.range_length &&
         a.range_checksum == b.range_checksum;
}
}  // namespace

void ReadCapsuleBuilder::Grow() {
  const size_t capacity = slots_.empty() ? 16 : slots_.size() * 2;
  std::vector<uint64_t> replacement(capacity, 0);
  peak_owned_bytes_ = std::max<uint64_t>(
      peak_owned_bytes_,
      AllocatedBytes() + Allocation(replacement.data(),
                                    replacement.capacity() * sizeof(uint64_t)));
  for (auto member : slots_) {
    if (member == 0) continue;
    size_t slot = static_cast<size_t>(Mix(member)) & (capacity - 1);
    while (replacement[slot] != 0) slot = (slot + 1) & (capacity - 1);
    replacement[slot] = member;
  }
  slots_.swap(replacement);
}

Status ReadCapsuleBuilder::Add(uint32_t scope, uint32_t identity) {
  if (scope >= projection_scopes_ || projection_scopes_ == 0 ||
      projection_scopes_ > 32768) {
    return Status::InvalidArgument(
        "capsule scope outside configured projection scopes");
  }
  if (slots_.empty()) Grow();
  const uint64_t member = ((static_cast<uint64_t>(scope) << 32) | identity) + 1;
  const auto find = [&] {
    size_t slot = static_cast<size_t>(Mix(member)) & (slots_.size() - 1);
    while (slots_[slot] != 0 && slots_[slot] != member)
      slot = (slot + 1) & (slots_.size() - 1);
    return slot;
  };
  size_t slot = find();
  if (slots_[slot] == member) return Status::OK();
  if (members_ + 1 > slots_.size() * 7 / 8) {
    Grow();
    slot = find();
  }
  slots_[slot] = member;
  ++members_;
  return Status::OK();
}

Status ReadCapsuleBuilder::Finish(const ReadCapsuleBinding& binding,
                                  std::string* output) {
  if (output == nullptr || !ValidBinding(binding) ||
      binding.projection_scopes != projection_scopes_) {
    return Status::InvalidArgument("capsule output/binding");
  }
  std::vector<uint32_t> counts(members_ == 0 ? 0 : binding.coverage_count, 0);
  for (auto member : slots_) {
    if (member == 0) continue;
    const uint32_t scope = static_cast<uint32_t>((member - 1) >> 32);
    if (scope < binding.coverage_begin ||
        scope >= binding.coverage_begin + binding.coverage_count) {
      return Status::InvalidArgument("capsule member outside coverage");
    }
    auto& count = counts[scope - binding.coverage_begin];
    if (count == std::numeric_limits<uint32_t>::max())
      return Status::InvalidArgument("capsule segment count overflow");
    ++count;
  }
  uint32_t segments = 0;
  for (auto count : counts) segments += count != 0;
  uint64_t total_size = kHeader + 4;
  for (uint32_t local = 0; local < counts.size(); ++local) {
    if (counts[local] != 0)
      total_size += VarintLength(local + binding.coverage_begin) +
                    VarintLength(counts[local]) +
                    static_cast<uint64_t>(counts[local]) * 4;
  }
  std::string encoded;
  if (total_size > encoded.max_size())
    return Status::InvalidArgument("capsule total length overflow");
  encoded.reserve(static_cast<size_t>(total_size));
  PutFixed64(&encoded, kMagic);
  PutFixed32(&encoded, 1);
  PutFixed32(&encoded, (binding.point_complete ? 1 : 0) |
                           (binding.range_complete ? 2 : 0));
  PutFixed32(&encoded, binding.cf_id);
  PutFixed64(&encoded, binding.file_number);
  PutFixed32(&encoded, binding.format_generation);
  PutFixed64(&encoded, binding.hash_protocol_generation);
  PutFixed32(&encoded, static_cast<uint32_t>(binding.logical_level));
  PutFixed64(&encoded, binding.logical_partition);
  PutFixed64(&encoded, binding.fifo_lineage);
  PutFixed32(&encoded, binding.projection_scopes);
  PutFixed32(&encoded, binding.coverage_begin);
  PutFixed32(&encoded, binding.coverage_count);
  PutFixed32(&encoded, segments);
  PutFixed64(&encoded, binding.range_offset);
  PutFixed64(&encoded, binding.range_length);
  PutFixed32(&encoded, binding.range_checksum);
  PutFixed64(&encoded, members_);
  if (encoded.size() != kHeader)
    return Status::Corruption("capsule encoder header size");
  std::vector<size_t> cursors(counts.size(), 0);
  for (uint32_t local = 0; local < counts.size(); ++local) {
    if (counts[local] == 0) continue;
    PutVarint32(&encoded, local + binding.coverage_begin);
    PutVarint32(&encoded, counts[local]);
    cursors[local] = encoded.size();
    if (counts[local] > (encoded.max_size() - encoded.size()) / 4) {
      return Status::InvalidArgument("capsule encoding length overflow");
    }
    encoded.resize(encoded.size() + static_cast<size_t>(counts[local]) * 4);
  }
  // O(slots+scopes+identities), not one full set traversal per route.
  for (auto member : slots_) {
    if (member == 0) continue;
    const uint64_t scoped = member - 1;
    const uint32_t scope = static_cast<uint32_t>(scoped >> 32);
    auto& cursor = cursors[scope - binding.coverage_begin];
    EncodeFixed32(&encoded[cursor], static_cast<uint32_t>(scoped));
    cursor += 4;
  }
  PutFixed32(&encoded, crc32c::Value(encoded.data(), encoded.size()));
  peak_owned_bytes_ = std::max<uint64_t>(
      peak_owned_bytes_,
      AllocatedBytes() +
          Allocation(counts.data(), counts.capacity() * sizeof(uint32_t)) +
          Allocation(cursors.data(), cursors.capacity() * sizeof(size_t)) +
          Allocation(encoded.data(), encoded.capacity() + 1));
  *output = std::move(encoded);
  std::vector<uint64_t>().swap(slots_);
  members_ = 0;
  return Status::OK();
}

size_t ReadCapsuleBuilder::AllocatedBytes() const {
  return sizeof(*this) +
         Allocation(slots_.data(), slots_.capacity() * sizeof(uint64_t));
}

Status ReadCapsuleView::Decode(const Slice& input,
                               const ReadCapsuleBinding& expected) {
  if (!ValidBinding(expected) || input.size() < kHeader + 4 ||
      DecodeFixed64(input.data()) != kMagic ||
      DecodeFixed32(input.data() + 8) != 1 ||
      (DecodeFixed32(input.data() + 12) & ~3U) != 0 ||
      crc32c::Value(input.data(), input.size() - 4) !=
          DecodeFixed32(input.data() + input.size() - 4)) {
    return Status::Corruption("capsule header/checksum/features");
  }
  ReadCapsuleView candidate;
  auto& binding = candidate.binding_;
  const auto ptr = input.data();
  binding.point_complete = (DecodeFixed32(ptr + 12) & 1) != 0;
  binding.range_complete = (DecodeFixed32(ptr + 12) & 2) != 0;
  binding.cf_id = DecodeFixed32(ptr + 16);
  binding.file_number = DecodeFixed64(ptr + 20);
  binding.format_generation = DecodeFixed32(ptr + 28);
  binding.hash_protocol_generation = DecodeFixed64(ptr + 32);
  binding.logical_level = static_cast<int32_t>(DecodeFixed32(ptr + 40));
  binding.logical_partition = DecodeFixed64(ptr + 44);
  binding.fifo_lineage = DecodeFixed64(ptr + 52);
  binding.projection_scopes = DecodeFixed32(ptr + 60);
  binding.coverage_begin = DecodeFixed32(ptr + 64);
  binding.coverage_count = DecodeFixed32(ptr + 68);
  candidate.segments_ = DecodeFixed32(ptr + 72);
  binding.range_offset = DecodeFixed64(ptr + 76);
  binding.range_length = DecodeFixed64(ptr + 84);
  binding.range_checksum = DecodeFixed32(ptr + 92);
  candidate.identities_ = DecodeFixed64(ptr + 96);
  if (!ValidBinding(binding) || !SameBinding(binding, expected) ||
      candidate.segments_ > binding.coverage_count) {
    return Status::Corruption(
        "capsule disagrees with committed file/protocol/coverage/range "
        "binding");
  }
  candidate.points_ = Slice(ptr + kHeader, input.size() - kHeader - 4);
  Slice points = candidate.points_;
  uint64_t total = 0;
  uint32_t previous = 0;
  for (uint32_t i = 0; i < candidate.segments_; ++i) {
    uint32_t scope, count;
    if (!GetVarint32(&points, &scope) || !GetVarint32(&points, &count) ||
        count == 0 || (i != 0 && scope <= previous) ||
        scope < binding.coverage_begin ||
        scope >= binding.coverage_begin + binding.coverage_count ||
        count > points.size() / 4) {
      return Status::Corruption(
          "capsule truncated/unordered/outside scoped point32 segment");
    }
    points.remove_prefix(static_cast<size_t>(count) * 4);
    total += count;
    previous = scope;
  }
  if (!points.empty() || total != candidate.identities_)
    return Status::Corruption("capsule total identities/trailing bytes");
  candidate.valid_ = true;
  *this = candidate;
  return Status::OK();
}

bool ReadCapsuleView::Covers(uint32_t scope) const {
  return valid_ && scope >= binding_.coverage_begin &&
         scope < binding_.coverage_begin + binding_.coverage_count;
}

Status ReadCapsuleOutputs::Record(const ReadCapsuleBinding& binding,
                                 std::string bytes) {
  auto output = std::make_shared<ReadCapsuleOutput>();
  output->binding = binding;
  output->bytes = std::move(bytes);
  Status s = output->view.Decode(output->bytes, binding);
  if (!s.ok()) return s;
  std::lock_guard<std::mutex> lock(mutex_);
  if (!files_.emplace(binding.file_number, std::move(output)).second)
    return Status::Corruption("Route duplicate output capsule");
  return Status::OK();
}
std::shared_ptr<const ReadCapsuleOutput> ReadCapsuleOutputs::Find(
    uint64_t file_number) const {
  std::lock_guard<std::mutex> lock(mutex_);
  const auto it = files_.find(file_number);
  return it == files_.end() ? nullptr : it->second;
}
size_t ReadCapsuleOutputs::size() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return files_.size();
}

Status ReadCapsuleView::Visit(
    const std::function<Status(uint32_t, const Slice&)>& visitor) const {
  if (!valid_ || !visitor)
    return Status::InvalidArgument("unvalidated capsule/visitor");
  Slice points = points_;
  for (uint32_t i = 0; i < segments_; ++i) {
    uint32_t scope, count;
    if (!GetVarint32(&points, &scope) || !GetVarint32(&points, &count) ||
        count > points.size() / 4) {
      return Status::Corruption("capsule backing changed after validation");
    }
    Status s =
        visitor(scope, Slice(points.data(), static_cast<size_t>(count) * 4));
    if (!s.ok()) return s;
    points.remove_prefix(static_cast<size_t>(count) * 4);
  }
  return points.empty() ? Status::OK()
                        : Status::Corruption("capsule backing trailing bytes");
}
}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
