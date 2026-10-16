// Copyright (c) 2011-present, Facebook, Inc. All rights reserved.
// Licensed under the Apache 2.0 License (see LICENSE.Apache).
#include "table/epoch_slab/read_head_directory.h"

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
constexpr uint64_t kMagic = 0x3252494448545252ULL;  // RRTHDIR2, LE
uint64_t OrderPrefix(const char* data) {
  uint64_t value = DecodeFixed64(data);
  value = ((value & 0x00ff00ff00ff00ffULL) << 8) |
          ((value & 0xff00ff00ff00ff00ULL) >> 8);
  value = ((value & 0x0000ffff0000ffffULL) << 16) |
          ((value & 0xffff0000ffff0000ULL) >> 16);
  return (value << 32) | (value >> 32);
}
size_t Allocation(const void* ptr, size_t size) {
#ifdef ROCKSDB_MALLOC_USABLE_SIZE
  return size == 0 ? 0 : malloc_usable_size(const_cast<void*>(ptr));
#else
  (void)ptr;
  return size;
#endif
}
size_t StringAllocation(const std::string& value) {
  const auto ptr = reinterpret_cast<uintptr_t>(value.data());
  const auto begin = reinterpret_cast<uintptr_t>(&value);
  if (ptr >= begin && ptr < begin + sizeof(value)) return 0;
  return Allocation(value.data(), value.capacity() + 1);
}
}  // namespace

Status ReadHeadDirectory::AddBlock(Block physical, bool has_heads,
                                   const Slice& first, const Slice& last) {
  if (finished_ || comparator_ == nullptr || physical.size == 0 ||
      first.size() > max_key_bytes_ || last.size() > max_key_bytes_ ||
      blocks_ == std::numeric_limits<uint32_t>::max() ||
      physical.offset < previous_end_ ||
      physical.offset > std::numeric_limits<uint64_t>::max() - physical.size ||
      (!has_heads && blocks_ == 0) ||
      (has_heads &&
       (comparator_->Compare(first, last) > 0 ||
        (heads_ != 0 &&
         comparator_->Compare(Slice(previous_last_head_), first) >= 0)))) {
    return Status::InvalidArgument("head directory block/order/lifecycle");
  }
  // Encoded section addressing is 32-bit. Oversize sections cannot wrap.
  if (physical_.size() > std::numeric_limits<uint32_t>::max() - 20 ||
      fences_.size() > std::numeric_limits<uint32_t>::max() - 15 ||
      first.size() >
          std::numeric_limits<uint32_t>::max() - 15 - fences_.size()) {
    return Status::InvalidArgument("head directory section too large");
  }
  if (blocks_ % kPhysicalGroup == 0) {
    physical_anchors_.push_back(
        {previous_end_, static_cast<uint32_t>(physical_.size())});
  }
  PutVarint64(&physical_, physical.offset - previous_end_);
  PutVarint32(&physical_, physical.size);
  if (has_heads) {
    std::string fence = first.ToString();
    if (bytewise_lower_fences_ && comparator_ == BytewiseComparator() &&
        heads_ != 0 && previous_last_head_.size() == fence.size()) {
      size_t differing = 0;
      while (differing < fence.size() &&
             previous_last_head_[differing] == fence[differing])
        ++differing;
      // Keep a complete key object of the SAME length. At the first
      // differing byte, first_head is greater; zeroing all later bytes
      // preserves previous_last_head < fence <= first_head. Only the
      // actual built-in bytewise Comparator has this construction proof.
      if (differing < fence.size()) {
        std::fill(fence.begin() + differing + 1, fence.end(), '\0');
      }
    }
    uint32_t shared = 0;
    if (heads_ % kHeadGroup == 0) {
      head_anchors_.push_back(static_cast<uint32_t>(fences_.size()));
    } else {
      while (shared < previous_fence_.size() && shared < fence.size() &&
             previous_fence_[shared] == fence[shared])
        ++shared;
    }
    PutVarint32(&fences_, blocks_);
    PutVarint32(&fences_, shared);
    const uint32_t suffix = static_cast<uint32_t>(fence.size()) - shared;
    uint32_t repeated = 0;
    while (repeated < suffix &&
           fence[fence.size() - 1 - repeated] == fence.back())
      ++repeated;
    const bool run = repeated >= 4;
    PutVarint32(&fences_, (suffix << 1) | static_cast<uint32_t>(run));
    if (run) {
      PutVarint32(&fences_, suffix - repeated);
      fences_.append(fence.data() + shared, suffix - repeated);
      fences_.push_back(fence.back());
    } else {
      fences_.append(fence.data() + shared, suffix);
    }
    previous_fence_ = std::move(fence);
    previous_last_head_.assign(last.data(), last.size());
    ++heads_;
  }
  previous_end_ = physical.offset + physical.size;
  ++blocks_;
  return Status::OK();
}

Status ReadHeadDirectory::Finish() {
  if (comparator_ == nullptr)
    return Status::InvalidArgument("directory Comparator");
  std::string().swap(previous_fence_);
  std::string().swap(previous_last_head_);
  // Compact capacities now; builder must charge old/new overlap at handoff.
  physical_.shrink_to_fit();
  fences_.shrink_to_fit();
  physical_anchors_.shrink_to_fit();
  head_anchors_.shrink_to_fit();
  finished_ = true;
  return BuildFastLookup();
}

Status ReadHeadDirectory::BuildFastLookup() {
  common_prefix_.clear();
  order_prefixes_.clear();
  head_blocks_.clear();
  prefix_bucket_bounds_.clear();
  if (heads_ == 0 || comparator_ != BytewiseComparator()) return Status::OK();
  Slice input(fences_);
  std::string fence, first;
  uint32_t block;
  size_t minimum_length = std::numeric_limits<size_t>::max();
  for (uint32_t i = 0; i < heads_; ++i) {
    if (i % kHeadGroup == 0) fence.clear();
    Status s = ReadHead(&input, &fence, &block);
    if (!s.ok()) return s;
    if (i == 0) first = fence;
    minimum_length = std::min(minimum_length, fence.size());
  }
  size_t shared = 0;
  while (shared < first.size() && shared < fence.size() &&
         first[shared] == fence[shared])
    ++shared;
  // At least eight ordering bytes must remain in every complete fence. A
  // common prefix of first/last is common to all sorted bytewise fences.
  if (minimum_length < shared + 8) return Status::OK();
  common_prefix_.assign(first.data(), shared);
  order_prefixes_.reserve(heads_);
  // Complete coverage plus strictly increasing physical IDs starting at zero
  // proves id == head ordinal. Pure historical continuation blocks retain
  // the explicit ID vector. No key membership is inferred from this fact.
  const bool dense = heads_ == blocks_;
  if (!dense) head_blocks_.reserve(heads_);
  input = Slice(fences_);
  for (uint32_t i = 0; i < heads_; ++i) {
    if (i % kHeadGroup == 0) fence.clear();
    Status s = ReadHead(&input, &fence, &block);
    if (!s.ok()) return s;
    order_prefixes_.push_back(OrderPrefix(fence.data() + shared));
    if (!dense) head_blocks_.push_back(block);
  }
  order_prefixes_.shrink_to_fit();
  head_blocks_.shrink_to_fit();
  if (heads_ >= 512) {
    uint64_t range = order_prefixes_.back() - order_prefixes_.front();
    uint8_t range_bits = 0;
    while (range) {
      ++range_bits;
      range >>= 1;
    }
    // Spend only the space released by redundant IDs on finer exact RAM
    // intervals. Combined payload never exceeds the old IDs + 257 bounds;
    // there is no second index allocation or increased builder handoff peak.
    uint8_t bucket_bits = 8;
    while (dense && bucket_bits < 12 && bucket_bits < range_bits &&
           (uint64_t{1} << (bucket_bits + 1)) <= uint64_t{heads_} + 256)
      ++bucket_bits;
    prefix_bucket_shift_ = range_bits > bucket_bits ? range_bits - bucket_bits : 0;
    prefix_bucket_bounds_.resize((size_t{1} << bucket_bits) + 1);
    uint32_t cursor = 0;
    for (uint32_t i = 0; i < heads_; ++i) {
      const uint32_t bucket = static_cast<uint32_t>(
          (order_prefixes_[i] - order_prefixes_.front()) >>
          prefix_bucket_shift_);
      while (cursor <= bucket) prefix_bucket_bounds_[cursor++] = i;
    }
    while (cursor < prefix_bucket_bounds_.size())
      prefix_bucket_bounds_[cursor++] = heads_;
  }
  return Status::OK();
}

Status ReadHeadDirectory::ReadHead(Slice* input, std::string* key,
                                   uint32_t* block) const {
  uint32_t shared, coded_suffix;
  if (!GetVarint32(input, block) || !GetVarint32(input, &shared) ||
      !GetVarint32(input, &coded_suffix) || shared > key->size() ||
      shared > max_key_bytes_ || *block >= blocks_) {
    return Status::Corruption("head directory fence encoding");
  }
  const uint32_t suffix = coded_suffix >> 1;
  if (suffix > max_key_bytes_ - shared)
    return Status::Corruption("head directory decoded key limit");
  uint32_t literal = suffix;
  if ((coded_suffix & 1) != 0 &&
      (!GetVarint32(input, &literal) || literal >= suffix ||
       literal >= input->size()))
    return Status::Corruption("head directory suffix run");
  if (literal > input->size())
    return Status::Corruption("head directory literal suffix");
  key->resize(shared);
  key->append(input->data(), literal);
  input->remove_prefix(literal);
  if ((coded_suffix & 1) != 0) {
    key->append(suffix - literal, (*input)[0]);
    input->remove_prefix(1);
  }
  return Status::OK();
}

Status ReadHeadDirectory::FindHeadBlock(const Slice& key,
                                        uint32_t* result) const {
  if (!finished_ || result == nullptr)
    return Status::InvalidArgument("unsealed head directory");
  if (heads_ == 0) return Status::NotFound("empty head directory");
  if (!order_prefixes_.empty() && key.size() >= common_prefix_.size() + 8 &&
      memcmp(key.data(), common_prefix_.data(), common_prefix_.size()) == 0) {
    const uint64_t prefix = OrderPrefix(key.data() + common_prefix_.size());
    uint32_t lower = 0, upper = heads_;
    if (!prefix_bucket_bounds_.empty()) {
      if (prefix < order_prefixes_.front())
        upper = 0;
      else if (prefix > order_prefixes_.back())
        lower = heads_;
      else {
        const uint32_t bucket = static_cast<uint32_t>(
            (prefix - order_prefixes_.front()) >> prefix_bucket_shift_);
        lower = prefix_bucket_bounds_[bucket];
        upper = prefix_bucket_bounds_[bucket + 1];
      }
    }
    // Numeric comparisons need no key decode. Keep the update selectable by
    // the compiler without a branch on each unpredictable query comparison.
    uint32_t count = upper - lower;
    if (count != 0) {
      // For odd sizes the two possible intervals overlap. Their common
      // length keeps loop control independent of the query comparison.
      while (count > 1) {
        const uint32_t step = count / 2;
        lower += static_cast<uint32_t>(order_prefixes_[lower + step - 1] <
                                       prefix) * step;
        count -= step;
      }
      lower += static_cast<uint32_t>(order_prefixes_[lower] < prefix);
    }
    const auto pos = order_prefixes_.begin() + lower;
    if (pos == order_prefixes_.end() || *pos != prefix) {
      const size_t head =
          pos == order_prefixes_.begin()
              ? 0
              : static_cast<size_t>(pos - order_prefixes_.begin() - 1);
      *result = head_blocks_.empty() ? static_cast<uint32_t>(head)
                                    : head_blocks_[head];
      return Status::OK();
    }
    // Exact prefix tie: a complete legal key comparison is required. It is
    // done entirely in resident metadata by the original path below.
  }
  // Binary search anchor fences in RAM, then decode <=16 legal full fences.
  uint32_t lo = 0, hi = static_cast<uint32_t>(head_anchors_.size());
  std::string fence;
  uint32_t block = 0;
  while (lo < hi) {
    const uint32_t mid = lo + (hi - lo) / 2;
    Slice input(fences_.data() + head_anchors_[mid],
                fences_.size() - head_anchors_[mid]);
    fence.clear();
    Status s = ReadHead(&input, &fence, &block);
    if (!s.ok()) return s;
    if (comparator_->Compare(Slice(fence), key) <= 0)
      lo = mid + 1;
    else
      hi = mid;
  }
  const uint32_t group = lo == 0 ? 0 : lo - 1;
  Slice input(fences_.data() + head_anchors_[group],
              fences_.size() - head_anchors_[group]);
  fence.clear();
  *result = 0;
  const uint32_t count = std::min(kHeadGroup, heads_ - group * kHeadGroup);
  for (uint32_t i = 0; i < count; ++i) {
    Status s = ReadHead(&input, &fence, &block);
    if (!s.ok()) return s;
    if (comparator_->Compare(Slice(fence), key) > 0) break;
    *result = block;
  }
  return Status::OK();
}

Status ReadHeadDirectory::PhysicalBlock(uint32_t block, Block* result) const {
  if (!finished_ || result == nullptr || block >= blocks_) {
    return Status::InvalidArgument("physical directory block");
  }
  const auto& anchor = physical_anchors_[block / kPhysicalGroup];
  Slice input(physical_.data() + anchor.byte_offset,
              physical_.size() - anchor.byte_offset);
  uint64_t previous = anchor.previous_end;
  for (uint32_t i = 0; i <= block % kPhysicalGroup; ++i) {
    uint64_t delta;
    uint32_t size;
    if (!GetVarint64(&input, &delta) || !GetVarint32(&input, &size) ||
        delta > std::numeric_limits<uint64_t>::max() - previous || size == 0 ||
        size > std::numeric_limits<uint64_t>::max() - previous - delta) {
      return Status::Corruption("physical directory geometry");
    }
    result->offset = previous + delta;
    result->size = size;
    previous = result->offset + size;
  }
  return Status::OK();
}

Status ReadHeadDirectory::Encode(std::string* output) const {
  if (!finished_ || output == nullptr)
    return Status::InvalidArgument("unsealed directory encode");
  std::string data;
  PutFixed64(&data, kMagic);
  PutFixed32(&data, 2);
  PutFixed32(&data, blocks_);
  PutFixed32(&data, heads_);
  PutFixed32(&data, 0);
  PutLengthPrefixedSlice(&data, Slice(comparator_->Name()));
  PutLengthPrefixedSlice(&data, Slice(physical_));
  PutLengthPrefixedSlice(&data, Slice(fences_));
  PutFixed32(&data, crc32c::Value(data.data(), data.size()));
  *output = std::move(data);
  return Status::OK();
}

Status ReadHeadDirectory::Decode(const Slice& input, uint32_t max_key_bytes) {
  if (comparator_ == nullptr || input.size() < 31 ||
      DecodeFixed64(input.data()) != kMagic ||
      DecodeFixed32(input.data() + 8) != 2 ||
      DecodeFixed32(input.data() + 20) != 0 ||
      crc32c::Value(input.data(), input.size() - 4) !=
          DecodeFixed32(input.data() + input.size() - 4)) {
    return Status::Corruption("head directory header/checksum");
  }
  ReadHeadDirectory candidate(comparator_);
  candidate.max_key_bytes_ = max_key_bytes;
  candidate.blocks_ = DecodeFixed32(input.data() + 12);
  candidate.heads_ = DecodeFixed32(input.data() + 16);
  Slice data(input.data() + 24, input.size() - 28);
  Slice name, physical, fences;
  if (!GetLengthPrefixedSlice(&data, &name) ||
      name != Slice(comparator_->Name()) ||
      !GetLengthPrefixedSlice(&data, &physical) ||
      !GetLengthPrefixedSlice(&data, &fences) || !data.empty() ||
      candidate.heads_ > candidate.blocks_ ||
      candidate.blocks_ > physical.size() / 2 ||
      candidate.heads_ > fences.size() / 3 ||
      (candidate.blocks_ == 0 ? candidate.heads_ != 0
                              : candidate.heads_ == 0)) {
    return Status::Corruption("head directory sections/Comparator/counts");
  }
  candidate.physical_ = physical.ToString();
  candidate.fences_ = fences.ToString();
  uint64_t previous_end = 0;
  for (uint32_t i = 0; i < candidate.blocks_; ++i) {
    if (i % kPhysicalGroup == 0) {
      candidate.physical_anchors_.push_back(
          {previous_end, static_cast<uint32_t>(candidate.physical_.size() -
                                               physical.size())});
    }
    uint64_t delta;
    uint32_t size;
    if (!GetVarint64(&physical, &delta) || !GetVarint32(&physical, &size) ||
        size == 0 ||
        delta > std::numeric_limits<uint64_t>::max() - previous_end ||
        size > std::numeric_limits<uint64_t>::max() - previous_end - delta) {
      return Status::Corruption("physical directory invalid frame");
    }
    previous_end += delta + size;
  }
  if (!physical.empty())
    return Status::Corruption("physical directory trailing bytes");
  std::string fence, previous_fence;
  uint32_t previous_block = 0;
  for (uint32_t i = 0; i < candidate.heads_; ++i) {
    if (i % kHeadGroup == 0) {
      candidate.head_anchors_.push_back(
          static_cast<uint32_t>(candidate.fences_.size() - fences.size()));
      fence.clear();
    }
    uint32_t block;
    Status s = candidate.ReadHead(&fences, &fence, &block);
    if (!s.ok()) return s;
    if (i == 0 ? block != 0
               : (block <= previous_block ||
                  comparator_->Compare(Slice(previous_fence), Slice(fence)) >=
                      0)) {
      return Status::Corruption("head directory unordered fence/block");
    }
    previous_block = block;
    previous_fence = fence;
  }
  if (!fences.empty())
    return Status::Corruption("head directory trailing fences");
  candidate.previous_end_ = previous_end;
  Status s = candidate.Finish();
  if (!s.ok()) return s;
  *this = std::move(candidate);
  return Status::OK();
}

size_t ReadHeadDirectory::AllocatedBytes() const {
  return sizeof(*this) + StringAllocation(physical_) +
         StringAllocation(fences_) + StringAllocation(previous_fence_) +
         StringAllocation(previous_last_head_) +
         Allocation(physical_anchors_.data(),
                    physical_anchors_.capacity() * sizeof(PhysicalAnchor)) +
         Allocation(head_anchors_.data(), head_anchors_.capacity() * 4) +
         StringAllocation(common_prefix_) +
         Allocation(order_prefixes_.data(), order_prefixes_.capacity() * 8) +
         Allocation(head_blocks_.data(), head_blocks_.capacity() * 4) +
         Allocation(prefix_bucket_bounds_.data(),
                    prefix_bucket_bounds_.capacity() * 4);
}

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
