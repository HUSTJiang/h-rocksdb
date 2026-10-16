// Copyright (c) 2011-present, Facebook, Inc. All rights reserved.
// Licensed under the Apache 2.0 License (see LICENSE.Apache).
#include "table/epoch_slab/read_amq.h"

#include <algorithm>
#include <array>
#include <cassert>
#include <memory>
#include <cmath>
#include <limits>
#include <utility>

#ifdef ROCKSDB_MALLOC_USABLE_SIZE
#include <malloc.h>
#endif

#include "util/coding.h"
#include "util/crc32c.h"
#include "util/ribbon_config.h"
#include "util/ribbon_impl.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {
namespace {
constexpr uint64_t kCoefficientMask = (uint64_t{1} << 48) - 1;
constexpr uint64_t kMagic = 0x31514d4145545252ULL;  // RRTEAMQ1, LE
uint64_t Mix(uint64_t value) {
  value = (value ^ (value >> 30)) * 0xbf58476d1ce4e5b9ULL;
  value = (value ^ (value >> 27)) * 0x94d049bb133111ebULL;
  return value ^ (value >> 31);
}
size_t Allocation(const void* ptr, size_t capacity) {
#ifdef ROCKSDB_MALLOC_USABLE_SIZE
  return capacity == 0 ? 0 : malloc_usable_size(const_cast<void*>(ptr));
#else
  (void)ptr;
  return capacity;
#endif
}
size_t StringAllocation(const std::string& value) {
  // libstdc++ SSO is inside the owning object, already charged there.
  const auto ptr = reinterpret_cast<uintptr_t>(value.data());
  const auto begin = reinterpret_cast<uintptr_t>(&value);
  if (ptr >= begin && ptr < begin + sizeof(value)) return 0;
  return Allocation(value.data(), value.capacity() + 1);
}
struct Settings {
  using CoeffRow = uint64_t;
  using ResultRow = uint16_t;
  using Index = uint32_t;
  using Hash = uint64_t;
  using Key = uint64_t;
  using Seed = uint64_t;
  static constexpr bool kIsFilter = false;
  static constexpr bool kHomogeneous = false;
  static constexpr bool kUseSmash = false;
  static constexpr bool kAllowZeroStarts = true;
  static constexpr bool kFirstCoeffAlwaysOne = true;
  static Hash HashFn(const Key& coefficient, Seed seed) {
    return Mix(coefficient ^ seed);
  }
};
// Keep precisely the previous capacity policy; a narrower arithmetic row
// must earn its speed without reserving more slots or changing group count.
struct CapacitySettings : Settings { using CoeffRow = Unsigned128; };
using CapacitySolution = ribbon::SerializableInterleavedSolution<CapacitySettings>;
using Solution = ribbon::SerializableInterleavedSolution<Settings>;
using Hasher = ribbon::StandardHasher<Settings>;

class FullRankBanding : public ribbon::StandardBanding<Settings> {
 public:
  // Stock AddRange accepts a dependent equation when its guard residual is
  // zero. That would make seed acceptance depend on guard labels. Reject
  // EVERY dependent equation, including all-zero residuals, instead.
  bool PrepareHashesAndCheckIntervals(const uint64_t* words, size_t count,
                                      uint64_t* hashes) {
    for (size_t i = 0; i < count; ++i) {
      const auto hash = GetHash(words[i] & kCoefficientMask);
      hashes[i] = hash;
      ++coeff_rows_[GetStart(hash, GetNumStarts())];
    }
    // For starts in [a,b], all support lies within [a,b+63]. More than
    // b-a+64 equations there are necessarily dependent, regardless of labels
    // or coefficient bits. Prefix-count extrema test ALL such intervals.
    int64_t balance = 0, minimum = 0;
    for (uint32_t i = 0; i < GetNumStarts(); ++i) {
      balance += static_cast<int64_t>(coeff_rows_[i]) - 1;
      if (balance - minimum >= 64) return false;
      minimum = std::min(minimum, balance);
    }
    // Result rows are still zero from Reset; only the coefficient storage
    // used for counts needs clearing before normal full-rank elimination.
    std::fill(coeff_rows_.get(), coeff_rows_.get() + GetNumStarts() + 63,
              uint64_t{0});
    return true;
  }
  bool AddIndependentHash(uint64_t hash, uint16_t guard) {
    uint32_t slot = GetStart(hash, GetNumStarts());
    auto row = GetCoeffRow(hash);
    while (true) {
      CoeffRow old_row;
      ResultRow old_guard;
      LoadRow(slot, &old_row, &old_guard, false);
      if (old_row == 0) {
        StoreRow(slot, row, guard);
        return true;
      }
      row ^= old_row;
      guard ^= old_guard;
      if (row == 0) return false;
      const auto shift = CountTrailingZeroBits(row);
      slot += shift;
      row >>= shift;
    }
  }
  size_t AllocatedBytes() const {
    return sizeof(*this) +
           Allocation(coeff_rows_.get(),
                      num_slots_allocated_ * sizeof(CoeffRow)) +
           Allocation(result_rows_.get(),
                      num_slots_allocated_ * sizeof(ResultRow));
  }
};

// Six stable byte passes order only the 48 coefficient bits. Guard labels
// never enter the ordering or collision/seed decision. Reuse one bounded
// group buffer; the unique-coefficient order is identical to comparison sort.
void SortCoefficients(uint64_t* begin, uint64_t* end, uint64_t* scratch) {
  if (end - begin < 512) {
    std::sort(begin, end, [](uint64_t a, uint64_t b) {
      return (a & kCoefficientMask) < (b & kCoefficientMask);
    });
    return;
  }
  uint64_t* source = begin;
  uint64_t* target = scratch;
  const size_t count = end - begin;
  for (unsigned shift = 0; shift < 48; shift += 8) {
    std::array<size_t, 256> offsets{};
    for (size_t i = 0; i < count; ++i)
      ++offsets[(source[i] >> shift) & 255];
    size_t offset = 0;
    for (auto& frequency : offsets) {
      const size_t next = offset + frequency;
      frequency = offset;
      offset = next;
    }
    for (size_t i = 0; i < count; ++i) {
      const uint64_t word = source[i];
      target[offsets[(word >> shift) & 255]++] = word;
    }
    std::swap(source, target);
  }
  assert(source == begin);
}

bool Match(const std::string& data, uint32_t slots, uint64_t seed,
           uint8_t stored, uint8_t active, uint64_t packed) {
  Hasher hasher;
  hasher.SetRawSeed(seed);
  const auto hash = hasher.GetHash(packed & kCoefficientMask);
  const uint32_t start = hasher.GetStart(hash, slots - 63);
  const uint32_t segment = (start / 64) * stored;
  const uint32_t shift = start % 64;
  const auto row = hasher.GetCoeffRow(hash);
  const auto left = row << shift;
  const auto right = shift == 0 ? uint64_t{0} : row >> (64 - shift);
  // A zero right mask contributes nothing. Reuse the valid left segment in
  // that case: no following segment exists at an aligned final row.
  const char* const left_data = data.data() + 8 * segment;
  const char* const right_data =
      left_data + (shift == 0 ? 0 : 8 * stored);
  const uint16_t expected = static_cast<uint16_t>(packed >> 48);
  // Reject on two columns, then two more, before retrieving the tail. All
  // active columns still match exactly; nonmembers avoid doing four parity
  // calculations unconditionally. Adjacent columns share the same segment.
  const auto retrieve = [&](uint8_t begin, uint8_t end) {
    uint16_t result = 0;
    for (uint8_t column = begin; column < end; ++column) {
      const size_t offset = 8 * column;
      auto value = DecodeFixed64(left_data + offset) & left;
      value ^= DecodeFixed64(right_data + offset) & right;
      result |= static_cast<uint16_t>(BitParity(value) << column);
    }
    return result;
  };
  const uint8_t first = std::min<uint8_t>(2, active);
  const uint16_t first_mask = static_cast<uint16_t>((1U << first) - 1);
  if (retrieve(0, first) != (expected & first_mask)) return false;
  const uint8_t second = std::min<uint8_t>(4, active);
  const uint16_t second_mask = static_cast<uint16_t>((1U << second) - 1);
  if (retrieve(first, second) != (expected & (second_mask ^ first_mask)))
    return false;
  const uint16_t all_mask = static_cast<uint16_t>((1U << active) - 1);
  return retrieve(second, active) == (expected & (all_mask ^ second_mask));
}
}  // namespace

uint32_t ReadAmq::GroupOf(uint64_t coefficient) const {
  return static_cast<uint32_t>(Mix(coefficient ^ file_seed_)) &
         static_cast<uint32_t>(groups_.size() - 1);
}

Status ReadAmq::Build(std::vector<uint64_t> material, const Options& options,
                      BuildStats* stats) {
  if (stats == nullptr || options.active_columns == 0 ||
      options.prepared_columns > 16 ||
      options.active_columns > options.prepared_columns ||
      options.target_group_keys == 0 || options.max_attempts == 0 ||
      material.size() > std::numeric_limits<uint32_t>::max() / 2) {
    return Status::InvalidArgument("read AMQ build configuration");
  }
  *stats = BuildStats{};
  ReadAmq candidate;
  candidate.prepared_columns_ = options.prepared_columns;
  candidate.active_columns_ = options.active_columns;
  candidate.file_seed_ = options.file_seed;
  candidate.members_ = material.size();
  uint32_t group_count = 1;
  while (group_count < (material.size() + options.target_group_keys - 1) /
                           options.target_group_keys) {
    group_count *= 2;
  }
  candidate.groups_.resize(group_count);
  std::vector<uint32_t> offsets(group_count + 1, 0);
  for (auto word : material) {
    ++offsets[candidate.GroupOf(word & kCoefficientMask) + 1];
  }
  for (uint32_t i = 1; i <= group_count; ++i) offsets[i] += offsets[i - 1];
  std::vector<uint64_t> grouped(material.size());
  auto cursor = offsets;
  for (auto word : material) {
    grouped[cursor[candidate.GroupOf(word & kCoefficientMask)]++] = word;
  }
  const auto grouped_bytes = Allocation(grouped.data(), grouped.capacity() * 8);
  const auto offsets_bytes = Allocation(offsets.data(), offsets.capacity() * 4);
  stats->peak_owned_bytes =
      candidate.AllocatedBytes() + grouped_bytes + offsets_bytes +
      Allocation(cursor.data(), cursor.capacity() * 4) +
      Allocation(material.data(), material.capacity() * 8);
  std::vector<uint64_t>().swap(material);
  std::vector<uint32_t>().swap(cursor);

  uint32_t max_group = 0;
  for (uint32_t i = 0; i < group_count; ++i)
    max_group = std::max(max_group, offsets[i + 1] - offsets[i]);
  std::unique_ptr<uint64_t[]> sort_scratch;
  if (max_group >= 512) sort_scratch.reset(new uint64_t[max_group]);
  const size_t sort_bytes = sort_scratch
      ? Allocation(sort_scratch.get(), size_t{max_group} * sizeof(uint64_t)) : 0;
  stats->peak_owned_bytes = std::max<uint64_t>(stats->peak_owned_bytes,
      candidate.AllocatedBytes() + grouped_bytes + offsets_bytes + sort_bytes);
  for (uint32_t group_id = 0; group_id < group_count; ++group_id) {
    auto begin = grouped.begin() + offsets[group_id];
    auto end = grouped.begin() + offsets[group_id + 1];
    // Sort only compact coefficient words, not keys. Guard bits NEVER affect
    // grouping, order, collision decisions, or seed/size retry decisions.
    if (begin != end)
      SortCoefficients(&*begin, &*begin + (end - begin), sort_scratch.get());
    for (auto pos = begin; pos != end; ++pos) {
      if (pos != begin &&
          (*pos & kCoefficientMask) == (*(pos - 1) & kCoefficientMask)) {
        stats->coefficient_collision = true;
        return Status::InvalidArgument(
            "read AMQ coefficient collision: full-key rehash required");
      }
    }
  }
  // Reuse the existing radix scratch for seed hashes. The 64-bit rows save
  // at least one word per member versus the previous 128-bit solver, covering
  // this buffer without increasing the former per-builder peak bound.
  for (uint32_t group_id = 0; group_id < group_count; ++group_id) {
    auto begin = grouped.begin() + offsets[group_id];
    auto end = grouped.begin() + offsets[group_id + 1];
    auto& group = candidate.groups_[group_id];
    group.members = static_cast<uint32_t>(end - begin);
    if (group.members == 0) continue;
    group.slots = CapacitySolution::RoundUpNumSlots(
        ribbon::BandingConfigHelper<CapacitySettings>::GetNumSlots(group.members));
    FullRankBanding banding;
    bool solved = false;
    uint32_t attempted = 0;
    for (; attempted < options.max_attempts; ++attempted) {
      group.seed =
          Mix(options.file_seed +
              0x9e3779b97f4a7c15ULL * (1 + attempted + 131ULL * group_id));
      banding.SetRawSeed(group.seed);
      banding.Reset(group.slots);
      const bool use_hashes = sort_scratch && group.members >= 512;
      stats->peak_owned_bytes = std::max<uint64_t>(
          stats->peak_owned_bytes, candidate.AllocatedBytes() + grouped_bytes +
              offsets_bytes + banding.AllocatedBytes() + sort_bytes);
      if (use_hashes &&
          !banding.PrepareHashesAndCheckIntervals(&*begin, group.members,
                                                  sort_scratch.get())) {
        if (stats->precheck_rejections != std::numeric_limits<uint32_t>::max())
          ++stats->precheck_rejections;
        continue;
      }
      solved = true;
      for (auto pos = begin; pos != end; ++pos) {
        const auto hash = use_hashes ? sort_scratch[pos - begin]
                                    : banding.GetHash(*pos & kCoefficientMask);
        if (!banding.AddIndependentHash(hash, static_cast<uint16_t>(*pos >> 48))) {
          solved = false;
          break;
        }
      }
      if (solved) break;
    }
    stats->attempts += std::min(attempted + 1, options.max_attempts);
    stats->max_group_attempts =
        std::max(stats->max_group_attempts,
                 std::min(attempted + 1, options.max_attempts));
    if (!solved)
      return Status::TryAgain("read AMQ full-rank seed search exhausted");
    group.solution.resize(static_cast<size_t>(group.slots) *
                          options.prepared_columns / 8);
    Solution solution(&group.solution[0], group.solution.size());
    solution.BackSubstFrom(banding);
    stats->peak_owned_bytes = std::max<uint64_t>(
        stats->peak_owned_bytes, candidate.AllocatedBytes() + grouped_bytes +
                                     offsets_bytes + banding.AllocatedBytes() +
                                     sort_bytes + 8 * options.prepared_columns);
    // Verify all prepared columns, rather than only the active prefix.
    for (auto pos = begin; pos != end; ++pos) {
      if (!Match(group.solution, group.slots, group.seed,
                 options.prepared_columns, options.prepared_columns, *pos)) {
        return Status::Corruption("read AMQ member verification failed");
      }
    }
    stats->slots += group.slots;
  }
  stats->members = candidate.members_;
  // Exact encoder length without allocating another complete solution.
  stats->encoded_bytes = 44 + candidate.groups_.size() * 20;
  for (const auto& group : candidate.groups_)
    stats->encoded_bytes += group.solution.size();
  *this = std::move(candidate);
  return Status::OK();
}

bool ReadAmq::MayContain(uint64_t material) const {
  if (groups_.empty() || members_ == 0) return false;
  const auto& group = groups_[GroupOf(material & kCoefficientMask)];
  return group.members != 0 &&
         Match(group.solution, group.slots, group.seed, prepared_columns_,
               active_columns_, material);
}

Status ReadAmq::WithWidth(uint8_t columns, ReadAmq* result) const {
  if (result == nullptr || columns == 0 || columns > prepared_columns_ ||
      groups_.empty())
    return Status::InvalidArgument("read AMQ width");
  ReadAmq candidate;
  candidate.file_seed_ = file_seed_;
  candidate.members_ = members_;
  candidate.active_columns_ = columns;
  candidate.prepared_columns_ = columns;
  candidate.groups_.resize(groups_.size());
  for (size_t i = 0; i < groups_.size(); ++i) {
    const auto& source = groups_[i];
    auto& target = candidate.groups_[i];
    target.seed = source.seed;
    target.slots = source.slots;
    target.members = source.members;
    target.solution.resize(static_cast<size_t>(source.slots) * columns / 8);
    for (uint32_t block = 0; block < source.slots / 64; ++block) {
      memcpy(&target.solution[block * columns * 8],
             source.solution.data() + block * prepared_columns_ * 8,
             columns * 8);
    }
  }
  *result = std::move(candidate);
  return Status::OK();
}

size_t ReadAmq::AllocatedBytes() const {
  size_t result =
      sizeof(*this) +
      Allocation(groups_.data(), groups_.capacity() * sizeof(Group));
  for (const auto& group : groups_) result += StringAllocation(group.solution);
  return result;
}

double ReadAmq::EffectiveQ() const {
  // Query's independent guard is uniform conditional on the whole
  // coefficient construction, including finite 48-bit collisions. Thus
  // coefficient collisions do not add n/2^48 to q. Build collisions must be
  // resolved/rejected to guarantee NO false negatives for actual members.
  return members_ == 0 ? 0.0 : std::ldexp(1.0, -active_columns_);
}

Status ReadAmq::Encode(std::string* output) const {
  if (output == nullptr || groups_.empty())
    return Status::InvalidArgument("unbuilt read AMQ");
  std::string data;
  PutFixed64(&data, kMagic);
  PutFixed32(&data, 2);
  PutFixed32(&data, prepared_columns_);
  PutFixed64(&data, file_seed_);
  PutFixed64(&data, members_);
  PutFixed32(&data, static_cast<uint32_t>(groups_.size()));
  PutFixed32(&data, 0);
  for (const auto& group : groups_) {
    PutFixed64(&data, group.seed);
    PutFixed32(&data, group.slots);
    PutFixed32(&data, group.members);
    PutFixed32(&data, static_cast<uint32_t>(group.solution.size()));
    data.append(group.solution);
  }
  PutFixed32(&data, crc32c::Value(data.data(), data.size()));
  *output = std::move(data);
  return Status::OK();
}

Status ReadAmq::Decode(const Slice& input, uint8_t active_columns) {
  if (input.size() < 44 || DecodeFixed64(input.data()) != kMagic ||
      DecodeFixed32(input.data() + 36) != 0 ||
      crc32c::Value(input.data(), input.size() - 4) !=
          DecodeFixed32(input.data() + input.size() - 4)) {
    return Status::Corruption("read AMQ header/checksum");
  }
  if (DecodeFixed32(input.data() + 8) != 2)
    return Status::NotSupported("read AMQ coefficient format");
  const uint32_t prepared = DecodeFixed32(input.data() + 12);
  const uint32_t count = DecodeFixed32(input.data() + 32);
  if (prepared == 0 || prepared > 16 || active_columns == 0 ||
      active_columns > prepared || count == 0 || (count & (count - 1)) != 0 ||
      count > (input.size() - 44) / 20) {
    return Status::Corruption("read AMQ widths/group count");
  }
  ReadAmq candidate;
  candidate.prepared_columns_ = static_cast<uint8_t>(prepared);
  candidate.active_columns_ = active_columns;
  candidate.file_seed_ = DecodeFixed64(input.data() + 16);
  candidate.members_ = DecodeFixed64(input.data() + 24);
  candidate.groups_.reserve(count);
  Slice remaining(input.data() + 40, input.size() - 44);
  uint64_t total_members = 0;
  for (uint32_t i = 0; i < count; ++i) {
    if (remaining.size() < 20)
      return Status::Corruption("read AMQ truncated group");
    Group group;
    group.seed = DecodeFixed64(remaining.data());
    group.slots = DecodeFixed32(remaining.data() + 8);
    group.members = DecodeFixed32(remaining.data() + 12);
    const uint32_t length = DecodeFixed32(remaining.data() + 16);
    remaining.remove_prefix(20);
    if (length > remaining.size() ||
        static_cast<uint64_t>(group.slots) * prepared !=
            static_cast<uint64_t>(length) * 8 ||
        group.members > group.slots || group.slots % 128 != 0 ||
        (group.members == 0 ? group.slots != 0 : group.slots < 256)) {
      return Status::Corruption("read AMQ invalid group geometry");
    }
    group.solution.assign(remaining.data(), length);
    remaining.remove_prefix(length);
    total_members += group.members;
    candidate.groups_.push_back(std::move(group));
  }
  if (!remaining.empty() || total_members != candidate.members_) {
    return Status::Corruption("read AMQ member count/trailing bytes");
  }
  *this = std::move(candidate);
  return Status::OK();
}

Status ComputeReadSourceBudget(uint64_t upper, uint8_t bottom_columns,
                               uint8_t prepared, ReadSourceBudget* result) {
  if (result == nullptr || prepared == 0 || prepared > 16 ||
      bottom_columns == 0 || bottom_columns > 16) {
    return Status::InvalidArgument("read source budget configuration");
  }
  ReadSourceBudget candidate;
  uint8_t width = 1;
  while (width < prepared &&
         std::ldexp(static_cast<double>(upper), -width) >= 0.005)
    ++width;
  candidate.required_upper_columns = width;
  candidate.latest_hit_extra_block_bound =
      std::ldexp(static_cast<double>(upper), -width);
  candidate.negative_expected_blocks_bound =
      candidate.latest_hit_extra_block_bound + std::ldexp(1.0, -bottom_columns);
  if (candidate.latest_hit_extra_block_bound >= 0.005) {
    return Status::TryAgain(
        "read source budget requires additional prepared columns before "
        "publication");
  }
  *result = candidate;
  return Status::OK();
}

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
