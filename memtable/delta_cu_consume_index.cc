// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
#include "memtable/delta_cu_consume_index.h"

#include <algorithm>
#include <cassert>
#include <cstring>
#include <mutex>

#include "db/memtable.h"
#include "db/memtable_entry.h"
#include "test_util/sync_point.h"
#include "util/coding_lean.h"
#include "util/math.h"

namespace ROCKSDB_NAMESPACE {
uint64_t DeltaCuConsumeIndex::Span::EventAt(uint32_t offset) const {
  const uint64_t value = EndianSwapValue(DecodeFixed64(event.data()));
  return value + (affine ? offset : 0);
}
void DeltaCuConsumeIndex::Span::EncodeEventAt(char* output,
                                             uint32_t offset) const {
  EncodeFixed64(output, EndianSwapValue(EventAt(offset)));
}
DeltaCuConsumeIndex::DeltaCuConsumeIndex(Allocator* allocator, const char* cu,
                                         size_t protection, SpinMutex* writer)
    : cu_(cu),
      protection_(protection),
      allocator_(allocator),
      runs_(Compare(), allocator),
      writer_(writer ? writer : &own_writer_) {}

int DeltaCuConsumeIndex::Compare::operator()(const char* a,
                                             const char* b) const {
  const auto& left = *reinterpret_cast<const Key*>(a);
  const auto& right = *reinterpret_cast<const Key*>(b);
  if (left.affine != right.affine) return left.affine ? 1 : -1;
  const int event = memcmp(left.event.data(), right.event.data(), 8);
  if (event != 0) return event;
  if (left.sequence != right.sequence) {
    return left.sequence > right.sequence ? -1 : 1;
  }
  return 0;
}

uint32_t DeltaCuConsumeIndex::Offset(const Slice& key) {
  auto* p = reinterpret_cast<const unsigned char*>(key.data() + 16);
  return uint32_t(p[0]) << 24 | uint32_t(p[1]) << 16 | uint32_t(p[2]) << 8 |
         p[3];
}

bool DeltaCuConsumeIndex::Same(const Key& a, const Key& b) {
  return a.sequence == b.sequence && a.event == b.event && a.affine == b.affine;
}

uint64_t DeltaCuConsumeIndex::Checksum(const char* bytes) const {
  switch (protection_) {
    case 0:
      return 0;
    case 1:
      return uint8_t(bytes[0]);
    case 2:
      return DecodeFixed16(bytes);
    case 4:
      return DecodeFixed32(bytes);
    case 8:
      return DecodeFixed64(bytes);
    default:
      assert(false);
      return 0;
  }
}

DeltaCuConsumeIndex::Group* DeltaCuConsumeIndex::FindGroup(
    const Key& key) const {
  Runs::Iterator iter(&runs_);
  iter.Seek(reinterpret_cast<const char*>(&key));
  if (!iter.Valid()) return nullptr;
  auto* group = reinterpret_cast<Group*>(const_cast<char*>(iter.key()));
  return Same(group->key, key) ? group : nullptr;
}

DeltaCuConsumeIndex::Group* DeltaCuConsumeIndex::FindOrCreateGroup(
    const Key& key) {
  const SequenceNumber max_sequence =
      key.affine ? max_affine_sequence_ : max_constant_sequence_;
  // A sequence above this kind's high-water mark cannot already have a group.
  // This is common for per-key merge deletes and avoids a miss seek before
  // inserting the new skip-list node.
  if (key.sequence <= max_sequence) {
    if (auto* group = FindGroup(key)) return group;
  }
  // Most groups are installed from one coalesced batch span. Keep that common
  // case inline; sparse groups grow geometrically when they gain more runs.
  constexpr uint32_t kInlineSpanCapacity = 1;
  auto* group = new (runs_.AllocateKey(
      sizeof(Group) + sizeof(RunSpan) * kInlineSpanCapacity)) Group;
  group->key = key;
  group->spans = reinterpret_cast<RunSpan*>(reinterpret_cast<char*>(group) +
                                            sizeof(Group));
  group->span_capacity = kInlineSpanCapacity;
  const bool inserted =
      runs_.InsertWithHint(reinterpret_cast<const char*>(group), &insert_hint_);
  assert(inserted);
  if (inserted) ++group_count_;
  return group;
}

bool DeltaCuConsumeIndex::Add(const Slice& key, SequenceNumber sequence,
                              const char* checksum) {
  std::lock_guard<SpinMutex> lock(*writer_);
  return AddLocked(key, sequence, checksum);
}

bool DeltaCuConsumeIndex::Contains(const Slice& key,
                                   SequenceNumber sequence) const {
  std::lock_guard<SpinMutex> lock(*writer_);
  return ContainsLocked(key, sequence);
}

bool DeltaCuConsumeIndex::AddLocked(const Slice& key, SequenceNumber sequence,
                                    const char* checksum) {
  Span span;
  memcpy(span.event.data(), key.data() + 20, 8);
  span.sequence = sequence;
  span.first = span.last = Offset(key);
  span.first_checksum = span.last_checksum = Checksum(checksum);
  return AddSpanLocked(span);
}

bool DeltaCuConsumeIndex::BeginSpanLocked(const Slice& key,
                                          SequenceNumber sequence,
                                          const char* checksum, Span* span,
                                          uint32_t* limit) const {
  Key lookup;
  memcpy(lookup.event.data(), key.data() + 20, 8);
  lookup.sequence = sequence;
  const uint32_t offset = Offset(key);
  Group* group = nullptr;
  if (sequence >= min_sequence_) {
    if (sequence <= max_constant_sequence_) {
      group = FindGroup(lookup);
      if (group != nullptr && GroupContains(group, offset)) return false;
    }
    if (has_affine_ && sequence <= max_affine_sequence_) {
      Span identity{lookup.event, sequence, 0, 0, 0, 0};
      const uint64_t intercept = identity.EventAt(0) - offset;
      Key affine_lookup = lookup;
      affine_lookup.affine = true;
      for (unsigned n = 0; n < 8; ++n)
        affine_lookup.event[n] = char(intercept >> (56 - 8 * n));
      auto* affine_group = FindGroup(affine_lookup);
      if (affine_group != nullptr && GroupContains(affine_group, offset))
        return false;
    }
  }
  if (group == nullptr) {
    *limit = 0;  // Zero denotes the exclusive 2^32 endpoint.
  } else if (group->mode == Group::Mode::kSpans) {
    uint32_t left = 0;
    uint32_t right = group->span_count;
    while (left < right) {
      const uint32_t middle = left + (right - left) / 2;
      if (group->spans[middle].first <= offset)
        left = middle + 1;
      else
        right = middle;
    }
    *limit = left < group->span_count ? group->spans[left].first : 0;
  } else {
    *limit = 0;
    for (uint64_t n = uint64_t(offset) + 1; n <= group->last; ++n) {
      if (GetBitmapBit(group, static_cast<uint32_t>(n))) {
        *limit = n;
        break;
      }
    }
  }
  // A constant-event run may intersect a previous affine group at a single
  // exact offset. Until the original sequence proves this is a fresh scope,
  // require another exact-key probe rather than spanning that hidden point.
  if (has_affine_ && sequence <= max_affine_sequence_) *limit = offset + 1;
  const uint64_t value_checksum = Checksum(checksum);
  *span = {lookup.event, sequence,       offset,
           offset,       value_checksum, value_checksum};
  return true;
}

void DeltaCuConsumeIndex::SetBitmapBit(Group* group, uint32_t offset) {
  const uint64_t index = uint64_t(offset) - group->bitmap_base;
  group->bitmap[index / 64] |= uint64_t{1} << (index % 64);
}

bool DeltaCuConsumeIndex::GetBitmapBit(const Group* group,
                                       uint32_t offset) const {
  if (group->mode != Group::Mode::kBitmap || offset < group->first ||
      offset > group->last) {
    return false;
  }
  const uint64_t index = uint64_t(offset) - group->bitmap_base;
  return (group->bitmap[index / 64] & (uint64_t{1} << (index % 64))) != 0;
}

bool DeltaCuConsumeIndex::BitmapRangeIntersects(const Group* group,
                                                uint32_t first,
                                                uint32_t last) const {
  const uint64_t overlap_first = std::max<uint64_t>(first, group->first);
  const uint64_t overlap_last = std::min<uint64_t>(last, group->last);
  if (overlap_first > overlap_last) return false;
  const uint64_t first_bit = overlap_first - group->bitmap_base;
  const uint64_t last_bit = overlap_last - group->bitmap_base;
  const uint64_t first_word = first_bit / 64;
  const uint64_t last_word = last_bit / 64;
  for (uint64_t word = first_word; word <= last_word; ++word) {
    uint64_t mask = ~uint64_t{0};
    if (word == first_word) mask &= ~uint64_t{0} << (first_bit % 64);
    if (word == last_word) mask &= ~uint64_t{0} >> (63 - last_bit % 64);
    if ((group->bitmap[word] & mask) != 0) return true;
  }
  return false;
}

void DeltaCuConsumeIndex::SetBitmapRange(Group* group, uint32_t first,
                                         uint32_t last) {
  const uint64_t first_bit = uint64_t(first) - group->bitmap_base;
  const uint64_t last_bit = uint64_t(last) - group->bitmap_base;
  const uint64_t first_word = first_bit / 64;
  const uint64_t last_word = last_bit / 64;
  for (uint64_t word = first_word; word <= last_word; ++word) {
    if (word != first_word && word != last_word) {
      group->bitmap[word] = ~uint64_t{0};
      continue;
    }
    uint64_t mask = ~uint64_t{0};
    if (word == first_word) mask &= ~uint64_t{0} << (first_bit % 64);
    if (word == last_word) mask &= ~uint64_t{0} >> (63 - last_bit % 64);
    group->bitmap[word] |= mask;
  }
}

bool DeltaCuConsumeIndex::AddToSpanGroup(Group* group, const Span& span) {
  if (span.first > span.last) return false;
  if (group->span_count != 0 && span.first > group->last) {
    auto& last = group->spans[group->span_count - 1];
    if (uint64_t(last.last) + 1 == span.first &&
        (!group->key.affine ||
         EndianSwapValue(DecodeFixed64(group->key.event.data())) + last.last !=
             UINT64_MAX)) {
      last.last = span.last;
      last.last_checksum = span.last_checksum;
      group->last = span.last;
    } else {
      if (group->span_count == group->span_capacity) {
        const uint32_t capacity =
            group->span_capacity == 0 ? 1 : group->span_capacity * 2;
        auto* spans = reinterpret_cast<RunSpan*>(
            allocator_->AllocateAligned(sizeof(RunSpan) * capacity));
        memcpy(spans, group->spans, sizeof(RunSpan) * group->span_count);
        group->spans = spans;
        group->span_capacity = capacity;
      }
      group->spans[group->span_count++] = {
          span.first, span.last, span.first_checksum, span.last_checksum};
      group->last = span.last;
    }
    group->entries += uint64_t(span.last) - span.first + 1;
    return true;
  }
  uint32_t pos = 0;
  if (group->span_count <= 4) {
    while (pos < group->span_count && group->spans[pos].last < span.first)
      ++pos;
  } else {
    uint32_t left = 0;
    uint32_t right = group->span_count;
    while (left < right) {
      const uint32_t middle = left + (right - left) / 2;
      if (group->spans[middle].last < span.first)
        left = middle + 1;
      else
        right = middle;
    }
    pos = left;
  }
  if (pos > 0 && group->spans[pos - 1].last >= span.first) return false;
  if (pos < group->span_count && group->spans[pos].first <= span.last)
    return false;

  const bool merge_left =
      pos > 0 && uint64_t(group->spans[pos - 1].last) + 1 == span.first &&
      (!group->key.affine ||
       EndianSwapValue(DecodeFixed64(group->key.event.data())) +
               group->spans[pos - 1].last !=
           UINT64_MAX);
  const bool merge_right =
      pos < group->span_count &&
      uint64_t(span.last) + 1 == group->spans[pos].first &&
      (!group->key.affine ||
       EndianSwapValue(DecodeFixed64(group->key.event.data())) + span.last !=
           UINT64_MAX);
  if (!merge_left && !merge_right) {
    if (group->span_count == group->span_capacity) {
      const uint32_t capacity =
          group->span_capacity == 0 ? 1 : group->span_capacity * 2;
      auto* spans = reinterpret_cast<RunSpan*>(
          allocator_->AllocateAligned(sizeof(RunSpan) * capacity));
      if (group->span_count != 0)
        memcpy(spans, group->spans, sizeof(RunSpan) * group->span_count);
      group->spans = spans;
      group->span_capacity = capacity;
    }
    memmove(group->spans + pos + 1, group->spans + pos,
            sizeof(RunSpan) * (group->span_count - pos));
    group->spans[pos] = {span.first, span.last, span.first_checksum,
                         span.last_checksum};
    ++group->span_count;
  } else if (merge_left) {
    auto& left = group->spans[pos - 1];
    left.last = span.last;
    left.last_checksum = span.last_checksum;
    if (merge_right) {
      left.last = group->spans[pos].last;
      left.last_checksum = group->spans[pos].last_checksum;
      memmove(group->spans + pos, group->spans + pos + 1,
              sizeof(RunSpan) * (group->span_count - pos - 1));
      --group->span_count;
    }
  } else {
    auto& right = group->spans[pos];
    right.first = span.first;
    right.first_checksum = span.first_checksum;
  }
  group->first = group->spans[0].first;
  group->last = group->spans[group->span_count - 1].last;
  group->entries += uint64_t(span.last) - span.first + 1;
  return true;
}

void DeltaCuConsumeIndex::PromoteToBitmap(Group* group) {
  if (group->key.affine || group->mode == Group::Mode::kBitmap ||
      protection_ != 0 || group->span_count < 2 || BitmapWidth(group) > 65536) {
    return;
  }
  const uint64_t words = BitmapWords(group);
  if (words * sizeof(uint64_t) >=
          uint64_t(group->span_count) * sizeof(RunSpan) ||
      group->entries * 2 < BitmapWidth(group)) {
    return;
  }
  auto* bitmap = reinterpret_cast<uint64_t*>(
      allocator_->AllocateAligned(sizeof(uint64_t) * words));
  const RunSpan* spans = group->spans;
  memset(bitmap, 0, sizeof(uint64_t) * words);
  const uint64_t capacity_bits = words * 64;
  const uint64_t slack = capacity_bits - BitmapWidth(group);
  uint64_t bitmap_base =
      group->first > slack / 2 ? uint64_t(group->first) - slack / 2 : 0;
  const uint64_t required_end = uint64_t(group->last) + 1;
  if (bitmap_base + capacity_bits < required_end)
    bitmap_base = required_end - capacity_bits;
  group->bitmap_base = static_cast<uint32_t>(bitmap_base);
  group->bitmap_words = static_cast<uint32_t>(words);
  group->bitmap = bitmap;
  for (uint32_t n = 0; n < group->span_count; ++n) {
    for (uint64_t offset = spans[n].first; offset <= spans[n].last; ++offset) {
      SetBitmapBit(group, static_cast<uint32_t>(offset));
      if (offset == UINT32_MAX) break;
    }
  }
  group->mode = Group::Mode::kBitmap;
  group->span_count = 0;
  group->span_capacity = 0;
}

void DeltaCuConsumeIndex::DemoteBitmap(Group* group) {
  if (group->mode != Group::Mode::kBitmap) return;
  uint32_t count = 0;
  bool in_run = false;
  for (uint64_t offset = group->first; offset <= group->last; ++offset) {
    const bool set = GetBitmapBit(group, static_cast<uint32_t>(offset));
    if (set && !in_run) {
      ++count;
      in_run = true;
    } else if (!set) {
      in_run = false;
    }
    if (offset == UINT32_MAX) break;
  }
  auto* spans = reinterpret_cast<RunSpan*>(
      allocator_->AllocateAligned(sizeof(RunSpan) * std::max(1U, count)));
  uint32_t n = 0;
  bool active = false;
  RunSpan current{};
  for (uint64_t offset = group->first; offset <= group->last; ++offset) {
    const uint32_t value = static_cast<uint32_t>(offset);
    const bool set = GetBitmapBit(group, value);
    if (set && !active) {
      current = {value, value, 0, 0};
      active = true;
    } else if (set) {
      current.last = value;
    } else if (active) {
      spans[n++] = current;
      active = false;
    }
    if (offset == UINT32_MAX) break;
  }
  if (active) spans[n++] = current;
  group->spans = spans;
  group->mode = Group::Mode::kSpans;
  group->span_count = n;
  group->span_capacity = std::max(1U, count);
}

bool DeltaCuConsumeIndex::AddToBitmapGroup(Group* group, const Span& span) {
  const uint64_t new_first = std::min<uint64_t>(group->first, span.first);
  const uint64_t new_last = std::max<uint64_t>(group->last, span.last);
  if (new_last - new_first + 1 > 65536) {
    DemoteBitmap(group);
    return AddToSpanGroup(group, span);
  }
  const uint64_t span_entries = uint64_t(span.last) - span.first + 1;
  if (span_entries <= 4) {
    for (uint64_t offset = span.first; offset <= span.last; ++offset) {
      if (GetBitmapBit(group, static_cast<uint32_t>(offset))) return false;
    }
  } else if (BitmapRangeIntersects(group, span.first, span.last)) {
    return false;
  }
  const uint64_t capacity_end =
      uint64_t(group->bitmap_base) + uint64_t(group->bitmap_words) * 64;
  if (new_first < group->bitmap_base || new_last >= capacity_end) {
    const uint32_t old_first = group->first;
    const uint32_t old_last = group->last;
    const uint64_t width = new_last - new_first + 1;
    const uint64_t required_words = (width + 63) / 64;
    const uint64_t words =
        std::max(required_words,
                 std::min<uint64_t>(uint64_t(group->bitmap_words) * 2, 1024));
    auto* bitmap = reinterpret_cast<uint64_t*>(
        allocator_->AllocateAligned(sizeof(uint64_t) * words));
    memset(bitmap, 0, sizeof(uint64_t) * words);
    const uint64_t capacity_bits = words * 64;
    const uint64_t slack = capacity_bits - width;
    uint64_t bitmap_base = new_first > slack / 2 ? new_first - slack / 2 : 0;
    const uint64_t required_end = new_last + 1;
    if (bitmap_base + capacity_bits < required_end)
      bitmap_base = required_end - capacity_bits;
    for (uint64_t offset = old_first; offset <= old_last; ++offset) {
      if (GetBitmapBit(group, static_cast<uint32_t>(offset))) {
        const uint64_t index = offset - bitmap_base;
        bitmap[index / 64] |= uint64_t{1} << (index % 64);
      }
      if (offset == UINT32_MAX) break;
    }
    group->bitmap = bitmap;
    group->bitmap_base = static_cast<uint32_t>(bitmap_base);
    group->bitmap_words = static_cast<uint32_t>(words);
  }
  group->first = static_cast<uint32_t>(new_first);
  group->last = static_cast<uint32_t>(new_last);
  if (span_entries <= 4) {
    for (uint64_t offset = span.first; offset <= span.last; ++offset) {
      SetBitmapBit(group, static_cast<uint32_t>(offset));
    }
  } else {
    SetBitmapRange(group, span.first, span.last);
  }
  group->entries += uint64_t(span.last) - span.first + 1;
  return true;
}

bool DeltaCuConsumeIndex::AddToGroup(Group* group, const Span& span) {
  if (group->mode == Group::Mode::kBitmap) return AddToBitmapGroup(group, span);
  const bool inserted = AddToSpanGroup(group, span);
  if (inserted) PromoteToBitmap(group);
  return inserted;
}

bool DeltaCuConsumeIndex::AddSpanLocked(const Span& span) {
  if (span.first > span.last || span.sequence > kMaxSequenceNumber ||
      (span.affine && span.EventAt(span.first) >
                          UINT64_MAX - (uint64_t(span.last) - span.first)))
    return false;
  if (CrossKindDuplicate(span)) return false;
  Group* group = FindOrCreateGroup(Key{span.event, span.sequence, span.affine});
  const bool inserted = AddToGroup(group, span);
  if (!inserted) return false;
  count_ += uint64_t(span.last) - span.first + 1;
  min_sequence_ = std::min(min_sequence_, span.sequence);
  if (span.affine) {
    has_affine_ = true;
    max_affine_sequence_ = std::max(max_affine_sequence_, span.sequence);
    TEST_SYNC_POINT("DeltaCuConsumeIndex::Affine:Installed");
  } else {
    max_constant_sequence_ = std::max(max_constant_sequence_, span.sequence);
  }
  TEST_SYNC_POINT("DeltaCuConsumeIndex::Span:Installed");
  return true;
}

bool DeltaCuConsumeIndex::CrossKindDuplicate(const Span& span) const {
  if ((!span.affine &&
       (!has_affine_ || span.sequence > max_affine_sequence_)) ||
      (span.affine && span.sequence > max_constant_sequence_))
    return false;
  Key lower{};
  lower.affine = !span.affine;
  lower.sequence = kMaxSequenceNumber;
  Runs::Iterator it(&runs_);
  for (it.Seek(reinterpret_cast<const char*>(&lower)); it.Valid(); it.Next()) {
    const auto& group = *reinterpret_cast<const Group*>(it.key());
    if (group.key.affine != lower.affine) break;
    if (group.key.sequence != span.sequence) continue;
    Span identity{group.key.event, group.key.sequence, 0, 0, 0, 0,
                  group.key.affine};
    const uint64_t offset = span.affine ? identity.EventAt(0) - span.EventAt(0)
                                        : span.EventAt(0) - identity.EventAt(0);
    if (offset <= UINT32_MAX && offset >= span.first && offset <= span.last &&
        GroupContains(&group, uint32_t(offset)))
      return true;
  }
  return false;
}

bool DeltaCuConsumeIndex::GroupContains(const Group* group,
                                        uint32_t offset) const {
  if (group->mode == Group::Mode::kBitmap) return GetBitmapBit(group, offset);
  if (group->span_count == 1) {
    return offset >= group->spans[0].first && offset <= group->spans[0].last;
  }
  uint32_t left = 0;
  uint32_t right = group->span_count;
  while (left < right) {
    const uint32_t middle = left + (right - left) / 2;
    const auto& span = group->spans[middle];
    if (offset < span.first)
      right = middle;
    else if (offset > span.last)
      left = middle + 1;
    else
      return true;
  }
  return false;
}

bool DeltaCuConsumeIndex::GroupSpanAt(const Group* group, uint32_t offset,
                                      Span* span) const {
  if (group->mode == Group::Mode::kSpans) {
    if (group->span_count == 1) {
      const auto& candidate = group->spans[0];
      if (offset < candidate.first || offset > candidate.last) return false;
      *span = MakeSpan(group, candidate);
      return true;
    }
    uint32_t left = 0;
    uint32_t right = group->span_count;
    while (left < right) {
      const uint32_t middle = left + (right - left) / 2;
      const auto& candidate = group->spans[middle];
      if (offset < candidate.first)
        right = middle;
      else if (offset > candidate.last)
        left = middle + 1;
      else {
        *span = MakeSpan(group, candidate);
        return true;
      }
    }
    return false;
  }
  if (!GetBitmapBit(group, offset)) return false;
  uint32_t first = offset;
  while (first > group->first && GetBitmapBit(group, first - 1)) --first;
  uint32_t last = offset;
  while (last < group->last && GetBitmapBit(group, last + 1)) ++last;
  *span = {group->key.event, group->key.sequence, first, last, 0, 0};
  return true;
}

void DeltaCuConsumeIndex::AppendGroupSpans(const Group* group,
                                           std::vector<Span>* spans) const {
  if (group->mode == Group::Mode::kSpans) {
    for (uint32_t n = 0; n < group->span_count; ++n)
      spans->push_back(MakeSpan(group, group->spans[n]));
    return;
  }
  bool active = false;
  Span current;
  for (uint64_t offset = group->first; offset <= group->last; ++offset) {
    const uint32_t value = static_cast<uint32_t>(offset);
    const bool set = GetBitmapBit(group, value);
    if (set && !active) {
      current = {group->key.event, group->key.sequence, value, value, 0, 0};
      active = true;
    } else if (set) {
      current.last = value;
    } else if (active) {
      spans->push_back(current);
      active = false;
    }
    if (offset == UINT32_MAX) break;
  }
  if (active) spans->push_back(current);
}

DeltaCuConsumeIndex::Span DeltaCuConsumeIndex::MakeSpan(
    const Group* group, const RunSpan& span) const {
  return {group->key.event, group->key.sequence, span.first, span.last,
          span.first_checksum, span.last_checksum, group->key.affine};
}

bool DeltaCuConsumeIndex::ContainsLocked(const Slice& key,
                                         SequenceNumber sequence) const {
  if (sequence < min_sequence_) return false;
  Key lookup;
  memcpy(lookup.event.data(), key.data() + 20, 8);
  lookup.sequence = sequence;
  const uint32_t offset = Offset(key);
  if (sequence <= max_constant_sequence_) {
    auto* group = FindGroup(lookup);
    if (group != nullptr && GroupContains(group, offset)) return true;
  }
  if (!has_affine_ || sequence > max_affine_sequence_) return false;
  Span identity{lookup.event, sequence, 0, 0, 0, 0};
  const uint64_t intercept = identity.EventAt(0) - offset;
  lookup.affine = true;
  for (unsigned n = 0; n < 8; ++n)
    lookup.event[n] = char(intercept >> (56 - 8 * n));
  auto* group = FindGroup(lookup);
  return group != nullptr && GroupContains(group, offset);
}

Status DeltaCuConsumeIndex::Verify(const Span& span) const {
  if (!protection_) return Status::OK();
  char key[28], encoded[46];
  memcpy(key, cu_, 16);
  for (bool last : {false, true}) {
    const uint32_t offset = last ? span.last : span.first;
    span.EncodeEventAt(key + 20, offset);
    for (unsigned n = 0; n < 4; ++n)
      key[16 + n] = char(offset >> (24 - 8 * n));
    EncodeNativeMemTableEntry(
        encoded, Slice(key, 28), Slice(),
        PackSequenceAndType(span.sequence, kTypeDeletion));
    const uint64_t checksum = last ? span.last_checksum : span.first_checksum;
    for (size_t n = 0; n < protection_; ++n)
      encoded[38 + n] = char(checksum >> (8 * n));
    auto status = MemTable::VerifyEntryChecksum(encoded, protection_);
    if (!status.ok()) return status;
    if (span.first == span.last) break;
  }
  return Status::OK();
}

Status DeltaCuConsumeIndex::Snapshot(std::vector<Span>* spans) const {
  TEST_SYNC_POINT("DeltaCuConsumeIndex::Snapshot:Begin");
  spans->clear();
  {
    std::lock_guard<SpinMutex> lock(*writer_);
    spans->reserve(spans->size() + group_count_);
    Runs::Iterator iter(&runs_);
    for (iter.SeekToFirst(); iter.Valid(); iter.Next()) {
      const auto& group = *reinterpret_cast<const Group*>(iter.key());
      AppendGroupSpans(&group, spans);
    }
  }
  for (const auto& span : *spans) {
    auto status = Verify(span);
    if (!status.ok()) return status;
  }
  size_t kept = 0;
  for (const auto& span : *spans) {
    if (kept != 0) {
      auto& previous = (*spans)[kept - 1];
      if (previous.affine == span.affine && previous.event == span.event &&
          previous.sequence == span.sequence &&
          uint64_t(previous.last) + 1 == span.first &&
          (!span.affine || previous.EventAt(previous.last) != UINT64_MAX)) {
        previous.last = span.last;
        previous.last_checksum = span.last_checksum;
        continue;
      }
    }
    (*spans)[kept++] = span;
  }
  spans->resize(kept);
  return Status::OK();
}

Status DeltaCuConsumeIndex::TrySnapshotWindow(
    uint32_t first, uint32_t last, std::vector<Span>* spans, bool* captured) const {
  // A single 256-slot CU page can legitimately contain one consume group per
  // event. Bound the copied representation by spans (the actual work unit),
  // rather than rejecting a valid page merely because it has many groups.
  constexpr size_t kMaxGroups = 512, kMaxSpans = 512;
  spans->clear();
  *captured = false;
  assert(first <= last && uint64_t(last) - first < 256);
  spans->reserve(kMaxSpans);  // Allocate before taking the CU writer.
  {
    std::unique_lock<SpinMutex> lock(*writer_, std::try_to_lock);
    if (!lock.owns_lock() || group_count_ > kMaxGroups) return Status::OK();
    Runs::Iterator it(&runs_);
    for (it.SeekToFirst(); it.Valid(); it.Next()) {
      const auto* group = reinterpret_cast<const Group*>(it.key());
      if (group->last < first || group->first > last) continue;
      if (group->mode == Group::Mode::kSpans) {
        uint32_t low = 0, high = group->span_count;
        while (low < high) {
          const auto middle = low + (high - low) / 2;
          if (group->spans[middle].last < first) low = middle + 1;
          else high = middle;
        }
        for (; low < group->span_count && group->spans[low].first <= last; ++low) {
          if (spans->size() == kMaxSpans) return Status::OK();
          // Keep original endpoints so the protection checksum stays valid.
          spans->push_back(MakeSpan(group, group->spans[low]));
        }
      } else {
        assert(protection_ == 0);
        const uint32_t begin = std::max(first, group->first);
        const uint32_t end = std::min(last, group->last);
        bool active = false;
        Span current{};
        for (uint64_t offset = begin; offset <= end; ++offset) {
          if (GetBitmapBit(group, uint32_t(offset))) {
            if (!active) {
              current = {group->key.event, group->key.sequence,
                         uint32_t(offset), uint32_t(offset), 0, 0};
              active = true;
            } else current.last = uint32_t(offset);
          } else if (active) {
            if (spans->size() == kMaxSpans) return Status::OK();
            spans->push_back(current);
            active = false;
          }
        }
        if (active) {
          if (spans->size() == kMaxSpans) return Status::OK();
          spans->push_back(current);
        }
      }
    }
  }
  for (const auto& span : *spans) {
    auto status = Verify(span);
    if (!status.ok()) return status;
  }
  *captured = true;
  return Status::OK();
}

Status DeltaCuConsumeIndex::SnapshotHistory(
    const Slice& key, SequenceNumber sequence, std::vector<Span>* spans) const {
  spans->clear();
  Key group_key;
  memcpy(group_key.event.data(), key.data() + 20, 8);
  // The skip-list orders sequence numbers descending within an event. Seek
  // directly to the inclusive history bound so high-entropy events do not
  // rescan newer groups that cannot contribute to this query.
  group_key.sequence = sequence;
  const uint32_t offset = Offset(key);
  {
    std::lock_guard<SpinMutex> lock(*writer_);
    auto collect = [&](const Key& identity) {
      Runs::Iterator groups(&runs_);
      groups.Seek(reinterpret_cast<const char*>(&identity));
      while (groups.Valid()) {
        const auto& group = *reinterpret_cast<const Group*>(groups.key());
        if (group.key.affine != identity.affine ||
            group.key.event != identity.event) break;
        if (group.key.sequence <= sequence) {
          Span span;
          if (GroupSpanAt(&group, offset, &span)) spans->push_back(span);
          TEST_SYNC_POINT("DeltaCuConsumeIndex::History:Group");
        }
        groups.Next();
      }
    };
    collect(group_key);
    if (has_affine_) {
      Span identity{group_key.event, sequence, 0, 0, 0, 0};
      const uint64_t intercept = identity.EventAt(0) - offset;
      group_key.affine = true;
      for (unsigned n = 0; n < 8; ++n)
        group_key.event[n] = char(intercept >> (56 - 8 * n));
      collect(group_key);
      std::sort(spans->begin(), spans->end(), [](const Span& a, const Span& b) {
        return a.sequence > b.sequence;
      });
    }
  }
  for (const auto& span : *spans) {
    auto status = Verify(span);
    if (!status.ok()) return status;
  }
  return Status::OK();
}

Status DeltaCuConsumeIndex::LatestHistory(
    const Slice& key, SequenceNumber after, SequenceNumber through,
    SequenceNumber* sequence, bool* found) const {
  *found = false;
  if (key.size() != 28 || after >= through) return Status::OK();
  Key group_key;
  memcpy(group_key.event.data(), key.data() + 20, 8);
  // Sequence numbers are descending within an event, so this positions the
  // iterator at the first candidate in (after, through] instead of walking
  // every newer group before applying the upper bound.
  group_key.sequence = through;
  const uint32_t offset = Offset(key);
  Span latest{};
  {
    std::lock_guard<SpinMutex> lock(*writer_);
    auto probe = [&](const Key& identity) {
      Runs::Iterator groups(&runs_);
      groups.Seek(reinterpret_cast<const char*>(&identity));
      while (groups.Valid()) {
        const auto& group = *reinterpret_cast<const Group*>(groups.key());
        if (group.key.affine != identity.affine ||
            group.key.event != identity.event) break;
        TEST_SYNC_POINT("DeltaCuConsumeIndex::LatestHistory:Visit");
        if (group.key.sequence <= after) break;
        TEST_SYNC_POINT("DeltaCuConsumeIndex::LatestHistory:Group");
        if (group.key.sequence <= through) {
          Span candidate;
          if (GroupSpanAt(&group, offset, &candidate) &&
              (!*found || candidate.sequence > latest.sequence)) {
            latest = candidate;
            *found = true;
          }
        }
        groups.Next();
      }
    };
    probe(group_key);
    if (has_affine_) {
      Span identity{group_key.event, through, 0, 0, 0, 0};
      const uint64_t intercept = identity.EventAt(0) - offset;
      group_key.affine = true;
      for (unsigned n = 0; n < 8; ++n)
        group_key.event[n] = char(intercept >> (56 - 8 * n));
      probe(group_key);
    }
  }
  if (*found) {
    auto status = Verify(latest);
    if (!status.ok()) {
      *found = false;
      return status;
    }
    *sequence = latest.sequence;
  }
  return Status::OK();
}

uint64_t DeltaCuConsumeIndex::NumEntries() const {
  std::lock_guard<SpinMutex> lock(*writer_);
  return count_;
}

DeltaCuConsumeIndex::Stats DeltaCuConsumeIndex::GetStats() const {
  std::lock_guard<SpinMutex> lock(*writer_);
  Stats stats;
  stats.groups = group_count_;
  stats.entries = count_;
  Runs::Iterator iter(&runs_);
  for (iter.SeekToFirst(); iter.Valid(); iter.Next()) {
    const auto* group = reinterpret_cast<const Group*>(iter.key());
    if (group->mode == Group::Mode::kSpans) {
      stats.runs += group->span_count;
    } else {
      ++stats.bitmap_groups;
    }
  }
  return stats;
}

bool DeltaCuConsumeIndex::CoverageProof::Matches(
    const Slice& cu_key, const Slice& event_key, SequenceNumber seq) const {
  return valid_ && cu_key.size() == cu_.size() &&
         event_key.size() == event_.size() && seq == sequence_ &&
         memcmp(cu_.data(), cu_key.data(), cu_.size()) == 0 &&
         memcmp(event_.data(), event_key.data(), event_.size()) == 0;
}

bool DeltaCuConsumeIndex::CoverageProof::Covers(
    const Slice& cu_key, const Slice& event_key, SequenceNumber seq,
    uint32_t offset) const {
  return Matches(cu_key, event_key, seq) && offset >= first_ &&
         offset <= last_;
}

bool DeltaCuConsumeIndex::CoverageProof::CanApply(
    const Slice& cu_key, const Slice& event_key, SequenceNumber seq,
    uint32_t offset, uint64_t current_source_generation,
    SequenceNumber reader_publish_sequence) const {
  return Covers(cu_key, event_key, seq, offset) &&
         current_source_generation == source_generation_ &&
         reader_publish_sequence >= publish_sequence_;
}

bool DeltaCuConsumeIndex::BuildCoverageProof(
    const Slice& event, SequenceNumber sequence, uint32_t first,
    uint32_t last, uint64_t source_generation,
    SequenceNumber publish_sequence, CoverageProof* proof) const {
  if (proof == nullptr || event.size() != 8 || first > last ||
      source_generation == 0 || publish_sequence == kMaxSequenceNumber) {
    return false;
  }
  const uint64_t expected = uint64_t(last) - first + 1;
  Key lookup;
  memcpy(lookup.event.data(), event.data(), lookup.event.size());
  lookup.sequence = sequence;
  std::lock_guard<SpinMutex> lock(*writer_);
  const Group* group = FindGroup(lookup);
  if (group == nullptr || first < group->first || last > group->last)
    return false;

  if (group->mode == Group::Mode::kBitmap) {
    const uint64_t first_bit = uint64_t(first) - group->first;
    const uint64_t last_bit = uint64_t(last) - group->first;
    for (uint64_t word = first_bit / 64; word <= last_bit / 64; ++word) {
      const unsigned low = word == first_bit / 64 ? first_bit % 64 : 0;
      const unsigned high = word == last_bit / 64 ? last_bit % 64 : 63;
      const uint64_t mask = (~uint64_t{0} << low) &
                            (~uint64_t{0} >> (63 - high));
      if ((group->bitmap[word] & mask) != mask) return false;
    }
  } else {
    uint32_t left = 0;
    uint32_t right = group->span_count;
    while (left < right) {
      const uint32_t middle = left + (right - left) / 2;
      if (group->spans[middle].last < first)
        left = middle + 1;
      else
        right = middle;
    }
    uint64_t next = first;
    for (uint32_t n = left; n < group->span_count && next <= last; ++n) {
      const auto& span = group->spans[n];
      if (span.first > next || span.last < next) return false;
      next = std::min<uint64_t>(uint64_t(span.last) + 1,
                                uint64_t(last) + 1);
    }
    if (next != uint64_t(last) + 1) return false;
  }

  CoverageProof candidate;
  memcpy(candidate.cu_.data(), cu_, candidate.cu_.size());
  memcpy(candidate.event_.data(), event.data(), candidate.event_.size());
  candidate.sequence_ = sequence;
  candidate.first_ = first;
  candidate.last_ = last;
  candidate.entries_ = expected;
  candidate.source_generation_ = source_generation;
  candidate.publish_sequence_ = publish_sequence;
  candidate.valid_ = true;
  *proof = candidate;
  return true;
}
}  // namespace ROCKSDB_NAMESPACE
