// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
#include "table/block_based/delta_cu_consume.h"

#include <algorithm>
#include <cstring>
#include <iterator>
#include <type_traits>

#include "memory/arena.h"
#include "rocksdb/options.h"
#include "table/block_based/block_based_table_reader.h"
#include "test_util/sync_point.h"
#include "util/coding.h"

namespace ROCKSDB_NAMESPACE {
namespace {
constexpr size_t kConsumePartitionPages = 256;
uint32_t Offset(const char* p) {
  return uint32_t(uint8_t(p[0])) << 24 | uint32_t(uint8_t(p[1])) << 16 |
         uint32_t(uint8_t(p[2])) << 8 | uint8_t(p[3]);
}
void EncodeOffset(char* p, uint32_t value) {
  for (unsigned n = 0; n < 4; ++n) p[n] = char(value >> (24 - n * 8));
}
uint64_t Event(const char* p) {
  uint64_t value = 0;
  for (unsigned n = 0; n < 8; ++n)
    value = (value << 8) | uint8_t(p[n]);
  return value;
}
void EncodeEvent(char* p, uint64_t value) {
  for (unsigned n = 0; n < 8; ++n) p[n] = char(value >> (56 - n * 8));
}

}  // namespace

bool DeltaCuConsume::DenseBitmap(const std::vector<Range>& ranges,
                                 uint32_t* first, uint32_t* last,
                                 SequenceNumber* sequence) {
  if (ranges.size() < 2) return false;
  *first = ranges.front().first;
  *last = ranges.back().last;
  *sequence = ranges.front().sequence;
  if (*last < *first || uint64_t(*last) - *first + 1 > 65536)
    return false;
  uint64_t count = 0;
  for (const auto& range : ranges) {
    if (range.sequence != *sequence) return false;
    count += uint64_t(range.last) - range.first + 1;
  }
  const uint64_t width = uint64_t(*last) - *first + 1;
  const uint64_t bitmap_bytes = (width + 7) / 8;
  // Bitmap is useful only for a real holey set and when it beats the run
  // headers. Continuous spans remain the cheaper native representation.
  return count < width && bitmap_bytes + 16 < ranges.size() * 6;
}

bool DeltaCuConsume::Key::operator<(const Key& other) const {
  int order = memcmp(cu.data(), other.cu.data(), cu.size());
  if (order) return order < 0;
  if (affine != other.affine) return affine < other.affine;
  return memcmp(event.data(), other.event.data(), event.size()) < 0;
}
bool DeltaCuConsume::Add(const Slice& internal) {
  if (immutable_ || has_affine_) return false;
  assert(internal.size() == 36 && ExtractValueType(internal) == kTypeDeletion);
  Key key;
  memcpy(key.cu.data(), internal.data(), 16);
  memcpy(key.event.data(), internal.data() + 20, 8);
  const SequenceNumber sequence = GetInternalKeySeqno(internal);
  if (last_ == groups_.end() ||
      memcmp(last_->first.cu.data(), key.cu.data(), 16) ||
      memcmp(last_->first.event.data(), key.event.data(), 8)) {
    auto inserted = groups_.try_emplace(key);
    last_ = inserted.first;
    if (inserted.second) encoded_bound_ += 29;  // identity + run count
  }
  auto& ranges = last_->second.ranges;
  const uint32_t offset = Offset(internal.data() + 16);
  // Each event's subsequence already has native offset / sequence order.
  // Keep sequence spans in this stream instead of creating a stream for each
  // publication. Only adjacent offsets with identical sequence may coalesce.
  if (!ranges.empty()) {
    auto& tail = ranges.back();
    if (offset < tail.last ||
        (offset == tail.last && sequence >= tail.sequence))
      return false;
    if (uint64_t(tail.last) + 1 == offset && sequence == tail.sequence) {
      tail.last = offset;
      ++count_;
      last_->second.prefix_max_last.back() =
          std::max(last_->second.prefix_max_last.back(), offset);
      return true;
    }
  }
  ranges.push_back({offset, offset, sequence});
  auto& prefix = last_->second.prefix_max_last;
  prefix.push_back(prefix.empty() ? offset : std::max(prefix.back(), offset));
  encoded_bound_ += 18;  // 32-bit gap/length + 56-bit sequence, varints
  ++count_;
  return true;
}
bool DeltaCuConsume::AddSpan(const Slice& cu, const Slice& event,
                             SequenceNumber sequence, uint32_t first,
                             uint32_t last) {
  if (immutable_ || has_affine_ || cu.size() != 16 || event.size() != 8 || first > last)
    return false;
  Key key;
  memcpy(key.cu.data(), cu.data(), 16);
  memcpy(key.event.data(), event.data(), 8);
  auto inserted = groups_.try_emplace(key);
  auto& group = inserted.first->second;
  auto& ranges = group.ranges;
  last_ = inserted.first;
  if (inserted.second) encoded_bound_ += 29;
  // A materializer normally supplies disjoint native-key envelopes. Their
  // prefix maximum proves that this span cannot duplicate any older range,
  // so append/coalesce it without re-sorting and rebuilding the whole CU.
  // Overlapping/out-of-order histories retain the general validation path.
  if (ranges.empty() || first > group.prefix_max_last.back()) {
    if (!ranges.empty() && ranges.back().sequence == sequence &&
        uint64_t(ranges.back().last) + 1 == first) {
      ranges.back().last = last;
      group.prefix_max_last.back() = last;
    } else {
      ranges.push_back({first, last, sequence});
      group.prefix_max_last.push_back(last);
    }
    encoded_bound_ += 18;
    count_ += uint64_t(last) - first + 1;
    return true;
  }
  for (const auto& range : ranges) {
    if (range.sequence == sequence && !(last < range.first ||
                                        first > range.last)) {
      return false;
    }
  }
  ranges.push_back({first, last, sequence});
  std::sort(ranges.begin(), ranges.end(), [](const Range& left,
                                             const Range& right) {
    if (left.first != right.first) return left.first < right.first;
    if (left.sequence != right.sequence)
      return left.sequence > right.sequence;
    return left.last < right.last;
  });
  for (size_t n = 1; n < ranges.size();) {
    auto& previous = ranges[n - 1];
    auto& current = ranges[n];
    if (previous.sequence == current.sequence &&
        uint64_t(previous.last) + 1 >= current.first) {
      previous.last = std::max(previous.last, current.last);
      ranges.erase(ranges.begin() + n);
    } else {
      ++n;
    }
  }
  group.RebuildPrefix();
  encoded_bound_ += 18;
  count_ += uint64_t(last) - first + 1;
  return true;
}
bool DeltaCuConsume::AddAffineSpan(const Slice& cu, const Slice& intercept,
                                  SequenceNumber sequence, uint32_t first,
                                  uint32_t last) {
  if (immutable_ || (!groups_.empty() && !has_affine_) || cu.size() != 16 ||
      intercept.size() != 8 || first > last || sequence > kMaxSequenceNumber ||
      Event(intercept.data()) + first > UINT64_MAX - (uint64_t(last) - first))
    return false;
  Key key;
  memcpy(key.cu.data(), cu.data(), 16);
  memcpy(key.event.data(), intercept.data(), 8);
  key.affine = true;
  auto inserted = groups_.try_emplace(key);
  auto& group = inserted.first->second;
  // Native envelopes are disjoint in the direct flush protocol. Refuse
  // crossing history here too rather than producing an unreadable v4 page.
  if (!group.ranges.empty() && first <= group.prefix_max_last.back())
    return false;
  last_ = inserted.first;
  if (inserted.second) encoded_bound_ += 29;
  if (!group.ranges.empty() && group.ranges.back().sequence == sequence &&
      uint64_t(group.ranges.back().last) + 1 == first &&
      Event(intercept.data()) + group.ranges.back().last != UINT64_MAX) {
    group.ranges.back().last = last;
    group.prefix_max_last.back() = last;
  } else {
    group.ranges.push_back({first, last, sequence});
    group.prefix_max_last.push_back(last);
    encoded_bound_ += 18;
  }
  count_ += uint64_t(last) - first + 1;
  has_affine_ = true;
  return true;
}
void DeltaCuConsume::EncodeTo(std::string* out, uint64_t* affine_entries,
                             uint64_t* affine_runs) const {
  // Normalize only closed pages, never speculative mutable history. A whole
  // singleton event group is moved only after observing its exact neighbour.
  // Moving the whole group precludes duplicate keys across representations.
  Groups normalized;
  bool has_affine = false;
  for (auto it = groups_.begin(); it != groups_.end();) {
    const auto& ranges = it->second.ranges;
    auto end = std::next(it);
    const bool singleton = !it->first.affine && ranges.size() == 1 &&
                          ranges[0].first == ranges[0].last;
    if (singleton) {
      auto previous = it;
      while (end != groups_.end() && !end->first.affine &&
             end->first.cu == it->first.cu &&
             end->second.ranges.size() == 1) {
        const auto& a = previous->second.ranges[0];
        const auto& b = end->second.ranges[0];
        const uint64_t event = Event(previous->first.event.data());
        if (b.first != b.last || b.sequence != a.sequence ||
            uint64_t(a.last) + 1 != b.first || event == UINT64_MAX ||
            event + 1 != Event(end->first.event.data())) break;
        previous = end++;
      }
    }
    if (singleton && end != std::next(it)) {
      Key key = it->first;
      key.affine = true;
      EncodeEvent(key.event.data(), Event(key.event.data()) - ranges[0].first);
      auto& target = normalized[key].ranges;
      target.push_back({ranges[0].first,
                        std::prev(end)->second.ranges[0].last,
                        ranges[0].sequence});
      has_affine = true;
    } else {
      auto& target = normalized[it->first].ranges;
      target.insert(target.end(), ranges.begin(), ranges.end());
      has_affine |= it->first.affine;
    }
    it = end;
  }
  uint64_t entries = 0, runs = 0;
  for (auto& item : normalized) {
    if (!item.first.affine) continue;
    auto& ranges = item.second.ranges;
    std::sort(ranges.begin(), ranges.end(), [](const Range& a, const Range& b) {
      return a.first < b.first;
    });
    for (const auto& range : ranges) {
      entries += uint64_t(range.last) - range.first + 1;
      ++runs;
    }
  }
  if (affine_entries) *affine_entries = entries;
  if (affine_runs) *affine_runs = runs;
  out->clear();
  out->push_back(has_affine ? 4 : 3);
  PutVarint64(out, count_);
  PutVarint32(out, static_cast<uint32_t>(normalized.size()));
  for (const auto& item : normalized) {
    out->append(item.first.cu.data(), 16);
    out->append(item.first.event.data(), 8);
    uint32_t bitmap_first = 0, bitmap_last = 0;
    SequenceNumber bitmap_sequence = 0;
    if (!item.first.affine &&
        DenseBitmap(item.second.ranges, &bitmap_first, &bitmap_last,
                    &bitmap_sequence)) {
      out->push_back(1);
      PutVarint32(out, bitmap_first);
      PutVarint32(out, bitmap_last - bitmap_first + 1);
      PutVarint64(out, bitmap_sequence);
      const uint64_t width = uint64_t(bitmap_last) - bitmap_first + 1;
      const uint32_t bytes = static_cast<uint32_t>((width + 7) / 8);
      PutVarint32(out, bytes);
      const size_t begin = out->size();
      out->resize(begin + bytes, 0);
      for (const auto& range : item.second.ranges) {
        for (uint32_t offset = range.first; offset <= range.last;
             ++offset) {
          (*out)[begin + (offset - bitmap_first) / 8] |=
              char(1u << ((offset - bitmap_first) & 7));
          if (offset == UINT32_MAX) break;
        }
      }
      continue;
    }
    out->push_back(item.first.affine ? 2 : 0);
    PutVarint32(out, static_cast<uint32_t>(item.second.ranges.size()));
    uint32_t previous_first = 0;
    for (const auto& range : item.second.ranges) {
      PutVarint32(out, range.first - previous_first);
      PutVarint32(out, range.last - range.first);
      PutVarint64(out, range.sequence);
      previous_first = range.first;
    }
  }
}
Status DeltaCuConsume::DecodeFrom(const Slice& encoded) {
  Groups decoded;
  Slice input = encoded;
  uint64_t expected, count = 0, encoded_bound = 16;
  uint32_t groups;
  auto bad = [] { return Status::Corruption("Delta CU consume encoding"); };
  if (input.empty() || (input[0] != 2 && input[0] != 3 && input[0] != 4))
    return bad();
  const uint8_t format = static_cast<uint8_t>(input[0]);
  input.remove_prefix(1);
  if (!GetVarint64(&input, &expected) || !GetVarint32(&input, &groups))
    return bad();
  for (uint32_t g = 0; g < groups; ++g) {
    if (input.size() < 24) return bad();
    Key key;
    memcpy(key.cu.data(), input.data(), 16);
    memcpy(key.event.data(), input.data() + 16, 8);
    input.remove_prefix(24);
    uint32_t num_ranges;
    uint8_t mode = 0;
    if (format >= 3) {
      if (input.empty()) return bad();
      mode = static_cast<uint8_t>(input[0]);
      input.remove_prefix(1);
    }
    key.affine = mode == 2;
    if (key.affine && format != 4) return bad();
    auto added = decoded.try_emplace(key);
    if (!added.second) return bad();
    auto& ranges = added.first->second.ranges;
    if (mode == 1) {
      uint32_t first, width, bytes;
      SequenceNumber sequence;
      if (!GetVarint32(&input, &first) || !GetVarint32(&input, &width) ||
          !width || width > 65536 || !GetVarint64(&input, &sequence) ||
          sequence > kMaxSequenceNumber ||
          !GetVarint32(&input, &bytes) || bytes != (width + 7) / 8 ||
          bytes > input.size() || uint64_t(first) + width - 1 > UINT32_MAX)
        return bad();
      const char* bits = input.data();
      input.remove_prefix(bytes);
      uint32_t run_first = 0, run_last = 0;
      bool in_run = false;
      for (uint32_t n = 0; n < width; ++n) {
        const bool set = (static_cast<uint8_t>(bits[n / 8]) >> (n & 7)) & 1;
        if (set && !in_run) {
          run_first = first + n;
          run_last = run_first;
          in_run = true;
        } else if (set) {
          run_last = first + n;
        } else if (in_run) {
          ranges.push_back({run_first, run_last, sequence});
          count += uint64_t(run_last) - run_first + 1;
          in_run = false;
        }
      }
      if (in_run) {
        ranges.push_back({run_first, run_last, sequence});
        count += uint64_t(run_last) - run_first + 1;
      }
      if (ranges.empty()) return bad();
      encoded_bound += 29 + bytes;
      added.first->second.RebuildPrefix();
      continue;
    }
    if ((mode != 0 && mode != 2) ||
        !GetVarint32(&input, &num_ranges) || num_ranges == 0 ||
        num_ranges > input.size() / 3)
      return bad();
    encoded_bound += 29 + uint64_t(num_ranges) * 18;
    ranges.reserve(num_ranges);
    uint32_t previous_first = 0;
    for (uint32_t r = 0; r < num_ranges; ++r) {
      uint32_t gap, length;
      SequenceNumber sequence;
      if (!GetVarint32(&input, &gap) || !GetVarint32(&input, &length) ||
          !GetVarint64(&input, &sequence) || sequence > kMaxSequenceNumber)
        return bad();
      const uint64_t first = uint64_t(previous_first) + gap,
                     last = first + length;
      if (last > UINT32_MAX || UINT64_MAX - count < uint64_t(length) + 1)
        return bad();
      if (key.affine &&
          Event(key.event.data()) + first > UINT64_MAX - length)
        return bad();
      if (!ranges.empty()) {
        const auto& previous = ranges.back();
        if ((key.affine && first <= previous.last) ||
            first < previous.first ||
            (first == previous.first && sequence >= previous.sequence) ||
            (sequence == previous.sequence && first <= previous.last))
          return bad();
      }
      ranges.push_back({uint32_t(first), uint32_t(last), sequence});
      count += uint64_t(length) + 1;
      previous_first = uint32_t(first);
    }
    added.first->second.RebuildPrefix();
  }
  if (!input.empty() || count != expected) return bad();
  // A malformed page must not repeat an exact key/sequence through its
  // constant and affine views. Different historical sequences remain legal.
  for (const auto& a : decoded) {
    if (!a.first.affine) continue;
    Key lower{};
    lower.cu = a.first.cu;
    for (auto c = decoded.lower_bound(lower);
         c != decoded.end() && c->first.cu == a.first.cu && !c->first.affine;
         ++c) {
      const uint64_t offset = Event(c->first.event.data()) -
                              Event(a.first.event.data());
      if (offset > UINT32_MAX) continue;
      auto range = std::lower_bound(
          a.second.ranges.begin(), a.second.ranges.end(), offset,
          [](const Range& r, uint64_t o) { return r.last < o; });
      if (range == a.second.ranges.end() || offset < range->first) continue;
      for (const auto& r : c->second.ranges)
        if (r.first <= offset && offset <= r.last &&
            r.sequence == range->sequence) return bad();
    }
  }
  has_affine_ = false;
  for (const auto& item : decoded) has_affine_ |= item.first.affine;
  groups_.swap(decoded);
  last_ = groups_.end();
  count_ = count;
  encoded_bound_ = encoded_bound;
  immutable_ = true;
  return Status::OK();
}
size_t DeltaCuConsume::ApproximateMemoryUsage() const {
  size_t size = sizeof(*this);
  for (const auto& item : groups_)
    size += sizeof(item) + 4 * sizeof(void*) +
            item.second.ranges.capacity() * sizeof(Range) +
            item.second.prefix_max_last.capacity() * sizeof(uint32_t);
  return size;
}

bool DeltaCuConsume::HasExactCoverage() const {
  if (groups_.size() != 1 || groups_.begin()->first.affine ||
      groups_.begin()->second.ranges.size() != 1) {
    return false;
  }
  const auto& range = groups_.begin()->second.ranges.front();
  return count_ == uint64_t(range.last) - range.first + 1;
}

class DeltaCuConsumePointIterator final : public InternalIterator {
 public:
  using Range = DeltaCuConsume::Range;
  DeltaCuConsumePointIterator(const std::vector<Range>* ranges,
                              const Slice& lookup, SequenceNumber global)
      : ranges_(ranges), offset_(Offset(lookup.data() + 16)), global_(global) {
    memcpy(key_.data(), lookup.data(), 28);
    Seek(lookup);
  }
  DeltaCuConsumePointIterator(std::vector<Range>&& ranges,
                              const Slice& lookup, SequenceNumber global)
      : owned_(std::move(ranges)), ranges_(&owned_),
        offset_(Offset(lookup.data() + 16)), global_(global) {
    memcpy(key_.data(), lookup.data(), 28);
    Seek(lookup);
  }
  DeltaCuConsumePointIterator(DeltaCuConsumePointIterator&& other)
      : owned_(std::move(other.owned_)),
        ranges_(owned_.empty() ? other.ranges_ : &owned_),
        offset_(other.offset_),
        global_(other.global_),
        key_(other.key_),
        current_(other.current_) {}
  bool Valid() const override { return current_ < ranges_->size(); }
  Slice key() const override {
    assert(Valid());
    return Slice(key_.data(), key_.size());
  }
  Slice value() const override { return Slice(); }
  Status status() const override { return Status::OK(); }
  bool IsKeyPinned() const override { return false; }
  bool IsValuePinned() const override { return true; }
  void SeekToFirst() override {
    auto first = std::lower_bound(
        ranges_->begin(), ranges_->end(), offset_,
        [](const Range& run, uint32_t off) { return run.last < off; });
    Select(size_t(first - ranges_->begin()));
  }
  void SeekToLast() override {
    auto last = std::upper_bound(
        ranges_->begin(), ranges_->end(), offset_,
        [](uint32_t off, const Range& run) { return off < run.first; });
    Select(last == ranges_->begin() ? ranges_->size()
                                    : size_t(last - ranges_->begin() - 1));
  }
  void Seek(const Slice& target) override {
    const int user = Slice(key_.data(), 28).compare(ExtractUserKey(target));
    if (user > 0) return SeekToFirst();
    if (user < 0) return Select(ranges_->size());
    const uint64_t packed = ExtractInternalKeyFooter(target);
    auto first =
        std::lower_bound(ranges_->begin(), ranges_->end(), packed,
                         [&](const Range& run, uint64_t seek) {
                           return run.last < offset_ ||
                                  (run.last == offset_ && Packed(run) > seek);
                         });
    Select(size_t(first - ranges_->begin()));
    if (Valid() && Packed((*ranges_)[current_]) > packed) Next();
  }
  void SeekForPrev(const Slice& target) override {
    const int user = Slice(key_.data(), 28).compare(ExtractUserKey(target));
    if (user < 0) return SeekToLast();
    if (user > 0) return Select(ranges_->size());
    const uint64_t packed = ExtractInternalKeyFooter(target);
    auto last =
        std::upper_bound(ranges_->begin(), ranges_->end(), packed,
                         [&](uint64_t seek, const Range& run) {
                           return offset_ < run.first ||
                                  (offset_ == run.first && seek > Packed(run));
                         });
    Select(last == ranges_->begin() ? ranges_->size()
                                    : size_t(last - ranges_->begin() - 1));
    if (Valid() && Packed((*ranges_)[current_]) < packed) Prev();
  }
  void Next() override {
    assert(Valid());
    Select(current_ + 1);
  }
  void Prev() override {
    assert(Valid());
    Select(current_ ? current_ - 1 : ranges_->size());
  }

 private:
  uint64_t Packed(const Range& run) const {
    return PackSequenceAndType(
        global_ == kDisableGlobalSequenceNumber ? run.sequence : global_,
        kTypeDeletion);
  }
  void Select(size_t index) {
    current_ = index;
    if (current_ < ranges_->size()) {
      const auto& run = (*ranges_)[current_];
      if (run.first > offset_ || run.last < offset_) {
        current_ = ranges_->size();
      } else {
        EncodeFixed64(key_.data() + 28, Packed(run));
      }
    }
  }
  std::vector<Range> owned_;
  const std::vector<Range>* const ranges_;
  const uint32_t offset_;
  const SequenceNumber global_;
  std::array<char, 36> key_;
  size_t current_ = 0;
};
InternalIterator* DeltaCuConsume::NewPointIterator(
    const Slice& lookup, SequenceNumber global) const {
  if (lookup.size() != 36) return nullptr;
  Key key;
  memcpy(key.cu.data(), lookup.data(), 16);
  memcpy(key.event.data(), lookup.data() + 20, 8);
  Key affine = key;
  affine.affine = true;
  const uint32_t offset = Offset(lookup.data() + 16);
  EncodeEvent(affine.event.data(), Event(key.event.data()) - offset);
  if (has_affine_ && groups_.find(affine) != groups_.end()) {
    std::vector<MemTableRep::ConsumeSpan> history;
    GetConsumeHistory(ExtractUserKey(lookup), kMaxSequenceNumber, global,
                      &history);
    std::vector<Range> ranges;
    ranges.reserve(history.size());
    for (const auto& span : history)
      ranges.push_back({offset, offset, span.sequence});
    DeltaCuConsumePointIterator probe(std::move(ranges), lookup, global);
    if (!probe.Valid()) return nullptr;
    return new DeltaCuConsumePointIterator(std::move(probe));
  }
  auto group = groups_.find(key);
  if (group == groups_.end()) return nullptr;
  // Probe on stack, including snapshot sequence, before allocating a cursor.
  DeltaCuConsumePointIterator probe(&group->second.ranges, lookup, global);
  if (!probe.Valid()) return nullptr;
  return new DeltaCuConsumePointIterator(std::move(probe));
}

bool DeltaCuConsume::GetConsumeHistory(
    const Slice& user_key, SequenceNumber sequence, SequenceNumber global,
    std::vector<MemTableRep::ConsumeSpan>* spans) const {
  if (user_key.size() != 28) return false;
  if (global != kDisableGlobalSequenceNumber && global > sequence)
    return false;
  Key key;
  memcpy(key.cu.data(), user_key.data(), key.cu.size());
  memcpy(key.event.data(), user_key.data() + 20, key.event.size());
  const uint32_t offset = Offset(user_key.data() + 16);
  const size_t begin = spans->size();
  auto collect = [&](const Key& identity) {
    auto found = groups_.find(identity);
    if (found == groups_.end()) return;
    const auto& group = found->second;
    const auto& ranges = group.ranges;
    auto first = std::lower_bound(group.prefix_max_last.begin(),
                                 group.prefix_max_last.end(), offset) -
                 group.prefix_max_last.begin();
    auto end = std::upper_bound(
        ranges.begin(), ranges.end(), offset,
        [](uint32_t value, const Range& range) { return value < range.first; });
    for (auto range = ranges.begin() + first; range != end; ++range) {
      TEST_SYNC_POINT("DeltaCuConsume::History:Range");
      const SequenceNumber candidate =
          global == kDisableGlobalSequenceNumber ? range->sequence : global;
      if (offset > range->last || candidate > sequence) continue;
      MemTableRep::ConsumeSpan span;
      span.cu = key.cu;
      span.event = key.event;
      span.sequence = candidate;
      // An affine envelope is never passed to a constant-event consumer.
      span.first = identity.affine ? offset : range->first;
      span.last = identity.affine ? offset : range->last;
      spans->push_back(span);
    }
  };
  collect(key);
  Key affine = key;
  affine.affine = true;
  EncodeEvent(affine.event.data(), Event(key.event.data()) - offset);
  if (has_affine_) collect(affine);
  std::sort(spans->begin() + begin, spans->end(),
            [](const MemTableRep::ConsumeSpan& a,
               const MemTableRep::ConsumeSpan& b) {
              return a.sequence > b.sequence;
            });
  const bool matched = spans->size() != begin;
  return matched;
}

bool DeltaCuConsume::GetLatestConsumeSequence(
    const Slice& user_key, SequenceNumber after, SequenceNumber through,
    SequenceNumber global, SequenceNumber* sequence) const {
  if (user_key.size() != 28 || after >= through) return false;
  if (global != kDisableGlobalSequenceNumber &&
      (global <= after || global > through)) {
    return false;
  }
  Key key;
  memcpy(key.cu.data(), user_key.data(), key.cu.size());
  memcpy(key.event.data(), user_key.data() + 20, key.event.size());
  const uint32_t offset = Offset(user_key.data() + 16);
  bool matched = false;
  SequenceNumber latest = 0;
  auto probe = [&](const Key& identity) {
    auto found = groups_.find(identity);
    if (found == groups_.end()) return;
    const auto& group = found->second;
    const auto& ranges = group.ranges;
    auto first = std::lower_bound(group.prefix_max_last.begin(),
                                 group.prefix_max_last.end(), offset) -
                 group.prefix_max_last.begin();
    auto end = std::upper_bound(
        ranges.begin(), ranges.end(), offset,
        [](uint32_t value, const Range& range) { return value < range.first; });
    for (auto range = ranges.begin() + first; range != end; ++range) {
      TEST_SYNC_POINT("DeltaCuConsume::LatestHistory:Range");
      const SequenceNumber candidate =
          global == kDisableGlobalSequenceNumber ? range->sequence : global;
      if (offset <= range->last && candidate > after &&
          candidate <= through && (!matched || candidate > latest)) {
        latest = candidate;
        matched = true;
      }
    }
  };
  probe(key);
  Key affine = key;
  affine.affine = true;
  EncodeEvent(affine.event.data(), Event(key.event.data()) - offset);
  if (has_affine_) probe(affine);
  if (matched) *sequence = latest;
  return matched;
}

class DeltaCuConsumeIterator final : public InternalIterator {
 public:
  DeltaCuConsumeIterator(const DeltaCuConsume* data,
                         const InternalKeyComparator& comparator,
                         const ReadOptions& options, SequenceNumber global)
      : data_(data),
        comparator_(comparator),
        options_(options),
        global_(global) {}
  bool Valid() const override { return !heap_.empty(); }
  Slice key() const override {
    assert(Valid());
    return Slice(key_.data(), key_.size());
  }
  Slice value() const override {
    assert(Valid());
    return Slice();
  }
  bool GetCurrentConsumeSpan(MemTableRep::ConsumeSpan* span) const override {
    if (!Valid() || span == nullptr) return false;
    const auto& cursor = heap_[0];
    const auto& range = (*cursor.ranges)[cursor.run];
    span->cu = cursor.key->cu;
    span->event = cursor.key->event;
    if (cursor.key->affine)
      EncodeEvent(span->event.data(), Event(cursor.key->event.data()) +
                                          cursor.offset);
    span->sequence = global_ == kDisableGlobalSequenceNumber
                         ? range.sequence
                         : global_;
    span->first = cursor.key->affine ? cursor.offset : range.first;
    span->last = cursor.key->affine ? cursor.offset : range.last;
    span->exact_coverage = data_->HasExactCoverage();
    return true;
  }
  Status status() const override { return Status::OK(); }
  bool IsKeyPinned() const override { return false; }
  bool IsValuePinned() const override { return true; }
  void SeekToFirst() override {
    if (options_.iterate_lower_bound) {
      InternalKey key(*options_.iterate_lower_bound, kMaxSequenceNumber,
                      kValueTypeForSeek);
      Seek(key.Encode());
    } else {
      reverse_ = false;
      Begin(data_->groups_.begin(), nullptr);
    }
  }
  void SeekToLast() override {
    if (options_.iterate_upper_bound) {
      InternalKey key(*options_.iterate_upper_bound, kMaxSequenceNumber,
                      kValueTypeForSeek);
      SeekForPrev(key.Encode());
    } else {
      reverse_ = true;
      Begin(data_->groups_.empty() ? data_->groups_.end()
                                   : std::prev(data_->groups_.end()),
            nullptr);
    }
  }
  void Seek(const Slice& target) override { SeekImpl(target, false); }
  void SeekForPrev(const Slice& target) override { SeekImpl(target, true); }
  void Next() override { Advance(false); }
  void Prev() override { Advance(true); }

 private:
  using Key = DeltaCuConsume::Key;
  using Range = DeltaCuConsume::Range;
  using Groups = DeltaCuConsume::Groups;
  struct Cursor {
    const Key* key;
    const std::vector<Range>* ranges;
    size_t run;
    uint32_t offset;
  };
  bool Before(const Cursor& a, const Cursor& b) const {
    if (a.offset != b.offset)
      return reverse_ ? a.offset > b.offset : a.offset < b.offset;
    const uint64_t a_event = Event(a.key->event.data()) +
                             (a.key->affine ? a.offset : 0);
    const uint64_t b_event = Event(b.key->event.data()) +
                             (b.key->affine ? b.offset : 0);
    if (a_event != b_event)
      return reverse_ ? a_event > b_event : a_event < b_event;
    return reverse_
        ? (*a.ranges)[a.run]
              .sequence<
                  (*b.ranges)[b.run].sequence : (*a.ranges)[a.run].sequence>(
                  *b.ranges)[b.run]
              .sequence;
  }
  void SiftDown(size_t root) {
    for (size_t child = root * 2 + 1; child < heap_.size();
         child = root * 2 + 1) {
      if (child + 1 < heap_.size() && Before(heap_[child + 1], heap_[child]))
        ++child;
      if (!Before(heap_[child], heap_[root])) break;
      std::swap(heap_[root], heap_[child]);
      root = child;
    }
  }
  bool Step(Cursor* cursor) const {
    const auto& range = (*cursor->ranges)[cursor->run];
    if (reverse_) {
      if (cursor->offset > range.first) {
        --cursor->offset;
        return true;
      }
      if (!cursor->run) return false;
      cursor->offset = (*cursor->ranges)[--cursor->run].last;
    } else {
      if (cursor->offset < range.last) {
        ++cursor->offset;
        return true;
      }
      if (++cursor->run == cursor->ranges->size()) return false;
      cursor->offset = (*cursor->ranges)[cursor->run].first;
    }
    return true;
  }
  void Encode(const Cursor& cursor, char* key) const {
    memcpy(key, cursor.key->cu.data(), 16);
    EncodeOffset(key + 16, cursor.offset);
    memcpy(key + 20, cursor.key->event.data(), 8);
    if (cursor.key->affine)
      EncodeEvent(key + 20, Event(cursor.key->event.data()) + cursor.offset);
    const auto seq = global_ == kDisableGlobalSequenceNumber
                         ? (*cursor.ranges)[cursor.run].sequence
                         : global_;
    EncodeFixed64(key + 28, PackSequenceAndType(seq, kTypeDeletion));
  }
  void Render() {
    if (!Valid()) return;
    const auto& top = heap_[0];
    if (rendered_ != top.key) {
      memcpy(key_.data(), top.key->cu.data(), 16);
      memcpy(key_.data() + 20, top.key->event.data(), 8);
      rendered_ = top.key;
    }
    const SequenceNumber sequence = global_ == kDisableGlobalSequenceNumber
                                        ? (*top.ranges)[top.run].sequence
                                        : global_;
    if (sequence != rendered_sequence_) {
      EncodeFixed64(key_.data() + 28,
                    PackSequenceAndType(sequence, kTypeDeletion));
      rendered_sequence_ = sequence;
    }
    EncodeOffset(key_.data() + 16, top.offset);
    if (top.key->affine)
      EncodeEvent(key_.data() + 20, Event(top.key->event.data()) + top.offset);
  }

  void Begin(Groups::const_iterator group, const Slice* target) {
    heap_.clear();
    if (group == data_->groups_.end()) return;
    begin_ = group;
    while (begin_ != data_->groups_.begin() &&
           memcmp(std::prev(begin_)->first.cu.data(), group->first.cu.data(),
                  16) == 0)
      --begin_;
    end_ = std::next(group);
    while (end_ != data_->groups_.end() &&
           memcmp(end_->first.cu.data(), group->first.cu.data(), 16) == 0)
      ++end_;
    uint32_t offset = reverse_ ? UINT32_MAX : 0;
    if (target) {
      Slice user = ExtractUserKey(*target);
      char bytes[4] = {};
      if (user.size() > 16)
        memcpy(bytes, user.data() + 16, std::min(size_t{4}, user.size() - 16));
      offset = Offset(bytes);
    }
    for (auto i = begin_; i != end_; ++i) {
      const auto& ranges = i->second.ranges;
      size_t run;
      if (target) {
        // Binary-search whole native endpoints. This selects the right
        // historical sequence even for thousands of versions of one offset.
        char endpoint[36];
        if (reverse_) {
          auto bound = std::upper_bound(
              ranges.begin(), ranges.end(), *target,
              [&](const Slice& key, const Range& range) {
                Cursor endpoint_cursor{&i->first, &ranges,
                                       size_t(&range - ranges.data()),
                                       range.first};
                Encode(endpoint_cursor, endpoint);
                return comparator_.Compare(key, Slice(endpoint, 36)) < 0;
              });
          if (bound == ranges.begin()) continue;
          run = size_t(bound - ranges.begin() - 1);
        } else {
          auto bound = std::lower_bound(
              ranges.begin(), ranges.end(), *target,
              [&](const Range& range, const Slice& key) {
                Cursor endpoint_cursor{&i->first, &ranges,
                                       size_t(&range - ranges.data()),
                                       range.last};
                Encode(endpoint_cursor, endpoint);
                return comparator_.Compare(Slice(endpoint, 36), key) < 0;
              });
          if (bound == ranges.end()) continue;
          run = size_t(bound - ranges.begin());
        }
      } else {
        run = reverse_ ? ranges.size() - 1 : 0;
      }
      Cursor cursor{&i->first, &ranges, run,
                    reverse_ ? std::min(offset, ranges[run].last)
                             : std::max(offset, ranges[run].first)};
      if (target) {
        char key[36];
        Encode(cursor, key);
        int compare = comparator_.Compare(Slice(key, 36), *target);
        if ((reverse_ ? compare > 0 : compare < 0) && !Step(&cursor)) continue;
      }
      heap_.push_back(cursor);
    }
    for (size_t n = heap_.size() / 2; n; --n) SiftDown(n - 1);
    Render();
  }
  void Following() {
    while (heap_.empty()) {
      if (reverse_) {
        if (begin_ == data_->groups_.begin()) return;
        Begin(std::prev(begin_), nullptr);
      } else {
        if (end_ == data_->groups_.end()) return;
        Begin(end_, nullptr);
      }
    }
  }
  void SeekImpl(const Slice& target, bool reverse) {
    assert(target.size() >= 8);
    reverse_ = reverse;
    Key lower{};
    Slice user = ExtractUserKey(target);
    memcpy(lower.cu.data(), user.data(), std::min(size_t{16}, user.size()));
    auto group = data_->groups_.lower_bound(lower);
    if (reverse && (group == data_->groups_.end() ||
                    memcmp(group->first.cu.data(), lower.cu.data(), 16))) {
      if (group == data_->groups_.begin()) {
        heap_.clear();
        return;
      }
      --group;
    }
    Begin(group,
          group != data_->groups_.end() &&
                  memcmp(group->first.cu.data(), lower.cu.data(), 16) == 0
              ? &target
              : nullptr);
    if (group != data_->groups_.end()) Following();
  }
  void Advance(bool reverse) {
    assert(Valid());
    if (reverse != reverse_) {
      const auto current = key_;
      SeekImpl(Slice(current.data(), current.size()), reverse);
    }
    if (!Step(&heap_[0])) {
      heap_[0] = heap_.back();
      heap_.pop_back();
    }
    if (!heap_.empty()) SiftDown(0);
    Following();
    Render();
  }
  const DeltaCuConsume* data_;
  const InternalKeyComparator comparator_;
  const ReadOptions options_;
  const SequenceNumber global_;
  bool reverse_ = false;
  Groups::const_iterator begin_, end_;
  std::vector<Cursor> heap_;
  std::array<char, 36> key_{};
  const Key* rendered_ = nullptr;
  SequenceNumber rendered_sequence_ = kMaxSequenceNumber + 1;
};
InternalIterator* DeltaCuConsume::NewIterator(const InternalKeyComparator& cmp,
                                              const ReadOptions& options,
                                              Arena* arena,
                                              SequenceNumber global) const {
  if (!arena) return new DeltaCuConsumeIterator(this, cmp, options, global);
  void* p = arena->AllocateAligned(sizeof(DeltaCuConsumeIterator));
  return new (p) DeltaCuConsumeIterator(this, cmp, options, global);
}
void DeltaCuConsume::LastInternalKey(char* out) const {
  assert(!groups_.empty());
  if (immutable_ || has_affine_) {
    InternalKeyComparator cmp(BytewiseComparator());
    std::unique_ptr<InternalIterator> it(
        NewIterator(cmp, ReadOptions(), nullptr, kDisableGlobalSequenceNumber));
    it->SeekToLast();
    memcpy(out, it->key().data(), 36);
    return;
  }
  const auto& last = *(last_ == groups_.end() ? std::prev(groups_.end()) : last_);
  memcpy(out, last.first.cu.data(), 16);
  EncodeOffset(out + 16, last.second.ranges.back().last);
  memcpy(out + 20, last.first.event.data(), 8);
  EncodeFixed64(out + 28, PackSequenceAndType(last.second.ranges.back().sequence,
                                              kTypeDeletion));
}
void DeltaCuConsume::FirstInternalKey(char* out) const {
  assert(!groups_.empty());
  if (immutable_ || has_affine_) {
    InternalKeyComparator cmp(BytewiseComparator());
    std::unique_ptr<InternalIterator> it(
        NewIterator(cmp, ReadOptions(), nullptr, kDisableGlobalSequenceNumber));
    it->SeekToFirst();
    memcpy(out, it->key().data(), 36);
    return;
  }
  const auto& first = *groups_.begin();
  memcpy(out, first.first.cu.data(), 16);
  EncodeOffset(out + 16, first.second.ranges.front().first);
  memcpy(out + 20, first.first.event.data(), 8);
  EncodeFixed64(out + 28,
                PackSequenceAndType(first.second.ranges.front().sequence,
                                    kTypeDeletion));
}

bool DeltaCuConsumePagesBuilder::Add(const Slice& key) {
  if (current_ && (current_affine_ ||
      current_->EstimatedEncodedSize() >= DeltaCuConsumePages::kPageBytes))
    FinishPage();
  if (!current_) {
    current_ = std::make_unique<DeltaCuConsume>();
    memcpy(first_.data(), key.data(), first_.size());
  }
  if (!current_->Add(key)) return false;
  ++count_;
  return true;
}
bool DeltaCuConsumePagesBuilder::AddSpan(const Slice& cu, const Slice& event,
                                         SequenceNumber sequence,
                                         uint32_t first, uint32_t last) {
  if (current_ && (current_affine_ ||
      current_->EstimatedEncodedSize() >= DeltaCuConsumePages::kPageBytes))
    FinishPage();
  if (!current_) {
    current_ = std::make_unique<DeltaCuConsume>();
    memcpy(first_.data(), cu.data(), 16);
    EncodeOffset(first_.data() + 16, first);
    memcpy(first_.data() + 20, event.data(), 8);
    EncodeFixed64(first_.data() + 28,
                  PackSequenceAndType(sequence, kTypeDeletion));
  }
  if (!current_->AddSpan(cu, event, sequence, first, last)) return false;
  count_ += uint64_t(last) - first + 1;
  return true;
}

bool DeltaCuConsumePagesBuilder::AddAffineSpan(
    const Slice& cu, const Slice& intercept, SequenceNumber sequence,
    uint32_t first, uint32_t last) {
  if (cu.size() != 16 || intercept.size() != 8 || first > last ||
      Event(intercept.data()) + first > UINT64_MAX - (uint64_t(last) - first))
    return false;
  if (current_ && (!current_affine_ ||
      current_->EstimatedEncodedSize() >= DeltaCuConsumePages::kPageBytes))
    FinishPage();
  if (!current_) {
    current_ = std::make_unique<DeltaCuConsume>();
    current_affine_ = true;
    memcpy(first_.data(), cu.data(), 16);
    EncodeOffset(first_.data() + 16, first);
    EncodeEvent(first_.data() + 20, Event(intercept.data()) + first);
    EncodeFixed64(first_.data() + 28,
                  PackSequenceAndType(sequence, kTypeDeletion));
  }
  if (!current_->AddAffineSpan(cu, intercept, sequence, first, last)) return false;
  count_ += uint64_t(last) - first + 1;
  return true;
}

void DeltaCuConsumePagesBuilder::ObserveDataKey(const Slice& user_key) {
  if (user_key.size() != 28) return;

  const auto overlaps = [&](const DeltaCuConsumePages::Page& page) {
    if (memcmp(user_key.data(), page.first.data(), 16) != 0) return false;
    const uint32_t first_offset = Offset(page.first.data() + 16);
    const uint32_t last_offset = Offset(page.last.data() + 16);
    const uint32_t offset = Offset(user_key.data() + 16);
    return offset >= first_offset && offset <= last_offset;
  };
  const auto unrelated_event = [&](const DeltaCuConsumePages::Page& page) {
    return memcmp(user_key.data() + 20, page.first.data() + 20, 8) != 0;
  };

  auto invalidate = [&](DeltaCuConsumePages::Page* page) {
    if (page != nullptr && page->coverage_hint && overlaps(*page) &&
        unrelated_event(*page)) {
      page->coverage_hint = false;
    }
  };

  auto page_last = [](const Buffer& buffer) {
    return Slice(buffer.page.last.data(), 28);
  };
  auto it = std::lower_bound(
      buffers_.begin(), buffers_.end(), user_key,
      [&](const Buffer& buffer, const Slice& key) {
        return page_last(buffer).compare(key) < 0;
      });
  if (it != buffers_.end()) {
    invalidate(&it->page);
  }
  if (it != buffers_.begin()) {
    auto previous = it;
    --previous;
    invalidate(&previous->page);
  }

  if (current_) {
    std::array<char, 36> last{};
    current_->LastInternalKey(last.data());
    DeltaCuConsumePages::Page page;
    memcpy(page.first.data(), first_.data(), page.first.size());
    memcpy(page.last.data(), last.data(), page.last.size());
    page.coverage_hint = current_->HasExactCoverage() &&
                         current_coverage_valid_;
    if (overlaps(page) && unrelated_event(page)) {
      current_coverage_valid_ = false;
    }
  }
}

void DeltaCuConsumePagesBuilder::FinishPage() {
  if (!current_) return;
  Buffer buffer;
  buffer.page.first = first_;
  current_->LastInternalKey(buffer.page.last.data());
  buffer.page.entries = current_->NumEntries();
  buffer.page.coverage_hint = coverage_allowed_ &&
                              current_->HasExactCoverage() &&
                              current_coverage_valid_;
  uint64_t entries = 0, runs = 0;
  current_->EncodeTo(&buffer.encoded, &entries, &runs);
  affine_entries_ += entries;
  affine_runs_ += runs;
  buffered_bytes_ += buffer.encoded.size() + 141;
  buffers_.push_back(std::move(buffer));
  current_.reset();
  current_affine_ = false;
  current_coverage_valid_ = true;
}
uint64_t DeltaCuConsumePagesBuilder::EstimatedEncodedSize() const {
  return 16 + buffered_bytes_ +
         (current_ ? current_->EstimatedEncodedSize() + 141 : 0);
}
void DeltaCuConsumePages::EncodeTo(std::string* out) const {
  out->clear();
  out->push_back(4);
  PutVarint64(out, count_);
  PutVarint32(out, static_cast<uint32_t>(pages_.size()));
  for (const auto& page : pages_) {
    out->append(page.first.data(), page.first.size());
    out->append(page.last.data(), page.last.size());
    page.handle.EncodeTo(out);
    PutVarint64(out, page.entries);
    out->push_back(page.coverage_hint ? 1 : 0);
  }
}
Status DeltaCuConsumePages::DecodeFrom(const Slice& encoded,
                                       uint64_t file_size) {
  Slice input = encoded;
  uint64_t expected, count = 0, previous_end = 0;
  uint32_t pages;
  auto bad = [] { return Status::Corruption("Delta CU consume page index"); };
  if (input.empty() || (input[0] != 3 && input[0] != 4)) return bad();
  const uint8_t format = static_cast<uint8_t>(input[0]);
  input.remove_prefix(1);
  if (!GetVarint64(&input, &expected) || !GetVarint32(&input, &pages) ||
      pages == 0 || pages > input.size() / 75)
    return bad();
  InternalKeyComparator cmp(BytewiseComparator());
  std::vector<Page> decoded;
  decoded.reserve(pages);
  for (uint32_t n = 0; n < pages; ++n) {
    if (input.size() < 72) return bad();
    Page page;
    memcpy(page.first.data(), input.data(), 36);
    memcpy(page.last.data(), input.data() + 36, 36);
    input.remove_prefix(72);
    Slice first(page.first.data(), 36), last(page.last.data(), 36);
    if (ExtractValueType(first) != kTypeDeletion ||
        ExtractValueType(last) != kTypeDeletion ||
        cmp.Compare(first, last) > 0 ||
        (!decoded.empty() &&
         cmp.Compare(Slice(decoded.back().last.data(), 36), first) >= 0) ||
        !page.handle.DecodeFrom(&input).ok() ||
        !GetVarint64(&input, &page.entries) || !page.entries ||
        UINT64_MAX - count < page.entries)
      return bad();
    if (format >= 4) {
      if (input.empty() || (input[0] != 0 && input[0] != 1)) return bad();
      page.coverage_hint = input[0] != 0;
      input.remove_prefix(1);
    }
    const uint64_t offset = page.handle.offset(), size = page.handle.size();
    if (offset < previous_end || size > file_size ||
        file_size - size < BlockBasedTable::kBlockTrailerSize ||
        offset > file_size - size - BlockBasedTable::kBlockTrailerSize)
      return bad();
    previous_end = offset + size + BlockBasedTable::kBlockTrailerSize;
    count += page.entries;
    decoded.push_back(page);
  }
  if (!input.empty() || expected != count) return bad();
  pages_.swap(decoded);
  partitions_.clear();
  partitions_.reserve((pages_.size() + kConsumePartitionPages - 1) /
                      kConsumePartitionPages);
  for (size_t n = 0; n < pages_.size(); n += kConsumePartitionPages)
    partitions_.push_back(n);
  count_ = count;
  return Status::OK();
}

bool DeltaCuConsumePages::LocateCU(const Slice& cu, size_t* page_begin,
                                   size_t* page_end) const {
  if (cu.size() != 16 || pages_.empty()) return false;
  size_t begin = 0;
  size_t end = pages_.size();
  if (!partitions_.empty()) {
    size_t left = 0, right = partitions_.size();
    while (left < right) {
      const size_t middle = left + (right - left) / 2;
      // partitions_ stores starts; search on the whole partition's upper
      // fence, including the final partial partition.
      const size_t partition_last =
          std::min(partitions_[middle] + kConsumePartitionPages,
                   pages_.size()) - 1;
      if (memcmp(pages_[partition_last].last.data(), cu.data(), 16) < 0) {
        left = middle + 1;
      } else {
        right = middle;
      }
    }
    begin = left == partitions_.size() ? pages_.size() : partitions_[left];

    left = 0;
    right = partitions_.size();
    while (left < right) {
      const size_t middle = left + (right - left) / 2;
      if (memcmp(cu.data(), pages_[partitions_[middle]].first.data(), 16) <
          0) {
        right = middle;
      } else {
        left = middle + 1;
      }
    }
    end = left == partitions_.size() ? pages_.size() : partitions_[left];
    // A CU may cross a partition boundary. Include the complete next group
    // so the local upper_bound cannot truncate a valid continuation.
    if (end < pages_.size())
      end = std::min(pages_.size(), end + size_t{256});
    if (begin > end) return false;
  }
  auto lower = std::lower_bound(
      pages_.begin() + begin, pages_.begin() + end, cu,
      [](const Page& page, const Slice& target) {
        return memcmp(page.last.data(), target.data(), 16) < 0;
      });
  auto upper = std::upper_bound(
      pages_.begin() + begin, pages_.begin() + end, cu,
      [](const Slice& target, const Page& page) {
        return memcmp(target.data(), page.first.data(), 16) < 0;
      });
  if (lower >= upper) return false;
  *page_begin = static_cast<size_t>(lower - pages_.begin());
  *page_end = static_cast<size_t>(upper - pages_.begin());
  return true;
}

Status DeltaCuDataBlockGroups::DecodeFrom(const Slice& encoded,
                                          uint64_t file_size) {
  auto bad = [] {
    return Status::Corruption("Delta CU data block group encoding");
  };
  Slice input = encoded;
  uint32_t count;
  if (input.empty() || input[0] != 1) return bad();
  input.remove_prefix(1);
  if (!GetVarint32(&input, &count) || count > 64) return bad();

  std::vector<Group> decoded;
  decoded.reserve(count);
  for (uint32_t i = 0; i < count; ++i) {
    if (input.size() < 32) return bad();
    Group group;
    memcpy(group.first_cu.data(), input.data(), 16);
    memcpy(group.last_cu.data(), input.data() + 16, 16);
    input.remove_prefix(32);
    if (!group.anchor.DecodeFrom(&input).ok() ||
        group.anchor.offset() >= file_size ||
        group.anchor.size() > file_size - group.anchor.offset() ||
        memcmp(group.first_cu.data(), group.last_cu.data(), 16) > 0 ||
        (!decoded.empty() &&
         (memcmp(decoded.back().first_cu.data(), group.first_cu.data(), 16) >
              0 ||
          decoded.back().anchor.offset() >= group.anchor.offset()))) {
      return bad();
    }
    decoded.push_back(group);
  }
  if (!input.empty()) return bad();
  groups_.swap(decoded);
  return Status::OK();
}

bool DeltaCuDataBlockGroups::Locate(const Slice& cu,
                                    const Group** group) const {
  if (cu.size() != 16 || group == nullptr || groups_.empty()) return false;
  auto found = std::lower_bound(
      groups_.begin(), groups_.end(), cu,
      [](const Group& item, const Slice& key) {
        return memcmp(item.last_cu.data(), key.data(), 16) < 0;
      });
  if (found == groups_.end() ||
      memcmp(found->first_cu.data(), cu.data(), 16) > 0 ||
      memcmp(found->last_cu.data(), cu.data(), 16) < 0) {
    return false;
  }
  *group = &*found;
  return true;
}

template <bool Point>
class DeltaCuConsumePagedIterator final : public InternalIterator {
 public:
  DeltaCuConsumePagedIterator(const DeltaCuConsumePages* root,
                              const DeltaCuConsumePages::Reader* reader,
                              const InternalKeyComparator& cmp,
                              const ReadOptions& options, SequenceNumber global,
                              const Slice* point, size_t page_begin,
                              size_t page_end)
      : root_(root),
        reader_(reader),
        cmp_(cmp),
        options_(options),
        global_(global),
        page_begin_(std::min(page_begin, root->pages().size())),
        page_end_(std::max(page_begin_,
                           std::min(page_end, root->pages().size()))) {
    if constexpr (Point) {
      assert(point && point->size() == 36);
      memcpy(point_.data(), point->data(), 28);
      EncodeFixed64(point_.data() + 28,
                    PackSequenceAndType(kMaxSequenceNumber, kValueTypeForSeek));
    }
  }
  bool Valid() const override { return inner_ && inner_->Valid(); }
  Slice key() const override {
    assert(Valid());
    return inner_->key();
  }
  Slice value() const override { return Slice(); }
  Status status() const override { return status_; }
  bool IsKeyPinned() const override { return false; }
  bool IsValuePinned() const override { return true; }
  Status GetConsumeHistory(
      const Slice& user_key, SequenceNumber sequence,
      std::vector<MemTableRep::ConsumeSpan>* spans,
      bool* found) const override {
    spans->clear();
    *found = false;
    if (user_key.size() != 28 || !reader_) return Status::OK();
    size_t first = 0, last = 0;
    if (!LocateLookupPages(user_key, &first, &last)) return Status::OK();
    for (size_t page_index = first; page_index < last; ++page_index) {
      Status status = LoadLookupPage(page_index);
      if (!status.ok()) return status;
      if (lookup_data_.GetValue()->GetConsumeHistory(
              user_key, sequence, global_, spans)) {
        *found = true;
      }
    }
    return Status::OK();
  }
  Status GetLatestConsumeSequence(
      const Slice& user_key, SequenceNumber after, SequenceNumber through,
      SequenceNumber* sequence, bool* found) const override {
    *found = false;
    if (user_key.size() != 28 || !reader_ || after >= through)
      return Status::OK();
    size_t first = 0, last = 0;
    if (!LocateLookupPages(user_key, &first, &last)) return Status::OK();
    for (size_t page_index = first; page_index < last; ++page_index) {
      Status status = LoadLookupPage(page_index);
      if (!status.ok()) return status;
      SequenceNumber candidate = 0;
      if (lookup_data_.GetValue()->GetLatestConsumeSequence(
              user_key, after, through, global_, &candidate) &&
          (!*found || candidate > *sequence)) {
        *sequence = candidate;
        *found = true;
      }
    }
    return Status::OK();
  }
  bool GetCurrentConsumeSpan(MemTableRep::ConsumeSpan* span) const override {
    if (!Valid() || !inner_->GetCurrentConsumeSpan(span)) return false;
    // A page marked exact contains one CU/event/sequence range with no holes.
    // The page boundary is part of the proof: without it, a span may cover
    // only one event among other interleaved events in the same CU.
    span->exact_coverage = root_->pages()[page_].coverage_hint;
    return true;
  }
  void SeekToFirst() override {
    if (options_.iterate_lower_bound) {
      InternalKey lower(*options_.iterate_lower_bound, kMaxSequenceNumber,
                        kValueTypeForSeek);
      Seek(lower.Encode());
      return;
    }
    Reset(false);
    Position(page_begin_, nullptr);
    Following();
  }
  void SeekToLast() override {
    if (options_.iterate_upper_bound) {
      InternalKey upper(*options_.iterate_upper_bound, kMaxSequenceNumber,
                        kValueTypeForSeek);
      SeekForPrev(upper.Encode());
      return;
    }
    Reset(true);
    Position(page_end_ == page_begin_ ? page_end_ : page_end_ - 1,
             nullptr);
    Following();
  }
  void Seek(const Slice& target) override { SeekImpl(target, false); }
  void SeekForPrev(const Slice& target) override { SeekImpl(target, true); }
  void Next() override { Advance(false); }
  void Prev() override { Advance(true); }

 private:
  using Page = DeltaCuConsumePages::Page;
  using Inner = std::conditional_t<Point, DeltaCuConsumePointIterator,
                                   DeltaCuConsumeIterator>;
  bool LocateLookupPages(const Slice& user_key, size_t* first,
                         size_t* last) const {
    const auto& pages = root_->pages();
    const Slice cu(user_key.data(), 16);
    size_t cu_begin = 0, cu_end = 0;
    if (lookup_cu_valid_ &&
        memcmp(lookup_cu_.data(), cu.data(), 16) == 0) {
      cu_begin = lookup_cu_begin_;
      cu_end = lookup_cu_end_;
      TEST_SYNC_POINT_CALLBACK(
          "DeltaCuConsumePagesIterator::Lookup:CuCacheHit", nullptr);
    } else {
      if (root_->LocateCU(cu, &cu_begin, &cu_end)) {
        cu_begin = std::max(cu_begin, page_begin_);
        cu_end = std::min(cu_end, page_end_);
        if (cu_begin > cu_end) cu_begin = cu_end;
      } else {
        cu_begin = cu_end = page_begin_;
      }
      memcpy(lookup_cu_.data(), cu.data(), lookup_cu_.size());
      lookup_cu_begin_ = cu_begin;
      lookup_cu_end_ = cu_end;
      lookup_cu_valid_ = true;
    }
    if (cu_begin == cu_end) {
      lookup_range_valid_ = false;
      *first = *last = cu_begin;
      return false;
    }

    auto page_user = [](const std::array<char, 36>& fence) {
      return Slice(fence.data(), 28);
    };
    if (lookup_range_valid_ && lookup_range_end_ == lookup_range_begin_ + 1 &&
        lookup_range_begin_ >= cu_begin && lookup_range_begin_ < cu_end &&
        memcmp(lookup_range_last_key_.data(), user_key.data(), 16) == 0 &&
        memcmp(lookup_range_last_key_.data(), user_key.data(), 28) <= 0 &&
        page_user(pages[lookup_range_begin_].first).compare(user_key) <= 0 &&
        page_user(pages[lookup_range_begin_].last).compare(user_key) >= 0) {
      *first = lookup_range_begin_;
      *last = lookup_range_end_;
      memcpy(lookup_range_last_key_.data(), user_key.data(),
             lookup_range_last_key_.size());
      TEST_SYNC_POINT_CALLBACK(
          "DeltaCuConsumePagesIterator::Lookup:PageRangeCursorHit", nullptr);
      return true;
    }
    auto first_page = std::lower_bound(
        pages.begin() + cu_begin, pages.begin() + cu_end, user_key,
        [&](const Page& page, const Slice& key) {
          return page_user(page.last).compare(key) < 0;
        });
    auto last_page = std::upper_bound(
        first_page, pages.begin() + cu_end, user_key,
        [&](const Slice& key, const Page& page) {
          return key.compare(page_user(page.first)) < 0;
        });
    *first = static_cast<size_t>(first_page - pages.begin());
    *last = static_cast<size_t>(last_page - pages.begin());
    lookup_range_valid_ = *first + 1 == *last;
    if (lookup_range_valid_) {
      lookup_range_begin_ = *first;
      lookup_range_end_ = *last;
      memcpy(lookup_range_last_key_.data(), user_key.data(),
             lookup_range_last_key_.size());
    }
    return *first != *last;
  }
  int CompareFence(const std::array<char, 36>& fence, const Slice& key) const {
    if (global_ == kDisableGlobalSequenceNumber)
      return cmp_.Compare(Slice(fence.data(), fence.size()), key);
    auto changed = fence;
    EncodeFixed64(changed.data() + 28,
                  PackSequenceAndType(global_, kTypeDeletion));
    return cmp_.Compare(Slice(changed.data(), changed.size()), key);
  }
  Status LoadLookupPage(size_t page_index) const {
    if (lookup_page_ == page_index && lookup_data_.GetValue() != nullptr) {
      return Status::OK();
    }
    lookup_data_.Reset();
    if (page_index >= root_->pages().size()) {
      return Status::InvalidArgument("CU consume page index");
    }
    const auto& page = root_->pages()[page_index];
    Status status = reader_->ReadConsumePage(options_, page, &lookup_data_);
    if (!status.ok()) {
      status_ = status;
      lookup_page_ = SIZE_MAX;
      return status;
    }
    if (lookup_data_.GetValue()->NumEntries() != page.entries) {
      status_ = Status::Corruption("CU consume page count");
      lookup_data_.Reset();
      lookup_page_ = SIZE_MAX;
      return status_;
    }
    lookup_page_ = page_index;
    return Status::OK();
  }
  void Reset(bool reverse) {
    inner_.reset();
    data_.Reset();
    status_ = Status::OK();
    reverse_ = reverse;
    stopped_ = false;
    page_ = reverse_ ? page_end_ : page_begin_;
  }
  void Position(size_t index, const Slice* target) {
    inner_.reset();
    data_.Reset();
    page_ = index;
    if (page_ < page_begin_ || page_ >= page_end_) return;
    const auto& page = root_->pages()[page_];
    if constexpr (Point) {
      const Slice user(point_.data(), 28);
      const int first = user.compare(Slice(page.first.data(), 28));
      const int last = user.compare(Slice(page.last.data(), 28));
      if (first < 0 || last > 0) {
        stopped_ = reverse_ ? last > 0 : first < 0;
        return;
      }
    }
    status_ = reader_->ReadConsumePage(options_, page, &data_);
    if (!status_.ok()) return;
    if (data_.GetValue()->NumEntries() != page.entries) {
      status_ = Status::Corruption("CU consume page count");
      return;
    }
    if constexpr (Point) {
      inner_.reset(static_cast<Inner*>(data_.GetValue()->NewPointIterator(
          Slice(point_.data(), point_.size()), global_)));
    } else {
      inner_ =
          std::make_unique<Inner>(data_.GetValue(), cmp_, options_, global_);
    }
    if (!inner_) return;
    if (target) {
      if (reverse_)
        inner_->SeekForPrev(*target);
      else
        inner_->Seek(*target);
    } else {
      if (reverse_)
        inner_->SeekToLast();
      else
        inner_->SeekToFirst();
    }
  }
  void Following() {
    while (!Valid() && status_.ok() && !stopped_ &&
           page_ >= page_begin_ && page_ < page_end_) {
      if (inner_) {
        status_ = inner_->status();
        if (!status_.ok()) return;
      }
      if (reverse_) {
        if (page_ <= page_begin_) return;
        Position(page_ - 1, nullptr);
      } else {
        if (page_ + 1 >= page_end_) return;
        Position(page_ + 1, nullptr);
      }
    }
  }
  void SeekImpl(const Slice& target, bool reverse) {
    Reset(reverse);
    const auto& pages = root_->pages();
    auto begin = pages.begin() + page_begin_;
    auto end = pages.begin() + page_end_;
    if (reverse) {
      auto upper = std::upper_bound(begin, end, target,
                                    [&](const Slice& seek, const Page& page) {
                                      return CompareFence(page.first, seek) > 0;
                                    });
      Position(upper == begin ? page_end_
                              : size_t(upper - pages.begin() - 1),
               &target);
    } else {
      auto lower = std::lower_bound(begin, end, target,
                                    [&](const Page& page, const Slice& seek) {
                                      return CompareFence(page.last, seek) < 0;
                                    });
      Position(lower == end ? page_end_ : size_t(lower - pages.begin()),
               &target);
    }
    Following();
  }
  void Advance(bool reverse) {
    assert(Valid());
    if (reverse != reverse_) {
      std::array<char, 36> current;
      memcpy(current.data(), key().data(), current.size());
      SeekImpl(Slice(current.data(), current.size()), reverse);
      if (!Valid()) return;
    }
    if (reverse)
      inner_->Prev();
    else
      inner_->Next();
    Following();
  }
  const DeltaCuConsumePages* root_;
  const DeltaCuConsumePages::Reader* reader_;
  const InternalKeyComparator cmp_;
  const ReadOptions options_;
  const SequenceNumber global_;
  const size_t page_begin_;
  const size_t page_end_;
  std::array<char, 36> point_{};
  size_t page_ = 0;
  bool reverse_ = false, stopped_ = false;
  mutable Status status_;
  CachableEntry<DeltaCuConsume> data_;
  // Consumption lookups for adjacent data keys usually hit the same page.
  // Keep one immutable page pinned in the iterator to avoid repeating the
  // page-cache lookup and handle setup for every key in that page.
  mutable size_t lookup_page_ = SIZE_MAX;
  mutable CachableEntry<DeltaCuConsume> lookup_data_;
  mutable bool lookup_cu_valid_ = false;
  mutable std::array<char, 16> lookup_cu_{};
  mutable size_t lookup_cu_begin_ = 0, lookup_cu_end_ = 0;
  // Sequential exact-key history queries commonly remain within one consume
  // page. Reuse its fence range while keys advance inside that page.
  mutable bool lookup_range_valid_ = false;
  mutable std::array<char, 28> lookup_range_last_key_{};
  mutable size_t lookup_range_begin_ = 0, lookup_range_end_ = 0;
  std::unique_ptr<Inner> inner_;
};
InternalIterator* DeltaCuConsumePages::NewIterator(
    const Reader* reader, const InternalKeyComparator& cmp,
    const ReadOptions& options, Arena* arena, SequenceNumber global,
    const Slice* point, size_t page_begin, size_t page_end) const {
  if (point) {
    using It = DeltaCuConsumePagedIterator<true>;
    if (!arena)
      return new It(this, reader, cmp, options, global, point, page_begin,
                    page_end);
    return new (arena->AllocateAligned(sizeof(It)))
        It(this, reader, cmp, options, global, point, page_begin, page_end);
  }
  using It = DeltaCuConsumePagedIterator<false>;
  if (!arena)
    return new It(this, reader, cmp, options, global, nullptr, page_begin,
                  page_end);
  return new (arena->AllocateAligned(sizeof(It)))
      It(this, reader, cmp, options, global, nullptr, page_begin, page_end);
}

Status DeltaCuConsumePages::GetConsumeHistory(
    const Reader* reader, const ReadOptions& options, const Slice& user_key,
    SequenceNumber sequence, SequenceNumber global,
    std::vector<MemTableRep::ConsumeSpan>* spans, bool* found) const {
  spans->clear();
  *found = false;
  if (user_key.size() != 28 || pages_.empty()) return Status::OK();
  auto page_user = [](const std::array<char, 36>& fence) {
    return Slice(fence.data(), 28);
  };
  auto begin = std::lower_bound(
      pages_.begin(), pages_.end(), user_key,
      [&](const Page& page, const Slice& key) {
        return page_user(page.last).compare(key) < 0;
      });
  auto end = std::upper_bound(
      begin, pages_.end(), user_key,
      [&](const Slice& key, const Page& page) {
        return key.compare(page_user(page.first)) < 0;
      });
  for (auto page = begin; page != end; ++page) {
    CachableEntry<DeltaCuConsume> data;
    Status status = reader->ReadConsumePage(options, *page, &data);
    if (!status.ok()) return status;
    if (data.GetValue()->NumEntries() != page->entries)
      return Status::Corruption("CU consume page count");
    if (data.GetValue()->GetConsumeHistory(user_key, sequence, global, spans))
      *found = true;
  }
  return Status::OK();
}

Status DeltaCuConsumePages::GetLatestConsumeSequence(
    const Reader* reader, const ReadOptions& options, const Slice& user_key,
    SequenceNumber after, SequenceNumber through, SequenceNumber global,
    SequenceNumber* sequence, bool* found, size_t page_begin,
    size_t page_end) const {
  *found = false;
  if (user_key.size() != 28 || pages_.empty() || after >= through)
    return Status::OK();
  size_t begin = 0, end = 0;
  if (!LocateCU(Slice(user_key.data(), 16), &begin, &end))
    return Status::OK();
  begin = std::max(begin, page_begin);
  end = std::min(end, std::min(page_end, pages_.size()));
  auto page_user = [](const Page& page, bool first) {
    return Slice(first ? page.first.data() : page.last.data(), 28);
  };
  auto first = std::lower_bound(
      pages_.begin() + begin, pages_.begin() + end, user_key,
      [&](const Page& page, const Slice& key) {
        return page_user(page, false).compare(key) < 0;
      });
  auto last = std::upper_bound(
      first, pages_.begin() + end, user_key,
      [&](const Slice& key, const Page& page) {
        return key.compare(page_user(page, true)) < 0;
      });
  for (auto page = first; page != last; ++page) {
    CachableEntry<DeltaCuConsume> data;
    Status status = reader->ReadConsumePage(options, *page, &data);
    if (!status.ok()) return status;
    if (data.GetValue()->NumEntries() != page->entries)
      return Status::Corruption("CU consume page count");
    SequenceNumber candidate = 0;
    if (data.GetValue()->GetLatestConsumeSequence(
            user_key, after, through, global, &candidate) &&
        (!*found || candidate > *sequence)) {
      *sequence = candidate;
      *found = true;
    }
  }
  return Status::OK();
}

}  // namespace ROCKSDB_NAMESPACE
