#include "delta/gdct_delete_memtable.h"

#include <algorithm>
#include <cassert>
#include <cstring>
#include <iterator>
#include <limits>
#include <mutex>
#include <new>
#include <utility>

#include "delta/delta_key.h"
#include "memory/arena.h"
#include "rocksdb/options.h"
#include "util/coding.h"

namespace ROCKSDB_NAMESPACE {

GDCTDeleteMemTable::GDCTDeleteMemTable(const InternalKeyComparator& comparator)
    : comparator_(comparator.user_comparator()), memory_usage_(sizeof(*this)) {}

bool GDCTDeleteMemTable::GroupKey::operator<(const GroupKey& other) const {
  if (prefix != other.prefix) {
    return prefix < other.prefix;
  }
  if (offset_bucket != other.offset_bucket) {
    return offset_bucket < other.offset_bucket;
  }
  return eventseq < other.eventseq;
}

GDCTDeleteMemTable::GroupKey GDCTDeleteMemTable::MakeGroupKey(
    const Slice& user_key) {
  assert(user_key.size() == kDeltaBinaryKeySize);
  GroupKey key;
  std::memcpy(key.prefix.data(), user_key.data(), key.prefix.size());
  key.eventseq =
      DecodeDeltaBigEndian64(user_key.data() + kDeltaBinaryKeyUdseqOffset);
  key.offset_bucket =
      DecodeDeltaBigEndian32(user_key.data() + kDeltaBinaryKeyOffsetOffset) >>
      8;
  return key;
}

bool GDCTDeleteMemTable::HasOffset(const std::vector<Run>& runs,
                                   SequenceNumber seq, uint32_t offset) {
  auto it = std::lower_bound(
      runs.begin(), runs.end(), offset, [seq](const Run& run, uint32_t value) {
        return run.seq < seq || (run.seq == seq && run.last < value);
      });
  return it != runs.end() && it->seq == seq && it->first <= offset;
}

bool GDCTDeleteMemTable::Add(const Slice& user_key, SequenceNumber seq) {
  assert(user_key.size() == kDeltaBinaryKeySize);
  assert(seq <= kMaxSequenceNumber);
  const GroupKey key = MakeGroupKey(user_key);
  const uint32_t offset =
      DecodeDeltaBigEndian32(user_key.data() + kDeltaBinaryKeyOffsetOffset);
  std::unique_lock<std::shared_mutex> lock(mutex_);
  auto inserted = groups_.try_emplace(key);
  if (inserted.second) {
    // Account for a typical balanced-tree node's links, color and alignment.
    memory_usage_ += sizeof(Groups::value_type) + 4 * sizeof(void*);
  }
  auto& runs = inserted.first->second;
  auto next = std::lower_bound(
      runs.begin(), runs.end(), offset, [seq](const Run& run, uint32_t value) {
        return run.seq < seq || (run.seq == seq && run.last < value);
      });
  const bool same_next_seq = next != runs.end() && next->seq == seq;
  const bool same_previous_seq = next != runs.begin() && (next - 1)->seq == seq;
  if (same_next_seq && next->first <= offset) {
    return false;
  }
  if (!same_previous_seq && !same_next_seq) {
    ++num_groups_;
  }
  const bool joins_previous =
      same_previous_seq && offset != 0 && (next - 1)->last == offset - 1;
  const bool joins_next = same_next_seq &&
                          offset != std::numeric_limits<uint32_t>::max() &&
                          next->first == offset + 1;
  const size_t old_capacity = runs.capacity();
  if (joins_previous && joins_next) {
    (next - 1)->last = next->last;
    runs.erase(next);
    --num_runs_;
  } else if (joins_previous) {
    (next - 1)->last = offset;
  } else if (joins_next) {
    next->first = offset;
  } else {
    runs.insert(next, Run{seq, offset, offset});
    ++num_runs_;
  }
  memory_usage_ += (runs.capacity() - old_capacity) * sizeof(Run);
  std::memcpy(last_inserted_key_.data(), user_key.data(), user_key.size());
  EncodeFixed64(last_inserted_key_.data() + kDeltaBinaryKeySize,
                PackSequenceAndType(seq, kTypeDeletion));
  min_sequence_ = std::min(min_sequence_, seq);
  last_change_single_insert_ = true;
  num_entries_.fetch_add(1, std::memory_order_release);
  generation_.fetch_add(1, std::memory_order_release);
  return true;
}

bool GDCTDeleteMemTable::Contains(const Slice& user_key,
                                  SequenceNumber seq) const {
  assert(user_key.size() == kDeltaBinaryKeySize);
  const GroupKey key = MakeGroupKey(user_key);
  const uint32_t offset =
      DecodeDeltaBigEndian32(user_key.data() + kDeltaBinaryKeyOffsetOffset);
  std::shared_lock<std::shared_mutex> lock(mutex_);
  auto it = groups_.find(key);
  return it != groups_.end() && HasOffset(it->second, seq, offset);
}

std::vector<SequenceNumber> GDCTDeleteMemTable::GetSequences(
    const Slice& user_key, SequenceNumber max_seq) const {
  assert(user_key.size() == kDeltaBinaryKeySize);
  const GroupKey key = MakeGroupKey(user_key);
  const uint32_t offset =
      DecodeDeltaBigEndian32(user_key.data() + kDeltaBinaryKeyOffsetOffset);
  std::vector<SequenceNumber> result;
  std::shared_lock<std::shared_mutex> lock(mutex_);
  auto group = groups_.find(key);
  if (group == groups_.end()) {
    return result;
  }
  const auto& runs = group->second;
  auto it = std::upper_bound(
      runs.begin(), runs.end(), max_seq,
      [](SequenceNumber seq, const Run& run) { return seq < run.seq; });
  while (it != runs.begin()) {
    --it;
    if (it->first <= offset && offset <= it->last) {
      result.push_back(it->seq);
    }
  }
  return result;
}

size_t GDCTDeleteMemTable::ApproximateMemoryUsage() const {
  std::shared_lock<std::shared_mutex> lock(mutex_);
  return memory_usage_;
}

uint64_t GDCTDeleteMemTable::NumEntries() const {
  return num_entries_.load(std::memory_order_acquire);
}

bool GDCTDeleteMemTable::CanSkipRefresh(uint64_t generation,
                                        const Slice& current, bool reverse,
                                        uint64_t* refreshed_generation) const {
  std::shared_lock<std::shared_mutex> lock(mutex_);
  const uint64_t entries = generation_.load(std::memory_order_relaxed);
  if (!last_change_single_insert_ || entries == 0 ||
      entries - 1 != generation) {
    return false;
  }
  const int order = comparator_.Compare(
      Slice(last_inserted_key_.data(), last_inserted_key_.size()), current);
  if (reverse ? order <= 0 : order >= 0) {
    return false;
  }
  *refreshed_generation = entries;
  return true;
}

uint64_t GDCTDeleteMemTable::NumGroups() const {
  std::shared_lock<std::shared_mutex> lock(mutex_);
  return num_groups_;
}

uint64_t GDCTDeleteMemTable::NumRuns() const {
  std::shared_lock<std::shared_mutex> lock(mutex_);
  return num_runs_;
}

SequenceNumber GDCTDeleteMemTable::MinSequenceNumber() const {
  std::shared_lock<std::shared_mutex> lock(mutex_);
  SequenceNumber minimum = min_sequence_;
  for (const auto& reader : iterator_min_sequences_) {
    minimum = std::min(minimum, reader.second);
  }
  return minimum;
}

void GDCTDeleteMemTable::EncodeTo(std::string* dst) const {
  std::shared_lock<std::shared_mutex> lock(mutex_);
  EncodeGroups(groups_, dst);
}

void GDCTDeleteMemTable::EncodeGroups(const Groups& groups, std::string* dst) {
  dst->append("GDCTEX01", 8);
  PutVarint64(dst, groups.size());
  for (const auto& group : groups) {
    dst->append(reinterpret_cast<const char*>(group.first.prefix.data()), 16);
    PutVarint64(dst, group.first.eventseq);
    PutVarint32(dst, group.first.offset_bucket);
    PutVarint64(dst, group.second.size());
    SequenceNumber previous_seq = 0;
    for (const auto& run : group.second) {
      PutVarint64(dst, run.seq - previous_seq);
      dst->push_back(static_cast<char>(run.first & 255));
      dst->push_back(static_cast<char>(run.last - run.first));
      previous_seq = run.seq;
    }
  }
}

uint64_t GDCTDeleteMemTable::EncodeSelected(
    const std::function<bool(const Slice&, SequenceNumber)>& select,
    std::string* dst) const {
  Groups selected;
  uint64_t count = 0;
  {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    for (const auto& group : groups_) {
      const Slice prefix(
          reinterpret_cast<const char*>(group.first.prefix.data()), 16);
      for (const auto& run : group.second) {
        if (select(prefix, run.seq)) {
          selected[group.first].push_back(run);
          count += uint64_t{run.last} - run.first + 1;
        }
      }
    }
  }
  if (count != 0) EncodeGroups(selected, dst);
  return count;
}

Status GDCTDeleteMemTable::ApplyErased(const Slice& encoded) {
  Groups erased;
  Status status = Decode(encoded, &erased, nullptr);
  if (!status.ok()) return status;
  std::unique_lock<std::shared_mutex> lock(mutex_);
  for (const auto& group : erased) {
    auto existing = groups_.find(group.first);
    if (existing == groups_.end()) continue;
    std::vector<Run> remaining;
    const auto& removed = group.second;
    size_t first_candidate = 0;
    for (const auto& run : existing->second) {
      while (first_candidate < removed.size() &&
             (removed[first_candidate].seq < run.seq ||
              (removed[first_candidate].seq == run.seq &&
               removed[first_candidate].last < run.first))) {
        ++first_candidate;
      }
      uint64_t first = run.first;
      for (size_t i = first_candidate;
           i < removed.size() && removed[i].seq == run.seq &&
           removed[i].first <= run.last; ++i) {
        if (removed[i].first > first) {
          remaining.push_back(Run{run.seq, static_cast<uint32_t>(first),
                                  removed[i].first - 1});
        }
        first = std::max(first, uint64_t{removed[i].last} + 1);
        if (first > run.last) break;
      }
      if (first <= run.last) {
        remaining.push_back(
            Run{run.seq, static_cast<uint32_t>(first), run.last});
      }
    }
    if (remaining.empty()) {
      groups_.erase(existing);
    } else {
      existing->second.swap(remaining);
    }
  }
  // Recompute accounting after subtraction, releasing empty tree nodes and
  // excess vector capacity rather than retaining a high-water mark forever.
  uint64_t count = 0;
  num_groups_ = 0;
  num_runs_ = 0;
  min_sequence_ = kMaxSequenceNumber;
  memory_usage_ = sizeof(*this);
  for (const auto& group : groups_) {
    memory_usage_ += sizeof(Groups::value_type) + 4 * sizeof(void*) +
                     group.second.capacity() * sizeof(Run);
    SequenceNumber previous = kMaxSequenceNumber;
    for (size_t i = 0; i < group.second.size(); ++i) {
      const auto& run = group.second[i];
      if (i == 0 || run.seq != previous) ++num_groups_;
      previous = run.seq;
      ++num_runs_;
      count += uint64_t{run.last} - run.first + 1;
      min_sequence_ = std::min(min_sequence_, run.seq);
    }
  }
  last_change_single_insert_ = false;
  num_entries_.store(count, std::memory_order_release);
  generation_.fetch_add(1, std::memory_order_release);
  return Status::OK();
}

Status GDCTDeleteMemTable::Decode(const Slice& encoded, Groups* groups,
                                 SequenceNumber* min_sequence) {
  Slice input = encoded;
  if (!input.starts_with(Slice("GDCTEX01", 8))) {
    return Status::Corruption("unknown exact GDCT encoding");
  }
  input.remove_prefix(8);
  uint64_t group_count = 0;
  // Each group needs at least a 16-byte prefix, three varints and one run.
  if (!GetVarint64(&input, &group_count) || group_count > input.size() / 22) {
    return Status::Corruption("invalid exact GDCT group count");
  }
  SequenceNumber minimum = kMaxSequenceNumber;
  GroupKey previous_key{};
  for (uint64_t i = 0; i < group_count; ++i) {
    GroupKey key;
    if (input.size() < key.prefix.size()) {
      return Status::Corruption("truncated exact GDCT prefix");
    }
    std::memcpy(key.prefix.data(), input.data(), key.prefix.size());
    input.remove_prefix(key.prefix.size());
    uint64_t run_count = 0;
    if (!GetVarint64(&input, &key.eventseq) ||
        !GetVarint32(&input, &key.offset_bucket) ||
        key.offset_bucket > (std::numeric_limits<uint32_t>::max() >> 8) ||
        !GetVarint64(&input, &run_count) || run_count == 0 ||
        run_count > input.size() / 3 || (i != 0 && !(previous_key < key))) {
      return Status::Corruption("invalid exact GDCT group");
    }
    std::vector<Run> runs;
    if (groups != nullptr) {
      runs.reserve(static_cast<size_t>(run_count));
    }
    Run previous{0, 0, 0};
    for (uint64_t j = 0; j < run_count; ++j) {
      uint64_t seq_delta = 0;
      if (!GetVarint64(&input, &seq_delta) || input.size() < 2 ||
          seq_delta > kMaxSequenceNumber - previous.seq) {
        return Status::Corruption("truncated exact GDCT run");
      }
      const uint32_t first = static_cast<unsigned char>(input[0]);
      const uint32_t length = static_cast<unsigned char>(input[1]);
      input.remove_prefix(2);
      Run run{previous.seq + seq_delta,
              (key.offset_bucket << 8) + first,
              (key.offset_bucket << 8) + first + length};
      if (first + length > 255 ||
          (j != 0 && run.seq == previous.seq && run.first <= previous.last)) {
        return Status::Corruption("overlapping exact GDCT runs");
      }
      minimum = std::min(minimum, run.seq);
      if (groups != nullptr) {
        runs.push_back(run);
      }
      previous = run;
    }
    if (groups != nullptr) {
      groups->emplace(key, std::move(runs));
    }
    previous_key = key;
  }
  if (!input.empty()) {
    return Status::Corruption("trailing exact GDCT bytes");
  }
  if (min_sequence != nullptr) {
    *min_sequence = minimum;
  }
  return Status::OK();
}

Status GDCTDeleteMemTable::ValidateEncoded(const Slice& encoded,
                                           SequenceNumber* min_sequence) {
  return Decode(encoded, nullptr, min_sequence);
}

Status GDCTDeleteMemTable::ApplyEncoded(const Slice& encoded) {
  Groups decoded;
  SequenceNumber minimum;
  Status status = Decode(encoded, &decoded, &minimum);
  if (!status.ok()) {
    return status;
  }
  return ApplyDecoded(std::move(decoded), minimum);
}

Status GDCTDeleteMemTable::ValidateBatchEncoded(const Slice& encoded,
                                                uint32_t logical_count) {
  Groups decoded;
  Status status = Decode(encoded, &decoded, nullptr);
  if (!status.ok()) return status;
  uint64_t count = 0;
  for (const auto& group : decoded) {
    for (const auto& run : group.second) {
      if (run.seq != 0) {
        return Status::Corruption("nonzero GDCT batch sequence placeholder");
      }
      count += uint64_t{run.last} - run.first + 1;
    }
  }
  if (logical_count == 0 || count != logical_count) {
    return Status::Corruption("GDCT batch logical count mismatch");
  }
  return Status::OK();
}

Status GDCTDeleteMemTable::ApplyEncodedAtSequence(const Slice& encoded,
                                                  SequenceNumber sequence,
                                                  uint32_t logical_count) {
  Groups decoded;
  Status status = Decode(encoded, &decoded, nullptr);
  if (!status.ok()) return status;
  if (sequence > kMaxSequenceNumber) {
    return Status::Corruption("GDCT batch sequence overflow");
  }
  uint64_t count = 0;
  for (auto& group : decoded) {
    for (auto& run : group.second) {
      if (run.seq != 0) {
        return Status::Corruption("nonzero GDCT batch sequence placeholder");
      }
      count += uint64_t{run.last} - run.first + 1;
      run.seq = sequence;
    }
  }
  if (logical_count == 0 || count != logical_count) {
    return Status::Corruption("GDCT batch logical count mismatch");
  }
  return ApplyDecoded(std::move(decoded), sequence, true);
}

Status GDCTDeleteMemTable::ApplyDecoded(Groups&& decoded,
                                       SequenceNumber minimum,
                                       bool reject_overlaps) {
  std::unique_lock<std::shared_mutex> lock(mutex_);
  if (reject_overlaps) {
    for (const auto& group : decoded) {
      auto existing = groups_.find(group.first);
      if (existing == groups_.end()) continue;
      for (const auto& run : group.second) {
        const auto& old = existing->second;
        auto next = std::lower_bound(
            old.begin(), old.end(), run, [](const Run& a, const Run& b) {
              return a.seq < b.seq || (a.seq == b.seq && a.last < b.first);
            });
        if (next != old.end() && next->seq == run.seq &&
            next->first <= run.last) {
          return Status::Corruption("overlapping GDCT batch sequence");
        }
      }
    }
  }
  uint64_t added_entries = 0;
  const auto count_entries = [](const std::vector<Run>& runs) {
    uint64_t count = 0;
    for (const auto& run : runs) count += uint64_t{run.last} - run.first + 1;
    return count;
  };
  const auto count_groups = [](const std::vector<Run>& runs) {
    uint64_t count = 0;
    SequenceNumber previous = kMaxSequenceNumber;
    for (size_t i = 0; i < runs.size(); ++i) {
      if (i == 0 || runs[i].seq != previous) ++count;
      previous = runs[i].seq;
    }
    return count;
  };
  for (auto& group : decoded) {
    auto inserted = groups_.try_emplace(group.first);
    auto& old = inserted.first->second;
    if (inserted.second) {
      memory_usage_ += sizeof(Groups::value_type) + 4 * sizeof(void*);
    }
    const uint64_t old_entries = count_entries(old);
    num_groups_ -= count_groups(old);
    num_runs_ -= old.size();
    memory_usage_ -= old.capacity() * sizeof(Run);
    std::vector<Run> combined;
    combined.reserve(old.size() + group.second.size());
    std::merge(old.begin(), old.end(), group.second.begin(), group.second.end(),
               std::back_inserter(combined), [](const Run& a, const Run& b) {
                 return a.seq < b.seq || (a.seq == b.seq && a.first < b.first);
               });
    size_t kept = 0;
    for (const Run run : combined) {
      if (kept != 0 && combined[kept - 1].seq == run.seq &&
          uint64_t{run.first} <= uint64_t{combined[kept - 1].last} + 1) {
        combined[kept - 1].last = std::max(combined[kept - 1].last, run.last);
      } else {
        combined[kept++] = run;
      }
    }
    combined.resize(kept);
    old = std::move(combined);
    added_entries += count_entries(old) - old_entries;
    num_groups_ += count_groups(old);
    num_runs_ += old.size();
    memory_usage_ += old.capacity() * sizeof(Run);
  }
  min_sequence_ = std::min(min_sequence_, minimum);
  if (added_entries != 0) {
    last_change_single_insert_ = false;
    num_entries_.fetch_add(added_entries, std::memory_order_release);
    generation_.fetch_add(1, std::memory_order_release);
  }
  return Status::OK();
}

uint64_t GDCTDeleteMemTable::ApproximateNumEntries(
    const Slice& start_ikey, const Slice& end_ikey) const {
  if (comparator_.Compare(start_ikey, end_ikey) >= 0) {
    return 0;
  }
  std::shared_lock<std::shared_mutex> lock(mutex_);
  uint64_t count = 0;
  std::array<char, kDeltaBinaryKeySize + 8> encoded;
  for (const auto& group : groups_) {
    std::memcpy(encoded.data(), group.first.prefix.data(),
                group.first.prefix.size());
    for (size_t i = 0; i < sizeof(group.first.eventseq); ++i) {
      encoded[kDeltaBinaryKeyUdseqOffset + i] = static_cast<char>(
          group.first.eventseq >> (8 * (sizeof(group.first.eventseq) - i - 1)));
    }
    for (const Run& run : group.second) {
      EncodeFixed64(encoded.data() + kDeltaBinaryKeySize,
                    PackSequenceAndType(run.seq, kTypeDeletion));
      const auto compare_at = [&](uint32_t offset, const Slice& target) {
        for (size_t i = 0; i < sizeof(offset); ++i) {
          encoded[kDeltaBinaryKeyOffsetOffset + i] =
              static_cast<char>(offset >> (8 * (sizeof(offset) - i - 1)));
        }
        return comparator_.Compare(Slice(encoded.data(), encoded.size()),
                                   target);
      };
      if (compare_at(run.first, end_ikey) >= 0 ||
          compare_at(run.last, start_ikey) < 0) {
        continue;
      }
      const auto lower_bound_offset = [&](const Slice& target) {
        uint64_t low = run.first;
        // Use 64 bits so a run ending at UINT32_MAX has a valid exclusive end.
        uint64_t high = static_cast<uint64_t>(run.last) + 1;
        while (low < high) {
          const uint64_t mid = low + (high - low) / 2;
          if (compare_at(static_cast<uint32_t>(mid), target) < 0) {
            low = mid + 1;
          } else {
            high = mid;
          }
        }
        return low;
      };
      const uint64_t first = compare_at(run.first, start_ikey) >= 0
                                 ? run.first
                                 : lower_bound_offset(start_ikey);
      const uint64_t limit = compare_at(run.last, end_ikey) < 0
                                 ? static_cast<uint64_t>(run.last) + 1
                                 : lower_bound_offset(end_ikey);
      count += limit - first;
    }
  }
  return count;
}

class GDCTDeleteMemTableIterator final : public InternalIterator {
 public:
  GDCTDeleteMemTableIterator(const GDCTDeleteMemTable* table,
                             const ReadOptions& read_options)
      : table_(table),
        lower_bound_(read_options.iterate_lower_bound),
        upper_bound_(read_options.iterate_upper_bound) {}

  ~GDCTDeleteMemTableIterator() override {
    std::unique_lock<std::shared_mutex> lock(table_->mutex_);
    table_->iterator_min_sequences_.erase(this);
  }

  bool Valid() const override { return !heap_.empty(); }

  void SeekToFirst() override {
    Refresh();
    reverse_ = false;
    PositionAtEnd();
  }

  void SeekToLast() override {
    Refresh();
    reverse_ = true;
    PositionAtEnd();
  }

  void Seek(const Slice& target) override {
    const std::string saved_target = target.ToString();
    Refresh();
    reverse_ = false;
    Position(saved_target);
  }

  void SeekForPrev(const Slice& target) override {
    const std::string saved_target = target.ToString();
    Refresh();
    reverse_ = true;
    Position(saved_target);
  }

  void Next() override {
    assert(Valid());
    if (reverse_) {
      const std::string target = key().ToString();
      reverse_ = false;
      Position(target);
    }
    Advance();
  }

  void Prev() override {
    assert(Valid());
    if (!reverse_) {
      const std::string target = key().ToString();
      reverse_ = true;
      Position(target);
    }
    Advance();
  }

  Slice key() const override {
    assert(Valid());
    return Slice(key_.data(), key_.size());
  }

  Slice value() const override {
    assert(Valid());
    return Slice();
  }

  Status status() const override { return Status::OK(); }
  bool IsKeyPinned() const override { return false; }
  bool IsValuePinned() const override { return true; }

 private:
  using GroupKey = GDCTDeleteMemTable::GroupKey;
  using Run = GDCTDeleteMemTable::Run;

  struct SnapshotGroup {
    GroupKey key;
    std::vector<Run> runs;
  };

  struct GroupCursor {
    size_t snapshot_index;
    SequenceNumber seq;
    size_t run_begin;
    size_t run_end;
    size_t run_index = 0;
    uint32_t offset = 0;
  };

  static void EncodeKey(const GroupKey& key, SequenceNumber seq,
                        uint32_t offset, char* dst) {
    std::memcpy(dst, key.prefix.data(), key.prefix.size());
    for (size_t i = 0; i < sizeof(offset); ++i) {
      dst[kDeltaBinaryKeyOffsetOffset + i] =
          static_cast<char>(offset >> (8 * (sizeof(offset) - i - 1)));
    }
    for (size_t i = 0; i < sizeof(key.eventseq); ++i) {
      dst[kDeltaBinaryKeyUdseqOffset + i] = static_cast<char>(
          key.eventseq >> (8 * (sizeof(key.eventseq) - i - 1)));
    }
    EncodeFixed64(dst + kDeltaBinaryKeySize,
                  PackSequenceAndType(seq, kTypeDeletion));
  }

  int CompareAt(const GroupCursor& group, uint32_t offset,
                const Slice& target) const {
    std::array<char, kDeltaBinaryKeySize + 8> encoded;
    EncodeKey(snapshots_[group.snapshot_index].key, group.seq, offset,
              encoded.data());
    return table_->comparator_.Compare(Slice(encoded.data(), encoded.size()),
                                       target);
  }

  // Compare cursors in bytewise user-key order, then descending sequence.
  // Offset precedes eventseq in the actual key, unlike the storage grouping.
  int CompareGroups(size_t lhs, size_t rhs) const {
    const auto& a = groups_[lhs];
    const auto& b = groups_[rhs];
    const auto& a_key = snapshots_[a.snapshot_index].key;
    const auto& b_key = snapshots_[b.snapshot_index].key;
    if (a_key.prefix != b_key.prefix) {
      return a_key.prefix < b_key.prefix ? -1 : 1;
    }
    if (a.offset != b.offset) {
      return a.offset < b.offset ? -1 : 1;
    }
    if (a_key.eventseq != b_key.eventseq) {
      return a_key.eventseq < b_key.eventseq ? -1 : 1;
    }
    if (a.seq != b.seq) {
      return a.seq > b.seq ? -1 : 1;
    }
    return 0;
  }

  bool HeapLess(size_t lhs, size_t rhs) const {
    const int cmp = CompareGroups(lhs, rhs);
    return reverse_ ? cmp < 0 : cmp > 0;
  }

  void Refresh() {
    heap_.clear();
    groups_.clear();
    snapshots_.clear();
    {
      std::unique_lock<std::shared_mutex> lock(table_->mutex_);
      table_->iterator_min_sequences_[this] = table_->min_sequence_;
      if (lower_bound_ == nullptr && upper_bound_ == nullptr) {
        groups_.reserve(table_->num_groups_);
        snapshots_.reserve(table_->groups_.size());
      }
      // Group ordering starts with the complete db/table/CU namespace. A
      // short bytewise bound is extended with zeros to its smallest possible
      // namespace. Longer bounds retain the boundary namespace so that no
      // offset or eventseq inside it can be lost.
      GroupKey lower{}, upper{};
      if (lower_bound_ != nullptr && !lower_bound_->empty()) {
        std::memcpy(lower.prefix.data(), lower_bound_->data(),
                    std::min(lower.prefix.size(), lower_bound_->size()));
      }
      if (upper_bound_ != nullptr && !upper_bound_->empty()) {
        std::memcpy(upper.prefix.data(), upper_bound_->data(),
                    std::min(upper.prefix.size(), upper_bound_->size()));
      }
      const bool include_upper_namespace =
          upper_bound_ != nullptr && upper_bound_->size() > upper.prefix.size();
      auto group = lower_bound_ == nullptr
                       ? table_->groups_.begin()
                       : table_->groups_.lower_bound(lower);
      for (; group != table_->groups_.end(); ++group) {
        if (upper_bound_ != nullptr &&
            (include_upper_namespace ? upper.prefix < group->first.prefix
                                     : !(group->first.prefix < upper.prefix))) {
          break;
        }
        snapshots_.push_back(SnapshotGroup{group->first, group->second});
      }
    }
    // Copy each physical bucket once, then represent each sequence's slice
    // with indices. Frequent small flushes no longer allocate one vector per
    // deletion sequence when a reader creates or reseeks an iterator.
    for (size_t i = 0; i < snapshots_.size(); ++i) {
      const auto& runs = snapshots_[i].runs;
      auto first = runs.begin();
      while (first != runs.end()) {
        auto last = std::upper_bound(
            first, runs.end(), first->seq,
            [](SequenceNumber seq, const Run& run) { return seq < run.seq; });
        groups_.push_back(GroupCursor{
            i, first->seq, static_cast<size_t>(first - runs.begin()),
            static_cast<size_t>(last - runs.begin()), 0, 0});
        first = last;
      }
    }
  }

  void FinishPosition() {
    std::make_heap(heap_.begin(), heap_.end(),
                   [this](size_t a, size_t b) { return HeapLess(a, b); });
    UpdateKey();
  }

  void PositionAtEnd() {
    heap_.clear();
    for (size_t i = 0; i < groups_.size(); ++i) {
      auto& group = groups_[i];
      const auto& runs = snapshots_[group.snapshot_index].runs;
      assert(group.run_begin < group.run_end);
      group.run_index = reverse_ ? group.run_end - 1 : group.run_begin;
      group.offset =
          reverse_ ? runs[group.run_index].last : runs[group.run_index].first;
      heap_.push_back(i);
    }
    FinishPosition();
  }

  void Position(const Slice& target) {
    heap_.clear();
    for (size_t i = 0; i < groups_.size(); ++i) {
      auto& group = groups_[i];
      const auto& runs = snapshots_[group.snapshot_index].runs;
      const auto first = runs.begin() + group.run_begin;
      const auto last = runs.begin() + group.run_end;
      auto run = last;
      if (!reverse_) {
        run = std::lower_bound(
            first, last, target,
            [this, &group](const Run& candidate, const Slice& key) {
              return CompareAt(group, candidate.last, key) < 0;
            });
        if (run == last) {
          continue;
        }
      } else {
        run = std::upper_bound(
            first, last, target,
            [this, &group](const Slice& key, const Run& candidate) {
              return CompareAt(group, candidate.first, key) > 0;
            });
        if (run == first) {
          continue;
        }
        --run;
      }
      group.run_index = static_cast<size_t>(run - runs.begin());
      // Use a wide upper bound so a run ending at UINT32_MAX cannot wrap.
      uint64_t low = run->first;
      uint64_t high = static_cast<uint64_t>(run->last) + 1;
      while (low < high) {
        const uint64_t mid = low + (high - low) / 2;
        const int cmp = CompareAt(group, static_cast<uint32_t>(mid), target);
        if (reverse_ ? cmp <= 0 : cmp < 0) {
          low = mid + 1;
        } else {
          high = mid;
        }
      }
      assert(reverse_ ? low > run->first : low <= run->last);
      group.offset = static_cast<uint32_t>(reverse_ ? low - 1 : low);
      heap_.push_back(i);
    }
    FinishPosition();
  }

  void Advance() {
    auto cmp = [this](size_t a, size_t b) { return HeapLess(a, b); };
    std::pop_heap(heap_.begin(), heap_.end(), cmp);
    const size_t index = heap_.back();
    heap_.pop_back();
    auto& group = groups_[index];
    const auto& runs = snapshots_[group.snapshot_index].runs;
    const auto& run = runs[group.run_index];
    bool has_more = true;
    if (!reverse_) {
      if (group.offset != run.last) {
        ++group.offset;
      } else if (group.run_index + 1 < group.run_end) {
        group.offset = runs[++group.run_index].first;
      } else {
        has_more = false;
      }
    } else {
      if (group.offset != run.first) {
        --group.offset;
      } else if (group.run_index != group.run_begin) {
        group.offset = runs[--group.run_index].last;
      } else {
        has_more = false;
      }
    }
    if (has_more) {
      heap_.push_back(index);
      std::push_heap(heap_.begin(), heap_.end(), cmp);
    }
    UpdateKey();
  }

  void UpdateKey() {
    if (Valid()) {
      const auto& group = groups_[heap_.front()];
      EncodeKey(snapshots_[group.snapshot_index].key, group.seq, group.offset,
                key_.data());
    }
  }

  const GDCTDeleteMemTable* table_;
  const Slice* lower_bound_;
  const Slice* upper_bound_;
  std::vector<SnapshotGroup> snapshots_;
  std::vector<GroupCursor> groups_;
  std::vector<size_t> heap_;
  std::array<char, kDeltaBinaryKeySize + 8> key_;
  bool reverse_ = false;
};

InternalIterator* GDCTDeleteMemTable::NewIterator(Arena* arena) const {
  return NewIterator(ReadOptions(), arena);
}

InternalIterator* GDCTDeleteMemTable::NewIterator(
    const ReadOptions& read_options, Arena* arena) const {
  assert(arena != nullptr);
  void* storage = arena->AllocateAligned(sizeof(GDCTDeleteMemTableIterator));
  return new (storage) GDCTDeleteMemTableIterator(this, read_options);
}

}  // namespace ROCKSDB_NAMESPACE
