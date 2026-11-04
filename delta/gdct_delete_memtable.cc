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
#include "test_util/sync_point.h"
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
  auto& runs = inserted.first->second.runs;
  const auto old_minimum = runs.empty() ? kMaxSequenceNumber : runs.front().seq;
  auto next = std::lower_bound(
      runs.begin(), runs.end(), offset, [seq](const Run& run, uint32_t value) {
        return run.seq < seq || (run.seq == seq && run.last < value);
      });
  const bool same_next_seq = next != runs.end() && next->seq == seq;
  const bool same_previous_seq = next != runs.begin() && (next - 1)->seq == seq;
  if (same_next_seq && next->first <= offset) {
    return false;
  }
  PreserveGroup(key, &inserted.first->second);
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
  UpdateGroupMinimum(old_minimum, runs.front().seq);
  Change change;
  std::memcpy(change.first.data(), user_key.data(), user_key.size());
  EncodeFixed64(change.first.data() + kDeltaBinaryKeySize,
                PackSequenceAndType(seq, kTypeDeletion));
  change.last = change.first;
  change.insertion_only = true;
  min_sequence_ = std::min(min_sequence_, seq);
  max_sequence_.store(
      std::max(max_sequence_.load(std::memory_order_relaxed), seq),
      std::memory_order_release);
  num_entries_.fetch_add(1, std::memory_order_release);
  RecordChange(&change);
  return true;
}

bool GDCTDeleteMemTable::Contains(const Slice& user_key,
                                  SequenceNumber seq) const {
  assert(user_key.size() == kDeltaBinaryKeySize);
  if (seq > max_sequence_.load(std::memory_order_acquire) ||
      NumEntries() == 0) {
    return false;
  }
  const GroupKey key = MakeGroupKey(user_key);
  const uint32_t offset =
      DecodeDeltaBigEndian32(user_key.data() + kDeltaBinaryKeyOffsetOffset);
  std::shared_lock<std::shared_mutex> lock(mutex_);
  auto it = groups_.find(key);
  return it != groups_.end() && HasOffset(it->second.runs, seq, offset);
}

GDCTDeleteMemTable::Sequences GDCTDeleteMemTable::GetSequences(
    const Slice& user_key, SequenceNumber max_seq) const {
  assert(user_key.size() == kDeltaBinaryKeySize);
  const GroupKey key = MakeGroupKey(user_key);
  const uint32_t offset =
      DecodeDeltaBigEndian32(user_key.data() + kDeltaBinaryKeyOffsetOffset);
  Sequences result;
  if (NumEntries() == 0) return result;
  std::shared_lock<std::shared_mutex> lock(mutex_);
  auto group = groups_.find(key);
  if (group == groups_.end()) {
    return result;
  }
  const auto& runs = group->second.runs;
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
  return memory_usage_ + history_memory_usage_;
}

uint64_t GDCTDeleteMemTable::NumEntries() const {
  return num_entries_.load(std::memory_order_acquire);
}

bool GDCTDeleteMemTable::CanSkipRefresh(uint64_t generation,
                                        const Slice& current, bool reverse,
                                        uint64_t* refreshed_generation,
                                        const Slice* lower_bound,
                                        const Slice* upper_bound) const {
  std::shared_lock<std::shared_mutex> lock(mutex_);
  const uint64_t latest = generation_.load(std::memory_order_relaxed);
  if (generation >= latest || latest - generation > kChangeHistorySize) {
    return false;
  }
  for (uint64_t index = generation; index < latest; ++index) {
    const auto& change = changes_[index % kChangeHistorySize];
    if (!change.insertion_only) return false;
    const Slice first(change.first.data(), change.first.size());
    const Slice last(change.last.data(), change.last.size());
    if ((lower_bound && ExtractUserKey(last).compare(*lower_bound) < 0) ||
        (upper_bound && ExtractUserKey(first).compare(*upper_bound) >= 0)) {
      continue;
    }
    const int order = comparator_.Compare(reverse ? first : last, current);
    if (reverse ? order <= 0 : order >= 0) return false;
  }
  *refreshed_generation = latest;
  return true;
}

void GDCTDeleteMemTable::RecordChange(const Change* change) {
  const auto generation = generation_.load(std::memory_order_relaxed);
  auto& slot = changes_[generation % kChangeHistorySize];
  if (change)
    slot = *change;
  else
    slot.insertion_only = false;
  generation_.store(generation + 1, std::memory_order_release);
}

GDCTDeleteMemTable::Change GDCTDeleteMemTable::GroupBounds(
    const Groups& groups) {
  assert(!groups.empty());
  Change change;
  // Full bucket endpoints are conservative even when event sequences order
  // differently from the tree's bucket/event grouping.
  const auto endpoint = [](const GroupKey& key, bool last, ChangeKey* output) {
    std::memcpy(output->data(), key.prefix.data(), key.prefix.size());
    const uint32_t offset = (key.offset_bucket << 8) | (last ? 255 : 0);
    for (unsigned i = 0; i < 4; ++i) {
      (*output)[16 + i] = static_cast<char>(offset >> (24 - i * 8));
    }
    std::memset(output->data() + 20, last ? 255 : 0, 8);
    EncodeFixed64(
        output->data() + kDeltaBinaryKeySize,
        PackSequenceAndType(last ? 0 : kMaxSequenceNumber, kTypeDeletion));
  };
  endpoint(groups.begin()->first, false, &change.first);
  endpoint(groups.rbegin()->first, true, &change.last);
  change.insertion_only = true;
  return change;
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
  for (const auto& reader : iterator_snapshots_) {
    minimum = std::min(minimum, reader.second);
  }
  return minimum;
}

void GDCTDeleteMemTable::PreserveGroup(const GroupKey& key, Group* group) {
  if (iterator_snapshots_.empty()) return;
  const uint64_t newest_reader = iterator_snapshots_.rbegin()->first;
  if (group->preserved_epoch >= newest_reader) return;
  group->preserved_epoch = snapshot_epoch_;
  auto inserted = history_.try_emplace(key);
  auto& versions = inserted.first->second;
  if (!versions.empty() && versions.back().epoch >= newest_reader) return;
  if (inserted.second) {
    history_memory_usage_ +=
        sizeof(GroupHistory::value_type) + 4 * sizeof(void*);
  }
  // A long-lived reader must not retain every intervening version generated
  // by short-lived readers. Keep only intervals containing an active epoch.
  uint64_t previous_epoch = 0;
  for (auto version = versions.begin(); version != versions.end();) {
    const auto reader = iterator_snapshots_.upper_bound(previous_epoch);
    previous_epoch = version->epoch;
    auto candidate = version++;
    if (reader == iterator_snapshots_.end() ||
        reader->first > candidate->epoch) {
      EraseHistoryVersion(&versions, candidate);
    }
  }
  // Use the monotonic epoch counter here even if the newest reader has just
  // disappeared, preserving the ordering required by TrimHistory().
  history_order_.emplace_back(snapshot_epoch_, key);
  versions.push_back(HistoricalGroup{snapshot_epoch_, group->runs,
                                     std::prev(history_order_.end())});
  history_memory_usage_ += sizeof(HistoricalGroup) + 2 * sizeof(void*) +
                           sizeof(HistoryOrder::value_type) +
                           2 * sizeof(void*) +
                           versions.back().runs.capacity() * sizeof(Run);
}

void GDCTDeleteMemTable::EraseHistoryVersion(
    std::list<HistoricalGroup>* versions,
    std::list<HistoricalGroup>::iterator version) const {
  history_memory_usage_ -= sizeof(HistoricalGroup) + 2 * sizeof(void*) +
                           sizeof(HistoryOrder::value_type) +
                           2 * sizeof(void*) +
                           version->runs.capacity() * sizeof(Run);
  history_order_.erase(version->order);
  versions->erase(version);
}

void GDCTDeleteMemTable::TrimHistory(GroupHistory* retired,
                                     HistoryOrder* retired_order) const {
  if (!history_order_.empty() &&
      (iterator_snapshots_.empty() ||
       history_order_.back().first < iterator_snapshots_.begin()->first)) {
    // Releasing the last old view can retire a large index. Detach it in
    // constant time so its allocations are freed outside the writer lock.
    retired->swap(history_);
    retired_order->swap(history_order_);
    history_memory_usage_ = 0;
    return;
  }
  while (!history_order_.empty() &&
         (iterator_snapshots_.empty() ||
          history_order_.front().first < iterator_snapshots_.begin()->first)) {
    auto found = history_.find(history_order_.front().second);
    assert(found != history_.end());
    auto& versions = found->second;
    assert(versions.front().epoch == history_order_.front().first);
    EraseHistoryVersion(&versions, versions.begin());
    if (versions.empty()) {
      history_memory_usage_ -=
          sizeof(GroupHistory::value_type) + 4 * sizeof(void*);
      history_.erase(found);
    }
  }
}

void GDCTDeleteMemTable::EncodeTo(std::string* dst) const {
  std::shared_lock<std::shared_mutex> lock(mutex_);
  EncodeGroups(groups_, dst);
}

bool GDCTDeleteMemTable::EncodeBatch(const std::vector<Slice>& keys,
                                     std::string* dst) {
  GDCTDeleteBuilder builder;
  for (const auto& key : keys) {
    if (!builder.Add(key, 0)) return false;
  }
  builder.EncodeTo(dst);
  return true;
}

bool GDCTDeleteBuilder::Add(const Slice& key, SequenceNumber sequence) {
  using Run = GDCTDeleteMemTable::Run;
  auto& runs = groups_[GDCTDeleteMemTable::MakeGroupKey(key)].runs;
  const uint32_t offset =
      DecodeDeltaBigEndian32(key.data() + kDeltaBinaryKeyOffsetOffset);
  auto next = std::lower_bound(
      runs.begin(), runs.end(), offset,
      [sequence](const Run& run, uint32_t value) {
        return run.seq < sequence || (run.seq == sequence && run.last < value);
      });
  if (next != runs.end() && next->seq == sequence && next->first <= offset) {
    return false;
  }
  const bool joins_previous = next != runs.begin() &&
                              (next - 1)->seq == sequence && offset != 0 &&
                              (next - 1)->last == offset - 1;
  const bool joins_next = next != runs.end() && next->seq == sequence &&
                          uint64_t{next->first} == uint64_t{offset} + 1;
  if (joins_previous && joins_next) {
    (next - 1)->last = next->last;
    runs.erase(next);
  } else if (joins_previous) {
    (next - 1)->last = offset;
  } else if (joins_next) {
    next->first = offset;
  } else {
    runs.insert(next, Run{sequence, offset, offset});
  }
  ++count_;
  return true;
}

void GDCTDeleteMemTable::EncodeGroups(const Groups& groups, std::string* dst) {
  dst->append("GDCTEX01", 8);
  PutVarint64(dst, groups.size());
  for (const auto& group : groups) {
    dst->append(reinterpret_cast<const char*>(group.first.prefix.data()), 16);
    PutVarint64(dst, group.first.eventseq);
    PutVarint32(dst, group.first.offset_bucket);
    PutVarint64(dst, group.second.runs.size());
    SequenceNumber previous_seq = 0;
    for (const auto& run : group.second.runs) {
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
      for (const auto& run : group.second.runs) {
        if (select(prefix, run.seq)) {
          selected[group.first].runs.push_back(run);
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
  uint64_t erased_count = 0;
  const auto accounting = [](const std::vector<Run>& runs) {
    std::pair<uint64_t, uint64_t> result{0, 0};
    for (size_t i = 0; i < runs.size(); ++i) {
      result.first += uint64_t{runs[i].last} - runs[i].first + 1;
      if (i == 0 || runs[i].seq != runs[i - 1].seq) ++result.second;
    }
    return result;
  };
  for (const auto& group : erased) {
    auto existing = groups_.find(group.first);
    if (existing == groups_.end()) continue;
    std::vector<Run> remaining;
    const auto& removed = group.second.runs;
    size_t first_candidate = 0;
    for (const auto& run : existing->second.runs) {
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
    const auto before = accounting(existing->second.runs);
    const auto after = accounting(remaining);
    if (before.first == after.first) continue;
    erased_count += before.first - after.first;
    num_groups_ = num_groups_ - before.second + after.second;
    num_runs_ = num_runs_ - existing->second.runs.size() + remaining.size();
    memory_usage_ -= existing->second.runs.capacity() * sizeof(Run);
    UpdateGroupMinimum(
        existing->second.runs.front().seq,
        remaining.empty() ? kMaxSequenceNumber : remaining.front().seq);
    PreserveGroup(existing->first, &existing->second);
    if (remaining.empty()) {
      memory_usage_ -= sizeof(Groups::value_type) + 4 * sizeof(void*);
      groups_.erase(existing);
    } else {
      memory_usage_ += remaining.capacity() * sizeof(Run);
      existing->second.runs.swap(remaining);
    }
  }
  min_sequence_ =
      group_minima_.empty() ? kMaxSequenceNumber : group_minima_.begin()->first;
  if (erased_count != 0) {
    num_entries_.fetch_sub(erased_count, std::memory_order_release);
    RecordChange(nullptr);
  }
  return Status::OK();
}

void GDCTDeleteMemTable::UpdateGroupMinimum(SequenceNumber before,
                                            SequenceNumber after) {
  if (before == after) return;
  constexpr size_t node_bytes =
      sizeof(decltype(group_minima_)::value_type) + 4 * sizeof(void*);
  // kMaxSequenceNumber also represents an absent group; a group containing
  // only that sequence cannot lower the minimum, so needs no index entry.
  if (before != kMaxSequenceNumber) {
    auto it = group_minima_.find(before);
    assert(it != group_minima_.end());
    if (--it->second == 0) {
      group_minima_.erase(it);
      memory_usage_ -= node_bytes;
    }
  }
  if (after != kMaxSequenceNumber) {
    auto inserted = group_minima_.try_emplace(after, 0);
    if (inserted.second) memory_usage_ += node_bytes;
    ++inserted.first->second;
  }
}

Status GDCTDeleteMemTable::Decode(const Slice& encoded, Groups* groups,
                                  SequenceNumber* min_sequence,
                                  uint64_t* batch_count) {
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
  uint64_t logical_count = 0;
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
      if (batch_count != nullptr && run.seq != 0) {
        return Status::Corruption("nonzero GDCT batch sequence placeholder");
      }
      logical_count += length + 1;
      minimum = std::min(minimum, run.seq);
      if (groups != nullptr) {
        runs.push_back(run);
      }
      previous = run;
    }
    if (groups != nullptr) {
      groups->emplace(key, Group{std::move(runs), 0});
    }
    previous_key = key;
  }
  if (!input.empty()) {
    return Status::Corruption("trailing exact GDCT bytes");
  }
  if (min_sequence != nullptr) {
    *min_sequence = minimum;
  }
  if (batch_count != nullptr) *batch_count = logical_count;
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
  uint64_t count = 0;
  Status status = Decode(encoded, nullptr, nullptr, &count);
  if (!status.ok()) return status;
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
    for (auto& run : group.second.runs) {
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
      for (const auto& run : group.second.runs) {
        const auto& old = existing->second.runs;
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
    if (!group.second.runs.empty()) {
      max_sequence_.store(
          std::max(max_sequence_.load(std::memory_order_relaxed),
                   group.second.runs.back().seq),
          std::memory_order_release);
    }
    auto inserted = groups_.try_emplace(group.first);
    auto& old = inserted.first->second.runs;
    PreserveGroup(group.first, &inserted.first->second);
    if (inserted.second) {
      memory_usage_ += sizeof(Groups::value_type) + 4 * sizeof(void*);
    }
    const uint64_t old_entries = count_entries(old);
    const auto old_minimum = old.empty() ? kMaxSequenceNumber : old.front().seq;
    num_groups_ -= count_groups(old);
    num_runs_ -= old.size();
    memory_usage_ -= old.capacity() * sizeof(Run);
    std::vector<Run> combined;
    combined.reserve(old.size() + group.second.runs.size());
    std::merge(old.begin(), old.end(), group.second.runs.begin(),
               group.second.runs.end(), std::back_inserter(combined),
               [](const Run& a, const Run& b) {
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
    UpdateGroupMinimum(old_minimum, old.front().seq);
    added_entries += count_entries(old) - old_entries;
    num_groups_ += count_groups(old);
    num_runs_ += old.size();
    memory_usage_ += old.capacity() * sizeof(Run);
  }
  min_sequence_ = std::min(min_sequence_, minimum);
  if (added_entries != 0) {
    const Change change = GroupBounds(decoded);
    num_entries_.fetch_add(added_entries, std::memory_order_release);
    RecordChange(&change);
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
    for (const Run& run : group.second.runs) {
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
    GDCTDeleteMemTable::GroupHistory retired;
    GDCTDeleteMemTable::HistoryOrder retired_order;
    std::unique_lock<std::shared_mutex> lock(table_->mutex_);
    table_->iterator_snapshots_.erase(epoch_);
    table_->TrimHistory(&retired, &retired_order);
  }

  bool Valid() const override { return !heap_.empty(); }

  void SeekToFirst() override {
    Refresh();
    reverse_ = false;
    if (LoadBucket(nullptr, false)) PositionAtEnd();
  }

  void SeekToLast() override {
    Refresh();
    reverse_ = true;
    if (LoadBucket(nullptr, false)) PositionAtEnd();
  }

  void Seek(const Slice& target) override {
    const std::string saved_target = target.ToString();
    Refresh();
    reverse_ = false;
    SeekInView(saved_target);
  }

  void SeekForPrev(const Slice& target) override {
    const std::string saved_target = target.ToString();
    Refresh();
    reverse_ = true;
    SeekInView(saved_target);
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
    GDCTDeleteMemTable::GroupHistory retired;
    GDCTDeleteMemTable::HistoryOrder retired_order;
    heap_.clear();
    groups_.clear();
    snapshots_.clear();
    // Bounds can change before a reseek. As before, retain the complete
    // boundary namespaces; the outer read iterator enforces exact bounds.
    lower_ = GroupKey{};
    upper_ = GroupKey{};
    has_lower_ = lower_bound_ != nullptr;
    has_upper_ = upper_bound_ != nullptr;
    if (has_lower_ && !lower_bound_->empty()) {
      std::memcpy(lower_.prefix.data(), lower_bound_->data(),
                  std::min(lower_.prefix.size(), lower_bound_->size()));
    }
    if (has_upper_ && !upper_bound_->empty()) {
      std::memcpy(upper_.prefix.data(), upper_bound_->data(),
                  std::min(upper_.prefix.size(), upper_bound_->size()));
    }
    include_upper_ = has_upper_ && upper_bound_->size() > upper_.prefix.size();
    std::unique_lock<std::shared_mutex> lock(table_->mutex_);
    table_->iterator_snapshots_.erase(epoch_);
    epoch_ = ++table_->snapshot_epoch_;
    assert(epoch_ != 0);
    table_->iterator_snapshots_.emplace(epoch_, table_->min_sequence_);
    table_->TrimHistory(&retired, &retired_order);
    has_view_ = !table_->groups_.empty();
    if (has_view_) {
      view_first_ = table_->groups_.begin()->first;
      view_first_.eventseq = 0;
      view_last_ = table_->groups_.rbegin()->first;
      view_last_.eventseq = std::numeric_limits<uint64_t>::max();
    }
  }

  static bool SameBucket(const GroupKey& a, const GroupKey& b) {
    return a.prefix == b.prefix && a.offset_bucket == b.offset_bucket;
  }

  bool InBounds(const GroupKey& key) const {
    return !(key < view_first_) && !(view_last_ < key) &&
           (!has_lower_ || !(key.prefix < lower_.prefix)) &&
           (!has_upper_ || (include_upper_ ? !(upper_.prefix < key.prefix)
                                           : key.prefix < upper_.prefix));
  }

  // Load one ordered (namespace, 256-offset) bucket. Event sequences and
  // deletion LSNs within it still need a merge heap, but unrelated CUs never
  // enter that heap. History supplies groups removed or changed after Seek.
  bool LoadBucket(const GroupKey* target, bool exclusive) {
    GroupKey search = target == nullptr ? GroupKey{} : *target;
    bool has_search = target != nullptr;
    heap_.clear();
    groups_.clear();
    snapshots_.clear();
    if (!has_view_) return false;
    for (;;) {
      search.eventseq =
          (reverse_ != exclusive) ? std::numeric_limits<uint64_t>::max() : 0;
      // Do not chase new buckets outside the original view or history kept
      // solely for older readers. This also bounds a scan under append load.
      if (!has_search ||
          (reverse_ ? view_last_ < search : search < view_first_)) {
        search = reverse_ ? view_last_ : view_first_;
        has_search = true;
        exclusive = false;
      }
      if (!reverse_ && has_lower_ && (!has_search || search < lower_)) {
        search = lower_;
        has_search = true;
        exclusive = false;
      } else if (reverse_ && has_upper_) {
        GroupKey limit = upper_;
        if (include_upper_) {
          limit.offset_bucket = std::numeric_limits<uint32_t>::max() >> 8;
          limit.eventseq = std::numeric_limits<uint64_t>::max();
        }
        if (!has_search || limit < search ||
            (!include_upper_ && !(search < limit))) {
          search = limit;
          has_search = true;
          exclusive = !include_upper_;
        }
      }
      {
        std::shared_lock<std::shared_mutex> lock(table_->mutex_);
        const auto candidate = [&](const auto& index) {
          if (!reverse_) {
            return !has_search ? index.begin()
                               : (exclusive ? index.upper_bound(search)
                                            : index.lower_bound(search));
          }
          auto it = !has_search ? index.end()
                                : (exclusive ? index.lower_bound(search)
                                             : index.upper_bound(search));
          return it == index.begin() ? index.end() : std::prev(it);
        };
        const auto live = candidate(table_->groups_);
        const auto old = candidate(table_->history_);
        if (live == table_->groups_.end() && old == table_->history_.end()) {
          return false;
        }
        if (old == table_->history_.end()) {
          bucket_ = live->first;
        } else if (live == table_->groups_.end()) {
          bucket_ = old->first;
        } else {
          const bool live_first = live->first < old->first;
          bucket_ =
              (reverse_ ? !live_first : live_first) ? live->first : old->first;
        }
        bucket_.eventseq = 0;
        if (!InBounds(bucket_)) return false;
        auto current = table_->groups_.lower_bound(bucket_);
        auto historical = table_->history_.lower_bound(bucket_);
        for (;;) {
          const bool has_current = current != table_->groups_.end() &&
                                   SameBucket(current->first, bucket_);
          const bool has_old = historical != table_->history_.end() &&
                               SameBucket(historical->first, bucket_);
          if (!has_current && !has_old) break;
          const GroupKey key =
              has_current && (!has_old || current->first < historical->first)
                  ? current->first
                  : historical->first;
          const std::vector<Run>* runs = nullptr;
          if (has_current && !(key < current->first)) {
            runs = &current->second.runs;
            ++current;
          }
          if (has_old && !(key < historical->first)) {
            for (const auto& version : historical->second) {
              if (version.epoch >= epoch_) {
                runs = &version.runs;
                break;
              }
            }
            ++historical;
          }
          if (runs != nullptr && !runs->empty()) {
            snapshots_.push_back(SnapshotGroup{key, *runs});
          }
        }
      }
      if (!snapshots_.empty()) break;
      // This bucket was inserted after our snapshot or only older readers
      // need its history. Continue without changing the captured view.
      search = bucket_;
      has_search = true;
      exclusive = true;
    }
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
    size_t copied_groups = snapshots_.size();
    TEST_SYNC_POINT_CALLBACK(
        "GDCTDeleteMemTableIterator::LoadBucket:CopiedGroups", &copied_groups);
    return true;
  }

  void SeekInView(const Slice& target) {
    const Slice user_key = ExtractUserKey(target);
    // Zero padding also handles Seek to a short db/table/CU prefix. Position
    // performs the exact internal-key comparison inside the selected bucket.
    std::array<char, kDeltaBinaryKeyOffsetOffset + sizeof(uint32_t)> bytes{};
    std::memcpy(bytes.data(), user_key.data(),
                std::min(bytes.size(), user_key.size()));
    GroupKey start{};
    std::memcpy(start.prefix.data(), bytes.data(), start.prefix.size());
    start.offset_bucket =
        DecodeDeltaBigEndian32(bytes.data() + kDeltaBinaryKeyOffsetOffset) >> 8;
    if (LoadBucket(&start, false)) {
      Position(target);
      if (!Valid() && LoadBucket(&bucket_, true)) PositionAtEnd();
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
    if (heap_.empty() && LoadBucket(&bucket_, true)) {
      PositionAtEnd();
    } else {
      UpdateKey();
    }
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
  uint64_t epoch_ = 0;
  GroupKey bucket_{};
  GroupKey lower_{};
  GroupKey upper_{};
  bool has_lower_ = false;
  bool has_upper_ = false;
  bool include_upper_ = false;
  bool has_view_ = false;
  GroupKey view_first_{};
  GroupKey view_last_{};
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

struct GDCTDeleteSequenceCursor::Impl {
  explicit Impl(const GDCTDeleteMemTable* table)
      : iter(table->NewIterator(&arena)) {}
  ~Impl() { iter->~InternalIterator(); }
  Arena arena;
  InternalIterator* iter;
  std::array<char, kDeltaBinaryKeySize> previous{};
  bool started = false;
  SequenceNumber maximum = 0;
  GDCTDeleteMemTable::Sequences sequences;
};

GDCTDeleteSequenceCursor::GDCTDeleteSequenceCursor(
    const GDCTDeleteMemTable* table)
    : impl_(new Impl(table)) {}
GDCTDeleteSequenceCursor::~GDCTDeleteSequenceCursor() = default;

const GDCTDeleteMemTable::Sequences& GDCTDeleteSequenceCursor::GetSequences(
    const Slice& user_key, SequenceNumber max_seq) {
  assert(user_key.size() == kDeltaBinaryKeySize);
  auto& s = *impl_;
  const Slice previous(s.previous.data(), s.previous.size());
  if (s.started && previous == user_key && s.maximum == max_seq)
    return s.sequences;
  s.sequences.clear();
  bool seek =
      !s.started || user_key.compare(previous) < 0 || s.maximum != max_seq;
  if (!seek && s.iter->Valid()) {
    const Slice at = ExtractUserKey(s.iter->key());
    // Sparse compaction input should skip distant buckets, not enumerate them.
    seek = at.compare(user_key) < 0 &&
           (std::memcmp(at.data(), user_key.data(), 16) != 0 ||
            (DecodeDeltaBigEndian32(at.data() + 16) >> 8) !=
                (DecodeDeltaBigEndian32(user_key.data() + 16) >> 8));
  }
  if (seek) {
    InternalKey target(user_key, max_seq, kValueTypeForSeek);
    s.iter->Seek(target.Encode());
  }
  while (s.iter->Valid()) {
    const Slice key = s.iter->key();
    const int compare = ExtractUserKey(key).compare(user_key);
    if (compare > 0) break;
    if (compare == 0 && GetInternalKeySeqno(key) <= max_seq)
      s.sequences.push_back(GetInternalKeySeqno(key));
    s.iter->Next();
  }
  std::memcpy(s.previous.data(), user_key.data(), s.previous.size());
  s.started = true;
  s.maximum = max_seq;
  return s.sequences;
}

std::unique_ptr<GDCTDeleteSequenceCursor>
GDCTDeleteMemTable::NewSequenceCursor() const {
  return std::make_unique<GDCTDeleteSequenceCursor>(this);
}

}  // namespace ROCKSDB_NAMESPACE
