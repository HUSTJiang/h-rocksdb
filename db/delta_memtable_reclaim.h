// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
#pragma once

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstring>
#include <vector>

#include "db/delta_consume_projection.h"

namespace ROCKSDB_NAMESPACE {

inline bool DeltaConsumeSafeForReclaim(
    SequenceNumber consume,
    const std::vector<SequenceNumber>& snapshots, const SnapshotChecker* checker,
    SequenceNumber frontier) {
  // Mutable native memtables may already contain a writer's Delete before
  // its sequence is published. A reader starting after the job captured its
  // boundary must still find the older Value until that publication occurs.
  if (checker == nullptr && consume > frontier) return false;
  if ((!snapshots.empty() &&
       consume >= *std::min_element(snapshots.begin(), snapshots.end())) ||
      !DeltaConsumeVisibleInSnapshots(consume, snapshots, checker)) return false;
  return checker == nullptr ||
      (checker->UseCustomJobSnapshot() &&
       checker->HasStableTerminalKeyStates() &&
       checker->GetKeyState(consume, frontier) ==
           KeyState::kCommittedAndInJobSnapshot);
}

inline bool DeltaCanReclaimSequence(
    SequenceNumber consume, SequenceNumber data,
    const std::vector<SequenceNumber>& snapshots, const SnapshotChecker* checker,
    SequenceNumber frontier) {
  return consume > data &&
      DeltaConsumeSafeForReclaim(consume, snapshots, checker, frontier) &&
      (checker == nullptr || checker->GetKeyState(data, frontier) ==
                                   KeyState::kCommittedAndInJobSnapshot);
}

// A Delta flush already has the authoritative consume spans for all input
// memtables. A terminal consume older than every retained snapshot makes its
// covered values unobservable after materialization, even when a GC job holds
// its own synthetic snapshot. Newer consumes remain verbatim.
// Keep this filter local to one BuildTable call.
class DeltaMemtableReclaimFilter {
 public:
  using Run = MemTableRep::ConsumeRun;
  DeltaMemtableReclaimFilter(const std::vector<Run>* runs,
                             const std::vector<SequenceNumber>& snapshots,
                             const SnapshotChecker* snapshot_checker,
                             SequenceNumber job_snapshot,
                             bool bytewise_key_order)
      : snapshots_(snapshots),
        snapshot_checker_(snapshot_checker),
        bytewise_key_order_(bytewise_key_order) {
    if (runs == nullptr || runs->empty()) return;
    if (!snapshots.empty())
      oldest_snapshot_ = *std::min_element(snapshots.begin(), snapshots.end());
    if (snapshot_checker_ && (!snapshot_checker_->UseCustomJobSnapshot() ||
                              !snapshot_checker_->HasStableTerminalKeyStates()))
      return;
    frontier_ = snapshot_checker_ ? job_snapshot : kMaxSequenceNumber;
    for (const auto& run : *runs) {
      if (run.first > run.last || run.sequence >= oldest_snapshot_ ||
          !DeltaConsumeVisibleInSnapshots(run.sequence, snapshots_,
                                          snapshot_checker_) ||
          (snapshot_checker_ &&
           snapshot_checker_->GetKeyState(run.sequence, frontier_) !=
               KeyState::kCommittedAndInJobSnapshot))
        continue;
      safe_runs_.push_back(run);
      has_kind_[run.affine] = true;
    }
    // FlushJob passes spans in native key order after OrderDeltaConsumeSpans
    // validates their disjoint ranges. Keep that order for the DATA sweep;
    // build only the identity permutation needed by CanElide and fallback
    // lookups.
    identity_order_.resize(safe_runs_.size());
    for (size_t n = 0; n < safe_runs_.size(); ++n) identity_order_[n] = n;
    std::sort(
        identity_order_.begin(), identity_order_.end(),
        [&](size_t a, size_t b) { return Less(safe_runs_[a], safe_runs_[b]); });
    blocked_runs_.resize(safe_runs_.size(), false);
    enabled_ = !safe_runs_.empty();
  }
  bool enabled() const { return enabled_; }
  void MergeBlockedRuns(const DeltaMemtableReclaimFilter& other) {
    assert(blocked_runs_.size() == other.blocked_runs_.size());
    for (size_t i = 0; i < blocked_runs_.size(); ++i) {
      blocked_runs_[i] |= other.blocked_runs_[i];
    }
  }
  bool CanElide(const Run& run) const {
    // Freeze eligibility before the data channel: a later successful CSN
    // lookup must not erase a Delete after its Unknown Value was emitted.
    const auto safe =
        std::lower_bound(identity_order_.begin(), identity_order_.end(), run,
                         [&](size_t index, const Run& target) {
                           return Less(safe_runs_[index], target);
                         });
    if (safe == identity_order_.end() ||
        Identity(safe_runs_[*safe], run) != 0 ||
        safe_runs_[*safe].sequence != run.sequence ||
        safe_runs_[*safe].first != run.first ||
        safe_runs_[*safe].last != run.last || blocked_runs_[*safe])
      return false;
    return enabled_ && run.first <= run.last &&
           run.sequence < oldest_snapshot_ &&
           DeltaConsumeVisibleInSnapshots(run.sequence, snapshots_,
                                          snapshot_checker_) &&
           (!snapshot_checker_ ||
            snapshot_checker_->GetKeyState(run.sequence, frontier_) ==
                KeyState::kCommittedAndInJobSnapshot);
  }
  // Non-Value output may carry semantics not represented by the DATA filter.
  // Keep that CU's consumes without penalizing independent CUs in this job.
  void RetainNonValue(const Slice& key) {
    if (key.size() != 28) {
      std::fill(blocked_runs_.begin(), blocked_runs_.end(), true);
      return;
    }
    auto first = std::lower_bound(
        safe_runs_.begin(), safe_runs_.end(), key,
        [](const Run& run, const Slice& target) {
          return memcmp(run.cu.data(), target.data(), run.cu.size()) < 0;
        });
    for (; first != safe_runs_.end() &&
           memcmp(first->cu.data(), key.data(), first->cu.size()) == 0; ++first)
      blocked_runs_[size_t(first - safe_runs_.begin())] = true;
  }
  bool Drop(const Slice& key, SequenceNumber data_sequence) {
    if (!enabled_ || key.size() != 28) return false;
    if (!bytewise_key_order_) return DropByIdentity(key, data_sequence);
    if (has_last_key_ &&
        key.compare(Slice(last_key_.data(), last_key_.size())) < 0) {
      const auto candidate =
          std::lower_bound(safe_runs_.begin(), safe_runs_.end(), key,
                           [&](const Run& run, const Slice& target) {
                             return CompareBoundary(run, true, target) < 0;
                           });
      coverage_cursor_ = size_t(candidate - safe_runs_.begin());
    }
    memcpy(last_key_.data(), key.data(), key.size());
    has_last_key_ = true;

    while (coverage_cursor_ < safe_runs_.size() &&
           CompareBoundary(safe_runs_[coverage_cursor_], true, key) < 0) {
      ++coverage_cursor_;
      TEST_SYNC_POINT_CALLBACK(
          "DeltaMemtableReclaimFilter::CoverageIndexAdvance", nullptr);
    }
    for (size_t n = coverage_cursor_; n < safe_runs_.size(); ++n) {
      const auto& run = safe_runs_[n];
      if (CompareBoundary(run, false, key) > 0) break;
      if (CompareBoundary(run, true, key) < 0 || !Covers(run, key) ||
          run.sequence <= data_sequence)
        continue;
      if (snapshot_checker_ &&
          snapshot_checker_->GetKeyState(data_sequence, frontier_) !=
              KeyState::kCommittedAndInJobSnapshot) {
        blocked_runs_[n] = true;
        return false;
      }
      TEST_SYNC_POINT_CALLBACK("DeltaMemtableReclaimFilter::CoverageCandidate",
                               nullptr);
      TEST_SYNC_POINT_CALLBACK("BuildTable::DeltaMemtableReclaim", nullptr);
      return true;
    }
    return false;
  }

 private:
  bool DropByIdentity(const Slice& key, SequenceNumber data_sequence) {
    const uint32_t offset = Offset(key);
    Run lookup;
    memcpy(lookup.cu.data(), key.data(), 16);
    memcpy(lookup.event.data(), key.data() + 20, lookup.event.size());
    for (unsigned kind = 0; kind < 2; ++kind) {
      if (!has_kind_[kind]) continue;
      lookup.affine = kind != 0;
      if (lookup.affine) {
        const uint64_t label = lookup.EventAt(0) - offset;
        for (unsigned n = 0; n < 8; ++n)
          lookup.event[n] = char(label >> (56 - 8 * n));
      }
      const auto begin =
          std::lower_bound(identity_order_.begin(), identity_order_.end(),
                           lookup, [&](size_t index, const Run& target) {
                             return Identity(safe_runs_[index], target) < 0;
                           });
      for (auto run = begin; run != identity_order_.end() &&
                             Identity(safe_runs_[*run], lookup) == 0;
           ++run) {
        const auto& candidate = safe_runs_[*run];
        if (candidate.sequence <= data_sequence) break;
        if (offset < candidate.first || offset > candidate.last) continue;
        if (snapshot_checker_ &&
            snapshot_checker_->GetKeyState(data_sequence, frontier_) !=
                KeyState::kCommittedAndInJobSnapshot) {
          blocked_runs_[*run] = true;
          return false;
        }
        TEST_SYNC_POINT_CALLBACK("BuildTable::DeltaMemtableReclaim", nullptr);
        return true;
      }
    }
    return false;
  }
  static int Identity(const Run& a, const Run& b) {
    const int cu = memcmp(a.cu.data(), b.cu.data(), 16);
    if (cu) return cu;
    if (a.affine != b.affine) return a.affine ? 1 : -1;
    return memcmp(a.event.data(), b.event.data(), 8);
  }
  static bool Less(const Run& a, const Run& b) {
    const int order = Identity(a, b);
    if (order) return order < 0;
    if (a.sequence != b.sequence) return a.sequence > b.sequence;
    return a.first < b.first;
  }
  static uint32_t Offset(const Slice& key) {
    return (uint32_t(uint8_t(key[16])) << 24) |
           (uint32_t(uint8_t(key[17])) << 16) |
           (uint32_t(uint8_t(key[18])) << 8) | uint8_t(key[19]);
  }
  static int CompareBoundary(const Run& run, bool last, const Slice& key) {
    const int cu = memcmp(run.cu.data(), key.data(), run.cu.size());
    if (cu) return cu;
    const uint32_t run_offset = last ? run.last : run.first;
    const uint32_t key_offset = Offset(key);
    if (run_offset != key_offset) return run_offset < key_offset ? -1 : 1;
    char event[8];
    if (run.affine)
      run.EncodeEventAt(event, run_offset);
    else
      memcpy(event, run.event.data(), sizeof(event));
    return memcmp(event, key.data() + 20, sizeof(event));
  }
  static bool Covers(const Run& run, const Slice& key) {
    const uint32_t offset = Offset(key);
    if (offset < run.first || offset > run.last) return false;
    char event[8];
    if (run.affine)
      run.EncodeEventAt(event, offset);
    else
      memcpy(event, run.event.data(), sizeof(event));
    return memcmp(event, key.data() + 20, sizeof(event)) == 0;
  }
  const std::vector<SequenceNumber>& snapshots_;
  const SnapshotChecker* const snapshot_checker_;
  const bool bytewise_key_order_;
  SequenceNumber frontier_ = kMaxSequenceNumber;
  SequenceNumber oldest_snapshot_ = kMaxSequenceNumber;
  std::vector<Run> safe_runs_;
  // FlushJob validates these spans with OrderDeltaConsumeSpans before this
  // filter is built. Its non-overlapping native-key envelopes let the data
  // sweep advance this vector once instead of rescanning every event's full
  // consume history for every value. Identity lookup uses a sorted permutation
  // so the run vector itself needs only one additional size_t per safe span.
  std::vector<size_t> identity_order_;
  std::vector<uint8_t> blocked_runs_;
  size_t coverage_cursor_ = 0;
  std::array<char, 28> last_key_{};
  bool has_kind_[2] = {false, false};
  bool enabled_ = false, has_last_key_ = false;
};

}  // namespace ROCKSDB_NAMESPACE
