// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
#pragma once

#include <algorithm>
#include <array>
#include <cassert>
#include <cstring>
#include <set>
#include <vector>

#include "db/snapshot_checker.h"
#include "rocksdb/memtablerep.h"
#include "table/internal_iterator.h"

namespace ROCKSDB_NAMESPACE {

inline bool DeltaConsumeVisibleInSnapshots(
    SequenceNumber sequence, const std::vector<SequenceNumber>& snapshots,
    const SnapshotChecker* checker) {
  return checker == nullptr ||
         std::all_of(snapshots.begin(), snapshots.end(), [&](SequenceNumber s) {
           return checker->CheckInSnapshot(sequence, s) ==
                  SnapshotCheckerResult::kInSnapshot;
         });
}

// A generic iterator cannot discover an unknown older version until after
// seeing its delete. Prove the complete immutable input terminal before
// granting deletion elision; pin the same frontier as the actual job.
inline bool DeltaJobAllStatesTerminal(InternalIterator* iter,
                                      const SnapshotChecker* checker,
                                      SequenceNumber frontier, Status* status) {
  if (!checker) return true;
  if (!checker->UseCustomJobSnapshot() ||
      !checker->HasStableTerminalKeyStates())
    return false;
  std::array<SequenceNumber, 64> cached;
  cached.fill(kMaxSequenceNumber + 1);
  bool terminal = true;
  for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
    ParsedInternalKey key;
    if (!ParseInternalKey(iter->key(), &key, false).ok() ||
        (key.type != kTypeValue && key.type != kTypeDeletion)) {
      terminal = false;
      break;
    }
    auto& slot = cached[key.sequence % cached.size()];
    if (slot != key.sequence) {
      if (checker->GetKeyState(key.sequence, frontier) !=
          KeyState::kCommittedAndInJobSnapshot) {
        terminal = false;
        break;
      }
      slot = key.sequence;
    }
  }
  *status = iter->status();
  iter->SeekToFirst();
  return terminal && status->ok();
}

inline bool DeltaConsumeAffine(const MemTableRep::ConsumeSpan&) { return false; }
inline bool DeltaConsumeAffine(const MemTableRep::ConsumeRun& run) { return run.affine; }
inline uint64_t DeltaConsumeEventAt(const MemTableRep::ConsumeSpan& span,
                                    uint32_t) {
  uint64_t event = 0;
  for (char byte : span.event) event = (event << 8) | uint8_t(byte);
  return event;
}
inline uint64_t DeltaConsumeEventAt(const MemTableRep::ConsumeRun& run,
                                    uint32_t offset) { return run.EventAt(offset); }
template <class Span>
inline bool SameDeltaConsumeIdentity(const Span& a, const Span& b) {
  return a.cu == b.cu && a.event == b.event &&
         DeltaConsumeAffine(a) == DeltaConsumeAffine(b);
}

// Fold only consecutive, identical exact ranges with the same committed
// deletion identity. Unlike frontier reclamation, this may retain a newer
// Delete while removing equivalent history not yet below oldest-LSN. Every
// retained snapshot must see both sequences identically. A different event,
// range, CSN, unknown state or snapshot stripe is a barrier; never jump over
// it to find another matching token. Puts and the source generation remain
// untouched. Input is already ordered by CU/event/descending sequence.
template <class Span>
inline uint64_t FoldEquivalentCommittedConsumeSpans(
    std::vector<Span>* spans,
    const std::vector<SequenceNumber>& snapshots, const SnapshotChecker* checker) {
  if (!checker) return 0;
  size_t write = 0;
  uint64_t removed = 0, previous_token = 0;
  bool token_cached = false;
  for (const auto span : *spans) {
    if (write != 0) {
      const auto& previous = (*spans)[write - 1];
      if (SameDeltaConsumeIdentity(previous, span) &&
          previous.first == span.first && previous.last == span.last &&
          previous.sequence > span.sequence && span.first <= span.last) {
        if (!token_cached) {
          previous_token =
              checker->GetStableDeletionVisibilityToken(previous.sequence);
          token_cached = true;
        }
        const uint64_t token =
            checker->GetStableDeletionVisibilityToken(span.sequence);
        if (token != 0 && token == previous_token &&
            std::all_of(snapshots.begin(), snapshots.end(), [&](auto snapshot) {
              const auto before =
                  checker->CheckInSnapshot(previous.sequence, snapshot);
              return before != SnapshotCheckerResult::kSnapshotReleased &&
                     before ==
                         checker->CheckInSnapshot(span.sequence, snapshot);
            })) {
          removed += uint64_t(span.last) - span.first + 1;
          continue;
        }
      }
    }
    (*spans)[write++] = span;
    token_cached = false;
  }
  spans->resize(write);
  return removed;
}

// Project an immutable job's terminal consume history to the upper envelope
// of exact (CU,event,offset,sequence) intervals. A later committed delete hides
// an earlier committed delete for every remaining reader. Unsafe histories
// remain verbatim. Nothing survives the job or mutates the source/WAL.
template <class Span>
inline uint64_t FoldDeltaConsumeHistory(
    std::vector<Span>* spans,
    const std::vector<SequenceNumber>& snapshots, const SnapshotChecker* checker,
    SequenceNumber frontier) {
  if (spans->size() < 2 ||
      (checker && (!checker->HasStableTerminalKeyStates() ||
                   !checker->UseCustomJobSnapshot())))
    return 0;
  // A GC job's synthetic snapshot is a retention frontier, not a reason to
  // disable projection. Fold only histories older than every retained
  // snapshot (including other jobs and native readers). Keep newer histories
  // verbatim, even if terminal at this job's own frontier.
  const SequenceNumber oldest_snapshot =
      snapshots.empty() ? kMaxSequenceNumber
                        : *std::min_element(snapshots.begin(), snapshots.end());
  auto order = [](const Span& a, const Span& b) {
    if (a.cu != b.cu) return a.cu < b.cu;
    if (DeltaConsumeAffine(a) != DeltaConsumeAffine(b))
      return DeltaConsumeAffine(a) < DeltaConsumeAffine(b);
    if (a.event != b.event) return a.event < b.event;
    if (a.sequence != b.sequence) return a.sequence > b.sequence;
    return a.first < b.first;
  };
  if (!std::is_sorted(spans->begin(), spans->end(), order))
    std::sort(spans->begin(), spans->end(), order);
  // A single consume generation commonly visits offsets monotonically.
  // With disjoint intervals there is no dominated history to fold. Retain
  // the source spans verbatim instead of allocating a sweep/event tree.
  bool disjoint = true;
  for (size_t begin = 0; begin < spans->size() && disjoint;) {
    size_t end = begin + 1;
    bool ascending = true, descending = true;
    while (end < spans->size() && SameDeltaConsumeIdentity((*spans)[end], (*spans)[begin])) {
      ascending &= (*spans)[end - 1].last < (*spans)[end].first;
      descending &= (*spans)[end].last < (*spans)[end - 1].first;
      ++end;
    }
    disjoint = ascending || descending;
    begin = end;
  }
  if (disjoint) return 0;
  uint64_t removed =
      FoldEquivalentCommittedConsumeSpans(spans, snapshots, checker);
  std::vector<Span> out;
  out.reserve(spans->size());
  struct Event {
    uint64_t offset;
    SequenceNumber sequence;
    bool enter;
  };
  for (size_t begin = 0; begin < spans->size();) {
    size_t end = begin + 1;
    while (end < spans->size() && SameDeltaConsumeIdentity((*spans)[end], (*spans)[begin]))
      ++end;
    if (end - begin == 1) {
      out.push_back((*spans)[begin]);
      begin = end;
      continue;
    }
    std::vector<Event> events;
    uint64_t before = 0, after = 0;
    for (size_t n = begin; n < end; ++n) {
      const auto& span = (*spans)[n];
      if (span.first > span.last || span.sequence >= oldest_snapshot ||
          !DeltaConsumeVisibleInSnapshots(span.sequence, snapshots, checker) ||
          (checker && checker->GetKeyState(span.sequence, frontier) !=
                          KeyState::kCommittedAndInJobSnapshot)) {
        out.push_back(span);
        continue;
      }
      before += uint64_t(span.last) - span.first + 1;
      events.push_back({span.first, span.sequence, true});
      events.push_back({uint64_t(span.last) + 1, span.sequence, false});
    }
    std::sort(events.begin(), events.end(), [](const Event& a, const Event& b) {
      return a.offset < b.offset;
    });
    std::multiset<SequenceNumber> active;
    uint64_t previous = 0;
    const size_t safe_begin = out.size();
    for (size_t n = 0; n < events.size();) {
      const uint64_t offset = events[n].offset;
      if (!active.empty() && previous < offset) {
        Span span = (*spans)[begin];
        span.sequence = *active.rbegin();
        span.first = static_cast<uint32_t>(previous);
        span.last = static_cast<uint32_t>(offset - 1);
        span.exact_coverage = false;
        if (out.size() > safe_begin && out.back().sequence == span.sequence &&
            uint64_t(out.back().last) + 1 == previous) {
          out.back().last = span.last;
        } else {
          out.push_back(span);
        }
        after += offset - previous;
      }
      while (n < events.size() && events[n].offset == offset) {
        if (events[n].enter) {
          active.insert(events[n].sequence);
        } else {
          auto it = active.find(events[n].sequence);
          assert(it != active.end());
          active.erase(it);
        }
        ++n;
      }
      previous = offset;
    }
    removed += before - after;
    begin = end;
  }
  std::sort(out.begin(), out.end(), order);
  spans->swap(out);
  return removed;
}

// Direct consume pages require disjoint native internal-key envelopes. Event
// order is after offset in a Delta key, not before it as in the RAM index.
// Interleaved events need an ordered point stream for their CU.
template <class Span>
inline bool OrderDeltaConsumeSpans(
    std::vector<Span>* spans,
    std::vector<std::array<char, 16>>* conflicts = nullptr) {
  auto compare = [](const Span& a, bool last, const Span& b) {
    const int cu = memcmp(a.cu.data(), b.cu.data(), a.cu.size());
    if (cu) return cu;
    const uint32_t offset = last ? a.last : a.first;
    if (offset != b.first) return offset < b.first ? -1 : 1;
    const uint64_t ae = DeltaConsumeEventAt(a, offset);
    const uint64_t be = DeltaConsumeEventAt(b, b.first);
    if (ae != be) return ae < be ? -1 : 1;
    if (a.sequence != b.sequence) return a.sequence > b.sequence ? -1 : 1;
    return 0;
  };
  std::sort(spans->begin(), spans->end(), [&](const auto& a, const auto& b) {
    return compare(a, false, b) < 0;
  });
  size_t write = 0;
  for (size_t begin = 0; begin < spans->size();) {
    size_t end = begin;
    bool ordered = true;
    do {
      const auto& span = (*spans)[end];
      ordered &= span.first <= span.last &&
                 (!DeltaConsumeAffine(span) ||
                  DeltaConsumeEventAt(span, span.first) <=
                      UINT64_MAX - (uint64_t(span.last) - span.first));
      if (end != begin) {
        const auto& previous = (*spans)[end - 1];
        ordered &= compare(previous, true, span) < 0 &&
                   (!(DeltaConsumeAffine(span) || DeltaConsumeAffine(previous)) ||
                    previous.last < span.first);
      }
      ++end;
    } while (end < spans->size() &&
             (*spans)[end].cu == (*spans)[begin].cu);
    if (ordered) {
      if (conflicts) {
        for (size_t i = begin; i < end; ++i) (*spans)[write++] = (*spans)[i];
      }
    } else if (conflicts) {
      conflicts->push_back((*spans)[begin].cu);
    } else {
      return false;
    }
    begin = end;
  }
  if (conflicts) spans->resize(write);
  return true;
}

}  // namespace ROCKSDB_NAMESPACE
