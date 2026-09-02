// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.

#include "db/epoch/prestage_buffer.h"

#include <algorithm>

namespace ROCKSDB_NAMESPACE {
namespace epoch {

namespace {
constexpr uint32_t kStickyShift = 4;  // EWMA alpha = 1/16
}  // namespace

std::shared_ptr<PrestageLatestIndex> PrestageBuffer::BuildIndex(
    uint64_t capacity, const std::vector<PrestageLatestIndex::Change>& changes,
    std::vector<PrestageLatestIndex::InsertFailure>* failures, Status* s) {
  auto index = std::make_shared<PrestageLatestIndex>(config_.hash_seed,
                                                     std::max<uint64_t>(64, capacity));
  *s = index->Apply(changes, failures);
  if (!s->ok()) {
    s->PermitUncheckedError();
    return nullptr;
  }
  if (failures != nullptr && !failures->empty()) {
    // Attributable failures: the caller decides (dirty marking vs. retry at
    // a higher tier). For fresh builds the caller retries.
    return nullptr;
  }
  return index;
}

bool PrestageBuffer::RebuildTo(uint64_t min_capacity) {
  // Rebuild from the canonical live-key image (docs section 4.3): a complete
  // new table plus a new empty collision directory, published in one step.
  // Grow in tiers until every key admits; give up after a bounded number of
  // attempts (the previous view stays published).
  std::vector<PrestageLatestIndex::Change> changes;
  changes.reserve(live_.size());
  for (const auto& item : live_) {
    changes.push_back(PrestageLatestIndex::Change{item.first, item.second});
  }
  uint64_t capacity = std::max(min_capacity, TierFor(live_.size()));
  for (int attempt = 0; attempt < 4; ++attempt) {
    Status s;
    std::vector<PrestageLatestIndex::InsertFailure> failures;
    auto index = BuildIndex(capacity, changes, &failures, &s);
    if (index != nullptr) {
      auto view = std::make_shared<PrestageView>();
      view->generation = (published_ != nullptr ? published_->generation : 0);
      view->slots = published_ != nullptr ? published_->slots : std::vector<SstRef>{};
      view->cuckoo = std::move(index);
      view->trust_state = RouteTrustState::kAvailable;
      view->dirty_buckets = nullptr;
      view->cuckoo_capacity = capacity;
      view->capacity_high_watermark =
          std::max(capacity, published_ != nullptr
                                 ? published_->capacity_high_watermark
                                 : 0);
      view->growth_required = false;
      set_published(std::move(view));
      last_stats_.rebuilt = true;
      return true;
    }
    capacity = RoundUpPowerOfTwo(capacity * 2);
  }
  return false;
}

Status PrestageBuffer::ApplyFlush(const SstRef& ref,
                                  const std::vector<std::string>& keys,
                                  Undo* undo) {
  last_stats_ = LastApplyStats();
  if (undo != nullptr) {
    *undo = Undo();
    undo->prev_view = published_;
  }
  if (keys.empty() && ref.file_number == 0) return Status::OK();

  const uint64_t current_keys = live_.size();
  const uint64_t delta = keys.size();
  // ---- predictive counters ----
  latest_delta_ = delta;
  ewma16_ = ewma16_ - (ewma16_ >> kStickyShift) + (delta << kStickyShift);
  recent_deltas_.push_back(delta);
  if (recent_deltas_.size() > 8) recent_deltas_.pop_front();
  uint64_t max_recent = 0;
  for (const uint64_t d : recent_deltas_) max_recent = std::max(max_recent, d);
  const uint64_t predicted_next_delta =
      std::max(latest_delta_, std::max(ewma16_ >> kStickyShift, max_recent));

  const PrestageView* base = published_.get();
  const uint64_t capacity =
      base != nullptr ? base->cuckoo_capacity : config_.initial_capacity;
  const uint64_t watermark =
      base != nullptr ? base->capacity_high_watermark
                      : config_.initial_capacity;

  // Predictive growth (docs section 6.1): grow before the whole window
  // overruns the 80% watermark so a flush never installs into a table that
  // cannot admit the next predicted delta.
  const bool over_watermark =
      base != nullptr && base->cuckoo != nullptr &&
      base->cuckoo->NumEntries() * 100 >=
          capacity * config_.predictive_watermark_pct;
  const bool predicted_overrun =
      current_keys + predicted_next_delta >
      capacity * config_.predictive_watermark_pct / 100;
  const bool first_flush_construction =
      base == nullptr || base->cuckoo == nullptr;
  if ((predicted_overrun || over_watermark) && !first_flush_construction) {
    const uint64_t target = std::max(
        capacity * 2,
        TierFor(current_keys + predicted_next_delta));
    if (RebuildTo(target)) {
      last_stats_.grew = true;
    } else {
      last_stats_.rebuild_failed = true;
      return Status::Incomplete("prestage: predictive growth failed");
    }
  }

  const PrestageView* cur = published_.get();
  const uint32_t slot =
      cur != nullptr ? static_cast<uint32_t>(cur->slots.size()) : 0;

  // ---- canonical image ----
  if (undo != nullptr) {
    undo->prev_live.reserve(keys.size());
  }
  for (const auto& key : keys) {
    if (undo != nullptr) {
      auto it = live_.find(key);
      undo->prev_live.emplace_back(
          key, it == live_.end() ? Undo::kNoSlot : it->second);
    }
    live_[key] = slot;
  }

  // ---- cuckoo delta ----
  std::vector<PrestageLatestIndex::Change> changes;
  changes.reserve(keys.size());
  for (const auto& key : keys) {
    changes.push_back(PrestageLatestIndex::Change{key, slot});
  }
  // First construction (docs section 2): build the first visible table
  // directly at Cfirst = max(C0, NextLegalCapacity(ceil(unique/0.80))); no
  // smaller intermediate table is published.
  const uint64_t fresh_capacity =
      first_flush_construction
          ? std::max<uint64_t>(config_.initial_capacity,
                               TierFor(current_keys + delta))
          : (cur != nullptr ? cur->cuckoo_capacity : config_.initial_capacity);
  auto cuckoo = cur != nullptr && cur->cuckoo != nullptr
                    ? cur->cuckoo->Clone()
                    : std::make_shared<PrestageLatestIndex>(config_.hash_seed,
                                                            fresh_capacity);
  std::vector<PrestageLatestIndex::InsertFailure> failures;
  Status s = cuckoo->Apply(changes, &failures);
  if (!s.ok()) {
    // Unattributable failure: never publish a table that can produce false
    // negatives; the flush batch aborts (docs section 6.2).
    return s;
  }

  auto view = std::make_shared<PrestageView>();
  view->generation =
      (cur != nullptr ? cur->generation : 0) + 1;
  view->slots = cur != nullptr ? cur->slots : std::vector<SstRef>{};
  if (ref.file_number != 0) view->slots.push_back(ref);
  view->cuckoo = cuckoo;
  view->cuckoo_capacity =
      cur != nullptr && !first_flush_construction
          ? cur->cuckoo_capacity
          : fresh_capacity;
  view->capacity_high_watermark = std::max(watermark, fresh_capacity);
  view->trust_state = cur != nullptr ? cur->trust_state
                                     : RouteTrustState::kAvailable;
  view->dirty_buckets = cur != nullptr ? cur->dirty_buckets : nullptr;
  view->growth_required = false;

  if (!failures.empty()) {
    // Attributable failure (docs section 5.2): mark the candidate bucket
    // pairs dirty, publish the dirty view atomically with the flush, then
    // run the blocking rebuild so the NEXT flush installs into a clean
    // Available table.
    last_stats_.insert_failed = true;
    const uint64_t bucket_count = cuckoo->bucket_count();
    auto bitset = std::make_shared<DirtyBucketBitset>(bucket_count);
    if (cur != nullptr && cur->dirty_buckets != nullptr &&
        cur->cuckoo != nullptr &&
        cur->cuckoo->bucket_count() == bucket_count) {
      bitset = std::make_shared<DirtyBucketBitset>(*cur->dirty_buckets);
    }
    for (const auto& failure : failures) {
      bitset->Mark(failure.first_bucket);
      bitset->Mark(failure.second_bucket);
    }
    view->dirty_buckets = bitset;
    view->trust_state =
        RouteTrustAfterDirty(bitset->PopCount(), bucket_count,
                             config_.untrusted_dirty_pct);
    if (view->trust_state == RouteTrustState::kUntrusted) {
      last_stats_.became_untrusted = true;
    }
    view->growth_required = true;
    set_published(std::move(view));
    if (!RebuildTo(std::max<uint64_t>(
            view->cuckoo_capacity * 2, TierFor(live_.size())))) {
      // The dirty/Untrusted view is published and reads fall back, but the
      // next flush must not install before a clean table exists (docs
      // section 6.2): abort this batch; the retry rebuilds again first.
      last_stats_.rebuild_failed = true;
      return Status::Incomplete("prestage: blocking growth failed");
    }
    last_stats_.rebuilt = true;
  } else {
    set_published(std::move(view));
  }
  return Status::OK();
}

void PrestageBuffer::ResetForScatter(uint64_t new_high_watermark, Undo* undo) {
  if (undo != nullptr) {
    *undo = Undo();
    undo->prev_view = published_;
    undo->reset = true;
    undo->prev_live.reserve(live_.size());
    for (const auto& item : live_) {
      undo->prev_live.emplace_back(item.first, item.second);
    }
  }
  live_.clear();
  ewma16_ = 0;
  latest_delta_ = 0;
  recent_deltas_.clear();

  auto view = std::make_shared<PrestageView>();
  view->generation = (published_ != nullptr ? published_->generation : 0) + 1;
  const uint64_t watermark =
      std::max(new_high_watermark,
               published_ != nullptr ? published_->capacity_high_watermark : 0);
  view->capacity_high_watermark = watermark;
  view->cuckoo_capacity = watermark;
  // The fresh empty table uses the capacity high watermark, never smaller
  // (docs section 4.3 / section 12 step 5).
  view->cuckoo = std::make_shared<PrestageLatestIndex>(config_.hash_seed,
                                                       watermark);
  view->trust_state = RouteTrustState::kAvailable;
  view->dirty_buckets = nullptr;
  view->growth_required = false;
  set_published(std::move(view));
}

Status PrestageBuffer::RecoverFrom(
    const std::vector<SstRef>& slots,
    const std::vector<std::pair<std::string, uint32_t>>& keys,
    uint64_t generation, uint64_t high_watermark) {
  if (slots.size() > config_.fanout) {
    return Status::Corruption("prestage: recovered slot window exceeds fanout");
  }
  for (const auto& ref : slots) {
    if (ref.file_number == 0) {
      return Status::Corruption("prestage: recovered slot has zero file number");
    }
  }
  for (const auto& item : keys) {
    if (item.second >= slots.size()) {
      return Status::Corruption(
          "prestage: recovered key locator refers to missing slot");
    }
  }
  live_.clear();
  for (const auto& item : keys) {
    live_[item.first] = item.second;
  }
  const uint64_t watermark =
      std::max(high_watermark, TierFor(live_.size()));
  auto view = std::make_shared<PrestageView>();
  view->generation = generation;
  view->slots = slots;
  view->capacity_high_watermark = watermark;
  view->cuckoo_capacity = watermark;
  // Recovery may choose a larger capacity than the watermark but never a
  // smaller one (docs section 13).
  std::vector<PrestageLatestIndex::Change> changes;
  changes.reserve(live_.size());
  for (const auto& item : live_) {
    changes.push_back(PrestageLatestIndex::Change{item.first, item.second});
  }
  Status s;
  std::vector<PrestageLatestIndex::InsertFailure> failures;
  auto cuckoo = BuildIndex(watermark, changes, &failures, &s);
  uint64_t capacity = watermark;
  while (cuckoo == nullptr && s.ok() && capacity < (1ull << 62)) {
    capacity = RoundUpPowerOfTwo(capacity * 2);
    cuckoo = BuildIndex(capacity, changes, &failures, &s);
  }
  if (!s.ok()) return s;
  if (cuckoo == nullptr) {
    // Unattributable fresh-build failure: publish Untrusted; every read
    // falls back to the published SSTs until the first flush rebuilds.
    view->trust_state = RouteTrustState::kUntrusted;
    view->growth_required = true;
  } else {
    view->cuckoo = std::move(cuckoo);
    view->cuckoo_capacity = capacity;
    view->trust_state = RouteTrustState::kAvailable;
  }
  set_published(std::move(view));
  return Status::OK();
}

void PrestageBuffer::UndoLast(const Undo& undo) {
  if (undo.reset) {
    for (const auto& item : undo.prev_live) {
      live_[item.first] = item.second;
    }
  } else {
    for (const auto& item : undo.prev_live) {
      if (item.second == Undo::kNoSlot) {
        live_.erase(item.first);
      } else {
        live_[item.first] = item.second;
      }
    }
  }
  set_published(undo.prev_view);
}

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
