// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//
// PreStage buffer (docs/prestage_buffer_design.md): the optional buffer
// layer between the memtable and Epoch stage 0. It aggregates at most
// `fanout` unpartitioned standard SSTs into one complete scatter.
//
// PrestageView is the immutable read plane published with every engine
// snapshot; readers reach it through EpochSnapshot::prestage() and never
// take a lock. PrestageBuffer is the writer-side canonical state, mutated
// only inside the epoch writer gate (flush finalize / recovery) and undone
// as one unit when a flush batch aborts.

#pragma once

#include <cstdint>
#include <deque>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "db/epoch/epoch_types.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "table/epoch_slab/prestage_latest_index.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {

// Immutable published PreStage view. All members switch together in one
// publication; old readers keep pinning the shared_ptr they loaded.
struct PrestageView {
  uint64_t generation = 0;
  // Published unpartitioned SSTs, oldest slot first. Never larger than the
  // fanout (an exactly-full window is sealed and scattered before the next
  // flush install).
  std::vector<SstRef> slots;
  std::shared_ptr<const PrestageLatestIndex> cuckoo;
  RouteTrustState trust_state = RouteTrustState::kAvailable;
  // Non-null iff trust_state == kPartiallyUntrusted.
  std::shared_ptr<const DirtyBucketBitset> dirty_buckets;
  uint64_t cuckoo_capacity = 0;
  // Non-shrinking capacity tier: scatter resets reuse it and growth never
  // selects a smaller one.
  uint64_t capacity_high_watermark = 0;
  // Set together with dirty_buckets/Untrusted state when an insert failed;
  // the next flush install must not proceed before a successful rebuild
  // (done synchronously by PrestageBuffer).
  bool growth_required = false;
};

// Writer-side canonical state of the PreStage buffer.
class PrestageBuffer {
 public:
  struct Config {
    uint64_t hash_seed = 0;
    uint32_t fanout = 4;
    // C0 of the capacity tiers (power of two).
    uint64_t initial_capacity = 8388608;
    // Predictive growth watermark on the load factor (section 6.1: 0.80).
    uint32_t predictive_watermark_pct = 80;
    // Dirty ratio that publishes Untrusted (section 5.3: 40%).
    uint32_t untrusted_dirty_pct = 40;
  };

  // One invertible publication applied to the writer state while finalizing
  // a flush batch. If the batch aborts, the engine replays these in reverse.
  struct Undo {
    std::shared_ptr<const PrestageView> prev_view;
    // Previous canonical slot per touched key; kNoSlot marks a key absent
    // from the canonical image before this action.
    static constexpr uint32_t kNoSlot = 0xffffffffu;
    std::vector<std::pair<std::string, uint32_t>> prev_live;
    bool reset = false;
  };

  explicit PrestageBuffer(Config config) : config_(config) {}

  const Config& config() const { return config_; }
  std::shared_ptr<const PrestageView> published() const {
    return std::atomic_load(&published_);
  }
  void set_published(std::shared_ptr<const PrestageView> view) {
    std::atomic_store(&published_, std::move(view));
  }

  // ---- writer transactions (epoch writer gate held) ----

  // Applies one flush's point-key delta as a new slot. Performs the
  // predictive growth precheck (section 6.1) and, when the delta exhausts
  // the current table, the blocking rebuild (section 6.2) before returning:
  // the returned view is always safe to install. `ref` may be an empty
  // SstRef for a logical install.
  Status ApplyFlush(const SstRef& ref, const std::vector<std::string>& keys,
                    Undo* undo);

  // O(1) generation replacement used by scatter: drops every slot and key,
  // keeps (or raises) the capacity high watermark, and publishes a fresh
  // Available view.
  void ResetForScatter(uint64_t new_high_watermark, Undo* undo);

  // Recovery: one-shot construction from the replayed manifest image. Never
  // publishes a partial table: a failed build publishes Untrusted with a
  // complete slot table (reads fall back to the SSTs).
  Status RecoverFrom(const std::vector<SstRef>& slots,
                     const std::vector<std::pair<std::string, uint32_t>>& keys,
                     uint64_t generation, uint64_t high_watermark);

  // Replays an Undo in reverse (batch abort).
  void UndoLast(const Undo& undo);

  // Canonical image size (unique live keys).
  uint64_t live_count() const { return live_.size(); }
  const std::unordered_map<std::string, uint32_t>& live() const { return live_; }

  // Metrics of the last ApplyFlush call.
  struct LastApplyStats {
    bool grew = false;             // predictive growth ran
    bool rebuilt = false;          // blocking rebuild ran
    bool rebuild_failed = false;
    bool insert_failed = false;
    bool became_untrusted = false;
    uint64_t dirty_buckets = 0;
  };
  const LastApplyStats& last_stats() const { return last_stats_; }

 private:
  static uint64_t RoundUpPowerOfTwo(uint64_t v) {
    uint64_t r = 1;
    while (r < v && r < (1ull << 62)) r <<= 1;
    return r;
  }
  // Smallest legal tier admitting `keys` at the 90% cuckoo load target.
  uint64_t TierFor(uint64_t keys) const {
    const uint64_t required = (keys * 100 + 89) / 90;
    return std::max<uint64_t>(config_.initial_capacity,
                              RoundUpPowerOfTwo(required));
  }
  std::shared_ptr<PrestageLatestIndex> BuildIndex(
      uint64_t capacity, const std::vector<PrestageLatestIndex::Change>& changes,
      std::vector<PrestageLatestIndex::InsertFailure>* failures, Status* s);
  // Rebuilds the whole table from the canonical image at >= `min_capacity`
  // and publishes Available/clean. Returns false when every attempted tier
  // failed (the previous view stays published).
  bool RebuildTo(uint64_t min_capacity);

  Config config_;
  std::shared_ptr<const PrestageView> published_;
  // Canonical live-key image: slab key -> latest slot (writer only; feeds
  // growth/rebuild and recovery).
  std::unordered_map<std::string, uint32_t> live_;
  // ---- predictive counters (section 6.1) ----
  // EWMA of unique per-flush deltas, kept in 1/16 units (alpha 1/16).
  uint64_t ewma16_ = 0;
  uint64_t latest_delta_ = 0;
  std::deque<uint64_t> recent_deltas_;

  LastApplyStats last_stats_;
};

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
