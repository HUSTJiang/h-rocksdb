// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
#pragma once

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstring>
#include <memory>
#include <vector>

#include "rocksdb/slice.h"
#include "table/format.h"

namespace ROCKSDB_NAMESPACE {

// Present in TableProperties::user_collected_properties only when the SST was
// written with complete (non-shortened) INDEX keys. Legacy files without this
// marker never build the block directory, even if their separators happen to
// be 24 bytes long.
inline constexpr char kCudescFullIndexKeysProperty[] = "cudesc.full_index_keys";

// Resident, per-SST CU -> data-block directory for cudesc. It is built from
// the complete INDEX keys at table open, so a point Get can obtain the
// candidate data block without seeking the INDEX block when the index is not
// pinned in the cache. Blocks that stay in one column are exact; a block that
// spans columns contributes conservative head/tail fallback fragments to its
// endpoint columns instead of a guess.
class CudescBlockFence {
 public:
  enum class Result { kNoMatch, kMatch, kFallback };

  // Upper bound on the dense per-column CU bucket directory. Lookup narrows
  // the max_cus_ binary search to one bucket, so the directory stays small
  // (8 KiB worst case per column) while keeping the hot binary search to one
  // or two probes even for columns with thousands of data blocks.
  static constexpr uint32_t kMaxCuBuckets = 2048;

  struct BlockEntry {
    uint32_t min_cu = 0;
    uint32_t max_cu = 0;
    BlockHandle handle;
  };
  struct ColumnEntry {
    std::array<char, 20> column{};
    // Decoded last 4 bytes of `column`. When every entry in this fence shares
    // the relation prefix, the binary search compares this integer instead of
    // assembling four bytes on every step.
    uint32_t column_id = 0;
    uint32_t first_block = 0;
    uint32_t block_count = 0;
    // Small two-level directory over max_cus_: bucket `cu >> bucket_shift`
    // stores the first block whose max_cu can still cover that bucket. Point
    // Gets then binary-search a handful of blocks instead of the whole column
    // (typically thousands of blocks). 512 entries is at most 2 KiB per
    // column; sparse or short columns keep bucket_count == 0.
    uint32_t bucket_start = 0;
    uint16_t bucket_count = 0;
    uint8_t bucket_shift = 0;
    // A cross-column block contributes a head/tail fragment to the endpoint
    // columns. The head fragment may start at CU 0, so it is a conservative
    // [0, head_fallback_max] fallback. The tail fragment starts at the last
    // CU reachable by a routed block; its upper end is unknown because the
    // INDEX only stores the block's last key (in the next column). Both
    // fragments use the ordinary index path.
    uint32_t head_fallback_max = 0;
    bool has_head_fallback = false;
    uint32_t tail_fallback_start = 0;
    bool has_tail_fallback = false;
    bool routable = false;
  };
  struct CrossRange {
    std::array<char, 20> first{};
    std::array<char, 20> second{};
    uint32_t first_cu = 0;
    uint32_t second_cu = 0;
  };

  size_t ApproximateMemoryUsage() const {
    return blocks_.capacity() * sizeof(BlockEntry) +
           max_cus_.capacity() * sizeof(uint32_t) +
           cu_buckets_.capacity() * sizeof(uint32_t) +
           columns_.capacity() * sizeof(ColumnEntry) +
           cross_ranges_.capacity() * sizeof(CrossRange);
  }

  // The candidate blocks are written to a caller-provided bounded array.
  // Exceeding the bound means the index path handles the key (never a
  // truncated answer), so callers can avoid per-Get allocation.
  Result Lookup(const Slice& user_key, BlockHandle* handles,
                uint32_t max_handles, uint32_t* num_handles) const {
    *num_handles = 0;
    if (!valid_ || user_key.size() != 24 || handles == nullptr ||
        max_handles == 0) {
      return Result::kFallback;
    }
    const Slice column(user_key.data(), 20);
    const ColumnEntry* it = nullptr;
    if (single_relation_) {
      if (memcmp(column.data(), relation_.data(), relation_.size()) == 0) {
        const uint32_t column_id = DecodeCudescColumnId(column.data() + 16);
        // Reuse the sorted directory as a checked dense-ID lookup. No new
        // metadata or mutable cross-view cache is required.
        if (!columns_.empty()) {
          const uint32_t slot = column_id - columns_.front().column_id;
          if (slot < columns_.size() && columns_[slot].column_id == column_id) {
            it = &columns_[slot];
          }
        }
        auto found = it ? columns_.end() :
            std::lower_bound(columns_.begin(), columns_.end(), column_id,
                             [](const ColumnEntry& entry, uint32_t key) {
                               return entry.column_id < key;
                             });
        if (found != columns_.end() && found->column_id == column_id) {
          it = &*found;
        }
      }
    } else {
      auto found = std::lower_bound(
          columns_.begin(), columns_.end(), column,
          [](const ColumnEntry& entry, const Slice& key) {
            return memcmp(entry.column.data(), key.data(), 20) < 0;
          });
      if (found != columns_.end() &&
          memcmp(found->column.data(), column.data(), 20) == 0) {
        it = &*found;
      }
    }
    if (it == nullptr) {
      // The very first data block may also span columns; its first key was
      // not observed by the index scan. Treat every column up to the first
      // observed endpoint as unknown.
      if (has_first_column_fallback_ &&
          memcmp(column.data(), first_column_.data(), 20) <= 0) {
        return Result::kFallback;
      }
      // A column with very few keys may live entirely inside a block that
      // spans several columns. It has no endpoint entry, so use the ordinary
      // index path instead of claiming absence.
      for (const auto& range : cross_ranges_) {
        if (memcmp(column.data(), range.first.data(), 20) > 0 &&
            memcmp(column.data(), range.second.data(), 20) < 0) {
          return Result::kFallback;
        }
      }
      return Result::kNoMatch;
    }
    if (!it->routable) {
      return Result::kFallback;
    }
    const uint32_t cu = DecodeCudescCu(user_key);
    // A cross-column block owns a head fragment of this column (CUs <=
    // head_fallback_max) and a tail fragment of the previous column (CUs >=
    // tail_fallback_start). The head fragment may start at CU 0 after the
    // column transition; the tail fragment's end is unknown from the INDEX.
    if (it->has_head_fallback && cu <= it->head_fallback_max) {
      return Result::kFallback;
    }
    if (it->has_tail_fallback && cu >= it->tail_fallback_start) {
      return Result::kFallback;
    }
    if (it->block_count == 0) {
      return Result::kNoMatch;
    }
    uint32_t lo = it->first_block;
    uint32_t hi = lo + it->block_count;
    // max_cus_ is a compact copy of blocks_[i].max_cu. Use the per-column
    // bucket directory to narrow the binary search to the few blocks whose
    // CU range can contain `cu`; fall back to the full column if the bucket
    // table was not built (e.g. a single-block column).
    if (it->bucket_count != 0) {
      const uint32_t bucket = cu >> it->bucket_shift;
      if (bucket >= it->bucket_count) {
        return Result::kNoMatch;
      }
      lo = cu_buckets_[it->bucket_start + bucket];
      if (bucket + 1 < it->bucket_count) {
        // The first block whose max_cu reaches the next bucket may itself
        // straddle this bucket's boundary, so keep it in the candidate range.
        hi = cu_buckets_[it->bucket_start + bucket + 1] + 1;
        const uint32_t column_end = it->first_block + it->block_count;
        if (hi > column_end) {
          hi = column_end;
        }
      }
    }
    const auto first =
        std::lower_bound(max_cus_.begin() + lo, max_cus_.begin() + hi, cu);
    const uint32_t found = static_cast<uint32_t>(first - max_cus_.begin());
    if (first == max_cus_.begin() + hi || blocks_[found].min_cu > cu) {
      return Result::kNoMatch;
    }
    lo = found;
    // Include every following block whose conservative lower CU still covers
    // the query. This is required when versions of one user key are split
    // across many data blocks; the block sequence is strictly ordered, so the
    // first block whose min_cu exceeds cu ends the run.
    const uint32_t end = it->first_block + it->block_count;
    for (uint32_t i = lo; i < end; ++i) {
      if (i != lo && blocks_[i].min_cu > cu) {
        break;
      }
      if (*num_handles >= max_handles) {
        *num_handles = 0;
        return Result::kFallback;
      }
      handles[(*num_handles)++] = blocks_[i].handle;
    }
    return *num_handles == 0 ? Result::kNoMatch : Result::kMatch;
  }

 private:
  friend class CudescBlockFenceBuilder;

  static uint32_t DecodeCudescCu(const Slice& key) {
    return (static_cast<uint32_t>(static_cast<unsigned char>(key[20])) << 24) |
           (static_cast<uint32_t>(static_cast<unsigned char>(key[21])) << 16) |
           (static_cast<uint32_t>(static_cast<unsigned char>(key[22])) << 8) |
           static_cast<uint32_t>(static_cast<unsigned char>(key[23]));
  }

  static uint32_t DecodeCudescColumnId(const char* column_tail) {
    return (static_cast<uint32_t>(static_cast<unsigned char>(column_tail[0]))
            << 24) |
           (static_cast<uint32_t>(static_cast<unsigned char>(column_tail[1]))
            << 16) |
           (static_cast<uint32_t>(static_cast<unsigned char>(column_tail[2]))
            << 8) |
           static_cast<uint32_t>(static_cast<unsigned char>(column_tail[3]));
  }

  std::vector<BlockEntry> blocks_;
  std::vector<uint32_t> max_cus_;
  std::vector<uint32_t> cu_buckets_;
  std::vector<ColumnEntry> columns_;
  std::vector<CrossRange> cross_ranges_;
  std::array<char, 20> first_column_{};
  std::array<char, 16> relation_{};
  bool has_first_column_fallback_ = false;
  bool single_relation_ = false;
  bool valid_ = false;
};

class CudescBlockFenceBuilder {
 public:
  void Reset() {
    blocks_.clear();
    max_cus_.clear();
    cu_buckets_.clear();
    columns_.clear();
    cross_ranges_.clear();
    first_column_.fill(0);
    has_first_column_fallback_ = false;
    has_previous_ = false;
    valid_ = true;
  }

  // Adds one INDEX entry in key order. `last_user_key` is the complete 24-byte
  // user key at the end of the data block. Returns false when the index is not
  // a shape this route can reason about; the caller then keeps fallback.
  bool AddBlock(const Slice& last_user_key, const BlockHandle& handle) {
    if (!valid_ || last_user_key.size() != 24 ||
        blocks_.size() >= max_blocks_ || columns_.size() >= max_columns_) {
      valid_ = false;
      return false;
    }
    const uint32_t cu = DecodeCudescCu(last_user_key);
    std::array<char, 20> column{};
    memcpy(column.data(), last_user_key.data(), column.size());
    if (has_previous_) {
      const int cmp = memcmp(previous_column_.data(), column.data(), 20);
      if (cmp > 0 || (cmp == 0 && cu < previous_cu_)) {
        valid_ = false;
        return false;
      }
      if (cmp == 0) {
        CudescBlockFence::ColumnEntry& current = columns_.back();
        CudescBlockFence::BlockEntry block;
        block.min_cu = previous_cu_;
        block.max_cu = cu;
        block.handle = handle;
        blocks_.push_back(block);
        max_cus_.push_back(block.max_cu);
        ++current.block_count;
      } else {
        // The block starts in previous_column_ and ends in column. Mark both
        // endpoints and every column between them as un-routable.
        if (cross_ranges_.size() >= 64) {
          valid_ = false;
          return false;
        }
        CudescBlockFence::CrossRange range;
        range.first = previous_column_;
        range.second = column;
        range.first_cu = previous_cu_;
        range.second_cu = cu;
        cross_ranges_.push_back(range);
        CudescBlockFence::ColumnEntry entry;
        entry.column = column;
        entry.column_id =
            CudescBlockFence::DecodeCudescColumnId(column.data() + 16);
        entry.first_block = static_cast<uint32_t>(blocks_.size());
        entry.routable = true;
        columns_.push_back(entry);
      }
    } else {
      first_column_ = column;
      has_first_column_fallback_ = true;
      CudescBlockFence::ColumnEntry entry;
      entry.column = column;
      entry.column_id =
          CudescBlockFence::DecodeCudescColumnId(column.data() + 16);
      entry.first_block = 0;
      entry.block_count = 1;
      entry.routable = true;
      columns_.push_back(entry);
      CudescBlockFence::BlockEntry block;
      block.min_cu = 0;
      block.max_cu = cu;
      block.handle = handle;
      blocks_.push_back(block);
      max_cus_.push_back(block.max_cu);
    }
    previous_column_ = column;
    previous_cu_ = cu;
    has_previous_ = true;
    return true;
  }

  // Finishes the exact column ranges. Returns nullptr when the index was not
  // usable or exceeded the bounded directory size.
  std::unique_ptr<CudescBlockFence> Finish() {
    if (!valid_) {
      return nullptr;
    }
    // Columns are appended in key order. Validate and mark any column touched
    // by a cross-column block.
    for (size_t i = 1; i < columns_.size(); ++i) {
      if (memcmp(columns_[i - 1].column.data(), columns_[i].column.data(),
                 20) >= 0) {
        return nullptr;
      }
    }
    for (const auto& range : cross_ranges_) {
      auto first = std::lower_bound(
          columns_.begin(), columns_.end(), range.first,
          [](const CudescBlockFence::ColumnEntry& entry,
             const std::array<char, 20>& key) {
            return memcmp(entry.column.data(), key.data(), 20) < 0;
          });
      if (first != columns_.end() &&
          memcmp(first->column.data(), range.first.data(), 20) == 0) {
        uint32_t last_routed_cu = 0;
        if (first->block_count != 0) {
          last_routed_cu =
              blocks_[first->first_block + first->block_count - 1].max_cu;
        }
        first->tail_fallback_start = last_routed_cu;
        first->has_tail_fallback = true;
      }
      auto second = std::lower_bound(
          columns_.begin(), columns_.end(), range.second,
          [](const CudescBlockFence::ColumnEntry& entry,
             const std::array<char, 20>& key) {
            return memcmp(entry.column.data(), key.data(), 20) < 0;
          });
      if (second != columns_.end() &&
          memcmp(second->column.data(), range.second.data(), 20) == 0) {
        if (!second->has_head_fallback) {
          second->head_fallback_max = range.second_cu;
        } else {
          second->head_fallback_max =
              std::max(second->head_fallback_max, range.second_cu);
        }
        second->has_head_fallback = true;
      }
      auto middle = first;
      if (middle != columns_.end()) ++middle;
      while (middle != columns_.end() &&
             memcmp(middle->column.data(), range.second.data(), 20) < 0) {
        middle->routable = false;
        ++middle;
      }
    }
    auto fence = std::make_unique<CudescBlockFence>();
    if (!columns_.empty()) {
      fence->single_relation_ = true;
      memcpy(fence->relation_.data(), columns_.front().column.data(),
             fence->relation_.size());
      for (const auto& column : columns_) {
        if (memcmp(column.column.data(), fence->relation_.data(),
                   fence->relation_.size()) != 0) {
          fence->single_relation_ = false;
          break;
        }
      }
    }
    // Build the dense two-level CU directory for routable columns. max_cus_ is
    // already sorted; every bucket entry is a lower_bound into that contiguous
    // column range, so Lookup only needs one additional lower_bound between
    // neighboring buckets. Skip the directory when it would have more buckets
    // than blocks (nothing to narrow) or when the per-fence budget is reached.
    for (auto& column : columns_) {
      if (!column.routable || column.block_count == 0) {
        continue;
      }
      const uint32_t first_block = column.first_block;
      const uint32_t last_block = first_block + column.block_count;
      const uint32_t high_cu = max_cus_[last_block - 1];
      uint8_t shift = 0;
      while ((high_cu >> shift) >= CudescBlockFence::kMaxCuBuckets) {
        ++shift;
      }
      const uint32_t bucket_count = (high_cu >> shift) + 1;
      if (bucket_count > column.block_count ||
          cu_buckets_.size() + bucket_count > kMaxBucketsPerFence) {
        continue;
      }
      column.bucket_start = static_cast<uint32_t>(cu_buckets_.size());
      column.bucket_count = static_cast<uint16_t>(bucket_count);
      column.bucket_shift = shift;
      const auto begin = max_cus_.begin() + first_block;
      const auto end = max_cus_.begin() + last_block;
      for (uint32_t bucket = 0; bucket < bucket_count; ++bucket) {
        const auto it = std::lower_bound(begin, end, bucket << shift);
        cu_buckets_.push_back(static_cast<uint32_t>(it - max_cus_.begin()));
      }
    }
    fence->blocks_ = std::move(blocks_);
    fence->max_cus_ = std::move(max_cus_);
    fence->cu_buckets_ = std::move(cu_buckets_);
    fence->columns_ = std::move(columns_);    fence->cross_ranges_ = std::move(cross_ranges_);
    fence->first_column_ = first_column_;
    fence->has_first_column_fallback_ = has_first_column_fallback_;
    fence->valid_ = true;
    Reset();
    valid_ = false;
    return fence;
  }

  size_t ApproximateMemoryUsage() const {
    return blocks_.capacity() * sizeof(CudescBlockFence::BlockEntry) +
           max_cus_.capacity() * sizeof(uint32_t) +
           cu_buckets_.capacity() * sizeof(uint32_t) +
           columns_.capacity() * sizeof(CudescBlockFence::ColumnEntry) +
           cross_ranges_.capacity() * sizeof(CudescBlockFence::CrossRange);
  }

 private:
  static uint32_t DecodeCudescCu(const Slice& key) {
    return (static_cast<uint32_t>(static_cast<unsigned char>(key[20])) << 24) |
           (static_cast<uint32_t>(static_cast<unsigned char>(key[21])) << 16) |
           (static_cast<uint32_t>(static_cast<unsigned char>(key[22])) << 8) |
           static_cast<uint32_t>(static_cast<unsigned char>(key[23]));
  }

  std::vector<CudescBlockFence::BlockEntry> blocks_;
  std::vector<uint32_t> max_cus_;
  std::vector<uint32_t> cu_buckets_;
  std::vector<CudescBlockFence::ColumnEntry> columns_;
  std::vector<CudescBlockFence::CrossRange> cross_ranges_;
  std::array<char, 20> previous_column_{};
  std::array<char, 20> first_column_{};
  uint32_t previous_cu_ = 0;
  bool has_first_column_fallback_ = false;
  bool has_previous_ = false;
  bool valid_ = false;
  const size_t max_blocks_ = 1u << 20;
  const size_t max_columns_ = 4096;
  // Bound the resident CU directory to 1 MiB per SST (256K 4-byte entries).
  static constexpr size_t kMaxBucketsPerFence = 1u << 18;
};

}  // namespace ROCKSDB_NAMESPACE
