// Copyright (c) 2011-present, Facebook, Inc. All rights reserved.
// Licensed under the Apache 2.0 License (see LICENSE.Apache).
#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "rocksdb/comparator.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {

// Exact resident directory. A block containing ONLY historical continuation
// records has a physical entry, but no chain-head fence. There is no predicted
// disk probe or native index in this interface. Fences remain legal complete
// Comparator keys; prefix compression is only a storage encoding.
class ReadHeadDirectory {
 public:
  struct Block {
    uint64_t offset = 0;
    uint32_t size = 0;  // complete physical frame, including any trailer
  };
  explicit ReadHeadDirectory(const Comparator* comparator,
                             bool bytewise_lower_fences = true)
      : comparator_(comparator),
        bytewise_lower_fences_(bytewise_lower_fences) {}
  // Called once per complete physical block, in physical key order. With
  // heads=true, first/last are first/last NEW user-key chain heads in this
  // block, not the physical first/last user keys (which can be continuations).
  Status AddBlock(Block physical, bool heads, const Slice& first_head,
                  const Slice& last_head);
  Status Finish();
  Status FindHeadBlock(const Slice& user_key, uint32_t* block) const;
  Status PhysicalBlock(uint32_t block, Block* result) const;
  Status Encode(std::string* output) const;
  Status Decode(const Slice& input, uint32_t max_key_bytes = 1U << 20);
  size_t AllocatedBytes() const;
  uint32_t block_count() const { return blocks_; }
  uint32_t head_block_count() const { return heads_; }

 private:
  static constexpr uint32_t kHeadGroup = 16;
  static constexpr uint32_t kPhysicalGroup = 4;
  struct PhysicalAnchor {
    uint64_t previous_end;
    uint32_t byte_offset;
  };
  Status ReadHead(Slice* input, std::string* key, uint32_t* block) const;
  Status BuildFastLookup();
  const Comparator* comparator_;
  std::string physical_;
  std::string fences_;
  std::vector<PhysicalAnchor> physical_anchors_;
  std::vector<uint32_t> head_anchors_;
  // Optional exact order prefixes for the actual bytewise comparator. Equal
  // prefixes use the complete fence comparator. These contain no per-key
  // locations and never authorize a disk prediction.
  std::string common_prefix_;
  std::vector<uint64_t> order_prefixes_;
  // Decoded and validated once at Finish/Decode. Replaces byte offsets with
  // equal-width physical IDs, avoiding a second compressed-fence lookup.
  std::vector<uint32_t> head_blocks_;
  // Exact numeric-prefix intervals, derived from resident fences. Bounds
  // narrow a RAM search only; ties still compare complete legal keys.
  std::vector<uint32_t> prefix_bucket_bounds_;
  uint8_t prefix_bucket_shift_ = 0;
  std::string previous_fence_;
  std::string previous_last_head_;
  uint64_t previous_end_ = 0;
  uint32_t blocks_ = 0;
  uint32_t heads_ = 0;
  bool finished_ = false;
  bool bytewise_lower_fences_ = true;
  uint32_t max_key_bytes_ = 1U << 20;
};

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
