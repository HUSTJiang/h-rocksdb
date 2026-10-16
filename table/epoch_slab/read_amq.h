// Copyright (c) 2011-present, Facebook, Inc. All rights reserved.
// Licensed under the Apache 2.0 License (see LICENSE.Apache).
#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "rocksdb/slice.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {

// Static non-homogeneous retrieval with independent guard labels. Build's
// input contains ONE packed word per distinct Comparator user key, not per
// I32. Bits 0..47 are coefficient material; 48..63 are independent guard.
// Coefficient collisions are rejected, never merged. The output must not be
// installed on failure; the enclosing uncommitted builder must rehash full
// keys in an independent coefficient domain (not implemented here yet).
class ReadAmq {
 public:
  struct Options {
    uint8_t prepared_columns = 16;
    uint8_t active_columns = 13;
    uint32_t target_group_keys = 32768;
    uint64_t file_seed = 0;
    uint32_t max_attempts = 128;
  };
  struct BuildStats {
    uint64_t members = 0;
    uint64_t slots = 0;
    uint64_t attempts = 0;
    uint32_t max_group_attempts = 0;
    // Fits the existing alignment padding on 64-bit builds. Saturates at
    // UINT32_MAX; canonical workloads remain far below that bound.
    uint32_t precheck_rejections = 0;
    uint64_t peak_owned_bytes = 0;
    uint64_t encoded_bytes = 0;
    bool coefficient_collision = false;
  };
  Status Build(std::vector<uint64_t> material, const Options& options,
               BuildStats* stats);
  bool MayContain(uint64_t packed_material) const;
  // New object; old reader's width is unchanged. Only solution columns are
  // copied; no key traversal, solving, or data-block rewrite. The result owns
  // only `columns` columns. Widen from the original prepared object, or load
  // the persisted prepared solution outside the publication critical section.
  Status WithWidth(uint8_t columns, ReadAmq* result) const;
  Status Encode(std::string* output) const;
  Status Decode(const Slice& input, uint8_t active_columns);
  size_t AllocatedBytes() const;
  uint8_t active_columns() const { return active_columns_; }
  uint8_t prepared_columns() const { return prepared_columns_; }
  uint64_t members() const { return members_; }
  double EffectiveQ() const;

 private:
  struct Group {
    uint64_t seed = 0;
    uint32_t slots = 0;
    uint32_t members = 0;
    std::string solution;
  };
  uint32_t GroupOf(uint64_t coefficient) const;
  std::vector<Group> groups_;
  uint64_t file_seed_ = 0;
  uint64_t members_ = 0;
  uint8_t prepared_columns_ = 0;
  uint8_t active_columns_ = 0;
};

// Conditional independent-random-guard model, same bound for hint conflicts,
// dirty, markers, and ordered fallback; admission includes every reachable
// upper source, not only the hint. Unique bottom comes last for latest hits.
struct ReadSourceBudget {
  double latest_hit_extra_block_bound = 0;
  double negative_expected_blocks_bound = 0;
  uint8_t required_upper_columns = 0;
};
Status ComputeReadSourceBudget(uint64_t reachable_upper_files,
                               uint8_t bottom_columns,
                               uint8_t prepared_upper_columns,
                               ReadSourceBudget* result);

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
