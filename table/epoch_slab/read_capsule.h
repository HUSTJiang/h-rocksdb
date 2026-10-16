// Copyright (c) 2011-present, Facebook, Inc. All rights reserved.
// Licensed under the Apache 2.0 License (see LICENSE.Apache).
#pragma once

#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "rocksdb/slice.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {

// Immutable scoped-I existence evidence; contains no handles or ownership
// claims. Creation placement/lineage is immutable. Current placement/FIFO
// comes from the pinned Version; a metadata-only move may narrow coverage
// only after proving every nonempty capsule segment still belongs there.
struct ReadCapsuleBinding {
  uint32_t cf_id = 0;
  uint64_t file_number = 0;
  uint32_t format_generation = 1;
  uint64_t hash_protocol_generation = 0;
  int32_t logical_level = 0;
  uint64_t logical_partition = 0;
  uint64_t fifo_lineage = 0;
  uint32_t projection_scopes = 4096;
  uint32_t coverage_begin = 0;
  uint32_t coverage_count = 4096;
  bool point_complete = true;
  bool range_complete = true;
  // A single range payload in the SAME SST, not a duplicate range capsule.
  uint64_t range_offset = 0;
  uint64_t range_length = 0;
  uint32_t range_checksum = 0;
};

// Compact temporary scoped identity set. I32=0 and scope=0 are ordinary
// members. The +1 slot encoding is reversible because scope is only 32 bits
// below the admitted scope limit; it is not a folded identity sentinel.
class ReadCapsuleBuilder {
 public:
  explicit ReadCapsuleBuilder(uint32_t projection_scopes = 4096)
      : projection_scopes_(projection_scopes) {}
  Status Add(uint32_t scope, uint32_t identity);
  // Directly builds the final sparse scoped point32 encoding. No full-key
  // sort, point objects, or second data traversal. On success consumes set.
  Status Finish(const ReadCapsuleBinding& binding, std::string* output);
  uint64_t identities() const { return members_; }
  size_t AllocatedBytes() const;
  uint64_t PeakOwnedBytes() const { return peak_owned_bytes_; }

 private:
  void Grow();
  std::vector<uint64_t> slots_;
  uint64_t members_ = 0;
  uint32_t projection_scopes_;
  uint64_t peak_owned_bytes_ = 0;
};

// Validated, non-owning streaming view. SST meta/reader pin owns backing
// bytes. Cold recovery visits every segment once without expanding all
// identities into TableProperties or per-route vectors.
class ReadCapsuleView {
 public:
  Status Decode(const Slice& input, const ReadCapsuleBinding& expected);
  bool Covers(uint32_t scope) const;
  bool point_complete() const { return valid_ && binding_.point_complete; }
  bool range_complete() const { return valid_ && binding_.range_complete; }
  const ReadCapsuleBinding& binding() const { return binding_; }
  Status Visit(
      const std::function<Status(uint32_t scope, const Slice& point32)>&
          visitor) const;
  uint64_t identities() const { return identities_; }

 private:
  ReadCapsuleBinding binding_;
  Slice points_;
  uint32_t segments_ = 0;
  uint64_t identities_ = 0;
  bool valid_ = false;
};

// Worker-owned evidence transferred from the bytes actually written to an
// output. The view borrows this stable object's string; it is never copied.
struct ReadCapsuleOutput {
  ReadCapsuleOutput() = default;
  ReadCapsuleOutput(const ReadCapsuleOutput&) = delete;
  ReadCapsuleOutput& operator=(const ReadCapsuleOutput&) = delete;
  ReadCapsuleBinding binding;
  std::string bytes;
  ReadCapsuleView view;
};
class ReadCapsuleOutputs {
 public:
  Status Record(const ReadCapsuleBinding& binding, std::string bytes);
  std::shared_ptr<const ReadCapsuleOutput> Find(uint64_t file_number) const;
  size_t size() const;

 private:
  mutable std::mutex mutex_;
  std::map<uint64_t, std::shared_ptr<const ReadCapsuleOutput>> files_;
};
}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
