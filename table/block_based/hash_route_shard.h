#pragma once

#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <vector>

#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "table/block_based/block.h"
#include "table/block_based/block_builder.h"
#include "table/format.h"
#include "util/coding.h"
#include "util/hash_filter_types.h"
#include "util/kse_helper.h"

namespace ROCKSDB_NAMESPACE {

struct HashRouteEntry {
  uint32_t hash_value = 0;
  HashFilterEntry entry;
};

class HashRouteShardBuilder {
 public:
  void ReserveEntries(const uint32_t partition_id, const size_t count) {
    if (count == 0) {
      return;
    }
    if (!sections_.empty() && sections_.back().partition_id == partition_id) {
      Section& section = sections_.back();
      const size_t max_size = std::numeric_limits<size_t>::max();
      if (count > (max_size - section.payload.size()) / kEncodedEntrySize) {
        // Reserving metadata is only an optimization. A corrupt or overflowed
        // estimate must never turn into an oversized allocation request.
        return;
      }
      section.payload.reserve(section.payload.size() +
                              count * kEncodedEntrySize);
      return;
    }

    for (auto& hint : reserve_hints_) {
      if (hint.partition_id == partition_id) {
        if (count > std::numeric_limits<size_t>::max() - hint.count) {
          return;
        }
        hint.count += count;
        return;
      }
    }
    reserve_hints_.push_back(ReserveHint{partition_id, count});
  }

  Status Add(const uint32_t partition_id, const uint32_t hash_value,
             const HashFilterEntry& entry) {
    if (!sections_.empty() && sections_.back().partition_id == partition_id) {
      Section& section = sections_.back();
      EncodeEntry(&section.payload, hash_value, entry);
      ++entry_count_;
      return Status::OK();
    }
    if (!sections_.empty() && partition_id < sections_.back().partition_id) {
      return Status::Corruption(
          "hash route sections are not ordered by partition");
    }
    for (const auto& section : sections_) {
      if (section.partition_id == partition_id) {
        return Status::Corruption(
            "hash route partition appears in multiple sections");
      }
    }

    sections_.push_back(Section{});
    Section& section = sections_.back();
    section.partition_id = partition_id;
    const size_t reserve_entries = ConsumeReserveHint(partition_id);
    if (reserve_entries > 0 &&
        reserve_entries <= std::numeric_limits<size_t>::max() /
                               kEncodedEntrySize) {
      section.payload.reserve(reserve_entries * kEncodedEntrySize);
    }
    EncodeEntry(&section.payload, hash_value, entry);
    ++entry_count_;
    return Status::OK();
  }

  bool empty() const { return sections_.empty(); }
  uint64_t entry_count() const { return entry_count_; }

  void AddDataBlockHandle(const BlockHandle& handle) {
    if (data_block_handles_.size() >= kHashInvalidBlockOrdinal) {
      return;
    }
    data_block_handles_.push_back(handle);
  }

  Slice Finish(std::string* output) const {
    BlockBuilder builder(/*block_restart_interval=*/1);
    for (const auto& section : sections_) {
      std::string key = EncodePartitionKey(section.partition_id);
      builder.Add(key, section.payload);
    }
    if (!data_block_handles_.empty()) {
      std::string handles_payload;
      PutVarint32(&handles_payload,
                  static_cast<uint32_t>(data_block_handles_.size()));
      for (const BlockHandle& handle : data_block_handles_) {
        handle.EncodeTo(&handles_payload);
      }
      builder.Add(DataBlockHandlesKey(), handles_payload);
    }
    *output = builder.Finish().ToString();
    return Slice(*output);
  }

  template <typename EntryVisitor>
  static Status ReadPartition(Block* block, const uint32_t partition_id,
                              EntryVisitor&& visitor) {
    if (block == nullptr) {
      return Status::NotFound("hash route shard block missing");
    }

    std::unique_ptr<MetaBlockIter> iter(block->NewMetaIterator());
    const std::string key = EncodePartitionKey(partition_id);
    iter->Seek(key);
    if (!iter->status().ok()) {
      return iter->status();
    }
    if (!iter->Valid() || iter->key().compare(Slice(key)) != 0) {
      return Status::NotFound("hash route partition missing");
    }
    return DecodeEntries(iter->value(), std::forward<EntryVisitor>(visitor));
  }

  static Status ReadPartition(Block* block, const uint32_t partition_id,
                              std::vector<HashRouteEntry>* entries) {
    if (entries == nullptr) {
      return Status::InvalidArgument("entries is null");
    }
    entries->clear();
    return ReadPartition(block, partition_id,
                         [entries](uint32_t hash_value,
                                   const HashFilterEntry& entry) {
                           entries->push_back(HashRouteEntry{hash_value, entry});
                           return Status::OK();
                         });
  }

  static std::string EncodePartitionKey(const uint32_t partition_id) {
    std::string key(4, '\0');
    key[0] = static_cast<char>((partition_id >> 24) & 0xff);
    key[1] = static_cast<char>((partition_id >> 16) & 0xff);
    key[2] = static_cast<char>((partition_id >> 8) & 0xff);
    key[3] = static_cast<char>(partition_id & 0xff);
    return key;
  }

  static Status ReadDataBlockHandles(Block* block,
                                     std::vector<BlockHandle>* handles) {
    if (handles == nullptr) {
      return Status::InvalidArgument("handles is null");
    }
    handles->clear();
    if (block == nullptr) {
      return Status::NotFound("hash route shard block missing");
    }

    std::unique_ptr<MetaBlockIter> iter(block->NewMetaIterator());
    const std::string key = DataBlockHandlesKey();
    iter->Seek(key);
    if (!iter->status().ok()) {
      return iter->status();
    }
    if (!iter->Valid() || iter->key().compare(Slice(key)) != 0) {
      return Status::NotFound("hash route data block handles missing");
    }

    Slice payload = iter->value();
    uint32_t handle_count = 0;
    if (!GetVarint32(&payload, &handle_count)) {
      return Status::Corruption("bad hash route data block handle count");
    }
    // Every encoded BlockHandle consumes at least one byte. Check this before
    // reserve() so a corrupt SST cannot request an unbounded allocation.
    if (handle_count > payload.size()) {
      return Status::Corruption(
          "hash route data block handle count exceeds payload");
    }
    handles->reserve(handle_count);
    for (uint32_t i = 0; i < handle_count; ++i) {
      BlockHandle handle;
      Status s = handle.DecodeFrom(&payload);
      if (!s.ok()) {
        handles->clear();
        return s;
      }
      handles->push_back(handle);
    }
    if (!payload.empty()) {
      handles->clear();
      return Status::Corruption("trailing hash route data block handle bytes");
    }
    return Status::OK();
  }

 private:
  static constexpr size_t kEncodedEntrySize =
      sizeof(uint32_t) + sizeof(uint16_t) + sizeof(uint16_t);

  struct Section {
    uint32_t partition_id = 0;
    std::string payload;
  };

  struct ReserveHint {
    uint32_t partition_id = 0;
    size_t count = 0;
  };

  size_t ConsumeReserveHint(const uint32_t partition_id) {
    for (auto it = reserve_hints_.begin(); it != reserve_hints_.end(); ++it) {
      if (it->partition_id == partition_id) {
        const size_t count = it->count;
        reserve_hints_.erase(it);
        return count;
      }
    }
    return 0;
  }

  static std::string DataBlockHandlesKey() {
    return std::string(4, static_cast<char>(0xff));
  }

  template <typename EntryVisitor>
  static Status DecodeEntries(Slice payload, EntryVisitor&& visitor) {
    while (!payload.empty()) {
      if (payload.size() < kEncodedEntrySize) {
        return Status::Corruption("bad hash route shard payload");
      }
      const uint32_t hash_value = DecodeFixed32(payload.data());
      const KSE kse(DecodeFixed16(payload.data() + sizeof(uint32_t)));
      const uint16_t block_ordinal =
          DecodeFixed16(payload.data() + sizeof(uint32_t) + sizeof(uint16_t));
      const Status s = visitor(hash_value,
                               HashFilterEntry(kse, block_ordinal));
      if (!s.ok()) {
        return s;
      }
      payload.remove_prefix(kEncodedEntrySize);
    }
    return Status::OK();
  }

  static void EncodeEntry(std::string* payload, const uint32_t hash_value,
                          const HashFilterEntry& entry) {
    PutFixed32(payload, hash_value);
    PutFixed16(payload, entry.kse.value);
    PutFixed16(payload, entry.block_ordinal);
  }

  std::vector<Section> sections_;
  std::vector<ReserveHint> reserve_hints_;
  std::vector<BlockHandle> data_block_handles_;
  uint64_t entry_count_ = 0;
};

inline constexpr char kHashRouteShardMetaBlockName[] =
    "rocksdb.hash_route_shard.v3";

}  // namespace ROCKSDB_NAMESPACE
