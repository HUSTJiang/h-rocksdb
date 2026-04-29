#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "table/block_based/block.h"
#include "table/block_based/block_builder.h"
#include "util/coding.h"
#include "util/kse_helper.h"

namespace ROCKSDB_NAMESPACE {

struct HashRouteEntry {
  uint32_t hash_value = 0;
  KSE kse;
};

class HashRouteShardBuilder {
 public:
  void Add(const uint32_t partition_id, const uint32_t hash_value, const KSE kse) {
    if (!sections_.empty() && sections_.back().partition_id == partition_id) {
      Section& section = sections_.back();
      if (section.has_last_hash && section.last_hash_value == hash_value) {
        return;
      }
      PutFixed32(&section.payload, hash_value);
      PutFixed16(&section.payload, kse.value);
      section.last_hash_value = hash_value;
      section.has_last_hash = true;
      return;
    }

    sections_.push_back(Section{});
    Section& section = sections_.back();
    section.partition_id = partition_id;
    PutFixed32(&section.payload, hash_value);
    PutFixed16(&section.payload, kse.value);
    section.last_hash_value = hash_value;
    section.has_last_hash = true;
  }

  bool empty() const { return sections_.empty(); }

  Slice Finish(std::string* output) const {
    BlockBuilder builder(/*block_restart_interval=*/1);
    for (const auto& section : sections_) {
      std::string key = EncodePartitionKey(section.partition_id);
      builder.Add(key, section.payload);
    }
    *output = builder.Finish().ToString();
    return Slice(*output);
  }

  static Status ReadPartition(Block* block, const uint32_t partition_id,
                              std::vector<HashRouteEntry>* entries) {
    if (entries == nullptr) {
      return Status::InvalidArgument("entries is null");
    }
    entries->clear();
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
    return DecodeEntries(iter->value(), entries);
  }

  static std::string EncodePartitionKey(const uint32_t partition_id) {
    std::string key(4, '\0');
    key[0] = static_cast<char>((partition_id >> 24) & 0xff);
    key[1] = static_cast<char>((partition_id >> 16) & 0xff);
    key[2] = static_cast<char>((partition_id >> 8) & 0xff);
    key[3] = static_cast<char>(partition_id & 0xff);
    return key;
  }

 private:
  struct Section {
    uint32_t partition_id = 0;
    std::string payload;
    uint32_t last_hash_value = 0;
    bool has_last_hash = false;
  };

  static Status DecodeEntries(Slice payload,
                              std::vector<HashRouteEntry>* entries) {
    while (!payload.empty()) {
      if (payload.size() < sizeof(uint32_t) + sizeof(uint16_t)) {
        return Status::Corruption("bad hash route shard payload");
      }
      HashRouteEntry entry;
      entry.hash_value = DecodeFixed32(payload.data());
      entry.kse = KSE(DecodeFixed16(payload.data() + sizeof(uint32_t)));
      entries->push_back(entry);
      payload.remove_prefix(sizeof(uint32_t) + sizeof(uint16_t));
    }
    return Status::OK();
  }

  std::vector<Section> sections_;
};

inline constexpr char kHashRouteShardMetaBlockName[] =
    "rocksdb.hash_route_shard.v1";

}  // namespace ROCKSDB_NAMESPACE
