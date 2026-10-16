// Copyright (c) 2011-present, Facebook, Inc. All rights reserved.
// Licensed under the Apache 2.0 License (see LICENSE.Apache).
#pragma once

#include <array>
#include <atomic>
#include <memory>

#include "rocksdb/table.h"

namespace ROCKSDB_NAMESPACE {

// Exact accounting without making eight foreground readers contend on one
// cache line per data request. Thread slots may collide; each slot is atomic,
// so neither collisions nor thread exit can lose counts. Reset only when the
// benchmark/DB has stopped the operations being measured.
class RouteReadDataBlockCounter {
 public:
  void operator++() {
    ++ThreadRequestsValue();
    shards_[ThreadSlot()].value.fetch_add(1, std::memory_order_relaxed);
  }
  // Exact per-thread count across RouteRead counters. Bracketing one Get
  // excludes other threads even when the aggregate's atomic slots collide.
  static uint64_t ThreadRequests() { return ThreadRequestsValue(); }
  uint64_t load(std::memory_order order = std::memory_order_relaxed) const {
    uint64_t total = 0;
    for (const auto& shard : shards_) total += shard.value.load(order);
    return total;
  }
  void store(uint64_t value, std::memory_order order = std::memory_order_relaxed) {
    for (auto& shard : shards_) shard.value.store(0, order);
    shards_[0].value.store(value, order);
  }

 private:
  static uint64_t& ThreadRequestsValue() {
    thread_local uint64_t requests = 0;
    return requests;
  }
  static uint32_t ThreadSlot();
  struct alignas(64) Shard { std::atomic<uint64_t> value{0}; };
  std::array<Shard, 64> shards_;
};

// Counts logical DATA block requests, including checksum failures. Metadata
// opens and range payload reads are separate. DATA blocks are never cached.
struct RouteReadTableCounters {
  RouteReadDataBlockCounter data_block_requests;
  std::atomic<uint64_t> range_block_requests{0};
  std::atomic<uint64_t> metadata_bytes_read{0};
  std::atomic<uint64_t> coefficient_rescans{0};
  std::atomic<uint64_t> build_data_bytes_read{0};
};

// Explicit persisted protocol keys are required. The owning CF must generate
// them once and bind their generation in its Version before publishing files.
// This factory never falls back to a native SST reader or native Bloom/index.
struct RouteReadTableOptions {
  static const char* kName() { return "RouteReadTableOptions"; }
  size_t block_size = 8192;
  std::array<uint64_t, 4> hash_keys{{0, 0, 0, 0}};
  uint64_t hash_generation = 1;
  uint32_t normalization_id = 0;
  // One extra resident guard bit keeps a singleton's AMQ-only negative
  // admission below 0.01% before scheduler noise at the P99.99 boundary.
  // The SST already stores the same 16 prepared columns; disk bytes do not grow.
  uint8_t upper_columns = 14;
  uint8_t bottom_columns = 9;
  uint8_t prepared_columns = 16;
  uint8_t source_class_bits = 22;
  // Compatibility inputs only: the factory always resets these to disabled,
  // including programmatic construction and options-string reconfiguration.
  // Native filter/index blocks do not exist in the Route SST format; its AMQ
  // and exact block directory remain required resident read metadata.
  std::shared_ptr<Cache> block_cache;
  bool cache_index_and_filter_blocks = false;
  std::shared_ptr<RouteReadTableCounters> counters;
};

TableFactory* NewRouteReadTableFactory(const RouteReadTableOptions& options);

}  // namespace ROCKSDB_NAMESPACE
