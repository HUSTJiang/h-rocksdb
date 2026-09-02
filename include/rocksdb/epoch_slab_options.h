// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).
//
// Epoch-Slab LSM options (docs/hash_slab.md section 16).
//
// These options are consumed by the Epoch-Slab layer. They are only read
// when `enable_epoch_system` is true; otherwise the database behaves as
// an unmodified RocksDB.

#pragma once

#include "rocksdb/rocksdb_namespace.h"

#include <cstddef>
#include <cstdint>

namespace ROCKSDB_NAMESPACE {

enum class PathAssignmentMode : uint8_t {
  kHash = 0,
  kOrderedPrefix = 1,
};

enum class SlabAccessMode : uint8_t {
  kFullyResident = 0,
  kTwoTier = 1,
};

struct EpochSlabOptions {
  // Master switch. When false the Epoch-Slab layer is fully inert and the
  // database is a standard RocksDB.
  bool enable_epoch_system = false;

  // Epoch Slab switch (docs section 7.0).
  bool enable_epoch_slab = true;

  // Secondary (EVS) access mode. false => fully DRAM resident. true =>
  // two-tier mode (not implemented; rejected at open).
  bool enable_slab_secondary_cache = false;

  // Global DRAM hard cap for all resident Slab retrieval + metadata bytes
  // (slab_enhance.md §16.2). Phase 1: no per-route quota; a route
  // whose full resident plane would exceed the cap stays `Unavailable`
  // (lookup returns kUnknown, route-local Registry/SST fallback). 0 = unlimited.



  uint64_t slab_memory_capacity_bytes =  0;

  // Global fanout f and number of non-bottom stages H. The logical compaction
  // cycle is C=f^H and the KSE/FIFO window is W=2*C. f^H must be <=32768.
  uint32_t fanout = 4;
  uint32_t non_bottom_stages = 4;

  // Spatial path assignment mode for non-bottom stages.
  PathAssignmentMode path_assignment_mode = PathAssignmentMode::kOrderedPrefix;

  // Ordered-prefix mode: number of leading user-key bytes used by the
  // prefix path extractor. 0 => full user key.
  uint32_t ordered_prefix_bytes = 0;

  // Stable seeds. 0 means "generate randomly at database creation and
  // persist"; existing databases must reopen with the persisted seed.
  uint64_t path_hash_seed = 0;
  uint64_t slab_hash_seed = 0;

  // Tag layout: false => packed 12-bit tags, true => aligned uint16_t tags.
  bool slab_align_tags = false;

  // BBHash parameters.
  double slab_bbhash_gamma = 2.0;
  uint32_t slab_mphf_max_retries = 8;
  uint64_t slab_shard_max_keys = 1 << 20;

  // Compaction output file size / builder limits.
  uint64_t target_file_size = 64ULL << 20;
  uint32_t max_open_partition_builders = 64;

  // Bounded pending flush/compaction queue (docs section 12.5). When the number
  // of pending groups exceeds this the scheduler reports backpressure.
  uint32_t max_pending_groups = 2;

  // Testing only: suppress opportunistic low-load H-1 sinks so a workload
  // can force recursive compaction trees to close directly into bottom.
  // Mandatory sink/compaction work is unaffected. Production default: false.
  bool disable_background_sink_for_testing = false;

  // ---- epoch compaction optimization (docs/compaction_optimization_design.md)
  //
  // Number of physical CompactionJob workers. 0 selects the documented
  // default min(max_background_compactions, CPU cores / 2) with a small
  // hard cap so background work cannot starve foreground Get/Put. A
  // coordinator always stays single-threaded; this only sizes the worker
  // pool that executes non-conflicting physical jobs in parallel.
  uint32_t epoch_compaction_workers = 0;

  // Testing only: disable scatter/sink trivial move so every task runs as a
  // physical CompactionJob (A/B correctness and performance baselines for
  // docs/compaction_optimization_design.md section 13).
  bool disable_trivial_move_for_testing = false;

  // Debug/testing: double-read every Get through a full-L0 merging
  // iterator oracle and assert agreement (docs section 9.5).
  bool verify_against_full_l0_oracle = false;

  // ---- route Cuckoo capacity management
  // (docs/epoch_get_and_cuckoo_capacity_design.md section 7) ----

  // Initial capacity of every route Cuckoo in logical entries (C0). All
  // routes share the same initial capacity; growth doubles it.
  uint64_t route_initial_capacity = 65536;

  // Capacity growth factor for predictable expansion (docs section 7.1).
  uint32_t route_growth_factor = 2;

  // Target load factor in percent used for capacity accounting and table
  // construction (docs section 7.1: 90).
  uint32_t route_target_load_factor_pct = 90;

  // Shared capacity budget Q for ALL routes, in logical entries
  // (docs section 7.2). 0 = unlimited.
  uint64_t route_capacity_limit = 0;

  // ---- PreStage buffer (docs/prestage_buffer_design.md) ----

  // Optional buffer layer between the memtable and Epoch stage 0. When set,
  // every flush produces one unpartitioned SST into the PreStage; after
  // `fanout` such SSTs the window is sealed and scattered into stage 0 in
  // one atomic publication. Requires enable_epoch_system and fanout <= 16.
  bool enable_epoch_prestage_buffer = false;

  // Initial PreStage Cuckoo capacity C0 in logical entries (the lowest
  // capacity tier). The documented default 8388608 covers a fanout=8 window
  // of 64 MiB memtables at ~100 B/KV without crossing the 80% predictive
  // growth watermark. Capacity only grows (power-of-two tiers) and never
  // shrinks.
  uint64_t prestage_cuckoo_initial_capacity = 8388608;

  SlabAccessMode slab_access_mode() const {
    return enable_slab_secondary_cache ? SlabAccessMode::kTwoTier
                                       : SlabAccessMode::kFullyResident;
  }
};

}  // namespace ROCKSDB_NAMESPACE
