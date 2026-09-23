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

#include "rocksdb/epoch_route_router.h"
#include "rocksdb/rocksdb_namespace.h"

#include <cstddef>
#include <cstdint>
#include <memory>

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

  // Global fanout f and number of non-bottom stages H, including stage0.
  // Stage0 is one shared partition; stage s has f^s partitions and bottom has
  // f^(H-1) routes. f^(H-1) must be <=32768.
  uint32_t fanout = 4;
  uint32_t non_bottom_stages = 4;

  // Spatial path assignment mode for non-bottom stages.
  PathAssignmentMode path_assignment_mode = PathAssignmentMode::kOrderedPrefix;

  // Ordered-prefix mode: number of leading user-key bytes used by the
  // prefix path extractor. 0 => full user key. Ignored when `route_router`
  // is set.
  uint32_t ordered_prefix_bytes = 0;

  // ---- custom route sharder (docs/epoch_simple_unified_design.md 7.5.9)
  //
  // Replaces the built-in GaussDB index-key route rule with a deterministic,
  // user-defined mapping. nullptr => built-in GaussDB router: the first 8
  // bytes of the index key are a 4-byte db_id followed by a 4-byte table_id,
  // and every key of one table shares a route. The router must stay alive for
  // the lifetime of the database and its identity (Name + EncodeConfig) is
  // persisted with the partition map, so reopening with a different router is
  // rejected.
  std::shared_ptr<const EpochRouteRouter> route_router;

  // GaussDB range-op contract enforcement (docs/epoch_gaussdb_route_design.md
  // section 4, O1; docs/epoch_gaussdb_single_table_read_design.md section 5).
  //
  // The contract says every range op on the epoch CF stays inside one
  // (db_id, table_id). Violating it is always *correct* -- the engine's
  // single-route fast paths verify route-key equality themselves and fall back
  // to the generic cross-route handling -- it only costs performance. Whole
  // relation ([P(rel), P(rel+1))) and whole database ([P(db,0), P(db+1,0)))
  // ranges are legitimate DWS operations that violate the strict letter of the
  // contract, so the default counts them
  // (EpochEngineMetrics::range_contract_fallback) and warns once. Set to true
  // to fail such a write with InvalidArgument instead.
  //
  // Independent of this switch, an empty range bound is always rejected on the
  // epoch CF: the managed CF comparator (GaussDB's packed index comparator) is
  // undefined for keys shorter than its routed metadata prefix, and the write
  // path orders the bounds with that comparator before the engine can see
  // them.
  bool strict_gaussdb_range_contract = false;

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


  // Number of adjacent final leaves handled by one leaf job (docs 7.5.8
  // "规模扩展"). 1 = one job per leaf, i.e. maximum parallelism. Larger
  // values amortize per-file open/seek metadata across a group and bound the
  // job queue when one task covers thousands of leaves; the group is a
  // contiguous leaf span, so its records still stream through one iterator
  // and one builder per leaf without any re-scan or buffering. 0 = default 1.
  uint32_t epoch_compaction_leaf_group = 1;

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
  // Per-route Cuckoo initial capacity. 131072 keeps normal flush/scatter
  // workloads below the growth threshold; trust-loss rebuild remains the
  // exceptional recovery path.
  uint64_t route_initial_capacity = 65536;

  // Capacity growth factor for predictable expansion (docs section 7.1).
  uint32_t route_growth_factor = 2;

  // Target load factor in percent used for capacity accounting and table
  // construction (docs section 7.1: 90).
  uint32_t route_target_load_factor_pct = 90;

  // Shared capacity budget Q for ALL routes, in logical entries
  // (docs section 7.2). 0 = unlimited.
  uint64_t route_capacity_limit = 0;

  SlabAccessMode slab_access_mode() const {
    return enable_slab_secondary_cache ? SlabAccessMode::kTwoTier
                                       : SlabAccessMode::kFullyResident;
  }
};

}  // namespace ROCKSDB_NAMESPACE
