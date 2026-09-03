// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).
//
// Epoch manifest records: one custom VersionEdit tag carries a framed
// stream of typed records that rebuild the partition index and route state
// after restart (docs/physical_sst_compaction_design.md "MANIFEST").
//
// Wire format of the tag payload:
//   record := kind:fixed32, record_seq:fixed64, payload_len:varint32, payload
//
// All records that belong to one atomic replacement unit (one flush, one
// scatter, one sink) ride the same VersionEdit as the RocksDB file edits.

#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "db/epoch/epoch_types.h"
#include "db/epoch/partition_map.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {

constexpr uint32_t kEpochSlabManifestFormatVersion = 103;

enum class ManifestRecordKind : uint32_t {
  kConfig = 0,          // partition map + fanout/levels + seeds, at creation
  kPartitionFiles = 1,  // add/remove index entries for one (level, partition)
  kRouteDelta = 2,      // incremental Cuckoo/tombstone/sink-shift mutation
  kPrestageDelta = 3,   // PreStage buffer slot add / reset + key->slot delta
};

struct ConfigPayload {
  uint32_t format_version = kEpochSlabManifestFormatVersion;
  PartitionMap map;
  bool enable_epoch_slab = false;
  bool slab_align_tags = false;
  uint64_t slab_hash_seed = 0;
};

struct PartitionFilesPayload {
  int level = 0;  // hash level, bottom uses route pseudo-level, or
                  // kTombstoneSstLevel for the tombstone SST list
  uint64_t partition = 0;
  bool add = true;
  // A file_number of zero is an explicit logical empty slot emitted by
  // scatter. It is replayed into the partition FIFO but never added to the
  // RocksDB Version as a physical file.
  std::vector<SstRef> files;
};

struct RouteDeltaPayload {
  uint64_t route = 0;
  uint64_t sink_shift_delta = 0;
  std::vector<RouteKeyEntry> inserts;
  std::vector<std::string> deletes;
  std::vector<RouteTombstone> tombstones;
  // Committed capacity tier of the route Cuckoo generation at this delta
  // (docs/route_cuckoo_collision_and_shrink_design.md section 11). Zero
  // means "unchanged". A capacity-only record (everything else empty) is
  // how a committed shrink/grow publication persists its tier; recovery
  // must never rebuild a route below this tier.
  uint64_t cuckoo_capacity = 0;
};

// PreStage buffer canonical delta (docs/prestage_buffer_design.md section
// 13). One flush installs one slot: reset=false, one add_slots entry and the
// key->slot inserts of that flush. One scatter clears the view: reset=true
// with empty contents; capacity_high_watermark carries the non-shrinking
// capacity tier across generations. Replaying the records rebuilds the slot
// table, the canonical key->slot image and the Cuckoo.
struct PrestageDeltaPayload {
  bool reset = false;
  uint64_t generation = 0;
  uint64_t capacity_high_watermark = 0;
  std::vector<SstRef> add_slots;
  std::vector<std::pair<std::string, uint32_t>> inserts;
};

struct EpochManifestRecord {
  ManifestRecordKind kind = ManifestRecordKind::kConfig;
  uint64_t record_seq = 0;
  ConfigPayload config;
  PartitionFilesPayload partition_files;
  RouteDeltaPayload route_delta;
  PrestageDeltaPayload prestage_delta;
};

void EncodeRecords(const std::vector<EpochManifestRecord>& records,
                   std::string* out);
Status DecodeRecords(const Slice& in, std::vector<EpochManifestRecord>* out);

// Reduces a complete replay stream to one canonical state image. The result
// contains no historical mutations: it is a config record followed by the
// current partition FIFOs and one latest-state record per touched route.
Status BuildManifestSnapshot(const std::vector<EpochManifestRecord>& replay,
                             std::vector<EpochManifestRecord>* snapshot);

void EncodeSstRef(const SstRef& ref, std::string* out);
Status DecodeSstRef(Slice* in, SstRef* ref);

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
