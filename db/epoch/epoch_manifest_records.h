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
#include "table/epoch_slab/handle_types.h"
#include "table/epoch_slab/route_handle_locator.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {

// 105 is the first format emitted by the fully fact-driven writer.  The
// previous handle writer (104) is intentionally not replay-compatible: it
// lacks the owner/reverse-image publication facts required by this path.
constexpr uint32_t kEpochSlabManifestFormatVersion = 105;

enum class ManifestRecordKind : uint32_t {
  kConfig = 0,          // partition map + fanout/levels + seeds, at creation
  kPartitionFiles = 1,  // add/remove index entries for one (level, partition)
  kRouteDelta = 2,      // incremental Cuckoo/tombstone/sink-shift mutation
  kPrestageDelta = 3,   // PreStage buffer slot add / reset + key->slot delta
  // Handle-locator records (docs/handle_locator_design.md section 11.1).
  // New DBs write these; kRouteDelta/kPrestageDelta stay readable for old
  // MANIFESTs only. Handle mode never mixes KSE and handle payloads for one
  // route.
  kHandleFlush = 4,    // one flush: allocations + key -> handle updates
  kHandleScatter = 5,  // one scatter: input handle -> file/empty remap
  kHandleSink = 6,     // one sink: deleted keys + retired handles + shift
  kHandleSnapshot = 7,  // dense route image (rollover fold, rebase, rebuild)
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

// ---- handle-locator records (docs/handle_locator_design.md section 11.1)
// ----
//
// The codec verifies the CRC32C checksum before interpreting any field; the
// checksum itself is outside the checked span. Deltas are deterministically
// ordered (design section 13.5): allocations/remaps ascending by handle, key
// updates ascending by hash128, retired handles ascending.

// One key -> handle update of a flush batch or a snapshot image.
struct HandleKeyUpdate {
  std::string key;  // slab lookup key (MakeSlabLookupKey output)
  Handle handle = kHandleNull;
};

// One flush allocation: a fresh physical SST serving one route under a new
// handle (a prestage SST touched by N routes allocates one handle per route,
// aliasing the same file_number N times).
struct HandleAllocRecord {
  Handle handle = kHandleNull;
  uint64_t file_number = 0;
};

// One scatter remap: an existing handle keeps its identity and only its
// file/empty target changes. Keys and refcounts are untouched.
struct HandleRemapRecord {
  Handle handle = kHandleNull;
  uint64_t file_number = 0;  // ignored when empty == true
  bool empty = false;
};

// One dense locator image entry of a snapshot (non-retired entries install
// via ExtendAndRemap, retired entries re-retire one generation later).
struct HandleSnapshotEntry {
  Handle handle = kHandleNull;
  uint64_t file_number = 0;  // meaningful iff state == kFile
  HandleLocatorState state = HandleLocatorState::kInvalid;
};

struct HandleFlushPayload {
  uint64_t route = 0;
  uint64_t base_generation = 0;
  // Ascending by handle, consecutive from the old cursor; every file_number
  // non-zero (a transient PreStage slot file consumed inside the same batch
  // never enters the partition index; the dense cursor chain is the replay
  // invariant).
  std::vector<HandleAllocRecord> allocations;
  // Ascending by hash128; same-batch duplicate keys deduplicated (first wins).
  std::vector<HandleKeyUpdate> key_updates;
  // Range tombstones added by this publication (the route tombstone log
  // survives recovery; Get consults it before the fast path).
  std::vector<RouteTombstone> tombstones;
  std::vector<uint64_t> new_dirty_buckets;  // ascending
  RouteTrustState trust_state = RouteTrustState::kAvailable;
  // Resident table wins, else the recorded geometry; a null index never
  // means zero buckets.
  uint64_t bucket_count = 0;
  uint64_t cuckoo_capacity = 0;  // 0 = unfunded (only when Untrusted)
  uint32_t checksum = 0;         // wire field, filled by EncodeRecords
};

struct HandleScatterPayload {
  uint64_t route = 0;
  uint64_t base_generation = 0;
  // Ascending by handle; keys and refcounts untouched.
  std::vector<HandleRemapRecord> remaps;
  std::vector<uint64_t> new_dirty_buckets;  // ascending
  // Scatter never changes trust/capacity/index: the committed values must
  // equal the live ones or the delta is corrupt.
  RouteTrustState trust_state = RouteTrustState::kAvailable;
  uint64_t bucket_count = 0;
  uint32_t checksum = 0;  // wire field, filled by EncodeRecords
};

struct HandleSinkPayload {
  uint64_t route = 0;
  uint64_t base_generation = 0;
  // Ascending by hash128: keys whose newest version entered bottom.
  std::vector<std::string> deleted_keys;
  // Ascending: drained handles (a pure function of the refcounts; replay
  // recomputes and must agree exactly).
  std::vector<Handle> retired_handles;
  std::vector<uint64_t> new_dirty_buckets;  // ascending
  RouteTrustState trust_state = RouteTrustState::kAvailable;
  // 0 = unchanged tier.
  uint64_t bucket_count = 0;
  uint64_t cuckoo_capacity = 0;
  // Canonical-log shift advance, replayed on recovery.
  uint64_t sink_shift_delta = 0;
  uint32_t checksum = 0;  // wire field, filled by EncodeRecords
};

struct HandleSnapshotPayload {
  uint64_t route = 0;
  uint64_t generation = 0;  // absolute; installs forward-only
  uint64_t sink_shift = 0;
  uint64_t cuckoo_capacity = 0;
  RouteTrustState trust_state = RouteTrustState::kAvailable;
  // Resident table wins, else the recorded geometry.
  uint64_t bucket_count = 0;
  // Full key -> handle image, ascending by hash128; every handle imaged
  // non-retired or the record is corrupt.
  std::vector<HandleKeyUpdate> key_updates;
  std::vector<RouteTombstone> tombstones;  // complete tombstone image
  // Dense locator image ascending by handle; retired handles stay in the
  // image with state kRetired.
  std::vector<HandleSnapshotEntry> handles;
  // Complete dirty set ascending (the fold merges the whole chain).
  std::vector<uint64_t> dirty_buckets;
  // Allocator cursor after the image; must exceed the largest imaged handle.
  // May be kHandleMax + 1 (namespace fully consumed).
  uint32_t next_handle = 1;
  uint32_t checksum = 0;  // wire field, filled by EncodeRecords
};

struct EpochManifestRecord {
  ManifestRecordKind kind = ManifestRecordKind::kConfig;
  uint64_t record_seq = 0;
  ConfigPayload config;
  PartitionFilesPayload partition_files;
  RouteDeltaPayload route_delta;
  PrestageDeltaPayload prestage_delta;
  HandleFlushPayload handle_flush;
  HandleScatterPayload handle_scatter;
  HandleSinkPayload handle_sink;
  HandleSnapshotPayload handle_snapshot;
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
