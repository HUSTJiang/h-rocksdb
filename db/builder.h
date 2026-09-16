//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.
#pragma once
#include <limits>
#include <string>
#include <utility>
#include <vector>
#include <functional>

#include "db/range_tombstone_fragmenter.h"
#include "db/seqno_to_time_mapping.h"
#include "db/table_properties_collector.h"
#include "db/version_set.h"
#include "logging/event_logger.h"
#include "options/cf_options.h"
#include "rocksdb/comparator.h"
#include "rocksdb/env.h"
#include "rocksdb/listener.h"
#include "rocksdb/options.h"
#include "rocksdb/status.h"
#include "rocksdb/table_properties.h"
#include "rocksdb/types.h"
#include "table/scoped_arena_iterator.h"

namespace ROCKSDB_NAMESPACE {

struct FileMetaData;

class VersionSet;
class BlobFileAddition;
class SnapshotChecker;
class TableCache;
class TableBuilder;
class WritableFileWriter;
class InternalStats;
class BlobFileCompletionCallback;
class CompactionRangeDelAggregator;

// Build multiple output tables from one compaction stream. The selector is
// invoked for each already-compacted internal record and returns a lane index.
// Each record is added directly to its lane builder; no intermediate key/value
// materialization is performed. `is_range_del` is true for range tombstone
// sentinel keys (docs/epoch_simple_unified_design.md 7.5.8); returning
// `kBuildTableDropLane` skips the record (used by parallel leaf jobs for
// sentinels whose start key belongs to a different leaf, which that leaf's
// own job emits).
constexpr size_t kBuildTableDropLane = std::numeric_limits<size_t>::max();
using BuildTableLaneSelector = std::function<size_t(
    const ParsedInternalKey&, const Slice&, bool is_range_del)>;

// Sub-phase wall times and processed-record count of one BuildTableMulti
// call (epoch leaf-job observability; docs 7.5.8).
struct BuildTableMultiPhases {
  uint64_t seek_ns = 0;
  uint64_t loop_ns = 0;
  uint64_t finish_ns = 0;
  uint64_t records = 0;
};

Status BuildTableMulti(
    const std::string& dbname, VersionSet* versions,
    const ImmutableDBOptions& db_options, const TableBuilderOptions& tboptions,
    const FileOptions& file_options, TableCache* table_cache,
    InternalIterator* iter, const std::vector<uint64_t>& file_numbers,
    const BuildTableLaneSelector& lane_selector,
    std::vector<FileMetaData>* metas, std::vector<TableProperties>* properties,
    std::vector<std::string>* side_blocks,
    std::vector<SequenceNumber> snapshots,
    SequenceNumber earliest_write_conflict_snapshot,
    SequenceNumber job_snapshot, SnapshotChecker* snapshot_checker,
    bool paranoid_file_checks, InternalStats* internal_stats,
    IOStatus* io_status, const std::shared_ptr<IOTracer>& io_tracer,
    const SeqnoToTimeMapping& seqno_to_time_mapping,
    Env::IOPriority io_priority = Env::IO_LOW,
    const std::vector<bool>* lane_emit_route_side_block = nullptr,
    // Optional physical-lane rollover links. When present, the selector
    // returns the first lane of a logical output and a finished lane follows
    // this chain after it reaches its target size. A self-link disables
    // rollover for the final reserved lane.
    const std::vector<size_t>* lane_rollover = nullptr,
    // Optional pre-seeded range tombstone aggregator (docs 7.5.8). Parallel
    // leaf jobs seed one aggregator per leaf/group from the task-level
    // tombstone collection so `ShouldDelete()` sees every tombstone that
    // covers the leaf, including tombstones whose start key lies in an input
    // file the leaf's range filter skipped. When null a fresh (empty)
    // aggregator is created, preserving the single-pass fallback behavior.
    CompactionRangeDelAggregator* seeded_range_del_agg = nullptr,
    BuildTableMultiPhases* phases = nullptr,
    // Optional owning native Compaction. When present, its bottommost flag
    // decides whether the merge may drop point tombstones (and the versions
    // they cover); a null pointer keeps the conservative non-bottommost
    // semantics.
    const Compaction* compaction = nullptr);

// Convenience function for NewTableBuilder on the embedded table_factory.
TableBuilder* NewTableBuilder(const TableBuilderOptions& tboptions,
                              WritableFileWriter* file);

// Build a Table file from the contents of *iter.  The generated file
// will be named according to number specified in meta. On success, the rest of
// *meta will be filled with metadata about the generated table.
// If no data is present in *iter, meta->file_size will be set to
// zero, and no Table file will be produced.
//
// @param column_family_name Name of the column family that is also identified
//    by column_family_id, or empty string if unknown.
extern Status BuildTable(
    const std::string& dbname, VersionSet* versions,
    const ImmutableDBOptions& db_options, const TableBuilderOptions& tboptions,
    const FileOptions& file_options, TableCache* table_cache,
    InternalIterator* iter,
    std::vector<std::unique_ptr<FragmentedRangeTombstoneIterator>>
        range_del_iters,
    FileMetaData* meta, std::vector<BlobFileAddition>* blob_file_additions,
    std::vector<SequenceNumber> snapshots,
    SequenceNumber earliest_write_conflict_snapshot,
    SequenceNumber job_snapshot, SnapshotChecker* snapshot_checker,
    bool paranoid_file_checks, InternalStats* internal_stats,
    IOStatus* io_status, const std::shared_ptr<IOTracer>& io_tracer,
    BlobFileCreationReason blob_creation_reason,
    const SeqnoToTimeMapping& seqno_to_time_mapping,
    EventLogger* event_logger = nullptr, int job_id = 0,
    const Env::IOPriority io_priority = Env::IO_HIGH,
    TableProperties* table_properties = nullptr,
    Env::WriteLifeTimeHint write_hint = Env::WLTH_NOT_SET,
    const std::string* full_history_ts_low = nullptr,
    BlobFileCompletionCallback* blob_callback = nullptr,
    Version* version = nullptr, uint64_t* num_input_entries = nullptr,
    uint64_t* memtable_payload_bytes = nullptr,
    uint64_t* memtable_garbage_bytes = nullptr,
    // When false, range tombstones still feed the CompactionIterator (so
    // covered point keys are dropped) but are not serialized into the SST.
    // Used by the epoch slab system, which stores tombstones in a separate
    // lane SST (docs/hash_slab.md section 6.4).
    bool write_range_tombstones = true,
    // Preserve source lane fragments verbatim instead of applying the
    // compaction range-tombstone fragmenter. Used for Epoch compaction/flush lanes
    // where sequence-aware fragments must not be widened across overlaps.
    bool preserve_range_tombstones = false);

}  // namespace ROCKSDB_NAMESPACE
