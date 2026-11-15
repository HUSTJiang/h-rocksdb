//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include "db/builder.h"

#include <algorithm>
#include <array>
#include <deque>
#include <memory>
#include <vector>

#include "db/blob/blob_file_builder.h"
#include "db/compaction/compaction_iterator.h"
#include "db/dbformat.h"
#include "db/delta_consume_projection.h"
#include "db/event_helpers.h"
#include "db/internal_stats.h"
#include "db/merge_helper.h"
#include "db/output_validator.h"
#include "db/range_del_aggregator.h"
#include "db/table_cache.h"
#include "db/version_edit.h"
#include "file/file_util.h"
#include "file/filename.h"
#include "file/read_write_util.h"
#include "file/writable_file_writer.h"
#include "monitoring/iostats_context_imp.h"
#include "monitoring/thread_status_util.h"
#include "options/options_helper.h"
#include "rocksdb/db.h"
#include "rocksdb/env.h"
#include "rocksdb/iterator.h"
#include "rocksdb/options.h"
#include "rocksdb/table.h"
#include "rocksdb/utilities/tiered_sst_file_system.h"
#include "table/block_based/block_based_table_builder.h"
#include "table/format.h"
#include "table/internal_iterator.h"
#include "table/unique_id_impl.h"
#include "test_util/sync_point.h"
#include "util/stop_watch.h"
#include "utilities/transactions/gaussdb/gaussdb_db_rel_meta.h"

namespace ROCKSDB_NAMESPACE {

namespace {

// No cross-batch state: the last CU proof lives for this BuildTable only.
// A CU-wide absence certificate is the fast path. If an older SST occupies
// another offset/event in this CU, prove the whole requested native-key range
// disjoint instead. File bounds include range tombstones and both channels.
class DeltaFlushNoOlderData {
 public:
  explicit DeltaFlushNoOlderData(Version* version)
      : storage_(version->storage_info()) {}

  bool Prove(const Slice& key) {
    if (key.size() != 28) return false;
    if (ProveCu(key)) return true;
    return ProveExact(key, key);
  }

  bool Prove(const Slice& first, const Slice& last) {
    if (first.size() != 28 || last.size() != 28 ||
        memcmp(first.data(), last.data(), 16) != 0 || first.compare(last) > 0)
      return false;
    if (ProveCu(first)) return true;
    return ProveExact(first, last);
  }

 private:
  bool ProveExact(const Slice& first, const Slice& last) {
    std::array<Slice, 2> bounds{first, last};
    TEST_SYNC_POINT_CALLBACK("BuildTable::DeltaExactRangeProbe", &bounds);
    // Repeated points in an occupied CU often hit the same older SST. Its
    // immutable bounds are a reusable refusal certificate, never permission
    // to reclaim. The pinned Version owns both Slices for this job.
    if (blocker_valid_ && first.compare(blocker_last_) <= 0 &&
        last.compare(blocker_first_) >= 0) {
      TEST_SYNC_POINT("BuildTable::DeltaExactRangeCachedOverlap");
      return false;
    }
    // An absent first/last point alone cannot exclude old data in between.
    // Use the complete closed interval, including intervening events. An
    // overlap is inconclusive, never an authorization to read/drop old data.
    for (int level = 0; level < storage_->num_non_empty_levels(); ++level) {
      if (storage_->OverlapInLevel(level, &first, &last)) {
        RememberBlocker(level, first, last);
        return false;
      }
    }
    TEST_SYNC_POINT("BuildTable::DeltaExactRangeAbsence");
    return true;
  }

  void RememberBlocker(int level, const Slice& first, const Slice& last) {
    const auto& files = storage_->LevelFiles(level);
    auto begin = files.begin();
    if (level > 0) {
      begin = std::lower_bound(
          begin, files.end(), first,
          [](const FileMetaData* file, const Slice& key) {
            return file->largest.user_key().compare(key) < 0;
          });
    }
    for (auto it = begin; it != files.end(); ++it) {
      const Slice lower = (*it)->smallest.user_key();
      const Slice upper = (*it)->largest.user_key();
      if (first.compare(upper) <= 0 && last.compare(lower) >= 0) {
        blocker_first_ = lower;
        blocker_last_ = upper;
        blocker_valid_ = true;
        return;
      }
      if (level > 0) break;
    }
  }

  bool ProveCu(const Slice& key) {
    if (valid_ && memcmp(cu_.data(), key.data(), cu_.size()) == 0)
      return absent_;
    memcpy(cu_.data(), key.data(), cu_.size());
    valid_ = true;
    absent_ = true;
    blocker_valid_ = false;
    std::string next(cu_.data(), cu_.size());
    bool successor = false;
    for (size_t n = next.size(); n > 0; --n) {
      if (static_cast<unsigned char>(next[n - 1]) != 255) {
        ++next[n - 1];
        next.resize(n);
        successor = true;
        break;
      }
    }
    const Slice lower(cu_.data(), cu_.size()), upper(next);
    for (int level = 0; level < storage_->num_non_empty_levels(); ++level) {
      if (storage_->OverlapInLevel(level, &lower,
                                   successor ? &upper : nullptr)) {
        absent_ = false;
        break;
      }
    }
    return absent_;
  }

  VersionStorageInfo* storage_;
  std::array<char, 16> cu_{};
  bool valid_ = false;
  bool absent_ = false;
  bool blocker_valid_ = false;
  Slice blocker_first_, blocker_last_;
};

// A Delta flush already has the authoritative consume spans for all input
// memtables. A terminal consume older than every retained snapshot makes its
// covered values unobservable after materialization, even when a GC job holds
// its own synthetic snapshot. Newer consumes remain verbatim.
// Keep this filter local to one BuildTable call.
class DeltaMemtableReclaimFilter {
 public:
  using Run = MemTableRep::ConsumeRun;
  DeltaMemtableReclaimFilter(const std::vector<Run>* runs,
                             const std::vector<SequenceNumber>& snapshots,
                             SnapshotChecker* snapshot_checker,
                             SequenceNumber job_snapshot,
                             bool bytewise_key_order)
      : snapshots_(snapshots),
        snapshot_checker_(snapshot_checker),
        bytewise_key_order_(bytewise_key_order) {
    if (runs == nullptr || runs->empty()) return;
    if (!snapshots.empty())
      oldest_snapshot_ = *std::min_element(snapshots.begin(), snapshots.end());
    if (snapshot_checker_ && (!snapshot_checker_->UseCustomJobSnapshot() ||
                              !snapshot_checker_->HasStableTerminalKeyStates()))
      return;
    frontier_ = snapshot_checker_ ? job_snapshot : kMaxSequenceNumber;
    for (const auto& run : *runs) {
      if (run.first > run.last || run.sequence >= oldest_snapshot_ ||
          !DeltaConsumeVisibleInSnapshots(run.sequence, snapshots_,
                                          snapshot_checker_) ||
          (snapshot_checker_ &&
           snapshot_checker_->GetKeyState(run.sequence, frontier_) !=
               KeyState::kCommittedAndInJobSnapshot))
        continue;
      safe_runs_.push_back(run);
      has_kind_[run.affine] = true;
    }
    // FlushJob passes spans in native key order after OrderDeltaConsumeSpans
    // validates their disjoint ranges. Keep that order for the DATA sweep;
    // build only the identity permutation needed by CanElide and fallback
    // lookups.
    identity_order_.resize(safe_runs_.size());
    for (size_t n = 0; n < safe_runs_.size(); ++n) identity_order_[n] = n;
    std::sort(
        identity_order_.begin(), identity_order_.end(),
        [&](size_t a, size_t b) { return Less(safe_runs_[a], safe_runs_[b]); });
    enabled_ = !safe_runs_.empty();
  }
  bool enabled() const { return enabled_; }
  bool CanElide(const Run& run) const {
    if (snapshot_checker_) {
      // Freeze eligibility before the data channel: a later successful CSN
      // lookup must not erase a Delete after its Unknown Value was emitted.
      const auto safe =
          std::lower_bound(identity_order_.begin(), identity_order_.end(), run,
                           [&](size_t index, const Run& target) {
                             return Less(safe_runs_[index], target);
                           });
      if (safe == identity_order_.end() ||
          Identity(safe_runs_[*safe], run) != 0 ||
          safe_runs_[*safe].sequence != run.sequence ||
          safe_runs_[*safe].first != run.first ||
          safe_runs_[*safe].last != run.last)
        return false;
    }
    return enabled_ && !blocked_ && run.first <= run.last &&
           run.sequence < oldest_snapshot_ &&
           DeltaConsumeVisibleInSnapshots(run.sequence, snapshots_,
                                          snapshot_checker_) &&
           (!snapshot_checker_ ||
            snapshot_checker_->GetKeyState(run.sequence, frontier_) ==
                KeyState::kCommittedAndInJobSnapshot);
  }
  bool Drop(const Slice& key, SequenceNumber data_sequence) {
    if (!enabled_ || key.size() != 28) return false;
    if (!bytewise_key_order_) return DropByIdentity(key, data_sequence);
    if (has_last_key_ &&
        key.compare(Slice(last_key_.data(), last_key_.size())) < 0) {
      const auto candidate =
          std::lower_bound(safe_runs_.begin(), safe_runs_.end(), key,
                           [&](const Run& run, const Slice& target) {
                             return CompareBoundary(run, true, target) < 0;
                           });
      coverage_cursor_ = size_t(candidate - safe_runs_.begin());
    }
    memcpy(last_key_.data(), key.data(), key.size());
    has_last_key_ = true;

    while (coverage_cursor_ < safe_runs_.size() &&
           CompareBoundary(safe_runs_[coverage_cursor_], true, key) < 0) {
      ++coverage_cursor_;
      TEST_SYNC_POINT_CALLBACK(
          "DeltaMemtableReclaimFilter::CoverageIndexAdvance", nullptr);
    }
    for (size_t n = coverage_cursor_; n < safe_runs_.size(); ++n) {
      const auto& run = safe_runs_[n];
      if (CompareBoundary(run, false, key) > 0) break;
      if (CompareBoundary(run, true, key) < 0 || !Covers(run, key) ||
          run.sequence <= data_sequence)
        continue;
      if (snapshot_checker_ &&
          snapshot_checker_->GetKeyState(data_sequence, frontier_) !=
              KeyState::kCommittedAndInJobSnapshot) {
        blocked_ = true;
        return false;
      }
      TEST_SYNC_POINT_CALLBACK("DeltaMemtableReclaimFilter::CoverageCandidate",
                               nullptr);
      TEST_SYNC_POINT_CALLBACK("BuildTable::DeltaMemtableReclaim", nullptr);
      return true;
    }
    return false;
  }

 private:
  bool DropByIdentity(const Slice& key, SequenceNumber data_sequence) {
    const uint32_t offset = Offset(key);
    Run lookup;
    memcpy(lookup.cu.data(), key.data(), 16);
    memcpy(lookup.event.data(), key.data() + 20, lookup.event.size());
    for (unsigned kind = 0; kind < 2; ++kind) {
      if (!has_kind_[kind]) continue;
      lookup.affine = kind != 0;
      if (lookup.affine) {
        const uint64_t label = lookup.EventAt(0) - offset;
        for (unsigned n = 0; n < 8; ++n)
          lookup.event[n] = char(label >> (56 - 8 * n));
      }
      const auto begin =
          std::lower_bound(identity_order_.begin(), identity_order_.end(),
                           lookup, [&](size_t index, const Run& target) {
                             return Identity(safe_runs_[index], target) < 0;
                           });
      for (auto run = begin; run != identity_order_.end() &&
                             Identity(safe_runs_[*run], lookup) == 0;
           ++run) {
        const auto& candidate = safe_runs_[*run];
        if (candidate.sequence <= data_sequence) break;
        if (offset < candidate.first || offset > candidate.last) continue;
        if (snapshot_checker_ &&
            snapshot_checker_->GetKeyState(data_sequence, frontier_) !=
                KeyState::kCommittedAndInJobSnapshot) {
          blocked_ = true;
          return false;
        }
        TEST_SYNC_POINT_CALLBACK("BuildTable::DeltaMemtableReclaim", nullptr);
        return true;
      }
    }
    return false;
  }
  static int Identity(const Run& a, const Run& b) {
    const int cu = memcmp(a.cu.data(), b.cu.data(), 16);
    if (cu) return cu;
    if (a.affine != b.affine) return a.affine ? 1 : -1;
    return memcmp(a.event.data(), b.event.data(), 8);
  }
  static bool Less(const Run& a, const Run& b) {
    const int order = Identity(a, b);
    if (order) return order < 0;
    if (a.sequence != b.sequence) return a.sequence > b.sequence;
    return a.first < b.first;
  }
  static uint32_t Offset(const Slice& key) {
    return (uint32_t(uint8_t(key[16])) << 24) |
           (uint32_t(uint8_t(key[17])) << 16) |
           (uint32_t(uint8_t(key[18])) << 8) | uint8_t(key[19]);
  }
  static int CompareBoundary(const Run& run, bool last, const Slice& key) {
    const int cu = memcmp(run.cu.data(), key.data(), run.cu.size());
    if (cu) return cu;
    const uint32_t run_offset = last ? run.last : run.first;
    const uint32_t key_offset = Offset(key);
    if (run_offset != key_offset) return run_offset < key_offset ? -1 : 1;
    char event[8];
    if (run.affine)
      run.EncodeEventAt(event, run_offset);
    else
      memcpy(event, run.event.data(), sizeof(event));
    return memcmp(event, key.data() + 20, sizeof(event));
  }
  static bool Covers(const Run& run, const Slice& key) {
    const uint32_t offset = Offset(key);
    if (offset < run.first || offset > run.last) return false;
    char event[8];
    if (run.affine)
      run.EncodeEventAt(event, offset);
    else
      memcpy(event, run.event.data(), sizeof(event));
    return memcmp(event, key.data() + 20, sizeof(event)) == 0;
  }
  const std::vector<SequenceNumber>& snapshots_;
  SnapshotChecker* const snapshot_checker_;
  const bool bytewise_key_order_;
  SequenceNumber frontier_ = kMaxSequenceNumber;
  SequenceNumber oldest_snapshot_ = kMaxSequenceNumber;
  std::vector<Run> safe_runs_;
  // FlushJob validates these spans with OrderDeltaConsumeSpans before this
  // filter is built. Its non-overlapping native-key envelopes let the data
  // sweep advance this vector once instead of rescanning every event's full
  // consume history for every value. Identity lookup uses a sorted permutation
  // so the run vector itself needs only one additional size_t per safe span.
  std::vector<size_t> identity_order_;
  size_t coverage_cursor_ = 0;
  std::array<char, 28> last_key_{};
  bool has_kind_[2] = {false, false};
  bool enabled_ = false, blocked_ = false, has_last_key_ = false;
};
}  // namespace

class TableFactory;

TableBuilder* NewTableBuilder(const TableBuilderOptions& tboptions,
                              WritableFileWriter* file) {
  assert((tboptions.column_family_id ==
          TablePropertiesCollectorFactory::Context::kUnknownColumnFamily) ==
         tboptions.column_family_name.empty());
  return tboptions.ioptions.table_factory->NewTableBuilder(tboptions, file);
}

Status BuildTable(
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
    const SeqnoToTimeMapping& seqno_to_time_mapping, EventLogger* event_logger,
    int job_id, const Env::IOPriority io_priority,
    TableProperties* table_properties, Env::WriteLifeTimeHint write_hint,
    const std::string* full_history_ts_low,
    BlobFileCompletionCallback* blob_callback, Version* version,
    uint64_t* num_input_entries, uint64_t* memtable_payload_bytes,
    uint64_t* memtable_garbage_bytes,
    const std::vector<MemTableRep::ConsumeRun>* consume_spans,
    bool delta_reclaim_covers_older_memtables,
    uint64_t delta_folded_consume_entries) {
  assert((tboptions.column_family_id ==
          TablePropertiesCollectorFactory::Context::kUnknownColumnFamily) ==
         tboptions.column_family_name.empty());
  auto& mutable_cf_options = tboptions.moptions;
  auto& ioptions = tboptions.ioptions;
  // Reports the IOStats for flush for every following bytes.
  const size_t kReportFlushIOStatsEvery = 1048576;
  OutputValidator output_validator(
      tboptions.internal_comparator,
      /*enable_order_check=*/
      mutable_cf_options.check_flush_compaction_key_order,
      /*enable_hash=*/paranoid_file_checks);
  Status s;
  meta->fd.file_size = 0;
  iter->SeekToFirst();
  std::unique_ptr<CompactionRangeDelAggregator> range_del_agg(
      new CompactionRangeDelAggregator(&tboptions.internal_comparator,
                                       snapshots, full_history_ts_low));
  uint64_t num_unfragmented_tombstones = 0;
  uint64_t total_tombstone_payload_bytes = 0;
  for (auto& range_del_iter : range_del_iters) {
    num_unfragmented_tombstones +=
        range_del_iter->num_unfragmented_tombstones();
    total_tombstone_payload_bytes +=
        range_del_iter->total_tombstone_payload_bytes();
    range_del_agg->AddTombstones(std::move(range_del_iter));
  }

  std::string fname = TableFileName(ioptions.cf_paths, meta->fd.GetNumber(),
                                    meta->fd.GetPathId());
  std::vector<std::string> blob_file_paths;
  std::string file_checksum = kUnknownFileChecksum;
  std::string file_checksum_func_name = kUnknownFileChecksumFuncName;
  EventHelpers::NotifyTableFileCreationStarted(ioptions.listeners, dbname,
                                               tboptions.column_family_name,
                                               fname, job_id, tboptions.reason);
  Env* env = db_options.env;
  assert(env);
  FileSystem* fs = db_options.fs.get();
  assert(fs);

  TableProperties tp;
  bool table_file_created = false;
  if (iter->Valid() || !range_del_agg->IsEmpty() ||
      (consume_spans != nullptr && !consume_spans->empty())) {
    std::unique_ptr<CompactionFilter> compaction_filter;
    if (ioptions.compaction_filter_factory != nullptr &&
        ioptions.compaction_filter_factory->ShouldFilterTableFileCreation(
            tboptions.reason)) {
      CompactionFilter::Context context;
      context.is_full_compaction = false;
      context.is_manual_compaction = false;
      context.column_family_id = tboptions.column_family_id;
      context.reason = tboptions.reason;
      compaction_filter =
          ioptions.compaction_filter_factory->CreateCompactionFilter(context);
      if (compaction_filter != nullptr &&
          !compaction_filter->IgnoreSnapshots()) {
        s.PermitUncheckedError();
        return Status::NotSupported(
            "CompactionFilter::IgnoreSnapshots() = false is not supported "
            "anymore.");
      }
    }

    TableBuilder* builder;
    std::unique_ptr<WritableFileWriter> file_writer;
    {
      std::unique_ptr<FSWritableFile> file;
#ifndef NDEBUG
      bool use_direct_writes = file_options.use_direct_writes;
      TEST_SYNC_POINT_CALLBACK("BuildTable:create_file", &use_direct_writes);
#endif  // !NDEBUG
      FileOptions output_options = file_options;
      if (output_options.sst_file_placement == SstFilePlacement::kDefault) {
        output_options.sst_file_placement = tboptions.moptions.sst_local_storage
                                                ? SstFilePlacement::kLocal
                                                : SstFilePlacement::kRemote;
        output_options.sst_local_storage_budget =
            tboptions.moptions.sst_local_storage
                ? tboptions.moptions.sst_local_storage_budget
                : 0;
      }
      if (table_cache) {
        output_options.sst_local_storage_scope =
            table_cache->SstLocalStorageScope();
      }
      IOStatus io_s = NewWritableFile(fs, fname, &file, output_options);
      meta->sst_file_placement = output_options.sst_file_placement;
      if (io_s.ok() &&
          output_options.sst_file_placement == SstFilePlacement::kLocal) {
        // Admission can redirect a local output (capacity or checkpoint
        // barrier), so persist the route the filesystem actually selected.
        // A remote request never becomes local, so it needs no extra lookup.
        io_s = GetSstFilePlacement(fs, fname, &meta->sst_file_placement);
      }
      assert(s.ok());
      s = io_s;
      if (io_status->ok()) {
        *io_status = io_s;
      }
      if (!s.ok()) {
        EventHelpers::LogAndNotifyTableFileCreationFinished(
            event_logger, ioptions.listeners, dbname,
            tboptions.column_family_name, fname, job_id, meta->fd,
            kInvalidBlobFileNumber, tp, tboptions.reason, s, file_checksum,
            file_checksum_func_name);
        return s;
      }

      table_file_created = true;
      FileTypeSet tmp_set = ioptions.checksum_handoff_file_types;
      file->SetIOPriority(io_priority);
      file->SetWriteLifeTimeHint(write_hint);
      file_writer.reset(new WritableFileWriter(
          std::move(file), fname, file_options, ioptions.clock, io_tracer,
          ioptions.stats, ioptions.listeners,
          ioptions.file_checksum_gen_factory.get(),
          tmp_set.Contains(FileType::kTableFile), false));

      builder = NewTableBuilder(tboptions, file_writer.get());
    }

    auto ucmp = tboptions.internal_comparator.user_comparator();
    MergeHelper merge(
        env, ucmp, ioptions.merge_operator.get(), compaction_filter.get(),
        ioptions.logger, true /* internal key corruption is not ok */,
        snapshots.empty() ? 0 : snapshots.back(), snapshot_checker);

    std::unique_ptr<BlobFileBuilder> blob_file_builder(
        (mutable_cf_options.enable_blob_files &&
         tboptions.level_at_creation >=
             mutable_cf_options.blob_file_starting_level &&
         blob_file_additions)
            ? new BlobFileBuilder(
                  versions, fs, &ioptions, &mutable_cf_options, &file_options,
                  tboptions.db_id, tboptions.db_session_id, job_id,
                  tboptions.column_family_id, tboptions.column_family_name,
                  io_priority, write_hint, io_tracer, blob_callback,
                  blob_creation_reason, &blob_file_paths, blob_file_additions)
            : nullptr);

    const std::atomic<bool> kManualCompactionCanceledFalse{false};
    std::unique_ptr<DeltaMemtableReclaimFilter> reclaim_filter;
    if (consume_spans != nullptr && !consume_spans->empty()) {
      reclaim_filter = std::make_unique<DeltaMemtableReclaimFilter>(
          consume_spans, snapshots, snapshot_checker, job_snapshot,
          ucmp == BytewiseComparator());
    }

    CompactionIterator c_iter(
        iter, ucmp, &merge, kMaxSequenceNumber, &snapshots,
        earliest_write_conflict_snapshot, job_snapshot, snapshot_checker, env,
        ShouldReportDetailedTime(env, ioptions.stats),
        true /* internal key corruption is not ok */, range_del_agg.get(),
        blob_file_builder.get(), ioptions.allow_data_in_errors,
        ioptions.enforce_single_del_contracts,
        /*manual_compaction_canceled=*/kManualCompactionCanceledFalse,
        /*compaction=*/nullptr, compaction_filter.get(),
        /*shutting_down=*/nullptr, db_options.info_log, full_history_ts_low);

    // Used by Gaussdb: collect dbOid + relfileNode from user key META prefix.
    std::vector<DBRelMetaEntry> collected_db_rel_metas;
    if (tboptions.column_family_name == "delta" &&
        !ioptions.enable_delta_cf_acceleration) {
      c_iter.UseBaselineDeltaSnapshotChecks();
    }

    if (ioptions.enable_delta_local_lifecycle &&
        ioptions.merge_operator == nullptr) {
      c_iter.EnableDeltaCommittedDeletionFolding();
    }

    if (reclaim_filter && reclaim_filter->enabled()) {
      c_iter.SetDeltaMemtableReclaimPredicate(
          reclaim_filter.get(),
          [](void* context, const Slice& user_key,
             SequenceNumber data_sequence) {
            return static_cast<DeltaMemtableReclaimFilter*>(context)->Drop(
                user_key, data_sequence);
          });
    }

    std::unique_ptr<DeltaFlushNoOlderData> no_older_data;
    if (delta_reclaim_covers_older_memtables && version != nullptr &&
        range_del_agg->IsEmpty() && ucmp == BytewiseComparator() &&
        !ioptions.allow_ingest_behind && compaction_filter == nullptr) {
      no_older_data = std::make_unique<DeltaFlushNoOlderData>(version);
      if (consume_spans == nullptr &&
          DeltaJobAllStatesTerminal(iter, snapshot_checker, job_snapshot, &s)) {
        c_iter.SetNoOlderDataForReclaimPredicate(
            no_older_data.get(),
            [](void* context, const Slice& key, SequenceNumber) {
              return static_cast<DeltaFlushNoOlderData*>(context)->Prove(key);
            });
      }
    }

    c_iter.SeekToFirst();
    uint64_t direct_consume_entries = 0;
    if (consume_spans != nullptr && !consume_spans->empty()) {
      // Resolve the data channel before publishing consumes. Covered Values
      // are filtered by exact identity/sequence, and any retained non-Value
      // or unknown transaction state prevents consume elision. Never call
      // SeekToFirst twice: it advances CompactionIterator's version state.
      const bool has_data = c_iter.Valid();
      if (has_data) builder->DisableDeltaConsumeCoverageHints();
      bool only_values = true;
      for (; s.ok() && c_iter.Valid(); c_iter.Next()) {
        const Slice& key = c_iter.key();
        const Slice& value = c_iter.value();
        const ParsedInternalKey& ikey = c_iter.ikey();
        only_values &= ikey.type == kTypeValue;
        s = output_validator.Add(key, value);
        if (!s.ok()) break;
        builder->Add(key, value);
        s = meta->UpdateBoundaries(key, value, ikey.sequence, ikey.type);
        if (!s.ok()) break;
      }
      std::vector<std::string> consume_validator_keys;
      // Count the original input before terminal history folding or elision.
      direct_consume_entries += delta_folded_consume_entries;
      for (const auto& span : *consume_spans)
        direct_consume_entries += uint64_t(span.last) - span.first + 1;
      for (const auto& span : *consume_spans) {
        // The separate consume channel bypasses CompactionIterator's aborted
        // record filter. An aborted Delete has never hidden a committed Value
        // for any valid reader, including a retained snapshot or recovery.
        if (s.ok() && snapshot_checker &&
            snapshot_checker->HasStableTerminalKeyStates() &&
            snapshot_checker->GetKeyState(span.sequence, job_snapshot) ==
                KeyState::kAborted) {
          TEST_SYNC_POINT("BuildTable::DeltaAbortedConsumeElided");
          continue;
        }
        std::array<char, 28> user{};
        memcpy(user.data(), span.cu.data(), 16);
        for (unsigned n = 0; n < 4; ++n)
          user[16 + n] = char(span.first >> (24 - n * 8));
        span.EncodeEventAt(user.data() + 20, span.first);
        if (s.ok() && only_values && no_older_data && reclaim_filter &&
            reclaim_filter->CanElide(span)) {
          const Slice first(user.data(), user.size());
          bool absent;
          if (span.first == span.last) {
            absent = no_older_data->Prove(first);
          } else {
            auto last_user = user;
            for (unsigned n = 0; n < 4; ++n)
              last_user[16 + n] = char(span.last >> (24 - n * 8));
            span.EncodeEventAt(last_user.data() + 20, span.last);
            absent = no_older_data->Prove(
                first, Slice(last_user.data(), last_user.size()));
          }
          if (absent) {
            TEST_SYNC_POINT("BuildTable::DeltaConsumeElided");
            uint64_t count = uint64_t(span.last) - span.first + 1;
            TEST_SYNC_POINT_CALLBACK("BuildTable::DeltaConsumeElidedEntries", &count);
            continue;
          }
        }
        if (!s.ok()) break;
        const Slice cu(span.cu.data(), span.cu.size());
        const Slice event(span.event.data(), span.event.size());
        s = span.affine
            ? builder->AddAffineConsumeSpan(cu, event, span.sequence,
                                             span.first, span.last)
            : builder->AddConsumeSpan(cu, event, span.sequence,
                                      span.first, span.last);
        if (!s.ok()) break;
        InternalKey first_key(Slice(user.data(), user.size()), span.sequence,
                              kTypeDeletion);
        const std::string first_encoded = first_key.Encode().ToString();
        if (!has_data && tboptions.moptions.check_flush_compaction_key_order)
          consume_validator_keys.push_back(first_encoded);
        for (unsigned n = 0; n < 4; ++n)
          user[16 + n] = char(span.last >> (24 - n * 8));
        span.EncodeEventAt(user.data() + 20, span.last);
        InternalKey last_key(Slice(user.data(), user.size()), span.sequence,
                             kTypeDeletion);
        // Data and consume channels are each ordered, but are materialized
        // separately. A consume can precede the first data key or end before
        // the last one; the append-only point-boundary API would hide those
        // keys from file picking (including prepared deletes after recovery).
        meta->UpdateBoundariesForRange(first_key, last_key, span.sequence,
                                       tboptions.internal_comparator);
      }
      std::sort(consume_validator_keys.begin(), consume_validator_keys.end(),
                [&](const std::string& left, const std::string& right) {
                  return tboptions.internal_comparator.Compare(left, right) < 0;
                });
      for (const auto& key : consume_validator_keys) {
        if (!s.ok()) break;
        s = output_validator.Add(key, Slice());
      }
      direct_consume_entries += c_iter.num_input_entry_scanned();
    } else if (builder->SupportsDirectConsume()) {
      // Delta compaction input exposes point-consumption keys in the same
      // order as the ordinary internal stream. Keep validation and metadata
      // fences per key, while retaining the output as exact contiguous units.
      struct PendingConsume {
        std::array<char, 16> cu;
        std::array<char, 8> event;
        SequenceNumber sequence = 0;
        uint32_t first = 0;
        uint32_t last = 0;
        bool valid = false;
      } pending;
      auto flush_pending = [&]() {
        if (!pending.valid || !s.ok()) return;
        s = builder->AddConsumeSpan(
            Slice(pending.cu.data(), pending.cu.size()),
            Slice(pending.event.data(), pending.event.size()),
            pending.sequence, pending.first, pending.last);
        pending.valid = false;
      };
      for (; s.ok() && c_iter.Valid(); c_iter.Next()) {
        const Slice& key = c_iter.key();
        const Slice& value = c_iter.value();
        const ParsedInternalKey& ikey = c_iter.ikey();
        s = output_validator.Add(key, value);
        if (!s.ok()) break;
        bool is_consume = false;
        MemTableRep::ConsumeSpan skipped_span;
        const bool skipped_exact_span =
            c_iter.GetDeltaConsumeSpanForOutput(&skipped_span);
        if (key.size() == 36 && value.empty() &&
            ikey.type == kTypeDeletion) {
          MemTableRep::ConsumeSpan source_span;
          const uint32_t offset =
              (uint32_t(uint8_t(key[16])) << 24) |
              (uint32_t(uint8_t(key[17])) << 16) |
              (uint32_t(uint8_t(key[18])) << 8) | uint8_t(key[19]);
          is_consume = c_iter.GetCurrentConsumeSpan(&source_span) &&
                       source_span.sequence == ikey.sequence &&
                       source_span.first <= offset && offset <= source_span.last;
        }
        if (is_consume) {
          const uint32_t offset =
              (uint32_t(uint8_t(key[16])) << 24) |
              (uint32_t(uint8_t(key[17])) << 16) |
              (uint32_t(uint8_t(key[18])) << 8) | uint8_t(key[19]);
          if (skipped_exact_span) {
            // Compaction skipped the rest of one exact consume page. Preserve
            // the entire logical span in the output consume channel while
            // validating only the emitted first key.
            flush_pending();
            if (!s.ok()) break;
            memcpy(pending.cu.data(), skipped_span.cu.data(),
                   pending.cu.size());
            memcpy(pending.event.data(), skipped_span.event.data(),
                   pending.event.size());
            pending.sequence = skipped_span.sequence;
            pending.first = skipped_span.first;
            pending.last = skipped_span.last;
            pending.valid = true;
          } else {
            const bool extends =
                pending.valid && pending.sequence == ikey.sequence &&
                pending.last != UINT32_MAX && pending.last + 1 == offset &&
                memcmp(pending.cu.data(), key.data(), pending.cu.size()) == 0 &&
                memcmp(pending.event.data(), key.data() + 20,
                       pending.event.size()) == 0;
            if (extends) {
              pending.last = offset;
            } else {
              flush_pending();
              if (!s.ok()) break;
              memcpy(pending.cu.data(), key.data(), pending.cu.size());
              memcpy(pending.event.data(), key.data() + 20,
                     pending.event.size());
              pending.sequence = ikey.sequence;
              pending.first = pending.last = offset;
              pending.valid = true;
            }
          }
        } else {
          flush_pending();
          if (!s.ok()) break;
          builder->ObserveDeltaDataKey(ExtractUserKey(key));
          builder->AddOrdinary(key, value);
        }
        s = meta->UpdateBoundaries(key, value, ikey.sequence, ikey.type);
        if (!s.ok()) break;
        if (skipped_exact_span) {
          // The skipped consume records still define the SST's largest
          // boundary. Keep the footer range exact even though only the span's
          // first internal key was emitted to the validator.
          std::array<char, 28> last_user{};
          memcpy(last_user.data(), skipped_span.cu.data(), 16);
          last_user[16] = char(skipped_span.last >> 24);
          last_user[17] = char(skipped_span.last >> 16);
          last_user[18] = char(skipped_span.last >> 8);
          last_user[19] = char(skipped_span.last);
          memcpy(last_user.data() + 20, skipped_span.event.data(), 8);
          InternalKey last_key(
              Slice(last_user.data(), last_user.size()),
              skipped_span.sequence, kTypeDeletion);
          s = meta->UpdateBoundaries(last_key.Encode(), Slice(),
                                     skipped_span.sequence, kTypeDeletion);
          if (!s.ok()) break;
        }
        ++direct_consume_entries;
      }
      flush_pending();
    } else {
      for (; c_iter.Valid(); c_iter.Next()) {
      const Slice& key = c_iter.key();
      const Slice& value = c_iter.value();
      const ParsedInternalKey& ikey = c_iter.ikey();
      // Generate a rolling 64-bit hash of the key and values
      // Note :
      // Here "key" integrates 'sequence_number'+'kType'+'user key'.
      s = output_validator.Add(key, value);
      if (!s.ok()) {
        break;
      }
      builder->Add(key, value);

      s = meta->UpdateBoundaries(key, value, ikey.sequence, ikey.type);
      if (!s.ok()) {
        break;
      }

      if (ioptions.user_key_has_db_rel_meta) {
        DBRelMetaEntry::AppendIfNew(collected_db_rel_metas,
                                    ExtractUserKey(key));
      }

      // TODO(noetzli): Update stats after flush, too.
      if (io_priority == Env::IO_HIGH &&
          IOSTATS(bytes_written) >= kReportFlushIOStatsEvery) {
        ThreadStatusUtil::SetThreadOperationProperty(
            ThreadStatus::FLUSH_BYTES_WRITTEN, IOSTATS(bytes_written));
      }
      }
    }
    if (!s.ok()) {
      c_iter.status().PermitUncheckedError();
    } else if (!c_iter.status().ok()) {
      s = c_iter.status();
    }

    meta->db_rel_metas = std::move(collected_db_rel_metas);

    if (s.ok()) {
      auto range_del_it = range_del_agg->NewIterator();
      Slice last_tombstone_start_user_key{};
      for (range_del_it->SeekToFirst(); range_del_it->Valid();
           range_del_it->Next()) {
        auto tombstone = range_del_it->Tombstone();
        auto kv = tombstone.Serialize();
        builder->AddOrdinary(kv.first.Encode(), kv.second);
        InternalKey tombstone_end = tombstone.SerializeEndKey();
        meta->UpdateBoundariesForRange(kv.first, tombstone_end, tombstone.seq_,
                                       tboptions.internal_comparator);

        if (ioptions.user_key_has_db_rel_meta) {
          DBRelMetaEntry::AppendIfNew(
              meta->db_rel_metas, ExtractUserKey(kv.first.Encode()));
        }
        if (version) {
          if (last_tombstone_start_user_key.empty() ||
              ucmp->CompareWithoutTimestamp(last_tombstone_start_user_key,
                                            range_del_it->start_key()) < 0) {
            SizeApproximationOptions approx_opts;
            approx_opts.files_size_error_margin = 0.1;
            meta->compensated_range_deletion_size += versions->ApproximateSize(
                approx_opts, version, kv.first.Encode(), tombstone_end.Encode(),
                0 /* start_level */, -1 /* end_level */,
                TableReaderCaller::kFlush);
          }
          last_tombstone_start_user_key = range_del_it->start_key();
        }
      }
    }

    TEST_SYNC_POINT("BuildTable:BeforeFinishBuildTable");
    const bool empty = builder->IsEmpty();
    if (num_input_entries != nullptr) {
      *num_input_entries =
          (consume_spans != nullptr && !consume_spans->empty())
              ? direct_consume_entries
              : c_iter.num_input_entry_scanned() + num_unfragmented_tombstones;
    }
    if (!s.ok() || empty) {
      builder->Abandon();
    } else {
      std::string seqno_time_mapping_str;
      seqno_to_time_mapping.Encode(
          seqno_time_mapping_str, meta->fd.smallest_seqno,
          meta->fd.largest_seqno, meta->file_creation_time);
      builder->SetSeqnoTimeTableProperties(
          seqno_time_mapping_str,
          ioptions.compaction_style == CompactionStyle::kCompactionStyleFIFO
              ? meta->file_creation_time
              : meta->oldest_ancester_time);
      s = builder->Finish();
    }
    if (io_status->ok()) {
      *io_status = builder->io_status();
    }

    if (s.ok() && !empty) {
      uint64_t file_size = builder->FileSize();
      meta->fd.file_size = file_size;
      meta->marked_for_compaction = builder->NeedCompact();
      assert(meta->fd.GetFileSize() > 0);
      tp = builder
               ->GetTableProperties();  // refresh now that builder is finished
      if (tp.num_range_deletions == 0) {
        const auto fence_it =
            tp.user_collected_properties.find("cudesc.column_cu_fences");
        if (fence_it != tp.user_collected_properties.end()) {
          DecodeCudescColumnCuFences(fence_it->second,
                                     &meta->cudesc_column_fences);
        }
      }
      if (memtable_payload_bytes != nullptr &&
          memtable_garbage_bytes != nullptr) {
        const CompactionIterationStats& ci_stats = c_iter.iter_stats();
        uint64_t total_payload_bytes = ci_stats.total_input_raw_key_bytes +
                                       ci_stats.total_input_raw_value_bytes +
                                       total_tombstone_payload_bytes;
        uint64_t total_payload_bytes_written =
            (tp.raw_key_size + tp.raw_value_size);
        // Prevent underflow, which may still happen at this point
        // since we only support inserts, deletes, and deleteRanges.
        if (total_payload_bytes_written <= total_payload_bytes) {
          *memtable_payload_bytes = total_payload_bytes;
          *memtable_garbage_bytes =
              total_payload_bytes - total_payload_bytes_written;
        } else {
          *memtable_payload_bytes = 0;
          *memtable_garbage_bytes = 0;
        }
      }
      if (table_properties) {
        *table_properties = tp;
      }
    }
    delete builder;

    // Finish and check for file errors
    TEST_SYNC_POINT("BuildTable:BeforeSyncTable");
    if (s.ok() && !empty) {
      StopWatch sw(ioptions.clock, ioptions.stats, TABLE_SYNC_MICROS);
      *io_status = file_writer->Sync(ioptions.use_fsync);
    }
    TEST_SYNC_POINT("BuildTable:BeforeCloseTableFile");
    if (s.ok() && io_status->ok() && !empty) {
      *io_status = file_writer->Close();
    }
    if (s.ok() && io_status->ok() && !empty) {
      // Add the checksum information to file metadata.
      meta->file_checksum = file_writer->GetFileChecksum();
      meta->file_checksum_func_name = file_writer->GetFileChecksumFuncName();
      file_checksum = meta->file_checksum;
      file_checksum_func_name = meta->file_checksum_func_name;
      // Set unique_id only if db_id and db_session_id exist
      if (!tboptions.db_id.empty() && !tboptions.db_session_id.empty()) {
        if (!GetSstInternalUniqueId(tboptions.db_id, tboptions.db_session_id,
                                    meta->fd.GetNumber(), &(meta->unique_id))
                 .ok()) {
          // if failed to get unique id, just set it Null
          meta->unique_id = kNullUniqueId64x2;
        }
      }
    }

    if (s.ok()) {
      s = *io_status;
    }

    if (blob_file_builder) {
      if (s.ok()) {
        s = blob_file_builder->Finish();
      } else {
        blob_file_builder->Abandon(s);
      }
      blob_file_builder.reset();
    }

    // TODO Also check the IO status when create the Iterator.

    TEST_SYNC_POINT("BuildTable:BeforeOutputValidation");
    if (s.ok() && !empty) {
      // Verify that the table is usable
      // We set for_compaction to false and don't OptimizeForCompactionTableRead
      // here because this is a special case after we finish the table building.
      // No matter whether use_direct_io_for_flush_and_compaction is true,
      // the goal is to cache it here for further user reads.
      ReadOptions read_options;
      std::unique_ptr<InternalIterator> it(table_cache->NewIterator(
          read_options, file_options, tboptions.internal_comparator, *meta,
          nullptr /* range_del_agg */, mutable_cf_options.prefix_extractor,
          nullptr,
          (internal_stats == nullptr) ? nullptr
                                      : internal_stats->GetFileReadHist(0),
          TableReaderCaller::kFlush, /*arena=*/nullptr,
          /*skip_filter=*/false, tboptions.level_at_creation,
          MaxFileSizeForL0MetaPin(mutable_cf_options),
          /*smallest_compaction_key=*/nullptr,
          /*largest_compaction_key*/ nullptr,
          /*allow_unprepared_value*/ false));
      s = it->status();
      if (s.ok() && paranoid_file_checks) {
        OutputValidator file_validator(tboptions.internal_comparator,
                                       /*enable_order_check=*/true,
                                       /*enable_hash=*/true);
        for (it->SeekToFirst(); it->Valid(); it->Next()) {
          // Generate a rolling 64-bit hash of the key and values
          file_validator.Add(it->key(), it->value()).PermitUncheckedError();
        }
        s = it->status();
        if (s.ok() && !output_validator.CompareValidator(file_validator)) {
          s = Status::Corruption("Paranoid checksums do not match");
        }
      }
    }
  }

  // Check for input iterator errors
  if (!iter->status().ok()) {
    s = iter->status();
  }

  if (!s.ok() || meta->fd.GetFileSize() == 0) {
    TEST_SYNC_POINT("BuildTable:BeforeDeleteFile");

    constexpr IODebugContext* dbg = nullptr;

    if (table_file_created) {
      Status ignored = fs->DeleteFile(fname, IOOptions(), dbg);
      ignored.PermitUncheckedError();
    }

    assert(blob_file_additions || blob_file_paths.empty());

    if (blob_file_additions) {
      for (const std::string& blob_file_path : blob_file_paths) {
        Status ignored = DeleteDBFile(&db_options, blob_file_path, dbname,
                                      /*force_bg=*/false, /*force_fg=*/false);
        ignored.PermitUncheckedError();
        TEST_SYNC_POINT("BuildTable::AfterDeleteFile");
      }
    }
  }

  Status status_for_listener = s;
  if (meta->fd.GetFileSize() == 0) {
    fname = "(nil)";
    if (s.ok()) {
      status_for_listener = Status::Aborted("Empty SST file not kept");
    }
  }
  // Output to event logger and fire events.
  EventHelpers::LogAndNotifyTableFileCreationFinished(
      event_logger, ioptions.listeners, dbname, tboptions.column_family_name,
      fname, job_id, meta->fd, meta->oldest_blob_file_number, tp,
      tboptions.reason, status_for_listener, file_checksum,
      file_checksum_func_name);

  return s;
}

}  // namespace ROCKSDB_NAMESPACE
