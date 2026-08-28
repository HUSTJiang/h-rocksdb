// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//
// KSE Epoch Engine (docs/physical_sst_compaction_design.md).
//
// Flush: group memtable entries per L0 partition, assign KSE = E_adj(route)
// (before the append), build one SST per touched partition plus one
// tombstone SST, update route Cuckoo/tombstone state, publish the snapshot.
//
// Scatter (partition count >= fanout, levels 0..H-2): merge the f oldest
// SSTs, redistribute newest-per-key entries to child partitions, one output
// SST per child. The Cuckoo index is never touched.
//
// Sink (route partition at level H-1): merge all its SSTs with the
// overlapping bottom SSTs, write one bottom output, delete the sinked keys
// from the route Cuckoo and advance the route's sink shift.

#include "db/epoch/epoch_engine.h"

#include <algorithm>
#include <cstring>
#include <functional>
#include <limits>
#include <map>
#include <set>
#include <unordered_map>

#include "db/builder.h"
#include "db/column_family.h"
#include "db/compaction/compaction.h"
#include "db/compaction/compaction_job.h"
#include "db/db_impl/db_impl.h"
#include "db/dbformat.h"
#include "db/epoch/epoch_algebra.h"
#include "db/job_context.h"
#include "db/range_tombstone_fragmenter.h"
#include "db/snapshot_checker.h"
#include "db/snapshot_impl.h"
#include "db/table_cache.h"
#include "db/version_edit.h"
#include "db/version_set.h"
#include "db/write_controller.h"
#include "file/filename.h"
#include "logging/logging.h"
#include "monitoring/statistics.h"
#include "rocksdb/system_clock.h"
#include "table/epoch_slab/route_latest_index.h"
#include "table/merging_iterator.h"
#include "table/scoped_arena_iterator.h"
#include "table/table_builder.h"
#include "test_util/sync_point.h"
#include "util/coding.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {

namespace {

std::atomic<uint64_t> g_epoch_lookup_file_calls{0};
std::atomic<uint64_t> g_epoch_fallback_gets{0};
const bool kCollectLookupFileStats =
    std::getenv("EPOCH_SLAB_COLLECT_STATS") != nullptr;

// Stall writes at 3/4 of the uint16 KSE window. The cumulative slot count
// D_{H-1} of any route bounds every live delta; staying below the threshold
// keeps mod-window decoding exact even with flushes in flight.
constexpr uint64_t kKsePressureStall = 3 * (kKseWindow / 4);

// ---------------------------------------------------------------------
// In-memory internal iterator used to feed SST builds with grouped data.
// ---------------------------------------------------------------------
class VectorInternalIterator : public InternalIterator {
 public:
  VectorInternalIterator(std::vector<std::pair<std::string, std::string>> rows,
                         const InternalKeyComparator* icmp)
      : rows_(std::move(rows)), icmp_(icmp) {}

  bool Valid() const override {
    return index_ >= 0 && index_ < static_cast<long>(rows_.size());
  }
  void SeekToFirst() override { index_ = 0; }
  void SeekToLast() override { index_ = static_cast<long>(rows_.size()) - 1; }
  void Seek(const Slice& target) override {
    const std::string t(target.data(), target.size());
    auto it =
        std::lower_bound(rows_.begin(), rows_.end(), t,
                         [this](const std::pair<std::string, std::string>& row,
                                const std::string& target_key) {
                           return icmp_->Compare(row.first, target_key) < 0;
                         });
    index_ = static_cast<long>(it - rows_.begin());
  }
  void SeekForPrev(const Slice& target) override {
    const std::string t(target.data(), target.size());
    auto it = std::upper_bound(
        rows_.begin(), rows_.end(), t,
        [this](const std::string& target_key,
               const std::pair<std::string, std::string>& row) {
          return icmp_->Compare(target_key, row.first) < 0;
        });
    index_ = static_cast<long>(it - rows_.begin()) - 1;
  }
  void Next() override { index_++; }
  void Prev() override { index_--; }
  Slice key() const override { return Slice(rows_[index_].first); }
  Slice value() const override { return Slice(rows_[index_].second); }
  Status status() const override { return Status::OK(); }

 private:
  std::vector<std::pair<std::string, std::string>> rows_;
  const InternalKeyComparator* icmp_;
  long index_ = 0;
};

// ---------------------------------------------------------------------
// Get machinery.
// ---------------------------------------------------------------------
struct GetState {
  GetState(ColumnFamilyData* cfd, Logger* info_log, Statistics* statistics,
           SystemClock* clock, const ReadOptions& read_opts,
           SequenceNumber snapshot_seq, const Slice& user_key,
           PinnableSlice* value_slice, ReadCallback* read_cb)
      : ucmp(cfd->user_comparator()),
        icmp(&cfd->internal_comparator()),
        table_cache(cfd->table_cache()),
        prefix_extractor(&cfd->GetLatestMutableCFOptions()->prefix_extractor),
        ro(read_opts),
        snapshot(snapshot_seq),
        key(user_key),
        value(value_slice),
        callback(read_cb),
        lkey(user_key, snapshot_seq) {
    get_context.emplace(ucmp, /*merge_operator=*/nullptr, info_log, statistics,
                        GetContext::kNotFound, user_key, value_slice,
                        /*columns=*/nullptr, /*value_found=*/nullptr,
                        &merge_context,
                        /*do_merge=*/true, &max_covering_tombstone_seq, clock,
                        /*seq=*/nullptr, /*pinned_iters_mgr=*/nullptr, read_cb,
                        /*is_blob_index=*/nullptr, /*tracing_get_id=*/0,
                        /*blob_fetcher=*/nullptr);
  }

  const Comparator* ucmp;
  const InternalKeyComparator* icmp;
  TableCache* table_cache;
  const std::shared_ptr<const SliceTransform>* prefix_extractor;
  ReadOptions ro;
  SequenceNumber snapshot;
  Slice key;
  PinnableSlice* value;
  ReadCallback* callback;
  LookupKey lkey;
  MergeContext merge_context;
  SequenceNumber max_covering_tombstone_seq = 0;
  std::optional<GetContext> get_context;

  Status LookupFile(const FileMetaData& f) {
    if (kCollectLookupFileStats) {
      g_epoch_lookup_file_calls.fetch_add(1, std::memory_order_relaxed);
    }
    return table_cache->Get(ro, *icmp, f, lkey.internal_key(), &*get_context,
                            *prefix_extractor,
                            /*file_read_hist=*/nullptr, /*skip_filters=*/false,
                            /*level=*/0,
                            /*max_file_size_for_l0_meta_pin=*/0);
  }

  bool Terminal() const {
    const GetContext::GetState st = get_context->State();
    return st == GetContext::kFound || st == GetContext::kDeleted ||
           st == GetContext::kUnexpectedBlobIndex;
  }
};

Status FinishGet(GetState* st) {
  switch (st->get_context->State()) {
    case GetContext::kFound:
      if (!st->value->IsPinned()) st->value->PinSelf();
      return Status::OK();
    case GetContext::kMerge:
      return Status::Corruption("epoch get: merge state without operator");
    default:
      return Status::NotFound();
  }
}

FileMetaData MakeFileMeta(const SstRef& ref, VersionStorageInfo* storage) {
  FileMetaData f;
  if (storage != nullptr) {
    FileMetaData* resident = storage->GetFileMetaDataByNumber(ref.file_number);
    if (resident != nullptr) return *resident;
  }
  f.fd = FileDescriptor(ref.file_number, ref.path_id, ref.file_size,
                        ref.smallest_seqno, ref.largest_seqno);
  if (!ref.smallest_internal_key.empty()) {
    f.smallest.DecodeFrom(ref.smallest_internal_key);
  }
  if (!ref.largest_internal_key.empty()) {
    f.largest.DecodeFrom(ref.largest_internal_key);
  }
  f.epoch_number = ref.epoch_number;
  return f;
}

}  // namespace

uint64_t EpochLookupFileCalls() {
  return g_epoch_lookup_file_calls.load(std::memory_order_relaxed);
}
void ResetEpochLookupFileCalls() {
  g_epoch_lookup_file_calls.store(0, std::memory_order_relaxed);
}
uint64_t EpochFallbackGets() {
  return g_epoch_fallback_gets.load(std::memory_order_relaxed);
}
void ResetEpochFallbackGets() {
  g_epoch_fallback_gets.store(0, std::memory_order_relaxed);
}

// ---------------------------------------------------------------------
// EpochFlushContext
// ---------------------------------------------------------------------

class EpochFlushContext::Impl {
 public:
  friend class ROCKSDB_NAMESPACE::DBImpl;
  friend class ROCKSDB_NAMESPACE::epoch::EpochEngine;

  explicit Impl(EpochEngine* engine) : engine_(engine) {}

  Status BuildAndStage(ColumnFamilyData* cfd, const MutableCFOptions& moptions,
                       const FileOptions& fopts,
                       const std::vector<MemTable*>& mems,
                       const std::vector<SequenceNumber>& existing_snapshots,
                       SequenceNumber job_snapshot,
                       SnapshotChecker* snapshot_checker);

  EpochEngine* engine_;
  bool built_ = false;
  // Immutable delta: filled by BuildAndStage, detached by TakeDelta. No
  // publishable snapshot, no staged route state, no KSE assignment happens
  // here (docs/epoch_publication_consistency.md section 6.4).
  std::shared_ptr<FlushEpochDelta> delta_;
};

EpochFlushContext::~EpochFlushContext() = default;

Status EpochFlushContext::BuildAndStage(
    ColumnFamilyData* cfd, const MutableCFOptions& moptions,
    const FileOptions& fopts, const std::vector<MemTable*>& mems,
    const std::vector<SequenceNumber>& existing_snapshots,
    SequenceNumber job_snapshot, SnapshotChecker* snapshot_checker,
    const std::vector<size_t>& mem_ids) {
  (void)mem_ids;
  return impl_->BuildAndStage(cfd, moptions, fopts, mems, existing_snapshots,
                              job_snapshot, snapshot_checker);
}

std::shared_ptr<FlushEpochDelta> EpochFlushContext::TakeDelta() {
  return std::move(impl_->delta_);
}

uint64_t EpochFlushContext::first_file_number() const {
  if (impl_->delta_ == nullptr) return 0;
  if (impl_->delta_->tombstone_ref.has_value()) {
    return impl_->delta_->tombstone_ref->file_number;
  }
  return impl_->delta_->output_refs.empty()
             ? 0
             : impl_->delta_->output_refs.front().second.file_number;
}

Status EpochFlushContext::Impl::BuildAndStage(
    ColumnFamilyData* cfd, const MutableCFOptions& moptions,
    const FileOptions& fopts, const std::vector<MemTable*>& mems,
    const std::vector<SequenceNumber>& existing_snapshots,
    SequenceNumber job_snapshot, SnapshotChecker* snapshot_checker) {
  EpochEngine* engine = engine_;
  const uint32_t cfid = cfd->GetID();
  PartitionMap map_copy = engine->partition_map_;
  auto delta = std::make_shared<FlushEpochDelta>();

  // ---- group memtable point entries per L0 partition ----
  ReadOptions ro;
  ro.total_order_seek = true;
  Arena arena;
  std::vector<InternalIterator*> mem_iters;
  mem_iters.reserve(mems.size());
  for (MemTable* m : mems) mem_iters.push_back(m->NewIterator(ro, &arena));
  ScopedArenaIterator merged(
      NewMergingIterator(&cfd->internal_comparator(), mem_iters.data(),
                         static_cast<int>(mem_iters.size()), &arena));

  std::unordered_map<std::string, std::pair<uint64_t, uint64_t>>
      route_of_key;  // user key -> (route, partition)
  std::map<uint64_t, std::vector<std::pair<std::string, std::string>>>
      partition_rows;
  for (merged->SeekToFirst(); merged->Valid(); merged->Next()) {
    ParsedInternalKey ikey;
    Status s = ParseInternalKey(merged->key(), &ikey, false);
    if (!s.ok()) return s;
    const std::string ukey(ikey.user_key.data(), ikey.user_key.size());
    auto pit = route_of_key.find(ukey);
    if (pit == route_of_key.end()) {
      const uint64_t route = map_copy.AssignStableRoute(ikey.user_key);
      pit = route_of_key
                .emplace(ukey,
                         std::make_pair(route, map_copy.PathForRoute(route, 0)))
                .first;
    }
    partition_rows[pit->second.second].emplace_back(
        merged->key().ToString(), merged->value().ToString());
  }
  Status s = merged->status();
  if (!s.ok()) return s;

  // ---- collect memtable range tombstones ----
  struct RawTomb {
    std::string start;
    std::string end;
    SequenceNumber seq;
  };
  std::vector<RawTomb> raw_tombs;
  for (MemTable* m : mems) {
    auto* it = m->NewRangeTombstoneIterator(ro, kMaxSequenceNumber,
                                            /*immutable_memtable=*/true);
    if (it == nullptr) continue;
    std::unique_ptr<FragmentedRangeTombstoneIterator> holder(it);
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      const RangeTombstone t = it->Tombstone();
      raw_tombs.push_back(
          RawTomb{std::string(t.start_key_.data(), t.start_key_.size()),
                  std::string(t.end_key_.data(), t.end_key_.size()), t.seq_});
    }
  }

  if (partition_rows.empty() && raw_tombs.empty()) {
    return Status::OK();  // empty flush
  }

  const uint64_t route_count = map_copy.BottomRangeCount();

  // ---- per-route tombstones (clipped to each route's bottom range) ----
  std::map<uint64_t, std::vector<RouteTombstone>> route_tombs;
  for (const auto& raw : raw_tombs) {
    uint64_t first = 0;
    uint64_t last = route_count;
    if (!raw.start.empty()) {
      first = map_copy.AssignBottom(Slice(raw.start));
    }
    if (!raw.end.empty()) {
      const uint64_t end_route = map_copy.AssignBottom(Slice(raw.end));
      last = end_route;
      if (end_route < route_count) {
        const KeyRange& range = map_copy.BottomRange(end_route);
        if (!range.has_smallest || range.smallest != raw.end) {
          ++last;
        }
      }
    }
    if (first > route_count) first = route_count;
    if (last > route_count) last = route_count;
    for (uint64_t r = first; r < last; r++) {
      const KeyRange& kr = map_copy.BottomRange(r);
      std::string lo = raw.start;
      std::string hi = raw.end;
      if (kr.has_smallest && lo < kr.smallest) lo = kr.smallest;
      if (kr.has_largest && hi > kr.largest_exclusive)
        hi = kr.largest_exclusive;
      if (!(lo < hi)) continue;
      route_tombs[r].push_back(
          RouteTombstone{std::move(lo), std::move(hi), raw.seq});
    }
  }

  // ---- route inserts (no KSE yet: finalized inside the writer gate at
  // commit time, because older flushes or compactions may commit first) ----
  for (const auto& item : partition_rows) {
    for (const auto& row : item.second) {
      ParsedInternalKey ikey;
      s = ParseInternalKey(Slice(row.first), &ikey, false);
      if (!s.ok()) return s;
      const uint64_t route = map_copy.AssignStableRoute(ikey.user_key);
      delta->route_inserts[route].push_back(
          RouteKeyEntry{MakeSlabLookupKey(cfid, ikey.user_key), /*kse=*/0});
    }
  }
  for (auto& item : route_tombs) {
    delta->route_tombstones[item.first] = std::move(item.second);
  }

  // ---- build one SST per touched partition ----
  for (auto& item : partition_rows) {
    std::vector<std::unique_ptr<FragmentedRangeTombstoneIterator>> range_its;
    for (MemTable* m : mems) {
      auto* it = m->NewRangeTombstoneIterator(ro, kMaxSequenceNumber, true);
      if (it != nullptr) {
        if (!it->empty()) {
          range_its.emplace_back(it);
        } else {
          delete it;
        }
      }
    }
    FileMetaData meta;
    meta.fd = FileDescriptor(engine->db_->versions_->NewFileNumber(), 0, 0);
    auto point_iter = std::make_unique<VectorInternalIterator>(
        item.second, &cfd->internal_comparator());
    Status bs = engine->BuildSstFromEntries(
        moptions, fopts, point_iter.get(), std::move(range_its),
        /*write_range_tombstones=*/false, meta.fd.GetNumber(), &meta,
        existing_snapshots, job_snapshot, snapshot_checker);
    if (!bs.ok()) return bs;
    if (meta.fd.GetFileSize() == 0) continue;  // all entries dropped
    SstRef ref;
    ref.file_number = meta.fd.GetNumber();
    ref.file_size = meta.fd.GetFileSize();
    ref.path_id = meta.fd.GetPathId();
    ref.smallest_seqno = meta.fd.smallest_seqno;
    ref.largest_seqno = meta.fd.largest_seqno;
    ref.smallest_internal_key = meta.smallest.Encode().ToString();
    ref.largest_internal_key = meta.largest.Encode().ToString();
    delta->output_refs.emplace_back(item.first, std::move(ref));
  }

  // ---- tombstone-only SST (sorts as the oldest L0 child of this flush) ----
  if (!raw_tombs.empty()) {
    std::vector<std::unique_ptr<FragmentedRangeTombstoneIterator>> range_its;
    for (MemTable* m : mems) {
      auto* it = m->NewRangeTombstoneIterator(ro, kMaxSequenceNumber, true);
      if (it != nullptr) {
        if (!it->empty()) {
          range_its.emplace_back(it);
        } else {
          delete it;
        }
      }
    }
    FileMetaData meta;
    meta.fd = FileDescriptor(engine->db_->versions_->NewFileNumber(), 0, 0);
    auto empty_iter = std::make_unique<VectorInternalIterator>(
        std::vector<std::pair<std::string, std::string>>{},
        &cfd->internal_comparator());
    Status bs = engine->BuildSstFromEntries(
        moptions, fopts, empty_iter.get(), std::move(range_its),
        /*write_range_tombstones=*/true, meta.fd.GetNumber(), &meta,
        existing_snapshots, job_snapshot, snapshot_checker,
        /*preserve_range_tombstones=*/true);
    if (!bs.ok()) return bs;
    if (meta.fd.GetFileSize() > 0) {
      SstRef ref;
      ref.file_number = meta.fd.GetNumber();
      ref.file_size = meta.fd.GetFileSize();
      ref.path_id = meta.fd.GetPathId();
      ref.smallest_seqno = meta.fd.smallest_seqno;
      ref.largest_seqno = meta.fd.largest_seqno;
      ref.smallest_internal_key = meta.smallest.Encode().ToString();
      ref.largest_internal_key = meta.largest.Encode().ToString();
      delta->tombstone_ref = std::move(ref);
    }
  }

  delta_ = std::move(delta);
  built_ = true;
  return Status::OK();
}

// ---------------------------------------------------------------------
// Engine lifecycle
// ---------------------------------------------------------------------

EpochEngine::EpochEngine(DBImpl* db, ColumnFamilyData* cfd,
                         EpochSlabOptions options)
    : db_(db), cfd_(cfd), options_(options) {}

EpochEngine::~EpochEngine() { StopCompactionThread(); }

// ---------------------------------------------------------------------
// Writer-only install gate and flush batch finalize
// (docs/epoch_publication_consistency.md sections 6.1-6.4, 6.6, 6.7)
// ---------------------------------------------------------------------

void EpochEngine::BeginEpochInstallLocked() {
  db_->mutex_.AssertHeld();
  if (install_cv_ == nullptr) {
    install_cv_ = std::make_unique<InstrumentedCondVar>(&db_->mutex_);
  }
  while (epoch_install_in_progress_) {
    // Waiting must release the DB mutex: LogAndApply may run with the gate
    // held, and a waiting thread that held a separate lock while waiting for
    // the DB mutex would create a lock-order cycle with it.
    install_cv_->Wait();
  }
  epoch_install_in_progress_ = true;
}

void EpochEngine::EndEpochInstallLocked() {
  db_->mutex_.AssertHeld();
  epoch_install_in_progress_ = false;
  if (install_cv_ != nullptr) {
    install_cv_->SignalAll();
  }
}

void EpochEngine::PublishSnapshotLocked(
    std::shared_ptr<const EpochSnapshot> next) {
  db_->mutex_.AssertHeld();
  // The column family's SuperVersion-bound view and the writer-visible
  // latest pointer are updated together under the DB mutex, so every
  // SuperVersion assembled from this point on pairs the new Version with
  // the new EpochSnapshot.
  cfd_->SetEpochSnapshot(std::move(next));
  // Keep a second alias for the atomic store: SetEpochSnapshot moved from
  // `next` above, so reload through the column family view.
  std::atomic_store(&published_, cfd_->epoch_snapshot());
}

Status EpochEngine::FinalizeFlushBatchLocked(
    const autovector<VersionEdit*>& edit_list) {
  db_->mutex_.AssertHeld();
  TEST_SYNC_POINT("EpochEngine::FlushBatchFinalize:Enter");
  BeginEpochInstallLocked();
  assert(flush_batch_candidate_ == nullptr);

  auto current = std::atomic_load(&published_);
  // Do not clone the metadata snapshot for batches that contain only WAL or
  // bookkeeping edits. Most such batches have no Epoch delta at all; delay
  // the copy until the first real flush delta is encountered.
  std::shared_ptr<EpochSnapshot> next;
  bool have_epoch_edit = false;
  uint64_t last_record_seq = current->record_seq();

  // The batch commits oldest-first: edit_list is assembled by
  // MemTableList from the memtable list's oldest end. Every delta is
  // applied to `next` in exactly this order, so a route that receives
  // several flushes in one batch sees each flush's EAdj *after* the
  // previous one's slot append - identical to the Manifest replay order.
  for (VersionEdit* edit : edit_list) {
    std::shared_ptr<FlushEpochDelta> delta = edit->GetEpochFlushDelta();
    if (delta == nullptr) continue;
    have_epoch_edit = true;
    if (next == nullptr) {
      next = current->Clone();
    }

    // Finalize the KSE of every insert BEFORE this edit's own slot appends.
    // The entry lives inside this flush's output slot, so once the edit
    // commits its delta must resolve to exactly one slot back from the
    // newest end (EAdj includes every earlier edit's appends of the batch
    // but not this edit's own).
    std::map<uint64_t, KSE> edit_final_kse;
    for (const auto& item : delta->route_inserts) {
      edit_final_kse[item.first] = static_cast<KSE>(
          next->ComputeEAdjForRoute(item.first) & (kKseWindow - 1));
    }

    std::vector<EpochManifestRecord> records;
    if (delta->tombstone_ref.has_value()) {
      SstRef ref = *delta->tombstone_ref;
      ref.epoch_number = cfd_->NewEpochNumber();
      next->AppendTombstoneSst(ref);
      EpochManifestRecord rec;
      rec.kind = ManifestRecordKind::kPartitionFiles;
      rec.partition_files.level = kTombstoneSstLevel;
      rec.partition_files.add = true;
      rec.partition_files.files.push_back(ref);
      records.push_back(std::move(rec));
      // The tombstone SST must also be part of the Version's L0 so that the
      // standard iterator path sees the range deletions.
      FileMetaData tf = MakeFileMeta(ref, nullptr);
      edit->AddFile(0, tf);
    }
    for (auto& item : delta->output_refs) {
      SstRef ref = item.second;
      ref.epoch_number = cfd_->NewEpochNumber();
      next->AppendSst(0, item.first, ref);
      EpochManifestRecord rec;
      rec.kind = ManifestRecordKind::kPartitionFiles;
      rec.partition_files.level = 0;
      rec.partition_files.partition = item.first;
      rec.partition_files.add = true;
      rec.partition_files.files.push_back(ref);
      records.push_back(std::move(rec));
      FileMetaData f = MakeFileMeta(ref, nullptr);
      edit->AddFile(0, f);
    }
    for (auto& item : delta->route_inserts) {
      const uint64_t route = item.first;
      RouteDeltaPayload payload;
      payload.route = route;
      payload.inserts = std::move(item.second);
      auto tit = delta->route_tombstones.find(route);
      if (tit != delta->route_tombstones.end()) {
        payload.tombstones = tit->second;
        delta->route_tombstones.erase(tit);
      }
      // Finalize the KSE of every insert against the state this edit will
      // actually commit on top of (EAdj before this flush's append),
      // captured before the slot appends above.
      const KSE final_kse = edit_final_kse[route];
      for (auto& entry : payload.inserts) entry.kse = final_kse;
      std::shared_ptr<const RouteState> next_state;
      Status st = RouteStateManager::ApplyFlush(
          next->route_state(route), payload.inserts, payload.tombstones,
          route_states_->hash_seed(), &next_state);
      if (!st.ok()) {
        flush_batch_candidate_.reset();
        return st;  // gate stays held; CompleteFlushBatchLocked exits it
      }
      next->SetRouteState(route, std::move(next_state));

      EpochManifestRecord rec;
      rec.kind = ManifestRecordKind::kRouteDelta;
      rec.route_delta = std::move(payload);
      records.push_back(std::move(rec));
    }
    // Routes that only receive tombstones still need their delta recorded.
    for (auto& item : delta->route_tombstones) {
      RouteDeltaPayload payload;
      payload.route = item.first;
      payload.tombstones = std::move(item.second);
      std::shared_ptr<const RouteState> next_state;
      Status st = RouteStateManager::ApplyFlush(
          next->route_state(item.first), {}, payload.tombstones,
          route_states_->hash_seed(), &next_state);
      if (!st.ok()) {
        flush_batch_candidate_.reset();
        return st;
      }
      next->SetRouteState(item.first, std::move(next_state));
      EpochManifestRecord rec;
      rec.kind = ManifestRecordKind::kRouteDelta;
      rec.route_delta = std::move(payload);
      records.push_back(std::move(rec));
    }
    delta->route_tombstones.clear();

    // record_seq is allocated inside the gate in true commit order: one per
    // committed edit, strictly increasing with the Manifest append order.
    const uint64_t record_seq = next_record_seq_.fetch_add(1);
    last_record_seq = record_seq;
    for (auto& rec : records) rec.record_seq = record_seq;

    std::vector<uint64_t> deferred_reclaim;

    // Deferred recovery records (fresh config, L0 reclaim) ride the first
    // epoch-bearing edit of the first post-recovery batch. They are taken
    // out of the pending lists here and restored if the batch aborts, so an
    // aborted batch cannot lose the Manifest config record (docs/
    // epoch_publication_consistency.md section 12.5).
    if (!pending_records_.empty() || !pending_l0_reclaim_.empty()) {
      std::lock_guard<std::mutex> g(pending_mu_);
      for (auto& r : pending_records_) {
        r.record_seq = record_seq;
        batch_deferred_records_.push_back(r);
        records.push_back(std::move(r));
      }
      pending_records_.clear();
      batch_deferred_reclaim_.insert(batch_deferred_reclaim_.end(),
                                     pending_l0_reclaim_.begin(),
                                     pending_l0_reclaim_.end());
      deferred_reclaim = pending_l0_reclaim_;
      pending_l0_reclaim_.clear();
    }
    for (uint64_t fn : deferred_reclaim) {
      edit->DeleteFile(0, fn);
    }
    if (!deferred_reclaim.empty()) {
      ROCKS_LOG_INFO(db_->immutable_db_options_.info_log,
                     "epoch engine: flush batch reclaims %zu unreachable L0 "
                     "SSTs",
                     deferred_reclaim.size());
    }

    std::string blob;
    EncodeRecords(records, &blob);
    if (!blob.empty()) edit->SetEpochSlabRecords(blob);
  }

  if (!have_epoch_edit) {
    // Nothing to commit for the epoch engine in this batch (e.g. a pure WAL
    // bookkeeping edit). The gate stays held: CompleteFlushBatchLocked is
    // the single exit point for this install transaction, so a concurrent
    // publisher cannot slip in through the LogAndApply window below.
    return Status::OK();
  }

  next->set_record_seq(last_record_seq);
  {
    // Fault injection (docs/epoch_publication_consistency.md section 12.5):
    // a finalize failure aborts the batch before the Manifest write. The
    // candidate is discarded, MemTableList restores the memtables and the
    // same flush is retried against the unchanged published state.
    Status injected = Status::OK();
    TEST_SYNC_POINT_CALLBACK("EpochEngine::FlushBatchFinalize:InjectFailure",
                             &injected);
    if (!injected.ok()) {
      RestoreDeferredOnAbortLocked();
      return injected;
    }
  }
  flush_batch_candidate_ = std::const_pointer_cast<const EpochSnapshot>(next);
  return Status::OK();
}

void EpochEngine::RestoreDeferredOnAbortLocked() {
  // The batch that consumed the deferred records aborted before its Manifest
  // write: put them back so a later batch re-attaches them.
  std::lock_guard<std::mutex> g(pending_mu_);
  pending_records_.insert(pending_records_.end(),
                          std::make_move_iterator(batch_deferred_records_.begin()),
                          std::make_move_iterator(batch_deferred_records_.end()));
  batch_deferred_records_.clear();
  pending_l0_reclaim_.insert(pending_l0_reclaim_.end(),
                             std::make_move_iterator(batch_deferred_reclaim_.begin()),
                             std::make_move_iterator(batch_deferred_reclaim_.end()));
  batch_deferred_reclaim_.clear();
}

void EpochEngine::CompleteFlushBatchLocked(const Status& s) {
  db_->mutex_.AssertHeld();
  if (flush_batch_candidate_ != nullptr) {
    if (s.ok()) {
      // The batch's VersionEdits are durable: publish the merged snapshot
      // exactly once (docs/epoch_publication_consistency.md section 6.4
      // step 8).
      PublishSnapshotLocked(flush_batch_candidate_);
      TEST_SYNC_POINT("EpochEngine::FlushBatchFinalize:Committed");
      // The deferred records rode a committed edit; drop the batch copies.
      std::lock_guard<std::mutex> g(pending_mu_);
      batch_deferred_records_.clear();
      batch_deferred_reclaim_.clear();
    } else {
      // Abort semantics: the candidate was never published, so dropping it
      // is the whole rollback. Restoring any previously published global
      // pointer here would be able to overwrite a concurrent, successful
      // publication and is explicitly forbidden. The deferred records the
      // batch consumed never reached the Manifest: restore them.
      RestoreDeferredOnAbortLocked();
      TEST_SYNC_POINT("EpochEngine::FlushBatchFinalize:Aborted");
    }
    flush_batch_candidate_.reset();
  } else {
    TEST_SYNC_POINT("EpochEngine::FlushBatchFinalize:Empty");
  }
  EndEpochInstallLocked();
  NotifyCompaction();
}

void EpochEngine::StartCompactionThread() {
  std::lock_guard<std::mutex> l(compaction_mu_);
  if (compaction_thread_.joinable() || stop_compaction_) return;
  stop_compaction_ = false;
  compaction_thread_ = std::thread([this] { CompactionLoop(); });
}

void EpochEngine::StopCompactionThread() {
  {
    std::lock_guard<std::mutex> l(compaction_mu_);
    stop_compaction_ = true;
  }
  compaction_cv_.notify_all();
  if (compaction_thread_.joinable()) {
    compaction_thread_.join();
  }
}

void EpochEngine::NotifyCompaction() {
  notify_compaction_requested_.store(true, std::memory_order_release);
  compaction_cv_.notify_all();
}

void EpochEngine::CompactionLoop() {
  while (true) {
    {
      std::unique_lock<std::mutex> l(compaction_mu_);
      compaction_cv_.wait_for(l, std::chrono::milliseconds(20), [this] {
        return stop_compaction_ ||
               notify_compaction_requested_.load(std::memory_order_acquire);
      });
      if (stop_compaction_) return;
    }
    notify_compaction_requested_.exchange(false, std::memory_order_acq_rel);
    const bool ran = RunOneCompaction();
    if (ran) NotifyCompaction();
  }
}

Status EpochEngine::WaitForCompactionDrain(uint64_t timeout_ms) {
  const auto mandatory_drain_complete = [](const EpochSnapshot& snapshot) {
    for (uint32_t level = 0; level < snapshot.num_levels(); ++level) {
      for (uint64_t partition = 0; partition < snapshot.PartitionCount(level);
           ++partition) {
        // PartitionFiles contains physical SSTs and zero-file logical slots,
        // so this is the exact waitforcompaction stability invariant.
        if (snapshot.PartitionFiles(level, partition).size() >=
            snapshot.fanout()) {
          return false;
        }
      }
    }
    return true;
  };
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
  for (;;) {
    auto snapshot = current_snapshot();
    CompactionTreePlan tree = BuildCompactionTree(*snapshot);
    SinkPlan sink = PickSink(*snapshot, /*allow_background=*/false);
    if (tree.valid || !sink.inputs.empty()) {
      if (std::chrono::steady_clock::now() >= deadline) {
        return Status::TimedOut("epoch compaction drain timeout");
      }
      if (!RunOneCompaction()) {
        std::this_thread::yield();
      }
      continue;
    }
    // No work was visible, but the background thread may already be between
    // its pick and atomic install. Owning the executor and rechecking the
    // published snapshot is the stable-drain barrier.
    std::unique_lock<std::mutex> exec(compaction_exec_mu_, std::try_to_lock);
    if (exec.owns_lock()) {
      snapshot = current_snapshot();
      tree = BuildCompactionTree(*snapshot);
      sink = PickSink(*snapshot, /*allow_background=*/false);
      if (!tree.valid && sink.inputs.empty() &&
          mandatory_drain_complete(*snapshot)) {
        return Status::OK();
      }
    }
    if (std::chrono::steady_clock::now() >= deadline) {
      return Status::TimedOut("epoch compaction drain timeout");
    }
    std::this_thread::yield();
  }
}

std::unique_ptr<EpochFlushContext> EpochEngine::PrepareFlushLocked(
    const std::vector<MemTable*>& mems) {
  if (mems.empty()) return nullptr;
  auto ctx = std::make_unique<EpochFlushContext>();
  ctx->impl_ = std::make_unique<EpochFlushContext::Impl>(this);
  return ctx;
}

void EpochEngine::FlushInstallDoneLocked(EpochFlushContext* /*ctx*/) {
  MaybeUpdateBackpressureLocked();
  NotifyCompaction();
}

// ---------------------------------------------------------------------
// Write path guards
// ---------------------------------------------------------------------

namespace {
uint64_t MaxRouteSlots(const EpochSnapshot& snapshot) {
  const uint32_t H = snapshot.num_levels();
  const uint32_t fanout = snapshot.fanout();
  std::vector<uint64_t> counts(H);
  uint64_t max_slots = 0;
  for (uint64_t route = 0; route < snapshot.route_count(); route++) {
    snapshot.CountsAlongPath(route, counts.data());
    uint64_t slots = 0;
    uint64_t power = 1;
    for (uint32_t i = 0; i < H; i++) {
      slots += counts[i] * power;
      power *= fanout;
    }
    const RouteState* st = snapshot.route_state(route);
    if (st != nullptr) slots += st->sink_shift;
    if (slots > max_slots) max_slots = slots;
  }
  return max_slots;
}
}  // namespace

Status EpochEngine::CheckMemtableSealAllowedLocked() {
  auto snapshot = std::atomic_load(&published_);
  if (MaxRouteSlots(*snapshot) >= kKsePressureStall) {
    MaybeUpdateBackpressureLocked();
    NotifyCompaction();
    return Status::TryAgain(
        "epoch engine: KSE window pressure; compaction must drain partition "
        "backlogs before another memtable seal");
  }
  return Status::OK();
}

void EpochEngine::MaybeUpdateBackpressureLocked() {
  auto snapshot = std::atomic_load(&published_);
  if (MaxRouteSlots(*snapshot) < kKsePressureStall) {
    const bool was_stopped = stop_token_ != nullptr;
    stop_token_.reset();
    pressure_backpressure_active_ = false;
    if (was_stopped) db_->bg_cv_.SignalAll();
    return;
  }
  if (!pressure_backpressure_active_) {
    pressure_backpressure_active_ = true;
    backpressure_count_.fetch_add(1, std::memory_order_relaxed);
  }
  if (stop_token_ == nullptr) {
    stop_token_ = db_->versions_->GetColumnFamilySet()
                      ->write_controller()
                      ->GetStopToken();
  }
}

// ---------------------------------------------------------------------
// Read path
// ---------------------------------------------------------------------

Status EpochEngine::Get(const ReadOptions& read_options, SuperVersion* sv,
                        SequenceNumber snapshot, bool is_latest,
                        const Slice& key, PinnableSlice* value,
                        ReadCallback* callback) {
  if (!is_latest || callback != nullptr || !options_.enable_epoch_slab) {
    return FullL0OracleGet(read_options, sv, snapshot, key, value, callback);
  }
  GetState st(cfd_, db_->immutable_db_options_.info_log.get(), db_->stats_,
              db_->immutable_db_options_.clock, read_options, snapshot, key,
              value, callback);
  Status s;

  // 1. memtables.
  if (sv->mem->Get(st.lkey, value->GetSelf(), /*columns=*/nullptr,
                   /*timestamp=*/nullptr, &s, &st.merge_context,
                   &st.max_covering_tombstone_seq, read_options,
                   /*immutable_memtable=*/false, callback,
                   /*is_blob_index=*/nullptr)) {
    if (s.ok()) st.value->PinSelf();
    return s;
  }
  if ((s.ok() || s.IsMergeInProgress()) &&
      sv->imm->Get(st.lkey, value->GetSelf(), nullptr, nullptr, &s,
                   &st.merge_context, &st.max_covering_tombstone_seq,
                   read_options, callback, nullptr)) {
    if (s.ok()) st.value->PinSelf();
    return s;
  }
  if (!s.ok() && !s.IsMergeInProgress()) return s;

  // The SuperVersion pins the exact EpochSnapshot committed together with
  // this Version: one pin fixes the physical and the logical view at once
  // (docs/epoch_publication_consistency.md sections 4.5 and 7.1). Get never
  // loads the writer-owned `published_` pointer separately.
  // `sv` is pinned for the entire Get, so copying the shared_ptr here would
  // add an atomic refcount increment/decrement to every read. Keep a raw
  // pointer instead; the SuperVersion owns the immutable snapshot until the
  // caller releases its pin.
  const EpochSnapshot* snap = sv->epoch_snapshot.get();
  if (snap == nullptr) {
    // A SuperVersion installed before the engine published anything (or a
    // non-epoch SuperVersion): the oracle is the correctness path.
    return FullL0OracleGet(read_options, sv, snapshot, key, value, callback);
  }
  const uint64_t route = partition_map_.AssignStableRoute(key);
  const RouteState* rstate = snap->route_state(route);
  // No route state means the slab has no complete coverage for this route;
  // do not manufacture an authoritative miss without its tombstone/index
  // state. The native oracle is the correctness path for this case.
  if (rstate == nullptr) {
    return FullL0OracleGet(read_options, sv, snapshot, key, value, callback);
  }

  // Probe helper: resolves the SstRef through this SuperVersion's Version
  // and feeds it to GetState, which unifies value / point deletion / range
  // deletion visibility (docs/epoch_publication_consistency.md section 8.6).
  auto probe_ref = [&](const SstRef& ref) -> Status {
    FileMetaData f = MakeFileMeta(ref, sv->current != nullptr
                                           ? sv->current->storage_info()
                                           : nullptr);
    s = st.LookupFile(f);
    return s;
  };

  // 2. Route tombstones establish the covering tombstone watermark.
  for (const auto& tomb : *rstate->tombstones) {
    if (tomb.seqno > snapshot) continue;
    if (st.ucmp->Compare(key, Slice(tomb.start)) >= 0 &&
        st.ucmp->Compare(key, Slice(tomb.end)) < 0 &&
        tomb.seqno > st.max_covering_tombstone_seq) {
      st.max_covering_tombstone_seq = tomb.seqno;
    }
  }

  // 3. Cuckoo hit -> KSE locate -> single SST probe (fast path).
  bool need_fallback = false;
  bool checked_bottom = false;

  if (rstate->cuckoo_trusted) {
    const std::string slab_key = MakeSlabLookupKey(cfd_->GetID(), key);
    const SlabKeyHash hash = SlabHash(slab_key, route_states_->hash_seed());
    // A tag shared by multiple full keys is only a candidate. Never treat it
    // as a direct hit: the exact side directory is intentionally outside the
    // fast read plane, so use the ordered route fallback instead.
    const bool collision_tag = rstate->cuckoo->HasCollisionTag(
        TagFromHigh64(hash.high64, SlabTagMode::kAligned16));
    const bool nonrepresentative_collision =
        rstate->cuckoo->IsNonRepresentativeCollision(slab_key, hash);
    const SlabLookupResult hit = nonrepresentative_collision
                                     ? SlabLookupResult{}
                                     : rstate->cuckoo->Lookup(slab_key, hash);

    if (hit.found) {
      // Cuckoo says key exists: locate via KSE and probe the SST.
      const KeyLocation loc = snap->LocateKse(route, hit.kse);
      if (loc.level < snap->num_levels()) {
        // Non-bottom level: direct SST probe. SstAt() returns nullptr for
        // logical empty slots; they are never probed physically.
        const SstRef* ref = snap->SstAt(loc.level, loc.partition, loc.position);
        if (ref != nullptr) {
          s = probe_ref(*ref);
          if (!s.ok() && !s.IsNotFound()) return s;
          if (st.Terminal()) {
            return FinishGet(&st);
          }
          // Hit-miss: Cuckoo said key in this SST but SST doesn't have it.
          // This means Cuckoo is stale; fallback to full partition scan.
          need_fallback = true;
        } else {
          // Locator points at a logical empty slot (partial scatter). It is
          // not a terminal miss; search the route from newest to oldest.
          need_fallback = true;
        }
      } else {
        // Bottom level: locate the unique bottom candidate by key range.
        const SstRef* ref = snap->FindBottomFile(route, *st.ucmp, key);
        if (ref != nullptr) {
          s = probe_ref(*ref);
          if (!s.ok() && !s.IsNotFound()) return s;
          if (st.Terminal()) {
            return FinishGet(&st);
          }
          // Hit-miss at bottom: fallback to scan non-bottom partitions.
          need_fallback = true;
          // The fallback contract is newest-to-oldest route files, then the
          // unique bottom range. Re-check bottom at the end after that walk.
          checked_bottom = false;
        } else {
          // Cuckoo said the key exists but no bottom range covers it: the
          // entry must live at a non-bottom level, walk the route.
          need_fallback = true;
        }
        if (!need_fallback) checked_bottom = true;
      }
    } else if (collision_tag || nonrepresentative_collision) {
      // Hash-collision routes are never authoritative: the stored entry may
      // belong to a different key (the side directory is outside the fast
      // read plane). Probe the route newest to oldest instead of terminating
      // (docs/epoch_publication_consistency.md section 12.6).
      need_fallback = true;
    } else {
      // A trusted, non-collision Cuckoo miss is authoritative for the
      // non-bottom route: skip every non-bottom SST, probe at most the one
      // bottom range candidate and terminate (docs/
      // epoch_publication_consistency.md section 8.3).
      const SstRef* ref = snap->FindBottomFile(route, *st.ucmp, key);
      if (ref != nullptr) {
        s = probe_ref(*ref);
        if (!s.ok() && !s.IsNotFound()) return s;
      }
      checked_bottom = true;
    }
  } else {
    // Cuckoo not trusted -> always fallback.
    need_fallback = true;
  }

  // 3.5. Fallback: scan all non-bottom partitions of this route, newest to
  // oldest. This stays strictly route-local (docs/
  // epoch_publication_consistency.md section 8.4).
  if (need_fallback) {
    for (uint32_t level = 0; level < snap->num_levels(); level++) {
      const uint64_t partition = snap->PathPartition(route, level);
      const auto& files = snap->PartitionFiles(level, partition);
      // Partition files are stored oldest-first; reads must probe newest
      // first so a stale value can never terminate before a newer version.
      // Logical empty slots carry file_number 0 and are skipped.
      for (auto it = files.rbegin(); it != files.rend(); ++it) {
        if (it->file_number == 0) continue;
        s = probe_ref(*it);
        if (!s.ok()) return s;
        if (st.Terminal()) {
          return FinishGet(&st);
        }
      }
    }
  }

  // 4. Bottom: direct key-range lookup (SSTs don't overlap at bottom).
  // Only scan bottom if we haven't already checked it in step 3.
  if (!checked_bottom) {
    const SstRef* ref = snap->FindBottomFile(route, *st.ucmp, key);
    if (ref != nullptr) {
      s = probe_ref(*ref);
      if (!s.ok() && !s.IsNotFound()) return s;
    }
  }

  return FinishGet(&st);
}

Status EpochEngine::FullL0OracleGet(const ReadOptions& read_options,
                                    SuperVersion* sv, SequenceNumber snapshot,
                                    const Slice& key, PinnableSlice* value,
                                    ReadCallback* callback) {
  auto* vstorage = sv->current->storage_info();
  const InternalKeyComparator& icmp = cfd_->internal_comparator();
  const Comparator* ucmp = cfd_->user_comparator();

  Status s;
  MergeContext merge_context;
  SequenceNumber max_covering = 0;
  LookupKey lkey(key, snapshot);
  if (sv->mem->Get(lkey, value->GetSelf(), nullptr, nullptr, &s, &merge_context,
                   &max_covering, read_options, false, callback, nullptr)) {
    if (s.ok()) value->PinSelf();
    return s;
  }
  if ((s.ok() || s.IsMergeInProgress()) &&
      sv->imm->Get(lkey, value->GetSelf(), nullptr, nullptr, &s, &merge_context,
                   &max_covering, read_options, callback, nullptr)) {
    if (s.ok()) value->PinSelf();
    return s;
  }
  if (!s.ok() && !s.IsMergeInProgress()) return s;

  ReadOptions ro = read_options;
  ro.total_order_seek = true;
  Arena arena;
  std::vector<InternalIterator*> iters;
  struct Tomb {
    std::string start;
    std::string end;
    SequenceNumber seq;
  };
  std::vector<Tomb> tombs;
  for (const auto* f : vstorage->LevelFiles(0)) {
    iters.push_back(cfd_->table_cache()->NewIterator(
        ro, db_->file_options_for_compaction_, icmp, *f, nullptr, nullptr,
        nullptr, nullptr, TableReaderCaller::kUserIterator, &arena, false, 0, 0,
        nullptr, nullptr, false));
    std::unique_ptr<FragmentedRangeTombstoneIterator> rit;
    s = cfd_->table_cache()->GetRangeTombstoneIterator(ro, icmp, *f, &rit);
    if (!s.ok()) return s;
    if (rit != nullptr) {
      for (rit->SeekToFirst(); rit->Valid(); rit->Next()) {
        auto t = rit->Tombstone();
        tombs.push_back(
            Tomb{std::string(t.start_key_.data(), t.start_key_.size()),
                 std::string(t.end_key_.data(), t.end_key_.size()), t.seq_});
      }
    }
  }
  ScopedArenaIterator merged(NewMergingIterator(
      &icmp, iters.data(), static_cast<int>(iters.size()), &arena));

  merged->Seek(lkey.internal_key());
  while (merged->Valid() &&
         ucmp->Compare(ExtractUserKey(merged->key()), key) == 0) {
    ParsedInternalKey ikey;
    s = ParseInternalKey(merged->key(), &ikey, false);
    if (!s.ok()) return s;
    if (ikey.sequence > snapshot ||
        (callback != nullptr && !callback->IsVisible(ikey.sequence))) {
      merged->Next();
      continue;
    }
    SequenceNumber covering = 0;
    for (const auto& t : tombs) {
      if (t.seq <= snapshot && t.seq >= ikey.sequence &&
          ucmp->Compare(key, t.start) >= 0 && ucmp->Compare(key, t.end) < 0 &&
          t.seq > covering) {
        covering = t.seq;
      }
    }
    if (covering >= ikey.sequence) {
      merged->Next();
      continue;
    }
    if (ikey.type == kTypeValue) {
      value->Reset();
      value->GetSelf()->assign(merged->value().data(), merged->value().size());
      value->PinSelf();
      return Status::OK();
    }
    return Status::NotFound();  // point deletion
  }
  return Status::NotFound();
}

// ---------------------------------------------------------------------
// SST building helper
// ---------------------------------------------------------------------

Status EpochEngine::BuildSstFromEntries(
    const MutableCFOptions& moptions, const FileOptions& fopts,
    InternalIterator* point_iter,
    std::vector<std::unique_ptr<FragmentedRangeTombstoneIterator>>
        range_del_iters,
    bool write_range_tombstones, uint64_t file_number, FileMetaData* meta,
    const std::vector<SequenceNumber>& snapshots, SequenceNumber job_snapshot,
    SnapshotChecker* snapshot_checker, bool preserve_range_tombstones) {
  meta->fd = FileDescriptor(file_number, 0, 0);
  TableBuilderOptions tboptions(
      *cfd_->ioptions(), moptions, cfd_->internal_comparator(),
      cfd_->int_tbl_prop_collector_factories(),
      moptions.compression_per_level.empty()
          ? kNoCompression
          : moptions.compression_per_level[0],
      moptions.compression_opts, cfd_->GetID(), cfd_->GetName(), 0 /* level */,
      /*is_bottommost=*/false, TableFileCreationReason::kCompaction,
      /*oldest_key_time=*/0,
      /*file_creation_time=*/0, /*db_id=*/"", /*db_session_id=*/"",
      /*target_file_size=*/0, file_number);
  std::vector<BlobFileAddition> blob_additions;
  IOStatus io_s;
  TableProperties tp;
  return BuildTable(
      db_->dbname_, db_->versions_.get(), db_->immutable_db_options_, tboptions,
      fopts, cfd_->table_cache(), point_iter, std::move(range_del_iters), meta,
      &blob_additions, snapshots,
      /*earliest_write_conflict_snapshot=*/0, job_snapshot, snapshot_checker,
      /*paranoid_file_checks=*/false, cfd_->internal_stats(), &io_s,
      /*io_tracer=*/nullptr, BlobFileCreationReason::kCompaction,
      SeqnoToTimeMapping(), /*event_logger=*/nullptr, /*job_id=*/0, Env::IO_LOW,
      &tp, Env::WLTH_NOT_SET, /*full_history_ts_low=*/nullptr,
      /*blob_callback=*/nullptr, /*version=*/nullptr,
      /*num_input_entries=*/nullptr, /*memtable_payload_bytes=*/nullptr,
      /*memtable_garbage_bytes=*/nullptr, write_range_tombstones,
      preserve_range_tombstones);
}

// ---------------------------------------------------------------------
// Snapshot helpers
// ---------------------------------------------------------------------

void EpochEngine::AttachPendingToEdit(
    VersionEdit* edit, std::vector<EpochManifestRecord>* records) {
  std::lock_guard<std::mutex> g(pending_mu_);
  for (auto& r : pending_records_) records->push_back(std::move(r));
  pending_records_.clear();
  for (uint64_t fn : pending_l0_reclaim_) {
    edit->DeleteFile(0, fn);
  }
  pending_l0_reclaim_.clear();
}

// ---------------------------------------------------------------------
// Compaction execution
// ---------------------------------------------------------------------

namespace {
bool TreeHasSinkLeaf(const CompactionTreeNode& node) {
  if (node.sink_leaf) return true;
  for (const auto& child : node.children) {
    if (TreeHasSinkLeaf(child)) return true;
  }
  return false;
}

void CollectTreePhysicalInputs(const CompactionTreeNode& node, bool root,
                               std::vector<SstRef>* inputs) {
  size_t count = node.inputs.size();
  // A non-root node's last entry is the virtual slot contributed by its
  // parent. It has no physical file and never existed in the snapshot.
  if (!root && count != 0) --count;
  for (size_t i = 0; i < count; ++i) {
    if (node.inputs[i].file_number != 0) inputs->push_back(node.inputs[i]);
  }
  for (const auto& child : node.children) {
    CollectTreePhysicalInputs(child, false, inputs);
  }
}

const CompactionTreeNode* FindTreeChild(const CompactionTreeNode& node,
                                        uint64_t partition) {
  for (const auto& child : node.children) {
    if (child.partition == partition) return &child;
  }
  return nullptr;
}

std::pair<uint32_t, uint64_t> TreeLeafForRoute(const EpochSnapshot& snapshot,
                                               const CompactionTreeNode& node,
                                               uint64_t route) {
  if (node.sink_leaf) return {snapshot.num_levels(), route};
  const uint32_t child_level = node.level + 1;
  const uint64_t child_partition = snapshot.PathPartition(route, child_level);
  const CompactionTreeNode* child = FindTreeChild(node, child_partition);
  return child == nullptr ? std::make_pair(child_level, child_partition)
                          : TreeLeafForRoute(snapshot, *child, route);
}

void CollectTreeLeaves(const EpochSnapshot& snapshot,
                       const CompactionTreeNode& node,
                       std::set<std::pair<uint32_t, uint64_t>>* leaves) {
  if (node.sink_leaf) {
    leaves->insert({snapshot.num_levels(), node.partition});
    return;
  }
  const uint32_t child_level = node.level + 1;
  const uint64_t first = node.partition * snapshot.fanout();
  for (uint64_t partition = first; partition < first + snapshot.fanout();
       ++partition) {
    const CompactionTreeNode* child = FindTreeChild(node, partition);
    if (child == nullptr) {
      leaves->insert({child_level, partition});
    } else {
      CollectTreeLeaves(snapshot, *child, leaves);
    }
  }
}

void CollectTreeSinkRoutes(const CompactionTreeNode& node,
                           std::set<uint64_t>* routes) {
  if (node.sink_leaf) {
    routes->insert(node.partition);
    return;
  }
  for (const auto& child : node.children) {
    CollectTreeSinkRoutes(child, routes);
  }
}

void CollectTreeSinkShiftDeltas(const EpochSnapshot& snapshot,
                                const CompactionTreeNode& node,
                                std::map<uint64_t, uint64_t>* deltas) {
  if (node.sink_leaf) {
    uint64_t slot_weight = 1;
    for (uint32_t level = 1; level < snapshot.num_levels(); ++level) {
      slot_weight *= snapshot.fanout();
    }
    (*deltas)[node.partition] += node.inputs.size() * slot_weight;
    return;
  }
  for (const auto& child : node.children) {
    CollectTreeSinkShiftDeltas(snapshot, child, deltas);
  }
}

bool TreeConsumesLocation(const CompactionTreeNode& node, bool root,
                          const KeyLocation& loc) {
  size_t physical_slot_count = node.inputs.size();
  if (!root && physical_slot_count != 0) --physical_slot_count;
  if (loc.level == node.level && loc.partition == node.partition &&
      loc.position < physical_slot_count) {
    return true;
  }
  for (const auto& child : node.children) {
    if (TreeConsumesLocation(child, false, loc)) return true;
  }
  return false;
}

void SplitBottomOverlaps(const std::vector<SstRef>& tree_inputs,
                         const std::vector<SstRef>& bottom,
                         const InternalKeyComparator& icmp,
                         std::vector<SstRef>* overlaps,
                         std::vector<SstRef>* keeps) {
  if (tree_inputs.empty()) {
    *keeps = bottom;
    return;
  }
  for (const auto& candidate : bottom) {
    bool overlaps_input = false;
    for (const auto& input : tree_inputs) {
      if (candidate.smallest_internal_key.empty() ||
          candidate.largest_internal_key.empty() ||
          input.smallest_internal_key.empty() ||
          input.largest_internal_key.empty()) {
        overlaps_input = true;
      } else {
        overlaps_input =
            icmp.Compare(Slice(candidate.largest_internal_key),
                         Slice(input.smallest_internal_key)) >= 0 &&
            icmp.Compare(Slice(candidate.smallest_internal_key),
                         Slice(input.largest_internal_key)) <= 0;
      }
      if (overlaps_input) break;
    }
    (overlaps_input ? *overlaps : *keeps).push_back(candidate);
  }
}

bool RemoveTreeInputs(EpochSnapshot* snapshot, const CompactionTreeNode& node,
                      bool root, std::vector<EpochManifestRecord>* records) {
  size_t count = node.inputs.size();
  if (!root && count != 0) --count;
  std::vector<uint64_t> numbers;
  numbers.reserve(count);
  std::vector<SstRef> refs;
  refs.reserve(count);
  for (size_t i = 0; i < count; ++i) {
    numbers.push_back(node.inputs[i].file_number);
    refs.push_back(node.inputs[i]);
  }
  if (!snapshot->RemoveOldestSsts(node.level, node.partition, numbers)) {
    return false;
  }
  if (!refs.empty()) {
    EpochManifestRecord record;
    record.kind = ManifestRecordKind::kPartitionFiles;
    record.partition_files.level = node.level;
    record.partition_files.partition = node.partition;
    record.partition_files.add = false;
    record.partition_files.files = std::move(refs);
    records->push_back(std::move(record));
  }
  for (const auto& child : node.children) {
    if (!RemoveTreeInputs(snapshot, child, false, records)) return false;
  }
  return true;
}
}  // namespace

bool EpochEngine::TryReserveCompactionFiles(const std::vector<SstRef>& files) {
  std::lock_guard<std::mutex> lock(compacting_files_mu_);
  for (const auto& file : files) {
    if (file.file_number != 0 &&
        compacting_files_.count(file.file_number) != 0) {
      return false;
    }
  }
  for (const auto& file : files) {
    if (file.file_number != 0) compacting_files_.insert(file.file_number);
  }
  return true;
}

void EpochEngine::ReleaseCompactionFiles(const std::vector<SstRef>& files) {
  std::lock_guard<std::mutex> lock(compacting_files_mu_);
  for (const auto& file : files) {
    if (file.file_number != 0) compacting_files_.erase(file.file_number);
  }
}

bool EpochEngine::RunOneCompaction() {
  {
    std::unique_lock<std::mutex> exec(compaction_exec_mu_, std::try_to_lock);
    if (!exec.owns_lock()) return false;
    bool ran_any = false;
    // A scatter may make one or more child partitions immediately eligible,
    // and an H-1 child may in turn become sinkable.  Drain that newly formed
    // compaction tree before yielding the executor, so no intermediate
    // scheduler wakeup is required between adjacent levels.
    for (;;) {
      auto snapshot = current_snapshot();
      CompactionTreePlan tree = BuildCompactionTree(*snapshot);
      if (tree.valid) {
        const bool has_sink = TreeHasSinkLeaf(tree.root);
        std::vector<SstRef> reservations;
        CollectTreePhysicalInputs(tree.root, true, &reservations);
        std::set<uint64_t> sink_routes;
        if (has_sink) CollectTreeSinkRoutes(tree.root, &sink_routes);
        for (uint64_t route : sink_routes) {
          const auto& bottom = snapshot->BottomFiles(route);
          reservations.insert(reservations.end(), bottom.begin(), bottom.end());
        }
        if (!TryReserveCompactionFiles(reservations)) return ran_any;
        Status s = ExecuteCompactionTree(tree);
        ReleaseCompactionFiles(reservations);
        if (s.IsIncomplete() || s.IsBusy()) return ran_any;
        if (!s.ok()) {
          InstrumentedMutexLock lock(&db_->mutex_);
          db_->error_handler_.SetBGError(s, BackgroundErrorReason::kCompaction);
          return ran_any;
        }
        compaction_count_.fetch_add(1, std::memory_order_relaxed);
        if (has_sink) {
          sink_count_.fetch_add(sink_routes.size(), std::memory_order_relaxed);
        }
        ran_any = true;
        continue;
      }
      // Background sink is opportunistic. Do not compete with RocksDB's
      // own background work; mandatory closure work above remains eligible.
      {
        InstrumentedMutexLock load_lock(&db_->mutex_);
        if (db_->bg_compaction_scheduled_ != 0 ||
            db_->bg_flush_scheduled_ != 0) {
          return ran_any;
        }
      }
      SinkPlan sink = PickSink(*snapshot,
                               /*allow_background=*/
                               !options_.disable_background_sink_for_testing);
      if (!sink.inputs.empty()) {
        CompactionTreePlan sink_tree;
        sink_tree.valid = true;
        sink_tree.root.level = snapshot->num_levels() - 1;
        sink_tree.root.partition = sink.route;
        sink_tree.root.inputs = sink.inputs;
        sink_tree.root.sink_leaf = true;

        std::vector<SstRef> reservations;
        CollectTreePhysicalInputs(sink_tree.root, true, &reservations);
        const auto& bottom = snapshot->BottomFiles(sink.route);
        reservations.insert(reservations.end(), bottom.begin(), bottom.end());
        if (!TryReserveCompactionFiles(reservations)) return ran_any;
        Status s = ExecuteCompactionTree(sink_tree);
        ReleaseCompactionFiles(reservations);
        if (s.IsIncomplete() || s.IsBusy()) return ran_any;
        if (!s.ok()) {
          InstrumentedMutexLock lock(&db_->mutex_);
          db_->error_handler_.SetBGError(s, BackgroundErrorReason::kCompaction);
          return ran_any;
        }
        sink_count_.fetch_add(1, std::memory_order_relaxed);
        if (sink.background) {
          background_sink_count_.fetch_add(1, std::memory_order_relaxed);
        }
        ran_any = true;
        continue;
      }
      return ran_any;
    }
  }
}

Status EpochEngine::ExecuteCompactionTree(const CompactionTreePlan& plan) {
  if (!plan.valid) {
    return Status::InvalidArgument("epoch compaction tree: invalid plan");
  }
  auto snapshot = current_snapshot();
  const FileOptions& fopts = db_->file_options_for_compaction_;

  using Leaf = std::pair<uint32_t, uint64_t>;
  std::set<Leaf> leaves;
  CollectTreeLeaves(*snapshot, plan.root, &leaves);
  std::set<uint64_t> sink_routes;
  CollectTreeSinkRoutes(plan.root, &sink_routes);
  std::map<uint64_t, uint64_t> sink_shift_deltas;
  CollectTreeSinkShiftDeltas(*snapshot, plan.root, &sink_shift_deltas);

  // Every physical tree input and every overlapping bottom file enters one
  // native CompactionJob. Intermediate tree nodes are logical routing only:
  // no temporary SST is materialized at any of them.
  std::vector<SstRef> tree_inputs;
  CollectTreePhysicalInputs(plan.root, true, &tree_inputs);
  std::vector<SstRef> merge_inputs = tree_inputs;
  std::map<uint64_t, std::vector<SstRef>> bottom_inputs;
  std::map<uint64_t, std::vector<SstRef>> bottom_keeps;
  const InternalKeyComparator& icmp = cfd_->internal_comparator();
  for (uint64_t route : sink_routes) {
    SplitBottomOverlaps(tree_inputs, snapshot->BottomFiles(route), icmp,
                        &bottom_inputs[route], &bottom_keeps[route]);
    merge_inputs.insert(merge_inputs.end(), bottom_inputs[route].begin(),
                        bottom_inputs[route].end());
  }

  MutableCFOptions moptions;
  std::unique_ptr<Compaction> native_compaction;
  std::unique_ptr<CompactionJob> native_job;
  std::unique_ptr<JobContext> job_context;
  std::unique_ptr<LogBuffer> log_buffer;
  std::unique_ptr<std::list<uint64_t>::iterator> pending_output;
  CompactionJobStats compaction_job_stats;
  std::vector<std::string> processed_user_keys;
  std::map<Leaf, SstRef> outputs;
  bool native_registered = false;
  bool native_scheduled = false;
  int native_cleanup_token = 0;
  auto native_cleanup = std::unique_ptr<int, std::function<void(int*)>>(
      &native_cleanup_token, [&](int*) {
        if (!native_registered && !native_scheduled &&
            pending_output == nullptr) {
          return;
        }
        InstrumentedMutexLock lock(&db_->mutex_);
        if (native_registered) {
          native_compaction->ReleaseCompactionFiles(Status::OK());
          native_registered = false;
        }
        if (native_scheduled) {
          assert(db_->bg_compaction_scheduled_ > 0);
          --db_->bg_compaction_scheduled_;
          native_scheduled = false;
        }
        db_->ReleaseFileNumberFromPendingOutputs(pending_output);
        if (native_job != nullptr) {
          native_job->io_status().PermitUncheckedError();
        }
        db_->bg_cv_.SignalAll();
      });

  // Sort final leaves by their exact user-key ranges. The separators between
  // adjacent leaves are passed to CompactionJob before it opens any output,
  // so the job itself writes each surviving key directly into its final leaf
  // SST. A leaf with no surviving keys has no physical output and is installed
  // below as one explicit logical slot.
  std::vector<std::pair<Leaf, KeyRange>> ordered_leaves;
  std::vector<std::string> boundaries;
  if (partition_map_.mode() == PathAssignmentMode::kOrderedPrefix) {
    for (const Leaf& leaf : leaves) {
      const KeyRange& range =
          leaf.first == snapshot->num_levels()
              ? partition_map_.BottomRange(leaf.second)
              : partition_map_.StageRange(leaf.first, leaf.second);
      ordered_leaves.emplace_back(leaf, range);
    }
    const Comparator* ucmp = cfd_->user_comparator();
    std::sort(ordered_leaves.begin(), ordered_leaves.end(),
              [ucmp](const auto& a, const auto& b) {
                if (!a.second.has_smallest) return b.second.has_smallest;
                if (!b.second.has_smallest) return false;
                return ucmp->CompareWithoutTimestamp(a.second.smallest,
                                                     b.second.smallest) < 0;
              });
    for (size_t i = 1; i < ordered_leaves.size(); ++i) {
      const KeyRange& previous = ordered_leaves[i - 1].second;
      const KeyRange& current = ordered_leaves[i].second;
      if (!previous.has_largest || !current.has_smallest ||
          ucmp->CompareWithoutTimestamp(previous.largest_exclusive,
                                        current.smallest) != 0) {
        return Status::Corruption(
            "epoch compaction tree: final leaf ranges are not contiguous");
      }
      boundaries.push_back(current.smallest);
    }
  } else if (!merge_inputs.empty()) {
    return Status::NotSupported(
        "epoch compaction tree: native leaf splitting requires ordered mode");
  }

  if (!merge_inputs.empty()) {
    {
      InstrumentedMutexLock lock(&db_->mutex_);
      moptions = *cfd_->GetLatestMutableCFOptions();
      VersionStorageInfo* storage = cfd_->current()->storage_info();
      std::set<uint64_t> wanted;
      for (const auto& ref : merge_inputs) wanted.insert(ref.file_number);
      CompactionInputFiles input;
      input.level = 0;
      for (FileMetaData* file : storage->LevelFiles(0)) {
        if (wanted.erase(file->fd.GetNumber()) != 0) {
          input.files.push_back(file);
        }
      }
      if (!wanted.empty() || input.files.size() != merge_inputs.size()) {
        return Status::Incomplete(
            "epoch compaction tree: physical input left current Version");
      }
      if (cfd_->compaction_picker()->AreFilesInCompaction(input.files)) {
        return Status::Busy(
            "epoch compaction tree: physical input is being compacted");
      }

      std::vector<CompactionInputFiles> inputs;
      inputs.push_back(std::move(input));
      const CompressionType compression =
          moptions.compression_per_level.empty()
              ? kNoCompression
              : moptions.compression_per_level[0];
      native_compaction = std::make_unique<Compaction>(
          storage, *cfd_->ioptions(), moptions, db_->mutable_db_options_,
          std::move(inputs), /*output_level=*/0,
          std::numeric_limits<uint64_t>::max(),
          std::numeric_limits<uint64_t>::max(), /*output_path_id=*/0,
          compression, moptions.compression_opts, Temperature::kUnknown,
          static_cast<uint32_t>(std::max<size_t>(1, leaves.size())),
          std::vector<FileMetaData*>(), /*manual_compaction=*/false,
          /*trim_ts=*/"", /*score=*/-1, /*deletion_compaction=*/false,
          /*l0_files_might_overlap=*/true, CompactionReason::kUnknown);
      native_compaction->SetInputVersion(cfd_->current());
      native_compaction->SetBottommostLevelForEpoch(false);
      cfd_->compaction_picker()->RegisterCompaction(native_compaction.get());
      native_registered = true;

      ++db_->bg_compaction_scheduled_;
      native_scheduled = true;
      pending_output = std::make_unique<std::list<uint64_t>::iterator>(
          db_->CaptureCurrentFileNumberInPendingOutputs());
      job_context = std::make_unique<JobContext>(db_->next_job_id_.fetch_add(1),
                                                 /*create_superversion=*/true);
      std::vector<SequenceNumber> snapshot_seqs;
      SequenceNumber earliest_write_conflict_snapshot = 0;
      SnapshotChecker* snapshot_checker = nullptr;
      db_->GetSnapshotContext(job_context.get(), &snapshot_seqs,
                              &earliest_write_conflict_snapshot,
                              &snapshot_checker);
      log_buffer = std::make_unique<LogBuffer>(
          InfoLogLevel::INFO_LEVEL, db_->immutable_db_options_.info_log.get());
      native_job = std::make_unique<CompactionJob>(
          job_context->job_id, native_compaction.get(),
          db_->immutable_db_options_, db_->mutable_db_options_, fopts,
          db_->versions_.get(), &db_->shutting_down_, log_buffer.get(),
          db_->directories_.GetDbDir(), db_->GetDataDir(cfd_, 0),
          db_->GetDataDir(cfd_, 0), db_->stats_, &db_->mutex_,
          &db_->error_handler_, std::move(snapshot_seqs),
          earliest_write_conflict_snapshot, snapshot_checker, job_context.get(),
          db_->table_cache_, &db_->event_logger_, moptions.paranoid_file_checks,
          moptions.report_bg_io_stats, db_->dbname_, &compaction_job_stats,
          Env::Priority::LOW, db_->io_tracer_,
          db_->kManualCompactionCanceledFalse_, db_->db_id_,
          db_->db_session_id_, cfd_->GetFullHistoryTsLow(), /*trim_ts=*/"",
          &db_->blob_callback_, &db_->bg_compaction_scheduled_,
          &db_->bg_bottom_compaction_scheduled_);
      if (!boundaries.empty()) {
        native_job->SetSubcompactionBoundaries(boundaries);
      }
      native_job->SetOutputEpochNumber(cfd_->NewEpochNumber());
      if (!sink_routes.empty()) {
        native_job->SetProcessedUserKeys(&processed_user_keys);
      }
      native_job->Prepare();
    }

    Status run_status = native_job->Run();
    if (!run_status.ok()) {
      return run_status;
    }

    for (auto& result : native_job->GetOutputFiles()) {
      FileMetaData& meta = result.second;
      const uint64_t smallest_route =
          partition_map_.AssignStableRoute(meta.smallest.user_key());
      const uint64_t largest_route =
          partition_map_.AssignStableRoute(meta.largest.user_key());
      const Leaf leaf = TreeLeafForRoute(*snapshot, plan.root, smallest_route);
      if (leaf != TreeLeafForRoute(*snapshot, plan.root, largest_route) ||
          leaves.count(leaf) == 0 || outputs.count(leaf) != 0) {
        return Status::Corruption(
            "epoch compaction tree: native output crossed a final leaf "
            "boundary or produced multiple files for one leaf");
      }
      SstRef ref;
      ref.file_number = meta.fd.GetNumber();
      ref.file_size = meta.fd.GetFileSize();
      ref.path_id = meta.fd.GetPathId();
      ref.smallest_seqno = meta.fd.smallest_seqno;
      ref.largest_seqno = meta.fd.largest_seqno;
      ref.smallest_internal_key = meta.smallest.Encode().ToString();
      ref.largest_internal_key = meta.largest.Encode().ToString();
      ref.epoch_number = meta.epoch_number;
      outputs.emplace(leaf, std::move(ref));
    }
  } else {
    InstrumentedMutexLock lock(&db_->mutex_);
    moptions = *cfd_->GetLatestMutableCFOptions();
  }

  // A sink leaf retires only Cuckoo entries whose current KSE resolves to an
  // actual logical slot consumed by this tree. An older version may appear in
  // an input while a newer flush remains outside the tree; that entry must
  // survive. A recursive sink leaf closes f slots (including its virtual
  // parent contribution); an opportunistic H-1 sink advances by exactly the
  // number of oldest slots it selected.
  //
  // The delete set is computed inside the writer gate below, against the
  // latest committed route state: a key whose current KSE resolves to a slot
  // consumed by this tree is deleted, while an entry written by a flush that
  // raced the compaction points at a freshly appended slot and survives.
  // Only the order-preserving deduplication runs outside the gate.
  std::vector<std::string> processed_dedup;
  processed_dedup.reserve(processed_user_keys.size());
  {
    std::unordered_set<std::string> seen_user_keys;
    for (const std::string& user_key : processed_user_keys) {
      if (seen_user_keys.insert(user_key).second) {
        processed_dedup.push_back(user_key);
      }
    }
  }

  TEST_SYNC_POINT("EpochEngine::CompactionInstall:BeforeGate");
  Status status;
  {
    InstrumentedMutexLock lock(&db_->mutex_);
    // Writer gate: the whole install - latest snapshot load, physical input
    // validation, sink delete computation, Manifest delta encoding,
    // LogAndApply, SuperVersion install and publication - is one serialized
    // transaction (docs/epoch_publication_consistency.md section 6.5).
    EpochInstallGuard gate(this);
    TEST_SYNC_POINT("EpochEngine::CompactionInstall:Begin");

    auto current = std::atomic_load(&published_);
    // The root identity is the optimistic concurrency token for the whole
    // metadata plan. Re-validation happens inside the gate against the
    // latest committed snapshot; a stale tree is replanned, never rebased.
    const auto& current_root =
        current->PartitionFiles(plan.root.level, plan.root.partition);
    if (current_root.size() < plan.root.inputs.size()) {
      status = Status::Incomplete("epoch compaction tree: stale root");
    } else {
      for (size_t i = 0; i < plan.root.inputs.size(); ++i) {
        if (current_root[i].file_number != plan.root.inputs[i].file_number) {
          status = Status::Incomplete("epoch compaction tree: stale root");
          break;
        }
      }
    }
    for (uint64_t route : sink_routes) {
      if (!status.ok()) break;
      const auto& before = snapshot->BottomFiles(route);
      const auto& now = current->BottomFiles(route);
      if (before.size() != now.size()) {
        status = Status::Incomplete(
            "epoch compaction tree: bottom changed during merge");
        break;
      }
      for (size_t i = 0; i < before.size(); ++i) {
        if (before[i].file_number != now[i].file_number) {
          status = Status::Incomplete(
              "epoch compaction tree: bottom changed during merge");
          break;
        }
      }
    }

    std::map<uint64_t, std::shared_ptr<const RouteState>> next_states;
    std::map<uint64_t, std::vector<std::string>> sink_delete_keys;
    if (status.ok() && options_.enable_epoch_slab) {
      // Conditional deletes against the latest committed state.
      for (const std::string& user_key : processed_dedup) {
        const uint64_t route = partition_map_.AssignStableRoute(Slice(user_key));
        if (sink_routes.count(route) == 0) continue;
        const RouteState* state = current->route_state(route);
        if (state == nullptr || state->cuckoo == nullptr) continue;
        const std::string slab_key =
            MakeSlabLookupKey(cfd_->GetID(), Slice(user_key));
        const SlabKeyHash hash = SlabHash(slab_key, route_states_->hash_seed());
        const SlabLookupResult hit = state->cuckoo->Lookup(slab_key, hash);
        if (!hit.found) continue;
        const KeyLocation loc = current->LocateKse(route, hit.kse);
        if (TreeConsumesLocation(plan.root, true, loc)) {
          sink_delete_keys[route].push_back(slab_key);
        }
      }
      for (uint64_t route : sink_routes) {
        std::shared_ptr<const RouteState> next_state;
        status = RouteStateManager::ApplySink(
            current->route_state(route), sink_delete_keys[route],
            sink_shift_deltas[route], route_states_->hash_seed(), &next_state);
        if (!status.ok()) break;
        next_states.emplace(route, std::move(next_state));
      }
    }

    auto next = current->Clone();
    std::vector<EpochManifestRecord> records;
    if (!RemoveTreeInputs(next.get(), plan.root, true, &records)) {
      return Status::Incomplete("epoch compaction tree: stale child");
    }
    for (const Leaf& leaf : leaves) {
      auto output = outputs.find(leaf);
      if (leaf.first == snapshot->num_levels()) {
        const uint64_t route = leaf.second;
        const auto& old_bottom = bottom_inputs[route];
        if (!old_bottom.empty()) {
          EpochManifestRecord remove;
          remove.kind = ManifestRecordKind::kPartitionFiles;
          remove.partition_files.level = snapshot->num_levels();
          remove.partition_files.partition = route;
          remove.partition_files.add = false;
          remove.partition_files.files = old_bottom;
          records.push_back(std::move(remove));
        }
        std::vector<SstRef> bottom = bottom_keeps[route];
        if (output != outputs.end()) {
          bottom.push_back(output->second);
          EpochManifestRecord add;
          add.kind = ManifestRecordKind::kPartitionFiles;
          add.partition_files.level = snapshot->num_levels();
          add.partition_files.partition = route;
          add.partition_files.add = true;
          add.partition_files.files.push_back(output->second);
          records.push_back(std::move(add));
        }
        std::sort(bottom.begin(), bottom.end(),
                  [&](const SstRef& a, const SstRef& b) {
                    if (a.smallest_internal_key.empty() ||
                        b.smallest_internal_key.empty()) {
                      return a.file_number < b.file_number;
                    }
                    return icmp.Compare(Slice(a.smallest_internal_key),
                                        Slice(b.smallest_internal_key)) < 0;
                  });
        next->SetBottom(route, std::move(bottom));
        auto state = next_states.find(route);
        if (state != next_states.end() && state->second != nullptr) {
          next->SetRouteState(route, state->second);
        }
        EpochManifestRecord delta;
        delta.kind = ManifestRecordKind::kRouteDelta;
        delta.route_delta.route = route;
        delta.route_delta.sink_shift_delta = sink_shift_deltas[route];
        delta.route_delta.deletes = sink_delete_keys[route];
        records.push_back(std::move(delta));
        continue;
      }
      EpochManifestRecord record;
      record.kind = ManifestRecordKind::kPartitionFiles;
      record.partition_files.level = leaf.first;
      record.partition_files.partition = leaf.second;
      record.partition_files.add = true;
      if (output == outputs.end()) {
        next->AppendEmptySlot(leaf.first, leaf.second);
        record.partition_files.files.push_back(SstRef{});
      } else {
        next->AppendSst(leaf.first, leaf.second, output->second);
        record.partition_files.files.push_back(output->second);
      }
      records.push_back(std::move(record));
    }

    const uint64_t record_seq = next_record_seq_.fetch_add(1);
    next->set_record_seq(record_seq);
    for (auto& record : records) record.record_seq = record_seq;
    VersionEdit edit;
    std::vector<EpochManifestRecord> all_records;
    AttachPendingToEdit(&edit, &all_records);
    all_records.insert(all_records.end(), records.begin(), records.end());
    if (native_job != nullptr) {
      status = native_job->InstallInto(moptions, &edit);
    }
    if (status.ok()) {
      std::string blob;
      EncodeRecords(all_records, &blob);
      if (!blob.empty()) edit.SetEpochSlabRecords(blob);
      {
        // Fault injection (docs/epoch_publication_consistency.md section
        // 12.5): the native job succeeded but the Manifest install fails.
        // The candidate snapshot is never published and the physical outputs
        // are rolled back with the native job; the plan is replanned.
        Status injected = Status::OK();
        TEST_SYNC_POINT_CALLBACK(
            "EpochEngine::CompactionInstall:InjectLogAndApplyFailure",
            &injected);
        if (!injected.ok()) {
          status = injected;
        }
      }
      if (status.ok()) {
        status = db_->versions_->LogAndApply(cfd_, moptions, &edit,
                                             &db_->mutex_,
                                             db_->directories_.GetDbDir());
      }
    }
    if (!status.ok()) {
      // The candidate snapshot was never published, so readers continue to
      // use the old Version/index pair while the native job is rolled back.
    } else {
      // One transaction, one publication: the new SuperVersion pairs the
      // just-installed Version with the just-finalized EpochSnapshot under
      // the DB mutex and the writer gate (docs/
      // epoch_publication_consistency.md sections 6.5 and 7.1).
      PublishSnapshotLocked(std::const_pointer_cast<const EpochSnapshot>(next));
      SuperVersionContext sv_context(/*create_superversion=*/true);
      db_->InstallSuperVersionAndScheduleWork(cfd_, &sv_context, moptions);
      sv_context.Clean();
      MaybeUpdateBackpressureLocked();
      TEST_SYNC_POINT("EpochEngine::CompactionInstall:Committed");
    }
  }
  return status;
}

// ---------------------------------------------------------------------
// Recovery
// ---------------------------------------------------------------------

Status EpochEngine::Recover(const std::vector<EpochManifestRecord>& replay) {
  const FileOptions fopts = db_->file_options_;
  Status s = ValidateFanoutConfig(options_.fanout, options_.non_bottom_stages);
  if (!s.ok()) return s;
  s = PathAllocator(&partition_map_)
          .ValidateComparator(*cfd_->user_comparator());
  if (!s.ok()) return s;
  if (cfd_->ioptions()->merge_operator != nullptr) {
    return Status::InvalidArgument(
        "epoch engine: merge_operator must be nullptr");
  }
  if (!cfd_->GetLatestMutableCFOptions()->disable_auto_compactions) {
    return Status::InvalidArgument(
        "epoch engine: disable_auto_compactions must be true (the KSE "
        "compaction engine replaces background compaction)");
  }
  if (cfd_->user_comparator()->timestamp_size() > 0) {
    return Status::InvalidArgument(
        "epoch engine: user-defined timestamps are not supported");
  }
  s = PartitionMap::Create(options_, &partition_map_);
  if (!s.ok()) return s;

  const uint32_t H = options_.non_bottom_stages;
  const uint32_t fanout = options_.fanout;
  uint64_t route_count = 1;
  for (uint32_t i = 0; i < H; i++) route_count *= fanout;

  route_states_ =
      std::make_unique<RouteStateManager>(options_.slab_hash_seed);

  auto snapshot = std::make_shared<EpochSnapshot>(fanout, H, route_count);

  bool have_config = false;
  std::vector<EpochManifestRecord> applied;
  for (const auto& r : replay) {
    if (r.kind == ManifestRecordKind::kConfig) {
      s = r.config.map.ValidateAgainst(partition_map_);
      if (!s.ok()) return s;
      if (r.config.format_version != kEpochSlabManifestFormatVersion ||
          r.config.enable_epoch_slab != options_.enable_epoch_slab ||
          r.config.slab_align_tags != options_.slab_align_tags ||
          r.config.slab_hash_seed != options_.slab_hash_seed) {
        return Status::InvalidArgument(
            "epoch engine: persisted options differ from configured");
      }
      have_config = true;
    } else {
      applied.push_back(r);
    }
  }
  if (!have_config && !applied.empty()) {
    return Status::Corruption("epoch engine: records without config record");
  }
  if (!have_config) {
    EpochManifestRecord cfg;
    cfg.kind = ManifestRecordKind::kConfig;
    cfg.config.map = partition_map_;
    cfg.config.enable_epoch_slab = options_.enable_epoch_slab;
    cfg.config.slab_align_tags = options_.slab_align_tags;
    cfg.config.slab_hash_seed = options_.slab_hash_seed;
    std::lock_guard<std::mutex> g(pending_mu_);
    pending_records_.push_back(std::move(cfg));
  }

  // ---- pass 1: rebuild the physical/logical index and collect exact route
  // deltas. Route recovery never opens historical SSTs: consumed files may
  // have been deleted by the same atomic compaction VersionEdit.
  struct RouteDeltaEvent {
    uint64_t seq = 0;
    RouteDeltaPayload delta;
  };
  std::map<uint64_t, std::vector<RouteDeltaEvent>> route_events;
  uint64_t max_seq = 0;

  for (const auto& r : applied) {
    max_seq = std::max(max_seq, r.record_seq);
    if (r.kind == ManifestRecordKind::kRouteDelta) {
      if (r.route_delta.route >= route_count) {
        return Status::Corruption("epoch manifest: route delta out of range");
      }
      route_events[r.route_delta.route].push_back(
          RouteDeltaEvent{r.record_seq, r.route_delta});
      continue;
    }
    if (r.kind != ManifestRecordKind::kPartitionFiles) {
      return Status::Corruption("epoch manifest: unexpected record kind");
    }

    const auto& pf = r.partition_files;
    if (pf.level == kTombstoneSstLevel) {
      if (pf.add) {
        for (const auto& ref : pf.files) snapshot->AppendTombstoneSst(ref);
      }
      continue;
    }
    if (pf.level >= static_cast<int>(H)) {
      std::vector<SstRef> bottom = snapshot->BottomFiles(pf.partition);
      if (pf.add) {
        bottom.insert(bottom.end(), pf.files.begin(), pf.files.end());
      } else {
        std::set<uint64_t> removed;
        for (const auto& ref : pf.files) removed.insert(ref.file_number);
        std::vector<SstRef> kept;
        kept.reserve(bottom.size());
        for (auto& ref : bottom) {
          if (removed.count(ref.file_number) == 0) {
            kept.push_back(std::move(ref));
          }
        }
        bottom.swap(kept);
      }
      snapshot->SetBottom(pf.partition, std::move(bottom));
      continue;
    }

    if (pf.add) {
      for (const auto& ref : pf.files) {
        snapshot->AppendSst(static_cast<uint32_t>(pf.level), pf.partition, ref);
      }
    } else {
      std::vector<uint64_t> numbers;
      numbers.reserve(pf.files.size());
      for (const auto& ref : pf.files) numbers.push_back(ref.file_number);
      if (!snapshot->RemoveOldestSsts(static_cast<uint32_t>(pf.level),
                                      pf.partition, numbers)) {
        return Status::Corruption(
            "epoch manifest: partition removal is not an oldest prefix");
      }
    }
  }

  // ---- pass 2: rebuild every route state exclusively from authoritative
  // Manifest deltas. No external checkpoint or historical SST scan exists.
  for (uint64_t route = 0; route < route_count; ++route) {
    std::shared_ptr<const RouteState> state;

    auto& events = route_events[route];
    std::sort(events.begin(), events.end(),
              [](const RouteDeltaEvent& a, const RouteDeltaEvent& b) {
                return a.seq < b.seq;
              });
    for (const auto& event : events) {
      const auto& delta = event.delta;
      if (!delta.inserts.empty() || !delta.tombstones.empty()) {
        std::shared_ptr<const RouteState> next;
        s = RouteStateManager::ApplyFlush(state.get(), delta.inserts,
                                          delta.tombstones,
                                          route_states_->hash_seed(), &next);
        if (!s.ok()) return s;
        state = std::move(next);
      }
      if (!delta.deletes.empty() || delta.sink_shift_delta != 0) {
        std::shared_ptr<const RouteState> next;
        s = RouteStateManager::ApplySink(state.get(), delta.deletes,
                                         delta.sink_shift_delta,
                                         route_states_->hash_seed(), &next);
        if (!s.ok()) return s;
        state = std::move(next);
      }
    }

    if (state != nullptr) {
      // The KSE decode window must stay valid after recovery (docs/
      // epoch_publication_consistency.md section 9.3).
      if (state->sink_shift >= kKseWindow) {
        return Status::Corruption(
            "epoch engine: recovered sink shift exceeds the KSE window");
      }
      snapshot->SetRouteState(route, state);
    }
  }
  snapshot->set_record_seq(max_seq);
  next_record_seq_.store(max_seq + 1, std::memory_order_relaxed);

  // ---- recovery publication validation (docs/
  // epoch_publication_consistency.md section 9.3): the DB opens only with a
  // state whose locators, bottom ordering and record sequence are sound.
  {
    VersionStorageInfo* vstorage = cfd_->current()->storage_info();
    const Comparator* ucmp = cfd_->user_comparator();
    auto check_ref_exists = [&](const SstRef& ref,
                                const char* what) -> Status {
      if (ref.file_number == 0) {
        return Status::Corruption(
            "epoch engine: zero-file slot in a physical locator list");
      }
      if (vstorage->GetFileMetaDataByNumber(ref.file_number) == nullptr) {
        return Status::Corruption(
            std::string("epoch engine: recovered ") + what +
            " references file " + std::to_string(ref.file_number) +
            " missing from the Version");
      }
      return Status::OK();
    };
    for (uint32_t level = 0; level < H; level++) {
      const uint64_t partitions = snapshot->PartitionCount(level);
      for (uint64_t p = 0; p < partitions; p++) {
        for (const auto& ref : snapshot->PartitionFiles(level, p)) {
          if (ref.file_number == 0) continue;  // logical empty slot
          s = check_ref_exists(ref, "partition index");
          if (!s.ok()) return s;
        }
      }
    }
    for (const auto& ref : snapshot->TombstoneSsts()) {
      s = check_ref_exists(ref, "tombstone list");
      if (!s.ok()) return s;
    }
    for (uint64_t route = 0; route < route_count; route++) {
      const auto& bottom = snapshot->BottomFiles(route);
      for (const auto& ref : bottom) {
        s = check_ref_exists(ref, "bottom index");
        if (!s.ok()) return s;
      }
      // Bottom ranges must be ordered and non-overlapping so the Get path's
      // single-candidate range lookup is exact.
      for (size_t i = 1; i < bottom.size(); i++) {
        const SstRef& prev = bottom[i - 1];
        const SstRef& cur = bottom[i];
        if (prev.smallest_internal_key.empty() ||
            cur.smallest_internal_key.empty() ||
            prev.largest_internal_key.empty()) {
          return Status::Corruption(
              "epoch engine: recovered bottom entry without key bounds");
        }
        if (ucmp->Compare(ExtractUserKey(Slice(prev.largest_internal_key)),
                          ExtractUserKey(Slice(cur.smallest_internal_key))) >=
            0) {
          return Status::Corruption(
              "epoch engine: recovered bottom ranges overlap");
        }
      }
    }
    // record sequence must be monotonic across the replay stream so that
    // sorted-delta replay reproduces the exact commit order.
    uint64_t prev_seq = 0;
    for (const auto& r : applied) {
      if (r.record_seq < prev_seq) {
        return Status::Corruption(
            "epoch engine: manifest record sequence is not monotonic");
      }
      prev_seq = r.record_seq;
    }
  }

  // Publish before the DB installs its initial SuperVersion: the very first
  // SuperVersion must already pair the recovered Version with the recovered
  // EpochSnapshot (docs/epoch_publication_consistency.md section 9.3).
  // The caller (DBImpl::Recover) already holds the DB mutex.
  db_->mutex_.AssertHeld();
  PublishSnapshotLocked(snapshot);

  // ---- reclaim L0 files the rebuilt index proves unreachable ----
  {
    std::set<uint64_t> referenced;
    for (uint32_t level = 0; level < H; level++) {
      const uint64_t partitions = snapshot->PartitionCount(level);
      for (uint64_t p = 0; p < partitions; p++) {
        for (const auto& ref : snapshot->PartitionFiles(level, p)) {
          referenced.insert(ref.file_number);
        }
      }
    }
    for (uint64_t route = 0; route < route_count; route++) {
      for (const auto& ref : snapshot->BottomFiles(route)) {
        referenced.insert(ref.file_number);
      }
    }
    for (const auto& ref : snapshot->TombstoneSsts()) {
      referenced.insert(ref.file_number);
    }
    std::vector<uint64_t> reclaimed;
    for (const auto* f : cfd_->current()->storage_info()->LevelFiles(0)) {
      if (f->fd.GetNumber() != 0 && referenced.count(f->fd.GetNumber()) == 0) {
        reclaimed.push_back(f->fd.GetNumber());
      }
    }
    if (!reclaimed.empty()) {
      std::lock_guard<std::mutex> g(pending_mu_);
      pending_l0_reclaim_.insert(pending_l0_reclaim_.end(), reclaimed.begin(),
                                 reclaimed.end());
      ROCKS_LOG_INFO(db_->immutable_db_options_.info_log,
                     "epoch engine: recovery reclaimed %zu unreachable SSTs",
                     reclaimed.size());
    }
  }

  // Warm the table readers so the first KSE probe does not pay a serial
  // footer/index/filter open per SST.
  {
    TablePropertiesCollection props;
    Status ps = cfd_->current()->GetPropertiesOfAllTables(&props);
    if (!ps.ok()) return ps;
  }
  return Status::OK();
}

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
