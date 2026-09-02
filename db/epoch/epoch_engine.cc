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

// Get-branch metrics sampling (docs/epoch_get_and_cuckoo_capacity_design.md
// sections 5.6 and 14): a thread-local countdown divides the shared atomic
// traffic; each sample adds the stride so counters stay unbiased estimates.
// Tests force shift 0 for exact assertions.
namespace {
std::atomic<uint32_t>& GetStatsSamplingShift() {
  static std::atomic<uint32_t> shift{4};
  return shift;
}
inline void SampledAdd(std::atomic<uint64_t>* counter) {
  thread_local uint64_t countdown = 0;
  const uint32_t shift = GetStatsSamplingShift().load(std::memory_order_relaxed);
  if ((countdown++ & ((1ull << shift) - 1)) == 0) {
    counter->fetch_add(1ull << shift, std::memory_order_relaxed);
  }
}
}  // namespace

void SetEpochGetStatsSamplingShift(uint32_t shift) {
  GetStatsSamplingShift().store(shift & 31, std::memory_order_relaxed);
}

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
    : db_(db), cfd_(cfd), options_(options) {
  // Keep the documented default semantics consistent across the route
  // manager and recovery budget calculation when callers leave C0 unset.
  if (options_.route_initial_capacity == 0) {
    options_.route_initial_capacity = 65536;
  }
  RouteCapacityEnv env;
  env.initial_capacity = options_.route_initial_capacity;
  env.growth_factor = options_.route_growth_factor;
  env.target_load_factor_pct = options_.route_target_load_factor_pct;
  env.reserve = [this](uint64_t route, uint64_t capacity) {
    if (capacity_ == nullptr) {
      // Pre-recovery or bare-test engines have no budget coordinator yet.
      return CapacityToken::MakeUnmanaged(route, capacity);
    }
    // Foreground first-touch reservation: bounded by the hard limit only
    // (docs section 7.4; the 80% rebuild limit applies to proactive
    // background builds).
    return capacity_->TryReserveBuild(route, capacity,
                                      /*proactive_build=*/false);
  };
  route_states_ = std::make_unique<RouteStateManager>(options_.slab_hash_seed,
                                                     std::move(env));
  // Provisional budget until Recover() computes the real Q from the route
  // count; no capacity token can exist before the first publication.
  const uint64_t provisional_q =
      options_.route_capacity_limit != 0
          ? options_.route_capacity_limit
          : std::numeric_limits<uint64_t>::max();
  capacity_ = CapacityCoordinator::Create(provisional_q);
}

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
  batch_transitions_.clear();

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
      const RouteState* old_route_state = next->route_state(route);
      const std::shared_ptr<CapacityToken> old_token =
          old_route_state != nullptr ? old_route_state->cuckoo_token
                                     : nullptr;
      std::shared_ptr<const RouteState> next_state;
      RouteApplyInfo apply_info;
      Status st = route_states_->ApplyFlush(
          old_route_state, payload.inserts, payload.tombstones, route,
          &next_state, &apply_info);
      if (!st.ok()) {
        flush_batch_candidate_.reset();
        return st;  // gate stays held; CompleteFlushBatchLocked exits it
      }
      next->SetRouteState(route, std::move(next_state));
      RecordTrustLossMetrics(apply_info);
      const std::shared_ptr<CapacityToken> new_token =
          next->route_state(route)->cuckoo_token;
      if (old_token != new_token) {
        batch_transitions_.push_back(
            RouteCapacityTransition{route, old_token, new_token});
      }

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
      const RouteState* old_route_state = next->route_state(item.first);
      const std::shared_ptr<CapacityToken> old_token =
          old_route_state != nullptr ? old_route_state->cuckoo_token
                                     : nullptr;
      std::shared_ptr<const RouteState> next_state;
      RouteApplyInfo apply_info;
      Status st = route_states_->ApplyFlush(
          old_route_state, {}, payload.tombstones, item.first, &next_state,
          &apply_info);
      if (!st.ok()) {
        flush_batch_candidate_.reset();
        return st;
      }
      next->SetRouteState(item.first, std::move(next_state));
      RecordTrustLossMetrics(apply_info);
      const std::shared_ptr<CapacityToken> new_token =
          next->route_state(item.first)->cuckoo_token;
      if (old_token != new_token) {
        batch_transitions_.push_back(
            RouteCapacityTransition{item.first, old_token, new_token});
      }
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
      // The publication transaction completes the capacity transfers of
      // this batch: fresh table reservations become resident and replaced
      // generations move to retired (docs section 7.3).
      ApplyCapacityTransitions(batch_transitions_);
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
  batch_transitions_.clear();
  EndEpochInstallLocked();
  NotifyCompaction();
  NotifyCapacityMonitor();
}

void EpochEngine::ApplyCapacityTransitions(
    const std::vector<RouteCapacityTransition>& transitions) {
  db_->mutex_.AssertHeld();
  for (const auto& transition : transitions) {
    if (transition.new_token != nullptr &&
        transition.new_token->account() == CapacityAccount::kBuild) {
      capacity_->PromoteBuildToResident(transition.new_token.get());
    }
    if (transition.old_token != nullptr &&
        transition.old_token != transition.new_token &&
        transition.old_token->account() == CapacityAccount::kResident) {
      capacity_->Retire(transition.old_token.get());
    }
  }
}

void EpochEngine::StartCompactionThread() {
  std::lock_guard<std::mutex> l(compaction_mu_);
  if (compaction_thread_.joinable() || stop_compaction_) return;
  stop_compaction_ = false;
  compaction_thread_ = std::thread([this] { CompactionLoop(); });
  {
    std::lock_guard<std::mutex> cl(capacity_mu_);
    if (capacity_thread_.joinable()) return;
    stop_capacity_ = false;
    capacity_thread_ = std::thread([this] { CapacityLoop(); });
  }
}

void EpochEngine::StopCompactionThread() {
  {
    std::lock_guard<std::mutex> cl(capacity_mu_);
    stop_capacity_ = true;
  }
  capacity_cv_.notify_all();
  if (capacity_thread_.joinable()) {
    capacity_thread_.join();
  }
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
// Capacity / trust management
// (docs/epoch_get_and_cuckoo_capacity_design.md sections 7-10)
// ---------------------------------------------------------------------

void EpochEngine::NotifyCapacityMonitor() {
  capacity_notify_.store(true, std::memory_order_release);
  capacity_cv_.notify_all();
}

void EpochEngine::WaitForCapacityMonitorIdle() {
  // Bounded wait until no rebuild/grow job is in flight. Tests drive
  // RunCapacityMonitorOnce() directly for determinism.
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(30);
  for (;;) {
    {
      std::lock_guard<std::mutex> cl(capacity_mu_);
      if (rebuild_jobs_.empty()) return;
    }
    if (std::chrono::steady_clock::now() >= deadline) return;
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
}

void EpochEngine::CapacityLoop() {
  std::unique_lock<std::mutex> exec(capacity_exec_mu_, std::defer_lock);
  while (true) {
    {
      std::unique_lock<std::mutex> l(capacity_mu_);
      capacity_cv_.wait_for(l, std::chrono::milliseconds(50), [this] {
        return stop_capacity_ ||
               capacity_notify_.load(std::memory_order_acquire);
      });
      if (stop_capacity_) return;
    }
    capacity_notify_.exchange(false, std::memory_order_acq_rel);
    exec.lock();
    RunCapacityMonitorOnce();
    exec.unlock();
  }
}

void EpochEngine::RecordRouteFallbackCost(uint64_t route, uint64_t probes) {
  (void)probes;
  if (route < route_heat_.size()) {
    SampledAdd(&route_heat_[route]);
  }
}

uint64_t EpochEngine::DrainRouteHeat(uint64_t route) {
  if (route >= route_heat_.size()) return 0;
  return route_heat_[route].exchange(0, std::memory_order_relaxed);
}

void EpochEngine::RecordTrustLossMetrics(const RouteApplyInfo& info) {
  if (!info.became_untrusted) return;
  if (info.insert_failed) {
    // The 40% dirty threshold was crossed by attributable insertion
    // failures (docs section 6.3).
    metrics_.trust_loss_dirty_threshold.fetch_add(1, std::memory_order_relaxed);
  } else {
    metrics_.trust_loss_insert_failure.fetch_add(1, std::memory_order_relaxed);
  }
}

bool EpochEngine::CollectCatchUpChanges(
    const RouteState* state, uint64_t from_generation,
    std::vector<RouteCuckooChange>* out) {
  out->clear();
  if (state == nullptr) return from_generation == 0;
  // Collected newest-first; applied in reverse (oldest first). Route
  // generations are strictly consecutive, so the ring covers the captured
  // generation iff the chain reaches a node with to_generation <=
  // from_generation, or the chain start lines up exactly with
  // from_generation + 1.
  std::vector<const std::vector<RouteCuckooChange>*> collected;
  uint64_t depth = 0;
  const RouteDeltaNode* node = state->delta_tail.get();
  while (node != nullptr) {
    if (node->to_generation <= from_generation) break;  // covered
    if (++depth > kRouteDeltaRingMax) return false;     // ring rotated past
    collected.push_back(&node->changes);
    if (node->prev == nullptr) {
      return node->to_generation - depth == from_generation;
    }
    node = node->prev.get();
  }
  for (auto it = collected.rbegin(); it != collected.rend(); ++it) {
    out->insert(out->end(), (*it)->begin(), (*it)->end());
  }
  return true;
}

bool EpochEngine::PreflightCandidate(
    const std::shared_ptr<const EpochSnapshot>& snapshot, uint64_t route,
    bool is_grow, PreflightResult* out) {
  const RouteState* st = snapshot->route_state(route);
  if (st == nullptr) return false;
  out->route = route;
  out->is_grow = is_grow;
  out->captured_generation = st->generation;
  out->live_keys = RouteStateManager::DedupLiveKeys(*st);
  out->unique_keys = out->live_keys.size();
  out->build_capacity =
      is_grow ? route_states_->NextGrowCapacity(st->cuckoo_capacity)
              : route_states_->BuildCapacityFor(out->unique_keys);
  if (is_grow && out->build_capacity <= st->cuckoo_capacity) return false;
  return true;
}

bool EpochEngine::AdmitRebuildJob(const PreflightResult& pre) {
  InstrumentedMutexLock lock(&db_->mutex_);
  auto current = std::atomic_load(&published_);
  if (current == nullptr) return false;
  const RouteState* st = current->route_state(pre.route);
  const uint64_t current_gen = st != nullptr ? st->generation : 0;
  if (current_gen != pre.captured_generation) {
    return false;  // the route moved on since the preflight
  }
  {
    std::lock_guard<std::mutex> cl(capacity_mu_);
    if (rebuild_jobs_.count(pre.route) != 0) {
      return false;  // at most one formal request per route
    }
  }
  // One linearized admission transaction: verify watermarks and capacity,
  // reserve the exact Cbuild, enforce source Untrusted when needed, enqueue
  // (docs section 10.3). All-or-nothing: a failed publication below leaves
  // the reservation token to be released by the caller's failure path.
  auto reservation =
      capacity_->TryReserveBuild(pre.route, pre.build_capacity,
                                 /*proactive_build=*/true);
  if (reservation == nullptr) {
    metrics_.capacity_admission_failure.fetch_add(1,
                                                  std::memory_order_relaxed);
    return false;
  }
  std::vector<RouteCapacityTransition> transitions;
  if (!pre.is_grow && st != nullptr &&
      st->trust_state == RouteTrustState::kPartiallyUntrusted) {
    // Admission of a PartiallyUntrusted candidate publishes Untrusted and
    // retires the resident table inside the same transaction (docs section
    // 10.3).
    std::shared_ptr<const RouteState> untrusted;
    RouteStateManager::ApplyTrustLoss(st, pre.route, &untrusted);
    auto next = current->Clone();
    transitions.push_back(
        RouteCapacityTransition{pre.route, st->cuckoo_token, nullptr});
    next->SetRouteState(pre.route, std::move(untrusted));
    PublishSnapshotLocked(std::move(next));
    ApplyCapacityTransitions(transitions);
    SuperVersionContext sv_context(/*create_superversion=*/true);
    db_->InstallSuperVersionAndScheduleWork(
        cfd_, &sv_context, *cfd_->GetLatestMutableCFOptions());
    sv_context.Clean();
  }
  {
    std::lock_guard<std::mutex> cl(capacity_mu_);
    RouteRebuildJob& job = rebuild_jobs_[pre.route];
    job.route = pre.route;
    job.source_generation = pre.captured_generation;
    job.build_capacity = pre.build_capacity;
    job.is_grow = pre.is_grow;
    job.reservation = std::move(reservation);
    job.captured_keys = pre.live_keys;
    job.captured_generation = pre.captured_generation;
  }
  return true;
}

bool EpochEngine::BuildAndPublishRebuildJob(RouteRebuildJob* job) {
  // One table of exactly Cbuild; no resize during the build (docs section
  // 10.4).
  std::vector<RouteLatestIndex::InsertFailure> failures;
  auto cuckoo = RouteStateManager::BuildCuckoo(
      job->captured_keys, route_states_->hash_seed(), job->build_capacity,
      &failures);
  bool ok = cuckoo != nullptr && failures.empty();
  uint64_t caught_up_generation = job->captured_generation;
  // Live-key image for the compacted canonical log: the exact current key
  // set is captured keys + catch-up changes (see the ring replay invariants
  // in RouteStateManager::CollectLiveKeys).
  std::unordered_map<std::string, KSE> live;
  live.reserve(job->captured_keys.size() * 2 + 1);
  for (const auto& entry : job->captured_keys) {
    live.emplace(entry.key, entry.kse);
  }
  auto apply_changes = [&](const std::vector<RouteCuckooChange>& changes,
                           std::vector<RouteLatestIndex::InsertFailure>* f,
                           bool track_live) -> bool {
    if (changes.empty()) return true;
    std::vector<RouteLatestIndex::Change> cuckoo_changes;
    cuckoo_changes.reserve(changes.size());
    for (const auto& change : changes) {
      cuckoo_changes.push_back(RouteLatestIndex::Change{
          change.key, change.kse, change.remove, false, false});
    }
    Status s = cuckoo->Apply(cuckoo_changes, f);
    if (!s.ok()) return false;
    if (track_live) {
      for (const auto& change : changes) {
        if (change.remove) {
          live.erase(change.key);
        } else {
          live[change.key] = change.kse;
        }
      }
    }
    return true;
  };

  // Catch-up outside the gate; only the final validation stays inside
  // (docs section 10.4: replay the deltas after the preflight position).
  std::vector<RouteCuckooChange> pending;
  for (int attempt = 0; attempt < 8 && ok; attempt++) {
    auto snapshot = current_snapshot();
    const RouteState* st =
        snapshot == nullptr ? nullptr : snapshot->route_state(job->route);
    const uint64_t target_gen = st != nullptr ? st->generation : 0;
    if (target_gen == caught_up_generation) break;
    if (!CollectCatchUpChanges(st, caught_up_generation, &pending)) {
      ok = false;
      metrics_.catchup_overflow.fetch_add(1, std::memory_order_relaxed);
      break;
    }
    std::vector<RouteLatestIndex::InsertFailure> catchup_failures;
    if (!apply_changes(pending, &catchup_failures, /*track_live=*/true) ||
        !catchup_failures.empty()) {
      // Catch-up no longer fits Cbuild: discard the candidate.
      ok = false;
      metrics_.catchup_overflow.fetch_add(1, std::memory_order_relaxed);
      break;
    }
    caught_up_generation = target_gen;
  }

  // Pre-build the compacted canonical log for the caught-up generation.
  std::shared_ptr<const RouteKeyLogNode> compacted_log;
  if (ok) {
    std::vector<RouteKeyEntry> entries;
    entries.reserve(live.size());
    for (const auto& item : live) {
      entries.push_back(RouteKeyEntry{item.first, item.second});
    }
    auto node = std::make_shared<RouteKeyLogNode>();
    node->appended =
        std::make_shared<const std::vector<RouteKeyEntry>>(
            std::move(entries));
    node->generation = caught_up_generation;
    node->cumulative = node->appended->size();
    compacted_log = std::move(node);
  }

  Status status;
  if (!ok) {
    status = Status::Busy("epoch engine: rebuild candidate discarded");
  } else {
    InstrumentedMutexLock lock(&db_->mutex_);
    EpochInstallGuard gate(this);
    auto current = std::atomic_load(&published_);
    const RouteState* st =
        current == nullptr ? nullptr : current->route_state(job->route);
    const uint64_t target_gen = st != nullptr ? st->generation : 0;
    if (target_gen != caught_up_generation) {
      // Final in-gate catch-up, then validate.
      std::vector<RouteCuckooChange> final_changes;
      ok = CollectCatchUpChanges(st, caught_up_generation, &final_changes);
      std::vector<RouteLatestIndex::InsertFailure> final_failures;
      if (ok) {
        ok = apply_changes(final_changes, &final_failures,
                           /*track_live=*/false);
        if (ok && !final_failures.empty()) ok = false;
      }
      if (ok) {
        // Append the final deltas to the compacted log as one small node.
        auto node = std::make_shared<RouteKeyLogNode>();
        auto appended_entries =
            std::make_shared<std::vector<RouteKeyEntry>>();
        auto deleted_keys = std::make_shared<std::vector<std::string>>();
        for (const auto& change : final_changes) {
          if (change.remove) {
            deleted_keys->push_back(change.key);
          } else {
            appended_entries->push_back(
                RouteKeyEntry{change.key, change.kse});
          }
        }
        node->appended = std::move(appended_entries);
        node->deleted = std::move(deleted_keys);
        node->generation = target_gen;
        node->cumulative =
            (compacted_log != nullptr ? compacted_log->cumulative : 0) +
            node->appended->size();
        node->prev = compacted_log;
        compacted_log = std::move(node);
        caught_up_generation = target_gen;
      } else {
        metrics_.catchup_overflow.fetch_add(1, std::memory_order_relaxed);
      }
    }
    if (ok && !job->is_grow && st != nullptr &&
        st->trust_state == RouteTrustState::kAvailable) {
      // The route became Available through some other publication; the
      // candidate is dropped (should not happen with inflight dedup).
      ok = false;
    }
    if (ok && st == nullptr) {
      ok = false;
    }
    if (ok) {
      // Success publication (docs section 10.4 step 3): Available + new
      // Cuckoo generation + clean bitset, capacity promotion, one
      // SuperVersion.
      auto next = current->Clone();
      auto new_state = std::make_shared<RouteState>(*st);
      new_state->cuckoo = cuckoo;
      new_state->cuckoo_token = job->reservation;
      new_state->cuckoo_capacity = job->build_capacity;
      new_state->trust_state = RouteTrustState::kAvailable;
      new_state->dirty_buckets = nullptr;
      new_state->keys = compacted_log;
      next->SetRouteState(job->route,
                          std::shared_ptr<const RouteState>(new_state));
      PublishSnapshotLocked(std::move(next));
      std::vector<RouteCapacityTransition> transitions;
      transitions.push_back(RouteCapacityTransition{
          job->route, st->cuckoo_token, job->reservation});
      ApplyCapacityTransitions(transitions);
      SuperVersionContext sv_context(/*create_superversion=*/true);
      db_->InstallSuperVersionAndScheduleWork(
          cfd_, &sv_context, *cfd_->GetLatestMutableCFOptions());
      sv_context.Clean();
      MaybeUpdateBackpressureLocked();
      status = Status::OK();
    } else {
      status = Status::Busy("epoch engine: rebuild publish aborted");
    }
  }

  if (status.ok()) {
    if (job->is_grow) {
      metrics_.grow_success.fetch_add(1, std::memory_order_relaxed);
    } else {
      metrics_.rebuild_success.fetch_add(1, std::memory_order_relaxed);
    }
  } else {
    if (job->reservation != nullptr && capacity_ != nullptr &&
        job->reservation->account() == CapacityAccount::kBuild) {
      capacity_->ReleaseBuild(job->reservation.get());
    }
    job->reservation.reset();
    metrics_.rebuild_failure.fetch_add(1, std::memory_order_relaxed);
  }
  return status.ok();
}

Status EpochEngine::EvictRouteOnce(uint64_t route) {
  InstrumentedMutexLock lock(&db_->mutex_);
  EpochInstallGuard gate(this);
  auto current = std::atomic_load(&published_);
  if (current == nullptr) return Status::Busy("epoch engine: no snapshot");
  const RouteState* st = current->route_state(route);
  if (st == nullptr || st->cuckoo_token == nullptr ||
      st->cuckoo_token->account() != CapacityAccount::kResident) {
    return Status::Busy("epoch engine: eviction victim vanished");
  }
  // Untrusted publication order (docs section 6.5): the new state carries
  // cuckoo == nullptr, readers switch to the route-local fallback, and the
  // old generation's capacity moves to retired in the same linearized
  // transaction. Memory is freed when the last old reader exits (token
  // destructor).
  std::shared_ptr<const RouteState> untrusted;
  RouteStateManager::ApplyTrustLoss(st, route, &untrusted);
  auto next = current->Clone();
  const std::shared_ptr<CapacityToken> old_token = st->cuckoo_token;
  next->SetRouteState(route, std::move(untrusted));
  PublishSnapshotLocked(std::move(next));
  ApplyCapacityTransitions(
      {RouteCapacityTransition{route, old_token, nullptr}});
  SuperVersionContext sv_context(/*create_superversion=*/true);
  db_->InstallSuperVersionAndScheduleWork(
      cfd_, &sv_context, *cfd_->GetLatestMutableCFOptions());
  sv_context.Clean();
  MaybeUpdateBackpressureLocked();
  return Status::OK();
}

void EpochEngine::EvictToTarget(
    const std::shared_ptr<const EpochSnapshot>& /*snapshot*/) {
  while (!capacity_->BelowEvictionTarget()) {
    auto current = current_snapshot();
    if (current == nullptr) return;
    // Victim scoring (docs section 9.2): prefer low heat, low dirty ratio
    // and large capacity; routes with an inflight rebuild are skipped.
    uint64_t victim = std::numeric_limits<uint64_t>::max();
    int64_t best_score = std::numeric_limits<int64_t>::max();
    for (uint64_t route = 0; route < current->route_count(); ++route) {
      const RouteState* st = current->route_state(route);
      if (st == nullptr || st->cuckoo_token == nullptr ||
          st->cuckoo_token->account() != CapacityAccount::kResident) {
        continue;
      }
      {
        std::lock_guard<std::mutex> cl(capacity_mu_);
        if (rebuild_jobs_.count(route) != 0) continue;
      }
      const uint64_t heat = DrainRouteHeat(route);
      const uint64_t dirty =
          st->dirty_buckets == nullptr ? 0 : st->dirty_buckets->PopCount();
      const int64_t score = static_cast<int64_t>(heat) * 4 +
                            static_cast<int64_t>(dirty) -
                            static_cast<int64_t>(
                                std::min<uint64_t>(st->cuckoo_capacity,
                                                   1ull << 40) /
                                1024);
      if (score < best_score) {
        best_score = score;
        victim = route;
      }
    }
    if (victim == std::numeric_limits<uint64_t>::max()) return;
    Status s = EvictRouteOnce(victim);
    if (!s.ok()) return;
    metrics_.eviction_count.fetch_add(1, std::memory_order_relaxed);
    metrics_.trust_loss_eviction.fetch_add(1, std::memory_order_relaxed);
  }
}

void EpochEngine::RunCapacityMonitorOnce() {
  if (!options_.enable_epoch_slab) return;
  auto snapshot = current_snapshot();
  if (snapshot == nullptr || capacity_ == nullptr) return;

  // 1. Eviction monitor (docs section 7.4): the 90% watermark wakes this
  // loop; eviction runs until the accounted capacity drops below 75%.
  if (capacity_->AtOrAboveEvictionTrigger()) {
    EvictToTarget(snapshot);
    snapshot = current_snapshot();
    if (snapshot == nullptr) return;
  }

  // 2. Candidate scan: RebuildCandidates = all Untrusted +
  // PartiallyUntrusted routes, plus Available routes that are approaching
  // their capacity for a predictable grow (docs sections 8.2 and 9.1).
  const RouteCapacityEnv& env = route_states_->env();
  uint64_t best_route = std::numeric_limits<uint64_t>::max();
  bool best_is_grow = false;
  int64_t best_score = std::numeric_limits<int64_t>::min();
  const auto now = std::chrono::steady_clock::now();
  std::vector<uint64_t> still_candidates;
  for (uint64_t route = 0; route < snapshot->route_count(); ++route) {
    const RouteState* st = snapshot->route_state(route);
    if (st == nullptr) continue;
    bool is_candidate = false;
    bool is_grow = false;
    switch (st->trust_state) {
      case RouteTrustState::kUntrusted:
      case RouteTrustState::kPartiallyUntrusted:
        is_candidate = true;
        break;
      case RouteTrustState::kAvailable:
        is_grow = st->cuckoo != nullptr &&
                  st->cuckoo->NumEntries() * 100 >=
                      st->cuckoo_capacity * env.target_load_factor_pct;
        is_candidate = is_grow;
        break;
    }
    if (!is_candidate) {
      continue;  // candidate bookkeeping only tracks real candidates
    }
    still_candidates.push_back(route);
    {
      std::lock_guard<std::mutex> cl(capacity_mu_);
      if (rebuild_jobs_.count(route) != 0) {
        continue;  // rebuild_inflight dedup; keep the wait-time bookkeeping
      }
    }
    auto& since = candidate_since_[route];
    if (since.time_since_epoch().count() == 0) since = now;
    const uint64_t wait_ms = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(now - since)
            .count());
    const uint64_t heat = DrainRouteHeat(route);
    const uint64_t dirty =
        st->dirty_buckets == nullptr ? 0 : st->dirty_buckets->PopCount();
    const uint64_t required =
        is_grow ? route_states_->NextGrowCapacity(st->cuckoo_capacity) : 0;
    // Strict priority Untrusted > PartiallyUntrusted; within a state:
    // weighted heat, fallback cost, wait time (anti-starvation), dirty
    // ratio and required build capacity (docs section 9.1).
    const int64_t trust_prio =
        st->trust_state == RouteTrustState::kUntrusted
            ? 2
            : (st->trust_state == RouteTrustState::kPartiallyUntrusted ? 1
                                                                       : 0);
    const int64_t score = trust_prio * 1000000000ll +
                          static_cast<int64_t>(std::min<uint64_t>(heat,
                                                                  1000000)) *
                              1000 +
                          static_cast<int64_t>(std::min<uint64_t>(wait_ms,
                                                                  1000000)) -
                          static_cast<int64_t>(std::min<uint64_t>(
                              required >> 10, 1000000)) +
                          static_cast<int64_t>(std::min<uint64_t>(dirty,
                                                                  1000000));
    if (score > best_score) {
      best_score = score;
      best_route = route;
      best_is_grow = is_grow;
    }
  }
  // Forget wait-time bookkeeping for routes that are no longer candidates.
  for (auto it = candidate_since_.begin(); it != candidate_since_.end();) {
    const bool still = std::find(still_candidates.begin(),
                                 still_candidates.end(), it->first) !=
                       still_candidates.end();
    if (!still) {
      it = candidate_since_.erase(it);
    } else {
      ++it;
    }
  }
  if (best_route == std::numeric_limits<uint64_t>::max()) return;

  // 3. Read-only preflight (docs section 10.2): no state change, no
  // reservation, no task.
  PreflightResult pre;
  if (!PreflightCandidate(snapshot, best_route, best_is_grow, &pre)) {
    candidate_since_.erase(best_route);
    return;
  }
  metrics_.preflight_count.fetch_add(1, std::memory_order_relaxed);

  // 4. Formal request transaction (docs section 10.3).
  if (!AdmitRebuildJob(pre)) {
    return;
  }

  // 5. Build exactly one table of Cbuild, catch up, publish or discard
  // (docs section 10.4). The job leaves the inflight map: the monitor
  // executor mutex serializes passes, so no second pass can start the same
  // route concurrently.
  RouteRebuildJob job_copy;
  {
    std::lock_guard<std::mutex> cl(capacity_mu_);
    auto it = rebuild_jobs_.find(best_route);
    if (it == rebuild_jobs_.end()) return;
    job_copy = std::move(it->second);
    rebuild_jobs_.erase(it);
  }
  BuildAndPublishRebuildJob(&job_copy);
}

EpochEngineMetrics EpochEngine::GetMetrics() const {
  EpochEngineMetrics out;
  out.get_cuckoo_hit = metrics_.get_cuckoo_hit.load(std::memory_order_relaxed);
  out.get_authoritative_miss =
      metrics_.get_authoritative_miss.load(std::memory_order_relaxed);
  out.get_partial_clean_lookup =
      metrics_.get_partial_clean_lookup.load(std::memory_order_relaxed);
  out.get_partial_dirty_fallback =
      metrics_.get_partial_dirty_fallback.load(std::memory_order_relaxed);
  out.get_untrusted_fallback =
      metrics_.get_untrusted_fallback.load(std::memory_order_relaxed);
  out.get_direct_probe_full_key_miss =
      metrics_.get_direct_probe_full_key_miss.load(std::memory_order_relaxed);
  out.get_fallback_sst_probes =
      metrics_.get_fallback_sst_probes.load(std::memory_order_relaxed);
  out.get_bottom_sst_probes =
      metrics_.get_bottom_sst_probes.load(std::memory_order_relaxed);
  out.get_logical_slots_skipped =
      metrics_.get_logical_slots_skipped.load(std::memory_order_relaxed);
  out.trust_loss_insert_failure =
      metrics_.trust_loss_insert_failure.load(std::memory_order_relaxed);
  out.trust_loss_dirty_threshold =
      metrics_.trust_loss_dirty_threshold.load(std::memory_order_relaxed);
  out.trust_loss_eviction =
      metrics_.trust_loss_eviction.load(std::memory_order_relaxed);
  out.eviction_count = metrics_.eviction_count.load(std::memory_order_relaxed);
  out.capacity_admission_failure =
      metrics_.capacity_admission_failure.load(std::memory_order_relaxed);
  out.preflight_count = metrics_.preflight_count.load(std::memory_order_relaxed);
  out.rebuild_success =
      metrics_.rebuild_success.load(std::memory_order_relaxed);
  out.rebuild_failure =
      metrics_.rebuild_failure.load(std::memory_order_relaxed);
  out.catchup_overflow =
      metrics_.catchup_overflow.load(std::memory_order_relaxed);
  out.grow_success = metrics_.grow_success.load(std::memory_order_relaxed);
  if (capacity_ != nullptr) {
    out.capacity_limit_q = capacity_->limit_q();
    out.resident_capacity = capacity_->resident_capacity();
    out.build_reservation = capacity_->build_reservation();
    out.retired_capacity = capacity_->retired_capacity();
    out.accounted_capacity = capacity_->accounted_capacity();
  }
  {
    std::lock_guard<std::mutex> cl(const_cast<std::mutex&>(capacity_mu_));
    out.rebuild_inflight = rebuild_jobs_.size();
  }
  auto snapshot = current_snapshot();
  if (snapshot != nullptr) {
    for (uint64_t route = 0; route < snapshot->route_count(); ++route) {
      const RouteState* st = snapshot->route_state(route);
      if (st == nullptr) continue;
      switch (st->trust_state) {
        case RouteTrustState::kAvailable:
          out.routes_available++;
          break;
        case RouteTrustState::kPartiallyUntrusted:
          out.routes_partially_untrusted++;
          break;
        case RouteTrustState::kUntrusted:
          out.routes_untrusted++;
          break;
      }
      if (st->dirty_buckets != nullptr) {
        out.dirty_bucket_count += st->dirty_buckets->PopCount();
      }
    }
  }
  return out;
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
  auto probe_bottom = [&]() -> Status {
    const SstRef* ref = snap->FindBottomFile(route, *st.ucmp, key);
    if (ref == nullptr) return Status::OK();
    metrics_.get_bottom_sst_probes.fetch_add(1, std::memory_order_relaxed);
    return probe_ref(*ref);
  };

  // 2. Route tombstones establish the covering tombstone watermark
  // (docs section 5.1: the route range-tombstone index of the same
  // EpochSnapshot).
  for (const RouteTombstoneLogNode* node = rstate == nullptr
                                               ? nullptr
                                               : rstate->tombstones.get();
       node != nullptr; node = node->prev.get()) {
    for (const auto& tomb : *node->tombstones) {
      if (tomb.seqno > snapshot) continue;
      if (st.ucmp->Compare(key, Slice(tomb.start)) >= 0 &&
          st.ucmp->Compare(key, Slice(tomb.end)) < 0 &&
          tomb.seqno > st.max_covering_tombstone_seq) {
        st.max_covering_tombstone_seq = tomb.seqno;
      }
    }
  }

  bool need_fallback = false;
  bool checked_bottom = false;
  bool tombstones_untrusted = false;

  if (rstate == nullptr) {
    // The route has no published state at all, so it has no non-bottom
    // SSTs (every physical slot is created by a flush that also publishes
    // the route state). The route-local fallback over the single bottom
    // candidate is complete (docs section 5.5); no global L0 scan.
    need_fallback = true;
    tombstones_untrusted = true;
  } else {
    // 3. The unique trust-state matrix (docs section 5.2). The fast path
    // is usable for Available routes and for PartiallyUntrusted routes
    // whose two candidate buckets are both clean; it is never consulted
    // for Untrusted routes (cuckoo == nullptr by construction).
    bool fast_path = false;
    const RouteLatestIndex* cuckoo = rstate->cuckoo.get();
    if (cuckoo != nullptr) {
      const std::string slab_key = MakeSlabLookupKey(cfd_->GetID(), key);
      const SlabKeyHash hash = SlabHash(slab_key, route_states_->hash_seed());
      uint64_t b1 = 0;
      uint64_t b2 = 0;
      cuckoo->CandidateBuckets(hash, &b1, &b2);
      fast_path = RouteFastPathUsable(
          rstate->trust_state,
          rstate->dirty_buckets != nullptr && rstate->dirty_buckets->Test(b1),
          rstate->dirty_buckets != nullptr && rstate->dirty_buckets->Test(b2));
      if (rstate->trust_state == RouteTrustState::kPartiallyUntrusted) {
        if (fast_path) {
          SampledAdd(&metrics_.get_partial_clean_lookup);
        } else {
          SampledAdd(&metrics_.get_partial_dirty_fallback);
        }
      }
      if (fast_path) {
        // A tag shared by multiple full keys is only a candidate. Never
        // treat it as a direct hit: the exact side directory is
        // intentionally outside the fast read plane, so use the ordered
        // route fallback instead.
        const bool collision_tag =
            cuckoo->HasCollisionTag(
                TagFromHigh64(hash.high64, SlabTagMode::kAligned16));
        const bool nonrepresentative_collision =
            cuckoo->IsNonRepresentativeCollision(slab_key, hash);
        const SlabLookupResult hit =
            nonrepresentative_collision ? SlabLookupResult{}
                                        : cuckoo->Lookup(slab_key, hash);

        if (hit.found) {
          SampledAdd(&metrics_.get_cuckoo_hit);
          // Cuckoo says key exists: locate via KSE and probe the SST.
          const KeyLocation loc = snap->LocateKse(route, hit.kse);
          if (loc.level < snap->num_levels()) {
            // Non-bottom level: direct SST probe. SstAt() returns nullptr
            // for logical empty slots; they are never probed physically
            // (docs section 3.4).
            const SstRef* ref =
                snap->SstAt(loc.level, loc.partition, loc.position);
            if (ref != nullptr) {
              s = probe_ref(*ref);
              if (!s.ok() && !s.IsNotFound()) return s;
              if (st.Terminal()) {
                return FinishGet(&st);
              }
              // Hit-miss: Cuckoo said key in this SST but SST doesn't have
              // it. A 16-bit tag allows different full keys to become the
              // same candidate: this is a normal full-key miss and must
              // fall back, never count as authoritative (docs section
              // 5.3).
              SampledAdd(&metrics_.get_direct_probe_full_key_miss);
              need_fallback = true;
            } else {
              SampledAdd(&metrics_.get_logical_slots_skipped);
              // Locator points at a logical empty slot (partial scatter).
              // It is not a terminal miss; search the route from newest to
              // oldest.
              need_fallback = true;
            }
          } else {
            // Bottom level: locate the unique bottom candidate by key
            // range.
            s = probe_bottom();
            if (!s.ok() && !s.IsNotFound()) return s;
            if (st.Terminal()) {
              return FinishGet(&st);
            }
            SampledAdd(&metrics_.get_direct_probe_full_key_miss);
            // Hit-miss at bottom: fallback to scan non-bottom partitions.
            // The fallback contract is newest-to-oldest route files, then
            // the unique bottom range. Re-check bottom at the end.
            need_fallback = true;
          }
        } else if (collision_tag || nonrepresentative_collision) {
          // Hash-collision routes are never authoritative: the stored
          // entry may belong to a different key (the side directory is
          // outside the fast read plane). Probe the route newest to
          // oldest instead of terminating
          // (docs/epoch_publication_consistency.md section 12.6).
          need_fallback = true;
        } else {
          // Authoritative miss (docs section 5.4): both candidate buckets
          // are trusted, so this proves the whole route's non-bottom SSTs
          // do not hold a newer version of the key in this read view.
          // Skip every non-bottom SST, probe at most the one bottom range
          // candidate and terminate without fallback.
          SampledAdd(&metrics_.get_authoritative_miss);
          s = probe_bottom();
          if (!s.ok() && !s.IsNotFound()) return s;
          checked_bottom = true;
        }
      } else {
        // Dirty candidate bucket(s) or an Untrusted route: the Cuckoo
        // conclusion is never consulted; the route-local fallback keeps
        // the read correct (docs section 3.3).
        if (rstate->trust_state == RouteTrustState::kUntrusted) {
          SampledAdd(&metrics_.get_untrusted_fallback);
        }
        need_fallback = true;
      }
    } else {
      // Untrusted route (cuckoo == nullptr): always fallback.
      SampledAdd(&metrics_.get_untrusted_fallback);
      need_fallback = true;
    }
  }

  // 3.5. Route-local fallback (docs section 5.5): only the partitions on
  // this key's unique route path, newest to oldest. Logical empty slots
  // (file_number == 0) are skipped and can never terminate the walk.
  if (need_fallback) {
    g_epoch_fallback_gets.fetch_add(1, std::memory_order_relaxed);
    RecordRouteFallbackCost(route, /*probes=*/1);
    if (!tombstones_untrusted) {
      for (uint32_t level = 0; level < snap->num_levels(); level++) {
        const uint64_t partition = snap->PathPartition(route, level);
        const auto& files = snap->PartitionFiles(level, partition);
        // Partition files are stored oldest-first; reads must probe newest
        // first so a stale value can never terminate before a newer
        // version.
        for (auto it = files.rbegin(); it != files.rend(); ++it) {
          if (it->file_number == 0) {
            SampledAdd(&metrics_.get_logical_slots_skipped);
            continue;
          }
          SampledAdd(&metrics_.get_fallback_sst_probes);
          s = probe_ref(*it);
          if (!s.ok()) return s;
          if (st.Terminal()) {
            return FinishGet(&st);
          }
        }
      }
    }
  }

  // 4. Bottom: direct key-range lookup (SSTs don't overlap at bottom).
  // Only scan bottom if we haven't already checked it in step 3.
  if (!checked_bottom) {
    const SstRef* ref = snap->FindBottomFile(route, *st.ucmp, key);
    if (ref != nullptr) {
      metrics_.get_bottom_sst_probes.fetch_add(1, std::memory_order_relaxed);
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
    std::vector<RouteCapacityTransition> sink_transitions;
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
        const RouteState* old_state = current->route_state(route);
        const std::shared_ptr<CapacityToken> old_token =
            old_state != nullptr ? old_state->cuckoo_token : nullptr;
        std::shared_ptr<const RouteState> next_state;
        RouteApplyInfo apply_info;
        status = route_states_->ApplySink(old_state, sink_delete_keys[route],
                                          sink_shift_deltas[route], route,
                                          &next_state, &apply_info);
        if (!status.ok()) break;
        RecordTrustLossMetrics(apply_info);
        next_states.emplace(route, std::move(next_state));
        const std::shared_ptr<CapacityToken> new_token =
            next_states[route]->cuckoo_token;
        if (old_token != new_token) {
          sink_transitions.push_back(
              RouteCapacityTransition{route, old_token, new_token});
        }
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
      ApplyCapacityTransitions(sink_transitions);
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

  // route_states_ and the provisional capacity coordinator were created by
  // the constructor; the shared budget Q is finalized below after the route
  // count is known.

  auto snapshot = std::make_shared<EpochSnapshot>(fanout, H, route_count);

  // Hotness sampling state (docs section 9.1).
  route_heat_ = std::vector<std::atomic<uint64_t>>(route_count);
  for (auto& heat : route_heat_) {
    heat.store(0, std::memory_order_relaxed);
  }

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

  // ---- pass 2: rebuild every route's canonical state exclusively from
  // authoritative Manifest deltas. No Cuckoo is built here: memory Cuckoos
  // are constructed once per route below under the shared budget
  // (docs/epoch_get_and_cuckoo_capacity_design.md section 10.5).
  std::vector<std::shared_ptr<const RouteState>> recovered_states(route_count);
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
        s = RouteStateManager::ApplyRecoveryDelta(
            state.get(), &delta.inserts, nullptr, &delta.tombstones, 0, route,
            &next);
        if (!s.ok()) return s;
        state = std::move(next);
      }
      if (!delta.deletes.empty() || delta.sink_shift_delta != 0) {
        std::shared_ptr<const RouteState> next;
        s = RouteStateManager::ApplyRecoveryDelta(
            state.get(), nullptr, &delta.deletes, nullptr,
            delta.sink_shift_delta, route, &next);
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
      recovered_states[route] = std::move(state);
    }
  }
  snapshot->set_record_seq(max_seq);
  next_record_seq_.store(max_seq + 1, std::memory_order_relaxed);

  // ---- pass 3: fund and build the memory Cuckoos under the shared budget
  // Q=0 means unlimited. Every route either gets
  // one exact-capacity Available table or publishes Untrusted/nullptr; a
  // partial table is never published. When the routes' target capacities
  // exceed Q, routes with the highest expected fallback cost (unique live
  // key count) are restored first.
  {
    const uint64_t q_limit =
        options_.route_capacity_limit != 0
            ? options_.route_capacity_limit
            : std::numeric_limits<uint64_t>::max();
    capacity_ = CapacityCoordinator::Create(q_limit);
    // Recovery admission is a foreground, sequential transaction (no
    // reader exists before this function publishes), so tokens become
    // resident directly.
    RouteCapacityEnv recovery_env;
    recovery_env.initial_capacity = options_.route_initial_capacity;
    recovery_env.growth_factor = options_.route_growth_factor;
    recovery_env.target_load_factor_pct =
        options_.route_target_load_factor_pct;
    recovery_env.reserve = [this](uint64_t route, uint64_t cap) {
      return capacity_->TryReserveResident(route, cap);
    };
    RouteStateManager recovery_builder(options_.slab_hash_seed,
                                       recovery_env);

    // Pass 3a: exact unique live key count per route (preflight-equivalent
    // replay of the canonical state, docs section 10.2).
    std::vector<std::pair<uint64_t, uint64_t>> order;  // (unique, route)
    order.reserve(route_count);
    for (uint64_t route = 0; route < route_count; ++route) {
      if (recovered_states[route] == nullptr) continue;
      std::unordered_map<std::string, KSE> live;
      RouteStateManager::CollectLiveKeys(*recovered_states[route], &live);
      order.emplace_back(live.size(), route);
    }
    std::sort(order.begin(), order.end(),
              [](const auto& a, const auto& b) {
                if (a.first != b.first) return a.first > b.first;
                return a.second < b.second;
              });

    // Pass 3b: admit routes in priority order until the shared budget Q is
    // exhausted.
    uint64_t admitted_capacity = 0;
    for (const auto& item : order) {
      const uint64_t route = item.second;
      const uint64_t required =
          recovery_builder.BuildCapacityFor(item.first);
      if (admitted_capacity > q_limit ||
          required > q_limit - admitted_capacity) {
        // Not funded: publish Untrusted/nullptr; the background monitor
        // rebuilds it once capacity frees up (docs section 10.5 step 4).
        std::shared_ptr<const RouteState> untrusted;
        RouteStateManager::ApplyTrustLoss(recovered_states[route].get(),
                                          route, &untrusted);
        snapshot->SetRouteState(route, std::move(untrusted));
        continue;
      }
      std::vector<RouteKeyEntry> live;
      {
        std::unordered_map<std::string, KSE> live_map;
        RouteStateManager::CollectLiveKeys(*recovered_states[route], &live_map);
        live.reserve(live_map.size());
        for (const auto& entry : live_map) {
          live.push_back(RouteKeyEntry{entry.first, entry.second});
        }
      }
      std::shared_ptr<const RouteState> built;
      s = recovery_builder.BuildInitialCuckoo(route,
                                              recovered_states[route].get(),
                                              live, &built);
      if (!s.ok()) return s;
      admitted_capacity += built->cuckoo_capacity;
      snapshot->SetRouteState(route, std::move(built));
    }
  }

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
