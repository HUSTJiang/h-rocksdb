// Copyright (c) 2011-present, Facebook, Inc. All rights reserved.
// Route-LSM engine (docs/epoch_route_lsm_read_optimization_design.md).
// RouteReadTable SSTs and immutable read-source proofs share Version lifetime.

#include "db/epoch/epoch_engine.h"

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <limits>
#include <map>
#include <set>
#include <string>
#include <string_view>
#include <tuple>
#include <unordered_map>
#include <unordered_set>

#include "db/builder.h"
#include "db/column_family.h"
#include "db/compaction/clipping_iterator.h"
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
#include "file/filename.h"
#include "logging/logging.h"
#include "monitoring/statistics.h"
#include "rocksdb/system_clock.h"
#include "table/epoch_slab/read_table.h"
#include "table/merging_iterator.h"
#include "table/scoped_arena_iterator.h"
#include "table/table_builder.h"
#include "test_util/sync_point.h"
#include "util/coding.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {

// Native flushes keep a pending-output marker alive until their VersionEdit
// commit callback. Epoch flushes can emit several SSTs and may return from
// the worker before another flush thread commits their shared batch, so the
// marker is owned by the immutable FlushEpochDelta instead.
struct FlushPendingOutputGuard {
  DBImpl* db = nullptr;
  std::unique_ptr<std::list<uint64_t>::iterator> marker;

  ~FlushPendingOutputGuard() {
    if (db != nullptr && marker != nullptr) {
      // Delta destruction occurs while the DB mutex is held (either the
      // memtable commit callback or the flush rollback path).
      db->ReleaseFileNumberFromPendingOutputs(marker);
    }
  }
};

namespace {
std::atomic<uint32_t>& GetStatsSamplingShift() {
  static std::atomic<uint32_t> shift{4};
  return shift;
}
// Collects COW-copy counts of one flush publication into staging storage
// (design section 12); installs are serialized on the MANIFEST writer slot,
// so one batch is being prepared at a time.
class FlushCowCollectorScope {
 public:
  explicit FlushCowCollectorScope(CowSnapshotStats* stats) {
    BeginCowCollection(stats);
  }
  ~FlushCowCollectorScope() { EndCowCollection(); }
};

// Relocks a mutex when the scope exits, so a publication path can run its
// heavy work with the DB mutex released and still return with the caller's
// locking contract intact on every exit path.
template <typename Mutex>
class RelockOnExit {
 public:
  explicit RelockOnExit(Mutex* mu) : mu_(mu) {}
  ~RelockOnExit() { mu_->Lock(); }

 private:
  Mutex* mu_;
};

class SampledAddBatch {
 public:
  ~SampledAddBatch() { Flush(); }

  void Add(const SampledCounter& counter, uint64_t delta) {
    std::atomic<uint64_t>* raw = counter.raw();
    Slot& s = slots_[(reinterpret_cast<uintptr_t>(raw) >> 4) & (kSlots - 1)];
    if (s.counter != raw) {
      // Flush the previous counter while the slot's keepalive still owns it,
      // then adopt the new counter together with its keepalive. A raw pointer
      // is never retained without shared ownership, so a thread that samples
      // across an engine destruction can never write into freed memory.
      Flush(s);
      s.counter = raw;
      s.keepalive = counter.keepalive();
    }
    s.pending += delta;
    if (s.pending >= kFlushAt) Flush(s);
  }
  void Flush() {
    for (Slot& s : slots_) Flush(s);
  }

 private:
  struct Slot {
    std::atomic<uint64_t>* counter = nullptr;
    std::shared_ptr<std::atomic<uint64_t>> keepalive;
    uint64_t pending = 0;
  };
  static constexpr size_t kSlots = 32;
  static constexpr uint64_t kFlushAt = 256;

  static void Flush(Slot& s) {
    if (s.pending != 0 && s.counter != nullptr) {
      s.counter->fetch_add(s.pending, std::memory_order_relaxed);
    }
    s.pending = 0;
  }

  Slot slots_[kSlots];
};

SampledAddBatch& SampledAddTls() {
  static thread_local SampledAddBatch batch;
  return batch;
}

inline void SampledAdd(const SampledCounter& counter) {
  const uint32_t shift = GetStatsSamplingShift().load(std::memory_order_relaxed);
  if (shift == 0) {
    counter.fetch_add(1, std::memory_order_relaxed);
    return;
  }
  // Different metrics use this same stream. Sampling the low bits of an
  // event count would miss every other metric on a repeating two-event
  // path (e.g., clean miss followed by authoritative miss). Use the high
  // bits of a Weyl sequence so the selected slot rotates across requests.
  thread_local uint64_t phase = 0;
  phase += 0x9e3779b97f4a7c15ULL;
  if ((phase >> (64 - shift)) == 0) {
    SampledAddTls().Add(counter, 1ull << shift);
  }
}

}  // namespace

void SetEpochGetStatsSamplingShift(uint32_t shift) {
  GetStatsSamplingShift().store(shift & 31, std::memory_order_relaxed);
}

namespace {

std::atomic<uint64_t> g_epoch_lookup_file_calls{0};
std::atomic<uint64_t> g_epoch_fallback_gets{0};
// Diagnostics-only switches. Both are compile-time off unless the
// corresponding define is set, so the read hot path carries no runtime
// branch (a per-Get global load) for either of them.
#if defined(EPOCH_SLAB_COLLECT_STATS) || defined(EPOCH_SLAB_COLLECT_STATS_BUILD)
constexpr bool kCollectLookupFileStats = true;
#else
constexpr bool kCollectLookupFileStats = false;
#endif
struct GetState {
  GetState(ColumnFamilyData* cfd, Logger* info_log, Statistics* statistics,
           SystemClock* clock, const ReadOptions& read_opts,
           SequenceNumber snapshot_seq, const Slice& user_key,
           PinnableSlice* value_slice, ReadCallback* read_cb,
           bool prepare_full_context)
      : ucmp(cfd->user_comparator()),
        icmp(&cfd->internal_comparator()),
        table_cache(cfd->table_cache()),
        prefix_extractor(&cfd->GetLatestMutableCFOptions()->prefix_extractor),
        ro(&read_opts),
        value(value_slice),
        lkey(user_key, snapshot_seq),
        info_log_(info_log), statistics_(statistics), clock_(clock), callback_(read_cb) {
    if (prepare_full_context) EnsureGetContext();
    else route_query.emplace();
  }

  GetContext& EnsureGetContext() {
    if (get_context) return *get_context;
    TEST_SYNC_POINT("EpochEngine::GetContext:Create");
    get_context.emplace(ucmp, /*merge_operator=*/nullptr, info_log_, statistics_,
                        GetContext::kNotFound, lkey.user_key(), value,
                        /*columns=*/nullptr, /*value_found=*/nullptr,
                        &merge_context,
                        /*do_merge=*/true, &max_covering_tombstone_seq, clock_,
                        /*seq=*/nullptr, /*pinned_iters_mgr=*/nullptr, callback_,
                        /*is_blob_index=*/nullptr, /*tracing_get_id=*/0,
                        /*blob_fetcher=*/nullptr);
    if (route_query) get_context->SetRouteReadQuery(&*route_query);
    return *get_context;
  }

  const Comparator* ucmp;
  const InternalKeyComparator* icmp;
  TableCache* table_cache;
  const std::shared_ptr<const SliceTransform>* prefix_extractor;
  // The caller's ReadOptions outlives every GetState (it is a parameter of
  // the Get/MultiGet entry points), so the hot path stores a pointer instead
  // of copying the whole struct per Get. Nothing writes through it.
  const ReadOptions* ro;
  PinnableSlice* value;
  LookupKey lkey;
  MergeContext merge_context;
  SequenceNumber max_covering_tombstone_seq = 0;
  std::optional<ReadLookupContext> route_query;
  std::optional<GetContext> get_context;
  TableReader::LatestPointResult latest_result =
      TableReader::LatestPointResult::kNeedsFullReader;
  Logger* info_log_;
  Statistics* statistics_;
  SystemClock* clock_;
  ReadCallback* callback_;

  Status LookupFile(const FileMetaData& f, bool skip_filters = false) {
    if (kCollectLookupFileStats) {
      g_epoch_lookup_file_calls.fetch_add(1, std::memory_order_relaxed);
    }

    Status res = table_cache->Get(
        *ro, *icmp, f, lkey.internal_key(), &EnsureGetContext(), *prefix_extractor,
        /*file_read_hist=*/nullptr, skip_filters,
        /*level=*/0,
        /*max_file_size_for_l0_meta_pin=*/0);

    return res;
  }

  bool Terminal() const {
    if (latest_result == TableReader::LatestPointResult::kValue ||
        latest_result == TableReader::LatestPointResult::kDeleted) return true;
    if (!get_context) return false;
    const GetContext::GetState st = get_context->State();
    return st == GetContext::kFound || st == GetContext::kDeleted ||
           st == GetContext::kUnexpectedBlobIndex;
  }
};

Status FinishGet(GetState* st) {

  if (st->latest_result == TableReader::LatestPointResult::kValue) {

    return Status::OK();
  }
  if (st->latest_result == TableReader::LatestPointResult::kDeleted) {

    return Status::NotFound();
  }
  Status res;
  switch (st->get_context ? st->get_context->State() : GetContext::kNotFound) {
    case GetContext::kFound:
      if (!st->value->IsPinned()) st->value->PinSelf();
      res = Status::OK();
      break;
    case GetContext::kMerge:
      res = Status::Corruption("epoch get: merge state without operator");
      break;
    default:
      res = Status::NotFound();
      break;
  }

  return res;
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
  f.epoch_logical_level = ref.logical_level;
  f.epoch_logical_partition = ref.logical_partition;
  return f;
}

// Collects the worker-built output files of one flush delta. Consumed inputs
// are never included: they stay live (or are reclaimed by their own owner).
void CollectDeltaOutputs(const FlushEpochDelta& delta,
                         std::vector<uint64_t>* out) {
  for (const auto& o : delta.output_refs) {
    if (o.second.file_number != 0) out->push_back(o.second.file_number);
  }
  if (delta.tombstone_ref.has_value() &&
      delta.tombstone_ref->file_number != 0) {
    out->push_back(delta.tombstone_ref->file_number);
  }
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

class EpochFlushContext::Impl {
 public:
  friend class ROCKSDB_NAMESPACE::DBImpl;
  friend class ROCKSDB_NAMESPACE::epoch::EpochEngine;

  explicit Impl(EpochEngine* engine, std::vector<uint64_t> reserved_files,
                std::shared_ptr<FlushPendingOutputGuard> pending_guard)
      : engine_(engine),
        reserved_files_(std::move(reserved_files)),
        pending_guard_(std::move(pending_guard)) {}

  uint64_t NextReservedFile() {
    assert(next_reserved_file_ < reserved_files_.size());
    return reserved_files_[next_reserved_file_++];
  }

  Status BuildAndStage(ColumnFamilyData* cfd, const MutableCFOptions& moptions,
                       const FileOptions& fopts,
                       const std::vector<MemTable*>& mems,
                       const std::vector<SequenceNumber>& existing_snapshots,
                       SequenceNumber job_snapshot,
                       SnapshotChecker* snapshot_checker);

  // Deletes every output built by BuildAndStage. Only called when the flush
  // failed before the memtable commit path could take ownership; the commit
  // path (and its abort handling) owns cleanup afterwards.
  void DiscardBuiltOutputs();

  EpochEngine* engine_;
  // NewFileNumber is protected by the DB mutex. Flush workers build outside
  // that mutex, so all numbers they may need are reserved by
  // PrepareFlushLocked and consumed from this private range.
  std::vector<uint64_t> reserved_files_;
  size_t next_reserved_file_ = 0;
  // Immutable delta: filled by BuildAndStage, detached by TakeDelta. No
  // publishable snapshot, no staged route state, no handle assignment
  // happens here (docs/epoch_publication_consistency.md section 6.4).
  std::shared_ptr<FlushEpochDelta> delta_;
  // Worker-built outputs of this context, retained for DiscardBuiltOutputs.
  std::vector<uint64_t> built_outputs_;
  std::shared_ptr<FlushPendingOutputGuard> pending_guard_;
};

EpochFlushContext::~EpochFlushContext() {
  // Safety net: a context destroyed while still holding its delta never
  // reached the memtable commit path, so its outputs are unreachable and
  // must be reclaimed (section 6). After TakeDelta the engine owns them and
  // this is a no-op.
  if (impl_ != nullptr && impl_->delta_ != nullptr) {
    impl_->DiscardBuiltOutputs();
  }
}

Status EpochFlushContext::BuildAndStage(
    ColumnFamilyData* cfd, const MutableCFOptions& moptions,
    const FileOptions& fopts, const std::vector<MemTable*>& mems,
    const std::vector<SequenceNumber>& existing_snapshots,
    SequenceNumber job_snapshot, SnapshotChecker* snapshot_checker) {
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
  delta->metadata_patch = std::make_shared<MetadataPatch>();
  delta->metadata_patch->output_capsules = std::make_shared<ReadCapsuleOutputs>();
  // Failure cleanup (docs/write_path_sst_lifecycle_refactor_design.md section
  // 6.1): every output already moved into this delta is unreachable unless
  // BuildAndStage returns OK and the flush commit path takes ownership. The
  // internal builders clean up their own partial output; this guard covers
  // outputs built before a later step of this function failed.
  struct DeltaGuard {
    EpochEngine* engine;
    FlushEpochDelta* delta;
    bool armed = true;
    ~DeltaGuard() {
      if (!armed) return;
      std::vector<uint64_t> files;
      CollectDeltaOutputs(*delta, &files);
      engine->DeleteAbandonedFiles(files);
    }
  } delta_guard{engine, delta.get()};
  if (auto published = engine->current_snapshot(); published != nullptr) {
    delta->metadata_patch->base_record_seq = published->record_seq();
  }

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

  // The merge stream is internal-key ordered, so every version of a user key
  // is adjacent. Dedup by comparing with the previous user key: a hash set of
  // full key strings costs a hash + node allocation per version for no
  // additional safety (docs section 15). Identities are represented in the
  // route evidence plane and arbitrated only through sealed side evidence.
  // ---- collect memtable range tombstones ----
  struct RawTomb {
    std::string start;
    std::string end;
    SequenceNumber seq;
  };
  std::vector<RawTomb> raw_tombs;
  for (MemTable* m : mems) {
    // Recovery stages the active memtable through this path before it ever
    // became immutable, so its fragmented tombstone list may not exist yet.
    // Build it here (frozen context: recovery holds the DB mutex, normal
    // flushes pass immutable memtables) instead of tripping the
    // constructed-list expectation of the immutable iterator path.
    if (!m->IsFragmentedRangeTombstonesConstructed(/*allow_empty=*/false)) {
      m->ConstructFragmentedRangeTombstones();
    }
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

  if (raw_tombs.empty() && mems.empty()) return Status::OK();

  const uint64_t route_count = map_copy.BottomRangeCount();

  // ---- per-route tombstones (clipped to each route's bottom range) ----
  // Clipping happens in the route-key domain with bytewise comparisons, and a
  // side clipped by the route boundary is stored open (empty) rather than as
  // the synthetic boundary string. Route fragments may be compared by the CF
  // comparator on the read/install paths, so no synthetic boundary may ever
  // appear here.
  // ---- build one SST per touched partition ----
  const uint64_t lane_count = map_copy.StagePartitionCount(0);
  std::vector<uint64_t> lane_files(lane_count);
  for (auto& f : lane_files) f = NextReservedFile();
  TableBuilderOptions lane_opts(
      *cfd->ioptions(), moptions, cfd->internal_comparator(),
      cfd->int_tbl_prop_collector_factories(),
      moptions.compression_per_level.empty() ? kNoCompression : moptions.compression_per_level[0],
      moptions.compression_opts, cfd->GetID(), cfd->GetName(), 0, false,
      TableFileCreationReason::kFlush);
  std::vector<FileMetaData> lane_meta(lane_count);
  std::vector<TableProperties> lane_props(lane_count);
  std::vector<std::shared_ptr<const ReadTableBuildContext>> read_contexts;
  if (cfd->ioptions()->table_factory->GetOptions<RouteReadTableOptions>()) {
    read_contexts.reserve(lane_count);
    for (uint64_t p = 0; p < lane_count; ++p)
      read_contexts.push_back(engine->MakeReadTableContext(
          lane_files[p], 0, p, delta->metadata_patch->output_capsules));
  }

  Status multi = BuildTableMulti(
      engine->db_->dbname_, engine->db_->versions_.get(),
      engine->db_->immutable_db_options_, lane_opts, fopts, cfd->table_cache(),
      merged.get(), lane_files,
      [&](const ParsedInternalKey& ikey, const Slice&, bool /*is_range_del*/) {
        return static_cast<size_t>(map_copy.PathForRoute(
            map_copy.AssignStableRoute(ikey.user_key), 0));
      }, &lane_meta, &lane_props, existing_snapshots,
      0, job_snapshot, snapshot_checker, false, cfd->internal_stats(),
      nullptr, nullptr, SeqnoToTimeMapping(), Env::IO_HIGH, nullptr,
      nullptr, nullptr, read_contexts.empty() ? nullptr : &read_contexts);
  if (!multi.ok()) return multi;
  for (uint64_t p = 0; p < lane_count; ++p) {
    auto& meta = lane_meta[p];
    if (meta.fd.GetFileSize() == 0) continue;

    SstRef ref;
    ref.file_number = meta.fd.GetNumber();
    ref.file_size = meta.fd.GetFileSize();
    ref.path_id = meta.fd.GetPathId();
    ref.smallest_seqno = meta.fd.smallest_seqno;
    ref.largest_seqno = meta.fd.largest_seqno;
    delta->metadata_patch->newest_flush_sequence = std::max(
        delta->metadata_patch->newest_flush_sequence, ref.largest_seqno);
    ref.smallest_internal_key = meta.smallest.Encode().ToString();
    ref.largest_internal_key = meta.largest.Encode().ToString();
    delta->output_refs.emplace_back(p, std::move(ref));
    const SstRef& output = delta->output_refs.back().second;
    FileFact fact;
    fact.file_number = output.file_number;
    fact.path_id = output.path_id;
    fact.level = 0;
    fact.partition = p;
    fact.file_size = output.file_size;
    fact.smallest_seqno = output.smallest_seqno;
    fact.largest_seqno = output.largest_seqno;
    fact.epoch_number = output.epoch_number;
    fact.smallest_internal_key = output.smallest_internal_key;
    fact.largest_internal_key = output.largest_internal_key;
    delta->metadata_patch->files_add.push_back(std::move(fact));
  }

  // ---- tombstone-only SST (sorts as the oldest L0 child of this flush) ----
  if (!raw_tombs.empty()) {
    std::vector<std::unique_ptr<FragmentedRangeTombstoneIterator>> range_its;
    for (MemTable* m : mems) {
      if (!m->IsFragmentedRangeTombstonesConstructed(/*allow_empty=*/false)) {
        m->ConstructFragmentedRangeTombstones();
      }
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
    meta.fd = FileDescriptor(NextReservedFile(), 0, 0);
    std::unique_ptr<InternalIterator> empty_iter(NewEmptyInternalIterator());
    Status bs = engine->BuildSstFromEntries(
        moptions, fopts, empty_iter.get(), std::move(range_its),
        /*write_range_tombstones=*/true, meta.fd.GetNumber(), &meta,
        existing_snapshots, job_snapshot, snapshot_checker,
        /*preserve_range_tombstones=*/true,
        /*flush_output=*/true, delta->metadata_patch->output_capsules);
    if (!bs.ok()) return bs;
    if (meta.fd.GetFileSize() > 0) {
      SstRef ref;
      ref.file_number = meta.fd.GetNumber();
      ref.file_size = meta.fd.GetFileSize();
      ref.path_id = meta.fd.GetPathId();
      ref.smallest_seqno = meta.fd.smallest_seqno;
      ref.largest_seqno = meta.fd.largest_seqno;
      delta->metadata_patch->newest_flush_sequence = std::max(
          delta->metadata_patch->newest_flush_sequence, ref.largest_seqno);
      ref.smallest_internal_key = meta.smallest.Encode().ToString();
      ref.largest_internal_key = meta.largest.Encode().ToString();
      delta->tombstone_ref = std::move(ref);
      const SstRef& tomb = *delta->tombstone_ref;
      FileFact fact;
      fact.file_number = tomb.file_number;
      fact.path_id = tomb.path_id;
      fact.level = kTombstoneSstLevel;
      fact.partition = 0;
      fact.file_size = tomb.file_size;
      fact.smallest_seqno = tomb.smallest_seqno;
      fact.largest_seqno = tomb.largest_seqno;
      fact.epoch_number = tomb.epoch_number;
      fact.smallest_internal_key = tomb.smallest_internal_key;
      fact.largest_internal_key = tomb.largest_internal_key;
      delta->metadata_patch->files_add.push_back(std::move(fact));
    }
  }

  // Record the base generation of exactly the routes this delta modifies.
  // The install hook validates these and only these, so a flush commit stays
  // O(touched) instead of O(route_count); untouched routes cannot be
  // invalidated by this patch.

  engine->metrics_.flush_build_count.fetch_add(1, std::memory_order_relaxed);
  delta_guard.armed = false;
  delta->pending_output_guard = pending_guard_;
  delta_ = std::move(delta);
  CollectDeltaOutputs(*delta_, &built_outputs_);
  return Status::OK();
}

void EpochFlushContext::Impl::DiscardBuiltOutputs() {
  engine_->DeleteAbandonedFiles(built_outputs_);
  built_outputs_.clear();
}

void EpochFlushContext::DiscardBuiltOutputs() { impl_->DiscardBuiltOutputs(); }

// ---------------------------------------------------------------------
// Engine lifecycle
// ---------------------------------------------------------------------

EpochEngine::EpochEngine(DBImpl* db, ColumnFamilyData* cfd,
                         EpochSlabOptions options)
    : db_(db), cfd_(cfd), options_(options) {
  read_source_arena_ = std::make_shared<ReadProjectionArena>();
  if (cfd_ != nullptr) {
    const auto* o = cfd_->ioptions()->table_factory->GetOptions<RouteReadTableOptions>();
    assert(o != nullptr);
    read_protocol_.cf_id = cfd_->GetID();
    read_protocol_.normalization_id = o->normalization_id;
    read_protocol_.SetKeys(o->hash_keys);
  }
  if (db_ != nullptr && db_->versions_ != nullptr)
    db_->versions_->SetEpochInstallHook(this);
}

EpochEngine::~EpochEngine() {
  StopCompactionThread();
  if (db_ != nullptr && db_->versions_ != nullptr) {
    db_->versions_->SetEpochInstallHook(nullptr);
  }
}

// ---------------------------------------------------------------------
// Native install hook (docs/epoch_simple_unified_design.md section 8) and
// flush batch preflight
// ---------------------------------------------------------------------

// ---------------------------------------------------------------------
// Native install hook (docs/epoch_simple_unified_design.md section 8)
// ---------------------------------------------------------------------

Status EpochEngine::ApplyOneCompactionDeltaLocked(
    CompactionEpochDelta* delta,
    const std::shared_ptr<const EpochSnapshot>& base, VersionEdit* edit,
    std::shared_ptr<EpochSnapshot>* next_io) {
  db_->mutex_.AssertHeld();
  const auto& tasks = delta->tasks;
  if (tasks.empty()) {
    return Status::OK();
  }
  if (base == nullptr) {
    return Status::Corruption("epoch compaction: missing base snapshot");
  }
  const auto install_apply_start = std::chrono::steady_clock::now();
  if (*next_io == nullptr) {
    *next_io = base->Clone();
  }
  std::shared_ptr<EpochSnapshot>& next = *next_io;
  std::vector<CompactionTask*> accepted;
  // The O(n) per-task apply (COW delta + per-route sink/scatter index
  // rebuild) runs with the DB mutex RELEASED. The MANIFEST writer slot this
  // hook is called under keeps the commit base stable, so `base` cannot go
  // stale; only the (brief) fact emission that follows holds the DB mutex.
  db_->mutex_.Unlock();
  for (CompactionTask* task : tasks) {
    // Validate and apply against the evolving batch view. Same-batch
    // publications (a flush that bumped a touched route's generation, or an
    // earlier accepted task that consumed tree prefixes / changed bottom
    // files) must be observed, otherwise a stale plan is applied on top of
    // them and its committed facts contradict the published image.
    Status v = ValidateTaskAgainst(*task, *next);
    if (!v.ok()) {
      cmetrics_.stale_plan_retry.fetch_add(1, std::memory_order_relaxed);
      task->run_status = v;
      continue;
    }
    const auto task_apply_start = std::chrono::steady_clock::now();
    v = ApplyTaskDelta(task, *next, next.get());
    {
      const uint64_t task_apply_ns = static_cast<uint64_t>(
          std::chrono::duration_cast<std::chrono::nanoseconds>(
              std::chrono::steady_clock::now() - task_apply_start)
              .count());
      if (task->has_sink || task->standalone_sink) {
        cmetrics_.install_apply_sink_ns.fetch_add(task_apply_ns,
                                                  std::memory_order_relaxed);
      } else {
        cmetrics_.install_apply_scatter_ns.fetch_add(
            task_apply_ns, std::memory_order_relaxed);
      }
    }
    if (!v.ok()) {
      cmetrics_.stale_plan_retry.fetch_add(1, std::memory_order_relaxed);
      task->run_status = v;
      continue;
    }
    accepted.push_back(task);
  }
  db_->mutex_.Lock();
  cmetrics_.install_apply_ns.fetch_add(
      static_cast<uint64_t>(
          std::chrono::duration_cast<std::chrono::nanoseconds>(
              std::chrono::steady_clock::now() - install_apply_start)
              .count()),
      std::memory_order_relaxed);

  if (accepted.empty()) {
    // Every plan in the batch went stale: the caller discards the batch and
    // replans. The candidate snapshot is dropped with the batch.
    Status s = Status::Incomplete("epoch compaction install: all plans stale");
    for (CompactionTask* task : tasks) {
      if (task != nullptr && !task->run_status.ok()) {
        s = task->run_status;
        break;
      }
    }
    install_batch_retry_flush_ = false;
    last_hook_failure_swallowable_ = false;
    return s;
  }

  Status status;
  const uint64_t record_seq = next_record_seq_.fetch_add(1);
  next->set_record_seq(record_seq);
  // FinalizeInstallBatch shares one VersionEdit across every delta of the
  // batch. A flush/rebuild delta that precedes this compaction has already
  // appended its own file facts to `edit`; snapshot them so the consistency
  // check below compares exactly this compaction's contribution.
  std::set<uint64_t> pre_add;
  std::set<uint64_t> pre_remove;
  for (const auto& file : edit->GetNewFiles()) {
    const uint64_t fn = file.second.fd.GetNumber();
    if (fn != 0) pre_add.insert(fn);
  }
  for (const auto& file : edit->GetDeletedFiles()) {
    if (file.second != 0) pre_remove.insert(file.second);
  }
  MutableCFOptions moptions = *cfd_->GetLatestMutableCFOptions();
  for (CompactionTask* task : accepted) {
    if (task->job != nullptr) {
      if (task->single_pass) {
        // The single-pass worker already sealed the files directly; publish
        // their exact metadata without asking CompactionJob to install a
        // second, independently scanned output set.
        for (const auto& fact : task->metadata_patch->files_add) {
          SstRef ref;
          ref.file_number = fact.file_number;
          ref.path_id = fact.path_id;
          ref.file_size = fact.file_size;
          ref.smallest_seqno = fact.smallest_seqno;
          ref.largest_seqno = fact.largest_seqno;
          ref.epoch_number = fact.epoch_number;
          ref.smallest_internal_key = fact.smallest_internal_key;
          ref.largest_internal_key = fact.largest_internal_key;
          ref.logical_level = static_cast<int32_t>(fact.level);
          ref.logical_partition = fact.partition;
          edit->AddFile(0, MakeFileMeta(ref, nullptr));
        }
        for (const auto& fact : task->metadata_patch->files_remove) {
          edit->DeleteFile(0, fact.file_number);
        }
      } else {
        status = task->job->InstallInto(moptions, edit);
        if (!status.ok()) break;
      }
      for (const auto& output : task->outputs) {
        for (const auto& ref : output.second) {
          if (!edit->SetEpochPlacement(ref.file_number, output.first.first,
                                       output.first.second)) {
            status = Status::Corruption(
                "epoch compaction: output placement file missing");
            break;
          }
        }
        if (!status.ok()) break;
      }
    }
    if (!status.ok()) break;
  }
  if (status.ok()) {
    // The VersionEdit must carry exactly the same physical file facts that
    // the worker used to build the metadata patch. This check is deliberately
    // cheap (file-number sets only) and runs before LogAndApply; it prevents
    // a future output-extraction change from publishing an SST that the
    // projection does not name.
    std::set<uint64_t> expected_add;
    std::set<uint64_t> expected_remove;
    for (CompactionTask* task : accepted) {
      if (task->metadata_patch == nullptr) {
        status = Status::Corruption(
            "epoch compaction install: accepted task has no patch");
        break;
      }
      for (const auto& fact : task->metadata_patch->files_add) {
        if (fact.file_number != 0) expected_add.insert(fact.file_number);
      }
      for (const auto& fact : task->metadata_patch->files_remove) {
        if (fact.file_number != 0) expected_remove.insert(fact.file_number);
      }
    }
    if (status.ok()) {
      std::set<uint64_t> actual_add;
      for (const auto& file : edit->GetNewFiles()) {
        if (file.second.fd.GetNumber() != 0) {
          actual_add.insert(file.second.fd.GetNumber());
        }
      }
      std::set<uint64_t> actual_remove;
      for (const auto& file : edit->GetDeletedFiles()) {
        if (file.second != 0) actual_remove.insert(file.second);
      }
      for (uint64_t fn : pre_add) actual_add.erase(fn);
      for (uint64_t fn : pre_remove) actual_remove.erase(fn);
      if (actual_add != expected_add || actual_remove != expected_remove) {
        status = Status::Corruption(
            "epoch compaction install: VersionEdit/file-fact mismatch");
      }
    }
  }
  if (status.ok()) {

    // Fault injection (docs/epoch_publication_consistency.md section 12.5):
    // the physical job succeeded but the Manifest install fails. The
    // candidate snapshot is never published and the outputs are rolled back
    // with the job; the plan is replanned.
    Status injected = Status::OK();
    TEST_SYNC_POINT_CALLBACK(
        "EpochEngine::CompactionInstall:InjectLogAndApplyFailure", &injected);
    if (!injected.ok()) {
      status = injected;
    }
  }
  if (!status.ok()) {
    install_batch_retry_flush_ = false;
    last_hook_failure_swallowable_ = false;
    return status;
  }
  next->RefreshReadViews();
  install_batch_tasks_ = accepted;
  return Status::OK();
}

namespace {

// Untrusted route image used by every reset publisher (eviction, untrusted
// rebuild admission): the resident table is released and the route falls back
// to the route-local read path until a fresh image is admitted.

}  // namespace

Status EpochEngine::ApplyEpochDeltas(
    ColumnFamilyData* cfd, const std::shared_ptr<const EpochSnapshot>& base,
    const autovector<VersionEdit*>& edits, VersionEdit* derived_facts,
    std::shared_ptr<const EpochSnapshot>* next) {
  db_->mutex_.AssertHeld();
  *next = base;
  if (cfd != cfd_) {
    return Status::OK();
  }
  cmetrics_.install_batch_count.fetch_add(1, std::memory_order_relaxed);
  assert(!install_batch_active_);
  install_batch_active_ = true;
  install_batch_recovering_ = in_recovery_install_;
  install_batch_flush_outputs_.clear();
  install_batch_flush_guards_.clear();
  install_batch_tasks_.clear();

  install_batch_retry_flush_ = false;
  install_batch_cow_ = CowSnapshotStats();
  install_batch_next_.reset();

  const auto hook_pre_start = std::chrono::steady_clock::now();
  std::shared_ptr<EpochSnapshot> mutable_next;
  // Routes whose candidate state was created inside this batch: their
  // projections are invisible to readers and may be mutated in place by the
  // later deltas of the same batch.

  uint64_t last_record_seq = base != nullptr ? base->record_seq() : 0;
  const bool record_flush_metrics = !install_batch_recovering_;
  // MANIFEST writes are grouped (VersionSet::LogAndApply coalesces every
  // queued writer), so this batch can carry a flush of this CF together with
  // an opportunistic background rebuild/reset/compaction delta from another
  // caller, in either queue order. Whether the batch carries a flush must
  // therefore be known before the first delta is applied: only flush deltas
  // get a restore-and-retry outcome, and a stale internal delta must never
  // turn a flush batch into a background error just because it happened to
  // sort first.
  bool batch_has_flush = false;
  for (VersionEdit* edit : edits) {
    const std::shared_ptr<EpochDelta>& delta = edit->GetEpochDelta();
    if (delta != nullptr && delta->kind() == EpochDeltaKind::kFlush) {
      batch_has_flush = true;
      break;
    }
  }
  bool saw_flush = false;
  {
    FlushCowCollectorScope cow_scope(&install_batch_cow_);
    for (VersionEdit* edit : edits) {
      const std::shared_ptr<EpochDelta>& delta = edit->GetEpochDelta();
      if (delta == nullptr) {
        continue;
      }
      switch (delta->kind()) {
        case EpochDeltaKind::kFlush: {
          saw_flush = true;
          auto* flush_delta = static_cast<FlushEpochDelta*>(delta.get());
          CollectDeltaOutputs(*flush_delta, &install_batch_flush_outputs_);
          if (flush_delta->pending_output_guard != nullptr) {
            install_batch_flush_guards_.push_back(
                flush_delta->pending_output_guard);
          }
          if (base == nullptr) {
            install_batch_retry_flush_ = false;
            last_hook_failure_swallowable_ = saw_flush;
            EpochInstallRolledBack();
            return Status::Corruption("epoch flush: missing base snapshot");
          }
          Status ds = ApplyOneFlushDeltaLocked(
              derived_facts, flush_delta, *base, &mutable_next);
          if (!ds.ok()) {
            install_batch_retry_flush_ = ds.IsIncomplete() || ds.IsBusy();
            last_hook_failure_swallowable_ = saw_flush;
            if (install_batch_retry_flush_) {
              TEST_SYNC_POINT("EpochEngine::FlushBatchFinalize:BeforeRetry");
            }
            EpochInstallRolledBack();
            return ds;
          }
          last_record_seq = next_record_seq_.fetch_add(1);
          break;
        }

        case EpochDeltaKind::kCompaction: {
          auto* comp_delta = static_cast<CompactionEpochDelta*>(delta.get());
          Status cs = ApplyOneCompactionDeltaLocked(
              comp_delta, base, derived_facts, &mutable_next);
          if (!cs.ok()) {
            // A flush delta earlier in this batch already mutated
            // `mutable_next`; its VersionEdit cannot commit either, so the
            // flush memtables must be restored and retried by MemTableList.
            install_batch_retry_flush_ = batch_has_flush;
            last_hook_failure_swallowable_ = batch_has_flush;
            EpochInstallRolledBack();
            return cs;
          }
          break;
        }
        default: {
          install_batch_retry_flush_ = false;
          last_hook_failure_swallowable_ = saw_flush;
          EpochInstallRolledBack();
          return Status::NotSupported(
              "epoch install: unsupported delta kind");
        }
      }
    }
  }
  cmetrics_.install_hook_pre_ns.fetch_add(
      static_cast<uint64_t>(
          std::chrono::duration_cast<std::chrono::nanoseconds>(
              std::chrono::steady_clock::now() - hook_pre_start)
              .count()),
      std::memory_order_relaxed);
  const auto refresh_views_start = std::chrono::steady_clock::now();
  std::sort(install_batch_flush_outputs_.begin(),
            install_batch_flush_outputs_.end());
  install_batch_flush_outputs_.erase(
      std::unique(install_batch_flush_outputs_.begin(),
                  install_batch_flush_outputs_.end()),
      install_batch_flush_outputs_.end());
  if (record_flush_metrics && mutable_next != nullptr) {
    // record_seq is process-local and strictly follows commit order.
    mutable_next->set_record_seq(last_record_seq);
  }
  if (mutable_next != nullptr) {
    // Freeze the read views before the snapshot becomes visible.
    mutable_next->RefreshReadViews();
    *next = mutable_next;
  }
  install_batch_next_ = *next;
  cmetrics_.install_refresh_views_ns.fetch_add(
      static_cast<uint64_t>(
          std::chrono::duration_cast<std::chrono::nanoseconds>(
              std::chrono::steady_clock::now() - refresh_views_start)
              .count()),
      std::memory_order_relaxed);
  return Status::OK();
}

void EpochEngine::EpochInstallCommitted() {
  db_->mutex_.AssertHeld();
  const auto commit_start = std::chrono::steady_clock::now();
  cmetrics_.cow_levels_copied.fetch_add(install_batch_cow_.levels_copied,
                                        std::memory_order_relaxed);
  cmetrics_.cow_partition_directories_copied.fetch_add(
      install_batch_cow_.partition_directories_copied,
      std::memory_order_relaxed);
  cmetrics_.cow_partition_lists_copied.fetch_add(
      install_batch_cow_.partition_lists_copied, std::memory_order_relaxed);
  cmetrics_.bottom_chunks_copied.fetch_add(install_batch_cow_.bottom_chunks_copied,
                                           std::memory_order_relaxed);
  cmetrics_.route_chunks_copied.fetch_add(install_batch_cow_.route_chunks_copied,
                                          std::memory_order_relaxed);
  cmetrics_.tombstone_list_copied.fetch_add(
      install_batch_cow_.tombstone_lists_copied, std::memory_order_relaxed);

  if (!install_batch_tasks_.empty()) {

    for (CompactionTask* task : install_batch_tasks_) {
      RecordInstalledTaskMetrics(*task);

    }
    TEST_SYNC_POINT("EpochEngine::CompactionInstall:Committed");
  }
  for (auto& guard : install_batch_flush_guards_) {
    // Erase the pending-output marker from the DB list, not just the
    // iterator: a bare marker.reset() destroys the iterator without erasing
    // its list node, so MinObsoleteSstNumberToKeep() would stay pinned to the
    // first flush number and DeleteObsoleteFiles could never reclaim an SST
    // (observed as the 12G/2.5G runtime-vs-reopen space gap).
    if (guard != nullptr) {
      db_->ReleaseFileNumberFromPendingOutputs(guard->marker);
    }
  }
  install_batch_active_ = false;
  install_batch_flush_outputs_.clear();
  install_batch_flush_guards_.clear();
  install_batch_tasks_.clear();

  install_batch_retry_flush_ = false;
  install_batch_recovering_ = false;
  cmetrics_.install_commit_ns.fetch_add(
      static_cast<uint64_t>(
          std::chrono::duration_cast<std::chrono::nanoseconds>(
              std::chrono::steady_clock::now() - commit_start)
              .count()),
      std::memory_order_relaxed);
  NotifyCompaction();

}

void EpochEngine::EpochInstallRolledBack() {
  db_->mutex_.AssertHeld();

  if (!install_batch_flush_outputs_.empty()) {
    DeleteAbandonedFiles(install_batch_flush_outputs_, true);
  }
  for (auto& guard : install_batch_flush_guards_) {
    if (guard != nullptr) {
      db_->ReleaseFileNumberFromPendingOutputs(guard->marker);
    }
  }
  install_batch_active_ = false;
  install_batch_next_.reset();

  install_batch_flush_outputs_.clear();
  install_batch_flush_guards_.clear();
  install_batch_tasks_.clear();

  install_batch_retry_flush_ = false;
  install_batch_recovering_ = false;
  // The retry request is queued by FlushBatchOutcomeLocked once MemTableList
  // (or the LogAndApply cleanup callback) restored the memtables; at this
  // point they are still marked in-progress and the request would be dropped.
  NotifyCompaction();

}

// ---------------------------------------------------------------------
// Epoch writer
// ---------------------------------------------------------------------

namespace {
// Shared state for ParallelForRoutes. Items are claimed atomically; every
// claimed item is pure compute, so the claimer always completes it. The
// caller executes the same body and only waits for claimed items, never for
// helper threads to be scheduled: a caller holding the MANIFEST writer slot
// cannot deadlock even if every spare pool thread is blocked elsewhere.
struct ParallelBuildCtx {
  EpochEngine* engine = nullptr;
  std::function<void(size_t)> fn;
  size_t count = 0;
  std::atomic<size_t> next{0};
  std::atomic<size_t> done{0};
  std::mutex mu;
  std::condition_variable cv;
};

// Heap payload so a starved helper may run the thunk after the caller
// returned; it only touches the (shared, self-contained) context and finds
// every index already claimed, so it performs no work and publishes nothing.
struct ParallelBuildJob {
  std::shared_ptr<ParallelBuildCtx> ctx;
};
}  // namespace

void EpochEngine::ParallelBuildThunk(void* arg) {
  std::unique_ptr<ParallelBuildJob> job(static_cast<ParallelBuildJob*>(arg));
  ParallelBuildCtx& ctx = *job->ctx;
  for (;;) {
    const size_t i = ctx.next.fetch_add(1, std::memory_order_relaxed);
    if (i >= ctx.count) break;
    ctx.fn(i);
    if (ctx.done.fetch_add(1, std::memory_order_acq_rel) + 1 == ctx.count) {
      std::lock_guard<std::mutex> lk(ctx.mu);
      ctx.cv.notify_all();
    }
  }
  ctx.engine->OnScheduledJobDone();
}

void EpochEngine::ParallelForRoutes(
    size_t count, const std::function<void(size_t)>& fn) {
  if (count == 0) return;
  Env* env = db_ != nullptr ? db_->env_ : nullptr;
  const bool use_pool = env != nullptr &&
                        async_scheduling_.load(std::memory_order_acquire) &&
                        pool_cap_ > 1 && count > 1;
  if (!use_pool) {
    for (size_t i = 0; i < count; ++i) fn(i);
    return;
  }
  auto ctx = std::make_shared<ParallelBuildCtx>();
  ctx->engine = this;
  ctx->fn = fn;
  ctx->count = count;
  const size_t helpers = std::min<size_t>(pool_cap_ - 1, count - 1);
  for (size_t w = 0; w < helpers; ++w) {
    ScheduleJob(&EpochEngine::ParallelBuildThunk,
                new ParallelBuildJob{ctx});
  }
  for (;;) {
    const size_t i = ctx->next.fetch_add(1, std::memory_order_relaxed);
    if (i >= count) break;
    fn(i);
    ctx->done.fetch_add(1, std::memory_order_acq_rel);
  }
  std::unique_lock<std::mutex> lk(ctx->mu);
  ctx->cv.wait(lk, [&]() {
    return ctx->done.load(std::memory_order_acquire) == count;
  });
}

Status EpochEngine::ApplyOneFlushDeltaLocked(
    VersionEdit* edit, FlushEpochDelta* delta, const EpochSnapshot& current,
    std::shared_ptr<EpochSnapshot>* next_io) {
  // All output file numbers were reserved by PrepareFlushLocked while the DB
  // mutex was held; this publication step only consumes immutable metadata.

  const bool record_flush_metrics = !in_recovery_install_;
    if (delta->metadata_patch == nullptr) {
    return Status::Corruption("epoch flush: missing metadata patch");
  }
  Status capsule_status = ValidateReadOutputCapsules(*delta->metadata_patch);
  if (!capsule_status.ok()) return capsule_status;
  if (delta->metadata_patch->base_record_seq > current.record_seq()) {
    if (record_flush_metrics) {
      metrics_.flush_abort_count.fetch_add(1, std::memory_order_relaxed);
    }
    return Status::Incomplete("epoch flush: patch from a future snapshot");
  }
  if (record_flush_metrics) {
    metrics_.flush_count.fetch_add(1, std::memory_order_relaxed);
  }
  // Flush deltas use blind newest-wins identity replacement. Physical flush
  // completion can be out of order, so never let a logically older delta
  // overwrite a newer committed candidate. The native flush path retries an
  // Incomplete delta against the current snapshot. The fence observes the
  // evolving batch view (`view` already folds earlier deltas of this batch;
  // a fresh clone carries the same sequence as its source).
  if (delta->metadata_patch->newest_flush_sequence != 0 &&
      delta->metadata_patch->newest_flush_sequence <
          ((*next_io) ? (*next_io)->newest_flush_sequence() : current.newest_flush_sequence())) {
    if (record_flush_metrics) {
      metrics_.flush_abort_count.fetch_add(1, std::memory_order_relaxed);
    }
    return Status::Incomplete("epoch flush: stale logical sequence");
  }

  db_->mutex_.Unlock();
  RelockOnExit<decltype(db_->mutex_)> relock_on_exit(&db_->mutex_);

  if (*next_io == nullptr) {
    const auto clone_start = std::chrono::steady_clock::now();
    *next_io = current.Clone();
    if (record_flush_metrics) {
      metrics_.flush_snapshot_clone_ns.fetch_add(
          static_cast<uint64_t>(
              std::chrono::duration_cast<std::chrono::nanoseconds>(
                  std::chrono::steady_clock::now() - clone_start)
                  .count()),
          std::memory_order_relaxed);
    }
  }
  EpochSnapshot* next = next_io->get();

    if (delta->tombstone_ref.has_value()) {
      SstRef ref = *delta->tombstone_ref;
      ref.epoch_number = cfd_->NewEpochNumber();
      ref.logical_level = kTombstoneSstLevel;
      next->AppendTombstoneSst(ref);
      // The tombstone SST must also be part of the Version's L0 so that the
      // standard iterator path sees the range deletions.
      FileMetaData tf = MakeFileMeta(ref, nullptr);
      edit->AddFile(0, tf);
    }
    for (auto& item : delta->output_refs) {
      SstRef ref = item.second;
      ref.epoch_number = cfd_->NewEpochNumber();
      ref.logical_level = 0;
      ref.logical_partition = item.first;
      next->AppendSst(0, item.first, ref);
      FileMetaData f = MakeFileMeta(ref, nullptr);
      edit->AddFile(0, f);
    }

  Status source_status = ApplyReadSourceFlush(*delta->metadata_patch, next);
  if (!source_status.ok()) return source_status;
  if (delta->metadata_patch->newest_flush_sequence != 0)
    next->set_newest_flush_sequence(std::max(next->newest_flush_sequence(),
        delta->metadata_patch->newest_flush_sequence));
  return Status::OK();
}

Status EpochEngine::InstallRecoveryFlushDelta(
    std::shared_ptr<FlushEpochDelta> delta, VersionEdit* edit) {
  db_->mutex_.AssertHeld();
  if (delta == nullptr) return Status::OK();
  // Native recovery install: the delta rides the WAL-recovery VersionEdit and
  // is applied by the install hook when LogAndApplyForRecovery commits the
  // combined edit (docs/epoch_simple_unified_design.md section 8). Recovery
  // runs single-threaded before the DB serves, so apply order is exactly the
  // edit order of the combined batch.
  in_recovery_install_ = true;
  edit->SetEpochDelta(std::move(delta));
  return Status::OK();
}

Status EpochEngine::FinalizeRecovery(VersionEdit* edit) {
  db_->mutex_.AssertHeld();
  // The engine can manage a non-default column family (GaussDB gate), so its
  // edits must name the CF explicitly; VersionEdit only omits the id for the
  // default CF.
  edit->SetColumnFamily(cfd_->GetID());
  in_recovery_install_ = false;
  return Status::OK();
}

void EpochEngine::DeleteAbandonedFiles(const std::vector<uint64_t>& files,
                                      bool manifest_attempted) {
  if (manifest_attempted) db_->mutex_.AssertHeld();
  for (uint64_t fn : files) {
    if (manifest_attempted && db_->versions_->IsSstInUncertainManifest(fn)) {
      ROCKS_LOG_WARN(db_->immutable_db_options_.info_log,
                    "epoch engine: retained uncertain MANIFEST output #%" PRIu64,
                    fn);
      continue;
    }
    // Epoch worker outputs are created by BuildTable with
    // TableFileName(cfd_->ioptions()->cf_paths, number, path_id=0); reclaim
    // them through the identical path construction.
    const std::string fname =
        TableFileName(cfd_->ioptions()->cf_paths, fn, 0);
    Status ds = db_->GetEnv()->DeleteFile(fname);
    if (ds.ok()) {
      ROCKS_LOG_INFO(db_->immutable_db_options_.info_log,
                     "epoch engine: reclaimed abandoned worker output #%" PRIu64,
                     fn);
    } else {
      ROCKS_LOG_WARN(db_->immutable_db_options_.info_log,
                     "epoch engine: failed to reclaim abandoned worker output "
                     "#%" PRIu64 ": %s",
                     fn, ds.ToString().c_str());
    }
  }
}

Status EpochEngine::PrepareFlushBatchLocked(
    const autovector<VersionEdit*>& edit_list) {
  db_->mutex_.AssertHeld();
  TEST_SYNC_POINT("EpochEngine::FlushBatchFinalize:Enter");
  // Validation-only preflight. The actual snapshot mutation is performed by
  // the native install hook inside LogAndApply (ApplyEpochDeltas); this
  // preflight preserves the historical failure contract: a stale worker
  // patch aborts the attempt before the MANIFEST write, MemTableList restores
  // the memtables and the caller reports the attempt as successful so the
  // retried flush makes progress.
  auto current = current_snapshot();
  if (current == nullptr) {
    return Status::OK();
  }
  // Every non-OK return below aborts the attempt before the MANIFEST write;
  // MemTableList restores the memtables and reports the attempt as
  // successful (outcome hook). Two liveness duties belong here: mark the
  // failure swallowable so the restored batch does not surface as a
  // background error, and queue the retry because the restored memtables
  // have no FlushRequest left (a synchronous DB::Flush() waiting in
  // WaitForFlushMemTables would otherwise wait forever).
  auto abandon = [this](Status st) {
    // Retry scheduling happens in FlushBatchOutcomeLocked: it must run after
    // MemTableList restored the batch, otherwise imm()->IsFlushPending() is
    // still false and ScheduleFlushRetry is a no-op.
    last_hook_failure_swallowable_ = true;
    return st;
  };
  for (VersionEdit* edit : edit_list) {
    if (edit == nullptr) continue;
    const std::shared_ptr<EpochDelta>& delta = edit->GetEpochDelta();
    if (delta == nullptr || delta->kind() != EpochDeltaKind::kFlush) {
      continue;
    }
    auto* flush_delta = static_cast<FlushEpochDelta*>(delta.get());
    if (flush_delta->metadata_patch == nullptr) {
      return abandon(Status::Corruption("epoch flush: missing metadata patch"));
    }
    if (flush_delta->metadata_patch->base_record_seq > current->record_seq()) {
      return abandon(
          Status::Incomplete("epoch flush: patch from a future snapshot"));
    }

    if (flush_delta->metadata_patch->newest_flush_sequence != 0 &&
        flush_delta->metadata_patch->newest_flush_sequence <
            current->newest_flush_sequence()) {
      return abandon(Status::Incomplete("epoch flush: stale logical sequence"));
    }
  }
  // Fault injection (docs/epoch_publication_consistency.md section 12.5):
  // the attempt fails before the MANIFEST write exactly like a stale patch.
  Status injected = Status::OK();
  TEST_SYNC_POINT_CALLBACK("EpochEngine::FlushBatchFinalize:InjectFailure",
                           &injected);
  if (!injected.ok()) {
    return abandon(injected);
  }
  return Status::OK();
}

bool EpochEngine::FlushBatchOutcomeLocked(const Status& s) {
  db_->mutex_.AssertHeld();
  if (s.ok()) {
    last_hook_failure_swallowable_ = false;
    return false;
  }
  const bool swallow = last_hook_failure_swallowable_;
  last_hook_failure_swallowable_ = false;
  if (swallow && db_ != nullptr && cfd_ != nullptr && !cfd_->IsDropped()) {
    // The caller restored the batch (preflight abort) or the failed
    // LogAndApply cleanup callback did, so the memtables are pending again
    // and a synchronous DB::Flush() waiting in WaitForFlushMemTables needs a
    // queued FlushRequest to make progress.
    db_->ScheduleFlushRetry(cfd_);
  }
  return swallow;
}

// ---------------------------------------------------------------------
// Compaction coordinator (docs/compaction_optimization_design.md)
//
// One coordinator thread owns pick/plan, reservation, launch and install
// ordering. Fixed-size workers execute physical CompactionJobs outside all
// engine locks; every planned task is a real merge of real input SSTs.
// Installs serialize through the MANIFEST writer slot exactly like the flush
// path, so parallelism cannot change the publication consistency model.
// ---------------------------------------------------------------------

uint32_t EpochEngine::ResolvePoolWorkers() const {
  // All epoch background work runs as Env::LOW jobs and shares the native
  // pool sized by max_background_compactions / max_background_jobs, resolved
  // the same way DBImpl::GetBGJobLimits does. The engine owns no threads.
  int max_compactions = -1;
  int max_flushes = -1;
  int max_jobs = 2;
  if (db_ != nullptr) {
    max_compactions = db_->mutable_db_options_.max_background_compactions;
    max_flushes = db_->mutable_db_options_.max_background_flushes;
    max_jobs = db_->mutable_db_options_.max_background_jobs;
  }
  int resolved = 1;
  if (max_compactions == -1 && max_flushes == -1) {
    const int flushes = std::max(1, max_jobs / 4);
    resolved = std::max(1, max_jobs - flushes);
  } else {
    resolved = std::max(1, max_compactions == -1 ? 1 : max_compactions);
  }
  constexpr uint32_t kWorkerCap = 64;
  return std::min(static_cast<uint32_t>(resolved), kWorkerCap);
}

uint32_t EpochEngine::LeafGroupSize() const {
  // 0 and 1 both mean "one leaf per job" (maximum parallelism).
  return options_.epoch_compaction_leaf_group == 0
             ? 1
             : options_.epoch_compaction_leaf_group;
}

void EpochEngine::ScheduleJob(void (*fn)(void*), void* arg) {
  Env* env = db_ != nullptr ? db_->env_ : nullptr;
  if (env == nullptr) {
    // No Env available (harness without a DB): run the unit inline. Callers
    // must not hold compaction_exec_mu_ in that case.
    fn(arg);
    return;
  }
  scheduled_jobs_.fetch_add(1, std::memory_order_acq_rel);
  env->Schedule(fn, arg, Env::LOW);
}

void EpochEngine::OnScheduledJobDone() {
  if (scheduled_jobs_.fetch_sub(1, std::memory_order_acq_rel) == 1) {
    jobs_cv_.notify_all();
  }
}

void EpochEngine::PlannerThunk(void* arg) {
  auto* self = static_cast<EpochEngine*>(arg);
  self->RunPlannerPass();
  self->OnScheduledJobDone();
}

void EpochEngine::LeafJobThunk(void* arg) {
  std::unique_ptr<LeafJob> job(static_cast<LeafJob*>(arg));
  EpochEngine* self = job->owner;
  self->RunLeafJobTask(*job);
  self->OnScheduledJobDone();
}

void EpochEngine::InstallThunk(void* arg) {
  auto* self = static_cast<EpochEngine*>(arg);
  self->RunInstallPass();
  self->OnScheduledJobDone();
}

void EpochEngine::MaybeSchedulePlanner() {
  if (!async_scheduling_.load(std::memory_order_acquire) || stop_compaction_) {
    return;
  }
  bool expected = false;
  if (planner_scheduled_.compare_exchange_strong(
          expected, true, std::memory_order_acq_rel)) {
    ScheduleJob(&EpochEngine::PlannerThunk, this);
  }
}

void EpochEngine::MaybeScheduleInstaller() {
  if (!async_scheduling_.load(std::memory_order_acquire) || stop_compaction_) {
    return;
  }
  bool expected = false;
  if (installer_scheduled_.compare_exchange_strong(
          expected, true, std::memory_order_acq_rel)) {
    ScheduleJob(&EpochEngine::InstallThunk, this);
  }
}

void EpochEngine::StartCompactionThread() {
  {
    std::lock_guard<std::mutex> l(compaction_mu_);
    if (async_scheduling_.load(std::memory_order_acquire)) return;
    stop_compaction_ = false;
    pool_cap_ = ResolvePoolWorkers();
    async_scheduling_.store(true, std::memory_order_release);
  }
  NotifyCompaction();

}

void EpochEngine::StopCompactionThread() {
  {
    std::lock_guard<std::mutex> l(compaction_mu_);
    stop_compaction_ = true;
    async_scheduling_.store(false, std::memory_order_release);
  }
  compaction_cv_.notify_all();
  // Every scheduled job finishes on its own; wait for the native pool to
  // drain. Jobs never publish after this point because the passes check
  // async_scheduling_ before doing work.
  {
    std::unique_lock<std::mutex> lk(jobs_mu_);
    jobs_cv_.wait(lk, [this]() {
      return scheduled_jobs_.load(std::memory_order_acquire) == 0;
    });
  }
  // Teardown discards queued results and in-flight tasks without publishing
  // (design section 10.1).
  std::vector<std::unique_ptr<CompactionTask>> leftover;
  {
    std::lock_guard<std::mutex> sched(compaction_exec_mu_);
    while (!done_jobs_.empty()) {
      leftover.push_back(std::move(done_jobs_.front()));
      done_jobs_.pop_front();
    }
    pending_installs_ = 0;
    pending_leaf_jobs_.clear();
    while (!tasks_in_flight_.empty()) {
      leftover.push_back(std::move(tasks_in_flight_.front()));
      tasks_in_flight_.pop_front();
    }
  }
  for (auto& task : leftover) {
    DiscardTask(std::move(task));
  }
}

void EpochEngine::NotifyCompaction() {
  notify_compaction_requested_.store(true, std::memory_order_release);
  compaction_cv_.notify_all();
  MaybeSchedulePlanner();
  MaybeScheduleInstaller();
}

void EpochEngine::RunPlannerPass() {
  for (;;) {
    if (!async_scheduling_.load(std::memory_order_acquire) ||
        stop_compaction_) {
      break;
    }
    if (!DriveCoordinator()) break;
  }
  planner_scheduled_.store(false, std::memory_order_release);
  // Close the lost-wakeup window: a request that arrived while this pass was
  // finishing either saw planner_scheduled_ false and scheduled itself, or
  // left the flag for this recheck.
  if (notify_compaction_requested_.exchange(false, std::memory_order_acq_rel)) {
    MaybeSchedulePlanner();
  }
}

void EpochEngine::RunLeafJobTask(const LeafJob& job) {
  RunLeafJob(job);
  leaf_jobs_outstanding_.fetch_sub(1, std::memory_order_acq_rel);
  const bool task_finished =
      job.task->leaf_jobs_pending.load(std::memory_order_acquire) == 0;
  {
    std::lock_guard<std::mutex> sched(compaction_exec_mu_);
    PumpLeafJobsLocked();
  }
  // Planning is a full scan over partitions, so it is coalesced: only a
  // finished task (a publication or a freed reservation) can unlock new
  // closures. Per-leaf completions just feed the local pump above.
  if (task_finished) {
    MaybeScheduleInstaller();

    NotifyCompaction();
  }
}

void EpochEngine::InstallBatchOnInstaller(
    std::vector<std::unique_ptr<CompactionTask>>& batch) {
  std::vector<CompactionTask*> installable;
  installable.reserve(batch.size());
  for (auto& task : batch) {
    if (task->run_status.ok()) installable.push_back(task.get());
  }
  Status s = Status::OK();
  if (!installable.empty()) {
    s = InstallTaskBatch(installable);
  }
  if (s.ok()) {
    // Accepted tasks published; rejected ones carry their per-task status.
    for (auto& task : batch) {
      if (task->run_status.ok()) {
        CleanupNativeTask(task.get());
        FinishTask(std::move(task));
      } else {
        DiscardTask(std::move(task));
      }
    }
    return;
  }
  // Hard failure (or every plan in the batch went stale): discard every
  // physical output and release every reservation (sections 10.1, 10.2).
  // Already published work is untouched.
  for (auto& task : batch) {
    DiscardTask(std::move(task));
  }
  if (s.IsIncomplete() || s.IsBusy()) {
    // Stale or contended: reservations were released above; the plan will be
    // picked again fresh (stale_plan_retry is counted inside the install
    // transaction per rejected task).
    return;
  }
  if (db_ != nullptr) {
    InstrumentedMutexLock lock(&db_->mutex_);
    db_->error_handler_.SetBGError(s, BackgroundErrorReason::kCompaction);
  }
}

void EpochEngine::RunInstallPass() {
  for (;;) {
    std::vector<std::unique_ptr<CompactionTask>> batch;
    {
      std::lock_guard<std::mutex> sched(compaction_exec_mu_);
      while (!done_jobs_.empty()) {
        batch.push_back(std::move(done_jobs_.front()));
        done_jobs_.pop_front();
      }
      if (batch.empty()) break;
      pending_installs_ -= batch.size();
      std::set<const void*> distinct_sources;
      for (const auto& t : tasks_in_flight_) {
        distinct_sources.insert(t->source.get());
      }
      for (const auto& j : pending_leaf_jobs_) {
        distinct_sources.insert(j.task->source.get());
      }
    }
    InstallBatchOnInstaller(batch);
  }
  installer_scheduled_.store(false, std::memory_order_release);
  {
    std::lock_guard<std::mutex> sched(compaction_exec_mu_);
    if (!done_jobs_.empty()) {
      installer_scheduled_.store(true, std::memory_order_release);
      ScheduleJob(&EpochEngine::InstallThunk, this);
    }
  }
  MaybeSchedulePlanner();

}

bool EpochEngine::DriveCoordinator() {
  bool progressed = false;

  // Launch as much independent new work as the reservation, worker and
  // pending-install limits allow (section 8.1). Installs are published by the
  // dedicated installer thread, so the coordinator never stalls on the DB
  // mutex / LogAndApply while planning the next closure (docs 7.5.6).
  for (;;) {
    {
      std::lock_guard<std::mutex> sched(compaction_exec_mu_);
      // Leaf-job backpressure (section 8.3): keep the engine strictly below
      // the native LOW pool size so a native task (manual compaction, another
      // DB sharing the Env) always finds a thread, and count publications so
      // a burst of completed tasks cannot outrun the installer. Only new
      // launches are throttled, never already-published data.
      const uint64_t busy = leaf_jobs_outstanding_.load(std::memory_order_relaxed) +
                            pending_installs_;
      const uint64_t cap =
          pool_cap_ > 1 ? static_cast<uint64_t>(pool_cap_ - 1) : 1;
      if (busy >= cap) {
        cmetrics_.output_backpressure_ns.fetch_add(1000000,
                                                   std::memory_order_relaxed);
        break;
      }
    }
    auto task = PlanNextTask();
    if (task == nullptr) break;
    Status s = PreparePhysicalTask(task.get());
    if (s.IsIncomplete() || s.IsBusy()) {
      CleanupNativeTask(task.get());
      FinishTask(std::move(task));
      break;
    }
    if (!s.ok()) {
      CleanupNativeTask(task.get());
      FinishTask(std::move(task));
      if (db_ != nullptr) {
        InstrumentedMutexLock lock(&db_->mutex_);
        db_->error_handler_.SetBGError(s, BackgroundErrorReason::kCompaction);
      }
      return progressed;
    }
    if (task->single_pass && !task->ordered_leaves.empty()) {
      // Seed the task's range tombstones here, on the coordinator, before
      // any leaf job is queued (docs 7.5.8). The collection is a one-time
      // metadata scan; if it ran lazily inside the first leaf job, every
      // other worker that picked up a job of the same task would block on
      // std::call_once for its duration. A failure abandons the task before
      // any leaf executes and takes the same discard path as a worker-side
      // seed failure.
      Status seed = EnsureTaskRangeDels(task.get());
      if (!seed.ok()) {
        SetTaskRunStatus(task.get(), seed);
        {
          std::lock_guard<std::mutex> sched(compaction_exec_mu_);
          ++pending_installs_;
          done_jobs_.push_back(std::move(task));
        }
        NotifyCompaction();
        progressed = true;
        continue;
      }
    }
    {
      std::lock_guard<std::mutex> sched(compaction_exec_mu_);
      EnqueueLeafJobsLocked(std::move(task));
    }
    progressed = true;
  }
  return progressed;
}

Status EpochEngine::WaitForCompactionDrain(uint64_t timeout_ms) {
  const auto mandatory_drain_complete = [](const EpochSnapshot& snapshot) {
    for (uint32_t level = 0; level < snapshot.num_levels(); ++level) {
      for (uint64_t partition = 0; partition < snapshot.PartitionCount(level);
           ++partition) {
        // PartitionFiles contains only real SSTs, so this is the exact
        // waitforcompaction stability invariant.
        if (snapshot.PartitionFiles(level, partition).size() >=
            snapshot.fanout()) {
          return false;
        }
      }
    }
    return true;
  };
  const auto coordinator_idle = [this]() {
    if (leaf_jobs_outstanding_.load(std::memory_order_acquire) != 0 ||
        planner_scheduled_.load(std::memory_order_acquire) ||
        installer_scheduled_.load(std::memory_order_acquire)) {
      return false;
    }
    std::lock_guard<std::mutex> sched(compaction_exec_mu_);
    return pending_leaf_jobs_.empty() && tasks_in_flight_.empty() &&
           done_jobs_.empty() &&
           pending_installs_ == 0 && reserved_physical_files_.empty() &&
           reserved_consumed_partitions_.empty() &&
           reserved_bottom_routes_.empty() && reserved_route_mutations_.empty();
  };
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
  for (;;) {
    // Planning walks every level/partition (tree + sink) and copies input
    // file lists; while reservations or jobs are in flight the coordinator
    // owns the pipeline, so re-planning would only burn CPU. Wait for
    // quiescence first.
    if (!coordinator_idle()) {
      if (std::chrono::steady_clock::now() >= deadline) {
        return Status::TimedOut("epoch compaction drain timeout");
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
      continue;
    }
    auto snapshot = current_snapshot();
    CompactionTreePlan tree = BuildCompactionTree(*snapshot);
    SinkPlan sink = PickSink(*snapshot);
    if (tree.valid || !sink.inputs.empty()) {
      if (std::chrono::steady_clock::now() >= deadline) {
        return Status::TimedOut("epoch compaction drain timeout");
      }
      // Without background workers this executes the task inline; with
      // workers the coordinator owns it, so make sure its pass is awake: the
      // drain must not depend on an external event to pick visible work up.
      if (!RunOneCompaction()) {
        NotifyCompaction();
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
      }
      continue;
    }
    // No mandatory work is visible; the stable-drain barrier is now "no
    // reserved or in-flight task" plus a recheck of the published snapshot
    // (a task planned between the two checks still violates quiescence, so
    // the loop re-runs).
    snapshot = current_snapshot();
    if (mandatory_drain_complete(*snapshot)) {
      return Status::OK();
    }
    if (std::chrono::steady_clock::now() >= deadline) {
      return Status::TimedOut("epoch compaction drain timeout");
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
}

std::unique_ptr<EpochFlushContext> EpochEngine::PrepareFlushLocked(
    const std::vector<MemTable*>& mems, uint64_t first_file_number) {
  if (mems.empty()) return nullptr;
  db_->mutex_.AssertHeld();
  // Reserve every physical output number before the worker drops the DB
  // mutex. The lane count is fixed for the current stage map; a tombstone
  // lane may add one output.
  auto pending_guard = std::make_shared<FlushPendingOutputGuard>();
  pending_guard->db = db_;
  // The first physical lane reuses the native flush number, which FlushJob
  // allocated before calling this function. Capture that explicit number as
  // the watermark: capturing current_next_file_number() here would leave the
  // first output unprotected, and DeleteObsoleteFiles could delete it while
  // the memtable commit that names it is still queued behind other writers.
  // The first physical lane reuses the native flush number, which FlushJob
  // allocated before calling this function. Capture that explicit number as
  // the watermark: capturing current_next_file_number() here would leave the
  // first output unprotected, and DeleteObsoleteFiles could delete it while
  // the memtable commit that names it is still queued behind other writers.
  // The first physical lane reuses the native flush number, which FlushJob
  // allocated before calling this function. Capture that explicit number as
  // the watermark: capturing current_next_file_number() here would leave the
  // first output unprotected, and DeleteObsoleteFiles could delete it while
  // the memtable commit that names it is still queued behind other writers.
  pending_guard->marker = std::make_unique<std::list<uint64_t>::iterator>(
      db_->CaptureFileNumberInPendingOutputs(
          first_file_number != 0 ? first_file_number
                                 : db_->versions_->current_next_file_number()));
  // Flush always targets the shared stage0 partition. A tombstone lane may
  // add one additional physical file.
  const size_t output_count =
      static_cast<size_t>(partition_map_.StagePartitionCount(0)) + 1;
  std::vector<uint64_t> reserved;
  reserved.reserve(std::max<size_t>(1, output_count));
  if (first_file_number != 0) {
    reserved.push_back(first_file_number);
  }
  const size_t already_reserved = reserved.size();
  for (size_t i = already_reserved;
       i < std::max<size_t>(1, output_count); ++i) {
    reserved.push_back(db_->versions_->NewFileNumber());
  }
  auto ctx = std::make_unique<EpochFlushContext>();
  ctx->impl_ = std::make_unique<EpochFlushContext::Impl>(
      this, std::move(reserved), std::move(pending_guard));
  return ctx;
}

// ---------------------------------------------------------------------
// Write path guards
// ---------------------------------------------------------------------


EpochEngine::ReadSourceMemoryUsage EpochEngine::GetReadSourceMemoryUsage() const {
  ReadSourceMemoryUsage out;
  if (!read_source_arena_) return out;
  const auto snapshot = current_snapshot();
  for (uint64_t route = 0; route < snapshot->route_count(); ++route) {
    const auto* state = snapshot->route_state(route);
    if (!state || !state->read_source) continue;
    const auto& image = *state->read_source;
    ++out.scopes;
    out.singleton_scopes += image.singleton();
    out.empty_scopes += image.state() == ReadSourceProjection::State::kTrustedEmpty;
    out.multi_source_scopes += image.canonical_sources() > 1;
    out.classes += image.classes().entries();
    out.slots += 8ULL * image.classes().options().half_buckets;
    out.catalog_slots += image.catalog_slots();
    out.dirty_scopes += image.classes().has_dirty();
    out.untrusted_scopes += image.state() == ReadSourceProjection::State::kUntrusted;
    out.current_referenced_bytes += image.ReferencedBytes();
  }
  out.arena_live_bytes = read_source_arena_->live_bytes();
  out.arena_peak_bytes = read_source_arena_->peak_bytes();
  out.migrations = read_source_arena_->migration_stats();
  {
    // Diagnostics only, outside the point-read path. The list includes fixed
    // old Versions; an unpublished Version under construction is separate.
    InstrumentedMutexLock lock(&db_->mutex_);
    out.current_file_lookup_bytes =
        cfd_->current()->storage_info()->DenseFileMetadataAllocatedBytes();
    out.file_lookup_object_bytes_per_version =
        sizeof(std::vector<FileMetaData*>) + sizeof(uint64_t);
    auto* dummy = cfd_->dummy_versions();
    for (auto* version = dummy->Next(); version != dummy;
         version = version->Next()) {
      out.live_version_file_lookup_bytes +=
          version->storage_info()->DenseFileMetadataAllocatedBytes() +
          out.file_lookup_object_bytes_per_version;
    }
    // Unique-key normalization is proven here only for a complete singleton
    // upper cover with no bottom files. With multiple sources or missing
    // readers, physical per-file members are NOT a unique-key denominator.
    const auto* version = cfd_->current();
    out.memory_version_number = version->GetVersionNumber();
    const auto* bound = version->epoch_snapshot().get();
    bool unique = bound != nullptr;
    std::unordered_set<uint64_t> canonical;
    if (bound != nullptr) {
      for (uint64_t route = 0; route < bound->route_count(); ++route) {
        if (bound->BottomCount(route) != 0) unique = false;
        const auto* state = bound->route_state(route);
        if (!state || !state->read_source) { unique = false; continue; }
        const auto& image = *state->read_source;
        if (image.state() == ReadSourceProjection::State::kTrustedEmpty)
          continue;
        if (!image.singleton() ||
            image.state() != ReadSourceProjection::State::kTrusted)
          unique = false;
        for (auto number : image.CanonicalFiles()) canonical.insert(number);
      }
    }
    const auto* storage = version->storage_info();
    for (int level = 0; level < storage->num_levels(); ++level) {
      for (const auto* meta : storage->LevelFiles(level)) {
        if (!meta->fd.table_reader) {
          ++out.missing_resident_reader_files;
          unique = false;
          continue;
        }
        ++out.current_resident_readers;
        out.current_reader_partial_bytes +=
            meta->fd.table_reader->ApproximateMemoryUsage();
        const auto properties = meta->fd.table_reader->GetTableProperties();
        if (!properties) { unique = false; continue; }
        out.physical_point_members += properties->num_filter_entries;
        if (properties->num_filter_entries &&
            canonical.count(meta->fd.GetNumber()) == 0) unique = false;
      }
    }
    out.unique_upper_keys_proven = unique;
    if (unique) out.unique_upper_keys = out.physical_point_members;
  }
  return out;
}

EpochEngineMetrics EpochEngine::GetMetrics() const {
  // Publish this thread's batched samples so same-thread diagnostics are
  // exact up to the per-slot batch tail.
  SampledAddTls().Flush();
  EpochEngineMetrics out;
  out.get_source_proven =
      metrics_.get_source_proven.load(std::memory_order_relaxed);
  out.get_probe_clean_miss =
      metrics_.get_probe_clean_miss.load(std::memory_order_relaxed);
  out.get_source_ordered_fallback =
      metrics_.get_source_ordered_fallback.load(std::memory_order_relaxed);
  out.get_authoritative_miss =
      metrics_.get_authoritative_miss.load(std::memory_order_relaxed);
  out.get_fallback_sst_probes =
      metrics_.get_fallback_sst_probes.load(std::memory_order_relaxed);
  out.get_bottom_sst_probes =
      metrics_.get_bottom_sst_probes.load(std::memory_order_relaxed);
  out.route_local_iter =
      metrics_.route_local_iter.load(std::memory_order_relaxed);
  out.route_local_pruned_files =
      metrics_.route_local_pruned_files.load(std::memory_order_relaxed);
  out.range_contract_fallback =
      metrics_.range_contract_fallback.load(std::memory_order_relaxed);

  out.flush_count = metrics_.flush_count.load(std::memory_order_relaxed);
  out.flush_snapshot_clone_ns =
      metrics_.flush_snapshot_clone_ns.load(std::memory_order_relaxed);
  out.flush_route_apply_ns =
      metrics_.flush_route_apply_ns.load(std::memory_order_relaxed);
  out.flush_build_count =
      metrics_.flush_build_count.load(std::memory_order_relaxed);
  out.flush_abort_count =
      metrics_.flush_abort_count.load(std::memory_order_relaxed);
  // ---- compaction coordinator metrics (design section 12) ----
  out.plan_count = cmetrics_.plan_count.load(std::memory_order_relaxed);
  out.reservation_failure =
      cmetrics_.reservation_failure.load(std::memory_order_relaxed);
  {
    std::lock_guard<std::mutex> sched(
        const_cast<std::mutex&>(compaction_exec_mu_));
    out.leaf_jobs_queued = 0;
    out.active_leaf_jobs = leaf_jobs_outstanding_.load(std::memory_order_relaxed);
    out.leaf_job_peak_in_flight = leaf_jobs_peak_;
  }
  out.leaf_job_count = cmetrics_.leaf_job_count.load(std::memory_order_relaxed);
  out.leaf_job_run_ns =
      cmetrics_.leaf_job_run_ns.load(std::memory_order_relaxed);
  out.leaf_job_open_count =
      cmetrics_.leaf_job_open_count.load(std::memory_order_relaxed);
  out.stale_plan_retry =
      cmetrics_.stale_plan_retry.load(std::memory_order_relaxed);
  out.job_input_sst_bytes =
      cmetrics_.job_input_sst_bytes.load(std::memory_order_relaxed);
  out.job_output_sst_bytes =
      cmetrics_.job_output_sst_bytes.load(std::memory_order_relaxed);
  out.job_run_time_ns = cmetrics_.job_run_time_ns.load(std::memory_order_relaxed);
  out.scatter_job_count =
      cmetrics_.scatter_job_count.load(std::memory_order_relaxed);
  out.scatter_job_ns = cmetrics_.scatter_job_ns.load(std::memory_order_relaxed);
  out.sink_job_count = cmetrics_.sink_job_count.load(std::memory_order_relaxed);
  out.sink_job_ns = cmetrics_.sink_job_ns.load(std::memory_order_relaxed);
  out.worker_utilization_ns =
      cmetrics_.worker_utilization_ns.load(std::memory_order_relaxed);
  out.overlap_rejection_count =
      cmetrics_.overlap_rejection_count.load(std::memory_order_relaxed);
  out.output_backpressure_ns =
      cmetrics_.output_backpressure_ns.load(std::memory_order_relaxed);
  out.install_count = cmetrics_.install_count.load(std::memory_order_relaxed);
  out.install_ns = cmetrics_.install_ns.load(std::memory_order_relaxed);
  out.install_apply_ns =
      cmetrics_.install_apply_ns.load(std::memory_order_relaxed);
  out.install_apply_scatter_ns =
      cmetrics_.install_apply_scatter_ns.load(std::memory_order_relaxed);
  out.install_apply_sink_ns =
      cmetrics_.install_apply_sink_ns.load(std::memory_order_relaxed);
  out.install_sinkloop_ns =
      cmetrics_.install_sinkloop_ns.load(std::memory_order_relaxed);
  out.install_commit_ns =
      cmetrics_.install_commit_ns.load(std::memory_order_relaxed);
  out.install_publish_ns =
      cmetrics_.install_publish_ns.load(std::memory_order_relaxed);
  out.install_hook_pre_ns =
      cmetrics_.install_hook_pre_ns.load(std::memory_order_relaxed);
  out.install_refresh_views_ns =
      cmetrics_.install_refresh_views_ns.load(std::memory_order_relaxed);
  out.install_batch_count =
      cmetrics_.install_batch_count.load(std::memory_order_relaxed);
  out.install_logapply_ns =
      cmetrics_.install_logapply_ns.load(std::memory_order_relaxed);
  out.cow_levels_copied =
      cmetrics_.cow_levels_copied.load(std::memory_order_relaxed);
  out.cow_partition_directories_copied =
      cmetrics_.cow_partition_directories_copied.load(std::memory_order_relaxed);
  out.cow_partition_lists_copied =
      cmetrics_.cow_partition_lists_copied.load(std::memory_order_relaxed);
  out.bottom_chunks_copied =
      cmetrics_.bottom_chunks_copied.load(std::memory_order_relaxed);
  out.route_chunks_copied =
      cmetrics_.route_chunks_copied.load(std::memory_order_relaxed);
  out.tombstone_list_copied =
      cmetrics_.tombstone_list_copied.load(std::memory_order_relaxed);
  return out;
}

// ---------------------------------------------------------------------
// Read path
// ---------------------------------------------------------------------

bool EpochEngine::ResolveSingleRouteRange(const ReadOptions& read_options,
                                          uint64_t* route) const {
  if (route == nullptr || partition_map_.BottomRangeCount() == 0) {
    return false;
  }
  static const bool disabled = getenv("EPOCH_DISABLE_ROUTE_LOCAL_ITER") != nullptr;
  if (disabled) return false;  // A/B measurement knob for the T1 fast path
  const Slice* lower = read_options.iterate_lower_bound;
  const Slice* upper = read_options.iterate_upper_bound;
  if (lower == nullptr || upper == nullptr || lower->empty() ||
      upper->empty()) {
    // A one-sided bound cannot prove the scan stays inside one route: the
    // open side may cross route boundaries (ordered mode) or span tables
    // (table-hash mode). The full merge stays the correct fallback.
    return false;
  }
  return partition_map_.SingleRouteRange(*lower, *upper, route);
}

Status EpochEngine::Get(const ReadOptions& read_options, SuperVersion* sv,
                        SequenceNumber snapshot, bool is_latest,
                        const Slice& key, PinnableSlice* value,
                        ReadCallback* callback) {
  // Callback reads (GaussDB transactions: unprepared/rolled-back/CSN
  // visibility) take the route fast path as well. GetLatestPoint checks the
  // candidate callback before returning a value or deletion. An invisible head
  // declines to GetState's GetContext, which filters records per sequence with
  // "invisible -> continue to the older version" semantics
  // (GetContext::CheckCallback), and every probe that cannot conclude falls
  // back to the route-local newest->oldest walk. A hidden newer record can
  // only turn a terminal probe into that walk, never produce a wrong value.
  // Only an explicit RocksDB snapshot needs historical-version resolution
  // across the full L0 history, so it keeps the oracle.
  if (!is_latest) {
    return GetFromOrderedSources(read_options, sv, snapshot, key, value, callback);
  }
  // The SuperVersion pins the exact EpochSnapshot committed together with
  // this Version: one pin fixes the physical and the logical view at once
  // (docs/epoch_publication_consistency.md sections 4.5 and 7.1). Get never
  // loads the current Version's snapshot separately.
  // `sv` is pinned for the entire Get, so copying the shared_ptr here would
  // add an atomic refcount increment/decrement to every read. Keep a raw
  // pointer instead; the SuperVersion owns the immutable snapshot until the
  // caller releases its pin.
  const EpochSnapshot* snap = sv->epoch_snapshot.get();
  if (snap == nullptr) {
    // A SuperVersion installed before the engine published anything (or a
    // non-epoch SuperVersion): the oracle is the correctness path.
    return GetFromOrderedSources(read_options, sv, snapshot, key, value, callback);
  }
  const uint64_t route = partition_map_.AssignStableRoute(key);
  return GetWithRoute(read_options, sv, snapshot, key, route, snap,
                      snap->read_view(route), value, callback);
}

Status EpochEngine::GetWithRoute(
    const ReadOptions& read_options, SuperVersion* sv, SequenceNumber snapshot,
    const Slice& key, uint64_t route, const EpochSnapshot* snap,
    const EpochSnapshot::RouteReadView& route_view, PinnableSlice* value,
    ReadCallback* callback) {

  GetState st(cfd_, db_->immutable_db_options_.info_log.get(), db_->stats_,
              db_->immutable_db_options_.clock, read_options, snapshot, key,
              value, callback, false);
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

    TEST_SYNC_POINT("EpochEngine::SstRead:AfterMemtables");
    // The pinned Version owns both source authority and resident file metadata.
    // Missing/untrusted source images use the ordered path. Every candidate
    // retains independent AMQ gating and exact resident block selection.
    auto lookup_resident = [&](const FileMetaData& resident,
                               bool proven = false) {
      TableReader* reader = resident.fd.table_reader;
      if (reader && !reader->MayContainLatestPoint(key, &*st.route_query))
        return Status::OK();
      if (proven && reader && !st.get_context && !read_options.snapshot &&
          read_options.read_tier == kReadAllTier && !read_options.timestamp &&
          !st.table_cache->HasRowCache() &&
          st.max_covering_tombstone_seq == 0 &&
          st.merge_context.GetNumOperands() == 0) {
        Status direct = reader->GetLatestPoint(read_options, key, snapshot,
                                               &*st.route_query, value,
                                               &st.latest_result, callback);
        if (!direct.ok() || st.latest_result !=
                               TableReader::LatestPointResult::kNeedsFullReader) {
          if (kCollectLookupFileStats)
            g_epoch_lookup_file_calls.fetch_add(1, std::memory_order_relaxed);
          TableCache::RecordPointSstGet();

          return direct;
        }
      }
      return st.LookupFile(resident);
    };
    auto lookup = [&](uint64_t file_number, bool proven = false) {
      const auto* storage = sv->current->storage_info();
      const FileMetaData* resident =
          storage->GetFileMetaDataByNumber(file_number);
      if (!resident)
        return Status::Corruption("Route read file absent from pinned Version");
      return lookup_resident(*resident, proven);
    };
    // Tombstone-only SSTs carry the sole range evidence. Their custom readers
    // have no data blocks; TableCache resolves the covering watermark before
    // the empty AMQ returns. Never read an old range side property here.
    for (const auto& ref : snap->TombstoneSsts()) {
      s = lookup(ref.file_number);
      if (!s.ok()) return s;
      if (st.Terminal())
        return Status::Corruption("Route tombstone lane contains point records");
    }
    bool skip_upper = false;
    size_t prefix_checked = 0;
    if (route_view.read_source) {
      const auto probe = route_view.read_source->LookupIdentity(
          route_view.read_source->requires_identity() ?
              st.route_query->Hash(read_protocol_, key).identity() : 0);
      if (probe.branch == ReadSourceProjection::Branch::kCleanMiss) {
        skip_upper = true;
        SampledAdd(metrics_.get_probe_clean_miss);
      } else if (probe.branch == ReadSourceProjection::Branch::kProven) {
        SampledAdd(metrics_.get_source_proven);
        // Source canonical membership was fixed when this image was sealed.
        // Resolve the file once through this same Version, as the old Route
        // fast path does, rather than looking it up in two resident maps.
        s = lookup(probe.file_number, true);
        if (!s.ok()) return s;
        if (st.Terminal()) return FinishGet(&st);
        // The sealed image covers the very same ordered lists below. No
        // earlier file contains this class and the range lane was checked
        // above. Even on a collision or a nonterminal merge we have now
        // resolved the prefix through the owner, including across levels.
        prefix_checked = static_cast<size_t>(probe.canonical_position) + 1;
        skip_upper = prefix_checked == route_view.read_source->canonical_sources();
      }
      if (probe.branch != ReadSourceProjection::Branch::kCleanMiss &&
          probe.branch != ReadSourceProjection::Branch::kProven)
        SampledAdd(metrics_.get_source_ordered_fallback);
      // Hint, dirty and retired all retain the complete newest-first walk.
      // An old full-key member in a hint is not itself an authority proof.
    }
    if (!skip_upper && route_view.has_resident_files) {
      for (uint32_t level = 0; level < snap->num_levels(); ++level) {
        const auto& files =
            snap->PartitionFiles(level, snap->PathPartition(route, level));
        if (prefix_checked >= files.size()) {
          prefix_checked -= files.size();
          continue;
        }
        auto it = files.rbegin() + prefix_checked;
        prefix_checked = 0;
        for (; it != files.rend(); ++it) {
          TEST_SYNC_POINT("EpochEngine::SstRead:FallbackFile");
          SampledAdd(metrics_.get_fallback_sst_probes);
          s = lookup(it->file_number);
          if (!s.ok()) return s;
          if (st.Terminal()) return FinishGet(&st);
        }
      }
    }
    const SstRef* bottom = snap->FindBottomFile(route, *st.ucmp, key);
    if (bottom) {
      SampledAdd(metrics_.get_bottom_sst_probes);
      // Every upper point source and the range-tombstone lane has been
      // resolved before the exact, non-overlapping bottom range is selected.
      // Resolve that immutable file reference once in the same pinned Version,
      // then let the reader join AMQ admission, exact block selection,
      // full-key validation and owned-value return in one direct call.
      const FileMetaData* resident =
          sv->current->storage_info()->GetFileMetaDataByNumber(
              bottom->file_number);
      if (!resident || resident->fd.GetNumber() != bottom->file_number) {
        return Status::Corruption(
            "Route bottom file absent from pinned Version");
      }
      TableReader* reader = resident->fd.table_reader;
      if (reader && !st.get_context && !read_options.snapshot &&
          read_options.read_tier == kReadAllTier && !read_options.timestamp &&
          !st.table_cache->HasRowCache() &&
          st.max_covering_tombstone_seq == 0 &&
          st.merge_context.GetNumOperands() == 0) {
        TableReader::LatestPointResult result =
            TableReader::LatestPointResult::kNeedsFullReader;
        s = reader->GetLatestPoint(read_options, key, snapshot,
                                   &*st.route_query, value, &result, callback);
        if (!s.ok() || result !=
                           TableReader::LatestPointResult::kNeedsFullReader) {
          if (kCollectLookupFileStats)
            g_epoch_lookup_file_calls.fetch_add(1,
                                                std::memory_order_relaxed);
          TableCache::RecordPointSstGet();
          if (!s.ok()) return s;
          switch (result) {
            case TableReader::LatestPointResult::kValue:
              return Status::OK();
            case TableReader::LatestPointResult::kDeleted:
              return Status::NotFound();
            case TableReader::LatestPointResult::kAbsent:
              SampledAdd(metrics_.get_authoritative_miss);
              return Status::NotFound();
            case TableReader::LatestPointResult::kNeedsFullReader:
              break;
          }
        }
      }
      // Complex visibility, unsupported key ordering or a non-resident reader
      // keeps the full new-reader semantics. Reuse the already resolved
      // FileMetaData; the direct call above has not transferred any borrowed
      // ownership when it declines.
      s = lookup_resident(*resident);
      if (!s.ok()) return s;
    }
    if (!st.Terminal()) SampledAdd(metrics_.get_authoritative_miss);
    return FinishGet(&st);
}

Status EpochEngine::MultiGet(const ReadOptions& read_options, SuperVersion* sv,
                             SequenceNumber snapshot, bool is_latest,
                             const std::vector<Slice>& keys,
                             const std::vector<PinnableSlice*>& values,
                             std::vector<Status>* statuses,
                             ReadCallback* callback) {
  const size_t n = keys.size();
  statuses->assign(n, Status::OK());
  if (n == 0) return Status::OK();
  // Callback reads share the same fast path and grouping as snapshot-free
  // reads (see EpochEngine::Get); only explicit RocksDB snapshots or a
  // disabled engine fall back to the per-key full-L0 oracle.
  if (!is_latest) {
    for (size_t i = 0; i < n; ++i) {
      (*statuses)[i] = Get(read_options, sv, snapshot, is_latest, keys[i],
                           values[i], callback);
    }
    return Status::OK();
  }
  const EpochSnapshot* snap = sv->epoch_snapshot.get();
  if (snap == nullptr) {
    for (size_t i = 0; i < n; ++i) {
      (*statuses)[i] = GetFromOrderedSources(read_options, sv, snapshot, keys[i],
                                       values[i], callback);
    }
    return Status::OK();
  }
  static const bool grouping_disabled =
      getenv("EPOCH_DISABLE_MULTIGET_GROUP") != nullptr;
  if (grouping_disabled) {
    // A/B measurement knob: per-key Get without sharing the route read view.
    for (size_t i = 0; i < n; ++i) {
      (*statuses)[i] = Get(read_options, sv, snapshot, is_latest, keys[i],
                           values[i], callback);
    }
    return Status::OK();
  }
  // The batch is sorted by user key (DBImpl::MultiGetImpl guarantee), so keys
  // of one route form a contiguous run for every built-in router. Resolve the
  // route once per run and share its read view for the whole run; each key's
  // probe/fallback semantics stay exactly those of the single-key path.
  uint64_t route = 0;
  const EpochSnapshot::RouteReadView* route_view = nullptr;
  for (size_t i = 0; i < n; ++i) {
    const uint64_t key_route = partition_map_.AssignStableRoute(keys[i]);
    if (route_view == nullptr || key_route != route) {
      route = key_route;
      route_view = &snap->read_view(route);
    }
    (*statuses)[i] = GetWithRoute(read_options, sv, snapshot, keys[i], route,
                                  snap, *route_view, values[i], callback);
  }
  return Status::OK();
}

Status EpochEngine::GetFromOrderedSources(const ReadOptions& read_options,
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
    // A range deletion may still reside in a mutable or immutable
    // memtable even when the newest visible point is already in an SST.
    SequenceNumber covering = max_covering;
    for (const auto& t : tombs) {
      if (t.seq <= snapshot && t.seq >= ikey.sequence &&
          ucmp->Compare(key, t.start) >= 0 && ucmp->Compare(key, t.end) < 0 &&
          t.seq > covering) {
        covering = t.seq;
      }
    }
    // `covering == 0` means "no covering tombstone": a seqno-zeroed value
    // record (bottommost optimization) is also sequence 0, so the check must
    // be gated on a real tombstone or the zeroed record is dropped.
    if (covering > 0 && covering >= ikey.sequence) {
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

std::shared_ptr<const ReadTableBuildContext> EpochEngine::MakeReadTableContext(
    uint64_t file_number, int32_t logical_level, uint64_t partition,
    std::shared_ptr<ReadCapsuleOutputs> output_capsules) const {
  const auto* table_options =
      cfd_->ioptions()->table_factory->GetOptions<RouteReadTableOptions>();
  if (!table_options) return nullptr;
  auto context = std::make_shared<ReadTableBuildContext>();
  context->output_capsules = std::move(output_capsules);
  auto& binding = context->binding;
  binding.cf_id = cfd_->GetID();
  binding.file_number = file_number;
  binding.hash_protocol_generation = table_options->hash_generation;
  binding.logical_level = logical_level;
  binding.logical_partition = partition;
  // Immutable output lineage, not the later FIFO installation sequence. The
  // Version source order must be checked separately before granting proofs;
  // creation placement alone cannot validate a subsequent trivial move.
  binding.fifo_lineage = file_number;
  binding.projection_scopes =
      static_cast<uint32_t>(partition_map_.BottomRangeCount());
  context->bottom = logical_level ==
      static_cast<int32_t>(options_.non_bottom_stages);
  if (logical_level >= 0 && logical_level <=
      static_cast<int32_t>(options_.non_bottom_stages)) {
    binding.coverage_count = context->bottom ? 1 :
        static_cast<uint32_t>(binding.projection_scopes /
            partition_map_.StagePartitionCount(static_cast<uint32_t>(logical_level)));
    binding.coverage_begin = static_cast<uint32_t>(partition * binding.coverage_count);
  } else {
    binding.coverage_begin = 0;
    binding.coverage_count = binding.projection_scopes;
  }
  context->scope_for_key = [this](const Slice& key, uint32_t) {
    return static_cast<uint32_t>(partition_map_.AssignStableRoute(key));
  };
  return context;
}

Status EpochEngine::ValidateReadOutputCapsules(const MetadataPatch& patch) const {

  if (!patch.output_capsules || patch.output_capsules->size() != patch.files_add.size())
    return Status::Corruption("Route output capsule/file fact set mismatch");
  for (const auto& fact : patch.files_add) {
    const auto output = patch.output_capsules->Find(fact.file_number);
    if (!output) return Status::Corruption("Route output lacks sealed capsule");
    const auto expected = MakeReadTableContext(
        fact.file_number, static_cast<int32_t>(fact.level), fact.partition);
    const auto& binding = output->binding;
    const auto& want = expected->binding;
    if (binding.cf_id != want.cf_id || binding.file_number != want.file_number ||
        binding.format_generation != 2 ||
        binding.hash_protocol_generation != want.hash_protocol_generation ||
        binding.logical_level != want.logical_level ||
        binding.logical_partition != want.logical_partition ||
        binding.fifo_lineage != want.fifo_lineage ||
        binding.projection_scopes != want.projection_scopes ||
        binding.coverage_begin != want.coverage_begin ||
        binding.coverage_count != want.coverage_count ||
        !output->view.range_complete() ||
        output->view.point_complete() == expected->bottom ||
        (expected->bottom && output->view.identities() != 0))
      return Status::Corruption("Route capsule disagrees with output placement/protocol");
  }
  return Status::OK();
}

Status EpochEngine::ApplyReadSourceFlush(const MetadataPatch& patch,
                                        EpochSnapshot* next) {
  const auto* o = cfd_->ioptions()->table_factory->GetOptions<RouteReadTableOptions>();
  const uint32_t scopes = static_cast<uint32_t>(partition_map_.BottomRangeCount());
  const ReadSourceProjection::Namespace ns{cfd_->GetID(), o->hash_generation, scopes};
  const ReadClassSpec spec{static_cast<uint32_t>(o->hash_keys[2] ^ o->hash_keys[3]),
                           o->source_class_bits};
  std::set<uint64_t> added;
  std::map<uint64_t, std::shared_ptr<const ReadCapsuleOutput>> singleton_capsules;
  struct PendingSource {
    uint32_t scope;
    uint64_t estimated;
    bool compose, ordered_ranges;
    ReadPackedClasses::Options geometry;
    std::vector<ReadSourceProjectionEditor::Evidence> canonical, entering;
    std::shared_ptr<const ReadSourceProjection> base;
    std::shared_ptr<RouteState> state;
    Status status;
  };
  // Charge the concurrent job array to the same live/peak arena. Evidence
  // vectors and capsule owners remain separate temporary materials.
  std::vector<PendingSource, ReadProjectionAllocator<PendingSource>> pending{
      ReadProjectionAllocator<PendingSource>(read_source_arena_)};
  pending.reserve(scopes);
  for (const auto& fact : patch.files_add)
    if (fact.level < next->num_levels()) added.insert(fact.file_number);
  for (uint32_t scope = 0; scope < scopes; ++scope) {
    std::vector<ReadSourceProjectionEditor::Evidence> canonical, entering;
    std::vector<uint64_t> prior_files;
    uint64_t entering_identities = 0;
    bool ordered_ranges = false;
    for (uint32_t level = 0; level < next->num_levels(); ++level) {
      const auto& files = next->PartitionFiles(level, next->PathPartition(scope, level));
      for (auto it = files.rbegin(); it != files.rend(); ++it) {
        const auto context = MakeReadTableContext(it->file_number, level,
                                                   it->logical_partition);
        const auto output = patch.output_capsules->Find(it->file_number);
        ReadSourceProjectionEditor::Evidence evidence{
            it->file_number, output ? &output->view : nullptr,
            context->binding.coverage_begin, context->binding.coverage_count};
        canonical.push_back(evidence);
        if (!added.count(it->file_number)) {
          prior_files.push_back(it->file_number);
          continue;
        }
        entering.push_back(evidence);
        ordered_ranges |= output->binding.range_length != 0;
        Status s = output->view.Visit([&](uint32_t r, const Slice& points) {
          if (r == scope) entering_identities += points.size() / 4;
          return Status::OK();
        });
        if (!s.ok()) return s;
      }
    }
    if (entering.empty()) continue;
    const RouteState* old = next->route_state(scope);
    const auto base = old ? old->read_source : nullptr;
    const bool expand_singleton = base && base->singleton();
    const bool compose = canonical.size() > 1 && base && !expand_singleton &&
        base->MatchesCanonicalFiles(prior_files);
    // Singleton images deliberately have no per-class ownership. Load their
    // immutable capsule once when an actual second source enters; do not infer
    // old membership from the singleton's source-order proof.
    uint64_t prior_identities = 0;
    if (expand_singleton) {
      for (uint32_t level = 0; level < next->num_levels(); ++level) {
        const auto& files = next->PartitionFiles(level, next->PathPartition(scope, level));
        for (const auto& ref : files) {
          if (added.count(ref.file_number)) continue;
          auto cached = singleton_capsules.find(ref.file_number);
          if (cached == singleton_capsules.end()) {
            std::shared_ptr<const ReadCapsuleOutput> loaded;
            Status load = LoadReadCapsule(ref, &loaded);
            if (!load.ok()) loaded.reset();
            cached = singleton_capsules.emplace(ref.file_number, std::move(loaded)).first;
          }
          const auto& capsule = cached->second;
          if (!capsule) continue;  // missing evidence keeps rebuild untrusted
          for (auto& evidence : canonical)
            if (evidence.file_number == ref.file_number) evidence.capsule = &capsule->view;
          Status count = capsule->view.Visit([&](uint32_t r, const Slice& points) {
            if (r == scope) prior_identities += points.size() / 4;
            return Status::OK();
          });
          if (!count.ok()) return count;
          ordered_ranges |= capsule->binding.range_length != 0;
        }
      }
    }
    const uint64_t estimated = std::min<uint64_t>(spec.universe(),
        entering_identities + prior_identities + (compose ? base->classes().entries() + 8 : 0));
    ReadPackedClasses::Options geometry;
    geometry.half_buckets = estimated ? static_cast<uint32_t>((estimated * 10 + 71) / 72) : 0;
    geometry.bucket_salt = o->hash_keys[3] ^ (uint64_t{scope} * UINT64_C(0x9e3779b97f4a7c15));
    pending.push_back({scope, estimated, compose, ordered_ranges, geometry,
        std::move(canonical), std::move(entering), base,
        old ? std::make_shared<RouteState>(*old) : std::make_shared<RouteState>(),
        Status::OK()});
  }
  // A source image is independent of every other scope. As for the existing
  // projection build, use the same LOW pool and keep the installer doing its
  // share. Never mutate the snapshot's COW page directory from helper threads.
  // Capsules/cache remain immutable and alive until all private editors join.
  ParallelForRoutes(pending.size(), [&](size_t index) {
    auto& job = pending[index];
    TEST_SYNC_POINT_CALLBACK("EpochEngine::ReadSourceFlush:BuildScope", &job.scope);
    ReadSourceProjectionEditor editor;
    if (job.compose) {
      editor.Begin(job.base);
      const uint32_t wanted = job.estimated
          ? static_cast<uint32_t>((job.estimated * 10 + 71) / 72) : 0;
      job.status = editor.Flush(job.scope, job.entering, wanted);
    } else {
      // Missing old evidence stays untrusted; a flush cannot erase old classes.
      job.status = editor.Rebuild(job.scope, spec, job.geometry, ns,
          job.canonical, read_source_arena_, true);
    }
    if (!job.status.ok()) return;
    if (job.ordered_ranges) editor.RequireOrderedRanges();
    job.state->read_source = editor.Seal();
    ++job.state->generation;
  });
  for (const auto& job : pending)
    if (!job.status.ok()) return job.status;
  for (auto& job : pending)
    next->SetRouteState(job.scope, std::move(job.state));
  return Status::OK();
}

Status EpochEngine::LoadReadCapsule(const SstRef& ref,
    std::shared_ptr<const ReadCapsuleOutput>* output) const {
  const auto* o = cfd_->ioptions()->table_factory->GetOptions<RouteReadTableOptions>();
  auto capsule = std::make_shared<ReadCapsuleOutput>();
  std::unique_ptr<RandomAccessFileReader> reader;
  Status s = RandomAccessFileReader::Create(cfd_->ioptions()->fs,
      TableFileName(cfd_->ioptions()->cf_paths, ref.file_number, ref.path_id),
      db_->file_options_, &reader, nullptr);
  uint64_t read_bytes = 0;
  if (s.ok()) s = ReadRouteTableCapsule(reader.get(), ref.file_size,
      &capsule->binding, &capsule->bytes, &read_bytes, o);
  if (o->counters) o->counters->metadata_bytes_read += read_bytes;
  if (s.ok()) s = capsule->view.Decode(capsule->bytes, capsule->binding);
  if (s.ok() && (capsule->binding.file_number != ref.file_number ||
                 capsule->binding.fifo_lineage != ref.file_number ||
                 capsule->binding.cf_id != cfd_->GetID() ||
                 capsule->binding.hash_protocol_generation != o->hash_generation ||
                 capsule->binding.projection_scopes != partition_map_.BottomRangeCount()))
    s = Status::Corruption("Route capsule namespace/origin mismatch");
  if (s.ok()) *output = std::move(capsule);
  return s;
}

Status EpochEngine::RecoverReadSources(const std::vector<SstRef>& files,
                                      EpochSnapshot* next) {
  const auto* o = cfd_->ioptions()->table_factory->GetOptions<RouteReadTableOptions>();
  const uint32_t scopes = static_cast<uint32_t>(partition_map_.BottomRangeCount());
  std::vector<std::shared_ptr<const ReadCapsuleOutput>> owners;
  std::vector<ReadSourceProjectionEditor::Evidence> evidence;
  std::vector<uint64_t> identities(scopes);
  std::vector<bool> ordered_ranges(scopes);
  for (const auto& ref : files) {
    if (ref.logical_level < 0 || static_cast<uint32_t>(ref.logical_level) >= next->num_levels()) continue;
    const auto context = MakeReadTableContext(ref.file_number, ref.logical_level,
                                              ref.logical_partition);
    std::shared_ptr<const ReadCapsuleOutput> capsule;
    Status s = LoadReadCapsule(ref, &capsule);
    const auto& want = context->binding;
    const ReadCapsuleView* view = s.ok() ? &capsule->view : nullptr;
    evidence.push_back({ref.file_number, view, want.coverage_begin, want.coverage_count});
    if (view) {
      s = view->Visit([&](uint32_t scope, const Slice& points) {
        identities[scope] += points.size() / 4;
        return Status::OK();
      });
      if (!s.ok()) return s;
      if (capsule->binding.range_length)
        for (uint32_t r = want.coverage_begin; r < want.coverage_begin + want.coverage_count; ++r)
          ordered_ranges[r] = true;
    }
    owners.push_back(std::move(capsule));
  }
  std::vector<ReadSourceProjectionEditor::RouteSpec> specs(scopes);
  for (uint32_t r = 0; r < scopes; ++r) {
    auto& spec = specs[r];
    spec.lightweight = true;
    spec.classes = {static_cast<uint32_t>(o->hash_keys[2] ^ o->hash_keys[3]), o->source_class_bits};
    const uint64_t count = std::min(identities[r], spec.classes.universe());
    spec.geometry.half_buckets = count ? static_cast<uint32_t>((count * 10 + 71) / 72) : 0;
    spec.geometry.bucket_salt = o->hash_keys[3] ^ (uint64_t{r} * UINT64_C(0x9e3779b97f4a7c15));
  }
  std::vector<std::shared_ptr<const ReadSourceProjection>> images;
  ReadSourceProjectionEditor::RebuildStats stats;
  Status s = ReadSourceProjectionEditor::RebuildSet(
      {cfd_->GetID(), o->hash_generation, scopes}, specs, evidence,
      read_source_arena_, &images, &stats);
  if (!s.ok()) return s;
  for (uint32_t r = 0; r < scopes; ++r) {
    if (ordered_ranges[r]) {
      ReadSourceProjectionEditor editor;
      editor.Begin(images[r]);
      editor.RequireOrderedRanges();
      images[r] = editor.Seal();
    }
    auto state = std::make_shared<RouteState>();
    state->read_source = std::move(images[r]);
    state->generation = 1;
    next->SetRouteState(r, std::move(state));
  }
  return Status::OK();
}

Status EpochEngine::ApplyReadSourceCompaction(CompactionTask* task,
                                             EpochSnapshot* next) {
  const uint32_t H = next->num_levels();
  for (uint64_t scope = 0; scope < partition_map_.BottomRangeCount(); ++scope) {
    const RouteState* old = next->route_state(scope);
    if (!old || !old->read_source) continue;
    std::vector<ReadSourceProjectionEditor::Evidence> consumed, outputs;
    bool ordered_ranges = false;
    for (const auto& ref : task->merge_inputs) {
      if (ref.logical_level < 0 || static_cast<uint32_t>(ref.logical_level) >= H ||
          next->PathPartition(scope, ref.logical_level) != ref.logical_partition) continue;
      const auto context = MakeReadTableContext(ref.file_number, ref.logical_level,
                                                 ref.logical_partition);
      const auto it = task->input_capsules.find(ref.file_number);
      const auto capsule = it == task->input_capsules.end() ? nullptr : it->second;
      consumed.push_back({ref.file_number, capsule ? &capsule->view : nullptr,
          context->binding.coverage_begin, context->binding.coverage_count});
    }
    if (consumed.empty()) continue;
    std::vector<uint64_t> canonical;
    for (uint32_t level = 0; level < H; ++level) {
      const auto& files = next->PartitionFiles(level, next->PathPartition(scope, level));
      for (auto it = files.rbegin(); it != files.rend(); ++it) {
        canonical.push_back(it->file_number);
        const auto capsule = task->output_capsules->Find(it->file_number);
        if (!capsule) continue;
        const auto context = MakeReadTableContext(it->file_number, level, it->logical_partition);
        outputs.push_back({it->file_number, &capsule->view,
            context->binding.coverage_begin, context->binding.coverage_count});
        ordered_ranges |= capsule->binding.range_length != 0;
      }
    }
    ReadSourceProjectionEditor editor;
    Status s;
    if (old->read_source->singleton() || canonical.size() <= 1) {
      // With all old singleton sources consumed, the committed outputs are
      // the complete new source set. Rebuild from these facts rather than
      // conditionally remapping ownership that a singleton never stored.
      std::vector<ReadSourceProjectionEditor::Evidence> evidence;
      std::vector<std::shared_ptr<const ReadCapsuleOutput>> owners;
      uint64_t identities = 0;
      for (uint32_t level = 0; level < H; ++level) {
        const auto& files = next->PartitionFiles(level, next->PathPartition(scope, level));
        for (auto it = files.rbegin(); it != files.rend(); ++it) {
          const auto& ref = *it;
          auto capsule = task->output_capsules->Find(ref.file_number);
          if (!capsule) {
            std::shared_ptr<const ReadCapsuleOutput> loaded;
            Status load = LoadReadCapsule(ref, &loaded);
            if (load.ok()) capsule = std::move(loaded);
          }
          const auto context = MakeReadTableContext(ref.file_number, level, ref.logical_partition);
          evidence.push_back({ref.file_number, capsule ? &capsule->view : nullptr,
              context->binding.coverage_begin, context->binding.coverage_count});
          if (capsule) {
            s = capsule->view.Visit([&](uint32_t r, const Slice& points) {
              if (r == scope) identities += points.size() / 4;
              return Status::OK();
            });
            if (!s.ok()) return s;
            ordered_ranges |= capsule->binding.range_length != 0;
          }
          owners.push_back(std::move(capsule));
        }
      }
      const auto spec = old->read_source->classes().spec();
      auto geometry = old->read_source->classes().options();
      const uint64_t count = std::min(identities, spec.universe());
      geometry.half_buckets = count ? static_cast<uint32_t>((count * 10 + 71) / 72) : 0;
      const auto* o = cfd_->ioptions()->table_factory->GetOptions<RouteReadTableOptions>();
      s = editor.Rebuild(scope, spec, geometry,
          {cfd_->GetID(), o->hash_generation, static_cast<uint32_t>(partition_map_.BottomRangeCount())},
          evidence, read_source_arena_, true);
    } else {
      editor.Begin(old->read_source);
      s = editor.Compact(scope, consumed, outputs, canonical);
    }
    if (!s.ok()) return s;
    if (ordered_ranges) editor.RequireOrderedRanges();
    auto state = std::make_shared<RouteState>(*old);
    state->read_source = editor.Seal();
    ++state->generation;
    next->SetRouteState(scope, std::move(state));
  }
  return Status::OK();
}

Status EpochEngine::BuildSstFromEntries(
    const MutableCFOptions& moptions, const FileOptions& fopts,
    InternalIterator* point_iter,
    std::vector<std::unique_ptr<FragmentedRangeTombstoneIterator>>
        range_del_iters,
    bool write_range_tombstones, uint64_t file_number, FileMetaData* meta,
    const std::vector<SequenceNumber>& snapshots, SequenceNumber job_snapshot,
    SnapshotChecker* snapshot_checker, bool preserve_range_tombstones,
    bool flush_output,
    std::shared_ptr<ReadCapsuleOutputs> output_capsules) {
  meta->fd = FileDescriptor(file_number, 0, 0);
  TableBuilderOptions tboptions(
      *cfd_->ioptions(), moptions, cfd_->internal_comparator(),
      cfd_->int_tbl_prop_collector_factories(),
      moptions.compression_per_level.empty()
          ? kNoCompression
          : moptions.compression_per_level[0],
      moptions.compression_opts, cfd_->GetID(), cfd_->GetName(), 0 /* level */,
      /*is_bottommost=*/false,
      flush_output ? TableFileCreationReason::kFlush
                   : TableFileCreationReason::kCompaction,
      /*oldest_key_time=*/0,
      /*file_creation_time=*/0, /*db_id=*/"", /*db_session_id=*/"",
      /*target_file_size=*/0, file_number);
  // This helper currently emits the separate, whole-CF range-deletion SST.
  tboptions.route_read_context =
      MakeReadTableContext(file_number, kTombstoneSstLevel, 0, std::move(output_capsules));
  std::vector<BlobFileAddition> blob_additions;
  IOStatus io_s;
  TableProperties tp;
  Status status = BuildTable(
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

  return status;
}

// ---------------------------------------------------------------------
// Snapshot helpers
// ---------------------------------------------------------------------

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

void CollectTreePhysicalInputs(const CompactionTreeNode& node,
                               std::vector<SstRef>* inputs) {
  // Every node input is a real SST: empty scatter leaves append no record and
  // non-root nodes carry no parent placeholder (the parent's contribution is
  // produced by this same job and never stored in the plan).
  for (const SstRef& ref : node.inputs) {
    if (ref.file_number != 0) inputs->push_back(ref);
  }
  for (const auto& child : node.children) {
    CollectTreePhysicalInputs(child, inputs);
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

void SplitBottomOverlaps(const std::vector<SstRef>& tree_inputs,
                         const std::vector<SstRef>& bottom,
                         const InternalKeyComparator& icmp,
                         std::vector<SstRef>* overlaps,
                         std::vector<SstRef>* keeps) {
  if (tree_inputs.empty()) {
    *keeps = bottom;
    return;
  }
  // The merged output occupies one contiguous [smallest, largest] interval
  // spanning every input. A bottom file that merely *lies between* inputs
  // (no pairwise key overlap) must be consumed as well: otherwise the
  // output range would swallow it, and the ordered, non-overlapping bottom
  // partition that FindBottomFile's binary search relies on would break.
  // FIFO order of a route's files need not follow key order (a scatter
  // output covers the whole route range), so such gap files are the norm,
  // not an anomaly.
  bool unbounded = false;
  std::string hull_lo;
  std::string hull_hi;
  // Bottom navigation selects exactly one file by USER key. Distinct sequence
  // intervals of the same user key must therefore join the same merge hull;
  // internal-key comparison would incorrectly keep old snapshot versions in
  // another bottom file and make latest/history lookup ambiguous.
  const auto compare_bounds = [&](const std::string& a, const std::string& b) {
    return icmp.user_comparator()->Compare(ExtractUserKey(Slice(a)),
                                            ExtractUserKey(Slice(b)));
  };
  for (const auto& input : tree_inputs) {
    if (input.smallest_internal_key.empty() ||
        input.largest_internal_key.empty()) {
      unbounded = true;
      break;
    }
    if (hull_lo.empty() ||
        compare_bounds(input.smallest_internal_key, hull_lo) < 0) {
      hull_lo = input.smallest_internal_key;
    }
    if (hull_hi.empty() ||
        compare_bounds(input.largest_internal_key, hull_hi) > 0) {
      hull_hi = input.largest_internal_key;
    }
  }
  if (unbounded) {
    // An input without boundaries covers the whole route: consume every
    // bottom file (conservative, same as the pairwise rule below).
    *overlaps = bottom;
    return;
  }
  std::vector<bool> consumed(bottom.size(), false);
  bool changed = true;
  while (changed) {
    changed = false;
    for (size_t i = 0; i < bottom.size(); ++i) {
      if (consumed[i]) continue;
      const SstRef& candidate = bottom[i];
      if (candidate.smallest_internal_key.empty() ||
          candidate.largest_internal_key.empty()) {
        consumed[i] = true;
        changed = true;
        continue;
      }
      const bool intersects =
          compare_bounds(candidate.largest_internal_key, hull_lo) >= 0 &&
          compare_bounds(candidate.smallest_internal_key, hull_hi) <= 0;
      if (!intersects) continue;
      consumed[i] = true;
      changed = true;
      if (compare_bounds(candidate.smallest_internal_key, hull_lo) < 0) {
        hull_lo = candidate.smallest_internal_key;
      }
      if (compare_bounds(candidate.largest_internal_key, hull_hi) > 0) {
        hull_hi = candidate.largest_internal_key;
      }
    }
  }
  for (size_t i = 0; i < bottom.size(); ++i) {
    (consumed[i] ? *overlaps : *keeps).push_back(bottom[i]);
  }
}

bool RemoveTreeInputs(EpochSnapshot* snapshot, const CompactionTreeNode& node) {
  std::vector<uint64_t> numbers;
  numbers.reserve(node.inputs.size());
  for (const SstRef& ref : node.inputs) {
    numbers.push_back(ref.file_number);
  }
  if (!snapshot->RemoveOldestSsts(node.level, node.partition, numbers)) {
    return false;
  }
  for (const auto& child : node.children) {
    if (!RemoveTreeInputs(snapshot, child)) return false;
  }
  return true;
}
}  // namespace

// ---------------------------------------------------------------------
// Reservation (docs/compaction_optimization_design.md section 4)
// ---------------------------------------------------------------------

namespace {
bool TreeRemovalsValid(const EpochSnapshot& snapshot,
                       const CompactionTreeNode& node) {
  const auto& files = snapshot.PartitionFiles(node.level, node.partition);
  if (files.size() < node.inputs.size()) return false;
  for (size_t i = 0; i < node.inputs.size(); ++i) {
    if (files[i].file_number != node.inputs[i].file_number) return false;
  }
  for (const auto& child : node.children) {
    if (!TreeRemovalsValid(snapshot, child)) return false;
  }
  return true;
}
}  // namespace

bool EpochEngine::TryReserve(const CompactionReservation& r) {
  std::lock_guard<std::mutex> sched(compaction_exec_mu_);
  for (uint64_t file : r.physical_files) {
    if (file != 0 && reserved_physical_files_.count(file) != 0) {
      cmetrics_.reservation_failure.fetch_add(1, std::memory_order_relaxed);
      cmetrics_.overlap_rejection_count.fetch_add(1, std::memory_order_relaxed);
      return false;
    }
  }
  for (const auto& slot : r.consumed_partitions) {
    if (reserved_consumed_partitions_.count(slot) != 0) {
      cmetrics_.reservation_failure.fetch_add(1, std::memory_order_relaxed);
      cmetrics_.overlap_rejection_count.fetch_add(1, std::memory_order_relaxed);
      return false;
    }
  }
  for (uint64_t route : r.bottom_routes) {
    if (reserved_bottom_routes_.count(route) != 0) {
      cmetrics_.reservation_failure.fetch_add(1, std::memory_order_relaxed);
      cmetrics_.overlap_rejection_count.fetch_add(1, std::memory_order_relaxed);
      return false;
    }
  }
  for (uint64_t route : r.route_mutations) {
    if (reserved_route_mutations_.count(route) != 0) {
      cmetrics_.reservation_failure.fetch_add(1, std::memory_order_relaxed);
      cmetrics_.overlap_rejection_count.fetch_add(1, std::memory_order_relaxed);
      return false;
    }
  }
  for (uint64_t file : r.physical_files) {
    if (file != 0) reserved_physical_files_.insert(file);
  }
  for (const auto& slot : r.consumed_partitions) {
    reserved_consumed_partitions_.insert(slot);
  }
  for (uint64_t route : r.bottom_routes) reserved_bottom_routes_.insert(route);
  for (uint64_t route : r.route_mutations) {
    reserved_route_mutations_.insert(route);
  }
  return true;
}

void EpochEngine::ReleaseReservation(const CompactionReservation& r) {
  std::lock_guard<std::mutex> sched(compaction_exec_mu_);
  for (uint64_t file : r.physical_files) reserved_physical_files_.erase(file);
  for (const auto& slot : r.consumed_partitions) {
    reserved_consumed_partitions_.erase(slot);
  }
  for (uint64_t route : r.bottom_routes) reserved_bottom_routes_.erase(route);
  for (uint64_t route : r.route_mutations) {
    reserved_route_mutations_.erase(route);
  }
}

// ---------------------------------------------------------------------
// Planning
// ---------------------------------------------------------------------

std::unique_ptr<CompactionTask> EpochEngine::PlanScatterTask(
    const std::shared_ptr<const EpochSnapshot>& snapshot,
    CompactionTreePlan plan) {
  auto task = std::make_unique<CompactionTask>();
  task->plan = std::move(plan);
  task->source = snapshot;
  task->source_record_seq = snapshot->record_seq();
  task->has_sink = TreeHasSinkLeaf(task->plan.root);
  if (task->has_sink) {
    CollectTreeSinkRoutes(task->plan.root, &task->sink_routes);
  }
  CollectTreeLeaves(*snapshot, task->plan.root, &task->leaves);

  std::vector<SstRef> tree_inputs;
  CollectTreePhysicalInputs(task->plan.root, &tree_inputs);
  task->merge_inputs = tree_inputs;
  const InternalKeyComparator& icmp = cfd_->internal_comparator();
  for (uint64_t route : task->sink_routes) {
    SplitBottomOverlaps(tree_inputs, snapshot->BottomFiles(route), icmp,
                        &task->bottom_inputs[route],
                        &task->bottom_keeps[route]);
    task->merge_inputs.insert(task->merge_inputs.end(),
                              task->bottom_inputs[route].begin(),
                              task->bottom_inputs[route].end());
  }
  if (task->merge_inputs.empty()) {
    // A valid scatter closure always names real input SSTs; an empty merge
    // set would install no physical work and only livelock the planner.
    return std::unique_ptr<CompactionTask>();
  }
  if (!TryReserveTask(task.get())) {
    return std::unique_ptr<CompactionTask>();
  }
  return task;
}

bool EpochEngine::TryReserveTask(CompactionTask* task) {
  CompactionReservation& r = task->reservation;
  // Section 4: physical input files and consumed real-SST partition prefixes
  // must be exclusive across concurrent tasks.
  for (const auto& ref : task->merge_inputs) {
    if (ref.file_number != 0) {
      r.physical_files.push_back(ref.file_number);
    }
  }
  CollectTreeConsumedPartitions(task->plan.root, &r.consumed_partitions);
  for (uint64_t route : task->sink_routes) {
    r.bottom_routes.push_back(route);
    r.route_mutations.push_back(route);
  }
  return TryReserve(r);
}

std::unique_ptr<CompactionTask> EpochEngine::PlanNextTask() {
  auto snapshot = current_snapshot();
  if (snapshot == nullptr || cfd_ == nullptr) return nullptr;
  cmetrics_.plan_count.fetch_add(1, std::memory_order_relaxed);

  std::set<std::pair<uint32_t, uint64_t>> skip_partitions;
  std::set<uint64_t> skip_routes;
  {
    std::lock_guard<std::mutex> sched(compaction_exec_mu_);
    skip_partitions = reserved_consumed_partitions_;
    skip_routes = reserved_bottom_routes_;
    skip_routes.insert(reserved_route_mutations_.begin(),
                       reserved_route_mutations_.end());
    const uint32_t h1 = snapshot->num_levels() - 1;
    for (const auto& slot : reserved_consumed_partitions_) {
      if (slot.first == h1) skip_routes.insert(slot.second);
    }
  }

  const uint32_t H = snapshot->num_levels();

  auto make_sink_task =
      [&](const SinkPlan& sink) -> std::unique_ptr<CompactionTask> {
    auto task = std::make_unique<CompactionTask>();
    task->plan.valid = true;
    task->plan.root.level = H - 1;
    task->plan.root.partition = sink.route;
    task->plan.root.inputs = sink.inputs;
    task->plan.root.sink_leaf = true;
    task->standalone_sink = true;
    task->source = snapshot;
    task->source_record_seq = snapshot->record_seq();
    task->has_sink = true;
    task->sink_routes.insert(sink.route);
    task->leaves.insert({H, sink.route});

    std::vector<SstRef> tree_inputs;
    CollectTreePhysicalInputs(task->plan.root, &tree_inputs);
    task->merge_inputs = tree_inputs;
    const InternalKeyComparator& icmp = cfd_->internal_comparator();
    SplitBottomOverlaps(tree_inputs, snapshot->BottomFiles(sink.route), icmp,
                        &task->bottom_inputs[sink.route],
                        &task->bottom_keeps[sink.route]);
    task->merge_inputs.insert(task->merge_inputs.end(),
                              task->bottom_inputs[sink.route].begin(),
                              task->bottom_inputs[sink.route].end());
    if (task->merge_inputs.empty()) {
      // Unreachable: PickSink requires a non-empty real-SST prefix. A
      // defensive refusal is strictly safer than publishing an empty job.
      return nullptr;
    }
    if (!TryReserveTask(task.get())) return nullptr;
    return task;
  };

  CompactionTreePlan tree = BuildCompactionTree(*snapshot, skip_partitions);
  if (tree.valid) {
    return PlanScatterTask(snapshot, std::move(tree));
  }

  // No scatter closure: mandatory closure sink.
  SinkPlan sink = PickSink(*snapshot, skip_routes);
  if (sink.inputs.empty()) return nullptr;
  return make_sink_task(sink);
}

std::unique_ptr<CompactionTask> EpochEngine::TEST_PlanNextTask() {
  return PlanNextTask();
}

Status EpochEngine::TEST_StressExecuteTask(std::unique_ptr<CompactionTask> task) {
  if (task == nullptr) return Status::InvalidArgument("null stress task");
  // The stress hook exercises the same physical path as the coordinator.
  Status prepared = PreparePhysicalTask(task.get());
  if (!prepared.ok()) {
    DiscardTask(std::move(task));
    return prepared;
  }
  RunPhysicalTaskOnWorker(task.get());
  if (!task->run_status.ok()) {
    Status failed = task->run_status;
    DiscardTask(std::move(task));
    return failed;
  }
  Status s = InstallTaskBatch({task.get()});
  if (s.ok()) {
    CleanupNativeTask(task.get());
    FinishTask(std::move(task));
  } else {
    DiscardTask(std::move(task));
  }
  return s;
}

bool EpochEngine::TEST_CoordinatorIdle() {
  if (leaf_jobs_outstanding_.load(std::memory_order_acquire) != 0) {
    return false;
  }
  {
    std::lock_guard<std::mutex> sched(compaction_exec_mu_);
    if (!pending_leaf_jobs_.empty() || !tasks_in_flight_.empty() ||
        !done_jobs_.empty() ||
        !reserved_physical_files_.empty() ||
        !reserved_consumed_partitions_.empty() ||
        !reserved_bottom_routes_.empty() ||
        !reserved_route_mutations_.empty()) {
      return false;
    }
  }
  return true;
}

// ---------------------------------------------------------------------
// Physical job construction (coordinator) and execution (workers)
// ---------------------------------------------------------------------

Status EpochEngine::PreparePhysicalTask(CompactionTask* task) {
  task->output_capsules = std::make_shared<ReadCapsuleOutputs>();
  const auto& snapshot = task->source;
  [[maybe_unused]] const auto& plan = task->plan;
  const std::set<CompactionTask::Leaf>& leaves = task->leaves;
  std::vector<SstRef> merge_inputs = task->merge_inputs;
  if (merge_inputs.empty()) return Status::OK();

  // Sort final leaves by their exact user-key ranges and precompute the
  // subcompaction boundaries (sections 6.3 and 11.3): the separators are
  // handed to the CompactionJob before it opens any output, so each leaf
  // maps to its own subcompaction and workers never recompute the
  // route/range mapping. Stage leaves additionally emit exactly one output
  // SST (per-leaf size caps below); bottom leaves may roll by target size.
  if (partition_map_.mode() == PathAssignmentMode::kOrderedPrefix) {
    for (const CompactionTask::Leaf& leaf : leaves) {
      const KeyRange& range =
          leaf.first == snapshot->num_levels()
              ? partition_map_.BottomRange(leaf.second)
              : partition_map_.StageRange(leaf.first, leaf.second);
      task->ordered_leaves.emplace_back(leaf, range);
    }
    // Route boundaries are synthetic prefix-domain strings: order and match
    // them bytewise, never through the CF comparator.
    std::sort(task->ordered_leaves.begin(), task->ordered_leaves.end(),
              [](const auto& a, const auto& b) {
                if (!a.second.has_smallest) return b.second.has_smallest;
                if (!b.second.has_smallest) return false;
                return a.second.smallest < b.second.smallest;
              });
    for (size_t i = 1; i < task->ordered_leaves.size(); ++i) {
      const KeyRange& previous = task->ordered_leaves[i - 1].second;
      const KeyRange& current = task->ordered_leaves[i].second;
      if (!previous.has_largest || !current.has_smallest ||
          previous.largest_exclusive != current.smallest) {
        return Status::Corruption(
            "epoch compaction tree: final leaf ranges are not contiguous");
      }
    }
    // Native bounds (input-iterator clipping, range-del seeding,
    // CompactionJob separators) must be real CF keys. Inputs may span
    // several final leaves (stage files do), so derive conservative real
    // bounds from the input key metadata instead of the synthetic route
    // boundaries; the route boundary itself never enters the CF comparators.
    const Comparator* ucmp = cfd_->user_comparator();
    std::map<CompactionTask::Leaf, size_t> leaf_index;
    for (size_t i = 0; i < task->ordered_leaves.size(); ++i) {
      leaf_index.emplace(task->ordered_leaves[i].first, i);
    }
    const size_t leaf_count = task->ordered_leaves.size();
    std::vector<std::string> leaf_lower(leaf_count);
    std::vector<std::string> leaf_next(leaf_count);
    std::vector<uint8_t> leaf_incoming(leaf_count, 0);
    std::vector<uint8_t> leaf_outgoing(leaf_count, 0);
    for (const SstRef& ref : merge_inputs) {
      if (ref.smallest_internal_key.empty() ||
          ref.largest_internal_key.empty()) {
        return Status::Corruption(
            "epoch compaction: input file without key bounds");
      }
      const Slice smallest_user =
          ExtractUserKey(Slice(ref.smallest_internal_key));
      const Slice largest_user =
          ExtractUserKey(Slice(ref.largest_internal_key));
      const auto first_it = leaf_index.find(TreeLeafForRoute(
          *task->source, task->plan.root,
          partition_map_.AssignStableRoute(smallest_user)));
      const auto last_it = leaf_index.find(TreeLeafForRoute(
          *task->source, task->plan.root,
          partition_map_.AssignStableRoute(largest_user)));
      if (first_it == leaf_index.end() || last_it == leaf_index.end()) {
        return Status::Corruption(
            "epoch compaction: input file outside the planned leaves");
      }
      const size_t lo = first_it->second;
      const size_t hi = last_it->second;
      if (hi < lo) {
        return Status::Corruption(
            "epoch compaction: input file spans final leaves backwards");
      }
      for (size_t i = lo; i <= hi; ++i) {
        if (i > lo) leaf_incoming[i] = 1;
        if (i < hi) leaf_outgoing[i] = 1;
        if (leaf_lower[i].empty() ||
            ucmp->CompareWithoutTimestamp(smallest_user,
                                          Slice(leaf_lower[i])) < 0) {
          leaf_lower[i] = smallest_user.ToString();
        }
      }
      for (size_t i = 0; i < lo; ++i) {
        if (leaf_next[i].empty() ||
            ucmp->CompareWithoutTimestamp(smallest_user, Slice(leaf_next[i])) <
                0) {
          leaf_next[i] = smallest_user.ToString();
        }
      }
    }
    task->leaf_lower_user_key = std::move(leaf_lower);
    task->leaf_next_user_key = std::move(leaf_next);
    task->leaf_incoming = std::move(leaf_incoming);
    task->leaf_outgoing = std::move(leaf_outgoing);
    // A separator after leaf i is the first real key that starts in a later
    // leaf. Leaves without inputs collapse onto the same key; skip anything
    // not strictly greater so CompactionJob sees a strictly increasing
    // sequence.
    task->subcompaction_boundaries.clear();
    for (size_t i = 0; i + 1 < task->ordered_leaves.size(); ++i) {
      const std::string& boundary = task->leaf_next_user_key[i];
      if (boundary.empty()) break;
      if (!task->subcompaction_boundaries.empty() &&
          ucmp->CompareWithoutTimestamp(
              Slice(task->subcompaction_boundaries.back()), boundary) >= 0) {
        continue;
      }
      task->subcompaction_boundaries.push_back(boundary);
    }
  }
  // Hash mode leaves have no usable key ranges: the boundaries stay empty
  // and the native job runs a single range-unbounded subcompaction. The
  // per-leaf rule degrades to a task-level rule there (any stage leaf
  // disables the split; pure-bottom tasks keep the size roll).

  const FileOptions& fopts = db_->file_options_for_compaction_;
  MutableCFOptions moptions;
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
    // Output-split policy, per final leaf (write-path rule): a bottom
    // (range-disjoint, binary-searchable) leaf keeps the size roll by
    // target_file_size_base — no giant bottom SST. A stage (non-bottom)
    // leaf must NOT size-split: one handle locates exactly one file and
    // stage slots keep exact 1:1 FIFO arithmetic, so each stage leaf
    // receives exactly one output SST. Subcompaction i covers
    // ordered_leaves[i] (custom boundaries), hence the caps are parallel
    // to it; the extractor still enforces the single-stage-output rule
    // fail-loud.
    //
    // Sink-only tasks (every leaf is a bottom leaf: standalone sinks and
    // all-bottom trees) additionally roll at the compaction-wide level.
    // The per-leaf caps above only take effect when explicit subcompaction
    // boundaries exist; a single-leaf sink has none, so without a
    // compaction-wide target it would emit one giant SST (observed: 25MB
    // single-file route bottoms). With no stage leaf anywhere the
    // single-stage-output rule cannot be violated, and the extractor plus
    // the install bottom path already accept multiple SSTs per bottom
    // leaf — so this changes nothing except sink-output sizes. Tasks with
    // any stage leaf keep the fail-safe no-split wide target (outputs only
    // get larger, never incorrect).
    const uint32_t snap_levels = snapshot->num_levels();
    const uint64_t base_target = moptions.target_file_size_base;
    const uint64_t no_split = std::numeric_limits<uint64_t>::max();
    uint64_t split_target = no_split;
    std::vector<uint64_t> subcompaction_sizes;
    bool has_stage_leaf = false;
    if (partition_map_.mode() == PathAssignmentMode::kOrderedPrefix) {
      subcompaction_sizes.reserve(task->ordered_leaves.size());
      for (const auto& ordered_leaf : task->ordered_leaves) {
        const bool is_bottom = ordered_leaf.first.first == snap_levels;
        if (!is_bottom) {
          has_stage_leaf = true;
          subcompaction_sizes.push_back(no_split);
        } else {
          // A zero threshold keeps the historical single-output behavior.
          subcompaction_sizes.push_back(
              base_target > 0 ? base_target : no_split);
        }
      }
    } else {
      // Hash mode runs a single range-unbounded subcompaction: keep the
      // task-level rule (any stage leaf disables the split).
      for (const auto& lf : leaves) {
        if (lf.first != snap_levels) {
          has_stage_leaf = true;
          break;
        }
      }
      uint64_t hash_target = no_split;
      if (!has_stage_leaf && base_target > 0) {
        hash_target = base_target;
      }
      subcompaction_sizes.push_back(hash_target);
    }
    if (!has_stage_leaf && base_target > 0) {
      // Sink-only task (standalone sink or all-bottom tree): roll outputs
      // at the compaction-wide level. Per-leaf caps need explicit
      // subcompaction boundaries, which single-leaf sinks lack; without
      // this the native job emits one giant SST per bottom leaf. Stage
      // bearing tasks never reach here, so the 1:1 handle-to-file and
      // FIFO-slot invariants are untouched (extractor enforces fail-loud).
      split_target = base_target;
    }
    task->compaction = std::make_unique<Compaction>(
        storage, *cfd_->ioptions(), moptions, db_->mutable_db_options_,
        std::move(inputs), /*output_level=*/0,
        split_target,  // base_target for sink-only tasks, else fail-safe
                       // no-split with per-leaf caps governing below.
        std::numeric_limits<uint64_t>::max(), /*output_path_id=*/0,
        compression, moptions.compression_opts, Temperature::kUnknown,
        static_cast<uint32_t>(std::max<size_t>(1, leaves.size())),
        std::vector<FileMetaData*>(), /*manual_compaction=*/false,
        /*trim_ts=*/"", /*score=*/-1, /*deletion_compaction=*/false,
        /*l0_files_might_overlap=*/true, CompactionReason::kUnknown);
    task->compaction->SetEpochCompaction(true);
    task->compaction->SetInputVersion(cfd_->current());
    // A task that merges the route's bottom overlaps consumes every file that
    // can hold an older version of its key span, so its merge is bottommost:
    // the CompactionIterator may then drop point tombstones (and the versions
    // they cover) instead of carrying them forward forever. Stage-only tasks
    // keep the conservative non-bottommost behavior.
    const bool merges_bottom =
        task->has_sink || !task->bottom_inputs.empty();
    task->compaction->SetBottommostLevelForEpoch(merges_bottom);
    task->compaction->SetAllowL0TargetSplit(!has_stage_leaf &&
                                            split_target > 0);
    cfd_->compaction_picker()->RegisterCompaction(task->compaction.get());
    task->native_registered = true;

    ++db_->bg_compaction_scheduled_;
    task->native_scheduled = true;
    task->pending_output = std::make_unique<std::list<uint64_t>::iterator>(
        db_->CaptureCurrentFileNumberInPendingOutputs());
    task->job_context = std::make_unique<JobContext>(
        db_->next_job_id_.fetch_add(1), /*create_superversion=*/true);
    std::vector<SequenceNumber> snapshot_seqs;
    SequenceNumber earliest_write_conflict_snapshot = 0;
    SnapshotChecker* snapshot_checker = nullptr;
    db_->GetSnapshotContext(task->job_context.get(), &snapshot_seqs,
                            &earliest_write_conflict_snapshot,
                            &snapshot_checker);
    task->epoch_snapshots = snapshot_seqs;
    task->epoch_earliest_write_conflict_snapshot =
        earliest_write_conflict_snapshot;
    task->epoch_snapshot_checker = snapshot_checker;
    task->log_buffer = std::make_unique<LogBuffer>(
        InfoLogLevel::INFO_LEVEL,
        db_->immutable_db_options_.info_log.get());
    task->job = std::make_unique<CompactionJob>(
        task->job_context->job_id, task->compaction.get(),
        db_->immutable_db_options_, db_->mutable_db_options_, fopts,
        db_->versions_.get(), &db_->shutting_down_, task->log_buffer.get(),
        db_->directories_.GetDbDir(), db_->GetDataDir(cfd_, 0),
        db_->GetDataDir(cfd_, 0), db_->stats_, &db_->mutex_,
        &db_->error_handler_, std::move(snapshot_seqs),
        earliest_write_conflict_snapshot, snapshot_checker,
        task->job_context.get(), db_->table_cache_, &db_->event_logger_,
        moptions.paranoid_file_checks, moptions.report_bg_io_stats,
        db_->dbname_, &task->job_stats, Env::Priority::LOW, db_->io_tracer_,
        db_->kManualCompactionCanceledFalse_, db_->db_id_,
        db_->db_session_id_, cfd_->GetFullHistoryTsLow(), /*trim_ts=*/"",
        &db_->blob_callback_, &db_->bg_compaction_scheduled_,
        &db_->bg_bottom_compaction_scheduled_);
    if (!task->subcompaction_boundaries.empty()) {
      task->job->SetSubcompactionBoundaries(task->subcompaction_boundaries);
    }
    if (!subcompaction_sizes.empty()) {
      task->job->SetSubcompactionMaxOutputSizes(
          std::move(subcompaction_sizes));
    }
    task->job->SetOutputEpochNumber(cfd_->NewEpochNumber());
    task->single_pass_epoch_number = cfd_->NewEpochNumber();
    task->job->Prepare();
    // Epoch compaction uses one merge stream and one builder per final leaf.
    // Reserve those output numbers here, while the task is still owned by the
    // coordinator; the worker never allocates file numbers.
    // Reserve one lane for every stage leaf. Bottom leaves may roll at the
    // configured target size, so reserve a conservative chain based on the
    // total input bytes. The final lane self-links and therefore degrades to
    // a single file if an unusually inflated output exhausts the estimate.
    std::vector<CompactionTask::Leaf> lane_leaves;
    if (!task->ordered_leaves.empty()) {
      for (const auto& item : task->ordered_leaves) lane_leaves.push_back(item.first);
    } else {
      lane_leaves.assign(task->leaves.begin(), task->leaves.end());
      std::sort(lane_leaves.begin(), lane_leaves.end());
    }
    uint64_t input_bytes = 0;
    for (const auto& ref : merge_inputs) input_bytes += ref.file_size;
    const uint64_t target = moptions.target_file_size_base;
    const size_t bottom_lane_budget =
        target == 0 ? 1 : static_cast<size_t>(std::min<uint64_t>(
                             1024, input_bytes / target + 2));
    task->single_pass_file_numbers.clear();
    task->single_pass_lane_roots.clear();
    task->single_pass_lane_rollover.clear();
    for (const auto& leaf : lane_leaves) {
      const size_t root = task->single_pass_file_numbers.size();
      task->single_pass_lane_roots.push_back(root);
      const size_t count = leaf.first == snapshot->num_levels()
                               ? bottom_lane_budget
                               : size_t{1};
      for (size_t n = 0; n < count; ++n) {
        task->single_pass_file_numbers.push_back(
            db_->versions_->NewFileNumber());
        task->single_pass_lane_rollover.push_back(root + n + 1 < root + count
                                                       ? root + n + 1
                                                       : root + n);
      }
    }
    // Pre-size the per-lane result slots before any leaf job runs: parallel
    // leaf jobs write disjoint lane ranges, the task finalizer reads them all.
    task->single_pass_metas.resize(task->single_pass_file_numbers.size());
    task->single_pass_properties.resize(task->single_pass_file_numbers.size());
    task->single_pass = true;
  }
  return Status::OK();
}

namespace {
// True when `ref` can contribute records to the [lower, upper) user-key span,
// mirroring VersionSet::MakeInputIterator's L0 file-skip predicate. Used only
// for the leaf-job open/seek observability counter.
bool SstOverlapsLeafSpan(const SstRef& ref, const Comparator* ucmp,
                         bool has_lower, const Slice& lower, bool has_upper,
                         const Slice& upper) {
  if (ref.smallest_internal_key.empty() || ref.largest_internal_key.empty()) {
    return true;  // unknown bounds: count it conservatively
  }
  const Slice smallest_user = ExtractUserKey(Slice(ref.smallest_internal_key));
  const Slice largest_user = ExtractUserKey(Slice(ref.largest_internal_key));
  if (has_lower && ucmp->CompareWithoutTimestamp(lower, largest_user) > 0) {
    return false;
  }
  if (has_upper && ucmp->CompareWithoutTimestamp(upper, smallest_user) < 0) {
    return false;
  }
  return true;
}
}  // namespace

void EpochEngine::RunPhysicalTaskOnWorker(CompactionTask* task) {
  if (task->job == nullptr) return;
  TEST_SYNC_POINT("EpochEngine::CompactionJob:BeforeRun");
  if (task->single_pass && !task->ordered_leaves.empty()) {
    // Ordered-prefix tasks run as independent, range-clipped leaf jobs; the
    // single-threaded driver executes the exact same executor inline so the
    // per-leaf semantics stay covered by the synchronous test paths.
    const uint32_t n = static_cast<uint32_t>(task->ordered_leaves.size());
    const uint32_t group = LeafGroupSize();
    for (uint32_t first = 0; first < n; first += group) {
      RunLeafGroupBuild(task, first, std::min(first + group - 1, n - 1));
    }
  } else {
    // Hash routing has no usable key ranges: one range-unbounded merge stream
    // dispatched to every final leaf (the historical single-pass executor).
    RunWholeTaskBuild(task);
  }
  FinalizeTaskRun(task);
}

void EpochEngine::SetTaskRunStatus(CompactionTask* task, const Status& s) {
  std::lock_guard<std::mutex> l(task->leaf_status_mu);
  if (task->run_status.ok()) {
    task->run_status = s;
  }
}

Status EpochEngine::EnsureTaskRangeDels(CompactionTask* task) {
  std::call_once(task->range_del_once, [&]() {
    auto agg = std::make_unique<CompactionRangeDelAggregator>(
        &cfd_->internal_comparator(), task->epoch_snapshots, nullptr);
    ReadOptions ro;
    ro.verify_checksums = true;
    ro.fill_cache = false;
    ro.total_order_seek = true;
    // Constructing the task-level merge iterator registers every input
    // file's range tombstones into `agg` (TableCache::NewIterator ->
    // RangeDelAggregator::AddTombstones), clipped to the file boundaries.
    // Only metadata is read; the iterator itself is discarded immediately.
    std::unique_ptr<InternalIterator> input(db_->versions_->MakeInputIterator(
        ro, task->compaction.get(), agg.get(),
        db_->file_options_for_compaction_, std::nullopt, std::nullopt));
    if (input == nullptr) {
      task->range_del_status = Status::Corruption(
          "epoch compaction: failed to collect task range tombstones");
      return;
    }
    input.reset();
    task->merge_range_dels = std::move(agg);
    task->range_del_status = Status::OK();
  });
  return task->range_del_status;
}

void EpochEngine::RunLeafJob(const LeafJob& job) {
  CompactionTask* task = job.task;
  if (task->job == nullptr) {
    // Defensive: a task without a physical job carries no leaf work.
  } else if (task->single_pass && !task->ordered_leaves.empty()) {
    RunLeafGroupBuild(task, job.first_leaf, job.last_leaf);
  } else {
    RunWholeTaskBuild(task);
  }
  if (task->leaf_jobs_pending.fetch_sub(1, std::memory_order_acq_rel) == 1) {
    // Last finished leaf job: extract the task-wide outputs and build the
    // immutable patch, then publish the completed task to the installer.
    FinalizeTaskRun(task);
    std::lock_guard<std::mutex> sched(compaction_exec_mu_);
    CompleteTaskLocked(task);
  }
}

void EpochEngine::CompleteTaskLocked(CompactionTask* task) {
  for (auto it = tasks_in_flight_.begin(); it != tasks_in_flight_.end(); ++it) {
    if (it->get() == task) {
      done_jobs_.push_back(std::move(*it));
      tasks_in_flight_.erase(it);
      ++pending_installs_;
      return;
    }
  }
}

void EpochEngine::ScheduleLeafLocked(CompactionTask* task, uint32_t first,
                                     uint32_t last) {
  LeafJob job;
  job.task = task;
  job.first_leaf = first;
  job.last_leaf = last;
  job.owner = this;
  pending_leaf_jobs_.push_back(job);
  PumpLeafJobsLocked();
}

void EpochEngine::PumpLeafJobsLocked() {
  const uint32_t cap = pool_cap_ > 1 ? pool_cap_ - 1 : 1;
  while (!pending_leaf_jobs_.empty() &&
         leaf_jobs_outstanding_.load(std::memory_order_relaxed) < cap) {
    auto* job = new LeafJob(pending_leaf_jobs_.front());
    pending_leaf_jobs_.pop_front();
    leaf_jobs_outstanding_.fetch_add(1, std::memory_order_acq_rel);
    const uint32_t outstanding =
        leaf_jobs_outstanding_.load(std::memory_order_relaxed);
    if (outstanding > leaf_jobs_peak_) {
      leaf_jobs_peak_ = outstanding;
    }
    ScheduleJob(&EpochEngine::LeafJobThunk, job);
  }
}

void EpochEngine::EnqueueLeafJobsLocked(std::unique_ptr<CompactionTask> task) {
  CompactionTask* raw = task.get();
  tasks_in_flight_.push_back(std::move(task));
  if (raw->job == nullptr) {
    // Nothing to execute (defensive: an empty physical input set). The task
    // installs through the pre-execution validation path exactly like the
    // historical early-returning worker.
    CompleteTaskLocked(raw);
    return;
  }
  if (raw->single_pass && !raw->ordered_leaves.empty()) {
    const uint32_t n = static_cast<uint32_t>(raw->ordered_leaves.size());
    const uint32_t group = LeafGroupSize();
    raw->leaf_jobs_pending.store((n + group - 1) / group,
                                 std::memory_order_relaxed);
    for (uint32_t first = 0; first < n; first += group) {
      ScheduleLeafLocked(raw, first, std::min(first + group - 1, n - 1));
    }
  } else {
    raw->leaf_jobs_pending.store(1, std::memory_order_relaxed);
    ScheduleLeafLocked(raw, 0, 0);
  }
}

void EpochEngine::RunWholeTaskBuild(CompactionTask* task) {
  const auto start = std::chrono::steady_clock::now();
  Version* pinned_version =
      task->compaction != nullptr ? task->compaction->input_version() : nullptr;
  if (pinned_version == nullptr) {
    SetTaskRunStatus(task, Status::Corruption(
                               "epoch compaction: physical task lost its "
                               "input Version"));
    return;
  }
  // All physical inputs are consumed by one merge iterator.  The selector
  // dispatches each compacted record exactly once to its final leaf builder;
  // no leaf reopens or rescans the parent SSTs.
  std::vector<CompactionTask::Leaf> lanes;
  if (!task->ordered_leaves.empty()) {
    for (const auto& item : task->ordered_leaves) lanes.push_back(item.first);
  } else {
    lanes.assign(task->leaves.begin(), task->leaves.end());
    std::sort(lanes.begin(), lanes.end());
  }
  const uint32_t H = task->source->num_levels();
  std::map<CompactionTask::Leaf, size_t> lane_ids;
  if (task->single_pass_lane_roots.size() != lanes.size()) {
    SetTaskRunStatus(task, Status::Corruption(
                               "epoch compaction: physical lane roots do not "
                               "match leaves"));
    return;
  }
  for (size_t i = 0; i < lanes.size(); ++i) {
    lane_ids[lanes[i]] = task->single_pass_lane_roots[i];
  }

  ReadOptions ro;
  ro.verify_checksums = true;
  ro.fill_cache = false;
  ro.total_order_seek = true;
  CompactionRangeDelAggregator range_del_agg(
      &cfd_->internal_comparator(), task->epoch_snapshots, nullptr);
  std::unique_ptr<InternalIterator> input(db_->versions_->MakeInputIterator(
      ro, task->compaction.get(), &range_del_agg,
      db_->file_options_for_compaction_, std::nullopt, std::nullopt));
  if (input == nullptr) {
    SetTaskRunStatus(task, Status::Corruption(
                               "epoch compaction: failed to create single "
                               "merge iterator"));
  } else {
    MutableCFOptions moptions;
    {
      InstrumentedMutexLock lock(&db_->mutex_);
      moptions = *cfd_->GetLatestMutableCFOptions();
    }
    const CompressionType compression =
        moptions.compression_per_level.empty()
            ? kNoCompression
            : moptions.compression_per_level[0];
    TableBuilderOptions tboptions(
        *cfd_->ioptions(), moptions, cfd_->internal_comparator(),
        cfd_->int_tbl_prop_collector_factories(), compression,
        moptions.compression_opts, cfd_->GetID(), cfd_->GetName(), 0, false,
        TableFileCreationReason::kCompaction,
        /*oldest_key_time=*/0, /*file_creation_time=*/0, db_->db_id_,
        db_->db_session_id_, moptions.target_file_size_base);
    std::vector<std::shared_ptr<const ReadTableBuildContext>> read_contexts;
    if (cfd_->ioptions()->table_factory->GetOptions<RouteReadTableOptions>())
      read_contexts.resize(task->single_pass_file_numbers.size());
    for (size_t i = 0; i < lanes.size(); ++i) {
      const bool is_stage = lanes[i].first != H;
      const size_t root = task->single_pass_lane_roots[i];
      for (size_t lane = root; lane < task->single_pass_file_numbers.size(); ++lane) {
        if (lane != root && task->single_pass_lane_rollover[lane - 1] != lane) {
          break;
        }
        if (!read_contexts.empty())
          read_contexts[lane] = MakeReadTableContext(
              task->single_pass_file_numbers[lane],
              static_cast<int32_t>(lanes[i].first), lanes[i].second,
              task->output_capsules);
        if (task->single_pass_lane_rollover[lane] == lane) break;
      }
    }
    task->single_pass_metas.resize(task->single_pass_file_numbers.size());
    task->single_pass_properties.resize(task->single_pass_file_numbers.size());
    const SequenceNumber job_snapshot =
        task->job_context != nullptr
            ? task->job_context->GetJobSnapshotSequence()
            : kMaxSequenceNumber;
    task->run_status = BuildTableMulti(
        db_->dbname_, db_->versions_.get(), db_->immutable_db_options_,
        tboptions, db_->file_options_for_compaction_, cfd_->table_cache(),
        input.get(), task->single_pass_file_numbers,
        [&](const ParsedInternalKey& ikey, const Slice&, bool /*is_range_del*/) {
          const uint64_t route =
              partition_map_.AssignStableRoute(ikey.user_key);
          const CompactionTask::Leaf leaf =
              TreeLeafForRoute(*task->source, task->plan.root, route);
          const auto it = lane_ids.find(leaf);
          return it == lane_ids.end() ? lanes.size() : it->second;
        },
        &task->single_pass_metas, &task->single_pass_properties,
        task->epoch_snapshots,
        task->epoch_earliest_write_conflict_snapshot, job_snapshot,
        task->epoch_snapshot_checker, moptions.paranoid_file_checks,
        cfd_->internal_stats(), nullptr, db_->io_tracer_,
        SeqnoToTimeMapping(), Env::IO_LOW,
        &task->single_pass_lane_rollover, nullptr, nullptr,
        read_contexts.empty() ? nullptr : &read_contexts);
  }
  const uint64_t job_ns = static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now() - start)
          .count());
  task->run_ns.fetch_add(job_ns, std::memory_order_relaxed);
  cmetrics_.job_run_time_ns.fetch_add(job_ns, std::memory_order_relaxed);
  cmetrics_.leaf_job_count.fetch_add(1, std::memory_order_relaxed);
  cmetrics_.leaf_job_run_ns.fetch_add(job_ns, std::memory_order_relaxed);
  cmetrics_.leaf_job_open_count.fetch_add(
      task->merge_inputs.size(), std::memory_order_relaxed);
}

void EpochEngine::RunLeafGroupBuild(CompactionTask* task, uint32_t first_leaf,
                                    uint32_t last_leaf) {
  const auto start = std::chrono::steady_clock::now();
  Version* pinned_version =
      task->compaction != nullptr ? task->compaction->input_version() : nullptr;
  if (pinned_version == nullptr) {
    SetTaskRunStatus(task, Status::Corruption(
                               "epoch compaction: physical task lost its "
                               "input Version"));
    return;
  }
  const uint32_t H = task->source->num_levels();
  const auto& ordered = task->ordered_leaves;
  const size_t lane_begin = task->single_pass_lane_roots[first_leaf];
  const size_t lane_end =
      last_leaf + 1 < ordered.size()
          ? task->single_pass_lane_roots[last_leaf + 1]
          : task->single_pass_file_numbers.size();
  const size_t lane_count = lane_end - lane_begin;
  std::map<CompactionTask::Leaf, size_t> lane_ids;
  for (uint32_t i = first_leaf; i <= last_leaf; ++i) {
    lane_ids[ordered[i].first] = task->single_pass_lane_roots[i] - lane_begin;
  }
  // The span is contiguous by construction (PreparePhysicalTask validated the
  // ordered leaf ranges). Native bounds must be real CF keys: clip to the
  // first real key of the group's first non-empty leaf and to the first real
  // key of the first non-empty leaf after the group (exclusive). Synthetic
  // route boundaries never reach the CF comparators.
  if (task->leaf_lower_user_key.size() != ordered.size() ||
      task->leaf_next_user_key.size() != ordered.size() ||
      task->leaf_incoming.size() != ordered.size() ||
      task->leaf_outgoing.size() != ordered.size()) {
    SetTaskRunStatus(task, Status::Corruption(
                               "epoch compaction: missing leaf key bounds"));
    return;
  }
  std::string lower_storage;
  std::string upper_storage;
  bool has_lower = false;
  bool has_upper = false;
  // The lower bound is the smallest input key among the inputs overlapping
  // the group's first non-empty leaf: it is a real key <= every group key.
  for (uint32_t i = first_leaf; i <= last_leaf && !has_lower; ++i) {
    if (!task->leaf_lower_user_key[i].empty()) {
      lower_storage = task->leaf_lower_user_key[i];
      has_lower = true;
    }
  }
  // The upper bound is the first real key that starts after the group's last
  // leaf, exclusive.
  if (!task->leaf_next_user_key[last_leaf].empty()) {
    upper_storage = task->leaf_next_user_key[last_leaf];
    has_upper = true;
  }
  Slice lower;
  Slice upper;
  if (has_lower) lower = Slice(lower_storage);
  if (has_upper) upper = Slice(upper_storage);
  // Only when the group's first leaf has no input reaching back and its last
  // leaf has none reaching forward are the bounds exactly the group's span;
  // then every in-range key belongs to the single leaf and the route-free
  // shortcut lane is safe. Otherwise records of neighbouring leaves can
  // appear in the clipped stream and must be routed or dropped by route.
  const bool span_exact =
      first_leaf == last_leaf && task->leaf_incoming[first_leaf] == 0 &&
      task->leaf_outgoing[first_leaf] == 0 &&
      !task->leaf_lower_user_key[first_leaf].empty();

  Status seed_status = EnsureTaskRangeDels(task);
  if (!seed_status.ok()) {
    SetTaskRunStatus(task, seed_status);
    return;
  }

  ReadOptions ro;
  ro.verify_checksums = true;
  ro.fill_cache = false;
  ro.total_order_seek = true;
  if (has_lower) ro.iterate_lower_bound = &lower;
  if (has_upper) ro.iterate_upper_bound = &upper;
  // Seed this leaf's aggregator from the task-level tombstone collection so
  // ShouldDelete() sees every tombstone covering the span, including ones
  // whose start key lives in an input file the range filter skips.
  CompactionRangeDelAggregator range_del_agg(
      &cfd_->internal_comparator(), task->epoch_snapshots, nullptr);
  {
    InternalKey lower_ikey;
    InternalKey upper_ikey;
    const InternalKey* lower_bound = nullptr;
    const InternalKey* upper_bound = nullptr;
    if (has_lower) {
      lower_ikey = InternalKey(lower, kMaxSequenceNumber, kTypeRangeDeletion);
      lower_bound = &lower_ikey;
    }
    if (has_upper) {
      upper_ikey = InternalKey(upper, kMaxSequenceNumber, kTypeRangeDeletion);
      upper_bound = &upper_ikey;
    }
    range_del_agg.AddTombstones(task->merge_range_dels->NewIterator(),
                                lower_bound, upper_bound);
  }
  std::unique_ptr<InternalIterator> input(db_->versions_->MakeInputIterator(
      ro, task->compaction.get(), &range_del_agg,
      db_->file_options_for_compaction_,
      has_lower ? std::optional<const Slice>(lower) : std::nullopt,
      has_upper ? std::optional<const Slice>(upper) : std::nullopt));
  if (input == nullptr) {
    SetTaskRunStatus(task, Status::Corruption(
                               "epoch compaction: failed to create leaf merge "
                               "iterator"));
    return;
  }
  // ReadOptions bounds are only hints to the table iterators; the compaction
  // merging iterator does not enforce them. Clip the merge stream to the
  // span's internal-key range exactly like a native subcompaction does.
  IterKey lower_ikey;
  IterKey upper_ikey;
  Slice lower_slice;
  Slice upper_slice;
  if (has_lower) {
    lower_ikey.SetInternalKey(lower, kMaxSequenceNumber, kValueTypeForSeek);
    lower_slice = lower_ikey.GetInternalKey();
  }
  if (has_upper) {
    upper_ikey.SetInternalKey(upper, kMaxSequenceNumber, kValueTypeForSeek);
    upper_slice = upper_ikey.GetInternalKey();
  }
  std::unique_ptr<ClippingIterator> clip;
  if (has_lower || has_upper) {
    clip = std::make_unique<ClippingIterator>(
        input.get(), has_lower ? &lower_slice : nullptr,
        has_upper ? &upper_slice : nullptr, &cfd_->internal_comparator());
  }
  InternalIterator* clipped = clip != nullptr ? clip.get() : input.get();
  MutableCFOptions moptions;
  {
    InstrumentedMutexLock lock(&db_->mutex_);
    moptions = *cfd_->GetLatestMutableCFOptions();
  }
  const CompressionType compression =
      moptions.compression_per_level.empty()
          ? kNoCompression
          : moptions.compression_per_level[0];
  TableBuilderOptions tboptions(
      *cfd_->ioptions(), moptions, cfd_->internal_comparator(),
      cfd_->int_tbl_prop_collector_factories(), compression,
      moptions.compression_opts, cfd_->GetID(), cfd_->GetName(), 0, false,
      TableFileCreationReason::kCompaction,
      /*oldest_key_time=*/0, /*file_creation_time=*/0, db_->db_id_,
      db_->db_session_id_, moptions.target_file_size_base);
  std::vector<uint64_t> file_numbers(
      task->single_pass_file_numbers.begin() + lane_begin,
      task->single_pass_file_numbers.begin() + lane_end);
  std::vector<size_t> lane_rollover(lane_count);
  for (size_t l = 0; l < lane_count; ++l) {
    lane_rollover[l] =
        task->single_pass_lane_rollover[lane_begin + l] - lane_begin;
  }
  std::vector<std::shared_ptr<const ReadTableBuildContext>> read_contexts;
  if (cfd_->ioptions()->table_factory->GetOptions<RouteReadTableOptions>())
    read_contexts.resize(lane_count);
  for (uint32_t i = first_leaf; i <= last_leaf; ++i) {
    const bool is_stage = ordered[i].first.first != H;
    for (size_t l = task->single_pass_lane_roots[i] - lane_begin;
         l < lane_count; ++l) {
      if (!read_contexts.empty())
        read_contexts[l] = MakeReadTableContext(
            task->single_pass_file_numbers[lane_begin + l],
            static_cast<int32_t>(ordered[i].first.first),
            ordered[i].first.second, task->output_capsules);
      if (task->single_pass_lane_rollover[lane_begin + l] == lane_begin + l) {
        break;
      }
    }
  }
  std::vector<FileMetaData> metas(lane_count);
  std::vector<TableProperties> properties(lane_count);
  const SequenceNumber job_snapshot =
      task->job_context != nullptr
          ? task->job_context->GetJobSnapshotSequence()
          : kMaxSequenceNumber;
  // A single-leaf job with exact bounds knows its lane without route
  // assignment or a tree descent: the span is exactly one final leaf, so an
  // in-span user key belongs to lane 0 by construction. This removes
  // AssignStableRoute + TreeLeafForRoute + the lane map lookup from the
  // hottest per-record path (docs 7.5.8).
  const bool single_leaf = span_exact;
  const Comparator* user_cmp = cfd_->user_comparator();
  Status s = BuildTableMulti(
      db_->dbname_, db_->versions_.get(), db_->immutable_db_options_, tboptions,
      db_->file_options_for_compaction_, cfd_->table_cache(), clipped,
      file_numbers,
      [&](const ParsedInternalKey& ikey, const Slice&, bool is_range_del) {
        if (single_leaf) {
          const Slice key = ikey.user_key;
          if ((!has_lower ||
               user_cmp->CompareWithoutTimestamp(key, lower) >= 0) &&
              (!has_upper ||
               user_cmp->CompareWithoutTimestamp(key, upper) < 0)) {
            return size_t{0};
          }
          // A range tombstone whose start key belongs to another leaf is
          // emitted by that leaf's own job; any other out-of-span record is
          // an error (the ClippingIterator clips point keys to the span).
          return is_range_del ? kBuildTableDropLane : lane_count;
        }
        const uint64_t route = partition_map_.AssignStableRoute(ikey.user_key);
        const CompactionTask::Leaf leaf =
            TreeLeafForRoute(*task->source, task->plan.root, route);
        const auto it = lane_ids.find(leaf);
        if (it != lane_ids.end()) return it->second;
        // A record of another leaf of this task is emitted by that leaf's own
        // job; a range tombstone is emitted by its start leaf's job. Only a
        // record outside the task's planned leaves is an error: the clipping
        // bounds must at least stay inside the task.
        if (is_range_del || task->leaves.count(leaf) != 0) {
          return kBuildTableDropLane;
        }
        return lane_count;
      },
      &metas, &properties, task->epoch_snapshots,
      task->epoch_earliest_write_conflict_snapshot, job_snapshot,
      task->epoch_snapshot_checker, moptions.paranoid_file_checks,
      cfd_->internal_stats(), nullptr, db_->io_tracer_, SeqnoToTimeMapping(),
      Env::IO_LOW, &lane_rollover, &range_del_agg,
      task->compaction.get(), read_contexts.empty() ? nullptr : &read_contexts);
  const auto build_end = std::chrono::steady_clock::now();
  if (!s.ok()) {
    SetTaskRunStatus(task, s);
  } else {
    for (size_t l = 0; l < lane_count; ++l) {
      const size_t g = lane_begin + l;
      task->single_pass_metas[g] = std::move(metas[l]);
      task->single_pass_properties[g] = std::move(properties[l]);
    }
  }
  uint64_t opens = 0;
  if (partition_map_.mode() == PathAssignmentMode::kOrderedPrefix) {
    const Comparator* ucmp = cfd_->user_comparator();
    for (const SstRef& ref : task->merge_inputs) {
      if (SstOverlapsLeafSpan(ref, ucmp, has_lower, lower, has_upper, upper)) {
        ++opens;
      }
    }
  } else {
    opens = task->merge_inputs.size();
  }
  const uint64_t job_ns = static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now() - start)
          .count());
  task->run_ns.fetch_add(job_ns, std::memory_order_relaxed);
  cmetrics_.job_run_time_ns.fetch_add(job_ns, std::memory_order_relaxed);
  cmetrics_.leaf_job_count.fetch_add(1, std::memory_order_relaxed);
  cmetrics_.leaf_job_run_ns.fetch_add(job_ns, std::memory_order_relaxed);
  cmetrics_.leaf_job_open_count.fetch_add(opens, std::memory_order_relaxed);
}

void EpochEngine::FinalizeTaskRun(CompactionTask* task) {
  if (task->job == nullptr) return;
  // Pin the input Version for metadata and table-property lookups. A
  // concurrent flush/install may swap and free cfd_->current() while this
  // worker runs; the Compaction holds a ref on its input Version for the
  // task's lifetime, so that snapshot is stable and still lists every
  // consumed input (the picker keeps them out of any other compaction).
  Version* pinned_version =
      task->compaction != nullptr ? task->compaction->input_version() : nullptr;
  if (pinned_version == nullptr) {
    SetTaskRunStatus(task, Status::Corruption(
                               "epoch compaction: physical task lost its "
                               "input Version"));
  }
  TEST_SYNC_POINT_CALLBACK("EpochEngine::CompactionJob:AfterRun", task);
  const uint64_t task_ns = task->run_ns.load(std::memory_order_relaxed);
  if (task->has_sink || task->standalone_sink) {
    cmetrics_.sink_job_count.fetch_add(1, std::memory_order_relaxed);
    cmetrics_.sink_job_ns.fetch_add(task_ns, std::memory_order_relaxed);
  } else {
    cmetrics_.scatter_job_count.fetch_add(1, std::memory_order_relaxed);
    cmetrics_.scatter_job_ns.fetch_add(task_ns, std::memory_order_relaxed);
  }
  if (!task->run_status.ok()) return;

    for (const auto& ref : task->merge_inputs) {
      if (ref.logical_level < 0 ||
          static_cast<uint32_t>(ref.logical_level) >= task->source->num_levels()) continue;
      std::shared_ptr<const ReadCapsuleOutput> capsule;
      Status s = LoadReadCapsule(ref, &capsule);
      // Optional evidence damage disables source authority; data remains
      // readable through the custom AMQ/directory reader.
      if (!s.ok()) capsule.reset();
      task->input_capsules.emplace(ref.file_number, std::move(capsule));
    }

  const auto& snapshot = task->source;
  const uint32_t H = snapshot->num_levels();
  std::vector<FileMetaData*> pending;
  std::vector<std::pair<int, FileMetaData>> native_outputs;
  if (task->single_pass) {
    for (size_t i = 0; i < task->single_pass_metas.size(); ++i) {
      if (task->single_pass_metas[i].fd.GetFileSize() == 0) continue;
      native_outputs.emplace_back(0, task->single_pass_metas[i]);
    }
  } else {
    native_outputs = task->job->GetOutputFiles();
  }
  pending.reserve(native_outputs.size());
  for (auto& result : native_outputs) pending.push_back(&result.second);
  const InternalKeyComparator& out_icmp = cfd_->internal_comparator();

  std::sort(pending.begin(), pending.end(),
            [&out_icmp](const FileMetaData* a, const FileMetaData* b) {
              return out_icmp.Compare(a->smallest, b->smallest) < 0;
            });
  for (FileMetaData* meta : pending) {
    const uint64_t smallest_route =
        partition_map_.AssignStableRoute(meta->smallest.user_key());
    const uint64_t largest_route =
        partition_map_.AssignStableRoute(meta->largest.user_key());
    const CompactionTask::Leaf leaf =
        TreeLeafForRoute(*snapshot, task->plan.root, smallest_route);
    if (leaf != TreeLeafForRoute(*snapshot, task->plan.root, largest_route) ||
        task->leaves.count(leaf) == 0) {
      task->run_status = Status::Corruption(
          "epoch compaction tree: native output crossed a final leaf "
          "boundary or missed every planned leaf");
      return;
    }
    auto& slot = task->outputs[leaf];
    if (leaf.first != H && !slot.empty()) {
      // Stage leaves hold exactly one real SST. Only bottom leaves
      // (range-disjoint, binary-searched) may hold one SST per
      // target_file_size split.
      task->run_status = Status::Corruption(
          "epoch compaction tree: native output produced multiple files "
          "for one non-bottom leaf");
      return;
    }
    SstRef ref;
    ref.file_number = meta->fd.GetNumber();
    ref.file_size = meta->fd.GetFileSize();
    ref.path_id = meta->fd.GetPathId();
    ref.smallest_seqno = meta->fd.smallest_seqno;
    ref.largest_seqno = meta->fd.largest_seqno;
    ref.smallest_internal_key = meta->smallest.Encode().ToString();
    ref.largest_internal_key = meta->largest.Encode().ToString();
    if (task->single_pass) {
      // Table-hash routes are not key-ordered, so outputs of one task may
      // overlap in user-key space. The Version consistency check requires
      // same-epoch L0 files to be disjoint; give every hash-mode output its
      // own epoch (each key still lands in exactly one output, so the
      // relative order of the outputs is immaterial).
      ref.epoch_number =
          partition_map_.route_assignment_overridden()
              ? cfd_->NewEpochNumber()
              : task->single_pass_epoch_number;
    } else {
      ref.epoch_number = meta->epoch_number;
    }
    ref.logical_level = leaf.first;
    ref.logical_partition = leaf.second;
    meta->epoch_logical_level = leaf.first;
    meta->epoch_logical_partition = leaf.second;
    slot.push_back(std::move(ref));
  }

  auto patch = std::make_shared<MetadataPatch>();
  patch->output_capsules = task->output_capsules;
  patch->base_record_seq = task->source_record_seq;

  for (const auto& item : task->outputs) {
    for (const auto& ref : item.second) {
      FileFact fact;
      fact.file_number = ref.file_number;
      fact.path_id = ref.path_id;
      fact.level = item.first.first;
      fact.partition = item.first.second;
      fact.file_size = ref.file_size;
      fact.smallest_seqno = ref.smallest_seqno;
      fact.largest_seqno = ref.largest_seqno;
      fact.epoch_number = ref.epoch_number;
      fact.smallest_internal_key = ref.smallest_internal_key;
      fact.largest_internal_key = ref.largest_internal_key;
      patch->files_add.push_back(std::move(fact));
    }
  }
  std::set<uint64_t> consumed_files;
  for (const auto& ref : task->merge_inputs) {
    if (ref.file_number != 0) {
      consumed_files.insert(ref.file_number);
      patch->files_remove.push_back(FileFact{ref.file_number});
    }
  }
  task->metadata_patch = std::move(patch);
}

void EpochEngine::CleanupNativeTask(CompactionTask* task,
                                    const Status& release_status) {
  if (!task->native_registered && !task->native_scheduled &&
      task->pending_output == nullptr) {
    return;
  }
  InstrumentedMutexLock lock(&db_->mutex_);
  if (task->native_registered) {
    // A task rejected after its physical run (stale publication, validation
    // failure, or I/O error) must release compaction bookkeeping with the
    // failure status. Passing OK here lets VersionSet treat the inputs as a
    // completed compaction and obsolete-file cleanup can unlink files that
    // are still live in the published Version.
    task->compaction->ReleaseCompactionFiles(release_status);
    task->native_registered = false;
  }
  if (task->native_scheduled) {
    assert(db_->bg_compaction_scheduled_ > 0);
    --db_->bg_compaction_scheduled_;
    task->native_scheduled = false;
  }
  db_->ReleaseFileNumberFromPendingOutputs(task->pending_output);
  if (task->job != nullptr) {
    task->job->io_status().PermitUncheckedError();
  }
  db_->bg_cv_.SignalAll();
}

void EpochEngine::FinishTask(std::unique_ptr<CompactionTask> task) {
  ReleaseReservation(task->reservation);
  if (task->compaction != nullptr) {
    // The Compaction object owns the task's reference to the input Version.
    // Destroying it drops that reference through Version::Unref, and
    // Version::~Version appends to VersionSet::obsolete_files_, which
    // DeleteObsoleteFiles iterates under the DB mutex. Releasing the
    // reference outside that mutex lets a background installer or teardown
    // thread mutate the pending list while the main thread scans it
    // (observed as a segfault inside VersionSet::GetObsoleteFiles during
    // DB::Open). Publish the release under the same lock as every other
    // obsolete-file mutation.
    if (db_ != nullptr) {
      InstrumentedMutexLock lock(&db_->mutex_);
      task->compaction.reset();
      // A committed task's consumed inputs are obsolete the moment the task
      // (and its input-Version ref) is released. Native compaction purges
      // them from the install path; do the same here, otherwise every input
      // file stays on disk until the next DB open (observed as 13G -> 2.5G
      // shrinkage on reopen).
      db_->DeleteObsoleteFiles();
    } else {
      task->compaction.reset();
    }
  } else if (db_ != nullptr) {
    // Tasks without a native Compaction still obsolete their consumed inputs
    // through the Version edit; reclaim them here.
    InstrumentedMutexLock lock(&db_->mutex_);
    db_->DeleteObsoleteFiles();
  }
}

void EpochEngine::DiscardTask(std::unique_ptr<CompactionTask> task) {
  Status release_status = task->run_status;
  if (release_status.ok()) {
    release_status = Status::Aborted("epoch compaction task discarded");
  }

  CleanupNativeTask(task.get(), release_status);
  task->run_status.PermitUncheckedError();
  FinishTask(std::move(task));
  if (db_ != nullptr) {
    // Reclaim the uninstalled physical outputs through the standard
    // pending-output/obsolete-file mechanism (sections 8.3 and 10.1).
    InstrumentedMutexLock lock(&db_->mutex_);
    db_->DeleteObsoleteFiles();
  }
}

// ---------------------------------------------------------------------
// Install (design sections 5, 9 and 10)
// ---------------------------------------------------------------------

Status EpochEngine::ValidateTaskAgainst(const CompactionTask& task,
                                        const EpochSnapshot& current) const {
  const auto& plan = task.plan;
  // The consumed oldest prefixes are the optimistic-concurrency token for
  // the whole metadata plan (section 5 step 10). A stale plan is discarded
  // and replanned, never rebased.
  if (!TreeRemovalsValid(current, plan.root)) {
    return Status::Incomplete("epoch compaction tree: stale plan");
  }
  if (task.metadata_patch == nullptr) {
    // A task has no patch until the worker extracts outputs and builds it
    // (RunPhysicalTaskOnWorker). Pre-execution validation must still work on
    // the tree inputs alone; post-execution installs always carry a patch.
    if (task.outputs.empty()) {
      for (uint64_t route : task.sink_routes) {
        const auto& before = task.source->BottomFiles(route);
        const auto& now = current.BottomFiles(route);
        if (before.size() != now.size()) {
          return Status::Incomplete(
              "epoch compaction tree: bottom changed during merge");
        }
        for (size_t i = 0; i < before.size(); ++i) {
          if (before[i].file_number != now[i].file_number) {
            return Status::Incomplete(
                "epoch compaction tree: bottom changed during merge");
          }
        }
      }
      return Status::OK();
    }
    return Status::Incomplete("epoch compaction patch: missing patch");
  }
  {
    // The worker builds the patch from the plan-time source snapshot, so the
    // patch base must match the source.  The install-time `current` may be
    // newer due to unrelated flushes/compactions that committed between plan
    // and install: those must NOT invalidate this task.  Only the routes and
    // files this patch actually touches are validated below (generation +
    // expected-file checks) plus the tree-prefix and bottom checks.
    if (task.metadata_patch->base_record_seq != task.source_record_seq) {
      return Status::Incomplete("epoch compaction patch: stale base sequence");
    }

  }
  for (uint64_t route : task.sink_routes) {
    const auto& before = task.source->BottomFiles(route);
    const auto& now = current.BottomFiles(route);
    if (before.size() != now.size()) {
      return Status::Incomplete(
          "epoch compaction tree: bottom changed during merge");
    }
    for (size_t i = 0; i < before.size(); ++i) {
      if (before[i].file_number != now[i].file_number) {
        return Status::Incomplete(
            "epoch compaction tree: bottom changed during merge");
      }
    }
  }
  return Status::OK();
}

Status EpochEngine::ApplyTaskDelta(
    CompactionTask* task, const EpochSnapshot& current, EpochSnapshot* next) {
  if (!task->metadata_patch)
    return Status::Corruption("Route task lacks capsule patch");
  Status s = ValidateReadOutputCapsules(*task->metadata_patch);
  if (!s.ok()) return s;
  const auto& plan = task->plan;
  const uint32_t H = task->source->num_levels();
  // ---- partition / bottom deltas ----
  if (!RemoveTreeInputs(next, plan.root)) {
    return Status::Incomplete("epoch compaction tree: stale child");
  }
  const InternalKeyComparator& icmp = cfd_->internal_comparator();
  for (const CompactionTask::Leaf& leaf : task->leaves) {
    auto output = task->outputs.find(leaf);
    if (leaf.first == H) {
      const uint64_t route = leaf.second;
      // Every physical sink is a real merge. Metadata-only sinks have no
      // physical inputs and therefore retain the planned bottom list.
      std::vector<SstRef> bottom = task->bottom_keeps[route];
      if (output != task->outputs.end() && !output->second.empty()) {
        // Bottom outputs of one sink leaf are range-disjoint
        // target_file_size splits, already sorted by smallest key.
        for (const SstRef& out_ref : output->second) {
          bottom.push_back(out_ref);
        }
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
      // The route's handle delta (deletes, retire) was already applied
      // in the sink section above; bottom outputs need no per-key rewrite.
      continue;
    }
    if (output == task->outputs.end() || output->second.empty()) {
      // An empty scatter leaf appends no record at all: the FIFO only ever
      // counts real SSTs.
      continue;
    }
    // Non-bottom leaves hold exactly one SST (enforced at extraction);
    // bottom leaves are handled above.
    assert(output->second.size() == 1);
    next->AppendSst(leaf.first, leaf.second, output->second.front());
  }

  return ApplyReadSourceCompaction(task, next);
}

Status EpochEngine::InstallTaskBatch(const std::vector<CompactionTask*>& tasks) {
  if (tasks.empty()) return Status::OK();
  TEST_SYNC_POINT("EpochEngine::CompactionInstall:BeforeGate");
  const auto install_start = std::chrono::steady_clock::now();
  MutableCFOptions moptions;
  Status status;
  {
    InstrumentedMutexLock lock(&db_->mutex_);
    moptions = *cfd_->GetLatestMutableCFOptions();
    auto delta = std::make_shared<CompactionEpochDelta>();
    delta->tasks = tasks;
    VersionEdit edit;
    edit.SetColumnFamily(cfd_->GetID());
    edit.SetEpochDelta(delta);
    TEST_SYNC_POINT("EpochEngine::CompactionInstall:Begin");
    const auto install_logapply_start = std::chrono::steady_clock::now();
    status = db_->versions_->LogAndApply(cfd_, moptions, &edit, &db_->mutex_,
                                         db_->directories_.GetDbDir());
    if (status.ok()) {
      // One transaction, one publication: the Version (files + snapshot) and
      // the SuperVersion become visible together.
      SuperVersionContext sv_context(/*create_superversion=*/true);
      db_->InstallSuperVersionAndScheduleWork(cfd_, &sv_context, moptions);
      sv_context.Clean();
    }
    cmetrics_.install_logapply_ns.fetch_add(
        static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::steady_clock::now() - install_logapply_start)
                .count()),
        std::memory_order_relaxed);
  }
  cmetrics_.install_count.fetch_add(1, std::memory_order_relaxed);
  cmetrics_.install_ns.fetch_add(
      static_cast<uint64_t>(
          std::chrono::duration_cast<std::chrono::nanoseconds>(
              std::chrono::steady_clock::now() - install_start)
              .count()),
      std::memory_order_relaxed);
  return status;
}

void EpochEngine::RecordInstalledTaskMetrics(const CompactionTask& task) {
  {
    uint64_t in_bytes = 0;
    for (const auto& ref : task.merge_inputs) {
      in_bytes += ref.file_size;
    }
    uint64_t out_bytes = 0;
    for (const auto& item : task.outputs) {
      for (const auto& ref : item.second) {
        if (ref.file_number == 0) continue;
        out_bytes += ref.file_size;
      }
    }
    cmetrics_.job_input_sst_bytes.fetch_add(in_bytes,
                                            std::memory_order_relaxed);
    cmetrics_.job_output_sst_bytes.fetch_add(out_bytes,
                                             std::memory_order_relaxed);
  }
  // Engine-level progress counters keep their historical semantics.
  if (task.standalone_sink) {
    sink_count_.fetch_add(1, std::memory_order_relaxed);
  } else {
    compaction_count_.fetch_add(1, std::memory_order_relaxed);
    if (task.has_sink) {
      sink_count_.fetch_add(task.sink_routes.size(),
                            std::memory_order_relaxed);
    }
  }
}

bool EpochEngine::RunOneCompaction() {
  {
    if (async_scheduling_.load(std::memory_order_acquire)) {
      // The scheduled native-pool passes own the pipeline.
      return false;
    }
  }
  bool ran_any = false;
  // Drain newly formed closures in one call so no intermediate scheduler
  // wakeup is required between adjacent levels (historical behavior).
  for (;;) {
    auto task = PlanNextTask();
    if (task == nullptr) return ran_any;
    Status s = PreparePhysicalTask(task.get());
    if (s.ok()) {
      RunPhysicalTaskOnWorker(task.get());
      if (task->run_status.ok()) {
        s = InstallTaskBatch({task.get()});
      } else {
        s = task->run_status;
      }
    }
    if (s.ok()) {
      CleanupNativeTask(task.get());
      FinishTask(std::move(task));
    } else {
      DiscardTask(std::move(task));
    }
    if (s.IsIncomplete() || s.IsBusy()) return ran_any;
    if (!s.ok()) {
      if (db_ != nullptr) {
        InstrumentedMutexLock lock(&db_->mutex_);
        db_->error_handler_.SetBGError(s, BackgroundErrorReason::kCompaction);
      }
      return ran_any;
    }
    ran_any = true;
  }
}

// ---------------------------------------------------------------------
// Recovery
// ---------------------------------------------------------------------

Status EpochEngine::Recover() {
  const FileOptions fopts = db_->file_options_;
  Status s = ValidateFanoutConfig(options_.fanout, options_.non_bottom_stages);
  if (!s.ok()) return s;
  // Build the map first: ValidateComparator consults the map's route router
  // (docs 7.5.9), which is bound by Create().
  s = PartitionMap::Create(options_, &partition_map_);
  if (!s.ok()) return s;
  s = PathAllocator(&partition_map_)
          .ValidateComparator(*cfd_->user_comparator());
  if (!s.ok()) return s;
  if (cfd_->ioptions()->merge_operator != nullptr) {
    return Status::InvalidArgument(
        "epoch engine: merge_operator must be nullptr");
  }
  // disable_auto_compactions is force-set to true by the route gate
  // (DBImpl::MaybeForceEpochIndexCfTableOptions at open / CF creation, and
  // DBImpl::SetOptions / DBImpl::EnableAutoCompactionBatched at runtime), so
  // there is nothing to validate: the epoch compaction engine replaces
  // background compaction for this CF.
  if (cfd_->user_comparator()->timestamp_size() > 0) {
    return Status::InvalidArgument(
        "epoch engine: user-defined timestamps are not supported");
  }

  const uint32_t H = options_.non_bottom_stages;
  const uint32_t fanout = options_.fanout;
  uint64_t route_count = 1;
  for (uint32_t i = 1; i < H; i++) route_count *= fanout;

  auto snapshot = std::make_shared<EpochSnapshot>(fanout, H, route_count);
  snapshot->set_record_seq(0);
  next_record_seq_.store(1, std::memory_order_relaxed);
  std::vector<SstRef> version_live_refs;
  for (int level = 0; level < cfd_->current()->storage_info()->num_levels();
       ++level) {
    for (const FileMetaData* meta :
         cfd_->current()->storage_info()->LevelFiles(level)) {
      SstRef ref;
      ref.file_number = meta->fd.GetNumber();
      ref.file_size = meta->fd.GetFileSize();
      ref.path_id = meta->fd.GetPathId();
      ref.smallest_seqno = meta->fd.smallest_seqno;
      ref.largest_seqno = meta->fd.largest_seqno;
      ref.epoch_number = meta->epoch_number;
      ref.logical_level = meta->epoch_logical_level;
      ref.logical_partition = meta->epoch_logical_partition;
      ref.smallest_internal_key = meta->smallest.Encode().ToString();
      ref.largest_internal_key = meta->largest.Encode().ToString();
      version_live_refs.push_back(std::move(ref));
    }
  }

  std::sort(version_live_refs.begin(), version_live_refs.end(),
      [](const SstRef& a, const SstRef& b) { return EpochFileNewerThan(a, b); });
  // Reconstruct the process-local physical view from native per-file Version
  // facts. Lists are stored oldest-first, i.e. in reverse canonical recency
  // order (docs "FIFO 顺序"), so a scatter output that carries older data
  // under a fresh epoch number still lands at its correct FIFO position.
  for (auto it = version_live_refs.rbegin(); it != version_live_refs.rend();
       ++it) {
    if (it->logical_level == kTombstoneSstLevel) {
      snapshot->AppendTombstoneSst(*it);
    } else if (it->logical_level >= 0 &&
               static_cast<uint32_t>(it->logical_level) < H) {
      if (it->logical_partition >=
          snapshot->PartitionCount(it->logical_level)) {
        return Status::Corruption("epoch recovery: invalid file partition");
      }
      snapshot->AppendSst(it->logical_level, it->logical_partition, *it);
    } else if (it->logical_level == static_cast<int32_t>(H)) {
      if (it->logical_partition >= route_count) {
        return Status::Corruption("epoch recovery: invalid bottom route");
      }
      std::vector<SstRef> bottom =
          snapshot->BottomFiles(it->logical_partition);
      bottom.push_back(*it);
      snapshot->SetBottom(it->logical_partition, std::move(bottom));
    } else {
      return Status::Corruption(
          "epoch recovery: live SST lacks Epoch placement fact");
    }
  }

  // FIFO recency is not the bottom range order. Restore the same key order as
  // live sink installation before validating its disjointness and navigating
  // single-file point candidates. Actual overlaps remain corruption.
  for (uint64_t route = 0; route < route_count; ++route) {
    const auto& current_bottom = snapshot->BottomFiles(route);
    if (current_bottom.size() < 2) continue;
    for (const auto& ref : current_bottom)
      if (ref.smallest_internal_key.size() < 8 || ref.largest_internal_key.size() < 8)
        return Status::Corruption("epoch recovery: bottom entry without valid key bounds");
    auto bottom = current_bottom;
    const auto& icmp = cfd_->internal_comparator();
    std::sort(bottom.begin(), bottom.end(), [&](const SstRef& a, const SstRef& b) {
      return icmp.Compare(Slice(a.smallest_internal_key),
                          Slice(b.smallest_internal_key)) < 0;
    });
    snapshot->SetBottom(route, std::move(bottom));
  }

  // Publish before the DB installs its initial SuperVersion: the very first
  // SuperVersion must already pair the recovered Version with the recovered
  // EpochSnapshot (docs/epoch_publication_consistency.md section 9.3).
  // The caller (DBImpl::Recover) already holds the DB mutex and recovery is
  // single-threaded, so the snapshot is attached directly to the recovered
  // Version (the single authority under the native model).
  db_->mutex_.AssertHeld();

    s = RecoverReadSources(version_live_refs, snapshot.get());
    if (!s.ok()) return s;

  snapshot->RefreshReadViews();
  if (cfd_ != nullptr && cfd_->current() != nullptr) {
    cfd_->current()->SetEpochSnapshot(std::move(snapshot));
  }

  {
    TablePropertiesCollection props;
    Status ps = cfd_->current()->GetPropertiesOfAllTables(&props);
    if (!ps.ok()) return ps;
  }
  return Status::OK();
}

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
