// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//
// Epoch-Slab engine (docs/epoch_simple_unified_design.md).
//
// Topology: stage0 ... stage(H-1) + bottom.
//
// Flush: group memtable entries per stage0 partition, build one SST per
// touched partition plus one tombstone SST, update the route suites
// incrementally from the sealed side blocks, publish the snapshot.
//
// Scatter (partition count >= fanout, levels 0..H-2): merge the f oldest
// SSTs, redistribute newest-per-key entries to child partitions, one output
// SST per child. The Cuckoo index is never touched; the affected routes'
// handles are remapped through the side blocks.
//
// Sink (route partition at level H-1): merge all its SSTs with the
// overlapping bottom SSTs, write pure native bottom output with no side
// block and no Epoch metadata, and retire the sinked keys' handles from the
// route Cuckoo.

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
#include "table/epoch_slab/route_side_block.h"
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

// Get-branch metrics sampling (docs/epoch_get_and_cuckoo_capacity_design.md
// sections 5.6 and 14): a thread-local countdown divides the shared atomic
// traffic; each sample adds the stride so counters stay unbiased estimates.
// Samples are aggregated per thread and flushed in batches so reader threads
// do not ping-pong a shared cache line with a locked RMW per Get. Tests force
// shift 0 for exact assertions and then take the immediate path. A tail
// smaller than the flush batch may be dropped when a thread exits, which is
// within the sampling budget. Every batched counter is a SampledCounter, so
// the batch holds shared ownership of any counter with pending samples: a
// thread that outlives an engine flushes into the orphaned (still alive)
// counter instead of freed memory (ASan: heap-use-after-free fix).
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
  thread_local uint64_t countdown = 0;
  const uint32_t shift = GetStatsSamplingShift().load(std::memory_order_relaxed);
  if (shift == 0) {
    counter.fetch_add(1, std::memory_order_relaxed);
    return;
  }
  if ((countdown++ & ((1ull << shift) - 1)) == 0) {
    SampledAddTls().Add(counter, 1ull << shift);
  }
}

// Immediate variant for counters drained concurrently by another thread
// (route heat is exchanged by the capacity monitor while readers keep
// running), where a delayed flush would change the drain result.
inline void SampledAddImmediate(std::atomic<uint64_t>* counter) {
  thread_local uint64_t countdown = 0;
  const uint32_t shift = GetStatsSamplingShift().load(std::memory_order_relaxed);
  if ((countdown++ & ((1ull << shift) - 1)) == 0) {
    counter->fetch_add(shift == 0 ? 1 : (1ull << shift),
                       std::memory_order_relaxed);
  }
}
}  // namespace


void SetEpochGetStatsSamplingShift(uint32_t shift) {
  GetStatsSamplingShift().store(shift & 31, std::memory_order_relaxed);
}

namespace {

// Open sides of a RouteTombstone (empty start/end) map onto the fragment
// shapes the read path already understands; a full-route tombstone carries no
// endpoint at all.
RouteSideRangeShape RouteTombstoneShape(const RouteTombstone& tomb) {
  if (tomb.start.empty() && tomb.end.empty()) {
    return RouteSideRangeShape::kFullRoute;
  }
  if (tomb.start.empty()) return RouteSideRangeShape::kPrefix;
  if (tomb.end.empty()) return RouteSideRangeShape::kSuffix;
  return RouteSideRangeShape::kInterior;
}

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
#if defined(EPOCH_GET_PROF) || defined(EPOCH_GET_PROF_BUILD)
constexpr bool kEpochGetProfEnabled = true;
#else
constexpr bool kEpochGetProfEnabled = false;
#endif

// Physical high-water mark of a route Cuckoo table, in percent of its
// physical slots (live entries plus D-003 markers). The historical grow
// trigger compared live identities against the committed entry capacity,
// which made marker occupancy invisible: a sink-heavy route could sit at
// ~87% physical occupancy while the monitor still reported ~51% load, so
// insertions started failing and degenerated into dirty-rebuild churn (and
// `Incomplete` on the write path). At or above this mark the monitor either
// grows the route (the live set alone needs the room) or rebuilds it at the
// same tier (the live set fits below the mark; the rebuild drops markers,
// exactly like an LSM compaction drops tombstones). 75% leaves the bounded
// relocation search room before the observed failure region (>= ~85%).
constexpr uint64_t kRoutePhysicalHighWaterPct = 75;

// Get fast-path rdtsc stage profiler (EPOCH_GET_PROF=1). Pure diagnostics:
// every mark/add pair compiles to a single branch when the env var is unset.
struct EpochGetStageProf {
  std::atomic<uint64_t> cyc[10];
  std::atomic<uint64_t> cnt[10];
};
EpochGetStageProf& EpochGetProfState() {
  static EpochGetStageProf* state = new EpochGetStageProf();
  return *state;
}
#if defined(__x86_64__) || defined(__i386__)
inline uint64_t EpochGetProfMark() {
  return kEpochGetProfEnabled ? __builtin_ia32_rdtsc() : 0;
}
#else
inline uint64_t EpochGetProfMark() { return 0; }
#endif
inline void EpochGetProfAdd(int stage, uint64_t t0) {
  if (!kEpochGetProfEnabled) return;
  EpochGetProfState().cyc[stage].fetch_add(EpochGetProfMark() - t0,
                                           std::memory_order_relaxed);
  EpochGetProfState().cnt[stage].fetch_add(1, std::memory_order_relaxed);
}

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
        ro(&read_opts),
        value(value_slice),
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

  // Block cache hit/miss/add counters accumulate in the per-Get context
  // (BlockBasedTable only writes the global Statistics when no GetContext is
  // present), so report them on every exit exactly once, mirroring
  // Version::Get. Without this the epoch read path's cache metrics are lost.
  ~GetState() {
    if (get_context.has_value()) get_context->ReportCounters();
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
  std::optional<GetContext> get_context;

  Status LookupFile(const FileMetaData& f, bool skip_filters = false) {
    if (kCollectLookupFileStats) {
      g_epoch_lookup_file_calls.fetch_add(1, std::memory_order_relaxed);
    }
    const uint64_t t_sg = EpochGetProfMark();
    Status res = table_cache->Get(
        *ro, *icmp, f, lkey.internal_key(), &*get_context, *prefix_extractor,
        /*file_read_hist=*/nullptr, skip_filters,
        /*level=*/0,
        /*max_file_size_for_l0_meta_pin=*/0);
    EpochGetProfAdd(8, t_sg);
    return res;
  }

  bool Terminal() const {
    const GetContext::GetState st = get_context->State();
    return st == GetContext::kFound || st == GetContext::kDeleted ||
           st == GetContext::kUnexpectedBlobIndex;
  }
};

Status FinishGet(GetState* st) {
  const uint64_t t_fin = EpochGetProfMark();
  Status res;
  switch (st->get_context->State()) {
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
  EpochGetProfAdd(9, t_fin);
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



#if defined(EPOCH_GET_PROF_BUILD) || defined(EPOCH_GET_PROF)
bool EpochGetProfEnabledImpl() { return kEpochGetProfEnabled; }
uint64_t EpochGetProfStartImpl() { return EpochGetProfMark(); }
void EpochGetProfTotalImpl(uint64_t t0) { EpochGetProfAdd(0, t0); }
#endif
std::string EpochGetProfReport() {
  static const char* kNames[10] = {
      "total", "ctor", "mem", "assign", "tomb", "routecore", "findbottom",
      "resolve", "sstget", "finish"};
  auto& prof = EpochGetProfState();
  const uint64_t n = prof.cnt[0].load(std::memory_order_relaxed);
  std::string out = "getprof n=" + std::to_string(n) + " cycles_per_get:";
  for (int i = 0; i < 10; i++) {
    out += std::string(" ") + kNames[i] + "=";
    out += n == 0 ? "0"
                  : std::to_string(prof.cyc[i].load(std::memory_order_relaxed) /
                                   n);
  }
  return out;
}

// Temporary install tracing (EPOCH_TRACE_INSTALL=1): records every route
// image mutation in a ring buffer so a miss dump can show which install
// produced the inconsistent projection.
struct RouteOpTrace {
  uint64_t seq = 0;
  uint64_t route = 0;
  const char* op = nullptr;
  uint64_t generation = 0;
  uint64_t cuckoo_n = 0;
  uint64_t locator_n = 0;
  uint64_t file_number = 0;
  uint64_t extra = 0;
};
constexpr size_t kRouteTraceCap = 262144;
struct RouteTraceState {
  std::atomic<uint64_t> next{0};
  RouteOpTrace entries[kRouteTraceCap];
};
inline bool RouteTraceEnabled() {
  static bool enabled = getenv("EPOCH_TRACE_INSTALL") != nullptr;
  return enabled;
}
// Lazily allocated: the 16 MiB ring exists only when tracing is enabled, so
// the default runtime carries no diagnostic memory.
RouteTraceState* RouteTrace() {
  static RouteTraceState* s = RouteTraceEnabled() ? new RouteTraceState()
                                                  : nullptr;
  return s;
}
void TraceRouteOp(uint64_t route, const char* op, const RouteState* st,
                  uint64_t file_number, uint64_t extra) {
  RouteTraceState* trace = RouteTrace();
  if (trace == nullptr) return;
  auto& t = *trace;
  const uint64_t i = t.next.fetch_add(1, std::memory_order_relaxed);
  RouteOpTrace& e = t.entries[i % kRouteTraceCap];
  e.seq = i;
  e.route = route;
  e.op = op;
  const RouteProjection* projection =
      st != nullptr ? st->projection.get() : nullptr;
  e.generation = projection != nullptr ? projection->generation
                                       : (st ? st->generation : 0);
  e.cuckoo_n = projection != nullptr && projection->cuckoo != nullptr
                   ? projection->cuckoo->NumEntries()
                   : 0;
  e.locator_n = projection != nullptr && projection->location != nullptr &&
                        projection->location->locator != nullptr
                    ? projection->location->locator->size()
                    : 0;
  e.file_number = file_number;
  e.extra = extra;
}
std::string DumpRouteTrace(uint64_t route) {
  RouteTraceState* trace = RouteTrace();
  if (trace == nullptr) return "trace-disabled";
  auto& t = *trace;
  const uint64_t end = t.next.load(std::memory_order_relaxed);
  const uint64_t begin = end > kRouteTraceCap ? end - kRouteTraceCap : 0;
  std::string out;
  uint64_t shown = 0;
  for (uint64_t i = begin; i < end; i++) {
    const RouteOpTrace& e = t.entries[i % kRouteTraceCap];
    if (e.route != route) continue;
    if (shown++ > 0) out += " |";
    out += " " + std::to_string(e.seq) + ":" + (e.op != nullptr ? e.op : "?") +
           " gen=" + std::to_string(e.generation) +
           " ck=" + std::to_string(e.cuckoo_n) +
           " loc=" + std::to_string(e.locator_n) +
           " f=" + std::to_string(e.file_number) +
           " x=" + std::to_string(e.extra);
  }
  return out.empty() ? "no-route-events" : out;
}

std::string DebugMissDump(EpochEngine* engine, SuperVersion* sv,
                          const Slice& key) {
  if (engine == nullptr || sv == nullptr) return "no-engine";
  std::string out;
  const EpochSnapshot* snap = sv->epoch_snapshot.get();
  if (snap == nullptr) return "no-snapshot";
  const uint64_t route =
      engine->partition_map().AssignStableRoute(key);
  out += "route=" + std::to_string(route);
  const EpochSnapshot::RouteReadView& rv = snap->read_view(route);
  out += " present=" + std::to_string(rv.route_present);
  out += " fast=" + std::to_string(rv.point_fast_path);
  out += " trust=" + std::to_string(static_cast<int>(rv.trust));
  out += " loc_complete=" + std::to_string(rv.location_complete);
  out += " range_complete=" + std::to_string(rv.range_complete);
  out += " frag=" + std::to_string(rv.has_range_fragments);
  if (rv.cuckoo != nullptr) {
    SlabLookupKeyScratch scratch;
    const Slice slab = scratch.Make(engine->column_family()->GetID(), key);
    const SlabKeyHash h = SlabHash(slab, engine->options().slab_hash_seed);
    uint64_t b1 = 0;
    uint64_t b2 = 0;
    rv.cuckoo->CandidateBuckets(h, &b1, &b2);
    const HandleProbe probe = rv.cuckoo->ProbeHandle(h, b1, b2);
    out += " cuckoo_kind=" + std::to_string(static_cast<int>(probe.kind));
    out += " cuckoo_handle=" + std::to_string(probe.handle);
    out += " cuckoo_n=" + std::to_string(rv.cuckoo->NumEntries());
    if (probe.handle != kHandleNull && rv.locator != nullptr &&
        probe.handle <= rv.locator->size()) {
      const HandleLocatorEntry& loc = rv.locator->Get(probe.handle);
      out += " loc_state=" + std::to_string(static_cast<int>(loc.state));
      out += " loc_file=" + std::to_string(loc.file_number);
    }
  } else {
    out += " cuckoo=null";
  }
  if (rv.locator != nullptr) {
    out += " locator_n=" + std::to_string(rv.locator->size());
  }
  const auto& bottoms = snap->BottomFiles(route);
  out += " bottom_n=" + std::to_string(bottoms.size());
  for (const SstRef& ref : bottoms) {
    out += " b:" + std::to_string(ref.file_number) + "(l" +
           std::to_string(ref.logical_level) + ",p" +
           std::to_string(ref.logical_partition) + ")";
  }
  const Comparator* ucmp = engine->column_family()->user_comparator();
  for (uint32_t level = 0; level < snap->num_levels(); level++) {
    const uint64_t part = snap->PathPartition(route, level);
    const auto& files = snap->PartitionFiles(level, part);
    out += " L" + std::to_string(level) + "/P" + std::to_string(part) + "=" +
           std::to_string(files.size());
    for (const SstRef& ref : files) {
      out += ":" + std::to_string(ref.file_number);
    }
  }
  VersionStorageInfo* vstorage =
      sv->current != nullptr ? sv->current->storage_info() : nullptr;
  if (vstorage != nullptr) {
    for (int lvl = 0; lvl < vstorage->num_levels(); ++lvl) {
      for (FileMetaData* f : vstorage->LevelFiles(lvl)) {
        if (f == nullptr) continue;
        const Slice smallest = ExtractUserKey(f->smallest.Encode());
        const Slice largest = ExtractUserKey(f->largest.Encode());
        if (ucmp->Compare(key, smallest) < 0 ||
            ucmp->Compare(key, largest) > 0) {
          continue;
        }
        out += " live=" + std::to_string(f->fd.GetNumber()) + "(nl" +
               std::to_string(lvl) + ",el" +
               std::to_string(f->epoch_logical_level) + ",ep" +
               std::to_string(f->epoch_logical_partition) + ",epo" +
               std::to_string(f->epoch_number) + ",seq" +
               std::to_string(f->fd.smallest_seqno) + "-" +
               std::to_string(f->fd.largest_seqno) + ")";
      }
    }
  }
  out += " trace:" + DumpRouteTrace(route);
  return out;
}

std::string EpochEngine::DebugKeyState(SuperVersion* sv, const Slice& key) {
  std::string out = DebugMissDump(this, sv, key);
  if (sv == nullptr || sv->current == nullptr) return out;
  const uint64_t dbg_route = partition_map_.AssignStableRoute(key);
  uint16_t dbg_fp = 0;
  uint16_t dbg_aux = 0;
  {
    SlabLookupKeyScratch scratch;
    const Slice slab = scratch.Make(cfd_->GetID(), key);
    const SlabKeyHash h = SlabHash(slab, options_.slab_hash_seed);
    dbg_fp = HandleFingerprint(h.high64);
    dbg_aux = HandleAuxBits(h.high64);
    char buf[64];
    snprintf(buf, sizeof(buf), " id=%04x/%04x key=", dbg_fp, dbg_aux);
    out += buf;
    out += key.ToString(true);
  }
  {
    VersionStorageInfo* vstorage = sv->current->storage_info();
    for (int lvl = 0; lvl < vstorage->num_levels(); ++lvl) {
      for (FileMetaData* f : vstorage->LevelFiles(lvl)) {
        if (f == nullptr) continue;
        std::shared_ptr<const TableProperties> props;
        Status ps = sv->current->GetTableProperties(&props, f);
        if (!ps.ok() || props == nullptr) continue;
        const auto pit =
            props->user_collected_properties.find(kRouteSideBlockPropertyName);
        if (pit == props->user_collected_properties.end()) {
          out += " sb:f" + std::to_string(f->fd.GetNumber()) + "/none";
          continue;
        }
        std::vector<RouteSideSection> sections;
        ps = DecodeRouteSideBlock(Slice(pit->second), cfd_->GetID(),
                                  f->fd.GetNumber(), *cfd_->user_comparator(),
                                  &sections);
        if (!ps.ok()) {
          out += " sb:f" + std::to_string(f->fd.GetNumber()) + "/err";
          continue;
        }
        std::string kinds;
        bool found = false;
        for (const auto& section : sections) {
          if (section.route != dbg_route) continue;
          if (section.kind == kRouteSidePoint5B) {
            kinds += "P" + std::to_string(section.points.size());
            for (const auto& rec : section.points) {
              if (rec.fingerprint == dbg_fp && rec.aux == dbg_aux) {
                out += " sb:f" + std::to_string(f->fd.GetNumber()) + "/h" +
                       std::to_string(DecodeHandleCode(rec.handle_code));
                found = true;
              }
            }
          } else if (section.kind == kRouteSideRangeFragment) {
            kinds += "R" + std::to_string(section.ranges.size());
          } else if (section.kind == kRouteSideDirtyIdentity) {
            kinds += "D" + std::to_string(section.dirty.size());
            for (const auto& rec : section.dirty) {
              if (rec.fingerprint == dbg_fp && rec.aux == dbg_aux) {
                out += " sb:f" + std::to_string(f->fd.GetNumber()) + "/dirty";
                found = true;
              }
            }
          }
        }
        if (!found) {
          out += " sb:f" + std::to_string(f->fd.GetNumber()) + "/-" + kinds;
        }
      }
    }
  }
  {
    const EpochSnapshot* snap = sv->epoch_snapshot.get();
    if (snap != nullptr) {
      const uint64_t route = partition_map_.AssignStableRoute(key);
      const EpochSnapshot::RouteReadView& rv = snap->read_view(route);
      if (rv.locator != nullptr) {
        out += " locator:";
        for (Handle h = 1; h <= rv.locator->size(); ++h) {
          const HandleLocatorEntry& loc = rv.locator->Get(h);
          out += " h" + std::to_string(h) + "->" +
                 (loc.state == HandleLocatorState::kFile
                      ? std::to_string(loc.file_number)
                      : (loc.state == HandleLocatorState::kRetired ? "ret"
                                                                   : "inv"));
        }
      }
    }
  }
  VersionStorageInfo* vstorage = sv->current->storage_info();
  const InternalKeyComparator& icmp = cfd_->internal_comparator();
  const Comparator* ucmp = cfd_->user_comparator();
  Arena arena;
  ReadOptions ro;
  ro.total_order_seek = true;
  ro.fill_cache = false;
  const LookupKey lkey(key, kMaxSequenceNumber);
  for (int lvl = 0; lvl < vstorage->num_levels(); ++lvl) {
    for (FileMetaData* f : vstorage->LevelFiles(lvl)) {
      if (f == nullptr) continue;
      const Slice smallest = ExtractUserKey(f->smallest.Encode());
      const Slice largest = ExtractUserKey(f->largest.Encode());
      if (ucmp->Compare(key, smallest) < 0 || ucmp->Compare(key, largest) > 0) {
        continue;
      }
      ScopedArenaIterator it(cfd_->table_cache()->NewIterator(
          ro, db_->file_options_for_compaction_, icmp, *f, nullptr, nullptr,
          nullptr, nullptr, TableReaderCaller::kUserIterator, &arena, false, 0,
          0, nullptr, nullptr, false));
      it->Seek(lkey.internal_key());
      while (it->Valid() &&
             ucmp->Compare(ExtractUserKey(it->key()), key) == 0) {
        ParsedInternalKey parsed;
        if (ParseInternalKey(it->key(), &parsed, false).ok()) {
          out += " ver:f" + std::to_string(f->fd.GetNumber()) + "/l" +
                 std::to_string(lvl) + "/el" +
                 std::to_string(f->epoch_logical_level) + "/ep" +
                 std::to_string(f->epoch_logical_partition) + "/seq" +
                 std::to_string(parsed.sequence) + "/t" +
                 std::to_string(static_cast<int>(parsed.type)) + "/val=" +
                 it->value().ToString(true);
        }
        it->Next();
      }
    }
  }
  return out;
}

// ---------------------------------------------------------------------
// EpochFlushContext
// ---------------------------------------------------------------------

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
  std::shared_ptr<const EpochSnapshot> pinned_base;
  if (auto published = engine->current_snapshot(); published != nullptr) {
    delta->metadata_patch->base_record_seq = published->record_seq();
    pinned_base = published;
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
  std::map<uint64_t, std::vector<RouteTombstone>> route_tombs;
  for (const auto& raw : raw_tombs) {
    // GaussDB no-cross-table contract: same route key on both endpoints (or
    // the packed whole-relation shape [P, P+1)) clips to exactly one route.
    // Ordered routers keep the boundary clipping; table-hash routers have no
    // key-range boundaries and keep the real endpoints. The generic span loop
    // below remains the fallback for non-GaussDB routers, unbounded tombstones
    // and genuine contract violations (for example whole-database ranges).
    // docs/epoch_gaussdb_single_table_read_design.md section 5 (O3).
    if (!raw.start.empty() && !raw.end.empty()) {
      uint64_t single_route = 0;
      if (map_copy.SingleRouteRange(Slice(raw.start), Slice(raw.end),
                                    &single_route)) {
        RouteTombstone tomb;
        if (map_copy.mode() == PathAssignmentMode::kOrderedPrefix) {
          const KeyRange& kr = map_copy.BottomRange(single_route);
          const std::string start_route =
              map_copy.RouteKeyFor(Slice(raw.start)).ToString();
          const std::string end_route =
              map_copy.RouteKeyFor(Slice(raw.end)).ToString();
          const bool left_open =
              kr.has_smallest &&
              Slice(start_route).compare(Slice(kr.smallest)) <= 0;
          const bool right_open =
              kr.has_largest &&
              Slice(end_route).compare(Slice(kr.largest_exclusive)) >= 0;
          if (!left_open) tomb.start = raw.start;
          if (!right_open) tomb.end = raw.end;
        } else {
          tomb.start = raw.start;
          tomb.end = raw.end;
        }
        tomb.seqno = raw.seq;
        route_tombs[single_route].push_back(std::move(tomb));
        continue;
      }
    }
    if (map_copy.route_assignment_overridden()) {
      // Table-hash fallback for a contract violation (cross-table range):
      // store the unclipped tombstone on every route. DeleteRange removes
      // every key in [begin,end) regardless of table, so this is correct.
      RouteTombstone tomb;
      if (!raw.start.empty()) tomb.start = raw.start;
      if (!raw.end.empty()) tomb.end = raw.end;
      tomb.seqno = raw.seq;
      for (uint64_t r = 0; r < route_count; ++r) {
        route_tombs[r].push_back(tomb);
      }
      continue;
    }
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
    const std::string start_route =
        raw.start.empty()
            ? std::string()
            : map_copy.RouteKeyFor(Slice(raw.start)).ToString();
    const std::string end_route =
        raw.end.empty()
            ? std::string()
            : map_copy.RouteKeyFor(Slice(raw.end)).ToString();
    for (uint64_t r = first; r < last; r++) {
      const KeyRange& kr = map_copy.BottomRange(r);
      // Same route-domain predicates as SplitRange: the tombstone ends at or
      // before the route start, or begins at or after the route end, so the
      // route carries no coverage.
      const bool route_not_reached =
          !raw.end.empty() && kr.has_smallest &&
          Slice(end_route).compare(Slice(kr.smallest)) <= 0;
      const bool route_already_passed =
          !raw.start.empty() && kr.has_largest &&
          Slice(start_route).compare(Slice(kr.largest_exclusive)) >= 0;
      if (route_not_reached || route_already_passed) continue;
      // A side stays open only when the tombstone really reaches the route
      // boundary (or is itself unbounded): the first route has no synthetic
      // lower bound to store, the last route no upper bound, and a finite
      // tombstone endpoint inside an open-ended route must be kept real.
      const bool left_open =
          raw.start.empty() ||
          (kr.has_smallest &&
           Slice(start_route).compare(Slice(kr.smallest)) <= 0);
      const bool right_open =
          raw.end.empty() ||
          (kr.has_largest &&
           Slice(end_route).compare(Slice(kr.largest_exclusive)) >= 0);
      RouteTombstone tomb;
      if (!left_open) tomb.start = raw.start;
      if (!right_open) tomb.end = raw.end;
      tomb.seqno = raw.seq;
      route_tombs[r].push_back(std::move(tomb));
    }
  }

  for (auto& item : route_tombs) {
    delta->route_tombstones[item.first] = std::move(item.second);
  }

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
  std::vector<std::string> lane_side(lane_count);
  // The route-side collectors publish their finalized sections here (P2a):
  // the flush delta is assembled from the same call, so it must not pay a
  // decode of the property it just encoded. A lane that publishes nothing
  // falls back to the encoded property below.
  std::vector<std::vector<RouteSideSection>> lane_sections(lane_count);
  std::vector<bool> lane_sections_ready(lane_count, false);
  if (engine->side_section_sink_ != nullptr) {
    for (uint64_t file_number : lane_files) {
      engine->side_section_sink_->Arm(file_number);
    }
  }
  Status multi = BuildTableMulti(
      engine->db_->dbname_, engine->db_->versions_.get(),
      engine->db_->immutable_db_options_, lane_opts, fopts, cfd->table_cache(),
      merged.get(), lane_files,
      [&](const ParsedInternalKey& ikey, const Slice&, bool /*is_range_del*/) {
        return static_cast<size_t>(map_copy.PathForRoute(
            map_copy.AssignStableRoute(ikey.user_key), 0));
      }, &lane_meta, &lane_props, &lane_side, existing_snapshots,
      0, job_snapshot, snapshot_checker, false, cfd->internal_stats(),
      nullptr, nullptr, SeqnoToTimeMapping(), Env::IO_HIGH);
  for (uint64_t p = 0; p < lane_count; ++p) {
    lane_sections_ready[p] = engine->side_section_sink_ != nullptr &&
                             engine->side_section_sink_->Take(
                                 lane_files[p], &lane_sections[p]);
  }
  if (!multi.ok()) return multi;
  for (uint64_t p = 0; p < lane_count; ++p) {
    auto& meta = lane_meta[p];
    if (meta.fd.GetFileSize() == 0) continue;
    std::string& side_bytes = lane_side[p];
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
    if (lane_sections_ready[p]) {
      delta->metadata_patch->side_blocks.emplace(
          output.file_number, std::move(lane_sections[p]));
    } else if (!side_bytes.empty()) {
      std::vector<RouteSideSection> sections;
      Status ds = DecodeRouteSideBlock(
          Slice(side_bytes), cfd->GetID(), output.file_number,
          *cfd->user_comparator(), &sections);
      if (!ds.ok()) return ds;
      delta->metadata_patch->side_blocks.emplace(output.file_number,
                                                 std::move(sections));
    }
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
    auto empty_iter = std::make_unique<VectorInternalIterator>(
        std::vector<std::pair<std::string, std::string>>{},
        &cfd->internal_comparator());
    Status bs = engine->BuildSstFromEntries(
        moptions, fopts, empty_iter.get(), std::move(range_its),
        /*write_range_tombstones=*/true, meta.fd.GetNumber(), &meta,
        existing_snapshots, job_snapshot, snapshot_checker,
        /*preserve_range_tombstones=*/true, nullptr,
        /*flush_output=*/true);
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
  if (pinned_base != nullptr) {
    auto& base_gen = delta->metadata_patch->base_route_epoch;
    auto note_route = [&](uint64_t route) {
      const RouteState* state = pinned_base->route_state(route);
      if (state != nullptr) {
        base_gen.emplace(route, state->rebase_generation);
      }
    };
    for (const auto& file_sections : delta->metadata_patch->side_blocks) {
      for (const auto& section : file_sections.second) {
        note_route(section.route);
      }
    }
    for (const auto& item : delta->route_tombstones) {
      note_route(item.first);
    }
  }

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
  // Keep the documented default semantics consistent across the route
  // manager and recovery budget calculation when callers leave C0 unset.
  if (options_.route_initial_capacity == 0) {
    options_.route_initial_capacity = 65536;
  }
  RouteCapacityEnv env;
  env.initial_capacity = options_.route_initial_capacity;
  env.growth_factor = options_.route_growth_factor;
  env.target_load_factor_pct = options_.route_target_load_factor_pct;
  // The route state manager shares the slab seed; rebuild/grow background
  // jobs dereference it (it must never be null once the engine exists).
  route_states_ = std::make_unique<RouteStateManager>(options_.slab_hash_seed,
                                                      std::move(env));
  // Side-block claim registry (file-level delta design G3-2): seals
  // per-file (fingerprint, handle) metadata at SST-build time. Installed on
  // the column family so every table build carries the collector; builders
  // read the factory vector live at build start. Bare-test engines without
  // a column family simply seal nothing (collectors are never created).
  SideBlockRegistryDeps sideblock_deps;
  sideblock_deps.partition_map = &partition_map_;
  sideblock_deps.user_comparator = cfd_ != nullptr ? cfd_->user_comparator() : nullptr;
  sideblock_deps.slab_hash_seed = options_.slab_hash_seed;
  sideblock_deps.snapshot_fn = [this]() { return current_snapshot(); };
  sideblock_registry_ =
      std::make_shared<EpochSideBlockRegistry>(std::move(sideblock_deps));
  if (cfd_ != nullptr) {
    // No uninstall at close: the factory is owned by the column family's
    // vector and dies with it, while the resolver is reference-counted
    // (collectors hold a share). Uninstalling from ~EpochEngine would touch
    // a possibly already-freed column family: an explicit DB::Close tears
    // down the VersionSet/column families before ~DBImpl runs the engine
    // destructor. Engine death implies no further builds in every flow, so
    // there is nothing to unregister.
    auto factory = std::make_unique<RouteSideBlockCollectorFactory>(
        sideblock_registry_);
    side_section_sink_ = std::make_shared<epoch::RouteSideSectionSink>();
    factory->SetSectionSink(side_section_sink_);
    cfd_->InstallTblPropCollectorFactory(std::move(factory));
  }
  // Every non-bottom output, including stage0, is indexed by the route's
  // single Handle-Locator projection. There is no auxiliary source window.
  // Provisional budget until Recover() computes the real Q from the route
  // count; no capacity token can exist before the first publication.
  const uint64_t provisional_q =
      options_.route_capacity_limit != 0
          ? options_.route_capacity_limit
          : std::numeric_limits<uint64_t>::max();
  capacity_ = CapacityCoordinator::Create(provisional_q);
  // Register the native install hook (docs/epoch_simple_unified_design.md
  // section 8): epoch deltas ride their VersionEdit and are applied by
  // ProcessManifestWrites with the MANIFEST writer slot held.
  if (db_ != nullptr && db_->versions_ != nullptr) {
    db_->versions_->SetEpochInstallHook(this);
  }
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
    std::shared_ptr<EpochSnapshot>* next_io,
    std::vector<RouteCapacityTransition>* transitions) {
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
    v = ApplyTaskDelta(task, *next, next.get(), transitions);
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
    // Committed route capacity tier, emitted inside the same VersionEdit that
    // publishes the new projections. A transition to a fresh token commits
    // that token's tier; a transition that retires a route without a
    // replacement (trust loss, eviction) commits the explicit "no resident
    // table" capacity 0. Nothing here re-derives capacity from the live key
    // population, so reopen reads back exactly the tier that was admitted at
    // publication time.
    for (const RouteCapacityTransition& transition : *transitions) {
      const uint64_t route = transition.route;
      const RouteState* published = next->route_state(route);
      const uint64_t generation = published != nullptr ? published->generation : 0;
      const uint64_t capacity =
          transition.new_token != nullptr ? transition.new_token->capacity() : 0;
      PersistRouteCapacityLocked(edit, route, capacity, generation);
    }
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
std::shared_ptr<const RouteState> MakeUntrustedRouteState(const RouteState& st) {
  auto untrusted_mut = std::make_shared<RouteState>(st);
  if (untrusted_mut->projection != nullptr) {
    auto projection = std::make_shared<RouteProjection>(*untrusted_mut->projection);
    projection->trust = RouteTrustState::kUntrusted;
    projection->cuckoo.reset();
    projection->overlay.reset();
    projection->dirty_buckets.reset();
    projection->capacity = 0;
    projection->generation = st.generation + 1;
    untrusted_mut->projection = std::move(projection);
  }
  untrusted_mut->cuckoo_token.reset();
  untrusted_mut->generation = st.generation + 1;
  untrusted_mut->rebase_generation = st.rebase_generation + 1;
  return std::move(untrusted_mut);
}

}  // namespace

Status EpochEngine::ApplyOneRouteResetDeltaLocked(
    RouteResetEpochDelta* delta,
    const std::shared_ptr<const EpochSnapshot>& base,
    std::shared_ptr<EpochSnapshot>* next_io,
    std::vector<RouteCapacityTransition>* transitions) {
  db_->mutex_.AssertHeld();
  if (base == nullptr) {
    return Status::Corruption("epoch route reset: missing base snapshot");
  }
  // Fence against the evolving batch view, never the commit base: a flush or
  // compaction delta earlier in this install batch may already have published
  // a newer image for this route. Cloning from `base` would silently discard
  // that publication when this reset commits its state.
  const EpochSnapshot* view =
      *next_io != nullptr ? next_io->get() : base.get();
  const RouteState* st = view->route_state(delta->route);
  if (st == nullptr || st->generation != delta->expected_generation) {
    return Status::Incomplete("epoch route reset: generation moved on");
  }
  if (*next_io == nullptr) {
    *next_io = base->Clone();
  }
  const std::shared_ptr<CapacityToken> old_token = st->cuckoo_token;
  (*next_io)->SetRouteState(delta->route, MakeUntrustedRouteState(*st));
  TraceRouteOp(delta->route, "reset", (*next_io)->route_state(delta->route), 0,
               0);
  if (delta->release_token) {
    transitions->push_back(
        RouteCapacityTransition{delta->route, old_token, nullptr});
  }
  return Status::OK();
}

Status EpochEngine::ApplyOneRebuildDeltaLocked(
    RebuildEpochDelta* delta,
    const std::shared_ptr<const EpochSnapshot>& base, VersionEdit* edit,
    std::shared_ptr<EpochSnapshot>* next_io,
    std::vector<RouteCapacityTransition>* transitions) {
  db_->mutex_.AssertHeld();
  if (base == nullptr || delta->projection == nullptr) {
    return Status::Corruption("epoch rebuild: missing candidate or base");
  }
  // A racing publication moved the route on after the candidate was built:
  // never overwrite it (docs 统一套件重建接口 step 4). The fence must observe
  // the evolving batch view: a flush delta earlier in this same install batch
  // already bumped this route's generation, and its records may exist only in
  // the not-yet-committed flush output, so the rebuild candidate (sealed
  // before that flush) cannot replace the route image.
  const EpochSnapshot* view =
      *next_io != nullptr ? next_io->get() : base.get();
  const RouteState* st = view->route_state(delta->route);
  if (st == nullptr || st->generation != delta->expected_generation) {
    return Status::Incomplete("epoch rebuild: generation moved on");
  }
  if (*next_io == nullptr) {
    *next_io = base->Clone();
  }
  auto updated = std::make_shared<RouteState>(*st);
  updated->projection = delta->projection;
  updated->cuckoo_token = delta->reservation;
  updated->generation = st->generation + 1;
  updated->rebase_generation = st->rebase_generation + 1;
  transitions->push_back(
      RouteCapacityTransition{delta->route, st->cuckoo_token, delta->reservation});
  PersistRouteCapacityLocked(edit, delta->route,
                             delta->reservation != nullptr
                                 ? delta->reservation->capacity()
                                 : delta->build_capacity,
                             updated->generation);
  (*next_io)->SetRouteState(delta->route, std::move(updated));
  TraceRouteOp(delta->route, "rebuild", (*next_io)->route_state(delta->route),
               0, 0);
  return Status::OK();
}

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
  install_batch_transitions_.clear();
  install_batch_retry_flush_ = false;
  install_batch_cow_ = CowSnapshotStats();
  install_batch_next_.reset();
  install_batch_rebuild_.reset();

  const auto hook_pre_start = std::chrono::steady_clock::now();
  std::shared_ptr<EpochSnapshot> mutable_next;
  // Routes whose candidate state was created inside this batch: their
  // projections are invisible to readers and may be mutated in place by the
  // later deltas of the same batch.
  std::unordered_set<uint64_t> batch_private_routes;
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
              derived_facts, flush_delta, *base, &mutable_next,
              &install_batch_transitions_, &batch_private_routes);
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
        case EpochDeltaKind::kRouteReset: {
          Status rs = ApplyOneRouteResetDeltaLocked(
              static_cast<RouteResetEpochDelta*>(delta.get()), base,
              &mutable_next, &install_batch_transitions_);
          if (!rs.ok()) {
            install_batch_retry_flush_ = batch_has_flush;
            last_hook_failure_swallowable_ = batch_has_flush;
            EpochInstallRolledBack();
            return rs;
          }
          break;
        }
        case EpochDeltaKind::kRebuild: {
          Status rs = ApplyOneRebuildDeltaLocked(
              static_cast<RebuildEpochDelta*>(delta.get()), base,
              derived_facts, &mutable_next, &install_batch_transitions_);
          if (!rs.ok()) {
            install_batch_retry_flush_ = batch_has_flush;
            last_hook_failure_swallowable_ = batch_has_flush;
            EpochInstallRolledBack();
            return rs;
          }
          install_batch_rebuild_ =
              std::static_pointer_cast<RebuildEpochDelta>(delta);
          break;
        }
        case EpochDeltaKind::kCompaction: {
          auto* comp_delta = static_cast<CompactionEpochDelta*>(delta.get());
          Status cs = ApplyOneCompactionDeltaLocked(
              comp_delta, base, derived_facts, &mutable_next,
              &install_batch_transitions_);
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
  // The batch's VersionEdits are durable: capacity transfers and staged tiers
  // become committed truth, pending-output guards turn inert.
  ApplyCapacityTransitions(install_batch_transitions_);
  CommitStagedRouteCapacities();
  if (install_batch_rebuild_ != nullptr) {
    // The build reservation became the route's resident token; the staged
    // delta no longer owns it.
    install_batch_rebuild_->reservation.reset();
    install_batch_rebuild_.reset();
  }
  if (!install_batch_tasks_.empty()) {
    if (sideblock_registry_ != nullptr) {
      // Consume the output-exclusive claims only after the projection is
      // published: until then they stay outstanding so no concurrent build
      // can re-claim a handle named by an uninstalled side block. Trust-loss
      // routes keep their claims reserved: their live output side blocks
      // still name those handles until the route is rebuilt.
      for (CompactionTask* task : install_batch_tasks_) {
        if (task->metadata_patch == nullptr) continue;
        std::map<uint64_t, std::vector<uint64_t>> claims_by_route;
        for (const auto& output : task->metadata_patch->side_blocks) {
          std::set<uint64_t> routes;
          for (const auto& section : output.second) {
            if (section.kind != kRouteSidePoint5B || section.points.empty()) {
              continue;
            }
            if (task->metadata_patch->trust_loss_routes.count(section.route) !=
                0) {
              continue;
            }
            if (task->sink_routes.count(section.route) != 0) continue;
            routes.insert(section.route);
          }
          for (uint64_t route : routes) {
            claims_by_route[route].push_back(output.first);
          }
        }
        for (auto& item : claims_by_route) {
          // Stage rather than consume: the outputs are not yet visible in the
          // published locator (AppendVersion happens after this commit step),
          // so the reservations must keep protecting the handles until the
          // next install batch can prove them published.
          DeferClaimConsumption(item.first, item.second);
        }
      }
    }
    for (CompactionTask* task : install_batch_tasks_) {
      RecordInstalledTaskMetrics(*task);
      for (uint64_t route : task->sink_routes) {
        const RouteState* state =
            install_batch_next_ != nullptr ? install_batch_next_->route_state(route)
                                           : nullptr;
        if (state == nullptr || state->projection == nullptr ||
            !state->projection->point_fast_path()) {
          continue;
        }
        const uint64_t markers = state->projection->cuckoo->MarkerSlots();
        if (markers == 0 || state->projection->capacity == 0) continue;
        ShrinkHint hint;
        hint.route = route;
        hint.post_sink_generation = state->generation;
        hint.current_capacity = state->projection->capacity;
        std::lock_guard<std::mutex> capacity_lock(capacity_mu_);
        shrink_hints_[route] = hint;
      }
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
  install_batch_transitions_.clear();
  install_batch_retry_flush_ = false;
  install_batch_recovering_ = false;
  cmetrics_.install_commit_ns.fetch_add(
      static_cast<uint64_t>(
          std::chrono::duration_cast<std::chrono::nanoseconds>(
              std::chrono::steady_clock::now() - commit_start)
              .count()),
      std::memory_order_relaxed);
  NotifyCompaction();
  NotifyCapacityMonitor();
}

void EpochEngine::EpochInstallRolledBack() {
  db_->mutex_.AssertHeld();
  ClearStagedRouteCapacities();
  if (!install_batch_flush_outputs_.empty()) {
    DeleteAbandonedFiles(install_batch_flush_outputs_);
  }
  for (auto& guard : install_batch_flush_guards_) {
    if (guard != nullptr) {
      db_->ReleaseFileNumberFromPendingOutputs(guard->marker);
    }
  }
  install_batch_active_ = false;
  install_batch_next_.reset();
  install_batch_rebuild_.reset();
  install_batch_flush_outputs_.clear();
  install_batch_flush_guards_.clear();
  install_batch_tasks_.clear();
  install_batch_transitions_.clear();
  install_batch_retry_flush_ = false;
  install_batch_recovering_ = false;
  // The retry request is queued by FlushBatchOutcomeLocked once MemTableList
  // (or the LogAndApply cleanup callback) restored the memtables; at this
  // point they are still marked in-progress and the request would be dropped.
  NotifyCompaction();
  NotifyCapacityMonitor();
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
    std::shared_ptr<EpochSnapshot>* next_io,
    std::vector<RouteCapacityTransition>* transitions,
    std::unordered_set<uint64_t>* batch_private_routes) {
  // All output file numbers were reserved by PrepareFlushLocked while the DB
  // mutex was held; this publication step only consumes immutable metadata.
  (void)transitions;  // projection publication does not swap token state
  const bool record_flush_metrics = !in_recovery_install_;
    if (delta->metadata_patch == nullptr) {
    return Status::Corruption("epoch flush: missing metadata patch");
  }
  if (delta->metadata_patch->base_record_seq > current.record_seq()) {
    if (record_flush_metrics) {
      metrics_.flush_abort_count.fetch_add(1, std::memory_order_relaxed);
    }
    return Status::Incomplete("epoch flush: patch from a future snapshot");
  }
  // The image-epoch fence also observes the evolving batch view: a rebuild
  // or reset delta earlier in this same install batch bumped
  // rebase_generation for its route, and this patch was sealed against the
  // pre-rebuild locator image, so it must not be composed on top of it.
  const EpochSnapshot* view =
      *next_io != nullptr ? next_io->get() : &current;
  std::set<uint64_t> stale_routes;
  for (const auto& item : delta->metadata_patch->base_route_epoch) {
    const RouteState* state = view->route_state(item.first);
    if (state == nullptr) continue;
    if (state->rebase_generation != item.second) {
      // A wholesale rebuild (trust-loss reset / eviction / recovery install)
      // replaced the route image after this patch was sealed. Ordinary
      // publications (other flushes) do not bump the whole-image epoch, so
      // they no longer invalidate this delta (docs 7.5.7).
      stale_routes.insert(item.first);
    }
  }
  if (!stale_routes.empty()) {
    if (record_flush_metrics) {
      metrics_.flush_abort_count.fetch_add(1, std::memory_order_relaxed);
      metrics_.flush_abort_stale_image.fetch_add(1,
                                                 std::memory_order_relaxed);
    }
    return Status::Incomplete(
        "epoch flush: route image rebuilt before publication");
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
          view->newest_flush_sequence()) {
    if (record_flush_metrics) {
      metrics_.flush_abort_count.fetch_add(1, std::memory_order_relaxed);
    }
    return Status::Incomplete("epoch flush: stale logical sequence");
  }

  // Everything below publishes immutable metadata into the batch-local `next`
  // snapshot: snapshot clone, per-route projection/index rebuilds, capacity
  // reservations, SST facts, range evidence and claim staging. Like the
  // compaction task apply, it runs with the DB mutex released; the MANIFEST
  // writer slot keeps the commit base stable and installs stay serialized, so
  // no other thread mutates the batch view. Foreground writers must not wait
  // for index maintenance.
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

  // Install worker-produced projection deltas without reopening SSTs.
  //
  // Per-route maintenance is pure CPU against immutable inputs, and the
  // routes of one delta are independent, so the builds run on the helper
  // pool. A route that appears in more than one file of this delta keeps its
  // file order: its builds form one chain executed by a single worker, which
  // reproduces the sequential composition exactly. Capacity admission,
  // capacity persistence and state publication stay on this install thread in
  // the original order.
  struct FlushBuildStep {
    uint64_t route = 0;
    uint64_t file_number = 0;
    RouteProjectionInput input;
    const RouteState* base_state = nullptr;
    std::shared_ptr<const RouteProjection> projection;
    Status status;
    bool wholesale_build = true;
  };
  std::vector<FlushBuildStep> steps;
  std::vector<uint64_t> routes;
  std::map<uint64_t, std::vector<size_t>> steps_by_route;
  for (const auto& item : delta->metadata_patch->side_blocks) {
    if (item.second.empty()) continue;
    std::map<uint64_t, std::vector<RouteSideSection>> by_route;
    for (const auto& section : item.second) {
      by_route[section.route].push_back(section);
    }
    for (auto& route_sections : by_route) {
      FlushBuildStep step;
      step.route = route_sections.first;
      step.file_number = item.first;
      step.base_state = next->route_state(step.route);
      step.input.route = step.route;
      step.input.file_number = item.first;
      step.input.order = current.record_seq() + 1;
      step.input.side_sections = std::move(route_sections.second);
      auto route_it = steps_by_route.find(step.route);
      if (route_it == steps_by_route.end()) {
        route_it = steps_by_route.emplace(step.route,
                                          std::vector<size_t>()).first;
        routes.push_back(step.route);
      }
      route_it->second.push_back(steps.size());
      steps.push_back(std::move(step));
    }
  }

  auto build_route_chain = [&](size_t route_index) {
    const uint64_t route = routes[route_index];
    const RouteState* base_state = nullptr;
    std::shared_ptr<const RouteProjection> prev_projection;
    uint64_t prev_generation = 0;
    bool first_step = true;
    // Reusing the base core in place is only legal while the base state is
    // private to this install batch: the first delta touching a route clones
    // (or builds fresh), later deltas of the batch mutate that private core.
    bool reuse_core = false;
    for (size_t step_index : steps_by_route[route]) {
      FlushBuildStep& step = steps[step_index];
      if (first_step) {
        base_state = step.base_state;
        prev_projection =
            base_state != nullptr ? base_state->projection : nullptr;
        prev_generation = base_state != nullptr ? base_state->generation : 0;
        reuse_core = base_state != nullptr && batch_private_routes != nullptr &&
                     batch_private_routes->count(route) != 0;
        first_step = false;
      } else {
        // Later files of the same route compose on a projection this chain
        // just built, which is private by construction.
        reuse_core = true;
      }
      step.input.generation = prev_generation + 1;
      // First table of a route: the target tier is the configured C0, never a
      // value re-estimated from this flush's own key count. A route that
      // already owns a resident tier keeps it (the flush only appends to the
      // existing generation); a route whose tier was retired (evicted /
      // fully untrusted, capacity 0) starts again at C0 exactly like a
      // brand-new route (docs "Reopen" and "统一套件重建接口": capacity is
      // committed metadata, never derived from live key counts).
      step.input.capacity =
          prev_projection != nullptr && prev_projection->capacity != 0
              ? prev_projection->capacity
              : (route_states_->env().initial_capacity == 0
                     ? 65536
                     : route_states_->env().initial_capacity);
      const bool have_base_location =
          prev_projection != nullptr && prev_projection->location != nullptr &&
          prev_projection->location->locator != nullptr &&
          prev_projection->location->refs != nullptr;
      if (have_base_location) {
        // Flush deltas that carry only resolvable point evidence publish
        // through the route overlay (no Cuckoo core clone). Dirty identities
        // and overlays that reached the materialize threshold fold the
        // pending entries back into the core first; the delta builder then
        // composes on a materialized (overlay-free) base.
        size_t point_count = 0;
        bool has_dirty = false;
        for (const auto& section : step.input.side_sections) {
          if (section.kind == kRouteSidePoint5B) {
            point_count += section.points.size();
          } else if (section.kind == kRouteSideDirtyIdentity) {
            has_dirty = true;
          }
        }
        // A single delta larger than the whole overlay budget is published
        // through the delta builder: one core clone is amortized over many
        // entries, and the overlay never exceeds its bound.
        const bool overlay_eligible =
            prev_projection->cuckoo != nullptr && !has_dirty &&
            prev_projection->capacity >= kRouteOverlayMinCapacity &&
            point_count <= kRouteOverlayMaterializeEntries;
        if (overlay_eligible) {
          const uint64_t pending = prev_projection->overlay != nullptr
                                       ? prev_projection->overlay->size()
                                       : 0;
          if (pending + point_count > kRouteOverlayMaterializeEntries) {
            std::shared_ptr<const RouteProjection> materialized;
            step.status = MaterializeRouteOverlay(
                *prev_projection, reuse_core, step.input.generation,
                &materialized);
            if (step.status.ok()) {
              reuse_core = true;
              prev_projection = materialized;
              step.status = AppendRouteOverlay(
                  *materialized, step.input, cfd_->user_comparator(),
                  step.input.generation, &step.projection);
            }
          } else {
            step.status = AppendRouteOverlay(
                *prev_projection, step.input, cfd_->user_comparator(),
                step.input.generation, &step.projection);
          }
          if (step.status.ok()) {
          }
          step.wholesale_build = false;
        } else {
          if (prev_projection->overlay != nullptr) {
            std::shared_ptr<const RouteProjection> materialized;
            step.status = MaterializeRouteOverlay(
                *prev_projection, reuse_core, step.input.generation,
                &materialized);
            if (step.status.ok()) {
              reuse_core = true;
              prev_projection = materialized;
            }
          }
          if (step.status.ok()) {
            DeltaRouteProjectionBuilder builder(
                options_.slab_hash_seed, cfd_->user_comparator(),
                prev_projection, step.input.generation, reuse_core);
            step.status = builder.Build({step.input}, &step.projection);
          }
          step.wholesale_build = false;
        }
      } else {
        FreshRouteProjectionBuilder builder(options_.slab_hash_seed,
                                            cfd_->user_comparator());
        step.status = builder.Build({step.input}, &step.projection);
        step.wholesale_build = true;
      }
      if (!step.status.ok()) {
        break;
      }
      prev_projection = step.projection;
      prev_generation = step.projection->generation;
    }
  };

  // Route chains are independent: build them with spare pool threads while
  // this thread (the one holding the install slot) does its share.
  ParallelForRoutes(routes.size(), build_route_chain);

  for (FlushBuildStep& step : steps) {
    if (!step.status.ok()) {
      if (record_flush_metrics) {
        metrics_.flush_abort_count.fetch_add(1, std::memory_order_relaxed);
      }
      return step.status;
    }
    const RouteState* apply_base = next->route_state(step.route);
    auto updated = apply_base != nullptr
                       ? std::make_shared<RouteState>(*apply_base)
                       : std::make_shared<RouteState>();
    if (step.wholesale_build) {
      updated->rebase_generation =
          (apply_base != nullptr ? apply_base->rebase_generation : 0) + 1;
    }
    if (updated->cuckoo_token == nullptr && step.projection->capacity != 0) {
      std::shared_ptr<CapacityToken> token;
      if (capacity_ != nullptr) {
        token = capacity_->TryReserveBuild(step.route,
                                            step.projection->capacity,
                                            /*proactive_build=*/false);
        if (token == nullptr) {
          if (record_flush_metrics) {
            metrics_.flush_abort_count.fetch_add(1,
                                                 std::memory_order_relaxed);
          }
          return Status::Busy("epoch flush: capacity admission failed");
        }
      } else {
        token =
            CapacityToken::MakeUnmanaged(step.route, step.projection->capacity);
      }
      updated->cuckoo_token = token;
      transitions->push_back(
          RouteCapacityTransition{step.route, nullptr, token});
      // The first resident table of this route commits its tier in the same
      // VersionEdit that carries the flush's file facts (docs "Reopen").
      // Staged until that edit is durable; see
      // FinalizeFlushBatchLocked/CompleteFlushBatchLocked.
      PersistRouteCapacityLocked(edit, step.route, token->capacity(),
                                 updated->generation);
    }
    updated->projection = std::move(step.projection);
    updated->generation = updated->projection->generation;
    next->SetRouteState(
        step.route, std::shared_ptr<const RouteState>(std::move(updated)));
    if (batch_private_routes != nullptr) {
      batch_private_routes->insert(step.route);
    }
    TraceRouteOp(step.route, "flush", next->route_state(step.route),
                 step.file_number, 0);
  }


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
    // Side-block publication is file-level. Build the claim-consumption set
    // directly from the sealed route directory.
    const auto route_apply_start = std::chrono::steady_clock::now();
    std::map<uint64_t, std::vector<uint64_t>> sources_by_route;
    {
      for (const auto& file_sections : delta->metadata_patch->side_blocks) {
        std::set<uint64_t> file_routes;
        for (const auto& section : file_sections.second) {
          file_routes.insert(section.route);
        }
        for (const uint64_t route : file_routes) {
          sources_by_route[route].push_back(file_sections.first);
        }
      }
    }
    for (auto& item : sources_by_route) {
      const uint64_t route = item.first;
      // The side-block projection is the complete flush enter publication.
      // Once installed, do not run a second key->handle allocator or emit
      // a runtime Manifest record.  Claims are consumed here because this
      // route's file facts have been committed into the projection.
      const RouteState* projected = next->route_state(route);
      if (projected != nullptr && projected->projection != nullptr) {
        if (sideblock_registry_ != nullptr) {
          // Stage rather than consume: the handle becomes recyclable only
          // after this batch's Version (and its locator entry) is current.
          DeferClaimConsumption(route, item.second);
        }
        continue;
      }
      return Status::Corruption(
          "epoch flush: route lacks projection side-block evidence");
    }
    // Range evidence is independent of point-source publication.  A flush
    // may contain both point records and a range tombstone for the same
    // route; in that case the tombstone fragments must be appended to the
    // projection built above in this same atomic publication.  Only the
    // physical tombstone SST is the persistent source; this projection is
    // the route-local evidence plane used by the read fast path.
    for (auto& item : delta->route_tombstones) {
      const uint64_t route = item.first;
      if (next->route_state(route) != nullptr &&
          next->route_state(route)->projection != nullptr) {
        // Range tombstones are evidence-plane state.  Install the clipped
        // fragments into the route projection in the same publication as the
        // tombstone SST; the SST remains the physical source of truth.
        const RouteState* base = next->route_state(route);
        auto updated = std::make_shared<RouteState>(*base);
        auto projection = std::make_shared<RouteProjection>(*base->projection);
        auto range = projection->range != nullptr
                         ? std::make_shared<RouteRangeEvidence>(*projection->range)
                         : std::make_shared<RouteRangeEvidence>();
        for (const auto& tomb : item.second) {
          range->fragments.push_back(RouteRangeEvidence::Fragment{
              RouteTombstoneShape(tomb), tomb.start, tomb.end, tomb.seqno});
        }
        projection->range = std::move(range);
        projection->generation = base->generation + 1;
        updated->generation = projection->generation;
        updated->projection = std::move(projection);
        next->SetRouteState(route,
                            std::shared_ptr<const RouteState>(std::move(updated)));
        continue;
      }
      // A range-only flush can touch a route before its point projection is
      // installed (the point and tombstone lanes are published together).
      // Do not manufacture an Untrusted/null-Cuckoo state here: an empty
      // point image is fully authoritative for this route until a point lane
      // is merged below.  Untrusted is reserved for actual evidence loss.
      auto projection = std::make_shared<RouteProjection>();
      projection->cuckoo = std::make_shared<const RouteHandleIndex>(
          options_.slab_hash_seed, 1);
      projection->capacity = 1;
      projection->trust = RouteTrustState::kAvailable;
      projection->range = std::make_shared<RouteRangeEvidence>();
      auto range = std::make_shared<RouteRangeEvidence>();
      for (const auto& tomb : item.second) {
        range->fragments.push_back(RouteRangeEvidence::Fragment{
            RouteTombstoneShape(tomb), tomb.start, tomb.end, tomb.seqno});
      }
      projection->range = std::move(range);
      auto location = std::make_shared<RouteLocationPlane>();
      location->locator = std::make_shared<LocatorDirectory>();
      location->refs = std::make_shared<HandleRefTable>();
      projection->location = std::move(location);
      projection->generation = 1;
      auto created = std::make_shared<RouteState>();
      created->rebase_generation = 1;
      created->projection = std::move(projection);
      created->generation = 1;
      next->SetRouteState(
          route, std::shared_ptr<const RouteState>(std::move(created)));
    }
    if (record_flush_metrics) {
      metrics_.flush_route_apply_ns.fetch_add(
          static_cast<uint64_t>(
              std::chrono::duration_cast<std::chrono::nanoseconds>(
                  std::chrono::steady_clock::now() - route_apply_start)
                  .count()),
          std::memory_order_relaxed);
    }

    delta->route_tombstones.clear();
  if (delta->metadata_patch->newest_flush_sequence != 0) {
    next->set_newest_flush_sequence(std::max(
        next->newest_flush_sequence(),
        delta->metadata_patch->newest_flush_sequence));
  }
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
  // The WAL-recovery combined edit is persistent now (this runs after
  // LogAndApplyForRecovery), so recovery tracking ends here. The capacity
  // tiers staged by the recovery deltas were committed by the install hook in
  // the same VersionEdit that persisted them (docs "Reopen").
  in_recovery_install_ = false;
  return Status::OK();
}

void EpochEngine::DeleteAbandonedFiles(const std::vector<uint64_t>& files) {
  // Abandoned outputs never installed: their sealed claims (if any) must
  // not linger as outstanding reservations (the cursor stays monotonic, so
  // the only cost of a missed release would be namespace pressure).
  if (sideblock_registry_ != nullptr) {
    for (uint64_t fn : files) sideblock_registry_->ReleaseFile(fn);
  }
  for (uint64_t fn : files) {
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
    for (const auto& item : flush_delta->metadata_patch->base_route_epoch) {
      const RouteState* state = current->route_state(item.first);
      if (state == nullptr) continue;
      if (state->rebase_generation != item.second) {
        return abandon(Status::Incomplete(
            "epoch flush: route image rebuilt before publication"));
      }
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

void EpochEngine::CapacityThunk(void* arg) {
  auto* self = static_cast<EpochEngine*>(arg);
  self->RunCapacityPass();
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

void EpochEngine::MaybeScheduleCapacity() {
  if (!async_scheduling_.load(std::memory_order_acquire) || stop_compaction_) {
    return;
  }
  bool expected = false;
  if (capacity_scheduled_.compare_exchange_strong(
          expected, true, std::memory_order_acq_rel)) {
    ScheduleJob(&EpochEngine::CapacityThunk, this);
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
  MaybeScheduleCapacity();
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
    MaybeScheduleCapacity();
    NotifyCompaction();
  }
}

namespace {
void DebugTraceLive(size_t batch, size_t in_flight, size_t done,
                    size_t distinct_sources,
                    const std::shared_ptr<const EpochSnapshot>& snap) {
  if (std::getenv("EPOCH_LIVE_DEBUG") == nullptr) return;
  static std::atomic<uint64_t> ticks{0};
  if (ticks.fetch_add(1, std::memory_order_relaxed) % 8 != 0) return;
  size_t pool_free = 0;
  size_t pool_block = 0;
  size_t pool_misses = 0;
  size_t pool_released = 0;
  size_t pool_live = 0;
  size_t pool_peak_live = 0;
  size_t pool_hot = 0;
  size_t pool_cold = 0;
  size_t pool_madvised = 0;
  ChunkBlockPool::Stats(&pool_free, &pool_block, &pool_misses, &pool_released);
  ChunkBlockPool::LiveStats(&pool_live, &pool_peak_live);
  ChunkBlockPool::RetainedStats(&pool_hot, &pool_cold, &pool_madvised);
  std::vector<uint64_t> ids;
  EpochSnapshot::DebugSnapshotIds(&ids);
  std::fprintf(stderr,
               "EPOCH_IDS n=%zu first=%llu last=%llu ids=[",
               ids.size(),
               (unsigned long long)(ids.empty() ? 0 : ids.front()),
               (unsigned long long)(ids.empty() ? 0 : ids.back()));
  for (size_t i = 0; i < ids.size() && i < 12; ++i) {
    std::fprintf(stderr, "%llu,", (unsigned long long)ids[i]);
  }
  std::fprintf(stderr, "]\n");
  std::fprintf(stderr,
               "EPOCH_LIVE idx=%llu snaps=%llu srcs=%zu batch=%zu inflight=%zu "
               "done=%zu pool_live=%zu peak=%zu free=%zu(%zuMB) hot=%zu "
               "cold=%zu madvised=%zu misses=%zu\n",
               (unsigned long long)RouteHandleIndex::DebugLiveInstances(),
               (unsigned long long)EpochSnapshot::DebugLiveSnapshots(),
               distinct_sources, batch, in_flight, done, pool_live,
               pool_peak_live, pool_free, pool_free * pool_block / (1u << 20),
               pool_hot, pool_cold, pool_madvised, pool_misses);
  if (snap == nullptr) return;
  uint64_t entries = 0;
  uint64_t capacity = 0;
  uint64_t slots = 0;
  uint64_t markers = 0;
  uint64_t partial = 0;
  uint64_t untrusted = 0;
  uint64_t no_projection = 0;
  for (uint64_t route = 0; route < snap->route_count(); ++route) {
    const RouteState* st = snap->route_state(route);
    if (st == nullptr || st->projection == nullptr) {
      ++no_projection;
      continue;
    }
    const RouteProjection& p = *st->projection;
    if (p.trust == RouteTrustState::kPartiallyUntrusted) {
      ++partial;
    } else if (p.trust == RouteTrustState::kUntrusted) {
      ++untrusted;
    }
    entries += p.live_point_entries();
    capacity += p.capacity;
    if (p.cuckoo != nullptr) {
      markers += p.cuckoo->MarkerSlots();
      slots += p.cuckoo->SlotCount();
    }
  }
  uint64_t stage_files = 0;
  for (uint32_t level = 0; level < snap->num_levels(); ++level) {
    const uint64_t partitions = snap->PartitionCount(level);
    for (uint64_t partition = 0; partition < partitions; ++partition) {
      stage_files += snap->PartitionFiles(level, partition).size();
    }
  }
  std::fprintf(stderr,
               "EPOCH_ROUTES partial=%llu untrusted=%llu no_proj=%llu "
               "entries=%llu cap=%llu slots=%llu markers=%llu stage_files=%llu "
               "cap_per_route=%llu\n",
               (unsigned long long)partial, (unsigned long long)untrusted,
               (unsigned long long)no_projection,
               (unsigned long long)entries, (unsigned long long)capacity,
               (unsigned long long)slots, (unsigned long long)markers,
               (unsigned long long)stage_files,
               (unsigned long long)(snap->route_count() == 0
                                        ? 0
                                        : capacity / snap->route_count()));
}
}  // namespace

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
      DebugTraceLive(batch.size(), tasks_in_flight_.size(), done_jobs_.size(),
                     distinct_sources.size(), current_snapshot());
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
  // Installs completed: reservations are free again and capacity facts moved.
  MaybeSchedulePlanner();
  MaybeScheduleCapacity();
}

void EpochEngine::RunCapacityPass() {
  if (async_scheduling_.load(std::memory_order_acquire) && !stop_compaction_) {
    std::lock_guard<std::mutex> exec(capacity_exec_mu_);
    RunCapacityMonitorOnce();
  }
  capacity_scheduled_.store(false, std::memory_order_release);
  if (capacity_notify_.exchange(false, std::memory_order_acq_rel)) {
    MaybeScheduleCapacity();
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
        installer_scheduled_.load(std::memory_order_acquire) ||
        capacity_scheduled_.load(std::memory_order_acquire)) {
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

// ---------------------------------------------------------------------
// Capacity / trust management
// (docs/epoch_get_and_cuckoo_capacity_design.md sections 7-10)
// ---------------------------------------------------------------------

void EpochEngine::NotifyCapacityMonitor() {
  capacity_notify_.store(true, std::memory_order_release);
  MaybeScheduleCapacity();
}

void EpochEngine::WaitForCapacityMonitorIdle() {
  // Bounded wait until no rebuild/grow/shrink job is in flight and no build
  // reservation is outstanding. A job is moved out of rebuild_jobs_ before it
  // is built and published, so rebuild_jobs_ alone would report idle while a
  // publication is still in flight; the build reservation is the accurate
  // signal. Tests drive RunCapacityMonitorOnce() directly for determinism.
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(30);
  for (;;) {
    bool jobs_empty = false;
    {
      std::lock_guard<std::mutex> cl(capacity_mu_);
      jobs_empty = rebuild_jobs_.empty();
    }
    const uint64_t pending =
        capacity_ == nullptr ? 0 : capacity_->build_reservation();
    if (jobs_empty && pending == 0 &&
        !capacity_scheduled_.load(std::memory_order_acquire)) {
      return;
    }
    if (std::chrono::steady_clock::now() >= deadline) return;
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
}

void EpochEngine::RecordRouteFallbackCost(uint64_t route) {
  if (route < route_heat_.size()) {
    SampledAddImmediate(&route_heat_[route]);
  }
}

uint64_t EpochEngine::DrainRouteHeat(uint64_t route) {
  if (route >= route_heat_.size()) return 0;
  return route_heat_[route].exchange(0, std::memory_order_relaxed);
}

Status EpochEngine::RebuildRouteSuites(const RouteSuiteRequest& request,
                                       std::vector<RouteSuiteCandidate>* out) {
  if (out == nullptr) {
    return Status::InvalidArgument("route suite rebuild: null output");
  }
  out->clear();
  if (cfd_ == nullptr || cfd_->current() == nullptr) {
    return Status::InvalidArgument("route suite rebuild: no live Version");
  }
  const uint64_t c0 = route_states_->env().initial_capacity == 0
                          ? 65536
                          : route_states_->env().initial_capacity;

  epoch::LiveSstSideBlocks::Loader loader = request.loader;
  if (!loader) {
    // Default source: the live Version's own per-file side block. A file that
    // owns no route side block at all (the tombstone lane, or an output whose
    // point consumer is intentionally empty) is reported as NotFound so the
    // caller can distinguish "no evidence this file" from "damaged evidence".
    loader = [&](uint64_t file_number,
                 std::vector<RouteSideSection>* sections) -> Status {
      sections->clear();
      const FileMetaData* meta =
          cfd_->current()->storage_info()->GetFileMetaDataByNumber(file_number);
      if (meta == nullptr) {
        return Status::Corruption(
            "route suite rebuild: source file not live in the Version");
      }
      std::shared_ptr<const TableProperties> props;
      cmetrics_.side_block_read_count.fetch_add(1, std::memory_order_relaxed);
      Status ps = cfd_->current()->GetTableProperties(&props, meta);
      Status injected_side_block = Status::OK();
      TEST_SYNC_POINT_CALLBACK("EpochEngine::Rebuild:InjectSideBlockFailure",
                               &injected_side_block);
      if (!injected_side_block.ok()) return injected_side_block;
      if (!ps.ok()) return ps;
      if (props == nullptr) {
        return Status::Corruption(
            "route suite rebuild: missing table properties");
      }
      const auto it = props->user_collected_properties.find(
          kRouteSideBlockPropertyName);
      if (it == props->user_collected_properties.end()) {
        return Status::NotFound("route suite rebuild: no route side block");
      }
      return DecodeRouteSideBlock(Slice(it->second), cfd_->GetID(),
                                  file_number, *cfd_->user_comparator(),
                                  sections);
    };
  }
  // A multi-route SST is a source of several rebuilt routes; read and decode
  // it once per call. The cache holds decoded side-block evidence only, never
  // key history.
  std::map<uint64_t, std::pair<Status, std::vector<RouteSideSection>>> cache;
  auto cached =
      [&](uint64_t file_number,
          std::vector<RouteSideSection>* sections) -> Status {
    auto it = cache.find(file_number);
    if (it == cache.end()) {
      std::vector<RouteSideSection> loaded;
      Status s = loader(file_number, &loaded);
      it = cache.emplace(file_number,
                         std::make_pair(std::move(s), std::move(loaded)))
               .first;
    }
    if (it->second.first.ok()) *sections = it->second.second;
    return it->second.first;
  };
  epoch::LiveSstSideBlocks source(std::move(cached));

  // Releases reclaim claims of candidates that will never be published.
  auto release_reclaimed = [&](std::vector<RouteSuiteCandidate>* list) {
    if (sideblock_registry_ == nullptr || list == nullptr) return;
    for (const auto& item : *list) {
      if (!item.reclaimed_files.empty()) {
        sideblock_registry_->ConsumeClaims(item.route, item.reclaimed_files);
      }
    }
  };

  for (const auto& entry : request.sources) {
    const uint64_t route = entry.first;
    RouteSuiteCandidate candidate;
    candidate.route = route;
    const auto cap_it = request.target_capacity.find(route);
    candidate.required_capacity =
        cap_it != request.target_capacity.end() && cap_it->second != 0
            ? cap_it->second
            : c0;
    candidate.range_gap = request.range_gap_routes.count(route) != 0;

    epoch::LiveSstSideBlocks::CollectionResult collected;
    // Step 1: only this route's non-bottom point side blocks, in the
    // Version/FIFO order the caller supplied. Step 2: bottom SSTs are never
    // in `entry.second` at all. Step 4: missing or damaged evidence is
    // reported, never guessed around.
    Status ls = source.LoadRoute(route, entry.second, request.range_only_files,
                                 &collected);
    if (!ls.ok()) {
      release_reclaimed(out);
      return ls;
    }
    if (collected.point_evidence_lost) {
      // Unusable point evidence. The caller keeps the old projection (or the
      // route-local fallback) and must not publish a guessed owner image.
      out->push_back(std::move(candidate));
      continue;
    }
    candidate.range_gap = candidate.range_gap || collected.range_gap;
    // Step 2b (capacity monitor recovery): a dirty identity section is point
    // evidence that a previous build could not seal with a handle (namespace
    // exhaustion) or a compaction output with no resident witness. A fresh
    // rebuild is exactly the moment to reclaim it: if the route's namespace
    // now has a free handle for this file, the records re-enter the build as
    // ordinary point evidence. Files that still cannot claim stay dirty and
    // the route keeps serving them through the route-local fallback.
    if (sideblock_registry_ != nullptr) {
      for (auto& input : collected.inputs) {
        bool has_dirty = false;
        for (const auto& section : input.side_sections) {
          if (section.kind == kRouteSideDirtyIdentity &&
              !section.dirty.empty()) {
            has_dirty = true;
            break;
          }
        }
        if (!has_dirty) continue;
        // Reclaimed records become point evidence of the same file, so they
        // must merge into that file's single point section; the builder
        // rejects duplicate side section kinds (and a compaction output may
        // legitimately carry a resolved point section plus a dirty one).
        std::vector<RouteSideSection> merged;
        merged.reserve(input.side_sections.size());
        size_t point_index = input.side_sections.size();  // "none yet"
        for (auto& section : input.side_sections) {
          if (section.kind == kRouteSidePoint5B &&
              point_index == input.side_sections.size()) {
            merged.push_back(std::move(section));
            point_index = merged.size() - 1;
            continue;
          }
          if (section.kind != kRouteSideDirtyIdentity ||
              section.dirty.empty()) {
            merged.push_back(std::move(section));
            continue;
          }
          const Handle h = sideblock_registry_->ClaimHandleForRebuild(
              input.file_number, route);
          if (h == kHandleNull) {
            // Namespace still exhausted: keep the section dirty verbatim.
            merged.push_back(std::move(section));
            continue;
          }
          if (point_index == input.side_sections.size()) {
            RouteSideSection point;
            point.route = route;
            point.kind = kRouteSidePoint5B;
            point.complete = true;
            merged.push_back(std::move(point));
            point_index = merged.size() - 1;
          }
          RouteSideSection& target = merged[point_index];
          target.points.reserve(target.points.size() + section.dirty.size());
          for (const auto& record : section.dirty) {
            TraceIdentityEvent("reclaim", record.fingerprint, record.aux,
                               input.file_number, h);
            RouteSidePointRecord point = record;
            point.handle_code = EncodeHandleCode(h);
            target.points.push_back(std::move(point));
          }
          candidate.reclaimed_files.push_back(input.file_number);
        }
        input.side_sections = std::move(merged);
      }
    }
    for (auto& input : collected.inputs) {
      input.capacity = candidate.required_capacity;
    }

    // Step 3: the existing projection builder owns the Cuckoo, locator and
    // trust/dirty planes. This interface never reimplements them, and never
    // re-derives the target tier from the live key count. An empty input set
    // is a legitimate sink-emptied route: the builder's empty trusted image
    // is the correct answer, not an error.
    std::shared_ptr<const RouteProjection> projection;
    FreshRouteProjectionBuilder builder(route_states_->hash_seed(),
                                        cfd_->user_comparator());
    Status bs = builder.Build(collected.inputs, &projection);
    if (!bs.ok() || projection == nullptr) {
      if (!candidate.reclaimed_files.empty()) {
        sideblock_registry_->ConsumeClaims(route, candidate.reclaimed_files);
        candidate.reclaimed_files.clear();
      }
      out->push_back(std::move(candidate));
      continue;
    }

    // Step 4 (range plane): an evidence gap is never "this route has no
    // tombstone". A Cuckoo miss on such a route must fall back to the native
    // tombstone-aware walk, so the plane is published incomplete.
    if (candidate.range_gap && projection->range != nullptr &&
        projection->range->complete) {
      auto patched = std::make_shared<RouteProjection>(*projection);
      auto range = std::make_shared<RouteRangeEvidence>(*projection->range);
      range->complete = false;
      patched->range = std::move(range);
      projection = std::move(patched);
    }

    // Step 5: return the candidate and its required capacity. Nothing is
    // published here, no snapshot is touched and no capacity token is taken.
    candidate.projection = std::move(projection);
    candidate.usable = true;
    out->push_back(std::move(candidate));
  }
  return Status::OK();
}

namespace {
// Live point evidence witness of a projection: the number of distinct point
// identities its live source files carried at build time. `evidence_identities`
// is exact for projections built after the field was introduced; for older
// images, resident entries plus distinct failed pairs is a conservative lower
// bound (two identities can share one failed pair), which is enough to keep
// the capacity monitor growing a route whose tier is smaller than its
// evidence.
uint64_t ProjectionEvidence(const RouteProjection& projection) {
  if (projection.evidence_identities != 0) {
    return projection.evidence_identities;
  }
  uint64_t estimate = projection.live_point_entries();
  if (projection.dirty_buckets != nullptr) {
    estimate += projection.dirty_buckets->FailedPairCount();
  }
  return estimate;
}
}  // namespace

bool EpochEngine::PreflightCandidate(
    const std::shared_ptr<const EpochSnapshot>& snapshot, uint64_t route,
    bool is_grow, PreflightResult* out) {
  const RouteState* st = snapshot->route_state(route);
  // Resize admission is resident-only.  A route without a complete new
  // projection is a trust-loss rebuild candidate and must be sourced from
  // live SST side blocks by the fresh builder, never from retained key data.
  if (st == nullptr || st->projection == nullptr ||
      !st->projection->range_complete()) {
    return false;
  }
  if (is_grow && (!st->projection->point_fast_path() ||
                  !st->projection->location_complete())) {
    return false;
  }
  out->route = route;
  out->is_grow = is_grow;
  out->captured_generation = st->generation;
  // Target capacity is never re-estimated from the live key population
  // (docs/epoch_simple_unified_design.md "扩缩容" step 3 and "统一套件重建
  // 接口"): grow uses exactly twice the current tier, shrink exactly half of
  // it, and an ordinary repair/rebuild keeps the current tier unchanged. A
  // route whose current tier is 0 (evicted or fully untrusted) has no tier to
  // keep and falls back to the configured C0, exactly like a brand-new route.
  const uint64_t resident_capacity = st->projection->capacity;
  const uint64_t c0 = route_states_->env().initial_capacity == 0
                          ? 65536
                          : route_states_->env().initial_capacity;
  if (is_grow) {
    out->build_capacity = route_states_->NextGrowCapacity(resident_capacity);
    if (out->build_capacity <= resident_capacity) return false;
    return true;
  }
  out->build_capacity = resident_capacity != 0 ? resident_capacity : c0;
  // Evidence-driven grow (P0: GaussDB single-route concentration). A
  // partial/untrusted route whose live point evidence exceeds its committed
  // tier cannot be repaired *at* that tier: the fresh builder would admit at
  // most `capacity` identities and re-derive the same overflow on every
  // pass, which is the capacity-monitor livelock. Grow one strict tier
  // instead; the builder reclaims dirty sections while rebuilding, so each
  // pass makes the evidence insertable, and the next monitor pass repeats
  // until the evidence fits. Unlike a resident grow this is sourced entirely
  // from live SST side blocks, so it does not require the source route to be
  // point-fast or location-complete.
  const uint64_t evidence = ProjectionEvidence(*st->projection);
  if (evidence > out->build_capacity) {
    out->is_grow = true;
    // Jump straight to the smallest capacity tier that can hold the
    // evidence. Each intermediate doubling pays a full multi-million-entry
    // rebuild (the capacity monitor only re-plans after a publication), and
    // the whole ladder dominated the single-route fill wall (P0).
    uint64_t target = std::max(resident_capacity, c0);
    while (target < evidence) {
      const uint64_t next = route_states_->NextGrowCapacity(target);
      if (next <= target) break;
      target = next;
    }
    out->build_capacity = target;
    if (out->build_capacity <= std::max(resident_capacity, c0)) return false;
  }
  return true;
}

bool EpochEngine::AdmitRebuildJob(const PreflightResult& pre) {
  InstrumentedMutexLock lock(&db_->mutex_);
  // Admission publishes an Untrusted snapshot (capacity trust loss) through
  // the native install hook, which serializes every publisher on the MANIFEST
  // writer slot and applies the generation fence against the exact commit
  // base; no direct publisher remains, so no writer gate is needed.
  auto current = current_snapshot();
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
  // A state without a projection carries no point evidence; every
  // projection publishes its own trust state, so the derived value is the
  // conservative reading of an empty (grow-pending) route.
  const RouteTrustState source_trust =
      st != nullptr && st->projection != nullptr
          ? st->projection->trust
          : RouteTrustState::kUntrusted;
  uint64_t admitted_generation = pre.captured_generation;
  if (!pre.is_grow && st != nullptr &&
      source_trust == RouteTrustState::kUntrusted &&
      (st->cuckoo_token != nullptr ||
       (st->projection != nullptr && st->projection->cuckoo != nullptr))) {
    // A fully untrusted route has no usable resident table, so release its
    // capacity while the fresh image is built. A partially-untrusted route
    // deliberately stays published and continues serving clean buckets; its
    // rebuild is COW and is installed atomically only after success.
    //
    // Native publication: the reset rides a RouteResetEpochDelta and is
    // applied by the install hook against the exact commit base, so the
    // generation fence and the snapshot swap are one serialized transaction.
    auto delta = std::make_shared<RouteResetEpochDelta>();
    delta->route = pre.route;
    delta->expected_generation = pre.captured_generation;
    delta->release_token = true;
    VersionEdit edit;
    edit.SetColumnFamily(cfd_->GetID());
    edit.SetEpochDelta(delta);
    Status ls = db_->versions_->LogAndApply(
        cfd_, *cfd_->GetLatestMutableCFOptions(), &edit, &db_->mutex_,
        db_->directories_.GetDbDir());
    if (!ls.ok()) {
      // The route moved on (or the Manifest failed): keep the reservation
      // unaccounted so the caller's failure path releases it.
      capacity_->ReleaseBuild(reservation.get());
      return false;
    }
    admitted_generation = pre.captured_generation + 1;
    SuperVersionContext sv_context(/*create_superversion=*/true);
    db_->InstallSuperVersionAndScheduleWork(
        cfd_, &sv_context, *cfd_->GetLatestMutableCFOptions());
    sv_context.Clean();
  }
  {
    std::lock_guard<std::mutex> cl(capacity_mu_);
    RouteRebuildJob& job = rebuild_jobs_[pre.route];
    job.route = pre.route;
    job.build_capacity = pre.build_capacity;
    job.kind = pre.is_grow ? RouteRebuildJob::Kind::kGrow
                           : RouteRebuildJob::Kind::kRebuild;
    job.reservation = std::move(reservation);
    job.captured_generation = admitted_generation;
  }
  return true;
}

bool EpochEngine::BuildAndPublishRebuildJob(RouteRebuildJob* job) {
  // 统一套件重建接口 (docs/epoch_simple_unified_design.md): grow, shrink and
  // repair are one operation, so this function is only the *caller* half of the
  // interface. It fixes the scope (one route) and the target capacity (decided
  // strictly by the job kind: grow = 2x, shrink = 1/2, repair = unchanged),
  // asks RebuildRouteSuites for a candidate, and then, after its own generation
  // check, publishes once and transfers the token. It never collects, decodes
  // or assembles a projection itself.
  if (job == nullptr) return false;
  auto resident_snapshot = current_snapshot();
  if (resident_snapshot == nullptr || cfd_->current() == nullptr) {
    metrics_.rebuild_failure.fetch_add(1, std::memory_order_relaxed);
    return false;
  }

  RouteSuiteRequest request;
  request.target_capacity[job->route] = job->build_capacity;
  std::vector<std::pair<uint64_t, uint64_t>>* sources =
      &request.sources[job->route];
  // Non-bottom point sources, in canonical recency order (docs "FIFO 顺序"):
  // shallow stage first, and inside a stage newest epoch first. Bottom SSTs are
  // never added: they participate in neither collection nor range evidence
  // (docs step 2, "bottom SST 不参与套件输入").
  for (uint32_t level = 0; level < resident_snapshot->num_levels(); ++level) {
    const auto& level_files = resident_snapshot->PartitionFiles(
        level, resident_snapshot->PathPartition(job->route, level));
    for (auto it = level_files.rbegin(); it != level_files.rend(); ++it) {
      if (it->file_number != 0) {
        sources->emplace_back(it->file_number, job->captured_generation);
      }
    }
  }
  // The tombstone lane contributes range evidence only (docs step 2): a
  // tombstone SST is never required to own a point side block, so a
  // missing/undecodable property there is a range-plane evidence gap for the
  // affected routes, not a reason to abort the point rebuild. It sits at the
  // end of the order because it is never a point source.
  for (auto it = resident_snapshot->TombstoneSsts().rbegin();
       it != resident_snapshot->TombstoneSsts().rend(); ++it) {
    if (it->file_number != 0) {
      sources->emplace_back(it->file_number, job->captured_generation);
      request.range_only_files.insert(it->file_number);
    }
  }

  std::vector<RouteSuiteCandidate> candidates;
  Status rs = RebuildRouteSuites(request, &candidates);
  if (!rs.ok()) {
    metrics_.rebuild_failure.fetch_add(1, std::memory_order_relaxed);
    return false;
  }
  // A candidate is unusable when its point evidence is missing or damaged, or
  // when the builder rejected it. Either way the route keeps its old
  // projection and serves the route-local fallback until a later attempt; a
  // guessed owner image is never published (docs step 4).
  //
  // A live `kRouteSideDirtyIdentity` section, or a candidate tier that cannot
  // physically hold every live record, is *not* a reason to refuse: the builder
  // re-derives the affected bucket pairs against the candidate geometry and
  // publishes a partially trusted image ("插入新 Cuckoo 时如果某个候选 bucket
  // pair 无法容纳条目，只把对应 bucket pair 标脏并继续构造部分可信
  // projection，不要求每次重建都得到全量 Available 套件"). A sink may likewise
  // leave the route with no point evidence at all; the builder's empty trusted
  // image is then the correct answer, and reads still probe the route's bottom
  // candidate after an authoritative Cuckoo miss.
  if (candidates.size() == 1 && candidates.front().usable) {
    InstrumentedMutexLock lock(&db_->mutex_);
    MutableCFOptions moptions = *cfd_->GetLatestMutableCFOptions();
    // Native publication: the candidate rides a RebuildEpochDelta. The hook
    // re-validates the generation against the exact commit base and writes
    // the constant-size (route, capacity, generation) record into the very
    // VersionEdit that publishes this projection (docs "扩缩容"/"统一套件重建
    // 接口": the tier may only be written once the candidate actually
    // publishes, never at reservation time).
    auto delta = std::make_shared<RebuildEpochDelta>();
    delta->route = job->route;
    delta->expected_generation = job->captured_generation;
    delta->build_capacity = job->build_capacity;
    delta->projection = candidates.front().projection;
    delta->reservation = job->reservation;
    VersionEdit edit;
    edit.SetColumnFamily(cfd_->GetID());
    edit.SetEpochDelta(delta);
    Status ls = db_->versions_->LogAndApply(cfd_, moptions, &edit,
                                            &db_->mutex_,
                                            db_->directories_.GetDbDir());
    if (!ls.ok()) {
      // Stale generation or failed Manifest write: the candidate is never
      // published and the build reservation is released here (the hook never
      // promotes it to resident on a rolled-back batch).
      if (sideblock_registry_ != nullptr &&
          !candidates.front().reclaimed_files.empty()) {
        sideblock_registry_->ConsumeClaims(
            job->route, candidates.front().reclaimed_files);
      }
      if (job->reservation != nullptr && capacity_ != nullptr &&
          job->reservation->account() == CapacityAccount::kBuild) {
        capacity_->ReleaseBuild(job->reservation.get());
      }
      job->reservation.reset();
      metrics_.rebuild_failure.fetch_add(1, std::memory_order_relaxed);
      return false;
    }
    job->reservation.reset();
    // The public locator now owns every reclaimed handle: the outstanding
    // claim has done its job (it kept concurrent writers off these handles
    // until the rebuilt projection installed).
    if (sideblock_registry_ != nullptr &&
        !candidates.front().reclaimed_files.empty()) {
      sideblock_registry_->ConsumeClaims(job->route,
                                         candidates.front().reclaimed_files);
    }
    SuperVersionContext sv_context(/*create_superversion=*/true);
    db_->InstallSuperVersionAndScheduleWork(cfd_, &sv_context, moptions);
    sv_context.Clean();
    if (job->kind == RouteRebuildJob::Kind::kGrow) {
      metrics_.grow_success.fetch_add(1, std::memory_order_relaxed);
    } else if (job->kind != RouteRebuildJob::Kind::kShrink) {
      metrics_.rebuild_success.fetch_add(1, std::memory_order_relaxed);
    }
    return true;
  }

  if (sideblock_registry_ != nullptr) {
    for (const auto& candidate : candidates) {
      if (!candidate.reclaimed_files.empty()) {
        sideblock_registry_->ConsumeClaims(candidate.route,
                                           candidate.reclaimed_files);
      }
    }
  }
  if (job->reservation != nullptr && capacity_ != nullptr &&
      job->reservation->account() == CapacityAccount::kBuild) {
    capacity_->ReleaseBuild(job->reservation.get());
  }
  job->reservation.reset();
  // Failed candidates never change the serving generation. In particular,
  // never roll a generation backwards: doing so could admit a stale worker
  // patch after its original source image has already been released.
  metrics_.rebuild_failure.fetch_add(1, std::memory_order_relaxed);
  return false;
}

void EpochEngine::PersistRouteCapacityLocked(VersionEdit* edit, uint64_t route,
                                             uint64_t capacity,
                                             uint64_t generation) {
  if (edit == nullptr) return;
  // Contract (docs epoch_simple_unified_design.md "Reopen" / "统一套件重建接口"):
  // the committed route capacity tier is a constant-size record (route,
  // capacity, generation) written *inside the very VersionEdit that
  // successfully publishes this route's new projection*, so the persisted
  // tier and the published projection are one and the same commit fact. A
  // rebuild/grow/shrink therefore never needs to re-derive capacity from the
  // live key population after reopen, and a candidate that fails admission or
  // publication leaves no trace. Only a change of the committed tier emits a
  // record, which keeps the Manifest bounded to one entry per transition.
  auto it = committed_route_capacity_.find(route);
  if (it != committed_route_capacity_.end() && it->second == capacity) {
    return;
  }
  edit->SetRouteCapacity(static_cast<uint32_t>(route), capacity, generation);
  staged_route_capacity_.emplace_back(route, capacity);
}

void EpochEngine::CommitStagedRouteCapacities() {
  for (const auto& item : staged_route_capacity_) {
    committed_route_capacity_[item.first] = item.second;
  }
  staged_route_capacity_.clear();
}

void EpochEngine::ClearStagedRouteCapacities() {
  staged_route_capacity_.clear();
}

void EpochEngine::DeferClaimConsumption(uint64_t route,
                                        const std::vector<uint64_t>& files) {
  if (sideblock_registry_ == nullptr || files.empty()) return;
  std::lock_guard<std::mutex> g(claim_mu_);
  std::vector<uint64_t>& staged = deferred_claim_consumption_[route];
  staged.insert(staged.end(), files.begin(), files.end());
}

void EpochEngine::ConsumeDeferredClaims() {
  std::map<uint64_t, std::vector<uint64_t>> staged;
  {
    std::lock_guard<std::mutex> g(claim_mu_);
    if (deferred_claim_consumption_.empty()) return;
    staged.swap(deferred_claim_consumption_);
  }
  if (sideblock_registry_ == nullptr) return;
  // Called only from EpochVersionsPublished, i.e. after this batch's Versions
  // (and their locators) are current: the locator now maps every staged handle
  // to its published output and the outstanding reservation is no longer the
  // only protection against a concurrent re-claim. The registry carries its
  // own synchronization and never needs the DB mutex, so the DB mutex is
  // dropped for the consumption: the writer path must not wait for handle
  // bookkeeping.
  const auto publish_start = std::chrono::steady_clock::now();
  db_->mutex_.Unlock();
  for (auto& item : staged) {
    sideblock_registry_->ConsumeClaims(item.first, item.second);
  }
  db_->mutex_.Lock();
  cmetrics_.install_publish_ns.fetch_add(
      static_cast<uint64_t>(
          std::chrono::duration_cast<std::chrono::nanoseconds>(
              std::chrono::steady_clock::now() - publish_start)
              .count()),
      std::memory_order_relaxed);
}

void EpochEngine::EpochVersionsPublished() { ConsumeDeferredClaims(); }

void EpochEngine::ProcessShrinkHints(
    const std::shared_ptr<const EpochSnapshot>& snapshot) {
  std::vector<ShrinkHint> hints;
  {
    std::lock_guard<std::mutex> cl(capacity_mu_);
    hints.reserve(shrink_hints_.size());
    for (const auto& item : shrink_hints_) hints.push_back(item.second);
  }
  for (const ShrinkHint& hint : hints) {
    const RouteState* st = snapshot->route_state(hint.route);
    auto drop_hint = [&]() {
      std::lock_guard<std::mutex> cl(capacity_mu_);
      shrink_hints_.erase(hint.route);
    };
    // The hint is valid only against the exact post-sink state it was
    // created from (docs section 8 step 2): unchanged generation and
    // capacity, Available, resident table. Anything else is stale - a new
    // sink creates a fresh hint.
    if (st == nullptr || st->projection == nullptr ||
        !st->projection->point_fast_path() ||
        !st->projection->location_complete() ||
        !st->projection->range_complete() ||
        st->generation != hint.post_sink_generation ||
        st->projection->capacity != hint.current_capacity) {
      drop_hint();
      continue;
    }
    {
      std::lock_guard<std::mutex> cl(capacity_mu_);
      if (rebuild_jobs_.count(hint.route) != 0) {
        // grow/rebuild/shrink already running for the route: no second
        // candidate (docs section 9).
        shrink_hints_.erase(hint.route);
        continue;
      }
    }
    // Every live-evidence witness participates in the shrink trigger: a
    // projection whose build-time evidence exceeded its tier must never be
    // halved merely because the resident count was capped by that tier (P0).
    const uint64_t live =
        std::max(st->projection->live_point_entries(),
                 ProjectionEvidence(*st->projection));
    const uint64_t current_capacity = st->projection->capacity;
    const uint64_t c0 = route_states_->env().initial_capacity;
    if (current_capacity <= c0 || live * 100 >= current_capacity * 35) {
      // The route no longer satisfies the trigger (a racing flush lifted
      // the load, or the table is already at C0): cancel (docs section 9).
      drop_hint();
      continue;
    }
    const uint64_t target = route_states_->ShrinkTargetCapacity(
        current_capacity, live);
    if (target == 0) {
      drop_hint();
      continue;
    }
    // Shrink builds use hard-limit admission: the publication immediately
    // retires the replaced generation, but the accounted total may still
    // never exceed 100% Q (docs section 12).
    auto reservation = capacity_->TryReserveBuild(
        hint.route, target, BuildAdmission::kShrink);
    if (reservation == nullptr) {
      // Reservation failure only defers the shrink; the hint stays valid
      // and is retried when capacity frees up (docs section 8).
      metrics_.capacity_admission_failure.fetch_add(1,
                                                    std::memory_order_relaxed);
      continue;
    }
    {
      std::lock_guard<std::mutex> cl(capacity_mu_);
      if (rebuild_jobs_.count(hint.route) != 0) {
        shrink_hints_.erase(hint.route);
        continue;
      }
      shrink_hints_.erase(hint.route);  // one attempt per hint (docs section 6)
      RouteRebuildJob& job = rebuild_jobs_[hint.route];
      job.route = hint.route;
      job.build_capacity = target;
      job.kind = RouteRebuildJob::Kind::kShrink;
      job.reservation = std::move(reservation);
      job.captured_generation = hint.post_sink_generation;
    }
    RouteRebuildJob job_copy;
    {
      std::lock_guard<std::mutex> cl(capacity_mu_);
      auto it = rebuild_jobs_.find(hint.route);
      if (it == rebuild_jobs_.end()) continue;
      job_copy = std::move(it->second);
      rebuild_jobs_.erase(it);
    }
    BuildAndPublishRebuildJob(&job_copy);
    // One shrink per monitor pass.
    return;
  }
}

Status EpochEngine::EvictRouteOnce(uint64_t route) {
  InstrumentedMutexLock lock(&db_->mutex_);
  auto delta = std::make_shared<RouteResetEpochDelta>();
  delta->route = route;
  delta->release_token = true;
  {
    auto current = current_snapshot();
    if (current == nullptr) return Status::Busy("epoch engine: no snapshot");
    const RouteState* st = current->route_state(route);
    if (st == nullptr || st->cuckoo_token == nullptr ||
        st->cuckoo_token->account() != CapacityAccount::kResident) {
      return Status::Busy("epoch engine: eviction victim vanished");
    }
    delta->expected_generation = st->generation;
  }
  // Untrusted publication order (docs section 6.5): the new state carries
  // cuckoo == nullptr, readers switch to the route-local fallback, and the
  // old generation's capacity moves to retired in the same linearized
  // transaction. Memory is freed when the last old reader exits (token
  // destructor). The reset rides a RouteResetEpochDelta so the generation
  // fence and the snapshot swap are one serialized install.
  VersionEdit edit;
  edit.SetColumnFamily(cfd_->GetID());
  edit.SetEpochDelta(delta);
  Status ls = db_->versions_->LogAndApply(
      cfd_, *cfd_->GetLatestMutableCFOptions(), &edit, &db_->mutex_,
      db_->directories_.GetDbDir());
  if (!ls.ok()) {
    return ls.IsIncomplete() ? Status::Busy("epoch engine: eviction raced")
                             : ls;
  }
  SuperVersionContext sv_context(/*create_superversion=*/true);
  db_->InstallSuperVersionAndScheduleWork(
      cfd_, &sv_context, *cfd_->GetLatestMutableCFOptions());
  sv_context.Clean();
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
      const uint64_t dirty = st->projection != nullptr &&
                                     st->projection->dirty_buckets != nullptr
                                 ? st->projection->dirty_buckets->PopCount()
                                 : 0;
      const int64_t score = static_cast<int64_t>(heat) * 4 +
                            static_cast<int64_t>(dirty) -
                            static_cast<int64_t>(
                                std::min<uint64_t>(st->projection != nullptr
                                                       ? st->projection->capacity
                                                       : 0,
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
    const RouteTrustState trust = st->projection != nullptr
                                      ? st->projection->trust
                                      : RouteTrustState::kUntrusted;
    switch (trust) {
      case RouteTrustState::kUntrusted:
        // A tombstone-only route has no point table to repair. Defer its
        // first Cuckoo allocation until a flush contributes point evidence.
        // Compact evidence is intentionally incremental and may be empty
        // after a sink. Rebuild eligibility comes from live route state, not
        // from retaining a full per-key evidence vector in the projection.
        if (st->projection != nullptr) {
          const auto& p = *st->projection;
          const bool has_live_location =
              p.location != nullptr && p.location->locator != nullptr &&
              p.location->locator->size() != 0;
          is_candidate = p.cuckoo != nullptr || has_live_location;
        }
        break;
      case RouteTrustState::kPartiallyUntrusted:
        // Plan threshold (docs/epoch_simple_unified_design.md "统一套件重建
        // 接口"): a partially untrusted route keeps serving its clean bucket
        // pairs on the fast path and falls back only on the affected pairs.
        // A background plan is therefore only allowed once the unusable
        // bucket *pair* ratio reaches the threshold; the metric is the
        // failed pair count, never the dirty bucket bit count (one failed
        // pair dirties two buckets, and adjacent dirty bits are not two
        // independent failures). Below the threshold nothing is rebuilt.
        if (st->projection != nullptr) {
          const auto& dirty = st->projection->dirty_buckets;
          if (dirty != nullptr && dirty->ExceedsRebuildPairThreshold()) {
            const auto& p = *st->projection;
            const bool has_live_location =
                p.location != nullptr && p.location->locator != nullptr &&
                p.location->locator->size() != 0;
            is_candidate = p.cuckoo != nullptr || has_live_location;
          }
        }
        break;
      case RouteTrustState::kAvailable:
        if (st->projection != nullptr && st->projection->cuckoo != nullptr) {
          const auto& p = *st->projection;
          const uint64_t live = p.live_point_entries();
          // Physical occupancy includes the D-003 markers left by sink
          // retires, so it is the only honest pressure signal: markers hold
          // slots but are not identities (NumEntries() == live entries +
          // markers). Grow when the live set itself has reached the mark;
          // otherwise the candidate is a same-tier rebuild whose fresh image
          // contains no markers and drops occupancy back below it.
          const uint64_t pending =
              p.overlay != nullptr ? p.overlay->size() : 0;
          const uint64_t used = p.cuckoo->NumEntries() + pending;
          const uint64_t slots = p.cuckoo->SlotCount();
          const bool live_needs_room =
              live * 100 >=
              p.capacity * env.target_load_factor_pct;
          const bool physical_pressure =
              slots != 0 && used * 100 >= slots * kRoutePhysicalHighWaterPct;
          const bool live_at_physical_mark =
              slots != 0 && live * 100 >= slots * kRoutePhysicalHighWaterPct;
          is_grow = live_needs_room || live_at_physical_mark;
          is_candidate = physical_pressure || live_needs_room;
        }
        break;
    }
    if (!is_candidate) {
      continue;  // candidate bookkeeping only tracks real candidates
    }
    if (trust != RouteTrustState::kAvailable) {
      // P0 no-progress guard: a repair that could not reduce the failed-pair
      // population on this exact evidence generation must not be retried
      // until new files or patches move the generation. Otherwise a route
      // whose dirty sections cannot be reclaimed (namespace still exhausted)
      // would keep the capacity monitor rebuilding forever.
      const auto pg = repair_progress_.find(route);
      if (pg != repair_progress_.end() && pg->second.exhausted &&
          pg->second.generation == st->generation) {
        continue;
      }
    }
    still_candidates.push_back(route);
    {
      std::lock_guard<std::mutex> cl(capacity_mu_);
      if (rebuild_jobs_.count(route) != 0) {
        continue;  // per-route rebuild dedup; keep the wait-time bookkeeping
      }
    }
    auto& since = candidate_since_[route];
    if (since.time_since_epoch().count() == 0) since = now;
    const uint64_t wait_ms = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(now - since)
            .count());
    const uint64_t heat = DrainRouteHeat(route);
    const uint64_t dirty =
        st->projection != nullptr && st->projection->dirty_buckets != nullptr
            ? st->projection->dirty_buckets->PopCount()
            : 0;
    const uint64_t required =
        is_grow ? route_states_->NextGrowCapacity(st->projection->capacity) : 0;
    // Strict priority Untrusted > PartiallyUntrusted; within a state:
    // weighted heat, fallback cost, wait time (anti-starvation), dirty
    // ratio and required build capacity (docs section 9.1).
    const int64_t trust_prio =
        trust == RouteTrustState::kUntrusted
            ? 2
            : (trust == RouteTrustState::kPartiallyUntrusted ? 1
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
  if (best_route == std::numeric_limits<uint64_t>::max()) {
    // No trust-rebuild/grow candidate: sink-created shrink hints get their
    // chance, so an opportunistic shrink can never delay a correctness
    // rebuild (docs/route_cuckoo_shrink_design.md section 9).
    ProcessShrinkHints(snapshot);
    return;
  }

  // 3. Read-only preflight (docs section 10.2): no state change, no
  // reservation, no task.
  PreflightResult pre;
  if (!PreflightCandidate(snapshot, best_route, best_is_grow, &pre)) {
    candidate_since_.erase(best_route);
    return;
  }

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
  const bool published = BuildAndPublishRebuildJob(&job_copy);
  // P0 no-progress verdict. The fresh builder is deterministic for an
  // unchanged route generation and target tier, so once a published build
  // has admitted every identity it can insert at its tier, a same-tier
  // repair reproduces the same image; residual failed pairs only clear when
  // compaction rewrites the sources (which moves the generation). Mark such
  // a route exhausted so the capacity monitor cannot livelock on it.
  // Deliberately *not* exhausted:
  //   - overflow still pending (evidence above the tier): the next pass must
  //     keep growing;
  //   - a build that admitted no evidence at all: the published locator may
  //     have just freed the handle namespace, so an immediate rebuild can
  //     reclaim what this one could not.
  // Shrinks move the tier, so any earlier verdict is stale.
  if (job_copy.kind != RouteRebuildJob::Kind::kShrink) {
    auto after = current_snapshot();
    const RouteState* after_state =
        after != nullptr ? after->route_state(best_route) : nullptr;
    if (published && after_state != nullptr &&
        after_state->projection != nullptr) {
      uint64_t post_failed_pairs = 0;
      if (after_state->projection->dirty_buckets != nullptr) {
        post_failed_pairs =
            after_state->projection->dirty_buckets->FailedPairCount();
      }
      const bool overflow_pending =
          ProjectionEvidence(*after_state->projection) >
          after_state->projection->capacity;
      const bool no_insertable_evidence =
          after_state->projection->evidence_identities == 0 &&
          after_state->projection->live_point_entries() == 0;
      RepairProgress& progress = repair_progress_[best_route];
      progress.generation = after_state->generation;
      progress.exhausted = !overflow_pending && !no_insertable_evidence &&
                           post_failed_pairs > 0;
    }
  } else {
    repair_progress_.erase(best_route);
  }
}

EpochEngineMetrics EpochEngine::GetMetrics() const {
  // Publish this thread's batched samples so same-thread diagnostics are
  // exact up to the per-slot batch tail.
  SampledAddTls().Flush();
  EpochEngineMetrics out;
  out.get_cuckoo_hit = metrics_.get_cuckoo_hit.load(std::memory_order_relaxed);
  out.get_probe_exact_hit =
      metrics_.get_probe_exact_hit.load(std::memory_order_relaxed);
  out.get_probe_candidate =
      metrics_.get_probe_candidate.load(std::memory_order_relaxed);
  out.get_probe_clean_miss =
      metrics_.get_probe_clean_miss.load(std::memory_order_relaxed);
  out.get_probe_untrusted =
      metrics_.get_probe_untrusted.load(std::memory_order_relaxed);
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
  out.route_local_iter =
      metrics_.route_local_iter.load(std::memory_order_relaxed);
  out.route_local_pruned_files =
      metrics_.route_local_pruned_files.load(std::memory_order_relaxed);
  out.range_contract_fallback =
      metrics_.range_contract_fallback.load(std::memory_order_relaxed);
  out.trust_loss_insert_failure =
      metrics_.trust_loss_insert_failure.load(std::memory_order_relaxed);
  out.trust_loss_dirty_threshold =
      metrics_.trust_loss_dirty_threshold.load(std::memory_order_relaxed);
  out.eviction_count = metrics_.eviction_count.load(std::memory_order_relaxed);
  out.capacity_admission_failure =
      metrics_.capacity_admission_failure.load(std::memory_order_relaxed);
  out.rebuild_success =
      metrics_.rebuild_success.load(std::memory_order_relaxed);
  out.rebuild_failure =
      metrics_.rebuild_failure.load(std::memory_order_relaxed);
  out.grow_success = metrics_.grow_success.load(std::memory_order_relaxed);
  if (capacity_ != nullptr) {
    out.resident_capacity = capacity_->resident_capacity();
    out.build_reservation = capacity_->build_reservation();
    out.retired_capacity = capacity_->retired_capacity();
    out.accounted_capacity = capacity_->accounted_capacity();
  }
  out.flush_count = metrics_.flush_count.load(std::memory_order_relaxed);
  out.flush_snapshot_clone_ns =
      metrics_.flush_snapshot_clone_ns.load(std::memory_order_relaxed);
  out.flush_route_apply_ns =
      metrics_.flush_route_apply_ns.load(std::memory_order_relaxed);
  out.flush_build_count =
      metrics_.flush_build_count.load(std::memory_order_relaxed);
  out.flush_abort_count =
      metrics_.flush_abort_count.load(std::memory_order_relaxed);
  out.flush_abort_stale_image =
      metrics_.flush_abort_stale_image.load(std::memory_order_relaxed);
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
  out.side_block_read_count =
      cmetrics_.side_block_read_count.load(std::memory_order_relaxed);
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
  // visibility) take the route fast path as well. GetState wires the callback
  // into every GetContext, which filters records per sequence with
  // "invisible -> continue to the older version" semantics
  // (GetContext::CheckCallback), and every probe that cannot conclude falls
  // back to the route-local newest->oldest walk. A hidden newer record can
  // only turn a terminal probe into that walk, never produce a wrong value.
  // Only an explicit RocksDB snapshot needs historical-version resolution
  // across the full L0 history, so it keeps the oracle.
  if (!is_latest || !options_.enable_epoch_slab) {
    return FullL0OracleGet(read_options, sv, snapshot, key, value, callback);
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
    return FullL0OracleGet(read_options, sv, snapshot, key, value, callback);
  }
  const uint64_t route = partition_map_.AssignStableRoute(key);
  return GetWithRoute(read_options, sv, snapshot, key, route, snap,
                      snap->read_view(route), value, callback);
}

// Single-key point read with the route context resolved by the caller: `Get`
// resolves one route per key, `MultiGet` resolves one route per same-route run
// and shares the read view across the run. The body below is the historical
// single Get body (memtables -> route evidence -> Cuckoo probe -> route-local
// fallback -> bottom) and is per-key identical for both callers.
Status EpochEngine::GetWithRoute(
    const ReadOptions& read_options, SuperVersion* sv, SequenceNumber snapshot,
    const Slice& key, uint64_t route, const EpochSnapshot* snap,
    const EpochSnapshot::RouteReadView& route_view, PinnableSlice* value,
    ReadCallback* callback) {
  const uint64_t t_ctor = EpochGetProfMark();
  GetState st(cfd_, db_->immutable_db_options_.info_log.get(), db_->stats_,
              db_->immutable_db_options_.clock, read_options, snapshot, key,
              value, callback);
  Status s;
  EpochGetProfAdd(1, t_ctor);

  // 1. memtables.
  const uint64_t t_mem = EpochGetProfMark();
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
  EpochGetProfAdd(2, t_mem);

  const uint64_t t_assign = EpochGetProfMark();

  // Heap-free slab lookup key: built once for the Get. The slab key hash is
  // memoized per seed; the route table hash seed is fixed for the DB.
  SlabLookupKeyScratch slab_scratch;
  const uint32_t slab_cfid = cfd_->GetID();
  const Slice* slab_key = nullptr;
  auto ensure_slab_key = [&]() -> const Slice& {
    if (slab_key == nullptr) {
      slab_key = &slab_scratch.Make(slab_cfid, key);
    }
    return *slab_key;
  };
  uint64_t slab_hash_seed = ~uint64_t{0};
  SlabKeyHash slab_hash{0, 0};
  auto ensure_slab_hash = [&](uint64_t seed) -> const SlabKeyHash& {
    if (seed != slab_hash_seed) {
      slab_hash = SlabHash(ensure_slab_key(), seed);
      slab_hash_seed = seed;
    }
    return slab_hash;
  };
  EpochGetProfAdd(3, t_assign);

  // Probe helper: resolves the SstRef through this SuperVersion's Version
  // and feeds it to GetState, which unifies value / point deletion / range
  // deletion visibility (docs/epoch_publication_consistency.md section 8.6).
  // The resident FileMetaData pointer is safe for the whole Get because the
  // pinned SuperVersion keeps its Version (and every L0 file object) alive.
  VersionStorageInfo* probe_storage =
      sv->current != nullptr ? sv->current->storage_info() : nullptr;
  // Resolves the resident FileMetaData for a file number through this
  // SuperVersion's Version. The pinned SuperVersion keeps every file object
  // alive for the whole Get, so the returned pointer is safe to use
  // directly without copying the metadata.
  auto resolve_resident = [&](uint64_t file_number) -> const FileMetaData* {
    const uint64_t t_res = EpochGetProfMark();
    const FileMetaData* resident = probe_storage != nullptr
                                       ? probe_storage->GetFileMetaDataByNumber(
                                             file_number)
                                       : nullptr;
    EpochGetProfAdd(7, t_res);
    return resident;
  };
  auto probe_ref = [&](const SstRef& ref, bool skip_filters = false) -> Status {
    const FileMetaData* resident = resolve_resident(ref.file_number);
    if (resident != nullptr) {
      return st.LookupFile(*resident, skip_filters);
    }
    FileMetaData f = MakeFileMeta(ref, nullptr);
    s = st.LookupFile(f, skip_filters);
    return s;
  };
  // Direct file-number probe for the handle fast path: skips the snapshot
  // file-index (FindFile) hash lookup when the resident metadata hits, which
  // is the steady-state case. Sets probed=false when no live file backs the
  // number; the caller falls back exactly as on a missing SstRef.
  auto probe_file_number = [&](uint64_t file_number, bool skip_filters,
                               bool* probed) -> Status {
    const FileMetaData* resident = resolve_resident(file_number);
    if (resident != nullptr) {
      *probed = true;
      return st.LookupFile(*resident, skip_filters);
    }
    const SstRef* ref = snap->FindFile(file_number);
    if (ref == nullptr) {
      *probed = false;
      return Status::OK();
    }
    *probed = true;
    // `resolve_resident` above already missed for this number, so building the
    // metadata from the snapshot reference directly avoids the duplicate
    // Version lookup that `probe_ref` would perform.
    return st.LookupFile(MakeFileMeta(*ref, nullptr), skip_filters);
  };
  auto probe_bottom = [&]() -> Status {
    const uint64_t t_fb = EpochGetProfMark();
    const SstRef* ref = snap->FindBottomFile(route, *st.ucmp, key);
    EpochGetProfAdd(6, t_fb);
    if (ref == nullptr) return Status::OK();
    // Sampled: one unconditional shared atomic RMW per Get measurably
    // degrades multi-thread scaling (cache-line ping-pong).
    SampledAdd(metrics_.get_bottom_sst_probes);
    // NOTE: skipping the bloom pre-filter here (`skip_filters=true`) was
    // evaluated and rejected: it is effectively a parameter change and it
    // regresses pure negative reads, which would otherwise be resolved by
    // the filter without touching an index/data block. The bottom probe
    // keeps the table's configured filter behavior.
    return probe_ref(*ref);
  };

  // 2. Route range evidence establishes the covering tombstone watermark.
  // The projection is the sole source of covering-range evidence; an empty
  // fragment list (the steady state without range tombstones) needs no call.
  const uint64_t t_tomb = EpochGetProfMark();
  if (route_view.has_range_fragments) {
    st.max_covering_tombstone_seq =
        std::max(st.max_covering_tombstone_seq,
                 route_view.range->CoveringSequence(key, *st.ucmp, snapshot));
  }
  EpochGetProfAdd(4, t_tomb);

  bool need_fallback = false;
  bool checked_bottom = false;

  // Route residency shortcut: when every non-bottom partition of this route
  // is empty in the pinned snapshot, neither the Cuckoo/locator nor the
  // route-local partition files can hold the key. The bottom probe below is
  // then the complete answer, so the fast-path probe and the fallback walk
  // are both skipped. This is the steady state after a drain, where the
  // bottom stage owns every key of the route. The flag is precomputed per
  // publication (EpochSnapshot::RefreshReadViews) so Get reads one byte
  // instead of walking the level directories.
  if (!route_view.has_resident_files) {
    // The answer is authoritative by construction (no resident candidate
    // exists), so it is counted like the no-resident conclusion of the
    // Cuckoo fast path.
    SampledAdd(metrics_.get_authoritative_miss);
    s = probe_bottom();
    if (!s.ok() && !s.IsNotFound()) return s;
    checked_bottom = true;
  } else if (!route_view.route_present) {
    // The route has no usable projection. This is either an empty route or a
    // locally damaged side-block image; in both cases the route-local FIFO
    // fallback below remains the correctness path.
    need_fallback = true;
  } else {
    // 3. Handle-locator single probe (docs/handle_locator_design.md
    // section 7.1): one route Cuckoo lookup yields a handle, one locator
    // array access yields the single SST. The fast path is usable for
    // Available routes and for PartiallyUntrusted routes whose two
    // candidate buckets are both clean; it is never consulted for
    // Untrusted routes (index == nullptr by construction).
    bool fast_path = false;
    const RouteHandleIndex* index = nullptr;
    const LocatorDirectory* locator = nullptr;
    if (route_view.point_fast_path && route_view.location_complete) {
      index = route_view.cuckoo;
      locator = route_view.locator;
    }
    if (__builtin_expect(index != nullptr && locator != nullptr, 1)) {
      const uint64_t t_rc = EpochGetProfMark();
      const SlabKeyHash& hash = ensure_slab_hash(options_.slab_hash_seed);
      // Overlay-first probe: pending flush identities shadow the Cuckoo core
      // (they are the newest evidence for their identity). An exact overlay
      // hit needs no trust arbitration; a miss falls through to the Cuckoo,
      // whose absence of the identity proves no newer resident record exists.
      bool overlay_hit = false;
      if (__builtin_expect(route_view.overlay != nullptr, 0)) {
        const RouteOverlay::Entry* hit =
            route_view.overlay->Find(HandleFingerprint(hash.high64),
                                     HandleAuxBits(hash.high64));
        if (hit != nullptr && hit->handle != kHandleNull) {
          overlay_hit = true;
          SampledAdd(metrics_.get_cuckoo_hit);
          SampledAdd(metrics_.get_probe_exact_hit);
          const HandleLocatorEntry& loc = locator->Get(hit->handle);
          if (__builtin_expect(loc.state == HandleLocatorState::kFile &&
                                   loc.file_number != 0, 1)) {
            const bool skip_filters = true;
            bool probed = false;
            s = probe_file_number(loc.file_number, skip_filters, &probed);
            if (!s.ok() && !s.IsNotFound()) return s;
            if (probed) {
              if (st.Terminal()) {
                EpochGetProfAdd(5, t_rc);
                return FinishGet(&st);
              }
              SampledAdd(metrics_.get_direct_probe_full_key_miss);
            }
          }
          // The overlay names the newest record of this identity, but the
          // full-key check could not conclude (snapshot older than the
          // flush, or a 16-bit alias): only the route-local walk decides.
          need_fallback = true;
        }
      }
      if (!overlay_hit) {
        uint64_t b1 = 0;
        uint64_t b2 = 0;
        index->CandidateBuckets(hash, &b1, &b2);
        const RouteTrustState trust =
            static_cast<RouteTrustState>(route_view.trust);
        const DirtyBucketBitset* dirty = route_view.dirty;
        fast_path = RouteFastPathUsable(
            trust, dirty != nullptr && dirty->Test(b1),
            dirty != nullptr && dirty->Test(b2));
        if (trust == RouteTrustState::kPartiallyUntrusted) {
          if (__builtin_expect(fast_path, 1)) {
            SampledAdd(metrics_.get_partial_clean_lookup);
          } else {
            SampledAdd(metrics_.get_partial_dirty_fallback);
          }
        }
        if (fast_path) {
          // One probe classifies the authority of the answer (design section
          // 13.1): an exact hit or a fingerprint candidate resolves through
          // the locator to a single SST (the SST-level full-key check
          // decides); anything else is an authoritative miss.
          const HandleProbe probe = index->ProbeHandle(hash, b1, b2);
          EpochGetProfAdd(5, t_rc);

          if (__builtin_expect(probe.kind == HandleProbe::Kind::kExactHit ||
                                       probe.kind == HandleProbe::Kind::kCandidate,
                                   1)) {
            SampledAdd(metrics_.get_cuckoo_hit);
            if (probe.kind == HandleProbe::Kind::kExactHit) {
              SampledAdd(metrics_.get_probe_exact_hit);
            } else {
              SampledAdd(metrics_.get_probe_candidate);
            }
            Handle selected_handle = probe.handle;
            if (selected_handle == kHandleNull && checked_bottom) {
              return FinishGet(&st);
            }
            const HandleLocatorEntry& loc = locator->Get(selected_handle);
            TraceIdentityEvent("read-probe", HandleFingerprint(hash.high64),
                               HandleAuxBits(hash.high64), loc.file_number,
                               selected_handle);
            if (__builtin_expect(loc.state == HandleLocatorState::kFile &&
                                     loc.file_number != 0,
                                 1)) {
              // The Cuckoo/locator resolves only non-bottom SSTs, and this
              // trusted hit names the identity's authoritative file (or a
              // 16-bit fingerprint candidate; observed false-positive rate
              // 112/4.98M). The SST-level full-key check still arbitrates, so
              // the bloom pre-filter is pure overhead here: it would almost
              // always report "maybe present" for a fingerprint hit, and a
              // rare false positive only costs one extra index/data read.
              const bool skip_filters = true;
              bool probed = false;
              s = probe_file_number(loc.file_number, skip_filters, &probed);
              if (!s.ok() && !s.IsNotFound()) return s;
              if (probed) {
                if (st.Terminal()) {
                  return FinishGet(&st);
                }
                // Hit-miss: the fingerprint matched but the SST does not hold
                // a visible version of the full key. This is a normal
                // full-key miss and must fall back, never count as
                // authoritative (design section 7.3).
                SampledAdd(metrics_.get_direct_probe_full_key_miss);
                need_fallback = true;
              } else {
                // The locator names a file the index no longer tracks; the
                // fallback over the live files stays safe.
                need_fallback = true;
              }
          } else {
              // Retired/invalid locator entries are never terminal; search the
              // route from newest to oldest.
              need_fallback = true;
            }
          } else if (probe.kind == HandleProbe::Kind::kUntrusted) {
            // The probe landed on evidence that cannot be arbitrated locally
            // (a dirty bucket pair, or an entry whose identity was never
            // resolved). Never treat the unanswered probe as authoritative.
            SampledAdd(metrics_.get_probe_untrusted);
            need_fallback = true;
          } else {
            // Authoritative miss (design section 7.2) requires BOTH candidate
            // buckets to be trusted AND a complete range plane. A complete
            // range plane proves every non-bottom SST holds no newer version of
            // the key in this read view, so the route walk can be skipped. A
            // missing/incomplete range plane is an evidence gap (docs/
            // epoch_simple_unified_design.md "Reopen"): the covering tombstone
            // watermark cannot be established, so the Cuckoo miss must NOT be
            // treated as authoritative - only the native tombstone-aware
            // route-local fallback may decide.
            const bool range_ready = route_view.range_complete;
            if (!range_ready) {
              SampledAdd(metrics_.get_probe_untrusted);
              need_fallback = true;
            } else {
              SampledAdd(metrics_.get_probe_clean_miss);
              SampledAdd(metrics_.get_authoritative_miss);
              s = probe_bottom();
              if (!s.ok() && !s.IsNotFound()) return s;
              checked_bottom = true;
            }
          }
        } else {
          EpochGetProfAdd(5, t_rc);
          // Dirty candidate bucket(s) or an Untrusted route: the Cuckoo
          // conclusion is never consulted; the route-local fallback keeps
          // the read correct (docs section 3.3).
          if (trust == RouteTrustState::kUntrusted) {
            SampledAdd(metrics_.get_untrusted_fallback);
          }
          need_fallback = true;
        }
      }  // !overlay_hit
    } else {
      // Untrusted route (index == nullptr): always fallback.
      SampledAdd(metrics_.get_untrusted_fallback);
      need_fallback = true;
    }
  }

  // 3.5. Route-local fallback (docs section 5.5): only the files of this
  // key's route, newest to oldest across stage0..stage(H-1).
  if (need_fallback) {
    // Sampled like every other Get-path counter: an unconditional shared
    // atomic RMW per fallback Get measurably degrades multi-thread scaling
    // (cache-line ping-pong). The counter is diagnostic; `EpochFallbackGets`
    // is an estimate unless tests force the sampling shift to zero.
    SampledAddImmediate(&g_epoch_fallback_gets);
    RecordRouteFallbackCost(route);
    for (uint32_t level = 0; level < snap->num_levels(); level++) {
      const uint64_t partition = snap->PathPartition(route, level);
      const auto& files = snap->PartitionFiles(level, partition);
      // Partition files are stored oldest-first; reads must probe newest
      // first so a stale value can never terminate before a newer version.
      for (auto it = files.rbegin(); it != files.rend(); ++it) {
        SampledAdd(metrics_.get_fallback_sst_probes);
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
    s = probe_bottom();
    if (!s.ok() && !s.IsNotFound()) return s;
  }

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
  if (!is_latest || !options_.enable_epoch_slab) {
    for (size_t i = 0; i < n; ++i) {
      (*statuses)[i] = Get(read_options, sv, snapshot, is_latest, keys[i],
                           values[i], callback);
    }
    return Status::OK();
  }
  const EpochSnapshot* snap = sv->epoch_snapshot.get();
  if (snap == nullptr) {
    for (size_t i = 0; i < n; ++i) {
      (*statuses)[i] = FullL0OracleGet(read_options, sv, snapshot, keys[i],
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

Status EpochEngine::BuildSstFromEntries(
    const MutableCFOptions& moptions, const FileOptions& fopts,
    InternalIterator* point_iter,
    std::vector<std::unique_ptr<FragmentedRangeTombstoneIterator>>
        range_del_iters,
    bool write_range_tombstones, uint64_t file_number, FileMetaData* meta,
    const std::vector<SequenceNumber>& snapshots, SequenceNumber job_snapshot,
    SnapshotChecker* snapshot_checker, bool preserve_range_tombstones,
    std::string* route_side_block, bool flush_output) {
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
  if (status.ok() && route_side_block != nullptr) {
    const auto it = tp.user_collected_properties.find(
        kRouteSideBlockPropertyName);
    route_side_block->clear();
    if (it != tp.user_collected_properties.end()) {
      *route_side_block = it->second;
    }
  }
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
  for (const auto& input : tree_inputs) {
    if (input.smallest_internal_key.empty() ||
        input.largest_internal_key.empty()) {
      unbounded = true;
      break;
    }
    if (hull_lo.empty() ||
        icmp.Compare(Slice(input.smallest_internal_key), Slice(hull_lo)) < 0) {
      hull_lo = input.smallest_internal_key;
    }
    if (hull_hi.empty() ||
        icmp.Compare(Slice(input.largest_internal_key), Slice(hull_hi)) > 0) {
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
          icmp.Compare(Slice(candidate.largest_internal_key),
                       Slice(hull_lo)) >= 0 &&
          icmp.Compare(Slice(candidate.smallest_internal_key),
                       Slice(hull_hi)) <= 0;
      if (!intersects) continue;
      consumed[i] = true;
      changed = true;
      if (icmp.Compare(Slice(candidate.smallest_internal_key),
                       Slice(hull_lo)) < 0) {
        hull_lo = candidate.smallest_internal_key;
      }
      if (icmp.Compare(Slice(candidate.largest_internal_key),
                       Slice(hull_hi)) > 0) {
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

  // Physical-file trivial moves are intentionally disabled. Every task that
  // consumes an SST must open the inputs, merge the records, and seal a fresh
  // output. This keeps side-block metadata, handle relocation, and Version
  // lifecycle on one protocol path; it also guarantees the output stream is
  // scanned once per distinct user key when constructing FileDelta.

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

    // A sink always uses the regular merge path so file deletion, side-block
    // generation, and locator retirement share one lifecycle. PickSink never
    // names an empty route, so the merge set always contains real SSTs.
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
    // Carry the logical leaf kind into each native output builder. Scatter
    // leaves persist route evidence; sink leaves retire their keys into
    // bottom and therefore emit no route side block.
    std::vector<bool> emit_side_block;
    emit_side_block.reserve(task->job->GetSubcompactionCount());
    if (!task->ordered_leaves.empty() &&
        task->ordered_leaves.size() == task->job->GetSubcompactionCount()) {
      for (const auto& leaf : task->ordered_leaves) {
        emit_side_block.push_back(
            leaf.first.first != snapshot->num_levels());
      }
    } else {
      bool has_nonbottom_leaf = false;
      for (const auto& leaf : task->leaves) {
        if (leaf.first != snapshot->num_levels()) {
          has_nonbottom_leaf = true;
          break;
        }
      }
      emit_side_block.assign(task->job->GetSubcompactionCount(),
                            has_nonbottom_leaf);
    }
    task->job->SetEpochRouteSideBlockOutputs(emit_side_block);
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
    task->single_pass_side_blocks.resize(
        task->single_pass_file_numbers.size());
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
    std::vector<bool> emit_side(task->single_pass_file_numbers.size(), true);
    for (size_t i = 0; i < lanes.size(); ++i) {
      const bool is_stage = lanes[i].first != H;
      const size_t root = task->single_pass_lane_roots[i];
      for (size_t lane = root; lane < emit_side.size(); ++lane) {
        if (lane != root && task->single_pass_lane_rollover[lane - 1] != lane) {
          break;
        }
        emit_side[lane] = is_stage;
        if (task->single_pass_lane_rollover[lane] == lane) break;
      }
    }
    task->single_pass_metas.resize(task->single_pass_file_numbers.size());
    task->single_pass_properties.resize(task->single_pass_file_numbers.size());
    task->single_pass_side_blocks.resize(
        task->single_pass_file_numbers.size());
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
        &task->single_pass_side_blocks, task->epoch_snapshots,
        task->epoch_earliest_write_conflict_snapshot, job_snapshot,
        task->epoch_snapshot_checker, moptions.paranoid_file_checks,
        cfd_->internal_stats(), nullptr, db_->io_tracer_,
        SeqnoToTimeMapping(), Env::IO_LOW, &emit_side,
        &task->single_pass_lane_rollover);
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
  std::vector<bool> emit_side(lane_count, false);
  for (uint32_t i = first_leaf; i <= last_leaf; ++i) {
    const bool is_stage = ordered[i].first.first != H;
    for (size_t l = task->single_pass_lane_roots[i] - lane_begin;
         l < lane_count; ++l) {
      emit_side[l] = is_stage;
      if (task->single_pass_lane_rollover[lane_begin + l] == lane_begin + l) {
        break;
      }
    }
  }
  std::vector<FileMetaData> metas(lane_count);
  std::vector<TableProperties> properties(lane_count);
  std::vector<std::string> side_blocks(lane_count);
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
      &metas, &properties, &side_blocks, task->epoch_snapshots,
      task->epoch_earliest_write_conflict_snapshot, job_snapshot,
      task->epoch_snapshot_checker, moptions.paranoid_file_checks,
      cfd_->internal_stats(), nullptr, db_->io_tracer_, SeqnoToTimeMapping(),
      Env::IO_LOW, &emit_side, &lane_rollover, &range_del_agg,
      task->compaction.get());
  const auto build_end = std::chrono::steady_clock::now();
  if (!s.ok()) {
    SetTaskRunStatus(task, s);
  } else {
    for (size_t l = 0; l < lane_count; ++l) {
      const size_t g = lane_begin + l;
      task->single_pass_metas[g] = std::move(metas[l]);
      task->single_pass_properties[g] = std::move(properties[l]);
      task->single_pass_side_blocks[g] = std::move(side_blocks[l]);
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
  std::map<uint64_t, std::vector<RouteSideSection>> output_side_blocks;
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
    std::shared_ptr<const TableProperties> props;
    std::string single_side_bytes;
    Status ps;
    if (task->single_pass) {
      for (size_t i = 0; i < task->single_pass_metas.size(); ++i) {
        if (task->single_pass_metas[i].fd.GetNumber() ==
            meta->fd.GetNumber()) {
          props = std::make_shared<TableProperties>(
              task->single_pass_properties[i]);
          single_side_bytes = task->single_pass_side_blocks[i];
          break;
        }
      }
      if (props == nullptr) {
        task->run_status = Status::Corruption(
            "epoch compaction: missing single-pass output properties");
        return;
      }
    } else {
      ps = pinned_version->GetTableProperties(&props, meta);
      if (!ps.ok()) {
        task->run_status = ps;
        return;
      }
    }
    // Bottom outputs are the sink's physical truth. Their keys retire from
    // the non-bottom locator, so a bottom file never contributes route
    // side-block evidence to the in-memory acceleration set.
    if (props != nullptr && leaf.first != H) {
      const auto pit = props->user_collected_properties.find(
          kRouteSideBlockPropertyName);
      const Slice side_slice = !single_side_bytes.empty()
                                   ? Slice(single_side_bytes)
                                   : (pit != props->user_collected_properties.end()
                                          ? Slice(pit->second)
                                          : Slice());
      if (!side_slice.empty()) {
        std::vector<RouteSideSection> sections;
        ps = DecodeRouteSideBlock(
            side_slice, cfd_->GetID(), ref.file_number,
            *cfd_->user_comparator(), &sections);
        if (!ps.ok()) {
          task->run_status = ps;
          return;
        }
        output_side_blocks.emplace(ref.file_number, std::move(sections));
      }
    }
    slot.push_back(std::move(ref));
  }

  // Sink retire evidence: decode the point side blocks of every consumed
  // non-bottom input to know exactly which (fingerprint, aux, handle)
  // entries must leave the route Cuckoo. This metadata was sealed with the
  // input SST itself: no data block is re-read, no key is looked up and no
  // route bucket space is swept. A missing/undecodable block is tolerated:
  // the locator retire still makes those reads fall back to bottom.
  std::map<uint64_t, std::vector<RouteHandleIndex::CompactChange>>
      retire_entries;
  if (!task->sink_routes.empty()) {
    VersionStorageInfo* input_storage = pinned_version->storage_info();
    for (const SstRef& ref : task->merge_inputs) {
      if (ref.file_number == 0 ||
          ref.logical_level == static_cast<int32_t>(H)) {
        continue;  // bottom inputs never entered the point Cuckoo
      }
      const FileMetaData* meta =
          input_storage != nullptr
              ? input_storage->GetFileMetaDataByNumber(ref.file_number)
              : nullptr;
      if (meta == nullptr) continue;
      std::shared_ptr<const TableProperties> props;
      Status ps = pinned_version->GetTableProperties(&props, meta);
      if (!ps.ok() || props == nullptr) continue;
      const auto pit =
          props->user_collected_properties.find(kRouteSideBlockPropertyName);
      if (pit == props->user_collected_properties.end()) continue;
      std::vector<RouteSideSection> sections;
      ps = DecodeRouteSideBlock(Slice(pit->second), cfd_->GetID(),
                                ref.file_number, *cfd_->user_comparator(),
                                &sections);
      if (!ps.ok()) continue;
      for (const auto& section : sections) {
        if (section.kind != kRouteSidePoint5B ||
            task->sink_routes.count(section.route) == 0) {
          continue;
        }
        auto& out = retire_entries[section.route];
        for (const auto& record : section.points) {
          if (record.handle_code <= kHandleCodeMarker) continue;
          out.push_back(RouteHandleIndex::CompactChange{
              record.fingerprint, record.aux,
              DecodeHandleCode(record.handle_code)});
        }
      }
    }
  }

  // Build the immutable file-level compaction patch. The native iterator has
  // already produced closed output files and their side-block evidence; no
  // processed-key side channel or history walk is needed.
  auto patch = std::make_shared<MetadataPatch>();
  patch->base_record_seq = task->source_record_seq;
  patch->side_blocks = std::move(output_side_blocks);
  patch->retire_entries = std::move(retire_entries);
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
  // Restrict locator maintenance to routes named by this task's output side
  // blocks or sink set. No complete route-universe walk is needed.
  std::set<uint64_t> affected_routes = task->sink_routes;
  for (const auto& output : patch->side_blocks) {
    for (const auto& section : output.second) affected_routes.insert(section.route);
  }
  for (uint64_t route : affected_routes) {
    const RouteState* state = snapshot->route_state(route);
    if (state == nullptr || state->projection == nullptr) {
      continue;
    }
    if (task->sink_routes.count(route) != 0) {
      patch->base_route_epoch.emplace(route, state->rebase_generation);
      continue;
    }
    // Handle-retire remap (docs/epoch_simple_unified_design.md section 9):
    // the output side block names its own output handle per point. The install
    // hook rewrites every resident entry that still names a consumed file to
    // that output handle and retires the consumed handles; no per-file
    // relocate forwarding is needed.
    if (!state->projection->location_complete()) {
      // An incomplete handle image cannot be remapped. Compaction cannot
      // manufacture one without a fresh side-block rebuild, so publish an
      // explicit trust-loss transition and keep all physical evidence in
      // the live Version for that rebuild.
      patch->trust_loss_routes.insert(route);
      patch->base_route_epoch.emplace(route, state->rebase_generation);
      continue;
    }
    std::set<Handle> consumed_handles;
    for (Handle h = 1; h <= state->projection->location->locator->size(); ++h) {
      const HandleLocatorEntry& loc =
          state->projection->location->locator->Get(h);
      if (loc.state == HandleLocatorState::kFile &&
          consumed_files.count(loc.file_number) != 0) {
        consumed_handles.insert(h);
      }
    }
    if (!consumed_handles.empty()) {
      patch->base_route_epoch.emplace(route, state->rebase_generation);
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
  if (sideblock_registry_ != nullptr && task->metadata_patch != nullptr) {
    // Abandoned outputs never install: release their exclusive claims so the
    // 8-bit namespace does not leak. Cursor floors stay monotonic.
    for (const auto& fact : task->metadata_patch->files_add) {
      if (fact.file_number != 0) {
        sideblock_registry_->ReleaseFile(fact.file_number);
      }
    }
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
    for (const auto& item : task.metadata_patch->base_route_epoch) {
      const RouteState* state = current.route_state(item.first);
      if (state == nullptr || state->rebase_generation != item.second) {
        return Status::Incomplete(
            "epoch compaction patch: stale route image");
      }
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
    CompactionTask* task, const EpochSnapshot& current, EpochSnapshot* next,
    std::vector<RouteCapacityTransition>* transitions) {
  const auto& plan = task->plan;
  const uint32_t H = task->source->num_levels();
  std::set<uint64_t> task_consumed_files;
  for (const auto& ref : task->merge_inputs) {
    if (ref.file_number != 0) task_consumed_files.insert(ref.file_number);
  }
  const auto output_is_bottom = [&](uint64_t file_number) {
    for (const auto& item : task->outputs) {
      if (item.first.first != H) continue;
      for (const auto& ref : item.second) {
        if (ref.file_number == file_number) return true;
      }
    }
    return false;
  };

  // ---- sink route state: handle retire (Stage 3) ----
  //
  // A sink retires every handle whose locator entry still names a file this
  // task consumed (locator truth, O(#handles)). No per-key
  // exit list is built anywhere: the merge supplies none, and ApplySink
  // performs no key loop (file-level delta A4). Handles re-homed by a flush
  // that raced the compaction name a different (live) file and survive;
  // stale compact entries over retired handles read as absent through
  // retired-handle validation (rule 5).
  std::map<uint64_t, std::shared_ptr<const RouteState>> next_states;
  if (!task->sink_routes.empty() && options_.enable_epoch_slab) {
    // Physical files this task consumes: the merge inputs plus the route's
    // bottom overlaps (already folded into merge_inputs at plan time, but
    // listed explicitly for trivial tasks that carry no merge set).
    std::set<uint64_t> consumed_files;
    for (const SstRef& ref : task->merge_inputs) {
      if (ref.file_number != 0) consumed_files.insert(ref.file_number);
    }
    // Every task has an immutable patch prepared by the planner/worker. The
    // install hook applies its file-level facts only; it never
    // reconstructs ownership from a secondary image.
    if (task->metadata_patch == nullptr) {
      return Status::Corruption(
          "epoch compaction: task has no metadata patch");
    }
    const auto sinkloop_start = std::chrono::steady_clock::now();
    for (uint64_t route : task->sink_routes) {
      // Retire against the evolving snapshot, not the batch base: a flush
      // delta earlier in this same install batch has already repointed the
      // resident entry of any identity it wrote (newest-wins), and cloning
      // the base projection here would discard that update when the sink
      // state is committed into `next`, resurrecting the consumed handle and
      // clearing an identity that a live newer record still owns.
      const RouteState* old_state = next->route_state(route);
      const std::shared_ptr<CapacityToken> old_token =
          old_state != nullptr ? old_state->cuckoo_token : nullptr;

      // A bottom/range-only route may be present in the physical sink set
      // without ever having a point projection. There are no handles to
      // retire or dirty sources to transfer for such a route; its physical
      // bottom facts remain the sole evidence. Do not fail the whole sink
      // merely because this route has no point consumer.
      if (old_state == nullptr || old_state->projection == nullptr) {
        continue;
      }

      // Projection-native sink: retire handles from locator/file facts and
      // remove their compact Cuckoo entries. This is the sole sink exit path
      // for routes that have adopted the new projection; it performs no
      // auxiliary owner or key-history lookup.
      if (old_state->projection->location_complete()) {
        // Pending overlay identities must be arbitrated by the sink sweep
        // (their handles can be consumed here); fold them into the core
        // before computing the retired set.
        std::shared_ptr<const RouteProjection> base_projection =
            old_state->projection;
        if (base_projection->overlay != nullptr) {
          Status materialized = MaterializeRouteOverlay(
              *base_projection, /*reuse_core=*/false,
              old_state->generation + 1, &base_projection);
          if (!materialized.ok()) return materialized;
        }
        const auto& location = *base_projection->location;
        std::vector<Handle> retired;
        for (Handle h = 1; h <= location.locator->size(); ++h) {
          const HandleLocatorEntry& entry = location.locator->Get(h);
          if (entry.state == HandleLocatorState::kFile &&
              consumed_files.count(entry.file_number) != 0) {
            retired.push_back(h);
          }
        }
        auto updated = std::make_shared<RouteState>(*old_state);
        auto projection = std::make_shared<RouteProjection>(
            *base_projection);
        const uint64_t generation = old_state->generation + 1;
        auto locator = std::make_shared<LocatorDirectory>();
        Status status = location.locator->Retire(retired, generation,
                                                 locator.get());
        if (!status.ok()) return status;
        HandleRefTable refs;
        status = location.refs->ReleaseHandles(location.locator->size(),
                                               retired, &refs);
        if (!status.ok()) return status;
        auto next_location = std::make_shared<RouteLocationPlane>(location);
        next_location->locator = std::move(locator);
        next_location->refs = std::make_shared<const HandleRefTable>(
            std::move(refs));
        projection->location = std::move(next_location);
        if (projection->cuckoo != nullptr && !retired.empty()) {
          // Sunk keys are now represented by the bottom range. Retire their
          // route-local compact entries from the consumed files' point
          // evidence so reads of a fully-sunk class go directly to the
          // bottom instead of hunting candidates in live files. This is a
          // bounded candidate-pair update: no bucket/slot sweep, no per-key
          // lookup and no second SST scan.
          //
          // The retire is sound by the handle check: a resident entry matches
          // only when its newest indexed record is itself being re-homed to
          // bottom. A bucket slot matches on the 16-bit fingerprint only, so
          // it can also serve fingerprint-aliased identities whose newest
          // records live in other files; the index therefore seals such slots
          // with a marker (fallback for the whole class) instead of zeroing
          // them. Only stash entries carry the exact identity signature and
          // are removed outright. See RouteHandleIndex::RemoveCompactHandles.
          std::set<Handle> retired_set(retired.begin(), retired.end());
          const std::vector<RouteHandleIndex::CompactChange>* entries = nullptr;
          if (task->metadata_patch != nullptr) {
            const auto it = task->metadata_patch->retire_entries.find(route);
            if (it != task->metadata_patch->retire_entries.end()) {
              entries = &it->second;
            }
          }
          if (entries != nullptr && !entries->empty()) {
            auto index = projection->cuckoo->Clone();
            index->RemoveCompactHandles(*entries, retired_set);
            projection->cuckoo = std::move(index);
          }
        }
        projection->generation = generation;
        updated->projection = std::move(projection);
        updated->generation = generation;
        auto sink_emp = next_states.emplace(
            route, std::shared_ptr<const RouteState>(std::move(updated)));
        TraceRouteOp(route, "sink-clear", sink_emp.first->second.get(), 0,
                     retired.size());
        continue;
      }
      // A partial projection has no complete locator image, so the sink
      // cannot safely retire individual handles. It can still perform the
      // file-level evidence transition: the route is published Untrusted with
      // its range/location evidence retained for fallback. Capacity is
      // released immediately; the ordinary monitor rebuilds from live SST
      // evidence once the route is selected again.
      auto updated = std::make_shared<RouteState>(*old_state);
      auto projection = std::make_shared<RouteProjection>(*old_state->projection);
      projection->trust = RouteTrustState::kUntrusted;
      projection->cuckoo.reset();
      projection->overlay.reset();
      projection->dirty_buckets.reset();
      projection->capacity = 0;
      projection->generation = old_state->generation + 1;
      updated->projection = std::move(projection);
      updated->cuckoo_token.reset();
      updated->generation = old_state->generation + 1;
      updated->rebase_generation = old_state->rebase_generation + 1;
      auto sink_partial = next_states.emplace(
          route, std::shared_ptr<const RouteState>(std::move(updated)));
      TraceRouteOp(route, "sink-untrusted", sink_partial.first->second.get(), 0,
                   0);
      transitions->push_back(
          RouteCapacityTransition{route, old_token, nullptr});
    }
    cmetrics_.install_sinkloop_ns.fetch_add(
        static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::steady_clock::now() - sinkloop_start)
                .count()),
        std::memory_order_relaxed);
  }

  // A physical handle cannot be represented by one locator entry when the
  // output split it across several leaves.  Apply the precomputed trust-loss
  // facts before remaps and persist a complete route snapshot; leaving the
  // old reader index live would make it point at consumed files.
  if (task->metadata_patch != nullptr &&
      !task->metadata_patch->trust_loss_routes.empty()) {
    for (uint64_t route : task->metadata_patch->trust_loss_routes) {
      const RouteState* old_state = next->route_state(route);
      if (old_state == nullptr) continue;
      const std::shared_ptr<CapacityToken> old_token =
          old_state->cuckoo_token;
      if (old_state->projection == nullptr) {
        return Status::Corruption(
            "epoch compaction: trust-loss route lacks projection evidence");
      }
      auto updated = std::make_shared<RouteState>(*old_state);
      auto projection = std::make_shared<RouteProjection>(*old_state->projection);
      projection->cuckoo.reset();
      projection->overlay.reset();
      projection->dirty_buckets.reset();
      projection->trust = RouteTrustState::kUntrusted;
      projection->capacity = 0;
      projection->generation = old_state->generation + 1;
      updated->projection = std::move(projection);
      updated->cuckoo_token.reset();
      updated->generation = old_state->generation + 1;
      updated->rebase_generation = old_state->rebase_generation + 1;
      next->SetRouteState(
          route, std::shared_ptr<const RouteState>(std::move(updated)));
      TraceRouteOp(route, "trust-loss", next->route_state(route), 0, 0);
      transitions->push_back(
          RouteCapacityTransition{route, old_token, nullptr});
    }
  }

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
      auto state = next_states.find(route);
      if (state != next_states.end() && state->second != nullptr) {
        next->SetRouteState(route, state->second);
      }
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

  // ---- scatter handle remap + retire (docs section 9) -------------------
  // Every output point section names its output handle; the hook applies the
  // per-key conditional remap (resident handle naming a consumed file ->
  // output handle) and then retires the consumed handles from the locator.
  // A concurrent flush's entry names a different, live file and survives.
  if (options_.enable_epoch_slab && !task->leaves.empty()) {
    for (const auto& sunk : next_states) {
      next->SetRouteState(sunk.first, sunk.second);
    }
    std::set<uint64_t> consumed;
    for (const SstRef& ref : task->merge_inputs) {
      if (ref.file_number != 0) consumed.insert(ref.file_number);
    }
    struct OutputRemap {
      uint64_t file_number = 0;
      Handle handle = kHandleNull;
      std::vector<RouteHandleIndex::CompactChange> records;
    };
    std::map<uint64_t, std::vector<OutputRemap>> outputs_by_route;
    if (task->metadata_patch != nullptr) {
      for (const auto& output : task->metadata_patch->side_blocks) {
        for (const auto& section : output.second) {
          if (section.kind != kRouteSidePoint5B || section.points.empty()) {
            continue;
          }
          if (task->metadata_patch->trust_loss_routes.count(section.route) !=
              0) {
            continue;
          }
          if (task->sink_routes.count(section.route) != 0) {
            continue;
          }
          const Handle handle =
              DecodeHandleCode(section.points.front().handle_code);
          if (handle == kHandleNull) continue;
          OutputRemap remap;
          remap.file_number = output.first;
          remap.handle = handle;
          remap.records.reserve(section.points.size());
          for (const auto& point : section.points) {
            if (point.handle_code <= kHandleCodeMarker) continue;
            remap.records.push_back(RouteHandleIndex::CompactChange{
                point.fingerprint, point.aux, handle});
          }
          outputs_by_route[section.route].push_back(std::move(remap));
        }
      }
    }
    struct ScatterRouteJob {
      uint64_t route = 0;
      std::vector<OutputRemap> outputs;
      const RouteState* old_state = nullptr;
      std::shared_ptr<RouteState> updated;
      Status status;
      uint64_t trace_file_number = 0;
      size_t consumed_count = 0;
    };
    std::vector<ScatterRouteJob> scatter_jobs;
    scatter_jobs.reserve(outputs_by_route.size());
    for (auto& item : outputs_by_route) {
      const uint64_t route = item.first;
      const RouteState* old_state = next->route_state(route);
      if (old_state == nullptr || old_state->projection == nullptr) {
        return Status::Corruption(
            "epoch compaction: scatter output lacks route projection");
      }
      if (!old_state->projection->location_complete()) {
        // Partial/untrusted projections intentionally have no complete
        // locator image. Their physical facts are superseded by the
        // route-local fallback/trust-loss state transition applied above; do
        // not reject the whole compaction merely because no remap can be
        // validated for this route.
        if (old_state->projection->trust != RouteTrustState::kAvailable) {
          continue;
        }
        return Status::Corruption(
            "epoch compaction: scatter state lacks projection evidence");
      }
      ScatterRouteJob job;
      job.route = route;
      job.outputs = std::move(item.second);
      job.old_state = old_state;
      scatter_jobs.push_back(std::move(job));
    }
    // Every route's scatter rewrite is a pure function of its old immutable
    // state and its own records; the routes do not interact. Build the new
    // states on the pool (the install slot today is the write-path critical
    // section) and publish them in the original order below.
    auto build_scatter_route = [&](size_t job_index) {
      ScatterRouteJob& job = scatter_jobs[job_index];
      const RouteState* old_state = job.old_state;
      // Pending overlay identities must participate in the conditional
      // remap (their handles can name a consumed file); fold them in first.
      std::shared_ptr<const RouteProjection> base_projection =
          old_state->projection;
      if (base_projection->overlay != nullptr) {
        Status materialized = MaterializeRouteOverlay(
            *base_projection, /*reuse_core=*/false, old_state->generation + 1,
            &base_projection);
        if (!materialized.ok()) {
          job.status = materialized;
          return;
        }
      }
      const auto& location = *base_projection->location;
      // Retire is locator truth: a handle re-homed by a racing flush names a
      // different (live) file and is deliberately kept.
      std::set<Handle> consumed_handles;
      for (Handle h = 1; h <= location.locator->size(); ++h) {
        const HandleLocatorEntry& loc = location.locator->Get(h);
        if (loc.state == HandleLocatorState::kFile &&
            consumed.count(loc.file_number) != 0) {
          consumed_handles.insert(h);
        }
      }
      const uint64_t generation = old_state->generation + 1;
      auto projection = std::make_shared<RouteProjection>(*base_projection);
      // 1. Per-key conditional remap: resident entries naming consumed files
      //    are rewritten in place to the output handle. Entries with no
      //    resident slot, or naming a live (not consumed) file, are skipped.
      if (projection->cuckoo != nullptr && !consumed_handles.empty()) {
        // Output files partition the key range, so one identity can live in
        // at most one output: remap each output's records directly instead of
        // concatenating them (the per-call dedup already covers the repeated
        // versions inside one file's side block).
        auto index = projection->cuckoo->Clone();
        bool any = false;
        for (const auto& out : job.outputs) {
          if (out.records.empty()) continue;
          index->RemapCompactHandles(out.records, consumed_handles);
          any = true;
        }
        if (any) {
          projection->cuckoo = std::move(index);
        }
      }
      // 2. Locator: retire the consumed handles and adopt each output handle
      //    to its physical file in one generation step.
      const std::vector<Handle> retired(consumed_handles.begin(),
                                        consumed_handles.end());
      auto retired_locator = std::make_shared<LocatorDirectory>();
      Status ps = location.locator->Retire(retired, generation,
                                           retired_locator.get());
      if (!ps.ok()) {
        job.status = ps;
        return;
      }
      std::vector<HandleRemap> adopted;
      adopted.reserve(job.outputs.size());
      uint32_t new_size = retired_locator->size();
      for (const auto& out : job.outputs) {
        adopted.push_back(HandleRemap{out.handle, out.file_number});
        if (out.handle > new_size) new_size = out.handle;
      }
      auto locator = std::make_shared<LocatorDirectory>();
      ps = retired_locator->ExtendAndRemap(new_size, adopted, generation + 1,
                                           locator.get());
      if (!ps.ok()) {
        job.status = ps;
        return;
      }
      // 3. Refs: release every retired handle, increment every adopted one.
      HandleRefTable released;
      ps = location.refs->ReleaseHandles(location.locator->size(), retired,
                                         &released);
      if (!ps.ok()) {
        job.status = ps;
        return;
      }
      std::vector<Handle> increments;
      increments.reserve(adopted.size());
      for (const auto& remap : adopted) increments.push_back(remap.handle);
      auto refs = std::make_shared<HandleRefTable>();
      ps = released.ApplyBatch(new_size, increments, {}, refs.get());
      if (!ps.ok()) {
        job.status = ps;
        return;
      }
      auto next_location =
          std::make_shared<RouteLocationPlane>(location);
      next_location->locator = std::move(locator);
      next_location->refs = std::move(refs);
      projection->location = std::move(next_location);
      projection->generation = generation + 1;
      job.updated = std::make_shared<RouteState>(*old_state);
      job.updated->projection = std::move(projection);
      job.updated->generation = generation + 1;
      job.trace_file_number =
          job.outputs.empty() ? 0 : job.outputs.front().file_number;
      job.consumed_count = consumed_handles.size();
    };
    // Independent per-route rewrites: run them with spare pool threads; the
    // install-slot holder participates so a starved pool cannot stall it.
    ParallelForRoutes(scatter_jobs.size(), build_scatter_route);
    for (ScatterRouteJob& job : scatter_jobs) {
      if (!job.status.ok()) {
        return job.status;
      }
      next->SetRouteState(
          job.route, std::shared_ptr<const RouteState>(std::move(job.updated)));
      TraceRouteOp(job.route, "scatter", next->route_state(job.route),
                   job.trace_file_number, job.consumed_count);
    }

    // Range fragments are evidence-plane output just like point identities.
    // Native compaction may carry a tombstone section into a new SST even
    // when no handle relocation is required for that route.  Merge the
    // route-clipped output fragments into the immutable projection so the
    // next read publication does not depend on reopening the output SST.
    std::map<uint64_t, std::vector<RouteSideRangeRecord>> output_ranges;
    if (task->metadata_patch != nullptr) {
      for (const auto& output : task->metadata_patch->side_blocks) {
        for (const auto& section : output.second) {
          if (section.kind != kRouteSideRangeFragment) continue;
          auto& ranges = output_ranges[section.route];
          ranges.insert(ranges.end(), section.ranges.begin(),
                        section.ranges.end());
        }
      }
    }
    for (auto& item : output_ranges) {
      const uint64_t route = item.first;
      const RouteState* state = next->route_state(route);
      if (state == nullptr || state->projection == nullptr) {
        return Status::Corruption(
            "epoch compaction: range output lacks route projection");
      }
      auto projection = std::make_shared<RouteProjection>(*state->projection);
      std::vector<RouteSideRangeRecord> ranges;
      if (projection->range != nullptr) {
        ranges.reserve(projection->range->fragments.size() +
                       item.second.size());
        for (const auto& fragment : projection->range->fragments) {
          ranges.push_back(RouteSideRangeRecord{
              route, fragment.shape, fragment.sequence, fragment.start,
              fragment.end});
        }
      }
      ranges.insert(ranges.end(), item.second.begin(), item.second.end());
      Status normalized = NormalizeRouteSideRanges(
          route, *cfd_->user_comparator(), &ranges);
      if (!normalized.ok()) return normalized;
      auto evidence = std::make_shared<RouteRangeEvidence>();
      evidence->fragments.reserve(ranges.size());
      for (const auto& fragment : ranges) {
        evidence->fragments.push_back(RouteRangeEvidence::Fragment{
            fragment.shape, fragment.start, fragment.end, fragment.sequence});
      }
      projection->range = std::move(evidence);
      projection->generation = std::max(projection->generation,
                                        state->generation + 1);
      auto updated = std::make_shared<RouteState>(*state);
      updated->projection = std::move(projection);
      updated->generation = updated->projection->generation;
      next->SetRouteState(
          route, std::shared_ptr<const RouteState>(std::move(updated)));
    }
  }
  return Status::OK();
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
    // Native install (docs/epoch_simple_unified_design.md section 8): the
    // tasks ride a CompactionEpochDelta on their VersionEdit and are applied
    // by ProcessManifestWrites with the MANIFEST writer slot held. Validation
    // against the exact commit base, the COW snapshot mutation, the physical
    // file facts and the capacity records all happen there; this function
    // only builds the edit and calls LogAndApply.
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

  // route_states_ and the provisional capacity coordinator were created by
  // the constructor; the shared budget Q is finalized below after the route
  // count is known.

  auto snapshot = std::make_shared<EpochSnapshot>(fanout, H, route_count);

  // Hotness sampling state (docs section 9.1).
  route_heat_ = std::vector<std::atomic<uint64_t>>(route_count);
  for (auto& heat : route_heat_) {
    heat.store(0, std::memory_order_relaxed);
  }

  // Recovery is Version-only. The native Version live-file set is the sole
  // physical input; no Epoch delta stream is replayed.
  std::map<uint64_t, uint64_t> committed_capacity;
  snapshot->set_record_seq(0);
  next_record_seq_.store(1, std::memory_order_relaxed);

  // Native Version levels are the recovery directory. Epoch-managed output
  // files are added to the native Version; route placement is recovered from
  // their side sections below. Keep each live file as a recovery source.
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
  // Derive the immutable route view from the Version-backed file set and
  // route side blocks. A record whose compact identity cannot be arbitrated
  // against the live evidence is published dirty for its candidate pair and
  // therefore falls back without risking a wrong read.
  std::map<uint64_t, std::vector<RouteSideSection>> live_side_blocks;
  std::set<uint64_t> untrusted_routes;
  // Routes whose range plane cannot be established from the live tombstone
  // lane (docs "Reopen"): a tombstone SST without a decodable range section is
  // an evidence gap, NOT proof that the route has no tombstone. Such a route
  // keeps its point fast path but must never treat a Cuckoo miss as
  // authoritative; it is published with `range->complete = false` so Get falls
  // back to the native tombstone-aware route-local walk.
  std::set<uint64_t> range_gap_routes;
  auto mark_file_routes_untrusted = [&](const SstRef& ref) {
    if (ref.logical_level >= 0 &&
        static_cast<uint32_t>(ref.logical_level) < H) {
      for (uint64_t route = 0; route < route_count; ++route) {
        if (partition_map_.PathForRoute(
                route, static_cast<uint32_t>(ref.logical_level)) ==
            ref.logical_partition) {
          untrusted_routes.insert(route);
        }
      }
    }
  };
  // Bottom ranges are contiguous and key-ordered in both assignment modes, so
  // the routes a tombstone file can cover are exactly the closed id interval
  // between the bottom ids of its two bounds. Without usable bounds the only
  // safe answer is "every route may be affected".
  auto file_route_span = [&](const SstRef& ref, uint64_t* first,
                             uint64_t* last) -> bool {
    *first = 0;
    *last = route_count - 1;
    if (ref.smallest_internal_key.empty() || ref.largest_internal_key.empty()) {
      return true;
    }
    const Slice smallest_user =
        ExtractUserKey(Slice(ref.smallest_internal_key));
    const Slice largest_user =
        ExtractUserKey(Slice(ref.largest_internal_key));
    // GaussDB no-cross-table contract: same route key on both bounds means
    // the file covers exactly one route. docs/epoch_gaussdb_single_table_read_design.md
    // section 5 (O4).
    uint64_t single_route = 0;
    if (partition_map_.SingleRouteRange(smallest_user, largest_user,
                                        &single_route)) {
      *first = single_route;
      *last = single_route;
      return true;
    }
    // A route-assignment-overriding (table-hash) router is not key-ordered:
    // the id interval between the two bounds says nothing about coverage, so
    // the only sound span is "every route" (conservative).
    if (partition_map_.route_assignment_overridden()) {
      return true;
    }
    const uint64_t lo = partition_map_.AssignBottom(smallest_user);
    const uint64_t hi = partition_map_.AssignBottom(largest_user);
    *first = std::min(lo, hi);
    *last = std::min(std::max(lo, hi), route_count - 1);
    return true;
  };
  auto mark_file_routes_range_gap = [&](const SstRef& ref) {
    uint64_t first = 0;
    uint64_t last = 0;
    file_route_span(ref, &first, &last);
    for (uint64_t route = first; route <= last; ++route) {
      range_gap_routes.insert(route);
    }
  };
  // A tombstone file that does carry a decodable side block must still prove
  // that every route it can cover has an explicit range section: a covered
  // route without one is evidence loss, never "this route has no tombstone".
  // Without this an incomplete range block silently turns covered keys into
  // authoritative misses (the wide cross-route tombstone regression).
  auto audit_tombstone_range_sections =
      [&](const SstRef& ref, const std::vector<RouteSideSection>& sections) {
        if (ref.logical_level != kTombstoneSstLevel) return;
        uint64_t first = 0;
        uint64_t last = 0;
        file_route_span(ref, &first, &last);
        std::set<uint64_t> present;
        for (const auto& section : sections) {
          if (section.kind == kRouteSideRangeFragment) {
            present.insert(section.route);
          }
        }
        for (uint64_t route = first; route <= last; ++route) {
          if (present.count(route) == 0) range_gap_routes.insert(route);
        }
      };
  auto collect_live_file = [&](const SstRef& ref) -> Status {
    if (ref.file_number == 0 ||
        live_side_blocks.find(ref.file_number) != live_side_blocks.end()) {
      return Status::OK();
    }
    const FileMetaData* file_meta =
        cfd_->current()->storage_info()->GetFileMetaDataByNumber(
            ref.file_number);
    if (file_meta == nullptr) {
      return Status::Corruption("epoch projection: live file absent from Version");
    }
    std::shared_ptr<const TableProperties> props;
    Status ps = cfd_->current()->GetTableProperties(&props, file_meta);
    if (!ps.ok()) return ps;
    if (props == nullptr) {
      return Status::Corruption("epoch projection: missing table properties");
    }
    if (ref.logical_level == static_cast<int32_t>(H)) {
      // Sink files intentionally have no recovery side-block input. The
      // ordered bottom range is sufficient for the miss path.
      live_side_blocks.emplace(ref.file_number,
                               std::vector<RouteSideSection>{});
      return Status::OK();
    }
    const auto pit =
        props->user_collected_properties.find(kRouteSideBlockPropertyName);
    if (pit == props->user_collected_properties.end()) {
      // Bottom sink outputs intentionally have no point consumer. A tombstone
      // SST carries no point side block either (it is range-only evidence), so
      // a *missing* property on the tombstone lane is a range-plane evidence
      // gap: the affected routes may not conclude "no tombstone" from a
      // Cuckoo miss and must use the native tombstone-aware fallback (docs
      // "Reopen"). A missing side block on any other non-bottom file is local
      // point-evidence loss: keep the physical file in Version, but make every
      // route covered by its stage partition use the normal fallback path.
      if (ref.logical_level == kTombstoneSstLevel) {
        mark_file_routes_range_gap(ref);
        return Status::OK();
      }
      mark_file_routes_untrusted(ref);
      return Status::OK();
    }
    std::vector<RouteSideSection> sections;
    ps = DecodeRouteSideBlock(Slice(pit->second), cfd_->GetID(),
                              ref.file_number, *cfd_->user_comparator(),
                              &sections);
    if (!ps.ok()) {
      // The side block is a rebuild hint, not a correctness dependency. A
      // malformed block only disables acceleration for the routes covered by
      // this file; the ordinary route FIFO remains authoritative. On the
      // tombstone lane the same damage is a range-evidence gap (see above):
      // the native tombstone-aware fallback still decides, never a guessed
      // authoritative miss.
      if (ref.logical_level == kTombstoneSstLevel) {
        mark_file_routes_range_gap(ref);
      } else {
        mark_file_routes_untrusted(ref);
      }
      return Status::OK();
    }
    audit_tombstone_range_sections(ref, sections);
    live_side_blocks.emplace(ref.file_number, std::move(sections));
    return Status::OK();
  };
  std::sort(version_live_refs.begin(), version_live_refs.end(),
            [](const SstRef& a, const SstRef& b) {
              return EpochFileNewerThan(a, b);
            });
  for (const auto& ref : version_live_refs) {
    s = collect_live_file(ref);
    if (!s.ok()) return s;
  }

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

  // Recovery adopts the handle codes sealed in live side blocks. Raise each
  // route's claim floor before any post-open flush can reserve a new handle.
  if (sideblock_registry_ != nullptr) {
    for (const auto& file : live_side_blocks) {
      for (const auto& section : file.second) {
        if (section.kind != kRouteSidePoint5B) continue;
        for (const auto& point : section.points) {
          sideblock_registry_->NoteAdopted(
              section.route, DecodeHandleCode(point.handle_code));
        }
      }
    }
  }
  // Build the temporary recovery fan-in index once in canonical recency
  // order (docs "FIFO 顺序"): stage depth first, then epoch number
  // (EpochFileNewerThan). The global epoch-descending order above is *not* a
  // recency order across stages - a scatter output carries older data under a
  // freshly reserved epoch number - so every route's source list is re-sorted.
  // Recovery must not rescan every live SST for every route; this index is
  // discarded after the immutable route projections are built and is never
  // persisted.
  std::map<uint64_t, std::vector<const SstRef*>> refs_by_route;
  for (const SstRef& ref : version_live_refs) {
    const auto fit = live_side_blocks.find(ref.file_number);
    if (fit == live_side_blocks.end()) continue;
    std::set<uint64_t> routes_in_file;
    for (const auto& section : fit->second) routes_in_file.insert(section.route);
    for (uint64_t route : routes_in_file) {
      refs_by_route[route].push_back(&ref);
    }
  }
  for (auto& item : refs_by_route) {
    std::sort(item.second.begin(), item.second.end(),
              [](const SstRef* a, const SstRef* b) {
                return EpochFileNewerThan(*a, *b);
              });
  }
  // Capacity tier is Manifest metadata, never a fact derived from the live
  // side-block key count (docs/epoch_simple_unified_design.md "Reopen"):
  // "route capacity 的持久化契约固定为 route 级、常量大小的 committed
  // record ... recovery 先读取这些 committed records，再按记录中的 capacity
  // 构造 projection；只有从未产生过 committed record 的全新 route 才使用配置
  // C0." The last record per route (Version order) wins; a record is written
  // only by a publication that installed that route's projection, so the
  // recovered tier is exactly the tier that was admitted before close. A
  // route whose last record carries capacity 0 (evicted / trust loss) has no
  // resident table to reconstruct and keeps 0, i.e. it stays on the ordinary
  // route-local fallback exactly like a brand-new route.
  {
    const auto& all_route_capacities = db_->versions_->GetRouteCapacities();
    const auto cap_cf_it = all_route_capacities.find(cfd_->GetID());
    const epoch::RouteCapacityMap* committed =
        cap_cf_it == all_route_capacities.end() ? nullptr : &cap_cf_it->second;
    if (committed != nullptr) {
      for (const auto& item : *committed) {
        // Every committed tier this process has ever absorbed, so a later
        // publication of the same tier emits no redundant Manifest record.
        // A recorded 0 is kept as committed truth: it means the route had no
        // resident table when it was last committed (evicted / full trust
        // loss), so the next successful publication of a real table must
        // still write the tier change.
        committed_route_capacity_[item.first] = item.second.capacity;
        // A target tier is only ever taken from a real committed record. A
        // route with no record (or a record of 0) is rebuilt at the
        // configured C0 exactly like a brand-new route, which is precisely
        // what RebuildRouteSuites' absent-entry default does - so such a route
        // simply has no entry here.
        if (item.second.capacity != 0) {
          committed_capacity[item.first] = item.second.capacity;
        }
      }
    }
  }
  // Recovery is the whole-route scope of the 统一套件重建接口: it calls the same
  // capability as grow/shrink/repair, once per route, and then publishes the
  // results in one pass. The shared capability owns collection, evidence
  // classification and the builder call; this loop owns only the scope, the
  // target tier and the publication/token transfer (docs
  // epoch_simple_unified_design.md "统一套件重建接口"). The scanned side blocks
  // are already decoded above, so the loader below re-reads no SST: the seed
  // scan must stay the only per-file read of recovery.
  std::vector<RouteSuiteCandidate> suite_candidates;
  {
    RouteSuiteRequest request;
    request.loader = [&](uint64_t file_number,
                         std::vector<RouteSideSection>* sections) -> Status {
      const auto fit = live_side_blocks.find(file_number);
      // A file whose side block was missing or undecodable never entered the
      // map (collect_live_file classified its routes as untrusted or as a
      // range-plane gap). Reporting it as absent lets the shared capability
      // apply the same classification to the route-local view.
      if (fit == live_side_blocks.end()) {
        return Status::NotFound("epoch recovery: no decoded route side block");
      }
      *sections = fit->second;
      return Status::OK();
    };
    for (const auto& item : refs_by_route) {
      std::vector<std::pair<uint64_t, uint64_t>>& files =
          request.sources[item.first];
      files.reserve(item.second.size());
      for (const SstRef* ref : item.second) {
        files.emplace_back(ref->file_number, snapshot->record_seq());
      }
    }
    // A route whose physical data lives entirely in the ordered bottom lane
    // still owns an immutable empty trusted projection: its Cuckoo miss must
    // be authoritative instead of forcing the route-local fallback on every
    // read. Seed those routes with an empty source list so the shared rebuild
    // capability publishes the same empty image as every other route.
    for (uint64_t route = 0; route < route_count; ++route) {
      if (!snapshot->BottomFiles(route).empty()) {
        request.sources.emplace(
            route, std::vector<std::pair<uint64_t, uint64_t>>{});
      }
    }
    // The tier is the committed Manifest record, never a value re-derived from
    // the live key count or the side-block population (docs "Reopen").
    request.target_capacity = std::move(committed_capacity);
    request.range_gap_routes = std::move(range_gap_routes);
    s = RebuildRouteSuites(request, &suite_candidates);
    if (!s.ok()) return s;
  }

  for (RouteSuiteCandidate& candidate : suite_candidates) {
    const uint64_t route = candidate.route;
    // A trusted-by-partition source lost its point evidence: keep the physical
    // file in Version, but this route uses the ordinary route-local fallback
    // until a later rebuild. No guessed owner image is ever published.
    if (untrusted_routes.count(route) != 0) continue;
    // An unusable candidate (missing/damaged point evidence, or a builder
    // rejection) keeps its old projection; during recovery that means the
    // route opens with no resident table, i.e. on the ordinary fallback.
    if (!candidate.usable || candidate.projection == nullptr) continue;
    // An empty route still publishes the builder's empty trusted image (a
    // one-slot empty Cuckoo with a complete location plane) so a miss is
    // authoritative; only routes outside the rebuild scope stay stateless.
    std::shared_ptr<const RouteProjection> projection =
        std::move(candidate.projection);
    const RouteState* prior = snapshot->route_state(route);
    auto next = prior != nullptr ? std::make_shared<RouteState>(*prior)
                                 : std::make_shared<RouteState>();
    next->rebase_generation =
        (prior != nullptr ? prior->rebase_generation : 0) + 1;
    next->projection = std::move(projection);
    next->generation = next->projection->generation;
    if (next->projection->cuckoo != nullptr && next->projection->capacity != 0) {
      next->cuckoo_token =
          capacity_->TryReserveResident(route, next->projection->capacity);
    } else {
      next->cuckoo_token.reset();
    }
    if (next->projection->cuckoo != nullptr && next->cuckoo_token == nullptr) {
      // Shared-budget admission failed (docs "Reopen"): "当前共享 Q 不足时，
      // 保留历史 capacity 值但暂不 admission，对应 route 以 fallback-only
      // 状态打开，不能重新按 key 数量缩放"; "不得缩小其持久化 tier，也不得让
      // 恢复因为容量不足而破坏正确性". The DB therefore opens normally: this
      // route keeps its committed tier for a later, funded rebuild, but
      // publishes no resident table and serves the ordinary route-local
      // fallback until the coordinator can admit it. Every other route is
      // unaffected, and the historical tier is never rewritten here.
      auto fallback_mut = std::make_shared<RouteState>(*next);
      auto fallback_projection =
          std::make_shared<RouteProjection>(*next->projection);
      fallback_projection->cuckoo.reset();
      fallback_projection->overlay.reset();
      fallback_projection->dirty_buckets.reset();
      fallback_projection->trust = RouteTrustState::kUntrusted;
      fallback_mut->projection = std::move(fallback_projection);
      fallback_mut->cuckoo_token.reset();
      metrics_.capacity_admission_failure.fetch_add(1,
                                                    std::memory_order_relaxed);
      snapshot->SetRouteState(route, std::move(fallback_mut));
      continue;
    }
    snapshot->SetRouteState(route, std::move(next));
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
            "epoch engine: zero-file entry in a physical locator list");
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
  }

  // Range fragments are already route-clipped and persisted in the v1 side
  // block of the tombstone SST.  The Version-only builder above consumes
  // those sections alongside point evidence; reopening the tombstone lane
  // here would duplicate fragments and add an avoidable SST scan.

  // Publish before the DB installs its initial SuperVersion: the very first
  // SuperVersion must already pair the recovered Version with the recovered
  // EpochSnapshot (docs/epoch_publication_consistency.md section 9.3).
  // The caller (DBImpl::Recover) already holds the DB mutex and recovery is
  // single-threaded, so the snapshot is attached directly to the recovered
  // Version (the single authority under the native model).
  db_->mutex_.AssertHeld();
  snapshot->RefreshReadViews();
  if (cfd_ != nullptr && cfd_->current() != nullptr) {
    cfd_->current()->SetEpochSnapshot(std::move(snapshot));
  }

  // Warm the table readers so the first Cuckoo probe does not pay a serial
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
