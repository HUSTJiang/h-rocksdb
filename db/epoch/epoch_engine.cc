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
#include <unordered_set>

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
// Collects COW-copy counts of one flush publication into staging storage
// (design section 12); the writer gate guarantees a single active flush.
class FlushCowCollectorScope {
 public:
  explicit FlushCowCollectorScope(CowSnapshotStats* stats) {
    BeginCowCollection(stats);
  }
  ~FlushCowCollectorScope() { EndCowCollection(); }
};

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
const bool kEpochGetProfEnabled = std::getenv("EPOCH_GET_PROF") != nullptr;

// Get fast-path rdtsc stage profiler (EPOCH_GET_PROF=1). Pure diagnostics:
// every mark/add pair compiles to a single branch when the env var is unset.
struct EpochGetStageProf {
  std::atomic<uint64_t> cyc[12];
  std::atomic<uint64_t> cnt[12];
};
EpochGetStageProf& EpochGetProfState() {
  static EpochGetStageProf* state = new EpochGetStageProf;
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

  Status LookupFile(const FileMetaData& f, bool skip_filters = false) {
    if (kCollectLookupFileStats) {
      g_epoch_lookup_file_calls.fetch_add(1, std::memory_order_relaxed);
    }
    const uint64_t t_sg = EpochGetProfMark();
    Status res = table_cache->Get(
        ro, *icmp, f, lkey.internal_key(), &*get_context, *prefix_extractor,
        /*file_read_hist=*/nullptr, skip_filters,
        /*level=*/0,
        /*max_file_size_for_l0_meta_pin=*/0);
    EpochGetProfAdd(10, t_sg);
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
  EpochGetProfAdd(11, t_fin);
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

bool EpochGetProfEnabled() { return kEpochGetProfEnabled; }
uint64_t EpochGetProfStart() { return EpochGetProfMark(); }
void EpochGetProfTotal(uint64_t t0) { EpochGetProfAdd(0, t0); }
std::string EpochGetProfReport() {
  static const char* kNames[12] = {
      "total", "ctor", "mem", "assign", "tomb", "prestage", "routecore",
      "ksewalk", "findbottom", "resolve", "sstget", "finish"};
  auto& prof = EpochGetProfState();
  const uint64_t n = prof.cnt[0].load(std::memory_order_relaxed);
  std::string out = "getprof n=" + std::to_string(n) + " cycles_per_get:";
  for (int i = 0; i < 12; i++) {
    out += std::string(" ") + kNames[i] + "=";
    out += n == 0 ? "0"
                  : std::to_string(prof.cyc[i].load(std::memory_order_relaxed) /
                                   n);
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
  if (!impl_->delta_->prestage_slots.empty()) {
    return impl_->delta_->prestage_slots.front().ref.file_number;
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
  if (auto published = std::atomic_load(&engine->published_);
      published != nullptr) {
    delta->metadata_patch->base_record_seq = published->record_seq();
    for (uint64_t route = 0; route < published->route_count(); ++route) {
      const RouteState* state = published->route_state(route);
      if (state != nullptr) {
        delta->metadata_patch->base_route_generation.emplace(
            route, state->generation);
      }
    }
  }
  const bool prestage_mode = engine->options_.enable_epoch_prestage_buffer;
  // PreStage mode: one unpartitioned SST carries every point entry.
  std::vector<std::pair<std::string, std::string>> prestage_rows;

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
  // Deduplicate exact slab keys, not only their 128-bit identities: a hash
  // collision must remain representable and is handled by OwnerDirectory's
  // exact-key vector rather than silently dropping an enter.
  std::unordered_set<std::string> enter_seen;
  std::map<uint64_t, std::vector<std::pair<std::string, std::string>>>
      partition_rows;
  for (merged->SeekToFirst(); merged->Valid(); merged->Next()) {
    ParsedInternalKey ikey;
    Status s = ParseInternalKey(merged->key(), &ikey, false);
    if (!s.ok()) return s;
    const std::string ukey(ikey.user_key.data(), ikey.user_key.size());
    if (prestage_mode) {
      prestage_rows.emplace_back(merged->key().ToString(),
                                 merged->value().ToString());
      const std::string slab = MakeSlabLookupKey(cfid, ikey.user_key);
      const KeyIdentity identity = IdentityOfHash(
          SlabHash(Slice(slab), engine->options_.slab_hash_seed));
      const uint64_t route = map_copy.AssignStableRoute(ikey.user_key);
      if (enter_seen.insert(slab).second) {
        delta->metadata_patch->logical_enter.push_back(
            EnterDescriptor{route, identity, slab, 0, ikey.sequence,
                            delta->metadata_patch->logical_enter.size()});
      }
      continue;
    }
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
    const std::string slab = MakeSlabLookupKey(cfid, ikey.user_key);
    const KeyIdentity identity =
        IdentityOfHash(SlabHash(Slice(slab), engine->options_.slab_hash_seed));
    if (enter_seen.insert(slab).second) {
      delta->metadata_patch->logical_enter.push_back(
          EnterDescriptor{pit->second.first, identity, slab, 0,
                          ikey.sequence,
                          delta->metadata_patch->logical_enter.size()});
    }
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

  if (partition_rows.empty() && raw_tombs.empty() && prestage_rows.empty()) {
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

  for (auto& item : route_tombs) {
    delta->route_tombstones[item.first] = std::move(item.second);
  }

  // ---- PreStage mode: the flush carries every point entry in window slots.
  // A flush may roll into SEVERAL slots (same size threshold as a default
  // flush). This preserves epoch/cuckoo correctness: rolled chunks are
  // contiguous key-disjoint spans of the sorted merge stream, so every key
  // lands in exactly one slot; slots install oldest-first; same-key versions
  // keep merge order (newest first, dedup keeps the first); and one handle
  // is allocated per (route, slot) source. Exactly one file per slot keeps
  // the 1:1 handle-to-file invariant (docs/handle_locator_design.md
  // section 16 point 11; docs/prestage_buffer_design.md sections 9/11).
  // Window cap (strict): the rolling threshold is raised so that a single
  // flush yields at most fanout slots. Proof: roll_target >=
  // ceil(bytes/fanout), and (N-1) full chunks of >= roll_target bytes plus a
  // non-empty tail give (N-1)*roll_target < bytes, hence N-1 < fanout, i.e.
  // N <= fanout. The gate's oldest-first scatter-then-install rule then keeps
  // the post-install window within fanout, guarded fail-loud at install. ----
  if (prestage_mode) {
    if (!prestage_rows.empty()) {
      uint64_t prestage_bytes = 0;
      for (const auto& row : prestage_rows) {
        prestage_bytes +=
            row.first.size() + row.second.size() + /*overhead=*/16;
      }
      const uint64_t base_target = moptions.target_file_size_base;
      uint64_t roll_target = 0;  // 0 disables rolling: a single slot.
      if (base_target > 0) {
        uint64_t fanout = static_cast<uint64_t>(engine->options_.fanout);
        if (fanout == 0) fanout = 1;
        const uint64_t capped = (prestage_bytes + fanout - 1) / fanout;
        roll_target = base_target > capped ? base_target : capped;
      }
      std::vector<EpochEngine::SplitChunk> built;
      Status bs = engine->BuildSplitSsts(
          cfd, moptions, fopts, prestage_rows, roll_target,
          existing_snapshots, job_snapshot, snapshot_checker, &built);
      if (!bs.ok()) return bs;
      for (auto& ch : built) {
        FlushEpochDelta::PrestageSlot slot;
        slot.ref = std::move(ch.ref);
        slot.keys = std::move(ch.keys);
        FileFact fact;
        fact.file_number = slot.ref.file_number;
        fact.level = kPrestageSlotLevel;
        fact.partition = 0;
        fact.file_size = slot.ref.file_size;
        fact.smallest_seqno = slot.ref.smallest_seqno;
        fact.largest_seqno = slot.ref.largest_seqno;
        fact.smallest_internal_key = slot.ref.smallest_internal_key;
        fact.largest_internal_key = slot.ref.largest_internal_key;
        delta->metadata_patch->files_add.push_back(std::move(fact));
        for (size_t i = 0; i < slot.keys.size(); ++i) {
          const std::string& slab = slot.keys[i];
          const Slice user(slab.data() + 4, slab.size() - 4);
          const KeyIdentity identity =
              IdentityOfHash(SlabHash(Slice(slab), engine->options_.slab_hash_seed));
          auto it = std::find_if(
              delta->metadata_patch->logical_enter.begin(),
              delta->metadata_patch->logical_enter.end(),
              [&](const EnterDescriptor& d) {
                return d.identity == identity && d.key == slab;
              });
          if (it != delta->metadata_patch->logical_enter.end()) {
            it->source_file = slot.ref.file_number;
            it->ordinal = i;
          }
        }
        delta->prestage_slots.push_back(std::move(slot));
      }
    }
    auto published = std::atomic_load(&engine->published_);
    const uint32_t fanout = engine->options_.fanout;
    const size_t slot_count =
        published != nullptr ? published->PrestageSlots().size() : 0;
    const size_t new_count = delta->prestage_slots.size();
    // Prebuild the window scatter outside the gate. The composition mirrors
    // the gate rule exactly (oldest fanout slots: existing first, then this
    // flush's first K); any divergence fails validation and falls through
    // to the in-gate barrier rebuild.
    const size_t keep_old =
        std::min(slot_count, static_cast<size_t>(fanout));
    const bool will_scatter = slot_count + new_count >= fanout;
    if (published != nullptr && will_scatter) {
      std::vector<SstRef> inputs;
      inputs.reserve(keep_old + (fanout - keep_old));
      for (size_t i = 0; i < keep_old; ++i) {
        inputs.push_back(published->PrestageSlots()[i]);
      }
      for (size_t i = 0; i < fanout - keep_old; ++i) {
        inputs.push_back(delta->prestage_slots[i].ref);
      }
      auto sc = std::make_shared<FlushEpochDelta::PrestageScatter>();
      Status ss = engine->BuildPrestageScatter(
          inputs, published->record_seq(), &moptions, fopts,
          existing_snapshots, job_snapshot, snapshot_checker, sc.get(),
          published.get());
      if (!ss.ok()) return ss;
      delta->prestage_scatter = std::move(sc);
    }
  }

  // ---- build one SST per touched partition ----
  if (!prestage_mode) {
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
    if (meta.fd.GetFileSize() == 0) {
      // Snapshot filtering can drop every row in a partition.  Remove the
      // corresponding enter facts so publication does not allocate a handle
      // whose source file never became visible.
      delta->metadata_patch->logical_enter.erase(
          std::remove_if(delta->metadata_patch->logical_enter.begin(),
                         delta->metadata_patch->logical_enter.end(),
                         [&](const EnterDescriptor& descriptor) {
                           return descriptor.source_file == 0 &&
                                  map_copy.PathForRoute(descriptor.route, 0) ==
                                      item.first;
                         }),
          delta->metadata_patch->logical_enter.end());
      continue;
    }
    SstRef ref;
    ref.file_number = meta.fd.GetNumber();
    ref.file_size = meta.fd.GetFileSize();
    ref.path_id = meta.fd.GetPathId();
    ref.smallest_seqno = meta.fd.smallest_seqno;
    ref.largest_seqno = meta.fd.largest_seqno;
    ref.smallest_internal_key = meta.smallest.Encode().ToString();
    ref.largest_internal_key = meta.largest.Encode().ToString();
    delta->output_refs.emplace_back(item.first, std::move(ref));
    const SstRef& output = delta->output_refs.back().second;
    FileFact fact;
    fact.file_number = output.file_number;
    fact.level = 0;
    fact.partition = item.first;
    fact.file_size = output.file_size;
    fact.smallest_seqno = output.smallest_seqno;
    fact.largest_seqno = output.largest_seqno;
    fact.smallest_internal_key = output.smallest_internal_key;
    fact.largest_internal_key = output.largest_internal_key;
    delta->metadata_patch->files_add.push_back(std::move(fact));
    for (auto& descriptor : delta->metadata_patch->logical_enter) {
      if (descriptor.source_file != 0 || descriptor.key.size() <= 4) {
        continue;
      }
      const Slice user(descriptor.key.data() + 4, descriptor.key.size() - 4);
      if (map_copy.AssignStableRoute(user) == descriptor.route &&
          map_copy.PathForRoute(descriptor.route, 0) == item.first) {
        descriptor.source_file = output.file_number;
      }
    }
  }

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
      const SstRef& tomb = *delta->tombstone_ref;
      FileFact fact;
      fact.file_number = tomb.file_number;
      fact.level = kTombstoneSstLevel;
      fact.partition = 0;
      fact.file_size = tomb.file_size;
      fact.smallest_seqno = tomb.smallest_seqno;
      fact.largest_seqno = tomb.largest_seqno;
      fact.smallest_internal_key = tomb.smallest_internal_key;
      fact.largest_internal_key = tomb.largest_internal_key;
      delta->metadata_patch->files_add.push_back(std::move(fact));
    }
  }

  for (const auto& item : route_tombs) {
    delta->metadata_patch->tombstones.insert(
        delta->metadata_patch->tombstones.end(), item.second.begin(),
        item.second.end());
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
  // The handle builder shares the same capacity environment (initial tier,
  // growth, reservation budget): one route, one capacity token, whether the
  // resident table is KSE or handle addressed. The engine publishes handle
  // tables only; the KSE builder stays for canonical-log helpers.
  // The newest-file locator is bound per rebase call (it needs the caller's
  // snapshot); left unset here the manager safely aborts stale rebase
  // homings instead of guessing.
  RouteCapacityEnv handle_env;
  handle_env.initial_capacity = options_.route_initial_capacity;
  handle_env.growth_factor = options_.route_growth_factor;
  handle_env.target_load_factor_pct = options_.route_target_load_factor_pct;
  handle_env.reserve = [this](uint64_t route, uint64_t capacity) {
    if (capacity_ == nullptr) {
      return CapacityToken::MakeUnmanaged(route, capacity);
    }
    return capacity_->TryReserveBuild(route, capacity,
                                      /*proactive_build=*/false);
  };
  handle_states_ = std::make_unique<HandleStateManager>(options_.slab_hash_seed,
                                                       std::move(handle_env));
  // The KSE route manager shares the slab seed; rebuild/grow background
  // jobs dereference it (it must never be null once the engine exists).
  route_states_ = std::make_unique<RouteStateManager>(options_.slab_hash_seed,
                                                      std::move(env));
  // Prestage is now only a physical source window.  Its keys are indexed in
  // the route Handle-Locator table; do not construct or retain the legacy
  // process-wide PrestageLatestIndex/Cuckoo here.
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

// ---------------------------------------------------------------------
// PreStage buffer (docs/prestage_buffer_design.md)
// ---------------------------------------------------------------------

Status EpochEngine::BuildPrestageScatter(
    const std::vector<SstRef>& inputs, uint64_t source_generation,
    const MutableCFOptions* moptions, const FileOptions& fopts,
    const std::vector<SequenceNumber>& snapshots, SequenceNumber job_snapshot,
    SnapshotChecker* snapshot_checker, FlushEpochDelta::PrestageScatter* out,
    const EpochSnapshot* source_snapshot) {
  if (out == nullptr) {
    return Status::InvalidArgument("epoch prestage scatter: null output");
  }
  out->source_generation = source_generation;
  out->metadata_patch = std::make_shared<MetadataPatch>();
  out->metadata_patch->base_record_seq = source_generation;
  out->consumed.reserve(inputs.size());
  for (const auto& ref : inputs) {
    out->consumed.push_back(ref.file_number);
  }

  // One merge stream over the complete unpartitioned window, distributed by
  // ordered-prefix boundary into stage-0 partitions (docs section 11). The
  // inputs are already snapshot-filtered at flush time; this is a pure
  // merge, so nothing is dropped and no partial window is consumed.
  ReadOptions ro;
  ro.total_order_seek = true;
  Arena arena;
  VersionStorageInfo* vstorage = cfd_->current()->storage_info();
  std::vector<InternalIterator*> iters;
  iters.reserve(inputs.size());
  for (const auto& ref : inputs) {
    FileMetaData f = MakeFileMeta(ref, vstorage);
    iters.push_back(cfd_->table_cache()->NewIterator(
        ro, db_->file_options_for_compaction_, cfd_->internal_comparator(), f,
        /*table_reader_ptr=*/nullptr, /*file_read_hist=*/nullptr,
        /*prefix_extractor=*/nullptr, /*read_callback=*/nullptr,
        TableReaderCaller::kUserIterator, &arena,
        /*allow_file_reads=*/false, 0, 0, /*range_del_agg=*/nullptr,
        /*blob_fetcher=*/nullptr, /*largest_seqno=*/0));
  }
  ScopedArenaIterator merged(NewMergingIterator(
      &cfd_->internal_comparator(), iters.data(),
      static_cast<int>(iters.size()), &arena));

  std::map<uint64_t, std::vector<std::pair<std::string, std::string>>>
      partition_rows;
  std::map<uint64_t, std::unordered_set<std::string>> route_key_seen;
  std::map<uint64_t, std::vector<std::string>> route_keys;
  for (merged->SeekToFirst(); merged->Valid(); merged->Next()) {
    ParsedInternalKey ikey;
    Status s = ParseInternalKey(merged->key(), &ikey, false);
    if (!s.ok()) return s;
    const uint64_t route = partition_map_.AssignStableRoute(ikey.user_key);
    const uint64_t partition = partition_map_.PathForRoute(route, 0);
    partition_rows[partition].emplace_back(merged->key().ToString(),
                                           merged->value().ToString());
    std::string slab = MakeSlabLookupKey(cfd_->GetID(), ikey.user_key);
    if (route_key_seen[route].insert(slab).second) {
      route_keys[route].push_back(std::move(slab));
    }
  }
  Status s = merged->status();
  if (!s.ok()) return s;

  // Collect all affected routes for retire-only sink
  out->affected_routes.reserve(route_key_seen.size());
  for (const auto& item : route_key_seen) {
    out->affected_routes.push_back(item.first);
  }
  std::sort(out->affected_routes.begin(), out->affected_routes.end());

  const MutableCFOptions& mo =
      moptions != nullptr ? *moptions : *cfd_->GetLatestMutableCFOptions();
  for (auto& item : partition_rows) {
    FileMetaData meta;
    meta.fd = FileDescriptor(db_->versions_->NewFileNumber(), 0, 0);
    auto point_iter = std::make_unique<VectorInternalIterator>(
        item.second, &cfd_->internal_comparator());
    Status bs = BuildSstFromEntries(
        mo, fopts, point_iter.get(),
        std::vector<std::unique_ptr<FragmentedRangeTombstoneIterator>>{},
        /*write_range_tombstones=*/false, meta.fd.GetNumber(), &meta,
        snapshots, job_snapshot, snapshot_checker);
    if (!bs.ok()) return bs;
    if (meta.fd.GetFileSize() == 0) continue;
    SstRef ref;
    ref.file_number = meta.fd.GetNumber();
    ref.file_size = meta.fd.GetFileSize();
    ref.path_id = meta.fd.GetPathId();
    ref.smallest_seqno = meta.fd.smallest_seqno;
    ref.largest_seqno = meta.fd.largest_seqno;
    ref.smallest_internal_key = meta.smallest.Encode().ToString();
    ref.largest_internal_key = meta.largest.Encode().ToString();
    out->partition_refs.emplace_back(item.first, std::move(ref));
  }

  // The merge has already enumerated the complete physical fact.  Build the
  // route patch from that fact while still outside publication.  Existing
  // owners in consumed files become remaps; only keys with no consumed owner
  // are logical enters.  A missing output for an existing owner is explicitly
  // trust loss, never an arbitrary first-file choice.
  std::map<uint64_t, SstRef> output_by_partition;
  for (const auto& item : out->partition_refs) {
    output_by_partition[item.first] = item.second;
    FileFact fact;
    fact.file_number = item.second.file_number;
    fact.level = 0;
    fact.partition = item.first;
    fact.file_size = item.second.file_size;
    fact.smallest_seqno = item.second.smallest_seqno;
    fact.largest_seqno = item.second.largest_seqno;
    fact.smallest_internal_key = item.second.smallest_internal_key;
    fact.largest_internal_key = item.second.largest_internal_key;
    out->metadata_patch->files_add.push_back(std::move(fact));
  }
  std::set<uint64_t> consumed_files;
  for (const auto& ref : inputs) {
    if (ref.file_number != 0) consumed_files.insert(ref.file_number);
  }
  for (const auto& item : route_keys) {
    const uint64_t route = item.first;
    const uint64_t partition = partition_map_.PathForRoute(route, 0);
    const auto output = output_by_partition.find(partition);
    const bool has_output = output != output_by_partition.end() &&
                            output->second.file_number != 0;
    const RouteState* state =
        source_snapshot != nullptr ? source_snapshot->route_state(route)
                                   : nullptr;
    std::unordered_set<std::string> consumed_keys;
    if (state != nullptr && state->handle != nullptr &&
        state->handle->locator != nullptr &&
        state->handle->owners != nullptr &&
        state->handle->file_handles != nullptr && has_output) {
      for (uint64_t file : consumed_files) {
        const auto* handles = state->handle->file_handles->Lookup(file);
        if (handles == nullptr) continue;
        for (Handle handle : *handles) {
          const HandleLocatorEntry& loc = state->handle->locator->Get(handle);
          if (loc.state != HandleLocatorState::kFile ||
              loc.file_number != file) {
            continue;
          }
          std::vector<std::string> keys;
          state->handle->owners->CollectByHandle(handle, file, &keys);
          for (const auto& key : keys) consumed_keys.insert(key);
          out->metadata_patch->physical_relocate.push_back(
              RelocateDescriptor{route, handle, file,
                                 output->second.file_number, false});
        }
      }
    }
    if (!has_output && !consumed_keys.empty()) {
      out->metadata_patch->trust_loss_routes.insert(route);
    }
    for (const auto& key : item.second) {
      if (consumed_keys.count(key) != 0) continue;
      // A newer owner outside the consumed window wins over this older
      // transient occurrence.  Re-entering it would make the scatter
      // overwrite a racing flush; leave the existing owner untouched.
      if (state != nullptr && state->handle != nullptr &&
          state->handle->owners != nullptr) {
        const KeyIdentity id =
            IdentityOfHash(SlabHash(key, handle_states_->hash_seed()));
        if (state->handle->owners->Lookup(id, key) != nullptr) continue;
      }
      if (!has_output) {
        return Status::Corruption(
            "epoch prestage scatter: transient key has no output file");
      }
      out->metadata_patch->logical_enter.push_back(EnterDescriptor{
          route, IdentityOfHash(SlabHash(key, handle_states_->hash_seed())),
          key, output->second.file_number, 0,
          out->metadata_patch->logical_enter.size()});
    }
    if (!item.second.empty() || !consumed_keys.empty()) {
      if (state != nullptr) {
        out->metadata_patch->base_route_generation.emplace(route,
                                                            state->generation);
      }
    }
  }
  // A route can own a consumed slot without contributing a key to this
  // scatter (for example, a route whose keys all fell outside the emitted
  // partition range).  Its reverse image still needs an explicit remap or
  // trust loss; do not require a canonical-key side list to discover it.
  if (source_snapshot != nullptr) {
    for (uint64_t route = 0; route < source_snapshot->route_count(); ++route) {
      const RouteState* state = source_snapshot->route_state(route);
      if (state == nullptr || state->handle == nullptr ||
          state->handle->file_handles == nullptr ||
          state->handle->locator == nullptr) {
        continue;
      }
      const uint64_t partition = partition_map_.PathForRoute(route, 0);
      const auto output = output_by_partition.find(partition);
      const bool has_output = output != output_by_partition.end() &&
                              output->second.file_number != 0;
      for (uint64_t file : consumed_files) {
        const auto* handles = state->handle->file_handles->Lookup(file);
        if (handles == nullptr) continue;
        out->metadata_patch->base_route_generation.emplace(
            route, state->generation);
        for (Handle handle : *handles) {
          const HandleLocatorEntry& loc =
              state->handle->locator->Get(handle);
          if (loc.state != HandleLocatorState::kFile ||
              loc.file_number != file) {
            continue;
          }
          if (!has_output) {
            out->metadata_patch->trust_loss_routes.insert(route);
            continue;
          }
          out->metadata_patch->physical_relocate.push_back(
              RelocateDescriptor{route, handle, file,
                                 output->second.file_number, false});
        }
      }
    }
  }
  return Status::OK();
}

Status EpochEngine::InstallPrestageScatterLocked(
    VersionEdit* edit, EpochSnapshot* next,
    const FlushEpochDelta::PrestageScatter& sc,
    const std::vector<uint64_t>& version_files_to_delete,
    std::vector<EpochManifestRecord>* records, bool consume_window) {
  // One SST per stage-0 partition. Partitions the window left untouched
  // still advance the logical FIFO: they append an explicit zero-file slot
  // (manifest-only, never added to the Version, never probed) so scatter
  // closures stay aligned across partitions.
  std::map<uint64_t, SstRef> built;
  for (const auto& item : sc.partition_refs) {
    built[item.first] = item.second;
  }
  const uint64_t stage0_partitions =
      partition_map_.StagePartitionCount(0);
  for (uint64_t partition = 0; partition < stage0_partitions; ++partition) {
    EpochManifestRecord rec;
    rec.kind = ManifestRecordKind::kPartitionFiles;
    rec.partition_files.level = 0;
    rec.partition_files.partition = partition;
    rec.partition_files.add = true;
    auto it = built.find(partition);
    if (it == built.end()) {
      next->AppendEmptySlot(0, partition);
      rec.partition_files.files.push_back(SstRef{});
      records->push_back(std::move(rec));
      continue;
    }
    SstRef ref = it->second;
    ref.epoch_number = cfd_->NewEpochNumber();
    it->second = ref;
    next->AppendSst(0, partition, ref);
    rec.partition_files.files.push_back(ref);
    records->push_back(std::move(rec));
    FileMetaData f = MakeFileMeta(ref, nullptr);
    edit->AddFile(0, f);
  }

  if (sc.metadata_patch == nullptr) {
    return Status::Corruption(
        "epoch prestage scatter: missing immutable metadata patch");
  }
  // Apply the already-built route facts.  No owner/reverse lookup or SST
  // access is performed in this publication function.
  std::map<uint64_t, std::vector<HandleRemap>> remaps_by_route;
  for (const auto& relocate : sc.metadata_patch->physical_relocate) {
    if (sc.metadata_patch->trust_loss_routes.count(relocate.route) != 0) {
      continue;
    }
    remaps_by_route[relocate.route].push_back(
        HandleRemap{relocate.handle, relocate.output_file, relocate.empty});
  }
  for (auto& item : remaps_by_route) {
    const uint64_t route = item.first;
    const RouteState* before = next->route_state(route);
    if (before == nullptr) continue;
    std::sort(item.second.begin(), item.second.end(),
              [](const HandleRemap& a, const HandleRemap& b) {
                return a.handle < b.handle;
              });
    item.second.erase(
        std::unique(item.second.begin(), item.second.end(),
                    [](const HandleRemap& a, const HandleRemap& b) {
                      return a.handle == b.handle;
                    }),
        item.second.end());
    const std::shared_ptr<CapacityToken> old_token = before->cuckoo_token;
    std::shared_ptr<const RouteState> remapped;
    HandleScatterPayload payload;
    Status st = handle_states_->ApplyScatterRemap(
        before, std::move(item.second), route, 0, &remapped, &payload);
    if (!st.ok()) return st;
    next->SetRouteState(route, std::move(remapped));
    const std::shared_ptr<CapacityToken> new_token =
        next->route_state(route)->cuckoo_token;
    if (old_token != new_token) {
      batch_transitions_.push_back(
          RouteCapacityTransition{route, old_token, new_token});
    }
    EpochManifestRecord rec;
    rec.kind = ManifestRecordKind::kHandleScatter;
    rec.handle_scatter = std::move(payload);
    records->push_back(std::move(rec));
  }

  std::map<uint64_t, std::vector<HandleStateManager::FlushSource>> enters;
  for (const auto& enter : sc.metadata_patch->logical_enter) {
    auto& sources = enters[enter.route];
    auto it = std::find_if(sources.begin(), sources.end(),
                           [&](const HandleStateManager::FlushSource& source) {
                             return source.file_number == enter.source_file;
                           });
    if (it == sources.end()) {
      sources.push_back(HandleStateManager::FlushSource{});
      it = std::prev(sources.end());
      it->file_number = enter.source_file;
    }
    it->keys.push_back(enter.key);
  }
  for (auto& item : enters) {
    Status st = ApplyHandleFlushForRouteLocked(
        item.first, std::move(item.second), {}, next, records,
        &batch_transitions_);
    if (!st.ok()) return st;
  }
  for (uint64_t route : sc.metadata_patch->trust_loss_routes) {
    const RouteState* before = next->route_state(route);
    if (before == nullptr) continue;
    const std::shared_ptr<CapacityToken> old_token = before->cuckoo_token;
    std::shared_ptr<const RouteState> untrusted;
    Status st = HandleStateManager::ApplyTrustLoss(before, route, &untrusted);
    if (!st.ok()) return st;
    next->SetRouteState(route, untrusted);
    batch_transitions_.push_back(
        RouteCapacityTransition{route, old_token, nullptr});
    EpochManifestRecord rec;
    rec.kind = ManifestRecordKind::kHandleSnapshot;
    rec.handle_snapshot = handle_states_->SnapshotOf(*untrusted, route);
    records->push_back(std::move(rec));
  }

  // Step 1 of the atomic install order: the sealed PreStage SSTs leave the
  // Version (they remain pinned by old SuperVersions until restart). Only
  // the previous view's slots were ever added to the Version; the completing
  // flush's own SST was consumed by the scatter before any publication and
  // is reclaimed as an orphan output.
  for (uint64_t file_number : version_files_to_delete) {
    if (in_recovery_install_ &&
        recovery_added_l0_.count(file_number) != 0) {
      // WAL recovery merges every recovery flush into one combined edit,
      // whose deletes VersionBuilder applies before its adds: this slot was
      // added by an earlier recovery flush of the same edit, so deleting it
      // here would corrupt the open ("not in the LSM tree"). The scatter
      // outputs are still added normally; the input delete is deferred to
      // the Adopt-exclusive recovery_deferred_ list, drained into the first
      // post-recovery edit when the recovery add is persistent. It must
      // NOT ride pending_l0_reclaim_: background compactions install
      // between recovery commit and Adopt and would consume it first,
      // leaving Adopt to re-adopt the consumed file and double-delete it.
      recovery_added_l0_.erase(file_number);
      {
        std::lock_guard<std::mutex> g(pending_mu_);
        recovery_deferred_.push_back(file_number);
      }
      ROCKS_LOG_INFO(db_->immutable_db_options_.info_log,
                     "epoch engine: deferring recovery-scatter delete of L0 "
                     "file #%" PRIu64 " to the first post-recovery edit",
                     file_number);
      continue;
    }
    edit->DeleteFile(0, file_number);
  }

  // Steps 4-5: consume the sealed window slots from the snapshot window
  // and the Version (they remain pinned by old SuperVersions until
  // restart). Only the previous window's slots were ever added to the
  // Version; the completing flush's own SSTs were consumed by the scatter
  // before any publication and are reclaimed as orphan outputs. Orphan
  // adoption (consume_window == false) partitions files that were never in
  // the window, so it leaves the live window (and its record stream)
  // untouched.
  if (consume_window) {
    std::vector<SstRef> consumed_refs;
    {
      const std::vector<SstRef>& window = next->PrestageSlots();
      std::set<uint64_t> doomed(version_files_to_delete.begin(),
                                version_files_to_delete.end());
      for (const SstRef& ref : window) {
        if (doomed.count(ref.file_number) != 0) {
          consumed_refs.push_back(ref);
          doomed.erase(ref.file_number);
        }
      }
      if (!doomed.empty()) {
        return Status::Corruption(
            "epoch engine: scatter consumes unknown window slots");
      }
    }
    if (!next->RemoveOldestPrestageSlots(version_files_to_delete)) {
      return Status::Corruption(
          "epoch engine: scatter window changed under the gate");
    }
    EpochManifestRecord rec;
    rec.kind = ManifestRecordKind::kPartitionFiles;
    rec.partition_files.level = kPrestageSlotLevel;
    rec.partition_files.partition = 0;
    rec.partition_files.add = false;
    rec.partition_files.files = std::move(consumed_refs);
    records->push_back(std::move(rec));
    metrics_.prestage_seal_count.fetch_add(1, std::memory_order_relaxed);
    metrics_.prestage_scatter_count.fetch_add(1, std::memory_order_relaxed);
  }
  return Status::OK();
}

// Shared per-delta application for the flush writer gate and the
// recovery-flush install (see epoch_engine.h). The caller owns commit
// ordering, record sequencing, publication and rollback.
namespace {
// Every live physical file number of the snapshot: stage partitions,
// bottom, tombstones and the PreStage window slots.
void CollectLiveFiles(const EpochSnapshot& snap, std::set<uint64_t>* out) {
  for (uint32_t level = 0; level < snap.num_levels(); ++level) {
    for (uint64_t partition = 0; partition < snap.PartitionCount(level);
         ++partition) {
      for (const SstRef& ref : snap.PartitionFiles(level, partition)) {
        if (ref.file_number != 0) out->insert(ref.file_number);
      }
    }
  }
  for (uint64_t route = 0; route < snap.route_count(); ++route) {
    for (const SstRef& ref : snap.BottomFiles(route)) {
      if (ref.file_number != 0) out->insert(ref.file_number);
    }
  }
  for (const SstRef& ref : snap.TombstoneSsts()) {
    if (ref.file_number != 0) out->insert(ref.file_number);
  }
  for (const SstRef& ref : snap.PrestageSlots()) {
    if (ref.file_number != 0) out->insert(ref.file_number);
  }
}
}  // namespace

Status EpochEngine::LocateNewestInRoute(uint64_t route,
                                       const std::string& slab_key,
                                       const EpochSnapshot& snap,
                                       uint64_t* file_number) {
  // User key hides behind the 4-byte little-endian CFID prefix of the slab
  // lookup key (MakeSlabLookupKey).
  if (slab_key.size() <= 4) return Status::Corruption("epoch engine: bad slab key");
  const Slice user_key(slab_key.data() + 4, slab_key.size() - 4);
  const Comparator* ucmp = cfd_->user_comparator();
  // Newest first: the route's stage partitions from the newest slot back,
  // then the window slots from the newest back. The first file whose range
  // contains the key wins. A stale homing only costs a fallback probe, but
  // dropping a key the bottom does not hold would lose data, so the absence
  // of every container is a rebase abort, not a silent drop.
  const uint32_t num_levels = snap.num_levels();
  for (uint32_t level = 0; level < num_levels; ++level) {
    const uint64_t partition = snap.PathPartition(route, level);
    const std::vector<SstRef>& files = snap.PartitionFiles(level, partition);
    for (auto it = files.rbegin(); it != files.rend(); ++it) {
      if (it->file_number == 0) continue;
      if (it->smallest_internal_key.empty() ||
          it->largest_internal_key.empty()) {
        continue;
      }
      const Slice smallest_user =
          ExtractUserKey(Slice(it->smallest_internal_key));
      const Slice largest_user =
          ExtractUserKey(Slice(it->largest_internal_key));
      if (ucmp->Compare(user_key, smallest_user) >= 0 &&
          ucmp->Compare(user_key, largest_user) <= 0) {
        *file_number = it->file_number;
        return Status::OK();
      }
    }
  }
  const std::vector<SstRef>& slots = snap.PrestageSlots();
  for (auto it = slots.rbegin(); it != slots.rend(); ++it) {
    if (it->file_number == 0) continue;
    if (it->smallest_internal_key.empty() ||
        it->largest_internal_key.empty()) {
      continue;
    }
    const Slice smallest_user =
        ExtractUserKey(Slice(it->smallest_internal_key));
    const Slice largest_user =
        ExtractUserKey(Slice(it->largest_internal_key));
    if (ucmp->Compare(user_key, smallest_user) >= 0 &&
        ucmp->Compare(user_key, largest_user) <= 0) {
      *file_number = it->file_number;
      return Status::OK();
    }
  }
  // No non-bottom container: bottom-resident keys are legitimately dropped
  // from the rebuilt image (prototype NotFound semantics).
  const SstRef* bottom = snap.FindBottomFile(route, *ucmp, user_key);
  if (bottom != nullptr) return Status::NotFound();
  return Status::Corruption(
      "epoch engine: rebase key has no physical home (route " +
      std::to_string(route) + ")");
}

Status EpochEngine::MaybeRebaseRouteLocked(
    uint64_t route, EpochSnapshot* next,
    std::vector<EpochManifestRecord>* records,
    std::vector<RouteCapacityTransition>* transitions) {
  const RouteState* old_state = next->route_state(route);
  if (old_state == nullptr || old_state->handle == nullptr) return Status::OK();
  if (!handle_states_->NeedsRebase(old_state)) return Status::OK();
  std::set<uint64_t> live_files;
  CollectLiveFiles(*next, &live_files);
  // The locator binds this snapshot: stale-homed keys resolve against the
  // exact file image the rebase publishes on top of.
  handle_states_->set_locate_newest(
      [this, route, next](const std::string& slab_key, uint64_t* file_number) {
        return LocateNewestInRoute(route, slab_key, *next, file_number);
      });
  std::shared_ptr<const RouteState> new_state;
  HandleSnapshotPayload snapshot;
  Status st =
      handle_states_->RebaseRoute(old_state, route, live_files, &new_state,
                                  &snapshot);
  handle_states_->set_locate_newest(HandleLocateNewestFn{});
  // Reopen replays this snapshot strictly: every kFile entry must name a
  // file live in the committed snapshot. A dangling handle reads correctly
  // in memory (fallback) but bricks the next reopen after a manifest roll
  // folds it into the canonical image - fail fast here, with the full
  // in-memory state available, instead of at reopen.
  if (st.ok()) {
    for (const auto& entry : snapshot.handles) {
      if (entry.state == HandleLocatorState::kFile &&
          (entry.file_number == 0 ||
           live_files.count(entry.file_number) == 0)) {
        st = Status::Corruption(
            "epoch engine: rebase snapshot names non-live file (route " +
            std::to_string(route) + " gen " +
            std::to_string(snapshot.generation) + " handle " +
            std::to_string(entry.handle) + " file " +
            std::to_string(entry.file_number) + ")");
        break;
      }
    }
  }
  if (!st.ok()) {
    ROCKS_LOG_INFO(db_->immutable_db_options_.info_log,
                   "epoch engine: route %" PRIu64
                   " rebase skipped (%s); reads fall back",
                   route, st.ToString().c_str());
    return Status::OK();
  }
  const std::shared_ptr<CapacityToken> old_token = old_state->cuckoo_token;
  next->SetRouteState(route, std::move(new_state));
  const std::shared_ptr<CapacityToken> new_token =
      next->route_state(route)->cuckoo_token;
  if (old_token != new_token) {
    transitions->push_back(
        RouteCapacityTransition{route, old_token, new_token});
  }
  EpochManifestRecord rec;
  rec.kind = ManifestRecordKind::kHandleSnapshot;
  rec.handle_snapshot = std::move(snapshot);
  records->push_back(std::move(rec));
  return Status::OK();
}

Status EpochEngine::ApplyHandleFlushForRouteLocked(
    uint64_t route,
    std::vector<HandleStateManager::FlushSource> sources,
    std::vector<RouteTombstone> tombstones, EpochSnapshot* next,
    std::vector<EpochManifestRecord>* records,
    std::vector<RouteCapacityTransition>* transitions) {
  for (int attempt = 0; attempt < 2; ++attempt) {
    const RouteState* old_route_state = next->route_state(route);
    const std::shared_ptr<CapacityToken> old_token =
        old_route_state != nullptr ? old_route_state->cuckoo_token : nullptr;
    std::shared_ptr<const RouteState> next_state;
    RouteApplyInfo apply_info;
    HandleFlushPayload payload;
    Status st = handle_states_->ApplyFlush(
        old_route_state, sources, tombstones, route, /*watermark=*/0,
        &next_state, &payload, &apply_info);
    if (st.IsAborted()) {
      // Handle-namespace exhaustion: compact the route synchronously
      // (dense reassignment, which also grows the table) and retry once.
      // ApplyFlush is side-effect free on Aborted, so the retry sees the
      // rebased state with identical inputs.
      Status rs = MaybeRebaseRouteLocked(route, next, records, transitions);
      if (!rs.ok()) return rs;
      continue;
    }
    if (!st.ok()) return st;
    next->SetRouteState(route, std::move(next_state));
    RecordTrustLossMetrics(apply_info);
    const std::shared_ptr<CapacityToken> new_token =
        next->route_state(route)->cuckoo_token;
    if (old_token != new_token) {
      transitions->push_back(
          RouteCapacityTransition{route, old_token, new_token});
    }
    EpochManifestRecord rec;
    rec.kind = ManifestRecordKind::kHandleFlush;
    rec.handle_flush = std::move(payload);
    records->push_back(std::move(rec));
    return Status::OK();
  }
  return Status::Aborted(
      "epoch engine: handle flush still exhausted after rebase (route " +
      std::to_string(route) + ")");
}

Status EpochEngine::ApplyOneFlushDeltaLocked(
    VersionEdit* edit, FlushEpochDelta* delta, const EpochSnapshot& current,
    std::shared_ptr<EpochSnapshot>* next_io,
    std::vector<EpochManifestRecord>* records,
    std::vector<RouteCapacityTransition>* transitions,
    std::vector<PrestageBuffer::Undo>* undos) {
  // Serialization is by the writer gate (the caller holds EpochInstallGuard),
  // NOT by the DB mutex: the flush/install commit may release the DB mutex
  // during the apply so the front-end and other background work are not
  // blocked by the O(n) per-key index work. All publishers (including
  // capacity admission) take the gate, so `current`/`cfd_->current()` are
  // stable across the unlocked window. `cfd_->NewEpochNumber()` is an atomic
  // fetch_add and `db_->versions_->NewFileNumber()` is atomic, so both are
  // safe to call without the DB mutex held.
  (void)undos;  // retained ABI plumbing; prestage has no mutable index now
  const bool record_flush_metrics = !in_recovery_install_;
  if (delta->metadata_patch == nullptr) {
    return Status::Corruption("epoch flush: missing metadata patch");
  }
  if (delta->metadata_patch->base_record_seq > current.record_seq()) {
    return Status::Incomplete("epoch flush: patch from a future snapshot");
  }
  for (const auto& item : delta->metadata_patch->base_route_generation) {
    const RouteState* state = current.route_state(item.first);
    if (state != nullptr && state->generation < item.second) {
      return Status::Incomplete("epoch flush: patch route generation is future");
    }
  }
  if (record_flush_metrics) {
    metrics_.flush_count.fetch_add(1, std::memory_order_relaxed);
  }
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

  std::vector<EpochManifestRecord> local_records;
    if (delta->tombstone_ref.has_value()) {
      SstRef ref = *delta->tombstone_ref;
      ref.epoch_number = cfd_->NewEpochNumber();
      next->AppendTombstoneSst(ref);
      EpochManifestRecord rec;
      rec.kind = ManifestRecordKind::kPartitionFiles;
      rec.partition_files.level = kTombstoneSstLevel;
      rec.partition_files.add = true;
      rec.partition_files.files.push_back(ref);
      local_records.push_back(std::move(rec));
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
      local_records.push_back(std::move(rec));
      FileMetaData f = MakeFileMeta(ref, nullptr);
      edit->AddFile(0, f);
    }
    // Handle mode: one handle per (route, source SST). The route's keys of
    // this flush live in exactly one stage-0 partition SST (a route maps to
    // a single level-0 partition), which becomes the route's new source.
    const auto route_apply_start = std::chrono::steady_clock::now();
    std::map<uint64_t, std::vector<HandleStateManager::FlushSource>> sources_by_route;
    if (!options_.enable_epoch_prestage_buffer) {
      if (delta->metadata_patch == nullptr) {
        return Status::Corruption(
            "epoch flush: missing immutable metadata patch");
      }
      for (const auto& descriptor : delta->metadata_patch->logical_enter) {
        if (descriptor.source_file == 0) {
          return Status::Corruption("epoch flush: enter without source file");
        }
        auto& sources = sources_by_route[descriptor.route];
        auto it = std::find_if(
            sources.begin(), sources.end(), [&](const auto& source) {
              return source.file_number == descriptor.source_file;
            });
        if (it == sources.end()) {
          sources.push_back(HandleStateManager::FlushSource{});
          it = std::prev(sources.end());
          it->file_number = descriptor.source_file;
        }
        it->keys.push_back(descriptor.key);
      }
    }
    for (auto& item : sources_by_route) {
      const uint64_t route = item.first;
      std::vector<RouteTombstone> tombstones;
      auto tit = delta->route_tombstones.find(route);
      if (tit != delta->route_tombstones.end()) {
        tombstones = std::move(tit->second);
        delta->route_tombstones.erase(tit);
      }
      Status st = ApplyHandleFlushForRouteLocked(
          route, std::move(item.second), std::move(tombstones), next,
          &local_records, transitions);
      if (!st.ok()) {
        return st;
      }
    }
    // Routes that only receive tombstones still need their delta recorded
    // (key-less publication: generation advances, tombstone log appends).
    for (auto& item : delta->route_tombstones) {
      std::vector<HandleStateManager::FlushSource> no_sources;
      Status st = ApplyHandleFlushForRouteLocked(
          item.first, std::move(no_sources), std::move(item.second), next,
          &local_records, transitions);
      if (!st.ok()) {
        return st;
      }
    }
    delta->route_tombstones.clear();
    if (record_flush_metrics) {
      metrics_.flush_route_apply_ns.fetch_add(
          static_cast<uint64_t>(
              std::chrono::duration_cast<std::chrono::nanoseconds>(
                  std::chrono::steady_clock::now() - route_apply_start)
                  .count()),
          std::memory_order_relaxed);
    }

    // ---- PreStage window install (docs/handle_locator_design.md sections
    // 4.1 and 8.1): the window lives in the snapshot (PrestageSlots), not
    // in a separate buffer. Every slot key is addressed by its route's
    // single Cuckoo table under a per-(route, slot) handle - no second
    // prestage Cuckoo exists. A flush may carry several slots when its
    // output was rolled by target_file_size_base; the window always seals
    // on exactly fanout slots (oldest first), the rest starts the next
    // window. ----
    if (options_.enable_epoch_prestage_buffer &&
        (!delta->prestage_slots.empty() ||
         delta->prestage_scatter != nullptr)) {
      const uint32_t fanout = options_.fanout;
      const size_t slot_count = next->PrestageSlots().size();
      const size_t new_count = delta->prestage_slots.size();
      const size_t keep_old = std::min(slot_count, size_t{fanout});
      const bool do_scatter = slot_count + new_count >= fanout;
      // New slots consumed by this install's scatter (the first K); the
      // rest are installed as fresh window slots afterwards.
      const size_t consume_new =
          do_scatter ? std::min(new_count, size_t{fanout} - keep_old) : 0;
      if (do_scatter) {
        bool usable = false;
        if (delta->prestage_scatter != nullptr &&
            delta->prestage_scatter->source_generation ==
                current.record_seq()) {
          std::vector<uint64_t> expected;
          expected.reserve(keep_old + consume_new);
          const std::vector<SstRef>& window = next->PrestageSlots();
          for (size_t i = 0; i < keep_old; ++i) {
            expected.push_back(window[i].file_number);
          }
          for (size_t i = 0; i < consume_new; ++i) {
            expected.push_back(delta->prestage_slots[i].ref.file_number);
          }
          usable = delta->prestage_scatter->consumed == expected;
        }
        const FlushEpochDelta::PrestageScatter* sc;
        if (usable) {
          sc = delta->prestage_scatter.get();
        } else {
          // A worker patch is immutable.  Rebuilding a scatter from SSTs in
          // the publication gate would violate the narrow-gate contract;
          // abort the whole flush batch and let the normal flush retry build
          // against the latest window instead.
          return Status::Incomplete(
              "epoch prestage scatter: stale worker patch");
        }
        if (sc->metadata_patch != nullptr) {
          if (sc->metadata_patch->base_record_seq != current.record_seq()) {
            return Status::Incomplete(
                "epoch prestage scatter: metadata base is stale");
          }
          for (const auto& item : sc->metadata_patch->base_route_generation) {
            const RouteState* state = current.route_state(item.first);
            if (state == nullptr || state->generation != item.second) {
              return Status::Incomplete(
                  "epoch prestage scatter: route generation is stale");
            }
          }
        }
        std::vector<uint64_t> version_files_to_delete;
        {
          const std::vector<SstRef>& window = next->PrestageSlots();
          // Only the already-published window files are Version members.
          // New files from this flush are transient outputs consumed by the
          // scatter and must not be passed to the window-removal/deletion
          // path; doing so makes the oldest-window validation fail.
          version_files_to_delete.reserve(keep_old);
          for (size_t i = 0; i < keep_old; ++i) {
            version_files_to_delete.push_back(window[i].file_number);
          }
        }
        Status ss = InstallPrestageScatterLocked(edit, next, *sc,
                                                 version_files_to_delete,
                                                 &local_records,
                                                 /*consume_window=*/true);
        if (!ss.ok()) {
          return ss;
        }
        delta->prestage_scatter.reset();
      }
      for (size_t i = consume_new; i < new_count; ++i) {
        // Normal install: one unpartitioned SST becomes the next window
        // slot. Its keys are indexed per-route below (slotted into the
        // route tables together with the scatter outputs, if any).
        SstRef ref = delta->prestage_slots[i].ref;
        ref.epoch_number = cfd_->NewEpochNumber();
        next->AppendPrestageSlot(ref);
        EpochManifestRecord rec;
        rec.kind = ManifestRecordKind::kPartitionFiles;
        rec.partition_files.level = kPrestageSlotLevel;
        rec.partition_files.partition = 0;
        rec.partition_files.add = true;
        rec.partition_files.files.push_back(ref);
        local_records.push_back(std::move(rec));
        edit->AddFile(0, MakeFileMeta(ref, nullptr));
      }
      // Index the newly installed slots into their routes' single Cuckoo
      // tables: one handle per (route, slot), aliasing the slot file across
      // every route it touches. Sources stay in window (oldest-first)
      // order; same-batch duplicates keep the first (newest) occurrence,
      // matching the merge order of the slot builders.
      if (consume_new < new_count) {
        std::map<uint64_t, std::vector<HandleStateManager::FlushSource>>
            slot_sources;
        for (size_t i = consume_new; i < new_count; ++i) {
          const uint64_t file_number =
              delta->prestage_slots[i].ref.file_number;
          std::map<uint64_t, std::vector<std::string>> keys_by_route;
          for (const auto& slab_key : delta->prestage_slots[i].keys) {
            if (slab_key.size() <= 4) {
              return Status::Corruption(
                  "epoch engine: bad prestage slab key");
            }
            const Slice user_key(slab_key.data() + 4, slab_key.size() - 4);
            const uint64_t route =
                partition_map_.AssignStableRoute(user_key);
            keys_by_route[route].push_back(slab_key);
          }
          for (auto& route_keys : keys_by_route) {
            HandleStateManager::FlushSource source;
            source.file_number = file_number;
            source.keys = std::move(route_keys.second);
            slot_sources[route_keys.first].push_back(std::move(source));
          }
        }
        const auto slot_apply_start = std::chrono::steady_clock::now();
        for (auto& route_sources : slot_sources) {
          Status st = ApplyHandleFlushForRouteLocked(
              route_sources.first, std::move(route_sources.second), {},
              next, &local_records, transitions);
          if (!st.ok()) {
            return st;
          }
        }
        if (record_flush_metrics) {
          metrics_.flush_route_apply_ns.fetch_add(
              static_cast<uint64_t>(
                  std::chrono::duration_cast<std::chrono::nanoseconds>(
                      std::chrono::steady_clock::now() - slot_apply_start)
                      .count()),
              std::memory_order_relaxed);
        }
      }
    }
    records->insert(records->end(),
                    std::make_move_iterator(local_records.begin()),
                    std::make_move_iterator(local_records.end()));
    // Window-cap backstop (fail-loud): the rolling rule guarantees a flush
    // contributes at most fanout slots and the scatter above consumes a full
    // window first, so the post-install window must stay within fanout. Never
    // silently keep an oversized window: recovery treats it as corruption.
    if (next->PrestageSlots().size() > options_.fanout) {
      return Status::Corruption(
          "epoch engine: prestage window exceeded fanout after flush "
          "install");
    }
  return Status::OK();
}

void EpochEngine::EncodeRecordsCounted(
    const std::vector<EpochManifestRecord>& records, std::string* blob) {
  const auto encode_start = std::chrono::steady_clock::now();
  EncodeRecords(records, blob);
  if (!in_recovery_install_) {
    metrics_.manifest_encode_ns.fetch_add(
        static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::steady_clock::now() - encode_start)
                .count()),
        std::memory_order_relaxed);
    metrics_.manifest_encode_count.fetch_add(1, std::memory_order_relaxed);
  }
}

Status EpochEngine::AppendEpochRecordsToEdit(
    VersionEdit* edit, std::vector<EpochManifestRecord>* records,
    uint64_t* seq_out) {
  const uint64_t record_seq = next_record_seq_.fetch_add(1);
  for (auto& rec : *records) rec.record_seq = record_seq;
  if (edit->HasEpochSlabRecords()) {
    std::vector<EpochManifestRecord> existing;
    Status s = DecodeRecords(edit->GetEpochSlabRecords(), &existing);
    if (!s.ok()) return s;
    existing.insert(existing.end(),
                      std::make_move_iterator(records->begin()),
                      std::make_move_iterator(records->end()));
    *records = std::move(existing);
  }
  std::string blob;
  EncodeRecordsCounted(*records, &blob);
  if (!blob.empty()) edit->SetEpochSlabRecords(blob);
  if (seq_out != nullptr) *seq_out = record_seq;
  return Status::OK();
}

Status EpochEngine::InstallRecoveryFlushDelta(
    std::shared_ptr<FlushEpochDelta> delta, VersionEdit* edit) {
  db_->mutex_.AssertHeld();
  if (delta == nullptr) return Status::OK();
  auto current = std::atomic_load(&published_);
  std::shared_ptr<EpochSnapshot> next;
  std::vector<EpochManifestRecord> records;
  std::vector<RouteCapacityTransition> transitions;
  // Undos are only needed to roll back an aborted gate batch. A failed
  // recovery install fails the DB open, so they are discarded.
  std::vector<PrestageBuffer::Undo> undos;
  in_recovery_install_ = true;
  Status s = ApplyOneFlushDeltaLocked(edit, delta.get(), *current, &next,
                                      &records, &transitions, &undos);
  in_recovery_install_ = false;
  if (!s.ok()) return s;
  // Track this recovery flush's L0 additions: a later recovery flush of the
  // same combined WAL-recovery edit may scatter-consume them, and such a
  // delete must be deferred (see InstallPrestageScatterLocked), because
  // VersionBuilder applies one edit's deletes before its adds.
  for (const auto& nf : edit->GetNewFiles()) {
    if (nf.first == 0 && nf.second.fd.GetNumber() != 0) {
      recovery_added_l0_.insert(nf.second.fd.GetNumber());
    }
  }
  uint64_t seq = 0;
  s = AppendEpochRecordsToEdit(edit, &records, &seq);
  if (!s.ok()) return s;
  if (next != nullptr) {
    next->set_record_seq(seq);
    PublishSnapshotLocked(std::const_pointer_cast<const EpochSnapshot>(next));
  }
  ApplyCapacityTransitions(transitions);
  return Status::OK();
}

Status EpochEngine::AdoptUnindexedL0Files(VersionEdit* edit) {
  db_->mutex_.AssertHeld();
  // The WAL-recovery combined edit is persistent now (this runs after
  // LogAndApplyForRecovery), so recovery tracking ends here.
  in_recovery_install_ = false;
  recovery_added_l0_.clear();
  auto current = std::atomic_load(&published_);
  // Every file number the epoch view references (stage lists including
  // logical empty slots, PreStage slots, tombstone lane, bottom lists).
  std::set<uint64_t> referenced;
  for (uint32_t level = 0; level < current->num_levels(); ++level) {
    for (uint64_t p = 0; p < current->PartitionCount(level); ++p) {
      for (const auto& ref : current->PartitionFiles(level, p)) {
        if (ref.file_number != 0) referenced.insert(ref.file_number);
      }
    }
  }
  // Handle-Locator prestage is represented directly by the snapshot's
  // physical window.  The legacy PrestageView is intentionally absent and
  // must not be used for reachability during recovery/adoption.
  for (const auto& sl : current->PrestageSlots()) {
    if (sl.file_number != 0) referenced.insert(sl.file_number);
  }
  for (const auto& ref : current->TombstoneSsts()) {
    if (ref.file_number != 0) referenced.insert(ref.file_number);
  }
  for (uint64_t r = 0; r < current->route_count(); ++r) {
    for (const auto& ref : current->BottomFiles(r)) {
      if (ref.file_number != 0) referenced.insert(ref.file_number);
    }
  }
  VersionStorageInfo* vstorage = cfd_->current()->storage_info();
  std::vector<SstRef> orphans;
  for (const FileMetaData* f : vstorage->LevelFiles(0)) {
    const uint64_t fn = f->fd.GetNumber();
    if (fn == 0 || referenced.count(fn) != 0) continue;
    {
      // A Version-resident L0 file no live structure references is either a
      // deferred recovery-scatter input (owned exclusively by the drain
      // below) or a ghost indexed-and-consumed in an earlier incarnation
      // (e.g. a deferral lost to a crash between recovery commit and Adopt,
      // re-detected here via epoch_indexed_files_): both must be deleted,
      // never re-indexed, because the epoch view already consumed their
      // keys and re-adopting would duplicate live data under a wrong KSE
      // clock. Only files outside epoch_indexed_files_ are genuinely
      // unindexed and remain adoption candidates.
      std::lock_guard<std::mutex> g(pending_mu_);
      if (std::find(recovery_deferred_.begin(), recovery_deferred_.end(),
                    fn) != recovery_deferred_.end()) {
        continue;
      }
      if (epoch_indexed_files_.count(fn) != 0) {
        recovery_deferred_.push_back(fn);
        continue;
      }
    }
    SstRef ref;
    ref.file_number = fn;
    ref.file_size = f->fd.GetFileSize();
    ref.path_id = f->fd.GetPathId();
    ref.smallest_seqno = f->fd.smallest_seqno;
    ref.largest_seqno = f->fd.largest_seqno;
    ref.smallest_internal_key = f->smallest.Encode().ToString();
    ref.largest_internal_key = f->largest.Encode().ToString();
    orphans.push_back(std::move(ref));
  }
  // Note: no early return when orphans is empty. Files owned by
  // recovery_deferred_ are deliberately excluded from orphans above, so the
  // deferred list can be non-empty while orphans is empty; the drain below
  // must still run.

  // The mini scatter below drops range deletions, so files carrying any
  // are left alone: un-queued from the reclaim list (deleting them would
  // lose user data) and kept visible to the vanilla path, with a warning.
  ReadOptions ro;
  ro.total_order_seek = true;
  std::vector<SstRef> adoptable;
  std::vector<uint64_t> skipped;
  for (const auto& ref : orphans) {
    FileMetaData fmd = MakeFileMeta(ref, vstorage);
    std::unique_ptr<FragmentedRangeTombstoneIterator> rit;
    Status s = cfd_->table_cache()->GetRangeTombstoneIterator(
        ro, cfd_->internal_comparator(), fmd, &rit);
    if (!s.ok()) return s;
    bool has_dels = false;
    if (rit != nullptr) {
      for (rit->SeekToFirst(); rit->Valid(); rit->Next()) {
        has_dels = true;
        break;
      }
    }
    if (has_dels) {
      skipped.push_back(ref.file_number);
    } else {
      adoptable.push_back(ref);
    }
  }
  {
    std::lock_guard<std::mutex> g(pending_mu_);
    for (uint64_t fn : skipped) {
      pending_l0_reclaim_.erase(
          std::remove(pending_l0_reclaim_.begin(), pending_l0_reclaim_.end(),
                      fn),
          pending_l0_reclaim_.end());
    }
  }
  for (uint64_t fn : skipped) {
    ROCKS_LOG_WARN(db_->immutable_db_options_.info_log,
                   "epoch engine: L0 file #%" PRIu64
                   " carries range deletions and is not indexed; leaving it "
                   "to the vanilla path",
                   fn);
  }
  if (!adoptable.empty()) {
    // Partition the orphan stream into stage-0 slots (one per touched
    // partition, logical empty slots elsewhere to keep the KSE clock in
    // lockstep), index every key with the pre-append EAdj, and retire the
    // originals from the Version in the same edit.
    FlushEpochDelta::PrestageScatter sc;
    Status s = BuildPrestageScatter(
        adoptable, /*source_generation=*/0, /*moptions=*/nullptr,
        db_->file_options_for_compaction_, /*snapshots=*/{},
        kMaxSequenceNumber, /*snapshot_checker=*/nullptr, &sc,
        current.get());
    if (!s.ok()) return s;
    auto next = current->Clone();
    std::vector<EpochManifestRecord> records;
    std::vector<uint64_t> version_files_to_delete;
    for (const auto& ref : adoptable) {
      version_files_to_delete.push_back(ref.file_number);
    }
    s = InstallPrestageScatterLocked(edit, next.get(), sc,
                                     version_files_to_delete, &records,
                                     /*reset_prestage_view=*/false);
    if (!s.ok()) return s;
    uint64_t seq = 0;
    s = AppendEpochRecordsToEdit(edit, &records, &seq);
    if (!s.ok()) return s;
    next->set_record_seq(seq);
    PublishSnapshotLocked(std::const_pointer_cast<const EpochSnapshot>(next));
    // Route inserts may have grown a Cuckoo generation; complete the transfer
    // now (no gate batch exists to do it later).
    ApplyCapacityTransitions(batch_transitions_);
    batch_transitions_.clear();
    {
      std::lock_guard<std::mutex> g(pending_mu_);
      for (uint64_t fn : version_files_to_delete) {
        pending_l0_reclaim_.erase(
            std::remove(pending_l0_reclaim_.begin(), pending_l0_reclaim_.end(),
                        fn),
            pending_l0_reclaim_.end());
      }
    }
    ROCKS_LOG_INFO(db_->immutable_db_options_.info_log,
                   "epoch engine: adopted %zu unindexed L0 SSTs into stage-0 "
                   "slots",
                   adoptable.size());
  }
  // Drain the Adopt-exclusive deferred deletes (recovery-scatter inputs
  // deferred during WAL recovery, ghosts re-detected above): every entry
  // references a file that is persistent in the Version now, so the deletes
  // are valid in this post-recovery edit, and no background compaction can
  // observe or consume this list. Adopting runs inside DB::Open, so this
  // also closes the transient duplicate-file window immediately instead of
  // waiting for the first flush/compaction batch. pending_l0_reclaim_ is
  // deliberately NOT drained here: its consumers (flush batches,
  // CompactionInstall) race with Adopt, which is exactly what the
  // recovery_deferred_ channel exists to avoid.
  {
    std::lock_guard<std::mutex> g(pending_mu_);
    // A recovery-scatter input can be reintroduced as the live prestage
    // source by a later WAL flush in the same open.  Never delete a file that
    // the reconstructed snapshot still references, even if it was recorded
    // in the deferred duplicate list earlier in recovery.
    size_t deleted_deferred = 0;
    for (uint64_t fn : recovery_deferred_) {
      if (referenced.count(fn) != 0) {
        continue;
      } else {
        edit->DeleteFile(0, fn);
        ++deleted_deferred;
      }
    }
    if (deleted_deferred != 0) {
      ROCKS_LOG_INFO(db_->immutable_db_options_.info_log,
                     "epoch engine: post-recovery edit reclaims %zu deferred "
                     "L0 SSTs",
                     deleted_deferred);
    }
    recovery_deferred_.clear();
  }
  return Status::OK();
}

Status EpochEngine::FinalizeFlushBatchLocked(
    const autovector<VersionEdit*>& edit_list) {
  db_->mutex_.AssertHeld();
  TEST_SYNC_POINT("EpochEngine::FlushBatchFinalize:Enter");
  BeginEpochInstallLocked();
  assert(flush_batch_candidate_ == nullptr);
  batch_transitions_.clear();
  batch_prestage_undo_.clear();
  flush_cow_staging_ = CowSnapshotStats();
  FlushCowCollectorScope flush_cow(&flush_cow_staging_);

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
  //
  // The O(n) per-key apply (clone + index rebuild + PreStage scatter) is the
  // dominant commit cost. It runs with the writer gate held but the DB mutex
  // RELEASED (see ApplyOneFlushDeltaLocked), so the front-end write threads
  // and background workers are not blocked on the mutex while it runs; the
  // gate keeps `published_` and `cfd_->current()` stable, so the captured
  // `current` cannot go stale. Per-edit results are staged, then stamped/
  // encoded once the mutex is re-acquired.
  struct StagedEdit {
    VersionEdit* edit;
    std::vector<EpochManifestRecord> records;
    std::vector<uint64_t> deferred_reclaim;
  };
  std::vector<StagedEdit> staged;
  staged.reserve(edit_list.size());
  {
    db_->mutex_.Unlock();
    for (VersionEdit* edit : edit_list) {
      std::shared_ptr<FlushEpochDelta> delta = edit->GetEpochFlushDelta();
      if (delta == nullptr) continue;
      have_epoch_edit = true;
      if (next == nullptr) {
        next = current->Clone();
      }
      std::vector<EpochManifestRecord> records;
      Status ds = ApplyOneFlushDeltaLocked(edit, delta.get(), *current, &next,
                                           &records, &batch_transitions_,
                                           &batch_prestage_undo_);
      if (!ds.ok()) {
        // Re-acquire the mutex before returning so the caller's lock state
        // (DB mutex held) is preserved; the gate stays held and
        // CompleteFlushBatchLocked exits it.
        db_->mutex_.Lock();
        flush_batch_candidate_.reset();
        return ds;
      }
      staged.push_back(
          StagedEdit{edit, std::move(records), std::vector<uint64_t>()});
    }
    db_->mutex_.Lock();
  }

  if (!have_epoch_edit) {
    // Nothing to commit for the epoch engine in this batch (e.g. a pure WAL
    // bookkeeping edit). The gate stays held: CompleteFlushBatchLocked is
    // the single exit point for this install transaction, so a concurrent
    // publisher cannot slip in through the LogAndApply window below.
    return Status::OK();
  }

  // Stamped/encoded under the DB mutex in true commit order.
  for (auto& item : staged) {
    VersionEdit* edit = item.edit;
    std::vector<EpochManifestRecord>& records = item.records;
    // record_seq is allocated inside the gate in true commit order: one per
    // committed edit, strictly increasing with the Manifest append order.
    const uint64_t record_seq = next_record_seq_.fetch_add(1);
    last_record_seq = record_seq;
    for (auto& rec : records) rec.record_seq = record_seq;

    std::vector<uint64_t>& deferred_reclaim = item.deferred_reclaim;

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
    EncodeRecordsCounted(records, &blob);
    if (!blob.empty()) edit->SetEpochSlabRecords(blob);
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
  if (s.ok() && flush_batch_candidate_ != nullptr) {
    cmetrics_.cow_levels_copied.fetch_add(flush_cow_staging_.levels_copied,
                                          std::memory_order_relaxed);
    cmetrics_.cow_partition_directories_copied.fetch_add(
        flush_cow_staging_.partition_directories_copied,
        std::memory_order_relaxed);
    cmetrics_.cow_partition_lists_copied.fetch_add(
        flush_cow_staging_.partition_lists_copied, std::memory_order_relaxed);
    cmetrics_.bottom_chunks_copied.fetch_add(
        flush_cow_staging_.bottom_chunks_copied, std::memory_order_relaxed);
    cmetrics_.route_chunks_copied.fetch_add(
        flush_cow_staging_.route_chunks_copied, std::memory_order_relaxed);
    cmetrics_.tombstone_list_copied.fetch_add(
        flush_cow_staging_.tombstone_lists_copied, std::memory_order_relaxed);
  }
  flush_cow_staging_ = CowSnapshotStats();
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
      // Prestage has no independent mutable index to roll back; route handle
      // state is rolled back by discarding the unpublished snapshot.
    }
    flush_batch_candidate_.reset();
  } else {
    TEST_SYNC_POINT("EpochEngine::FlushBatchFinalize:Empty");
    // No standalone prestage state exists in Handle-Locator mode.
  }
  batch_prestage_undo_.clear();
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

// ---------------------------------------------------------------------
// Compaction coordinator (docs/compaction_optimization_design.md)
//
// One coordinator thread owns pick/plan, reservation, launch and install
// ordering. Fixed-size workers execute physical CompactionJobs outside all
// engine locks; trivial-move and metadata-only tasks never occupy a worker.
// Installs serialize through the writer gate exactly like the flush path,
// so parallelism cannot change the publication consistency model.
// ---------------------------------------------------------------------

uint32_t EpochEngine::ResolveWorkerCount() const {
  // Section 3.2: min(max_background_compactions, CPU cores / 2) with a hard
  // cap so compaction cannot starve foreground Get/Put.
  constexpr uint32_t kWorkerCap = 8;
  if (options_.epoch_compaction_workers != 0) {
    return std::min<uint32_t>(options_.epoch_compaction_workers, kWorkerCap);
  }
  if (db_ == nullptr) return 1;
  int bg = db_->mutable_db_options_.max_background_compactions;
  if (bg <= 0) {
    bg = 1;
  }
  const unsigned cpus = std::thread::hardware_concurrency();
  const uint32_t half_cores =
      std::max<uint32_t>(1, std::max<unsigned>(2, cpus) / 2);
  return std::min(std::min(static_cast<uint32_t>(bg), half_cores),
                  kWorkerCap);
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
  {
    std::lock_guard<std::mutex> sched(compaction_exec_mu_);
    if (!workers_started_) {
      num_workers_ = ResolveWorkerCount();
      workers_started_ = true;
      for (uint32_t i = 0; i < num_workers_; i++) {
        workers_.emplace_back([this] { WorkerLoop(); });
      }
    }
  }
  while (true) {
    {
      std::unique_lock<std::mutex> l(compaction_mu_);
      compaction_cv_.wait_for(l, std::chrono::milliseconds(20), [this] {
        return stop_compaction_ ||
               notify_compaction_requested_.load(std::memory_order_acquire);
      });
      if (stop_compaction_) break;
    }
    notify_compaction_requested_.exchange(false, std::memory_order_acq_rel);
    const bool ran = DriveCoordinator();
    if (ran) NotifyCompaction();
  }
  // Teardown: workers finish or drop their in-flight jobs, then every
  // queued result and reservation is discarded without publishing (design
  // section 10.1: failures never roll back committed work, they just never
  // commit).
  {
    std::lock_guard<std::mutex> sched(compaction_exec_mu_);
    stop_workers_ = true;
  }
  worker_cv_.notify_all();
  std::vector<std::thread> to_join;
  {
    std::lock_guard<std::mutex> sched(compaction_exec_mu_);
    to_join.swap(workers_);
  }
  for (auto& w : to_join) {
    if (w.joinable()) w.join();
  }
  std::vector<std::unique_ptr<CompactionTask>> leftover;
  {
    std::lock_guard<std::mutex> sched(compaction_exec_mu_);
    workers_started_ = false;
    stop_workers_ = false;
    while (!trivial_tasks_.empty()) {
      leftover.push_back(std::move(trivial_tasks_.front()));
      trivial_tasks_.pop_front();
    }
    while (!done_jobs_.empty()) {
      leftover.push_back(std::move(done_jobs_.front()));
      done_jobs_.pop_front();
    }
    while (!ready_jobs_.empty()) {
      leftover.push_back(std::move(ready_jobs_.front()));
      ready_jobs_.pop_front();
    }
  }
  for (auto& task : leftover) {
    DiscardTask(std::move(task));
  }
}

void EpochEngine::WorkerLoop() {
  while (true) {
    std::unique_ptr<CompactionTask> task;
    {
      std::unique_lock<std::mutex> sched(compaction_exec_mu_);
      worker_cv_.wait(sched, [this] {
        return stop_workers_ || !ready_jobs_.empty();
      });
      if (stop_workers_ && ready_jobs_.empty()) return;
      task = std::move(ready_jobs_.front());
      ready_jobs_.pop_front();
      ++jobs_in_flight_;
    }
    const auto start = std::chrono::steady_clock::now();
    RunPhysicalTaskOnWorker(task.get());
    const auto elapsed = std::chrono::duration_cast<std::chrono::nanoseconds>(
                             std::chrono::steady_clock::now() - start)
                             .count();
    cmetrics_.worker_utilization_ns.fetch_add(
        static_cast<uint64_t>(elapsed), std::memory_order_relaxed);
    {
      std::lock_guard<std::mutex> sched(compaction_exec_mu_);
      --jobs_in_flight_;
      done_jobs_.push_back(std::move(task));
    }
    // Merged wakeup (section 11.5): completions only set the single
    // compaction-requested flag; the coordinator drains all queues per pass.
    NotifyCompaction();
  }
}

bool EpochEngine::DriveCoordinator() {
  bool progressed = false;

  // Priority 1 (section 8.2): batch all queued metadata-only deltas into
  // one publication (section 11.1).
  std::vector<std::unique_ptr<CompactionTask>> trivial_owned;
  std::vector<CompactionTask*> trivial_ptrs;
  {
    std::lock_guard<std::mutex> sched(compaction_exec_mu_);
    while (!trivial_tasks_.empty()) {
      trivial_owned.push_back(std::move(trivial_tasks_.front()));
      trivial_tasks_.pop_front();
    }
  }
  if (!trivial_owned.empty()) {
    for (auto& t : trivial_owned) trivial_ptrs.push_back(t.get());
    Status s = InstallTaskBatch(trivial_ptrs);
    for (auto& t : trivial_owned) {
      FinishTask(std::move(t));
    }
    if (s.ok()) {
      progressed = true;
    } else if (!s.IsIncomplete() && !s.IsBusy() && db_ != nullptr) {
      InstrumentedMutexLock lock(&db_->mutex_);
      db_->error_handler_.SetBGError(s, BackgroundErrorReason::kCompaction);
    }
  }

  // Priority 2: install finished physical jobs one by one. Completion order
  // does not decide commit order; every install re-validates against the
  // latest snapshot and a stale plan is discarded, never rebased
  // (sections 5 and 8.2).
  for (;;) {
    std::unique_ptr<CompactionTask> task;
    {
      std::lock_guard<std::mutex> sched(compaction_exec_mu_);
      if (done_jobs_.empty()) break;
      task = std::move(done_jobs_.front());
      done_jobs_.pop_front();
    }
    Status s;
    if (task->run_status.ok()) {
      s = InstallTaskBatch({task.get()});
    } else {
      s = task->run_status;
    }
    if (s.ok()) {
      CleanupNativeTask(task.get());
      FinishTask(std::move(task));
      progressed = true;
      continue;
    }
    // Job failed or the plan went stale: discard the physical outputs and
    // release every reservation (sections 10.1 and 10.2). Already
    // published work is untouched.
    DiscardTask(std::move(task));
    if (s.IsIncomplete() || s.IsBusy()) {
      // Stale or contended: reservations were released above; the plan
      // will be picked again fresh (stale_plan_retry is counted inside the
      // install transaction per rejected task).
      continue;
    }
    if (db_ != nullptr) {
      InstrumentedMutexLock lock(&db_->mutex_);
      db_->error_handler_.SetBGError(s, BackgroundErrorReason::kCompaction);
    }
    return progressed;
  }

  // Launch as much independent new work as the reservation and worker
  // limits allow (section 8.1).
  for (;;) {
    {
      std::lock_guard<std::mutex> sched(compaction_exec_mu_);
      if (!trivial_tasks_.empty() || !done_jobs_.empty()) break;
      if (ready_jobs_.size() + jobs_in_flight_ >=
          static_cast<uint64_t>(num_workers_)) {
        // Task backpressure (section 8.3): only new launches are throttled,
        // never already-published data.
        cmetrics_.output_backpressure_ns.fetch_add(1000000,
                                                   std::memory_order_relaxed);
        break;
      }
    }
    bool allow_background = true;
    if (db_ != nullptr) {
      InstrumentedMutexLock lock(&db_->mutex_);
      allow_background =
          db_->bg_compaction_scheduled_ == 0 && db_->bg_flush_scheduled_ == 0;
    }
    if (options_.disable_background_sink_for_testing) {
      allow_background = false;
    }
    auto task = PlanNextTask(allow_background);
    if (task == nullptr) break;
    const bool physical = task->kind == CompactionTask::Kind::kPhysicalTree;
    if (!physical) {
      {
        std::lock_guard<std::mutex> sched(compaction_exec_mu_);
        trivial_tasks_.push_back(std::move(task));
      }
      progressed = true;
      continue;
    }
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
    {
      std::lock_guard<std::mutex> sched(compaction_exec_mu_);
      ready_jobs_.push_back(std::move(task));
    }
    worker_cv_.notify_one();
    progressed = true;
  }
  return progressed;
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
  const auto coordinator_idle = [this]() {
    std::lock_guard<std::mutex> sched(compaction_exec_mu_);
    return ready_jobs_.empty() && trivial_tasks_.empty() &&
           done_jobs_.empty() && jobs_in_flight_ == 0 &&
           reserved_physical_files_.empty() &&
           reserved_logical_inputs_.empty() &&
           reserved_bottom_routes_.empty() && reserved_route_mutations_.empty();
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
    // No mandatory work is visible; the stable-drain barrier is now "no
    // reserved or in-flight task" plus a recheck of the published snapshot
    // (a task planned between the two checks still violates quiescence, so
    // the loop re-runs).
    if (coordinator_idle()) {
      snapshot = current_snapshot();
      if (mandatory_drain_complete(*snapshot)) {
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
  // Hold the chain object for the whole walk: publications replace (never
  // mutate) it, so this snapshot's suffix stays stable under concurrency.
  const std::shared_ptr<const RouteDeltaChain> tail = state->delta_tail;
  if (tail == nullptr || tail->nodes.empty()) return true;
  size_t idx = 0;
  for (; idx < tail->nodes.size(); ++idx) {
    const RouteDeltaNode* node = tail->nodes[idx].get();
    if (node->to_generation <= from_generation) break;  // covered
    if (++depth > kRouteDeltaRingMax) return false;     // ring rotated past
    collected.push_back(&node->changes);
  }
  if (idx == tail->nodes.size()) {
    // Reached the retained start: covered iff the generations line up
    // exactly (mirrors the linked-chain prev == nullptr check, including
    // its empty-out early return).
    const RouteDeltaNode* oldest = tail->nodes.back().get();
    return oldest->to_generation - depth == from_generation;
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
  // Admission publishes an Untrusted snapshot (capacity trust loss). Take the
  // writer gate so every publisher is serialized by it: this lets a flush/
  // install release the DB mutex while it applies deltas (the gate, not the
  // mutex, is what keeps `published_` stable across the apply), without an
  // admission sneaking a publication in during the unlocked window.
  EpochInstallGuard gate(this);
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
    job.kind = pre.is_grow ? RouteRebuildJob::Kind::kGrow
                           : RouteRebuildJob::Kind::kRebuild;
    job.source_capacity = 0;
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
  // in RouteStateManager::CollectLiveKeys). Keyed by the 128-bit hash
  // identity the index uses for collision ownership (docs
  // route_cuckoo_collision_and_shrink_design.md section 4).
  const uint64_t hash_seed = route_states_->hash_seed();
  auto identity_of = [hash_seed](const std::string& slab_key) {
    const SlabKeyHash hash = SlabHash(slab_key, hash_seed);
    std::string identity(sizeof(hash.low64) + sizeof(hash.high64), '\0');
    std::memcpy(identity.data(), &hash.low64, sizeof(hash.low64));
    std::memcpy(identity.data() + sizeof(hash.low64), &hash.high64,
                sizeof(hash.high64));
    return identity;
  };
  std::unordered_map<std::string, KSE> live;
  live.reserve(job->captured_keys.size() * 2 + 1);
  std::unordered_map<std::string, KSE> live_by_identity;
  live_by_identity.reserve(job->captured_keys.size() * 2 + 1);
  for (const auto& entry : job->captured_keys) {
    live.emplace(entry.key, entry.kse);
    live_by_identity.emplace(identity_of(entry.key), entry.kse);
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
    // The tracked live-key image answers collision ownership questions
    // exactly (docs/route_cuckoo_collision_and_shrink_design.md section 4).
    std::function<bool(const std::string&, KSE*)> is_live =
        [&live_by_identity](const std::string& key, KSE* kse) {
          const auto it = live_by_identity.find(key);
          if (it == live_by_identity.end()) return false;
          *kse = it->second;
          return true;
        };
    std::vector<CollisionGroupId> pendings;
    RouteLatestIndex::ApplyContext ctx;
    ctx.failures = f;
    ctx.pending_discovered = &pendings;
    ctx.is_live = &is_live;
    Status s = cuckoo->Apply(cuckoo_changes, &ctx);
    if (!s.ok()) return false;
    if (!pendings.empty()) {
      // A group whose member identities are not all recoverable can only be
      // resolved by a fresh full build over a complete live-key image; this
      // candidate is discarded and the monitor re-preflights.
      return false;
    }
    if (track_live) {
      for (const auto& change : changes) {
        const std::string identity = identity_of(change.key);
        if (change.remove) {
          live.erase(change.key);
          live_by_identity.erase(identity);
        } else {
          live[change.key] = change.kse;
          live_by_identity[identity] = change.kse;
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
                           /*track_live=*/true);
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
    if (ok && st == nullptr) {
      ok = false;
    }
    // Full-build validation (docs/route_cuckoo_collision_and_shrink_design.md
    // section 8 step 9): every live key must be represented, with no insertion
    // failure remnant, no pending collision group and a clean dirty set. The
    // dirty set is clean by construction (nullptr on success); the entry
    // count and pending state are checked explicitly here.
    if (ok) {
      if (cuckoo == nullptr ||
          cuckoo->PendingGroupCount() != 0 ||
          cuckoo->NumEntries() != live.size()) {
        ok = false;
      }
    }
    if (ok && job->kind == RouteRebuildJob::Kind::kShrink) {
      // Shrink publication validation (docs
      // route_cuckoo_collision_and_shrink_design.md sections 8 and 9): the
      // source must still be Available at the same committed tier, and both
      // capacity conditions are re-checked against the final live set.
      // Cancelled candidates keep the old table; a new sink is required to
      // try again.
      if (st->trust_state != RouteTrustState::kAvailable ||
          st->cuckoo_capacity != job->source_capacity) {
        ok = false;
        metrics_.shrink_cancelled.fetch_add(1, std::memory_order_relaxed);
      } else {
        const uint64_t final_live = live.size();
        // A racing flush may have lifted the live count back over the 35%
        // trigger (docs section 9).
        if (final_live * 100 >= job->source_capacity * 35) {
          ok = false;
          metrics_.shrink_cancelled.fetch_add(1, std::memory_order_relaxed);
        }
        // The target must never be pushed past the grow watermark.
        if (ok && final_live * 100 > job->build_capacity * 90) {
          ok = false;
          metrics_.shrink_cancelled.fetch_add(1, std::memory_order_relaxed);
        }
      }
    }
    if (ok && job->kind != RouteRebuildJob::Kind::kGrow &&
        st->trust_state == RouteTrustState::kAvailable &&
        job->kind == RouteRebuildJob::Kind::kRebuild) {
      // The route became Available through some other publication; the
      // candidate is dropped (should not happen with inflight dedup).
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
      // The committed tier enters the Manifest in the same transaction
      // (docs section 11): a capacity-only route delta. Recovery must
      // never rebuild a route below a committed tier, so grow and rebuild
      // publications record their tier as well.
      Status persist = PersistRouteCapacityLocked(job->route,
                                                  job->build_capacity);
      if (!persist.ok()) {
        // Manifest failure: the publication is aborted wholesale; the old
        // table stays resident and the reservation is released below.
        ok = false;
        metrics_.shrink_cancelled.fetch_add(1, std::memory_order_relaxed);
      } else {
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
      }
      if (ok) {
        status = Status::OK();
      } else {
        status = Status::Busy("epoch engine: rebuild publish aborted");
      }
    } else {
      status = Status::Busy("epoch engine: rebuild publish aborted");
    }
  }

  if (status.ok()) {
    switch (job->kind) {
      case RouteRebuildJob::Kind::kGrow:
        metrics_.grow_success.fetch_add(1, std::memory_order_relaxed);
        break;
      case RouteRebuildJob::Kind::kShrink:
        metrics_.shrink_success.fetch_add(1, std::memory_order_relaxed);
        break;
      case RouteRebuildJob::Kind::kRebuild:
        metrics_.rebuild_success.fetch_add(1, std::memory_order_relaxed);
        break;
    }
  } else {
    if (job->reservation != nullptr && capacity_ != nullptr &&
        job->reservation->account() == CapacityAccount::kBuild) {
      capacity_->ReleaseBuild(job->reservation.get());
    }
    job->reservation.reset();
    if (job->kind == RouteRebuildJob::Kind::kShrink) {
      metrics_.shrink_failure.fetch_add(1, std::memory_order_relaxed);
    } else {
      metrics_.rebuild_failure.fetch_add(1, std::memory_order_relaxed);
    }
  }
  return status.ok();
}

Status EpochEngine::PersistRouteCapacityLocked(uint64_t route,
                                               uint64_t capacity) {
  // Writer gate + DB mutex held. One capacity-only route delta carries the
  // committed tier into the Manifest (docs
  // route_cuckoo_collision_and_shrink_design.md section 11); the sink/shift
  // fields stay zero so replay treats it as a pure capacity update.
  EpochManifestRecord record;
  record.kind = ManifestRecordKind::kRouteDelta;
  record.route_delta.route = route;
  record.route_delta.cuckoo_capacity = capacity;
  const uint64_t record_seq = next_record_seq_.fetch_add(1);
  record.record_seq = record_seq;
  std::vector<EpochManifestRecord> records;
  records.push_back(std::move(record));
  std::string blob;
  EncodeRecordsCounted(records, &blob);
  if (blob.empty()) return Status::OK();
  VersionEdit edit;
  edit.SetEpochSlabRecords(blob);
  return db_->versions_->LogAndApply(cfd_, *cfd_->GetLatestMutableCFOptions(),
                                     &edit, &db_->mutex_,
                                     db_->directories_.GetDbDir());
}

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
    if (st == nullptr || st->trust_state != RouteTrustState::kAvailable ||
        st->cuckoo == nullptr ||
        st->generation != hint.post_sink_generation ||
        st->cuckoo_capacity != hint.current_capacity) {
      drop_hint();
      metrics_.shrink_cancelled.fetch_add(1, std::memory_order_relaxed);
      continue;
    }
    {
      std::lock_guard<std::mutex> cl(capacity_mu_);
      if (rebuild_jobs_.count(hint.route) != 0) {
        // grow/rebuild/shrink already running for the route: no second
        // candidate (docs section 9).
        shrink_hints_.erase(hint.route);
        metrics_.shrink_cancelled.fetch_add(1, std::memory_order_relaxed);
        continue;
      }
    }
    const std::vector<RouteKeyEntry> live_keys =
        RouteStateManager::DedupLiveKeys(*st);
    const uint64_t live = live_keys.size();
    const uint64_t current_capacity = st->cuckoo_capacity;
    const uint64_t c0 = route_states_->env().initial_capacity;
    if (current_capacity <= c0 || live * 100 >= current_capacity * 35) {
      // The route no longer satisfies the trigger (a racing flush lifted
      // the load, or the table is already at C0): cancel (docs section 9).
      drop_hint();
      metrics_.shrink_cancelled.fetch_add(1, std::memory_order_relaxed);
      continue;
    }
    const uint64_t target = route_states_->ShrinkTargetCapacity(
        current_capacity, live);
    if (target == 0) {
      drop_hint();
      metrics_.shrink_cancelled.fetch_add(1, std::memory_order_relaxed);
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
        metrics_.shrink_cancelled.fetch_add(1, std::memory_order_relaxed);
        continue;
      }
      shrink_hints_.erase(hint.route);  // one attempt per hint (docs section 6)
      RouteRebuildJob& job = rebuild_jobs_[hint.route];
      job.route = hint.route;
      job.source_generation = hint.post_sink_generation;
      job.build_capacity = target;
      job.kind = RouteRebuildJob::Kind::kShrink;
      job.source_capacity = current_capacity;
      job.reservation = std::move(reservation);
      job.captured_keys = live_keys;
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
  EpochInstallGuard gate(this);
  auto current = std::atomic_load(&published_);
  if (current == nullptr) return Status::Busy("epoch engine: no snapshot");
  const RouteState* st = current->route_state(route);
  if (st == nullptr || st->cuckoo_token == nullptr ||
      st->cuckoo_token->account() != CapacityAccount::kResident) {
    return Status::Busy("epoch engine: eviction victim vanished");
  }
  if (st->handle != nullptr) {
    return Status::Busy("epoch engine: handle routes are never KSE-evicted");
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
      // Handle routes are never KSE-evicted: their capacity token funds the
      // handle table, and dropping it here would orphan the resident index.
      if (st->handle != nullptr) continue;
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
    // Handle routes are invisible to the KSE rebuild/grow machinery: growth
    // and rebase happen synchronously inside the writer gate (which needs
    // no catch-up), and KSE table builds must never touch handle states.
    if (st->handle != nullptr) continue;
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
  if (best_route == std::numeric_limits<uint64_t>::max()) {
    // No trust-rebuild/grow candidate: sink-created shrink hints get their
    // chance, so an opportunistic shrink can never delay a correctness
    // rebuild (docs/route_cuckoo_collision_and_shrink_design.md section 9).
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
  out.shrink_hint_count =
      metrics_.shrink_hint_count.load(std::memory_order_relaxed);
  out.shrink_success =
      metrics_.shrink_success.load(std::memory_order_relaxed);
  out.shrink_failure =
      metrics_.shrink_failure.load(std::memory_order_relaxed);
  out.shrink_cancelled =
      metrics_.shrink_cancelled.load(std::memory_order_relaxed);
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
  // ---- PreStage buffer metrics (docs/prestage_buffer_design.md sec. 15) ----
  out.prestage_get_hit =
      metrics_.prestage_get_hit.load(std::memory_order_relaxed);
  out.prestage_get_miss =
      metrics_.prestage_get_miss.load(std::memory_order_relaxed);
  out.prestage_direct_sst_probe =
      metrics_.prestage_direct_sst_probe.load(std::memory_order_relaxed);
  out.prestage_false_candidate_fallback =
      metrics_.prestage_false_candidate_fallback.load(
          std::memory_order_relaxed);
  out.prestage_partial_dirty_fallback =
      metrics_.prestage_partial_dirty_fallback.load(
          std::memory_order_relaxed);
  out.prestage_untrusted_fallback =
      metrics_.prestage_untrusted_fallback.load(std::memory_order_relaxed);
  out.prestage_fallback_sst_probes =
      metrics_.prestage_fallback_sst_probes.load(std::memory_order_relaxed);
  out.prestage_predictive_growth =
      metrics_.prestage_predictive_growth.load(std::memory_order_relaxed);
  out.prestage_blocking_growth =
      metrics_.prestage_blocking_growth.load(std::memory_order_relaxed);
  out.prestage_growth_failed =
      metrics_.prestage_growth_failed.load(std::memory_order_relaxed);
  out.prestage_seal_count =
      metrics_.prestage_seal_count.load(std::memory_order_relaxed);
  out.prestage_scatter_count =
      metrics_.prestage_scatter_count.load(std::memory_order_relaxed);
  out.flush_count = metrics_.flush_count.load(std::memory_order_relaxed);
  out.flush_snapshot_clone_ns =
      metrics_.flush_snapshot_clone_ns.load(std::memory_order_relaxed);
  out.flush_route_apply_ns =
      metrics_.flush_route_apply_ns.load(std::memory_order_relaxed);
  out.manifest_encode_ns =
      metrics_.manifest_encode_ns.load(std::memory_order_relaxed);
  out.manifest_encode_count =
      metrics_.manifest_encode_count.load(std::memory_order_relaxed);
  // Prestage keys are accounted by route Handle-Locator state.  There is no
  // standalone prestage Cuckoo/capacity to report anymore.
  // ---- compaction coordinator metrics (design section 12) ----
  out.plan_count = cmetrics_.plan_count.load(std::memory_order_relaxed);
  out.reservation_success =
      cmetrics_.reservation_success.load(std::memory_order_relaxed);
  out.reservation_failure =
      cmetrics_.reservation_failure.load(std::memory_order_relaxed);
  {
    std::lock_guard<std::mutex> sched(
        const_cast<std::mutex&>(compaction_exec_mu_));
    out.active_jobs = jobs_in_flight_;
    out.install_queue_depth =
        trivial_tasks_.size() + done_jobs_.size() + ready_jobs_.size();
  }
  out.worker_count = num_workers_;
  out.jobs_in_flight = out.active_jobs;
  out.stale_plan_retry =
      cmetrics_.stale_plan_retry.load(std::memory_order_relaxed);
  out.compaction_job_count =
      cmetrics_.compaction_job_count.load(std::memory_order_relaxed);
  out.job_input_sst_count =
      cmetrics_.job_input_sst_count.load(std::memory_order_relaxed);
  out.job_input_sst_bytes =
      cmetrics_.job_input_sst_bytes.load(std::memory_order_relaxed);
  out.job_output_sst_count =
      cmetrics_.job_output_sst_count.load(std::memory_order_relaxed);
  out.job_output_sst_bytes =
      cmetrics_.job_output_sst_bytes.load(std::memory_order_relaxed);
  out.job_run_time_ns = cmetrics_.job_run_time_ns.load(std::memory_order_relaxed);
  out.scatter_job_count =
      cmetrics_.scatter_job_count.load(std::memory_order_relaxed);
  out.scatter_job_ns = cmetrics_.scatter_job_ns.load(std::memory_order_relaxed);
  out.sink_job_count = cmetrics_.sink_job_count.load(std::memory_order_relaxed);
  out.sink_job_ns = cmetrics_.sink_job_ns.load(std::memory_order_relaxed);
  out.trivial_move_count =
      cmetrics_.trivial_move_count.load(std::memory_order_relaxed);
  out.trivial_move_bytes =
      cmetrics_.trivial_move_bytes.load(std::memory_order_relaxed);
  out.metadata_only_count =
      cmetrics_.metadata_only_count.load(std::memory_order_relaxed);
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
  out.install_resolve_ns =
      cmetrics_.install_resolve_ns.load(std::memory_order_relaxed);
  out.install_sinkloop_ns =
      cmetrics_.install_sinkloop_ns.load(std::memory_order_relaxed);
  out.install_encode_ns =
      cmetrics_.install_encode_ns.load(std::memory_order_relaxed);
  out.install_logapply_ns =
      cmetrics_.install_logapply_ns.load(std::memory_order_relaxed);
  out.manifest_bytes = cmetrics_.manifest_bytes.load(std::memory_order_relaxed);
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
  const uint64_t t_assign = EpochGetProfMark();
  const uint64_t route = partition_map_.AssignStableRoute(key);
  const RouteState* rstate = snap->route_state(route);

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
    EpochGetProfAdd(9, t_res);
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
    return probe_ref(*ref, skip_filters);
  };
  auto probe_bottom = [&]() -> Status {
    const uint64_t t_fb = EpochGetProfMark();
    const SstRef* ref = snap->FindBottomFile(route, *st.ucmp, key);
    EpochGetProfAdd(8, t_fb);
    if (ref == nullptr) return Status::OK();
    // Sampled: one unconditional shared atomic RMW per Get measurably
    // degrades multi-thread scaling (cache-line ping-pong).
    SampledAdd(&metrics_.get_bottom_sst_probes);
    return probe_ref(*ref);
  };

  // 2. Route tombstones establish the covering tombstone watermark
  // (docs section 5.1: the route range-tombstone index of the same
  // EpochSnapshot).
  const uint64_t t_tomb = EpochGetProfMark();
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
  EpochGetProfAdd(4, t_tomb);

  // (Handle mode has no second prestage probe: prestage keys share the
  // route's single Cuckoo table, and their slot SST is just another locator
  // target - docs/handle_locator_design.md section 7.1. Unindexed window
  // slots are still covered by the route-local fallback below.)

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
    // 3. Handle-locator single probe (docs/handle_locator_design.md
    // section 7.1): one route Cuckoo lookup yields a handle, one locator
    // array access yields the single SST. The fast path is usable for
    // Available routes and for PartiallyUntrusted routes whose two
    // candidate buckets are both clean; it is never consulted for
    // Untrusted routes (index == nullptr by construction).
    bool fast_path = false;
    const RouteHandleIndex* index = nullptr;
    const LocatorDirectory* locator = nullptr;
    if (__builtin_expect(rstate->handle != nullptr &&
                                 rstate->handle->index != nullptr,
                             1)) {
      index = rstate->handle->index.get();
      locator = rstate->handle->locator.get();
    }
    if (__builtin_expect(index != nullptr && locator != nullptr, 1)) {
      const uint64_t t_rc = EpochGetProfMark();
      const SlabKeyHash& hash = ensure_slab_hash(handle_states_->hash_seed());
      uint64_t b1 = 0;
      uint64_t b2 = 0;
      index->CandidateBuckets(hash, &b1, &b2);
      fast_path = RouteFastPathUsable(
          rstate->trust_state,
          rstate->dirty_buckets != nullptr && rstate->dirty_buckets->Test(b1),
          rstate->dirty_buckets != nullptr && rstate->dirty_buckets->Test(b2));
      if (rstate->trust_state == RouteTrustState::kPartiallyUntrusted) {
      if (__builtin_expect(fast_path, 1)) {
          SampledAdd(&metrics_.get_partial_clean_lookup);
        } else {
          SampledAdd(&metrics_.get_partial_dirty_fallback);
        }
      }
      if (fast_path) {
        // One probe classifies the authority of the answer (design section
        // 13.1): an exact hit or a fingerprint candidate resolves through
        // the locator to a single SST (the SST-level full-key check
        // decides); a pending collision group forces the route fallback;
        // anything else is an authoritative miss.
        const HandleProbe probe = index->ProbeHandle(hash, b1, b2);
        EpochGetProfAdd(6, t_rc);

        if (__builtin_expect(probe.kind == HandleProbe::Kind::kExactHit ||
                                     probe.kind == HandleProbe::Kind::kCandidate,
                                 1)) {
          SampledAdd(&metrics_.get_cuckoo_hit);
          if (probe.kind == HandleProbe::Kind::kExactHit) {
            SampledAdd(&metrics_.get_probe_exact_hit);
          } else {
            SampledAdd(&metrics_.get_probe_candidate);
          }
          const HandleLocatorEntry& loc = locator->Get(probe.handle);
          if (__builtin_expect(loc.state == HandleLocatorState::kFile &&
                                   loc.file_number != 0,
                               1)) {
            // An exact-group hit names the key's authoritative file: the
            // SST-level full-key check still runs, but the bloom pre-filter
            // is pure overhead there (it almost always reports "maybe
            // present"), so it is skipped. Fingerprint candidates keep the
            // filter (false positives are common in the 16-bit space).
            const bool skip_filters =
                probe.kind == HandleProbe::Kind::kExactHit;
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
              SampledAdd(&metrics_.get_direct_probe_full_key_miss);
              need_fallback = true;
            } else {
              // The locator names a file the index no longer tracks; the
              // fallback over the live files stays safe.
              need_fallback = true;
            }
          } else {
            SampledAdd(&metrics_.get_logical_slots_skipped);
            // Empty/retired/invalid locator entries are never terminal;
            // search the route from newest to oldest.
            need_fallback = true;
          }
        } else if (probe.kind == HandleProbe::Kind::kUntrusted) {
          // The collision group was discovered incrementally and is not
          // built yet; its buckets are published dirty. Never treat the
          // unanswered probe as authoritative.
          SampledAdd(&metrics_.get_probe_untrusted);
          need_fallback = true;
        } else {
          // Authoritative miss (design section 7.2): both candidate buckets
          // are trusted, so this proves the whole route's non-bottom SSTs
          // do not hold a newer version of the key in this read view.
          // Skip every non-bottom SST, probe at most the one bottom range
          // candidate and terminate without fallback.
          SampledAdd(&metrics_.get_probe_clean_miss);
          SampledAdd(&metrics_.get_authoritative_miss);
          s = probe_bottom();
          if (!s.ok() && !s.IsNotFound()) return s;
          checked_bottom = true;
        }
      } else {
        EpochGetProfAdd(6, t_rc);
        // Dirty candidate bucket(s) or an Untrusted route: the Cuckoo
        // conclusion is never consulted; the route-local fallback keeps
        // the read correct (docs section 3.3).
        if (rstate->trust_state == RouteTrustState::kUntrusted) {
          SampledAdd(&metrics_.get_untrusted_fallback);
        }
        need_fallback = true;
      }
    } else {
      // Untrusted route (index == nullptr): always fallback.
      SampledAdd(&metrics_.get_untrusted_fallback);
      need_fallback = true;
    }
  }

  // 3.5. Route-local fallback (docs section 5.5): only the files of this
  // key's unique route, newest to oldest - the unpartitioned window slots
  // first (newest layer above stage 0), then the partitions on the route
  // path. Logical empty slots (file_number == 0) are skipped and can never
  // terminate the walk.
  if (need_fallback) {
    g_epoch_fallback_gets.fetch_add(1, std::memory_order_relaxed);
    RecordRouteFallbackCost(route, /*probes=*/1);
    if (!tombstones_untrusted) {
      const auto& slots = snap->PrestageSlots();
      for (auto it = slots.rbegin(); it != slots.rend(); ++it) {
        if (it->file_number == 0) continue;
        SampledAdd(&metrics_.get_fallback_sst_probes);
        s = probe_ref(*it);
        if (!s.ok()) return s;
        if (st.Terminal()) {
          return FinishGet(&st);
        }
      }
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
      // Sampled like every other Get-path counter: an unconditional shared
      // atomic RMW per Get measurably degrades multi-thread scaling
      // (cache-line ping-pong).
      SampledAdd(&metrics_.get_bottom_sst_probes);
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

// Roll sorted point rows into ~target-byte chunks (the same threshold a
// default flush applies via target_file_size_base) and build one SST per
// chunk. A zero target disables rolling: one chunk, historical behavior.
Status EpochEngine::BuildSplitSsts(
    ColumnFamilyData* cfd, const MutableCFOptions& moptions,
    const FileOptions& fopts,
    const std::vector<std::pair<std::string, std::string>>& rows,
    uint64_t target_file_size,
    const std::vector<SequenceNumber>& snapshots, SequenceNumber job_snapshot,
    SnapshotChecker* snapshot_checker, std::vector<SplitChunk>* chunks) {
  chunks->clear();
  if (rows.empty()) return Status::OK();
  static constexpr uint64_t kPerEntryOverhead = 16;
  std::vector<std::pair<size_t, size_t>> spans;  // [begin, end), >= 1 row
  size_t begin = 0, acc = 0;
  for (size_t i = 0; i < rows.size(); ++i) {
    if (target_file_size > 0 && acc >= target_file_size && i > begin) {
      spans.emplace_back(begin, i);
      begin = i;
      acc = 0;
    }
    acc += rows[i].first.size() + rows[i].second.size() + kPerEntryOverhead;
  }
  spans.emplace_back(begin, rows.size());
  const uint32_t cfid = cfd->GetID();
  for (const auto& span : spans) {
    std::vector<std::pair<std::string, std::string>> chunk_rows(
        rows.begin() + span.first, rows.begin() + span.second);
    auto point_iter = std::make_unique<VectorInternalIterator>(
        chunk_rows, &cfd->internal_comparator());
    FileMetaData meta;
    meta.fd = FileDescriptor(db_->versions_->NewFileNumber(), 0, 0);
    Status bs = BuildSstFromEntries(
        moptions, fopts, point_iter.get(),
        std::vector<std::unique_ptr<FragmentedRangeTombstoneIterator>>{},
        /*write_range_tombstones=*/false, meta.fd.GetNumber(), &meta,
        snapshots, job_snapshot, snapshot_checker);
    if (!bs.ok()) return bs;
    if (meta.fd.GetFileSize() == 0) continue;  // all entries dropped
    SplitChunk chunk;
    chunk.ref.file_number = meta.fd.GetNumber();
    chunk.ref.file_size = meta.fd.GetFileSize();
    chunk.ref.path_id = meta.fd.GetPathId();
    chunk.ref.smallest_seqno = meta.fd.smallest_seqno;
    chunk.ref.largest_seqno = meta.fd.largest_seqno;
    chunk.ref.smallest_internal_key = meta.smallest.Encode().ToString();
    chunk.ref.largest_internal_key = meta.largest.Encode().ToString();
    std::unordered_set<std::string> seen;
    for (const auto& row : chunk_rows) {
      ParsedInternalKey ikey;
      Status s = ParseInternalKey(Slice(row.first), &ikey, false);
      if (!s.ok()) return s;
      std::string slab_key = MakeSlabLookupKey(cfid, ikey.user_key);
      if (seen.insert(slab_key).second) {
        chunk.keys.push_back(std::move(slab_key));
      }
    }
    chunks->push_back(std::move(chunk));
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

// ---------------------------------------------------------------------
// Reservation (docs/compaction_optimization_design.md section 4)
// ---------------------------------------------------------------------

namespace {
bool TreeRemovalsValid(const EpochSnapshot& snapshot,
                       const CompactionTreeNode& node, bool root) {
  size_t count = node.inputs.size();
  if (!root && count != 0) --count;
  const auto& files = snapshot.PartitionFiles(node.level, node.partition);
  if (files.size() < count) return false;
  for (size_t i = 0; i < count; ++i) {
    if (files[i].file_number != node.inputs[i].file_number) return false;
  }
  for (const auto& child : node.children) {
    if (!TreeRemovalsValid(snapshot, child, false)) return false;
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
  for (const auto& slot : r.logical_inputs) {
    if (reserved_logical_inputs_.count(slot) != 0) {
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
  for (const auto& slot : r.logical_inputs) {
    reserved_logical_inputs_.insert(slot);
  }
  for (uint64_t route : r.bottom_routes) reserved_bottom_routes_.insert(route);
  for (uint64_t route : r.route_mutations) {
    reserved_route_mutations_.insert(route);
  }
  cmetrics_.reservation_success.fetch_add(1, std::memory_order_relaxed);
  return true;
}

void EpochEngine::ReleaseReservation(const CompactionReservation& r) {
  std::lock_guard<std::mutex> sched(compaction_exec_mu_);
  for (uint64_t file : r.physical_files) reserved_physical_files_.erase(file);
  for (const auto& slot : r.logical_inputs) {
    reserved_logical_inputs_.erase(slot);
  }
  for (uint64_t route : r.bottom_routes) reserved_bottom_routes_.erase(route);
  for (uint64_t route : r.route_mutations) {
    reserved_route_mutations_.erase(route);
  }
}

bool EpochEngine::SstProvablyTombstoneFree(const SstRef& ref) {
  if (db_ == nullptr || cfd_ == nullptr) {
    // Bare planner-test engines have no Version: the metadata proof from
    // the planner is all that is available (and all that is asserted).
    return true;
  }
  FileMetaData copy;
  {
    InstrumentedMutexLock lock(&db_->mutex_);
    FileMetaData* resident =
        cfd_->current()->storage_info()->GetFileMetaDataByNumber(
            ref.file_number);
    if (resident == nullptr) return false;  // input already left the Version
    copy = *resident;
  }
  std::shared_ptr<const TableProperties> props;
  Status s = cfd_->table_cache()->GetTableProperties(
      db_->file_options_for_compaction_, cfd_->internal_comparator(), copy,
      &props);
  // Section 7.2: an impact range that cannot be proven from the persisted
  // metadata must go through the regular merge, never through a move.
  return s.ok() && props != nullptr && props->num_range_deletions == 0;
}

// ---------------------------------------------------------------------
// Planning
// ---------------------------------------------------------------------

Status EpochEngine::BuildTrivialTaskPatch(CompactionTask* task) {
  if (task == nullptr || task->source == nullptr) {
    return Status::InvalidArgument("epoch compaction: null trivial task");
  }
  auto patch = std::make_shared<MetadataPatch>();
  patch->base_record_seq = task->source_record_seq;

  std::set<uint64_t> consumed_files;
  for (const auto& ref : task->merge_inputs) {
    if (ref.file_number != 0) consumed_files.insert(ref.file_number);
  }
  // Metadata-only/trivial sink tasks do not carry merge_inputs from the
  // native planner.  Their candidate is still the authoritative consumed
  // physical fact and must be represented in the patch.
  if (consumed_files.empty() && task->trivial.ref.file_number != 0) {
    consumed_files.insert(task->trivial.ref.file_number);
  }

  const uint32_t bottom = task->source->num_levels();
  for (uint64_t route = 0; route < task->source->route_count(); ++route) {
    const RouteState* state = task->source->route_state(route);
    if (state == nullptr || state->handle == nullptr ||
        state->handle->file_handles == nullptr) {
      continue;
    }
    std::vector<HandleRemap> remaps;
    const bool exits_to_bottom = task->sink_routes.count(route) != 0;
    for (uint64_t file : consumed_files) {
      const auto* handles = state->handle->file_handles->Lookup(file);
      if (handles == nullptr) continue;
      patch->base_route_generation.emplace(route, state->generation);
      if (exits_to_bottom) {
        if (state->handle->owners == nullptr) {
          return Status::Corruption(
              "epoch compaction: sink reverse image is missing");
        }
        for (Handle handle : *handles) {
          const HandleLocatorEntry& loc =
              state->handle->locator != nullptr
                  ? state->handle->locator->Get(handle)
                  : LocatorDirectory::kInvalidEntry();
          if (loc.state != HandleLocatorState::kFile ||
              loc.file_number != file) {
            continue;
          }
          std::vector<std::string> keys;
          state->handle->owners->CollectByHandle(handle, file, &keys);
          for (const auto& key : keys) {
            patch->logical_exit.push_back(ExitDescriptor{
                route, IdentityOfHash(SlabHash(key, handle_states_->hash_seed())),
                key, handle, file});
          }
        }
        continue;
      }

      CompactionTask::Leaf serving_leaf{0, 0};
      size_t serving_count = 0;
      for (const auto& leaf : task->leaves) {
        if (leaf.first == bottom) continue;
        if (task->source->PathPartition(route, leaf.first) == leaf.second) {
          serving_leaf = leaf;
          ++serving_count;
        }
      }
      const auto output = task->outputs.find(serving_leaf);
      if (serving_count != 1 || output == task->outputs.end() ||
          output->second.size() != 1) {
        // A handle split across multiple output files cannot be represented
        // by one locator entry.  Preserve correctness by publishing trust
        // loss; the route-local fallback/rebase will repair it later.
        patch->trust_loss_routes.insert(route);
        continue;
      }
      const uint64_t target = output->second.front().file_number;
      if (target == 0) {
        patch->trust_loss_routes.insert(route);
        continue;
      }
      for (Handle handle : *handles) {
        const HandleLocatorEntry& loc =
            state->handle->locator != nullptr
                ? state->handle->locator->Get(handle)
                : LocatorDirectory::kInvalidEntry();
        if (loc.state == HandleLocatorState::kFile &&
            loc.file_number == file) {
          remaps.push_back(HandleRemap{handle, target, false});
        }
      }
    }
    if (!remaps.empty()) {
      std::sort(remaps.begin(), remaps.end(),
                [](const HandleRemap& a, const HandleRemap& b) {
                  return a.handle < b.handle;
                });
      remaps.erase(std::unique(remaps.begin(), remaps.end(),
                               [](const HandleRemap& a, const HandleRemap& b) {
                                 return a.handle == b.handle;
                               }),
                   remaps.end());
      for (const auto& remap : remaps) {
        const HandleLocatorEntry& old_loc =
            state->handle->locator->Get(remap.handle);
        patch->physical_relocate.push_back(RelocateDescriptor{
            route, remap.handle, old_loc.file_number, remap.file_number,
            remap.empty});
      }
    }
  }
  task->metadata_patch = std::move(patch);
  return Status::OK();
}

std::unique_ptr<CompactionTask> EpochEngine::PlanScatterTask(
    const std::shared_ptr<const EpochSnapshot>& snapshot,
    CompactionTreePlan plan) {
  const Comparator* ucmp =
      cfd_ != nullptr ? cfd_->user_comparator() : nullptr;
  auto task = std::make_unique<CompactionTask>();
  task->kind = CompactionTask::Kind::kPhysicalTree;
  task->plan = std::move(plan);
  task->source = snapshot;
  task->source_record_seq = snapshot->record_seq();
  task->has_sink = TreeHasSinkLeaf(task->plan.root);
  if (task->has_sink) {
    CollectTreeSinkRoutes(task->plan.root, &task->sink_routes);
  }
  CollectTreeLeaves(*snapshot, task->plan.root, &task->leaves);

  if (!options_.disable_trivial_move_for_testing && ucmp != nullptr) {
    TrivialMoveCandidate cand;
    if (TryScatterTrivialMove(*snapshot, partition_map_, *ucmp, task->plan,
                              &cand) &&
        SstProvablyTombstoneFree(cand.ref)) {
      // Section 6.2: the whole payload already lies inside one target
      // child; move it as-is, never opening or rewriting the SST. The
      // target partition is reserved so no other task competes for it
      // (condition 5).
      task->kind = CompactionTask::Kind::kScatterTrivial;
      task->trivial = cand;
      task->outputs[{cand.target_level, cand.target_partition}] = {cand.ref};
      task->merge_inputs.push_back(cand.ref);
      task->reservation.physical_files.push_back(cand.ref.file_number);
      // Reserve both sides of the metadata move.  The target child is
      // exclusive while the move is in flight, and the consumed root prefix
      // must remain reserved as well; otherwise this path would rely on the
      // coordinator's current "trivial queue first" ordering for safety.
      task->reservation.logical_inputs.emplace_back(cand.target_level,
                                                    cand.target_partition);
      CollectTreeConsumedPartitions(task->plan.root, true,
                                    &task->reservation.logical_inputs);
      if (!TryReserveTask(task.get())) {
        return std::unique_ptr<CompactionTask>();
      }
      Status patch_status = BuildTrivialTaskPatch(task.get());
      if (!patch_status.ok()) {
        ReleaseReservation(task->reservation);
        return std::unique_ptr<CompactionTask>();
      }
      return task;
    }
  }

  std::vector<SstRef> tree_inputs;
  CollectTreePhysicalInputs(task->plan.root, true, &tree_inputs);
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
  if (task->merge_inputs.empty() && task->sink_routes.empty()) {
    // Section 11.6 fast no-op: an all-logical scatter has no physical
    // work at all; the metadata-only install replaces the job.
    task->kind = CompactionTask::Kind::kScatterTrivial;
  }
  if (!TryReserveTask(task.get())) {
    return std::unique_ptr<CompactionTask>();
  }
  return task;
}

bool EpochEngine::TryReserveTask(CompactionTask* task) {
  CompactionReservation& r = task->reservation;
  // Section 4: physical inputs and consumed logical prefixes must be
  // exclusive across concurrent tasks.
  if (task->kind == CompactionTask::Kind::kPhysicalTree) {
    for (const auto& ref : task->merge_inputs) {
      if (ref.file_number != 0) {
        r.physical_files.push_back(ref.file_number);
      }
    }
  }
  CollectTreeConsumedPartitions(task->plan.root, true, &r.logical_inputs);
  for (uint64_t route : task->sink_routes) {
    r.bottom_routes.push_back(route);
    r.route_mutations.push_back(route);
  }
  return TryReserve(r);
}

std::unique_ptr<CompactionTask> EpochEngine::PlanNextTask(
    bool allow_background_sink) {
  auto snapshot = current_snapshot();
  if (snapshot == nullptr || cfd_ == nullptr) return nullptr;
  cmetrics_.plan_count.fetch_add(1, std::memory_order_relaxed);

  std::set<std::pair<uint32_t, uint64_t>> skip_partitions;
  std::set<uint64_t> skip_routes;
  {
    std::lock_guard<std::mutex> sched(compaction_exec_mu_);
    skip_partitions = reserved_logical_inputs_;
    skip_routes = reserved_bottom_routes_;
    skip_routes.insert(reserved_route_mutations_.begin(),
                       reserved_route_mutations_.end());
    const uint32_t h1 = snapshot->num_levels() - 1;
    for (const auto& slot : reserved_logical_inputs_) {
      if (slot.first == h1) skip_routes.insert(slot.second);
    }
  }

  const uint32_t H = snapshot->num_levels();
  const Comparator* ucmp =
      cfd_ != nullptr ? cfd_->user_comparator() : nullptr;

  CompactionTreePlan tree = BuildCompactionTree(*snapshot, skip_partitions);
  if (tree.valid) {
    return PlanScatterTask(snapshot, std::move(tree));
  }

  // No scatter closure: opportunistic or mandatory sink.
  SinkPlan sink = PickSink(*snapshot, allow_background_sink, skip_routes);
  if (sink.inputs.empty()) return nullptr;
  auto task = std::make_unique<CompactionTask>();
  task->plan.valid = true;
  task->plan.root.level = H - 1;
  task->plan.root.partition = sink.route;
  task->plan.root.inputs = sink.inputs;
  task->plan.root.sink_leaf = true;
  task->standalone_sink = true;
  task->background_sink = sink.background;
  task->source = snapshot;
  task->source_record_seq = snapshot->record_seq();
  task->has_sink = true;
  task->sink_routes.insert(sink.route);
  task->leaves.insert({H, sink.route});

  if (!options_.disable_trivial_move_for_testing && ucmp != nullptr) {
    TrivialMoveCandidate cand;
    if (TrySinkTrivialMove(*snapshot, partition_map_, *ucmp, sink.route,
                           sink.inputs, &cand) &&
        SstProvablyTombstoneFree(cand.ref)) {
      // Section 7.1: single H-1 SST, no bottom overlap, range inside the
      // route's bottom: sink by moving the SstRef as-is.
      task->kind = CompactionTask::Kind::kSinkTrivial;
      task->trivial = cand;
      task->outputs[{H, sink.route}] = {cand.ref};
      task->merge_inputs.push_back(cand.ref);
      task->reservation.physical_files.push_back(cand.ref.file_number);
      // A trivial sink still consumes the H-1 oldest prefix and mutates the
      // bottom/route state.  Register all corresponding reservation domains
      // just like the regular sink task before returning early.
      CollectTreeConsumedPartitions(task->plan.root, true,
                                    &task->reservation.logical_inputs);
      task->reservation.bottom_routes.push_back(sink.route);
      task->reservation.route_mutations.push_back(sink.route);
      if (!TryReserveTask(task.get())) {
        return nullptr;
      }
      Status patch_status = BuildTrivialTaskPatch(task.get());
      if (!patch_status.ok()) {
        ReleaseReservation(task->reservation);
        return nullptr;
      }
      return task;
    }
  }

  std::vector<SstRef> tree_inputs;
  CollectTreePhysicalInputs(task->plan.root, true, &tree_inputs);
  task->merge_inputs = tree_inputs;
  const InternalKeyComparator& icmp = cfd_->internal_comparator();
  SplitBottomOverlaps(tree_inputs, snapshot->BottomFiles(sink.route), icmp,
                      &task->bottom_inputs[sink.route],
                      &task->bottom_keeps[sink.route]);
  task->merge_inputs.insert(task->merge_inputs.end(),
                            task->bottom_inputs[sink.route].begin(),
                            task->bottom_inputs[sink.route].end());
  if (task->merge_inputs.empty()) {
    // All-logical sink: metadata-only install (shift advance, no output).
    task->kind = CompactionTask::Kind::kSinkTrivial;
    task->trivial.kind = TrivialMoveKind::kNone;
  }
  if (!TryReserveTask(task.get())) return nullptr;
  if (task->kind != CompactionTask::Kind::kPhysicalTree) {
    Status patch_status = BuildTrivialTaskPatch(task.get());
    if (!patch_status.ok()) {
      ReleaseReservation(task->reservation);
      return nullptr;
    }
  }
  return task;
}

bool EpochEngine::TEST_TryScatterTrivialMove(TrivialMoveCandidate* out) {
  auto snapshot = current_snapshot();
  const std::set<std::pair<uint32_t, uint64_t>> no_skip;
  CompactionTreePlan plan = BuildCompactionTree(*snapshot, no_skip);
  const Comparator* ucmp =
      cfd_ != nullptr ? cfd_->user_comparator() : nullptr;
  if (ucmp == nullptr) return false;
  if (!TryScatterTrivialMove(*snapshot, partition_map_, *ucmp, plan, out)) {
    return false;
  }
  return SstProvablyTombstoneFree(out->ref);
}

bool EpochEngine::TEST_TrySinkTrivialMove(uint64_t route,
                                          TrivialMoveCandidate* out) {
  auto snapshot = current_snapshot();
  const Comparator* ucmp =
      cfd_ != nullptr ? cfd_->user_comparator() : nullptr;
  if (ucmp == nullptr) return false;
  const auto& files = snapshot->PartitionFiles(snapshot->num_levels() - 1,
                                               route);
  std::vector<SstRef> inputs(files.begin(), files.end());
  if (!TrySinkTrivialMove(*snapshot, partition_map_, *ucmp, route, inputs,
                          out)) {
    return false;
  }
  return SstProvablyTombstoneFree(out->ref);
}

std::unique_ptr<CompactionTask> EpochEngine::TEST_PlanNextTask(
    bool allow_background_sink) {
  return PlanNextTask(allow_background_sink);
}

std::unique_ptr<CompactionTask> EpochEngine::TEST_StressPlanScatter(
    const CompactionTreePlan& plan) {
  auto snapshot = current_snapshot();
  if (snapshot == nullptr) return nullptr;
  return PlanScatterTask(snapshot, plan);
}

Status EpochEngine::TEST_StressExecuteTask(std::unique_ptr<CompactionTask> task) {
  if (task == nullptr) return Status::InvalidArgument("null stress task");
  // The stress hook must exercise the same physical path as the coordinator;
  // installing a task with a null CompactionJob would only test metadata.
  if (task->kind == CompactionTask::Kind::kPhysicalTree) {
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
  std::lock_guard<std::mutex> sched(compaction_exec_mu_);
  return ready_jobs_.empty() && trivial_tasks_.empty() && done_jobs_.empty() &&
         jobs_in_flight_ == 0 && reserved_physical_files_.empty() &&
         reserved_logical_inputs_.empty() && reserved_bottom_routes_.empty() &&
         reserved_route_mutations_.empty();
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
    const Comparator* ucmp = cfd_->user_comparator();
    std::sort(task->ordered_leaves.begin(), task->ordered_leaves.end(),
              [ucmp](const auto& a, const auto& b) {
                if (!a.second.has_smallest) return b.second.has_smallest;
                if (!b.second.has_smallest) return false;
                return ucmp->CompareWithoutTimestamp(a.second.smallest,
                                                     b.second.smallest) < 0;
              });
    for (size_t i = 1; i < task->ordered_leaves.size(); ++i) {
      const KeyRange& previous = task->ordered_leaves[i - 1].second;
      const KeyRange& current = task->ordered_leaves[i].second;
      if (!previous.has_largest || !current.has_smallest ||
          ucmp->CompareWithoutTimestamp(previous.largest_exclusive,
                                        current.smallest) != 0) {
        return Status::Corruption(
            "epoch compaction tree: final leaf ranges are not contiguous");
      }
      task->subcompaction_boundaries.push_back(current.smallest);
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
    // stage slots keep exact 1:1 FIFO/KSE arithmetic, so each stage leaf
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
    task->compaction->SetInputVersion(cfd_->current());
    task->compaction->SetBottommostLevelForEpoch(false);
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
    task->job->Prepare();
  }
  return Status::OK();
}

void EpochEngine::RunPhysicalTaskOnWorker(CompactionTask* task) {
  if (task->job == nullptr) return;
  const auto start = std::chrono::steady_clock::now();
  TEST_SYNC_POINT("EpochEngine::CompactionJob:BeforeRun");
  task->run_status = task->job->Run();
  TEST_SYNC_POINT("EpochEngine::CompactionJob:AfterRun");
  const uint64_t job_ns = static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now() - start)
          .count());
  cmetrics_.job_run_time_ns.fetch_add(job_ns, std::memory_order_relaxed);
  if (task->has_sink || task->standalone_sink) {
    cmetrics_.sink_job_count.fetch_add(1, std::memory_order_relaxed);
    cmetrics_.sink_job_ns.fetch_add(job_ns, std::memory_order_relaxed);
  } else {
    cmetrics_.scatter_job_count.fetch_add(1, std::memory_order_relaxed);
    cmetrics_.scatter_job_ns.fetch_add(job_ns, std::memory_order_relaxed);
  }
  if (!task->run_status.ok()) return;

  const auto& snapshot = task->source;
  const uint32_t H = snapshot->num_levels();
  auto out_files = task->job->GetOutputFiles();
  std::vector<FileMetaData*> pending;
  pending.reserve(out_files.size());
  for (auto& result : out_files) {
    pending.push_back(&result.second);
  }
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
      // Stage leaves keep exact 1:1 FIFO-slot/KSE arithmetic: at most one
      // SST per leaf. Only bottom leaves (range-disjoint, binary-searched)
      // may hold one SST per target_file_size split.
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
    ref.epoch_number = meta->epoch_number;
    slot.push_back(std::move(ref));
  }

  // Build the immutable compaction patch from consumed-file reverse images.
  // The native iterator has already produced closed output files; no
  // processed-key side channel or canonical history walk is needed.
  auto patch = std::make_shared<MetadataPatch>();
  patch->base_record_seq = task->source_record_seq;
  for (const auto& item : task->outputs) {
    for (const auto& ref : item.second) {
      FileFact fact;
      fact.file_number = ref.file_number;
      fact.level = item.first.first;
      fact.partition = item.first.second;
      fact.file_size = ref.file_size;
      fact.smallest_seqno = ref.smallest_seqno;
      fact.largest_seqno = ref.largest_seqno;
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
  for (uint64_t route = 0; route < snapshot->route_count(); ++route) {
    const RouteState* state = snapshot->route_state(route);
    if (state == nullptr || state->handle == nullptr ||
        state->handle->locator == nullptr ||
        state->handle->file_handles == nullptr ||
        state->handle->owners == nullptr) {
      continue;
    }
    if (task->sink_routes.count(route) != 0) {
      patch->base_route_generation.emplace(route, state->generation);
    }
    for (uint64_t file : consumed_files) {
      const std::vector<Handle>* handles =
          state->handle->file_handles->Lookup(file);
      if (handles == nullptr) continue;
      patch->base_route_generation.emplace(route, state->generation);
      const bool exits_to_bottom = task->sink_routes.count(route) != 0;
      uint64_t output_file = 0;
      if (!exits_to_bottom) {
        CompactionTask::Leaf serving_leaf{0, 0};
        size_t serving_count = 0;
        for (const auto& leaf : task->leaves) {
          if (leaf.first == H) continue;
          if (snapshot->PathPartition(route, leaf.first) == leaf.second) {
            serving_leaf = leaf;
            ++serving_count;
          }
        }
        if (serving_count == 1) {
          const auto out_it = task->outputs.find(serving_leaf);
          if (out_it != task->outputs.end() && out_it->second.size() == 1) {
            output_file = out_it->second.front().file_number;
          } else if (out_it != task->outputs.end() && out_it->second.size() > 1) {
            patch->trust_loss_routes.insert(route);
          }
        } else {
          patch->trust_loss_routes.insert(route);
        }
      }
      for (Handle handle : *handles) {
        const HandleLocatorEntry& loc = state->handle->locator->Get(handle);
        if (loc.state != HandleLocatorState::kFile ||
            loc.file_number != file) {
          continue;
        }
        if (exits_to_bottom) {
          std::vector<std::string> keys;
          state->handle->owners->CollectByHandle(handle, file, &keys);
          for (const auto& key : keys) {
            patch->logical_exit.push_back(ExitDescriptor{
                route, IdentityOfHash(SlabHash(key, handle_states_->hash_seed())),
                key, handle, file});
          }
        } else if (output_file != 0) {
          patch->physical_relocate.push_back(
              RelocateDescriptor{route, handle, file, output_file, false});
        }
      }
    }
  }
  task->metadata_patch = std::move(patch);
}

void EpochEngine::CleanupNativeTask(CompactionTask* task) {
  if (!task->native_registered && !task->native_scheduled &&
      task->pending_output == nullptr) {
    return;
  }
  InstrumentedMutexLock lock(&db_->mutex_);
  if (task->native_registered) {
    task->compaction->ReleaseCompactionFiles(Status::OK());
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
}

void EpochEngine::DiscardTask(std::unique_ptr<CompactionTask> task) {
  CleanupNativeTask(task.get());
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
  if (!TreeRemovalsValid(current, plan.root, true)) {
    return Status::Incomplete("epoch compaction tree: stale plan");
  }
  if (task.metadata_patch == nullptr) {
    return Status::Incomplete("epoch compaction patch: missing patch");
  }
  {
    if (task.metadata_patch->base_record_seq != task.source_record_seq ||
        task.source_record_seq != current.record_seq()) {
      return Status::Incomplete("epoch compaction patch: stale base sequence");
    }
    for (const auto& item : task.metadata_patch->base_route_generation) {
      const RouteState* state = current.route_state(item.first);
      if (state == nullptr || state->generation != item.second) {
        return Status::Incomplete("epoch compaction patch: stale route generation");
      }
    }
    for (const auto& relocate : task.metadata_patch->physical_relocate) {
      const RouteState* state = current.route_state(relocate.route);
      if (state == nullptr || state->handle == nullptr ||
          state->handle->locator == nullptr) {
        return Status::Incomplete("epoch compaction patch: missing relocate route");
      }
      const HandleLocatorEntry& loc =
          state->handle->locator->Get(relocate.handle);
      if (relocate.expected_file != 0 &&
          (loc.state != HandleLocatorState::kFile ||
           loc.file_number != relocate.expected_file)) {
        return Status::Incomplete(
            "epoch compaction patch: relocate expected file changed");
      }
    }
    for (const auto& exit : task.metadata_patch->logical_exit) {
      const RouteState* state = current.route_state(exit.route);
      if (state == nullptr || state->handle == nullptr ||
          state->handle->owners == nullptr) {
        return Status::Incomplete("epoch compaction patch: missing exit route");
      }
      const OwnerRecord* owner = state->handle->owners->Lookup(
          exit.identity, exit.key);
      if (owner == nullptr ||
          (exit.expected_handle != kHandleNull &&
           owner->handle != exit.expected_handle) ||
          owner->file_number != exit.expected_file) {
        return Status::Incomplete(
            "epoch compaction patch: exit expected owner changed");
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
    std::vector<EpochManifestRecord>* records,
    std::vector<RouteCapacityTransition>* transitions) {
  const auto& plan = task->plan;
  const uint32_t H = task->source->num_levels();

  // ---- sink route state: conditional handle deletes + shift advance ----
  //
  // A sink retires only keys whose current owner resolves to a file this
  // task actually consumed. Physical tasks report exits from the reverse
  // image; trivial moves derive the same set from that image directly.
  // Versions written by a flush that raced the compaction resolve to a
  // different file through the locator and survive (section 7.3 /
  // acceptance 13.1).
  std::map<uint64_t, std::vector<std::string>> sink_delete_keys;
  std::map<uint64_t, std::shared_ptr<const RouteState>> next_states;
  std::map<uint64_t, uint64_t> shift_deltas;
  CollectTreeSinkShiftDeltas(*task->source, plan.root, &shift_deltas);
  if (!task->sink_routes.empty() && options_.enable_epoch_slab) {
    // Physical files this task consumes: the merge inputs plus the route's
    // bottom overlaps (already folded into merge_inputs at plan time, but
    // listed explicitly for trivial tasks that carry no merge set).
    std::set<uint64_t> consumed_files;
    for (const SstRef& ref : task->merge_inputs) {
      if (ref.file_number != 0) consumed_files.insert(ref.file_number);
    }
    // Every task has an immutable patch prepared by the planner/worker.  The
    // publication gate only groups its already-materialized conditional exits;
    // it never reconstructs ownership from a canonical image.
    if (task->metadata_patch == nullptr) {
      return Status::Corruption(
          "epoch compaction: task has no metadata patch");
    }
    for (const auto& exit : task->metadata_patch->logical_exit) {
      sink_delete_keys[exit.route].push_back(exit.key);
    }
    const auto sinkloop_start = std::chrono::steady_clock::now();
    for (uint64_t route : task->sink_routes) {
      const RouteState* old_state = current.route_state(route);
      const std::shared_ptr<CapacityToken> old_token =
          old_state != nullptr ? old_state->cuckoo_token : nullptr;
      std::shared_ptr<const RouteState> next_state;
      RouteApplyInfo apply_info;
      HandleSinkPayload sink_payload;
      Status status = handle_states_->ApplySink(
          old_state, sink_delete_keys[route], shift_deltas[route], route,
          /*watermark=*/0, &next_state, &sink_payload, &apply_info,
          &consumed_files);
      if (!status.ok()) return status;
      RecordTrustLossMetrics(apply_info);
      if (apply_info.shrink_hint_created) {
        // (Consumed by the capacity monitor; handle routes are skipped
        // there until the handle-aware shrink lands, so hints from handle
        // sinks idle harmlessly.)
        std::lock_guard<std::mutex> cl(capacity_mu_);
        shrink_hints_[route] = apply_info.shrink_hint;
        metrics_.shrink_hint_count.fetch_add(1, std::memory_order_relaxed);
      }
      next_states.emplace(route, std::move(next_state));
      const std::shared_ptr<CapacityToken> new_token =
          next_states[route]->cuckoo_token;
      if (old_token != new_token) {
        transitions->push_back(
            RouteCapacityTransition{route, old_token, new_token});
      }
      EpochManifestRecord sink_rec;
      sink_rec.kind = ManifestRecordKind::kHandleSink;
      sink_rec.handle_sink = std::move(sink_payload);
      records->push_back(std::move(sink_rec));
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
      std::shared_ptr<const RouteState> untrusted;
      Status us = HandleStateManager::ApplyTrustLoss(
          old_state, route, &untrusted);
      if (!us.ok()) return us;
      next->SetRouteState(route, untrusted);
      transitions->push_back(
          RouteCapacityTransition{route, old_token, nullptr});
      EpochManifestRecord snapshot_record;
      snapshot_record.kind = ManifestRecordKind::kHandleSnapshot;
      snapshot_record.handle_snapshot = handle_states_->SnapshotOf(
          *untrusted, route);
      records->push_back(std::move(snapshot_record));
    }
  }

  // ---- partition / bottom deltas ----
  if (!RemoveTreeInputs(next, plan.root, true, records)) {
    return Status::Incomplete("epoch compaction tree: stale child");
  }
  const InternalKeyComparator& icmp = cfd_->internal_comparator();
  for (const CompactionTask::Leaf& leaf : task->leaves) {
    auto output = task->outputs.find(leaf);
    if (leaf.first == H) {
      const uint64_t route = leaf.second;
      const auto& old_bottom = task->bottom_inputs[route];
      if (!old_bottom.empty()) {
        EpochManifestRecord remove;
        remove.kind = ManifestRecordKind::kPartitionFiles;
        remove.partition_files.level = H;
        remove.partition_files.partition = route;
        remove.partition_files.add = false;
        remove.partition_files.files = old_bottom;
        records->push_back(std::move(remove));
      }
      // A trivial sink move never merged bottom files: start from the
      // latest committed bottom list (the reservation and validation make
      // it identical to the planned one).
      std::vector<SstRef> bottom =
          task->trivial.kind == TrivialMoveKind::kSinkToBottom &&
                  old_bottom.empty()
              ? current.BottomFiles(route)
              : task->bottom_keeps[route];
      if (output != task->outputs.end() && !output->second.empty()) {
        // Bottom outputs of one sink leaf are range-disjoint
        // target_file_size splits, already sorted by smallest key.
        EpochManifestRecord add;
        add.kind = ManifestRecordKind::kPartitionFiles;
        add.partition_files.level = H;
        add.partition_files.partition = route;
        add.partition_files.add = true;
        for (const SstRef& out_ref : output->second) {
          bottom.push_back(out_ref);
          add.partition_files.files.push_back(out_ref);
        }
        records->push_back(std::move(add));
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
      // The route's handle delta (deletes, retire, shift) was already
      // emitted as kHandleSink in the sink section above; bottom outputs
      // need no per-key index rewrite.
      continue;
    }
    EpochManifestRecord record;
    record.kind = ManifestRecordKind::kPartitionFiles;
    record.partition_files.level = leaf.first;
    record.partition_files.partition = leaf.second;
    record.partition_files.add = true;
    if (output == task->outputs.end() || output->second.empty()) {
      // Section 6.3: an empty leaf only appends a logical slot; no empty
      // SST is ever created.
      next->AppendEmptySlot(leaf.first, leaf.second);
      record.partition_files.files.push_back(SstRef{});
    } else {
      // Non-bottom leaves hold exactly one SST (enforced at extraction);
      // bottom leaves are handled above.
      assert(output->second.size() == 1);
      next->AppendSst(leaf.first, leaf.second, output->second.front());
      record.partition_files.files.push_back(output->second.front());
    }
    records->push_back(std::move(record));
  }

  // ---- scatter handle remap ---------------------------------------------
  // Physical workers already emitted exact handle->output facts.  Apply
  // those facts directly; trivial tasks derive the same mapping through the
  // writer reverse image without scanning a canonical key log.
  if (options_.enable_epoch_slab && !task->leaves.empty()) {
    for (const auto& sunk : next_states) {
      next->SetRouteState(sunk.first, sunk.second);
    }
    std::set<uint64_t> consumed;
    for (const SstRef& ref : task->merge_inputs) {
      if (ref.file_number != 0) consumed.insert(ref.file_number);
    }
    std::map<uint64_t, std::vector<HandleRemap>> remaps_by_route;
    if (task->metadata_patch != nullptr) {
      for (const auto& relocate : task->metadata_patch->physical_relocate) {
        if (task->metadata_patch->trust_loss_routes.count(relocate.route) !=
            0) {
          continue;
        }
        remaps_by_route[relocate.route].push_back(
            HandleRemap{relocate.handle, relocate.output_file, relocate.empty});
      }
    }
    for (auto& item : remaps_by_route) {
      const uint64_t route = item.first;
      const RouteState* old_state = next->route_state(route);
      if (old_state == nullptr) continue;
      std::sort(item.second.begin(), item.second.end(),
                [](const HandleRemap& a, const HandleRemap& b) {
                  return a.handle < b.handle;
                });
      item.second.erase(
          std::unique(item.second.begin(), item.second.end(),
                      [](const HandleRemap& a, const HandleRemap& b) {
                        return a.handle == b.handle;
                      }),
          item.second.end());
      const std::shared_ptr<CapacityToken> old_token =
          old_state->cuckoo_token;
      std::shared_ptr<const RouteState> remapped;
      HandleScatterPayload scatter_payload;
      Status ss = handle_states_->ApplyScatterRemap(
          old_state, std::move(item.second), route, /*watermark=*/0, &remapped,
          &scatter_payload);
      if (!ss.ok()) return ss;
      next->SetRouteState(route, std::move(remapped));
      const std::shared_ptr<CapacityToken> new_token =
          next->route_state(route)->cuckoo_token;
      if (old_token != new_token) {
        transitions->push_back(
            RouteCapacityTransition{route, old_token, new_token});
      }
      EpochManifestRecord scatter_rec;
      scatter_rec.kind = ManifestRecordKind::kHandleScatter;
      scatter_rec.handle_scatter = std::move(scatter_payload);
      records->push_back(std::move(scatter_rec));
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
    // Writer gate: the whole install - latest snapshot load, validation,
    // minimal COW delta, Manifest append, LogAndApply, SuperVersion install
    // and publication - is one serialized transaction (sections 3.3, 5 and
    // 9.2).
    EpochInstallGuard gate(this);
    TEST_SYNC_POINT("EpochEngine::CompactionInstall:Begin");

    auto current = std::atomic_load(&published_);
    CowSnapshotStats cow;
    BeginCowCollection(&cow);
    const auto install_apply_start = std::chrono::steady_clock::now();
    auto next = current->Clone();
    std::vector<EpochManifestRecord> records;
    std::vector<RouteCapacityTransition> transitions;
    std::vector<CompactionTask*> accepted;
    // The O(n) per-task apply (COW delta + per-route sink/scatter index
    // rebuild) runs with the writer gate held but the DB mutex RELEASED, so
    // the front-end write threads and other background work are not blocked
    // by it. The gate keeps `published_`/`cfd_->current()` stable, so the
    // captured `current` cannot go stale. Only the (brief) commit that
    // follows - InstallInto, encode, LogAndApply, SuperVersion install -
    // holds the DB mutex.
    db_->mutex_.Unlock();
    for (CompactionTask* task : tasks) {
      Status v = ValidateTaskAgainst(*task, *current);
      if (!v.ok()) {
        cmetrics_.stale_plan_retry.fetch_add(1, std::memory_order_relaxed);
        task->run_status = v;
        continue;
      }
      const auto task_apply_start = std::chrono::steady_clock::now();
      v = ApplyTaskDelta(task, *current, next.get(), &records, &transitions);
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
    CowSnapshotStats* collected = EndCowCollection();
    if (collected != nullptr) {
      cmetrics_.cow_levels_copied.fetch_add(collected->levels_copied,
                                            std::memory_order_relaxed);
      cmetrics_.cow_partition_directories_copied.fetch_add(
          collected->partition_directories_copied, std::memory_order_relaxed);
      cmetrics_.cow_partition_lists_copied.fetch_add(
          collected->partition_lists_copied, std::memory_order_relaxed);
      cmetrics_.bottom_chunks_copied.fetch_add(collected->bottom_chunks_copied,
                                               std::memory_order_relaxed);
      cmetrics_.route_chunks_copied.fetch_add(collected->route_chunks_copied,
                                              std::memory_order_relaxed);
      cmetrics_.tombstone_list_copied.fetch_add(
          collected->tombstone_lists_copied, std::memory_order_relaxed);
    }
    cmetrics_.install_apply_ns.fetch_add(
        static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::steady_clock::now() - install_apply_start)
                .count()),
        std::memory_order_relaxed);

    if (!accepted.empty()) {
      const uint64_t record_seq = next_record_seq_.fetch_add(1);
      next->set_record_seq(record_seq);
      for (auto& record : records) record.record_seq = record_seq;
      VersionEdit edit;
      std::vector<EpochManifestRecord> all_records;
      AttachPendingToEdit(&edit, &all_records);
      all_records.insert(all_records.end(), records.begin(), records.end());
      for (CompactionTask* task : accepted) {
        if (task->kind == CompactionTask::Kind::kPhysicalTree &&
            task->job != nullptr) {
          status = task->job->InstallInto(moptions, &edit);
          if (!status.ok()) break;
        }
      }
      if (status.ok()) {
        // The VersionEdit must carry exactly the same physical file facts
        // that the worker used to build the metadata patch.  This check is
        // deliberately cheap (file-number sets only) and runs before
        // LogAndApply; it prevents a future output-extraction change from
        // publishing an SST that the owner/reverse image does not name.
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
          for (const auto& file : edit.GetNewFiles()) {
            if (file.second.fd.GetNumber() != 0) {
              actual_add.insert(file.second.fd.GetNumber());
            }
          }
          std::set<uint64_t> actual_remove;
          for (const auto& file : edit.GetDeletedFiles()) {
            if (file.second != 0) actual_remove.insert(file.second);
          }
          if (actual_add != expected_add || actual_remove != expected_remove) {
            status = Status::Corruption(
                "epoch compaction install: VersionEdit/file-fact mismatch");
          }
        }
      }
      if (status.ok()) {
        std::string blob;
        const auto install_encode_start = std::chrono::steady_clock::now();
        EncodeRecordsCounted(all_records, &blob);
        cmetrics_.install_encode_ns.fetch_add(
            static_cast<uint64_t>(
                std::chrono::duration_cast<std::chrono::nanoseconds>(
                    std::chrono::steady_clock::now() - install_encode_start)
                    .count()),
            std::memory_order_relaxed);
        if (!blob.empty()) edit.SetEpochSlabRecords(blob);
        cmetrics_.manifest_bytes.fetch_add(blob.size(),
                                          std::memory_order_relaxed);
        {
          // Fault injection (docs/epoch_publication_consistency.md section
          // 12.5): the physical job succeeded but the Manifest install
          // fails. The candidate snapshot is never published and the
          // outputs are rolled back with the job; the plan is replanned.
          Status injected = Status::OK();
          TEST_SYNC_POINT_CALLBACK(
              "EpochEngine::CompactionInstall:InjectLogAndApplyFailure",
              &injected);
          if (!injected.ok()) {
            status = injected;
          }
        }
        if (status.ok()) {
          const auto install_logapply_start = std::chrono::steady_clock::now();
          status = db_->versions_->LogAndApply(cfd_, moptions, &edit,
                                               &db_->mutex_,
                                               db_->directories_.GetDbDir());
          cmetrics_.install_logapply_ns.fetch_add(
              static_cast<uint64_t>(
                  std::chrono::duration_cast<std::chrono::nanoseconds>(
                      std::chrono::steady_clock::now() - install_logapply_start)
                      .count()),
              std::memory_order_relaxed);
        }
      }
      if (status.ok()) {
        // One transaction, one publication: Version, EpochSnapshot and
        // SuperVersion are installed together (sections 9.2 and 13).
        PublishSnapshotLocked(
            std::const_pointer_cast<const EpochSnapshot>(next));
        ApplyCapacityTransitions(transitions);
        SuperVersionContext sv_context(/*create_superversion=*/true);
        db_->InstallSuperVersionAndScheduleWork(cfd_, &sv_context, moptions);
        sv_context.Clean();
        MaybeUpdateBackpressureLocked();
        for (CompactionTask* task : accepted) {
          RecordInstalledTaskMetrics(*task);
        }
        TEST_SYNC_POINT("EpochEngine::CompactionInstall:Committed");
      }
    } else {
      status = Status::Incomplete("epoch compaction install: all plans stale");
    }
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
  switch (task.kind) {
    case CompactionTask::Kind::kPhysicalTree:
      cmetrics_.compaction_job_count.fetch_add(1, std::memory_order_relaxed);
      break;
    case CompactionTask::Kind::kScatterTrivial:
    case CompactionTask::Kind::kSinkTrivial:
      if (task.trivial.kind == TrivialMoveKind::kNone) {
        cmetrics_.metadata_only_count.fetch_add(1, std::memory_order_relaxed);
      } else {
        cmetrics_.trivial_move_count.fetch_add(1, std::memory_order_relaxed);
        cmetrics_.trivial_move_bytes.fetch_add(task.trivial.ref.file_size,
                                               std::memory_order_relaxed);
      }
      break;
  }
  if (task.kind == CompactionTask::Kind::kPhysicalTree) {
    uint64_t in_count = 0, in_bytes = 0;
    for (const auto& ref : task.merge_inputs) {
      ++in_count;
      in_bytes += ref.file_size;
    }
    uint64_t out_count = 0, out_bytes = 0;
    for (const auto& item : task.outputs) {
      for (const auto& ref : item.second) {
        if (ref.file_number == 0) continue;
        ++out_count;
        out_bytes += ref.file_size;
      }
    }
    cmetrics_.job_input_sst_count.fetch_add(in_count,
                                            std::memory_order_relaxed);
    cmetrics_.job_input_sst_bytes.fetch_add(in_bytes,
                                            std::memory_order_relaxed);
    cmetrics_.job_output_sst_count.fetch_add(out_count,
                                             std::memory_order_relaxed);
    cmetrics_.job_output_sst_bytes.fetch_add(out_bytes,
                                             std::memory_order_relaxed);
  }
  // Engine-level progress counters keep their historical semantics.
  if (task.standalone_sink) {
    sink_count_.fetch_add(1, std::memory_order_relaxed);
    if (task.background_sink) {
      background_sink_count_.fetch_add(1, std::memory_order_relaxed);
    }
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
    std::lock_guard<std::mutex> sched(compaction_exec_mu_);
    if (workers_started_) {
      // The background coordinator owns the pipeline.
      return false;
    }
  }
  bool ran_any = false;
  // Drain newly formed closures in one call so no intermediate scheduler
  // wakeup is required between adjacent levels (historical behavior).
  for (;;) {
    bool allow_background = !options_.disable_background_sink_for_testing;
    if (allow_background && db_ != nullptr) {
      InstrumentedMutexLock lock(&db_->mutex_);
      allow_background =
          db_->bg_compaction_scheduled_ == 0 && db_->bg_flush_scheduled_ == 0;
    }
    auto task = PlanNextTask(allow_background);
    if (task == nullptr) return ran_any;
    Status s;
    if (task->kind == CompactionTask::Kind::kPhysicalTree) {
      s = PreparePhysicalTask(task.get());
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
    } else {
      s = InstallTaskBatch({task.get()});
      FinishTask(std::move(task));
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

Status EpochEngine::Recover(const std::vector<EpochManifestRecord>& replay) {
  const FileOptions fopts = db_->file_options_;
  Status s = ValidateFanoutConfig(options_.fanout, options_.non_bottom_stages);
  if (!s.ok()) return s;
  if (options_.enable_epoch_prestage_buffer && options_.fanout > 16) {
    return Status::InvalidArgument(
        "epoch prestage: fanout must be <= 16 (4-bit PreStage locator)");
  }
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
  struct HandleRecordEvent {
    uint64_t seq = 0;
    ManifestRecordKind kind = ManifestRecordKind::kHandleFlush;
    const EpochManifestRecord* record = nullptr;
  };
  std::map<uint64_t, std::vector<HandleRecordEvent>> handle_events;
  uint64_t max_seq = 0;

  for (const auto& r : applied) {
    max_seq = std::max(max_seq, r.record_seq);
    if (r.kind == ManifestRecordKind::kRouteDelta) {
      // KSE-vintage records are not replayable by the handle engine (the
      // format-version gate above already rejects pre-handle DBs; a KSE
      // record at the current version is a committed impossibility).
      return Status::Corruption(
          "epoch manifest: KSE route delta is not supported in handle mode");
    }
    if (r.kind == ManifestRecordKind::kHandleFlush ||
        r.kind == ManifestRecordKind::kHandleScatter ||
        r.kind == ManifestRecordKind::kHandleSink ||
        r.kind == ManifestRecordKind::kHandleSnapshot) {
      uint64_t route = 0;
      if (r.kind == ManifestRecordKind::kHandleFlush) {
        route = r.handle_flush.route;
      } else if (r.kind == ManifestRecordKind::kHandleScatter) {
        route = r.handle_scatter.route;
      } else if (r.kind == ManifestRecordKind::kHandleSink) {
        route = r.handle_sink.route;
      } else {
        route = r.handle_snapshot.route;
      }
      if (route >= route_count) {
        return Status::Corruption("epoch manifest: handle route out of range");
      }
      handle_events[route].push_back(HandleRecordEvent{r.record_seq, r.kind, &r});
      continue;
    }
    if (r.kind == ManifestRecordKind::kPrestageDelta) {
      continue;  // pre-handle vintage; the window now replays from slot
                 // records below
    }
    if (r.kind != ManifestRecordKind::kPartitionFiles) {
      return Status::Corruption("epoch manifest: unexpected record kind");
    }

    const auto& pf = r.partition_files;
    if (pf.level == kTombstoneSstLevel) {
      if (pf.add) {
        for (const auto& ref : pf.files) {
          snapshot->AppendTombstoneSst(ref);
          if (ref.file_number != 0) epoch_indexed_files_.insert(ref.file_number);
        }
      }
      continue;
    }
    if (pf.level == kPrestageSlotLevel) {
      // Unpartitioned window slots: global oldest-first list. Removals are
      // always an oldest prefix by construction (window seals oldest
      // first); anything else is a committed impossibility.
      if (pf.partition != 0) {
        return Status::Corruption(
            "epoch manifest: prestage slot partition must be 0");
      }
      if (pf.add) {
        for (const auto& ref : pf.files) {
          if (ref.file_number == 0) {
            return Status::Corruption(
                "epoch manifest: zero-file prestage slot");
          }
          snapshot->AppendPrestageSlot(ref);
          epoch_indexed_files_.insert(ref.file_number);
        }
        continue;
      }
      std::vector<uint64_t> drop;
      drop.reserve(pf.files.size());
      for (const auto& ref : pf.files) {
        drop.push_back(ref.file_number);
        epoch_indexed_files_.erase(ref.file_number);
      }
      if (!snapshot->RemoveOldestPrestageSlots(drop)) {
        return Status::Corruption(
            "epoch manifest: prestage slot removal is not an oldest prefix");
      }
      continue;
    }
    if (pf.level >= static_cast<int>(H)) {
      std::vector<SstRef> bottom = snapshot->BottomFiles(pf.partition);
      if (pf.add) {
        bottom.insert(bottom.end(), pf.files.begin(), pf.files.end());
        for (const auto& ref : pf.files) {
          if (ref.file_number != 0) epoch_indexed_files_.insert(ref.file_number);
        }
      } else {
        std::set<uint64_t> removed;
        for (const auto& ref : pf.files) {
          removed.insert(ref.file_number);
          epoch_indexed_files_.erase(ref.file_number);
        }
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
        if (ref.file_number != 0) epoch_indexed_files_.insert(ref.file_number);
      }
    } else {
      std::vector<uint64_t> numbers;
      numbers.reserve(pf.files.size());
      for (const auto& ref : pf.files) {
        numbers.push_back(ref.file_number);
        epoch_indexed_files_.erase(ref.file_number);
      }
      if (!snapshot->RemoveOldestSsts(static_cast<uint32_t>(pf.level),
                                      pf.partition, numbers)) {
        return Status::Corruption(
            "epoch manifest: partition removal is not an oldest prefix");
      }
    }
  }

  // ---- pass 2: rebuild every route's canonical state exclusively from
  // authoritative Manifest deltas. Deferred replay (docs/
  // handle_locator_design.md section 11.3): this pass folds only the
  // canonical log, locator, refcounts, allocator cursor and trust metadata
  // - no index is built or consulted - so the cost is O(records), not
  // O(records^2). Memory tables are funded once per route below
  // (BuildInitialHandleState). The last committed capacity tier of each
  // route is captured alongside: reopening must never pick a smaller tier
  // than a committed publication recorded. ----
  std::vector<std::shared_ptr<const RouteState>> recovered_states(route_count);
  std::vector<uint64_t> committed_capacity(route_count, 0);
  // Files referenced by historical handle records.  Recovery must validate
  // scatter targets against this historical universe, not the final live-file
  // set: a target can be remapped and consumed by a later publication.
  std::set<uint64_t> replay_file_numbers;
  for (const auto& r : applied) {
    if (r.kind == ManifestRecordKind::kPartitionFiles) {
      for (const auto& ref : r.partition_files.files) {
        if (ref.file_number != 0) replay_file_numbers.insert(ref.file_number);
      }
    } else if (r.kind == ManifestRecordKind::kHandleFlush) {
      for (const auto& alloc : r.handle_flush.allocations) {
        if (alloc.file_number != 0) replay_file_numbers.insert(alloc.file_number);
      }
    } else if (r.kind == ManifestRecordKind::kHandleScatter) {
      for (const auto& remap : r.handle_scatter.remaps) {
        if (!remap.empty && remap.file_number != 0) {
          replay_file_numbers.insert(remap.file_number);
        }
      }
    }
  }
  const std::set<uint64_t>& replay_live_files = replay_file_numbers;
  for (uint64_t route = 0; route < route_count; ++route) {
    std::shared_ptr<const RouteState> state;

    auto& events = handle_events[route];
    // Stable sort by record sequence: one publication emits several route
    // records under a single sequence number (a window scatter's move-flush
    // then retire-sink; a compaction's sink then remap), and their commit
    // order within the edit is load-bearing. Manifest file order within one
    // edit is the commit order, which stable_sort preserves; an unstable
    // sort flips same-sequence pairs and poisons the replayed chain.
    std::stable_sort(events.begin(), events.end(),
                     [](const HandleRecordEvent& a, const HandleRecordEvent& b) {
                       return a.seq < b.seq;
                     });
    uint64_t capacity_out = 0;
    for (const auto& event : events) {
      std::shared_ptr<const RouteState> next;
      switch (event.kind) {
        case ManifestRecordKind::kHandleFlush: {
          const auto& payload = event.record->handle_flush;
          if (payload.cuckoo_capacity != 0) {
            committed_capacity[route] = payload.cuckoo_capacity;
          }
          s = handle_states_->ApplyRecordedFlush(
              state.get(), payload, replay_live_files, route,
              committed_capacity[route], &next, &capacity_out,
              /*defer_index=*/true);
          if (!s.ok()) return s;
          state = std::move(next);
          break;
        }
        case ManifestRecordKind::kHandleScatter: {
          const auto& payload = event.record->handle_scatter;
          s = handle_states_->ApplyRecordedScatter(
              state.get(), payload, replay_live_files, route, &next);
          if (!s.ok()) return s;
          state = std::move(next);
          break;
        }
        case ManifestRecordKind::kHandleSink: {
          const auto& payload = event.record->handle_sink;
          if (payload.cuckoo_capacity != 0) {
            committed_capacity[route] = payload.cuckoo_capacity;
          }
          s = handle_states_->ApplyRecordedSink(
              state.get(), payload, replay_live_files, route,
              committed_capacity[route], &next, &capacity_out,
              /*defer_index=*/true);
          if (!s.ok()) return s;
          state = std::move(next);
          break;
        }
        case ManifestRecordKind::kHandleSnapshot: {
          const auto& payload = event.record->handle_snapshot;
          if (payload.cuckoo_capacity != 0) {
            committed_capacity[route] = payload.cuckoo_capacity;
          }
          s = handle_states_->ApplyRecordedSnapshot(
              state.get(), payload, replay_live_files, route,
              committed_capacity[route], &next, &capacity_out,
              /*defer_index=*/true);
          if (!s.ok()) return s;
          state = std::move(next);
          break;
        }
        default:
          return Status::Corruption(
              "epoch manifest: unexpected handle record kind");
      }
    }

    if (state != nullptr) {
      recovered_states[route] = std::move(state);
    }
  }
  // (No PreStage buffer replay exists in handle mode: the window slots are
  // ordinary partition-file records replayed into PrestageSlots() in pass
  // 1, and every slot key is addressed by its route's handle table
  // replayed in pass 2. Pre-handle kPrestageDelta records were skipped in
  // pass 1; the format-version gate above rejects pre-handle DBs.)

  snapshot->set_record_seq(max_seq);
  next_record_seq_.store(max_seq + 1, std::memory_order_relaxed);

  // ---- pass 3: fund and build the memory handle tables under the shared
  // budget Q=0 means unlimited. Every route either gets one exact-capacity
  // Available table or keeps its deferred (index-less) state; a partial
  // table is never published. When the routes' target capacities exceed Q,
  // routes with the highest expected fallback cost (unique live key count)
  // are restored first.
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
    HandleStateManager recovery_builder(options_.slab_hash_seed,
                                        recovery_env);

    // Pass 3a: exact unique live key count per route (canonical-image
    // replay, docs/handle_locator_design.md section 20).
    std::vector<std::pair<uint64_t, uint64_t>> order;  // (unique, route)
    order.reserve(route_count);
    for (uint64_t route = 0; route < route_count; ++route) {
      if (recovered_states[route] == nullptr) continue;
      std::unordered_map<std::string, Handle> live;
      HandleStateManager::CollectLiveHandles(*recovered_states[route], &live);
      order.emplace_back(live.size(), route);
    }
    std::sort(order.begin(), order.end(),
              [](const auto& a, const auto& b) {
                if (a.first != b.first) return a.first > b.first;
                return a.second < b.second;
              });

    // Pass 3b: admit routes in priority order until the shared budget Q is
    // exhausted. The build capacity is the exact-fit tier or the last
    // committed Manifest tier, whichever is larger: reopening must never
    // pick a smaller capacity than a committed publication recorded.
    // Unfunded routes keep their deferred state (index-less, correct
    // fallback); the rebase path funds them once capacity frees up.
    uint64_t admitted_capacity = 0;
    for (const auto& item : order) {
      const uint64_t route = item.second;
      const uint64_t required =
          std::max(recovery_builder.BuildCapacityFor(item.first),
                   committed_capacity[route]);
      if (admitted_capacity > q_limit ||
          required > q_limit - admitted_capacity) {
        snapshot->SetRouteState(route, recovered_states[route]);
        continue;
      }
      std::shared_ptr<const RouteState> built;
      uint64_t capacity_out = 0;
      s = recovery_builder.BuildInitialHandleState(
          route, recovered_states[route].get(), committed_capacity[route],
          &built, &capacity_out);
      if (!s.ok()) return s;
      admitted_capacity += capacity_out;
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
    for (const auto& ref : snapshot->PrestageSlots()) {
      s = check_ref_exists(ref, "prestage slot window");
      if (!s.ok()) return s;
    }
    for (uint64_t route = 0; route < route_count; route++) {
      const RouteState* recovered = snapshot->route_state(route);
      if (recovered != nullptr && recovered->handle != nullptr &&
          recovered->handle->locator != nullptr) {
        // Every referenced locator target must exist in the Version:
        // scatter remaps and sink retires keep the live image exact, so a
        // dangling referenced file is a committed impossibility, never a
        // tolerated absence. Zero-ref entries may name reclaimed files;
        // no live key reaches them and the next rebase collects them.
        // Retired/empty/invalid entries carry no file.
        const LocatorDirectory* locator = recovered->handle->locator.get();
        const HandleRefTable* refs = recovered->handle->refs.get();
        for (Handle h = 1; h <= locator->size(); ++h) {
          const HandleLocatorEntry& entry = locator->Get(h);
          if (entry.state != HandleLocatorState::kFile) continue;
          if (refs != nullptr && refs->Get(h) == 0) continue;
          SstRef ref;
          ref.file_number = entry.file_number;
          s = check_ref_exists(ref, "handle locator");
          if (!s.ok()) return s;
        }
      }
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

  // ---- classify Version-L0 files the rebuilt index does not reference --
  // Ghosts (in epoch_indexed_files_: indexed by an earlier incarnation and
  // since consumed, e.g. a deferred recovery-scatter input orphaned by a
  // crash between recovery commit and Adopt) are owned exclusively by Adopt
  // via recovery_deferred_: queueing them to pending_l0_reclaim_ would let
  // a background compaction delete them before Adopt runs, and Adopt would
  // then re-adopt the leftovers and double-delete. Genuinely unindexed
  // files are left alone for AdoptUnindexedL0Files, which reads the Version
  // directly (queueing unindexed data for deletion by racing compactions
  // would lose user data).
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
    for (const auto& ref : snapshot->PrestageSlots()) {
      referenced.insert(ref.file_number);
    }
    std::vector<uint64_t> ghosts;
    size_t genuine = 0;
    for (const auto* f : cfd_->current()->storage_info()->LevelFiles(0)) {
      const uint64_t fn = f->fd.GetNumber();
      if (fn == 0 || referenced.count(fn) != 0) continue;
      if (epoch_indexed_files_.count(fn) != 0) {
        ghosts.push_back(fn);
      } else {
        ++genuine;
      }
    }
    if (!ghosts.empty()) {
      std::lock_guard<std::mutex> g(pending_mu_);
      recovery_deferred_.insert(recovery_deferred_.end(), ghosts.begin(),
                                ghosts.end());
      ROCKS_LOG_INFO(db_->immutable_db_options_.info_log,
                     "epoch engine: recovery queued %zu consumed-but-present "
                     "L0 SSTs for the post-recovery edit",
                     ghosts.size());
    }
    if (genuine != 0) {
      ROCKS_LOG_INFO(db_->immutable_db_options_.info_log,
                     "epoch engine: recovery found %zu unindexed L0 SSTs for "
                     "adoption",
                     genuine);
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
