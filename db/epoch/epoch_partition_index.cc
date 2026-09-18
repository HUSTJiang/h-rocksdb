// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).

#include "db/epoch/epoch_partition_index.h"

#include <cstdlib>
#include <set>

#include <algorithm>
#include <limits>

#include "db/dbformat.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {

namespace {
using FileList = std::vector<SstRef>;
// Shared empty list returned for partitions/bottoms that were never touched.
const FileList kEmptyFileList;

// Thread-local COW accounting (docs/compaction_optimization_design.md
// section 12): the install transaction installs a collector around the
// candidate build, so the copy cost of each publication is observed without
// touching any hot read path.
thread_local CowSnapshotStats* g_cow_stats = nullptr;
}  // namespace

void BeginCowCollection(CowSnapshotStats* stats) { g_cow_stats = stats; }

CowSnapshotStats* EndCowCollection() {
  CowSnapshotStats* stats = g_cow_stats;
  g_cow_stats = nullptr;
  return stats;
}

namespace {
inline void RecordCowCopy(uint64_t CowSnapshotStats::*field) {
  if (g_cow_stats != nullptr) {
    ++(g_cow_stats->*field);
  }
}
}  // namespace

namespace {
std::atomic<uint64_t>& LiveSnapshotsCounter() {
  static std::atomic<uint64_t> counter{0};
  return counter;
}
std::atomic<uint64_t>& SnapshotIdCounter() {
  static std::atomic<uint64_t> counter{1};
  return counter;
}
std::mutex& SnapshotRegistryMutex() {
  static std::mutex* mu = new std::mutex();
  return *mu;
}
std::set<uint64_t>& SnapshotRegistry() {
  static std::set<uint64_t>* ids = new std::set<uint64_t>();
  return *ids;
}
bool LiveDebugEnabled() {
  static const bool on = std::getenv("EPOCH_LIVE_DEBUG") != nullptr;
  return on;
}
}  // namespace

uint64_t EpochSnapshot::DebugLiveSnapshots() {
  return LiveSnapshotsCounter().load(std::memory_order_relaxed);
}

void EpochSnapshot::DebugSnapshotIds(std::vector<uint64_t>* out) {
  std::lock_guard<std::mutex> g(SnapshotRegistryMutex());
  out->assign(SnapshotRegistry().begin(), SnapshotRegistry().end());
}

EpochSnapshot::EpochSnapshot(uint32_t fanout, uint32_t num_levels,
                             uint64_t route_count)
  : fanout_(fanout), num_levels_(num_levels), route_count_(route_count) {
  LiveSnapshotsCounter().fetch_add(1, std::memory_order_relaxed);
  debug_id_ = SnapshotIdCounter().fetch_add(1, std::memory_order_relaxed);
  if (LiveDebugEnabled()) {
    std::lock_guard<std::mutex> g(SnapshotRegistryMutex());
    SnapshotRegistry().insert(debug_id_);
  }
  if (fanout_ != 0 && (fanout_ & (fanout_ - 1)) == 0) {
    fanout_pow2_ = true;
    for (uint32_t f = fanout_; (f & 1u) == 0; f >>= 1) {
      ++fanout_shift_;
    }
  }
  auto levels = std::make_shared<LevelsDirectory>(num_levels_);
  for (uint32_t level = 0; level < num_levels_; level++) {
    (*levels)[level] = std::make_shared<PartitionDirectory>(
        PartitionDirectory(PartitionCount(level)));
  }
  levels_ = std::move(levels);
  const size_t chunks = (route_count_ + kDirectoryChunk - 1) /
                        kDirectoryChunk;
  bottom_ = std::make_shared<
      std::vector<std::shared_ptr<BottomChunk>>>(chunks);
  routes_ = std::make_shared<
      std::vector<std::shared_ptr<RouteChunk>>>(chunks);
  for (size_t i = 0; i < chunks; ++i) {
    const size_t n = std::min<size_t>(kDirectoryChunk,
                                      route_count_ - i * kDirectoryChunk);
    (*bottom_)[i] = std::make_shared<BottomChunk>(n);
    (*routes_)[i] = std::make_shared<RouteChunk>(n);
  }
  tombstone_ssts_ = std::make_shared<const FileList>();
}

EpochSnapshot::~EpochSnapshot() {
  LiveSnapshotsCounter().fetch_sub(1, std::memory_order_relaxed);
  if (debug_id_ != 0) {
    std::lock_guard<std::mutex> g(SnapshotRegistryMutex());
    SnapshotRegistry().erase(debug_id_);
  }
  delete bottom_prefixes_.load(std::memory_order_acquire);
  delete file_index_.load(std::memory_order_acquire);
}

namespace {
const std::vector<SstRef>& EmptyBottomList() {
  static const std::vector<SstRef> empty;
  return empty;
}
// Big-endian 64-bit view of the first 8 user-key bytes: identical ordering
// to BytewiseComparator for keys of at least 8 bytes without interior NULs
// (the numeric search result is re-verified with the user comparator, so a
// divergent key can only trigger the exact string search below).
bool BottomPrefix64(const Slice& user_key, uint64_t* out) {
  if (user_key.size() < sizeof(uint64_t)) return false;
  const unsigned char* p =
      reinterpret_cast<const unsigned char*>(user_key.data());
  *out = (static_cast<uint64_t>(p[0]) << 56) |
         (static_cast<uint64_t>(p[1]) << 48) |
         (static_cast<uint64_t>(p[2]) << 40) |
         (static_cast<uint64_t>(p[3]) << 32) |
         (static_cast<uint64_t>(p[4]) << 24) |
         (static_cast<uint64_t>(p[5]) << 16) |
         (static_cast<uint64_t>(p[6]) << 8) | static_cast<uint64_t>(p[7]);
  return true;
}
}  // namespace

const EpochSnapshot::BottomPrefixTable*
EpochSnapshot::EnsureBottomPrefixes() const {
  BottomPrefixTable* table = bottom_prefixes_.load(std::memory_order_acquire);
  if (table != nullptr) return table;
  std::lock_guard<std::mutex> lock(bottom_prefixes_mutex_);
  table = bottom_prefixes_.load(std::memory_order_relaxed);
  if (table != nullptr) return table;
  table = new BottomPrefixTable();
  table->offsets.reserve(route_count_ + 1);
  table->offsets.push_back(0);
  bool usable = true;
  size_t total = 0;
  for (uint64_t route = 0; route < route_count_; route++) {
    const auto& entry = (*(*bottom_)[ChunkIndex(route)])[ChunkOffset(route)];
    const FileList& files = entry == nullptr ? EmptyBottomList() : *entry;
    for (const SstRef& ref : files) {
      BottomPrefixEntry pe{0, 0};
      if (ref.smallest_internal_key.empty() || ref.largest_internal_key.empty() ||
          !BottomPrefix64(ExtractUserKey(Slice(ref.smallest_internal_key)),
                          &pe.smallest) ||
          !BottomPrefix64(ExtractUserKey(Slice(ref.largest_internal_key)),
                          &pe.largest)) {
        usable = false;
        break;
      }
      table->entries.push_back(pe);
      ++total;
    }
    table->offsets.push_back(total);
    if (!usable) break;
  }
  table->usable = usable;
  bottom_prefixes_.store(table, std::memory_order_release);
  return table;
}

const std::vector<SstRef>& EpochSnapshot::PartitionFiles(
    uint32_t level, uint64_t partition) const {
  assert(level < num_levels_ && partition < PartitionCount(level));
  const auto& slot = (*(*levels_)[level])[partition];
  return slot == nullptr ? kEmptyFileList : *slot;
}

uint64_t EpochSnapshot::BottomCount(uint64_t route) const {
  if (route >= route_count_) return 0;
  const auto& entry = (*(*bottom_)[ChunkIndex(route)])[ChunkOffset(route)];
  return entry == nullptr ? 0 : entry->size();
}

const std::vector<SstRef>& EpochSnapshot::BottomFiles(uint64_t route) const {
  assert(route < route_count_);
  const auto& entry = (*(*bottom_)[ChunkIndex(route)])[ChunkOffset(route)];
  return entry == nullptr ? kEmptyFileList : *entry;
}

const SstRef* EpochSnapshot::FindBottomFile(uint64_t route,
                                            const Comparator& ucmp,
                                            const Slice& user_key) const {
  if (route >= route_count_) return nullptr;
  const auto& entry = (*(*bottom_)[ChunkIndex(route)])[ChunkOffset(route)];
  if (entry == nullptr) return nullptr;
  const FileList& files = *entry;
  if (files.empty()) return nullptr;

  auto covers = [&](const SstRef& ref) {
    if (!ref.smallest_internal_key.empty() &&
        ucmp.Compare(user_key,
                     ExtractUserKey(Slice(ref.smallest_internal_key))) < 0) {
      return false;
    }
    if (!ref.largest_internal_key.empty() &&
        ucmp.Compare(user_key,
                     ExtractUserKey(Slice(ref.largest_internal_key))) > 0) {
      return false;
    }
    return true;
  };

  if (files.size() <= 2) {
    for (const SstRef& ref : files) {
      if (covers(ref)) return &ref;
    }
    return nullptr;
  }

  // Numeric fast path: binary search over contiguous 16-byte boundary
  // prefixes (1-2 cache lines) instead of scattered SstRef strings, then
  // verify the single candidate with the exact comparator. Any divergence
  // (short keys, interior NULs, out-of-order prefixes) falls through to the
  // exact string search, so correctness never depends on the prefixes.
  const BottomPrefixTable* prefixes = EnsureBottomPrefixes();
  if (prefixes->usable) {
    const uint64_t begin = prefixes->offsets[route];
    const BottomPrefixEntry* arr = prefixes->entries.data() + begin;
    const size_t n = prefixes->offsets[route + 1] - begin;
    uint64_t key_prefix = 0;
    if (n == files.size() && BottomPrefix64(user_key, &key_prefix)) {
      size_t lo = 0;
      size_t hi = n;
      while (lo < hi) {
        const size_t mid = lo + (hi - lo) / 2;
        if (key_prefix < arr[mid].smallest) {
          hi = mid;
        } else {
          lo = mid + 1;
        }
      }
      if (lo > 0) {
        const SstRef& candidate = files[lo - 1];
        if (covers(candidate)) return &candidate;
      }
    }
  }

  // Binary search on the smallest user key. Ranges are sorted and mutually
  // non-overlapping, so at most the last file whose smallest key does not
  // exceed `user_key` can cover it.
  auto smallest_user_key = [](const SstRef& ref) {
    return ExtractUserKey(Slice(ref.smallest_internal_key));
  };
  size_t lo = 0;
  size_t hi = files.size();
  while (lo < hi) {
    const size_t mid = lo + (hi - lo) / 2;
    if (ucmp.Compare(user_key, smallest_user_key(files[mid])) < 0) {
      hi = mid;
    } else {
      lo = mid + 1;
    }
  }
  if (lo == 0) return nullptr;
  const SstRef& candidate = files[lo - 1];
  return covers(candidate) ? &candidate : nullptr;
}

std::shared_ptr<EpochSnapshot> EpochSnapshot::Clone() const {
  auto copy =
      std::make_shared<EpochSnapshot>(fanout_, num_levels_, route_count_);
  copy->levels_ = levels_;
  copy->bottom_ = bottom_;
  copy->tombstone_ssts_ = tombstone_ssts_;
  copy->routes_ = routes_;
  copy->record_seq_ = record_seq_;
  return copy;
}

void EpochSnapshot::AppendSst(uint32_t level, uint64_t partition,
                              const SstRef& ref) {
  assert(level < num_levels_);
  assert(partition < PartitionCount(level));
  EnsureLevelUnique(level);
  auto levels = levels_;
  auto& slot = (*(*levels)[level])[partition];
  auto mutable_copy = slot == nullptr ? std::make_shared<FileList>()
                                      : std::make_shared<FileList>(*slot);
  RecordCowCopy(&CowSnapshotStats::partition_lists_copied);
  mutable_copy->push_back(ref);
  slot = std::move(mutable_copy);
  levels_ = std::move(levels);
}

bool EpochSnapshot::RemoveOldestSsts(
    uint32_t level, uint64_t partition,
    const std::vector<uint64_t>& expected_file_numbers) {
  assert(level < num_levels_);
  EnsureLevelUnique(level);
  auto levels = levels_;
  auto& slot = (*(*levels)[level])[partition];
  if (slot == nullptr) return false;
  const FileList& files = *slot;
  if (files.size() < expected_file_numbers.size()) return false;
  size_t cursor = 0;
  for (const uint64_t expected : expected_file_numbers) {
    if (cursor == files.size() || files[cursor].file_number != expected) {
      return false;
    }
    ++cursor;
  }
  RecordCowCopy(&CowSnapshotStats::partition_lists_copied);
  auto remaining = std::make_shared<FileList>(
      files.begin() + static_cast<long>(cursor), files.end());
  // Keep slot as nullptr when empty to maintain state completeness.
  slot = remaining->empty() ? nullptr : std::move(remaining);
  levels_ = std::move(levels);
  return true;
}

void EpochSnapshot::SetBottom(uint64_t route, std::vector<SstRef> files) {
  assert(route < route_count_);
  EnsureBottomUnique();
  auto bottom = bottom_;
  const size_t chunk = ChunkIndex(route);
  if (!(*bottom)[chunk].unique()) {
    RecordCowCopy(&CowSnapshotStats::bottom_chunks_copied);
    (*bottom)[chunk] = std::make_shared<BottomChunk>(*(*bottom)[chunk]);
  }
  (*(*bottom)[chunk])[ChunkOffset(route)] =
      std::make_shared<const FileList>(std::move(files));
  bottom_ = std::move(bottom);
}

void EpochSnapshot::AppendTombstoneSst(const SstRef& ref) {
  RecordCowCopy(&CowSnapshotStats::tombstone_lists_copied);
  auto mutable_copy = std::make_shared<FileList>(*tombstone_ssts_);
  mutable_copy->push_back(ref);
  tombstone_ssts_ = std::move(mutable_copy);
}

const SstRef* EpochSnapshot::FindFile(uint64_t file_number) const {
  if (file_number == 0) return nullptr;
  auto* index = file_index_.load(std::memory_order_acquire);
  if (index == nullptr) {
    std::lock_guard<std::mutex> lock(file_index_mutex_);
    index = file_index_.load(std::memory_order_relaxed);
    if (index == nullptr) {
      auto* built = new std::unordered_map<uint64_t, const SstRef*>();
      const auto insert_list = [&built](const FileList& files) {
        for (const SstRef& ref : files) {
          if (ref.file_number != 0 &&
              built->find(ref.file_number) == built->end()) {
            (*built)[ref.file_number] = &ref;
          }
        }
      };
      for (uint32_t level = 0; level < num_levels_; ++level) {
        const auto& directory = *(*levels_)[level];
        for (const auto& slot : directory) {
          if (slot != nullptr) insert_list(*slot);
        }
      }
      for (const auto& chunk : *bottom_) {
        if (chunk == nullptr) continue;
        for (const auto& entry : *chunk) {
          if (entry != nullptr) insert_list(*entry);
        }
      }
      insert_list(*tombstone_ssts_);
      file_index_.store(built, std::memory_order_release);
      index = built;
    }
  }
  const auto it = index->find(file_number);
  return it == index->end() ? nullptr : it->second;
}

void EpochSnapshot::SetRouteState(uint64_t route,
                                  std::shared_ptr<const RouteState> state) {
  assert(route < route_count_);
  EnsureRoutesUnique();
  auto routes = routes_;
  const size_t chunk = ChunkIndex(route);
  if (!(*routes)[chunk].unique()) {
    RecordCowCopy(&CowSnapshotStats::route_chunks_copied);
    (*routes)[chunk] = std::make_shared<RouteChunk>(*(*routes)[chunk]);
  }
  (*(*routes)[chunk])[ChunkOffset(route)] = std::move(state);
  routes_ = std::move(routes);
}

void EpochSnapshot::RefreshReadViews() const {
  read_views_.clear();
  read_views_.resize(route_count_);
  for (uint64_t route = 0; route < route_count_; ++route) {
    RouteReadView& view = read_views_[route];
    // Resident-candidate shortcut, precomputed once per publication instead
    // of once per Get. The bottom plane is stored separately from the level
    // partitions, so an empty non-bottom set makes the bottom probe the
    // complete answer.
    for (uint32_t level = 0; level < num_levels_; level++) {
      if (!PartitionFiles(level, PathPartition(route, level)).empty()) {
        view.has_resident_files = true;
        break;
      }
    }
    const RouteState* state = route_state(route);
    if (state == nullptr) continue;
    view.route_present = true;
    const RouteProjection* projection = state->projection.get();
    if (projection == nullptr) {
      // No projection: no point evidence. `point_fast_path` stays false, so
      // the read path serves the route-local fallback.
      view.trust = static_cast<uint8_t>(RouteTrustState::kUntrusted);
      continue;
    }
    view.cuckoo = projection->cuckoo.get();
    view.locator = projection->location != nullptr
                       ? projection->location->locator.get()
                       : nullptr;
    view.dirty = projection->dirty_buckets.get();
    view.range = projection->range.get();
    view.overlay = projection->overlay.get();
    // Pending overlay entries always name a live non-bottom file.
    if (view.overlay != nullptr) view.has_resident_files = true;
    view.trust = static_cast<uint8_t>(projection->trust);
    view.point_fast_path = projection->point_fast_path();
    view.location_complete = projection->location_complete();
    view.range_complete = projection->range_complete();
    view.has_range_fragments =
        projection->range != nullptr && !projection->range->fragments.empty();
  }
}

void EpochSnapshot::EnsureLevelsUnique() {
  if (!levels_.unique()) {
    RecordCowCopy(&CowSnapshotStats::levels_copied);
    levels_ = std::make_shared<LevelsDirectory>(*levels_);
  }
}

void EpochSnapshot::EnsureLevelUnique(uint32_t level) {
  EnsureLevelsUnique();
  auto levels = std::const_pointer_cast<LevelsDirectory>(levels_);
  if (!(*levels)[level].unique()) {
    RecordCowCopy(&CowSnapshotStats::partition_directories_copied);
    (*levels)[level] = std::make_shared<PartitionDirectory>(
        *(*levels)[level]);
  }
  levels_ = std::move(levels);
}

void EpochSnapshot::EnsureBottomUnique() {
  if (!bottom_.unique()) {
    bottom_ = std::make_shared<
        std::vector<std::shared_ptr<BottomChunk>>>(*bottom_);
  }
}

void EpochSnapshot::EnsureRoutesUnique() {
  if (!routes_.unique()) {
    routes_ = std::make_shared<
        std::vector<std::shared_ptr<RouteChunk>>>(*routes_);
  }
}

ScatterPlan PickScatter(
    const EpochSnapshot& snapshot,
    const std::set<std::pair<uint32_t, uint64_t>>& skip) {
  ScatterPlan plan;
  // Batching stage windows: stage0 is a single partition, so its FIFO chain
  // is strictly serial. Consuming several FIFO-aligned windows per job
  // shortens that chain without changing per-key work; deeper levels then see
  // `b * fanout` fresh inputs and their independent partitions can run in
  // parallel.
  const uint64_t take = snapshot.fanout() * 4;
  for (uint32_t level = 0; level + 1 < snapshot.num_levels(); level++) {
    const uint64_t partitions = snapshot.PartitionCount(level);
    for (uint64_t p = 0; p < partitions; p++) {
      if (!skip.empty() && skip.count({level, p}) != 0) continue;
      const auto& files = snapshot.PartitionFiles(level, p);
      if (files.size() < snapshot.fanout()) continue;
      plan.level = level;
      plan.partition = p;
      // Batch only when a full batch is available; otherwise consume exactly
      // one stage window so per-window publication order stays observable.
      const uint64_t n =
          files.size() >= take ? take : snapshot.fanout();
      plan.inputs.assign(files.begin(),
                         files.begin() + static_cast<long>(n));
      return plan;
    }
  }
  return plan;
}

namespace {
CompactionTreeNode BuildTreeNode(
    const EpochSnapshot& snapshot, uint32_t level, uint64_t partition,
    std::vector<SstRef> inputs,
    const std::set<std::pair<uint32_t, uint64_t>>& skip) {
  CompactionTreeNode node;
  node.level = level;
  node.partition = partition;
  node.inputs = std::move(inputs);
  if (level + 1 >= snapshot.num_levels()) {
    node.sink_leaf = true;
    return node;
  }
  // Shallow scatter (docs 7.5.3): a task merges exactly one level into the
  // next and never fuses a child closure. The former fusion made the single
  // stage-0 partition the root of one giant L0-to-leaf chain, so every job
  // serialized behind the previous one (measured peak job concurrency = 1,
  // drain ~20 s). Per-level tasks let the `fanout^level` independent
  // partitions run concurrently; the extra rewrite pass is offset by batching
  // several FIFO-aligned stage windows per task (PickScatter).
  return node;
}
}  // namespace

CompactionTreePlan BuildCompactionTree(const EpochSnapshot& snapshot) {
  const std::set<std::pair<uint32_t, uint64_t>> no_skip;
  return BuildCompactionTree(snapshot, no_skip);
}

CompactionTreePlan BuildCompactionTree(
    const EpochSnapshot& snapshot,
    const std::set<std::pair<uint32_t, uint64_t>>& skip) {
  CompactionTreePlan plan;
  const ScatterPlan root = PickScatter(snapshot, skip);
  if (root.inputs.empty()) return plan;
  plan.root = BuildTreeNode(snapshot, root.level, root.partition, root.inputs,
                            skip);
  plan.valid = true;
  return plan;
}

SinkPlan PickSink(const EpochSnapshot& snapshot) {
  const std::set<uint64_t> no_skip;
  return PickSink(snapshot, no_skip);
}

SinkPlan PickSink(const EpochSnapshot& snapshot,
                  const std::set<uint64_t>& skip_routes) {
  const uint32_t level = snapshot.num_levels() - 1;
  SinkPlan mandatory;
  for (uint64_t route = 0; route < snapshot.route_count(); route++) {
    if (!skip_routes.empty() && skip_routes.count(route) != 0) continue;
    const auto& files = snapshot.PartitionFiles(level, route);
    if (files.size() < snapshot.fanout()) continue;
    // A sink consumes exactly one closure: the oldest `fanout` real SSTs.
    // Consuming a whole closure keeps the surviving files' FIFO positions
    // closure-aligned, so the sink output stays consistent with the route's
    // remaining stage slots. Files queued beyond the closure stay for the
    // next closure-aligned sink.
    mandatory.route = route;
    mandatory.inputs.assign(
        files.begin(), files.begin() + static_cast<long>(snapshot.fanout()));
    break;
  }
  return mandatory;
}


namespace {
const CompactionTreeNode* FindChildForPartition(
    const CompactionTreeNode& node, uint64_t partition) {
  for (const auto& child : node.children) {
    if (child.partition == partition) return &child;
  }
  return nullptr;
}

}  // namespace

void CollectTreeConsumedPartitions(
    const CompactionTreeNode& node,
    std::vector<std::pair<uint32_t, uint64_t>>* partitions) {
  if (!node.inputs.empty()) {
    partitions->emplace_back(node.level, node.partition);
  }
  for (const auto& child : node.children) {
    CollectTreeConsumedPartitions(child, partitions);
  }
}

void CollectTreeLeaves(
    const EpochSnapshot& snapshot, const CompactionTreeNode& node,
    std::set<std::pair<uint32_t, uint64_t>>* leaves) {
  if (node.sink_leaf) {
    leaves->insert({snapshot.num_levels(), node.partition});
    return;
  }
  const uint32_t child_level = node.level + 1;
  const uint64_t first = node.partition * snapshot.fanout();
  for (uint64_t partition = first; partition < first + snapshot.fanout();
       ++partition) {
    const CompactionTreeNode* child = FindChildForPartition(node, partition);
    if (child == nullptr) {
      leaves->insert({child_level, partition});
    } else {
      CollectTreeLeaves(snapshot, *child, leaves);
    }
  }
}

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
