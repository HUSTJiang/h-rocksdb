// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).

#include "db/epoch/epoch_partition_index.h"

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

EpochSnapshot::EpochSnapshot(uint32_t fanout, uint32_t num_levels,
                             uint64_t route_count)
  : fanout_(fanout), num_levels_(num_levels), route_count_(route_count) {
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
  prestage_slots_ = std::make_shared<const FileList>();
}

EpochSnapshot::~EpochSnapshot() {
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

uint64_t EpochSnapshot::PartitionCount(uint32_t level) const {
  // f^(level+1)
  uint64_t count = fanout_;
  for (uint32_t i = 1; i <= level; i++) count *= fanout_;
  return count;
}

uint64_t EpochSnapshot::PathPartition(uint64_t route, uint32_t level) const {
  uint64_t divisor = 1;
  for (uint32_t i = level + 1; i < num_levels_; i++) divisor *= fanout_;
  return route / divisor;
}

uint64_t EpochSnapshot::CountAt(uint64_t route, uint32_t level) const {
  if (level >= num_levels_ || route >= route_count_) return 0;
  const auto& slot = (*(*levels_)[level])[PathPartition(route, level)];
  return slot == nullptr ? 0 : slot->size();
}

const std::vector<SstRef>& EpochSnapshot::PartitionFiles(
    uint32_t level, uint64_t partition) const {
  assert(level < num_levels_ && partition < PartitionCount(level));
  const auto& slot = (*(*levels_)[level])[partition];
  return slot == nullptr ? kEmptyFileList : *slot;
}

const SstRef* EpochSnapshot::SstAt(uint32_t level, uint64_t partition,
                                   uint64_t position) const {
  assert(level < num_levels_ && partition < PartitionCount(level));
  const auto& slot = (*(*levels_)[level])[partition];
  if (slot == nullptr) return nullptr;
  const FileList& files = *slot;
  if (position >= files.size()) return nullptr;
  const SstRef& logical = files[position];
  if (logical.file_number == 0) return nullptr;
  return &logical;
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

const void* EpochSnapshot::BottomChunkIdentity(uint64_t route) const {
  assert(route < route_count_);
  return (*bottom_)[ChunkIndex(route)].get();
}

const void* EpochSnapshot::RouteChunkIdentity(uint64_t route) const {
  assert(route < route_count_);
  return (*routes_)[ChunkIndex(route)].get();
}

const void* EpochSnapshot::LevelDirectoryIdentity(uint32_t level) const {
  assert(level < num_levels_);
  return (*levels_)[level].get();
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

void EpochSnapshot::CountsAlongPath(uint64_t route, uint64_t* counts) const {
  for (uint32_t level = 0; level < num_levels_; level++) {
    counts[level] = CountAt(route, level);
  }
}

std::shared_ptr<EpochSnapshot> EpochSnapshot::Clone() const {
  auto copy =
      std::make_shared<EpochSnapshot>(fanout_, num_levels_, route_count_);
  copy->levels_ = levels_;
  copy->bottom_ = bottom_;
  copy->tombstone_ssts_ = tombstone_ssts_;
  copy->prestage_slots_ = prestage_slots_;
  copy->routes_ = routes_;
  copy->record_seq_ = record_seq_;
  copy->prestage_ = prestage_;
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
  // Logical slots are immutable positions in the epoch FIFO.  An empty slot
  // records a scatter that produced no physical SST and must never be reused
  // by a later flush; doing so would shift the KSE mapping of older entries.
  mutable_copy->push_back(ref);
  slot = std::move(mutable_copy);
  levels_ = std::move(levels);
}

void EpochSnapshot::AppendEmptySlot(uint32_t level, uint64_t partition) {
  assert(level < num_levels_);
  assert(partition < PartitionCount(level));
  EnsureLevelUnique(level);
  auto levels = levels_;
  auto& slot = (*(*levels)[level])[partition];
  auto mutable_copy = slot == nullptr ? std::make_shared<FileList>()
                                      : std::make_shared<FileList>(*slot);
  RecordCowCopy(&CowSnapshotStats::partition_lists_copied);
  mutable_copy->push_back(SstRef{});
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
    if (expected == 0) {
      if (cursor == files.size() || files[cursor].file_number != 0) {
        return false;
      }
      ++cursor;
      continue;
    }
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

void EpochSnapshot::AppendPrestageSlot(const SstRef& ref) {
  assert(ref.file_number != 0);
  RecordCowCopy(&CowSnapshotStats::prestage_slot_lists_copied);
  auto mutable_copy = std::make_shared<FileList>(*prestage_slots_);
  mutable_copy->push_back(ref);
  prestage_slots_ = std::move(mutable_copy);
}

bool EpochSnapshot::RemoveOldestPrestageSlots(
    const std::vector<uint64_t>& expected_file_numbers) {
  if (expected_file_numbers.empty()) return true;
  const FileList& files = *prestage_slots_;
  if (files.size() < expected_file_numbers.size()) return false;
  for (size_t i = 0; i < expected_file_numbers.size(); ++i) {
    if (expected_file_numbers[i] == 0 ||
        files[i].file_number != expected_file_numbers[i]) {
      return false;
    }
  }
  RecordCowCopy(&CowSnapshotStats::prestage_slot_lists_copied);
  auto remaining = std::make_shared<FileList>(
      files.begin() +
          static_cast<long>(expected_file_numbers.size()),
      files.end());
  prestage_slots_ = std::move(remaining);
  return true;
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
      insert_list(*prestage_slots_);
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

ScatterPlan PickScatter(const EpochSnapshot& snapshot) {
  const std::set<std::pair<uint32_t, uint64_t>> no_skip;
  return PickScatter(snapshot, no_skip);
}

ScatterPlan PickScatter(
    const EpochSnapshot& snapshot,
    const std::set<std::pair<uint32_t, uint64_t>>& skip) {
  ScatterPlan plan;
  for (uint32_t level = 0; level + 1 < snapshot.num_levels(); level++) {
    const uint64_t partitions = snapshot.PartitionCount(level);
    for (uint64_t p = 0; p < partitions; p++) {
      if (!skip.empty() && skip.count({level, p}) != 0) continue;
      const auto& files = snapshot.PartitionFiles(level, p);
      if (files.size() < snapshot.fanout()) continue;
      plan.level = level;
      plan.partition = p;
      plan.inputs.assign(files.begin(),
                         files.begin() + static_cast<long>(snapshot.fanout()));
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

  const uint32_t child_level = level + 1;
  const uint64_t first = partition * snapshot.fanout();
  for (uint64_t child = first; child < first + snapshot.fanout(); ++child) {
    const auto& existing = snapshot.PartitionFiles(child_level, child);
    // The node contributes exactly one logical slot to every child.  The
    // slot is represented by a zero-file ref here because planning must not
    // open SSTs or guess whether that child will receive physical rows.
    // Fusion is valid only when the parent contribution closes exactly one
    // child closure. If the child was already full, its oldest closure and
    // the new parent slot belong to different epoch groups and must not be
    // merged into one tree node.
    if (existing.size() + 1 != snapshot.fanout()) continue;
    // A child whose closure is already reserved by an in-flight task is not
    // fused here; this node's contribution still lands as one appended slot.
    if (!skip.empty() && skip.count({child_level, child}) != 0) continue;
    std::vector<SstRef> selected;
    selected.reserve(snapshot.fanout());
    // This node contributes one slot to the child. Consume exactly f-1
    // existing oldest slots plus that contribution; selecting f existing
    // slots would omit the parent slot and produce an invalid closure.
    const size_t take =
        std::min<size_t>(existing.size(), snapshot.fanout() - 1);
    selected.insert(selected.end(), existing.begin(),
                    existing.begin() + static_cast<ptrdiff_t>(take));
    selected.emplace_back();  // parent contribution (logical marker)
    node.children.push_back(BuildTreeNode(snapshot, child_level, child,
                                          std::move(selected), skip));
  }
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

SinkPlan PickSink(const EpochSnapshot& snapshot, bool allow_background) {
  const std::set<uint64_t> no_skip;
  return PickSink(snapshot, allow_background, no_skip);
}

SinkPlan PickSink(const EpochSnapshot& snapshot, bool allow_background,
                  const std::set<uint64_t>& skip_routes) {
  const uint32_t level = snapshot.num_levels() - 1;
  SinkPlan mandatory;
  SinkPlan background;
  size_t background_queue_size = std::numeric_limits<size_t>::max();
  for (uint64_t route = 0; route < snapshot.route_count(); route++) {
    if (!skip_routes.empty() && skip_routes.count(route) != 0) continue;
    const auto& files = snapshot.PartitionFiles(level, route);
    if (files.empty()) continue;
    if (files.size() >= snapshot.fanout()) {
      if (mandatory.inputs.empty()) {
        mandatory.route = route;
        mandatory.background = false;
        // A mandatory sink consumes exactly one closure: the oldest
        // `fanout` slots (explicit empty slots included). The bias then
        // advances by f * f^(H-1) = W, i.e. zero modulo the KSE window
        // (docs/physical_sst_compaction_design.md section "KSE"), so every
        // surviving key keeps its delta and position. Slots queued beyond the
        // closure stay for the next closure-aligned sink.
        mandatory.inputs.assign(
            files.begin(),
            files.begin() + static_cast<long>(snapshot.fanout()));
      }
    } else if (background.inputs.empty() ||
               files.size() < background_queue_size) {
      background.route = route;
      background.background = true;
      // An idle H-1 sink may consume any non-empty oldest prefix. Consume the
      // complete sub-fanout queue in one native job to amortize bottom overlap
      // I/O; every physical or logical slot contributes independently to the
      // route shift.
      background.inputs.assign(files.begin(), files.end());
      background_queue_size = files.size();
    }
  }
  if (!mandatory.inputs.empty()) return mandatory;
  if (allow_background && !background.inputs.empty()) return background;
  return SinkPlan();
}


// ---------------------------------------------------------------------------
// Trivial move planning (docs/compaction_optimization_design.md sections
// 6.2 and 7.1).
// ---------------------------------------------------------------------------

namespace {

bool RefWithinRange(const SstRef& ref, const Comparator& ucmp,
                    const KeyRange& range) {
  if (ref.smallest_internal_key.empty() || ref.largest_internal_key.empty()) {
    return false;
  }
  const Slice small_u = ExtractUserKey(Slice(ref.smallest_internal_key));
  const Slice large_u = ExtractUserKey(Slice(ref.largest_internal_key));
  if (range.has_smallest && ucmp.Compare(small_u, Slice(range.smallest)) < 0) {
    return false;
  }
  if (range.has_largest &&
      ucmp.Compare(large_u, Slice(range.largest_exclusive)) >= 0) {
    return false;
  }
  return true;
}

bool RefsOverlap(const SstRef& a, const SstRef& b, const Comparator& ucmp) {
  if (a.smallest_internal_key.empty() || a.largest_internal_key.empty() ||
      b.smallest_internal_key.empty() || b.largest_internal_key.empty()) {
    return true;  // unknown bounds: conservatively overlapping
  }
  const Slice a_small = ExtractUserKey(Slice(a.smallest_internal_key));
  const Slice a_large = ExtractUserKey(Slice(a.largest_internal_key));
  const Slice b_small = ExtractUserKey(Slice(b.smallest_internal_key));
  const Slice b_large = ExtractUserKey(Slice(b.largest_internal_key));
  return ucmp.Compare(b_large, a_small) >= 0 &&
         ucmp.Compare(b_small, a_large) <= 0;
}

bool FindSinglePhysicalInput(const std::vector<SstRef>& inputs,
                             SstRef* moved) {
  bool have = false;
  for (const SstRef& ref : inputs) {
    if (ref.file_number == 0) continue;
    if (have) return false;  // more than one physical input
    *moved = ref;
    have = true;
  }
  return have;
}

const CompactionTreeNode* FindChildForPartition(
    const CompactionTreeNode& node, uint64_t partition) {
  for (const auto& child : node.children) {
    if (child.partition == partition) return &child;
  }
  return nullptr;
}

}  // namespace

bool TryScatterTrivialMove(const EpochSnapshot& snapshot,
                           const PartitionMap& map, const Comparator& ucmp,
                           const CompactionTreePlan& plan,
                           TrivialMoveCandidate* out) {
  out->kind = TrivialMoveKind::kNone;
  if (!plan.valid) return false;
  // Leaf range nesting is only provable for ordered-prefix partitions.
  if (map.mode() != PathAssignmentMode::kOrderedPrefix) return false;
  const CompactionTreeNode& root = plan.root;
  // Recursive child closures merge their own inputs; only a flat tree has a
  // move result identical to the merge result (section 6.2 condition 6).
  if (!root.children.empty()) return false;
  const uint32_t child_level = root.level + 1;
  if (child_level >= snapshot.num_levels()) return false;  // sink case
  SstRef moved;
  if (!FindSinglePhysicalInput(root.inputs, &moved)) return false;
  // All keys of the input share one child iff the whole user-key range is
  // contained in that child's stage range (ranges are contiguous and
  // monotone in the user key).
  const uint64_t small_route = map.AssignStableRoute(
      Slice(ExtractUserKey(Slice(moved.smallest_internal_key))));
  const uint64_t target = snapshot.PathPartition(small_route, child_level);
  const uint64_t first = root.partition * snapshot.fanout();
  if (target < first || target >= first + snapshot.fanout()) return false;
  if (!RefWithinRange(moved, ucmp, map.StageRange(child_level, target))) {
    return false;
  }
  out->kind = TrivialMoveKind::kScatterToPartition;
  out->target_level = child_level;
  out->target_partition = target;
  out->ref = std::move(moved);
  return true;
}

bool TrySinkTrivialMove(const EpochSnapshot& snapshot, const PartitionMap& map,
                        const Comparator& ucmp, uint64_t route,
                        const std::vector<SstRef>& inputs,
                        TrivialMoveCandidate* out) {
  out->kind = TrivialMoveKind::kNone;
  if (map.mode() != PathAssignmentMode::kOrderedPrefix) return false;
  if (route >= snapshot.route_count()) return false;
  SstRef moved;
  if (!FindSinglePhysicalInput(inputs, &moved)) return false;
  // Section 7.1 condition 3: the SST belongs entirely to this bottom route.
  if (!RefWithinRange(moved, ucmp, map.BottomRange(route))) return false;
  // Section 7.1 condition 2 / 7.2: any bottom key-range overlap (including
  // unknown bounds) forces the regular merge.
  for (const SstRef& bottom_ref : snapshot.BottomFiles(route)) {
    if (RefsOverlap(moved, bottom_ref, ucmp)) return false;
  }
  out->kind = TrivialMoveKind::kSinkToBottom;
  out->target_level = snapshot.num_levels();
  out->target_partition = route;
  out->ref = std::move(moved);
  return true;
}

void CollectTreeConsumedPartitions(
    const CompactionTreeNode& node, bool root,
    std::vector<std::pair<uint32_t, uint64_t>>* partitions) {
  size_t consumed = node.inputs.size();
  if (!root && consumed != 0) --consumed;  // trailing virtual parent slot
  if (consumed != 0) {
    partitions->emplace_back(node.level, node.partition);
  }
  for (const auto& child : node.children) {
    CollectTreeConsumedPartitions(child, false, partitions);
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
