// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).
//
// Unit tests for the handle-locator state manager
// (docs/handle_locator_design.md sections 15.2 and 23): dense handle
// allocation, locator/refcount maintenance, scatter remap, sink retire,
// namespace exhaustion, rebase compaction, Manifest replay and codec
// round-trips.

#include <gtest/gtest.h>

#include <map>
#include <memory>
#include <set>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "db/epoch/epoch_manifest_records.h"
#include "db/epoch/partition_map.h"
#include "rocksdb/epoch_slab_options.h"
#include "table/epoch_slab/handle_types.h"
#include "table/epoch_slab/route_handle_index.h"
#include "table/epoch_slab/route_handle_locator.h"
#include "table/epoch_slab/route_handle_state_manager.h"
#include "table/epoch_slab/slab_types.h"
#include "test_util/testharness.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {
namespace {

constexpr uint64_t kSeed = 0x12345678u;
constexpr uint64_t kRoute = 3;

std::string SlabKey(const std::string& user_key) {
  return MakeSlabLookupKey(/*cf_id=*/1, Slice(user_key));
}

HandleStateManager Mgr() { return HandleStateManager(kSeed); }

HandleStateManager::FlushSource Source(
    uint64_t file_number, std::vector<std::string> user_keys) {
  HandleStateManager::FlushSource source;
  source.file_number = file_number;
  for (const auto& key : user_keys) source.keys.push_back(SlabKey(key));
  return source;
}

std::unordered_map<std::string, Handle> LiveImage(
    const std::shared_ptr<const RouteState>& state) {
  std::unordered_map<std::string, Handle> image;
  HandleStateManager::CollectLiveHandles(*state, &image);
  return image;
}

// Resolves one key through a trusted index; fails the test on any
// non-authoritative verdict.
Handle ProbeOne(const RouteState& state, const std::string& slab_key) {
  EXPECT_NE(state.handle, nullptr);
  EXPECT_NE(state.handle->index, nullptr);
  if (state.handle == nullptr || state.handle->index == nullptr) {
    return kHandleNull;
  }
  const HandleProbe probe =
      state.handle->index->ProbeHandle(SlabHash(slab_key, kSeed));
  EXPECT_TRUE(probe.kind == HandleProbe::Kind::kExactHit ||
              probe.kind == HandleProbe::Kind::kCandidate)
      << "key " << slab_key;
  return probe.handle;
}

bool Hash128Less(const std::string& a, const std::string& b) {
  const SlabKeyHash ha = SlabHash(a, kSeed);
  const SlabKeyHash hb = SlabHash(b, kSeed);
  if (ha.low64 != hb.low64) return ha.low64 < hb.low64;
  if (ha.high64 != hb.high64) return ha.high64 < hb.high64;
  return a < b;
}

void CollectTombstones(const RouteState& state,
                       std::vector<RouteTombstone>* out) {
  out->clear();
  std::vector<const RouteTombstoneLogNode*> chain;
  for (const RouteTombstoneLogNode* node = state.tombstones.get();
       node != nullptr; node = node->prev.get()) {
    chain.push_back(node);
  }
  for (auto it = chain.rbegin(); it != chain.rend(); ++it) {
    if ((*it)->tombstones != nullptr) {
      out->insert(out->end(), (*it)->tombstones->begin(),
                  (*it)->tombstones->end());
    }
  }
}

TEST(HandleFlushTest, AllocatesDenseHandlesAndTruth) {
  HandleStateManager mgr = Mgr();
  std::vector<HandleStateManager::FlushSource> sources;
  sources.push_back(Source(7, {"a", "b"}));
  sources.push_back(Source(9, {"c"}));
  std::shared_ptr<const RouteState> state;
  HandleFlushPayload payload;
  RouteApplyInfo info;
  ASSERT_OK(mgr.ApplyFlush(nullptr, std::move(sources), {}, kRoute,
                           /*watermark=*/0, &state, &payload, &info));
  ASSERT_NE(state, nullptr);
  EXPECT_EQ(state->generation, 1u);
  EXPECT_EQ(state->trust_state, RouteTrustState::kAvailable);
  EXPECT_TRUE(info.built_initial_table);
  ASSERT_NE(state->handle, nullptr);
  EXPECT_EQ(state->handle->next_handle, 3u);
  EXPECT_EQ(state->cuckoo_capacity, 65536u);

  // Payload: dense ascending allocations, hash128-ordered key updates.
  ASSERT_EQ(payload.allocations.size(), 2u);
  EXPECT_EQ(payload.allocations[0].handle, 1u);
  EXPECT_EQ(payload.allocations[0].file_number, 7u);
  EXPECT_EQ(payload.allocations[1].handle, 2u);
  EXPECT_EQ(payload.allocations[1].file_number, 9u);
  ASSERT_EQ(payload.key_updates.size(), 3u);
  for (size_t i = 1; i < payload.key_updates.size(); ++i) {
    EXPECT_TRUE(Hash128Less(payload.key_updates[i - 1].key,
                            payload.key_updates[i].key));
  }
  std::map<std::string, Handle> logged;
  for (const auto& u : payload.key_updates) logged[u.key] = u.handle;
  EXPECT_EQ(logged[SlabKey("a")], 1u);
  EXPECT_EQ(logged[SlabKey("b")], 1u);
  EXPECT_EQ(logged[SlabKey("c")], 2u);

  // State: canonical image, locator truth, refcounts, probes.
  const auto image = LiveImage(state);
  ASSERT_EQ(image.size(), 3u);
  EXPECT_EQ(image.at(SlabKey("a")), 1u);
  EXPECT_EQ(image.at(SlabKey("b")), 1u);
  EXPECT_EQ(image.at(SlabKey("c")), 2u);
  EXPECT_EQ(state->handle->locator->Get(1).file_number, 7u);
  EXPECT_EQ(state->handle->locator->Get(1).state,
            HandleLocatorState::kFile);
  EXPECT_EQ(state->handle->locator->Get(2).file_number, 9u);
  EXPECT_EQ(state->handle->refs->Get(1), 2u);
  EXPECT_EQ(state->handle->refs->Get(2), 1u);
  EXPECT_EQ(ProbeOne(*state, SlabKey("a")), 1u);
  EXPECT_EQ(ProbeOne(*state, SlabKey("b")), 1u);
  EXPECT_EQ(ProbeOne(*state, SlabKey("c")), 2u);
  // Catch-up ring carries the batch.
  ASSERT_NE(state->delta_tail, nullptr);
  ASSERT_EQ(state->delta_tail->nodes.size(), 1u);
  EXPECT_EQ(state->delta_tail->nodes.front()->to_generation, 1u);
  EXPECT_EQ(state->delta_tail->nodes.front()->changes.size(), 3u);
}

TEST(HandleFlushTest, TombstoneOnlyFirstFlushFundsTheTable) {
  HandleStateManager mgr = Mgr();
  RouteTombstone tomb;
  tomb.start = SlabKey("m");
  tomb.end = SlabKey("z");
  tomb.seqno = 42;
  std::shared_ptr<const RouteState> state;
  HandleFlushPayload payload;
  RouteApplyInfo info;
  ASSERT_OK(mgr.ApplyFlush(nullptr, {}, {tomb}, kRoute, /*watermark=*/0,
                           &state, &payload, &info));
  EXPECT_TRUE(info.built_initial_table);
  EXPECT_EQ(state->trust_state, RouteTrustState::kAvailable);
  ASSERT_NE(state->handle->index, nullptr);
  EXPECT_EQ(state->handle->next_handle, 1u);  // no allocation happened
  ASSERT_EQ(payload.key_updates.size(), 0u);
  ASSERT_EQ(payload.tombstones.size(), 1u);
  EXPECT_EQ(payload.tombstones[0].seqno, 42u);
  std::vector<RouteTombstone> chain;
  CollectTombstones(*state, &chain);
  ASSERT_EQ(chain.size(), 1u);
  EXPECT_EQ(chain[0].seqno, 42u);
}

TEST(HandleSinkTest, RetiresDrainedHandleAndAdvancesShift) {
  HandleStateManager mgr = Mgr();
  std::vector<HandleStateManager::FlushSource> sources;
  sources.push_back(Source(7, {"a", "b"}));
  sources.push_back(Source(9, {"c"}));
  std::shared_ptr<const RouteState> flushed;
  HandleFlushPayload flush_payload;
  ASSERT_OK(mgr.ApplyFlush(nullptr, std::move(sources), {}, kRoute,
                           /*watermark=*/0, &flushed, &flush_payload,
                           nullptr));

  std::shared_ptr<const RouteState> sunk;
  HandleSinkPayload payload;
  RouteApplyInfo info;
  ASSERT_OK(mgr.ApplySink(flushed.get(), {SlabKey("a"), SlabKey("b")},
                          /*shift_delta=*/5, kRoute, /*watermark=*/0, &sunk,
                          &payload, &info));
  EXPECT_EQ(info.sink_deleted_live_entries, 2u);
  EXPECT_EQ(sunk->generation, 2u);
  EXPECT_EQ(sunk->sink_shift, 5u);
  EXPECT_EQ(payload.sink_shift_delta, 5u);
  ASSERT_EQ(payload.retired_handles.size(), 1u);
  EXPECT_EQ(payload.retired_handles[0], 1u);
  // hash128-ordered delete list.
  ASSERT_EQ(payload.deleted_keys.size(), 2u);
  EXPECT_TRUE(Hash128Less(payload.deleted_keys[0], payload.deleted_keys[1]));

  EXPECT_EQ(sunk->handle->locator->Get(1).state,
            HandleLocatorState::kRetired);
  EXPECT_EQ(sunk->handle->locator->Get(2).state, HandleLocatorState::kFile);
  EXPECT_EQ(sunk->handle->refs->Get(1), 0u);
  EXPECT_EQ(sunk->handle->refs->Get(2), 1u);
  EXPECT_EQ(ProbeOne(*sunk, SlabKey("c")), 2u);
  const auto image = LiveImage(sunk);
  EXPECT_EQ(image.count(SlabKey("a")), 0u);
  EXPECT_EQ(image.at(SlabKey("c")), 2u);

  // Sinking the same keys again retires nothing but still advances shift.
  std::shared_ptr<const RouteState> sunk2;
  HandleSinkPayload payload2;
  ASSERT_OK(mgr.ApplySink(sunk.get(), {SlabKey("a")}, /*shift_delta=*/3,
                          kRoute, /*watermark=*/0, &sunk2, &payload2,
                          nullptr));
  EXPECT_TRUE(payload2.retired_handles.empty());
  EXPECT_EQ(sunk2->sink_shift, 8u);
  EXPECT_EQ(sunk2->generation, 3u);
}

TEST(HandleScatterTest, RemapsFileTruthWithoutTouchingKeys) {
  HandleStateManager mgr = Mgr();
  std::vector<HandleStateManager::FlushSource> sources;
  sources.push_back(Source(7, {"a"}));
  std::shared_ptr<const RouteState> flushed;
  HandleFlushPayload flush_payload;
  ASSERT_OK(mgr.ApplyFlush(nullptr, std::move(sources), {}, kRoute,
                           /*watermark=*/0, &flushed, &flush_payload,
                           nullptr));

  std::shared_ptr<const RouteState> scattered;
  HandleScatterPayload payload;
  ASSERT_OK(mgr.ApplyScatterRemap(
      flushed.get(), {HandleRemap{1, 99, false}}, kRoute, /*watermark=*/0,
      &scattered, &payload));
  EXPECT_EQ(scattered->generation, 2u);
  EXPECT_EQ(scattered->handle->locator->Get(1).file_number, 99u);
  EXPECT_EQ(scattered->handle->locator->Get(1).state,
            HandleLocatorState::kFile);
  // Keys and refcounts are untouched by a scatter.
  EXPECT_EQ(ProbeOne(*scattered, SlabKey("a")), 1u);
  EXPECT_EQ(scattered->handle->refs->Get(1), 1u);
  ASSERT_EQ(payload.remaps.size(), 1u);
  EXPECT_EQ(payload.remaps[0].file_number, 99u);

  // Scatter to empty keeps the key resolvable (fallback reads decide).
  std::shared_ptr<const RouteState> emptied;
  HandleScatterPayload payload2;
  ASSERT_OK(mgr.ApplyScatterRemap(
      scattered.get(), {HandleRemap{1, 0, true}}, kRoute, /*watermark=*/0,
      &emptied, &payload2));
  EXPECT_EQ(emptied->handle->locator->Get(1).state,
            HandleLocatorState::kEmpty);
  EXPECT_EQ(ProbeOne(*emptied, SlabKey("a")), 1u);
}

TEST(HandleExhaustionTest, AllocatingPastTheNamespaceAborts) {
  HandleStateManager mgr = Mgr();
  // 254 one-key sources in a single flush: cursor ends at 255 (exhausted).
  std::vector<HandleStateManager::FlushSource> sources;
  for (int i = 0; i < 254; ++i) {
    sources.push_back(
        Source(1000 + static_cast<uint64_t>(i),
               {"k" + std::to_string(i)}));
  }
  std::shared_ptr<const RouteState> full;
  HandleFlushPayload payload;
  ASSERT_OK(mgr.ApplyFlush(nullptr, std::move(sources), {}, kRoute,
                           /*watermark=*/0, &full, &payload, nullptr));
  EXPECT_EQ(full->handle->next_handle, 255u);
  EXPECT_TRUE(mgr.NeedsRebase(full.get()));

  std::vector<HandleStateManager::FlushSource> extra;
  extra.push_back(Source(9999, {"overflow"}));
  std::shared_ptr<const RouteState> out;
  HandleFlushPayload payload2;
  Status s = mgr.ApplyFlush(full.get(), std::move(extra), {}, kRoute,
                            /*watermark=*/0, &out, &payload2, nullptr);
  EXPECT_TRUE(s.IsAborted());
  EXPECT_EQ(out, nullptr);
}

TEST(HandleRebaseTest, BoundaryAndStaleHomedKeys) {
  HandleStateManager mgr = Mgr();
  // 202 sources -> cursor 203 -> 20300 < 0.80*254*100 = 20320: no rebase.
  std::vector<HandleStateManager::FlushSource> sources;
  for (int i = 0; i < 202; ++i) {
    sources.push_back(Source(500 + static_cast<uint64_t>(i),
                             {"b" + std::to_string(i)}));
  }
  std::shared_ptr<const RouteState> below;
  HandleFlushPayload payload;
  ASSERT_OK(mgr.ApplyFlush(nullptr, std::move(sources), {}, kRoute,
                           /*watermark=*/0, &below, &payload, nullptr));
  EXPECT_EQ(below->handle->next_handle, 203u);
  EXPECT_FALSE(mgr.NeedsRebase(below.get()));
  EXPECT_FALSE(mgr.NeedsRebase(below.get(), /*threshold_pct=*/90));

  // One more allocation crosses the 80% line: 204*100 = 20400 >= 20320.
  std::vector<HandleStateManager::FlushSource> one;
  one.push_back(Source(999, {"top"}));
  std::shared_ptr<const RouteState> above;
  HandleFlushPayload payload2;
  ASSERT_OK(mgr.ApplyFlush(below.get(), std::move(one), {}, kRoute,
                           /*watermark=*/0, &above, &payload2, nullptr));
  EXPECT_TRUE(mgr.NeedsRebase(above.get()));

  // Stale-homed key (scattered to empty) without a newest-file locator:
  // rebase aborts and keeps the old view.
  std::shared_ptr<const RouteState> flushed;
  {
    std::vector<HandleStateManager::FlushSource> s;
    s.push_back(Source(7, {"stale"}));
    HandleFlushPayload p;
    ASSERT_OK(mgr.ApplyFlush(nullptr, std::move(s), {}, kRoute,
                             /*watermark=*/0, &flushed, &p, nullptr));
  }
  std::shared_ptr<const RouteState> emptied;
  HandleScatterPayload scatter_payload;
  ASSERT_OK(mgr.ApplyScatterRemap(
      flushed.get(), {HandleRemap{1, 0, true}}, kRoute, /*watermark=*/0,
      &emptied, &scatter_payload));
  std::shared_ptr<const RouteState> rebased;
  HandleSnapshotPayload snapshot;
  Status s = mgr.RebaseRoute(emptied.get(), kRoute, {7}, &rebased, &snapshot);
  EXPECT_TRUE(s.IsIncomplete());
  EXPECT_EQ(rebased, nullptr);

  // With a newest-file locator the same rebase succeeds and rehomes densely.
  mgr.set_locate_newest([](const std::string& /*slab_key*/,
                           uint64_t* file_number) {
    *file_number = 7;
    return Status::OK();
  });
  ASSERT_OK(
      mgr.RebaseRoute(emptied.get(), kRoute, {7}, &rebased, &snapshot));
  ASSERT_NE(rebased, nullptr);
  EXPECT_EQ(rebased->generation, emptied->generation + 1);
  EXPECT_EQ(ProbeOne(*rebased, SlabKey("stale")), 1u);
  EXPECT_EQ(rebased->handle->locator->Get(1).file_number, 7u);
  EXPECT_EQ(rebased->handle->next_handle, 2u);
  EXPECT_FALSE(mgr.NeedsRebase(rebased.get()));
  EXPECT_EQ(snapshot.generation, rebased->generation);
  EXPECT_EQ(snapshot.next_handle, 2u);
  ASSERT_EQ(snapshot.handles.size(), 1u);
  EXPECT_EQ(snapshot.handles[0].file_number, 7u);
}

TEST(HandleRebaseTest, WideCompactionToOneFile) {
  HandleStateManager mgr = Mgr();
  constexpr int kSources = 203;
  std::vector<HandleStateManager::FlushSource> sources;
  std::set<uint64_t> files;
  for (int i = 0; i < kSources; ++i) {
    const uint64_t file = 500 + static_cast<uint64_t>(i);
    files.insert(file);
    sources.push_back(Source(file, {"w" + std::to_string(i)}));
  }
  std::shared_ptr<const RouteState> full;
  HandleFlushPayload payload;
  ASSERT_OK(mgr.ApplyFlush(nullptr, std::move(sources), {}, kRoute,
                           /*watermark=*/0, &full, &payload, nullptr));
  ASSERT_TRUE(mgr.NeedsRebase(full.get()));

  // Sink every key but w0: 202 handles drain and retire.
  std::vector<std::string> victims;
  for (int i = 1; i < kSources; ++i) {
    victims.push_back(SlabKey("w" + std::to_string(i)));
  }
  std::shared_ptr<const RouteState> sunk;
  HandleSinkPayload sink_payload;
  ASSERT_OK(mgr.ApplySink(full.get(), victims, /*shift_delta=*/0, kRoute,
                          /*watermark=*/0, &sunk, &sink_payload, nullptr));
  EXPECT_EQ(sink_payload.retired_handles.size(), 202u);

  std::shared_ptr<const RouteState> rebased;
  HandleSnapshotPayload snapshot;
  ASSERT_OK(mgr.RebaseRoute(sunk.get(), kRoute, {500}, &rebased, &snapshot));
  EXPECT_EQ(LiveImage(rebased).size(), 1u);
  EXPECT_EQ(ProbeOne(*rebased, SlabKey("w0")), 1u);
  EXPECT_EQ(rebased->handle->locator->size(), 1u);
  EXPECT_EQ(rebased->handle->locator->Get(1).file_number, 500u);
  EXPECT_EQ(rebased->handle->refs->Get(1), 1u);
  EXPECT_EQ(rebased->handle->next_handle, 2u);
  EXPECT_EQ(snapshot.next_handle, 2u);
  EXPECT_EQ(snapshot.bucket_count,
            rebased->handle->index->bucket_count());
  ASSERT_EQ(snapshot.key_updates.size(), 1u);
  EXPECT_EQ(snapshot.key_updates[0].handle, 1u);
}

TEST(HandleReplayTest, FlushReproducesLiveState) {
  HandleStateManager mgr = Mgr();
  RouteTombstone tomb;
  tomb.start = SlabKey("m");
  tomb.end = SlabKey("z");
  tomb.seqno = 7;
  std::vector<HandleStateManager::FlushSource> sources;
  sources.push_back(Source(7, {"a", "b"}));
  sources.push_back(Source(9, {"c"}));
  std::shared_ptr<const RouteState> live;
  HandleFlushPayload payload;
  ASSERT_OK(mgr.ApplyFlush(nullptr, std::move(sources), {tomb}, kRoute,
                           /*watermark=*/0, &live, &payload, nullptr));

  HandleStateManager replay = Mgr();
  std::shared_ptr<const RouteState> out;
  uint64_t capacity = 0;
  ASSERT_OK(replay.ApplyRecordedFlush(nullptr, payload, {7, 9}, kRoute,
                                      /*min_capacity=*/0, &out, &capacity));
  EXPECT_EQ(capacity, 65536u);
  ASSERT_NE(out, nullptr);
  EXPECT_EQ(out->generation, live->generation);
  EXPECT_EQ(out->trust_state, live->trust_state);
  EXPECT_EQ(out->cuckoo_capacity, live->cuckoo_capacity);
  EXPECT_EQ(out->handle->next_handle, live->handle->next_handle);
  EXPECT_EQ(LiveImage(out), LiveImage(live));
  for (Handle h = 1; h <= 2; ++h) {
    EXPECT_EQ(out->handle->locator->Get(h).file_number,
              live->handle->locator->Get(h).file_number);
    EXPECT_EQ(out->handle->locator->Get(h).state,
              live->handle->locator->Get(h).state);
    EXPECT_EQ(out->handle->refs->Get(h), live->handle->refs->Get(h));
  }
  EXPECT_EQ(ProbeOne(*out, SlabKey("a")), 1u);
  EXPECT_EQ(ProbeOne(*out, SlabKey("c")), 2u);
  std::vector<RouteTombstone> live_tombs, out_tombs;
  CollectTombstones(*live, &live_tombs);
  CollectTombstones(*out, &out_tombs);
  ASSERT_EQ(out_tombs.size(), live_tombs.size());
  EXPECT_EQ(out_tombs[0].seqno, 7u);
}

TEST(HandleReplayTest, GenerationMismatchSkipsToUntrusted) {
  HandleStateManager mgr = Mgr();
  std::vector<HandleStateManager::FlushSource> sources;
  sources.push_back(Source(7, {"a"}));
  std::shared_ptr<const RouteState> live;
  HandleFlushPayload payload;
  ASSERT_OK(mgr.ApplyFlush(nullptr, std::move(sources), {}, kRoute,
                           /*watermark=*/0, &live, &payload, nullptr));

  HandleFlushPayload tampered = payload;
  tampered.base_generation = 5;  // a lost prefix record (live is at 1)
  HandleStateManager replay = Mgr();
  std::shared_ptr<const RouteState> out;
  uint64_t capacity = 0;
  ASSERT_OK(replay.ApplyRecordedFlush(live.get(), tampered, {7}, kRoute,
                                      /*min_capacity=*/0, &out, &capacity));
  EXPECT_EQ(capacity, 0u);
  EXPECT_EQ(out->trust_state, RouteTrustState::kUntrusted);
  EXPECT_EQ(out->handle->index, nullptr);
  EXPECT_EQ(out->generation, live->generation + 1);
  // The canonical log survives the skip intact.
  EXPECT_EQ(LiveImage(out), LiveImage(live));
  EXPECT_EQ(out->handle->next_handle, live->handle->next_handle);
}

TEST(HandleReplayTest, ScatterValidatesTargetFiles) {
  HandleStateManager mgr = Mgr();
  std::vector<HandleStateManager::FlushSource> sources;
  sources.push_back(Source(7, {"a"}));
  std::shared_ptr<const RouteState> flushed;
  HandleFlushPayload flush_payload;
  ASSERT_OK(mgr.ApplyFlush(nullptr, std::move(sources), {}, kRoute,
                           /*watermark=*/0, &flushed, &flush_payload,
                           nullptr));
  std::shared_ptr<const RouteState> scattered;
  HandleScatterPayload payload;
  ASSERT_OK(mgr.ApplyScatterRemap(
      flushed.get(), {HandleRemap{1, 99, false}}, kRoute, /*watermark=*/0,
      &scattered, &payload));

  HandleStateManager replay = Mgr();
  std::shared_ptr<const RouteState> bad;
  Status s = replay.ApplyRecordedScatter(flushed.get(), payload,
                                         /*live_files=*/{7}, kRoute, &bad);
  EXPECT_TRUE(s.IsCorruption()) << s.ToString();

  std::shared_ptr<const RouteState> out;
  ASSERT_OK(replay.ApplyRecordedScatter(flushed.get(), payload, {7, 99},
                                        kRoute, &out));
  EXPECT_EQ(out->handle->locator->Get(1).file_number, 99u);
  EXPECT_EQ(out->generation, scattered->generation);
  EXPECT_EQ(out->trust_state, scattered->trust_state);
  EXPECT_EQ(ProbeOne(*out, SlabKey("a")), 1u);
}

TEST(HandleReplayTest, SinkReplayValidatesRetiredSet) {
  HandleStateManager mgr = Mgr();
  std::vector<HandleStateManager::FlushSource> sources;
  sources.push_back(Source(7, {"a", "b"}));
  sources.push_back(Source(9, {"c"}));
  std::shared_ptr<const RouteState> flushed;
  HandleFlushPayload flush_payload;
  ASSERT_OK(mgr.ApplyFlush(nullptr, std::move(sources), {}, kRoute,
                           /*watermark=*/0, &flushed, &flush_payload,
                           nullptr));
  std::shared_ptr<const RouteState> sunk;
  HandleSinkPayload payload;
  ASSERT_OK(mgr.ApplySink(flushed.get(), {SlabKey("a"), SlabKey("b")},
                          /*shift_delta=*/5, kRoute, /*watermark=*/0, &sunk,
                          &payload, nullptr));
  ASSERT_EQ(payload.retired_handles.size(), 1u);

  HandleStateManager replay = Mgr();
  std::set<uint64_t> live_files = {7, 9};  // files from flush
  HandleSinkPayload tampered = payload;
  tampered.retired_handles.clear();  // contradicts the refcounts
  std::shared_ptr<const RouteState> bad;
  uint64_t bad_capacity = 0;
  Status s = replay.ApplyRecordedSink(flushed.get(), tampered, live_files,
                                      kRoute, /*min_capacity=*/0, &bad,
                                      &bad_capacity);
  EXPECT_TRUE(s.IsCorruption()) << s.ToString();

  std::shared_ptr<const RouteState> out;
  uint64_t capacity = 0;
  ASSERT_OK(replay.ApplyRecordedSink(flushed.get(), payload, live_files,
                                     kRoute, /*min_capacity=*/0, &out,
                                     &capacity));
  EXPECT_EQ(out->sink_shift, 5u);
  EXPECT_EQ(out->handle->locator->Get(1).state,
            HandleLocatorState::kRetired);
  EXPECT_EQ(out->handle->refs->Get(2), 1u);
  EXPECT_EQ(LiveImage(out), LiveImage(sunk));
  EXPECT_EQ(ProbeOne(*out, SlabKey("c")), 2u);
}

TEST(HandleReplayTest, SnapshotInstallMatchesRebase) {
  HandleStateManager mgr = Mgr();
  std::vector<HandleStateManager::FlushSource> sources;
  sources.push_back(Source(7, {"a", "b"}));
  sources.push_back(Source(8, {"c"}));
  sources.push_back(Source(9, {"d", "e"}));
  std::shared_ptr<const RouteState> flushed;
  HandleFlushPayload flush_payload;
  ASSERT_OK(mgr.ApplyFlush(nullptr, std::move(sources), {}, kRoute,
                           /*watermark=*/0, &flushed, &flush_payload,
                           nullptr));
  std::shared_ptr<const RouteState> scattered;
  HandleScatterPayload scatter_payload;
  ASSERT_OK(mgr.ApplyScatterRemap(
      flushed.get(), {HandleRemap{2, 99, false}}, kRoute, /*watermark=*/0,
      &scattered, &scatter_payload));
  std::shared_ptr<const RouteState> rebased;
  HandleSnapshotPayload snapshot;
  ASSERT_OK(
      mgr.RebaseRoute(scattered.get(), kRoute, {7, 99, 9}, &rebased,
                      &snapshot));
  EXPECT_EQ(rebased->handle->next_handle, 4u);

  HandleStateManager replay = Mgr();
  std::shared_ptr<const RouteState> out;
  uint64_t capacity = 0;
  ASSERT_OK(replay.ApplyRecordedSnapshot(
      nullptr, snapshot, {7, 99, 9}, kRoute, /*min_capacity=*/0, &out,
      &capacity));
  EXPECT_EQ(capacity, rebased->cuckoo_capacity);
  EXPECT_EQ(out->generation, rebased->generation);
  EXPECT_EQ(out->trust_state, rebased->trust_state);
  EXPECT_EQ(out->handle->next_handle, 4u);
  EXPECT_EQ(LiveImage(out), LiveImage(rebased));
  EXPECT_EQ(out->handle->locator->size(), 3u);
  for (Handle h = 1; h <= 3; ++h) {
    EXPECT_EQ(out->handle->locator->Get(h).file_number,
              rebased->handle->locator->Get(h).file_number);
    EXPECT_EQ(out->handle->refs->Get(h), rebased->handle->refs->Get(h));
  }
  EXPECT_EQ(ProbeOne(*out, SlabKey("a")), 1u);
  // Dense over files ascending: 7 -> 1, 9 -> 2, 99 -> 3.
  EXPECT_EQ(ProbeOne(*out, SlabKey("c")), 3u);
  EXPECT_EQ(ProbeOne(*out, SlabKey("e")), 2u);

  // A stale snapshot (older generation than installed) is corruption.
  HandleSnapshotPayload stale = snapshot;
  stale.generation -= 1;
  std::shared_ptr<const RouteState> bad;
  uint64_t bad_capacity = 0;
  Status s = replay.ApplyRecordedSnapshot(out.get(), stale, {7, 99, 9},
                                          kRoute, /*min_capacity=*/0, &bad,
                                          &bad_capacity);
  EXPECT_TRUE(s.IsCorruption()) << s.ToString();
}

TEST(HandleReplayTest, DeferredReplayThenFundingMatchesLive) {
  HandleStateManager mgr = Mgr();
  std::vector<HandleStateManager::FlushSource> sources;
  sources.push_back(Source(7, {"a", "b"}));
  sources.push_back(Source(9, {"c"}));
  std::shared_ptr<const RouteState> live;
  HandleFlushPayload payload;
  ASSERT_OK(mgr.ApplyFlush(nullptr, std::move(sources), {}, kRoute,
                           /*watermark=*/0, &live, &payload, nullptr));

  HandleStateManager replay = Mgr();
  std::shared_ptr<const RouteState> deferred;
  uint64_t capacity = 1;
  ASSERT_OK(replay.ApplyRecordedFlush(nullptr, payload, {7, 9}, kRoute,
                                      /*min_capacity=*/0, &deferred,
                                      &capacity, /*defer_index=*/true));
  EXPECT_EQ(capacity, 0u);  // metadata fold funds nothing
  ASSERT_NE(deferred, nullptr);
  EXPECT_EQ(deferred->handle->index, nullptr);
  EXPECT_NE(deferred->handle->locator, nullptr);
  EXPECT_EQ(deferred->trust_state, live->trust_state);
  EXPECT_EQ(deferred->handle->next_handle, live->handle->next_handle);
  EXPECT_EQ(LiveImage(deferred), LiveImage(live));

  std::shared_ptr<const RouteState> funded;
  ASSERT_OK(replay.BuildInitialHandleState(kRoute, deferred.get(),
                                           /*min_capacity=*/0, &funded,
                                           &capacity));
  EXPECT_EQ(capacity, live->cuckoo_capacity);
  EXPECT_EQ(funded->trust_state, RouteTrustState::kAvailable);
  ASSERT_NE(funded->handle->index, nullptr);
  EXPECT_EQ(LiveImage(funded), LiveImage(live));
  EXPECT_EQ(ProbeOne(*funded, SlabKey("a")), 1u);
  EXPECT_EQ(ProbeOne(*funded, SlabKey("c")), 2u);
}

TEST(HandleReplayTest, FundingDenialPublishesUntrustedAndHealsOnRetry) {
  RouteCapacityEnv poor;
  poor.reserve = [](uint64_t, uint64_t) {
    return std::shared_ptr<CapacityToken>();
  };
  HandleStateManager replay(kSeed, poor);
  HandleStateManager live_mgr = Mgr();
  std::vector<HandleStateManager::FlushSource> sources;
  sources.push_back(Source(7, {"a"}));
  std::shared_ptr<const RouteState> live;
  HandleFlushPayload payload;
  ASSERT_OK(live_mgr.ApplyFlush(nullptr, std::move(sources), {}, kRoute,
                                /*watermark=*/0, &live, &payload, nullptr));

  std::shared_ptr<const RouteState> deferred;
  uint64_t capacity = 1;
  ASSERT_OK(replay.ApplyRecordedFlush(nullptr, payload, {7}, kRoute,
                                      /*min_capacity=*/0, &deferred,
                                      &capacity, /*defer_index=*/true));
  std::shared_ptr<const RouteState> unfunded;
  ASSERT_OK(replay.BuildInitialHandleState(kRoute, deferred.get(),
                                           /*min_capacity=*/0, &unfunded,
                                           &capacity));
  EXPECT_EQ(capacity, 0u);
  EXPECT_EQ(unfunded->trust_state, RouteTrustState::kUntrusted);
  EXPECT_EQ(unfunded->handle->index, nullptr);
  EXPECT_EQ(LiveImage(unfunded), LiveImage(live));

  HandleStateManager rich = Mgr();
  std::shared_ptr<const RouteState> healed;
  ASSERT_OK(rich.BuildInitialHandleState(kRoute, unfunded.get(),
                                         /*min_capacity=*/0, &healed,
                                         &capacity));
  EXPECT_GT(capacity, 0u);
  EXPECT_EQ(healed->trust_state, RouteTrustState::kAvailable);
  EXPECT_EQ(ProbeOne(*healed, SlabKey("a")), 1u);
}

TEST(HandleCodecTest, PayloadsSurviveManifestRoundTrip) {
  HandleStateManager mgr = Mgr();
  RouteTombstone tomb;
  tomb.start = SlabKey("m");
  tomb.end = SlabKey("z");
  tomb.seqno = 11;
  std::vector<HandleStateManager::FlushSource> sources;
  sources.push_back(Source(7, {"a"}));
  sources.push_back(Source(9, {"c"}));
  std::shared_ptr<const RouteState> flushed;
  HandleFlushPayload flush_payload;
  ASSERT_OK(mgr.ApplyFlush(nullptr, std::move(sources), {tomb}, kRoute,
                           /*watermark=*/0, &flushed, &flush_payload,
                           nullptr));
  std::shared_ptr<const RouteState> scattered;
  HandleScatterPayload scatter_payload;
  ASSERT_OK(mgr.ApplyScatterRemap(
      flushed.get(), {HandleRemap{1, 99, false}}, kRoute, /*watermark=*/0,
      &scattered, &scatter_payload));
  std::shared_ptr<const RouteState> sunk;
  HandleSinkPayload sink_payload;
  ASSERT_OK(mgr.ApplySink(scattered.get(), {SlabKey("a")},
                          /*shift_delta=*/5, kRoute, /*watermark=*/0, &sunk,
                          &sink_payload, nullptr));
  HandleSnapshotPayload snapshot;
  std::shared_ptr<const RouteState> rebased;
  ASSERT_OK(mgr.RebaseRoute(sunk.get(), kRoute, {99, 9}, &rebased,
                            &snapshot));

  std::vector<EpochManifestRecord> records(4);
  records[0].kind = ManifestRecordKind::kHandleFlush;
  records[0].record_seq = 1;
  records[0].handle_flush = flush_payload;
  records[1].kind = ManifestRecordKind::kHandleScatter;
  records[1].record_seq = 2;
  records[1].handle_scatter = scatter_payload;
  records[2].kind = ManifestRecordKind::kHandleSink;
  records[2].record_seq = 3;
  records[2].handle_sink = sink_payload;
  records[3].kind = ManifestRecordKind::kHandleSnapshot;
  records[3].record_seq = 4;
  records[3].handle_snapshot = snapshot;
  std::string encoded;
  EncodeRecords(records, &encoded);
  ASSERT_FALSE(encoded.empty());

  std::vector<EpochManifestRecord> decoded;
  ASSERT_OK(DecodeRecords(Slice(encoded), &decoded));
  ASSERT_EQ(decoded.size(), 4u);
  const HandleFlushPayload& flush2 = decoded[0].handle_flush;
  EXPECT_EQ(flush2.allocations.size(), flush_payload.allocations.size());
  EXPECT_EQ(flush2.key_updates.size(), flush_payload.key_updates.size());
  for (size_t i = 0; i < flush2.key_updates.size(); ++i) {
    EXPECT_EQ(flush2.key_updates[i].key, flush_payload.key_updates[i].key);
    EXPECT_EQ(flush2.key_updates[i].handle,
              flush_payload.key_updates[i].handle);
  }
  ASSERT_EQ(flush2.tombstones.size(), 1u);
  EXPECT_EQ(flush2.tombstones[0].seqno, 11u);
  EXPECT_EQ(flush2.trust_state, flush_payload.trust_state);
  EXPECT_EQ(flush2.bucket_count, flush_payload.bucket_count);
  EXPECT_EQ(flush2.cuckoo_capacity, flush_payload.cuckoo_capacity);

  const HandleScatterPayload& scatter2 = decoded[1].handle_scatter;
  ASSERT_EQ(scatter2.remaps.size(), 1u);
  EXPECT_EQ(scatter2.remaps[0].handle, 1u);
  EXPECT_EQ(scatter2.remaps[0].file_number, 99u);

  const HandleSinkPayload& sink2 = decoded[2].handle_sink;
  EXPECT_EQ(sink2.deleted_keys, sink_payload.deleted_keys);
  EXPECT_EQ(sink2.retired_handles, sink_payload.retired_handles);
  EXPECT_EQ(sink2.sink_shift_delta, 5u);

  const HandleSnapshotPayload& snap2 = decoded[3].handle_snapshot;
  EXPECT_EQ(snap2.generation, snapshot.generation);
  EXPECT_EQ(snap2.next_handle, snapshot.next_handle);
  EXPECT_EQ(snap2.bucket_count, snapshot.bucket_count);
  EXPECT_EQ(snap2.cuckoo_capacity, snapshot.cuckoo_capacity);
  ASSERT_EQ(snap2.handles.size(), snapshot.handles.size());
  for (size_t i = 0; i < snap2.handles.size(); ++i) {
    EXPECT_EQ(snap2.handles[i].handle, snapshot.handles[i].handle);
    EXPECT_EQ(snap2.handles[i].file_number,
              snapshot.handles[i].file_number);
    EXPECT_EQ(snap2.handles[i].state, snapshot.handles[i].state);
  }
  ASSERT_EQ(snap2.key_updates.size(), snapshot.key_updates.size());
  for (size_t i = 0; i < snap2.key_updates.size(); ++i) {
    EXPECT_EQ(snap2.key_updates[i].key, snapshot.key_updates[i].key);
    EXPECT_EQ(snap2.key_updates[i].handle, snapshot.key_updates[i].handle);
  }

  // Flipping one byte inside the first record's checksummed payload breaks
  // its checksum: undecodable, never silently misread. (Offset 20 is the
  // flush base_generation field; record headers outside payloads carry no
  // checksum, so the tamper must land inside a payload.)
  std::string tampered = encoded;
  ASSERT_GT(tampered.size(), 24u);
  tampered[20] ^= 0x01;
  std::vector<EpochManifestRecord> bad;
  EXPECT_FALSE(DecodeRecords(Slice(tampered), &bad).ok());
}

TEST(HandleSnapshotFoldTest, LiveStreamFoldsToOneInstallableSnapshot) {
  HandleStateManager mgr = Mgr();
  std::vector<HandleStateManager::FlushSource> sources;
  sources.push_back(Source(7, {"a", "b"}));
  std::shared_ptr<const RouteState> live;
  HandleFlushPayload payload;
  ASSERT_OK(mgr.ApplyFlush(nullptr, std::move(sources), {}, kRoute,
                           /*watermark=*/0, &live, &payload, nullptr));

  std::vector<EpochManifestRecord> replay;
  EpochManifestRecord config_record;
  config_record.kind = ManifestRecordKind::kConfig;
  config_record.record_seq = 1;
  ASSERT_OK(PartitionMap::Create(EpochSlabOptions(), &config_record.config.map));
  config_record.config.slab_hash_seed = kSeed;
  replay.push_back(config_record);
  EpochManifestRecord flush_record;
  flush_record.kind = ManifestRecordKind::kHandleFlush;
  flush_record.record_seq = 2;
  flush_record.handle_flush = payload;
  replay.push_back(flush_record);

  std::vector<EpochManifestRecord> snapshot;
  ASSERT_OK(BuildManifestSnapshot(replay, &snapshot));
  ASSERT_EQ(snapshot.size(), 2u);
  EXPECT_EQ(snapshot[0].kind, ManifestRecordKind::kConfig);
  ASSERT_EQ(snapshot[1].kind, ManifestRecordKind::kHandleSnapshot);
  EXPECT_EQ(snapshot[1].handle_snapshot.route, kRoute);

  // The folded snapshot installs cleanly and reproduces the live image.
  HandleStateManager replay_mgr = Mgr();
  std::shared_ptr<const RouteState> out;
  uint64_t capacity = 0;
  ASSERT_OK(replay_mgr.ApplyRecordedSnapshot(
      nullptr, snapshot[1].handle_snapshot, {7}, kRoute,
      /*min_capacity=*/0, &out, &capacity));
  EXPECT_EQ(LiveImage(out), LiveImage(live));
  EXPECT_EQ(ProbeOne(*out, SlabKey("a")), 1u);
}

TEST(HandleSnapshotFoldTest, FrozenChainPassesThroughVerbatim) {
  HandleStateManager mgr = Mgr();
  std::vector<HandleStateManager::FlushSource> sources;
  sources.push_back(Source(7, {"a"}));
  std::shared_ptr<const RouteState> live;
  HandleFlushPayload live_payload;
  ASSERT_OK(mgr.ApplyFlush(nullptr, std::move(sources), {}, kRoute,
                           /*watermark=*/0, &live, &live_payload, nullptr));

  // Break the chain: the route freezes (poisoned) at generation 2.
  HandleFlushPayload tampered = live_payload;
  tampered.base_generation = 5;
  HandleStateManager replay = Mgr();
  std::shared_ptr<const RouteState> skipped;
  uint64_t capacity = 0;
  ASSERT_OK(replay.ApplyRecordedFlush(live.get(), tampered, {7}, kRoute,
                                      /*min_capacity=*/0, &skipped, &capacity));

  // A frozen publish on the poisoned route carries null-handle keys.
  std::vector<HandleStateManager::FlushSource> frozen_sources;
  frozen_sources.push_back(Source(9, {"b"}));
  std::shared_ptr<const RouteState> frozen;
  HandleFlushPayload frozen_payload;
  ASSERT_OK(mgr.ApplyFlush(skipped.get(), std::move(frozen_sources), {},
                           kRoute, /*watermark=*/0, &frozen, &frozen_payload,
                           nullptr));
  ASSERT_EQ(frozen_payload.key_updates.size(), 1u);
  EXPECT_EQ(frozen_payload.key_updates[0].handle, kHandleNull);

  std::vector<EpochManifestRecord> stream;
  EpochManifestRecord config_record;
  config_record.kind = ManifestRecordKind::kConfig;
  config_record.record_seq = 1;
  ASSERT_OK(PartitionMap::Create(EpochSlabOptions(), &config_record.config.map));
  config_record.config.slab_hash_seed = kSeed;
  stream.push_back(config_record);
  EpochManifestRecord live_record;
  live_record.kind = ManifestRecordKind::kHandleFlush;
  live_record.record_seq = 2;
  live_record.handle_flush = live_payload;
  stream.push_back(live_record);
  EpochManifestRecord frozen_record;
  frozen_record.kind = ManifestRecordKind::kHandleFlush;
  frozen_record.record_seq = 3;
  frozen_record.handle_flush = frozen_payload;
  stream.push_back(frozen_record);

  // No snapshot may be emitted for the route: its folded image still holds
  // a null-handle key, which ApplyRecordedSnapshot would reject. The
  // original records pass through verbatim instead.
  std::vector<EpochManifestRecord> rolled;
  ASSERT_OK(BuildManifestSnapshot(stream, &rolled));
  ASSERT_EQ(rolled.size(), 3u);
  EXPECT_EQ(rolled[0].kind, ManifestRecordKind::kConfig);
  ASSERT_EQ(rolled[1].kind, ManifestRecordKind::kHandleFlush);
  ASSERT_EQ(rolled[2].kind, ManifestRecordKind::kHandleFlush);
  EXPECT_EQ(rolled[1].handle_flush.base_generation,
            live_payload.base_generation);
  EXPECT_EQ(rolled[2].handle_flush.base_generation,
            frozen_payload.base_generation);
  EXPECT_EQ(rolled[2].handle_flush.key_updates[0].handle, kHandleNull);

  // Replaying the rolled stream succeeds (the frozen record skips on its
  // broken chain) and matches replaying the original stream.
  HandleStateManager replay_mgr = Mgr();
  std::shared_ptr<const RouteState> s1;
  uint64_t c1 = 0;
  ASSERT_OK(replay_mgr.ApplyRecordedFlush(nullptr, rolled[1].handle_flush,
                                          {7, 9}, kRoute, /*min_capacity=*/0,
                                          &s1, &c1));
  std::shared_ptr<const RouteState> s2;
  uint64_t c2 = 0;
  ASSERT_OK(replay_mgr.ApplyRecordedFlush(s1.get(), rolled[2].handle_flush,
                                          {7, 9}, kRoute, /*min_capacity=*/0,
                                          &s2, &c2));
  EXPECT_EQ(s2->trust_state, RouteTrustState::kUntrusted);
  EXPECT_EQ(LiveImage(s2), LiveImage(live));
}

TEST(HandleRingBoundTest, TruncatesCatchUpChainAtMaxDepth) {
  HandleStateManager mgr = Mgr();
  std::vector<HandleStateManager::FlushSource> sources;
  sources.push_back(Source(7, {"k"}));
  std::shared_ptr<const RouteState> state;
  HandleFlushPayload payload;
  RouteApplyInfo info;
  ASSERT_OK(mgr.ApplyFlush(nullptr, std::move(sources), {}, kRoute,
                           /*watermark=*/0, &state, &payload, &info));
  // Tombstone-only publications advance the generation and append (empty)
  // ring nodes without consuming handle namespace.
  constexpr int kPubs = 520;  // past kRouteDeltaRingMax (512)
  for (int i = 1; i < kPubs; ++i) {
    RouteTombstone tomb;
    tomb.start = SlabKey("t" + std::to_string(i));
    tomb.end = SlabKey("t" + std::to_string(i) + "~");
    tomb.seqno = static_cast<uint64_t>(i);
    HandleFlushPayload p2;
    RouteApplyInfo info2;
    ASSERT_OK(mgr.ApplyFlush(state.get(), {}, {tomb}, kRoute,
                             /*watermark=*/0, &state, &p2, &info2));
  }
  ASSERT_NE(state, nullptr);
  EXPECT_EQ(state->generation, static_cast<uint64_t>(kPubs));
  // Bound enforced: the retained chain holds exactly the newest 512 nodes.
  ASSERT_NE(state->delta_tail, nullptr);
  EXPECT_EQ(state->delta_tail->nodes.size(), kRouteDeltaRingMax);
  // Suffix-shared, newest-first, generations consecutive: the retained
  // window is exactly [kPubs - 511, kPubs].
  for (size_t i = 0; i < state->delta_tail->nodes.size(); ++i) {
    EXPECT_EQ(state->delta_tail->nodes[i]->to_generation,
              static_cast<uint64_t>(kPubs - i));
  }
  // Truncation drops only history links: the live view is intact and the
  // newest node still lines up with its generation.
  EXPECT_EQ(state->delta_tail->nodes.front()->to_generation,
            state->generation);
  EXPECT_EQ(ProbeOne(*state, SlabKey("k")), 1u);
  EXPECT_EQ(LiveImage(state).size(), 1u);
}

}  // namespace
}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
