#include <gtest/gtest.h>

#include <algorithm>
#include <memory>
#include <map>
#include <string>
#include <tuple>
#include <vector>

#include "rocksdb/comparator.h"
#include "db/epoch/capacity_coordinator.h"
#include "db/epoch/epoch_side_block_registry.h"
#include "db/epoch/epoch_types.h"
#include "db/epoch/partition_map.h"
#include "table/epoch_slab/route_projection.h"
#include "table/epoch_slab/route_side_collector.h"
#include "table/epoch_slab/route_state_manager.h"
#include "test_util/testharness.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {
namespace {

constexpr uint64_t kSeed = 0x12345678ULL;

// PartitionMap::Create() installs the built-in GaussDB router when no router
// is configured, whose route key is the padded (db_id, table_id) prefix.
// These split-boundary tests use short generic keys and rely on the legacy
// full-user-key route rule, so they configure an explicit router that
// reproduces it.
class FullKeyRouteRouter final : public EpochRouteRouter {
 public:
  const char* Name() const override { return "test.FullKeyRouteRouter.v1"; }
  void EncodeConfig(std::string* out) const override { out->clear(); }
  void RouteKey(const Slice& user_key, std::string* out) const override {
    out->assign(user_key.data(), user_key.size());
  }
};

TEST(RouteCapacityTest, GrowAndShrinkUseConfiguredTiers) {
  RouteCapacityEnv env;
  env.initial_capacity = 8;
  env.growth_factor = 2;
  env.target_load_factor_pct = 90;
  RouteStateManager manager(kSeed, env);
  EXPECT_EQ(manager.NextGrowCapacity(16), 32U);
  // Shrink is exactly one halving of the committed tier, floored at C0 -
  // never a deeper multi-step descent chosen from the live entry count.
  EXPECT_EQ(manager.ShrinkTargetCapacity(64, 10), 32U);
  EXPECT_EQ(manager.ShrinkTargetCapacity(32, 10), 16U);
  // C0 floor: halving 16 would land exactly on C0 = 8, not below it.
  EXPECT_EQ(manager.ShrinkTargetCapacity(16, 4), 8U);
  // Trigger: at or above the 35% load bound no shrink may be proposed.
  EXPECT_EQ(manager.ShrinkTargetCapacity(16, 6), 0U);
  // Trigger: a tier already at C0 never shrinks.
  EXPECT_EQ(manager.ShrinkTargetCapacity(8, 1), 0U);
}

TEST(RouteCapacityTest, CoordinatorAccountsBuildResidentAndRetired) {
  auto coordinator = CapacityCoordinator::Create(100);
  auto old = coordinator->TryReserveResident(1, 40);
  ASSERT_NE(old, nullptr);
  auto replacement = coordinator->TryReserveBuild(
      1, 40, BuildAdmission::kProactive);
  ASSERT_NE(replacement, nullptr);
  EXPECT_EQ(coordinator->accounted_capacity(), 80U);
  EXPECT_EQ(coordinator->TryReserveBuild(2, 1, BuildAdmission::kProactive),
            nullptr);
  coordinator->PromoteBuildToResident(replacement.get());
  coordinator->Retire(old.get());
  EXPECT_EQ(coordinator->resident_capacity(), 40U);
  EXPECT_EQ(coordinator->retired_capacity(), 40U);
  old.reset();
  EXPECT_EQ(coordinator->retired_capacity(), 0U);
  EXPECT_EQ(coordinator->accounted_capacity(), 40U);
}

TEST(RouteCapacityTest, AdmissionWatermarksAndFailedReservationAreAtomic) {
  CapacityWatermarks marks;
  marks.rebuild_limit_pct = 50;
  auto coordinator = CapacityCoordinator::Create(100, marks);
  auto resident = coordinator->TryReserveResident(0, 40);
  ASSERT_NE(resident, nullptr);
  EXPECT_EQ(coordinator->TryReserveBuild(1, 11, BuildAdmission::kProactive),
            nullptr);
  EXPECT_EQ(coordinator->build_reservation(), 0U);
  auto shrink = coordinator->TryReserveBuild(1, 50, BuildAdmission::kShrink);
  ASSERT_NE(shrink, nullptr);
  EXPECT_EQ(coordinator->build_reservation(), 50U);
  coordinator->ReleaseBuild(shrink.get());
  shrink.reset();
  EXPECT_EQ(coordinator->build_reservation(), 0U);
  EXPECT_EQ(coordinator->accounted_capacity(), 40U);
}

RouteSideSection PointSection(uint64_t route, uint16_t fp, uint16_t aux,
                              Handle handle) {
  RouteSideSection section;
  section.route = route;
  section.kind = kRouteSidePoint5B;
  section.complete = true;
  RouteSidePointRecord record;
  record.fingerprint = fp;
  record.handle_code = EncodeHandleCode(handle);
  record.aux = aux;
  section.points.push_back(record);
  return section;
}

RouteSideSection RangeSection(uint64_t route, const std::string& start,
                              const std::string& end, uint64_t seq) {
  RouteSideSection section;
  section.route = route;
  section.kind = kRouteSideRangeFragment;
  section.complete = true;
  RouteSideRangeRecord range;
  range.route = route;
  range.shape = RouteSideRangeShape::kInterior;
  range.start = start;
  range.end = end;
  range.sequence = seq;
  section.ranges.push_back(std::move(range));
  return section;
}

class CountingCollectorResolver final : public RouteSideCollectorResolver {
 public:
  const Comparator* user_comparator() const override {
    return BytewiseComparator();
  }
  Status ResolvePoint(uint32_t, const Slice&, uint64_t* route,
                      RouteSidePointRecord* record) override {
    *route = 0;
    record->fingerprint = 0x1234;
    record->aux = 1;
    record->handle_code = EncodeHandleCode(2);
    return Status::OK();
  }
  Status SplitRange(uint32_t, const Slice& begin, const Slice& end,
                    uint64_t sequence,
                    std::vector<RouteSideRangeRecord>* fragments) override {
    RouteSideRangeRecord fragment;
    fragment.route = 0;
    fragment.shape = RouteSideRangeShape::kInterior;
    fragment.start = begin.ToString();
    fragment.end = end.ToString();
    fragment.sequence = sequence;
    fragments->push_back(std::move(fragment));
    return Status::OK();
  }
  Status FinalizeSections(uint64_t, bool,
                          std::vector<RouteSideSection>*) override {
    ++finalize_calls;
    if (fail_finalize) return Status::IOError("injected finalize failure");
    return Status::OK();
  }
  int finalize_calls = 0;
  bool fail_finalize = false;
};

TEST(RouteProjectionTest, SideCollectorFinishIsIdempotent) {
  auto resolver = std::make_shared<CountingCollectorResolver>();
  RouteSideBlockCollector collector(resolver, 0, 77);
  InternalKey internal("collector-key", 1, kTypeValue);
  ASSERT_OK(collector.InternalAdd(internal.Encode(), Slice("v"), 0));
  UserCollectedProperties first;
  UserCollectedProperties second;
  ASSERT_OK(collector.Finish(&first));
  ASSERT_OK(collector.Finish(&second));
  ASSERT_EQ(resolver->finalize_calls, 1);
  ASSERT_EQ(first[kRouteSideBlockPropertyName],
            second[kRouteSideBlockPropertyName]);
}

TEST(RouteProjectionTest, SideCollectorFinalizeFailureIsRetryable) {
  auto resolver = std::make_shared<CountingCollectorResolver>();
  resolver->fail_finalize = true;
  RouteSideBlockCollector collector(resolver, 0, 78);
  InternalKey internal("collector-retry", 1, kTypeValue);
  ASSERT_OK(collector.InternalAdd(internal.Encode(), Slice("v"), 0));
  UserCollectedProperties properties;
  EXPECT_TRUE(collector.Finish(&properties).IsIOError());
  EXPECT_TRUE(properties.empty());
  resolver->fail_finalize = false;
  ASSERT_OK(collector.Finish(&properties));
  EXPECT_EQ(resolver->finalize_calls, 2);
  EXPECT_NE(properties.find(kRouteSideBlockPropertyName), properties.end());
}

RouteSideSection DirtySection(uint64_t route, uint16_t fp, uint16_t aux) {
  RouteSideSection section;
  section.route = route;
  section.kind = kRouteSideDirtyIdentity;
  section.complete = true;
  section.dirty.push_back(RouteSidePointRecord{fp, 0, aux});
  return section;
}

TEST(RouteProjectionTest, SideBlockRoundTripAndRangeMerge) {
  std::vector<RouteSideSection> sections;
  sections.push_back(PointSection(0, 0x1234, 7, 3));
  RouteSideSection ranges = RangeSection(0, "b", "d", 9);
  RouteSideRangeRecord adjacent;
  adjacent.route = 0;
  adjacent.shape = RouteSideRangeShape::kInterior;
  adjacent.start = "d";
  adjacent.end = "f";
  adjacent.sequence = 9;
  ranges.ranges.push_back(std::move(adjacent));
  ASSERT_OK(NormalizeRouteSideRanges(0, *BytewiseComparator(),
                                     &ranges.ranges));
  sections.push_back(std::move(ranges));
  std::string encoded;
  ASSERT_OK(EncodeRouteSideBlock(sections, 1, 77, *BytewiseComparator(),
                                 &encoded));
  std::vector<RouteSideSection> decoded;
  ASSERT_OK(DecodeRouteSideBlock(Slice(encoded), 1, 77, *BytewiseComparator(),
                                 &decoded));
  ASSERT_EQ(decoded.size(), 2U);
  ASSERT_EQ(decoded[1].ranges.size(), 1U);
  EXPECT_EQ(decoded[1].ranges[0].start, "b");
  EXPECT_EQ(decoded[1].ranges[0].end, "f");
}

TEST(RouteProjectionTest, RangeOnlySideBlockDoesNotRequirePointSection) {
  std::vector<RouteSideSection> sections;
  sections.push_back(RangeSection(3, "a", "z", 12));
  std::string encoded;
  ASSERT_OK(EncodeRouteSideBlock(sections, 1, 88, *BytewiseComparator(),
                                 &encoded));
  std::vector<RouteSideSection> decoded;
  ASSERT_OK(DecodeRouteSideBlock(Slice(encoded), 1, 88,
                                 *BytewiseComparator(), &decoded));
  ASSERT_EQ(decoded.size(), 1U);
  EXPECT_EQ(decoded.front().kind, kRouteSideRangeFragment);
  EXPECT_TRUE(decoded.front().complete);
}

TEST(RouteProjectionTest, FreshBuildsLocationAndRangeEvidence) {
  RouteProjectionInput input;
  input.route = 2;
  input.file_number = 91;
  input.order = 0;
  input.generation = 4;
  input.capacity = 16;
  input.side_sections.push_back(PointSection(2, 0x2345, 8, 5));
  input.side_sections.push_back(RangeSection(2, "a", "z", 11));

  FreshRouteProjectionBuilder builder(kSeed, BytewiseComparator());
  std::shared_ptr<const RouteProjection> projection;
  ASSERT_OK(builder.Build({input}, &projection));
  ASSERT_NE(projection, nullptr);
  ASSERT_TRUE(projection->point_fast_path());
  ASSERT_TRUE(projection->location_complete());
  EXPECT_EQ(projection->location->locator->Get(5).file_number, 91U);
  EXPECT_EQ(projection->location->refs->Get(5), 1U);
  EXPECT_EQ(projection->range->CoveringSequence(
                Slice("m"), *BytewiseComparator(), 20),
            11U);
}

TEST(RouteProjectionTest, DirtyIdentityMarksCandidatePairAndPartialTrust) {
  RouteProjectionInput input;
  input.route = 0;
  input.file_number = 12;
  input.order = 0;
  input.capacity = 8;
  input.side_sections.push_back(PointSection(0, 0x1111, 1, 2));
  input.side_sections.push_back(RangeSection(0, "a", "b", 3));
  input.side_sections.push_back(DirtySection(0, 0x2222, 3));

  FreshRouteProjectionBuilder builder(kSeed, BytewiseComparator());
  std::shared_ptr<const RouteProjection> projection;
  ASSERT_OK(builder.Build({input}, &projection));
  EXPECT_EQ(projection->trust, RouteTrustState::kPartiallyUntrusted);
  EXPECT_TRUE(projection->point_fast_path());
  ASSERT_NE(projection->dirty_buckets, nullptr);
  EXPECT_GT(projection->dirty_buckets->PopCount(), 0U);
}

TEST(RouteProjectionTest,
     FreshRebuildFromCleanEvidenceRestoresAvailableAndAuthority) {
  const auto present_hash =
      SlabHash(Slice(MakeSlabLookupKey(0, Slice("present"))), kSeed);
  const uint16_t present_fp = HandleFingerprint(present_hash.high64);
  const uint16_t present_aux = HandleAuxBits(present_hash.high64);
  RouteProjectionInput dirty_input;
  dirty_input.route = 0;
  dirty_input.file_number = 12;
  dirty_input.order = 0;
  dirty_input.capacity = 32;
  dirty_input.side_sections.push_back(
      PointSection(0, present_fp, present_aux, 2));
  dirty_input.side_sections.push_back(DirtySection(0, 0x2222, 3));

  FreshRouteProjectionBuilder builder(kSeed, BytewiseComparator());
  std::shared_ptr<const RouteProjection> dirty_projection;
  ASSERT_OK(builder.Build({dirty_input}, &dirty_projection));
  ASSERT_EQ(dirty_projection->trust, RouteTrustState::kPartiallyUntrusted);
  ASSERT_NE(dirty_projection->dirty_buckets, nullptr);

  // The poisoned source SST has left the live Version. Repair consumes only
  // the remaining clean side block and must publish a wholly trusted image:
  // dirty is a property of live evidence, never of the route.
  RouteProjectionInput clean_input;
  clean_input.route = 0;
  clean_input.file_number = 13;
  clean_input.order = 0;
  clean_input.capacity = 32;
  clean_input.side_sections.push_back(
      PointSection(0, present_fp, present_aux, 2));
  std::shared_ptr<const RouteProjection> rebuilt;
  ASSERT_OK(builder.Build({clean_input}, &rebuilt));
  ASSERT_NE(rebuilt, nullptr);
  EXPECT_EQ(rebuilt->trust, RouteTrustState::kAvailable);
  EXPECT_EQ(rebuilt->dirty_buckets, nullptr);
  ASSERT_NE(rebuilt->cuckoo, nullptr);

  const auto absent_hash =
      SlabHash(Slice(MakeSlabLookupKey(0, Slice("absent"))), kSeed);
  EXPECT_EQ(rebuilt->cuckoo->ProbeHandle(present_hash).kind,
            HandleProbe::Kind::kCandidate);
  EXPECT_EQ(rebuilt->cuckoo->ProbeHandle(absent_hash).kind,
            HandleProbe::Kind::kCleanMiss);
}

TEST(RouteProjectionTest, DirtyIdentityIsTierIndependentEvidence) {
  // A live dirty-identity record is evidence health, not a value derived from
  // the table geometry: rebuilding the same route at a larger tier still
  // re-derives the poisoned identity, at its new candidate pair. Nothing here
  // re-lays out a resident table.
  RouteProjectionInput input;
  input.route = 0;
  input.file_number = 77;
  input.order = 0;
  input.capacity = 8;
  input.side_sections.push_back(PointSection(0, 0x1111, 1, 2));
  input.side_sections.push_back(DirtySection(0, 0x2222, 3));
  FreshRouteProjectionBuilder fresh(kSeed, BytewiseComparator());
  std::shared_ptr<const RouteProjection> base;
  ASSERT_OK(fresh.Build({input}, &base));
  ASSERT_NE(base, nullptr);
  ASSERT_NE(base->dirty_buckets, nullptr);
  const uint64_t base_dirty = base->dirty_buckets->PopCount();
  EXPECT_GT(base_dirty, 0U);
  EXPECT_EQ(base->trust, RouteTrustState::kPartiallyUntrusted);

  RouteProjectionInput grown = input;
  grown.capacity = 16;
  std::shared_ptr<const RouteProjection> resized;
  ASSERT_OK(fresh.Build({grown}, &resized));
  ASSERT_NE(resized, nullptr);
  EXPECT_EQ(resized->capacity, 16U);
  ASSERT_NE(resized->dirty_buckets, nullptr);
  EXPECT_GT(resized->dirty_buckets->PopCount(), 0U);
  EXPECT_EQ(resized->trust, RouteTrustState::kPartiallyUntrusted);
}

TEST(RouteProjectionTest, DeltaCarriesDirtyEvidenceForward) {
  RouteProjectionInput base_input;
  base_input.route = 0;
  base_input.file_number = 70;
  base_input.order = 0;
  base_input.generation = 1;
  base_input.capacity = 16;
  base_input.side_sections.push_back(PointSection(0, 0x1111, 1, 2));
  FreshRouteProjectionBuilder fresh(kSeed, BytewiseComparator());
  std::shared_ptr<const RouteProjection> base;
  ASSERT_OK(fresh.Build({base_input}, &base));

  RouteProjectionInput dirty_input;
  dirty_input.route = 0;
  dirty_input.file_number = 71;
  dirty_input.order = 1;
  dirty_input.generation = 2;
  dirty_input.capacity = 16;
  dirty_input.side_sections.push_back(DirtySection(0, 0x2222, 3));
  DeltaRouteProjectionBuilder update(kSeed, BytewiseComparator(), base, 2);
  std::shared_ptr<const RouteProjection> partial;
  ASSERT_OK(update.Build({dirty_input}, &partial));
  ASSERT_NE(partial->dirty_buckets, nullptr);
  const uint64_t first_dirty = partial->dirty_buckets->PopCount();
  EXPECT_GT(first_dirty, 0U);
  EXPECT_EQ(partial->trust, RouteTrustState::kPartiallyUntrusted);
  EXPECT_TRUE(partial->point_fast_path());

  // A later delta adds evidence for another identity; the dirty pair set of
  // the base is carried forward and never reset, so the route can only widen
  // its fallback, never silently regain authority over a poisoned pair.
  RouteProjectionInput second = dirty_input;
  second.file_number = 72;
  second.order = 2;
  second.generation = 3;
  second.side_sections.clear();
  second.side_sections.push_back(DirtySection(0, 0x3333, 4));
  DeltaRouteProjectionBuilder update2(kSeed, BytewiseComparator(),
                                      partial, 3);
  std::shared_ptr<const RouteProjection> twice;
  ASSERT_OK(update2.Build({second}, &twice));
  EXPECT_EQ(twice->trust, RouteTrustState::kPartiallyUntrusted);
  ASSERT_NE(twice->dirty_buckets, nullptr);
  EXPECT_GE(twice->dirty_buckets->PopCount(), first_dirty);
}

TEST(RouteProjectionTest, DeltaDirtyEvidenceIsIdempotent) {
  RouteProjectionInput base_input;
  base_input.route = 0;
  base_input.file_number = 70;
  base_input.order = 0;
  base_input.capacity = 16;
  base_input.side_sections.push_back(PointSection(0, 0x1111, 1, 2));
  FreshRouteProjectionBuilder fresh(kSeed, BytewiseComparator());
  std::shared_ptr<const RouteProjection> base;
  ASSERT_OK(fresh.Build({base_input}, &base));

  RouteProjectionInput dirty = base_input;
  dirty.file_number = 71;
  dirty.order = 1;
  dirty.generation = 2;
  dirty.side_sections.clear();
  dirty.side_sections.push_back(DirtySection(0, 0x2222, 3));
  DeltaRouteProjectionBuilder first(kSeed, BytewiseComparator(), base, 2);
  std::shared_ptr<const RouteProjection> partial;
  ASSERT_OK(first.Build({dirty}, &partial));
  ASSERT_NE(partial->dirty_buckets, nullptr);
  const uint64_t dirty_bits = partial->dirty_buckets->PopCount();

  // Replaying the same physical evidence must not widen the poisoned pair
  // set; marking is a set union, not an accumulating history.
  RouteProjectionInput retry = dirty;
  retry.order = 2;
  retry.generation = 3;
  DeltaRouteProjectionBuilder second(kSeed, BytewiseComparator(), partial, 3);
  std::shared_ptr<const RouteProjection> retried;
  ASSERT_OK(second.Build({retry}, &retried));
  ASSERT_NE(retried->dirty_buckets, nullptr);
  EXPECT_EQ(retried->dirty_buckets->PopCount(), dirty_bits);
}

TEST(RouteProjectionTest, LiveLoaderReadsEachFileOnceAndFiltersRoutes) {
  int calls = 0;
  LiveSstSideBlocks loader([&](uint64_t file,
                              std::vector<RouteSideSection>* sections) {
    ++calls;
    sections->clear();
    sections->push_back(PointSection(4, 0x1000, 1,
                                     static_cast<Handle>(file)));
    sections->push_back(PointSection(9, 0x1001, 1,
                                     static_cast<Handle>(file + 1)));
    return Status::OK();
  });
  std::vector<RouteProjectionInput> inputs;
  ASSERT_OK(loader.LoadRoute(4, {{41, 7}, {42, 8}}, &inputs));
  EXPECT_EQ(calls, 2);
  ASSERT_EQ(inputs.size(), 2U);
  EXPECT_EQ(inputs[0].file_number, 41U);
  EXPECT_EQ(inputs[1].file_number, 42U);
  EXPECT_EQ(inputs[0].side_sections.size(), 1U);
  EXPECT_EQ(inputs[0].side_sections[0].route, 4U);
}

TEST(RouteProjectionTest, RepeatedIdentityKeepsNewestSelectedLocation) {
  // The same compact identity in two live SSTs is one identity with two
  // physical occurrences. Version/FIFO order is newest-first, so the newest
  // record is the sole resident representative and owns the locator.
  RouteProjectionInput newer;
  newer.route = 1;
  newer.file_number = 20;
  newer.order = 0;
  newer.capacity = 16;
  newer.side_sections.push_back(PointSection(1, 0x3456, 9, 4));
  newer.side_sections.push_back(RangeSection(1, "a", "b", 5));
  RouteProjectionInput older = newer;
  older.file_number = 19;
  older.order = 1;
  older.side_sections[0] = PointSection(1, 0x3456, 9, 3);

  FreshRouteProjectionBuilder builder(kSeed, BytewiseComparator());
  std::shared_ptr<const RouteProjection> projection;
  ASSERT_OK(builder.Build({newer, older}, &projection));
  ASSERT_NE(projection, nullptr);
  EXPECT_EQ(projection->trust, RouteTrustState::kAvailable);
  EXPECT_TRUE(projection->location_complete());
  // Exactly one entry for the identity, and it resolves to the newest file.
  EXPECT_EQ(projection->cuckoo->NumEntries(), 1U);
  EXPECT_EQ(projection->location->locator->Get(4).file_number, 20U);
  EXPECT_EQ(projection->location->locator->Get(4).state,
            HandleLocatorState::kFile);
}

TEST(RouteProjectionTest, RepeatedIdentityKeepsNewestRepresentative) {
  RouteProjectionInput newer;
  newer.route = 5;
  newer.file_number = 31;
  newer.order = 0;
  newer.capacity = 16;
  newer.side_sections.push_back(PointSection(5, 0x4567, 9, 4));
  RouteProjectionInput older = newer;
  older.file_number = 30;
  older.order = 1;
  older.side_sections[0] = PointSection(5, 0x4567, 9, 3);
  FreshRouteProjectionBuilder builder(kSeed, BytewiseComparator());
  std::shared_ptr<const RouteProjection> projection;
  ASSERT_OK(builder.Build({newer, older}, &projection));
  ASSERT_NE(projection, nullptr);
  EXPECT_EQ(projection->trust, RouteTrustState::kAvailable);
  EXPECT_TRUE(projection->point_fast_path());
  EXPECT_TRUE(projection->location_complete());
}

TEST(RouteProjectionTest, FreshRebuildAtNewTierPreservesEvidence) {
  // Capacity is committed metadata, not a reason to lose evidence: rebuilding
  // the same route at the next tier re-derives the whole suite from the same
  // live side evidence, so the handle, its file and its range fragment all
  // survive unchanged (docs "统一套件重建接口" step 3).
  RouteProjectionInput input;
  input.route = 2;
  input.file_number = 91;
  input.order = 0;
  input.generation = 4;
  input.capacity = 16;
  input.side_sections.push_back(PointSection(2, 0x2345, 8, 5));
  input.side_sections.push_back(RangeSection(2, "a", "z", 11));
  FreshRouteProjectionBuilder fresh(kSeed, BytewiseComparator());
  std::shared_ptr<const RouteProjection> base;
  ASSERT_OK(fresh.Build({input}, &base));
  ASSERT_EQ(base->capacity, 16U);

  RouteProjectionInput grown = input;
  grown.capacity = 32;
  grown.generation = 5;
  std::shared_ptr<const RouteProjection> resized;
  ASSERT_OK(fresh.Build({grown}, &resized));
  ASSERT_NE(resized, nullptr);
  EXPECT_EQ(resized->capacity, 32U);
  EXPECT_EQ(resized->generation, 5U);
  EXPECT_TRUE(resized->point_fast_path());
  ASSERT_TRUE(resized->location_complete());
  EXPECT_EQ(resized->location->locator->Get(5).file_number, 91U);
  EXPECT_EQ(resized->location->refs->Get(5), 1U);
  EXPECT_EQ(resized->range->CoveringSequence(
                Slice("m"), *BytewiseComparator(), 20),
            11U);
}

TEST(RouteProjectionTest, SameTagIdentitiesGetDisjointCandidatePairs) {
  struct Identity {
    uint16_t fingerprint;
    uint16_t aux;
    uint64_t base_low;
    uint64_t base_high;
    uint64_t grown_low;
    uint64_t grown_high;
  };
  // D-001': one fingerprint fixes the reflection pivot and the aux stream
  // selects the orbit, so two identities sharing a tag either collide in the
  // same orbit (a benign full-key collision class) or get disjoint candidate
  // pairs. The old cross-identity alias geometry - distinct aux sharing one
  // candidate pair with different representatives - no longer exists.
  const uint64_t base_capacity = 32768;
  const uint64_t grown_capacity = 65536;
  const uint64_t base_buckets =
      RouteHandleIndex(kSeed, base_capacity).bucket_count();
  const uint64_t grown_buckets =
      RouteHandleIndex(kSeed, grown_capacity).bucket_count();
  Identity first{};
  Identity second{};
  std::map<uint16_t, Identity> seen;
  for (uint64_t i = 0; i < 2000000 && second.fingerprint == 0; ++i) {
    const std::string key = "disjoint-witness-" + std::to_string(i);
    const SlabKeyHash hash =
        SlabHash(Slice(MakeSlabLookupKey(1, Slice(key))), kSeed);
    const uint16_t fp = HandleFingerprint(hash.high64);
    const uint16_t aux = HandleAuxBits(hash.high64);
    uint64_t low8 = 0;
    uint64_t high8 = 0;
    uint64_t low16 = 0;
    uint64_t high16 = 0;
    RouteHandleIndex::CandidateBucketsFor(base_buckets, fp, aux, &low8,
                                          &high8);
    RouteHandleIndex::CandidateBucketsFor(grown_buckets, fp, aux, &low16,
                                          &high16);
    if (high8 < low8) std::swap(low8, high8);
    if (high16 < low16) std::swap(low16, high16);
    const Identity current{fp, aux, low8, high8, low16, high16};
    auto prior = seen.find(fp);
    if (prior == seen.end()) {
      seen.emplace(fp, current);
      continue;
    }
    if (prior->second.aux == aux) continue;
    // Same tag, distinct aux: identical grown pairs are only an orbit
    // collision (same ordinal); otherwise the pairs must be disjoint.
    if (prior->second.grown_low == low16 &&
        prior->second.grown_high == high16) {
      continue;
    }
    EXPECT_NE(prior->second.grown_low, low16);
    EXPECT_NE(prior->second.grown_high, high16);
    EXPECT_NE(prior->second.grown_low, high16);
    EXPECT_NE(prior->second.grown_high, low16);
    if (prior->second.base_low == low8 &&
        prior->second.base_high == high8) {
      continue;
    }
    first = prior->second;
    second = current;
  }
  ASSERT_NE(second.fingerprint, 0);
  EXPECT_EQ(first.fingerprint, second.fingerprint);

  RouteProjectionInput input;
  input.route = 1;
  input.file_number = 101;
  input.order = 0;
  input.capacity = base_capacity;
  RouteSideSection points = PointSection(1, first.fingerprint, first.aux, 2);
  points.points.push_back(
      PointSection(1, second.fingerprint, second.aux, 3).points.front());
  input.side_sections.push_back(std::move(points));
  FreshRouteProjectionBuilder base_builder(kSeed, BytewiseComparator());
  std::shared_ptr<const RouteProjection> base;
  ASSERT_OK(base_builder.Build({input}, &base));
  ASSERT_TRUE(base->point_fast_path());
  EXPECT_EQ(base->cuckoo->NumEntries(), 2U);

  // A resize rebuilds from live side evidence at the new tier. Disjoint
  // candidate pairs let both identities stay resident: no collision side
  // table and no silent single-representative downgrade.
  FreshRouteProjectionBuilder fresh(kSeed, BytewiseComparator());
  input.capacity = grown_capacity;
  std::shared_ptr<const RouteProjection> rebuilt;
  ASSERT_OK(fresh.Build({input}, &rebuilt));
  ASSERT_NE(rebuilt, nullptr);
  EXPECT_TRUE(rebuilt->point_fast_path());
  EXPECT_EQ(rebuilt->trust, RouteTrustState::kAvailable);
  EXPECT_EQ(rebuilt->dirty_buckets, nullptr);
  EXPECT_EQ(rebuilt->cuckoo->NumEntries(), 2U);

  EXPECT_TRUE(rebuilt->location_complete());
  EXPECT_EQ(rebuilt->location->locator->Get(2).file_number, 101U);
  EXPECT_EQ(rebuilt->location->locator->Get(3).file_number, 101U);
  EXPECT_EQ(rebuilt->location->refs->Get(2), 1U);
  EXPECT_EQ(rebuilt->location->refs->Get(3), 1U);

  const SlabKeyHash first_hash{
      0, (static_cast<uint64_t>(first.fingerprint) << 48) | first.aux};
  const SlabKeyHash second_hash{
      0, (static_cast<uint64_t>(second.fingerprint) << 48) | second.aux};
  const HandleProbe first_probe = rebuilt->cuckoo->ProbeHandle(first_hash);
  const HandleProbe second_probe = rebuilt->cuckoo->ProbeHandle(second_hash);
  EXPECT_EQ(first_probe.kind, HandleProbe::Kind::kCandidate);
  EXPECT_EQ(second_probe.kind, HandleProbe::Kind::kCandidate);
  EXPECT_EQ(first_probe.handle, 2U);
  EXPECT_EQ(second_probe.handle, 3U);
}

TEST(RouteProjectionTest, FreshRebuildDropsHandlesAbsentFromLiveEvidence) {
  // A sink retires the handles whose files it consumed (locator retire plus
  // Cuckoo entry removal). Rebuilding the route from the remaining live side
  // evidence must therefore produce an image that simply never names those
  // handles: the retired set is never replayed and no per-key exit list is
  // needed (docs "统一套件重建接口" step 1 - collection reads only live
  // non-bottom point side blocks).
  RouteProjectionInput before;
  before.route = 2;
  before.file_number = 91;
  before.order = 0;
  before.generation = 4;
  before.capacity = 16;
  RouteSideSection points = PointSection(2, 0x2345, 8, 5);
  points.points.push_back(PointSection(2, 0x3456, 9, 6).points.front());
  before.side_sections.push_back(std::move(points));
  FreshRouteProjectionBuilder fresh(kSeed, BytewiseComparator());
  std::shared_ptr<const RouteProjection> base;
  ASSERT_OK(fresh.Build({before}, &base));
  ASSERT_TRUE(base->location_complete());
  EXPECT_EQ(base->location->locator->Get(5).file_number, 91U);
  EXPECT_EQ(base->location->locator->Get(6).file_number, 91U);

  // File 91 has been sinked away; the route's remaining live point evidence
  // names handle 6 only, in a newer file.
  RouteProjectionInput after;
  after.route = 2;
  after.file_number = 92;
  after.order = 0;
  after.generation = 5;
  after.capacity = 32;
  after.side_sections.push_back(PointSection(2, 0x3456, 9, 6));
  std::shared_ptr<const RouteProjection> rebuilt;
  ASSERT_OK(fresh.Build({after}, &rebuilt));
  ASSERT_NE(rebuilt, nullptr);
  EXPECT_TRUE(rebuilt->point_fast_path());
  EXPECT_EQ(rebuilt->location->locator->Get(5).state,
            HandleLocatorState::kInvalid);
  EXPECT_EQ(rebuilt->location->locator->Get(6).file_number, 92U);
  EXPECT_EQ(rebuilt->location->refs->Get(6), 1U);
}

TEST(RouteProjectionTest, DeltaKeepsRouteLocalEvidenceAndRemapsLocator) {
  RouteProjectionInput base_input;
  base_input.route = 4;
  base_input.file_number = 100;
  base_input.order = 0;
  base_input.generation = 1;
  base_input.capacity = 16;
  base_input.side_sections.push_back(PointSection(4, 0x4567, 2, 1));
  FreshRouteProjectionBuilder fresh(kSeed, BytewiseComparator());
  std::shared_ptr<const RouteProjection> base;
  ASSERT_OK(fresh.Build({base_input}, &base));

  RouteProjectionInput delta;
  delta.route = 4;
  delta.file_number = 101;
  delta.order = 1;
  delta.generation = 2;
  delta.capacity = 16;
  delta.side_sections.push_back(PointSection(4, 0x4567, 2, 2));
  delta.side_sections.push_back(RangeSection(4, "m", "z", 30));
  DeltaRouteProjectionBuilder updater(kSeed, BytewiseComparator(), base, 2);
  std::shared_ptr<const RouteProjection> next;
  ASSERT_OK(updater.Build({delta}, &next));
  ASSERT_TRUE(next->location_complete());
  EXPECT_EQ(next->location->locator->Get(2).file_number, 101U);
  EXPECT_EQ(next->location->refs->Get(2), 1U);
  EXPECT_EQ(next->generation, 2U);
  EXPECT_EQ(next->range->CoveringSequence(Slice("x"), *BytewiseComparator(),
                                          100),
            30U);
}

TEST(RouteProjectionTest, DeltaOverwriteKeepsCompactEvidenceBounded) {
  RouteProjectionInput input;
  input.route = 4;
  input.file_number = 100;
  input.order = 1;
  input.generation = 1;
  input.capacity = 16;
  input.side_sections.push_back(PointSection(4, 0x4567, 2, 1));
  FreshRouteProjectionBuilder fresh(kSeed, BytewiseComparator());
  std::shared_ptr<const RouteProjection> base;
  ASSERT_OK(fresh.Build({input}, &base));

  RouteProjectionInput delta = input;
  delta.file_number = 101;
  delta.order = 2;
  delta.generation = 2;
  delta.side_sections.clear();
  delta.side_sections.push_back(PointSection(4, 0x4567, 2, 2));
  DeltaRouteProjectionBuilder updater(kSeed, BytewiseComparator(), base, delta.generation);
  std::shared_ptr<const RouteProjection> next;
  ASSERT_OK(updater.Build({delta}, &next));
  EXPECT_TRUE(next->cuckoo != nullptr);
}

TEST(RouteProjectionTest, FreshRejectsMixedRouteInput) {
  RouteProjectionInput a;
  a.route = 1;
  a.file_number = 1;
  a.capacity = 8;
  a.side_sections.push_back(PointSection(1, 0x1111, 1, 1));
  RouteProjectionInput b = a;
  b.route = 2;
  b.file_number = 2;
  b.side_sections.clear();
  b.side_sections.push_back(PointSection(2, 0x2222, 2, 2));
  FreshRouteProjectionBuilder builder(kSeed, BytewiseComparator());
  std::shared_ptr<const RouteProjection> projection;
  EXPECT_TRUE(builder.Build({a, b}, &projection).IsInvalidArgument());
}

TEST(RouteProjectionTest, RangeEvidenceUsesNewestCoveringSequence) {
  RouteRangeEvidence evidence;
  evidence.fragments.push_back({RouteSideRangeShape::kInterior, "a", "z", 7});
  evidence.fragments.push_back({RouteSideRangeShape::kInterior, "m", "t", 12});
  EXPECT_EQ(evidence.CoveringSequence(Slice("b"), *BytewiseComparator(), 20),
            7U);
  EXPECT_EQ(evidence.CoveringSequence(Slice("n"), *BytewiseComparator(), 20),
            12U);
  EXPECT_EQ(evidence.CoveringSequence(Slice("n"), *BytewiseComparator(), 10),
            7U);
}

TEST(RouteProjectionTest, SideBlockChecksumRejectsCorruption) {
  std::vector<RouteSideSection> sections;
  sections.push_back(PointSection(0, 0x3333, 4, 7));
  std::string encoded;
  ASSERT_OK(EncodeRouteSideBlock(sections, 1, 901, *BytewiseComparator(),
                                 &encoded));
  ASSERT_GT(encoded.size(), 8U);
  encoded[encoded.size() - 1] ^= 0x01;
  std::vector<RouteSideSection> decoded;
  EXPECT_TRUE(DecodeRouteSideBlock(Slice(encoded), 1, 901,
                                   *BytewiseComparator(), &decoded)
                  .IsCorruption());
}

TEST(RouteProjectionTest, FreshEmptyInputPublishesEmptyEvidence) {
  FreshRouteProjectionBuilder builder(kSeed, BytewiseComparator());
  std::shared_ptr<const RouteProjection> projection;
  ASSERT_OK(builder.Build({}, &projection));
  ASSERT_NE(projection, nullptr);
  EXPECT_TRUE(projection->range_complete());
  EXPECT_TRUE(projection->location_complete());
  EXPECT_TRUE(projection->point_fast_path());
}

TEST(RouteProjectionTest, LiveSideBlockLoaderFiltersRouteAndPreservesOrder) {
  std::vector<uint64_t> loaded;
  LiveSstSideBlocks source([&](uint64_t file,
                               std::vector<RouteSideSection>* sections) {
    loaded.push_back(file);
    sections->clear();
    sections->push_back(PointSection(file == 10 ? 2 : 3, 0x3456, 1,
                                     static_cast<Handle>(file - 9)));
    return Status::OK();
  });
  std::vector<RouteProjectionInput> inputs;
  ASSERT_OK(source.LoadRoute(2, {{10, 4}, {11, 5}}, &inputs));
  ASSERT_EQ(loaded.size(), 2U);
  ASSERT_EQ(inputs.size(), 1U);
  EXPECT_EQ(inputs.front().file_number, 10U);
  EXPECT_EQ(inputs.front().order, 0U);
  EXPECT_EQ(inputs.front().generation, 4U);
  EXPECT_EQ(inputs.front().side_sections.front().route, 2U);
}

TEST(RouteProjectionTest, LiveSideBlockLoaderRejectsMissingFileOrDecodeError) {
  LiveSstSideBlocks bad([](uint64_t file,
                           std::vector<RouteSideSection>* sections) {
    if (file == 0) return Status::OK();
    (void)sections;
    return Status::Corruption("bad side block");
  });
  std::vector<RouteProjectionInput> inputs;
  EXPECT_TRUE(bad.LoadRoute(0, {{0, 1}}, &inputs).IsInvalidArgument());
  EXPECT_TRUE(bad.LoadRoute(0, {{9, 1}}, &inputs).IsCorruption());
}

// ---- canonical recency order (docs "FIFO 顺序") --------------------------

TEST(RouteProjectionTest, RecencyIsStageDepthFirstThenEpochNumber) {
  // A scatter output carries *older* data under a freshly reserved epoch
  // number, so epoch number alone is not recency. Stage depth is the primary
  // fact: a shallower stage slot is always newer than a deeper one.
  SstRef shallow;
  shallow.logical_level = 0;
  shallow.epoch_number = 10;
  shallow.file_number = 500;
  SstRef scattered;
  scattered.logical_level = 1;
  scattered.epoch_number = 99;  // freshly reserved by the scatter
  scattered.file_number = 501;
  EXPECT_TRUE(EpochFileNewerThan(shallow, scattered));
  EXPECT_FALSE(EpochFileNewerThan(scattered, shallow));

  // Inside one stage, epoch number is the order; file number only breaks a
  // tie so the order stays total and deterministic.
  SstRef newer;
  newer.logical_level = 1;
  newer.epoch_number = 100;
  newer.file_number = 7;
  EXPECT_TRUE(EpochFileNewerThan(newer, scattered));
  SstRef tied = scattered;
  tied.epoch_number = newer.epoch_number;
  tied.file_number = 600;
  EXPECT_TRUE(EpochFileNewerThan(tied, newer));
  EXPECT_FALSE(EpochFileNewerThan(newer, tied));
}

// ---- the invariant: every live point record is either resident or dirty --

TEST(RouteProjectionTest, EveryLivePointRecordProbesOrMarksItsPair) {
  // The removal of the collision table rests on exactly one invariant: for
  // every live non-bottom point record of a route, a probe either lands on
  // that record's candidate entry, or the record's candidate pair is marked
  // dirty - in which case Get takes the route-local fallback and can never
  // conclude an authoritative miss. Nothing may fall in between.
  const uint64_t route = 3;
  const char* const names[] = {"alpha", "beta"};
  std::pair<uint16_t, uint16_t> identities[2];
  for (int i = 0; i < 2; ++i) {
    const auto hash =
        SlabHash(Slice(MakeSlabLookupKey(0, Slice(names[i]))), kSeed);
    identities[i] = std::make_pair(HandleFingerprint(hash.high64),
                                   HandleAuxBits(hash.high64));
  }

  RouteProjectionInput input;
  input.route = route;
  input.file_number = 77;
  input.order = 0;
  input.capacity = 32;
  RouteSideSection points;
  points.route = route;
  points.kind = kRouteSidePoint5B;
  points.complete = true;
  for (int i = 0; i < 2; ++i) {
    points.points.push_back(RouteSidePointRecord{
        identities[i].first, EncodeHandleCode(static_cast<Handle>(4 + i)),
        identities[i].second});
  }
  input.side_sections.push_back(std::move(points));
  // One identity whose entry could not be placed in the candidate tier is
  // published as dirty evidence for its own pair.
  input.side_sections.push_back(DirtySection(route, 0x7abc, 0x0123));

  FreshRouteProjectionBuilder builder(kSeed, BytewiseComparator());
  std::shared_ptr<const RouteProjection> projection;
  ASSERT_OK(builder.Build({input}, &projection));
  ASSERT_NE(projection, nullptr);
  ASSERT_NE(projection->cuckoo, nullptr);
  const uint64_t buckets = projection->cuckoo->bucket_count();

  for (int i = 0; i < 2; ++i) {
    const auto hash =
        SlabHash(Slice(MakeSlabLookupKey(0, Slice(names[i]))), kSeed);
    const HandleProbe probe = projection->cuckoo->ProbeHandle(hash);
    if (probe.kind == HandleProbe::Kind::kCandidate ||
        probe.kind == HandleProbe::Kind::kExactHit) {
      ASSERT_NE(probe.handle, kHandleNull);
      ASSERT_NE(projection->location, nullptr);
      EXPECT_EQ(projection->location->locator->Get(probe.handle).state,
                HandleLocatorState::kFile);
      continue;
    }
    // A miss is only legitimate for a resident record when its pair is dirty.
    uint64_t b1 = 0;
    uint64_t b2 = 0;
    RouteHandleIndex::CandidateBucketsFor(buckets, identities[i].first,
                                          identities[i].second, &b1, &b2);
    ASSERT_NE(projection->dirty_buckets, nullptr);
    EXPECT_TRUE(projection->dirty_buckets->Test(b1) ||
                projection->dirty_buckets->Test(b2));
  }

  // The published dirty identity is exactly the "probe unanswered, pair
  // marked" case: a clean miss whose pair is dirty, so Get falls back.
  uint64_t d1 = 0;
  uint64_t d2 = 0;
  RouteHandleIndex::CandidateBucketsFor(buckets, 0x7abc, 0x0123, &d1, &d2);
  ASSERT_NE(projection->dirty_buckets, nullptr);
  EXPECT_TRUE(projection->dirty_buckets->Test(d1) ||
              projection->dirty_buckets->Test(d2));
  EXPECT_EQ(projection->trust, RouteTrustState::kPartiallyUntrusted);
}


// A range tombstone whose clipped coverage reaches the open-ended last route
// must produce a fragment for that route. Regression: the "route entirely
// before the tombstone" / "route entirely after the tombstone" guards were
// keyed on the wrong KeyRange bound flags, so the last route (no upper bound,
// empty largest_exclusive placeholder) compared as "before" and was dropped
// from the side block. After reopen its tombstone was invisible and covered
// keys read back.
TEST(RouteRangeSplitTest, OpenEndedLastRouteIsNeverSkipped) {
  EpochSlabOptions options;
  options.path_assignment_mode = PathAssignmentMode::kOrderedPrefix;
  options.fanout = 4;
  options.non_bottom_stages = 2;
  options.route_router = std::make_shared<const FullKeyRouteRouter>();
  PartitionMap map;
  ASSERT_OK(PartitionMap::Create(options, &map));
  ASSERT_EQ(map.BottomRangeCount(), 4U);
  SideBlockRegistryDeps deps;
  deps.partition_map = &map;
  deps.user_comparator = BytewiseComparator();
  EpochSideBlockRegistry registry(deps);

  // Whole-space tombstone [0x00, 0xff): every route gets a fragment. Route 0
  // has no lower bound (suffix), route 3 has no upper bound (prefix), and the
  // middle routes are fully covered.
  std::vector<RouteSideRangeRecord> fragments;
  ASSERT_OK(registry.SplitRange(0, Slice("\x00", 1), Slice("\xff", 1), 7,
                                &fragments));
  ASSERT_EQ(fragments.size(), 4U);
  for (uint64_t r = 0; r < fragments.size(); ++r) {
    EXPECT_EQ(fragments[r].route, r);
    EXPECT_EQ(fragments[r].sequence, 7U);
  }
  EXPECT_EQ(fragments[0].shape, RouteSideRangeShape::kSuffix);
  EXPECT_EQ(fragments[0].start, std::string("\x00", 1));
  EXPECT_TRUE(fragments[0].end.empty());
  EXPECT_EQ(fragments[1].shape, RouteSideRangeShape::kFullRoute);
  EXPECT_EQ(fragments[2].shape, RouteSideRangeShape::kFullRoute);
  EXPECT_EQ(fragments[3].shape, RouteSideRangeShape::kPrefix);
  EXPECT_TRUE(fragments[3].start.empty());
  EXPECT_EQ(fragments[3].end, std::string("\xff", 1));

  // A tombstone entirely inside the open-ended last route still emits exactly
  // that route, clipped on the left.
  fragments.clear();
  ASSERT_OK(registry.SplitRange(0, Slice("\xd0", 1), Slice("\xe0", 1), 8,
                                &fragments));
  ASSERT_EQ(fragments.size(), 1U);
  EXPECT_EQ(fragments[0].route, 3U);
  EXPECT_EQ(fragments[0].shape, RouteSideRangeShape::kInterior);
  EXPECT_EQ(fragments[0].start, std::string("\xd0", 1));
  EXPECT_EQ(fragments[0].end, std::string("\xe0", 1));

  // A tombstone ending exactly on a split boundary must not leak into the
  // next route (end is exclusive).
  fragments.clear();
  ASSERT_OK(registry.SplitRange(0, Slice("\x00", 1), Slice("\x40", 1), 9,
                                &fragments));
  ASSERT_EQ(fragments.size(), 1U);
  EXPECT_EQ(fragments[0].route, 0U);
  EXPECT_EQ(fragments[0].shape, RouteSideRangeShape::kSuffix);

  // A tombstone starting exactly on a split boundary belongs to the route on
  // the right of it.
  fragments.clear();
  ASSERT_OK(registry.SplitRange(0, Slice("\x40", 1), Slice("\x50", 1), 10,
                                &fragments));
  ASSERT_EQ(fragments.size(), 1U);
  EXPECT_EQ(fragments[0].route, 1U);
  EXPECT_EQ(fragments[0].shape, RouteSideRangeShape::kPrefix);

  // A tombstone touching only the first route (no lower bound) and not
  // reaching its upper bound is an interior fragment.
  fragments.clear();
  ASSERT_OK(registry.SplitRange(0, Slice("", 0), Slice("\x20", 1), 11,
                                &fragments));
  ASSERT_EQ(fragments.size(), 1U);
  EXPECT_EQ(fragments[0].route, 0U);
  EXPECT_EQ(fragments[0].shape, RouteSideRangeShape::kInterior);
  EXPECT_TRUE(fragments[0].start.empty());
  EXPECT_EQ(fragments[0].end, std::string("\x20", 1));
}

}  // namespace
}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
