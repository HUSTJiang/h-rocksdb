// KSE unit driver (docs/physical_sst_compaction_design.md).
//
// Standalone CHECK-based driver mirroring the gtest suites for use in
// optimized builds: algebra golden cases, the flush/scatter/sink locate
// invariant simulation, manifest record roundtrips, and the route state
// state (Cuckoo/Journal/tombstones) and Manifest replay.
//
//   epoch_unit_driver [seed]

#include <cstdio>
#include <cstdlib>
#include <map>
#include <memory>
#include <random>
#include <set>
#include <string>
#include <vector>

#include "db/epoch/epoch_algebra.h"
#include "db/epoch/epoch_manifest_records.h"
#include "db/epoch/epoch_partition_index.h"
#include "rocksdb/env.h"
#include "table/epoch_slab/route_state_manager.h"

using namespace ROCKSDB_NAMESPACE;         // NOLINT
using namespace ROCKSDB_NAMESPACE::epoch;  // NOLINT

namespace {
int g_checks = 0;
int g_failed = 0;

#define CHECK(cond)                                                   \
  do {                                                                \
    ++g_checks;                                                       \
    if (!(cond)) {                                                    \
      ++g_failed;                                                     \
      fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond); \
      if (g_failed > 10) exit(1);                                     \
    }                                                                 \
  } while (0)

void TestAlgebra() {
  Status s = ValidateFanoutConfig(4, 3);
  CHECK(s.ok());
  CHECK(ValidateFanoutConfig(1, 2).IsInvalidArgument());
  CHECK(ValidateFanoutConfig(4, 0).IsInvalidArgument());
  CHECK(ValidateFanoutConfig(4, 8).IsInvalidArgument());
  uint64_t out = 0;
  CHECK(CheckedPow(4, 3, &out).ok() && out == 64);

  const uint64_t counts[3] = {2, 5, 3};
  CHECK(ComputeEAdj(counts, 3, 4, 0) == 70);
  const uint64_t partitions[3] = {2, 9, 37};
  const KeyLocation loc =
      LocateByDelta(KseDelta(70, 50), counts, partitions, 3, 4);
  CHECK(loc.level == 1 && loc.partition == 9 && loc.position == 0);
  const KeyLocation bottom = LocateByDelta(500, counts, partitions, 3, 4);
  CHECK(bottom.level == 3);
  // Wraparound decode: delta stays exact across the mod-window arithmetic.
  for (uint64_t base = 65500; base < 65540; base++) {
    const uint64_t e_adj = base + 40;
    const KSE kse = static_cast<KSE>(base & 0xffff);
    CHECK(KseDelta(e_adj, kse) == 40);
  }
  fprintf(stderr, "  algebra done\n");
}

struct SimSst {
  std::set<uint64_t> keys;
};

void TestSimulation(uint32_t f, uint32_t H, int ops, uint64_t seed) {
  uint64_t routes = 1;
  for (uint32_t i = 0; i < H; i++) routes *= f;
  auto snap = std::make_shared<EpochSnapshot>(f, H, routes);
  std::vector<uint64_t> shifts(routes, 0);
  std::map<uint64_t, SimSst> files;
  std::map<uint64_t, uint64_t> latest;
  std::set<uint64_t> retired;
  std::map<uint64_t, KSE> kses;
  uint64_t next_file = 1;

  auto flush = [&](uint64_t key) {
    const uint64_t route = key % routes;
    const KSE kse =
        static_cast<KSE>(snap->ComputeEAdjForRoute(route) & (kKseWindow - 1));
    const uint64_t fn = next_file++;
    files[fn].keys.insert(key);
    latest[key] = fn;
    kses[key] = kse;
    retired.erase(key);
    SstRef ref;
    ref.file_number = fn;
    snap->AppendSst(0, snap->PathPartition(route, 0), ref);
  };
  auto verify = [&]() {
    for (const auto& item : latest) {
      const uint64_t key = item.first;
      const uint64_t route = key % routes;
      std::vector<uint64_t> counts(H);
      snap->CountsAlongPath(route, counts.data());
      const uint64_t e_adj = ComputeEAdj(counts.data(), H, f, shifts[route]);
      const uint64_t delta = KseDelta(e_adj, kses[key]);
      CHECK(delta > 0 && delta < kKseWindow);
      if (retired.count(key) != 0) {
        bool found = false;
        for (const auto& ref : snap->BottomFiles(route)) {
          if (ref.file_number == item.second) found = true;
        }
        CHECK(found);
        continue;
      }
      const KeyLocation loc = snap->LocateKse(route, kses[key]);
      CHECK(loc.level < H);
      if (loc.level >= H) continue;
      const SstRef* ref = snap->SstAt(loc.level, loc.partition, loc.position);
      CHECK(ref != nullptr && ref->file_number == item.second);
    }
  };
  auto compact_all = [&]() {
    for (;;) {
      ScatterPlan sc = PickScatter(*snap);
      if (!sc.inputs.empty()) {
        const uint32_t child_level = sc.level + 1;
        std::map<uint64_t, std::vector<uint64_t>> by_child;
        std::vector<uint64_t> numbers;
        for (const auto& ref : sc.inputs) {
          numbers.push_back(ref.file_number);
          if (ref.file_number == 0) continue;
          for (uint64_t key : files[ref.file_number].keys) {
            by_child[snap->PathPartition(key % routes, child_level)].push_back(
                key);
          }
        }

        CHECK(snap->RemoveOldestSsts(sc.level, sc.partition, numbers));
        // Every child receives one logical slot, including an empty slot.
        // This mirrors production scatter and keeps KSE positions stable
        // when a child receives no key from this closure.
        const uint64_t child_first = sc.partition * snap->fanout();
        for (uint64_t child = child_first; child < child_first + snap->fanout();
             ++child) {
          auto item = by_child.find(child);
          if (item == by_child.end()) {
            snap->AppendEmptySlot(child_level, child);
            continue;
          }
          const uint64_t fn = next_file++;
          for (uint64_t key : item->second) {
            files[fn].keys.insert(key);
            for (const auto& input : sc.inputs) {
              if (input.file_number != 0 && latest[key] == input.file_number) {
                latest[key] = fn;
                break;
              }
            }
          }
          SstRef ref;
          ref.file_number = fn;
          snap->AppendSst(child_level, child, ref);
        }
        for (const auto& ref : sc.inputs) {
          if (ref.file_number != 0) files.erase(ref.file_number);
        }
        continue;
      }
      SinkPlan sk = PickSink(*snap, true);
      if (!sk.inputs.empty()) {
        const uint64_t route = sk.route;
        std::vector<uint64_t> input_numbers;
        SimSst out;
        bool any = false;
        const uint64_t output_file = next_file;
        auto consume = [&](uint64_t file_number) {
          if (file_number == 0) return;
          for (uint64_t key : files[file_number].keys) {
            out.keys.insert(key);
            if (latest[key] == file_number) {
              latest[key] = output_file;
              retired.insert(key);
            }
            any = true;
          }
          files.erase(file_number);
        };
        for (const auto& ref : sk.inputs) {
          input_numbers.push_back(ref.file_number);
          consume(ref.file_number);
        }
        for (const auto& ref : snap->BottomFiles(route)) {
          consume(ref.file_number);
        }
        CHECK(snap->RemoveOldestSsts(H - 1, route, input_numbers));
        std::vector<SstRef> bottom;
        if (any) {
          SstRef ref;
          ref.file_number = next_file++;
          bottom.push_back(ref);
          files[ref.file_number] = std::move(out);
        }
        snap->SetBottom(route, std::move(bottom));
        uint64_t delta = static_cast<uint64_t>(sk.inputs.size());
        for (uint32_t i = 1; i < H; i++) delta *= f;
        shifts[route] += delta;
        auto st = std::make_shared<RouteState>();
        st->keys = std::make_shared<const std::vector<RouteKeyEntry>>();
        st->cuckoo = std::make_shared<RouteLatestIndex>(0, 0);
        st->tombstones = std::make_shared<const std::vector<RouteTombstone>>();
        st->sink_shift = shifts[route];
        snap->SetRouteState(route, st);
        continue;
      }
      break;
    }
  };

  std::mt19937_64 rng(seed);
  for (int op = 0; op < ops; op++) {
    flush(rng() % routes);
    if (op % 23 == 0) {
      compact_all();
      verify();
    }
  }
  compact_all();
  verify();
  fprintf(stderr, "  simulation f=%u H=%d done (checks so far %d)\n", f, H,
          g_checks);
}

void TestManifestRecords() {
  std::vector<EpochManifestRecord> records;
  EpochManifestRecord rec;
  rec.kind = ManifestRecordKind::kConfig;
  rec.record_seq = 1;
  CHECK(PartitionMap::Create(EpochSlabOptions(), &rec.config.map).ok());
  records.push_back(rec);
  rec = EpochManifestRecord();
  rec.kind = ManifestRecordKind::kPartitionFiles;
  rec.record_seq = 2;
  rec.partition_files.level = 0;
  rec.partition_files.partition = 3;
  rec.partition_files.add = true;
  SstRef ref;
  ref.file_number = 77;
  ref.file_size = 1234;
  ref.smallest_internal_key = "k\x00\x01\x02";
  ref.largest_internal_key = "k\xff";
  rec.partition_files.files.push_back(ref);
  records.push_back(rec);
  rec = EpochManifestRecord();
  rec.kind = ManifestRecordKind::kRouteDelta;
  rec.record_seq = 3;
  rec.route_delta.route = 9;
  rec.route_delta.sink_shift_delta = 48;
  rec.route_delta.inserts.push_back(RouteKeyEntry{"key-a", 17});
  rec.route_delta.deletes.push_back("key-b");
  rec.route_delta.tombstones.push_back(RouteTombstone{"a", "z", 99});
  records.push_back(rec);

  std::string blob;
  EncodeRecords(records, &blob);
  std::vector<EpochManifestRecord> decoded;
  CHECK(DecodeRecords(blob, &decoded).ok());
  CHECK(decoded.size() == 3);
  CHECK(decoded[0].kind == ManifestRecordKind::kConfig);
  CHECK(decoded[0].config.map.BottomRangeCount() ==
        records[0].config.map.BottomRangeCount());
  CHECK(decoded[1].partition_files.files.size() == 1);
  CHECK(decoded[1].partition_files.files[0].file_number == 77);
  CHECK(decoded[1].partition_files.files[0].smallest_internal_key ==
        "k\x00\x01\x02");
  CHECK(decoded[2].route_delta.sink_shift_delta == 48);
  CHECK(decoded[2].route_delta.inserts.size() == 1);
  CHECK(decoded[2].route_delta.inserts[0].key == "key-a");
  CHECK(decoded[2].route_delta.inserts[0].kse == 17);
  CHECK(decoded[2].route_delta.deletes.size() == 1);
  CHECK(decoded[2].route_delta.deletes[0] == "key-b");
  CHECK(decoded[2].route_delta.tombstones.size() == 1);
  CHECK(decoded[2].route_delta.tombstones[0].seqno == 99);

  rec = EpochManifestRecord();
  rec.kind = ManifestRecordKind::kRouteDelta;
  rec.record_seq = 4;
  rec.route_delta.route = 9;
  rec.route_delta.sink_shift_delta = 16;
  rec.route_delta.inserts.push_back(RouteKeyEntry{"key-a", 23});
  rec.route_delta.inserts.push_back(RouteKeyEntry{"key-b", 24});
  rec.route_delta.deletes.push_back("key-b");
  rec.route_delta.tombstones.push_back(RouteTombstone{"b", "c", 101});
  decoded.push_back(rec);

  rec = EpochManifestRecord();
  rec.kind = ManifestRecordKind::kPartitionFiles;
  rec.record_seq = 5;
  rec.partition_files.level = 0;
  rec.partition_files.partition = 3;
  rec.partition_files.add = false;
  rec.partition_files.files.push_back(ref);
  decoded.push_back(rec);

  ref.file_number = 88;
  rec = EpochManifestRecord();
  rec.kind = ManifestRecordKind::kPartitionFiles;
  rec.record_seq = 6;
  rec.partition_files.level = 0;
  rec.partition_files.partition = 3;
  rec.partition_files.add = true;
  rec.partition_files.files.push_back(ref);
  decoded.push_back(rec);

  std::vector<EpochManifestRecord> snapshot;
  CHECK(BuildManifestSnapshot(decoded, &snapshot).ok());
  CHECK(snapshot.size() == 3);
  CHECK(snapshot[0].kind == ManifestRecordKind::kConfig);
  CHECK(snapshot[0].record_seq == 6);
  CHECK(snapshot[1].kind == ManifestRecordKind::kPartitionFiles);
  CHECK(snapshot[1].partition_files.files.size() == 1);
  CHECK(snapshot[1].partition_files.files[0].file_number == 88);
  CHECK(snapshot[2].kind == ManifestRecordKind::kRouteDelta);
  CHECK(snapshot[2].route_delta.sink_shift_delta == 64);
  CHECK(snapshot[2].route_delta.inserts.size() == 1);
  CHECK(snapshot[2].route_delta.inserts[0].key == "key-a");
  CHECK(snapshot[2].route_delta.inserts[0].kse == 23);
  CHECK(snapshot[2].route_delta.deletes.empty());
  CHECK(snapshot[2].route_delta.tombstones.size() == 2);
  fprintf(stderr, "  manifest records done\n");
}

void TestRouteStateStore() {
  RouteStateManager mgr(0xabcdef);

  std::shared_ptr<const RouteState> state;
  std::vector<RouteKeyEntry> inserts;
  for (uint64_t i = 0; i < 2000; i++) {
    inserts.push_back(
        RouteKeyEntry{MakeSlabLookupKey(0, "key" + std::to_string(i)),
                      static_cast<KSE>((i * 31) & 0xffff)});
  }
  CHECK(RouteStateManager::ApplyFlush(nullptr, inserts, {}, 0xabcdef, &state)
            .ok());
  CHECK(state->cuckoo->NumEntries() == 2000);
  std::vector<std::string> doomed;
  for (uint64_t i = 0; i < 2000; i += 3) {
    doomed.push_back(MakeSlabLookupKey(0, "key" + std::to_string(i)));
  }
  CHECK(RouteStateManager::ApplySink(state.get(), doomed, 96, 0xabcdef, &state)
            .ok());
  CHECK(state->sink_shift == 96);
  const std::vector<RouteTombstone> tombstones = {
      RouteTombstone{"key10", "key20", 777}};
  CHECK(RouteStateManager::ApplyFlush(state.get(), {}, tombstones, 0xabcdef,
                                      &state)
            .ok());

  // Manifest-only recovery deterministically reapplies the same route deltas.
  std::shared_ptr<const RouteState> recovered;
  CHECK(RouteStateManager::ApplyFlush(nullptr, inserts, {}, 0xabcdef,
                                      &recovered)
            .ok());
  CHECK(RouteStateManager::ApplySink(recovered.get(), doomed, 96, 0xabcdef,
                                     &recovered)
            .ok());
  CHECK(RouteStateManager::ApplyFlush(recovered.get(), {}, tombstones,
                                      0xabcdef, &recovered)
            .ok());
  CHECK(recovered != nullptr);
  CHECK(recovered->sink_shift == 96);
  CHECK(recovered->tombstones->size() == 1);
  CHECK(recovered->cuckoo->NumEntries() == state->cuckoo->NumEntries());
  for (uint64_t i = 0; i < 2000; i++) {
    const std::string key = MakeSlabLookupKey(0, "key" + std::to_string(i));
    const SlabKeyHash hash = SlabHash(key, mgr.hash_seed());
    const auto want = state->cuckoo->Lookup(key, hash);
    const auto got = recovered->cuckoo->Lookup(key, hash);
    CHECK(want.found == got.found && want.kse == got.kse);
  }
  fprintf(stderr, "  route state manifest replay done\n");
}

}  // namespace

int main(int argc, char** argv) {
  const uint64_t seed = argc > 1 ? strtoull(argv[1], nullptr, 10) : 1;
  (void)seed;
  TestAlgebra();
  TestManifestRecords();
  TestRouteStateStore();
  TestSimulation(4, 1, 200, seed);
  TestSimulation(4, 2, 400, seed + 1);
  TestSimulation(2, 4, 600, seed + 2);
  TestSimulation(3, 3, 400, seed + 3);
  fprintf(stderr, "%s: %d checks, %d failures\n",
          g_failed == 0 ? "PASS" : "FAIL", g_checks, g_failed);
  return g_failed == 0 ? 0 : 1;
}
