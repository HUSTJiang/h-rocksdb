// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//
// DB-level differential correctness driver for the KSE LSM
// (docs/physical_sst_compaction_design.md).
//
// Runs identical random operation streams against:
//   (A) a KSE epoch DB (engine on, optional full-L0 oracle double-read),
//   (B) a plain RocksDB reference DB,
//   (C) an in-memory latest-value model,
// and after every batch verifies:
//   * point reads (every live model key + sampled absent keys),
//   * full forward, reverse and Seek/SeekForPrev iteration against the model,
//   * snapshot agreement between (A) and (B) for concurrent snapshots,
//   * multi-cycle flush streams that force scatter compactions, mandatory
//     and background sinks (KSE sink shifts), tombstone coverage and
//     restart recovery.
//
//   epoch_diff_driver [seed] [batches] [ops_per_batch]
//   env: EPOCH_DIFF_STAGES (H, default 2), EPOCH_PATH_MODE (ordered|hash),
//        EPOCH_DIFF_SNAPSHOTS (concurrent snapshot count), EPOCH_DIFF_RESTART
//        (restart mid-stream), EPOCH_DIFF_ORACLE=0 to disable double-read.

#include <cstdio>
#include <cstdlib>
#include <map>
#include <memory>
#include <random>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "db/db_impl/db_impl.h"
#include "db/epoch/epoch_engine.h"
#include "db/epoch/epoch_types.h"
#include "rocksdb/cache.h"
#include "rocksdb/db.h"
#include "rocksdb/options.h"
#include "rocksdb/snapshot.h"
#include "rocksdb/write_batch.h"
#include "table/epoch_slab/slab_types.h"

using namespace ROCKSDB_NAMESPACE;  // NOLINT

namespace {

constexpr uint32_t kFanout = 4;
constexpr uint32_t kStages = 2;
constexpr int kKeySpace = 2000;

int g_failed = 0;
long g_checks = 0;

uint32_t TestStages() {
  const char* value = std::getenv("EPOCH_DIFF_STAGES");
  if (value == nullptr || *value == '\0') return kStages;
  return static_cast<uint32_t>(std::strtoul(value, nullptr, 10));
}

int SnapshotCount() {
  const char* value = std::getenv("EPOCH_DIFF_SNAPSHOTS");
  if (value == nullptr || *value == '\0') return 2;
  return atoi(value);
}

bool RestartEnabled() {
  const char* value = std::getenv("EPOCH_DIFF_RESTART");
  return value != nullptr && std::string(value) == "1";
}

bool OracleEnabled() {
  const char* value = std::getenv("EPOCH_DIFF_ORACLE");
  return value == nullptr || std::string(value) != "0";
}

#define CHECK(cond)                                                   \
  do {                                                                \
    ++g_checks;                                                       \
    if (!(cond)) {                                                    \
      ++g_failed;                                                     \
      fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond); \
    }                                                                 \
  } while (0)

std::string KeyName(int i) {
  char buf[32];
  snprintf(buf, sizeof(buf), "key%06d", i);
  return buf;
}

std::string ValName(uint64_t v) { return "v" + std::to_string(v); }

struct Model {
  // latest value per key; absent = deleted/never written.
  std::map<std::string, std::string> kv;

  void Put(const std::string& k, const std::string& v) { kv[k] = v; }
  void Delete(const std::string& k) { kv.erase(k); }
  void DeleteRange(const std::string& lo, const std::string& hi) {
    auto it = kv.lower_bound(lo);
    while (it != kv.end() && it->first < hi) {
      it = kv.erase(it);
    }
  }
};

void FillOptions(Options* o, bool epoch, const std::string& /*path*/) {
  o->create_if_missing = true;
  o->disable_auto_compactions = true;  // the KSE engine replaces compaction
  o->level0_slowdown_writes_trigger = 1 << 20;
  o->level0_stop_writes_trigger = 1 << 24;
  o->level0_file_num_compaction_trigger = 1 << 24;
  o->write_buffer_size = 1 << 20;  // irrelevant: explicit flushes
  o->IncreaseParallelism();
  if (const char* bytes = getenv("EPOCH_DIFF_MAX_MANIFEST_BYTES");
      bytes != nullptr && *bytes != '\0') {
    o->max_manifest_file_size = strtoull(bytes, nullptr, 10);
  }
  if (epoch) {
    o->epoch_slab_options.enable_epoch_system = true;
    o->epoch_slab_options.enable_epoch_slab = true;
    o->epoch_slab_options.fanout = kFanout;
    o->epoch_slab_options.non_bottom_stages = TestStages();
    o->epoch_slab_options.verify_against_full_l0_oracle = OracleEnabled();
    if (const char* disable = getenv("EPOCH_DIFF_DISABLE_BACKGROUND_SINK");
        disable != nullptr && std::string(disable) == "1") {
      o->epoch_slab_options.disable_background_sink_for_testing = true;
    }
    if (const char* mode = getenv("EPOCH_PATH_MODE");
        mode != nullptr && std::string(mode) == "hash") {
      o->epoch_slab_options.path_assignment_mode = PathAssignmentMode::kHash;
    }
    if (const char* slab = getenv("EPOCH_SLAB_OFF");
        slab != nullptr && std::string(slab) == "1") {
      o->epoch_slab_options.enable_epoch_slab = false;
    }
  }
}

bool HashPathMode() {
  const char* mode = getenv("EPOCH_PATH_MODE");
  return mode != nullptr && std::string(mode) == "hash";
}

class Dbs {
 public:
  std::unique_ptr<DB> epoch;
  std::unique_ptr<DB> ref;
  Model model;
  std::string base;

  void Open(uint64_t seed) {
    base = "/tmp/epoch_diff_" + std::to_string(seed);
    std::string cmd = "rm -rf " + base + " && mkdir -p " + base;
    CHECK(system(cmd.c_str()) == 0);
    OpenEpoch();
    OpenRef();
  }

  void OpenEpoch() {
    Options eo;
    FillOptions(&eo, /*epoch=*/true, base + "/epoch");
    DB* raw = nullptr;
    Status s = DB::Open(eo, base + "/epoch", &raw);
    if (!s.ok()) {
      fprintf(stderr, "open epoch db failed: %s\n", s.ToString().c_str());
      exit(1);
    }
    epoch.reset(raw);
  }

  void OpenRef() {
    Options ro;
    FillOptions(&ro, /*epoch=*/false, base + "/ref");
    DB* raw = nullptr;
    Status s = DB::Open(ro, base + "/ref", &raw);
    if (!s.ok()) {
      fprintf(stderr, "open ref db failed: %s\n", s.ToString().c_str());
      exit(1);
    }
    ref.reset(raw);
  }

  void Close() {
    if (epoch) {
      Status s = epoch->Close();
      if (!s.ok()) fprintf(stderr, "epoch close: %s\n", s.ToString().c_str());
      epoch.reset();
    }
    if (ref) {
      Status s = ref->Close();
      if (!s.ok()) fprintf(stderr, "ref close: %s\n", s.ToString().c_str());
      ref.reset();
    }
  }

  void ReopenEpoch() {
    epoch.reset();
    OpenEpoch();
  }

  void ReopenAll() {
    Close();
    std::string cmd = "mkdir -p " + base;
    CHECK(system(cmd.c_str()) == 0);
    OpenEpoch();
    OpenRef();
  }

  void DrainEpoch(uint64_t timeout_ms = 120000) {
    auto* impl = static_cast_with_check<DBImpl>(epoch.get());
    if (impl != nullptr && impl->epoch_engine() != nullptr) {
      Status s = impl->epoch_engine()->WaitForCompactionDrain(timeout_ms);
      if (!s.ok()) {
        fprintf(stderr, "FAIL drain: %s\n", s.ToString().c_str());
        ++g_failed;
        return;
      }
      auto snapshot = impl->epoch_engine()->current_snapshot();
      for (uint32_t level = 0; level < snapshot->num_levels(); ++level) {
        for (uint64_t partition = 0;
             partition < snapshot->PartitionCount(level); ++partition) {
          const size_t logical_slots =
              snapshot->PartitionFiles(level, partition).size();
          ++g_checks;
          if (logical_slots >= snapshot->fanout()) {
            ++g_failed;
            fprintf(stderr,
                    "FAIL drain: level=%u partition=%llu has %zu physical+"
                    "logical slots (fanout=%u)\n",
                    level, static_cast<unsigned long long>(partition),
                    logical_slots, snapshot->fanout());
          }
        }
      }
    }
  }
};

Status GetLatest(DB* db, const std::string& key, std::string* out,
                 bool* found) {
  ReadOptions ro;
  *found = false;
  Status s = db->Get(ro, key, out);
  if (s.IsNotFound()) return Status::OK();
  if (s.ok()) *found = true;
  return s;
}

namespace {

void DumpKeyState(rocksdb::DB* db, rocksdb::ColumnFamilyHandle* cf,
                  const std::string& key) {
  using namespace rocksdb;
  using namespace rocksdb::epoch;
  auto* impl = static_cast_with_check<DBImpl>(db);
  auto* eng = impl->epoch_engine();
  if (eng == nullptr) {
    fprintf(stderr, "  [dump] no epoch engine\n");
    return;
  }
  auto snap = eng->current_snapshot();
  const uint64_t route = eng->partition_map().AssignStableRoute(key);
  const RouteState* st = snap->route_state(route);
  fprintf(stderr, "  [dump] key=%s route=%llu levels=%u\n", key.c_str(),
          (unsigned long long)route, snap->num_levels());
  if (st == nullptr) {
    fprintf(stderr, "  [dump] no route state\n");
  } else {
    size_t tomb_count = 0;
    for (auto node = st->tombstones; node != nullptr; node = node->prev) {
      tomb_count += node->tombstones->size();
    }
    fprintf(stderr, "  [dump] tombstones=%zu\n", tomb_count);
    for (auto node = st->tombstones; node != nullptr; node = node->prev) {
      for (const auto& t : *node->tombstones) {
        fprintf(stderr, "  [dump] tomb [%s,%s) seq=%llu\n", t.start.c_str(),
                t.end.c_str(), (unsigned long long)t.seqno);
      }
    }
    if (st->cuckoo != nullptr) {
      const std::string slab_key = MakeSlabLookupKey(cf->GetID(), key);
      const SlabLookupResult hit =
          st->cuckoo->Lookup(slab_key, SlabHash(slab_key, 0x5eed));
      fprintf(stderr, "  [dump] cuckoo=%d kse=%u shift=%llu\n",
              hit.found ? 1 : 0, (unsigned)hit.kse,
              (unsigned long long)st->sink_shift);
      const KeyLocation loc = snap->LocateKse(route, hit.kse);
      fprintf(stderr, "  [dump] loc level=%u part=%llu pos=%llu\n", loc.level,
              (unsigned long long)loc.partition,
              (unsigned long long)loc.position);
    }
  }
  std::vector<uint64_t> counts(snap->num_levels());
  snap->CountsAlongPath(route, counts.data());
  fprintf(stderr, "  [dump] e_adj=%llu counts=[",
          (unsigned long long)snap->ComputeEAdjForRoute(route));
  for (uint64_t c : counts) fprintf(stderr, "%llu,", (unsigned long long)c);
  fprintf(stderr, "] bottom=%llu files=[",
          (unsigned long long)snap->BottomCount(route));
  for (uint32_t l = 0; l + 1 < snap->num_levels(); l++) {
    for (const auto& ref :
         snap->PartitionFiles(l, snap->PathPartition(route, l))) {
      fprintf(stderr, "%d,", (int)ref.file_number);
    }
  }
  fprintf(stderr, "] bottom_files=[");
  for (const auto& ref : snap->BottomFiles(route)) {
    fprintf(stderr, "%d,", (int)ref.file_number);
  }
  fprintf(stderr, "]\n");
}

}  // namespace

void VerifyPointReads(Dbs& dbs, uint64_t seed, const char* tag) {
  for (const auto& kv : dbs.model.kv) {
    std::string got;
    bool found = false;
    Status s = GetLatest(dbs.epoch.get(), kv.first, &got, &found);
    ++g_checks;
    if (!s.ok()) {
      ++g_failed;
      fprintf(stderr, "FAIL [%s] get %s: %s\n", tag, kv.first.c_str(),
              s.ToString().c_str());
      if (g_failed > 5) exit(1);
      return;
    }
    if (!found || got != kv.second) {
      ++g_failed;
      fprintf(stderr, "FAIL [%s] get %s: epoch=%s/%s want=%s\n", tag,
              kv.first.c_str(), found ? "found" : "absent", got.c_str(),
              kv.second.c_str());
      if (getenv("EPOCH_DIFF_DUMP") != nullptr) {
        DumpKeyState(dbs.epoch.get(), dbs.epoch->DefaultColumnFamily(),
                     kv.first);
      }
      if (g_failed > 5) exit(1);
      return;
    }
  }
  std::mt19937_64 rng(seed ^ 0xfeed);
  for (int i = 0; i < 800; i++) {
    const std::string k = KeyName(static_cast<int>(rng() % kKeySpace));
    const auto it = dbs.model.kv.find(k);
    std::string got;
    bool found = false;
    Status s = GetLatest(dbs.epoch.get(), k, &got, &found);
    CHECK(s.ok());
    ++g_checks;
    if (it == dbs.model.kv.end()) {
      if (found) {
        ++g_failed;
        if (getenv("EPOCH_DIFF_DUMP") != nullptr) {
          DumpKeyState(dbs.epoch.get(), dbs.epoch->DefaultColumnFamily(), k);
        }
        fprintf(stderr, "FAIL [%s] absent key %s returned value %s\n", tag,
                k.c_str(), got.c_str());
        return;
      }
    } else if (!found || got != it->second) {
      ++g_failed;
      fprintf(stderr, "FAIL [%s] sampled get %s mismatch\n", tag, k.c_str());
      return;
    }
  }
}

void VerifyIteration(Dbs& dbs, uint64_t seed, const char* tag) {
  // 1. Full forward iteration.
  {
    ReadOptions ro;
    std::unique_ptr<Iterator> it(dbs.epoch->NewIterator(ro));
    auto mit = dbs.model.kv.begin();
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      if (mit == dbs.model.kv.end()) {
        ++g_failed;
        fprintf(stderr, "FAIL [%s] iterate: extra key %s\n", tag,
                it->key().ToString().c_str());
        return;
      }
      if (it->key().ToString() != mit->first ||
          it->value().ToString() != mit->second) {
        ++g_failed;
        fprintf(stderr, "FAIL [%s] iterate: %s=%s want %s=%s\n", tag,
                it->key().ToString().c_str(), it->value().ToString().c_str(),
                mit->first.c_str(), mit->second.c_str());
        return;
      }
      ++g_checks;
      ++mit;
    }
    if (mit != dbs.model.kv.end()) {
      ++g_failed;
      fprintf(stderr, "FAIL [%s] iterate: missing keys from %s\n", tag,
              mit->first.c_str());
      return;
    }
    CHECK(it->status().ok());
  }

  // 2. Reverse iteration.
  {
    ReadOptions ro;
    std::unique_ptr<Iterator> it(dbs.epoch->NewIterator(ro));
    auto mit = dbs.model.kv.rbegin();
    for (it->SeekToLast(); it->Valid(); it->Prev()) {
      if (mit == dbs.model.kv.rend()) {
        ++g_failed;
        fprintf(stderr, "FAIL [%s] reverse: extra key %s\n", tag,
                it->key().ToString().c_str());
        return;
      }
      if (it->key().ToString() != mit->first ||
          it->value().ToString() != mit->second) {
        ++g_failed;
        fprintf(stderr, "FAIL [%s] reverse mismatch at %s\n", tag,
                it->key().ToString().c_str());
        return;
      }
      ++mit;
      ++g_checks;
    }
    CHECK(it->status().ok());
    CHECK(mit == dbs.model.kv.rend());
  }

  // 3. Seek / SeekForPrev sampling.
  std::mt19937_64 seek_rng(seed ^ 0x51a7);
  {
    ReadOptions ro;
    std::unique_ptr<Iterator> it(dbs.epoch->NewIterator(ro));
    for (int i = 0; i < 200; ++i) {
      const std::string target =
          KeyName(static_cast<int>(seek_rng() % (kKeySpace + 1)));
      auto want = dbs.model.kv.lower_bound(target);
      it->Seek(target);
      const bool have = it->Valid();
      ++g_checks;
      if (have != (want != dbs.model.kv.end())) {
        ++g_failed;
        fprintf(stderr, "FAIL [%s] Seek(%s) presence mismatch\n", tag,
                target.c_str());
        return;
      }
      if (have && (it->key().ToString() != want->first ||
                   it->value().ToString() != want->second)) {
        ++g_failed;
        fprintf(stderr, "FAIL [%s] Seek(%s) value mismatch\n", tag,
                target.c_str());
        return;
      }

      auto want_prev = dbs.model.kv.upper_bound(target);
      if (want_prev == dbs.model.kv.begin()) {
        want_prev = dbs.model.kv.end();
      } else {
        --want_prev;
      }
      it->SeekForPrev(target);
      const bool have_prev = it->Valid();
      ++g_checks;
      if (have_prev != (want_prev != dbs.model.kv.end())) {
        ++g_failed;
        fprintf(stderr, "FAIL [%s] SeekForPrev(%s) presence mismatch\n", tag,
                target.c_str());
        return;
      }
      if (have_prev && (it->key().ToString() != want_prev->first ||
                        it->value().ToString() != want_prev->second)) {
        ++g_failed;
        fprintf(stderr, "FAIL [%s] SeekForPrev(%s) value mismatch\n", tag,
                target.c_str());
        return;
      }
    }
    CHECK(it->status().ok());
  }

  // 4. Reference DB sanity against the model.
  {
    ReadOptions ro;
    std::unique_ptr<Iterator> it(dbs.ref->NewIterator(ro));
    auto mit = dbs.model.kv.begin();
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      if (mit == dbs.model.kv.end() || it->key().ToString() != mit->first ||
          it->value().ToString() != mit->second) {
        ++g_failed;
        fprintf(stderr, "FAIL [%s] ref db diverges from model at %s\n", tag,
                it->key().ToString().c_str());
        return;
      }
      ++mit;
    }
    CHECK(mit == dbs.model.kv.end());
  }
}

void VerifySnapshots(Dbs& dbs, const std::vector<const Snapshot*>& epoch_snaps,
                     const std::vector<const Snapshot*>& ref_snaps) {
  for (size_t i = 0; i < epoch_snaps.size() && i < ref_snaps.size(); i++) {
    ReadOptions ero;
    ero.snapshot = epoch_snaps[i];
    ReadOptions rro;
    rro.snapshot = ref_snaps[i];
    std::unique_ptr<Iterator> eit(dbs.epoch->NewIterator(ero));
    std::unique_ptr<Iterator> rit(dbs.ref->NewIterator(rro));
    for (eit->SeekToFirst(), rit->SeekToFirst(); eit->Valid() && rit->Valid();
         eit->Next(), rit->Next()) {
      ++g_checks;
      if (eit->key() != rit->key() || eit->value() != rit->value()) {
        ++g_failed;
        fprintf(stderr, "FAIL snapshot[%zu] iterate: %s vs %s\n", i,
                eit->key().ToString().c_str(), rit->key().ToString().c_str());
        return;
      }
    }
    CHECK(!eit->Valid() && !rit->Valid());

    std::mt19937_64 rng(0xc0ffee + i);
    for (int j = 0; j < 400; j++) {
      const std::string k = KeyName(static_cast<int>(rng() % kKeySpace));
      std::string ev, rv;
      bool ef = false, rf = false;
      ReadOptions e2;
      e2.snapshot = epoch_snaps[i];
      Status s1 = dbs.epoch->Get(e2, k, &ev);
      if (s1.IsNotFound()) {
        ef = false;
        s1 = Status::OK();
      } else {
        ef = s1.ok();
      }
      ReadOptions r2;
      r2.snapshot = ref_snaps[i];
      Status s2 = dbs.ref->Get(r2, k, &rv);
      if (s2.IsNotFound()) {
        rf = false;
        s2 = Status::OK();
      } else {
        rf = s2.ok();
      }
      CHECK(s1.ok() && s2.ok());
      ++g_checks;
      if (ef != rf || (ef && ev != rv)) {
        ++g_failed;
        fprintf(stderr, "FAIL snapshot[%zu] get %s: epoch(%d,%s) ref(%d,%s)\n",
                i, k.c_str(), ef, ev.c_str(), rf, rv.c_str());
        return;
      }
    }
  }
}

}  // namespace

int main(int argc, char** argv) {
  const uint64_t seed = argc > 1 ? strtoull(argv[1], nullptr, 10) : 1;
  const int batches = argc > 2 ? atoi(argv[2]) : 60;
  const int ops_per_batch = argc > 3 ? atoi(argv[3]) : 80;

  fprintf(stderr,
          "kse diff: seed=%llu batches=%d ops=%d fanout=%u stages=%u "
          "oracle=%d\n",
          (unsigned long long)seed, batches, ops_per_batch, kFanout,
          TestStages(), OracleEnabled() ? 1 : 0);

  Dbs dbs;
  dbs.Open(seed);
  CHECK(dbs.epoch->Merge(WriteOptions(), "merge-probe", "value")
            .IsNotSupported());

  std::mt19937_64 rng(seed);
  uint64_t val_counter = 0;
  std::vector<const Snapshot*> epoch_snaps;
  std::vector<const Snapshot*> ref_snaps;
  const int want_snapshots = SnapshotCount();

  for (int b = 0; b < batches; b++) {
    for (int i = 0; i < ops_per_batch; i++) {
      int lo = static_cast<int>(rng() % kKeySpace);
      int hi = static_cast<int>(rng() % kKeySpace);
      if (hi < lo) std::swap(lo, hi);
      hi += 1;  // ranges [lo, hi)
      const std::string klo = KeyName(lo);
      const std::string khi = KeyName(hi);
      WriteOptions wo;
      const uint64_t op = rng() % 100;
      if (op < 55) {
        const std::string k = KeyName(static_cast<int>(rng() % kKeySpace));
        const std::string v = ValName(++val_counter);
        CHECK(dbs.epoch->Put(wo, k, v).ok());
        CHECK(dbs.ref->Put(wo, k, v).ok());
        dbs.model.Put(k, v);
      } else if (op < 75 || HashPathMode()) {
        const std::string k = KeyName(static_cast<int>(rng() % kKeySpace));
        CHECK(dbs.epoch->Delete(wo, k).ok());
        CHECK(dbs.ref->Delete(wo, k).ok());
        dbs.model.Delete(k);
      } else {
        CHECK(dbs.epoch
                  ->DeleteRange(wo, dbs.epoch->DefaultColumnFamily(), klo, khi)
                  .ok());
        CHECK(dbs.ref->DeleteRange(wo, dbs.ref->DefaultColumnFamily(), klo, khi)
                  .ok());
        dbs.model.DeleteRange(klo, khi);
      }
    }

    // One flush per batch (occasionally two) drives the compaction engine.
    FlushOptions fo;
    fo.wait = true;
    Status s = dbs.epoch->Flush(fo, dbs.epoch->DefaultColumnFamily());
    if (!s.ok()) {
      fprintf(stderr, "FAIL epoch flush batch %d: %s\n", b,
              s.ToString().c_str());
      return 1;
    }
    s = dbs.ref->Flush(fo, dbs.ref->DefaultColumnFamily());
    CHECK(s.ok());
    if (rng() % 10 == 0) {
      s = dbs.epoch->Flush(fo, dbs.epoch->DefaultColumnFamily());
      CHECK(s.ok());
      s = dbs.ref->Flush(fo, dbs.ref->DefaultColumnFamily());
      CHECK(s.ok());
    }

    // Take matched snapshots spread across the run.
    const int snap_every = std::max(1, batches / std::max(1, want_snapshots));
    if (static_cast<int>(epoch_snaps.size()) < want_snapshots &&
        (b + 1) % snap_every == 0) {
      epoch_snaps.push_back(dbs.epoch->GetSnapshot());
      ref_snaps.push_back(dbs.ref->GetSnapshot());
    }

    VerifyPointReads(dbs, seed + b, ("p" + std::to_string(b)).c_str());
    if (g_failed > 0) return 1;

    // Restart the epoch DB mid-stream (Manifest-only recovery).
    if (RestartEnabled() && b == batches / 2) {
      dbs.DrainEpoch();
      // Snapshots taken by the dying instance must be released against it,
      // otherwise ReleaseSnapshot would target the reopened instance's list.
      for (const auto* snap : epoch_snaps) dbs.epoch->ReleaseSnapshot(snap);
      for (const auto* snap : ref_snaps) dbs.ref->ReleaseSnapshot(snap);
      epoch_snaps.clear();
      ref_snaps.clear();
      dbs.ReopenEpoch();
      fprintf(stderr, "restarted epoch db at batch %d\n", b);
    }
  }

  // Drain everything and verify (multi-cycle scatter/sink workload).
  dbs.DrainEpoch();
  VerifyPointReads(dbs, seed + 9999, "drain-point");
  VerifyIteration(dbs, seed + 9999, "drain-iter");
  if (g_failed > 0) return 1;

  // The engine must actually have exercised scatter and sink work.
  {
    auto* impl = static_cast_with_check<DBImpl>(dbs.epoch.get());
    auto* engine = impl != nullptr ? impl->epoch_engine() : nullptr;
    CHECK(engine != nullptr);
    if (engine != nullptr && engine->options().enable_epoch_slab) {
      const uint64_t scatters = engine->compaction_count();
      const uint64_t sinks = engine->sink_count();
      fprintf(stderr,
              "engine stats: scatters=%llu sinks=%llu background_sinks=%llu\n",
              (unsigned long long)scatters, (unsigned long long)sinks,
              (unsigned long long)engine->background_sink_count());
      ++g_checks;
      if (scatters == 0) {
        ++g_failed;
        fprintf(stderr, "FAIL: no scatter compaction was exercised\n");
      }
      ++g_checks;
      if (sinks == 0) {
        ++g_failed;
        fprintf(stderr, "FAIL: no sink compaction was exercised\n");
      }
    }
  }

  if (!epoch_snaps.empty()) {
    VerifySnapshots(dbs, epoch_snaps, ref_snaps);
    if (g_failed > 0) return 1;
  }
  for (const auto* s : epoch_snaps) dbs.epoch->ReleaseSnapshot(s);
  for (const auto* s : ref_snaps) dbs.ref->ReleaseSnapshot(s);
  epoch_snaps.clear();
  ref_snaps.clear();

  // Restart recovery: reopen both DBs and re-verify everything.
  dbs.ReopenAll();
  VerifyPointReads(dbs, seed + 12345, "reopened-point");
  VerifyIteration(dbs, seed + 12346, "reopened-iter");
  if (g_failed > 0) return 1;

  // Another flush round + drain on the reopened DB.
  {
    FlushOptions fo;
    fo.wait = true;
    CHECK(dbs.epoch->Flush(fo, dbs.epoch->DefaultColumnFamily()).ok());
    CHECK(dbs.ref->Flush(fo, dbs.ref->DefaultColumnFamily()).ok());
    dbs.DrainEpoch();
    VerifyPointReads(dbs, seed + 12347, "reopened+flush");
    VerifyIteration(dbs, seed + 12348, "reopened+flush-iter");
  }

  dbs.Close();
  fprintf(stderr, "%s: %ld checks, %d failures\n",
          g_failed == 0 ? "PASS" : "FAIL", g_checks, g_failed);
  return g_failed == 0 ? 0 : 1;
}
