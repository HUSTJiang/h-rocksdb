// Epoch-Slab insertion stress test.
// Usage: epoch_insert_stress [key_count] [threads] [db_path]

#include <cstdint>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "rocksdb/db.h"
#include "rocksdb/options.h"
#include "db/column_family.h"
#include "db/db_impl/db_impl.h"
#include "db/dbformat.h"
#include "db/epoch/epoch_engine.h"
#include "table/scoped_arena_iterator.h"
#include "table/epoch_slab/slab_types.h"
#include "table/scoped_arena_iterator.h"
#include "util/cast_util.h"

using namespace ROCKSDB_NAMESPACE;  // NOLINT
using namespace ROCKSDB_NAMESPACE::epoch;  // NOLINT

namespace {

constexpr uint64_t kDefaultKeyCount = 4000000;
constexpr int kDefaultThreads = 4;
constexpr size_t kFieldBytes = 64;
constexpr uint64_t kFlushEvery = 100000;

void DumpFailedKey(DB* db, const std::string& key) {
  auto* impl = static_cast<DBImpl*>(db);
  auto* engine = impl == nullptr ? nullptr : impl->epoch_engine();
  if (engine == nullptr) return;
  auto snapshot = engine->current_snapshot();
  const uint64_t route = engine->partition_map().AssignStableRoute(key);
  const RouteState* state = snapshot->route_state(route);
  fprintf(stderr, "  route=%llu record_seq=%llu\n",
          static_cast<unsigned long long>(route),
          static_cast<unsigned long long>(snapshot->record_seq()));
  for (uint32_t level = 0; level < snapshot->num_levels(); ++level) {
    const uint64_t partition = snapshot->PathPartition(route, level);
    fprintf(stderr, "  level=%u partition=%llu slots=", level,
            static_cast<unsigned long long>(partition));
    for (const auto& ref : snapshot->PartitionFiles(level, partition)) {
      fprintf(stderr, "%llu,",
              static_cast<unsigned long long>(ref.file_number));
    }
    fprintf(stderr, "\n");
  }
  fprintf(stderr, "  bottom=");
  for (const auto& ref : snapshot->BottomFiles(route)) {
    fprintf(stderr, "%llu,", static_cast<unsigned long long>(ref.file_number));
  }
  fprintf(stderr, "\n");
  if (state == nullptr || state->projection == nullptr) {
    fprintf(stderr, "  projection=null\n");
    return;
  }
  const std::string lookup_key =
      MakeSlabLookupKey(db->DefaultColumnFamily()->GetID(), key);
  const SlabKeyHash hash =
      SlabHash(lookup_key, engine->options().slab_hash_seed);

  const RouteProjection& projection = *state->projection;
  if (projection.cuckoo != nullptr) {
    const HandleProbe probe = projection.cuckoo->ProbeHandle(hash);
    fprintf(stderr, "  handle probe_kind=%d handle=%u trust=%d\n",
            static_cast<int>(probe.kind), static_cast<unsigned>(probe.handle),
            state->trust_state == RouteTrustState::kAvailable ? 1 : 0);

    if (probe.kind == HandleProbe::Kind::kExactHit ||
        probe.kind == HandleProbe::Kind::kCandidate) {
      if (projection.location != nullptr &&
          projection.location->locator != nullptr) {
        const HandleLocatorEntry& loc =
            projection.location->locator->Get(probe.handle);
        fprintf(stderr, "  locator file=%llu state=%d generation=%llu\n",
                static_cast<unsigned long long>(loc.file_number),
                static_cast<int>(loc.state),
                static_cast<unsigned long long>(loc.locator_generation));
      }
    }
  } else {
    fprintf(stderr, "  projection cuckoo=null (untrusted or deferred)\n");
  }
  // Where does the full-L0 oracle find the key (if anywhere)? Distinguishes
  // a wrong route/handle location from genuinely missing data.
  {
    ColumnFamilyData* cfd =
        static_cast_with_check<ColumnFamilyHandleImpl>(
            db->DefaultColumnFamily())
            ->cfd();
    SuperVersion* sv = impl->GetAndRefSuperVersion(cfd);
    ReadOptions ro;
    PinnableSlice oracle_value;
    Status os = engine->FullL0OracleGet(ro, sv, kMaxSequenceNumber, key,
                                        &oracle_value, nullptr);
    fprintf(stderr, "  oracle status=%s value_len=%zu\n",
            os.ToString().c_str(), oracle_value.size());
    impl->ReturnAndCleanupSuperVersion(cfd, sv);
    // Which L0 file (newest first) actually holds the key?
    {
      ro.total_order_seek = true;
      Arena arena;
      for (const auto* f : cfd->current()->storage_info()->LevelFiles(0)) {
        FileOptions fopts;
        InternalIterator* it = cfd->table_cache()->NewIterator(
            ro, fopts, cfd->internal_comparator(),
            *f, nullptr, nullptr, nullptr, nullptr,
            TableReaderCaller::kUserIterator, &arena, false, 0, 0, nullptr,
            nullptr, false);
        ScopedArenaIterator holder(it);
        LookupKey lkey(Slice(key), kMaxSequenceNumber);
        it->Seek(lkey.internal_key());
        bool found = false;
        ParsedInternalKey pik;
        pik.sequence = 0;
        if (it->Valid()) {
          if (ParseInternalKey(it->key(), &pik, false).ok() &&
              cfd->user_comparator()->Compare(pik.user_key, key) == 0) {
            found = true;
          }
        }
        fprintf(stderr, "  file=%llu has_key=%d seq=%llu\n",
                static_cast<unsigned long long>(f->fd.GetNumber()),
                found ? 1 : 0,
                (unsigned long long)pik.sequence);
        if (found) break;
      }
    }
  }
}

std::string FixedField(const char* prefix, uint64_t n) {
  std::string out(kFieldBytes, 'x');
  char buf[32];
  snprintf(buf, sizeof(buf), "%s%016llx", prefix,
           static_cast<unsigned long long>(n));
  const size_t len = std::min(out.size(), strlen(buf));
  out.replace(0, len, buf, len);
  return out;
}

Options MakeOptions(const std::string& /*path*/) {
  Options o;
  o.create_if_missing = true;
  o.disable_auto_compactions = true;
  o.write_buffer_size = 4 << 20;
  o.max_write_buffer_number = 3;
  o.level0_slowdown_writes_trigger = 1 << 20;
  o.level0_stop_writes_trigger = 1 << 24;
  o.level0_file_num_compaction_trigger = 1 << 24;
  o.target_file_size_base = 4 << 20;
  o.target_file_size_multiplier = 1;
  o.epoch_slab_options.enable_epoch_system = true;
  o.epoch_slab_options.enable_epoch_slab = true;
  o.epoch_slab_options.fanout = 4;
  o.epoch_slab_options.non_bottom_stages = 2;
  o.epoch_slab_options.max_pending_groups = 128;
  o.epoch_slab_options.target_file_size = 4 << 20;
  // The full-L0 oracle re-reads every key through a merging iterator over all
  // physical L0 files, which is O(L0) per Get. It is a correctness oracle for
  // small runs (the diff driver keeps it always on); enable it here explicitly
  // with EPOCH_STRESS_ORACLE=1 when debugging the engine itself.
  if (const char* oracle = getenv("EPOCH_STRESS_ORACLE");
      oracle != nullptr && std::string(oracle) == "1") {
    o.epoch_slab_options.verify_against_full_l0_oracle = true;
  }
  return o;
}

bool CheckGet(DB* db, const std::string& key, const std::string& want,
              uint64_t i, const char* phase) {
  std::string got;
  Status s = db->Get(ReadOptions(), key, &got);
  if (!s.ok() || got != want) {
    fprintf(stderr,
            "FAIL %s op=%llu key=%s status=%s got_size=%zu want_size=%zu\n",
            phase, static_cast<unsigned long long>(i), key.c_str(),
            s.ToString().c_str(), got.size(), want.size());
    DumpFailedKey(db, key);
    return false;
  }
  return true;
}

// Alive-aware check: deleted keys must report NotFound, live keys must
// return the exact latest value. Any stale-version hit or false negative
// fails here (this is the check that catches "fast but wrong" reads).
bool CheckExpected(DB* db, const std::string& key, const std::string& want,
                   bool alive, uint64_t i, const char* phase) {
  std::string got;
  Status s = db->Get(ReadOptions(), key, &got);
  if (!alive) {
    if (!s.IsNotFound()) {
      fprintf(stderr, "FAIL %s op=%llu key=%s expected NotFound got status=%s\n",
              phase, static_cast<unsigned long long>(i), key.c_str(),
              s.ToString().c_str());
      DumpFailedKey(db, key);
      return false;
    }
    return true;
  }
  return CheckGet(db, key, want, i, phase);
}

bool VerifyAllFinal(DB* db, const std::vector<std::string>& expected,
                    const std::vector<char>& alive) {
  // Epoch Handle-Locator publishes route-local point indexes; iterator
  // materialization is intentionally outside this stress test's contract.
  // Validate the committed image through the same point-read path used by
  // production callers.
  for (uint64_t i = 0; i < expected.size(); ++i) {
    if (!CheckExpected(db, FixedField("key", i), expected[i], alive[i] != 0,
                       i, "final")) {
      return false;
    }
  }
  return true;
}

void PrintSlabStats(DB* db, const char* phase) {
  auto* impl = static_cast<DBImpl*>(db);
  auto* states = impl ? impl->epoch_route_states() : nullptr;
  if (!states) {
    fprintf(stderr, "route stats phase=%s unavailable (engine disabled)\n",
            phase);
    return;
  }
  fprintf(stderr, "route stats phase=%s manifest_only=1\n", phase);
  auto* engine = impl->epoch_engine();
  if (engine != nullptr) {
    const auto m = engine->GetMetrics();
    fprintf(stderr,
            "lookup stats phase=%s clean=%llu dirty_fallback=%llu "
            "untrusted_fallback=%llu fallback_sst_probes=%llu "
            "cuckoo_hit=%llu clean_miss=%llu authoritative_miss=%llu trust_insert=%llu "
            "trust_dirty=%llu admission=%llu rebuild=%llu\n",
            phase,
            static_cast<unsigned long long>(m.get_partial_clean_lookup),
            static_cast<unsigned long long>(m.get_partial_dirty_fallback),
            static_cast<unsigned long long>(m.get_untrusted_fallback),
            static_cast<unsigned long long>(m.get_fallback_sst_probes),
            static_cast<unsigned long long>(m.get_cuckoo_hit),
            static_cast<unsigned long long>(m.get_probe_clean_miss),
            static_cast<unsigned long long>(m.get_authoritative_miss),
            static_cast<unsigned long long>(m.trust_loss_insert_failure),
            static_cast<unsigned long long>(m.trust_loss_dirty_threshold),
            static_cast<unsigned long long>(m.capacity_admission_failure),
            static_cast<unsigned long long>(m.rebuild_success));
    auto snap = engine->current_snapshot();
    uint64_t available = 0, partial = 0, untrusted = 0, cuckoo = 0,
             loc_complete = 0, range_complete = 0, dirty = 0,
             dirty_pairs = 0, entries = 0, buckets = 0;
    for (uint64_t route = 0; route < snap->route_count(); ++route) {
      const RouteState* rs = snap->route_state(route);
      if (rs == nullptr || rs->projection == nullptr) { ++untrusted; continue; }
      if (rs->projection->cuckoo != nullptr) ++cuckoo;
      if (rs->projection->dirty_buckets != nullptr) {
        dirty += rs->projection->dirty_buckets->PopCount();
        dirty_pairs += rs->projection->dirty_buckets->FailedPairCount();
      }
      entries += rs->projection->cuckoo != nullptr
                     ? rs->projection->cuckoo->NumEntries()
                     : 0;
      buckets += rs->projection->cuckoo != nullptr
                     ? rs->projection->cuckoo->bucket_count()
                     : 0;
      if (rs->projection->location_complete()) ++loc_complete;
      if (rs->projection->range_complete()) ++range_complete;
      switch (rs->projection->trust) {
        case RouteTrustState::kAvailable: ++available; break;
        case RouteTrustState::kPartiallyUntrusted: ++partial; break;
        case RouteTrustState::kUntrusted: ++untrusted; break;
      }
    }
    fprintf(stderr, "route trust phase=%s available=%llu partial=%llu untrusted=%llu cuckoo=%llu loc=%llu range=%llu dirty=%llu dirty_pairs=%llu entries=%llu buckets=%llu\n",
            phase, (unsigned long long)available, (unsigned long long)partial,
            (unsigned long long)untrusted, (unsigned long long)cuckoo,
            (unsigned long long)loc_complete, (unsigned long long)range_complete,
            (unsigned long long)dirty, (unsigned long long)dirty_pairs,
            (unsigned long long)entries, (unsigned long long)buckets);
  }
}

bool ProbeAll(DB* db, const std::vector<std::string>& expected,
              const std::vector<char>& alive, const char* phase) {
  constexpr int kReaders = 4;
  std::atomic<uint64_t> completed{0};
  std::atomic<bool> failed{false};
  std::vector<std::thread> readers;
  readers.reserve(kReaders);
  for (int t = 0; t < kReaders; ++t) {
    readers.emplace_back([&, t]() {
      for (uint64_t key_id = t; key_id < expected.size() && !failed.load();
           key_id += kReaders) {
        if (!CheckExpected(db, FixedField("key", key_id), expected[key_id],
                           alive[key_id] != 0, key_id, phase)) {
          failed.store(true);
          return;
        }
        const uint64_t done = completed.fetch_add(1) + 1;
        if (done % 1000000 == 0) {
          fprintf(stderr, "%s reads=%llu\n", phase,
                  (unsigned long long)done);
        }
      }
    });
  }
  for (auto& reader : readers) reader.join();
  return !failed.load() && completed.load() == expected.size();
}

bool ProbeMissing(DB* db, uint64_t count, const char* phase) {
  std::vector<std::string> missing(count);
  for (uint64_t i = 0; i < count; ++i) missing[i] = FixedField("missing", i);
  std::atomic<uint64_t> completed{0};
  std::atomic<bool> failed{false};
  std::vector<std::thread> readers;
  for (int t = 0; t < 4; ++t) readers.emplace_back([&, t]() {
    for (uint64_t i = t; i < count && !failed.load(); i += 4) {
      std::string got;
      Status s = db->Get(ReadOptions(), missing[i], &got);
      if (!s.IsNotFound()) { failed.store(true); return; }
      completed.fetch_add(1);
    }
  });
  for (auto& r : readers) r.join();
  fprintf(stderr, "%s missing_reads=%llu\n", phase,
          (unsigned long long)completed.load());
  return !failed.load() && completed.load() == count;
}

bool OverwriteAll(DB* db, std::vector<std::string>& expected, uint64_t key_count,
                  int thread_count, uint64_t value_base, const char* phase,
                  bool immediate_verify) {
  // Rewrite every key with a NEW value (multi-version bait for stale-locator
  // reads: afterwards only the latest version may be returned).
  std::atomic<uint64_t> completed{0};
  std::atomic<bool> failed{false};
  std::vector<std::thread> workers;
  workers.reserve(thread_count);
  const uint64_t per_thread = key_count / static_cast<uint64_t>(thread_count);
  for (int t = 0; t < thread_count; ++t) {
    workers.emplace_back([&, t]() {
      const uint64_t begin = per_thread * static_cast<uint64_t>(t);
      const uint64_t end = begin + per_thread;
      for (uint64_t key_id = begin; key_id < end && !failed.load(); ++key_id) {
        const std::string key = FixedField("key", key_id);
        const std::string value = FixedField("value", key_id + value_base);
        Status ps = db->Put(WriteOptions(), key, value);
        if (!ps.ok()) {
          fprintf(stderr, "FAIL %s put op=%llu status=%s\n", phase,
                  static_cast<unsigned long long>(key_id),
                  ps.ToString().c_str());
          failed.store(true);
          return;
        }
        expected[key_id] = value;
        if (immediate_verify &&
            !CheckGet(db, key, value, key_id, phase)) {
          failed.store(true);
          return;
        }
        const uint64_t done = completed.fetch_add(1) + 1;
        if (done % (kFlushEvery * 4) == 0) {
          fprintf(stderr, "%s progress=%llu\n", phase,
                  static_cast<unsigned long long>(done));
        }
      }
    });
  }
  for (auto& worker : workers) worker.join();
  return !failed.load() && completed.load() == key_count;
}

bool DeleteSubset(DB* db, std::vector<char>& alive, uint64_t key_count,
                  int thread_count, const char* phase) {
  // Delete every 3rd key; survivors keep their values. Afterwards deleted
  // keys must report NotFound (no resurrection from stale files) and
  // survivors must return exact values.
  std::atomic<uint64_t> completed{0};
  std::atomic<bool> failed{false};
  std::vector<std::thread> workers;
  workers.reserve(thread_count);
  const uint64_t per_thread = key_count / static_cast<uint64_t>(thread_count);
  for (int t = 0; t < thread_count; ++t) {
    workers.emplace_back([&, t]() {
      const uint64_t begin = per_thread * static_cast<uint64_t>(t);
      const uint64_t end = begin + per_thread;
      for (uint64_t key_id = begin; key_id < end && !failed.load(); ++key_id) {
        if (key_id % 3 != 0) {
          completed.fetch_add(1);
          continue;
        }
        const std::string key = FixedField("key", key_id);
        Status ps = db->Delete(WriteOptions(), key);
        if (!ps.ok()) {
          fprintf(stderr, "FAIL %s delete op=%llu status=%s\n", phase,
                  static_cast<unsigned long long>(key_id),
                  ps.ToString().c_str());
          failed.store(true);
          return;
        }
        alive[key_id] = 0;
        std::string got;
        Status s = db->Get(ReadOptions(), key, &got);
        if (!s.IsNotFound()) {
          fprintf(stderr, "FAIL %s immediate op=%llu status=%s\n", phase,
                  static_cast<unsigned long long>(key_id),
                  s.ToString().c_str());
          DumpFailedKey(db, key);
          failed.store(true);
          return;
        }
        completed.fetch_add(1);
      }
    });
  }
  for (auto& worker : workers) worker.join();
  return !failed.load() && completed.load() == key_count;
}

}  // namespace

int main(int argc, char** argv) {
  if (const char* exact = getenv("EPOCH_STATS_EXACT");
      exact != nullptr && std::string(exact) == "1") {
    SetEpochGetStatsSamplingShift(0);
  }
  const uint64_t key_count = argc > 1 ? strtoull(argv[1], nullptr, 10)
                                      : kDefaultKeyCount;
  const int thread_count = argc > 2 ? atoi(argv[2]) : kDefaultThreads;
  const std::string path = argc > 3 ? argv[3] : "/tmp/epoch_insert_stress";
  if (key_count == 0 || thread_count <= 0 ||
      key_count % static_cast<uint64_t>(thread_count) != 0) {
    fprintf(stderr, "key_count must be positive and divisible by threads\n");
    return 1;
  }
  Options options = MakeOptions(path);
  Status s = DestroyDB(path, options);
  if (!s.ok() && !s.IsNotFound()) {
    fprintf(stderr, "destroy failed: %s\n", s.ToString().c_str());
    return 1;
  }

  std::vector<std::string> expected(key_count);
  std::vector<char> alive(key_count, 1);
  DB* raw = nullptr;
  s = DB::Open(options, path, &raw);
  if (!s.ok()) {
    fprintf(stderr, "open failed: %s\n", s.ToString().c_str());
    return 1;
  }
  std::unique_ptr<DB> db(raw);
  fprintf(stderr,
          "epoch insert stress: keys=%llu threads=%d key/value=%zu target_sst=4MB\n",
          static_cast<unsigned long long>(key_count), thread_count, kFieldBytes);

  const auto start = std::chrono::steady_clock::now();
  std::atomic<uint64_t> completed{0};
  std::atomic<bool> failed{false};
  std::vector<std::thread> workers;
  workers.reserve(thread_count);
  const uint64_t per_thread = key_count / thread_count;
  for (int t = 0; t < thread_count; ++t) {
    workers.emplace_back([&, t]() {
      const uint64_t begin = per_thread * static_cast<uint64_t>(t);
      const uint64_t end = begin + per_thread;
      for (uint64_t key_id = begin; key_id < end && !failed.load(); ++key_id) {
        const std::string key = FixedField("key", key_id);
        const std::string value = FixedField("value", key_id);
        Status ps = db->Put(WriteOptions(), key, value);
        if (!ps.ok()) {
          fprintf(stderr, "FAIL immediate put op=%llu key=%s status=%s\n",
                  static_cast<unsigned long long>(key_id), key.c_str(),
                  ps.ToString().c_str());
          failed.store(true);
          return;
        }
        if (!CheckGet(db.get(), key, value, key_id, "immediate")) {
          failed.store(true);
          return;
        }
        expected[key_id] = value;
        const uint64_t done = completed.fetch_add(1) + 1;
        if (done % kFlushEvery == 0) {
          const uint64_t elapsed = static_cast<uint64_t>(
              std::chrono::duration_cast<std::chrono::microseconds>(
                  std::chrono::steady_clock::now() - start)
                  .count());
          fprintf(stderr, "progress inserts=%llu elapsed_ms=%llu\n",
                  static_cast<unsigned long long>(done),
                  static_cast<unsigned long long>(elapsed / 1000));
        }
      }
    });
  }
  for (auto& worker : workers) worker.join();
  if (failed.load() || completed.load() != key_count) {
    fprintf(stderr, "FAIL concurrent inserts completed=%llu want=%llu\n",
            static_cast<unsigned long long>(completed.load()),
            static_cast<unsigned long long>(key_count));
    return 1;
  }

  FlushOptions fo;
  fo.wait = true;
  s = db->Flush(fo);
  if (!s.ok()) {
    fprintf(stderr, "FAIL final flush: %s\n", s.ToString().c_str());
    return 1;
  }
  PrintSlabStats(db.get(), "post_flush_immediate");
  if (!ProbeAll(db.get(), expected, alive, "post_flush_scan")) return 1;
  PrintSlabStats(db.get(), "post_flush_after_reads");
  for (int i = 0; i < 60; ++i) {
    std::this_thread::sleep_for(std::chrono::milliseconds(250));
  }
  if (!VerifyAllFinal(db.get(), expected, alive)) return 1;
  if (!ProbeAll(db.get(), expected, alive, "full_scan")) return 1;
  if (!ProbeMissing(db.get(), 100000, "full_scan")) return 1;
  // Overwrite round 2 with immediate read-your-write checks: every key gets
  // a second version while readers verify the latest is always served.
  if (!OverwriteAll(db.get(), expected, key_count, thread_count, key_count,
                    "overwrite2", true)) {
    fprintf(stderr, "FAIL overwrite round 2\n");
    return 1;
  }
  if (!VerifyAllFinal(db.get(), expected, alive)) return 1;
  if (!ProbeAll(db.get(), expected, alive, "overwrite2_scan")) return 1;
  // Overwrite round 3 without immediate checks, then flush: versions scatter
  // across memtable/L0 files and compactions, baiting stale-locator reads.
  if (!OverwriteAll(db.get(), expected, key_count, thread_count,
                    2 * key_count, "overwrite3", false)) {
    fprintf(stderr, "FAIL overwrite round 3\n");
    return 1;
  }
  s = db->Flush(fo);
  if (!s.ok()) {
    fprintf(stderr, "FAIL post-overwrite flush: %s\n", s.ToString().c_str());
    return 1;
  }
  if (!VerifyAllFinal(db.get(), expected, alive)) return 1;
  if (!ProbeAll(db.get(), expected, alive, "overwrite3_scan")) return 1;
  PrintSlabStats(db.get(), "pre_drain");
  // Drain epoch carries before closing so the reopened DB starts from a
  // settled bottom state instead of a giant physical L0.
  {
    auto* impl = static_cast<DBImpl*>(db.get());
    if (impl != nullptr && impl->epoch_engine() != nullptr) {
      Status ds = impl->epoch_engine()->WaitForCompactionDrain(300000);
      fprintf(stderr, "pre-close drain: %s\n", ds.ToString().c_str());
    }
  }
  PrintSlabStats(db.get(), "before_close");
  s = db->Close();
  if (!s.ok()) {
    fprintf(stderr, "FAIL close: %s\n", s.ToString().c_str());
    return 1;
  }
  db.reset();

  s = DB::Open(options, path, &raw);
  if (!s.ok()) {
    fprintf(stderr, "FAIL reopen: %s\n", s.ToString().c_str());
    return 1;
  }
  db.reset(raw);
  {
    auto* impl = static_cast<DBImpl*>(db.get());
    if (impl != nullptr && impl->epoch_engine() != nullptr) {
      impl->epoch_engine()->WaitForCompactionDrain(300000).PermitUncheckedError();
    }
  }
  if (!VerifyAllFinal(db.get(), expected, alive)) return 1;
  if (!ProbeAll(db.get(), expected, alive, "reopened_full_scan")) return 1;
  if (!ProbeMissing(db.get(), 100000, "reopened_full_scan")) return 1;
  // Delete phase after reopen: 1/3 of keys deleted, survivors must keep
  // exact values, deleted must stay NotFound across flush+drain+reopen.
  if (!DeleteSubset(db.get(), alive, key_count, thread_count, "delete")) {
    fprintf(stderr, "FAIL delete phase\n");
    return 1;
  }
  if (!VerifyAllFinal(db.get(), expected, alive)) return 1;
  if (!ProbeAll(db.get(), expected, alive, "delete_scan")) return 1;
  s = db->Flush(fo);
  if (!s.ok()) {
    fprintf(stderr, "FAIL post-delete flush: %s\n", s.ToString().c_str());
    return 1;
  }
  PrintSlabStats(db.get(), "after_delete");
  s = db->Close();
  if (!s.ok()) {
    fprintf(stderr, "FAIL post-delete close: %s\n", s.ToString().c_str());
    return 1;
  }
  db.reset();
  s = DB::Open(options, path, &raw);
  if (!s.ok()) {
    fprintf(stderr, "FAIL post-delete reopen: %s\n", s.ToString().c_str());
    return 1;
  }
  db.reset(raw);
  {
    auto* impl = static_cast<DBImpl*>(db.get());
    if (impl != nullptr && impl->epoch_engine() != nullptr) {
      impl->epoch_engine()->WaitForCompactionDrain(300000).PermitUncheckedError();
    }
  }
  if (!VerifyAllFinal(db.get(), expected, alive)) return 1;
  if (!ProbeAll(db.get(), expected, alive, "reopened_delete_scan")) return 1;
  if (!ProbeMissing(db.get(), 100000, "reopened_delete_scan")) return 1;
  PrintSlabStats(db.get(), "after_reopen");
  fprintf(stderr, "PASS: %llu inserts, %llu final keys, %d threads\n",
          static_cast<unsigned long long>(key_count),
          static_cast<unsigned long long>(key_count), thread_count);
  db->Close();
  return 0;
}
