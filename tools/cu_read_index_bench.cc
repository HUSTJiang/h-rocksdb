// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
// Ordered memtable cursor guard: identical records and seeks for both reps.
#ifdef __linux__
#include <sched.h>
#endif
#include <atomic>
#include <algorithm>
#include <chrono>
#include <ctime>
#include <cstring>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <thread>
#include <vector>

#include "db/memtable.h"
#include "db/memtable_entry.h"
#include "memory/concurrent_arena.h"
#include "rocksdb/options.h"
#include "rocksdb/utilities/delta_cu_memtable.h"
using namespace ROCKSDB_NAMESPACE;
namespace {
using Clock = std::chrono::steady_clock;
uint64_t CpuNanos() {
  timespec t{};
  if (clock_gettime(CLOCK_THREAD_CPUTIME_ID, &t) != 0)
    throw std::runtime_error("clock_gettime failed");
  return uint64_t(t.tv_sec) * 1000000000 + t.tv_nsec;
}
uint64_t Mix(uint64_t n) {
  n = (n ^ (n >> 30)) * 0xbf58476d1ce4e5b9ULL;
  n = (n ^ (n >> 27)) * 0x94d049bb133111ebULL;
  return n ^ (n >> 31);
}
std::string Key(uint64_t cu, uint32_t offset) {
  std::string s(28, 0);
  for (unsigned n = 0; n < 8; ++n) s[15 - n] = char(cu >> (8 * n));
  for (unsigned n = 0; n < 4; ++n) s[19 - n] = char(offset >> (8 * n));
  s[27] = 1;
  return s;
}
void Require(bool ok) {
  if (!ok) throw std::runtime_error("cursor mismatch");
}
}  // namespace
int main(int argc, char** argv) {
  try {
    uint64_t rows = 600000, reads = 2000000, cus = 10;
    unsigned threads = 8, range = 128, phase = 3, versions = 1;
    bool native = false, deletion = true, read_only = false, pin = false,
         fresh = false, fast = false;
    for (int i = 1; i < argc; ++i) {
      std::string arg(argv[i]);
      auto eq = arg.find('=');
      auto name = arg.substr(2, eq - 2);
      auto val = std::stoull(arg.substr(eq + 1));
      if (name == "rows")
        rows = val;
      else if (name == "reads")
        reads = val;
      else if (name == "cus")
        cus = val;
      else if (name == "threads")
        threads = unsigned(val);
      else if (name == "versions")
        versions = unsigned(val);
      else if (name == "phase")
        phase = unsigned(val);
      else if (name == "range")
        range = unsigned(val);
      else if (name == "native")
        native = val != 0;
      else if (name == "delete")
        deletion = val != 0;
      else if (name == "pin")
        pin = val != 0;
      else if (name == "fresh")
        fresh = val != 0;
      else if (name == "read-only")
        read_only = val != 0;
      else if (name == "fast")
        fast = val != 0;
      else
        throw std::runtime_error("unknown argument");
    }
    Require(cus && rows % cus == 0 && rows / cus > range && threads);
    ConcurrentArena arena;
    MemTable::KeyComparator cmp{InternalKeyComparator(BytewiseComparator())};
    SkipListFactory sf;
    DeltaCuMemTableFactory df(fast);
    std::unique_ptr<MemTableRep> rep(
        (native ? static_cast<MemTableRepFactory*>(&sf)
                : static_cast<MemTableRepFactory*>(&df))
            ->CreateMemTableRep(cmp, &arena, nullptr, nullptr));
    auto begin = Clock::now();
    const uint64_t per_cu = rows / cus;
    uint64_t sequence = 1;
    MemTableRep::BatchContext batch_storage;
    const std::string value_storage(128, 'v');
    for (unsigned version = 0; version < versions; ++version) {
      sequence = version + 1;
      const bool is_delete = deletion || version % 2 != 0;
      for (uint64_t cu = 1; cu <= cus; ++cu) {
        void* batch = rep->BeginBatchContext(&batch_storage, &sequence);
        for (uint32_t row = 0; row < per_cu; ++row) {
          const auto user = Key(cu, row);
          Slice value = is_delete ? Slice() : Slice(value_storage);
          std::string encoded;
          InternalKey internal(user, sequence,
                               is_delete ? kTypeDeletion : kTypeValue);
          PutLengthPrefixedSlice(&encoded, internal.Encode());
          PutLengthPrefixedSlice(&encoded, value);
          char* destination;
          MemTableRep::AllocationContext context;
          auto h = rep->EncodeEntry(
              encoded.size(), user, value,
              PackSequenceAndType(sequence,
                                  is_delete ? kTypeDeletion : kTypeValue),
              &destination, &context, batch);
          Require(rep->InsertKeyConcurrently(h));
        }
        rep->EndBatchContext(batch);
      }
    }
    std::cout << "{\"phase\":\"build\",\"seconds\":"
              << std::chrono::duration<double>(Clock::now() - begin).count()
              << ",\"charged_bytes\":" << arena.MemoryAllocatedBytes() << "}"
              << std::endl;
    if (read_only) rep->MarkReadOnly();
    auto get_callback = [](void* target, const char*) -> bool {
      ++*static_cast<uint64_t*>(target);
      return true;
    };
    for (unsigned mode = 0; mode < 4; ++mode) {
      if (phase < 3 && phase != mode) continue;
      if (phase == 3 && mode == 3) continue;
      if (phase == 4 && mode != 3) continue;
      std::atomic<unsigned> ready{0};
      std::atomic<bool> start{false};
      std::vector<std::thread> workers;
      std::vector<uint64_t> checksum(threads);
      std::vector<uint64_t> cpu_ns(threads);
      std::vector<std::vector<double>> latency(threads);
      uint64_t operations =
          (mode == 0 || mode == 3)
              ? reads
              : std::max(uint64_t{1}, reads / range);
      for (unsigned t = 0; t < threads; ++t)
        workers.emplace_back([&, t] {
          if (pin) {
#ifdef __linux__
            cpu_set_t mask;
            CPU_ZERO(&mask);
            CPU_SET(t, &mask);
            Require(sched_setaffinity(0, sizeof(mask), &mask) == 0);
#else
            Require(false);
#endif
          }
          std::unique_ptr<MemTableRep::Iterator> it;
          if (mode != 3) it.reset(rep->GetIterator());
          ++ready;
          while (!start.load(std::memory_order_acquire))
            std::this_thread::yield();
          const auto cpu_start = CpuNanos();
          unsigned sample_counter = 0;
          for (uint64_t n = t; n < operations; n += threads) {
            // Sample every scan and every 64th point operation per worker.
            // Both A/B libraries use the same compiled harness object.
            const bool sample = mode != 0 || (sample_counter++ & 63) == 0;
            const auto at = sample ? Clock::now() : Clock::time_point{};
            if (fresh && mode != 3) it.reset(rep->GetIterator());
            uint64_t h = Mix(n + 43), cu = 1 + h % cus;
            uint32_t offset = uint32_t((h / cus) % (per_cu - range));
            auto user = Key(cu, offset + (mode == 2 ? range - 1 : 0));
            if (mode == 3) {
              LookupKey lookup(user, kMaxSequenceNumber);
              uint64_t matches = 0;
              Status status;
              rep->Get(lookup, &matches, get_callback, &status);
              Require(status.ok());
              Require(matches > 0);
              checksum[t] += matches;
              if (sample) latency[t].push_back(
                  std::chrono::duration<double, std::micro>(Clock::now() - at)
                      .count());
              continue;
            }
            InternalKey target(user, mode == 2 ? 0 : kMaxSequenceNumber,
                               mode == 2 ? kTypeDeletion : kValueTypeForSeek);
            if (mode == 2)
              it->SeekForPrev(target.Encode(), nullptr);
            else
              it->Seek(target.Encode(), nullptr);
            Require(it->Valid());
            Require(ExtractUserKey(it->GetInternalKey()) == Slice(user));
            unsigned steps = mode ? range : 1;
            for (unsigned k = 0; k < steps; ++k) {
              Require(it->Valid());
              checksum[t] +=
                  static_cast<unsigned char>(it->GetInternalKey()[19]);
              if (mode == 2)
                it->Prev();
              else
                it->Next();
            }
            if (sample) latency[t].push_back(
                std::chrono::duration<double, std::micro>(Clock::now() - at)
                    .count());
          }
          cpu_ns[t] = CpuNanos() - cpu_start;
        });
      while (ready.load() != threads) std::this_thread::yield();
      begin = Clock::now();
      start.store(true, std::memory_order_release);
      for (auto& w : workers) w.join();
      double seconds =
          std::chrono::duration<double>(Clock::now() - begin).count();
      uint64_t sum = 0;
      for (auto v : checksum) sum += v;
      uint64_t cpu = 0;
      std::vector<double> samples;
      for (unsigned t = 0; t < threads; ++t) {
        cpu += cpu_ns[t];
        samples.insert(samples.end(), latency[t].begin(), latency[t].end());
      }
      std::sort(samples.begin(), samples.end());
      std::cout << "{\"phase\":\""
                << (mode == 0   ? "point"
                    : mode == 1 ? "forward"
                    : mode == 2 ? "reverse"
                                : "get")
                << "\",\"threads\":" << threads
                << ",\"operations\":" << operations
                << ",\"seconds\":" << seconds
                << ",\"ops_per_sec\":" << operations / seconds
                << ",\"worker_cpu_seconds\":" << double(cpu) / 1e9
                << ",\"p99_us\":" << samples[samples.size() * 99 / 100]
                << ",\"latency_samples\":" << samples.size()
                << ",\"checksum\":" << sum << "}" << std::endl;
    }
    const auto index_stats = rep->GetDeltaCuIndexStats();
    std::cout << "{\"phase\":\"cu_index\",\"fast\":" << (fast ? 1 : 0)
              << ",\"tls_hits\":" << index_stats.tls_hits
              << ",\"hash_lookups\":" << index_stats.hash_lookups
              << ",\"hash_hits\":" << index_stats.hash_hits
              << ",\"hash_misses\":" << index_stats.hash_misses
              << ",\"hash_inserts\":" << index_stats.hash_inserts
              << ",\"hash_rejected\":" << index_stats.hash_insert_rejected
              << ",\"hash_slots\":" << index_stats.hash_slots
              << ",\"hash_bytes\":" << index_stats.hash_bytes
              << ",\"skiplist_lookups\":" << index_stats.skiplist_lookups
              << ",\"skiplist_hits\":" << index_stats.skiplist_hits
              << ",\"cu_creates\":" << index_stats.cu_creates << "}"
              << std::endl;
  } catch (const std::exception& e) {
    std::cerr << e.what() << std::endl;
    return 2;
  }
}
