// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
// DWS customer point lookup across the Index, Delta and CUDesc column families.
#if defined(__linux__) || defined(__APPLE__)
#include <sys/resource.h>
#endif

#include <algorithm>
#include <array>
#include <chrono>
#include <ctime>
#include <exception>
#include <filesystem>
#include <future>
#include <iomanip>
#include <iostream>
#include <memory>
#include <random>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "db/db_impl/db_impl.h"
#include "rocksdb/slice_transform.h"
#include "test_util/kvpack_point_comparator.h"
#include "util/coding.h"

namespace {
using namespace ROCKSDB_NAMESPACE;
using Clock = std::chrono::steady_clock;
constexpr unsigned kThreads = 8;
// Thirteen projected columns plus the delete bitmap.
constexpr unsigned kDescriptors = 14;
constexpr uint64_t kRowsPerCu = 60000;
constexpr uint64_t kSeed = 20261107;
enum ColumnFamily { kDefault, kIndex, kDelta, kCuDesc };

void Check(const Status& status) {
  if (!status.ok()) {
    throw std::runtime_error(status.ToString());
  }
}

void AppendBigEndian(std::string* dest, uint64_t number, unsigned bytes) {
  for (unsigned i = bytes; i > 0; --i) {
    dest->push_back(static_cast<char>(number >> (8 * (i - 1))));
  }
}

std::string IndexKey(uint64_t row) {
  // The customer key is (warehouse, district, customer).
  std::string suffix;
  AppendBigEndian(&suffix, row / 3000 % 10 + 1, 8);
  AppendBigEndian(&suffix, row % 3000 + 1, 8);
  return test::NativeKVPackComparator::Pack(
      (uint64_t{1} << 32) | 1102, test::KVPackPointComparator::kNoTag,
      row / 30000 + 1, false, false, suffix);
}

std::string TableKey() {
  std::string key;
  AppendBigEndian(&key, 1, 4);    // Database ID
  AppendBigEndian(&key, 102, 4);  // Customer relation ID
  return key;
}

std::string DeltaPrefix(uint64_t row) {
  std::string key = TableKey();
  AppendBigEndian(&key, row / kRowsPerCu + 1, 8);
  AppendBigEndian(&key, row % kRowsPerCu, 4);
  return key;
}

std::string DescriptorKey(uint64_t cu, unsigned column) {
  std::string key = TableKey();
  AppendBigEndian(&key, column, 4);
  AppendBigEndian(&key, cu, 8);
  return key;
}

class Fixture {
 private:
  // The comparator must outlive the database and its column family handles.
  test::NativeKVPackComparator comparator_;

 public:
  Fixture(const std::string& path, bool prepare, bool optimized) {
    DBOptions options;
    options.create_if_missing = prepare;
    options.create_missing_column_families = prepare;
    options.error_if_exists = prepare;
    options.enable_index_cf_acceleration = optimized;
    options.index_cf_block_cache_size = size_t{256} << 20;
    std::vector<ColumnFamilyDescriptor> descriptors{
        {"default", {}}, {"index", {}}, {"delta", {}}, {"cudesc", {}}};
    descriptors[kIndex].options.comparator = &comparator_;
    descriptors[kIndex].options.prefix_extractor.reset(NewNoopTransform());
    descriptors[kDelta].options.prefix_extractor.reset(
        NewCappedPrefixTransform(16));

    DB* raw = nullptr;
    Check(prepare ? DB::Open(options, path, descriptors, &handles, &raw)
                  : DB::OpenForReadOnly(options, path, descriptors, &handles,
                                        &raw));
    db.reset(raw);
  }

  ~Fixture() {
    for (auto* handle : handles) {
      delete handle;
    }
  }

  void Prepare(uint64_t rows, const std::string& manifest) {
    WriteBatch batch;
    auto drain = [&] {
      Check(db->Write(WriteOptions(), &batch));
      batch.Clear();
    };
    auto put = [&](ColumnFamily cf, const std::string& key,
                   const std::string& value) {
      Check(batch.Put(handles[cf], key, value));
      if (batch.Count() >= 4096) {
        drain();
      }
    };
    for (uint64_t row = 0; row < rows; ++row) {
      std::string tid;
      PutFixed64(&tid, row);
      put(kIndex, IndexKey(row), tid);
      // One quarter of the rows have an insert followed by two updates.
      if (row % 4 == 0) {
        for (unsigned event = 1; event <= 3; ++event) {
          std::string key = DeltaPrefix(row);
          AppendBigEndian(&key, event, 8);
          put(kDelta, key, std::string(128, static_cast<char>(event)));
        }
      }
    }
    for (uint64_t cu = 1; cu <= (rows - 1) / kRowsPerCu + 1; ++cu) {
      for (unsigned column = 0; column < kDescriptors; ++column) {
        std::string key = DescriptorKey(cu, column);
        std::string value = key;
        value.resize(256, 'c');
        put(kCuDesc, key, value);
      }
    }
    put(kDefault, "read-chain-fixture", manifest);
    drain();
    FlushOptions flush;
    flush.wait = true;
    Check(db->Flush(flush, handles));
    Check(static_cast<DBImpl*>(db.get())->WaitForCompact(true));
  }

  std::unique_ptr<DB> db;
  std::vector<ColumnFamilyHandle*> handles;
};

struct WorkerResult {
  uint64_t queries = 0, index_gets = 0, delta_seeks = 0, cudesc_gets = 0;
  std::vector<double> latency_us;
  std::exception_ptr error;
};

WorkerResult Read(Fixture& fixture, Iterator& delta, uint64_t rows,
                  uint64_t queries, uint64_t seed, bool warmup,
                  unsigned worker) {
  WorkerResult result;
  std::mt19937_64 rng(seed + worker);
  ReadOptions ro;
  PinnableSlice value;
  for (uint64_t i = worker; i < queries; i += kThreads) {
    const bool sample = !warmup && (i / kThreads) % 64 == 0;
    const auto start = sample ? Clock::now() : Clock::time_point{};
    const uint64_t expected_row = rng() % rows;
    value.Reset();
    Check(fixture.db->Get(ro, fixture.handles[kIndex], IndexKey(expected_row),
                          &value));
    ++result.index_gets;
    if (value.size() != sizeof(uint64_t)) {
      throw std::runtime_error("Invalid Index TID size");
    }
    const uint64_t row = DecodeFixed64(value.data());
    if (row != expected_row) {
      throw std::runtime_error("Index returned an incorrect TID");
    }
    auto prefix = DeltaPrefix(row);
    delta.Seek(prefix);
    ++result.delta_seeks;
    unsigned events = 0;
    while (delta.Valid() && delta.key().starts_with(prefix)) {
      ++events;
      if (warmup && (delta.value().size() != 128 ||
                     delta.value()[0] != static_cast<char>(events))) {
        throw std::runtime_error("Incorrect Delta event");
      }
      delta.Next();
    }
    Check(delta.status());
    if (events != (row % 4 == 0 ? 3U : 0U)) {
      throw std::runtime_error("Incorrect number of Delta events");
    }
    const uint64_t cu = row / kRowsPerCu + 1;
    for (unsigned column = 0; column < kDescriptors; ++column) {
      std::string key = DescriptorKey(cu, column);
      value.Reset();
      Check(fixture.db->Get(ro, fixture.handles[kCuDesc], key, &value));
      ++result.cudesc_gets;
      if (warmup && (value.size() != 256 || !value.starts_with(key))) {
        throw std::runtime_error("Incorrect CUDesc descriptor");
      }
    }
    ++result.queries;
    if (sample) {
      result.latency_us.push_back(
          std::chrono::duration<double, std::micro>(Clock::now() - start)
              .count());
    }
  }
  return result;
}

void Run(Fixture& fixture, uint64_t rows, uint64_t queries, bool warmup) {
  std::array<WorkerResult, kThreads> results;
  ReadOptions delta_ro;
  delta_ro.prefix_same_as_start = true;
  std::array<std::unique_ptr<Iterator>, kThreads> cursors;
  for (auto& cursor : cursors) {
    cursor.reset(fixture.db->NewIterator(delta_ro, fixture.handles[kDelta]));
    Check(cursor->status());
  }
  std::promise<void> start_gate;
  const auto go = start_gate.get_future().share();
  std::vector<std::thread> threads;
  for (unsigned id = 0; id < kThreads; ++id) {
    threads.emplace_back([&, id] {
      try {
        go.wait();
        results[id] = Read(fixture, *cursors[id], rows, queries,
                           warmup ? kSeed : 2 * kSeed, warmup, id);
      } catch (...) {
        results[id].error = std::current_exception();
      }
    });
  }
  const std::clock_t cpu_start = std::clock();
  const auto start = Clock::now();
  start_gate.set_value();
  for (auto& thread : threads) {
    thread.join();
  }
  const double wall_s =
      std::chrono::duration<double>(Clock::now() - start).count();
  const double cpu_s = double(std::clock() - cpu_start) / CLOCKS_PER_SEC;
  WorkerResult total;
  for (const auto& result : results) {
    if (result.error) {
      std::rethrow_exception(result.error);
    }
    total.queries += result.queries;
    total.index_gets += result.index_gets;
    total.delta_seeks += result.delta_seeks;
    total.cudesc_gets += result.cudesc_gets;
    total.latency_us.insert(total.latency_us.end(), result.latency_us.begin(),
                            result.latency_us.end());
  }
  if (total.queries != queries || total.index_gets != queries ||
      total.delta_seeks != queries ||
      total.cudesc_gets != queries * kDescriptors) {
    throw std::runtime_error("Unexpected read-chain operation counts");
  }
  std::cout << "phase=" << (warmup ? "warmup" : "read")
            << " threads=" << kThreads << " queries=" << total.queries
            << " index_gets=" << total.index_gets
            << " delta_seeks=" << total.delta_seeks
            << " cudesc_gets=" << total.cudesc_gets;
  if (!warmup) {
    std::sort(total.latency_us.begin(), total.latency_us.end());
    auto percentile = [&](unsigned p) {
      return total.latency_us[(total.latency_us.size() - 1) * p / 100];
    };
    std::cout << std::fixed << std::setprecision(3)
              << " wall_seconds=" << wall_s
              << " queries_per_second=" << queries / wall_s
              << " p50_us=" << percentile(50) << " p95_us=" << percentile(95)
              << " p99_us=" << percentile(99)
              << " latency_samples=" << total.latency_us.size()
              << " cpu_us_per_query=" << cpu_s * 1e6 / queries;
#if defined(__linux__) || defined(__APPLE__)
    struct rusage usage{};
    if (getrusage(RUSAGE_SELF, &usage) != 0) {
      throw std::runtime_error("getrusage failed");
    }
    double rss_bytes = static_cast<double>(usage.ru_maxrss);
#ifdef __linux__
    rss_bytes *= 1024;  // Linux reports KiB, macOS reports bytes.
#endif
    std::cout << " peak_rss_GiB=" << rss_bytes / (1024.0 * 1024.0 * 1024.0);
#endif
  }
  std::cout << std::endl;
}

uint64_t ParseCount(const std::string& value) {
  if (value.empty() ||
      value.find_first_not_of("0123456789") != std::string::npos) {
    throw std::invalid_argument("Expected a positive count");
  }
  const uint64_t n = std::stoull(value);
  if (n == 0 || n > UINT64_MAX / kDescriptors) {
    throw std::out_of_range("Count out of range");
  }
  return n;
}
}  // namespace

int main(int argc, char** argv) {
  try {
    const bool prepare = argc == 5 && std::string(argv[1]) == "prepare";
    if (!prepare && !(argc == 7 && std::string(argv[1]) == "read")) {
      std::cerr << "Usage: gaussdb_read_chain_bench prepare|read DB "
                   "baseline|optimized ROWS [WARMUP_QUERIES TIMED_QUERIES]\n";
      return 2;
    }
    const std::string path = argv[2], group = argv[3];
    if (group != "baseline" && group != "optimized") {
      throw std::invalid_argument("Expected baseline or optimized");
    }
    const uint64_t rows = ParseCount(argv[4]);
    if (prepare && std::filesystem::exists(path)) {
      throw std::invalid_argument(
          "Preparation requires a new database directory");
    }
    Fixture fixture(path, prepare, group == "optimized");
    const std::string manifest =
        "customer-read-chain-v1/" + group + "/" + std::to_string(rows);
    std::cout << "group=" << group << " rows=" << rows
              << " enable_index_cf_acceleration=" << (group == "optimized")
              << " index_cache_MiB=256" << std::endl;
    if (prepare) {
      fixture.Prepare(rows, manifest);
    } else {
      std::string actual;
      Check(fixture.db->Get(ReadOptions(), fixture.handles[kDefault],
                            "read-chain-fixture", &actual));
      if (actual != manifest) {
        throw std::invalid_argument("Fixture group or row count mismatch");
      }
      Run(fixture, rows, ParseCount(argv[5]), true);
      Run(fixture, rows, ParseCount(argv[6]), false);
    }
  } catch (const std::exception& e) {
    std::cerr << e.what() << std::endl;
    return 1;
  }
  return 0;
}
