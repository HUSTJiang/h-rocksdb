// Copyright (c) 2011-present, Facebook, Inc. All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).

// Reproduce CU cursor creation without iterate_upper_bound. This measures the
// GDCT index only, not SQL execution, storage I/O or end-to-end delta merge.
// Usage: gdct_iterator_bench seek|mixed|scan|write|append CUs buckets
// iterations
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <iomanip>
#include <iostream>
#include <stdexcept>
#include <string>

#include "delta/gdct_delete_memtable.h"
#include "memory/arena.h"
#include "table/scoped_arena_iterator.h"

namespace ROCKSDB_NAMESPACE {
namespace {

std::string Key(uint64_t cu, uint32_t offset, uint64_t event) {
  std::string key;
  const auto append = [&](uint64_t value, unsigned bytes) {
    for (unsigned i = bytes; i > 0; --i) {
      key.push_back(static_cast<char>(value >> (8 * (i - 1))));
    }
  };
  append(1, 4);
  append(2, 4);
  append(cu, 8);
  append(offset, 4);
  append(event, 8);
  return key;
}

int Run(int argc, char** argv) {
  if (argc != 5) {
    std::cerr << "Usage: " << argv[0]
              << " seek|mixed|scan|write|append CUs buckets iterations\n";
    return 1;
  }
  const std::string mode = argv[1];
  const uint64_t cus = std::stoull(argv[2]);
  const uint64_t buckets = std::stoull(argv[3]);
  const uint64_t iterations = std::stoull(argv[4]);
  if (cus == 0 || buckets == 0 || buckets > 65536 || iterations == 0 ||
      (mode != "seek" && mode != "mixed" && mode != "scan" && mode != "write" &&
       mode != "append")) {
    throw std::invalid_argument("invalid benchmark parameters");
  }
  InternalKeyComparator comparator(BytewiseComparator());
  GDCTDeleteMemTable table(comparator);
  for (uint64_t cu = 0; cu < cus; ++cu) {
    for (uint32_t bucket = 0; bucket < buckets; ++bucket) {
      for (uint32_t row = 0; row < 16; ++row) {
        for (uint64_t event = 0; event < 2; ++event) {
          table.Add(Key(cu, bucket * 256 + row, event), 10);
        }
      }
    }
  }
  // write mode measures the cost of writes while an old scan pins a view.
  Arena old_arena;
  ScopedArenaIterator old_reader(table.NewIterator(&old_arena));
  if (mode == "write") old_reader->SeekToFirst();
  const uint64_t initial_entries = table.NumEntries();
  uint64_t visited = 0;
  uint64_t checksum = 0;
  uint64_t random = 0x67646374;
  using Clock = std::chrono::steady_clock;
  const auto start = Clock::now();
  for (uint64_t round = 0; round < iterations; ++round) {
    random = random * 6364136223846793005ULL + 1442695040888963407ULL;
    const uint64_t cu = (random >> 32) % cus;
    const uint32_t offset =
        static_cast<uint32_t>((random >> 16) % buckets) * 256;
    if (mode == "mixed" || mode == "write" || mode == "append") {
      table.Add(Key(cu, offset + 64 + round % 128, 0), 20 + round);
      if (mode == "write" || mode == "append") continue;
    }
    Arena arena;
    ScopedArenaIterator iter(table.NewIterator(&arena));
    if (mode == "scan") {
      iter->SeekToFirst();
    } else {
      iter->Seek(
          InternalKey(Key(cu, offset + 1, 0), 10, kTypeDeletion).Encode());
    }
    uint64_t rows = 0;
    while (iter->Valid() && (mode == "scan" || rows < 8)) {
      checksum += DecodeDeltaBigEndian32(iter->key().data() + 16);
      checksum += DecodeDeltaBigEndian64(iter->key().data() + 20);
      ++rows;
      iter->Next();
    }
    if (!iter->status().ok() ||
        rows != (mode == "scan" ? initial_entries : 8)) {
      throw std::runtime_error("iterator returned unexpected rows");
    }
    visited += rows;
  }
  const double elapsed_ms =
      std::chrono::duration<double, std::milli>(Clock::now() - start).count();
  std::cout << std::fixed << std::setprecision(3) << "mode=" << mode
            << " cus=" << cus << " buckets=" << buckets
            << " iterations=" << iterations << " entries=" << initial_entries
            << " elapsed_ms=" << elapsed_ms
            << " us_per_iteration=" << elapsed_ms * 1000 / iterations
            << " visited=" << visited << " checksum=" << checksum
            << " index_bytes=" << table.ApproximateMemoryUsage() << '\n';
  return 0;
}

}  // namespace
}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  try {
    return ROCKSDB_NAMESPACE::Run(argc, argv);
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
