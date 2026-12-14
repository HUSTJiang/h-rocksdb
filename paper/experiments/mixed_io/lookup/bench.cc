// Independently check the owner's identity against the writer's map.
// This benchmark times only ReadPackedClasses::Lookup on a frozen image.
#include "table/epoch_slab/read_source_projection.h"
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <random>
#include <unordered_map>
#include <vector>

namespace ep = ROCKSDB_NAMESPACE::epoch;
using Table = ep::ReadPackedClasses;
using Clock = std::chrono::steady_clock;

static void Require(bool ok) {
  if (!ok) std::abort();
}

static uint32_t Owner(const Table& t, uint32_t key) {
  const auto p = t.Lookup(key);
  Require(p.kind == (p.handle ? Table::ProbeKind::kFound : Table::ProbeKind::kAbsent));
  return p.handle;
}

int main(int argc, char** argv) {
  Require(argc == 2);
  const unsigned seed = std::stoul(argv[1]);
  std::mt19937 rng(seed);
  uint64_t checks = 0;
  // Include empty slots with zero tags, non-byte-aligned pairs, COW tails,
  // marker codes, singleton bucket pairs and the general wide-slot path.
  for (unsigned width = 2; width <= 64; ++width) {
    Table table;
    Table::Options options;
    options.half_buckets = width > 56 ? (1U << (64 - width)) : 269U;
    options.handle_bits = static_cast<uint8_t>(width > 32 ? 32 : width);
    options.bucket_salt = seed;
    unsigned offset = 0;
    for (auto h = options.half_buckets; h > 1; h >>= 1) ++offset;
    const auto bits = static_cast<uint8_t>(offset + width - options.handle_bits);
    Require(bits <= 32);
    ep::ReadClassSpec spec{73, bits};
    Require(table.Initialize(spec, options, std::make_shared<ep::ReadProjectionArena>()).ok());
    Require(table.tag_bits() + options.handle_bits == width);
    const auto all = static_cast<uint32_t>(spec.universe() - 1);
    const auto filled = static_cast<uint32_t>((uint64_t{1} << options.handle_bits) - 1);
    std::unordered_map<uint32_t,uint32_t> map;
    const auto count = std::min<uint64_t>(4 * options.half_buckets, spec.universe()*3/4);
    while (map.size() < count) {
      const uint32_t key = rng() & all;
      const uint32_t handle = (rng() & filled) | 1U;
      Require(table.Put(key, handle));
      map[key] = handle;
    }
    Require(!table.has_dirty());
    auto pinned = table;
    for (const auto& entry : map) Require(table.Put(entry.first, 2));
    for (const auto& entry : map) {
      Require(Owner(pinned,entry.first) == entry.second && Owner(table,entry.first) == 2);
      checks += 2;
    }
    for (unsigned i = 0; i < 4096; ++i) {
      const uint32_t c = rng() & all;
      const auto it = map.find(c);
      Require(Owner(pinned,c) == (it == map.end() ? 0 : it->second));
      Require(Owner(table,c) == table.Owner(c));
      checks += 2;
    }
  }
  std::printf("checks %lu\n", static_cast<unsigned long>(checks));
  constexpr unsigned n = 1U << 20;
  for (unsigned width : {12U, 16U, 17U, 19U, 24U, 30U, 31U}) {
    Table table;
    Table::Options options;
    options.half_buckets = 8192;
    options.handle_bits = static_cast<uint8_t>(width - 9);
    options.bucket_salt = seed;
    ep::ReadClassSpec spec{73,22};
    Require(table.Initialize(spec,options,std::make_shared<ep::ReadProjectionArena>()).ok());
    const auto mask = static_cast<unsigned>(spec.universe()-1);
    std::vector<uint32_t> members;
    while (members.size() < 48000) {
      const auto key = rng() & mask;
      if (table.Owner(key)) continue;
      Require(table.Put(key,2 + rng()%5));
      members.push_back(key);
    }
    Require(!table.has_dirty());
    std::vector<uint32_t> queries(n);
    uint64_t oracle = 0;
    for (unsigned i = 0; i < n; ++i) {
      auto& key = queries[i];
      if (i & 1) key = members[rng()%members.size()];
      else do {key = rng() & mask;} while (table.Owner(key));
      const uint32_t expected = table.Owner(key);
      Require(Owner(table,key) == expected && bool(expected) == bool(i&1));
      oracle += expected;
    }
    uint64_t sum = 0;
    const auto begin = Clock::now();
    for (int round = 0; round < 4; ++round)
      for (auto key : queries) sum += table.Lookup(key).handle;
    const auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now()-begin).count();
    Require(sum == 4*oracle);
    std::printf("%u %u %u %lu %lu %lu\n", seed, width, 4*n, static_cast<unsigned long>(sum),
                static_cast<unsigned long>(table.ReferencedBytes()), static_cast<unsigned long>(ns));
  }
}
