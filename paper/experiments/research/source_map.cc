// Frozen three-file comparison. This code exercises an independent directory
// on the M2 keys. It does not implement an LSM or a published system.
#include <sys/mman.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <map>
#include <new>
#include <random>
#include <stdexcept>
#include <string>
#include <vector>

#include "table/epoch_slab/read_capsule.h"
#include "table/epoch_slab/read_hash_protocol.h"
#include "table/epoch_slab/read_source_projection.h"

namespace {
using ROCKSDB_NAMESPACE::epoch::ReadClassSpec;
using ROCKSDB_NAMESPACE::epoch::ReadHashProtocol;
constexpr uint32_t n = 100000;
constexpr size_t pages = 119, budget = pages * 4096, buckets = 80400;
static_assert(buckets % 2 == 0, "alternate bucket has opposite parity");

void check(bool ok, const char* why) {
  if (!ok) throw std::runtime_error(why);
}

uint64_t mix(uint64_t x) {
  x = (x ^ (x >> 30)) * UINT64_C(0xbf58476d1ce4e5b9);
  x = (x ^ (x >> 27)) * UINT64_C(0x94d049bb133111eb);
  return x ^ (x >> 31);
}

std::string key(uint64_t id, uint64_t seed) {
  std::string k(16, 0);
  for (int i = 0; i < 8; ++i) {
    k[7 - i] = char(mix(id + seed) >> (8 * i));
    k[15 - i] = char(id >> (8 * i));
  }
  return k;
}

struct Slot {
  uint16_t fp = 0;
  uint8_t source = 0;
};
using Row = std::array<Slot, 4>;
using Ids = std::array<uint8_t, 4>;
struct Extra {
  uint32_t bucket;
  Slot slot;
};
struct Record {
  uint64_t hash;
  uint8_t source;
};
struct Query {
  uint64_t hash;
  uint8_t files;
  bool deleted;
};

// This fixture has exactly three equally sized files. All fifteen
// multisets of four IDs therefore fit into one four-bit code.
template <unsigned width>
struct Directory {
  static_assert(width == 5 || width == 6);
  uint64_t files[3] = {17, 14, 11};
  std::array<Ids, 15> decode{};
  uint32_t fp_bits, count = 0;
  std::array<std::array<uint8_t, width>, buckets> words{};
  std::array<Extra, width == 6 ? 512 : 10240> extra{};

  explicit Directory(unsigned bits) : fp_bits(bits) {
    check(bits == width * 2 - 2 || bits == width * 2 - 1, "width");
    int i = 0;
    for (uint8_t a = 0; a < 3; ++a)
      for (uint8_t b = a; b < 3; ++b)
        for (uint8_t c = b; c < 3; ++c)
          for (uint8_t d = c; d < 3; ++d)
            decode.at(i++) = {a, b, c, d};
    check(i == 15, "combination count");
  }
  uint16_t fingerprint(uint64_t hash) const {
    // Preserve both bucket addresses across all variants. Zero is empty.
    const auto fp = uint16_t((hash >> 32) & ((1U << fp_bits) - 1));
    return fp ? fp : 32;
  }
  static uint32_t first(uint64_t hash) {
    return (uint64_t(uint32_t(hash)) * buckets) >> 32;
  }
  static uint32_t alternate(uint32_t b, uint16_t fp) {
    // An odd reflection on an even ring is a fixed-point-free involution.
    // Five bits fix the two possible buckets at either fingerprint width.
    const uint32_t offset = (mix((fp & 31U) + 37) % buckets) | 1U;
    return (offset + buckets - b) % buckets;
  }
  void pack(size_t index, Row row) {
    std::sort(row.begin(), row.end(), [](Slot a, Slot b) {
      return a.source < b.source;
    });
    Ids ids{};
    uint64_t value = 0;
    for (int i = 0; i < 4; ++i) {
      ids[i] = row[i].source;
      value |= uint64_t(row[i].fp) << (i * fp_bits);
    }
    if (fp_bits == width * 2 - 1) {
      const auto it = std::find(decode.begin(), decode.end(), ids);
      check(it != decode.end(), "invalid source tuple");
      value |= uint64_t(it - decode.begin()) << (8 * width - 4);
    } else {
      for (int i = 0; i < 4; ++i)
        value |= uint64_t(ids[i]) << (8 * width - 8 + 2 * i);
    }
    auto& word = words.at(index);
    for (unsigned j = 0; j < width; ++j) word[j] = value >> (8 * j);
    const auto actual = unpack(index);
    for (int j = 0; j < 4; ++j)
      check(actual[j].source == ids[j] && actual[j].fp == row[j].fp,
            "bucket round trip");
  }
  Row unpack(size_t index) const {
    uint64_t value = 0;
    for (unsigned j = 0; j < width; ++j) value |= uint64_t(words[index][j]) << (8 * j);
    Row row{};
    for (int i = 0; i < 4; ++i) {
      row[i].source = fp_bits == width * 2 - 1 ? decode.at(value >> (8 * width - 4))[i]
                                     : (value >> (8 * width - 8 + 2 * i)) & 3U;
      row[i].fp = (value >> (fp_bits * i)) & ((1U << fp_bits) - 1);
    }
    return row;
  }
  bool build(const std::vector<Record>& records, uint32_t seed) {
    std::vector<Row> staging(buckets);
    std::mt19937_64 rng(seed);
    for (const auto& r : records) {
      Slot x{fingerprint(r.hash), r.source};
      uint32_t b = first(r.hash);
      check(alternate(alternate(b, x.fp), x.fp) == b, "alternate");
      for (unsigned step = 0;; ++step) {
        auto& row = staging.at(b);
        auto vacant = std::find_if(row.begin(), row.end(),
                                   [](Slot s) { return !s.fp; });
        if (vacant != row.end()) {
          *vacant = x;
          break;
        }
        if (step == 1024) {
          if (count < extra.size()) extra[count] = {b, x};
          ++count;
          break;
        }
        if (step) std::swap(x, row[rng() & 3]);
        b = alternate(b, x.fp);
      }
    }
    if (count > extra.size()) return false;
    std::sort(extra.begin(), extra.begin() + count, [](Extra a, Extra b) {
      return a.bucket < b.bucket;
    });
    size_t total = count;
    for (size_t i = 0; i < buckets; ++i) {
      pack(i, staging[i]);
      for (const auto& x : staging[i]) total += (x.fp != 0);
    }
    check(total == records.size(), "lost entry");
    return true;
  }
  unsigned lookup(uint64_t hash) const {
    const uint16_t fp = fingerprint(hash);
    const uint32_t b = first(hash);
    unsigned mask = 0;
    for (uint32_t index : {b, alternate(b, fp)}) {
      for (auto x : unpack(index))
        if (x.fp == fp) mask |= 1U << x.source;
      auto end = extra.begin() + count;
      auto it = std::lower_bound(extra.begin(), end, index, [](Extra a, uint32_t i) {
        return a.bucket < i;
      });
      while (it != end && it->bucket == index) {
        if (it->slot.fp == fp) mask |= 1U << it->slot.source;
        ++it;
      }
    }
    return mask;
  }
};


template <typename Lookup>
void census(unsigned seed, const char* layout, const char* mode,
            const std::vector<Query>& positive,
            const std::vector<uint64_t>& absent,
            uint64_t signature, size_t bytes, size_t object, size_t overflow, Lookup get,
            bool all_versions) {
  uint32_t exact = 0, negative = 0, tombstones = 0, exact_tombstones = 0;
  uint64_t false_files = 0;
  for (const auto& q : positive) {
    unsigned found = get(q.hash);
    check(found > 0 && found < 8, "missed upper member");
    if (all_versions) check((found & q.files) == q.files, "missing source");
    const int first = __builtin_ctz(found), expected = __builtin_ctz(q.files);
    check(first <= expected, "skipped head");
    exact += first == expected;
    tombstones += q.deleted;
    exact_tombstones += q.deleted && first == expected;
  }
  for (auto h : absent) {
    const unsigned files = get(h);
    negative += files != 0;
    false_files += __builtin_popcount(files);
  }
  std::cout << seed << ',' << layout << ',' << mode << ',' << positive.size()
            << ',' << tombstones << ',' << exact_tombstones << ',' << signature
            << ',' << absent.size() << ',' << exact << ',' << negative << ','
            << (all_versions ? std::to_string(false_files) : "") << ','
            << bytes << ','
            << (object ? std::to_string(object) : "") << ','
            << (object ? std::to_string(overflow) : "") << '\n';
}

template <unsigned width>
void compare(const std::vector<Record>& records, unsigned seed, const char* layout,
             const std::vector<Query>& positive, const std::vector<uint64_t>& absent,
             uint64_t sig) {
  static_assert(sizeof(Directory<width>) <= budget, "directory over cap");
  for (unsigned bits : {width * 2 - 2, width * 2 - 1}) {
    void* block = mmap(nullptr, budget, PROT_READ | PROT_WRITE,
                       MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    check(block != MAP_FAILED, "mmap");
    std::memset(block, 0, budget);
    auto* dir = new (block) Directory<width>(bits);
    const std::string mode = (bits % 2 ? "combined_" : "fixed_") + std::to_string(bits);
    if (!dir->build(records, seed)) {
      std::cout << seed << ',' << layout << ',' << mode << ',' << positive.size()
                << ",,," << sig << ',' << absent.size() << ",,,," << budget << ','
                << sizeof(*dir) << ',' << dir->count << '\n';
      check(munmap(block, budget) == 0, "munmap");
      continue;
    }
    std::array<unsigned char, pages> resident{};
    check(mincore(block, budget, resident.data()) == 0, "mincore");
    for (auto p : resident) check((p & 1) != 0, "page missing");
    check(mprotect(block, budget, PROT_READ) == 0, "mprotect");
    census(seed, layout, mode.c_str(), positive, absent,
           sig, budget, sizeof(*dir), dir->count, [dir](uint64_t h) { return dir->lookup(h); }, true);
    check(munmap(block, budget) == 0, "munmap");
  }
}

void replay(uint32_t seed, bool versions) {
  ReadHashProtocol protocol;
  std::mt19937_64 generator(seed);
  std::array<uint64_t, 4> keys{};
  for (auto& w : keys) w = generator();
  protocol.cf_id = 1;
  protocol.normalization_id = 0;
  protocol.SetKeys(keys);
  ReadClassSpec spec{uint32_t(keys[2] ^ keys[3]), 22};
  const char* layout = versions ? "versions" : "unique";
  std::string low, high;
  std::map<std::string, Query> truth;
  std::vector<Record> records;
  std::vector<uint8_t> owners(1U << 22);
  for (uint8_t file = 0; file < 3; ++file) {
    std::vector<std::string> contents;
    const uint8_t source = 2 - file;
    for (uint64_t j = 0; j < n; ++j)
      contents.push_back(key(versions && j < n / 2 ? j : file * n + j, seed));
    std::sort(contents.begin(), contents.end());
    low = std::max(low, contents.front());
    high = file ? std::min(high, contents.back()) : contents.back();
    for (const auto& k : contents) {
      const auto h = protocol.Hash(k).coefficient;
      auto& q = truth[k];
      q.hash = h;
      q.files |= 1U << source;
      uint64_t id = 0;
      for (int i = 8; i < 16; ++i) id = (id << 8) | uint8_t(k[i]);
      q.deleted = versions && !source && id < n / 2 && id % 5 == 0;
      records.push_back({h, source});
      owners[spec.ClassOf(uint32_t(h))] = 1U << source;
    }
  }
  std::vector<Query> positive;
  for (auto& p : truth) positive.push_back(p.second);
  check(positive.size() == (versions ? 2 : 3) * n, "distinct count");
  std::vector<uint64_t> absent;
  uint64_t sig = 14695981039346656037ULL;
  for (uint64_t index = 0; absent.size() < 65536; ++index) {
    std::string k = key((1ULL << 48) + index, seed);
    if (k < low || k > high) continue;
    check(!truth.count(k), "member in negative sample");
    for (unsigned char c : k) sig = (sig ^ c) * 1099511628211ULL;
    absent.push_back(protocol.Hash(k).coefficient);
  }

  // Reconstruct the production source projection from M2 capsule identities.
  namespace epoch = ROCKSDB_NAMESPACE::epoch;
  using Editor = epoch::ReadSourceProjectionEditor;
  using Projection = epoch::ReadSourceProjection;
  std::array<epoch::ReadCapsuleOutput, 3> capsules;
  std::vector<Editor::Evidence> evidence;
  uint64_t total = 0;
  for (unsigned source = 0; source < 3; ++source) {
    auto& capsule = capsules[source];
    epoch::ReadCapsuleBuilder builder(1);
    for (auto record : records)
      if (record.source == source)
        check(builder.Add(0, uint32_t(record.hash)).ok(), "add");
    auto& binding = capsule.binding;
    binding.cf_id = protocol.cf_id;
    binding.file_number = 17 - 3 * source;
    binding.hash_protocol_generation = 1;
    binding.projection_scopes = binding.coverage_count = 1;
    check(builder.Finish(binding, &capsule.bytes).ok(), "finish");
    check(capsule.view.Decode(capsule.bytes, binding).ok(), "decode");
    total += capsule.view.identities();
    evidence.push_back({binding.file_number, &capsule.view, 0, 1});
  }
  auto arena = std::make_shared<epoch::ReadProjectionArena>();
  Editor editor;
  epoch::ReadPackedClasses::Options geometry;
  geometry.half_buckets = (total * 10 + 71) / 72;
  geometry.bucket_salt = keys[3];
  check(editor.Rebuild(0, spec, geometry, {1, 1, 1}, evidence, arena, true).ok(), "rebuild");
  auto projection = editor.Seal();
  auto lookup = [&](uint64_t h) -> unsigned {
    const auto probe = projection->LookupIdentity(uint32_t(h));
    unsigned result = 0;
    if (probe.branch == Projection::Branch::kProven) {
      check(probe.canonical_position < 3, "position");
      check(probe.file_number == 17 - 3 * probe.canonical_position, "file");
      result = 1U << probe.canonical_position;
    } else check(probe.branch == Projection::Branch::kCleanMiss, "fallback");
    check(result == owners[spec.ClassOf(uint32_t(h))], "oracle");
    return result;
  };
  census(seed, layout, "class_b22", positive, absent, sig, arena->live_bytes(),
         0, 0, lookup, false);
  compare<6>(records, seed, layout, positive, absent, sig);
  compare<5>(records, seed, layout, positive, absent, sig);
}
}  // namespace

int main() {
  check(sysconf(_SC_PAGESIZE) == 4096, "4096-byte pages required");
  std::cout << "seed,layout,mode,members,tombstones,exact_tombstones,negative_fnv1a64,"
               "negatives,exact_first,negative_candidate,negative_files,"
               "directory_bytes,object_bytes,overflow_entries\n";
  for (uint32_t seed : {101, 202, 303, 43001, 43013, 43037}) {
    replay(seed, false);
    replay(seed, true);
  }
}
