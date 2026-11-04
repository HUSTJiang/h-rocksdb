// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).

#include "delta/gdct_delete_memtable.h"

#include <algorithm>
#include <cstdint>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <random>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "db/dbformat.h"
#include "db/memtable.h"
#include "memory/arena.h"
#include "port/stack_trace.h"
#include "rocksdb/options.h"
#include "table/scoped_arena_iterator.h"
#include "test_util/sync_point.h"
#include "test_util/testharness.h"

namespace ROCKSDB_NAMESPACE {
namespace {

std::string DeltaKey(uint32_t offset, uint64_t eventseq = 1, uint32_t dbid = 1,
                     uint32_t relid = 2, uint64_t cuid = 3) {
  std::string key;
  const auto append_be = [&key](uint64_t value, unsigned bytes) {
    for (unsigned i = bytes; i > 0; --i) {
      key.push_back(static_cast<char>(value >> (8 * (i - 1))));
    }
  };
  append_be(dbid, 4);
  append_be(relid, 4);
  append_be(cuid, 8);
  append_be(offset, 4);
  append_be(eventseq, 8);
  return key;
}

std::string InternalKeyFor(const std::string& key, SequenceNumber seq,
                           ValueType type = kTypeDeletion) {
  return InternalKey(key, seq, type).Encode().ToString();
}

std::vector<SequenceNumber> ReadSequences(const GDCTDeleteMemTable& table,
                                          const Slice& key,
                                          SequenceNumber max_seq) {
  const auto sequences = table.GetSequences(key, max_seq);
  return {sequences.begin(), sequences.end()};
}

void ExpectIteratorRows(InternalIterator* iter,
                        std::vector<std::string> expected,
                        const InternalKeyComparator& comparator) {
  std::sort(expected.begin(), expected.end(),
            [&](const std::string& lhs, const std::string& rhs) {
              return comparator.Compare(lhs, rhs) < 0;
            });
  iter->SeekToFirst();
  for (const auto& key : expected) {
    ASSERT_TRUE(iter->Valid());
    EXPECT_EQ(iter->key().ToString(), key);
    iter->Next();
  }
  EXPECT_FALSE(iter->Valid());
  iter->SeekToLast();
  for (auto key = expected.rbegin(); key != expected.rend(); ++key) {
    ASSERT_TRUE(iter->Valid());
    EXPECT_EQ(iter->key().ToString(), *key);
    iter->Prev();
  }
  EXPECT_FALSE(iter->Valid());
  for (const auto& key : expected) {
    iter->Seek(key);
    ASSERT_TRUE(iter->Valid());
    EXPECT_EQ(iter->key().ToString(), key);
    iter->SeekForPrev(key);
    ASSERT_TRUE(iter->Valid());
    EXPECT_EQ(iter->key().ToString(), key);
  }
  ASSERT_OK(iter->status());
}

TEST(GDCTDeleteMemTableTest, ExplicitCuBoundsPruneOtherTablesAndSeekBothWays) {
  InternalKeyComparator comparator(BytewiseComparator());
  GDCTDeleteMemTable table(comparator);
  std::vector<std::string> selected;
  for (uint32_t db : {1U, 2U}) {
    for (uint32_t rel : {1U, 2U}) {
      for (uint64_t cuid : {2U, 3U, 4U}) {
        for (uint32_t offset : {0U, 255U, 256U, UINT32_MAX}) {
          const auto key = DeltaKey(offset, 1, db, rel, cuid);
          ASSERT_TRUE(table.Add(key, 10));
          ASSERT_TRUE(table.Add(key, 20));
          if (db == 1 && rel == 2 && cuid == 3) {
            selected.push_back(InternalKeyFor(key, 10));
            selected.push_back(InternalKeyFor(key, 20));
          }
        }
      }
    }
  }
  const std::string begin = DeltaKey(0, 1, 1, 2, 3).substr(0, 16);
  const std::string end = DeltaKey(0, 1, 1, 2, 4).substr(0, 16);
  const Slice lower(begin), upper(end);
  ReadOptions options;
  options.iterate_lower_bound = &lower;
  options.iterate_upper_bound = &upper;
  Arena arena;
  ScopedArenaIterator iter(table.NewIterator(options, &arena));
  ExpectIteratorRows(iter.get(), selected, comparator);
}

TEST(GDCTDeleteMemTableTest, BoundsInsideKeysKeepBothBoundaryNamespaces) {
  InternalKeyComparator comparator(BytewiseComparator());
  GDCTDeleteMemTable table(comparator);
  std::vector<std::string> candidates;
  for (uint64_t cuid : {2U, 3U, 4U, 5U}) {
    for (uint32_t offset : {0U, 10U, 20U}) {
      const auto key = DeltaKey(offset, 1, 1, 2, cuid);
      ASSERT_TRUE(table.Add(key, 40));
      if (cuid == 3 || cuid == 4) {
        candidates.push_back(InternalKeyFor(key, 40));
      }
    }
  }
  const auto begin = DeltaKey(10, 1, 1, 2, 3);
  const auto end = DeltaKey(10, 1, 1, 2, 4);
  const Slice lower(begin), upper(end);
  ReadOptions options;
  options.iterate_lower_bound = &lower;
  options.iterate_upper_bound = &upper;
  Arena arena;
  ScopedArenaIterator iter(table.NewIterator(options, &arena));
  // Exact user-key bounds are enforced outside this synthetic iterator.
  // Keeping offset zero in the upper CU is essential: it lies below `end`.
  ExpectIteratorRows(iter.get(), candidates, comparator);
}

TEST(GDCTDeleteMemTableTest, PartialByteBoundsNeverLoseInRangeLogicalDeletes) {
  InternalKeyComparator comparator(BytewiseComparator());
  GDCTDeleteMemTable table(comparator);
  std::vector<std::string> keys;
  for (uint32_t db : {0U, 1U, 2U, 0x80000000U, UINT32_MAX}) {
    for (uint32_t rel : {1U, 2U}) {
      for (uint64_t cuid : {3U, 4U}) {
        for (uint32_t offset : {0U, 7U}) {
          keys.push_back(DeltaKey(offset, 1, db, rel, cuid));
          ASSERT_TRUE(table.Add(keys.back(), 50));
        }
      }
    }
  }
  const auto anchor = DeltaKey(7, 1, 1, 2, 3);
  std::vector<std::string> bounds = {"", std::string(1, '\x80'),
                                     std::string(1, '\xff')};
  for (size_t len : {1U, 4U, 8U, 15U, 16U, 17U, 20U, 28U}) {
    bounds.push_back(anchor.substr(0, len));
  }
  for (const auto& begin : bounds) {
    for (const auto& end : bounds) {
      const Slice lower(begin), upper(end);
      ReadOptions options;
      options.iterate_lower_bound = &lower;
      options.iterate_upper_bound = &upper;
      std::set<std::string> expected, actual;
      for (const auto& key : keys) {
        if (Slice(key).compare(lower) >= 0 && Slice(key).compare(upper) < 0) {
          expected.insert(key);
        }
      }
      Arena arena;
      ScopedArenaIterator iter(table.NewIterator(options, &arena));
      for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
        const Slice user_key = ExtractUserKey(iter->key());
        if (user_key.compare(lower) >= 0 && user_key.compare(upper) < 0) {
          actual.insert(user_key.ToString());
        }
      }
      ASSERT_OK(iter->status());
      EXPECT_EQ(actual, expected);
      actual.clear();
      for (iter->SeekToLast(); iter->Valid(); iter->Prev()) {
        const Slice user_key = ExtractUserKey(iter->key());
        if (user_key.compare(lower) >= 0 && user_key.compare(upper) < 0) {
          actual.insert(user_key.ToString());
        }
      }
      ASSERT_OK(iter->status());
      EXPECT_EQ(actual, expected);
    }
  }
}

TEST(GDCTDeleteMemTableTest, BoundSlicesCanChangeBeforeReseek) {
  InternalKeyComparator comparator(BytewiseComparator());
  GDCTDeleteMemTable table(comparator);
  const auto first = DeltaKey(0, 1, 1, 1, 3);
  const auto second = DeltaKey(0, 1, 1, 2, 3);
  const auto later = DeltaKey(7, 1, 1, 2, 3);
  ASSERT_TRUE(table.Add(first, 1));
  ASSERT_TRUE(table.Add(second, 2));
  const auto a = first.substr(0, 16);
  const auto b = second.substr(0, 16);
  const auto c = DeltaKey(0, 1, 1, 3, 3).substr(0, 16);
  Slice lower(a), upper(b);
  ReadOptions options;
  options.iterate_lower_bound = &lower;
  options.iterate_upper_bound = &upper;
  Arena arena;
  ScopedArenaIterator iter(table.NewIterator(options, &arena));
  ExpectIteratorRows(iter.get(), {InternalKeyFor(first, 1)}, comparator);
  lower = Slice(b);
  upper = Slice(c);
  ASSERT_TRUE(table.Add(later, 3));
  ExpectIteratorRows(iter.get(), {InternalKeyFor(second, 2),
                                 InternalKeyFor(later, 3)}, comparator);
}

TEST(GDCTDeleteMemTableTest, OneSidedAndAbsentBoundsKeepAllRequiredNamespaces) {
  InternalKeyComparator comparator(BytewiseComparator());
  GDCTDeleteMemTable table(comparator);
  const auto a = DeltaKey(0, 1, 1, 1, 3);
  const auto b = DeltaKey(0, 1, 1, 2, 3);
  const auto c = DeltaKey(0, 1, 1, 3, 3);
  for (const auto& key : {a, b, c}) {
    ASSERT_TRUE(table.Add(key, 10));
  }
  const auto middle = b.substr(0, 16);
  const Slice bound(middle);
  for (int mode = 0; mode < 3; ++mode) {
    ReadOptions options;
    options.prefix_same_as_start = true;
    options.iterate_lower_bound = mode == 1 ? &bound : nullptr;
    options.iterate_upper_bound = mode == 2 ? &bound : nullptr;
    std::vector<std::string> expected;
    for (const auto& key : {a, b, c}) {
      if ((mode != 1 || key >= middle) && (mode != 2 || key < middle)) {
        expected.push_back(InternalKeyFor(key, 10));
      }
    }
    Arena arena;
    ScopedArenaIterator iter(table.NewIterator(options, &arena));
    ExpectIteratorRows(iter.get(), expected, comparator);
  }
}

TEST(GDCTDeleteMemTableTest, OffsetRunsPreserveHolesAndBridgeOutOfOrderAdds) {
  InternalKeyComparator comparator(BytewiseComparator());
  GDCTDeleteMemTable table(comparator);
  for (uint32_t offset : {4U, 2U, 6U}) {
    ASSERT_TRUE(table.Add(DeltaKey(offset), 50));
  }
  EXPECT_EQ(table.NumRuns(), 3U);
  EXPECT_FALSE(table.Contains(DeltaKey(3), 50));
  EXPECT_FALSE(table.Contains(DeltaKey(5), 50));

  ASSERT_TRUE(table.Add(DeltaKey(3), 50));
  EXPECT_EQ(table.NumRuns(), 2U);
  ASSERT_TRUE(table.Add(DeltaKey(5), 50));
  EXPECT_EQ(table.NumRuns(), 1U);
  ASSERT_TRUE(table.Add(DeltaKey(0), 50));
  EXPECT_EQ(table.NumRuns(), 2U);
  EXPECT_EQ(table.NumGroups(), 1U);
  EXPECT_EQ(table.NumEntries(), 6U);
  for (uint32_t offset : {0U, 2U, 3U, 4U, 5U, 6U}) {
    EXPECT_TRUE(table.Contains(DeltaKey(offset), 50));
    EXPECT_FALSE(table.Add(DeltaKey(offset), 50));
  }
  EXPECT_FALSE(table.Contains(DeltaKey(1), 50));
  EXPECT_FALSE(table.Contains(DeltaKey(7), 50));
  EXPECT_EQ(table.NumEntries(), 6U);
}

TEST(GDCTDeleteMemTableTest, ScopeEventSequenceAndDeleteHistoryStayDistinct) {
  InternalKeyComparator comparator(BytewiseComparator());
  GDCTDeleteMemTable table(comparator);
  const std::string key = DeltaKey(7);
  for (SequenceNumber seq : {50U, 10U, 90U}) {
    ASSERT_TRUE(table.Add(key, seq));
  }
  const std::vector<std::string> other_keys = {
      DeltaKey(7, 2), DeltaKey(7, 1, 9), DeltaKey(7, 1, 1, 9),
      DeltaKey(7, 1, 1, 2, 9)};
  for (const auto& other : other_keys) {
    EXPECT_TRUE(ReadSequences(table, other, kMaxSequenceNumber).empty());
    ASSERT_TRUE(table.Add(other, 70));
    EXPECT_EQ(ReadSequences(table, other, kMaxSequenceNumber),
              (std::vector<SequenceNumber>{70}));
    EXPECT_FALSE(table.Contains(other, 50));
  }
  EXPECT_EQ(ReadSequences(table, key, kMaxSequenceNumber),
            (std::vector<SequenceNumber>{90, 50, 10}));
  EXPECT_EQ(ReadSequences(table, key, 50),
            (std::vector<SequenceNumber>{50, 10}));
  EXPECT_EQ(ReadSequences(table, key, 49), (std::vector<SequenceNumber>{10}));
  EXPECT_TRUE(ReadSequences(table, key, 9).empty());
  EXPECT_FALSE(table.Contains(key, 70));
  EXPECT_FALSE(table.Add(key, 50));
  EXPECT_EQ(table.NumEntries(), 7U);
  EXPECT_EQ(table.NumGroups(), 7U);
}

TEST(GDCTDeleteMemTableTest, PersistentRunsRoundTripAndReplayIdempotently) {
  InternalKeyComparator comparator(BytewiseComparator());
  GDCTDeleteMemTable source(comparator), restored(comparator);
  std::set<std::pair<std::string, SequenceNumber>> expected;
  for (uint32_t dbid : {1U, 9U}) {
    for (uint32_t relid : {2U, 7U}) {
      for (uint64_t eventseq : {0ULL, 10000000000ULL}) {
        for (SequenceNumber seq : {7U, 33U}) {
          for (uint32_t offset : {0U, 1U, 2U, 4U, 255U, 256U,
                                  std::numeric_limits<uint32_t>::max()}) {
            const auto key = DeltaKey(offset, eventseq, dbid, relid);
            ASSERT_TRUE(source.Add(key, seq));
            expected.emplace(key, seq);
          }
        }
      }
    }
  }
  std::string encoded;
  source.EncodeTo(&encoded);
  SequenceNumber minimum;
  ASSERT_OK(GDCTDeleteMemTable::ValidateEncoded(encoded, &minimum));
  ASSERT_EQ(minimum, 7U);
  ASSERT_LT(encoded.size(), expected.size() * (kDeltaBinaryKeySize + 8));
  for (int replay = 0; replay != 3; ++replay) {
    ASSERT_OK(restored.ApplyEncoded(encoded));
    ASSERT_EQ(restored.NumEntries(), expected.size());
    ASSERT_EQ(restored.NumGroups(), source.NumGroups());
    ASSERT_EQ(restored.NumRuns(), source.NumRuns());
    ASSERT_EQ(restored.MinSequenceNumber(), 7U);
    for (const auto& item : expected) {
      ASSERT_TRUE(restored.Contains(item.first, item.second));
    }
    ASSERT_FALSE(restored.Contains(DeltaKey(3, 0), 7));
  }
  std::string reencoded;
  restored.EncodeTo(&reencoded);
  ASSERT_EQ(encoded, reencoded);
}

TEST(GDCTDeleteMemTableTest, PersistentApplyMergesOverlappingRunsWithoutExpansion) {
  InternalKeyComparator comparator(BytewiseComparator());
  GDCTDeleteMemTable first(comparator), second(comparator);
  for (uint32_t offset = 0; offset < 2048; ++offset) {
    ASSERT_TRUE(first.Add(DeltaKey(offset), 11));
  }
  for (uint32_t offset = 1024; offset < 3072; ++offset) {
    ASSERT_TRUE(second.Add(DeltaKey(offset), 11));
    ASSERT_TRUE(second.Add(DeltaKey(offset), 22));
  }
  std::string encoded;
  second.EncodeTo(&encoded);
  ASSERT_OK(first.ApplyEncoded(encoded));
  ASSERT_EQ(first.NumEntries(), 3072U + 2048U);
  ASSERT_EQ(first.NumRuns(), 12U + 8U);
  ASSERT_EQ(first.NumGroups(), 12U + 8U);
  ASSERT_OK(first.ApplyEncoded(encoded));
  ASSERT_EQ(first.NumEntries(), 3072U + 2048U);
  for (uint32_t offset = 0; offset < 4096; ++offset) {
    ASSERT_EQ(first.Contains(DeltaKey(offset), 11), offset < 3072);
    ASSERT_EQ(first.Contains(DeltaKey(offset), 22),
              offset >= 1024 && offset < 3072);
  }
}

TEST(GDCTDeleteMemTableTest, PersistentCorruptionDoesNotPublishPartialDeletes) {
  InternalKeyComparator comparator(BytewiseComparator());
  GDCTDeleteMemTable source(comparator), restored(comparator);
  ASSERT_TRUE(source.Add(DeltaKey(10), 90));
  ASSERT_TRUE(source.Add(DeltaKey(1000, 5, 2), 100));
  ASSERT_TRUE(restored.Add(DeltaKey(77), 3));
  std::string encoded;
  source.EncodeTo(&encoded);
  for (size_t length = 0; length < encoded.size(); ++length) {
    ASSERT_TRUE(restored.ApplyEncoded(Slice(encoded.data(), length))
                    .IsCorruption());
    ASSERT_EQ(restored.NumEntries(), 1U);
    ASSERT_EQ(restored.MinSequenceNumber(), 3U);
    ASSERT_FALSE(restored.Contains(DeltaKey(10), 90));
  }
  std::string trailing = encoded + "x";
  ASSERT_TRUE(restored.ApplyEncoded(trailing).IsCorruption());
  std::string bad_version = encoded;
  bad_version[7] = '2';
  ASSERT_TRUE(restored.ApplyEncoded(bad_version).IsCorruption());
  ASSERT_EQ(restored.NumEntries(), 1U);
  ASSERT_OK(restored.ApplyEncoded(encoded));
  ASSERT_EQ(restored.NumEntries(), 3U);
}

TEST(GDCTDeleteMemTableTest, OffsetEndpointsDoNotWrapRuns) {
  InternalKeyComparator comparator(BytewiseComparator());
  GDCTDeleteMemTable table(comparator);
  const uint32_t last = std::numeric_limits<uint32_t>::max();
  for (uint32_t offset : {last, 0U, last - 2, last - 1, 1U}) {
    ASSERT_TRUE(table.Add(DeltaKey(offset), 100));
  }
  EXPECT_EQ(table.NumEntries(), 5U);
  EXPECT_EQ(table.NumRuns(), 2U);
  EXPECT_FALSE(table.Contains(DeltaKey(2), 100));
  EXPECT_FALSE(table.Contains(DeltaKey(last - 3), 100));

  Arena arena;
  ScopedArenaIterator iter(table.NewIterator(&arena));
  std::vector<uint32_t> offsets = {0, 1, last - 2, last - 1, last};
  iter->SeekToFirst();
  for (uint32_t offset : offsets) {
    ASSERT_TRUE(iter->Valid());
    EXPECT_EQ(iter->key().ToString(), InternalKeyFor(DeltaKey(offset), 100));
    iter->Next();
  }
  EXPECT_FALSE(iter->Valid());
  iter->SeekToLast();
  for (auto offset = offsets.rbegin(); offset != offsets.rend(); ++offset) {
    ASSERT_TRUE(iter->Valid());
    EXPECT_EQ(iter->key().ToString(), InternalKeyFor(DeltaKey(*offset), 100));
    iter->Prev();
  }
  EXPECT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
}

TEST(GDCTDeleteMemTableTest, RangeCountPreservesInternalKeyBoundaries) {
  InternalKeyComparator comparator(BytewiseComparator());
  GDCTDeleteMemTable table(comparator);
  std::vector<std::string> entries;
  const auto add = [&](const std::string& key, SequenceNumber sequence) {
    EXPECT_TRUE(table.Add(key, sequence));
    entries.push_back(InternalKeyFor(key, sequence));
  };
  // One dense range crosses the physical 256-offset bucket boundary, with
  // additional delete versions and an independent event at boundary keys.
  for (uint32_t offset = 250; offset <= 270; ++offset) {
    add(DeltaKey(offset), 50);
  }
  add(DeltaKey(255), 90);
  add(DeltaKey(265), 90);
  add(DeltaKey(258, 2), 60);
  add(DeltaKey(std::numeric_limits<uint32_t>::max()), 50);
  add(DeltaKey(255, 1, 9), 70);
  std::vector<std::string> bounds = {
      InternalKeyFor("", kMaxSequenceNumber),
      InternalKeyFor(DeltaKey(0).substr(0, 16), kMaxSequenceNumber),
      InternalKeyFor(DeltaKey(251), kMaxSequenceNumber),
      InternalKeyFor(DeltaKey(255), 90, kTypeValue),
      InternalKeyFor(DeltaKey(255), 90),
      InternalKeyFor(DeltaKey(255), 60),
      InternalKeyFor(DeltaKey(255), 50),
      InternalKeyFor(DeltaKey(255), 49),
      InternalKeyFor(DeltaKey(258, 2), 60),
      InternalKeyFor(DeltaKey(265), 50),
      InternalKeyFor(DeltaKey(std::numeric_limits<uint32_t>::max()), 50),
      InternalKeyFor(DeltaKey(0, 1, 1, 2, 4).substr(0, 16), kMaxSequenceNumber),
      InternalKeyFor(DeltaKey(0, 1, 10), kMaxSequenceNumber)};
  for (const auto& start : bounds) {
    for (const auto& limit : bounds) {
      uint64_t expected = 0;
      for (const auto& entry : entries) {
        if (comparator.Compare(entry, start) >= 0 &&
            comparator.Compare(entry, limit) < 0) {
          ++expected;
        }
      }
      EXPECT_EQ(table.ApproximateNumEntries(start, limit), expected)
          << "start=" << Slice(start).ToString(true)
          << " limit=" << Slice(limit).ToString(true);
    }
  }
}

TEST(GDCTDeleteMemTableTest, IteratorMatchesNativeInternalOrderingAndSeeks) {
  InternalKeyComparator comparator(BytewiseComparator());
  GDCTDeleteMemTable table(comparator);
  // Event sequence belongs after offset in user-key order; delete sequence
  // belongs after the entire user key and sorts in descending order.
  const std::vector<std::pair<std::string, SequenceNumber>> entries = {
      {DeltaKey(8), 10},
      {DeltaKey(2, 9), 40},
      {DeltaKey(2), 10},
      {DeltaKey(8, 9), 40},
      {DeltaKey(2), 90},
      {DeltaKey(3), 10},
      {DeltaKey(1, 1, 2), 20},
      {DeltaKey(1, 1, 1, 3), 20},
      {DeltaKey(1, 1, 1, 2, 4), 20}};
  std::vector<std::string> expected;
  for (const auto& entry : entries) {
    ASSERT_TRUE(table.Add(entry.first, entry.second));
    expected.push_back(InternalKeyFor(entry.first, entry.second));
  }
  const auto less = [&comparator](const std::string& a, const std::string& b) {
    return comparator.Compare(a, b) < 0;
  };
  std::sort(expected.begin(), expected.end(), less);

  Arena arena;
  ScopedArenaIterator iter(table.NewIterator(&arena));
  EXPECT_FALSE(iter->Valid());
  iter->SeekToFirst();
  for (const auto& key : expected) {
    ASSERT_TRUE(iter->Valid());
    EXPECT_EQ(iter->key().ToString(), key);
    EXPECT_TRUE(iter->value().empty());
    EXPECT_FALSE(iter->IsKeyPinned());
    ParsedInternalKey parsed;
    ASSERT_OK(ParseInternalKey(iter->key(), &parsed, false));
    EXPECT_EQ(parsed.type, kTypeDeletion);
    iter->Next();
  }
  EXPECT_FALSE(iter->Valid());
  iter->SeekToLast();
  for (auto key = expected.rbegin(); key != expected.rend(); ++key) {
    ASSERT_TRUE(iter->Valid());
    EXPECT_EQ(iter->key().ToString(), *key);
    iter->Prev();
  }
  EXPECT_FALSE(iter->Valid());

  std::vector<std::string> targets = expected;
  targets.push_back(InternalKeyFor(DeltaKey(0), kMaxSequenceNumber));
  targets.push_back(InternalKeyFor(DeltaKey(2), 50));
  targets.push_back(InternalKeyFor(DeltaKey(2), 90, kTypeValue));
  targets.push_back(InternalKeyFor(DeltaKey(5), 10));
  targets.push_back(InternalKeyFor(DeltaKey(0, 1, 3), 0));
  for (const auto& target : targets) {
    const auto next =
        std::lower_bound(expected.begin(), expected.end(), target, less);
    iter->Seek(target);
    ASSERT_EQ(iter->Valid(), next != expected.end());
    if (next != expected.end()) {
      EXPECT_EQ(iter->key().ToString(), *next);
    }
    auto prev =
        std::upper_bound(expected.begin(), expected.end(), target, less);
    iter->SeekForPrev(target);
    ASSERT_EQ(iter->Valid(), prev != expected.begin());
    if (prev != expected.begin()) {
      EXPECT_EQ(iter->key().ToString(), *--prev);
    }
    ASSERT_OK(iter->status());
  }

  iter->Seek(expected[3]);
  iter->Prev();
  ASSERT_TRUE(iter->Valid());
  EXPECT_EQ(iter->key().ToString(), expected[2]);
  iter->Next();
  ASSERT_TRUE(iter->Valid());
  EXPECT_EQ(iter->key().ToString(), expected[3]);
  iter->Next();
  ASSERT_TRUE(iter->Valid());
  EXPECT_EQ(iter->key().ToString(), expected[4]);
  iter->Prev();
  ASSERT_TRUE(iter->Valid());
  EXPECT_EQ(iter->key().ToString(), expected[3]);
}

TEST(GDCTDeleteMemTableTest, RepositionRefreshesCompressedIteratorSnapshot) {
  InternalKeyComparator comparator(BytewiseComparator());
  GDCTDeleteMemTable table(comparator);
  Arena arena;
  ScopedArenaIterator iter(table.NewIterator(&arena));
  iter->SeekToFirst();
  EXPECT_FALSE(iter->Valid());
  iter->SeekToLast();
  EXPECT_FALSE(iter->Valid());
  iter->Seek(InternalKeyFor(DeltaKey(2), 50));
  EXPECT_FALSE(iter->Valid());
  iter->SeekForPrev(InternalKeyFor(DeltaKey(2), 50));
  EXPECT_FALSE(iter->Valid());

  ASSERT_TRUE(table.Add(DeltaKey(2), 50));
  ASSERT_TRUE(table.Add(DeltaKey(4), 50));
  iter->SeekToFirst();
  ASSERT_TRUE(iter->Valid());
  EXPECT_EQ(iter->key().ToString(), InternalKeyFor(DeltaKey(2), 50));
  ASSERT_TRUE(table.Add(DeltaKey(3), 50));
  iter->Next();
  ASSERT_TRUE(iter->Valid());
  EXPECT_EQ(iter->key().ToString(), InternalKeyFor(DeltaKey(4), 50));

  iter->Seek(InternalKeyFor(DeltaKey(3), 50));
  ASSERT_TRUE(iter->Valid());
  EXPECT_EQ(iter->key().ToString(), InternalKeyFor(DeltaKey(3), 50));
  ASSERT_TRUE(table.Add(DeltaKey(3), 70));
  iter->SeekForPrev(InternalKeyFor(DeltaKey(3), 60));
  ASSERT_TRUE(iter->Valid());
  EXPECT_EQ(iter->key().ToString(), InternalKeyFor(DeltaKey(3), 70));
  ASSERT_TRUE(table.Add(DeltaKey(0), 50));
  iter->SeekToFirst();
  ASSERT_TRUE(iter->Valid());
  EXPECT_EQ(iter->key().ToString(), InternalKeyFor(DeltaKey(0), 50));
  ASSERT_TRUE(table.Add(DeltaKey(9), 50));
  iter->SeekToLast();
  ASSERT_TRUE(iter->Valid());
  EXPECT_EQ(iter->key().ToString(), InternalKeyFor(DeltaKey(9), 50));
  ASSERT_OK(iter->status());
}

TEST(GDCTDeleteMemTableTest, PrivateBatchEncoderPreservesExactKeys) {
  InternalKeyComparator comparator(BytewiseComparator());
  GDCTDeleteMemTable reference(comparator);
  std::vector<std::string> keys;
  for (uint32_t rel : {2U, 3U}) {
    for (uint64_t event : {1U, 2U}) {
      for (uint32_t offset = 240; offset < 520; ++offset) {
        if (offset % 7 != 0) keys.push_back(DeltaKey(offset, event, 1, rel));
      }
      keys.push_back(DeltaKey(UINT32_MAX, event, 1, rel));
    }
  }
  std::mt19937 rng(7351);
  std::shuffle(keys.begin(), keys.end(), rng);
  std::vector<Slice> slices;
  for (const auto& key : keys) {
    slices.emplace_back(key);
    ASSERT_TRUE(reference.Add(key, 0));
  }
  std::string expected;
  reference.EncodeTo(&expected);
  std::string encoded;
  ASSERT_TRUE(GDCTDeleteMemTable::EncodeBatch(slices, &encoded));
  ASSERT_EQ(encoded, expected);
  ASSERT_OK(GDCTDeleteMemTable::ValidateBatchEncoded(encoded, keys.size()));
  GDCTDeleteMemTable restored(comparator);
  ASSERT_OK(restored.ApplyEncodedAtSequence(encoded, 55, keys.size()));
  EXPECT_EQ(restored.NumEntries(), keys.size());
  for (const auto& key : keys) EXPECT_TRUE(restored.Contains(key, 55));
  slices.push_back(keys.front());
  encoded.clear();
  EXPECT_FALSE(GDCTDeleteMemTable::EncodeBatch(slices, &encoded));
  EXPECT_TRUE(encoded.empty());
}

TEST(GDCTDeleteMemTableTest, DenseDeleteBatchUsesBoundedMemory) {
  InternalKeyComparator comparator(BytewiseComparator());
  GDCTDeleteMemTable table(comparator);
  constexpr uint32_t kCount = 8192;
  for (uint32_t offset = 0; offset < kCount; ++offset) {
    ASSERT_TRUE(table.Add(DeltaKey(offset), 123));
  }
  EXPECT_EQ(table.NumEntries(), kCount);
  EXPECT_LE(table.NumGroups(), kCount / 128);
  EXPECT_EQ(table.NumRuns(), table.NumGroups());
  // Less than 1/16 of the uncompressed user keys, without relying on exact
  // allocator or standard-library node sizes.
  EXPECT_LT(table.ApproximateMemoryUsage(), kCount * size_t{28} / 16);
  RecordProperty("compressed_bytes",
                 std::to_string(table.ApproximateMemoryUsage()));
  RecordProperty("raw_user_key_bytes", std::to_string(kCount * size_t{28}));

  Arena arena;
  ScopedArenaIterator iter(table.NewIterator(&arena));
  iter->SeekToFirst();
  for (uint32_t offset = 0; offset < kCount; ++offset) {
    ASSERT_TRUE(iter->Valid());
    EXPECT_EQ(iter->key().ToString(), InternalKeyFor(DeltaKey(offset), 123));
    iter->Next();
  }
  EXPECT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
}

TEST(GDCTDeleteMemTableTest, UniqueDeleteSequencesStillShareKeyPrefixes) {
  InternalKeyComparator comparator(BytewiseComparator());
  GDCTDeleteMemTable table(comparator);
  constexpr uint32_t kCount = 8192;
  for (uint32_t offset = 0; offset < kCount; ++offset) {
    ASSERT_TRUE(table.Add(DeltaKey(offset), 100 + offset));
  }
  EXPECT_EQ(table.NumEntries(), kCount);
  // Native point deletions need different sequence numbers for many workloads.
  // Prefix sharing must not allocate a tree node per deletion in that case.
  EXPECT_LT(table.ApproximateMemoryUsage(), kCount * size_t{28});
  RecordProperty("compressed_bytes",
                 std::to_string(table.ApproximateMemoryUsage()));
  RecordProperty("raw_user_key_bytes", std::to_string(kCount * size_t{28}));

  Arena arena;
  ScopedArenaIterator iter(table.NewIterator(&arena));
  iter->SeekToFirst();
  for (uint32_t offset = 0; offset < kCount; ++offset) {
    ASSERT_TRUE(iter->Valid());
    EXPECT_EQ(iter->key().ToString(),
              InternalKeyFor(DeltaKey(offset), 100 + offset));
    iter->Next();
  }
  EXPECT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
}

TEST(GDCTDeleteMemTableTest, LiveRefreshSkipsMultipleDeletionsBehindPosition) {
  InternalKeyComparator comparator(BytewiseComparator());
  GDCTDeleteMemTable table(comparator);
  const std::string current = InternalKeyFor(DeltaKey(5), 10, kTypeValue);
  uint64_t generation = 0;
  EXPECT_FALSE(table.CanSkipRefresh(generation, current, false, &generation));

  ASSERT_TRUE(table.Add(DeltaKey(3), 20));
  EXPECT_FALSE(table.CanSkipRefresh(generation, current, true, &generation));
  EXPECT_TRUE(table.CanSkipRefresh(generation, current, false, &generation));
  EXPECT_EQ(generation, 1U);
  ASSERT_FALSE(table.Add(DeltaKey(3), 20));
  EXPECT_FALSE(table.CanSkipRefresh(generation, current, false, &generation));

  ASSERT_TRUE(table.Add(DeltaKey(7), 21));
  EXPECT_FALSE(table.CanSkipRefresh(generation, current, false, &generation));
  EXPECT_TRUE(table.CanSkipRefresh(generation, current, true, &generation));
  EXPECT_EQ(generation, 2U);

  ASSERT_TRUE(table.Add(DeltaKey(1), 22));
  ASSERT_TRUE(table.Add(DeltaKey(2), 22));
  EXPECT_TRUE(table.CanSkipRefresh(generation, current, false, &generation));
  EXPECT_EQ(generation, 4U);
  generation = table.Generation();
  ASSERT_TRUE(table.Add(DeltaKey(5), 23));
  // A new tombstone for the current user key precedes its older value in
  // internal-key order, so it is behind a forward cursor but ahead in reverse.
  EXPECT_FALSE(table.CanSkipRefresh(generation, current, true, &generation));
  EXPECT_TRUE(table.CanSkipRefresh(generation, current, false, &generation));
}

TEST(GDCTDeleteMemTableTest, LiveRefreshHonorsBatchBoundsAndJournalOverflow) {
  InternalKeyComparator comparator(BytewiseComparator());
  GDCTDeleteMemTable table(comparator), batch(comparator);
  const std::string current = InternalKeyFor(DeltaKey(5), 10, kTypeValue);
  const std::string limit_key = DeltaKey(0, 1, 1, 2, 4).substr(0, 16);
  const Slice limit(limit_key);
  uint64_t generation = table.Generation();
  for (uint32_t i = 0; i < 32; ++i) {
    ASSERT_TRUE(batch.Add(DeltaKey(i, 1, 1, 2, 4), 20));
  }
  std::string encoded;
  batch.EncodeTo(&encoded);
  ASSERT_OK(table.ApplyEncoded(encoded));
  EXPECT_FALSE(table.CanSkipRefresh(generation, current, false, &generation));
  EXPECT_TRUE(table.CanSkipRefresh(generation, current, false, &generation,
                                   nullptr, &limit));
  ASSERT_TRUE(table.Add(DeltaKey(7), 21));
  EXPECT_FALSE(table.CanSkipRefresh(generation, current, false, &generation,
                                    nullptr, &limit));
  generation = table.Generation();
  for (uint64_t seq = 100; seq < 200; ++seq) {
    ASSERT_TRUE(table.Add(DeltaKey(1), seq));
  }
  // Journal overflow must fall back to refreshing, even for behind writes.
  EXPECT_FALSE(table.CanSkipRefresh(generation, current, false, &generation));
}

TEST(GDCTDeleteMemTableTest, PartialGcMaintainsMinimumAndAccounting) {
  InternalKeyComparator comparator(BytewiseComparator());
  GDCTDeleteMemTable table(comparator), erased(comparator);
  for (uint32_t bucket = 0; bucket < 64; ++bucket) {
    ASSERT_TRUE(table.Add(DeltaKey(bucket * 256), 10 + bucket));
    ASSERT_TRUE(table.Add(DeltaKey(bucket * 256 + 1), 100 + bucket));
  }
  const size_t before = table.ApproximateMemoryUsage();
  ASSERT_TRUE(erased.Add(DeltaKey(0), 10));
  std::string encoded;
  erased.EncodeTo(&encoded);
  ASSERT_OK(table.ApplyErased(encoded));
  EXPECT_EQ(table.NumEntries(), 127U);
  EXPECT_EQ(table.NumGroups(), 127U);
  EXPECT_EQ(table.NumRuns(), 127U);
  EXPECT_EQ(table.MinSequenceNumber(), 11U);
  EXPECT_LE(table.ApproximateMemoryUsage(), before);
  const size_t after = table.ApproximateMemoryUsage();
  const auto generation = table.Generation();
  ASSERT_OK(table.ApplyErased(encoded));
  EXPECT_EQ(table.ApproximateMemoryUsage(), after);
  EXPECT_EQ(table.Generation(), generation);
  EXPECT_TRUE(table.Contains(DeltaKey(1), 100));
}

TEST(GDCTDeleteMemTableTest,
     ConcurrentPutDeletePreservesCrossRepresentationDuplicates) {
  Options options;
  InternalKeyComparator comparator(BytewiseComparator());
  ImmutableOptions immutable(options);
  WriteBufferManager buffer(options.db_write_buffer_size);
  std::unique_ptr<MemTable> mem(new MemTable(
      comparator, immutable, MutableCFOptions(options), &buffer, 0, 1, true));
  for (uint32_t row = 0; row < 128; ++row) {
    const auto key = DeltaKey(row);
    Status put_status, delete_status;
    MemTablePostProcessInfo put_info, delete_info;
    std::atomic<unsigned> ready{0};
    const auto wait = [&] {
      ready.fetch_add(1);
      while (ready.load() != 2) std::this_thread::yield();
    };
    std::thread put([&] {
      wait();
      put_status = mem->Add(100 + row, kTypeValue, key, "value", nullptr, true,
                            &put_info);
    });
    std::thread erase([&] {
      wait();
      delete_status = mem->Add(100 + row, kTypeDeletion, key, "", nullptr, true,
                               &delete_info);
    });
    put.join();
    erase.join();
    EXPECT_NE(put_status.ok(), delete_status.ok());
    EXPECT_TRUE(put_status.ok() || put_status.IsTryAgain());
    EXPECT_TRUE(delete_status.ok() || delete_status.IsTryAgain());
    mem->BatchPostProcess(put_info);
    mem->BatchPostProcess(delete_info);
  }
  EXPECT_EQ(mem->num_entries(), 128U);
}

TEST(GDCTDeleteMemTableTest, RandomOperationsMatchIndependentVersionMap) {
  InternalKeyComparator comparator(BytewiseComparator());
  GDCTDeleteMemTable table(comparator);
  std::map<std::string, std::set<SequenceNumber, std::greater<SequenceNumber>>>
      reference;
  std::vector<std::pair<std::string, SequenceNumber>> inserted;
  std::mt19937_64 random(0x676463745f64656cULL);
  const auto random_key = [&random]() {
    const uint32_t offset = static_cast<uint32_t>(random() % 32);
    const uint64_t eventseq = random() % 8;
    const uint32_t dbid = 1 + static_cast<uint32_t>(random() % 2);
    const uint32_t relid = 1 + static_cast<uint32_t>(random() % 2);
    const uint64_t cuid = 1 + random() % 2;
    return DeltaKey(offset, eventseq, dbid, relid, cuid);
  };
  constexpr size_t kOperations = 2048;
  for (size_t i = 0; i < kOperations; ++i) {
    SCOPED_TRACE(i);
    std::string key = random_key();
    SequenceNumber seq = (i % 3 == 0) ? i + 1000 : random() % 64;
    if (!inserted.empty() && i % 7 == 0) {
      const auto& duplicate = inserted[random() % inserted.size()];
      key = duplicate.first;
      seq = duplicate.second;
    }
    const bool is_new = reference[key].insert(seq).second;
    ASSERT_EQ(table.Add(key, seq), is_new);
    if (is_new) {
      inserted.emplace_back(key, seq);
    }
    ASSERT_EQ(table.NumEntries(), inserted.size());
    ASSERT_TRUE(table.Contains(key, seq));
    const std::string query_key = (i % 2 == 0) ? key : random_key();
    const SequenceNumber query_seq = (i % 4 == 0) ? seq : random() % 4096;
    const auto found = reference.find(query_key);
    const bool contains =
        found != reference.end() && found->second.count(query_seq) != 0;
    ASSERT_EQ(table.Contains(query_key, query_seq), contains);
    std::vector<SequenceNumber> expected_sequences;
    if (found != reference.end()) {
      for (SequenceNumber version : found->second) {
        if (version <= query_seq) {
          expected_sequences.push_back(version);
        }
      }
    }
    ASSERT_EQ(ReadSequences(table, query_key, query_seq), expected_sequences);
  }

  std::vector<std::string> expected;
  for (const auto& entry : reference) {
    for (SequenceNumber seq : entry.second) {
      expected.push_back(InternalKeyFor(entry.first, seq));
    }
  }
  const auto less = [&comparator](const std::string& a, const std::string& b) {
    return comparator.Compare(a, b) < 0;
  };
  std::sort(expected.begin(), expected.end(), less);
  Arena arena;
  ScopedArenaIterator iter(table.NewIterator(&arena));
  iter->SeekToFirst();
  for (const auto& key : expected) {
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key().ToString(), key);
    ASSERT_TRUE(iter->value().empty());
    iter->Next();
  }
  ASSERT_FALSE(iter->Valid());
  iter->SeekToLast();
  for (auto key = expected.rbegin(); key != expected.rend(); ++key) {
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key().ToString(), *key);
    iter->Prev();
  }
  ASSERT_FALSE(iter->Valid());

  for (size_t i = 0; i < 256; ++i) {
    SCOPED_TRACE(i);
    const std::string target =
        (i % 2 == 0)
            ? expected[random() % expected.size()]
            : InternalKeyFor(random_key(), random() % 4096, kTypeValue);
    auto next =
        std::lower_bound(expected.begin(), expected.end(), target, less);
    iter->Seek(target);
    ASSERT_EQ(iter->Valid(), next != expected.end());
    if (next != expected.end()) {
      ASSERT_EQ(iter->key().ToString(), *next);
      if (next != expected.begin()) {
        iter->Prev();
        ASSERT_TRUE(iter->Valid());
        ASSERT_EQ(iter->key().ToString(), *(next - 1));
        iter->Next();
        ASSERT_TRUE(iter->Valid());
        ASSERT_EQ(iter->key().ToString(), *next);
      }
    }
    auto prev =
        std::upper_bound(expected.begin(), expected.end(), target, less);
    iter->SeekForPrev(target);
    ASSERT_EQ(iter->Valid(), prev != expected.begin());
    if (prev != expected.begin()) {
      --prev;
      ASSERT_EQ(iter->key().ToString(), *prev);
      if (prev + 1 != expected.end()) {
        iter->Next();
        ASSERT_TRUE(iter->Valid());
        ASSERT_EQ(iter->key().ToString(), *(prev + 1));
        iter->Prev();
        ASSERT_TRUE(iter->Valid());
        ASSERT_EQ(iter->key().ToString(), *prev);
      }
    }
    ASSERT_OK(iter->status());
  }
}

TEST(GDCTDeleteMemTableTest, ExactEraseSplitsRunsAndPreservesOtherVersions) {
  InternalKeyComparator comparator(BytewiseComparator());
  GDCTDeleteMemTable table(comparator), erased(comparator);
  for (uint32_t offset = 0; offset < 10; ++offset) {
    ASSERT_TRUE(table.Add(DeltaKey(offset), 10));
    ASSERT_TRUE(table.Add(DeltaKey(offset), 20));
    ASSERT_TRUE(table.Add(DeltaKey(offset, 1, 1, 9), 10));
  }
  for (uint32_t offset : {0U, 2U, 3U, 4U, 9U}) {
    ASSERT_TRUE(erased.Add(DeltaKey(offset), 10));
  }
  ASSERT_TRUE(erased.Add(DeltaKey(std::numeric_limits<uint32_t>::max()), 10));
  std::string encoded;
  erased.EncodeTo(&encoded);
  const auto generation = table.Generation();
  ASSERT_OK(table.ApplyErased(encoded));
  EXPECT_GT(table.Generation(), generation);
  EXPECT_EQ(table.NumEntries(), 25U);
  EXPECT_EQ(table.MinSequenceNumber(), 10U);
  for (uint32_t offset = 0; offset < 10; ++offset) {
    EXPECT_EQ(table.Contains(DeltaKey(offset), 10),
              offset == 1 || (offset >= 5 && offset <= 8));
    EXPECT_TRUE(table.Contains(DeltaKey(offset), 20));
    EXPECT_TRUE(table.Contains(DeltaKey(offset, 1, 1, 9), 10));
  }
  ASSERT_OK(table.ApplyErased(encoded));
  EXPECT_EQ(table.NumEntries(), 25U);
  std::string selected;
  const auto prefix = DeltaKey(0).substr(0, 16);
  const uint64_t selected_count = table.EncodeSelected(
      [&](const Slice& ns, SequenceNumber seq) {
        return ns == Slice(prefix) && seq == 10;
      },
      &selected);
  EXPECT_EQ(selected_count, 5U);
  ASSERT_OK(table.ApplyErased(selected));
  EXPECT_EQ(table.NumEntries(), 20U);
  std::string all;
  const uint64_t all_count = table.EncodeSelected(
      [](const Slice&, SequenceNumber) { return true; }, &all);
  EXPECT_EQ(all_count, 20U);
  ASSERT_OK(table.ApplyErased(all));
  EXPECT_EQ(table.NumEntries(), 0U);
  EXPECT_EQ(table.NumGroups(), 0U);
  EXPECT_EQ(table.NumRuns(), 0U);
  EXPECT_EQ(table.MinSequenceNumber(), kMaxSequenceNumber);
}

TEST(GDCTDeleteMemTableTest, EraseAndInsertSameCountChangesIteratorGeneration) {
  InternalKeyComparator comparator(BytewiseComparator());
  GDCTDeleteMemTable table(comparator);
  ASSERT_TRUE(table.Add(DeltaKey(1), 10));
  const uint64_t before = table.Generation();
  std::string erased;
  table.EncodeTo(&erased);
  ASSERT_OK(table.ApplyErased(erased));
  ASSERT_TRUE(table.Add(DeltaKey(2), 10));
  EXPECT_EQ(table.NumEntries(), 1U);
  EXPECT_GT(table.Generation(), before);
  uint64_t refreshed = before;
  EXPECT_FALSE(table.CanSkipRefresh(
      before, InternalKeyFor(DeltaKey(5), 10), false, &refreshed));
}

TEST(GDCTDeleteMemTableTest, IteratorSnapshotPinsTransactionStateAfterIndexGC) {
  InternalKeyComparator comparator(BytewiseComparator());
  GDCTDeleteMemTable table(comparator);
  ASSERT_TRUE(table.Add(DeltaKey(1), 10));
  std::string encoded;
  table.EncodeTo(&encoded);
  Arena arena;
  auto* iterator = table.NewIterator(&arena);
  iterator->SeekToFirst();
  ASSERT_TRUE(iterator->Valid());
  ASSERT_OK(table.ApplyErased(encoded));
  ASSERT_EQ(table.NumEntries(), 0U);
  ASSERT_EQ(table.MinSequenceNumber(), 10U);
  ASSERT_EQ(iterator->key().ToString(), InternalKeyFor(DeltaKey(1), 10));
  iterator->~InternalIterator();
  ASSERT_EQ(table.MinSequenceNumber(), kMaxSequenceNumber);
}

TEST(GDCTDeleteMemTableTest, UnboundedSeekLoadsOnlyTargetOffsetBucket) {
  InternalKeyComparator comparator(BytewiseComparator());
  GDCTDeleteMemTable table(comparator);
  for (uint64_t cu = 0; cu < 1024; ++cu) {
    for (uint32_t bucket = 0; bucket < 4; ++bucket) {
      for (uint64_t event = 0; event < 3; ++event) {
        ASSERT_TRUE(table.Add(DeltaKey(bucket * 256 + 7, event, 1, 2, cu), 10));
      }
    }
  }
  size_t copied_groups = 0;
  auto* sync = SyncPoint::GetInstance();
  sync->SetCallBack(
      "GDCTDeleteMemTableIterator::LoadBucket:CopiedGroups",
      [&](void* count) { copied_groups += *static_cast<size_t*>(count); });
  sync->EnableProcessing();
  // Construct a fresh iterator for each CU, just like the upper MVCC cursor.
  // No explicit ReadOptions bounds and no previous snapshot can be reused.
  for (uint64_t cu : {0U, 512U, 1023U}) {
    Arena arena;
    ScopedArenaIterator iter(table.NewIterator(&arena));
    const std::string target = InternalKeyFor(DeltaKey(519, 1, 1, 2, cu), 10);
    copied_groups = 0;
    iter->Seek(target);
    EXPECT_TRUE(iter->Valid());
    if (iter->Valid()) {
      EXPECT_EQ(iter->key(), Slice(target));
    }
    EXPECT_EQ(copied_groups, 3U);
    copied_groups = 0;
    iter->SeekForPrev(target);
    EXPECT_TRUE(iter->Valid());
    if (iter->Valid()) {
      EXPECT_EQ(iter->key(), Slice(target));
    }
    EXPECT_EQ(copied_groups, 3U);
  }
  sync->DisableProcessing();
  sync->ClearAllCallBacks();
}

TEST(GDCTDeleteMemTableTest,
     UnloadedBucketsRetainViewDuringConcurrentWriteAndGc) {
  InternalKeyComparator comparator(BytewiseComparator());
  GDCTDeleteMemTable table(comparator);
  std::vector<std::string> expected;
  for (uint32_t rel = 1; rel <= 2; ++rel) {
    for (uint64_t cu = 1; cu <= 32; ++cu) {
      for (uint32_t offset : {1U, 255U, 256U, 513U, 1023U}) {
        const auto key = DeltaKey(offset, 1, 1, rel, cu);
        ASSERT_TRUE(table.Add(key, 10));
        expected.push_back(InternalKeyFor(key, 10));
      }
    }
  }
  Arena arena;
  ScopedArenaIterator forward(table.NewIterator(&arena));
  ScopedArenaIterator backward(table.NewIterator(&arena));
  forward->SeekToFirst();
  backward->SeekToLast();
  std::string erased;
  table.EncodeTo(&erased);
  std::thread writer([&] {
    ASSERT_OK(table.ApplyErased(erased));
    for (uint64_t cu = 0; cu <= 33; ++cu) {
      for (uint32_t offset : {0U, 255U, 511U, 512U, 768U}) {
        ASSERT_TRUE(table.Add(DeltaKey(offset, 2, 1, 1, cu), 20));
      }
    }
  });
  for (size_t i = 0; i < expected.size(); ++i) {
    // Use nonfatal checks so the writer is always joined on failure.
    EXPECT_TRUE(forward->Valid());
    EXPECT_TRUE(backward->Valid());
    if (forward->Valid()) {
      EXPECT_EQ(forward->key().ToString(), expected[i]);
      forward->Next();
    }
    if (backward->Valid()) {
      EXPECT_EQ(backward->key().ToString(), expected[expected.size() - i - 1]);
      backward->Prev();
    }
  }
  writer.join();
  ASSERT_FALSE(forward->Valid());
  ASSERT_FALSE(backward->Valid());
  ASSERT_EQ(table.MinSequenceNumber(), 10U);
  forward->SeekToFirst();
  ASSERT_EQ(forward->key().ToString(),
            InternalKeyFor(DeltaKey(0, 2, 1, 1, 0), 20));
  backward->SeekToLast();
  ASSERT_EQ(table.MinSequenceNumber(), 20U);
  ASSERT_EQ(backward->key().ToString(),
            InternalKeyFor(DeltaKey(768, 2, 1, 1, 33), 20));
  // Reader history is transient; it must never enter the persisted index.
  std::string encoded;
  table.EncodeTo(&encoded);
  GDCTDeleteMemTable restored(comparator);
  ASSERT_OK(restored.ApplyEncoded(encoded));
  ASSERT_EQ(restored.NumEntries(), table.NumEntries());
  ASSERT_EQ(restored.MinSequenceNumber(), 20U);
}

TEST(GDCTDeleteMemTableTest,
     LongReaderDoesNotRetainUnusedIntermediateVersions) {
  InternalKeyComparator comparator(BytewiseComparator());
  GDCTDeleteMemTable table(comparator), erased(comparator);
  ASSERT_TRUE(table.Add(DeltaKey(1), 10));
  ASSERT_TRUE(table.Add(DeltaKey(513), 10));
  ASSERT_TRUE(erased.Add(DeltaKey(513), 10));
  std::string encoded;
  erased.EncodeTo(&encoded);
  const size_t initial_memory = table.ApproximateMemoryUsage();
  {
    Arena arena;
    ScopedArenaIterator oldest(table.NewIterator(&arena));
    oldest->SeekToFirst();
    for (int round = 0; round < 2000; ++round) {
      Arena temporary_arena;
      ScopedArenaIterator temporary(table.NewIterator(&temporary_arena));
      temporary->SeekToFirst();
      ASSERT_OK(table.ApplyErased(encoded));
      ASSERT_TRUE(table.Add(DeltaKey(513), 10));
      temporary->Next();
      ASSERT_TRUE(temporary->Valid());
      ASSERT_EQ(temporary->key().ToString(), InternalKeyFor(DeltaKey(513), 10));
      ASSERT_LT(table.ApproximateMemoryUsage(), initial_memory + 2048);
    }
    oldest->Next();
    ASSERT_TRUE(oldest->Valid());
    ASSERT_EQ(oldest->key().ToString(), InternalKeyFor(DeltaKey(513), 10));
  }
  ASSERT_EQ(table.ApproximateMemoryUsage(), initial_memory);
}

TEST(GDCTDeleteMemTableTest, ShortSeekTargetsCrossBucketsInBothDirections) {
  InternalKeyComparator comparator(BytewiseComparator());
  GDCTDeleteMemTable table(comparator);
  std::vector<std::string> expected;
  for (uint64_t cu : {0U, 1U, 255U, 256U}) {
    for (uint32_t offset : {0U, 255U, 256U, 511U, 65536U, UINT32_MAX}) {
      for (uint64_t event : {uint64_t{0}, UINT64_MAX}) {
        const auto key = DeltaKey(offset, event, 1, 2, cu);
        ASSERT_TRUE(table.Add(key, 10));
        expected.push_back(InternalKeyFor(key, 10));
      }
    }
  }
  const auto less = [&](const std::string& a, const std::string& b) {
    return comparator.Compare(a, b) < 0;
  };
  std::sort(expected.begin(), expected.end(), less);
  Arena arena;
  ScopedArenaIterator iter(table.NewIterator(&arena));
  for (const auto& key : expected) {
    for (size_t length : {0U, 1U, 4U, 8U, 15U, 16U, 17U, 19U, 20U, 27U, 28U}) {
      const auto target = InternalKeyFor(key.substr(0, length), 11, kTypeValue);
      const auto next =
          std::lower_bound(expected.begin(), expected.end(), target, less);
      iter->Seek(target);
      ASSERT_EQ(iter->Valid(), next != expected.end());
      if (iter->Valid()) {
        ASSERT_EQ(iter->key().ToString(), *next);
      }
      const auto prev =
          std::upper_bound(expected.begin(), expected.end(), target, less);
      iter->SeekForPrev(target);
      ASSERT_EQ(iter->Valid(), prev != expected.begin());
      if (iter->Valid()) {
        ASSERT_EQ(iter->key().ToString(), *std::prev(prev));
      }
    }
  }
}

TEST(GDCTDeleteMemTableTest, PinnedViewsMatchReferenceDuringRandomMutations) {
  InternalKeyComparator comparator(BytewiseComparator());
  GDCTDeleteMemTable table(comparator);
  const auto less = [&](const std::string& a, const std::string& b) {
    return comparator.Compare(a, b) < 0;
  };
  std::set<std::string, decltype(less)> current(less);
  struct Reader {
    explicit Reader(GDCTDeleteMemTable* source)
        : iter(source->NewIterator(&arena)) {}
    Arena arena;
    ScopedArenaIterator iter;
    std::vector<std::string> expected;
    int64_t position = -1;
  };
  std::array<std::unique_ptr<Reader>, 6> readers;
  std::mt19937_64 random(0x6275636b6574ULL);
  for (size_t operation = 0; operation < 3000; ++operation) {
    SCOPED_TRACE(operation);
    const auto key = DeltaKey(static_cast<uint32_t>(random() % 6) * 256 +
                                  static_cast<uint32_t>(random() % 4),
                              random() % 3, 1, 1 + random() % 2, random() % 3);
    const SequenceNumber sequence = 10 + random() % 8;
    const auto encoded_key = InternalKeyFor(key, sequence);
    if (operation % 3 == 0) {
      ASSERT_EQ(table.Add(key, sequence), current.insert(encoded_key).second);
    } else if (operation % 3 == 1) {
      GDCTDeleteMemTable batch(comparator);
      std::string encoded;
      if (!current.empty() && random() % 2 == 0) {
        auto selected = current.begin();
        std::advance(selected, random() % current.size());
        ParsedInternalKey parsed;
        ASSERT_OK(ParseInternalKey(*selected, &parsed, false));
        ASSERT_TRUE(batch.Add(parsed.user_key, parsed.sequence));
        batch.EncodeTo(&encoded);
        ASSERT_OK(table.ApplyErased(encoded));
        current.erase(selected);
      } else {
        ASSERT_TRUE(batch.Add(key, sequence));
        batch.EncodeTo(&encoded);
        ASSERT_OK(table.ApplyEncoded(encoded));
        current.insert(encoded_key);
      }
    }
    auto& reader = readers[random() % readers.size()];
    if (random() % 13 == 0) reader.reset();
    if (!reader) reader.reset(new Reader(&table));
    if (!reader->iter->Valid() || random() % 4 == 0) {
      reader->expected.assign(current.begin(), current.end());
      const bool reverse = random() % 2 == 0;
      if (reverse) {
        reader->iter->SeekForPrev(encoded_key);
        reader->position =
            std::upper_bound(reader->expected.begin(), reader->expected.end(),
                             encoded_key, less) -
            reader->expected.begin() - 1;
      } else {
        reader->iter->Seek(encoded_key);
        reader->position =
            std::lower_bound(reader->expected.begin(), reader->expected.end(),
                             encoded_key, less) -
            reader->expected.begin();
      }
    } else if (random() % 2 == 0) {
      reader->iter->Next();
      ++reader->position;
    } else {
      reader->iter->Prev();
      --reader->position;
    }
    const bool valid =
        reader->position >= 0 &&
        static_cast<uint64_t>(reader->position) < reader->expected.size();
    ASSERT_EQ(reader->iter->Valid(), valid);
    if (valid) {
      ASSERT_EQ(reader->iter->key().ToString(),
                reader->expected[reader->position]);
    }
  }
  for (auto& reader : readers) {
    if (!reader) continue;
    while (reader->iter->Valid()) {
      ASSERT_LT(static_cast<uint64_t>(reader->position),
                reader->expected.size());
      ASSERT_EQ(reader->iter->key().ToString(),
                reader->expected[reader->position++]);
      reader->iter->Next();
    }
  }
}

TEST(GDCTDeleteMemTableTest, OrderedSequenceCursorMatchesPointQueries) {
  GDCTDeleteMemTable table{InternalKeyComparator(BytewiseComparator())};
  std::vector<std::string> keys;
  for (uint32_t relid : {1U, 2U}) {
    for (uint32_t offset = 0; offset < 2048; ++offset) {
      for (uint64_t event : {1U, 3U}) {
        const auto key = DeltaKey(offset, event, 1, relid);
        keys.push_back(key);
        if (offset % 3 == 0) {
          ASSERT_TRUE(table.Add(key, 50));
        }
        if (offset % 7 == 0) {
          ASSERT_TRUE(table.Add(key, 100));
        }
      }
    }
  }
  auto cursor = table.NewSequenceCursor();
  for (SequenceNumber maximum : {75, 150}) {
    for (size_t step : {1U, 513U}) {
      for (size_t i = 0; i < keys.size(); i += step) {
        const auto expected = ReadSequences(table, keys[i], maximum);
        const auto& actual = cursor->GetSequences(keys[i], maximum);
        ASSERT_EQ(expected,
                  std::vector<SequenceNumber>(actual.begin(), actual.end()));
        const auto& repeated = cursor->GetSequences(keys[i], maximum);
        ASSERT_EQ(expected, std::vector<SequenceNumber>(repeated.begin(),
                                                        repeated.end()));
      }
    }
    for (size_t i = keys.size(); i-- > 0;) {
      const auto expected = ReadSequences(table, keys[i], maximum);
      const auto& actual = cursor->GetSequences(keys[i], maximum);
      ASSERT_EQ(expected,
                std::vector<SequenceNumber>(actual.begin(), actual.end()));
    }
  }
}

}  // namespace
}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
