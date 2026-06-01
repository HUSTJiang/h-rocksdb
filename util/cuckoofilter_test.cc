#include "util/cuckoofilter/cuckoofilter.h"

#include <cstdint>
#include <string>
#include <unordered_map>

#include "test_util/testharness.h"

namespace cuckoofilter {

// ===========================================================================
// Test: Basic operations without user data (backward compatibility)
// ===========================================================================

TEST(CuckooFilterTest, BasicAddContainDelete) {
  CuckooFilter<size_t, 12> filter(1000);

  // Add items
  for (size_t i = 0; i < 100; i++) {
    ASSERT_EQ(filter.Add(i), Ok);
  }
  ASSERT_EQ(filter.Size(), 100);

  // Contain should find all inserted items
  for (size_t i = 0; i < 100; i++) {
    ASSERT_EQ(filter.Contain(i), Ok);
  }

  // Delete all items
  for (size_t i = 0; i < 100; i++) {
    ASSERT_EQ(filter.Delete(i), Ok);
  }
  ASSERT_EQ(filter.Size(), 0);

  // After deletion, items should not be found
  for (size_t i = 0; i < 100; i++) {
    ASSERT_EQ(filter.Contain(i), NotFound);
  }
}

TEST(CuckooFilterTest, FalsePositiveRate) {
  const size_t num_items = 100000;
  CuckooFilter<size_t, 12> filter(num_items);

  // Insert items [0, num_items)
  for (size_t i = 0; i < num_items; i++) {
    ASSERT_EQ(filter.Add(i), Ok);
  }

  // Check false positive rate with non-inserted items
  size_t false_positives = 0;
  const size_t num_queries = 100000;
  for (size_t i = num_items; i < num_items + num_queries; i++) {
    if (filter.Contain(i) == Ok) {
      false_positives++;
    }
  }

  // For 12-bit fingerprints, expected FPR is roughly 0.03%
  double fpr = 100.0 * false_positives / num_queries;
  fprintf(stderr, "False positive rate: %.4f%% (%zu / %zu)\n", fpr,
          false_positives, num_queries);
  // Should be well under 1%
  ASSERT_LT(fpr, 1.0);
}

TEST(CuckooFilterTest, Capacity) {
  const size_t capacity = 1000;
  CuckooFilter<size_t, 12> filter(capacity);

  size_t inserted = 0;
  for (size_t i = 0; i < capacity * 2; i++) {
    if (filter.Add(i) != Ok) {
      break;
    }
    inserted++;
  }

  // Should be able to insert at least ~96% of capacity
  ASSERT_GT(inserted, capacity * 90 / 100);
  // Size() may be one less than inserted due to the victim cache entry
  // not being counted in num_items_
  ASSERT_GE(inserted, filter.Size());
  ASSERT_LE(inserted - filter.Size(), 1u);
}

TEST(CuckooFilterTest, DeleteNonExistent) {
  CuckooFilter<size_t, 12> filter(1000);

  ASSERT_EQ(filter.Add(1), Ok);
  ASSERT_EQ(filter.Delete(2), NotFound);
  ASSERT_EQ(filter.Size(), 1);
}

// ===========================================================================
// Test: Operations with uint32_t user data
// ===========================================================================

TEST(CuckooFilterWithDataTest, AddAndContainWithData) {
  CuckooFilter<size_t, 12, uint32_t> filter(1000);

  // Add items with associated data: item i -> data i*100
  for (size_t i = 0; i < 100; i++) {
    ASSERT_EQ(filter.Add(i, static_cast<uint32_t>(i * 100)), Ok);
  }
  ASSERT_EQ(filter.Size(), 100);

  // Contain should find all items and retrieve correct data
  for (size_t i = 0; i < 100; i++) {
    uint32_t data = 0;
    ASSERT_EQ(filter.Contain(i, &data), Ok);
    ASSERT_EQ(data, static_cast<uint32_t>(i * 100));
  }
}

TEST(CuckooFilterWithDataTest, ContainNullDataPtr) {
  CuckooFilter<size_t, 12, uint32_t> filter(1000);

  ASSERT_EQ(filter.Add(42, 999), Ok);

  // Contain with null data pointer should work (just check membership)
  ASSERT_EQ(filter.Contain(42, nullptr), Ok);
  ASSERT_EQ(filter.Contain(9999, nullptr), NotFound);
}

TEST(CuckooFilterWithDataTest, DeleteWithData) {
  CuckooFilter<size_t, 12, uint32_t> filter(1000);

  ASSERT_EQ(filter.Add(1, 100), Ok);
  ASSERT_EQ(filter.Add(2, 200), Ok);
  ASSERT_EQ(filter.Add(3, 300), Ok);

  // Delete item 2
  ASSERT_EQ(filter.Delete(2), Ok);
  ASSERT_EQ(filter.Size(), 2);

  // Item 2 should be gone
  ASSERT_EQ(filter.Contain(2), NotFound);

  // Items 1 and 3 should still have correct data
  uint32_t data = 0;
  ASSERT_EQ(filter.Contain(1, &data), Ok);
  ASSERT_EQ(data, 100);

  data = 0;
  ASSERT_EQ(filter.Contain(3, &data), Ok);
  ASSERT_EQ(data, 300);
}

TEST(CuckooFilterWithDataTest, CuckooKicksPreserveData) {
  // Use a small filter to force cuckoo kicks
  const size_t capacity = 100;
  CuckooFilter<size_t, 12, uint32_t> filter(capacity);

  // Insert enough items to trigger cuckoo kicks
  std::unordered_map<size_t, uint32_t> inserted;
  for (size_t i = 0; i < capacity; i++) {
    uint32_t data = static_cast<uint32_t>(i * 7 + 13);
    if (filter.Add(i, data) == Ok) {
      inserted[i] = data;
    } else {
      break;
    }
  }

  // Verify all inserted items have correct data
  for (auto &[key, expected_data] : inserted) {
    uint32_t retrieved = 0;
    ASSERT_EQ(filter.Contain(key, &retrieved), Ok)
        << "Key " << key << " not found";
    ASSERT_EQ(retrieved, expected_data)
        << "Data mismatch for key " << key << ": expected " << expected_data
        << " got " << retrieved;
  }
}

TEST(CuckooFilterWithDataTest, ManyItemsStressTest) {
  // Larger scale test to exercise cuckoo paths extensively.
  // Use 32-bit fingerprints to avoid fingerprint collisions that would
  // cause Contain to return another entry's data (inherent to probabilistic
  // data structures with small fingerprints).
  const size_t capacity = 10000;
  CuckooFilter<size_t, 32, uint64_t> filter(capacity);

  std::unordered_map<size_t, uint64_t> truth;
  size_t count = 0;
  for (size_t i = 0; i < capacity; i++) {
    uint64_t data = static_cast<uint64_t>(i) * 123456789ULL + 42;
    if (filter.Add(i, data) == Ok) {
      truth[i] = data;
      count++;
    } else {
      break;
    }
  }

  ASSERT_GT(count, capacity * 90 / 100);

  // Verify all
  for (auto &[key, expected] : truth) {
    uint64_t got = 0;
    ASSERT_EQ(filter.Contain(key, &got), Ok);
    ASSERT_EQ(got, expected);
  }
}

// ===========================================================================
// Test: Clone / snapshot semantics
// ===========================================================================

TEST(CuckooFilterCloneTest, CloneProducesIndependentSnapshot) {
  CuckooFilter<size_t, 12, uint32_t> filter(1000);
  ASSERT_EQ(filter.Add(1, 100), Ok);
  ASSERT_EQ(filter.Add(2, 200), Ok);
  ASSERT_EQ(filter.Add(3, 300), Ok);

  auto clone = filter.Clone();

  ASSERT_EQ(filter.Delete(2), Ok);
  ASSERT_EQ(filter.Add(4, 400), Ok);

  uint32_t data = 0;
  ASSERT_EQ(clone->Contain(2, &data), Ok);
  ASSERT_EQ(data, 200u);
  ASSERT_EQ(clone->Contain(4), NotFound);

  ASSERT_EQ(clone->Delete(1), Ok);
  ASSERT_EQ(clone->Add(5, 500), Ok);

  ASSERT_EQ(filter.Contain(1, &data), Ok);
  ASSERT_EQ(data, 100u);
  ASSERT_EQ(filter.Contain(5), NotFound);
}

// ===========================================================================
// Test: String user data
// ===========================================================================

TEST(CuckooFilterStringDataTest, StringUserData) {
  CuckooFilter<size_t, 16, std::string> filter(500);

  ASSERT_EQ(filter.Add(1, "hello"), Ok);
  ASSERT_EQ(filter.Add(2, "world"), Ok);
  ASSERT_EQ(filter.Add(3, "cuckoo"), Ok);

  std::string data;
  ASSERT_EQ(filter.Contain(1, &data), Ok);
  ASSERT_EQ(data, "hello");

  ASSERT_EQ(filter.Contain(2, &data), Ok);
  ASSERT_EQ(data, "world");

  ASSERT_EQ(filter.Contain(3, &data), Ok);
  ASSERT_EQ(data, "cuckoo");

  // Delete and verify
  ASSERT_EQ(filter.Delete(2), Ok);
  ASSERT_EQ(filter.Contain(2), NotFound);
}

TEST(CuckooFilterStringDataTest, StringDataWithCuckooKicks) {
  const size_t capacity = 100;
  CuckooFilter<size_t, 12, std::string> filter(capacity);

  std::unordered_map<size_t, std::string> truth;
  for (size_t i = 0; i < capacity; i++) {
    std::string val = "value_" + std::to_string(i * 37);
    if (filter.Add(i, val) == Ok) {
      truth[i] = val;
    } else {
      break;
    }
  }

  ASSERT_GT(truth.size(), static_cast<size_t>(0));

  for (auto &[key, expected] : truth) {
    std::string got;
    ASSERT_EQ(filter.Contain(key, &got), Ok);
    ASSERT_EQ(got, expected);
  }
}

// ===========================================================================
// Test: Different fingerprint sizes
// ===========================================================================

TEST(CuckooFilterTagSizeTest, FourBitTags) {
  CuckooFilter<size_t, 4, uint16_t> filter(1000);

  for (size_t i = 0; i < 100; i++) {
    ASSERT_EQ(filter.Add(i, static_cast<uint16_t>(i)), Ok);
  }

  for (size_t i = 0; i < 100; i++) {
    // With 4-bit tags, collisions are expected, so membership remains valid
    // but associated user data is not unique enough to assert exactly.
    ASSERT_EQ(filter.Contain(i), Ok);
  }
}

TEST(CuckooFilterTagSizeTest, EightBitTags) {
  CuckooFilter<size_t, 8, uint32_t> filter(1000);

  for (size_t i = 0; i < 100; i++) {
    ASSERT_EQ(filter.Add(i, static_cast<uint32_t>(i * 10)), Ok);
  }

  for (size_t i = 0; i < 100; i++) {
    uint32_t data = 0;
    ASSERT_EQ(filter.Contain(i, &data), Ok);
    ASSERT_EQ(data, static_cast<uint32_t>(i * 10));
  }
}

TEST(CuckooFilterTagSizeTest, SixteenBitTags) {
  CuckooFilter<size_t, 16, uint64_t> filter(1000);

  for (size_t i = 0; i < 100; i++) {
    ASSERT_EQ(filter.Add(i, static_cast<uint64_t>(i * 1000)), Ok);
  }

  for (size_t i = 0; i < 100; i++) {
    uint64_t data = 0;
    ASSERT_EQ(filter.Contain(i, &data), Ok);
    ASSERT_EQ(data, static_cast<uint64_t>(i * 1000));
  }
}

// ===========================================================================
// Test: Edge cases
// ===========================================================================

TEST(CuckooFilterEdgeCaseTest, EmptyFilter) {
  CuckooFilter<size_t, 12> filter(100);

  ASSERT_EQ(filter.Size(), 0);
  ASSERT_EQ(filter.Contain(0), NotFound);
  ASSERT_EQ(filter.Delete(0), NotFound);
}

TEST(CuckooFilterEdgeCaseTest, EmptyFilterWithData) {
  CuckooFilter<size_t, 12, uint32_t> filter(100);

  ASSERT_EQ(filter.Size(), 0);
  uint32_t data = 42;
  ASSERT_EQ(filter.Contain(0, &data), NotFound);
  // data should not be modified on NotFound
  ASSERT_EQ(data, 42);
}

TEST(CuckooFilterEdgeCaseTest, SingleItem) {
  CuckooFilter<size_t, 12, uint32_t> filter(100);

  ASSERT_EQ(filter.Add(42, 999), Ok);
  ASSERT_EQ(filter.Size(), 1);

  uint32_t data = 0;
  ASSERT_EQ(filter.Contain(42, &data), Ok);
  ASSERT_EQ(data, 999);

  ASSERT_EQ(filter.Delete(42), Ok);
  ASSERT_EQ(filter.Size(), 0);
  ASSERT_EQ(filter.Contain(42), NotFound);
}

TEST(CuckooFilterEdgeCaseTest, FullFilterReturnsNotEnoughSpace) {
  // Very small filter to force NotEnoughSpace
  CuckooFilter<size_t, 8, uint32_t> filter(8);

  Status last = Ok;
  for (size_t i = 0; i < 1000; i++) {
    last = filter.Add(i, static_cast<uint32_t>(i));
    if (last == NotEnoughSpace) {
      break;
    }
  }
  ASSERT_EQ(last, NotEnoughSpace);
}

TEST(CuckooFilterEdgeCaseTest, AddWithoutExplicitData) {
  // When UserData is specified but Add() is called without data,
  // default-constructed UserData is used.
  CuckooFilter<size_t, 12, uint32_t> filter(100);

  // Add without data argument uses default (0 for uint32_t)
  ASSERT_EQ(filter.Add(1), Ok);

  uint32_t data = 99;
  ASSERT_EQ(filter.Contain(1, &data), Ok);
  ASSERT_EQ(data, 0);  // default-constructed uint32_t
}

// ===========================================================================
// Test: SizeInBytes includes user data storage
// ===========================================================================

TEST(CuckooFilterSizeTest, SizeInBytesWithData) {
  const size_t capacity = 1000;
  CuckooFilter<size_t, 12> filter_no_data(capacity);
  CuckooFilter<size_t, 12, uint64_t> filter_with_data(capacity);

  // Filter with uint64_t data should use more memory
  ASSERT_GT(filter_with_data.SizeInBytes(), filter_no_data.SizeInBytes());
}

}  // namespace cuckoofilter

int main(int argc, char **argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
