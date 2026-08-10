// Cuckoo Filter implementation.
// Extended to support per-entry user data: each entry stores
// fingerprint + UserData instead of just a fingerprint.
//
// When UserData is NoUserData (default), the filter behaves identically
// to the original cuckoo filter with no extra memory overhead.

#pragma once

#include <algorithm>
#include <array>
#include <cassert>
#include <cstdint>
#include <cstring>
#include <functional>
#include <limits>
#include <memory>
#include <sstream>
#include <string>
#include <type_traits>

#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "util/coding.h"
#include "util/cuckoofilter/singletable.h"

namespace cuckoofilter {

namespace detail {

inline uint64_t UpperPowerOfTwo(uint64_t x) {
  assert(x > 0);
  x--;
  x |= x >> 1;
  x |= x >> 2;
  x |= x >> 4;
  x |= x >> 8;
  x |= x >> 16;
  x |= x >> 32;
  return x + 1;
}

inline uint64_t Mix64(uint64_t x) {
  x += 0x9e3779b97f4a7c15ULL;
  x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
  x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
  return x ^ (x >> 31);
}

}  // namespace detail

template <typename ItemType>
class DefaultHasher {
 public:
  uint64_t operator()(const ItemType &item) const {
    return detail::Mix64(static_cast<uint64_t>(std::hash<ItemType>{}(item)));
  }
};

// Used when the caller already provides a well-mixed 64-bit key.
//
// Hash compaction derives cuckoo filter keys from the 32-bit hash prefix using
// a SplitMix-style finalizer before inserting/looking up. Re-hashing that value
// in the filter hot path mostly adds CPU cost without improving distribution.
class MixedIdentity64 {
 public:
  uint64_t operator()(uint64_t key) const { return key; }
};

// Hash-route filters receive the original 32-bit user-key hash.  Their
// identity is encoded in the fingerprint and the unordered cuckoo edge,
// instead of relying on the fingerprint alone.  This marker selects that
// encoding in CuckooFilter; it intentionally does not hash the item itself.
class ExactHash32RouteHasher {
 public:
  uint64_t operator()(uint64_t key) const { return key; }
};

// Status returned by a cuckoo filter operation.
enum Status {
  Ok = 0,
  NotFound = 1,
  NotEnoughSpace = 2,
  NotSupported = 3,
};

// Maximum number of cuckoo kicks before claiming failure.
const size_t kMaxCuckooCount = 500;

// A cuckoo filter class exposes a Bloomier filter interface,
// providing methods of Add, Delete, Contain.
//
// Template parameters:
//   ItemType:    the type of item you want to insert
//   bits_per_item: how many bits each item is hashed into
//   UserData:    type of extra data stored per entry (default: NoUserData)
//   TableType:   the storage backend, SingleTable by default
//   HashFamily:  hash function family, DefaultHasher by default
template <typename ItemType, size_t bits_per_item,
          typename UserData = NoUserData,
          template <size_t, typename> class TableType = SingleTable,
          typename HashFamily = DefaultHasher<ItemType>>
class CuckooFilter {
  static constexpr uint32_t kSnapshotMagic = 0x43463153;  // "CF1S"
  static constexpr uint16_t kSnapshotMajorVersion = 1;
  static constexpr uint16_t kSnapshotMinorVersion = 4;

  static constexpr bool kHasUserData =
      !std::is_same<UserData, NoUserData>::value;
  static constexpr bool kUsesExactHash32RouteEncoding =
      std::is_same<HashFamily, ExactHash32RouteHasher>::value;

  // Storage of items
  TableType<bits_per_item, UserData> *table_;

  // Number of items stored
  size_t num_items_;

  struct VictimCache {
    size_t index;
    uint32_t tag;
    UserData data;
    bool used;
  };

  VictimCache victim_;

  HashFamily hasher_;

  // Snapshots written before the exact-route encoding used the old
  // fingerprint-only layout.  They can be deserialized for compatibility,
  // but must never service a hash-route direct hit.
  bool legacy_route_encoding_ = false;

  // The selected route partition already fixes the leading hash bits. Keep
  // only the remaining suffix in the exact tag+edge encoding so the filter
  // can use its full identity domain without adding per-key state.
  uint8_t exact_route_hash_bits_ = 32;

  // Version 4 spreads a partition-local suffix over the complete exact
  // (tag, unordered-edge) identity domain. Older snapshots retain their
  // original mapping so they remain readable.
  bool spread_exact_route_domain_ = true;

  // A single filter-level bit records whether an Add was rejected after the
  // victim cache became occupied. It lets persisted route state distinguish a
  // searchable victim from an unknown overflow miss without storing a key.
  bool rejected_inserts_ = false;

  inline size_t IndexHash(uint32_t hv) const {
    // table_->NumBuckets() is always a power of two, so modulo can be replaced
    // with bitwise-and:
    return hv & (table_->NumBuckets() - 1);
  }

  inline uint32_t TagHash(uint32_t hv) const {
    uint32_t tag;
    tag = hv & ((1ULL << bits_per_item) - 1);
    tag += (tag == 0);
    return tag;
  }

  inline bool GenerateExactRouteIndexTag(const ItemType& item, size_t* index,
                                         uint32_t* tag) const {
    static_assert(kUsesExactHash32RouteEncoding,
                  "exact route encoder selected for a non-route filter");
    const uint64_t raw_hash = static_cast<uint64_t>(item);
    if (legacy_route_encoding_ || raw_hash > std::numeric_limits<uint32_t>::max()) {
      return false;
    }

    const size_t num_buckets = table_->NumBuckets();
    if (num_buckets < 2) {
      return false;
    }

    constexpr uint32_t kTagCount = (uint32_t{1} << bits_per_item) - 1;
    static_assert(bits_per_item == 16,
                  "exact route encoding requires a 16-bit cuckoo tag");
    uint64_t mixed = static_cast<uint32_t>(raw_hash);
    if (exact_route_hash_bits_ == 32) {
      // Preserve the old full-domain mapping for existing snapshots.
      const auto permute32 = [](uint32_t value) {
        value ^= value >> 16;
        value *= 0x7feb352dU;
        value ^= value >> 15;
        value *= 0x846ca68bU;
        return value ^ (value >> 16);
      };
      if (mixed >= kTagCount) {
        mixed = permute32(mixed);
        // Cycle-walk the tiny fixed range, so the overall mapping remains a
        // permutation: [0, kTagCount) stays fixed and its complement maps to
        // itself. The expected number of iterations is effectively one.
        while (mixed < kTagCount) {
          mixed = permute32(mixed);
        }
      }
    } else {
      // HashKeyAdapter supplies a well-distributed raw hash. Within one route
      // partition its suffix is therefore already uniformly distributed.
      const uint64_t suffix_domain = uint64_t{1} << exact_route_hash_bits_;
      mixed &= suffix_domain - 1;

      if (spread_exact_route_domain_) {
        // Each non-zero tag has NumBuckets()/2 unordered XOR edges. Map the
        // suffix injectively across that whole identity domain instead of
        // placing it in the low contiguous half. The old contiguous mapping
        // made every F=4/L0 edge touch the first quarter of the buckets and
        // could create a victim around half of the configured key capacity.
        const uint64_t identity_count =
            static_cast<uint64_t>(kTagCount) * (num_buckets / 2);
        if (identity_count >= suffix_domain) {
          const uint64_t scale = identity_count / suffix_domain;
          const uint64_t remainder = identity_count % suffix_domain;
          mixed = mixed * scale +
                  ((mixed * remainder) >> exact_route_hash_bits_);
        }
      }
    }

    *tag = static_cast<uint32_t>(mixed % kTagCount) + 1;
    const size_t edge_ordinal = static_cast<size_t>(mixed / kTagCount);

    // The edge is {i, i xor delta(tag)}.  Pick the endpoint whose highest
    // changed bit is zero as its canonical representative.  Removing that
    // bit gives a bijection between [0, buckets/2) and unordered edges for a
    // fixed non-zero tag.
    const size_t delta =
        IndexHash(static_cast<uint32_t>((*tag) * 0x5bd1e995U));
    if (delta == 0) {
      // A self edge has one canonical bucket per bucket, rather than pairs.
      // It is still unambiguous because the tag is part of the identity.
      if (edge_ordinal >= num_buckets) {
        return false;
      }
      *index = edge_ordinal;
      return true;
    }
    if (edge_ordinal >= num_buckets / 2) {
      return false;
    }
    const unsigned int edge_bit =
        static_cast<unsigned int>(63 - __builtin_clzll(delta));
    const size_t lower_mask = (size_t{1} << edge_bit) - 1;
    *index = (edge_ordinal & lower_mask) |
             ((edge_ordinal & ~lower_mask) << 1);
    return true;
  }

  inline bool GenerateIndexTagHash(const ItemType &item, size_t *index,
                                   uint32_t *tag) const {
    if constexpr (kUsesExactHash32RouteEncoding) {
      return GenerateExactRouteIndexTag(item, index, tag);
    }
    const uint64_t hash = hasher_(item);
    *index = IndexHash(hash >> 32);
    *tag = TagHash(static_cast<uint32_t>(hash));
    return true;
  }

  inline size_t AltIndex(const size_t index, const uint32_t tag) const {
    // 0x5bd1e995 is the hash constant from MurmurHash2
    return IndexHash((uint32_t)(index ^ (tag * 0x5bd1e995)));
  }

  Status AddImpl(const size_t i, const uint32_t tag, const UserData &data);
  Status DeleteImpl(const ItemType &key, const UserData *expected_data);
  void TryEliminateVictim();

  // Load factor is the fraction of occupancy
  double LoadFactor() const { return 1.0 * Size() / table_->SizeInTags(); }

  double BitsPerItem() const { return 8.0 * table_->SizeInBytes() / Size(); }

 public:
  struct SlotMatch {
    size_t bucket = 0;
    size_t slot = 0;
    uint32_t tag = 0;
    UserData data{};
    bool is_victim = false;
  };

  static constexpr size_t kMaxSlotMatches =
      2 * TableType<bits_per_item, UserData>::kSlotsPerBucket + 1;

  explicit CuckooFilter(const size_t max_num_keys,
                        const uint8_t exact_route_hash_bits = 32)
      : num_items_(0), victim_(), hasher_() {
    if constexpr (kUsesExactHash32RouteEncoding) {
      assert(exact_route_hash_bits > 0 && exact_route_hash_bits <= 32);
      exact_route_hash_bits_ = exact_route_hash_bits;
    }
    size_t assoc = 4;
    size_t num_buckets =
        detail::UpperPowerOfTwo(std::max<uint64_t>(1, max_num_keys / assoc));
    double frac = (double)max_num_keys / num_buckets / assoc;
    if (frac > 0.96) {
      num_buckets <<= 1;
    }
    victim_.used = false;
    table_ = new TableType<bits_per_item, UserData>(num_buckets);
  }

  ~CuckooFilter() { delete table_; }

  // Disallow copy
  CuckooFilter(const CuckooFilter &) = delete;
  CuckooFilter &operator=(const CuckooFilter &) = delete;

  // -----------------------------------------------------------------------
  // Original API (no user data)
  // -----------------------------------------------------------------------

  // Add an item to the filter.
  Status Add(const ItemType &item) { return Add(item, UserData{}); }

  // Report if the item is inserted, with false positive rate.
  Status Contain(const ItemType &item) const;

  // Delete a key from the filter.
  Status Delete(const ItemType &item);

  // -----------------------------------------------------------------------
  // Extended API (with user data)
  // -----------------------------------------------------------------------

  // Add an item with associated user data.
  Status Add(const ItemType &item, const UserData &data);

  // Check if an item exists and retrieve its associated user data.
  // If found and data is non-null, writes the stored user data to *data.
  Status Contain(const ItemType &item, UserData *data) const;

  // Enumerate every physical slot matching the item's fingerprint and edge.
  // The caller normally supplies kMaxSlotMatches stack slots.  Exact route
  // encoding guarantees at most one match for one encodable raw hash.
  Status FindAll(const ItemType& item, SlotMatch* matches,
                 size_t matches_capacity, size_t* match_count) const;

  Status FindUniqueExactSlot(const ItemType& item, SlotMatch* match) const;

  // Return the payload only when an exact-route identity has one physical
  // match. This preserves duplicate/collision detection without materializing
  // the SlotMatch array needed by mutation paths.
  Status FindUniqueExact(const ItemType& item, UserData* data) const;

  // Delete one specific physical slot returned by FindAll.  This avoids the
  // old fingerprint-only Delete/Contain ambiguity when a tag is shared.
  Status DeleteAt(const SlotMatch& match);

  // Replace only the payload of one exact physical match. Route maintenance
  // uses this when a hash keeps the same cuckoo identity but receives a newer
  // KSE/block ordinal, avoiding a delete followed by a full cuckoo insertion.
  Status UpdateAt(const SlotMatch& match, const UserData& data);

  // Insert a new exact-route identity or replace the payload of its unique
  // existing slot in one probe. `insert_attempted` is true only when no slot
  // existed and the operation reached the cuckoo insertion path. This API is
  // deliberately restricted to the injective exact-route encoding.
  Status UpsertUniqueExact(const ItemType& item, const UserData& data,
                           bool* insert_attempted);

  // Delete only the slot whose fingerprint and associated user data both match.
  Status DeleteWithData(const ItemType &item, const UserData &data);

  // -----------------------------------------------------------------------
  // Stats
  // -----------------------------------------------------------------------

  // Summary information
  std::string Info() const;

  // Number of current inserted items
  size_t Size() const { return num_items_; }

  // A victim entry is still searchable by the filter, but the table is no
  // longer an exact representation of all inserted entries. Callers that
  // rely on authoritative misses must fall back while this is set.
  bool HasVictim() const { return victim_.used; }

  bool HasRejectedInserts() const { return rejected_inserts_; }

  uint32_t VictimTag() const {
    assert(victim_.used);
    return victim_.tag;
  }

  // Check whether an item matches the victim entry's cuckoo location and
  // fingerprint. The caller may additionally require an exact user-data
  // match. This lets a caller with the candidate key set identify the
  // victim's overflow-bitset bucket without making the whole partition
  // inexact.
  bool MatchesVictim(const ItemType& item,
                    const UserData* expected_data = nullptr) const {
    if (!victim_.used) {
      return false;
    }
    size_t i1 = 0;
    size_t i2 = 0;
    uint32_t tag = 0;
    if (!GenerateIndexTagHash(item, &i1, &tag)) {
      return false;
    }
    i2 = AltIndex(i1, tag);
    if (tag != victim_.tag ||
        (i1 != victim_.index && i2 != victim_.index)) {
      return false;
    }
    if (expected_data != nullptr) {
      if constexpr (kHasUserData) {
        if (victim_.data != *expected_data) {
          return false;
        }
      }
    }
    return true;
  }

  // Size of the filter in bytes
  size_t SizeInBytes() const { return table_->SizeInBytes(); }

  bool UsesExactHash32RouteEncoding() const {
    return kUsesExactHash32RouteEncoding && !legacy_route_encoding_;
  }

  uint8_t ExactRouteHashBits() const { return exact_route_hash_bits_; }

  bool SpreadsExactRouteDomain() const { return spread_exact_route_domain_; }

  bool CanEncodeExactHash32RouteItem(const ItemType& item) const {
    if constexpr (!kUsesExactHash32RouteEncoding) {
      (void)item;
      return false;
    }
    size_t index = 0;
    uint32_t tag = 0;
    return GenerateIndexTagHash(item, &index, &tag);
  }

  size_t NumBuckets() const { return table_->NumBuckets(); }

  // -----------------------------------------------------------------------
  // Accessors
  // -----------------------------------------------------------------------

  const TableType<bits_per_item, UserData> *table() const { return table_; }

  // Make a structural snapshot of the filter for versioned copy-on-write.
  std::unique_ptr<CuckooFilter> Clone() const;

  // Serialize the filter state, including the raw table, item count, and
  // victim cache, into a portable byte string suitable for persistence.
  ROCKSDB_NAMESPACE::Status SerializeSnapshot(std::string* dst) const;

  // Restore a filter from SerializeSnapshot() output.
  static ROCKSDB_NAMESPACE::Status DeserializeSnapshot(
      const ROCKSDB_NAMESPACE::Slice& src,
      std::unique_ptr<CuckooFilter>* filter);
};

// ---------------------------------------------------------------------------
// Implementation
// ---------------------------------------------------------------------------

template <typename ItemType, size_t bits_per_item, typename UserData,
          template <size_t, typename> class TableType, typename HashFamily>
Status CuckooFilter<ItemType, bits_per_item, UserData, TableType,
                    HashFamily>::Add(const ItemType &item,
                                     const UserData &data) {
  size_t i;
  uint32_t tag;

  if (!GenerateIndexTagHash(item, &i, &tag)) {
    return NotSupported;
  }
  if (victim_.used) {
    rejected_inserts_ = true;
    return NotEnoughSpace;
  }
  return AddImpl(i, tag, data);
}

template <typename ItemType, size_t bits_per_item, typename UserData,
          template <size_t, typename> class TableType, typename HashFamily>
Status CuckooFilter<ItemType, bits_per_item, UserData, TableType,
                    HashFamily>::AddImpl(const size_t i, const uint32_t tag,
                                         const UserData &data) {
  size_t curindex = i;
  uint32_t curtag = tag;
  UserData curdata = data;
  uint32_t oldtag;
  UserData olddata{};

  for (uint32_t count = 0; count < kMaxCuckooCount; count++) {
    bool kickout = count > 0;
    oldtag = 0;
    if (table_->InsertTagToBucket(curindex, curtag, curdata, kickout, oldtag,
                                  olddata)) {
      num_items_++;
      return Ok;
    }
    if (kickout) {
      curtag = oldtag;
      curdata = std::move(olddata);
    }
    curindex = AltIndex(curindex, curtag);
  }

  victim_.index = curindex;
  victim_.tag = curtag;
  victim_.data = std::move(curdata);
  victim_.used = true;
  return Ok;
}

template <typename ItemType, size_t bits_per_item, typename UserData,
          template <size_t, typename> class TableType, typename HashFamily>
Status CuckooFilter<ItemType, bits_per_item, UserData, TableType,
                    HashFamily>::Contain(const ItemType &key) const {
  bool found = false;
  size_t i1, i2;
  uint32_t tag;

  if (!GenerateIndexTagHash(key, &i1, &tag)) {
    return NotSupported;
  }
  i2 = AltIndex(i1, tag);

  assert(i1 == AltIndex(i2, tag));

  found = victim_.used && (tag == victim_.tag) &&
          (i1 == victim_.index || i2 == victim_.index);

  if (found || table_->FindTagInBuckets(i1, i2, tag)) {
    return Ok;
  } else {
    return NotFound;
  }
}

template <typename ItemType, size_t bits_per_item, typename UserData,
          template <size_t, typename> class TableType, typename HashFamily>
Status CuckooFilter<ItemType, bits_per_item, UserData, TableType,
                    HashFamily>::Contain(const ItemType &key,
                                         UserData *data) const {
  size_t i1, i2;
  uint32_t tag;

  if (!GenerateIndexTagHash(key, &i1, &tag)) {
    return NotSupported;
  }
  i2 = AltIndex(i1, tag);

  assert(i1 == AltIndex(i2, tag));

  // Check victim cache first
  if (victim_.used && (tag == victim_.tag) &&
      (i1 == victim_.index || i2 == victim_.index)) {
    if (data) *data = victim_.data;
    return Ok;
  }

  // Search both buckets with data retrieval
  if (table_->FindTagInBucketsWithData(i1, i2, tag, data)) {
    return Ok;
  }

  return NotFound;
}

template <typename ItemType, size_t bits_per_item, typename UserData,
          template <size_t, typename> class TableType, typename HashFamily>
Status CuckooFilter<ItemType, bits_per_item, UserData, TableType,
                    HashFamily>::FindAll(const ItemType& key,
                                          SlotMatch* matches,
                                          const size_t matches_capacity,
                                          size_t* match_count) const {
  if (match_count == nullptr) {
    return NotSupported;
  }
  *match_count = 0;

  size_t i1 = 0;
  uint32_t tag = 0;
  if (!GenerateIndexTagHash(key, &i1, &tag)) {
    return NotSupported;
  }
  const size_t i2 = AltIndex(i1, tag);
  assert(i1 == AltIndex(i2, tag));

  const auto append = [&](const size_t bucket, const size_t slot,
                          const bool is_victim, const UserData& data) {
    if (*match_count >= matches_capacity || matches == nullptr) {
      return false;
    }
    matches[*match_count] = SlotMatch{bucket, slot, tag, data, is_victim};
    ++(*match_count);
    return true;
  };

  const auto append_bucket_matches = [&](const size_t bucket) {
    std::array<size_t, TableType<bits_per_item, UserData>::kSlotsPerBucket>
        slots{};
    const size_t bucket_match_count = table_->FindTagSlotsInBucket(
        bucket, tag, slots.data(), slots.size());
    for (size_t match_index = 0; match_index < bucket_match_count;
         ++match_index) {
      const size_t slot = slots[match_index];
      UserData data{};
      if constexpr (kHasUserData) {
        data = table_->ReadUserData(bucket, slot);
      }
      if (!append(bucket, slot, /*is_victim=*/false, data)) {
        return false;
      }
    }
    return true;
  };
  if (!append_bucket_matches(i1) ||
      (i2 != i1 && !append_bucket_matches(i2))) {
    return NotEnoughSpace;
  }
  if (victim_.used && tag == victim_.tag &&
      (i1 == victim_.index || i2 == victim_.index) &&
      !append(victim_.index, 0, /*is_victim=*/true, victim_.data)) {
    return NotEnoughSpace;
  }
  return *match_count == 0 ? NotFound : Ok;
}

template <typename ItemType, size_t bits_per_item, typename UserData,
          template <size_t, typename> class TableType, typename HashFamily>
Status CuckooFilter<ItemType, bits_per_item, UserData, TableType,
                    HashFamily>::FindUniqueExactSlot(
    const ItemType& item, SlotMatch* match) const {
  if constexpr (!kUsesExactHash32RouteEncoding || !kHasUserData) {
    (void)item;
    (void)match;
    return NotSupported;
  }
  if (legacy_route_encoding_) {
    return NotSupported;
  }

  size_t i1 = 0;
  uint32_t tag = 0;
  if (!GenerateIndexTagHash(item, &i1, &tag)) {
    return NotSupported;
  }
  const size_t i2 = AltIndex(i1, tag);
  size_t match_count = 0;
  size_t match_bucket = 0;
  size_t match_slot = 0;
  const auto scan_bucket = [&](const size_t bucket) {
    std::array<size_t, TableType<bits_per_item, UserData>::kSlotsPerBucket>
        slots{};
    const size_t count = table_->FindTagSlotsInBucket(
        bucket, tag, slots.data(), slots.size());
    match_count += count;
    if (count != 0) {
      match_bucket = bucket;
      match_slot = slots[count - 1];
    }
  };
  scan_bucket(i1);
  if (i2 != i1) {
    scan_bucket(i2);
  }
  const bool victim_match =
      victim_.used && victim_.tag == tag &&
      (victim_.index == i1 || victim_.index == i2);
  match_count += victim_match ? 1 : 0;
  if (match_count == 0) {
    return NotFound;
  }
  if (match_count != 1) {
    return NotSupported;
  }
  if (match != nullptr) {
    const UserData found_data =
        victim_match ? victim_.data
                     : table_->ReadUserData(match_bucket, match_slot);
    *match = SlotMatch{victim_match ? victim_.index : match_bucket,
                       victim_match ? 0 : match_slot, tag, found_data,
                       victim_match};
  }
  return Ok;
}

template <typename ItemType, size_t bits_per_item, typename UserData,
          template <size_t, typename> class TableType, typename HashFamily>
Status CuckooFilter<ItemType, bits_per_item, UserData, TableType,
                    HashFamily>::FindUniqueExact(const ItemType& item,
                                                 UserData* data) const {
  SlotMatch match;
  const Status status = FindUniqueExactSlot(item, &match);
  if (status == Ok && data != nullptr) {
    *data = match.data;
  }
  return status;
}

template <typename ItemType, size_t bits_per_item, typename UserData,
          template <size_t, typename> class TableType, typename HashFamily>
Status CuckooFilter<ItemType, bits_per_item, UserData, TableType,
                    HashFamily>::Delete(const ItemType &key) {
  return DeleteImpl(key, nullptr);
}

template <typename ItemType, size_t bits_per_item, typename UserData,
          template <size_t, typename> class TableType, typename HashFamily>
Status CuckooFilter<ItemType, bits_per_item, UserData, TableType,
                    HashFamily>::DeleteWithData(const ItemType &key,
                                                const UserData &data) {
  return DeleteImpl(key, &data);
}

template <typename ItemType, size_t bits_per_item, typename UserData,
          template <size_t, typename> class TableType, typename HashFamily>
Status CuckooFilter<ItemType, bits_per_item, UserData, TableType,
                    HashFamily>::DeleteImpl(const ItemType &key,
                                            const UserData *expected_data) {
  size_t i1, i2;
  uint32_t tag;

  if (!GenerateIndexTagHash(key, &i1, &tag)) {
    return NotSupported;
  }
  i2 = AltIndex(i1, tag);

  const auto delete_from_bucket = [&](const size_t bucket) {
    return expected_data == nullptr
               ? table_->DeleteTagFromBucket(bucket, tag)
               : table_->DeleteTagFromBucketWithData(bucket, tag,
                                                     *expected_data);
  };
  const auto victim_matches = [&]() {
    if (!victim_.used || tag != victim_.tag ||
        (i1 != victim_.index && i2 != victim_.index)) {
      return false;
    }
    if (expected_data == nullptr) {
      return true;
    }
    if constexpr (kHasUserData) {
      return victim_.data == *expected_data;
    }
    return true;
  };

  if (delete_from_bucket(i1)) {
    num_items_--;
    goto TryEliminateVictim;
  } else if (delete_from_bucket(i2)) {
    num_items_--;
    goto TryEliminateVictim;
  } else if (victim_matches()) {
    victim_.used = false;
    return Ok;
  } else {
    return NotFound;
  }
TryEliminateVictim:
  TryEliminateVictim();
  return Ok;
}

template <typename ItemType, size_t bits_per_item, typename UserData,
          template <size_t, typename> class TableType, typename HashFamily>
void CuckooFilter<ItemType, bits_per_item, UserData, TableType,
                  HashFamily>::TryEliminateVictim() {
  if (!victim_.used) {
    return;
  }
  victim_.used = false;
  const size_t i = victim_.index;
  const uint32_t victim_tag = victim_.tag;
  UserData data = std::move(victim_.data);
  AddImpl(i, victim_tag, data);
}

template <typename ItemType, size_t bits_per_item, typename UserData,
          template <size_t, typename> class TableType, typename HashFamily>
Status CuckooFilter<ItemType, bits_per_item, UserData, TableType,
                    HashFamily>::DeleteAt(const SlotMatch& match) {
  if (match.is_victim) {
    if (!victim_.used || victim_.index != match.bucket ||
        victim_.tag != match.tag) {
      return NotFound;
    }
    if constexpr (kHasUserData) {
      if (victim_.data != match.data) {
        return NotFound;
      }
    }
    victim_.used = false;
    return Ok;
  }

  if (match.bucket >= table_->NumBuckets() ||
      match.slot >= TableType<bits_per_item, UserData>::kSlotsPerBucket ||
      table_->ReadTag(match.bucket, match.slot) != match.tag) {
    return NotFound;
  }
  if constexpr (kHasUserData) {
    if (table_->ReadUserData(match.bucket, match.slot) != match.data) {
      return NotFound;
    }
  }
  table_->WriteTag(match.bucket, match.slot, 0);
  if constexpr (kHasUserData) {
    table_->WriteUserData(match.bucket, match.slot, UserData{});
  }
  assert(num_items_ > 0);
  --num_items_;
  TryEliminateVictim();
  return Ok;
}

template <typename ItemType, size_t bits_per_item, typename UserData,
          template <size_t, typename> class TableType, typename HashFamily>
Status CuckooFilter<ItemType, bits_per_item, UserData, TableType,
                    HashFamily>::UpdateAt(const SlotMatch& match,
                                          const UserData& data) {
  if constexpr (!kHasUserData) {
    (void)match;
    (void)data;
    return NotSupported;
  }

  if (match.is_victim) {
    if (!victim_.used || victim_.index != match.bucket ||
        victim_.tag != match.tag || victim_.data != match.data) {
      return NotFound;
    }
    victim_.data = data;
    return Ok;
  }

  if (match.bucket >= table_->NumBuckets() ||
      match.slot >= TableType<bits_per_item, UserData>::kSlotsPerBucket ||
      table_->ReadTag(match.bucket, match.slot) != match.tag ||
      table_->ReadUserData(match.bucket, match.slot) != match.data) {
    return NotFound;
  }
  table_->WriteUserData(match.bucket, match.slot, data);
  return Ok;
}

template <typename ItemType, size_t bits_per_item, typename UserData,
          template <size_t, typename> class TableType, typename HashFamily>
Status CuckooFilter<ItemType, bits_per_item, UserData, TableType,
                    HashFamily>::UpsertUniqueExact(
    const ItemType& item, const UserData& data, bool* insert_attempted) {
  if (insert_attempted != nullptr) {
    *insert_attempted = false;
  }
  if constexpr (!kUsesExactHash32RouteEncoding || !kHasUserData) {
    (void)item;
    (void)data;
    return NotSupported;
  }
  if (legacy_route_encoding_) {
    return NotSupported;
  }

  size_t i1 = 0;
  uint32_t tag = 0;
  if (!GenerateIndexTagHash(item, &i1, &tag)) {
    return NotSupported;
  }
  const size_t i2 = AltIndex(i1, tag);

  size_t match_count = 0;
  size_t match_bucket = 0;
  size_t match_slot = 0;
  bool match_is_victim = false;
  const auto scan_bucket = [&](const size_t bucket) {
    std::array<size_t, TableType<bits_per_item, UserData>::kSlotsPerBucket>
        slots{};
    const size_t bucket_match_count = table_->FindTagSlotsInBucket(
        bucket, tag, slots.data(), slots.size());
    if (bucket_match_count != 0) {
      match_count += bucket_match_count;
      match_bucket = bucket;
      match_slot = slots[bucket_match_count - 1];
      match_is_victim = false;
    }
  };
  scan_bucket(i1);
  if (i2 != i1) {
    scan_bucket(i2);
  }
  if (victim_.used && victim_.tag == tag &&
      (victim_.index == i1 || victim_.index == i2)) {
    ++match_count;
    match_is_victim = true;
  }

  if (match_count > 1) {
    return NotSupported;
  }
  if (match_count == 1) {
    if (match_is_victim) {
      if (victim_.data != data) {
        victim_.data = data;
      }
    } else if (table_->ReadUserData(match_bucket, match_slot) != data) {
      table_->WriteUserData(match_bucket, match_slot, data);
    }
    return Ok;
  }

  if (insert_attempted != nullptr) {
    *insert_attempted = true;
  }
  if (victim_.used) {
    rejected_inserts_ = true;
    return NotEnoughSpace;
  }
  return AddImpl(i1, tag, data);
}

template <typename ItemType, size_t bits_per_item, typename UserData,
          template <size_t, typename> class TableType, typename HashFamily>
std::string CuckooFilter<ItemType, bits_per_item, UserData, TableType,
                         HashFamily>::Info() const {
  std::stringstream ss;
  ss << "CuckooFilter Status:\n"
     << "\t\t" << table_->Info() << "\n"
     << "\t\tKeys stored: " << Size() << "\n"
     << "\t\tLoad factor: " << LoadFactor() << "\n"
     << "\t\tHashtable size: " << (table_->SizeInBytes() >> 10) << " KB\n";
  if (Size() > 0) {
    ss << "\t\tbit/key:   " << BitsPerItem() << "\n";
  } else {
    ss << "\t\tbit/key:   N/A\n";
  }
  return ss.str();
}

template <typename ItemType, size_t bits_per_item, typename UserData,
          template <size_t, typename> class TableType, typename HashFamily>
std::unique_ptr<
    CuckooFilter<ItemType, bits_per_item, UserData, TableType, HashFamily>>
CuckooFilter<ItemType, bits_per_item, UserData, TableType, HashFamily>::Clone()
    const {
  auto clone = std::unique_ptr<CuckooFilter>(
      new CuckooFilter(static_cast<size_t>(1), exact_route_hash_bits_));
  delete clone->table_;
  clone->table_ =
      new TableType<bits_per_item, UserData>(table_->NumBucketsValue());

  clone->table_->ImportBucketData(table_->RawBucketData(),
                                  table_->RawBucketDataSize());
  if constexpr (kHasUserData) {
    clone->table_->ImportUserDataBucketData(
        table_->RawUserDataBucketData(), table_->RawUserDataBucketDataSize());
  }

  clone->num_items_ = num_items_;
  clone->victim_ = victim_;
  clone->hasher_ = hasher_;
  clone->legacy_route_encoding_ = legacy_route_encoding_;
  clone->exact_route_hash_bits_ = exact_route_hash_bits_;
  clone->spread_exact_route_domain_ = spread_exact_route_domain_;
  clone->rejected_inserts_ = rejected_inserts_;
  return clone;
}

template <typename ItemType, size_t bits_per_item, typename UserData,
          template <size_t, typename> class TableType, typename HashFamily>
ROCKSDB_NAMESPACE::Status
CuckooFilter<ItemType, bits_per_item, UserData, TableType,
             HashFamily>::SerializeSnapshot(std::string* dst) const {
  if (dst == nullptr) {
    return ROCKSDB_NAMESPACE::Status::InvalidArgument("snapshot output is null");
  }
  static_assert(std::is_trivially_copyable<UserData>::value,
                "CuckooFilter snapshot requires trivially copyable UserData");

  std::string payload;
  payload.reserve(table_->RawBucketDataSize() +
                  table_->RawUserDataBucketDataSize() + sizeof(UserData));
  payload.append(table_->RawBucketData(), table_->RawBucketDataSize());
  if constexpr (kHasUserData) {
    payload.append(table_->RawUserDataBucketData(),
                   table_->RawUserDataBucketDataSize());
    if (victim_.used) {
      payload.append(reinterpret_cast<const char*>(&victim_.data),
                     sizeof(UserData));
    }
  }

  dst->clear();
  dst->reserve(4 + 2 + 2 + 4 + 8 + 8 + 8 + 4 + 1 + 8 + 8 + 8 +
               payload.size());
  ROCKSDB_NAMESPACE::PutFixed32(dst, kSnapshotMagic);
  ROCKSDB_NAMESPACE::PutFixed16(dst, kSnapshotMajorVersion);
  ROCKSDB_NAMESPACE::PutFixed16(dst, kSnapshotMinorVersion);
  dst->push_back(static_cast<char>(kUsesExactHash32RouteEncoding ? 1 : 0));
  dst->push_back(static_cast<char>(rejected_inserts_ ? 1 : 0));
  dst->push_back(static_cast<char>(exact_route_hash_bits_));
  dst->push_back(static_cast<char>(spread_exact_route_domain_ ? 1 : 0));
  ROCKSDB_NAMESPACE::PutFixed64(dst, static_cast<uint64_t>(table_->NumBucketsValue()));
  ROCKSDB_NAMESPACE::PutFixed64(dst, static_cast<uint64_t>(num_items_));
  ROCKSDB_NAMESPACE::PutFixed64(dst, static_cast<uint64_t>(victim_.index));
  ROCKSDB_NAMESPACE::PutFixed32(dst, victim_.tag);
  dst->push_back(static_cast<char>(victim_.used ? 1 : 0));
  ROCKSDB_NAMESPACE::PutFixed64(dst, static_cast<uint64_t>(table_->RawBucketDataSize()));
  ROCKSDB_NAMESPACE::PutFixed64(dst, static_cast<uint64_t>(table_->RawUserDataBucketDataSize()));
  ROCKSDB_NAMESPACE::PutFixed64(dst, static_cast<uint64_t>(victim_.used && kHasUserData ? sizeof(UserData) : 0));
  ROCKSDB_NAMESPACE::PutFixed64(dst, static_cast<uint64_t>(payload.size()));
  dst->append(payload);
  return ROCKSDB_NAMESPACE::Status::OK();
}

template <typename ItemType, size_t bits_per_item, typename UserData,
          template <size_t, typename> class TableType, typename HashFamily>
ROCKSDB_NAMESPACE::Status CuckooFilter<ItemType, bits_per_item, UserData,
                                       TableType, HashFamily>::DeserializeSnapshot(
    const ROCKSDB_NAMESPACE::Slice& src,
    std::unique_ptr<CuckooFilter>* filter) {
  if (filter == nullptr) {
    return ROCKSDB_NAMESPACE::Status::InvalidArgument("snapshot output is null");
  }
  static_assert(std::is_trivially_copyable<UserData>::value,
                "CuckooFilter snapshot requires trivially copyable UserData");

  filter->reset();
  if (src.size() < 4 + 2 + 2 + 8 + 8 + 8 + 4 + 1 + 8 + 4 + 4) {
    return ROCKSDB_NAMESPACE::Status::Corruption("snapshot too small");
  }

  ROCKSDB_NAMESPACE::Slice cursor = src;

  uint32_t magic = 0;
  if (!GetFixed32(&cursor, &magic)) {
    return ROCKSDB_NAMESPACE::Status::Corruption("snapshot header truncated");
  }
  if (magic != kSnapshotMagic) {
    return ROCKSDB_NAMESPACE::Status::Corruption("bad cuckoo filter snapshot magic");
  }

  uint16_t major_version = 0;
  uint16_t minor_version = 0;
  if (!GetFixed16(&cursor, &major_version) || !GetFixed16(&cursor, &minor_version)) {
    return ROCKSDB_NAMESPACE::Status::Corruption("snapshot header truncated");
  }
  if (major_version != kSnapshotMajorVersion ||
      minor_version > kSnapshotMinorVersion) {
    return ROCKSDB_NAMESPACE::Status::Corruption("unsupported cuckoo filter snapshot version");
  }

  bool legacy_route_encoding = false;
  bool rejected_inserts = false;
  bool rejected_inserts_known = false;
  uint8_t exact_route_hash_bits = 32;
  bool spread_exact_route_domain = false;
  if (minor_version == 0) {
    // Version 0 predates ExactHash32RouteHasher. Only that filter type must
    // be quarantined; generic cuckoo snapshots retain their old semantics.
    legacy_route_encoding = kUsesExactHash32RouteEncoding;
  } else {
    if (cursor.empty()) {
      return ROCKSDB_NAMESPACE::Status::Corruption("snapshot header truncated");
    }
    const bool snapshot_uses_exact_route_encoding = cursor[0] != 0;
    cursor.remove_prefix(1);
    if (snapshot_uses_exact_route_encoding !=
        kUsesExactHash32RouteEncoding) {
      return ROCKSDB_NAMESPACE::Status::Corruption(
          "cuckoo filter snapshot encoding does not match filter type");
    }
    if (minor_version >= 2) {
      if (cursor.empty()) {
        return ROCKSDB_NAMESPACE::Status::Corruption("snapshot header truncated");
      }
      rejected_inserts = cursor[0] != 0;
      rejected_inserts_known = true;
      cursor.remove_prefix(1);
    }
    if (minor_version >= 3) {
      if (cursor.empty()) {
        return ROCKSDB_NAMESPACE::Status::Corruption("snapshot header truncated");
      }
      exact_route_hash_bits = static_cast<uint8_t>(cursor[0]);
      cursor.remove_prefix(1);
      if (exact_route_hash_bits == 0 || exact_route_hash_bits > 32) {
        return ROCKSDB_NAMESPACE::Status::Corruption(
            "invalid exact route hash width");
      }
    }
    if (minor_version >= 4) {
      if (cursor.empty()) {
        return ROCKSDB_NAMESPACE::Status::Corruption("snapshot header truncated");
      }
      spread_exact_route_domain = cursor[0] != 0;
      cursor.remove_prefix(1);
    }
  }

  uint64_t num_buckets = 0;
  uint64_t num_items = 0;
  uint64_t victim_index = 0;
  uint32_t victim_tag = 0;
  uint8_t victim_used = 0;
  uint64_t raw_bucket_bytes = 0;
  uint64_t raw_user_bytes = 0;
  uint64_t victim_bytes = 0;
  uint64_t payload_size = 0;
  if (!ROCKSDB_NAMESPACE::GetFixed64(&cursor, &num_buckets) ||
      !ROCKSDB_NAMESPACE::GetFixed64(&cursor, &num_items) ||
      !ROCKSDB_NAMESPACE::GetFixed64(&cursor, &victim_index) ||
      !ROCKSDB_NAMESPACE::GetFixed32(&cursor, &victim_tag) ||
      cursor.empty()) {
    return ROCKSDB_NAMESPACE::Status::Corruption("snapshot header truncated");
  }
  victim_used = static_cast<uint8_t>(cursor[0]);
  cursor.remove_prefix(1);
  if (!ROCKSDB_NAMESPACE::GetFixed64(&cursor, &raw_bucket_bytes) ||
      !ROCKSDB_NAMESPACE::GetFixed64(&cursor, &raw_user_bytes) ||
      !ROCKSDB_NAMESPACE::GetFixed64(&cursor, &victim_bytes) ||
      !ROCKSDB_NAMESPACE::GetFixed64(&cursor, &payload_size)) {
    return ROCKSDB_NAMESPACE::Status::Corruption("snapshot header truncated");
  }

  if (num_buckets == 0) {
    return ROCKSDB_NAMESPACE::Status::Corruption("invalid cuckoo filter bucket count");
  }

  auto restored = std::unique_ptr<CuckooFilter>(
      new CuckooFilter(1, exact_route_hash_bits));
  delete restored->table_;
  restored->table_ = new TableType<bits_per_item, UserData>(num_buckets);

  const uint64_t expected_bucket_bytes = restored->table_->RawBucketDataSize();
  const uint64_t expected_user_bytes =
      restored->table_->RawUserDataBucketDataSize();
  const uint64_t expected_victim_bytes = victim_used ? sizeof(UserData) : 0;
  if (raw_bucket_bytes != expected_bucket_bytes ||
      raw_user_bytes != expected_user_bytes ||
      victim_bytes != expected_victim_bytes ||
      payload_size != raw_bucket_bytes + raw_user_bytes + victim_bytes) {
    return ROCKSDB_NAMESPACE::Status::Corruption("snapshot payload too small");
  }
  if (cursor.size() < payload_size) {
    return ROCKSDB_NAMESPACE::Status::Corruption("snapshot truncated");
  }

  restored->num_items_ = static_cast<size_t>(num_items);
  restored->victim_.used = victim_used != 0;
  restored->victim_.index = static_cast<size_t>(victim_index);
  restored->victim_.tag = victim_tag;
  restored->hasher_ = HashFamily();
  restored->legacy_route_encoding_ = legacy_route_encoding;
  restored->exact_route_hash_bits_ = exact_route_hash_bits;
  restored->spread_exact_route_domain_ = spread_exact_route_domain;
  restored->rejected_inserts_ = rejected_inserts_known
                                    ? rejected_inserts
                                    : (kUsesExactHash32RouteEncoding &&
                                       restored->victim_.used);

  restored->table_->ImportBucketData(cursor.data(),
                                     restored->table_->RawBucketDataSize());
  cursor.remove_prefix(restored->table_->RawBucketDataSize());
  if constexpr (kHasUserData) {
    restored->table_->ImportUserDataBucketData(
        cursor.data(), restored->table_->RawUserDataBucketDataSize());
    cursor.remove_prefix(restored->table_->RawUserDataBucketDataSize());
    if (restored->victim_.used) {
      std::memcpy(&restored->victim_.data, cursor.data(), sizeof(UserData));
      cursor.remove_prefix(sizeof(UserData));
    }
  }

  if (!cursor.empty()) {
    return ROCKSDB_NAMESPACE::Status::Corruption("snapshot trailing bytes mismatch");
  }
  if (restored->victim_.used && restored->victim_.index >= num_buckets) {
    return ROCKSDB_NAMESPACE::Status::Corruption("victim index out of range");
  }

  *filter = std::move(restored);
  return ROCKSDB_NAMESPACE::Status::OK();
}

}  // namespace cuckoofilter
