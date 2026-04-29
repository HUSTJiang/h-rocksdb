// Cuckoo Filter implementation.
// Extended to support per-entry user data: each entry stores
// fingerprint + UserData instead of just a fingerprint.
//
// When UserData is NoUserData (default), the filter behaves identically
// to the original cuckoo filter with no extra memory overhead.

#pragma once

#include <algorithm>
#include <cassert>
#include <cstdint>
#include <cstring>
#include <functional>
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
  static constexpr uint16_t kSnapshotMinorVersion = 0;

  static constexpr bool kHasUserData =
      !std::is_same<UserData, NoUserData>::value;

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

  inline void GenerateIndexTagHash(const ItemType &item, size_t *index,
                                   uint32_t *tag) const {
    const uint64_t hash = hasher_(item);
    *index = IndexHash(hash >> 32);
    *tag = TagHash(static_cast<uint32_t>(hash));
  }

  inline size_t AltIndex(const size_t index, const uint32_t tag) const {
    // 0x5bd1e995 is the hash constant from MurmurHash2
    return IndexHash((uint32_t)(index ^ (tag * 0x5bd1e995)));
  }

  Status AddImpl(const size_t i, const uint32_t tag, const UserData &data);

  // Load factor is the fraction of occupancy
  double LoadFactor() const { return 1.0 * Size() / table_->SizeInTags(); }

  double BitsPerItem() const { return 8.0 * table_->SizeInBytes() / Size(); }

 public:
  explicit CuckooFilter(const size_t max_num_keys)
      : num_items_(0), victim_(), hasher_() {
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

  // -----------------------------------------------------------------------
  // Stats
  // -----------------------------------------------------------------------

  // Summary information
  std::string Info() const;

  // Number of current inserted items
  size_t Size() const { return num_items_; }

  // Size of the filter in bytes
  size_t SizeInBytes() const { return table_->SizeInBytes(); }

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

  if (victim_.used) {
    return NotEnoughSpace;
  }

  GenerateIndexTagHash(item, &i, &tag);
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

  GenerateIndexTagHash(key, &i1, &tag);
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

  GenerateIndexTagHash(key, &i1, &tag);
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
                    HashFamily>::Delete(const ItemType &key) {
  size_t i1, i2;
  uint32_t tag;

  GenerateIndexTagHash(key, &i1, &tag);
  i2 = AltIndex(i1, tag);

  if (table_->DeleteTagFromBucket(i1, tag)) {
    num_items_--;
    goto TryEliminateVictim;
  } else if (table_->DeleteTagFromBucket(i2, tag)) {
    num_items_--;
    goto TryEliminateVictim;
  } else if (victim_.used && tag == victim_.tag &&
             (i1 == victim_.index || i2 == victim_.index)) {
    victim_.used = false;
    return Ok;
  } else {
    return NotFound;
  }
TryEliminateVictim:
  if (victim_.used) {
    victim_.used = false;
    size_t i = victim_.index;
    uint32_t victim_tag = victim_.tag;
    UserData data = std::move(victim_.data);
    AddImpl(i, victim_tag, data);
  }
  return Ok;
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
  auto clone =
      std::unique_ptr<CuckooFilter>(new CuckooFilter(static_cast<size_t>(1)));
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
  dst->reserve(4 + 2 + 2 + 8 + 8 + 8 + 4 + 1 + 8 + 8 + 8 + payload.size());
  ROCKSDB_NAMESPACE::PutFixed32(dst, kSnapshotMagic);
  ROCKSDB_NAMESPACE::PutFixed16(dst, kSnapshotMajorVersion);
  ROCKSDB_NAMESPACE::PutFixed16(dst, kSnapshotMinorVersion);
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
  if (major_version != kSnapshotMajorVersion || minor_version > kSnapshotMinorVersion) {
    return ROCKSDB_NAMESPACE::Status::Corruption("unsupported cuckoo filter snapshot version");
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

  auto restored = std::unique_ptr<CuckooFilter>(new CuckooFilter(1));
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
