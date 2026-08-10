// Copyright (c) 2013, Carnegie Mellon University
// All rights reserved.
// Redistribution and use in source and binary forms, with or without
// modification, are permitted.
//
// Cuckoo Filter single table implementation.
// Extended to support per-entry user data alongside fingerprints.

#pragma once

#include <cassert>
#include <cstdint>
#include <cstring>
#include <sstream>
#include <type_traits>

#include "port/port.h"
#include "util/coding.h"
#include "util/random.h"

namespace cuckoofilter {

// Tag type indicating no user data is stored per entry.
struct NoUserData {};

namespace detail {

inline uint64_t HasZero4(uint64_t x) {
  return ((x)-0x1111ULL) & (~x) & 0x8888ULL;
}

inline bool HasValue4(uint64_t x, uint32_t n) {
  return HasZero4(x ^ (0x1111ULL * n)) != 0;
}

inline uint64_t HasZero8(uint64_t x) {
  return ((x)-0x01010101ULL) & (~x) & 0x80808080ULL;
}

inline bool HasValue8(uint64_t x, uint32_t n) {
  return HasZero8(x ^ (0x01010101ULL * n)) != 0;
}

inline uint64_t HasZero12(uint64_t x) {
  return ((x)-0x001001001001ULL) & (~x) & 0x800800800800ULL;
}

inline bool HasValue12(uint64_t x, uint32_t n) {
  return HasZero12(x ^ (0x001001001001ULL * n)) != 0;
}

inline uint64_t HasZero16(uint64_t x) {
  return ((x)-0x0001000100010001ULL) & (~x) & 0x8000800080008000ULL;
}

inline bool HasValue16(uint64_t x, uint32_t n) {
  return HasZero16(x ^ (0x0001000100010001ULL * n)) != 0;
}

}  // namespace detail

// The most naive table implementation: one huge bit array for fingerprints,
// with an optional parallel array for per-entry user data.
//
// Template parameters:
//   bits_per_tag: number of bits for each fingerprint
//   UserData: type of data stored alongside each fingerprint (default: none)
template <size_t bits_per_tag, typename UserData = NoUserData>
class SingleTable {
  static constexpr bool kHasUserData =
      !std::is_same<UserData, NoUserData>::value;
  static_assert(bits_per_tag == 2 || bits_per_tag == 4 || bits_per_tag == 8 ||
                    bits_per_tag == 12 || bits_per_tag == 16 ||
                    bits_per_tag == 32,
                "Unsupported cuckoo filter tag size");
  static_assert(ROCKSDB_NAMESPACE::port::kLittleEndian,
                "SingleTable requires little-endian layout");

  static const size_t kTagsPerBucket = 4;
  static const size_t kBytesPerBucket =
      (bits_per_tag * kTagsPerBucket + 7) >> 3;
  static const uint32_t kTagMask = (1ULL << bits_per_tag) - 1;
  // NOTE: accommodate extra buckets if necessary to avoid overrun
  // as we always read a uint64
  static const size_t kPaddingBuckets =
      ((((kBytesPerBucket + 7) / 8) * 8) - 1) / kBytesPerBucket;

  struct Bucket {
    char bits_[kBytesPerBucket];
  } __attribute__((__packed__));

  struct UserDataBucket {
    UserData data[kTagsPerBucket];
  };

  Bucket *buckets_;
  UserDataBucket *userdata_buckets_;
  size_t num_buckets_;

  template <typename T>
  static T LoadUnaligned(const char *ptr) {
    T value;
    ROCKSDB_NAMESPACE::GetUnaligned(reinterpret_cast<const T *>(ptr), &value);
    return value;
  }

  template <typename T>
  static void StoreUnaligned(char *ptr, T value) {
    ROCKSDB_NAMESPACE::PutUnaligned(reinterpret_cast<T *>(ptr), value);
  }

 public:
  static constexpr size_t kTagSize = bits_per_tag;
  static constexpr size_t kSlotsPerBucket = kTagsPerBucket;

  explicit SingleTable(const size_t num)
      : buckets_(nullptr), userdata_buckets_(nullptr), num_buckets_(num) {
    buckets_ = new Bucket[num_buckets_ + kPaddingBuckets];
    memset(buckets_, 0, kBytesPerBucket * (num_buckets_ + kPaddingBuckets));
    if constexpr (kHasUserData) {
      userdata_buckets_ = new UserDataBucket[num_buckets_]();
    }
  }

  ~SingleTable() {
    delete[] buckets_;
    if constexpr (kHasUserData) {
      delete[] userdata_buckets_;
    }
  }

  // Disallow copy
  SingleTable(const SingleTable &) = delete;
  SingleTable &operator=(const SingleTable &) = delete;

  size_t NumBuckets() const { return num_buckets_; }

  size_t SizeInBytes() const {
    size_t size = kBytesPerBucket * num_buckets_;
    if constexpr (kHasUserData) {
      size += sizeof(UserDataBucket) * num_buckets_;
    }
    return size;
  }

  size_t SizeInTags() const { return kTagsPerBucket * num_buckets_; }

  std::string Info() const {
    std::stringstream ss;
    ss << "SingleHashtable with tag size: " << bits_per_tag << " bits\n";
    ss << "\t\tAssociativity: " << kTagsPerBucket << "\n";
    ss << "\t\tTotal # of rows: " << num_buckets_ << "\n";
    ss << "\t\tTotal # slots: " << SizeInTags() << "\n";
    if constexpr (kHasUserData) {
      ss << "\t\tUserData size per entry: " << sizeof(UserData) << " bytes\n";
    }
    return ss.str();
  }

  // -----------------------------------------------------------------------
  // Tag (fingerprint) read/write
  // -----------------------------------------------------------------------

  // Read tag from pos(i,j)
  inline uint32_t ReadTag(const size_t i, const size_t j) const {
    const char *p = buckets_[i].bits_;
    uint32_t tag = 0;
    if (bits_per_tag == 2) {
      tag = static_cast<uint8_t>(p[0]) >> (j * 2);
    } else if (bits_per_tag == 4) {
      p += (j >> 1);
      tag = static_cast<uint8_t>(p[0]) >> ((j & 1) << 2);
    } else if (bits_per_tag == 8) {
      p += j;
      tag = static_cast<uint8_t>(p[0]);
    } else if (bits_per_tag == 12) {
      p += j + (j >> 1);
      tag = LoadUnaligned<uint16_t>(p) >> ((j & 1) << 2);
    } else if (bits_per_tag == 16) {
      p += (j << 1);
      tag = LoadUnaligned<uint16_t>(p);
    } else if (bits_per_tag == 32) {
      p += (j << 2);
      tag = LoadUnaligned<uint32_t>(p);
    }
    return tag & kTagMask;
  }

  // Write tag to pos(i,j)
  inline void WriteTag(const size_t i, const size_t j, const uint32_t t) {
    char *p = buckets_[i].bits_;
    uint32_t tag = t & kTagMask;
    if (bits_per_tag == 2) {
      uint8_t value = static_cast<uint8_t>(p[0]);
      const uint8_t shift = static_cast<uint8_t>(2 * j);
      value &= static_cast<uint8_t>(~(uint8_t{0x3} << shift));
      value |= static_cast<uint8_t>(tag << shift);
      p[0] = static_cast<char>(value);
    } else if (bits_per_tag == 4) {
      p += (j >> 1);
      if ((j & 1) == 0) {
        uint8_t value = static_cast<uint8_t>(p[0]);
        value &= 0xf0;
        value |= static_cast<uint8_t>(tag);
        p[0] = static_cast<char>(value);
      } else {
        uint8_t value = static_cast<uint8_t>(p[0]);
        value &= 0x0f;
        value |= static_cast<uint8_t>(tag << 4);
        p[0] = static_cast<char>(value);
      }
    } else if (bits_per_tag == 8) {
      p[j] = static_cast<char>(tag);
    } else if (bits_per_tag == 12) {
      p += (j + (j >> 1));
      uint16_t value = LoadUnaligned<uint16_t>(p);
      if ((j & 1) == 0) {
        value &= 0xf000;
        value |= static_cast<uint16_t>(tag);
      } else {
        value &= 0x000f;
        value |= static_cast<uint16_t>(tag << 4);
      }
      StoreUnaligned<uint16_t>(p, value);
    } else if (bits_per_tag == 16) {
      StoreUnaligned<uint16_t>(p + (j << 1), static_cast<uint16_t>(tag));
    } else if (bits_per_tag == 32) {
      StoreUnaligned<uint32_t>(p + (j << 2), tag);
    }
  }

  // -----------------------------------------------------------------------
  // User data read/write (only meaningful when kHasUserData is true)
  // -----------------------------------------------------------------------

  inline const UserData &ReadUserData(const size_t i, const size_t j) const {
    static_assert(kHasUserData, "ReadUserData requires UserData type");
    return userdata_buckets_[i].data[j];
  }

  inline void WriteUserData(const size_t i, const size_t j,
                            const UserData &ud) {
    static_assert(kHasUserData, "WriteUserData requires UserData type");
    userdata_buckets_[i].data[j] = ud;
  }

  // -----------------------------------------------------------------------
  // Lookup
  // -----------------------------------------------------------------------

  // Fast tag lookup using SIMD-like bit tricks (no data retrieval).
  inline bool FindTagInBuckets(const size_t i1, const size_t i2,
                               const uint32_t tag) const {
    const char *p1 = buckets_[i1].bits_;
    const char *p2 = buckets_[i2].bits_;

    const uint64_t v1 = LoadUnaligned<uint64_t>(p1);
    const uint64_t v2 = LoadUnaligned<uint64_t>(p2);

    if (bits_per_tag == 4 && kTagsPerBucket == 4) {
      return detail::HasValue4(v1, tag) || detail::HasValue4(v2, tag);
    } else if (bits_per_tag == 8 && kTagsPerBucket == 4) {
      return detail::HasValue8(v1, tag) || detail::HasValue8(v2, tag);
    } else if (bits_per_tag == 12 && kTagsPerBucket == 4) {
      return detail::HasValue12(v1, tag) || detail::HasValue12(v2, tag);
    } else if (bits_per_tag == 16 && kTagsPerBucket == 4) {
      return detail::HasValue16(v1, tag) || detail::HasValue16(v2, tag);
    } else {
      for (size_t j = 0; j < kTagsPerBucket; j++) {
        if ((ReadTag(i1, j) == tag) || (ReadTag(i2, j) == tag)) {
          return true;
        }
      }
      return false;
    }
  }

  inline bool FindTagInBucket(const size_t i, const uint32_t tag) const {
    if (bits_per_tag == 4 && kTagsPerBucket == 4) {
      const char *p = buckets_[i].bits_;
      return detail::HasValue4(LoadUnaligned<uint64_t>(p), tag);
    } else if (bits_per_tag == 8 && kTagsPerBucket == 4) {
      const char *p = buckets_[i].bits_;
      return detail::HasValue8(LoadUnaligned<uint64_t>(p), tag);
    } else if (bits_per_tag == 12 && kTagsPerBucket == 4) {
      const char *p = buckets_[i].bits_;
      return detail::HasValue12(LoadUnaligned<uint64_t>(p), tag);
    } else if (bits_per_tag == 16 && kTagsPerBucket == 4) {
      const char *p = buckets_[i].bits_;
      return detail::HasValue16(LoadUnaligned<uint64_t>(p), tag);
    } else {
      for (size_t j = 0; j < kTagsPerBucket; j++) {
        if (ReadTag(i, j) == tag) {
          return true;
        }
      }
      return false;
    }
  }

  inline size_t FindTagSlotsInBucket(const size_t i, const uint32_t tag,
                                     size_t* slots,
                                     const size_t slots_capacity) const {
    size_t match_count = 0;
    if constexpr (bits_per_tag == 16 && kTagsPerBucket == 4) {
      const uint64_t tags = LoadUnaligned<uint64_t>(buckets_[i].bits_);
      for (size_t slot = 0; slot < kTagsPerBucket; ++slot) {
        if (static_cast<uint16_t>(tags >> (slot * 16)) != tag) {
          continue;
        }
        if (slots != nullptr && match_count < slots_capacity) {
          slots[match_count] = slot;
        }
        ++match_count;
      }
      return match_count;
    }
    for (size_t slot = 0; slot < kTagsPerBucket; ++slot) {
      if (ReadTag(i, slot) != tag) {
        continue;
      }
      if (slots != nullptr && match_count < slots_capacity) {
        slots[match_count] = slot;
      }
      ++match_count;
    }
    return match_count;
  }

  inline bool FindTagInBucketWithData(const size_t i, const uint32_t tag,
                                      UserData *data) const {
    if (bits_per_tag == 12 && kTagsPerBucket == 4) {
      const char *p = buckets_[i].bits_;
      if (!detail::HasValue12(LoadUnaligned<uint64_t>(p), tag)) {
        return false;
      }
    } else if (bits_per_tag == 16 && kTagsPerBucket == 4) {
      const char *p = buckets_[i].bits_;
      if (!detail::HasValue16(LoadUnaligned<uint64_t>(p), tag)) {
        return false;
      }
    }

    for (size_t j = 0; j < kTagsPerBucket; j++) {
      if (ReadTag(i, j) == tag) {
        if constexpr (kHasUserData) {
          if (data) *data = userdata_buckets_[i].data[j];
        }
        return true;
      }
    }
    return false;
  }

  // Sequential tag lookup that also retrieves associated user data.
  // Slower than FindTagInBuckets but necessary to identify the matching slot.
  // If data is non-null and kHasUserData, writes the matched entry's data.
  inline bool FindTagInBucketsWithData(const size_t i1, const size_t i2,
                                       const uint32_t tag,
                                       UserData *data) const {
    return FindTagInBucketWithData(i1, tag, data) ||
           FindTagInBucketWithData(i2, tag, data);
  }

  // -----------------------------------------------------------------------
  // Deletion
  // -----------------------------------------------------------------------

  inline bool DeleteTagFromBucket(const size_t i, const uint32_t tag) {
    for (size_t j = 0; j < kTagsPerBucket; j++) {
      if (ReadTag(i, j) == tag) {
        assert(FindTagInBucket(i, tag) == true);
        WriteTag(i, j, 0);
        if constexpr (kHasUserData) {
          userdata_buckets_[i].data[j] = UserData{};
        }
        return true;
      }
    }
    return false;
  }

  inline bool DeleteTagFromBucketWithData(const size_t i, const uint32_t tag,
                                          const UserData& expected_data) {
    for (size_t j = 0; j < kTagsPerBucket; j++) {
      if (ReadTag(i, j) != tag) {
        continue;
      }
      if constexpr (kHasUserData) {
        if (!(userdata_buckets_[i].data[j] == expected_data)) {
          continue;
        }
      } else {
        (void)expected_data;
      }
      assert(FindTagInBucket(i, tag) == true);
      WriteTag(i, j, 0);
      if constexpr (kHasUserData) {
        userdata_buckets_[i].data[j] = UserData{};
      }
      return true;
    }
    return false;
  }

  // -----------------------------------------------------------------------
  // Insertion
  // -----------------------------------------------------------------------

  // Insert tag (and optionally user data) into bucket i.
  // If kickout is true and bucket is full, evict a random entry into
  // oldtag/olddata.
  inline bool InsertTagToBucket(const size_t i, const uint32_t tag,
                                const UserData &data, const bool kickout,
                                uint32_t &oldtag, UserData &olddata) {
    for (size_t j = 0; j < kTagsPerBucket; j++) {
      if (ReadTag(i, j) == 0) {
        WriteTag(i, j, tag);
        if constexpr (kHasUserData) {
          userdata_buckets_[i].data[j] = data;
        }
        return true;
      }
    }
    if (kickout) {
      size_t r = static_cast<size_t>(
          ROCKSDB_NAMESPACE::Random::GetTLSInstance()->Uniform(
              static_cast<int>(kTagsPerBucket)));
      oldtag = ReadTag(i, r);
      if constexpr (kHasUserData) {
        olddata = userdata_buckets_[i].data[r];
      }
      WriteTag(i, r, tag);
      if constexpr (kHasUserData) {
        userdata_buckets_[i].data[r] = data;
      }
    }
    return false;
  }

  // Original interface without user data (convenience overload).
  inline bool InsertTagToBucket(const size_t i, const uint32_t tag,
                                const bool kickout, uint32_t &oldtag) {
    UserData dummy_in{};
    UserData dummy_out{};
    return InsertTagToBucket(i, tag, dummy_in, kickout, oldtag, dummy_out);
  }

  // -----------------------------------------------------------------------
  // Stats
  // -----------------------------------------------------------------------

  inline size_t NumTagsInBucket(const size_t i) const {
    size_t num = 0;
    for (size_t j = 0; j < kTagsPerBucket; j++) {
      if (ReadTag(i, j) != 0) {
        num++;
      }
    }
    return num;
  }

  // -----------------------------------------------------------------------
  // Serialization helpers
  // -----------------------------------------------------------------------

  size_t NumBucketsValue() const { return num_buckets_; }

  const char *RawBucketData() const {
    return reinterpret_cast<const char *>(buckets_);
  }

  size_t RawBucketDataSize() const { return kBytesPerBucket * num_buckets_; }

  const char *RawUserDataBucketData() const {
    if constexpr (kHasUserData) {
      return reinterpret_cast<const char *>(userdata_buckets_);
    }
    return nullptr;
  }

  size_t RawUserDataBucketDataSize() const {
    if constexpr (kHasUserData) {
      return sizeof(UserDataBucket) * num_buckets_;
    }
    return 0;
  }

  void ImportBucketData(const char *data, size_t size) {
    assert(size == RawBucketDataSize());
    memcpy(buckets_, data, size);
  }

  void ImportUserDataBucketData(const char *data, size_t size) {
    if constexpr (kHasUserData) {
      assert(size == RawUserDataBucketDataSize());
      memcpy(userdata_buckets_, data, size);
    }
  }
};

}  // namespace cuckoofilter
