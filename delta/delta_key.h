#pragma once

#include <cstddef>
#include <cstdint>
#include <string>

#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/slice.h"

namespace ROCKSDB_NAMESPACE {

inline bool IsDeltaColumnFamilyName(const std::string& column_family_name) {
  return column_family_name == "delta";
}

constexpr size_t kDeltaBinaryKeyDbIdOffset = 0;
constexpr size_t kDeltaBinaryKeyDbIdSize = 4;
constexpr size_t kDeltaBinaryKeyRelIdOffset =
    kDeltaBinaryKeyDbIdOffset + kDeltaBinaryKeyDbIdSize;
constexpr size_t kDeltaBinaryKeyRelIdSize = 4;
constexpr size_t kDeltaBinaryKeyCuidOffset =
    kDeltaBinaryKeyRelIdOffset + kDeltaBinaryKeyRelIdSize;
constexpr size_t kDeltaBinaryKeyCuidSize = 8;
constexpr size_t kDeltaBinaryKeyOffsetOffset =
    kDeltaBinaryKeyCuidOffset + kDeltaBinaryKeyCuidSize;
constexpr size_t kDeltaBinaryKeyOffsetSize = 4;
constexpr size_t kDeltaBinaryKeyUdseqOffset =
    kDeltaBinaryKeyOffsetOffset + kDeltaBinaryKeyOffsetSize;
constexpr size_t kDeltaBinaryKeyUdseqSize = 8;
constexpr size_t kDeltaBinaryKeySize =
    kDeltaBinaryKeyUdseqOffset + kDeltaBinaryKeyUdseqSize;

inline uint32_t DecodeDeltaBigEndian32(const char* ptr) {
  uint32_t value = 0;
  for (size_t i = 0; i < sizeof(uint32_t); ++i) {
    value = (value << 8) | static_cast<unsigned char>(ptr[i]);
  }
  return value;
}

inline uint64_t DecodeDeltaBigEndian64(const char* ptr) {
  uint64_t value = 0;
  for (size_t i = 0; i < sizeof(uint64_t); ++i) {
    value = (value << 8) | static_cast<unsigned char>(ptr[i]);
  }
  return value;
}

// Delta user keys use the fixed-width layout
// dbid[4] relid[4] cuid[8] offset[4] udseq[8], all big-endian.
inline bool TryParseDeltaBinaryKeyPrefix(const Slice& user_key, uint32_t* dbid,
                                         uint32_t* relid, uint64_t* cuid) {
  if (user_key.size() != kDeltaBinaryKeySize) {
    return false;
  }

  if (dbid != nullptr) {
    *dbid = DecodeDeltaBigEndian32(user_key.data() + kDeltaBinaryKeyDbIdOffset);
  }
  if (relid != nullptr) {
    *relid =
        DecodeDeltaBigEndian32(user_key.data() + kDeltaBinaryKeyRelIdOffset);
  }
  if (cuid != nullptr) {
    *cuid = DecodeDeltaBigEndian64(user_key.data() + kDeltaBinaryKeyCuidOffset);
  }
  return true;
}

}  // namespace ROCKSDB_NAMESPACE
