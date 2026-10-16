// Copyright (c) 2011-present, Facebook, Inc. All rights reserved.
// Licensed under the Apache 2.0 License (see LICENSE.Apache).
#pragma once

#include <array>
#include <cstdint>
#include <memory>

#include "rocksdb/slice.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {

// Only byte-consistent Comparator equivalence classes are admissible. The
// router continues to use its own persisted protocol. Algorithm 3 takes the
// two halves of an actual wide PRF output; the second independent 128-bit key
// is reserved for coefficient rehash. Four independently generated words MUST
// be persisted by the CF. Superseded candidate algorithms are not selectable.
struct ReadAesContext;
struct ReadHashProtocol {
  enum class Algorithm : uint32_t {
    kAesPmacWide = 3,
  };
  uint32_t cf_id = 0;
  uint32_t normalization_id = 0;
  void SetKeys(const std::array<uint64_t, 4>& keys);
  const std::array<uint64_t, 4>& keys() const { return keys_; }
  constexpr Algorithm algorithm() const { return Algorithm::kAesPmacWide; }

  struct Material {
    uint64_t coefficient;
    uint64_t guard;
    uint32_t identity() const { return static_cast<uint32_t>(coefficient); }
    uint64_t Pack48x16() const {
      return (coefficient & ((uint64_t{1} << 48) - 1)) | (guard << 48);
    }
  };
  // One lookup's immutable user key. Namespace changes and key rotation
  // invalidate this memo even if an old context's allocation is reused.
  // No key bytes, ownership table, allocation, or refcount on the read path.
  struct LookupMemo {
    uint64_t context_id = 0;
    uint32_t cf_id = 0;
    uint32_t normalization_id = 0;
    Material material;
  };
  Material Hash(const Slice& normalized_key) const;
  Material HashForLookup(const Slice& normalized_key, LookupMemo* memo) const;
  uint64_t context_id() const;
  // Active protocol contexts shared across builders/readers. The registry
  // holds weak references and erases a row when its last owner goes away.
  static size_t SharedContexts();

 private:
  std::array<uint64_t, 4> keys_{{0, 0, 0, 0}};
  std::shared_ptr<const ReadAesContext> aes_;
};

// One immutable user key per request. Admission and hashing can precede the
// full value/visibility GetContext. Never share this object between keys.
struct ReadLookupContext {
  ReadHashProtocol::LookupMemo memo;
  uint64_t admitted_reader_id = 0;
  bool admission = false;
  ReadHashProtocol::Material Hash(const ReadHashProtocol& protocol,
                                  const Slice& key) {
    return protocol.HashForLookup(key, &memo);
  }
  bool Admission(uint64_t reader, bool* result) const {
    if (admitted_reader_id != reader) return false;
    *result = admission;
    return true;
  }
  void RememberAdmission(uint64_t reader, bool result) {
    admitted_reader_id = reader;
    admission = result;
  }
};

// Portable reference used to check the hardware implementation against
// published PMAC vectors. Key words are little endian. Hash() also prefixes
// the 16-byte (CFID, normalization, algorithm, reserved) namespace.
std::array<uint8_t, 16> ReadAesPmac128(const Slice& input, uint64_t key0,
                                       uint64_t key1);

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
