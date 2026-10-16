// Copyright (c) 2011-present, Facebook, Inc. All rights reserved.
// Licensed under the Apache 2.0 License (see LICENSE.Apache).
#include "table/epoch_slab/read_hash_protocol.h"

#include <algorithm>
#include <cassert>
#include <cstring>
#include <limits>
#include <map>
#include <mutex>
#if defined(__x86_64__) || defined(__i386__)
#include <wmmintrin.h>
#endif

#include "util/coding.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {
struct ReadAesContext {
  std::array<uint8_t, 176> coefficient_keys;
  std::array<uint8_t, 16> coefficient_prefix;
  std::array<std::array<uint8_t, 16>, 64> pmac_powers;
  std::array<uint8_t, 16> pmac_inverse;
  uint32_t cf_id, normalization_id;
  bool hardware;
  uint64_t identity;
};
namespace {
struct ContextKey {
  uint32_t cf_id, normalization_id;
  std::array<uint64_t, 4> keys;
  bool operator<(const ContextKey& other) const {
    if (cf_id != other.cf_id) return cf_id < other.cf_id;
    if (normalization_id != other.normalization_id)
      return normalization_id < other.normalization_id;
    return keys < other.keys;
  }
};
struct ContextPool {
  struct Entry {
    std::weak_ptr<const ReadAesContext> context;
    uint64_t identity;
  };
  std::mutex mutex;
  std::map<ContextKey, Entry> entries;
  uint64_t next_identity = 1;
};
const std::shared_ptr<ContextPool>& ProtocolContexts() {
  static const auto pool = std::make_shared<ContextPool>();
  return pool;
}
constexpr uint8_t kSbox[256] = {
    0x63, 0x7c, 0x77, 0x7b, 0xf2, 0x6b, 0x6f, 0xc5, 0x30, 0x01, 0x67, 0x2b,
    0xfe, 0xd7, 0xab, 0x76, 0xca, 0x82, 0xc9, 0x7d, 0xfa, 0x59, 0x47, 0xf0,
    0xad, 0xd4, 0xa2, 0xaf, 0x9c, 0xa4, 0x72, 0xc0, 0xb7, 0xfd, 0x93, 0x26,
    0x36, 0x3f, 0xf7, 0xcc, 0x34, 0xa5, 0xe5, 0xf1, 0x71, 0xd8, 0x31, 0x15,
    0x04, 0xc7, 0x23, 0xc3, 0x18, 0x96, 0x05, 0x9a, 0x07, 0x12, 0x80, 0xe2,
    0xeb, 0x27, 0xb2, 0x75, 0x09, 0x83, 0x2c, 0x1a, 0x1b, 0x6e, 0x5a, 0xa0,
    0x52, 0x3b, 0xd6, 0xb3, 0x29, 0xe3, 0x2f, 0x84, 0x53, 0xd1, 0x00, 0xed,
    0x20, 0xfc, 0xb1, 0x5b, 0x6a, 0xcb, 0xbe, 0x39, 0x4a, 0x4c, 0x58, 0xcf,
    0xd0, 0xef, 0xaa, 0xfb, 0x43, 0x4d, 0x33, 0x85, 0x45, 0xf9, 0x02, 0x7f,
    0x50, 0x3c, 0x9f, 0xa8, 0x51, 0xa3, 0x40, 0x8f, 0x92, 0x9d, 0x38, 0xf5,
    0xbc, 0xb6, 0xda, 0x21, 0x10, 0xff, 0xf3, 0xd2, 0xcd, 0x0c, 0x13, 0xec,
    0x5f, 0x97, 0x44, 0x17, 0xc4, 0xa7, 0x7e, 0x3d, 0x64, 0x5d, 0x19, 0x73,
    0x60, 0x81, 0x4f, 0xdc, 0x22, 0x2a, 0x90, 0x88, 0x46, 0xee, 0xb8, 0x14,
    0xde, 0x5e, 0x0b, 0xdb, 0xe0, 0x32, 0x3a, 0x0a, 0x49, 0x06, 0x24, 0x5c,
    0xc2, 0xd3, 0xac, 0x62, 0x91, 0x95, 0xe4, 0x79, 0xe7, 0xc8, 0x37, 0x6d,
    0x8d, 0xd5, 0x4e, 0xa9, 0x6c, 0x56, 0xf4, 0xea, 0x65, 0x7a, 0xae, 0x08,
    0xba, 0x78, 0x25, 0x2e, 0x1c, 0xa6, 0xb4, 0xc6, 0xe8, 0xdd, 0x74, 0x1f,
    0x4b, 0xbd, 0x8b, 0x8a, 0x70, 0x3e, 0xb5, 0x66, 0x48, 0x03, 0xf6, 0x0e,
    0x61, 0x35, 0x57, 0xb9, 0x86, 0xc1, 0x1d, 0x9e, 0xe1, 0xf8, 0x98, 0x11,
    0x69, 0xd9, 0x8e, 0x94, 0x9b, 0x1e, 0x87, 0xe9, 0xce, 0x55, 0x28, 0xdf,
    0x8c, 0xa1, 0x89, 0x0d, 0xbf, 0xe6, 0x42, 0x68, 0x41, 0x99, 0x2d, 0x0f,
    0xb0, 0x54, 0xbb, 0x16};
uint8_t Xtime(uint8_t value) {
  return static_cast<uint8_t>((value << 1) ^ ((value & 128) ? 0x1b : 0));
}
std::array<uint8_t, 176> ExpandKey(uint64_t key0, uint64_t key1) {
  std::array<uint8_t, 176> result;
  EncodeFixed64(reinterpret_cast<char*>(result.data()), key0);
  EncodeFixed64(reinterpret_cast<char*>(result.data() + 8), key1);
  uint8_t rcon = 1;
  for (unsigned pos = 16; pos < 176; pos += 4) {
    uint8_t t[4];
    std::copy_n(result.data() + pos - 4, 4, t);
    if (pos % 16 == 0) {
      const uint8_t first = t[0];
      t[0] = kSbox[t[1]] ^ rcon;
      t[1] = kSbox[t[2]];
      t[2] = kSbox[t[3]];
      t[3] = kSbox[first];
      rcon = Xtime(rcon);
    }
    for (unsigned i = 0; i < 4; ++i)
      result[pos + i] = result[pos + i - 16] ^ t[i];
  }
  return result;
}
using AesBlock = std::array<uint8_t, 16>;
AesBlock EncryptPortable(AesBlock input, const std::array<uint8_t, 176>& key) {
  for (unsigned i = 0; i < 16; ++i) input[i] ^= key[i];
  for (unsigned round = 1; round <= 10; ++round) {
    AesBlock next;
    for (unsigned row = 0; row < 4; ++row) {
      for (unsigned col = 0; col < 4; ++col)
        next[4 * col + row] = kSbox[input[4 * ((col + row) % 4) + row]];
    }
    if (round < 10) {
      for (unsigned col = 0; col < 16; col += 4) {
        const uint8_t a = next[col], b = next[col + 1], c = next[col + 2],
                      d = next[col + 3];
        const uint8_t all = a ^ b ^ c ^ d;
        next[col] ^= all ^ Xtime(a ^ b);
        next[col + 1] ^= all ^ Xtime(b ^ c);
        next[col + 2] ^= all ^ Xtime(c ^ d);
        next[col + 3] ^= all ^ Xtime(d ^ a);
      }
    }
    for (unsigned i = 0; i < 16; ++i) input[i] = next[i] ^ key[16 * round + i];
  }
  return input;
}
AesBlock DoubleSubkey(const AesBlock& input) {
  AesBlock result;
  for (unsigned i = 0; i < 16; ++i) {
    result[i] = static_cast<uint8_t>((input[i] << 1) |
                                     (i + 1 < 16 ? input[i + 1] >> 7 : 0));
  }
  if (input[0] & 128) result[15] ^= 0x87;
  return result;
}
AesBlock Namespace(uint32_t cf, uint32_t normalization,
                   uint32_t algorithm = 3) {
  AesBlock result{};
  EncodeFixed32(reinterpret_cast<char*>(result.data()), cf);
  EncodeFixed32(reinterpret_cast<char*>(result.data() + 4), normalization);
  EncodeFixed32(reinterpret_cast<char*>(result.data() + 8), algorithm);
  return result;
}
void XorBlock(AesBlock* state, const AesBlock& input) {
  for (unsigned i = 0; i < 16; ++i) (*state)[i] ^= input[i];
}
AesBlock InverseSubkey(const AesBlock& input) {
  AesBlock result;
  for (unsigned i = 0; i < 16; ++i) {
    result[i] = static_cast<uint8_t>((input[i] >> 1) |
                                     (i == 0 ? 0 : input[i - 1] << 7));
  }
  if (input[15] & 1) {
    result[0] ^= 0x80;
    result[15] ^= 0x43;
  }
  return result;
}
AesBlock PmacPortable(const Slice& input, const std::array<uint8_t, 176>& key,
                      const std::array<AesBlock, 64>& powers,
                      const AesBlock& inverse) {
  AesBlock checksum{}, offset{};
  size_t pos = 0;
  uint64_t index = 0;
  for (; input.size() - pos > 16; pos += 16) {
    XorBlock(&offset, powers[__builtin_ctzll(++index)]);
    AesBlock block;
    memcpy(block.data(), input.data() + pos, 16);
    XorBlock(&block, offset);
    XorBlock(&checksum, EncryptPortable(block, key));
  }
  AesBlock last{};
  const size_t remainder = input.size() - pos;
  if (remainder != 0) memcpy(last.data(), input.data() + pos, remainder);
  if (remainder != 16)
    last[remainder] = 0x80;
  else
    XorBlock(&last, inverse);
  XorBlock(&checksum, last);
  return EncryptPortable(checksum, key);
}
#if defined(__x86_64__) || defined(__i386__)
__attribute__((target("aes,sse2"), always_inline)) inline __m128i
EncryptHardware(__m128i value, const std::array<uint8_t, 176>& keys) {
  value = _mm_xor_si128(
      value, _mm_loadu_si128(reinterpret_cast<const __m128i*>(keys.data())));
  for (unsigned round = 1; round < 10; ++round) {
    value = _mm_aesenc_si128(
        value, _mm_loadu_si128(
                   reinterpret_cast<const __m128i*>(keys.data() + round * 16)));
  }
  return _mm_aesenclast_si128(
      value,
      _mm_loadu_si128(reinterpret_cast<const __m128i*>(keys.data() + 160)));
}
__attribute__((target("aes,sse2"))) ReadHashProtocol::Material HashPmacHardware(
    const ReadAesContext& context, uint32_t cf, uint32_t normalization,
    const Slice& input) {
  __m128i checksum = _mm_loadu_si128(
      reinterpret_cast<const __m128i*>(context.coefficient_prefix.data()));
  __m128i offset = _mm_loadu_si128(
      reinterpret_cast<const __m128i*>(context.pmac_powers[0].data()));
  if (input.empty()) {
    const auto prefix = Namespace(cf, normalization, 3);
    checksum = _mm_xor_si128(
        _mm_loadu_si128(reinterpret_cast<const __m128i*>(prefix.data())),
        _mm_loadu_si128(
            reinterpret_cast<const __m128i*>(context.pmac_inverse.data())));
  } else {
    if (cf != context.cf_id || normalization != context.normalization_id) {
      const auto prefix = Namespace(cf, normalization, 3);
      checksum = EncryptHardware(
          _mm_xor_si128(
              _mm_loadu_si128(reinterpret_cast<const __m128i*>(prefix.data())),
              offset),
          context.coefficient_keys);
    }
    size_t pos = 0;
    uint64_t index = 1;  // namespace is message block one
    while (input.size() - pos > 16) {
      // Four independent AES blocks overlap their round dependencies. The
      // complete 128-bit PMAC output supplies a and g as separate halves;
      // neither half is computed by mixing the other half.
      const unsigned batch = static_cast<unsigned>(
          std::min<size_t>(4, (input.size() - pos - 1) / 16));
      __m128i blocks[4];
      for (unsigned i = 0; i < batch; ++i) {
        offset = _mm_xor_si128(
            offset, _mm_loadu_si128(reinterpret_cast<const __m128i*>(
                        context.pmac_powers[__builtin_ctzll(++index)].data())));
        blocks[i] = _mm_xor_si128(
            offset, _mm_loadu_si128(
                        reinterpret_cast<const __m128i*>(input.data() + pos)));
        blocks[i] = _mm_xor_si128(
            blocks[i], _mm_loadu_si128(reinterpret_cast<const __m128i*>(
                           context.coefficient_keys.data())));
        pos += 16;
      }
      for (unsigned round = 1; round < 10; ++round) {
        const auto round_key = _mm_loadu_si128(reinterpret_cast<const __m128i*>(
            context.coefficient_keys.data() + round * 16));
        for (unsigned i = 0; i < batch; ++i)
          blocks[i] = _mm_aesenc_si128(blocks[i], round_key);
      }
      const auto last_key = _mm_loadu_si128(reinterpret_cast<const __m128i*>(
          context.coefficient_keys.data() + 160));
      for (unsigned i = 0; i < batch; ++i)
        checksum =
            _mm_xor_si128(checksum, _mm_aesenclast_si128(blocks[i], last_key));
    }
    AesBlock last{};
    const size_t remaining = input.size() - pos;
    memcpy(last.data(), input.data() + pos, remaining);
    if (remaining < 16)
      last[remaining] = 0x80;
    else
      XorBlock(&last, context.pmac_inverse);
    checksum = _mm_xor_si128(
        checksum,
        _mm_loadu_si128(reinterpret_cast<const __m128i*>(last.data())));
  }
  const auto result = EncryptHardware(checksum, context.coefficient_keys);
  return {static_cast<uint64_t>(_mm_cvtsi128_si64(result)),
          static_cast<uint64_t>(_mm_cvtsi128_si64(_mm_srli_si128(result, 8)))};
}
#endif
}  // namespace

ReadHashProtocol::Material ReadHashProtocol::Hash(const Slice& key) const {
  assert(aes_ != nullptr);
#if defined(__x86_64__) || defined(__i386__)
  if (aes_->hardware)
    return HashPmacHardware(*aes_, cf_id, normalization_id, key);
#endif
  const auto prefix = Namespace(cf_id, normalization_id);
  std::string message(reinterpret_cast<const char*>(prefix.data()),
                      prefix.size());
  message.append(key.data(), key.size());
  const auto result = PmacPortable(Slice(message), aes_->coefficient_keys,
                                   aes_->pmac_powers, aes_->pmac_inverse);
  return {DecodeFixed64(reinterpret_cast<const char*>(result.data())),
          DecodeFixed64(reinterpret_cast<const char*>(result.data() + 8))};
}

uint64_t ReadHashProtocol::context_id() const {
  assert(aes_);
  return aes_->identity;
}
ReadHashProtocol::Material ReadHashProtocol::HashForLookup(
    const Slice& key, LookupMemo* memo) const {
  assert(memo);
  const uint64_t identity = context_id();
  if (memo->context_id != identity || memo->cf_id != cf_id ||
      memo->normalization_id != normalization_id) {
    memo->material = Hash(key);
    memo->context_id = identity;
    memo->cf_id = cf_id;
    memo->normalization_id = normalization_id;
  }
  return memo->material;
}
size_t ReadHashProtocol::SharedContexts() {
  const auto& pool = ProtocolContexts();
  std::lock_guard<std::mutex> lock(pool->mutex);
  return pool->entries.size();
}

void ReadHashProtocol::SetKeys(const std::array<uint64_t, 4>& keys) {
  // SetKeys(protocol.keys()) is supported as well as an external array.
  const auto copied_keys = keys;
  keys_ = copied_keys;
  const auto pool = ProtocolContexts();
  const ContextKey key{cf_id, normalization_id, copied_keys};
  std::shared_ptr<const ReadAesContext> shared;
  uint64_t identity = 0;
  {
    // This lock is used only at protocol construction, never by Hash/Get.
    // Assign aes_ outside it: retiring an old context also takes this lock.
    std::lock_guard<std::mutex> lock(pool->mutex);
    auto it = pool->entries.find(key);
    if (it != pool->entries.end()) shared = it->second.context.lock();
    if (!shared) {
      if (pool->next_identity == std::numeric_limits<uint64_t>::max())
        std::terminate();  // Never recycle a memo identity.
      identity = pool->next_identity++;
    }
  }
  if (!shared) {
    // Construction and destruction stay outside the registry lock, including
    // allocation failure. Concurrent first opens may build private candidates;
    // only one immutable context is retained for this namespace.
    std::weak_ptr<ContextPool> owner = pool;
    auto context = std::shared_ptr<ReadAesContext>(
        new ReadAesContext, [owner, key, identity](ReadAesContext* retired) {
          if (auto active = owner.lock()) {
            std::lock_guard<std::mutex> guard(active->mutex);
            auto row = active->entries.find(key);
            if (row != active->entries.end() &&
                row->second.identity == identity)
              active->entries.erase(row);
          }
          delete retired;
        });
    context->identity = identity;
    context->cf_id = cf_id;
    context->normalization_id = normalization_id;
    context->coefficient_keys = ExpandKey(copied_keys[0], copied_keys[1]);
    context->pmac_powers[0] =
        EncryptPortable(AesBlock{}, context->coefficient_keys);
    for (unsigned i = 1; i < context->pmac_powers.size(); ++i)
      context->pmac_powers[i] = DoubleSubkey(context->pmac_powers[i - 1]);
    context->pmac_inverse = InverseSubkey(context->pmac_powers[0]);
    auto prefix = Namespace(cf_id, normalization_id);
    XorBlock(&prefix, context->pmac_powers[0]);
    context->coefficient_prefix =
        EncryptPortable(prefix, context->coefficient_keys);
    context->hardware = false;
#if defined(__x86_64__) || defined(__i386__)
    context->hardware = __builtin_cpu_supports("aes");
#endif
    {
      std::lock_guard<std::mutex> lock(pool->mutex);
      auto it = pool->entries.find(key);
      if (it != pool->entries.end()) shared = it->second.context.lock();
      if (!shared) {
        pool->entries[key] = {context, identity};
        shared = context;
      }
    }
  }
  aes_ = std::move(shared);
}

std::array<uint8_t, 16> ReadAesPmac128(const Slice& input, uint64_t key0,
                                       uint64_t key1) {
  const auto keys = ExpandKey(key0, key1);
  std::array<AesBlock, 64> powers;
  powers[0] = EncryptPortable(AesBlock{}, keys);
  for (unsigned i = 1; i < powers.size(); ++i)
    powers[i] = DoubleSubkey(powers[i - 1]);
  return PmacPortable(input, keys, powers, InverseSubkey(powers[0]));
}
}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
