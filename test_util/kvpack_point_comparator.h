// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
#pragma once
#include <algorithm>
#include <cassert>
#include <cctype>
#include <cstring>
#include <string>
#include <vector>

#include "rocksdb/comparator.h"

namespace ROCKSDB_NAMESPACE {
namespace test {
// Reference-semantic model of KVPack, not GaussDB's wire format or ICU.
// Mirrors metadata-first comparison, GetFirstTag, first MemCmp segment,
// bytewise tail collapse/no-tag, and raw field comparison. TLV tags keep this
// standalone model independent of unavailable kvpack.h/SQL runtime.
class KVPackPointComparator : public Comparator {
 public:
  enum Kind : unsigned char {
    kAll = 1,
    kFixed = 2,
    kVar = 3,
    kRaw = 4,
    kBpchar = 5,
    kNoTag = 6
  };
  const char* Name() const override { return "test.KVPackReferenceModel"; }
  void FindShortestSeparator(std::string*, const Slice&) const override {}
  void FindShortSuccessor(std::string*) const override {}
  bool CanKeysWithDifferentByteContentsBeEqual() const override { return true; }

  static std::string Pack(uint32_t domain, Kind kind, uint64_t number,
                          bool desc = false, bool is_null = false,
                          std::string raw = "tail", bool icase = false,
                          bool nullable = false) {
    std::string key(8, 0);
    for (int i = 0; i < 4; ++i)
      key[i] = static_cast<char>(domain >> (24 - 8 * i));
    key[4] = static_cast<char>(kind);
    key[5] = static_cast<char>(desc);
    key[6] = static_cast<char>(icase);
    key[7] = static_cast<char>(nullable);
    std::string segment =
        nullable ? std::string(1, is_null ? '\0' : '\1') : std::string();
    if (!is_null) {
      for (int i = 0; i < 8; ++i)
        segment.push_back(static_cast<char>(number >> (56 - 8 * i)));
    }
    if (desc)
      for (char& c : segment)
        c = static_cast<char>(~static_cast<unsigned char>(c));
    if (kind == kRaw || kind == kBpchar) segment = raw;
    if (kind == kNoTag) return key + segment + raw;
    if (kind == kAll) segment += raw;  // collapsed bytewise tail
    AddField(&key, kind, segment);
    if (kind == kFixed || kind == kVar) AddField(&key, kRaw, raw);
    return key;
  }

  int Compare(const Slice& a, const Slice& b) const override {
    assert(a.size() >= 8 && b.size() >= 8);
    int cmp = std::memcmp(a.data(), b.data(), 8);
    if (cmp) return cmp;
    if (a.size() == 8 || b.size() == 8)
      return a.size() == b.size() ? 0 : (a.size() < b.size() ? -1 : 1);
    if (static_cast<unsigned char>(a[4]) == kNoTag)
      return Slice(a.data() + 8, a.size() - 8)
          .compare(Slice(b.data() + 8, b.size() - 8));
    Slice ar(a.data() + 8, a.size() - 8), br(b.data() + 8, b.size() - 8);
    while (!ar.empty() && !br.empty()) {
      Kind ak = kAll, bk = kAll;
      Slice av, bv;
      const bool valid = Next(&ar, &ak, &av) && Next(&br, &bk, &bv);
      assert(valid && ak == bk);
      (void)valid;
      if (ak == kRaw || ak == kBpchar) {
        std::string as = av.ToString(), bs = bv.ToString();
        if (ak == kBpchar) {
          while (!as.empty() && as.back() == ' ') as.pop_back();
          while (!bs.empty() && bs.back() == ' ') bs.pop_back();
        }
        if (a[6]) {
          for (char& c : as)
            c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
          for (char& c : bs)
            c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
        }
        cmp = Slice(as).compare(Slice(bs));
        if (a[5]) cmp = -cmp;
      } else
        cmp = av.compare(bv);
      if (cmp) return cmp;
    }
    return ar.empty() == br.empty() ? 0 : (ar.empty() ? -1 : 1);
  }
 private:
  static void AddField(std::string* key, Kind kind, const std::string& value) {
    assert(value.size() <= 65535);
    key->push_back(static_cast<char>(kind));
    key->push_back(static_cast<char>(value.size() >> 8));
    key->push_back(static_cast<char>(value.size()));
    key->append(value);
  }
  static bool Next(Slice* rest, Kind* kind, Slice* value) {
    if (rest->size() < 3) return false;
    *kind = static_cast<Kind>(static_cast<unsigned char>((*rest)[0]));
    const size_t n = (static_cast<unsigned char>((*rest)[1]) << 8) |
                     static_cast<unsigned char>((*rest)[2]);
    rest->remove_prefix(3);
    if (n > rest->size()) return false;
    *value = Slice(rest->data(), n);
    rest->remove_prefix(n);
    return true;
  }
};

// Exercise the unmodified custom-Comparator API using the ordering contract
// visible in GaussDB's KeyComparator excerpt: compare the fixed eight-byte
// metadata first, then compare the tag-described payload. The bytes after the
// metadata use a small test-only format; this is not GaussDB's wire format or
// its ICU/SQL runtime.
class NativeKVPackComparator : public Comparator {
 public:
  using Kind = KVPackPointComparator::Kind;

  explicit NativeKVPackComparator(bool distinct_bytes_can_be_equal = true)
      : distinct_bytes_can_be_equal_(distinct_bytes_can_be_equal) {}
  const char* Name() const override { return "KVPack Comparator"; }

  static std::string Pack(uint64_t table_id, Kind kind, uint64_t number,
                          bool desc = false, bool is_null = false,
                          std::string raw = "tail", bool icase = false,
                          bool nullable = false, bool nulls_first = false) {
    constexpr uint8_t kDesc = 1U << 0;
    constexpr uint8_t kICase = 1U << 1;
    constexpr uint8_t kNullable = 1U << 2;
    constexpr uint8_t kNull = 1U << 3;
    constexpr uint8_t kNullsFirst = 1U << 4;
    uint8_t flags = (desc ? kDesc : 0) | (icase ? kICase : 0) |
                    (nullable ? kNullable : 0) |
                    (is_null ? kNull : 0) |
                    (nulls_first ? kNullsFirst : 0);
    std::string key(8, '\0');
    for (int i = 0; i < 8; ++i) {
      key[i] = static_cast<char>(table_id >> (56 - 8 * i));
    }
    // Test format: tag, stable field flags, reserved byte. Real KVPack packs
    // the tag and flags differently; Compare() below models their semantics.
    key.push_back(static_cast<char>(kind));
    key.push_back(static_cast<char>(flags));
    key.push_back('\0');

    std::string segment;
    if (!is_null) {
      for (int i = 0; i < 8; ++i) {
        segment.push_back(static_cast<char>(number >> (56 - 8 * i)));
      }
      if (desc && (kind == KVPackPointComparator::kFixed ||
                   kind == KVPackPointComparator::kVar)) {
        for (char& byte : segment) {
          byte = static_cast<char>(~static_cast<unsigned char>(byte));
        }
      }
    }
    if (kind == KVPackPointComparator::kRaw ||
        kind == KVPackPointComparator::kBpchar) {
      segment = is_null ? std::string() : raw;
    }
    if (kind == KVPackPointComparator::kAll) {
      segment += is_null ? std::string() : raw;
      if (desc) {
        for (char& byte : segment) {
          byte = static_cast<char>(~static_cast<unsigned char>(byte));
        }
      }
      key.append(segment);
      return key;
    }
    if (kind == KVPackPointComparator::kNoTag) {
      segment += is_null ? std::string() : raw;
      key.append(segment);
      return key;
    }

    AddField(&key, kind, flags, segment);
    if (kind == KVPackPointComparator::kFixed ||
        kind == KVPackPointComparator::kVar) {
      const uint8_t raw_flags = (icase ? kICase : 0) |
                                (nullable ? kNullable : 0) |
                                (is_null ? kNull : 0) |
                                (nulls_first ? kNullsFirst : 0);
      AddField(&key, KVPackPointComparator::kRaw, raw_flags,
               is_null ? std::string() : raw);
    }
    return key;
  }

  int Compare(const Slice& a, const Slice& b) const override {
    constexpr uint8_t kDesc = 1U << 0;
    constexpr uint8_t kICase = 1U << 1;
    constexpr uint8_t kNull = 1U << 3;
    constexpr uint8_t kNullsFirst = 1U << 4;
    if (a.size() < 8 || b.size() < 8) {
      return a.compare(b);
    }
    int cmp = std::memcmp(a.data(), b.data(), 8);
    if (cmp != 0) {
      return cmp;
    }
    if (a.size() <= 8 || b.size() <= 8) {
      return a.size() == b.size() ? 0 : (a.size() < b.size() ? -1 : 1);
    }
    if (a.size() < 11 || b.size() < 11) {
      return a.compare(b);
    }
    const Kind ak = static_cast<Kind>(static_cast<unsigned char>(a[8]));
    const Kind bk = static_cast<Kind>(static_cast<unsigned char>(b[8]));
    if (ak != bk) {
      return static_cast<unsigned char>(ak) < static_cast<unsigned char>(bk)
                 ? -1
                 : 1;
    }
    const uint8_t aflags = static_cast<unsigned char>(a[9]);
    const uint8_t bflags = static_cast<unsigned char>(b[9]);
    const uint8_t stable_mask = static_cast<uint8_t>(~kNull);
    if ((aflags & stable_mask) != (bflags & stable_mask)) {
      return (aflags & stable_mask) < (bflags & stable_mask) ? -1 : 1;
    }
    const bool a_null = (aflags & kNull) != 0;
    const bool b_null = (bflags & kNull) != 0;
    if (a_null || b_null) {
      if (a_null && b_null) return 0;
      const bool nulls_first = (aflags & kNullsFirst) != 0;
      cmp = a_null ? (nulls_first ? -1 : 1) : (nulls_first ? 1 : -1);
      return cmp;
    }

    Slice ar(a.data() + 11, a.size() - 11);
    Slice br(b.data() + 11, b.size() - 11);
    if (ak == KVPackPointComparator::kAll ||
        ak == KVPackPointComparator::kNoTag) {
      cmp = ar.compare(br);
      if (ak == KVPackPointComparator::kNoTag && (aflags & kDesc)) {
        cmp = -cmp;
      }
      return cmp;
    }
    while (!ar.empty() && !br.empty()) {
      Kind atype, btype;
      uint8_t afield_flags, bfield_flags;
      Slice av, bv;
      if (!NextField(&ar, &atype, &afield_flags, &av) ||
          !NextField(&br, &btype, &bfield_flags, &bv)) {
        return a.compare(b);
      }
      if (atype != btype) {
        return static_cast<unsigned char>(atype) <
                       static_cast<unsigned char>(btype)
                   ? -1
                   : 1;
      }
      const bool a_field_null = (afield_flags & kNull) != 0;
      const bool b_field_null = (bfield_flags & kNull) != 0;
      if (a_field_null || b_field_null) {
        if (a_field_null && b_field_null) {
          cmp = 0;
        } else {
          const bool nulls_first = (afield_flags & kNullsFirst) != 0;
          cmp = a_field_null ? (nulls_first ? -1 : 1)
                             : (nulls_first ? 1 : -1);
        }
      } else if (atype == KVPackPointComparator::kRaw ||
                 atype == KVPackPointComparator::kBpchar) {
        std::string as = av.ToString(), bs = bv.ToString();
        if (atype == KVPackPointComparator::kBpchar) {
          while (!as.empty() && as.back() == ' ') as.pop_back();
          while (!bs.empty() && bs.back() == ' ') bs.pop_back();
        }
        if (afield_flags & kICase) {
          for (char& byte : as) {
            byte = static_cast<char>(
                std::tolower(static_cast<unsigned char>(byte)));
          }
          for (char& byte : bs) {
            byte = static_cast<char>(
                std::tolower(static_cast<unsigned char>(byte)));
          }
        }
        cmp = Slice(as).compare(Slice(bs));
        if (afield_flags & kDesc) cmp = -cmp;
      } else {
        cmp = av.compare(bv);
      }
      if (cmp != 0) return cmp;
    }
    return ar.empty() == br.empty() ? 0 : (ar.empty() ? -1 : 1);
  }
  void FindShortestSeparator(std::string*, const Slice&) const override {}
  void FindShortSuccessor(std::string*) const override {}
  bool CanKeysWithDifferentByteContentsBeEqual() const override {
    return distinct_bytes_can_be_equal_;
  }

 private:
  static void AddField(std::string* key, Kind kind, uint8_t flags,
                       const std::string& value) {
    assert(value.size() <= 65535);
    key->push_back(static_cast<char>(kind));
    key->push_back(static_cast<char>(flags));
    key->push_back(static_cast<char>(value.size() >> 8));
    key->push_back(static_cast<char>(value.size()));
    key->append(value);
  }

  static bool NextField(Slice* rest, Kind* kind, uint8_t* flags,
                        Slice* value) {
    if (rest->size() < 4) return false;
    *kind = static_cast<Kind>(static_cast<unsigned char>((*rest)[0]));
    *flags = static_cast<unsigned char>((*rest)[1]);
    const size_t size = (static_cast<unsigned char>((*rest)[2]) << 8) |
                        static_cast<unsigned char>((*rest)[3]);
    rest->remove_prefix(4);
    if (size > rest->size()) return false;
    *value = Slice(rest->data(), size);
    rest->remove_prefix(size);
    return true;
  }

  bool distinct_bytes_can_be_equal_;
};
}  // namespace test
}  // namespace ROCKSDB_NAMESPACE
