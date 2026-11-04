#pragma once

#include <algorithm>
#include <cstdint>
#include <map>
#include <vector>

#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/slice.h"
#include "util/coding.h"

namespace ROCKSDB_NAMESPACE {

// dbOid + relfileNode pair extracted from user keys in SST files.
// Used by lossy recovery to identify which DWS tables are affected when
// an SST file is removed.
class DBRelMetaEntry {
 public:
  // dbOid(4B) + relfileNode(4B) = 8 bytes
  static constexpr size_t kEncodedSize = 8;

  uint32_t db_oid;
  uint32_t rel_node;

  DBRelMetaEntry() : db_oid(0), rel_node(0) {}
  DBRelMetaEntry(uint32_t db_oid, uint32_t rel_node)
      : db_oid(db_oid), rel_node(rel_node) {}

  bool operator==(const DBRelMetaEntry& other) const {
    return db_oid == other.db_oid && rel_node == other.rel_node;
  }

  // Decode dbOid + relfileNode from user key META prefix.
  // Oid is encoded as big-endian via BinpackUint.
  static bool TryDecode(const Slice& user_key, DBRelMetaEntry* out) {
    if (user_key.size() < kEncodedSize) return false;
    const auto* p = reinterpret_cast<const uint8_t*>(user_key.data());
    out->db_oid = (static_cast<uint32_t>(p[0]) << 24) |
                  (static_cast<uint32_t>(p[1]) << 16) |
                  (static_cast<uint32_t>(p[2]) << 8) |
                  static_cast<uint32_t>(p[3]);
    out->rel_node = (static_cast<uint32_t>(p[4]) << 24) |
                    (static_cast<uint32_t>(p[5]) << 16) |
                    (static_cast<uint32_t>(p[6]) << 8) |
                    static_cast<uint32_t>(p[7]);
    return true;
  }

  // TryDecode from user key and append to metas if new.
  // Keys are sorted in a sst file, so identical dbOid+relfileNode pairs are contiguous;
  // comparing with back() is sufficient for dedup.
  static void AppendIfNew(std::vector<DBRelMetaEntry>& metas,
                          const Slice& user_key) {
    DBRelMetaEntry entry;
    if (TryDecode(user_key, &entry)) {
      if (metas.empty() || !(metas.back() == entry)) {
        metas.push_back(entry);
      }
    }
  }

  // Group entries by dbOid into a map.
  static std::map<uint32_t, std::vector<uint32_t>> GroupByDbOid(
      const std::vector<DBRelMetaEntry>& entries) {
    std::map<uint32_t, std::vector<uint32_t>> groups;
    for (const auto& e : entries) {
      groups[e.db_oid].push_back(e.rel_node);
    }
    for (auto& [db, rels] : groups) {
      std::sort(rels.begin(), rels.end());
      rels.erase(std::unique(rels.begin(), rels.end()), rels.end());
    }
    return groups;
  }

  // Encode a list of entries for Manifest serialization.
  // Format: group_count(varint32) + [dbOid(varint32), rel_count(varint32), rel1(varint32), ...] * group_count
  static void EncodeList(std::string* dst,
                         const std::vector<DBRelMetaEntry>& entries);

  // Decode a list of entries from Manifest serialization.
  static bool DecodeList(const Slice& src, std::vector<DBRelMetaEntry>* out);
};

}  // namespace ROCKSDB_NAMESPACE
