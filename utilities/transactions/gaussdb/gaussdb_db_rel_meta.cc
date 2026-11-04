#include "utilities/transactions/gaussdb/gaussdb_db_rel_meta.h"

namespace ROCKSDB_NAMESPACE {

void DBRelMetaEntry::EncodeList(std::string* dst,
                                const std::vector<DBRelMetaEntry>& entries) {
  auto groups = GroupByDbOid(entries);
  PutVarint32(dst, static_cast<uint32_t>(groups.size()));
  for (const auto& [db, rels] : groups) {
    PutVarint32(dst, db);
    PutVarint32(dst, static_cast<uint32_t>(rels.size()));
    for (uint32_t rel : rels) {
      PutVarint32(dst, rel);
    }
  }
}

bool DBRelMetaEntry::DecodeList(const Slice& src,
                                std::vector<DBRelMetaEntry>* out) {
  uint32_t group_count = 0;
  Slice input = src;
  if (!GetVarint32(&input, &group_count)) return false;
  if (group_count > input.size()) return false;

  out->clear();
  for (uint32_t g = 0; g < group_count; g++) {
    uint32_t db = 0, rel_count = 0;
    if (!GetVarint32(&input, &db) || !GetVarint32(&input, &rel_count)) {
      return false;
    }
    if (rel_count > input.size()) return false;
    for (uint32_t r = 0; r < rel_count; r++) {
      uint32_t rel = 0;
      if (!GetVarint32(&input, &rel)) {
        return false;
      }
      out->emplace_back(db, rel);
    }
  }
  return true;
}

}  // namespace ROCKSDB_NAMESPACE
