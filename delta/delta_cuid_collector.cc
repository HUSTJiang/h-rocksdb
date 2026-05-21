#include "delta/delta_cuid_collector.h"

#include <cstring>

#include "db/delta_l0.h"

namespace ROCKSDB_NAMESPACE {

Status DeltaCUIDCollector::AddUserKey(const Slice& key, const Slice& /*value*/,
                                      EntryType /*type*/,
                                      SequenceNumber /*seq*/,
                                      uint64_t /*file_size*/) {
  uint32_t dbid = 0;
  uint32_t relid = 0;
  uint64_t cuid = 0;
  if (TryParseDeltaBinaryKeyPrefix(key, &dbid, &relid, &cuid)) {
    GDCTKey k;
    k.cuid = cuid;
    keys_.insert(k);
  }
  return Status::OK();
}

Status DeltaCUIDCollector::Finish(UserCollectedProperties* props) {
  const uint32_t count = static_cast<uint32_t>(keys_.size());
  std::string buf(4 + static_cast<size_t>(count) * sizeof(uint64_t), '\0');
  char* p = &buf[0];
  memcpy(p, &count, 4);
  p += 4;
  for (const GDCTKey& k : keys_) {
    memcpy(p, &k.cuid, 8);
    p += 8;
  }
  (*props)[kGDCTCUIDsPropertyKey] = std::move(buf);
  return Status::OK();
}

std::vector<GDCTKey> DeserializeGDCTCUIDs(const std::string& blob) {
  if (blob.size() < 4) return {};
  uint32_t count = 0;
  memcpy(&count, blob.data(), 4);
  if (blob.size() != 4 + static_cast<size_t>(count) * sizeof(uint64_t)) {
    return {};
  }
  std::vector<GDCTKey> result;
  result.reserve(count);
  const char* p = blob.data() + 4;
  for (uint32_t i = 0; i < count; i++) {
    GDCTKey k;
    memcpy(&k.cuid, p, 8);
    p += 8;
    result.push_back(k);
  }
  return result;
}

}  // namespace ROCKSDB_NAMESPACE
