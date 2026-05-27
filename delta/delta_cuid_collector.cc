#include "delta/delta_cuid_collector.h"

#include <algorithm>
#include <cstring>

#include "db/delta_l0.h"

namespace ROCKSDB_NAMESPACE {

Status DeltaCUIDCollector::AddUserKey(const Slice& key, const Slice& /*value*/,
                                      EntryType /*type*/,
                                      SequenceNumber seq,
                                      uint64_t /*file_size*/) {
  uint32_t dbid = 0;
  uint32_t relid = 0;
  uint64_t cuid = 0;
  if (TryParseDeltaBinaryKeyPrefix(key, &dbid, &relid, &cuid)) {
    GDCTKey k;
    k.cuid = cuid;
    auto [it, inserted] = min_seq_by_key_.emplace(k, seq);
    if (!inserted) {
      it->second = std::min(it->second, seq);
    }
  }
  return Status::OK();
}

Status DeltaCUIDCollector::Finish(UserCollectedProperties* props) {
  const uint32_t count = static_cast<uint32_t>(min_seq_by_key_.size());
  std::string buf(
      4 + static_cast<size_t>(count) * (sizeof(uint64_t) + sizeof(uint64_t)),
      '\0');
  std::vector<std::pair<uint64_t, SequenceNumber>> entries;
  entries.reserve(min_seq_by_key_.size());
  for (const auto& kv : min_seq_by_key_) {
    entries.emplace_back(kv.first.cuid, kv.second);
  }
  std::sort(entries.begin(), entries.end(),
            [](const auto& lhs, const auto& rhs) {
              return lhs.first < rhs.first;
            });

  char* p = &buf[0];
  memcpy(p, &count, 4);
  p += 4;
  for (const auto& entry : entries) {
    memcpy(p, &entry.first, 8);
    p += 8;
    memcpy(p, &entry.second, 8);
    p += 8;
  }
  (*props)[kGDCTCUIDsPropertyKey] = std::move(buf);
  return Status::OK();
}

std::vector<GDCTSSTFileRef> DeserializeGDCTSSTFileRefs(
    const std::string& blob) {
  if (blob.size() < 4) return {};
  uint32_t count = 0;
  memcpy(&count, blob.data(), 4);
  constexpr size_t kEntrySize = sizeof(uint64_t) + sizeof(uint64_t);
  if (blob.size() != 4 + static_cast<size_t>(count) * kEntrySize) {
    return {};
  }
  std::vector<GDCTSSTFileRef> result;
  result.reserve(count);
  const char* p = blob.data() + 4;
  for (uint32_t i = 0; i < count; i++) {
    GDCTSSTFileRef ref;
    memcpy(&ref.key.cuid, p, 8);
    p += 8;
    memcpy(&ref.min_seq, p, 8);
    p += 8;
    result.push_back(ref);
  }
  return result;
}

}  // namespace ROCKSDB_NAMESPACE
