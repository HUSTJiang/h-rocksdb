#include "delta/delta_cuid_collector.h"

#include <algorithm>
#include <cstring>

#include "delta/delta_key.h"

namespace ROCKSDB_NAMESPACE {

Status DeltaCUIDCollector::AddUserKey(const Slice& key, const Slice& /*value*/,
                                      EntryType /*type*/, SequenceNumber seq,
                                      uint64_t /*file_size*/) {
  uint32_t dbid = 0;
  uint32_t relid = 0;
  uint64_t cuid = 0;
  if (TryParseDeltaBinaryKeyPrefix(key, &dbid, &relid, &cuid)) {
    GDCTKey gdct_key;
    gdct_key.cuid = cuid;
    auto [it, inserted] = min_seq_by_key_.emplace(gdct_key, seq);
    if (!inserted) {
      it->second = std::min(it->second, seq);
    }
  }
  return Status::OK();
}

Status DeltaCUIDCollector::Finish(UserCollectedProperties* properties) {
  const uint32_t count = static_cast<uint32_t>(min_seq_by_key_.size());
  std::string buffer(
      4 + static_cast<size_t>(count) * (sizeof(uint64_t) + sizeof(uint64_t)),
      '\0');
  std::vector<std::pair<uint64_t, SequenceNumber>> entries;
  entries.reserve(min_seq_by_key_.size());
  for (const auto& entry : min_seq_by_key_) {
    entries.emplace_back(entry.first.cuid, entry.second);
  }
  std::sort(
      entries.begin(), entries.end(),
      [](const auto& lhs, const auto& rhs) { return lhs.first < rhs.first; });

  char* ptr = &buffer[0];
  memcpy(ptr, &count, sizeof(count));
  ptr += sizeof(count);
  for (const auto& entry : entries) {
    memcpy(ptr, &entry.first, sizeof(entry.first));
    ptr += sizeof(entry.first);
    memcpy(ptr, &entry.second, sizeof(entry.second));
    ptr += sizeof(entry.second);
  }
  (*properties)[kGDCTCUIDsPropertyKey] = std::move(buffer);
  return Status::OK();
}

std::vector<GDCTSSTFileRef> DeserializeGDCTSSTFileRefs(
    const std::string& blob) {
  if (blob.size() < sizeof(uint32_t)) {
    return {};
  }
  uint32_t count = 0;
  memcpy(&count, blob.data(), sizeof(count));
  constexpr size_t kEntrySize = sizeof(uint64_t) + sizeof(uint64_t);
  if (blob.size() != sizeof(count) + static_cast<size_t>(count) * kEntrySize) {
    return {};
  }

  std::vector<GDCTSSTFileRef> result;
  result.reserve(count);
  const char* ptr = blob.data() + sizeof(count);
  for (uint32_t i = 0; i < count; ++i) {
    GDCTSSTFileRef ref;
    memcpy(&ref.key.cuid, ptr, sizeof(ref.key.cuid));
    ptr += sizeof(ref.key.cuid);
    memcpy(&ref.min_seq, ptr, sizeof(ref.min_seq));
    ptr += sizeof(ref.min_seq);
    result.push_back(ref);
  }
  return result;
}

Status DeserializeGDCTSSTFileRefsStrict(const std::string& blob,
                                        std::vector<GDCTSSTFileRef>* refs) {
  if (refs == nullptr) {
    return Status::InvalidArgument("GDCT SST refs output is null");
  }
  refs->clear();
  if (blob.size() < sizeof(uint32_t)) {
    return Status::Corruption("gdct_cuids property is truncated");
  }

  uint32_t count = 0;
  memcpy(&count, blob.data(), sizeof(count));
  constexpr size_t kEntrySize = sizeof(uint64_t) + sizeof(uint64_t);
  const size_t payload_size = blob.size() - sizeof(count);
  if (payload_size % kEntrySize != 0 || payload_size / kEntrySize != count) {
    return Status::Corruption("gdct_cuids property has an invalid length");
  }

  *refs = DeserializeGDCTSSTFileRefs(blob);
  if (refs->size() != count) {
    refs->clear();
    return Status::Corruption("gdct_cuids property cannot be decoded");
  }
  for (size_t i = 1; i < refs->size(); ++i) {
    if ((*refs)[i - 1].key.cuid >= (*refs)[i].key.cuid) {
      refs->clear();
      return Status::Corruption("gdct_cuids property is not strictly ordered");
    }
  }
  return Status::OK();
}

}  // namespace ROCKSDB_NAMESPACE
