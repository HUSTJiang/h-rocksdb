#include "delta/delta_cuid_collector.h"

#include <algorithm>
#include <cstring>

#include "db/dbformat.h"
#include "delta/delta_key.h"
#include "util/coding.h"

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
    auto ns = min_seq_by_namespace_.emplace(key.ToString().substr(0, 16), seq);
    if (!ns.second) ns.first->second = std::min(ns.first->second, seq);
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
  std::sort(entries.begin(), entries.end(),
            [](const auto& lhs, const auto& rhs) {
              return lhs.first < rhs.first;
            });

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
  std::string namespaces("GDCTNS01", 8);
  PutVarint64(&namespaces, min_seq_by_namespace_.size());
  for (const auto& entry : min_seq_by_namespace_) {
    namespaces.append(entry.first);
    PutVarint64(&namespaces, entry.second);
  }
  (*properties)[kGDCTNamespacesPropertyKey] = std::move(namespaces);
  return Status::OK();
}

Status DecodeGDCTNamespaceSequences(const Slice& encoded,
                                   GDCTNamespaceSequences* sequences) {
  Slice input = encoded;
  if (!input.starts_with(Slice("GDCTNS01", 8))) {
    return Status::Corruption("unknown GDCT namespace summary");
  }
  input.remove_prefix(8);
  uint64_t count = 0;
  if (!GetVarint64(&input, &count) || count > input.size() / 17) {
    return Status::Corruption("invalid GDCT namespace summary count");
  }
  GDCTNamespaceSequences decoded;
  std::string previous;
  for (uint64_t i = 0; i < count; ++i) {
    if (input.size() < 16) {
      return Status::Corruption("truncated GDCT namespace summary");
    }
    std::string key(input.data(), 16);
    input.remove_prefix(16);
    uint64_t sequence;
    if (!GetVarint64(&input, &sequence) || sequence > kMaxSequenceNumber ||
        (i != 0 && previous >= key)) {
      return Status::Corruption("invalid GDCT namespace summary entry");
    }
    decoded.emplace(key, sequence);
    previous = std::move(key);
  }
  if (!input.empty()) {
    return Status::Corruption("trailing GDCT namespace summary bytes");
  }
  sequences->swap(decoded);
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

}  // namespace ROCKSDB_NAMESPACE
