// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).

#include "db/epoch/epoch_manifest_records.h"

#include <algorithm>
#include <map>
#include <set>
#include <utility>

#include "util/coding.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {

void EncodeSstRef(const SstRef& ref, std::string* out) {
  PutFixed64(out, ref.file_number);
  PutFixed64(out, ref.file_size);
  PutFixed32(out, ref.path_id);
  PutFixed64(out, ref.smallest_seqno);
  PutFixed64(out, ref.largest_seqno);
  PutFixed64(out, ref.epoch_number);
  PutLengthPrefixedSlice(out, ref.smallest_internal_key);
  PutLengthPrefixedSlice(out, ref.largest_internal_key);
}

Status DecodeSstRef(Slice* in, SstRef* ref) {
  if (!GetFixed64(in, &ref->file_number) || !GetFixed64(in, &ref->file_size) ||
      !GetFixed32(in, &ref->path_id) || !GetFixed64(in, &ref->smallest_seqno) ||
      !GetFixed64(in, &ref->largest_seqno) ||
      !GetFixed64(in, &ref->epoch_number)) {
    return Status::Corruption("epoch manifest: truncated SstRef");
  }
  Slice smallest, largest;
  if (!GetLengthPrefixedSlice(in, &smallest) ||
      !GetLengthPrefixedSlice(in, &largest)) {
    return Status::Corruption("epoch manifest: truncated SstRef keys");
  }
  ref->smallest_internal_key.assign(smallest.data(), smallest.size());
  ref->largest_internal_key.assign(largest.data(), largest.size());
  return Status::OK();
}

namespace {

void EncodeConfig(const ConfigPayload& config, std::string* out) {
  const uint32_t flags =
      (config.enable_epoch_slab ? 1u : 0u) | (config.slab_align_tags ? 2u : 0u);
  PutFixed32(out, config.format_version);
  PutFixed32(out, flags);
  PutFixed64(out, config.slab_hash_seed);
  std::string map_blob;
  config.map.Encode(&map_blob);
  PutLengthPrefixedSlice(out, map_blob);
}

Status DecodeConfig(Slice* in, ConfigPayload* config) {
  uint32_t flags = 0;
  if (!GetFixed32(in, &config->format_version) || !GetFixed32(in, &flags) ||
      !GetFixed64(in, &config->slab_hash_seed)) {
    return Status::Corruption("epoch manifest: truncated config");
  }
  config->enable_epoch_slab = (flags & 1u) != 0;
  config->slab_align_tags = (flags & 2u) != 0;
  Slice map_blob;
  if (!GetLengthPrefixedSlice(in, &map_blob)) {
    return Status::Corruption("epoch manifest: truncated config map");
  }
  return PartitionMap::Decode(map_blob, &config->map);
}

void EncodePartitionFiles(const PartitionFilesPayload& payload,
                          std::string* out) {
  PutFixed32(out, static_cast<uint32_t>(payload.level));
  PutFixed64(out, payload.partition);
  PutFixed32(out, payload.add ? 1 : 0);
  PutFixed64(out, payload.files.size());
  for (const auto& ref : payload.files) {
    EncodeSstRef(ref, out);
  }
}

Status DecodePartitionFiles(Slice* in, PartitionFilesPayload* payload) {
  uint32_t add = 0;
  uint64_t count = 0;
  if (!GetFixed32(in, reinterpret_cast<uint32_t*>(&payload->level)) ||
      !GetFixed64(in, &payload->partition) || !GetFixed32(in, &add) ||
      !GetFixed64(in, &count)) {
    return Status::Corruption("epoch manifest: truncated partition files");
  }
  payload->add = add != 0;
  payload->files.resize(count);
  for (auto& ref : payload->files) {
    Status s = DecodeSstRef(in, &ref);
    if (!s.ok()) return s;
  }
  return Status::OK();
}

void EncodeRouteDelta(const RouteDeltaPayload& payload, std::string* out) {
  PutFixed64(out, payload.route);
  PutFixed64(out, payload.sink_shift_delta);
  PutFixed64(out, payload.inserts.size());
  for (const auto& entry : payload.inserts) {
    PutLengthPrefixedSlice(out, entry.key);
    PutFixed32(out, entry.kse);
  }
  PutFixed64(out, payload.deletes.size());
  for (const auto& key : payload.deletes) {
    PutLengthPrefixedSlice(out, key);
  }
  PutFixed64(out, payload.tombstones.size());
  for (const auto& tombstone : payload.tombstones) {
    PutLengthPrefixedSlice(out, tombstone.start);
    PutLengthPrefixedSlice(out, tombstone.end);
    PutFixed64(out, tombstone.seqno);
  }
  PutFixed64(out, payload.cuckoo_capacity);
}

Status DecodeRouteDelta(Slice* in, RouteDeltaPayload* payload) {
  uint64_t count = 0;
  if (!GetFixed64(in, &payload->route) ||
      !GetFixed64(in, &payload->sink_shift_delta) || !GetFixed64(in, &count)) {
    return Status::Corruption("epoch manifest: truncated route delta");
  }
  payload->inserts.resize(count);
  for (auto& entry : payload->inserts) {
    Slice key;
    uint32_t kse = 0;
    if (!GetLengthPrefixedSlice(in, &key) || !GetFixed32(in, &kse)) {
      return Status::Corruption("epoch manifest: truncated route insert");
    }
    entry.key.assign(key.data(), key.size());
    entry.kse = static_cast<KSE>(kse);
  }
  if (!GetFixed64(in, &count)) {
    return Status::Corruption("epoch manifest: truncated route deletes");
  }
  payload->deletes.resize(count);
  for (auto& key : payload->deletes) {
    Slice encoded;
    if (!GetLengthPrefixedSlice(in, &encoded)) {
      return Status::Corruption("epoch manifest: truncated route delete");
    }
    key.assign(encoded.data(), encoded.size());
  }
  if (!GetFixed64(in, &count)) {
    return Status::Corruption("epoch manifest: truncated route tombstones");
  }
  payload->tombstones.resize(count);
  for (auto& tombstone : payload->tombstones) {
    Slice start, end;
    if (!GetLengthPrefixedSlice(in, &start) ||
        !GetLengthPrefixedSlice(in, &end) ||
        !GetFixed64(in, &tombstone.seqno)) {
      return Status::Corruption("epoch manifest: truncated route tombstone");
    }
    tombstone.start.assign(start.data(), start.size());
    tombstone.end.assign(end.data(), end.size());
  }
  if (!GetFixed64(in, &payload->cuckoo_capacity)) {
    // Backward compatibility: MANIFESTs written before the sink-shrink
    // design (docs/route_cuckoo_collision_and_shrink_design.md section 11)
    // carry no capacity tier. An absent tier means "unchanged" (0); recovery
    // rebuilds at the exact-fit tier instead of failing to open.
    if (in->empty()) {
      payload->cuckoo_capacity = 0;
      return Status::OK();
    }
    return Status::Corruption("epoch manifest: truncated route capacity");
  }
  return Status::OK();
}

}  // namespace

void EncodePrestageDelta(const PrestageDeltaPayload& payload,
                         std::string* out) {
  PutFixed32(out, payload.reset ? 1u : 0u);
  PutFixed64(out, payload.generation);
  PutFixed64(out, payload.capacity_high_watermark);
  PutFixed64(out, payload.add_slots.size());
  for (const auto& ref : payload.add_slots) {
    EncodeSstRef(ref, out);
  }
  PutFixed64(out, payload.inserts.size());
  for (const auto& entry : payload.inserts) {
    PutLengthPrefixedSlice(out, entry.first);
    PutFixed32(out, entry.second);
  }
}

Status DecodePrestageDelta(Slice* in, PrestageDeltaPayload* payload) {
  uint32_t reset = 0;
  uint64_t count = 0;
  if (!GetFixed32(in, &reset) || !GetFixed64(in, &payload->generation) ||
      !GetFixed64(in, &payload->capacity_high_watermark) ||
      !GetFixed64(in, &count)) {
    return Status::Corruption("epoch manifest: truncated prestage delta");
  }
  payload->reset = reset != 0;
  payload->add_slots.resize(count);
  for (auto& ref : payload->add_slots) {
    Status s = DecodeSstRef(in, &ref);
    if (!s.ok()) return s;
  }
  if (!GetFixed64(in, &count)) {
    return Status::Corruption("epoch manifest: truncated prestage inserts");
  }
  payload->inserts.resize(count);
  for (auto& entry : payload->inserts) {
    Slice key;
    uint32_t slot = 0;
    if (!GetLengthPrefixedSlice(in, &key) || !GetFixed32(in, &slot)) {
      return Status::Corruption("epoch manifest: truncated prestage insert");
    }
    entry.first.assign(key.data(), key.size());
    entry.second = slot;
  }
  return Status::OK();
}

void EncodeRecords(const std::vector<EpochManifestRecord>& records,
                   std::string* out) {
  for (const auto& record : records) {
    std::string payload;
    switch (record.kind) {
      case ManifestRecordKind::kConfig:
        EncodeConfig(record.config, &payload);
        break;
      case ManifestRecordKind::kPartitionFiles:
        EncodePartitionFiles(record.partition_files, &payload);
        break;
      case ManifestRecordKind::kRouteDelta:
        EncodeRouteDelta(record.route_delta, &payload);
        break;
      case ManifestRecordKind::kPrestageDelta:
        EncodePrestageDelta(record.prestage_delta, &payload);
        break;
    }
    PutFixed32(out, static_cast<uint32_t>(record.kind));
    PutFixed64(out, record.record_seq);
    PutVarint32(out, static_cast<uint32_t>(payload.size()));
    out->append(payload);
  }
}

Status DecodeRecords(const Slice& in, std::vector<EpochManifestRecord>* out) {
  Slice input = in;
  while (!input.empty()) {
    uint32_t kind = 0;
    uint64_t record_seq = 0;
    uint32_t payload_len = 0;
    if (!GetFixed32(&input, &kind) || !GetFixed64(&input, &record_seq) ||
        !GetVarint32(&input, &payload_len) || payload_len > input.size()) {
      return Status::Corruption("epoch manifest: truncated record header");
    }
    Slice payload = Slice(input.data(), payload_len);
    input.remove_prefix(payload_len);
    EpochManifestRecord record;
    record.kind = static_cast<ManifestRecordKind>(kind);
    record.record_seq = record_seq;
    switch (record.kind) {
      case ManifestRecordKind::kConfig: {
        Status s = DecodeConfig(&payload, &record.config);
        if (!s.ok()) return s;
        break;
      }
      case ManifestRecordKind::kPartitionFiles: {
        Status s = DecodePartitionFiles(&payload, &record.partition_files);
        if (!s.ok()) return s;
        break;
      }
      case ManifestRecordKind::kRouteDelta: {
        Status s = DecodeRouteDelta(&payload, &record.route_delta);
        if (!s.ok()) return s;
        break;
      }
      case ManifestRecordKind::kPrestageDelta: {
        Status s = DecodePrestageDelta(&payload, &record.prestage_delta);
        if (!s.ok()) return s;
        break;
      }
      default:
        return Status::Corruption("epoch manifest: unknown record kind");
    }
    if (!payload.empty()) {
      return Status::Corruption("epoch manifest: trailing payload bytes");
    }
    out->push_back(std::move(record));
  }
  return Status::OK();
}

Status BuildManifestSnapshot(const std::vector<EpochManifestRecord>& replay,
                             std::vector<EpochManifestRecord>* snapshot) {
  snapshot->clear();
  if (replay.empty()) return Status::OK();

  struct RouteImage {
    std::map<std::string, KSE> keys;
    std::vector<RouteTombstone> tombstones;
    uint64_t sink_shift = 0;
    // Latest committed capacity tier of the route Cuckoo (0 = never
    // recorded). Folding is last-non-zero-wins.
    uint64_t cuckoo_capacity = 0;
    bool touched = false;
  };
  using Partition = std::pair<int, uint64_t>;

  ConfigPayload config;
  bool have_config = false;
  uint64_t max_seq = 0;
  std::map<Partition, std::vector<SstRef>> partitions;
  std::map<uint64_t, RouteImage> routes;

  for (const auto& record : replay) {
    max_seq = std::max(max_seq, record.record_seq);
    if (record.kind == ManifestRecordKind::kConfig) {
      config = record.config;
      have_config = true;
    }
  }
  if (!have_config) {
    return Status::Corruption("epoch manifest snapshot: missing config");
  }

  for (const auto& record : replay) {
    if (record.kind == ManifestRecordKind::kConfig) continue;
    if (record.kind == ManifestRecordKind::kPrestageDelta) continue;
    if (record.kind == ManifestRecordKind::kRouteDelta) {
      const auto& delta = record.route_delta;
      if (delta.route >= config.map.BottomRangeCount()) {
        return Status::Corruption(
            "epoch manifest snapshot: route out of range");
      }
      RouteImage& route = routes[delta.route];
      route.touched = true;
      route.sink_shift += delta.sink_shift_delta;
      if (delta.cuckoo_capacity != 0) {
        route.cuckoo_capacity = delta.cuckoo_capacity;
      }
      for (const auto& entry : delta.inserts) {
        route.keys[entry.key] = entry.kse;
      }
      for (const auto& key : delta.deletes) route.keys.erase(key);
      route.tombstones.insert(route.tombstones.end(),
                              delta.tombstones.begin(),
                              delta.tombstones.end());
      continue;
    }
    if (record.kind != ManifestRecordKind::kPartitionFiles) {
      return Status::Corruption(
          "epoch manifest snapshot: unexpected record kind");
    }

    const auto& delta = record.partition_files;
    const int bottom_level =
        static_cast<int>(config.map.non_bottom_stages());
    const bool is_tombstone = delta.level == kTombstoneSstLevel;
    const bool is_bottom = !is_tombstone && delta.level >= bottom_level;
    const Partition id(is_tombstone ? kTombstoneSstLevel
                                    : (is_bottom ? bottom_level : delta.level),
                       is_tombstone ? 0 : delta.partition);
    auto& current = partitions[id];
    if (delta.add) {
      current.insert(current.end(), delta.files.begin(), delta.files.end());
      continue;
    }

    if (is_bottom || is_tombstone) {
      std::set<uint64_t> removed;
      for (const auto& ref : delta.files) removed.insert(ref.file_number);
      current.erase(
          std::remove_if(current.begin(), current.end(),
                         [&removed](const SstRef& ref) {
                           return removed.count(ref.file_number) != 0;
                         }),
          current.end());
      continue;
    }

    if (current.size() < delta.files.size()) {
      return Status::Corruption(
          "epoch manifest snapshot: partition removal exceeds FIFO");
    }
    for (size_t i = 0; i < delta.files.size(); ++i) {
      if (current[i].file_number != delta.files[i].file_number) {
        return Status::Corruption(
            "epoch manifest snapshot: partition removal is not oldest prefix");
      }
    }
    current.erase(current.begin(),
                  current.begin() + static_cast<ptrdiff_t>(delta.files.size()));
  }

  config.format_version = kEpochSlabManifestFormatVersion;
  EpochManifestRecord config_record;
  config_record.kind = ManifestRecordKind::kConfig;
  config_record.record_seq = max_seq;
  config_record.config = std::move(config);
  snapshot->push_back(std::move(config_record));

  for (auto& item : partitions) {
    if (item.second.empty()) continue;
    EpochManifestRecord record;
    record.kind = ManifestRecordKind::kPartitionFiles;
    record.record_seq = max_seq;
    record.partition_files.level = item.first.first;
    record.partition_files.partition = item.first.second;
    record.partition_files.add = true;
    record.partition_files.files = std::move(item.second);
    snapshot->push_back(std::move(record));
  }
  for (auto& item : routes) {
    RouteImage& image = item.second;
    if (!image.touched) continue;
    EpochManifestRecord record;
    record.kind = ManifestRecordKind::kRouteDelta;
    record.record_seq = max_seq;
    record.route_delta.route = item.first;
    record.route_delta.sink_shift_delta = image.sink_shift;
    record.route_delta.cuckoo_capacity = image.cuckoo_capacity;
    record.route_delta.tombstones = std::move(image.tombstones);
    record.route_delta.inserts.reserve(image.keys.size());
    for (auto& entry : image.keys) {
      record.route_delta.inserts.push_back(
          RouteKeyEntry{std::move(entry.first), entry.second});
    }
    snapshot->push_back(std::move(record));
  }

  // Fold the PreStage delta stream into one full-state record (reset=true
  // followed by the current slot table and the whole canonical key->slot
  // image). Absent records mean the PreStage buffer was never enabled.
  {
    bool touched = false;
    uint64_t generation = 0;
    uint64_t high_watermark = 0;
    // Slot numbers are logical FIFO positions; preserve append order during
    // rollover.  Ordering by file number is not a valid substitute because
    // locator payloads refer to these positions, not to physical IDs.
    std::vector<SstRef> slots;
    std::map<std::string, uint32_t> keys;
    for (const auto& record : replay) {
      if (record.kind != ManifestRecordKind::kPrestageDelta) continue;
      touched = true;
      const auto& delta = record.prestage_delta;
      if (delta.reset) {
        slots.clear();
        keys.clear();
      }
      generation = delta.generation;
      high_watermark =
          std::max(high_watermark, delta.capacity_high_watermark);
      for (const auto& ref : delta.add_slots) {
        slots.push_back(ref);
      }
      for (const auto& entry : delta.inserts) {
        keys[entry.first] = entry.second;
      }
    }
    if (touched) {
      EpochManifestRecord record;
      record.kind = ManifestRecordKind::kPrestageDelta;
      record.record_seq = max_seq;
      record.prestage_delta.reset = true;
      record.prestage_delta.generation = generation;
      record.prestage_delta.capacity_high_watermark = high_watermark;
      record.prestage_delta.add_slots.reserve(slots.size());
      record.prestage_delta.add_slots = std::move(slots);
      record.prestage_delta.inserts.reserve(keys.size());
      for (auto& item : keys) {
        record.prestage_delta.inserts.emplace_back(std::move(item.first),
                                                   item.second);
      }
      snapshot->push_back(std::move(record));
    }
  }
  return Status::OK();
}

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
