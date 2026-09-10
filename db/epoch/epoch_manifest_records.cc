// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).

#include "db/epoch/epoch_manifest_records.h"

#include <algorithm>
#include <map>
#include <set>
#include <utility>

#include "table/epoch_slab/slab_types.h"
#include "util/coding.h"
#include "util/crc32c.h"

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

void EncodeRouteDelta(const RouteDeltaPayload& payload, std::string* out) {  PutFixed64(out, payload.route);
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

// ---- handle-locator codec (docs/handle_locator_design.md section 11.1) ----
//
// Every handle payload ends with a trailing fixed32 CRC32C over all preceding
// payload bytes (the checksum itself is outside the checked span). Decode
// verifies the checksum before interpreting any field; a single flipped byte
// anywhere inside the payload fails the record.

void EncodeTombstoneList(const std::vector<RouteTombstone>& tombstones,
                         std::string* out) {
  PutFixed64(out, tombstones.size());
  for (const auto& tombstone : tombstones) {
    PutLengthPrefixedSlice(out, tombstone.start);
    PutLengthPrefixedSlice(out, tombstone.end);
    PutFixed64(out, tombstone.seqno);
  }
}

Status DecodeTombstoneList(Slice* in, std::vector<RouteTombstone>* tombstones) {
  uint64_t count = 0;
  if (!GetFixed64(in, &count)) {
    return Status::Corruption("epoch manifest: truncated handle tombstones");
  }
  tombstones->resize(count);
  for (auto& tombstone : *tombstones) {
    Slice start, end;
    if (!GetLengthPrefixedSlice(in, &start) ||
        !GetLengthPrefixedSlice(in, &end) ||
        !GetFixed64(in, &tombstone.seqno)) {
      return Status::Corruption("epoch manifest: truncated handle tombstone");
    }
    tombstone.start.assign(start.data(), start.size());
    tombstone.end.assign(end.data(), end.size());
  }
  return Status::OK();
}

void EncodeDirtyList(const std::vector<uint64_t>& buckets, std::string* out) {
  PutFixed64(out, buckets.size());
  for (uint64_t bucket : buckets) PutFixed64(out, bucket);
}

Status DecodeDirtyList(Slice* in, std::vector<uint64_t>* buckets) {
  uint64_t count = 0;
  if (!GetFixed64(in, &count)) {
    return Status::Corruption("epoch manifest: truncated dirty buckets");
  }
  buckets->resize(count);
  for (auto& bucket : *buckets) {
    if (!GetFixed64(in, &bucket)) {
      return Status::Corruption("epoch manifest: truncated dirty bucket");
    }
  }
  return Status::OK();
}

void EncodeKeyUpdates(const std::vector<HandleKeyUpdate>& updates,
                      std::string* out) {
  PutFixed64(out, updates.size());
  for (const auto& update : updates) {
    PutLengthPrefixedSlice(out, update.key);
    PutFixed32(out, static_cast<uint32_t>(update.handle));
  }
}

Status DecodeKeyUpdates(Slice* in, std::vector<HandleKeyUpdate>* updates,
                        bool allow_null) {
  uint64_t count = 0;
  if (!GetFixed64(in, &count)) {
    return Status::Corruption("epoch manifest: truncated key updates");
  }
  if (count > 1000000 || count > in->size()) {
    return Status::Corruption("epoch manifest: key update count " +
                              std::to_string(count) + " remaining " +
                              std::to_string(in->size()));
  }
  updates->resize(count);
  for (auto& update : *updates) {
    Slice key;
    uint32_t handle = 0;
    if (!GetLengthPrefixedSlice(in, &key) || !GetFixed32(in, &handle)) {
      return Status::Corruption("epoch manifest: truncated key update");
    }
    if (handle > kHandleMax || (handle == kHandleNull && !allow_null)) {
      return Status::Corruption("epoch manifest: key update handle out of "
                                "the 8-bit namespace");
    }
    update.key.assign(key.data(), key.size());
    update.handle = static_cast<Handle>(handle);
  }
  return Status::OK();
}

void AppendChecksum(std::string* payload) {
  const uint32_t crc =
      crc32c::Value(payload->data(), payload->size());
  PutFixed32(payload, crc);
}

// Splits the trailing checksum off `in` (consuming all of it) and verifies
// it; on success `body` holds the checksummed span to parse.
Status VerifyChecksum(Slice* in, Slice* body) {
  if (in->size() < sizeof(uint32_t)) {
    return Status::Corruption("epoch manifest: truncated handle checksum");
  }
  const char* base = in->data();
  const size_t body_size = in->size() - sizeof(uint32_t);
  Slice stored(base + body_size, sizeof(uint32_t));
  uint32_t want = 0;
  GetFixed32(&stored, &want);
  if (crc32c::Value(base, body_size) != want) {
    return Status::Corruption(
        "epoch manifest: handle record checksum mismatch");
  }
  *body = Slice(base, body_size);
  in->remove_prefix(in->size());
  return Status::OK();
}

void EncodeHandleFlush(const HandleFlushPayload& payload, std::string* out) {
  PutFixed64(out, payload.route);
  PutFixed64(out, payload.base_generation);
  PutFixed64(out, payload.allocations.size());
  for (const auto& record : payload.allocations) {
    PutFixed32(out, static_cast<uint32_t>(record.handle));
    PutFixed64(out, record.file_number);
  }
  EncodeKeyUpdates(payload.key_updates, out);
  EncodeTombstoneList(payload.tombstones, out);
  EncodeDirtyList(payload.new_dirty_buckets, out);
  PutFixed32(out, static_cast<uint32_t>(payload.trust_state));
  PutFixed64(out, payload.bucket_count);
  PutFixed64(out, payload.cuckoo_capacity);
  AppendChecksum(out);
}

Status DecodeHandleFlush(Slice* in, HandleFlushPayload* payload) {
  Slice body;
  Status s = VerifyChecksum(in, &body);
  if (!s.ok()) return s;
  uint64_t count = 0;
  if (!GetFixed64(&body, &payload->route) ||
      !GetFixed64(&body, &payload->base_generation) ||
      !GetFixed64(&body, &count)) {
    return Status::Corruption("epoch manifest: truncated handle flush");
  }
  payload->allocations.resize(count);
  Handle prev = kHandleNull;
  for (auto& record : payload->allocations) {
    uint32_t handle = 0;
    if (!GetFixed32(&body, &handle) ||
        !GetFixed64(&body, &record.file_number)) {
      return Status::Corruption(
          "epoch manifest: truncated handle allocation");
    }
    // Codec contract (design section 13.5): dense ascending handles, every
    // file non-zero (a transient slot file consumed inside the same batch
    // never enters the partition index).
    if (handle == kHandleNull || handle > kHandleMax || handle <= prev ||
        record.file_number == 0) {
      return Status::Corruption(
          "epoch manifest: bad handle allocation order");
    }
    prev = static_cast<Handle>(handle);
    record.handle = static_cast<Handle>(handle);
  }
  // Frozen log-only publications carry null-handle keys (design 14.3).
  s = DecodeKeyUpdates(&body, &payload->key_updates, /*allow_null=*/true);
  if (!s.ok()) return s;
  s = DecodeTombstoneList(&body, &payload->tombstones);
  if (!s.ok()) return s;
  s = DecodeDirtyList(&body, &payload->new_dirty_buckets);
  if (!s.ok()) return s;
  uint32_t trust = 0;
  if (!GetFixed32(&body, &trust) || trust > 2 ||
      !GetFixed64(&body, &payload->bucket_count) ||
      !GetFixed64(&body, &payload->cuckoo_capacity) || !body.empty()) {
    return Status::Corruption("epoch manifest: truncated handle flush tail");
  }
  payload->trust_state = static_cast<RouteTrustState>(trust);
  return Status::OK();
}

void EncodeHandleScatter(const HandleScatterPayload& payload,
                         std::string* out) {
  PutFixed64(out, payload.route);
  PutFixed64(out, payload.base_generation);
  PutFixed64(out, payload.remaps.size());
  for (const auto& record : payload.remaps) {
    PutFixed32(out, static_cast<uint32_t>(record.handle));
    PutFixed64(out, record.file_number);
    PutFixed32(out, record.empty ? 1u : 0u);
  }
  EncodeDirtyList(payload.new_dirty_buckets, out);
  PutFixed32(out, static_cast<uint32_t>(payload.trust_state));
  PutFixed64(out, payload.bucket_count);
  AppendChecksum(out);
}

Status DecodeHandleScatter(Slice* in, HandleScatterPayload* payload) {
  Slice body;
  Status s = VerifyChecksum(in, &body);
  if (!s.ok()) return s;
  uint64_t count = 0;
  if (!GetFixed64(&body, &payload->route) ||
      !GetFixed64(&body, &payload->base_generation) ||
      !GetFixed64(&body, &count)) {
    return Status::Corruption("epoch manifest: truncated handle scatter");
  }
  payload->remaps.resize(count);
  Handle prev = kHandleNull;
  for (auto& record : payload->remaps) {
    uint32_t handle = 0, empty = 0;
    if (!GetFixed32(&body, &handle) ||
        !GetFixed64(&body, &record.file_number) ||
        !GetFixed32(&body, &empty)) {
      return Status::Corruption("epoch manifest: truncated handle remap");
    }
    if (handle == kHandleNull || handle > kHandleMax || handle <= prev ||
        (empty == 0 && record.file_number == 0)) {
      return Status::Corruption("epoch manifest: bad handle remap order");
    }
    prev = static_cast<Handle>(handle);
    record.handle = static_cast<Handle>(handle);
    record.empty = empty != 0;
  }
  s = DecodeDirtyList(&body, &payload->new_dirty_buckets);
  if (!s.ok()) return s;
  uint32_t trust = 0;
  if (!GetFixed32(&body, &trust) || trust > 2 ||
      !GetFixed64(&body, &payload->bucket_count) || !body.empty()) {
    return Status::Corruption("epoch manifest: truncated handle scatter tail");
  }
  payload->trust_state = static_cast<RouteTrustState>(trust);
  return Status::OK();
}

void EncodeHandleSink(const HandleSinkPayload& payload, std::string* out) {
  PutFixed64(out, payload.route);
  PutFixed64(out, payload.base_generation);
  PutFixed64(out, payload.deleted_keys.size());
  for (const auto& key : payload.deleted_keys) {
    PutLengthPrefixedSlice(out, key);
  }
  PutFixed64(out, payload.retired_handles.size());
  for (Handle handle : payload.retired_handles) {
    PutFixed32(out, static_cast<uint32_t>(handle));
  }
  EncodeDirtyList(payload.new_dirty_buckets, out);
  PutFixed32(out, static_cast<uint32_t>(payload.trust_state));
  PutFixed64(out, payload.bucket_count);
  PutFixed64(out, payload.cuckoo_capacity);
  PutFixed64(out, payload.sink_shift_delta);
  AppendChecksum(out);
}

Status DecodeHandleSink(Slice* in, HandleSinkPayload* payload) {
  Slice body;
  Status s = VerifyChecksum(in, &body);
  if (!s.ok()) return s;
  uint64_t count = 0;
  if (!GetFixed64(&body, &payload->route) ||
      !GetFixed64(&body, &payload->base_generation) ||
      !GetFixed64(&body, &count)) {
    return Status::Corruption("epoch manifest: truncated handle sink");
  }
  payload->deleted_keys.resize(count);
  for (auto& key : payload->deleted_keys) {
    Slice encoded;
    if (!GetLengthPrefixedSlice(&body, &encoded)) {
      return Status::Corruption("epoch manifest: truncated sink delete");
    }
    key.assign(encoded.data(), encoded.size());
  }
  if (!GetFixed64(&body, &count)) {
    return Status::Corruption("epoch manifest: truncated retired handles");
  }
  payload->retired_handles.resize(count);
  Handle prev = kHandleNull;
  for (auto& handle : payload->retired_handles) {
    uint32_t raw = 0;
    if (!GetFixed32(&body, &raw)) {
      return Status::Corruption("epoch manifest: truncated retired handle");
    }
    if (raw == kHandleNull || raw > kHandleMax || raw <= prev) {
      return Status::Corruption(
          "epoch manifest: bad retired handle order");
    }
    prev = static_cast<Handle>(raw);
    handle = static_cast<Handle>(raw);
  }
  s = DecodeDirtyList(&body, &payload->new_dirty_buckets);
  if (!s.ok()) return s;
  uint32_t trust = 0;
  if (!GetFixed32(&body, &trust) || trust > 2 ||
      !GetFixed64(&body, &payload->bucket_count) ||
      !GetFixed64(&body, &payload->cuckoo_capacity) ||
      !GetFixed64(&body, &payload->sink_shift_delta) || !body.empty()) {
    return Status::Corruption("epoch manifest: truncated handle sink tail");
  }
  payload->trust_state = static_cast<RouteTrustState>(trust);
  return Status::OK();
}

void EncodeHandleSnapshot(const HandleSnapshotPayload& payload,
                          std::string* out) {
  PutFixed64(out, payload.route);
  PutFixed64(out, payload.generation);
  PutFixed64(out, payload.sink_shift);
  PutFixed64(out, payload.cuckoo_capacity);
  PutFixed32(out, static_cast<uint32_t>(payload.trust_state));
  PutFixed64(out, payload.bucket_count);
  EncodeKeyUpdates(payload.key_updates, out);
  EncodeTombstoneList(payload.tombstones, out);
  PutFixed64(out, payload.handles.size());
  for (const auto& entry : payload.handles) {
    PutFixed32(out, static_cast<uint32_t>(entry.handle));
    PutFixed64(out, entry.file_number);
    PutFixed32(out, static_cast<uint32_t>(entry.state));
  }
  EncodeDirtyList(payload.dirty_buckets, out);
  PutFixed32(out, payload.next_handle);
  AppendChecksum(out);
}

Status DecodeHandleSnapshot(Slice* in, HandleSnapshotPayload* payload) {
  Slice body;
  Status s = VerifyChecksum(in, &body);
  if (!s.ok()) return s;
  uint64_t count = 0;
  uint32_t trust = 0;
  if (!GetFixed64(&body, &payload->route) ||
      !GetFixed64(&body, &payload->generation) ||
      !GetFixed64(&body, &payload->sink_shift) ||
      !GetFixed64(&body, &payload->cuckoo_capacity) ||
      !GetFixed32(&body, &trust) || trust > 2 ||
      !GetFixed64(&body, &payload->bucket_count)) {
    return Status::Corruption("epoch manifest: truncated handle snapshot");
  }
  payload->trust_state = static_cast<RouteTrustState>(trust);
  s = DecodeKeyUpdates(&body, &payload->key_updates, /*allow_null=*/false);
  if (!s.ok()) return s;
  s = DecodeTombstoneList(&body, &payload->tombstones);
  if (!s.ok()) return s;
  if (!GetFixed64(&body, &count)) {
    return Status::Corruption("epoch manifest: truncated snapshot handles");
  }
  payload->handles.resize(count);
  Handle prev = kHandleNull;
  for (auto& entry : payload->handles) {
    uint32_t handle = 0, state = 0;
    if (!GetFixed32(&body, &handle) ||
        !GetFixed64(&body, &entry.file_number) ||
        !GetFixed32(&body, &state)) {
      return Status::Corruption(
          "epoch manifest: truncated snapshot handle entry");
    }
    // Codec contract (design section 11.3): dense ascending image, kFile
    // entries name a non-zero file, states valid.
    if (handle == kHandleNull || handle > kHandleMax || handle <= prev ||
        state < 1 || state > 3 ||
        (state == static_cast<uint32_t>(HandleLocatorState::kFile) &&
         entry.file_number == 0)) {
      return Status::Corruption("epoch manifest: bad snapshot handle image");
    }
    prev = static_cast<Handle>(handle);
    entry.handle = static_cast<Handle>(handle);
    entry.state = static_cast<HandleLocatorState>(state);
  }
  s = DecodeDirtyList(&body, &payload->dirty_buckets);
  if (!s.ok()) return s;
  if (!GetFixed32(&body, &payload->next_handle) || !body.empty()) {
    return Status::Corruption("epoch manifest: truncated handle snapshot tail");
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
      case ManifestRecordKind::kHandleFlush:
        EncodeHandleFlush(record.handle_flush, &payload);
        break;
      case ManifestRecordKind::kHandleScatter:
        EncodeHandleScatter(record.handle_scatter, &payload);
        break;
      case ManifestRecordKind::kHandleSink:
        EncodeHandleSink(record.handle_sink, &payload);
        break;
      case ManifestRecordKind::kHandleSnapshot:
        EncodeHandleSnapshot(record.handle_snapshot, &payload);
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
      case ManifestRecordKind::kHandleFlush: {
        Status s = DecodeHandleFlush(&payload, &record.handle_flush);
        if (!s.ok()) return s;
        break;
      }
      case ManifestRecordKind::kHandleScatter: {
        Status s = DecodeHandleScatter(&payload, &record.handle_scatter);
        if (!s.ok()) return s;
        break;
      }
      case ManifestRecordKind::kHandleSink: {
        Status s = DecodeHandleSink(&payload, &record.handle_sink);
        if (!s.ok()) return s;
        break;
      }
      case ManifestRecordKind::kHandleSnapshot: {
        Status s = DecodeHandleSnapshot(&payload, &record.handle_snapshot);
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

  // Folded handle-locator image of one route (docs/handle_locator_design.md
  // section 11.2). Deltas accumulate; a snapshot replaces the image and
  // heals a broken chain. A route whose chain broke (generation gap) or
  // whose live image still holds a null-handle key is frozen: its original
  // records pass through verbatim and no snapshot is emitted (design 14.3;
  // only a rebase cures it, never the fold).
  struct HandleRouteImage {
    bool touched = false;
    bool broken = false;
    uint64_t generation = 0;
    uint64_t sink_shift = 0;
    uint64_t cuckoo_capacity = 0;
    RouteTrustState trust_state = RouteTrustState::kAvailable;
    uint64_t bucket_count = 0;
    std::map<Handle, HandleSnapshotEntry> locator;
    std::map<std::string, Handle> keys;
    std::vector<RouteTombstone> tombstones;
    std::set<uint64_t> dirty;
    uint32_t next_handle = 1;
    std::vector<EpochManifestRecord> verbatim;
  };
  using Partition = std::pair<int, uint64_t>;
  ConfigPayload config;
  bool have_config = false;
  uint64_t max_seq = 0;
  std::map<Partition, std::vector<SstRef>> partitions;
  std::map<uint64_t, RouteImage> routes;
  std::map<uint64_t, HandleRouteImage> handle_routes;
  // Unpartitioned PreStage window slots (level kPrestageSlotLevel): global
  // oldest-first list, set-semantics removal like the bottom/tombstone
  // branches below.
  std::vector<SstRef> prestage_slots;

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
    if (record.kind == ManifestRecordKind::kHandleFlush ||
        record.kind == ManifestRecordKind::kHandleScatter ||
        record.kind == ManifestRecordKind::kHandleSink ||
        record.kind == ManifestRecordKind::kHandleSnapshot) {
      uint64_t route = 0;
      if (record.kind == ManifestRecordKind::kHandleFlush) {
        route = record.handle_flush.route;
      } else if (record.kind == ManifestRecordKind::kHandleScatter) {
        route = record.handle_scatter.route;
      } else if (record.kind == ManifestRecordKind::kHandleSink) {
        route = record.handle_sink.route;
      } else {
        route = record.handle_snapshot.route;
      }
      if (route >= config.map.BottomRangeCount()) {
        return Status::Corruption(
            "epoch manifest snapshot: handle route out of range");
      }
      HandleRouteImage& image = handle_routes[route];
      image.touched = true;
      image.verbatim.push_back(record);
      if (record.kind == ManifestRecordKind::kHandleSnapshot) {
        const auto& snap = record.handle_snapshot;
        if (snap.generation < image.generation) {
          return Status::Corruption(
              "epoch manifest snapshot: handle snapshot generation regresses");
        }
        image.broken = false;
        image.generation = snap.generation;
        image.sink_shift = snap.sink_shift;
        image.cuckoo_capacity = snap.cuckoo_capacity;
        image.trust_state = snap.trust_state;
        image.bucket_count = snap.bucket_count;
        image.keys.clear();
        for (const auto& update : snap.key_updates) {
          if (!image.keys.emplace(update.key, update.handle).second) {
            return Status::Corruption(
                "epoch manifest snapshot: duplicate snapshot key");
          }
        }
        image.tombstones = snap.tombstones;
        image.locator.clear();
        Handle max_handle = kHandleNull;
        for (const auto& entry : snap.handles) {
          image.locator[entry.handle] = entry;
          if (entry.handle > max_handle) max_handle = entry.handle;
        }
        image.dirty.clear();
        image.dirty.insert(snap.dirty_buckets.begin(),
                           snap.dirty_buckets.end());
        image.next_handle = snap.next_handle;
        image.verbatim.clear();
        image.verbatim.push_back(record);
        continue;
      }
      if (image.broken) continue;  // frozen: accumulate verbatim only
      if (record.kind == ManifestRecordKind::kHandleFlush) {
        const auto& delta = record.handle_flush;
        if (delta.base_generation != image.generation) {
          image.broken = true;
          continue;
        }
        image.generation = delta.base_generation + 1;
        for (const auto& record_alloc : delta.allocations) {
          HandleSnapshotEntry entry;
          entry.handle = record_alloc.handle;
          entry.file_number = record_alloc.file_number;
          entry.state = HandleLocatorState::kFile;
          image.locator[record_alloc.handle] = entry;
          image.next_handle = std::max(
              image.next_handle,
              static_cast<uint32_t>(record_alloc.handle) + 1);
        }
        for (const auto& update : delta.key_updates) {
          image.keys[update.key] = update.handle;
        }
        image.tombstones.insert(image.tombstones.end(),
                                delta.tombstones.begin(),
                                delta.tombstones.end());
        image.dirty.insert(delta.new_dirty_buckets.begin(),
                           delta.new_dirty_buckets.end());
        image.trust_state = delta.trust_state;
        image.bucket_count = delta.bucket_count;
        image.cuckoo_capacity = delta.cuckoo_capacity;
        continue;
      }
      if (record.kind == ManifestRecordKind::kHandleScatter) {
        const auto& delta = record.handle_scatter;
        if (delta.base_generation != image.generation) {
          image.broken = true;
          continue;
        }
        image.generation = delta.base_generation + 1;
        for (const auto& remap : delta.remaps) {
          auto it = image.locator.find(remap.handle);
          if (it == image.locator.end()) {
            return Status::Corruption(
                "epoch manifest snapshot: scatter remaps unknown handle");
          }
          it->second.file_number = remap.empty ? 0 : remap.file_number;
          it->second.state = remap.empty ? HandleLocatorState::kEmpty
                                         : HandleLocatorState::kFile;
        }
        image.dirty.insert(delta.new_dirty_buckets.begin(),
                           delta.new_dirty_buckets.end());
        image.trust_state = delta.trust_state;
        image.bucket_count = delta.bucket_count;
        continue;
      }
      // kHandleSink.
      const auto& delta = record.handle_sink;
      if (delta.base_generation != image.generation) {
        image.broken = true;
        continue;
      }
      image.generation = delta.base_generation + 1;
      for (const auto& key : delta.deleted_keys) image.keys.erase(key);
      image.sink_shift += delta.sink_shift_delta;
      for (Handle handle : delta.retired_handles) {
        auto it = image.locator.find(handle);
        if (it == image.locator.end() ||
            it->second.state == HandleLocatorState::kRetired) {
          return Status::Corruption(
              "epoch manifest snapshot: sink retires unknown handle");
        }
        it->second.file_number = 0;
        it->second.state = HandleLocatorState::kRetired;
      }
      image.dirty.insert(delta.new_dirty_buckets.begin(),
                         delta.new_dirty_buckets.end());
      image.trust_state = delta.trust_state;
      image.bucket_count = delta.bucket_count;
      image.cuckoo_capacity = delta.cuckoo_capacity;
      continue;
    }
    if (record.kind != ManifestRecordKind::kPartitionFiles) {
      return Status::Corruption(
          "epoch manifest snapshot: unexpected record kind");
    }

    const auto& delta = record.partition_files;
    if (delta.level == kPrestageSlotLevel) {
      if (delta.partition != 0) {
        return Status::Corruption(
            "epoch manifest snapshot: prestage slot partition must be 0");
      }
      if (delta.add) {
        for (const auto& ref : delta.files) {
          if (ref.file_number == 0) {
            return Status::Corruption(
                "epoch manifest snapshot: zero-file prestage slot");
          }
          prestage_slots.push_back(ref);
        }
        continue;
      }
      std::set<uint64_t> removed;
      for (const auto& ref : delta.files) removed.insert(ref.file_number);
      prestage_slots.erase(
          std::remove_if(prestage_slots.begin(), prestage_slots.end(),
                         [&removed](const SstRef& ref) {
                           return removed.count(ref.file_number) != 0;
                         }),
          prestage_slots.end());
      continue;
    }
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
  if (!prestage_slots.empty()) {
    EpochManifestRecord record;
    record.kind = ManifestRecordKind::kPartitionFiles;
    record.record_seq = max_seq;
    record.partition_files.level = kPrestageSlotLevel;
    record.partition_files.partition = 0;
    record.partition_files.add = true;
    record.partition_files.files = std::move(prestage_slots);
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

  // Fold the handle-locator delta streams: one dense snapshot per live
  // route, verbatim passthrough per frozen route (design sections 11.2 and
  // 14.3). Key updates sort into hash128 order under the stream's slab seed
  // (design section 13.5).
  for (auto& item : handle_routes) {
    HandleRouteImage& image = item.second;
    if (!image.touched) continue;
    bool frozen = image.broken;
    if (!frozen) {
      for (const auto& entry : image.keys) {
        if (entry.second == kHandleNull) {
          frozen = true;
          break;
        }
      }
    }
    if (frozen) {
      for (auto& original : image.verbatim) {
        original.record_seq = max_seq;
        snapshot->push_back(std::move(original));
      }
      continue;
    }
    EpochManifestRecord record;
    record.kind = ManifestRecordKind::kHandleSnapshot;
    record.record_seq = max_seq;
    HandleSnapshotPayload& snap = record.handle_snapshot;
    snap.route = item.first;
    snap.generation = image.generation;
    snap.sink_shift = image.sink_shift;
    snap.cuckoo_capacity = image.cuckoo_capacity;
    snap.trust_state = image.trust_state;
    snap.bucket_count = image.bucket_count;
    snap.key_updates.reserve(image.keys.size());
    for (const auto& entry : image.keys) {
      HandleKeyUpdate update;
      update.key = entry.first;
      update.handle = entry.second;
      snap.key_updates.push_back(std::move(update));
    }
    {
      struct Decorated {
        SlabKeyHash hash;
        size_t index;
      };
      std::vector<Decorated> order(snap.key_updates.size());
      for (size_t i = 0; i < order.size(); ++i) {
        order[i].hash = SlabHash(snap.key_updates[i].key,
                                 config.slab_hash_seed);
        order[i].index = i;
      }
      std::sort(order.begin(), order.end(), [](const Decorated& a,
                                               const Decorated& b) {
        if (a.hash.low64 != b.hash.low64) return a.hash.low64 < b.hash.low64;
        if (a.hash.high64 != b.hash.high64)
          return a.hash.high64 < b.hash.high64;
        return a.index < b.index;
      });
      std::vector<HandleKeyUpdate> sorted;
      sorted.reserve(snap.key_updates.size());
      for (const auto& decorated : order) {
        sorted.push_back(std::move(snap.key_updates[decorated.index]));
      }
      snap.key_updates = std::move(sorted);
    }
    snap.tombstones = std::move(image.tombstones);
    snap.handles.reserve(image.locator.size());
    Handle max_handle = kHandleNull;
    for (const auto& entry : image.locator) {
      snap.handles.push_back(entry.second);
      if (entry.first > max_handle) max_handle = entry.first;
    }
    snap.dirty_buckets.assign(image.dirty.begin(), image.dirty.end());
    snap.next_handle = std::max(
        image.next_handle, static_cast<uint32_t>(max_handle) + 1);
    snap.checksum = 0;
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
