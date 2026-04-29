#include "util/hash_filter_file_format.h"

#include <algorithm>
#include <unordered_set>

#include "util/coding.h"
#include "util/hash.h"

namespace ROCKSDB_NAMESPACE {

namespace {

Status ValidateDecodeProgress(const bool ok, const char* field) {
  if (ok) {
    return Status::OK();
  }
  return Status::Corruption(std::string("Failed to decode field: ") + field);
}

}  // namespace

Status HashFilterFileFormat::EncodeHeader(const Header& header,
                                          std::string* dst) {
  if (dst == nullptr) {
    return Status::InvalidArgument("header output is null");
  }
  dst->clear();
  dst->reserve(kHeaderBytes);

  PutFixed32(dst, header.magic);
  PutFixed16(dst, header.major_version);
  PutFixed16(dst, header.minor_version);
  PutFixed64(dst, header.generation);
  PutFixed32(dst, header.partition_count);
  PutFixed64(dst, header.partition_table_offset);
  PutFixed64(dst, header.payload_offset);
  PutFixed64(dst, header.total_file_bytes);
  PutFixed32(dst, header.partition_table_checksum);
  PutFixed32(dst, header.payload_checksum);

  const uint32_t header_checksum =
      ComputeChecksum(Slice(dst->data(), dst->size()));
  PutFixed32(dst, header_checksum);

  if (dst->size() != kHeaderBytes) {
    return Status::Corruption("Invalid encoded header size");
  }
  return Status::OK();
}

Status HashFilterFileFormat::DecodeHeader(Slice* input, Header* header) {
  if (input == nullptr || header == nullptr) {
    return Status::InvalidArgument("header decode input is null");
  }
  if (input->size() < kHeaderBytes) {
    return Status::Corruption("File image is smaller than header");
  }

  const Slice encoded_header(input->data(), kHeaderBytes);
  Slice parse = encoded_header;

  Status s = ValidateDecodeProgress(GetFixed32(&parse, &header->magic),
                                    "header.magic");
  if (!s.ok()) {
    return s;
  }
  s = ValidateDecodeProgress(GetFixed16(&parse, &header->major_version),
                             "header.major_version");
  if (!s.ok()) {
    return s;
  }
  s = ValidateDecodeProgress(GetFixed16(&parse, &header->minor_version),
                             "header.minor_version");
  if (!s.ok()) {
    return s;
  }
  s = ValidateDecodeProgress(GetFixed64(&parse, &header->generation),
                             "header.generation");
  if (!s.ok()) {
    return s;
  }
  s = ValidateDecodeProgress(GetFixed32(&parse, &header->partition_count),
                             "header.partition_count");
  if (!s.ok()) {
    return s;
  }
  s = ValidateDecodeProgress(
      GetFixed64(&parse, &header->partition_table_offset),
      "header.partition_table_offset");
  if (!s.ok()) {
    return s;
  }
  s = ValidateDecodeProgress(GetFixed64(&parse, &header->payload_offset),
                             "header.payload_offset");
  if (!s.ok()) {
    return s;
  }
  s = ValidateDecodeProgress(GetFixed64(&parse, &header->total_file_bytes),
                             "header.total_file_bytes");
  if (!s.ok()) {
    return s;
  }
  s = ValidateDecodeProgress(
      GetFixed32(&parse, &header->partition_table_checksum),
      "header.partition_table_checksum");
  if (!s.ok()) {
    return s;
  }
  s = ValidateDecodeProgress(GetFixed32(&parse, &header->payload_checksum),
                             "header.payload_checksum");
  if (!s.ok()) {
    return s;
  }
  s = ValidateDecodeProgress(GetFixed32(&parse, &header->header_checksum),
                             "header.header_checksum");
  if (!s.ok()) {
    return s;
  }

  const uint32_t expected_checksum =
      ComputeChecksum(Slice(encoded_header.data(), kHeaderBytes - sizeof(uint32_t)));
  if (header->header_checksum != expected_checksum) {
    return Status::Corruption("Header checksum mismatch");
  }

  input->remove_prefix(kHeaderBytes);
  return Status::OK();
}

Status HashFilterFileFormat::EncodePartitionEntry(const PartitionEntry& entry,
                                                  std::string* dst) {
  if (dst == nullptr) {
    return Status::InvalidArgument("partition entry output is null");
  }
  PutFixed32(dst, entry.partition_id);
  PutFixed32(dst, entry.flags);
  PutFixed64(dst, entry.offset);
  PutFixed64(dst, entry.length);
  PutFixed32(dst, entry.checksum);
  return Status::OK();
}

Status HashFilterFileFormat::DecodePartitionEntry(Slice* input,
                                                  PartitionEntry* entry) {
  if (input == nullptr || entry == nullptr) {
    return Status::InvalidArgument("partition entry decode input is null");
  }
  Status s = ValidateDecodeProgress(GetFixed32(input, &entry->partition_id),
                                    "entry.partition_id");
  if (!s.ok()) {
    return s;
  }
  s = ValidateDecodeProgress(GetFixed32(input, &entry->flags), "entry.flags");
  if (!s.ok()) {
    return s;
  }
  s = ValidateDecodeProgress(GetFixed64(input, &entry->offset), "entry.offset");
  if (!s.ok()) {
    return s;
  }
  s = ValidateDecodeProgress(GetFixed64(input, &entry->length), "entry.length");
  if (!s.ok()) {
    return s;
  }
  return ValidateDecodeProgress(GetFixed32(input, &entry->checksum),
                                "entry.checksum");
}

Status HashFilterFileFormat::ValidateLayout(
    const Header& header, const std::vector<PartitionEntry>& entries,
    const size_t payload_size) {
  if (header.partition_table_offset != kHeaderBytes) {
    return Status::Corruption("Unexpected partition table offset");
  }

  const uint64_t table_bytes =
      static_cast<uint64_t>(entries.size()) * kPartitionEntryBytes;
  const uint64_t expected_payload_offset =
      header.partition_table_offset + table_bytes;
  if (header.payload_offset != expected_payload_offset) {
    return Status::Corruption("Unexpected payload offset");
  }

  const uint64_t expected_total_bytes =
      expected_payload_offset + static_cast<uint64_t>(payload_size);
  if (header.total_file_bytes != expected_total_bytes) {
    return Status::Corruption("Unexpected total file bytes");
  }

  std::unordered_set<uint32_t> seen_partitions;
  std::unordered_set<uint32_t> seen_bucket_miss_bit_partitions;
  std::vector<std::pair<uint64_t, uint64_t>> ranges;
  ranges.reserve(entries.size());
  for (const auto& entry : entries) {
    const bool is_unavailable =
        (entry.flags & kPartitionEntryFlagUnavailable) != 0;
    const bool is_bucket_miss_bits =
        (entry.flags & kPartitionEntryFlagBucketMissBits) != 0;

    if (is_unavailable && is_bucket_miss_bits) {
      return Status::Corruption(
          "Generation entry cannot be both unavailable and bitmap payload");
    }
    if (is_bucket_miss_bits) {
      if (!seen_bucket_miss_bit_partitions.insert(entry.partition_id).second) {
        return Status::Corruption("Duplicate bucket miss bitmap entry");
      }
    }
    if (!is_bucket_miss_bits &&
        !seen_partitions.insert(entry.partition_id).second) {
      return Status::Corruption("Duplicate partition id in generation file");
    }
    if (is_unavailable) {
      if (entry.length != 0 || entry.offset != 0) {
        return Status::Corruption(
            "Unavailable partition entry must not carry payload");
      }
      continue;
    }
    if (entry.offset > payload_size ||
        entry.length > static_cast<uint64_t>(payload_size) - entry.offset) {
      return Status::Corruption("Partition entry range is out of payload");
    }
    ranges.emplace_back(entry.offset, entry.offset + entry.length);
  }

  std::sort(ranges.begin(), ranges.end());
  for (size_t i = 1; i < ranges.size(); ++i) {
    if (ranges[i].first < ranges[i - 1].second) {
      return Status::Corruption("Partition entry ranges overlap");
    }
  }
  return Status::OK();
}

Status HashFilterFileFormat::Encode(
    const Header& header, const std::vector<PartitionEntry>& partition_entries,
    const Slice& payload, std::string* file_image) {
  if (file_image == nullptr) {
    return Status::InvalidArgument("file image output is null");
  }

  Header finalized_header = header;
  finalized_header.magic = kMagic;
  finalized_header.major_version = kMajorVersion;
  finalized_header.minor_version = kMinorVersion;
  finalized_header.partition_count =
      static_cast<uint32_t>(partition_entries.size());
  finalized_header.partition_table_offset = kHeaderBytes;
  finalized_header.payload_offset =
      kHeaderBytes +
      static_cast<uint64_t>(partition_entries.size()) * kPartitionEntryBytes;
  finalized_header.total_file_bytes =
      finalized_header.payload_offset + static_cast<uint64_t>(payload.size());

  Status s = ValidateLayout(finalized_header, partition_entries, payload.size());
  if (!s.ok()) {
    return s;
  }

  std::string table_bytes;
  table_bytes.reserve(partition_entries.size() * kPartitionEntryBytes);
  for (const auto& entry : partition_entries) {
    s = EncodePartitionEntry(entry, &table_bytes);
    if (!s.ok()) {
      return s;
    }
  }

  finalized_header.partition_table_checksum = ComputeChecksum(table_bytes);
  finalized_header.payload_checksum = ComputeChecksum(payload);

  std::string header_bytes;
  s = EncodeHeader(finalized_header, &header_bytes);
  if (!s.ok()) {
    return s;
  }

  file_image->clear();
  file_image->reserve(static_cast<size_t>(finalized_header.total_file_bytes));
  file_image->append(header_bytes);
  file_image->append(table_bytes);
  file_image->append(payload.data(), payload.size());

  if (file_image->size() != finalized_header.total_file_bytes) {
    return Status::Corruption("Encoded file image size mismatch");
  }
  return Status::OK();
}

Status HashFilterFileFormat::Decode(const Slice& file_image, Header* header,
                                    std::vector<PartitionEntry>* partition_entries,
                                    Slice* payload) {
  if (header == nullptr || partition_entries == nullptr || payload == nullptr) {
    return Status::InvalidArgument("decode output is null");
  }

  partition_entries->clear();
  *payload = Slice();

  Slice decode_cursor = file_image;
  Status s = DecodeHeader(&decode_cursor, header);
  if (!s.ok()) {
    return s;
  }
  if (header->magic != kMagic) {
    return Status::Corruption("Unexpected generation file magic");
  }
  if (header->major_version != kMajorVersion) {
    return Status::Corruption("Unsupported generation file major version");
  }
  if (header->minor_version > kMinorVersion) {
    return Status::Corruption("Unsupported generation file minor version");
  }
  if (header->total_file_bytes != static_cast<uint64_t>(file_image.size())) {
    return Status::Corruption("Generation file size mismatch");
  }

  const uint64_t table_bytes =
      static_cast<uint64_t>(header->partition_count) * kPartitionEntryBytes;
  if (header->partition_table_offset >
          static_cast<uint64_t>(file_image.size()) ||
      table_bytes >
          static_cast<uint64_t>(file_image.size()) -
              header->partition_table_offset) {
    return Status::Corruption("Invalid partition table range");
  }

  const Slice table_slice(
      file_image.data() + static_cast<size_t>(header->partition_table_offset),
      static_cast<size_t>(table_bytes));
  if (ComputeChecksum(table_slice) != header->partition_table_checksum) {
    return Status::Corruption("Partition table checksum mismatch");
  }

  Slice table_cursor = table_slice;
  partition_entries->reserve(header->partition_count);
  for (uint32_t i = 0; i < header->partition_count; ++i) {
    PartitionEntry entry;
    s = DecodePartitionEntry(&table_cursor, &entry);
    if (!s.ok()) {
      return s;
    }
    partition_entries->push_back(entry);
  }
  if (!table_cursor.empty()) {
    return Status::Corruption("Trailing bytes in partition table");
  }

  if (header->payload_offset > static_cast<uint64_t>(file_image.size())) {
    return Status::Corruption("Invalid payload range");
  }
  const Slice payload_slice(
      file_image.data() + static_cast<size_t>(header->payload_offset),
      file_image.size() - static_cast<size_t>(header->payload_offset));
  if (ComputeChecksum(payload_slice) != header->payload_checksum) {
    return Status::Corruption("Payload checksum mismatch");
  }

  s = ValidateLayout(*header, *partition_entries, payload_slice.size());
  if (!s.ok()) {
    return s;
  }
  *payload = payload_slice;
  return Status::OK();
}

uint32_t HashFilterFileFormat::ComputeChecksum(const Slice& data) {
  return Hash(data.data(), data.size(), kChecksumSeed);
}

}  // namespace ROCKSDB_NAMESPACE
