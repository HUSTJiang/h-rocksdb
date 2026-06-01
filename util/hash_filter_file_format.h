#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

#include "rocksdb/slice.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

class HashFilterFileFormat {
 public:
  static constexpr uint32_t kMagic = 0x48465631;  // "HFV1"
  static constexpr uint16_t kMajorVersion = 1;
  static constexpr uint16_t kMinorVersion = 0;
  static constexpr uint32_t kChecksumSeed = 0xC5A4B3D1;
  static constexpr uint32_t kPartitionEntryFlagUnavailable = 1u << 0;
  static constexpr uint32_t kPartitionEntryFlagBucketMissBits = 1u << 1;

  static constexpr size_t kHeaderBytes = 56;
  static constexpr size_t kPartitionEntryBytes = 28;

  struct Header {
    uint32_t magic = kMagic;
    uint16_t major_version = kMajorVersion;
    uint16_t minor_version = kMinorVersion;
    uint64_t generation = 0;
    uint32_t partition_count = 0;
    uint64_t partition_table_offset = 0;
    uint64_t payload_offset = 0;
    uint64_t total_file_bytes = 0;
    uint32_t partition_table_checksum = 0;
    uint32_t payload_checksum = 0;
    uint32_t header_checksum = 0;
  };

  struct PartitionEntry {
    uint32_t partition_id = 0;
    uint32_t flags = 0;
    uint64_t offset = 0;
    uint64_t length = 0;
    uint32_t checksum = 0;
  };

  static Status Encode(const Header& header,
                       const std::vector<PartitionEntry>& partition_entries,
                       const Slice& payload, std::string* file_image);

  static Status Decode(const Slice& file_image, Header* header,
                       std::vector<PartitionEntry>* partition_entries,
                       Slice* payload);

  static uint32_t ComputeChecksum(const Slice& data);

 private:
  static Status EncodeHeader(const Header& header, std::string* dst);
  static Status DecodeHeader(Slice* input, Header* header);
  static Status EncodePartitionEntry(const PartitionEntry& entry,
                                     std::string* dst);
  static Status DecodePartitionEntry(Slice* input, PartitionEntry* entry);
  static Status ValidateLayout(const Header& header,
                               const std::vector<PartitionEntry>& entries,
                               size_t payload_size);
};

}  // namespace ROCKSDB_NAMESPACE
