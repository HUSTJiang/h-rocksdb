// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).

#include "rocksdb/utilities/table_backup.h"

#include <algorithm>
#include <array>
#include <cctype>
#include <cinttypes>
#include <cstdio>
#include <cstring>
#include <limits>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>

#include "db/column_family.h"
#include "db/db_impl/db_impl.h"
#include "file/file_util.h"
#include "rocksdb/comparator.h"
#include "rocksdb/db.h"
#include "rocksdb/env.h"
#include "rocksdb/file_system.h"
#include "rocksdb/iterator.h"
#include "rocksdb/sst_file_reader.h"
#include "rocksdb/sst_file_writer.h"
#include "rocksdb/table_properties.h"
#include "rocksdb/utilities/transaction.h"
#include "rocksdb/utilities/transaction_db.h"
#include "table/sst_file_writer_collectors.h"
#include "test_util/sync_point.h"
#include "util/cast_util.h"
#include "util/coding.h"
#include "util/crc32c.h"
#include "utilities/transactions/gaussdb/gaussdb_txn_db.h"

namespace ROCKSDB_NAMESPACE {

namespace {

constexpr char kMetaMagic[] = "TRBKUP01";
constexpr size_t kMetaMagicSize = sizeof(kMetaMagic) - 1;
constexpr uint32_t kMetaMajorVersion = 2;
constexpr uint32_t kMetaMinorVersion = 0;
constexpr uint64_t kMaxMetadataSize = 64ULL << 20;
constexpr uint32_t kMaxTables = 100000;
constexpr uint32_t kMaxTargets = kMaxTables;
constexpr uint32_t kMaxRanges = 1000000;
constexpr uint32_t kMaxFiles = 1000000;
constexpr size_t kMaxStringSize = 1ULL << 20;

constexpr char kBackupMetaFileName[] = "BACKUP_META";
constexpr char kBackupMetaTempFileName[] = "BACKUP_META.tmp";

constexpr char kPropertyFormatVersion[] = "table_backup.format_version";
constexpr char kPropertyBackupId[] = "table_backup.backup_id";
constexpr char kPropertyFileId[] = "table_backup.file_id";
constexpr char kPropertyDbId[] = "table_backup.dbid";
constexpr char kPropertyTableId[] = "table_backup.table_id";
constexpr char kPropertyColumnFamily[] = "table_backup.cf";

enum class MetaTag : uint32_t {
  kRoot = 1,
  kColumnFamily = 2,
  kTable = 3,
  kFile = 4,
};

struct LogicalStats {
  uint64_t entries = 0;
  uint64_t key_bytes = 0;
  uint64_t value_bytes = 0;
  uint32_t crc32c = 0;

  void Add(const Slice& key, const Slice& value) {
    std::string lengths;
    PutFixed64(&lengths, key.size());
    PutFixed64(&lengths, value.size());
    crc32c = crc32c::Extend(crc32c, lengths.data(), lengths.size());
    crc32c = crc32c::Extend(crc32c, key.data(), key.size());
    crc32c = crc32c::Extend(crc32c, value.data(), value.size());
    ++entries;
    key_bytes += key.size();
    value_bytes += value.size();
  }
};

struct ColumnFamilyEntry {
  TableBackupColumnFamily kind = TableBackupColumnFamily::kDefault;
  std::string name;
  std::string comparator;
  std::string merge_operator;
  std::string table_factory;
  uint64_t timestamp_size = 0;
};

struct TableEntry {
  ResolvedTableBackupTarget target;
  LogicalStats stats;
};

struct FileEntry {
  std::string file_id;
  std::string relative_path;
  TableBackupTableIdentity table;
  TableBackupColumnFamily column_family = TableBackupColumnFamily::kDefault;
  uint32_t range_ordinal = 0;
  uint32_t part_ordinal = 0;
  TableBackupKeyRange requested_range;
  std::string smallest_key;
  std::string largest_key;
  LogicalStats stats;
  uint64_t file_size = 0;
  uint32_t file_crc32c = 0;
  SequenceNumber sequence_number = 0;
  uint64_t range_deletions = 0;
};

struct BackupManifest {
  uint32_t format_major = kMetaMajorVersion;
  uint32_t format_minor = kMetaMinorVersion;
  std::string backup_id;
  SequenceNumber snapshot_sequence = 0;
  CommitSequenceNumber snapshot_csn = kInvalidCsn;
  Xid xmin = kInvalidXid;
  bool all_tables = false;
  std::vector<ColumnFamilyEntry> column_families;
  std::vector<TableEntry> tables;
  std::vector<FileEntry> files;
};

const TableEntry* FindTarget(const BackupManifest& manifest,
                             const TableBackupTargetIdentity& identity);

Status AddMetadataEncodedSize(uint64_t bytes, uint64_t* encoded_size) {
  if (*encoded_size > kMaxMetadataSize ||
      bytes > kMaxMetadataSize - *encoded_size) {
    return Status::InvalidArgument("backup metadata exceeds size limit");
  }
  *encoded_size += bytes;
  return Status::OK();
}

Status AddMetadataStringEncodedSize(const std::string& value,
                                    uint64_t* encoded_size) {
  if (value.size() > kMaxStringSize) {
    return Status::InvalidArgument("backup metadata string exceeds size limit");
  }
  const uint64_t value_size = static_cast<uint64_t>(value.size());
  return AddMetadataEncodedSize(
      value_size + static_cast<uint64_t>(VarintLength(value_size)),
      encoded_size);
}

Status AddMetadataRangeEncodedSize(const TableBackupKeyRange& range,
                                   uint64_t* encoded_size) {
  Status s = AddMetadataStringEncodedSize(range.begin, encoded_size);
  if (!s.ok()) return s;
  s = AddMetadataEncodedSize(1, encoded_size);
  if (!s.ok()) return s;
  if (range.end_is_infinite) {
    // PutRange encodes an empty end string for an infinite range.
    return AddMetadataEncodedSize(1, encoded_size);
  }
  return AddMetadataStringEncodedSize(range.end, encoded_size);
}

Status AddMetadataFieldEncodedSize(uint64_t payload_size,
                                   uint64_t* encoded_size) {
  Status s = AddMetadataEncodedSize(2 * sizeof(uint32_t), encoded_size);
  if (!s.ok()) return s;
  return AddMetadataEncodedSize(payload_size, encoded_size);
}

Status ValidateManifestForEncoding(const BackupManifest& manifest,
                                   uint64_t* expected_encoded_size = nullptr) {
  if (manifest.format_major != kMetaMajorVersion ||
      manifest.format_minor != kMetaMinorVersion ||
      manifest.column_families.empty() ||
      manifest.column_families.size() != 1 || manifest.tables.empty() ||
      manifest.tables.size() > kMaxTargets ||
      manifest.files.size() > kMaxFiles) {
    return Status::InvalidArgument(
        "backup manifest table, file, or column-family count is invalid");
  }

  bool has_default = false;
  for (const auto& column_family : manifest.column_families) {
    if (column_family.kind != TableBackupColumnFamily::kDefault ||
        column_family.name != kDefaultColumnFamilyName) {
      return Status::InvalidArgument("only the default CF can be backed up");
    }
    bool* present = &has_default;
    if (*present) {
      return Status::InvalidArgument(
          "backup manifest contains duplicate column-family descriptors");
    }
    *present = true;
  }

  uint64_t total_ranges = 0;
  std::set<TableBackupTargetIdentity> target_ids;
  std::set<TableBackupTableIdentity> table_ids;
  for (const auto& table : manifest.tables) {
    if (!target_ids
             .insert({table.target.column_family, table.target.table})
             .second) {
      return Status::InvalidArgument(
          "backup manifest contains a duplicate physical target");
    }
    table_ids.insert(table.target.table);
    if (table_ids.size() > kMaxTables) {
      return Status::InvalidArgument(
          "backup manifest table count exceeds limit");
    }
    const uint64_t range_count =
        static_cast<uint64_t>(table.target.ranges.size());
    if (range_count == 0) {
      return Status::InvalidArgument(
          "backup table has no selected column-family target");
    }
    if (table.target.column_family != TableBackupColumnFamily::kDefault ||
        !has_default) {
      return Status::InvalidArgument(
          "backup table target is missing its column-family descriptor");
    }
    if (range_count > kMaxRanges - total_ranges) {
      return Status::InvalidArgument("backup range count exceeds limit");
    }
    total_ranges += range_count;
  }

  uint64_t encoded_size =
      kMetaMagicSize + 2 * sizeof(uint32_t) + sizeof(uint32_t);
  uint64_t payload_size = 0;
  Status s = AddMetadataStringEncodedSize(manifest.backup_id, &payload_size);
  if (!s.ok()) return s;
  s = AddMetadataEncodedSize(3 * sizeof(uint64_t) + 1, &payload_size);
  if (!s.ok()) return s;
  s = AddMetadataFieldEncodedSize(payload_size, &encoded_size);
  if (!s.ok()) return s;

  for (const auto& column_family : manifest.column_families) {
    payload_size = 0;
    s = AddMetadataEncodedSize(1, &payload_size);
    if (s.ok()) {
      s = AddMetadataStringEncodedSize(column_family.name, &payload_size);
    }
    if (s.ok()) {
      s = AddMetadataStringEncodedSize(column_family.comparator, &payload_size);
    }
    if (s.ok()) {
      s = AddMetadataStringEncodedSize(column_family.merge_operator,
                                       &payload_size);
    }
    if (s.ok()) {
      s = AddMetadataStringEncodedSize(column_family.table_factory,
                                       &payload_size);
    }
    if (s.ok()) {
      s = AddMetadataEncodedSize(sizeof(uint64_t), &payload_size);
    }
    if (!s.ok()) return s;
    s = AddMetadataFieldEncodedSize(payload_size, &encoded_size);
    if (!s.ok()) return s;
  }

  for (const auto& table : manifest.tables) {
    payload_size = 0;
    s = AddMetadataEncodedSize(2 * sizeof(uint32_t) + 1, &payload_size);
    if (s.ok()) {
      s = AddMetadataStringEncodedSize(table.target.key_codec_id,
                                       &payload_size);
    }
    if (s.ok()) {
      s = AddMetadataStringEncodedSize(table.target.schema_fingerprint,
                                       &payload_size);
    }
    if (s.ok()) {
      s = AddMetadataEncodedSize(sizeof(uint32_t), &payload_size);
    }
    for (const auto& range : table.target.ranges) {
      if (!s.ok()) break;
      s = AddMetadataRangeEncodedSize(range, &payload_size);
    }
    if (s.ok()) {
      s = AddMetadataEncodedSize(3 * sizeof(uint64_t) + sizeof(uint32_t),
                                 &payload_size);
    }
    if (!s.ok()) return s;
    s = AddMetadataFieldEncodedSize(payload_size, &encoded_size);
    if (!s.ok()) return s;
  }

  for (const auto& file : manifest.files) {
    payload_size = 0;
    s = AddMetadataStringEncodedSize(file.file_id, &payload_size);
    if (s.ok()) {
      s = AddMetadataStringEncodedSize(file.relative_path, &payload_size);
    }
    if (s.ok()) {
      s = AddMetadataEncodedSize(
          2 * sizeof(uint32_t) + 1 + 2 * sizeof(uint32_t), &payload_size);
    }
    if (s.ok()) {
      s = AddMetadataRangeEncodedSize(file.requested_range, &payload_size);
    }
    if (s.ok()) {
      s = AddMetadataStringEncodedSize(file.smallest_key, &payload_size);
    }
    if (s.ok()) {
      s = AddMetadataStringEncodedSize(file.largest_key, &payload_size);
    }
    if (s.ok()) {
      s = AddMetadataEncodedSize(3 * sizeof(uint64_t) + sizeof(uint32_t) +
                                     sizeof(uint64_t) + sizeof(uint32_t) +
                                     2 * sizeof(uint64_t),
                                 &payload_size);
    }
    if (!s.ok()) return s;
    s = AddMetadataFieldEncodedSize(payload_size, &encoded_size);
    if (!s.ok()) return s;
  }

  if (expected_encoded_size != nullptr) {
    *expected_encoded_size = encoded_size;
  }
  return Status::OK();
}

void PutByte(std::string* output, uint8_t value) {
  output->push_back(static_cast<char>(value));
}

bool GetByte(Slice* input, uint8_t* value) {
  if (input == nullptr || value == nullptr || input->empty()) {
    return false;
  }
  *value = static_cast<uint8_t>(input->data()[0]);
  input->remove_prefix(1);
  return true;
}

Status PutString(std::string* output, const std::string& value) {
  if (value.size() > kMaxStringSize) {
    return Status::InvalidArgument("backup metadata string exceeds size limit");
  }
  PutLengthPrefixedSlice(output, Slice(value));
  return Status::OK();
}

Status GetString(Slice* input, std::string* value) {
  Slice encoded;
  if (!GetLengthPrefixedSlice(input, &encoded)) {
    return Status::Corruption("truncated length-prefixed metadata string");
  }
  if (encoded.size() > kMaxStringSize) {
    return Status::Corruption("metadata string exceeds size limit");
  }
  value->assign(encoded.data(), encoded.size());
  return Status::OK();
}

Status PutRange(std::string* output, const TableBackupKeyRange& range) {
  Status s = PutString(output, range.begin);
  if (!s.ok()) return s;
  PutByte(output, range.end_is_infinite ? 1 : 0);
  return PutString(output, range.end_is_infinite ? std::string() : range.end);
}

Status GetRange(Slice* input, TableBackupKeyRange* range) {
  Status s = GetString(input, &range->begin);
  if (!s.ok()) {
    return s;
  }
  uint8_t infinite = 0;
  if (!GetByte(input, &infinite) || infinite > 1) {
    return Status::Corruption("invalid metadata range end marker");
  }
  range->end_is_infinite = infinite != 0;
  s = GetString(input, &range->end);
  if (!s.ok()) {
    return s;
  }
  if (range->end_is_infinite) {
    range->end.clear();
  }
  return Status::OK();
}

void PutStats(std::string* output, const LogicalStats& stats) {
  PutFixed64(output, stats.entries);
  PutFixed64(output, stats.key_bytes);
  PutFixed64(output, stats.value_bytes);
  PutFixed32(output, stats.crc32c);
}

Status GetStats(Slice* input, LogicalStats* stats) {
  if (!GetFixed64(input, &stats->entries) ||
      !GetFixed64(input, &stats->key_bytes) ||
      !GetFixed64(input, &stats->value_bytes) ||
      !GetFixed32(input, &stats->crc32c)) {
    return Status::Corruption("truncated logical statistics");
  }
  return Status::OK();
}

Status PutField(std::string* output, MetaTag tag, const std::string& payload) {
  if (payload.size() > std::numeric_limits<uint32_t>::max()) {
    return Status::InvalidArgument("backup metadata field exceeds size limit");
  }
  PutFixed32(output, static_cast<uint32_t>(tag));
  PutFixed32(output, static_cast<uint32_t>(payload.size()));
  output->append(payload);
  return Status::OK();
}

Status PutRangeCount(std::string* output, size_t count) {
  if (count > kMaxRanges) {
    return Status::InvalidArgument("backup range count exceeds limit");
  }
  PutFixed32(output, static_cast<uint32_t>(count));
  return Status::OK();
}

Status EncodeManifest(const BackupManifest& manifest, std::string* output) {
  if (output == nullptr) {
    return Status::InvalidArgument("metadata output is null");
  }
  output->clear();
  uint64_t expected_encoded_size = 0;
  Status s = ValidateManifestForEncoding(manifest, &expected_encoded_size);
  if (!s.ok()) return s;
  output->reserve(static_cast<size_t>(expected_encoded_size));
  output->append(kMetaMagic, kMetaMagicSize);
  PutFixed32(output, manifest.format_major);
  PutFixed32(output, manifest.format_minor);

  std::string payload;
  s = PutString(&payload, manifest.backup_id);
  if (!s.ok()) return s;
  PutFixed64(&payload, manifest.snapshot_sequence);
  PutFixed64(&payload, manifest.snapshot_csn);
  PutFixed64(&payload, manifest.xmin);
  PutByte(&payload, manifest.all_tables ? 1 : 0);
  s = PutField(output, MetaTag::kRoot, payload);
  if (!s.ok()) return s;

  for (const auto& column_family : manifest.column_families) {
    payload.clear();
    PutByte(&payload, static_cast<uint8_t>(column_family.kind));
    s = PutString(&payload, column_family.name);
    if (s.ok()) s = PutString(&payload, column_family.comparator);
    if (s.ok()) s = PutString(&payload, column_family.merge_operator);
    if (s.ok()) s = PutString(&payload, column_family.table_factory);
    if (!s.ok()) return s;
    PutFixed64(&payload, column_family.timestamp_size);
    s = PutField(output, MetaTag::kColumnFamily, payload);
    if (!s.ok()) return s;
  }

  for (const auto& table : manifest.tables) {
    payload.clear();
    PutFixed32(&payload, table.target.table.db_id);
    PutFixed32(&payload, table.target.table.table_id);
    PutByte(&payload, static_cast<uint8_t>(table.target.column_family));
    s = PutString(&payload, table.target.key_codec_id);
    if (s.ok()) s = PutString(&payload, table.target.schema_fingerprint);
    if (!s.ok()) return s;
    s = PutRangeCount(&payload, table.target.ranges.size());
    if (!s.ok()) return s;
    for (const auto& range : table.target.ranges) {
      s = PutRange(&payload, range);
      if (!s.ok()) return s;
    }
    PutStats(&payload, table.stats);
    s = PutField(output, MetaTag::kTable, payload);
    if (!s.ok()) return s;
  }

  for (const auto& file : manifest.files) {
    payload.clear();
    s = PutString(&payload, file.file_id);
    if (s.ok()) s = PutString(&payload, file.relative_path);
    if (!s.ok()) return s;
    PutFixed32(&payload, file.table.db_id);
    PutFixed32(&payload, file.table.table_id);
    PutByte(&payload, static_cast<uint8_t>(file.column_family));
    PutFixed32(&payload, file.range_ordinal);
    PutFixed32(&payload, file.part_ordinal);
    s = PutRange(&payload, file.requested_range);
    if (s.ok()) s = PutString(&payload, file.smallest_key);
    if (s.ok()) s = PutString(&payload, file.largest_key);
    if (!s.ok()) return s;
    PutStats(&payload, file.stats);
    PutFixed64(&payload, file.file_size);
    PutFixed32(&payload, file.file_crc32c);
    PutFixed64(&payload, file.sequence_number);
    PutFixed64(&payload, file.range_deletions);
    s = PutField(output, MetaTag::kFile, payload);
    if (!s.ok()) return s;
  }

  if (output->size() + sizeof(uint32_t) != expected_encoded_size) {
    output->clear();
    return Status::Corruption(
        "backup metadata encoded-size accounting mismatch");
  }
  if (output->size() > kMaxMetadataSize - sizeof(uint32_t)) {
    output->clear();
    return Status::InvalidArgument("backup metadata exceeds size limit");
  }
  PutFixed32(output, crc32c::Value(output->data(), output->size()));
  return Status::OK();
}

Status DecodeRootField(Slice input, BackupManifest* manifest) {
  Status s = GetString(&input, &manifest->backup_id);
  uint8_t all_tables = 0;
  if (!s.ok()) {
    return s;
  }
  if (!GetFixed64(&input, &manifest->snapshot_sequence) ||
      !GetFixed64(&input, &manifest->snapshot_csn) ||
      !GetFixed64(&input, &manifest->xmin) || !GetByte(&input, &all_tables) ||
      all_tables > 1 || !input.empty()) {
    return Status::Corruption("invalid backup root metadata");
  }
  manifest->all_tables = all_tables != 0;
  return Status::OK();
}

Status DecodeColumnFamilyField(Slice input, ColumnFamilyEntry* entry) {
  uint8_t kind = 0;
  if (!GetByte(&input, &kind)) {
    return Status::Corruption("truncated backup column-family kind");
  }
  if (kind != static_cast<uint8_t>(TableBackupColumnFamily::kDefault)) {
    return Status::NotSupported(
        "only default-CF backup packages are supported");
  }
  entry->kind = static_cast<TableBackupColumnFamily>(kind);
  Status s = GetString(&input, &entry->name);
  if (s.ok()) s = GetString(&input, &entry->comparator);
  if (s.ok()) s = GetString(&input, &entry->merge_operator);
  if (s.ok()) s = GetString(&input, &entry->table_factory);
  if (!s.ok()) {
    return s;
  }
  if (!GetFixed64(&input, &entry->timestamp_size) || !input.empty()) {
    return Status::Corruption("invalid backup column-family metadata");
  }
  return Status::OK();
}

Status DecodeRanges(Slice* input, std::vector<TableBackupKeyRange>* ranges,
                    uint32_t* total_ranges) {
  uint32_t count = 0;
  if (!GetFixed32(input, &count) || *total_ranges > kMaxRanges ||
      count > kMaxRanges - *total_ranges) {
    return Status::Corruption("invalid backup range count");
  }
  // Even an empty range occupies a one-byte begin length, an end marker, and
  // a one-byte end length. Reject impossible counts before resize() so a
  // truncated or malicious field cannot cause a large allocation first.
  constexpr size_t kMinEncodedRangeSize = 3;
  if (count > input->size() / kMinEncodedRangeSize) {
    return Status::Corruption("backup range count exceeds encoded field");
  }
  *total_ranges += count;
  ranges->resize(count);
  for (auto& range : *ranges) {
    Status s = GetRange(input, &range);
    if (!s.ok()) {
      return s;
    }
  }
  return Status::OK();
}

Status DecodeTableFieldV2(Slice input, TableEntry* entry,
                          uint32_t* total_ranges) {
  uint8_t column_family = 0;
  if (!GetFixed32(&input, &entry->target.table.db_id) ||
      !GetFixed32(&input, &entry->target.table.table_id) ||
      !GetByte(&input, &column_family) ||
      column_family > static_cast<uint8_t>(TableBackupColumnFamily::kDefault)) {
    return Status::Corruption("truncated backup table identity");
  }
  entry->target.column_family =
      static_cast<TableBackupColumnFamily>(column_family);
  Status s = GetString(&input, &entry->target.key_codec_id);
  if (s.ok()) s = GetString(&input, &entry->target.schema_fingerprint);
  if (s.ok()) {
    s = DecodeRanges(&input, &entry->target.ranges, total_ranges);
  }
  if (s.ok()) s = GetStats(&input, &entry->stats);
  if (!s.ok()) {
    return s;
  }
  if (!input.empty()) {
    return Status::Corruption("backup table metadata has trailing bytes");
  }
  return Status::OK();
}

Status DecodeFileField(Slice input, FileEntry* entry) {
  Status s = GetString(&input, &entry->file_id);
  if (s.ok()) s = GetString(&input, &entry->relative_path);
  if (!s.ok()) {
    return s;
  }
  uint8_t column_family = 0;
  if (!GetFixed32(&input, &entry->table.db_id) ||
      !GetFixed32(&input, &entry->table.table_id) ||
      !GetByte(&input, &column_family) ||
      column_family > static_cast<uint8_t>(TableBackupColumnFamily::kDefault) ||
      !GetFixed32(&input, &entry->range_ordinal) ||
      !GetFixed32(&input, &entry->part_ordinal)) {
    return Status::Corruption("invalid backup file identity");
  }
  entry->column_family = static_cast<TableBackupColumnFamily>(column_family);
  s = GetRange(&input, &entry->requested_range);
  if (s.ok()) s = GetString(&input, &entry->smallest_key);
  if (s.ok()) s = GetString(&input, &entry->largest_key);
  if (s.ok()) s = GetStats(&input, &entry->stats);
  if (!s.ok()) {
    return s;
  }
  if (!GetFixed64(&input, &entry->file_size) ||
      !GetFixed32(&input, &entry->file_crc32c) ||
      !GetFixed64(&input, &entry->sequence_number) ||
      !GetFixed64(&input, &entry->range_deletions) || !input.empty()) {
    return Status::Corruption("invalid backup file metadata");
  }
  return Status::OK();
}

Status DecodeManifest(const std::string& encoded, BackupManifest* manifest) {
  if (manifest == nullptr) {
    return Status::InvalidArgument("manifest output is null");
  }
  *manifest = BackupManifest();
  if (encoded.size() < kMetaMagicSize + 3 * sizeof(uint32_t) ||
      encoded.size() > kMaxMetadataSize) {
    return Status::Corruption("backup metadata size is invalid");
  }
  if (memcmp(encoded.data(), kMetaMagic, kMetaMagicSize) != 0) {
    return Status::Corruption("backup metadata magic mismatch");
  }
  const uint32_t expected_crc =
      DecodeFixed32(encoded.data() + encoded.size() - sizeof(uint32_t));
  const uint32_t actual_crc =
      crc32c::Value(encoded.data(), encoded.size() - sizeof(uint32_t));
  if (expected_crc != actual_crc) {
    return Status::Corruption("backup metadata CRC32C mismatch");
  }

  Slice input(encoded.data() + kMetaMagicSize,
              encoded.size() - kMetaMagicSize - sizeof(uint32_t));
  uint32_t major = 0;
  uint32_t minor = 0;
  if (!GetFixed32(&input, &major) || !GetFixed32(&input, &minor)) {
    return Status::Corruption("truncated backup metadata version");
  }
  if (major != kMetaMajorVersion) {
    return Status::NotSupported("unsupported backup metadata major version");
  }
  manifest->format_major = major;
  manifest->format_minor = minor;

  bool saw_root = false;
  uint32_t total_ranges = 0;
  while (!input.empty()) {
    uint32_t raw_tag = 0;
    uint32_t length = 0;
    if (!GetFixed32(&input, &raw_tag) || !GetFixed32(&input, &length) ||
        length > input.size()) {
      return Status::Corruption("truncated backup metadata TLV");
    }
    Slice field(input.data(), length);
    input.remove_prefix(length);
    Status s;
    switch (static_cast<MetaTag>(raw_tag)) {
      case MetaTag::kRoot:
        if (saw_root) {
          return Status::Corruption("duplicate backup root metadata");
        }
        saw_root = true;
        s = DecodeRootField(field, manifest);
        break;
      case MetaTag::kColumnFamily: {
        if (manifest->column_families.size() >= 1) {
          return Status::NotSupported(
              "multi-CF backup packages are not supported");
        }
        ColumnFamilyEntry entry;
        s = DecodeColumnFamilyField(field, &entry);
        if (s.ok()) manifest->column_families.emplace_back(std::move(entry));
        break;
      }
      case MetaTag::kTable: {
        if (manifest->tables.size() >= kMaxTargets) {
          return Status::Corruption("too many tables in backup metadata");
        }
        TableEntry entry;
        s = DecodeTableFieldV2(field, &entry, &total_ranges);
        if (s.ok()) manifest->tables.emplace_back(std::move(entry));
        break;
      }
      case MetaTag::kFile: {
        if (manifest->files.size() >= kMaxFiles) {
          return Status::Corruption("too many files in backup metadata");
        }
        FileEntry entry;
        s = DecodeFileField(field, &entry);
        if (s.ok()) manifest->files.emplace_back(std::move(entry));
        break;
      }
      default:
        // Unknown tags are length-delimited and therefore safely skipped.
        s = Status::OK();
        break;
    }
    if (!s.ok()) {
      return s;
    }
  }
  const bool valid_cf_count = manifest->column_families.size() == 1;
  if (!saw_root || !valid_cf_count) {
    return Status::Corruption(
        "backup metadata is missing root or column-family descriptors");
  }

  bool has_default = false;
  for (const auto& column_family : manifest->column_families) {
    bool* present = &has_default;
    if (*present) {
      return Status::Corruption(
          "duplicate column-family descriptor in backup metadata");
    }
    *present = true;
  }

  std::set<TableBackupTargetIdentity> target_ids;
  std::set<TableBackupTableIdentity> table_ids;
  for (const auto& table : manifest->tables) {
    if (table.target.ranges.empty()) {
      return Status::Corruption(
          "backup table has no selected column-family target");
    }
    if (table.target.column_family != TableBackupColumnFamily::kDefault ||
        !has_default) {
      return Status::Corruption(
          "backup table target has no column-family descriptor");
    }
    if (!target_ids.insert(
            {table.target.column_family, table.target.table}).second) {
      return Status::Corruption("duplicate target in backup metadata");
    }
    table_ids.insert(table.target.table);
    if (table_ids.size() > kMaxTables) {
      return Status::Corruption("too many logical tables in backup metadata");
    }
  }
  std::unordered_set<std::string> file_ids;
  std::unordered_set<std::string> file_paths;
  for (const auto& file : manifest->files) {
    if (target_ids.count({file.column_family, file.table}) == 0) {
      return Status::Corruption("backup file references an unknown target");
    }
    if (!file_ids.insert(file.file_id).second ||
        !file_paths.insert(file.relative_path).second) {
      return Status::Corruption("duplicate backup file id or path");
    }
    if (file.sequence_number != 0 || file.range_deletions != 0 ||
        file.stats.entries == 0) {
      return Status::Corruption("backup SST invariants are invalid");
    }
  }
  return Status::OK();
}

std::string JoinPath(const std::string& directory, const std::string& child) {
  if (directory.empty() || directory.back() == '/') {
    return directory + child;
  }
  return directory + "/" + child;
}

std::string TrimTrailingSlashes(std::string path) {
  while (path.size() > 1 && path.back() == '/') {
    path.pop_back();
  }
  return path;
}

std::string ParentDirectory(const std::string& path) {
  const size_t slash = path.find_last_of('/');
  if (slash == std::string::npos) {
    return ".";
  }
  if (slash == 0) {
    return "/";
  }
  return path.substr(0, slash);
}

bool IsSafeBackupId(const std::string& backup_id) {
  if (backup_id.empty() || backup_id == "." || backup_id == "..") {
    return false;
  }
  constexpr char kStagingSuffix[] = ".inprogress";
  if (backup_id.size() >= sizeof(kStagingSuffix) - 1 &&
      backup_id.compare(backup_id.size() - (sizeof(kStagingSuffix) - 1),
                        sizeof(kStagingSuffix) - 1, kStagingSuffix) == 0) {
    return false;
  }
  for (unsigned char c : backup_id) {
    if (!(std::isalnum(c) || c == '-' || c == '_' || c == '.')) {
      return false;
    }
  }
  return true;
}

bool IsSafeRelativePath(const std::string& path) {
  if (path.empty() || path.front() == '/' ||
      path.find('\0') != std::string::npos ||
      path.find('\\') != std::string::npos) {
    return false;
  }
  size_t begin = 0;
  while (begin <= path.size()) {
    const size_t end = path.find('/', begin);
    const std::string component = path.substr(
        begin, end == std::string::npos ? std::string::npos : end - begin);
    if (component.empty() || component == "." || component == "..") {
      return false;
    }
    if (end == std::string::npos) {
      break;
    }
    begin = end + 1;
  }
  return true;
}

const char* ColumnFamilyName(TableBackupColumnFamily /*column_family*/) {
  return kDefaultColumnFamilyName.c_str();
}

std::string TableDirectoryName(const TableBackupTableIdentity& table) {
  char buffer[64];
  std::snprintf(buffer, sizeof(buffer), "db-%08" PRIx32 "-table-%08" PRIx32,
                table.db_id, table.table_id);
  return buffer;
}

std::string FileBaseName(uint32_t range_ordinal, uint32_t part_ordinal) {
  char buffer[80];
  std::snprintf(buffer, sizeof(buffer),
                "range-%08" PRIu32 "-part-%08" PRIu32 ".sst", range_ordinal,
                part_ordinal);
  return buffer;
}

std::string FileId(const TableBackupTableIdentity& table,
                   TableBackupColumnFamily column_family,
                   uint32_t range_ordinal, uint32_t part_ordinal) {
  char buffer[160];
  std::snprintf(buffer, sizeof(buffer),
                "db-%08" PRIx32 "-table-%08" PRIx32 "-cf-%u-range-%08" PRIu32
                "-part-%08" PRIu32,
                table.db_id, table.table_id,
                static_cast<unsigned>(column_family), range_ordinal,
                part_ordinal);
  return buffer;
}

Status CreateDirectory(Env* env, const std::string& path) {
  Status s = env->FileExists(path);
  if (s.ok()) {
    return Status::InvalidArgument("directory already exists: " + path);
  }
  if (!s.IsNotFound()) {
    return s;
  }
  return env->CreateDir(path);
}

Status FsyncDirectory(DB* db, const std::string& path) {
  std::unique_ptr<FSDirectory> directory;
  IOStatus io_status =
      db->GetFileSystem()->NewDirectory(path, IOOptions(), &directory, nullptr);
  if (!io_status.ok()) {
    return io_status;
  }
  if (directory == nullptr) {
    return Status::IOError("filesystem returned a null directory for " + path);
  }
  return directory->Fsync(IOOptions(), nullptr);
}

Status FsyncBackupDirectory(Env* env, const std::string& path) {
  std::unique_ptr<FSDirectory> directory;
  IOStatus s = env->GetFileSystem()->NewDirectory(path, IOOptions(), &directory,
                                                  nullptr);
  if (!s.ok()) return s;
  if (!directory) return Status::IOError("cannot open backup directory: " + path);
  return directory->Fsync(IOOptions(), nullptr);
}

Status ComputeFileCRC32C(Env* env, const std::string& path, uint64_t* size,
                         uint32_t* checksum) {
  if (size == nullptr || checksum == nullptr) {
    return Status::InvalidArgument("file checksum output is null");
  }
  *size = 0;
  *checksum = 0;
  std::unique_ptr<SequentialFile> file;
  Status s = env->NewSequentialFile(path, &file, EnvOptions());
  if (!s.ok()) {
    return s;
  }
  std::array<char, 64 * 1024> scratch;
  while (true) {
    Slice chunk;
    s = file->Read(scratch.size(), &chunk, scratch.data());
    if (!s.ok()) {
      return s;
    }
    *checksum = crc32c::Extend(*checksum, chunk.data(), chunk.size());
    *size += chunk.size();
    if (chunk.size() < scratch.size()) {
      break;
    }
  }
  return Status::OK();
}

Status NormalizeRanges(const Comparator* comparator,
                       std::vector<TableBackupKeyRange>* ranges) {
  if (comparator == nullptr || ranges == nullptr) {
    return Status::InvalidArgument("range comparator or output is null");
  }
  for (const auto& range : *ranges) {
    if (!range.end_is_infinite &&
        comparator->Compare(Slice(range.begin), Slice(range.end)) >= 0) {
      return Status::InvalidArgument("table backup range is empty or reversed");
    }
  }
  std::sort(ranges->begin(), ranges->end(),
            [comparator](const TableBackupKeyRange& lhs,
                         const TableBackupKeyRange& rhs) {
              return comparator->Compare(Slice(lhs.begin), Slice(rhs.begin)) <
                     0;
            });

  std::vector<TableBackupKeyRange> normalized;
  for (const auto& range : *ranges) {
    if (normalized.empty()) {
      normalized.push_back(range);
      continue;
    }
    TableBackupKeyRange& previous = normalized.back();
    const bool overlaps_or_adjacent =
        previous.end_is_infinite ||
        comparator->Compare(Slice(previous.end), Slice(range.begin)) >= 0;
    if (!overlaps_or_adjacent) {
      normalized.push_back(range);
      continue;
    }
    if (previous.end_is_infinite) {
      continue;
    }
    if (range.end_is_infinite) {
      previous.end.clear();
      previous.end_is_infinite = true;
    } else if (comparator->Compare(Slice(previous.end), Slice(range.end)) < 0) {
      previous.end = range.end;
    }
  }
  ranges->swap(normalized);
  return Status::OK();
}

struct OwnedRange {
  TableBackupTableIdentity table;
  const TableBackupKeyRange* range = nullptr;
};

struct TableCfKey {
  TableBackupTableIdentity table;
  TableBackupColumnFamily column_family;

  bool operator<(const TableCfKey& other) const {
    return table < other.table ||
           (!(other.table < table) &&
            static_cast<uint8_t>(column_family) <
                static_cast<uint8_t>(other.column_family));
  }
};

Status CheckCrossTableOverlap(const Comparator* comparator,
                              const std::vector<ResolvedTableBackupTarget>&
                                  targets,
                              TableBackupColumnFamily column_family) {
  std::vector<OwnedRange> ranges;
  for (const auto& target : targets) {
    if (target.column_family != column_family) continue;
    for (const auto& range : target.ranges) {
      ranges.push_back({target.table, &range});
    }
  }
  std::sort(ranges.begin(), ranges.end(),
            [comparator](const OwnedRange& lhs, const OwnedRange& rhs) {
              return comparator->Compare(Slice(lhs.range->begin),
                                         Slice(rhs.range->begin)) < 0;
            });
  for (size_t i = 1; i < ranges.size(); ++i) {
    const OwnedRange& previous = ranges[i - 1];
    const OwnedRange& current = ranges[i];
    if (previous.range->end_is_infinite ||
        comparator->Compare(Slice(previous.range->end),
                            Slice(current.range->begin)) > 0) {
      return Status::InvalidArgument(
          "table backup ranges overlap across table identities");
    }
  }
  return Status::OK();
}

bool IsCanonicalSingleRange(const std::vector<TableBackupKeyRange>& ranges,
                            const TableBackupKeyRange& canonical) {
  return ranges.size() == 1 && ranges[0].begin == canonical.begin &&
         ranges[0].end_is_infinite == canonical.end_is_infinite &&
         (canonical.end_is_infinite || ranges[0].end == canonical.end);
}

Status NormalizeTargets(DB* db, ColumnFamilyHandle* default_cf,
                        const std::vector<ResolvedTableBackupTarget>& input,
                        std::vector<ResolvedTableBackupTarget>* output) {
  if (input.empty()) {
    return Status::InvalidArgument("table backup requires at least one target");
  }
  if (input.size() > kMaxTargets) {
    return Status::InvalidArgument("table backup target count exceeds limit");
  }
  size_t total_ranges = 0;
  for (const auto& target : input) {
    if (static_cast<uint8_t>(target.column_family) >
        static_cast<uint8_t>(TableBackupColumnFamily::kDefault)) {
      return Status::InvalidArgument("invalid table backup column family");
    }
    if (target.ranges.empty()) {
      return Status::InvalidArgument(
          "selected table backup target has no complete key range");
    }
    if (target.key_codec_id.size() > kMaxStringSize ||
        target.schema_fingerprint.size() > kMaxStringSize) {
      return Status::InvalidArgument(
          "table backup codec or schema string exceeds size limit");
    }
    if (target.ranges.size() >
        static_cast<size_t>(kMaxRanges) - total_ranges) {
      return Status::InvalidArgument("table backup range count exceeds limit");
    }
    total_ranges += target.ranges.size();
    for (const auto& range : target.ranges) {
      if (range.begin.size() > kMaxStringSize ||
          (!range.end_is_infinite && range.end.size() > kMaxStringSize)) {
        return Status::InvalidArgument(
            "table backup range key exceeds size limit");
      }
    }
  }
  *output = input;
  std::sort(output->begin(), output->end(),
            [](const ResolvedTableBackupTarget& lhs,
               const ResolvedTableBackupTarget& rhs) {
              return TableBackupTargetIdentity{lhs.column_family, lhs.table} <
                     TableBackupTargetIdentity{rhs.column_family, rhs.table};
            });
  for (size_t i = 1; i < output->size(); ++i) {
    if ((*output)[i - 1].table == (*output)[i].table &&
        (*output)[i - 1].column_family == (*output)[i].column_family) {
      return Status::InvalidArgument(
          "duplicate table and column-family backup target");
    }
  }
  std::set<TableBackupTableIdentity> logical_tables;
  for (const auto& target : *output) {
    logical_tables.insert(target.table);
    if (logical_tables.size() > kMaxTables) {
      return Status::InvalidArgument("table backup table count exceeds limit");
    }
  }

  const Comparator* default_comparator = db->GetOptions(default_cf).comparator;
  for (auto& target : *output) {
    const Comparator* comparator = default_comparator;
    const bool built_in_prefix_codec =
        target.key_codec_id == kCUDescKeyLayoutTableBackupCodecId;
    if (built_in_prefix_codec &&
        std::string(comparator->Name()) != BytewiseComparator()->Name()) {
      return Status::NotSupported(
          "the built-in table codec requires bytewise comparator "
          "order");
    }
    Status s = NormalizeRanges(comparator, &target.ranges);
    if (!s.ok()) return s;
    const TableBackupKeyRange canonical_range =
        MakeDefaultTableBackupRange(target.table.db_id, target.table.table_id);

    if (target.column_family == TableBackupColumnFamily::kDefault &&
        built_in_prefix_codec &&
        !IsCanonicalSingleRange(target.ranges, canonical_range)) {
      return Status::InvalidArgument(
          "the built-in default table codec requires its complete canonical "
          "key range");
    }
  }
  return CheckCrossTableOverlap(default_comparator, *output,
                                TableBackupColumnFamily::kDefault);
}

std::vector<ResolvedTableBackupTarget> ExpandLegacySpecs(
    const std::vector<ResolvedTableBackupSpec>& specs) {
  std::vector<ResolvedTableBackupTarget> targets;
  targets.reserve(specs.size());
  for (const auto& spec : specs) {
    if (!spec.default_ranges.empty()) {
      targets.push_back({TableBackupColumnFamily::kDefault, spec.table,
                         spec.key_codec_id, spec.schema_fingerprint,
                         spec.default_ranges});
    }
  }
  return targets;
}

class BackupPropertiesCollector : public TablePropertiesCollector {
 public:
  explicit BackupPropertiesCollector(UserCollectedProperties properties)
      : properties_(std::move(properties)) {}

  Status AddUserKey(const Slice&, const Slice&, EntryType, SequenceNumber,
                    uint64_t) override {
    return Status::OK();
  }

  Status Finish(UserCollectedProperties* properties) override {
    properties->insert(properties_.begin(), properties_.end());
    return Status::OK();
  }

  const char* Name() const override { return "TableBackupProperties"; }

  UserCollectedProperties GetReadableProperties() const override {
    return properties_;
  }

 private:
  UserCollectedProperties properties_;
};

class BackupPropertiesCollectorFactory
    : public TablePropertiesCollectorFactory {
 public:
  explicit BackupPropertiesCollectorFactory(UserCollectedProperties properties)
      : properties_(std::move(properties)) {}

  TablePropertiesCollector* CreateTablePropertiesCollector(
      TablePropertiesCollectorFactory::Context) override {
    return new BackupPropertiesCollector(properties_);
  }

  const char* Name() const override {
    return "TableBackupPropertiesCollectorFactory";
  }

 private:
  UserCollectedProperties properties_;
};

ColumnFamilyEntry MakeColumnFamilyEntry(DB* db, ColumnFamilyHandle* handle,
                                        TableBackupColumnFamily kind) {
  const Options options = db->GetOptions(handle);
  ColumnFamilyEntry entry;
  entry.kind = kind;
  entry.name = handle->GetName();
  entry.comparator = options.comparator == nullptr ? std::string()
                                                   : options.comparator->Name();
  entry.merge_operator = options.merge_operator == nullptr
                             ? std::string()
                             : options.merge_operator->Name();
  entry.table_factory = options.table_factory == nullptr
                            ? std::string()
                            : options.table_factory->Name();
  entry.timestamp_size =
      options.comparator == nullptr ? 0 : options.comparator->timestamp_size();
  return entry;
}

Status ValidateColumnFamilyHandles(ColumnFamilyHandle* default_cf) {
  if (default_cf == nullptr ||
      default_cf->GetName() != kDefaultColumnFamilyName) {
    return Status::InvalidArgument(
        "table backup/restore requires the default CF");
  }
  return Status::OK();
}

Status GetPlainIteratorValue(const Iterator& iterator, Slice* value) {
  if (value == nullptr) {
    return Status::InvalidArgument("backup value output is null");
  }
  const WideColumns& columns = iterator.columns();
  if (columns.size() != 1 || columns.front().name() != kDefaultWideColumnName) {
    return Status::NotSupported(
        "wide-column entities are not supported by table backup");
  }
  *value = columns.front().value();
  return Status::OK();
}

class DBSnapshotTableBackupReadView : public TableBackupReadView {
 public:
  DBSnapshotTableBackupReadView(DB* db, ReadOptions read_options,
                                const Snapshot* snapshot)
      : db_(db),
        read_options_(std::move(read_options)),
        snapshot_(snapshot),
        snapshot_sequence_(snapshot->GetSequenceNumber()) {}

  ~DBSnapshotTableBackupReadView() override {
    if (snapshot_ != nullptr) {
      db_->ReleaseSnapshot(snapshot_);
    }
  }

  SequenceNumber snapshot_sequence() const override {
    return snapshot_sequence_;
  }
  CommitSequenceNumber snapshot_csn() const override {
    return read_options_.snapshot_csn;
  }
  Xid xmin() const override { return read_options_.xmin; }

  Status NewIterator(ColumnFamilyHandle* column_family,
                     const ReadOptions& read_options,
                     std::unique_ptr<Iterator>* iterator) override {
    if (iterator == nullptr) {
      return Status::InvalidArgument("iterator output is null");
    }
    ReadOptions options = read_options;
    options.snapshot = snapshot_;
    iterator->reset(db_->NewIterator(options, column_family));
    if (*iterator == nullptr) {
      return Status::NotSupported("DB returned a null backup iterator");
    }
    return Status::OK();
  }

  Status GetPlainValue(const Iterator& iterator, Slice* value) const override {
    return GetPlainIteratorValue(iterator, value);
  }

  Status Revalidate() const override {
    return snapshot_ == nullptr
               ? Status::Aborted("backup snapshot has been released")
               : Status::OK();
  }

 private:
  DB* db_;
  ReadOptions read_options_;
  const Snapshot* snapshot_;
  SequenceNumber snapshot_sequence_;
};

class GaussdbTableBackupReadView : public TableBackupReadView {
 public:
  GaussdbTableBackupReadView(TransactionDB* db, Transaction* transaction,
                             ReadOptions read_options,
                             SequenceNumber snapshot_sequence)
      : db_(db),
        transaction_(transaction),
        read_options_(std::move(read_options)),
        snapshot_sequence_(snapshot_sequence) {}

  SequenceNumber snapshot_sequence() const override {
    return snapshot_sequence_;
  }
  CommitSequenceNumber snapshot_csn() const override {
    return read_options_.snapshot_csn;
  }
  Xid xmin() const override { return read_options_.xmin; }

  Status NewIterator(ColumnFamilyHandle* column_family,
                     const ReadOptions& read_options,
                     std::unique_ptr<Iterator>* iterator) override {
    if (iterator == nullptr) {
      return Status::InvalidArgument("iterator output is null");
    }
    ReadOptions options = read_options;
    options.snapshot_csn = read_options_.snapshot_csn;
    options.xmin = read_options_.xmin;
    Iterator* raw_iterator = nullptr;
    Status s = transaction_->NewTableBackupIterator(
        db_, options, column_family, snapshot_sequence_, &raw_iterator);
    iterator->reset(raw_iterator);
    if (s.ok() && raw_iterator == nullptr) {
      return Status::NotSupported(
          "transaction returned a null table backup iterator");
    }
    return s;
  }

  Status GetPlainValue(const Iterator& iterator, Slice* value) const override {
    return GetPlainIteratorValue(iterator, value);
  }

  Status Revalidate() const override {
    SequenceNumber actual_snapshot = 0;
    Status s = transaction_->ValidateTableBackupReadView(
        db_, read_options_, snapshot_sequence_, &actual_snapshot);
    if (!s.ok()) return s;
    return actual_snapshot == snapshot_sequence_
               ? Status::OK()
               : Status::Aborted("transaction backup snapshot changed");
  }

 private:
  TransactionDB* db_;
  Transaction* transaction_;
  ReadOptions read_options_;
  SequenceNumber snapshot_sequence_;
};

class GaussdbBackupProtectionLease {
 public:
  explicit GaussdbBackupProtectionLease(GaussdbTxnDB* db)
      : db_(db), root_(static_cast_with_check<DBImpl>(db->GetRootDB())) {}

  Status Acquire(const GaussdbTableBackupProviderOptions& options) {
    if (options.protection ==
        GaussdbTableBackupProtection::kLocalConservative) {
      Status s =
          db_->PausePublicationsForBackup(options.publication_drain_timeout_ms);
      if (!s.ok()) return s;
      publications_paused_ = true;
    }
    db_->PinCsnLogForTableBackup();
    csnlog_pinned_ = true;
    if (publications_paused_) {
      Status s = root_->PauseBackgroundWork();
      if (!s.ok()) return s;
      background_paused_ = true;
    }
    return Status::OK();
  }

  ~GaussdbBackupProtectionLease() {
    if (background_paused_)
      root_->ContinueBackgroundWork().PermitUncheckedError();
    if (csnlog_pinned_) db_->UnpinCsnLogForTableBackup();
    if (publications_paused_) db_->ResumePublicationsAfterBackup();
  }

 private:
  GaussdbTxnDB* db_;
  DBImpl* root_;
  bool publications_paused_ = false;
  bool background_paused_ = false;
  bool csnlog_pinned_ = false;
};

class GuardedGaussdbBackupContext final : public TableBackupRuntimeContext {
 public:
  GuardedGaussdbBackupContext(
      GaussdbTxnDB* db, bool local,
      std::unique_ptr<GaussdbBackupProtectionLease> protection,
      std::unique_ptr<GaussdbTableBackupSourceLease> source,
      std::unique_ptr<Transaction> txn,
      std::unique_ptr<TableBackupReadView> view)
      : db_(db),
        local_(local),
        protection_(std::move(protection)),
        source_(std::move(source)),
        txn_(std::move(txn)),
        view_(std::move(view)),
        targets_(source_->targets) {}

  SequenceNumber snapshot_sequence() const override {
    return view_->snapshot_sequence();
  }
  CommitSequenceNumber snapshot_csn() const override {
    return view_->snapshot_csn();
  }
  Xid xmin() const override { return view_->xmin(); }
  const std::vector<DefaultTableBackupTarget>& resolved_targets()
      const override {
    return targets_;
  }

  Status NewIterator(ColumnFamilyHandle* cf, const ReadOptions& options,
                     std::unique_ptr<Iterator>* iter) override {
    if (!local_) return view_->NewIterator(cf, options, iter);
    if (iter == nullptr)
      return Status::InvalidArgument("iterator output is null");
    ReadOptions ro = options;
    ro.snapshot_csn = snapshot_csn();
    ro.xmin = xmin();
    iter->reset(db_->NewBackupIterator(
        ro, cf, static_cast_with_check<GaussdbTxn>(txn_.get()),
        snapshot_sequence(), /*reject_unresolved=*/true));
    return Status::OK();
  }
  Status GetPlainValue(const Iterator& iter, Slice* value) const override {
    return view_->GetPlainValue(iter, value);
  }
  Status Revalidate() const override {
    Status s = source_->Revalidate();
    if (!s.ok()) return s;
    if (source_->read_options.snapshot_csn != snapshot_csn() ||
        source_->read_options.xmin != xmin()) {
      return Status::Aborted("source lease changed backup C/xmin");
    }
    if (local_) {
      return db_->ValidateBackupReadView(
          source_->read_options, static_cast_with_check<GaussdbTxn>(txn_.get()),
          snapshot_sequence(), /*local_history_pinned=*/true);
    }
    return view_->Revalidate();
  }

 private:
  GaussdbTxnDB* db_;
  bool local_;
  // Reverse destruction: iterator adapter, transaction/snapshot, upstream
  // lease, then local pins/publication admission. DB is borrowed throughout.
  std::unique_ptr<GaussdbBackupProtectionLease> protection_;
  std::unique_ptr<GaussdbTableBackupSourceLease> source_;
  std::unique_ptr<Transaction> txn_;
  std::unique_ptr<TableBackupReadView> view_;
  std::vector<DefaultTableBackupTarget> targets_;
};

class GuardedGaussdbBackupProvider final : public TableBackupContextProvider {
 public:
  GuardedGaussdbBackupProvider(GaussdbTxnDB* db,
                               GaussdbTableBackupProviderOptions options)
      : db_(db), options_(std::move(options)) {}

  Status Acquire(const DefaultTableBackupRuntimeRequest& request,
                 std::unique_ptr<TableBackupRuntimeContext>* context) override {
    if (context == nullptr)
      return Status::InvalidArgument("context output is null");
    context->reset();
    auto protection = std::make_unique<GaussdbBackupProtectionLease>(db_);
    Status s = protection->Acquire(options_);
    if (!s.ok()) return s;

    std::unique_ptr<GaussdbTableBackupSourceLease> source;
    s = options_.acquire_source(request, &source);
    if (!s.ok()) return s;
    if (!source) return Status::InvalidArgument("source lease is null");
    const ReadOptions ro = source->read_options;
    if (ro.snapshot != nullptr || ro.snapshot_csn < COMMITSEQNO_FIRST_NORMAL ||
        ro.snapshot_csn > MAX_COMMITSEQNO || !CSNIsCommitted(ro.snapshot_csn) ||
        ro.xmin == kInvalidXid) {
      return Status::InvalidArgument(
          "source must supply valid C/xmin, not a prebuilt RocksDB snapshot");
    }
    s = source->Revalidate();
    if (!s.ok()) return s;

    std::unique_ptr<Transaction> txn(
        db_->BeginTransaction(WriteOptions(), TransactionOptions(), nullptr));
    if (!txn) return Status::NotSupported("cannot create backup transaction");
    txn->SetSnapshot();
    s = txn->SetCsnForValidation(ro.snapshot_csn);
    if (!s.ok()) return s;
    std::unique_ptr<TableBackupReadView> view;
    s = NewGaussdbTableBackupReadView(db_, txn.get(), ro, &view);
    if (!s.ok()) return s;
    s = source->SnapshotAcquired(view->snapshot_sequence());
    if (!s.ok()) return s;
    auto acquired = std::make_unique<GuardedGaussdbBackupContext>(
        db_,
        options_.protection == GaussdbTableBackupProtection::kLocalConservative,
        std::move(protection), std::move(source), std::move(txn),
        std::move(view));
    s = acquired->Revalidate();
    if (!s.ok()) return s;
    *context = std::move(acquired);
    return Status::OK();
  }

 private:
  GaussdbTxnDB* db_;
  GaussdbTableBackupProviderOptions options_;
};

Options MakeWriterOptions(DB* db, ColumnFamilyHandle* column_family,
                          TableBackupColumnFamily kind,
                          const BackupManifest& manifest,
                          const FileEntry& file) {
  Options options = db->GetOptions(column_family);
  options.table_properties_collector_factories.clear();

  UserCollectedProperties properties;
  properties[kPropertyFormatVersion] =
      std::to_string(manifest.format_major) + "." +
      std::to_string(manifest.format_minor);
  properties[kPropertyBackupId] = manifest.backup_id;
  properties[kPropertyFileId] = file.file_id;
  properties[kPropertyDbId] = std::to_string(file.table.db_id);
  properties[kPropertyTableId] = std::to_string(file.table.table_id);
  properties[kPropertyColumnFamily] = ColumnFamilyName(kind);
  options.table_properties_collector_factories.emplace_back(
      std::make_shared<BackupPropertiesCollectorFactory>(
          std::move(properties)));
  return options;
}

struct ActiveSst {
  std::unique_ptr<SstFileWriter> writer;
  std::string absolute_path;
  FileEntry file;
};

Status FinishActiveSst(Env* env, ActiveSst* active, BackupManifest* manifest) {
  if (active->writer == nullptr) {
    return Status::OK();
  }
  ExternalSstFileInfo info;
  Status s = active->writer->Finish(&info);
  if (!s.ok()) {
    return s;
  }
  if (info.num_entries != active->file.stats.entries ||
      info.num_range_del_entries != 0 || info.sequence_number != 0) {
    return Status::Corruption(
        "SstFileWriter returned inconsistent backup file information");
  }
  if (info.smallest_key.size() > kMaxStringSize ||
      info.largest_key.size() > kMaxStringSize) {
    return Status::InvalidArgument(
        "backup SST bound exceeds metadata string size limit");
  }
  active->file.smallest_key = info.smallest_key;
  active->file.largest_key = info.largest_key;
  active->file.sequence_number = info.sequence_number;
  active->file.range_deletions = info.num_range_del_entries;
  uint64_t actual_size = 0;
  s = ComputeFileCRC32C(env, active->absolute_path, &actual_size,
                        &active->file.file_crc32c);
  if (!s.ok()) {
    return s;
  }
  if (actual_size != info.file_size) {
    return Status::Corruption("backup SST size changed after Finish");
  }
  active->file.file_size = actual_size;
  if (manifest->files.size() >= kMaxFiles) {
    return Status::InvalidArgument("backup SST file count exceeds limit");
  }
  manifest->files.emplace_back(std::move(active->file));
  active->writer.reset();
  active->absolute_path.clear();
  return Status::OK();
}

Status OpenActiveSst(DB* db, ColumnFamilyHandle* column_family,
                     TableBackupColumnFamily kind,
                     const std::string& staging_dir,
                     const std::string& table_relative_dir,
                     const TableBackupTableIdentity& table,
                     const TableBackupKeyRange& range, uint32_t range_ordinal,
                     uint32_t part_ordinal, const BackupManifest& manifest,
                     ActiveSst* active) {
  if (manifest.files.size() >= kMaxFiles) {
    return Status::InvalidArgument("backup SST file count exceeds limit");
  }
  active->file = FileEntry();
  active->file.table = table;
  active->file.column_family = kind;
  active->file.range_ordinal = range_ordinal;
  active->file.part_ordinal = part_ordinal;
  active->file.requested_range = range;
  active->file.file_id = FileId(table, kind, range_ordinal, part_ordinal);
  active->file.relative_path =
      JoinPath(table_relative_dir, FileBaseName(range_ordinal, part_ordinal));
  active->absolute_path = JoinPath(staging_dir, active->file.relative_path);

  Options writer_options =
      MakeWriterOptions(db, column_family, kind, manifest, active->file);
  active->writer = std::make_unique<SstFileWriter>(
      EnvOptions(db->GetDBOptions()), writer_options,
      static_cast<ColumnFamilyHandle*>(
          nullptr) /* unknown destination column-family id */);
  Status s = active->writer->Open(active->absolute_path);
  if (!s.ok()) {
    active->writer.reset();
  }
  return s;
}

Status ValidateScannedKey(const TableBackupOptions& options,
                          const ResolvedTableBackupTarget& target,
                          const Slice& key) {
  if (target.column_family == TableBackupColumnFamily::kDefault &&
      target.key_codec_id == kCUDescKeyLayoutTableBackupCodecId &&
      !CUDescKeyBelongsToTable(key, target.table)) {
    return Status::Corruption(
        "default range returned a key invalid for the CUDesc codec");
  }

  if (options.validate_key) {
    return options.validate_key(target.table, target.column_family, key);
  }
  return Status::OK();
}

Status ScanRangeToSsts(DB* db, ColumnFamilyHandle* column_family,
                       TableBackupColumnFamily kind,
                       TableBackupReadView* read_view,
                       const TableBackupOptions& options,
                       const std::string& staging_dir,
                       const std::string& table_relative_dir,
                       const ResolvedTableBackupTarget& target,
                       uint32_t range_ordinal, const TableBackupKeyRange& range,
                       LogicalStats* table_stats, BackupManifest* manifest) {
  const Options column_family_options = db->GetOptions(column_family);
  const Comparator* comparator = column_family_options.comparator;
  Slice lower_bound(range.begin);
  Slice upper_bound(range.end);
  ReadOptions read_options;
  read_options.fill_cache = false;
  read_options.verify_checksums = true;
  read_options.total_order_seek = true;
  read_options.readahead_size = options.readahead_size;
  read_options.iterate_lower_bound = &lower_bound;
  read_options.iterate_upper_bound =
      range.end_is_infinite ? nullptr : &upper_bound;
  read_options.snapshot_csn = read_view->snapshot_csn();
  read_options.xmin = read_view->xmin();

  std::unique_ptr<Iterator> iterator;
  Status s = read_view->NewIterator(column_family, read_options, &iterator);
  if (!s.ok()) {
    return s;
  }

  ActiveSst active;
  uint32_t next_part = 0;
  std::string previous_key;
  bool has_previous_key = false;
  iterator->Seek(lower_bound);
  while (iterator->Valid()) {
    const Slice key = iterator->key();
    Slice value;
    s = read_view->GetPlainValue(*iterator, &value);
    if (!s.ok()) {
      return s;
    }
    if (key.size() > kMaxStringSize) {
      return Status::InvalidArgument(
          "backup key exceeds metadata string size limit");
    }
    if (!range.end_is_infinite &&
        comparator->Compare(key, Slice(range.end)) >= 0) {
      break;
    }
    if (comparator->Compare(key, lower_bound) < 0) {
      return Status::Corruption("backup iterator escaped its lower bound");
    }
    if (has_previous_key &&
        comparator->Compare(Slice(previous_key), key) >= 0) {
      return Status::Corruption(
          "backup iterator did not return strictly increasing keys");
    }
    s = ValidateScannedKey(options, target, key);
    if (!s.ok()) {
      return s;
    }
    if (active.writer == nullptr) {
      if (next_part == std::numeric_limits<uint32_t>::max()) {
        return Status::InvalidArgument(
            "backup SST part ordinal exceeds uint32 limit");
      }
      s = OpenActiveSst(db, column_family, kind, staging_dir,
                        table_relative_dir, target.table, range, range_ordinal,
                        next_part++, *manifest, &active);
      if (!s.ok()) {
        return s;
      }
    }
    s = active.writer->Put(key, value);
    if (!s.ok()) {
      return s;
    }
    active.file.stats.Add(key, value);
    table_stats->Add(key, value);
    previous_key.assign(key.data(), key.size());
    has_previous_key = true;

    if (active.writer->FileSize() >= options.target_sst_size) {
      s = FinishActiveSst(db->GetEnv(), &active, manifest);
      if (!s.ok()) {
        return s;
      }
    }
    iterator->Next();
  }
  s = iterator->status();
  if (!s.ok()) {
    return s;
  }
  return FinishActiveSst(db->GetEnv(), &active, manifest);
}

Status SyncBackupDataDirectories(DB* db, const std::string& staging_dir,
                                 const BackupManifest& manifest) {
  std::set<std::string> table_directories;
  std::set<std::string> cf_directories;
  for (const auto& column_family : manifest.column_families) {
    const TableBackupColumnFamily kind = column_family.kind;
    const std::string cf_dir =
        JoinPath(JoinPath(staging_dir, "data"), ColumnFamilyName(kind));
    cf_directories.insert(cf_dir);
    for (const auto& table : manifest.tables) {
      if (table.target.column_family != kind) continue;
      table_directories.insert(
          JoinPath(cf_dir, TableDirectoryName(table.target.table)));
    }
  }
  for (const auto& directory : table_directories) {
    Status s = FsyncDirectory(db, directory);
    if (!s.ok()) return s;
  }
  for (const auto& directory : cf_directories) {
    Status s = FsyncDirectory(db, directory);
    if (!s.ok()) return s;
  }
  Status s = FsyncDirectory(db, JoinPath(staging_dir, "data"));
  if (!s.ok()) return s;
  return FsyncDirectory(db, staging_dir);
}

Status ReadManifestFile(Env* env, const std::string& backup_dir,
                        BackupManifest* manifest,
                        std::string* raw_metadata = nullptr) {
  const std::string path = JoinPath(backup_dir, kBackupMetaFileName);
  uint64_t size = 0;
  Status s = env->GetFileSize(path, &size);
  if (!s.ok()) {
    return s;
  }
  if (size > kMaxMetadataSize) {
    return Status::Corruption("backup metadata exceeds size limit");
  }
  std::string encoded;
  std::unique_ptr<SequentialFile> file;
  s = env->NewSequentialFile(path, &file, EnvOptions());
  if (!s.ok()) {
    return s;
  }
  std::array<char, 64 * 1024> scratch;
  while (true) {
    Slice chunk;
    s = file->Read(scratch.size(), &chunk, scratch.data());
    if (!s.ok()) {
      return s;
    }
    if (chunk.size() > kMaxMetadataSize - encoded.size()) {
      return Status::Corruption("backup metadata exceeds size limit");
    }
    encoded.append(chunk.data(), chunk.size());
    if (chunk.size() < scratch.size()) {
      break;
    }
  }
  if (encoded.size() != size) {
    return Status::Corruption("backup metadata size changed while reading");
  }
  s = DecodeManifest(encoded, manifest);
  if (s.ok() && raw_metadata != nullptr) {
    *raw_metadata = std::move(encoded);
  }
  return s;
}

const ColumnFamilyEntry* FindColumnFamily(const BackupManifest& manifest,
                                          TableBackupColumnFamily kind) {
  for (const auto& column_family : manifest.column_families) {
    if (column_family.kind == kind) {
      return &column_family;
    }
  }
  return nullptr;
}

Status CheckColumnFamilyCompatibility(DB* db, ColumnFamilyHandle* handle,
                                      TableBackupColumnFamily kind,
                                      const BackupManifest& manifest) {
  const ColumnFamilyEntry* source = FindColumnFamily(manifest, kind);
  if (source == nullptr) {
    return Status::Corruption("backup is missing a column-family descriptor");
  }
  const ColumnFamilyEntry target = MakeColumnFamilyEntry(db, handle, kind);
  if (source->name != target.name || source->comparator != target.comparator ||
      source->timestamp_size != target.timestamp_size ||
      source->table_factory != target.table_factory ||
      source->merge_operator != target.merge_operator) {
    return Status::InvalidArgument(
        "backup and target column-family options are incompatible");
  }
  if (target.timestamp_size != 0) {
    return Status::NotSupported(
        "timestamp-aware comparators are not supported by table backup");
  }
  return Status::OK();
}

Status GetRequiredProperty(const TableProperties& properties,
                           const std::string& name, std::string* value) {
  const auto found = properties.user_collected_properties.find(name);
  if (found == properties.user_collected_properties.end()) {
    return Status::Corruption("backup SST is missing property " + name);
  }
  *value = found->second;
  return Status::OK();
}

bool KeyIsWithinRange(const Comparator* comparator, const Slice& key,
                      const TableBackupKeyRange& range) {
  return comparator->Compare(key, Slice(range.begin)) >= 0 &&
         (range.end_is_infinite ||
          comparator->Compare(key, Slice(range.end)) < 0);
}

Status VerifyBackupSst(DB* db, ColumnFamilyHandle* column_family,
                       const std::string& backup_dir,
                       const BackupManifest& manifest, const FileEntry& file) {
  if (!IsSafeRelativePath(file.relative_path)) {
    return Status::Corruption("unsafe relative path in backup metadata");
  }
  const TableEntry* table = FindTarget(
      manifest, {file.column_family, file.table});
  if (table == nullptr) {
    return Status::Corruption("backup SST references an unknown table");
  }
  const std::string path = JoinPath(backup_dir, file.relative_path);
  uint64_t actual_size = 0;
  uint32_t actual_crc = 0;
  Status s = ComputeFileCRC32C(db->GetEnv(), path, &actual_size, &actual_crc);
  if (!s.ok()) {
    return s;
  }
  if (actual_size != file.file_size || actual_crc != file.file_crc32c) {
    return Status::Corruption("backup SST size or CRC32C mismatch");
  }

  const Options target_options = db->GetOptions(column_family);
  SstFileReader reader(target_options);
  s = reader.Open(path);
  if (!s.ok()) return s;
  s = reader.VerifyChecksum();
  if (!s.ok()) return s;
  const std::shared_ptr<const TableProperties> properties =
      reader.GetTableProperties();
  if (properties == nullptr || properties->num_deletions != 0 ||
      properties->num_merge_operands != 0 ||
      properties->num_range_deletions != 0 ||
      properties->num_entries != file.stats.entries) {
    return Status::Corruption("backup SST table properties are inconsistent");
  }

  std::string property;
  s = GetRequiredProperty(*properties, kPropertyFormatVersion, &property);
  const std::string expected_format_version =
      std::to_string(manifest.format_major) + "." +
      std::to_string(manifest.format_minor);
  if (!s.ok() || property != expected_format_version) {
    return s.ok() ? Status::Corruption("backup SST format property mismatch")
                  : s;
  }
  const auto external_version = properties->user_collected_properties.find(
      ExternalSstFilePropertyNames::kVersion);
  const auto external_sequence = properties->user_collected_properties.find(
      ExternalSstFilePropertyNames::kGlobalSeqno);
  if (external_version == properties->user_collected_properties.end() ||
      external_version->second.size() != sizeof(uint32_t) ||
      DecodeFixed32(external_version->second.data()) != 2 ||
      external_sequence == properties->user_collected_properties.end() ||
      external_sequence->second.size() != sizeof(uint64_t) ||
      DecodeFixed64(external_sequence->second.data()) != 0) {
    return Status::Corruption(
        "backup SST is not a sequence-zero external file");
  }
  s = GetRequiredProperty(*properties, kPropertyBackupId, &property);
  if (!s.ok() || property != manifest.backup_id) {
    return s.ok() ? Status::Corruption("backup SST id property mismatch") : s;
  }
  s = GetRequiredProperty(*properties, kPropertyFileId, &property);
  if (!s.ok() || property != file.file_id) {
    return s.ok() ? Status::Corruption("backup SST file property mismatch") : s;
  }
  s = GetRequiredProperty(*properties, kPropertyDbId, &property);
  if (!s.ok() || property != std::to_string(file.table.db_id)) {
    return s.ok() ? Status::Corruption("backup SST db id property mismatch")
                  : s;
  }
  s = GetRequiredProperty(*properties, kPropertyTableId, &property);
  if (!s.ok() || property != std::to_string(file.table.table_id)) {
    return s.ok() ? Status::Corruption("backup SST table id property mismatch")
                  : s;
  }
  s = GetRequiredProperty(*properties, kPropertyColumnFamily, &property);
  if (!s.ok() || property != ColumnFamilyName(file.column_family)) {
    return s.ok() ? Status::Corruption("backup SST CF property mismatch") : s;
  }

  const Comparator* comparator = target_options.comparator;
  std::unique_ptr<Iterator> iterator(reader.NewIterator(ReadOptions()));
  if (iterator == nullptr) {
    return Status::Corruption("cannot create backup SST verification iterator");
  }
  LogicalStats actual_stats;
  std::string smallest;
  std::string largest;
  std::string previous;
  bool first = true;
  for (iterator->SeekToFirst(); iterator->Valid(); iterator->Next()) {
    const Slice key = iterator->key();
    if (!KeyIsWithinRange(comparator, key, file.requested_range)) {
      return Status::Corruption("backup SST contains a key outside its range");
    }

    if (file.column_family == TableBackupColumnFamily::kDefault &&
        table->target.key_codec_id == kCUDescKeyLayoutTableBackupCodecId &&
        !CUDescKeyBelongsToTable(key, file.table)) {
      return Status::Corruption(
          "default backup SST contains a key invalid for the CUDesc codec");
    }

    if (!first && comparator->Compare(Slice(previous), key) >= 0) {
      return Status::Corruption("backup SST keys are not strictly ordered");
    }
    if (first) {
      smallest.assign(key.data(), key.size());
      first = false;
    }
    largest.assign(key.data(), key.size());
    previous.assign(key.data(), key.size());
    actual_stats.Add(key, iterator->value());
  }
  s = iterator->status();
  if (!s.ok()) return s;
  if (first || smallest != file.smallest_key || largest != file.largest_key ||
      actual_stats.entries != file.stats.entries ||
      actual_stats.key_bytes != file.stats.key_bytes ||
      actual_stats.value_bytes != file.stats.value_bytes ||
      actual_stats.crc32c != file.stats.crc32c) {
    return Status::Corruption("backup SST bounds or logical checksum mismatch");
  }

  return Status::OK();
}

void CombineStats(const LogicalStats& next, LogicalStats* aggregate) {
  const uint64_t encoded_size =
      next.key_bytes + next.value_bytes + next.entries * 2 * sizeof(uint64_t);
  aggregate->crc32c =
      crc32c::Crc32cCombine(aggregate->crc32c, next.crc32c, encoded_size);
  aggregate->entries += next.entries;
  aggregate->key_bytes += next.key_bytes;
  aggregate->value_bytes += next.value_bytes;
}

bool StatsEqual(const LogicalStats& lhs, const LogicalStats& rhs) {
  return lhs.entries == rhs.entries && lhs.key_bytes == rhs.key_bytes &&
         lhs.value_bytes == rhs.value_bytes && lhs.crc32c == rhs.crc32c;
}

Status CheckColumnFamilyPristine(DB* db, ColumnFamilyHandle* column_family) {
  ColumnFamilyMetaData metadata;
  db->GetColumnFamilyMetaData(column_family, &metadata);
  for (const auto& level : metadata.levels) {
    if (!level.files.empty()) {
      return Status::InvalidArgument(
          "restore target column family contains live SST files");
    }
  }
  if (metadata.blob_file_count != 0 || !metadata.blob_files.empty()) {
    return Status::InvalidArgument(
        "restore target column family contains live blob files");
  }

  uint64_t active_entries = 0;
  uint64_t immutable_entries = 0;
  if (!db->GetIntProperty(column_family,
                          DB::Properties::kNumEntriesActiveMemTable,
                          &active_entries) ||
      !db->GetIntProperty(column_family,
                          DB::Properties::kNumEntriesImmMemTables,
                          &immutable_entries)) {
    return Status::NotSupported(
        "target DB cannot prove that its memtables are pristine");
  }
  if (active_entries != 0 || immutable_entries != 0) {
    return Status::InvalidArgument(
        "restore target column family contains memtable entries");
  }
  return Status::OK();
}

Status CheckRestoreTargetPristine(DB* db, ColumnFamilyHandle* default_cf) {
  uint64_t snapshots = 0;
  if (!db->GetIntProperty(DB::Properties::kNumSnapshots, &snapshots)) {
    return Status::NotSupported("target DB cannot prove absence of snapshots");
  }
  if (snapshots != 0) {
    return Status::InvalidArgument("restore target DB has live snapshots");
  }
  return CheckColumnFamilyPristine(db, default_cf);
}

const TableEntry* FindTarget(const BackupManifest& manifest,
                             const TableBackupTargetIdentity& identity) {
  for (const auto& table : manifest.tables) {
    if (table.target.table == identity.table &&
        table.target.column_family == identity.column_family) {
      return &table;
    }
  }
  return nullptr;
}

Status BuildSelection(const BackupManifest& manifest,
                      const TableRestoreOptions& options,
                      std::set<TableBackupTargetIdentity>* selected) {
  selected->clear();
  if (!options.targets.empty() && !options.tables.empty()) {
    return Status::InvalidArgument(
        "restore targets and legacy table selection are mutually exclusive");
  }
  if (options.targets.empty() && options.tables.empty()) {
    for (const auto& table : manifest.tables) {
      selected->insert(
          {table.target.column_family, table.target.table});
    }
    return Status::OK();
  }
  if (!options.targets.empty()) {
    for (const auto& identity : options.targets) {
      if (static_cast<uint8_t>(identity.column_family) >
          static_cast<uint8_t>(TableBackupColumnFamily::kDefault)) {
        return Status::InvalidArgument("invalid restore column family");
      }
      if (!selected->insert(identity).second) {
        return Status::InvalidArgument("duplicate restore target selection");
      }
      if (FindTarget(manifest, identity) == nullptr) {
        return Status::NotFound("selected target is not present in backup");
      }
    }
    return Status::OK();
  }
  std::set<TableBackupTableIdentity> requested_tables;
  for (const auto& identity : options.tables) {
    if (!requested_tables.insert(identity).second) {
      return Status::InvalidArgument("duplicate restore table selection");
    }
    bool found = false;
    for (const auto& table : manifest.tables) {
      if (table.target.table == identity) {
        selected->insert(
            {table.target.column_family, table.target.table});
        found = true;
      }
    }
    if (!found) {
      return Status::NotFound("selected table is not present in backup");
    }
  }
  return Status::OK();
}

Status ValidateSelectedFileSummaries(
    const BackupManifest& manifest,
    const std::set<TableBackupTargetIdentity>& selected,
    const std::map<TableCfKey, LogicalStats>& actual) {
  for (const auto& identity : selected) {
    const TableEntry* table = FindTarget(manifest, identity);
    if (table == nullptr) {
      return Status::Corruption("selected target disappeared from metadata");
    }
    const auto actual_it = actual.find({identity.table, identity.column_family});
    const LogicalStats empty;
    const LogicalStats& actual_stats =
        actual_it == actual.end() ? empty : actual_it->second;
    if (!StatsEqual(actual_stats, table->stats)) {
      return Status::Corruption(
          "backup target summary does not match its SST files");
    }
  }
  return Status::OK();
}

bool RangesEqual(const TableBackupKeyRange& lhs,
                 const TableBackupKeyRange& rhs) {
  return lhs.begin == rhs.begin && lhs.end_is_infinite == rhs.end_is_infinite &&
         (lhs.end_is_infinite || lhs.end == rhs.end);
}

bool RangeVectorsEqual(const std::vector<TableBackupKeyRange>& lhs,
                       const std::vector<TableBackupKeyRange>& rhs) {
  if (lhs.size() != rhs.size()) {
    return false;
  }
  for (size_t i = 0; i < lhs.size(); ++i) {
    if (!RangesEqual(lhs[i], rhs[i])) {
      return false;
    }
  }
  return true;
}

Status ValidateManifestTableSpecs(DB* db, ColumnFamilyHandle* default_cf,
                                  const BackupManifest& manifest,
                                  const std::set<TableBackupTargetIdentity>*
                                      selected = nullptr) {
  std::vector<ResolvedTableBackupTarget> encoded_specs;
  encoded_specs.reserve(manifest.tables.size());
  for (const auto& table : manifest.tables) {
    if (selected != nullptr &&
        selected->count(
            {table.target.column_family, table.target.table}) == 0) {
      continue;
    }
    encoded_specs.push_back(table.target);
  }
  std::vector<ResolvedTableBackupTarget> normalized_specs;
  Status s = NormalizeTargets(db, default_cf, encoded_specs, &normalized_specs);
  if (!s.ok()) {
    return Status::Corruption("backup table specs are invalid: ", s.ToString());
  }
  if (encoded_specs.size() != normalized_specs.size()) {
    return Status::Corruption("backup table specs are not canonical");
  }
  for (size_t i = 0; i < encoded_specs.size(); ++i) {
    const auto& encoded = encoded_specs[i];
    const auto& normalized = normalized_specs[i];
    if (!(encoded.table == normalized.table) ||
        encoded.column_family != normalized.column_family ||
        encoded.key_codec_id != normalized.key_codec_id ||
        encoded.schema_fingerprint != normalized.schema_fingerprint ||
        !RangeVectorsEqual(encoded.ranges, normalized.ranges)) {
      return Status::Corruption("backup table specs are not canonical");
    }
  }
  return Status::OK();
}

Status ValidateFileRangeReference(const BackupManifest& manifest,
                                  const FileEntry& file) {
  const TableEntry* table =
      FindTarget(manifest, {file.column_family, file.table});
  if (table == nullptr) {
    return Status::Corruption("backup file references an unknown table");
  }
  const auto& ranges = table->target.ranges;
  if (file.range_ordinal >= ranges.size() ||
      !RangesEqual(ranges[file.range_ordinal], file.requested_range)) {
    return Status::Corruption("backup file references an invalid table range");
  }
  const std::string expected_path =
      JoinPath(JoinPath(JoinPath("data", ColumnFamilyName(file.column_family)),
                        TableDirectoryName(file.table)),
               FileBaseName(file.range_ordinal, file.part_ordinal));
  if (file.relative_path != expected_path) {
    return Status::Corruption("backup file path is not canonical");
  }
  return Status::OK();
}

Status RequireSupportedComparators(DB* db, ColumnFamilyHandle* default_cf) {
  const Comparator* comparator = db->GetOptions(default_cf).comparator;
  if (comparator == nullptr) return Status::InvalidArgument("null comparator");
  if (comparator->timestamp_size() != 0) {
    return Status::NotSupported(
        "timestamp-aware table backup is not supported");
  }
  return Status::OK();
}

constexpr char kWholeCfMagic[] = "TRBKGCF1";

struct WholeCfFile {
  uint32_t cf = 0;
  uint32_t part = 0;
  uint64_t size = 0;
  uint32_t crc = 0;
  LogicalStats stats;
};

struct WholeCfManifest {
  std::string backup_id;
  SequenceNumber sequence = 0;
  CommitSequenceNumber csn = kInvalidCsn;
  Xid xmin = kInvalidXid;
  std::array<ColumnFamilyEntry, 2> families;
  std::vector<WholeCfFile> files;
};

class WholeCfStagingCleanup {
 public:
  WholeCfStagingCleanup(Env* env, std::string path)
      : env_(env), path_(std::move(path)) {}
  ~WholeCfStagingCleanup() {
    if (active_) DestroyDir(env_, path_).PermitUncheckedError();
  }
  void Published() { active_ = false; }

 private:
  Env* env_;
  std::string path_;
  bool active_ = true;
};

const char* WholeCfName(uint32_t cf) { return cf == 0 ? "cudesc" : "delta"; }

std::string WholeCfPath(uint32_t cf, uint32_t part) {
  char file[48];
  std::snprintf(file, sizeof(file), "part-%08" PRIu32 ".sst", part);
  return JoinPath(JoinPath("data", WholeCfName(cf)), file);
}

Status ValidateWholeCfHandles(DB* db, const GaussdbBackupColumnFamilies& cfs) {
  if (db == nullptr || cfs.cudesc == nullptr || cfs.delta == nullptr ||
      cfs.cudesc->GetName() != "cudesc" || cfs.delta->GetName() != "delta") {
    return Status::InvalidArgument("cudesc and delta CF handles are required");
  }
  auto* root = static_cast_with_check<DBImpl>(db->GetRootDB());
  for (auto* cf : {cfs.cudesc, cfs.delta}) {
    auto owned = root->GetColumnFamilyHandleUnlocked(cf->GetID());
    if (!owned ||
        static_cast_with_check<ColumnFamilyHandleImpl>(owned.get())->cfd() !=
            static_cast_with_check<ColumnFamilyHandleImpl>(cf)->cfd()) {
      return Status::InvalidArgument("backup CF belongs to another DB");
    }
    Status s = RequireSupportedComparators(db, cf);
    if (!s.ok()) return s;
  }
  return Status::OK();
}

Status EncodeWholeCfManifest(const WholeCfManifest& manifest,
                             std::string* out) {
  out->assign(kWholeCfMagic, sizeof(kWholeCfMagic) - 1);
  Status s = PutString(out, manifest.backup_id);
  if (!s.ok()) return s;
  PutFixed64(out, manifest.sequence);
  PutFixed64(out, manifest.csn);
  PutFixed64(out, manifest.xmin);
  for (const auto& cf : manifest.families) {
    s = PutString(out, cf.name);
    if (s.ok()) s = PutString(out, cf.comparator);
    if (s.ok()) s = PutString(out, cf.merge_operator);
    if (s.ok()) s = PutString(out, cf.table_factory);
    if (!s.ok()) return s;
    PutFixed64(out, cf.timestamp_size);
  }
  if (manifest.files.size() > kMaxFiles) {
    return Status::InvalidArgument("too many backup SSTs");
  }
  PutFixed32(out, static_cast<uint32_t>(manifest.files.size()));
  for (const auto& file : manifest.files) {
    PutFixed32(out, file.cf);
    PutFixed32(out, file.part);
    PutFixed64(out, file.size);
    PutFixed32(out, file.crc);
    PutStats(out, file.stats);
    if (out->size() > kMaxMetadataSize - sizeof(uint32_t)) {
      return Status::InvalidArgument("backup metadata exceeds size limit");
    }
  }
  PutFixed32(out, crc32c::Value(out->data(), out->size()));
  return Status::OK();
}

Status ReadWholeCfManifest(Env* env, const std::string& dir,
                           WholeCfManifest* manifest) {
  const std::string path = JoinPath(dir, kBackupMetaFileName);
  uint64_t size = 0;
  Status s = env->GetFileSize(path, &size);
  if (!s.ok()) return s;
  if (size < sizeof(kWholeCfMagic) - 1 + sizeof(uint32_t) ||
      size > kMaxMetadataSize) {
    return Status::Corruption("invalid whole-CF metadata size");
  }
  std::unique_ptr<SequentialFile> file;
  s = env->NewSequentialFile(path, &file, EnvOptions());
  if (!s.ok()) return s;
  std::string bytes;
  std::array<char, 65536> buffer;
  while (bytes.size() < size) {
    Slice chunk;
    s = file->Read(std::min<size_t>(buffer.size(), size - bytes.size()), &chunk,
                   buffer.data());
    if (!s.ok()) return s;
    if (chunk.empty()) return Status::Corruption("truncated backup metadata");
    bytes.append(chunk.data(), chunk.size());
  }
  if (memcmp(bytes.data(), kWholeCfMagic, sizeof(kWholeCfMagic) - 1) != 0 ||
      DecodeFixed32(bytes.data() + bytes.size() - sizeof(uint32_t)) !=
          crc32c::Value(bytes.data(), bytes.size() - sizeof(uint32_t))) {
    return Status::Corruption("whole-CF metadata magic or checksum mismatch");
  }
  Slice input(bytes.data() + sizeof(kWholeCfMagic) - 1,
              bytes.size() - (sizeof(kWholeCfMagic) - 1) - sizeof(uint32_t));
  s = GetString(&input, &manifest->backup_id);
  if (!s.ok()) return s;
  if (!IsSafeBackupId(manifest->backup_id) ||
      !GetFixed64(&input, &manifest->sequence) ||
      !GetFixed64(&input, &manifest->csn) ||
      !GetFixed64(&input, &manifest->xmin)) {
    return Status::Corruption("invalid whole-CF backup context");
  }
  for (uint32_t i = 0; i < 2; ++i) {
    auto& cf = manifest->families[i];
    s = GetString(&input, &cf.name);
    if (s.ok()) s = GetString(&input, &cf.comparator);
    if (s.ok()) s = GetString(&input, &cf.merge_operator);
    if (s.ok()) s = GetString(&input, &cf.table_factory);
    if (!s.ok()) return s;
    if (!GetFixed64(&input, &cf.timestamp_size) || cf.name != WholeCfName(i)) {
      return Status::Corruption("invalid whole-CF descriptor");
    }
  }
  uint32_t count = 0;
  constexpr size_t kFileRecordSize = 4 + 4 + 8 + 4 + 3 * 8 + 4;
  if (!GetFixed32(&input, &count) || count > kMaxFiles ||
      count > input.size() / kFileRecordSize) {
    return Status::Corruption("invalid whole-CF file count");
  }
  std::array<uint32_t, 2> next_part = {{0, 0}};
  for (uint32_t i = 0; i < count; ++i) {
    WholeCfFile f;
    if (!GetFixed32(&input, &f.cf) || !GetFixed32(&input, &f.part) ||
        !GetFixed64(&input, &f.size) || !GetFixed32(&input, &f.crc) ||
        f.cf >= 2 || f.part != next_part[f.cf]++) {
      return Status::Corruption("invalid whole-CF file identity");
    }
    s = GetStats(&input, &f.stats);
    if (!s.ok()) return s;
    if (f.stats.entries == 0) return Status::Corruption("empty backup SST");
    manifest->files.push_back(f);
  }
  return input.empty() ? Status::OK()
                       : Status::Corruption("trailing whole-CF metadata");
}

Status VerifyWholeCfFile(DB* db, ColumnFamilyHandle* cf, Env* env,
                         const std::string& dir, const WholeCfFile& file) {
  const std::string path = JoinPath(dir, WholeCfPath(file.cf, file.part));
  uint64_t size = 0;
  uint32_t crc = 0;
  Status s = ComputeFileCRC32C(env, path, &size, &crc);
  if (!s.ok()) return s;
  if (size != file.size || crc != file.crc) {
    return Status::Corruption("whole-CF SST size or checksum mismatch");
  }
  Options options = db->GetOptions(cf);
  options.env = env;
  SstFileReader reader(options);
  s = reader.Open(path);
  if (s.ok()) s = reader.VerifyChecksum();
  if (!s.ok()) return s;
  auto properties = reader.GetTableProperties();
  if (!properties || properties->num_deletions != 0 ||
      properties->num_merge_operands != 0 ||
      properties->num_range_deletions != 0 ||
      properties->num_entries != file.stats.entries) {
    return Status::Corruption("invalid whole-CF SST properties");
  }
  std::unique_ptr<Iterator> it(reader.NewIterator(ReadOptions()));
  if (!it) return Status::Corruption("cannot read whole-CF SST");
  LogicalStats stats;
  for (it->SeekToFirst(); it->Valid(); it->Next()) {
    stats.Add(it->key(), it->value());
  }
  s = it->status();
  if (!s.ok()) return s;
  return StatsEqual(stats, file.stats)
             ? Status::OK()
             : Status::Corruption("whole-CF SST logical checksum mismatch");
}

}  // namespace

const std::vector<DefaultTableBackupTarget>&
TableBackupRuntimeContext::resolved_targets() const {
  static const std::vector<DefaultTableBackupTarget> kEmpty;
  return kEmpty;
}

const std::vector<DefaultTableBackupSpec>&
TableBackupRuntimeContext::resolved_tables() const {
  static const std::vector<DefaultTableBackupSpec> kEmpty;
  return kEmpty;
}

Status TableBackupEngine::Backup(
    TransactionDB* db, const GaussdbBackupColumnFamilies& column_families,
    const TableBackupOptions& options, const GaussdbTableBackupContext& context,
    TableBackupResult* result) {
  if (result) *result = TableBackupResult();
  if (!db) return Status::InvalidArgument("source transaction DB is required");
  Status s = ValidateWholeCfHandles(db, column_families);
  if (!s.ok()) return s;
  GaussdbTableBackupProviderOptions provider_options;
  provider_options.protection = GaussdbTableBackupProtection::kUpstreamManaged;
  provider_options.acquire_source =
      [context](const DefaultTableBackupRuntimeRequest&,
                std::unique_ptr<GaussdbTableBackupSourceLease>* source) {
        auto lease = std::make_unique<GaussdbTableBackupSourceLease>();
        lease->read_options.snapshot_csn = context.snapshot_csn;
        lease->read_options.xmin = context.xmin;
        *source = std::move(lease);
        return Status::OK();
      };
  std::unique_ptr<TableBackupContextProvider> provider;
  s = NewGaussdbTableBackupContextProvider(db, provider_options, &provider);
  if (!s.ok()) return s;
  DefaultTableBackupRuntimeRequest request;
  request.options = options;
  std::unique_ptr<TableBackupRuntimeContext> view;
  s = provider->Acquire(request, &view);
  if (!s.ok()) return s;
  if (!view) return Status::Corruption("backup provider returned no read view");
  return CreateColumnFamilyBackup(db, column_families, view.get(), options,
                                  result);
}

Status TableBackupEngine::CreateColumnFamilyBackup(
    DB* db, const GaussdbBackupColumnFamilies& column_families,
    TableBackupReadView* view, const TableBackupOptions& options,
    TableBackupResult* result) {
  if (result) *result = TableBackupResult();
  Status s = ValidateWholeCfHandles(db, column_families);
  if (!s.ok()) return s;
  if (!view || options.backup_root.empty() ||
      !IsSafeBackupId(options.backup_id) ||
      options.backup_id.size() > kMaxStringSize ||
      options.target_sst_size == 0) {
    return Status::InvalidArgument("invalid whole-CF backup options or view");
  }
  if (options.validate_key) {
    return Status::InvalidArgument(
        "table-specific key validation is not supported for whole CFs");
  }
  s = view->Revalidate();
  if (!s.ok()) return s;
  WholeCfManifest manifest;
  manifest.backup_id = options.backup_id;
  manifest.sequence = view->snapshot_sequence();
  manifest.csn = view->snapshot_csn();
  manifest.xmin = view->xmin();
  std::array<ColumnFamilyHandle*, 2> handles = {
      {column_families.cudesc, column_families.delta}};
  for (uint32_t i = 0; i < 2; ++i) {
    manifest.families[i] = MakeColumnFamilyEntry(
        db, handles[i], TableBackupColumnFamily::kDefault);
  }
  const std::string root = TrimTrailingSlashes(options.backup_root);
  const std::string final_dir = JoinPath(root, options.backup_id);
  const std::string staging = final_dir + ".inprogress";
  Env* env = options.backup_env == nullptr ? db->GetEnv() : options.backup_env;
  s = env->FileExists(root);
  if (s.IsNotFound()) {
    s = env->CreateDirIfMissing(root);
    if (s.ok()) s = FsyncBackupDirectory(env, ParentDirectory(root));
  }
  if (!s.ok()) return s;
  s = env->FileExists(final_dir);
  if (s.ok()) return Status::InvalidArgument("committed backup already exists");
  if (!s.IsNotFound()) return s;
  s = CreateDirectory(env, staging);
  if (!s.ok()) return s;
  WholeCfStagingCleanup staging_cleanup(env, staging);
  if (s.ok()) s = CreateDirectory(env, JoinPath(staging, "data"));
  for (uint32_t i = 0; s.ok() && i < 2; ++i) {
    s = CreateDirectory(env,
                        JoinPath(JoinPath(staging, "data"), WholeCfName(i)));
  }
  if (!s.ok()) return s;

  for (uint32_t i = 0; i < 2; ++i) {
    ReadOptions ro;
    ro.fill_cache = false;
    ro.verify_checksums = true;
    ro.total_order_seek = true;
    ro.readahead_size = options.readahead_size;
    std::unique_ptr<Iterator> it;
    s = view->NewIterator(handles[i], ro, &it);
    if (!s.ok()) return s;
    if (!it) return Status::Corruption("backup view returned no iterator");
    Options writer_options = db->GetOptions(handles[i]);
    writer_options.env = env;
    writer_options.table_properties_collector_factories.clear();
    std::unique_ptr<SstFileWriter> writer;
    WholeCfFile current;
    uint32_t part = 0;
    auto finish = [&]() -> Status {
      if (!writer) return Status::OK();
      ExternalSstFileInfo info;
      Status fs = writer->Finish(&info);
      if (!fs.ok()) return fs;
      if (info.num_entries != current.stats.entries ||
          info.num_range_del_entries != 0 || info.sequence_number != 0) {
        return Status::Corruption("inconsistent whole-CF SST");
      }
      fs = ComputeFileCRC32C(env,
                             JoinPath(staging, WholeCfPath(i, current.part)),
                             &current.size, &current.crc);
      if (!fs.ok()) return fs;
      if (current.size != info.file_size ||
          manifest.files.size() >= kMaxFiles) {
        return Status::Corruption("invalid whole-CF SST size or count");
      }
      manifest.files.push_back(current);
      writer.reset();
      return Status::OK();
    };
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      Slice value;
      s = view->GetPlainValue(*it, &value);
      if (!s.ok()) return s;
      if (!writer) {
        if (part == std::numeric_limits<uint32_t>::max()) {
          return Status::InvalidArgument("too many SST parts");
        }
        current = WholeCfFile();
        current.cf = i;
        current.part = part++;
        EnvOptions env_options = options.backup_env == nullptr
                                     ? EnvOptions(db->GetDBOptions())
                                     : EnvOptions();
        writer = std::make_unique<SstFileWriter>(env_options, writer_options);
        s = writer->Open(JoinPath(staging, WholeCfPath(i, current.part)));
        if (!s.ok()) return s;
      }
      s = writer->Put(it->key(), value);
      if (!s.ok()) return s;
      current.stats.Add(it->key(), value);
      if (writer->FileSize() >= options.target_sst_size) {
        s = finish();
        if (!s.ok()) return s;
      }
    }
    s = it->status();
    if (s.ok()) s = finish();
    if (!s.ok()) return s;
    s = FsyncBackupDirectory(env, JoinPath(JoinPath(staging, "data"), WholeCfName(i)));
    if (!s.ok()) return s;
  }
  s = view->Revalidate();
  if (s.ok()) s = FsyncBackupDirectory(env, JoinPath(staging, "data"));
  if (!s.ok()) return s;
  std::string metadata;
  s = EncodeWholeCfManifest(manifest, &metadata);
  if (s.ok())
    s = WriteStringToFile(env, Slice(metadata),
                          JoinPath(staging, kBackupMetaTempFileName),
                          true /* should_sync */);
  if (s.ok())
    s = env->RenameFile(JoinPath(staging, kBackupMetaTempFileName),
                        JoinPath(staging, kBackupMetaFileName));
  if (s.ok()) s = FsyncBackupDirectory(env, staging);
  if (s.ok()) s = view->Revalidate();
  if (s.ok()) {
    s = env->RenameFile(staging, final_dir);
    if (s.ok()) staging_cleanup.Published();
  }
  if (s.ok()) s = FsyncBackupDirectory(env, root);
  if (!s.ok()) return s;
  if (result) {
    result->backup_dir = final_dir;
    result->snapshot_sequence = manifest.sequence;
    result->snapshot_csn = manifest.csn;
    result->xmin = manifest.xmin;
    result->column_family_count = 2;
    result->file_count = manifest.files.size();
    result->files.push_back(kBackupMetaFileName);
    for (const auto& file : manifest.files) {
      result->files.push_back(WholeCfPath(file.cf, file.part));
      result->entry_count += file.stats.entries;
      result->logical_bytes += file.stats.key_bytes + file.stats.value_bytes;
    }
  }
  return Status::OK();
}

Status TableBackupEngine::RestoreColumnFamilyBackup(
    DB* db, const GaussdbBackupColumnFamilies& column_families,
    const std::string& backup_dir, const GaussdbBackupRecordVisitor& visitor,
    TableRestoreResult* result, Env* backup_env) {
  if (result) *result = TableRestoreResult();
  Status s = ValidateWholeCfHandles(db, column_families);
  if (!s.ok()) return s;
  const std::string dir = TrimTrailingSlashes(backup_dir);
  if (dir.empty() || !visitor ||
      (dir.size() >= 11 &&
       dir.compare(dir.size() - 11, 11, ".inprogress") == 0)) {
    return Status::InvalidArgument("invalid backup directory or visitor");
  }
  Env* env = backup_env == nullptr ? db->GetEnv() : backup_env;
  WholeCfManifest manifest;
  s = ReadWholeCfManifest(env, dir, &manifest);
  if (!s.ok()) return s;
  std::array<ColumnFamilyHandle*, 2> handles = {
      {column_families.cudesc, column_families.delta}};
  for (uint32_t i = 0; i < 2; ++i) {
    const auto actual = MakeColumnFamilyEntry(
        db, handles[i], TableBackupColumnFamily::kDefault);
    const auto& expected = manifest.families[i];
    if (expected.name != actual.name ||
        expected.comparator != actual.comparator ||
        expected.merge_operator != actual.merge_operator ||
        expected.table_factory != actual.table_factory ||
        expected.timestamp_size != actual.timestamp_size) {
      return Status::InvalidArgument("incompatible backup CF options");
    }
  }
  for (const auto& file : manifest.files) {
    s = VerifyWholeCfFile(db, handles[file.cf], env, dir, file);
    if (!s.ok()) return s;
  }
  uint64_t entries = 0;
  for (const auto& file : manifest.files) {
    Options reader_options = db->GetOptions(handles[file.cf]);
    reader_options.env = env;
    SstFileReader reader(reader_options);
    s = reader.Open(JoinPath(dir, WholeCfPath(file.cf, file.part)));
    if (!s.ok()) return s;
    std::unique_ptr<Iterator> it(reader.NewIterator(ReadOptions()));
    if (!it) return Status::Corruption("cannot read whole-CF SST");
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      s = visitor(static_cast<GaussdbBackupColumnFamily>(file.cf), it->key(),
                  it->value());
      if (!s.ok()) return s;
      ++entries;
    }
    s = it->status();
    if (!s.ok()) return s;
  }
  if (result) {
    result->column_family_count = 2;
    result->file_count = manifest.files.size();
    result->entry_count = entries;
  }
  return Status::OK();
}

Status TableBackupEngine::VerifyColumnFamilyBackup(
    DB* db, const GaussdbBackupColumnFamilies& column_families,
    const std::string& backup_dir, const std::string& expected_backup_id,
    const GaussdbTableBackupContext& context, Env* backup_env) {
  if (!db || backup_dir.empty() || !IsSafeBackupId(expected_backup_id) ||
      context.snapshot_csn == kInvalidCsn || context.xmin == kInvalidXid) {
    return Status::InvalidArgument("invalid whole-CF backup verification request");
  }
  Env* env = backup_env == nullptr ? db->GetEnv() : backup_env;
  WholeCfManifest manifest;
  Status s = ReadWholeCfManifest(env, TrimTrailingSlashes(backup_dir), &manifest);
  if (!s.ok()) return s;
  if (manifest.backup_id != expected_backup_id ||
      manifest.csn != context.snapshot_csn || manifest.xmin != context.xmin) {
    return Status::InvalidArgument("existing backup has a different identity or snapshot");
  }
  return RestoreColumnFamilyBackup(
      db, column_families, backup_dir,
      [](GaussdbBackupColumnFamily, const Slice&, const Slice&) {
        return Status::OK();
      }, nullptr, env);
}

Status TableBackupEngine::RestoreColumnFamilyBackup(
    DB* db, const GaussdbBackupColumnFamilies& column_families,
    const std::string& backup_dir, const GaussdbBackupRelation& relation,
    const GaussdbBackupRecordVisitor& visitor, TableRestoreResult* result,
    Env* backup_env) {
  if (result) *result = TableRestoreResult();
  if (!db || backup_dir.empty() || !visitor ||
      relation.expected_snapshot_csn == kInvalidCsn ||
      (relation.column_family != GaussdbBackupColumnFamily::kCUDesc &&
       relation.column_family != GaussdbBackupColumnFamily::kDelta)) {
    return Status::InvalidArgument("invalid source relation or visitor");
  }

  WholeCfManifest manifest;
  Env* env = backup_env == nullptr ? db->GetEnv() : backup_env;
  Status s = ReadWholeCfManifest(env, TrimTrailingSlashes(backup_dir),
                                 &manifest);
  if (!s.ok()) return s;
  if (manifest.csn != relation.expected_snapshot_csn) {
    return Status::InvalidArgument("backup and restore snapshot CSNs differ");
  }

  uint64_t selected_entries = 0;
  TableRestoreResult scanned;
  const TableBackupTableIdentity prefix{relation.database_id,
                                        relation.relfilenode};
  s = RestoreColumnFamilyBackup(
      db, column_families, backup_dir,
      [&](GaussdbBackupColumnFamily cf, const Slice& key, const Slice& value) {
        if (cf != relation.column_family ||
            !TablePrefixKeyBelongsToTable(key, prefix)) {
          return Status::OK();
        }
        Status visit = visitor(cf, key, value);
        if (visit.ok()) ++selected_entries;
        return visit;
      },
      &scanned, env);
  if (!s.ok()) return s;
  if (result) {
    result->column_family_count = 1;
    result->file_count = scanned.file_count;
    result->entry_count = selected_entries;
  }
  return Status::OK();
}

Status TableBackupEngine::Backup(TransactionDB* db,
                                 const DefaultTableBackupRequest& request,
                                 const GaussdbTableBackupContext& context,
                                 TableBackupResult* result) {
  if (result != nullptr) *result = TableBackupResult();
  if (db == nullptr) {
    return Status::InvalidArgument("source transaction DB is required");
  }
  if (request.tables.empty() || request.tables.size() > kMaxTables) {
    return Status::InvalidArgument(
        "supply a nonempty physical table list, including for all-tables "
        "backup");
  }
  const std::set<TableBackupTableIdentity> unique_tables(request.tables.begin(),
                                                         request.tables.end());
  if (unique_tables.size() != request.tables.size()) {
    return Status::InvalidArgument("duplicate physical backup table identity");
  }

  DefaultTableBackupRuntimeRequest runtime;
  runtime.options.backup_root = request.backup_root;
  runtime.options.backup_id = request.backup_id;
  runtime.options.all_tables = request.all_tables;
  runtime.options.target_sst_size = request.target_sst_size;
  runtime.options.readahead_size = request.readahead_size;
  if (!request.all_tables) runtime.tables = request.tables;

  GaussdbTableBackupProviderOptions provider_options;
  provider_options.protection = GaussdbTableBackupProtection::kUpstreamManaged;
  provider_options.acquire_source =
      [context, tables = request.tables](
          const DefaultTableBackupRuntimeRequest&,
          std::unique_ptr<GaussdbTableBackupSourceLease>* source) {
        auto acquired = std::make_unique<GaussdbTableBackupSourceLease>();
        acquired->read_options.snapshot_csn = context.snapshot_csn;
        acquired->read_options.xmin = context.xmin;
        acquired->targets.reserve(tables.size());
        for (const auto& table : tables) {
          acquired->targets.push_back(
              {TableBackupColumnFamily::kDefault, table, ""});
        }
        *source = std::move(acquired);
        return Status::OK();
      };
  std::unique_ptr<TableBackupContextProvider> provider;
  Status s =
      NewGaussdbTableBackupContextProvider(db, provider_options, &provider);
  if (!s.ok()) return s;
  return CreateForDefaultTablesAtRuntime(db, db->DefaultColumnFamily(),
                                         provider.get(), runtime, result);
}

Status TableBackupEngine::Restore(DB* db, const TableRestoreOptions& options,
                                  TableRestoreResult* result) {
  return Restore(db, db == nullptr ? nullptr : db->DefaultColumnFamily(),
                 options, result);
}

Status TableBackupEngine::Restore(DB* db, const TableRestoreOptions& options,
                                  const TableBackupRecordVisitor& visitor,
                                  TableRestoreResult* result) {
  return Restore(db, db == nullptr ? nullptr : db->DefaultColumnFamily(),
                 options, visitor, result);
}

Status TableBackupEngine::CreateForDefaultTablesAtRuntime(
    DB* db, ColumnFamilyHandle* default_cf,
    TableBackupContextProvider* provider,
    const DefaultTableBackupRuntimeRequest& request,
    TableBackupResult* result) {
  if (result != nullptr) {
    *result = TableBackupResult();
  }
  if (db == nullptr || provider == nullptr) {
    return Status::InvalidArgument(
        "DB and table backup context provider are required");
  }
  if (request.options.backup_root.empty() ||
      request.options.backup_id.size() > kMaxStringSize ||
      !IsSafeBackupId(request.options.backup_id) ||
      request.options.target_sst_size == 0) {
    return Status::InvalidArgument(
        "backup root, safe backup id, and non-zero SST size are required");
  }
  std::map<TableBackupColumnFamily,
           std::pair<TableBackupSelectionMode,
                     std::set<TableBackupTableIdentity>>>
      requested;
  if (request.scopes.empty()) {
    if (request.tables.size() > kMaxTables) {
      return Status::InvalidArgument("table backup table count exceeds limit");
    }
    if (request.options.all_tables) {
      if (!request.tables.empty()) {
        return Status::InvalidArgument(
            "an all-tables runtime request cannot also list table identities");
      }
    } else if (request.tables.empty()) {
      return Status::InvalidArgument(
          "a subset runtime request requires at least one table identity");
    }
    const TableBackupSelectionMode mode =
        request.options.all_tables ? TableBackupSelectionMode::kAll
                                   : TableBackupSelectionMode::kExplicit;
    std::set<TableBackupTableIdentity> tables(request.tables.begin(),
                                               request.tables.end());
    if (tables.size() != request.tables.size()) {
      return Status::InvalidArgument(
          "duplicate table identity in runtime backup request");
    }
    requested.emplace(TableBackupColumnFamily::kDefault,
                      std::make_pair(mode, tables));
  } else {
    if (!request.tables.empty()) {
      return Status::InvalidArgument(
          "v2 scopes and legacy runtime tables are mutually exclusive");
    }
    if (request.scopes.size() > 1) {
      return Status::InvalidArgument(
          "a runtime request has at most one scope per column family");
    }
    for (const auto& scope : request.scopes) {
      if (static_cast<uint8_t>(scope.column_family) >
              static_cast<uint8_t>(TableBackupColumnFamily::kDefault) ||
          static_cast<uint8_t>(scope.mode) >
              static_cast<uint8_t>(TableBackupSelectionMode::kAll)) {
        return Status::InvalidArgument("invalid runtime backup scope");
      }
      if (requested.count(scope.column_family) != 0) {
        return Status::InvalidArgument(
            "duplicate column-family scope in runtime backup request");
      }
      if (scope.tables.size() > kMaxTables) {
        return Status::InvalidArgument("table backup table count exceeds limit");
      }
      if ((scope.mode == TableBackupSelectionMode::kAll &&
           !scope.tables.empty()) ||
          (scope.mode == TableBackupSelectionMode::kExplicit &&
           scope.tables.empty())) {
        return Status::InvalidArgument(
            "runtime scope mode and table list are inconsistent");
      }
      std::set<TableBackupTableIdentity> tables(scope.tables.begin(),
                                                 scope.tables.end());
      if (tables.size() != scope.tables.size()) {
        return Status::InvalidArgument(
            "duplicate table identity in runtime backup scope");
      }
      requested.emplace(scope.column_family,
                        std::make_pair(scope.mode, std::move(tables)));
    }
  }

  Status s = ValidateColumnFamilyHandles(default_cf);
  if (!s.ok()) return s;

  std::unique_ptr<TableBackupRuntimeContext> context;
  s = provider->Acquire(request, &context);
  if (!s.ok()) return s;
  if (context == nullptr) {
    return Status::InvalidArgument(
        "table backup context provider returned no context");
  }

  std::vector<DefaultTableBackupTarget> provided_targets =
      context->resolved_targets();
  if (provided_targets.empty()) {
    const auto& legacy_tables = context->resolved_tables();
    if (!legacy_tables.empty() && !request.scopes.empty()) {
      return Status::InvalidArgument(
          "a v2 scoped request requires resolved_targets from its provider");
    }
    provided_targets.reserve(legacy_tables.size());
    for (const auto& table : legacy_tables) {
      provided_targets.push_back(
          {TableBackupColumnFamily::kDefault, table.table,
           table.schema_fingerprint});
    }
  }
  if (provided_targets.empty()) {
    return Status::InvalidArgument(
        "table backup context resolved no catalog targets");
  }
  if (provided_targets.size() > kMaxTargets) {
    return Status::InvalidArgument("table backup target count exceeds limit");
  }
  std::map<TableBackupColumnFamily, std::set<TableBackupTableIdentity>>
      provided_by_cf;
  for (const auto& target : provided_targets) {
    const auto scope = requested.find(target.column_family);
    if (scope == requested.end()) {
      return Status::InvalidArgument(
          "backup context resolved an unrequested column family");
    }
    if (!provided_by_cf[target.column_family].insert(target.table).second) {
      return Status::InvalidArgument(
          "backup context resolved a duplicate physical target");
    }
  }
  for (const auto& scope : requested) {
    const auto provided = provided_by_cf.find(scope.first);
    const std::set<TableBackupTableIdentity> empty;
    const auto& actual =
        provided == provided_by_cf.end() ? empty : provided->second;
    if (scope.second.first == TableBackupSelectionMode::kExplicit &&
        actual != scope.second.second) {
      return Status::InvalidArgument(
          "backup context resolved a different target set than requested");
    }
  }

  // Copy the descriptors while the context's catalog guard is live. The
  // context itself stays alive until CreateForDefaultTables() has
  // published and fsynced the backup, so its Revalidate() dynamically checks
  // every guard and pin at all data-plane checkpoints.
  TableBackupOptions effective_options = request.options;
  if (!request.scopes.empty()) {
    effective_options.all_tables =
        std::all_of(request.scopes.begin(), request.scopes.end(),
                    [](const DefaultTableBackupScope& scope) {
                      return scope.mode == TableBackupSelectionMode::kAll;
                    });
  }
  return CreateForDefaultTargets(db, default_cf, context.get(),
                                 provided_targets, effective_options, result);
}

Status TableBackupEngine::CreateForDefaultTables(
    DB* db, ColumnFamilyHandle* default_cf, TableBackupReadView* read_view,
    const std::vector<DefaultTableBackupSpec>& tables,
    const TableBackupOptions& options, TableBackupResult* result) {
  if (result != nullptr) {
    *result = TableBackupResult();
  }
  if (tables.size() > kMaxTables) {
    return Status::InvalidArgument("table backup table count exceeds limit");
  }

  std::vector<DefaultTableBackupTarget> targets;
  targets.reserve(tables.size());
  for (const auto& table : tables) {
    targets.push_back({TableBackupColumnFamily::kDefault, table.table,
                       table.schema_fingerprint});
  }
  return CreateForDefaultTargets(db, default_cf, read_view, targets, options,
                                 result);
}

Status TableBackupEngine::CreateForDefaultTargets(
    DB* db, ColumnFamilyHandle* default_cf, TableBackupReadView* read_view,
    const std::vector<DefaultTableBackupTarget>& targets,
    const TableBackupOptions& options, TableBackupResult* result) {
  if (result != nullptr) {
    *result = TableBackupResult();
  }
  if (targets.size() > kMaxTargets) {
    return Status::InvalidArgument("table backup target count exceeds limit");
  }
  std::vector<ResolvedTableBackupTarget> resolved;
  resolved.reserve(targets.size());
  for (const auto& target : targets) {
    ResolvedTableBackupTarget next;
    next.column_family = target.column_family;
    next.table = target.table;
    next.key_codec_id = kCUDescKeyLayoutTableBackupCodecId;
    next.schema_fingerprint = target.schema_fingerprint;
    next.ranges.push_back(
        MakeDefaultTableBackupRange(target.table.db_id, target.table.table_id));
    resolved.emplace_back(std::move(next));
  }
  return CreateTargets(db, default_cf, read_view, resolved, options, result);
}

Status TableBackupEngine::Create(
    DB* db, ColumnFamilyHandle* default_cf, TableBackupReadView* read_view,
    const std::vector<ResolvedTableBackupSpec>& specs,
    const TableBackupOptions& options, TableBackupResult* result) {
  return CreateTargets(db, default_cf, read_view, ExpandLegacySpecs(specs),
                       options, result);
}

Status TableBackupEngine::CreateTargets(
    DB* db, ColumnFamilyHandle* default_cf, TableBackupReadView* read_view,
    const std::vector<ResolvedTableBackupTarget>& targets,
    const TableBackupOptions& options, TableBackupResult* result) {
  if (result != nullptr) {
    *result = TableBackupResult();
  }
  if (db == nullptr || read_view == nullptr) {
    return Status::InvalidArgument("DB and backup read view are required");
  }
  Status s = ValidateColumnFamilyHandles(default_cf);
  if (!s.ok()) return s;
  s = RequireSupportedComparators(db, default_cf);
  if (!s.ok()) return s;
  if (options.backup_root.empty() ||
      options.backup_id.size() > kMaxStringSize ||
      !IsSafeBackupId(options.backup_id) || options.target_sst_size == 0) {
    return Status::InvalidArgument(
        "backup root, safe backup id, and non-zero SST size are required");
  }
  s = read_view->Revalidate();
  if (!s.ok()) return s;

  std::vector<ResolvedTableBackupTarget> normalized_targets;
  s = NormalizeTargets(db, default_cf, targets, &normalized_targets);
  if (!s.ok()) return s;

  BackupManifest manifest;
  manifest.backup_id = options.backup_id;
  manifest.snapshot_sequence = read_view->snapshot_sequence();
  manifest.snapshot_csn = read_view->snapshot_csn();
  manifest.xmin = read_view->xmin();
  manifest.all_tables = options.all_tables;
  manifest.column_families.push_back(
      MakeColumnFamilyEntry(db, default_cf, TableBackupColumnFamily::kDefault));
  for (auto& target : normalized_targets) {
    TableEntry table;
    table.target = std::move(target);
    manifest.tables.emplace_back(std::move(table));
  }

  // Validate every static field before creating the staging directory. The
  // final call in EncodeManifest repeats this check after file records have
  // been added by the scan.
  s = ValidateManifestForEncoding(manifest);
  if (!s.ok()) return s;

  Env* env = db->GetEnv();
  const std::string backup_root = TrimTrailingSlashes(options.backup_root);
  const std::string final_dir = JoinPath(backup_root, options.backup_id);
  const std::string staging_dir = final_dir + ".inprogress";

  s = env->FileExists(backup_root);
  if (s.IsNotFound()) {
    s = env->CreateDirIfMissing(backup_root);
    if (s.ok()) {
      // Persist the new backup-root directory entry before it can contain a
      // successfully published backup. Otherwise a crash can lose the root
      // even after the final root fsync reports success.
      s = FsyncDirectory(db, ParentDirectory(backup_root));
    }
  }
  if (!s.ok()) return s;
  s = env->FileExists(final_dir);
  if (s.ok()) {
    return Status::InvalidArgument("committed backup already exists");
  }
  if (!s.IsNotFound()) return s;
  s = CreateDirectory(env, staging_dir);
  if (!s.ok()) return s;

  const std::string data_dir = JoinPath(staging_dir, "data");
  s = CreateDirectory(env, data_dir);
  if (!s.ok()) return s;
  for (const auto& column_family : manifest.column_families) {
    const TableBackupColumnFamily kind = column_family.kind;
    const std::string cf_dir = JoinPath(data_dir, ColumnFamilyName(kind));
    s = CreateDirectory(env, cf_dir);
    if (!s.ok()) return s;
    for (const auto& table : manifest.tables) {
      if (table.target.column_family != kind) continue;
      s = CreateDirectory(
          env, JoinPath(cf_dir, TableDirectoryName(table.target.table)));
      if (!s.ok()) return s;
    }
  }

  for (auto& table : manifest.tables) {
    const TableBackupColumnFamily kind = table.target.column_family;
    ColumnFamilyHandle* column_family = default_cf;
    const std::string table_relative_dir =
        JoinPath(JoinPath("data", ColumnFamilyName(kind)),
                 TableDirectoryName(table.target.table));
    for (uint32_t range_ordinal = 0;
         range_ordinal < table.target.ranges.size(); ++range_ordinal) {
      s = ScanRangeToSsts(
          db, column_family, kind, read_view, options, staging_dir,
          table_relative_dir, table.target, range_ordinal,
          table.target.ranges[range_ordinal], &table.stats, &manifest);
      if (!s.ok()) return s;
    }
  }

  s = read_view->Revalidate();
  if (!s.ok()) return s;
  s = SyncBackupDataDirectories(db, staging_dir, manifest);
  if (!s.ok()) return s;
  TEST_SYNC_POINT("TableBackup::Create:AfterDataSync");

  std::string metadata;
  s = EncodeManifest(manifest, &metadata);
  if (!s.ok()) return s;
  const std::string metadata_temp =
      JoinPath(staging_dir, kBackupMetaTempFileName);
  const std::string metadata_final = JoinPath(staging_dir, kBackupMetaFileName);
  s = WriteStringToFile(env, Slice(metadata), metadata_temp,
                        true /* should_sync */);
  if (!s.ok()) return s;
  s = env->RenameFile(metadata_temp, metadata_final);
  if (!s.ok()) return s;
  s = FsyncDirectory(db, staging_dir);
  if (!s.ok()) return s;
  s = read_view->Revalidate();
  if (!s.ok()) return s;
  TEST_SYNC_POINT("TableBackup::Create:BeforePublish");
  s = env->RenameFile(staging_dir, final_dir);
  if (!s.ok()) return s;
  TEST_SYNC_POINT("TableBackup::Create:AfterPublish");
  s = FsyncDirectory(db, backup_root);
  if (!s.ok()) return s;
  TEST_SYNC_POINT("TableBackup::Create:AfterRootSync");

  if (result != nullptr) {
    result->backup_dir = final_dir;
    result->snapshot_sequence = manifest.snapshot_sequence;
    result->snapshot_csn = manifest.snapshot_csn;
    result->xmin = manifest.xmin;
    std::set<TableBackupTableIdentity> unique_tables;
    for (const auto& table : manifest.tables) {
      unique_tables.insert(table.target.table);
    }
    result->table_count = unique_tables.size();
    result->target_count = manifest.tables.size();
    result->column_family_count = manifest.column_families.size();
    result->file_count = manifest.files.size();
    result->files.push_back(kBackupMetaFileName);
    for (const auto& file : manifest.files) {
      result->files.push_back(file.relative_path);
    }
    for (const auto& table : manifest.tables) {
      result->entry_count += table.stats.entries;
      result->logical_bytes +=
          table.stats.key_bytes + table.stats.value_bytes;
    }
  }
  return Status::OK();
}

Status TableBackupEngine::Restore(DB* db, ColumnFamilyHandle* default_cf,
                                  const TableRestoreOptions& options,
                                  TableRestoreResult* result) {
  if (result != nullptr) {
    *result = TableRestoreResult();
  }
  if (db == nullptr || options.backup_dir.empty()) {
    return Status::InvalidArgument("DB and backup directory are required");
  }
  if (!options.require_pristine_column_families) {
    return Status::NotSupported(
        "table backup only restores into pristine selected column families");
  }
  Status s;

  BackupManifest manifest;
  const std::string backup_dir = TrimTrailingSlashes(options.backup_dir);
  if (backup_dir.size() >= std::string(".inprogress").size() &&
      backup_dir.compare(backup_dir.size() - std::string(".inprogress").size(),
                         std::string(".inprogress").size(),
                         ".inprogress") == 0) {
    return Status::InvalidArgument("cannot restore an in-progress backup");
  }
  s = ReadManifestFile(db->GetEnv(), backup_dir, &manifest);
  if (!s.ok()) return s;

  std::set<TableBackupTargetIdentity> selected;
  s = BuildSelection(manifest, options, &selected);
  if (!s.ok()) return s;
  s = ValidateColumnFamilyHandles(default_cf);
  if (!s.ok()) return s;
  s = RequireSupportedComparators(db, default_cf);
  if (!s.ok()) return s;
  s = CheckColumnFamilyCompatibility(
      db, default_cf, TableBackupColumnFamily::kDefault, manifest);
  if (!s.ok()) return s;
  s = ValidateManifestTableSpecs(db, default_cf, manifest, &selected);
  if (!s.ok()) return s;

  std::vector<std::string> default_files;
  std::vector<uint64_t> default_file_sizes;
  std::vector<uint32_t> default_file_crc32c;
  std::map<TableCfKey, LogicalStats> actual_summaries;
  uint64_t selected_entries = 0;
  uint64_t selected_file_count = 0;
  for (const auto& file : manifest.files) {
    if (selected.count({file.column_family, file.table}) == 0) {
      continue;
    }
    s = ValidateFileRangeReference(manifest, file);
    if (!s.ok()) return s;
    s = VerifyBackupSst(db, default_cf, backup_dir, manifest, file);
    if (!s.ok()) return s;
    CombineStats(file.stats,
                 &actual_summaries[{file.table, file.column_family}]);
    default_files.push_back(JoinPath(backup_dir, file.relative_path));
    default_file_sizes.push_back(file.file_size);
    default_file_crc32c.push_back(file.file_crc32c);
    selected_entries += file.stats.entries;
    ++selected_file_count;
  }
  s = ValidateSelectedFileSummaries(manifest, selected, actual_summaries);
  if (!s.ok()) return s;

  // The caller's offline gate is an API prerequisite. This local check is
  // repeated immediately before ingestion so stale/live files and memtable
  // entries fail closed in the phase-1 whole-CF-pristine model.
  s = CheckRestoreTargetPristine(db, default_cf);
  if (!s.ok()) return s;

  IngestExternalFileOptions ingest_options;
  ingest_options.move_files = false;
  ingest_options.snapshot_consistency = true;
  ingest_options.allow_global_seqno = false;
  ingest_options.allow_blocking_flush = false;
  ingest_options.ingest_behind = false;
  ingest_options.write_global_seqno = false;
  ingest_options.verify_checksums_before_ingest = true;
  ingest_options.verify_file_checksum = true;
  ingest_options.require_plain_sequence_zero_entries = true;

  std::vector<IngestExternalFileArg> args;
  if (!default_files.empty()) {
    IngestExternalFileArg arg;
    arg.column_family = default_cf;
    arg.external_files = std::move(default_files);
    arg.expected_file_sizes = std::move(default_file_sizes);
    arg.expected_file_crc32c = std::move(default_file_crc32c);
    arg.options = ingest_options;
    args.emplace_back(std::move(arg));
  }

  if (!args.empty()) {
    TEST_SYNC_POINT("TableBackup::Restore:BeforeIngest");
    s = db->IngestExternalFiles(args);
    if (!s.ok()) return s;
    TEST_SYNC_POINT("TableBackup::Restore:AfterIngest");
  }

  if (result != nullptr) {
    std::set<TableBackupTableIdentity> unique_tables;
    std::set<TableBackupColumnFamily> selected_cfs;
    for (const auto& target : selected) {
      unique_tables.insert(target.table);
      selected_cfs.insert(target.column_family);
    }
    result->table_count = unique_tables.size();
    result->target_count = selected.size();
    result->column_family_count = selected_cfs.size();
    result->file_count = selected_file_count;
    result->entry_count = selected_entries;
  }
  return Status::OK();
}

Status TableBackupEngine::Restore(DB* db, ColumnFamilyHandle* default_cf,
                                  const TableRestoreOptions& options,
                                  const TableBackupRecordVisitor& visitor,
                                  TableRestoreResult* result) {
  if (result != nullptr) *result = TableRestoreResult();
  if (db == nullptr || options.backup_dir.empty() || !visitor) {
    return Status::InvalidArgument(
        "DB, backup directory, and record visitor are required");
  }

  const std::string backup_dir = TrimTrailingSlashes(options.backup_dir);
  if (backup_dir.size() >= std::string(".inprogress").size() &&
      backup_dir.compare(backup_dir.size() - std::string(".inprogress").size(),
                         std::string(".inprogress").size(),
                         ".inprogress") == 0) {
    return Status::InvalidArgument("cannot restore an in-progress backup");
  }

  BackupManifest manifest;
  Status s = ReadManifestFile(db->GetEnv(), backup_dir, &manifest);
  if (!s.ok()) return s;
  std::set<TableBackupTargetIdentity> selected;
  s = BuildSelection(manifest, options, &selected);
  if (!s.ok()) return s;
  s = ValidateColumnFamilyHandles(default_cf);
  if (!s.ok()) return s;
  s = RequireSupportedComparators(db, default_cf);
  if (!s.ok()) return s;
  s = CheckColumnFamilyCompatibility(
      db, default_cf, TableBackupColumnFamily::kDefault, manifest);
  if (!s.ok()) return s;
  s = ValidateManifestTableSpecs(db, default_cf, manifest, &selected);
  if (!s.ok()) return s;

  // Verify every selected file before exposing any data to the caller.
  std::vector<const FileEntry*> files;
  std::map<TableCfKey, LogicalStats> actual_summaries;
  for (const auto& file : manifest.files) {
    if (selected.count({file.column_family, file.table}) == 0) continue;
    s = ValidateFileRangeReference(manifest, file);
    if (!s.ok()) return s;
    s = VerifyBackupSst(db, default_cf, backup_dir, manifest, file);
    if (!s.ok()) return s;
    CombineStats(file.stats,
                 &actual_summaries[{file.table, file.column_family}]);
    files.push_back(&file);
  }
  s = ValidateSelectedFileSummaries(manifest, selected, actual_summaries);
  if (!s.ok()) return s;

  uint64_t entries = 0;
  for (const FileEntry* file : files) {
    SstFileReader reader(db->GetOptions(default_cf));
    s = reader.Open(JoinPath(backup_dir, file->relative_path));
    if (!s.ok()) return s;
    std::unique_ptr<Iterator> iterator(reader.NewIterator(ReadOptions()));
    if (iterator == nullptr) {
      return Status::Corruption("cannot create backup SST iterator");
    }
    const TableBackupTargetIdentity identity{file->column_family, file->table};
    for (iterator->SeekToFirst(); iterator->Valid(); iterator->Next()) {
      s = visitor(identity, iterator->key(), iterator->value());
      if (!s.ok()) return s;
      ++entries;
    }
    s = iterator->status();
    if (!s.ok()) return s;
  }

  if (result != nullptr) {
    std::set<TableBackupTableIdentity> tables;
    std::set<TableBackupColumnFamily> column_families;
    for (const auto& target : selected) {
      tables.insert(target.table);
      column_families.insert(target.column_family);
    }
    result->table_count = tables.size();
    result->target_count = selected.size();
    result->column_family_count = column_families.size();
    result->file_count = files.size();
    result->entry_count = entries;
  }
  return Status::OK();
}

Status NewDBSnapshotTableBackupReadView(
    DB* db, const ReadOptions& base_read_options,
    std::unique_ptr<TableBackupReadView>* read_view) {
  if (db == nullptr || read_view == nullptr) {
    return Status::InvalidArgument("DB and read-view output are required");
  }
  read_view->reset();
  if (base_read_options.snapshot != nullptr) {
    return Status::InvalidArgument(
        "snapshot read-view factory owns its DB snapshot");
  }
  const Snapshot* snapshot = db->GetSnapshot();
  if (snapshot == nullptr) {
    return Status::NotSupported("DB cannot create a snapshot read view");
  }
  read_view->reset(
      new DBSnapshotTableBackupReadView(db, base_read_options, snapshot));
  return Status::OK();
}

Status TransactionDB::NewTableBackupContextProvider(
    const GaussdbTableBackupProviderOptions&,
    std::unique_ptr<TableBackupContextProvider>* provider) {
  if (provider != nullptr) provider->reset();
  return Status::NotSupported("table backup provider requires GaussdbTxnDB");
}

Status GaussdbTxnDB::NewTableBackupContextProvider(
    const GaussdbTableBackupProviderOptions& options,
    std::unique_ptr<TableBackupContextProvider>* provider) {
  if (provider == nullptr)
    return Status::InvalidArgument("provider output is null");
  provider->reset();
  if (!options.acquire_source ||
      options.publication_drain_timeout_ms >
          static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) ||
      (options.protection != GaussdbTableBackupProtection::kLocalConservative &&
       options.protection != GaussdbTableBackupProtection::kUpstreamManaged)) {
    return Status::InvalidArgument("invalid GaussDB backup provider options");
  }
  provider->reset(new GuardedGaussdbBackupProvider(this, options));
  return Status::OK();
}

Status NewGaussdbTableBackupContextProvider(
    TransactionDB* db, const GaussdbTableBackupProviderOptions& options,
    std::unique_ptr<TableBackupContextProvider>* provider) {
  if (provider != nullptr) provider->reset();
  if (db == nullptr || provider == nullptr) {
    return Status::InvalidArgument("DB and provider output are required");
  }
  return db->NewTableBackupContextProvider(options, provider);
}

Status NewGaussdbTableBackupReadView(
    TransactionDB* db, Transaction* transaction,
    const ReadOptions& base_read_options,
    std::unique_ptr<TableBackupReadView>* read_view) {
  if (db == nullptr || transaction == nullptr || read_view == nullptr) {
    return Status::InvalidArgument(
        "GaussDB, transaction, and read-view output are required");
  }
  read_view->reset();
  SequenceNumber snapshot_sequence = 0;
  Status s = transaction->ValidateTableBackupReadView(
      db, base_read_options, kMaxSequenceNumber, &snapshot_sequence);
  if (!s.ok()) return s;
  read_view->reset(new GaussdbTableBackupReadView(
      db, transaction, base_read_options, snapshot_sequence));
  return Status::OK();
}

TableBackupKeyRange MakeDefaultTableBackupRange(uint32_t db_id,
                                                uint32_t table_id) {
  std::string prefix(2 * sizeof(uint32_t), '\0');
  for (size_t i = 0; i < sizeof(uint32_t); ++i) {
    prefix[i] = static_cast<char>(db_id >> ((sizeof(uint32_t) - i - 1) * 8));
    prefix[sizeof(uint32_t) + i] =
        static_cast<char>(table_id >> ((sizeof(uint32_t) - i - 1) * 8));
  }
  TableBackupKeyRange range;
  range.begin = prefix;
  range.end = prefix;
  for (size_t i = range.end.size(); i > 0; --i) {
    const unsigned char byte = static_cast<unsigned char>(range.end[i - 1]);
    if (byte != std::numeric_limits<unsigned char>::max()) {
      range.end[i - 1] = static_cast<char>(byte + 1);
      range.end.resize(i);
      return range;
    }
  }
  range.end.clear();
  range.end_is_infinite = true;
  return range;
}

namespace {
uint32_t DecodeBackupBigEndian32(const char* data) {
  uint32_t value = 0;
  for (int i = 0; i < 4; ++i) {
    value = (value << 8) | static_cast<unsigned char>(data[i]);
  }
  return value;
}
}  // namespace

bool TablePrefixKeyBelongsToTable(
    const Slice& key, const TableBackupTableIdentity& table) {
  constexpr size_t kTablePrefixSize = 2 * sizeof(uint32_t);
  if (key.size() < kTablePrefixSize) return false;
  const uint32_t db_id = DecodeBackupBigEndian32(key.data());
  const uint32_t table_id =
      DecodeBackupBigEndian32(key.data() + sizeof(uint32_t));
  return db_id == table.db_id && table_id == table.table_id;
}

bool CUDescKeyBelongsToTable(const Slice& key,
                             const TableBackupTableIdentity& table) {
  constexpr size_t kCUDescKeySize =
      2 * sizeof(uint32_t) + sizeof(uint64_t);
  return key.size() == kCUDescKeySize &&
         TablePrefixKeyBelongsToTable(key, table);
}

}  // namespace ROCKSDB_NAMESPACE
