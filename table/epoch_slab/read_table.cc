// Copyright (c) 2011-present, Facebook, Inc. All rights reserved.
// Licensed under the Apache 2.0 License (see LICENSE.Apache).
#include "table/epoch_slab/read_table.h"

#include <atomic>
#include <limits>
#include <optional>

#include "db/pinned_iterators_manager.h"
#include "db/read_callback.h"
#include "file/random_access_file_reader.h"
#include "memory/arena.h"
#include "monitoring/perf_context_imp.h"
#include "rocksdb/snapshot.h"
#include "rocksdb/utilities/options_type.h"
#include "table/block_based/block.h"
#include "table/block_based/block_builder.h"
#include "table/epoch_slab/read_amq.h"
#include "table/epoch_slab/read_capsule.h"
#include "table/epoch_slab/read_hash_protocol.h"
#include "table/epoch_slab/read_head_directory.h"
#include "table/meta_blocks.h"
#include "table/table_reader.h"
#include "test_util/sync_point.h"
#include "util/coding.h"
#include "util/compression.h"
#include "util/crc32c.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {

template <bool kBytewise>
static Status FindReadTablePointImpl(const Slice& block, const Slice& target,
                                     IterKey* key, Slice* value, uint64_t* tag,
                                     bool* matched,
                                     const Comparator* comparator) {
  PERF_TIMER_GUARD(block_seek_nanos);
  *matched = false;
  *value = Slice();
  *tag = 0;
  key->Clear();
  const auto compare_user = [&](const Slice& stored) {
    if constexpr (kBytewise)
      return stored.compare(target);
    else
      return comparator->Compare(stored, target);
  };
  if (block.size() < 8 || block.size() > UINT32_MAX)
    return Status::Corruption("Route point block footer");
  const uint32_t count = DecodeFixed32(block.data() + block.size() - 4);
  // Route's builder emits only binary restart blocks, never a hash footer.
  if (count > (block.size() - 4) / 4)
    return Status::Corruption("Route point restart count");
  const size_t restart_offset = block.size() - 4 - size_t(count) * 4;
  if (count == 0 || restart_offset == 0) return Status::OK();
  const char* const limit = block.data() + restart_offset;
  auto restart = [&](uint32_t index) {
    return DecodeFixed32(limit + size_t(index) * 4);
  };
  auto decode = [&](uint32_t offset, uint32_t* shared, uint32_t* suffix,
                    uint32_t* length) -> const char* {
    if (offset >= restart_offset || restart_offset - offset < 3)
      return nullptr;
    const char* p = block.data() + offset;
    *shared = static_cast<unsigned char>(p[0]);
    *suffix = static_cast<unsigned char>(p[1]);
    *length = static_cast<unsigned char>(p[2]);
    if ((*shared | *suffix | *length) < 128) p += 3;
    else {
      p = GetVarint32Ptr(p, limit, shared);
      if (!p) return nullptr;
      p = GetVarint32Ptr(p, limit, suffix);
      if (!p) return nullptr;
      p = GetVarint32Ptr(p, limit, length);
      if (!p) return nullptr;
    }
    if (uint64_t(*suffix) + *length > uint64_t(limit - p)) return nullptr;
    return p;
  };
  // Equal restart keys can be old versions. Select the last strictly smaller
  // user-key anchor, identical to the full reader's chain-head algorithm.
  int64_t left = -1, right = count - 1;
  while (left != right) {
    const int64_t mid = left + (right - left + 1) / 2;
    uint32_t shared, suffix, length;
    const char* p = decode(restart(static_cast<uint32_t>(mid)),
                           &shared, &suffix, &length);
    if (!p || shared != 0 || suffix < 8)
      return Status::Corruption("Route point restart entry");
    PERF_COUNTER_ADD(user_key_comparison_count, 1);
    if (compare_user(Slice(p, suffix - 8)) < 0)
      left = mid;
    else right = mid - 1;
  }
  uint32_t offset = restart(left < 0 ? 0 : static_cast<uint32_t>(left));
  bool first = true;
  while (offset < restart_offset) {
    uint32_t shared, suffix, length;
    const char* p = decode(offset, &shared, &suffix, &length);
    if (!p || (first && shared != 0) || shared > key->Size() ||
        uint64_t(shared) + suffix < 8)
      return Status::Corruption("Route point entry");
    if (shared == 0) key->SetInternalKey(Slice(p, suffix), false);
    else key->TrimAppend(shared, p, suffix);
    // The initial anchor was already proven smaller by its full user key.
    if (!first || left < 0) {
      PERF_COUNTER_ADD(user_key_comparison_count, 1);
      const int compare = compare_user(key->GetUserKey());
      if (compare >= 0) {
        if (compare == 0) {
          // The Route hash/AMQ protocol requires byte-exact key identity.
          // A comparator that declares no aliases must honour that contract.
          if constexpr (!kBytewise) {
            if (key->GetUserKey() != target)
              return Status::Corruption(
                  "Route comparator key identity mismatch");
          }
          *tag = DecodeFixed64(key->GetKey().data() + key->Size() - 8);
          if (!IsExtendedValueType(static_cast<ValueType>(*tag & 255)))
            return Status::Corruption("Route point internal key type");
          *value = Slice(p + suffix, length);
          *matched = true;
        }
        return Status::OK();
      }
    }
    first = false;
    offset = static_cast<uint32_t>(p + suffix + length - block.data());
  }
  return Status::OK();
}

Status FindReadTablePoint(const Slice& block, const Slice& target, IterKey* key,
                          Slice* value, uint64_t* tag, bool* matched,
                          const Comparator* comparator) {
  if (comparator == BytewiseComparator())
    return FindReadTablePointImpl<true>(block, target, key, value, tag, matched,
                                        comparator);
  return FindReadTablePointImpl<false>(block, target, key, value, tag, matched,
                                       comparator);
}

namespace {
// A request can outlive one table-cache handle. Address reuse must not reuse
// that reader's AMQ admission. Saturate permanently rather than wrap IDs.
uint64_t NextReaderIdentity() {
  static std::atomic<uint64_t> next{1};
  uint64_t current = next.load(std::memory_order_relaxed);
  while (current != std::numeric_limits<uint64_t>::max()) {
    if (next.compare_exchange_weak(current, current + 1,
                                  std::memory_order_relaxed)) return current;
  }
  return 0;
}

constexpr size_t kFooterSize = 64;
constexpr uint32_t kFormat = 2;
constexpr size_t kTrailerSize = 5;
constexpr uint64_t kCatalogMagic = 0x3241544352545252ULL;
struct Extent {
  uint64_t offset = 0;
  uint64_t size = 0;
};
struct Footer {
  Extent directory, amq, catalog;
};
struct Catalog {
  std::shared_ptr<TableProperties> properties =
      std::make_shared<TableProperties>();
  ReadHashProtocol protocol;
  uint64_t hash_generation = 0;
  Extent ranges;
  uint32_t range_checksum = 0;
  uint64_t coefficient_nonce = 0;
  Extent capsule;
  ReadCapsuleBinding binding;
  bool bottom = false;
};

Status ReadBytes(RandomAccessFileReader* file, const ReadOptions& ro,
                 Extent extent, std::string* output) {
  if (extent.size > std::numeric_limits<size_t>::max()) {
    return Status::Corruption("Route SST extent too large");
  }
  output->resize(static_cast<size_t>(extent.size));
  IOOptions io;
  Status s = file->PrepareIOOptions(ro, io);
  if (!s.ok()) return s;
  Slice result;
  s = file->Read(io, extent.offset, output->size(), &result, output->data(),
                 nullptr, ro.rate_limiter_priority);
  if (!s.ok()) return s;
  if (result.size() != output->size()) {
    return Status::Corruption("Truncated Route SST extent");
  }
  if (result.data() != output->data())
    output->assign(result.data(), result.size());
  return Status::OK();
}

Status ReadFooter(RandomAccessFileReader* file, uint64_t size, Footer* result) {
  if (size < kFooterSize)
    return Status::Corruption("Truncated Route SST footer");
  std::string encoded;
  Status s = ReadBytes(file, ReadOptions(), {size - kFooterSize, kFooterSize},
                       &encoded);
  if (!s.ok()) return s;
  if (DecodeFixed64(encoded.data() + 56) != kRouteReadTableMagic ||
      DecodeFixed32(encoded.data() + 48) != kFormat) {
    return Status::Corruption("Unsupported Route SST format");
  }
  uint32_t crc = crc32c::Value(encoded.data(), 52);
  crc = crc32c::Extend(crc, encoded.data() + 56, 8);
  if (crc != DecodeFixed32(encoded.data() + 52)) {
    return Status::Corruption("Route SST footer checksum");
  }
  Extent* extents[] = {&result->directory, &result->amq, &result->catalog};
  uint64_t previous_end = 0;
  for (unsigned i = 0; i < 3; ++i) {
    Extent e{DecodeFixed64(encoded.data() + i * 16),
             DecodeFixed64(encoded.data() + i * 16 + 8)};
    if (e.size == 0 || e.offset < previous_end ||
        e.offset > size - kFooterSize ||
        e.size > size - kFooterSize - e.offset) {
      return Status::Corruption("Route SST footer extent");
    }
    *extents[i] = e;
    previous_end = e.offset + e.size;
  }
  if (previous_end != size - kFooterSize) {
    return Status::Corruption("Route SST trailing catalog");
  }
  return Status::OK();
}

void EncodeCatalog(const Catalog& c, std::string* output) {
  output->clear();
  PutFixed64(output, kCatalogMagic);
  PutFixed32(output, kFormat);
  PutFixed32(output, static_cast<uint32_t>(c.properties->column_family_id));
  PutFixed32(output, static_cast<uint32_t>(c.protocol.algorithm()));
  PutFixed32(output, c.protocol.normalization_id);
  PutFixed64(output, c.hash_generation);
  for (auto key : c.protocol.keys()) PutFixed64(output, key);
  const TableProperties& p = *c.properties;
  const uint64_t fields[] = {
      p.orig_file_number, p.data_size,           p.raw_key_size,
      p.raw_value_size,   p.num_data_blocks,     p.num_entries,
      p.num_deletions - p.num_range_deletions, p.num_range_deletions, p.creation_time,
      p.oldest_key_time,  p.file_creation_time,  p.num_filter_entries,
      c.ranges.offset,    c.ranges.size};
  for (auto field : fields) PutFixed64(output, field);
  PutFixed32(output, c.range_checksum);
  PutFixed64(output, c.coefficient_nonce);
  PutFixed64(output, c.capsule.offset);
  PutFixed64(output, c.capsule.size);
  PutFixed32(output, static_cast<uint32_t>(c.binding.logical_level));
  PutFixed64(output, c.binding.logical_partition);
  PutFixed64(output, c.binding.fifo_lineage);
  PutFixed32(output, c.binding.projection_scopes);
  PutFixed32(output, c.binding.coverage_begin);
  PutFixed32(output, c.binding.coverage_count);
  PutFixed32(output, c.bottom ? 1 : 0);
  const std::string* strings[] = {
      &p.comparator_name, &p.column_family_name, &p.db_id,
      &p.db_session_id,   &p.compression_name};
  for (auto str : strings) PutLengthPrefixedSlice(output, Slice(*str));
  PutVarint32(output,
              static_cast<uint32_t>(p.user_collected_properties.size()));
  for (const auto& entry : p.user_collected_properties) {
    PutLengthPrefixedSlice(output, Slice(entry.first));
    PutLengthPrefixedSlice(output, Slice(entry.second));
  }
  PutFixed32(output, crc32c::Value(output->data(), output->size()));
}

Status DecodeCatalog(const Slice& encoded, Catalog* c) {
  constexpr size_t kFixedSize = 240;
  if (encoded.size() < kFixedSize + 4 ||
      DecodeFixed64(encoded.data()) != kCatalogMagic ||
      DecodeFixed32(encoded.data() + 8) != kFormat ||
      crc32c::Value(encoded.data(), encoded.size() - 4) !=
          DecodeFixed32(encoded.data() + encoded.size() - 4)) {
    return Status::Corruption("Route SST catalog header/checksum");
  }
  const uint32_t algorithm = DecodeFixed32(encoded.data() + 16);
  if (algorithm != 3) return Status::NotSupported("Route SST hash algorithm");
  auto& p = *c->properties;
  p.column_family_id = DecodeFixed32(encoded.data() + 12);
  c->protocol.cf_id = static_cast<uint32_t>(p.column_family_id);
  c->protocol.normalization_id = DecodeFixed32(encoded.data() + 20);
  c->hash_generation = DecodeFixed64(encoded.data() + 24);
  std::array<uint64_t, 4> keys;
  for (unsigned i = 0; i < 4; ++i)
    keys[i] = DecodeFixed64(encoded.data() + 32 + i * 8);
  c->protocol.SetKeys(keys);
  uint64_t* fields[] = {
      &p.orig_file_number, &p.data_size,           &p.raw_key_size,
      &p.raw_value_size,   &p.num_data_blocks,     &p.num_entries,
      &p.num_deletions,    &p.num_range_deletions, &p.creation_time,
      &p.oldest_key_time,  &p.file_creation_time,  &p.num_filter_entries,
      &c->ranges.offset,   &c->ranges.size};
  for (unsigned i = 0; i < 14; ++i)
    *fields[i] = DecodeFixed64(encoded.data() + 64 + i * 8);
  // The v2 catalog stores POINT deletion count; TableProperties follows the
  // native contract and includes range deletions as well. Keep the wire
  // encoding unchanged and normalize both freshly built and existing SSTs.
  if (p.num_range_deletions > p.num_entries ||
      p.num_deletions > p.num_entries - p.num_range_deletions)
    return Status::Corruption("Route SST deletion statistics");
  p.num_deletions += p.num_range_deletions;
  c->range_checksum = DecodeFixed32(encoded.data() + 176);
  c->coefficient_nonce = DecodeFixed64(encoded.data() + 180);
  Slice tail(encoded.data() + kFixedSize, encoded.size() - kFixedSize - 4);
  c->capsule = {DecodeFixed64(encoded.data() + 188),
                DecodeFixed64(encoded.data() + 196)};
  auto& binding = c->binding;
  binding.cf_id = static_cast<uint32_t>(p.column_family_id);
  binding.file_number = p.orig_file_number;
  binding.format_generation = kFormat;
  binding.hash_protocol_generation = c->hash_generation;
  binding.logical_level = static_cast<int32_t>(DecodeFixed32(encoded.data() + 204));
  binding.logical_partition = DecodeFixed64(encoded.data() + 208);
  binding.fifo_lineage = DecodeFixed64(encoded.data() + 216);
  binding.projection_scopes = DecodeFixed32(encoded.data() + 224);
  binding.coverage_begin = DecodeFixed32(encoded.data() + 228);
  binding.coverage_count = DecodeFixed32(encoded.data() + 232);
  const uint32_t flags = DecodeFixed32(encoded.data() + 236);
  if (flags > 1 || binding.projection_scopes == 0 ||
      binding.projection_scopes > 32768 || binding.coverage_count == 0 ||
      binding.coverage_begin >= binding.projection_scopes ||
      binding.coverage_count > binding.projection_scopes - binding.coverage_begin)
    return Status::Corruption("Route SST creation scope/role");
  c->bottom = flags != 0;
  binding.point_complete = !c->bottom;
  binding.range_complete = true;
  binding.range_offset = c->ranges.offset;
  binding.range_length = c->ranges.size;
  binding.range_checksum = c->range_checksum;
  std::string* strings[] = {
      &p.comparator_name, &p.column_family_name, &p.db_id,
      &p.db_session_id,   &p.compression_name};
  for (auto str : strings) {
    Slice value;
    if (!GetLengthPrefixedSlice(&tail, &value))
      return Status::Corruption("Route SST catalog string");
    str->assign(value.data(), value.size());
  }
  uint32_t count;
  if (!GetVarint32(&tail, &count) || count > tail.size() / 2) {
    return Status::Corruption("Route SST catalog properties");
  }
  for (uint32_t i = 0; i < count; ++i) {
    Slice key, value;
    if (!GetLengthPrefixedSlice(&tail, &key) ||
        !GetLengthPrefixedSlice(&tail, &value) ||
        !p.user_collected_properties.emplace(key.ToString(), value.ToString())
             .second) {
      return Status::Corruption("Route SST catalog property");
    }
  }
  if (!tail.empty())
    return Status::Corruption("Route SST catalog trailing bytes");
  p.format_version = kFormat;
  return Status::OK();
}

Status ValidateCapsuleExtent(const Footer& footer, const Catalog& catalog) {
  if (catalog.capsule.size < 108 ||
      catalog.capsule.offset != footer.amq.offset + footer.amq.size ||
      catalog.capsule.offset > footer.catalog.offset ||
      catalog.capsule.size != footer.catalog.offset - catalog.capsule.offset)
    return Status::Corruption("Route SST capsule extent");
  return Status::OK();
}

Status ValidateOptions(const RouteReadTableOptions& o, const Comparator* cmp) {
  if (o.block_size < 1024 || o.block_size > 65536 || o.prepared_columns > 16 ||
      o.upper_columns == 0 || o.bottom_columns == 0 ||
      o.upper_columns > o.prepared_columns ||
      o.bottom_columns > o.prepared_columns || o.source_class_bits > 32 || o.hash_generation == 0 ||
      o.hash_keys == std::array<uint64_t, 4>{{0, 0, 0, 0}}) {
    return Status::InvalidArgument("Route SST block/column/hash configuration");
  }
  if (cmp->timestamp_size() != 0 ||
      cmp->CanKeysWithDifferentByteContentsBeEqual()) {
    return Status::NotSupported(
        "Route SST requires byte-consistent keys without timestamps");
  }
  return Status::OK();
}

ReadHashProtocol CoefficientProtocol(const ReadHashProtocol& original) {
  ReadHashProtocol result;
  result.cf_id = original.cf_id;
  result.normalization_id = original.normalization_id;
  const auto& k = original.keys();
  result.SetKeys({{k[2], k[3], k[0], k[1]}});
  return result;
}

uint64_t FileMaterial(ReadHashProtocol::Material material,
                      const ReadHashProtocol& rehash, uint64_t nonce,
                      const Slice& key) {
  if (nonce != 0) {
    std::string message;
    message.reserve(8 + key.size());
    PutFixed64(&message, nonce);
    message.append(key.data(), key.size());
    material.coefficient = rehash.Hash(message).coefficient;
  }
  return material.Pack48x16();
}
uint64_t FileMaterial(const ReadHashProtocol& original,
                      const ReadHashProtocol& rehash, uint64_t nonce,
                      const Slice& key) {
  return FileMaterial(original.Hash(key), rehash, nonce, key);
}

Status ReadFrameContents(RandomAccessFileReader* file,
                         const ImmutableOptions& ioptions,
                         const ReadOptions& ro, Extent e,
                         BlockContents* contents,
                         uint32_t* checksum = nullptr,
                         char* scratch = nullptr, size_t scratch_size = 0) {
  if (e.size < kTrailerSize || e.size > std::numeric_limits<size_t>::max())
    return Status::Corruption("Route SST frame size");
  // Read fills the entire frame before any byte is examined. Value-initialized
  // make_unique<char[]> redundantly clears every data block on every Get.
  std::unique_ptr<char[]> owned;
  char* bytes = scratch;
  if (!bytes || e.size > scratch_size) {
    owned.reset(new char[static_cast<size_t>(e.size)]);
    bytes = owned.get();
  }
  IOOptions io;
  Status s = file->PrepareIOOptions(ro, io);
  if (!s.ok()) return s;
  Slice result;
  s = file->Read(io, e.offset, static_cast<size_t>(e.size), &result,
                 bytes, nullptr, ro.rate_limiter_priority);
  if (!s.ok()) return s;
  if (result.size() != e.size)
    return Status::Corruption("Route SST truncated frame");
  if (result.data() != bytes)
    memcpy(bytes, result.data(), result.size());
  const size_t payload_size = static_cast<size_t>(e.size) - kTrailerSize;
  if (checksum)
    *checksum = crc32c::Unmask(DecodeFixed32(bytes + payload_size + 1));
  if (ro.verify_checksums &&
      crc32c::Unmask(DecodeFixed32(bytes + payload_size + 1)) !=
          crc32c::Value(bytes, payload_size + 1)) {
    return Status::Corruption("Route SST frame checksum");
  }
  CompressionType type = static_cast<CompressionType>(
      static_cast<unsigned char>(bytes[payload_size]));
  if (type == kNoCompression) {
    *contents = owned ? BlockContents(std::move(owned), payload_size) :
                        BlockContents(Slice(bytes, payload_size));
#ifndef NDEBUG
    contents->has_trailer = true;
#endif
  } else {
    UncompressionContext context(type);
    UncompressionInfo info(context, UncompressionDict::GetEmptyDict(), type);
    s = UncompressSerializedBlock(info, bytes, payload_size, contents, 5,
                                  ioptions);
    if (!s.ok()) return s;
  }
  return Status::OK();
}

Status ReadFrame(RandomAccessFileReader* file, const ImmutableOptions& ioptions,
                 const ReadOptions& ro, Extent e, std::unique_ptr<Block>* block,
                 uint32_t* checksum = nullptr) {
  BlockContents contents;
  Status s = ReadFrameContents(file, ioptions, ro, e, &contents, checksum);
  if (s.ok()) *block = std::make_unique<Block>(std::move(contents));
  return s;
}

class RouteBuilder final : public TableBuilder {
 public:
  RouteBuilder(const TableBuilderOptions& b, const RouteReadTableOptions& o,
               WritableFileWriter* file)
      : options_(o),
        ioptions_(b.ioptions),
        comparator_(b.internal_comparator),
        file_(file),
        directory_(comparator_.user_comparator()),
        data_(16),
        ranges_(1),
        compression_(b.compression_type),
        compression_options_(b.compression_opts),
        compression_context_(compression_) {
    status_ = ValidateOptions(o, comparator_.user_comparator());
    if (b.ioptions.merge_operator || b.compression_opts.max_dict_bytes != 0 ||
        b.compression_opts.parallel_threads > 1) {
      status_ = Status::NotSupported(
          "Route SST merge/dictionary/parallel compression");
    }
    catalog_.protocol.cf_id = b.column_family_id;
    catalog_.protocol.normalization_id = o.normalization_id;
    catalog_.protocol.SetKeys(o.hash_keys);
    catalog_.hash_generation = o.hash_generation;
    auto& p = *catalog_.properties;
    p.column_family_id = b.column_family_id;
    p.column_family_name = b.column_family_name;
    p.comparator_name = comparator_.user_comparator()->Name();
    p.orig_file_number = b.cur_file_num;
    p.db_id = b.db_id;
    p.db_session_id = b.db_session_id;
    p.creation_time = b.oldest_key_time;
    p.oldest_key_time = b.oldest_key_time;
    p.file_creation_time = b.file_creation_time;
    p.format_version = kFormat;
    p.compression_name = CompressionTypeToString(compression_);
    context_ = b.route_read_context;
    auto& binding = catalog_.binding;
    if (context_) {
      binding = context_->binding;
      catalog_.bottom = context_->bottom;
      if (binding.cf_id != b.column_family_id ||
          (binding.file_number != 0 && binding.file_number != b.cur_file_num) ||
          binding.hash_protocol_generation != o.hash_generation ||
          (!catalog_.bottom && !context_->scope_for_key))
        status_ = Status::InvalidArgument("Route SST output context namespace");
    } else {
      binding.cf_id = b.column_family_id;
      binding.hash_protocol_generation = o.hash_generation;
      binding.logical_level = b.level_at_creation;
      binding.projection_scopes = binding.coverage_count = 1;
      catalog_.bottom = b.level_at_creation == b.ioptions.num_levels - 1;
    }
    binding.file_number = b.cur_file_num;
    binding.format_generation = kFormat;
    binding.point_complete = !catalog_.bottom;
    binding.range_complete = true;
    if (binding.projection_scopes == 0 || binding.projection_scopes > 32768 ||
        binding.coverage_count == 0 ||
        binding.coverage_begin >= binding.projection_scopes ||
        binding.coverage_count > binding.projection_scopes - binding.coverage_begin)
      status_ = Status::InvalidArgument("Route SST output context coverage");
    capsule_ = ReadCapsuleBuilder(binding.projection_scopes);
  }
  ~RouteBuilder() override {
    assert(closed_);
    status_.PermitUncheckedError();
    io_status_.PermitUncheckedError();
  }
  void Add(const Slice& key, const Slice& value) override {
    assert(!closed_);
    if (!status_.ok()) return;
    ParsedInternalKey parsed;
    status_ = ParseInternalKey(key, &parsed, false);
    if (!status_.ok()) return;
    if (parsed.user_key.size() > (1U << 20)) {
      status_ = Status::InvalidArgument("Route SST user key exceeds 1 MiB");
      return;
    }
    if (parsed.type == kTypeRangeDeletion) {
      if (!last_range_.empty() && comparator_.Compare(last_range_, key) >= 0) {
        status_ = Status::InvalidArgument("Route SST range keys out of order");
        return;
      }
      ranges_.Add(key, value);
      last_range_.assign(key.data(), key.size());
      ++catalog_.properties->num_range_deletions;
      ++catalog_.properties->num_deletions;
      ++catalog_.properties->num_entries;
      catalog_.properties->raw_key_size += key.size();
      catalog_.properties->raw_value_size += value.size();
      return;
    }
    if (parsed.type != kTypeValue && parsed.type != kTypeDeletion &&
        parsed.type != kTypeSingleDeletion) {
      status_ = Status::NotSupported("Route SST point value type");
      return;
    }
    if (!last_internal_.empty() &&
        comparator_.Compare(last_internal_, key) >= 0) {
      status_ = Status::InvalidArgument("Route SST point keys out of order");
      return;
    }
    const bool new_key =
        last_internal_.empty() || comparator_.user_comparator()->Compare(
                                      last_user_, parsed.user_key) != 0;
    if (new_key) {
      const auto material = catalog_.protocol.Hash(parsed.user_key);
      uint64_t packed = material.Pack48x16();
      TEST_SYNC_POINT_CALLBACK("RouteReadTableBuilder::Material", &packed);
      materials_.push_back(packed);
      if (!catalog_.bottom) {
        const uint32_t scope = context_
            ? context_->scope_for_key(parsed.user_key, material.identity()) : 0;
        const auto& binding = catalog_.binding;
        if (scope < binding.coverage_begin ||
            scope - binding.coverage_begin >= binding.coverage_count) {
          status_ = Status::InvalidArgument("Route SST key outside output scope");
          return;
        }
        status_ = capsule_.Add(scope, material.identity());
        if (!status_.ok()) return;
      }
      if (!block_heads_) first_head_.assign(parsed.user_key.data(), parsed.user_key.size());
      last_head_.assign(parsed.user_key.data(), parsed.user_key.size());
      block_heads_ = true;
      last_user_.assign(parsed.user_key.data(), parsed.user_key.size());
    }
    data_.Add(key, value);
    last_internal_.assign(key.data(), key.size());
    auto& p = *catalog_.properties;
    ++p.num_entries;
    p.num_deletions += parsed.type != kTypeValue;
    p.raw_key_size += key.size();
    p.raw_value_size += value.size();
    if (data_.CurrentSizeEstimate() >= options_.block_size) FlushData();
  }
  Status status() const override { return status_; }
  IOStatus io_status() const override { return io_status_; }
  uint64_t NumEntries() const override {
    return catalog_.properties->num_entries;
  }
  uint64_t FileSize() const override { return file_->GetFileSize(); }
  uint64_t EstimatedFileSize() const override {
    return FileSize() + data_.CurrentSizeEstimate() +
           ranges_.CurrentSizeEstimate() +
           materials_.size() * options_.prepared_columns / 8 + kFooterSize;
  }
  TableProperties GetTableProperties() const override {
    return *catalog_.properties;
  }
  std::string GetFileChecksum() const override {
    return file_->GetFileChecksum();
  }
  const char* GetFileChecksumFuncName() const override {
    return file_->GetFileChecksumFuncName();
  }
  void Abandon() override { closed_ = true; }
  Status Finish() override {
    assert(!closed_);
    FlushData();
    closed_ = true;
    if (!status_.ok()) return status_;
    status_ = directory_.Finish();
    if (!status_.ok()) return status_;
    catalog_.properties->data_size = FileSize();
    if (catalog_.properties->num_range_deletions != 0) {
      catalog_.ranges = WriteFrame(ranges_.Finish(), false);
      catalog_.range_checksum = last_frame_checksum_;
      if (!status_.ok()) return status_;
    }
    auto& binding = catalog_.binding;
    binding.range_offset = catalog_.ranges.offset;
    binding.range_length = catalog_.ranges.size;
    binding.range_checksum = catalog_.range_checksum;
    std::string capsule_bytes;
    status_ = capsule_.Finish(binding, &capsule_bytes);
    if (!status_.ok()) return status_;
    ReadAmq amq;
    ReadAmq::Options amq_options;
    amq_options.prepared_columns = catalog_.bottom
        ? options_.bottom_columns : options_.prepared_columns;
    amq_options.active_columns = amq_options.prepared_columns;
    amq_options.file_seed = catalog_.properties->orig_file_number;
    ReadAmq::BuildStats stats;
    const size_t member_count = materials_.size();
    status_ = amq.Build(std::move(materials_), amq_options, &stats);
    if (!status_.ok() && stats.coefficient_collision) {
      // Flush already written frames for readback. This is not a second data
      // output, WAL layer, or full-key spill. Only coefficient selection
      // changes; scoped I32 and the independent guard remain in the primary
      // protocol.
      io_status_ = file_->Flush();
      if (!io_status_.ok()) {
        status_ = io_status_;
        return status_;
      }
      std::unique_ptr<RandomAccessFileReader> readback;
      status_ = RandomAccessFileReader::Create(
          ioptions_.fs, file_->file_name(), FileOptions(), &readback, nullptr);
      if (!status_.ok()) return status_;
      const auto rehash = CoefficientProtocol(catalog_.protocol);
      for (uint64_t nonce = 1; nonce <= 32; ++nonce) {
        catalog_.coefficient_nonce = nonce;
        if (options_.counters) ++options_.counters->coefficient_rescans;
        materials_.clear();
        materials_.reserve(member_count);
        std::string previous_user;
        bool first = true;
        for (uint32_t id = 0; id < directory_.block_count(); ++id) {
          ReadHeadDirectory::Block e;
          status_ = directory_.PhysicalBlock(id, &e);
          if (!status_.ok()) return status_;
          std::unique_ptr<Block> block;
          status_ = ReadFrame(readback.get(), ioptions_, ReadOptions(),
                              {e.offset, e.size}, &block);
          if (!status_.ok()) return status_;
          if (options_.counters)
            options_.counters->build_data_bytes_read += e.size;
          std::unique_ptr<DataBlockIter> iter(block->NewDataIterator(
              comparator_.user_comparator(), kDisableGlobalSequenceNumber));
          for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
            ParsedInternalKey parsed;
            status_ = ParseInternalKey(iter->key(), &parsed, false);
            if (!status_.ok()) return status_;
            if (first || comparator_.user_comparator()->Compare(
                             previous_user, parsed.user_key) != 0) {
              materials_.push_back(FileMaterial(catalog_.protocol, rehash,
                                                nonce, parsed.user_key));
              previous_user = parsed.user_key.ToString();
              first = false;
            }
          }
          status_ = iter->status();
          if (!status_.ok()) return status_;
        }
        if (materials_.size() != member_count) {
          status_ = Status::Corruption("Route SST coefficient readback count");
          return status_;
        }
        status_ = amq.Build(std::move(materials_), amq_options, &stats);
        if (status_.ok() || !stats.coefficient_collision) break;
      }
    }
    if (!status_.ok()) return status_;
    catalog_.properties->num_filter_entries = amq.members();
    Footer footer;
    std::string encoded;
    status_ = directory_.Encode(&encoded);
    if (!status_.ok()) return status_;
    footer.directory = WriteBytes(encoded);
    status_ = amq.Encode(&encoded);
    if (!status_.ok()) return status_;
    footer.amq = WriteBytes(encoded);
    catalog_.capsule = WriteBytes(capsule_bytes);
    EncodeCatalog(catalog_, &encoded);
    footer.catalog = WriteBytes(encoded);
    encoded.clear();
    for (Extent e : {footer.directory, footer.amq, footer.catalog}) {
      PutFixed64(&encoded, e.offset);
      PutFixed64(&encoded, e.size);
    }
    PutFixed32(&encoded, kFormat);
    PutFixed32(&encoded, 0);
    PutFixed64(&encoded, kRouteReadTableMagic);
    uint32_t crc = crc32c::Value(encoded.data(), 52);
    crc = crc32c::Extend(crc, encoded.data() + 56, 8);
    EncodeFixed32(&encoded[52], crc);
    TEST_SYNC_POINT_CALLBACK("RouteReadTableBuilder::BeforeFooter", file_);
    WriteBytes(encoded);
    TEST_SYNC_POINT_CALLBACK("RouteReadTableBuilder::AfterFooter", file_);
    if (status_.ok() && context_ && context_->output_capsules &&
        catalog_.properties->num_entries != 0)
      status_ = context_->output_capsules->Record(binding, std::move(capsule_bytes));
    return status_;
  }

 private:
  Extent WriteBytes(const Slice& bytes) {
    Extent e{FileSize(), bytes.size()};
    if (status_.ok()) {
      io_status_ = file_->Append(bytes);
      status_ = io_status_;
    }
    return e;
  }
  Extent WriteFrame(const Slice& raw, bool compress) {
    std::string encoded;
    CompressionType type = kNoCompression;
    if (compress && compression_ != kNoCompression) {
      CompressionInfo info(compression_options_, compression_context_,
                           CompressionDict::GetEmptyDict(), compression_, 0);
      if (CompressData(raw, info, 2, &encoded) &&
          encoded.size() < raw.size() - raw.size() / 8) {
        type = compression_;
      } else {
        encoded.assign(raw.data(), raw.size());
      }
    } else
      encoded.assign(raw.data(), raw.size());
    encoded.push_back(static_cast<char>(type));
    last_frame_checksum_ = crc32c::Value(encoded.data(), encoded.size());
    PutFixed32(&encoded, crc32c::Mask(last_frame_checksum_));
    return WriteBytes(encoded);
  }
  void FlushData() {
    if (!status_.ok() || data_.empty()) return;
    const Extent e = WriteFrame(data_.Finish(), true);
    if (status_.ok()) {
      if (e.size > std::numeric_limits<uint32_t>::max()) {
        status_ = Status::InvalidArgument("Route SST oversized data block");
      } else {
        status_ = directory_.AddBlock({e.offset, static_cast<uint32_t>(e.size)},
                                      block_heads_, Slice(first_head_),
                                      Slice(last_head_));
        ++catalog_.properties->num_data_blocks;
      }
    }
    data_.Reset();
    first_head_.clear();
    last_head_.clear();
    block_heads_ = false;
  }
  RouteReadTableOptions options_;
  const ImmutableOptions& ioptions_;
  InternalKeyComparator comparator_;
  WritableFileWriter* file_;
  ReadHeadDirectory directory_;
  BlockBuilder data_, ranges_;
  CompressionType compression_;
  CompressionOptions compression_options_;
  CompressionContext compression_context_;
  Catalog catalog_;
  ReadCapsuleBuilder capsule_;
  std::shared_ptr<const ReadTableBuildContext> context_;
  std::vector<uint64_t> materials_;
  std::string last_internal_, last_range_, last_user_, first_head_, last_head_;
  Status status_;
  IOStatus io_status_;
  bool block_heads_ = false;
  bool closed_ = false;
  uint32_t last_frame_checksum_ = 0;
};

class RouteReader;
class RouteIterator final : public InternalIterator {
 public:
  RouteIterator(RouteReader* reader, const ReadOptions& ro)
      : reader_(reader), ro_(ro) {}
  ~RouteIterator() override { ResetBlock(); }
  void SetPinnedItersMgr(PinnedIteratorsManager* manager) override {
    pin_manager_ = manager;
  }
  bool IsValuePinned() const override {
    return Valid() && pin_manager_ && pin_manager_->PinningEnabled();
  }
  bool Valid() const override {
    return status_.ok() && iter_ && iter_->Valid();
  }
  void SeekToFirst() override;
  void SeekToLast() override;
  void Seek(const Slice& key) override;
  void SeekForPrev(const Slice& key) override;
  void Next() override;
  void Prev() override;
  Slice key() const override {
    assert(Valid());
    return iter_->key();
  }
  Slice value() const override {
    assert(Valid());
    return iter_->value();
  }
  Status status() const override { return status_; }

 private:
  void ResetBlock() {
    iter_.reset();
    if (block_ && pin_manager_ && pin_manager_->PinningEnabled()) {
      pin_manager_->PinPtr(block_.release(),
                           [](void* ptr) { delete static_cast<Block*>(ptr); });
    }
    block_.reset();
  }
  bool Load(uint32_t block);
  void Forward();
  void Backward();
  RouteReader* reader_;
  ReadOptions ro_;
  uint32_t block_id_ = 0;
  std::unique_ptr<Block> block_;
  std::unique_ptr<DataBlockIter> iter_;
  Status status_;
  PinnedIteratorsManager* pin_manager_ = nullptr;
};

// Range fragmentation copies unpinned keys/values into its own arena.
class OwnedBlockIterator final : public InternalIterator {
 public:
  OwnedBlockIterator(std::unique_ptr<Block> block, const Comparator* cmp)
      : block_(std::move(block)),
        iter_(block_->NewDataIterator(cmp, kDisableGlobalSequenceNumber)) {}
  bool Valid() const override { return iter_->Valid(); }
  void SeekToFirst() override { iter_->SeekToFirst(); }
  void SeekToLast() override { iter_->SeekToLast(); }
  void Seek(const Slice& key) override { iter_->Seek(key); }
  void SeekForPrev(const Slice& key) override { iter_->SeekForPrev(key); }
  void Next() override { iter_->Next(); }
  void Prev() override { iter_->Prev(); }
  Slice key() const override { return iter_->key(); }
  Slice value() const override { return iter_->value(); }
  Status status() const override { return iter_->status(); }

 private:
  std::unique_ptr<Block> block_;
  std::unique_ptr<DataBlockIter> iter_;
};

class RouteReader final : public TableReader {
 public:
  RouteReader(const TableReaderOptions& r, const RouteReadTableOptions& o,
              std::unique_ptr<RandomAccessFileReader> file)
      : options_(o),
        ioptions_(r.ioptions),
        comparator_(r.internal_comparator),
        file_(std::move(file)),
        directory_(comparator_.user_comparator()),
        expected_cf_id_(r.column_family_id) {}
  Status Open(const ReadOptions& ro, uint64_t size) {
    if (!admission_identity_)
      return Status::NotSupported("Route reader identity space exhausted");
    Status s = ValidateOptions(options_, comparator_.user_comparator());
    if (!s.ok()) return s;
    Footer footer;
    s = ReadFooter(file_.get(), size, &footer);
    if (!s.ok()) return s;
    std::string encoded;
    s = ReadBytes(file_.get(), ro, footer.catalog, &encoded);
    if (!s.ok()) return s;
    Catalog catalog;
    s = DecodeCatalog(encoded, &catalog);
    if (!s.ok()) return s;
    if (expected_cf_id_ !=
            TablePropertiesCollectorFactory::Context::kUnknownColumnFamily &&
        catalog.properties->column_family_id != expected_cf_id_)
      return Status::Corruption("Route SST belongs to another column family");
    if (catalog.protocol.keys() != options_.hash_keys ||
        catalog.protocol.normalization_id != options_.normalization_id ||
        catalog.hash_generation != options_.hash_generation ||
        catalog.properties->comparator_name !=
            comparator_.user_comparator()->Name()) {
      return Status::InvalidArgument(
          "Route SST protocol/comparator binding mismatch");
    }
    if (catalog.ranges.offset > footer.directory.offset ||
        catalog.ranges.size > footer.directory.offset - catalog.ranges.offset ||
        (catalog.ranges.size == 0) !=
            (catalog.properties->num_range_deletions == 0)) {
      return Status::Corruption("Route SST range extent");
    }
    // No capsule payload is loaded here. Its damage disables source evidence,
    // while exact directory/AMQ/full-key verification continue to work.
    s = ValidateCapsuleExtent(footer, catalog);
    if (!s.ok()) return s;
    capsule_binding_ = catalog.binding;
    capsule_extent_ = catalog.capsule;
    s = ReadBytes(file_.get(), ro, footer.directory, &encoded);
    if (!s.ok()) return s;
    s = directory_.Decode(encoded);
    if (!s.ok()) return s;
    if (directory_.block_count() != catalog.properties->num_data_blocks) {
      return Status::Corruption("Route SST directory count");
    }
    uint64_t data_end = 0;
    if (directory_.block_count()) {
      ReadHeadDirectory::Block last;
      s = directory_.PhysicalBlock(directory_.block_count() - 1, &last);
      if (!s.ok()) return s;
      data_end = last.offset + last.size;
    }
    if (data_end != catalog.properties->data_size ||
        data_end != (catalog.ranges.size ? catalog.ranges.offset
                                         : footer.directory.offset)) {
      return Status::Corruption("Route SST data extent");
    }
    s = ReadBytes(file_.get(), ro, footer.amq, &encoded);
    if (!s.ok()) return s;
    ReadAmq prepared;
    const uint8_t columns =
        catalog.bottom ? options_.bottom_columns : options_.upper_columns;
    s = prepared.Decode(encoded, columns);
    if (!s.ok()) return s;
    s = prepared.WithWidth(columns, &amq_);
    if (!s.ok()) return s;
    if (amq_.members() != catalog.properties->num_filter_entries) {
      return Status::Corruption("Route SST AMQ count");
    }
    protocol_ = std::move(catalog.protocol);
    coefficient_nonce_ = catalog.coefficient_nonce;
    if (coefficient_nonce_) rehash_protocol_ = CoefficientProtocol(protocol_);
    properties_ = std::move(catalog.properties);
    range_extent_ = catalog.ranges;
    range_checksum_ = catalog.range_checksum;
    if (range_extent_.size) {
      std::unique_ptr<Block> range_block;
      uint32_t checksum;
      ReadOptions range_ro(ro);
      range_ro.verify_checksums = true;
      s = LoadFrame(range_ro, range_extent_, &range_block, &checksum);
      if (!s.ok()) return s;
      if (checksum != range_checksum_)
        return Status::Corruption("Route SST range binding checksum");
      if (options_.counters) ++options_.counters->range_block_requests;
      auto range_iter = std::make_unique<OwnedBlockIterator>(
          std::move(range_block), comparator_.user_comparator());
      uint64_t count = 0;
      std::string previous;
      for (range_iter->SeekToFirst(); range_iter->Valid(); range_iter->Next()) {
        ParsedInternalKey parsed;
        s = ParseInternalKey(range_iter->key(), &parsed, false);
        if (!s.ok()) return s;
        if (parsed.type != kTypeRangeDeletion ||
            comparator_.user_comparator()->Compare(parsed.user_key,
                                                   range_iter->value()) >= 0 ||
            (!previous.empty() &&
             comparator_.Compare(previous, range_iter->key()) >= 0)) {
          return Status::Corruption("Route SST range record");
        }
        previous = range_iter->key().ToString();
        ++count;
      }
      s = range_iter->status();
      if (!s.ok()) return s;
      if (count != properties_->num_range_deletions)
        return Status::Corruption("Route SST range count");
      ranges_ = std::make_shared<FragmentedRangeTombstoneList>(
          std::move(range_iter), comparator_);
    }
    if (options_.counters)
      options_.counters->metadata_bytes_read +=
          kFooterSize + footer.catalog.size + footer.directory.size +
          footer.amq.size + range_extent_.size;
    // Do not bypass custom filesystems, tracing, listeners, rate limiting,
    // checksums, or the original RandomAccessFileReader error path. Small files
    // do not pay for extra handles; unavailable preparation keeps the old file.
    if (size >= (1U << 20) && directory_.block_count() >= 256 &&
        ioptions_.fs.get() == FileSystem::Default().get()) {
      file_->file()->PrepareIndependentReads(
          ioptions_.advise_random_on_open ? FSRandomAccessFile::kRandom
                                         : FSRandomAccessFile::kNormal)
          .PermitUncheckedError();
    }
    return Status::OK();
  }
  Status LoadData(const ReadOptions& ro, uint32_t id,
                  std::unique_ptr<Block>* block) {
    BlockContents contents;
    Status s =
        LoadDataContents(ro, id, &contents);
    if (s.ok()) *block = std::make_unique<Block>(std::move(contents));
    return s;
  }
  Status LoadDataContents(const ReadOptions& ro, uint32_t id,
                          BlockContents* contents, char* scratch = nullptr,
                          size_t scratch_size = 0) {
    ReadHeadDirectory::Block e;
    Status s = directory_.PhysicalBlock(id, &e);
    if (!s.ok()) return s;
    // Every DATA request follows the original uncached IO/error path.
    if (ro.read_tier == kBlockCacheTier)
      return Status::Incomplete("Route SST data requires IO");
    if (options_.counters) ++options_.counters->data_block_requests;
    return ReadFrameContents(file_.get(), ioptions_, ro, {e.offset, e.size},
                             contents, nullptr, scratch, scratch_size);
  }
  Status LoadFrame(const ReadOptions& ro, Extent e,
                   std::unique_ptr<Block>* block,
                   uint32_t* checksum = nullptr) {
    return ReadFrame(file_.get(), ioptions_, ro, e, block, checksum);
  }
  InternalIterator* NewIterator(const ReadOptions& ro, const SliceTransform*,
                                Arena* arena, bool, TableReaderCaller, size_t,
                                bool) override {
    if (arena)
      return new (arena->AllocateAligned(sizeof(RouteIterator)))
          RouteIterator(this, ro);
    return new RouteIterator(this, ro);
  }
  FragmentedRangeTombstoneIterator* NewRangeTombstoneIterator(
      const ReadOptions& ro) override {
    if (!ranges_) return nullptr;
    return new FragmentedRangeTombstoneIterator(
        ranges_, comparator_,
        ro.snapshot ? ro.snapshot->GetSequenceNumber() : kMaxSequenceNumber);
  }
  Status Get(const ReadOptions& ro, const Slice& key, GetContext* context,
             const SliceTransform*, bool) override {
    if (key.size() < 8)
      return Status::Corruption("Route SST lookup internal key");
    if (!AmqMatches(ExtractUserKey(key), context->RouteReadQuery()))
      return Status::OK();
    if (ro.read_tier == kBlockCacheTier) {
      context->MarkKeyMayExist();
      return Status::OK();
    }
    if (directory_.block_count() == 0) return Status::OK();
    uint32_t id;
    Status s = directory_.FindHeadBlock(ExtractUserKey(key), &id);
    if (!s.ok()) return s;
    // Per-call working memory, not cached data. GetContext copies values;
    // iterator/pinned-block paths continue to use owned frame allocations.
    // Oversized frames and decompression retain their normal owned buffers.
    char frame_scratch[8192 + 256];
    BlockContents contents;
    s = LoadDataContents(ro, id, &contents, frame_scratch,
                         sizeof(frame_scratch));
    if (!s.ok()) {
      if (s.IsIncomplete() && ro.read_tier == kBlockCacheTier) {
        context->MarkKeyMayExist();
        return Status::OK();
      }
      return s;
    }
    std::optional<Block> block;
    block.emplace(std::move(contents));
    char decoded_key_scratch[256];
    DataBlockIter iter_storage;
    iter_storage.SetKeyScratchBuffer(decoded_key_scratch,
                                     sizeof(decoded_key_scratch));
    auto* iter =
        block->NewDataIterator(comparator_.user_comparator(),
                               kDisableGlobalSequenceNumber, &iter_storage);
    // A false AMQ candidate gets exactly one block. Only a full-key match to
    // an actual chain head authorizes historical continuation traversal.
    iter->SeekToUserKeyHead(ExtractUserKey(key));
    if (!iter->Valid()) return iter->status();
    if (iter->key().size() < 8)
      return Status::Corruption("Route SST data internal key");
    const uint64_t head_tag =
        DecodeFixed64(iter->key().data() + iter->key().size() - 8);
    const uint64_t target_tag = DecodeFixed64(key.data() + key.size() - 8);
    bool head_validated = false;
    if (head_tag > target_tag) {
      // Only an actual full-key chain head authorizes continuation when the
      // requested historical version lies beyond this block. Ordinary latest
      // reads validate once in SaveValue, rather than comparing the same key
      // before parsing and again before SaveValue's own equality check.
      if (comparator_.user_comparator()->Compare(ExtractUserKey(iter->key()),
                                                 ExtractUserKey(key)) != 0)
        return Status::OK();
      head_validated = true;
      iter->Seek(key);
    }
    for (;;) {
      for (; iter->Valid(); iter->Next()) {
        ParsedInternalKey parsed;
        s = ParseInternalKey(iter->key(), &parsed, false);
        if (!s.ok()) return s;
        bool matched = false;
        const bool more = context->SaveValue(parsed, iter->value(), &matched);
        head_validated |= matched;
        if (!more) return Status::OK();
      }
      s = iter->status();
      if (!head_validated) return s;
      if (!s.ok() || ++id == directory_.block_count()) return s;
      iter->Invalidate(Status::OK());
      block.reset();
      s = LoadDataContents(ro, id, &contents, frame_scratch,
                           sizeof(frame_scratch));
      if (!s.ok()) {
        if (s.IsIncomplete() && ro.read_tier == kBlockCacheTier) {
          context->MarkKeyMayExist();
          return Status::OK();
        }
        return s;
      }
      block.emplace(std::move(contents));
      block->NewDataIterator(comparator_.user_comparator(),
                             kDisableGlobalSequenceNumber, &iter_storage);
      iter->Seek(key);
    }
  }
  Status GetLatestPoint(const ReadOptions& ro, const Slice& key,
                        SequenceNumber sequence, ReadLookupContext* query,
                        PinnableSlice* value, LatestPointResult* result,
                        ReadCallback* callback = nullptr) override {
    *result = LatestPointResult::kNeedsFullReader;
    const Comparator* comparator = comparator_.user_comparator();
    // Timestamp-free, byte-exact comparator identity was checked at open.
    if (range_extent_.size != 0 || ro.snapshot || ro.timestamp ||
        ro.read_tier != kReadAllTier)
      return Status::OK();
    *result = LatestPointResult::kAbsent;
    if (!AmqMatches(key, query) || directory_.block_count() == 0)
      return Status::OK();
    uint32_t id;
    Status s = directory_.FindHeadBlock(key, &id);
    if (!s.ok()) return s;
    char frame_scratch[8192 + 256];
    BlockContents contents;
    s = LoadDataContents(ro, id, &contents, frame_scratch,
                         sizeof(frame_scratch));
    if (!s.ok()) return s;
    char key_scratch[256];
    IterKey decoded;
    decoded.UseScratchBuffer(key_scratch, sizeof(key_scratch));
    Slice found_value;
    uint64_t tag;
    bool matched;
    s = FindReadTablePoint(contents.data, key, &decoded, &found_value, &tag,
                           &matched, comparator);
    if (!s.ok() || !matched) return s;
    const ValueType type = static_cast<ValueType>(tag & 255);
    if ((tag >> 8) > sequence ||
        (type != kTypeValue && type != kTypeDeletion &&
         type != kTypeSingleDeletion) ||
        (callback && !callback->IsVisible(tag >> 8))) {
      *result = LatestPointResult::kNeedsFullReader;
      return Status::OK();
    }
    TEST_SYNC_POINT_CALLBACK("RouteReadTable::GetLatestPoint:Visible", &tag);
    if (type == kTypeValue) {
      value->PinSelf(found_value);
      *result = LatestPointResult::kValue;
    } else {
      *result = LatestPointResult::kDeleted;
    }
    return Status::OK();
  }
  uint64_t ApproximateOffsetOf(const Slice& key, TableReaderCaller) override {
    uint32_t id;
    if (key.size() < 8 ||
        !directory_.FindHeadBlock(ExtractUserKey(key), &id).ok())
      return 0;
    ReadHeadDirectory::Block e;
    if (!directory_.PhysicalBlock(id, &e).ok()) return 0;
    return e.offset;
  }
  uint64_t ApproximateSize(const Slice& begin, const Slice& end,
                           TableReaderCaller caller) override {
    const auto a = ApproximateOffsetOf(begin, caller),
               b = ApproximateOffsetOf(end, caller);
    return b > a ? b - a : 0;
  }
  void SetupForCompaction() override {}
  std::shared_ptr<const TableProperties> GetTableProperties() const override {
    return properties_;
  }
  bool MayContainLatestPoint(const Slice& key, ReadLookupContext* context) const override {
    return range_extent_.size != 0 || AmqMatches(key, context);
  }
  size_t ApproximateMemoryUsage() const override {
    // Capsule payload is never retained by ordinary readers. Exact
    // range-fragment allocation and protocol context are
    // accounted below by the complete reader ledger, not claimed as zero by
    // this estimate.
    return sizeof(*this) + directory_.AllocatedBytes() - sizeof(directory_) +
           amq_.AllocatedBytes() - sizeof(amq_) + range_extent_.size +
           file_->file()->IndependentReadsMemoryUsage();
  }
  Status VerifyChecksum(const ReadOptions& input, TableReaderCaller) override {
    ReadCapsuleBinding binding;
    std::string capsule_bytes;
    Status evidence_status = ReadRouteCapsule(&binding, &capsule_bytes);
    if (!evidence_status.ok()) return evidence_status;
    ReadOptions ro(input);
    ro.verify_checksums = true;
    for (uint32_t i = 0; i < directory_.block_count(); ++i) {
      std::unique_ptr<Block> block;
      // Explicit integrity verification must inspect storage even when a
      // previously verified immutable copy is available in the cache.
      Status s = LoadData(ro, i, &block);
      if (!s.ok()) return s;
    }
    if (range_extent_.size) {
      std::unique_ptr<Block> block;
      return LoadFrame(ro, range_extent_, &block);
    }
    return Status::OK();
  }
  Status ReadRouteCapsule(ReadCapsuleBinding* binding,
                          std::string* bytes) override {
    *binding = capsule_binding_;
    Status s = ReadBytes(file_.get(), ReadOptions(), capsule_extent_, bytes);
    if (!s.ok()) return s;
    if (options_.counters) options_.counters->metadata_bytes_read += bytes->size();
    ReadCapsuleView view;
    s = view.Decode(*bytes, *binding);
    if (s.ok() && (view.point_complete() != binding->point_complete ||
                   !view.range_complete() ||
                   (!binding->point_complete && view.identities() != 0)))
      s = Status::Corruption("Route SST capsule role/completeness");
    if (!s.ok()) bytes->clear();
    return s;
  }
  ReadHeadDirectory& directory() { return directory_; }
  const InternalKeyComparator& comparator() const { return comparator_; }

 private:
  bool AmqMatches(const Slice& key, ReadLookupContext* context) const {
    bool result;
    if (context->Admission(admission_identity_, &result)) return result;
    result = amq_.members() != 0 &&
             amq_.MayContain(FileMaterial(context->Hash(protocol_, key),
                                         rehash_protocol_, coefficient_nonce_, key));
    context->RememberAdmission(admission_identity_, result);
    return result;
  }
  RouteReadTableOptions options_;
  ImmutableOptions ioptions_;
  InternalKeyComparator comparator_;
  std::unique_ptr<RandomAccessFileReader> file_;
  ReadHeadDirectory directory_;
  ReadAmq amq_;
  const uint64_t admission_identity_ = NextReaderIdentity();
  ReadHashProtocol protocol_;
  ReadHashProtocol rehash_protocol_;
  uint64_t coefficient_nonce_ = 0;
  std::shared_ptr<TableProperties> properties_;
  std::shared_ptr<FragmentedRangeTombstoneList> ranges_;
  Extent range_extent_;
  Extent capsule_extent_;
  ReadCapsuleBinding capsule_binding_;
  uint32_t expected_cf_id_;
  uint32_t range_checksum_ = 0;
};

bool RouteIterator::Load(uint32_t id) {
  // An iterator already owns one decoded current block, as native iterators
  // do. Reposition within it without a second read/allocation/checksum. Get
  // remains independent and requests its own block on every point lookup.
  if (block_ && iter_ && block_id_ == id && iter_->status().ok()) return true;
  ResetBlock();
  block_id_ = id;
  status_ = reader_->LoadData(ro_, id, &block_);
  if (!status_.ok()) return false;
  iter_.reset(block_->NewDataIterator(reader_->comparator().user_comparator(),
                                      kDisableGlobalSequenceNumber));
  return true;
}
void RouteIterator::Forward() {
  while (iter_ && !iter_->Valid()) {
    status_ = iter_->status();
    if (!status_.ok() || block_id_ + 1 >= reader_->directory().block_count())
      return;
    if (!Load(block_id_ + 1)) return;
    iter_->SeekToFirst();
  }
}
void RouteIterator::Backward() {
  while (iter_ && !iter_->Valid()) {
    status_ = iter_->status();
    if (!status_.ok() || block_id_ == 0) return;
    if (!Load(block_id_ - 1)) return;
    iter_->SeekToLast();
  }
}
void RouteIterator::SeekToFirst() {
  status_ = Status::OK();
  if (reader_->directory().block_count() && Load(0)) {
    iter_->SeekToFirst();
    Forward();
  }
}
void RouteIterator::SeekToLast() {
  status_ = Status::OK();
  if (reader_->directory().block_count() &&
      Load(reader_->directory().block_count() - 1)) {
    iter_->SeekToLast();
    Backward();
  }
}
void RouteIterator::Seek(const Slice& key) {
  status_ = Status::OK();
  if (key.size() < 8) {
    ResetBlock();
    status_ = Status::Corruption("Route SST iterator internal key");
    return;
  }
  if (!reader_->directory().block_count()) return;
  uint32_t id;
  status_ = reader_->directory().FindHeadBlock(ExtractUserKey(key), &id);
  if (!status_.ok()) {
    ResetBlock();
    return;
  }
  if (!Load(id)) return;
  iter_->Seek(key);
  // Historical lookup may require continuation blocks; each is requested once
  // in order. Latest members begin in the exact selected chain-head block.
  while (!iter_->Valid() && iter_->status().ok() &&
         block_id_ + 1 < reader_->directory().block_count()) {
    if (!Load(block_id_ + 1)) return;
    iter_->Seek(key);
  }
  status_ = iter_->status();
}
void RouteIterator::SeekForPrev(const Slice& key) {
  Seek(key);
  if (!status_.ok()) return;
  if (!Valid()) {
    SeekToLast();
    return;
  }
  if (reader_->comparator().Compare(this->key(), key) > 0) Prev();
}
void RouteIterator::Next() {
  assert(Valid());
  iter_->Next();
  Forward();
}
void RouteIterator::Prev() {
  assert(Valid());
  iter_->Prev();
  Backward();
}

class RouteFactory final : public TableFactory {
 public:
  explicit RouteFactory(RouteReadTableOptions o) : options_(std::move(o)) {
    DisableCaches();
    static const std::unordered_map<std::string, OptionTypeInfo> types = {
        {"block_size",
         {offsetof(RouteReadTableOptions, block_size), OptionType::kSizeT,
          OptionVerificationType::kNormal, OptionTypeFlags::kNone}},
        {"hash_generation",
         {offsetof(RouteReadTableOptions, hash_generation),
          OptionType::kUInt64T, OptionVerificationType::kNormal,
          OptionTypeFlags::kNone}},
        {"normalization_id",
         {offsetof(RouteReadTableOptions, normalization_id),
          OptionType::kUInt32T, OptionVerificationType::kNormal,
          OptionTypeFlags::kNone}},
        {"upper_columns",
         {offsetof(RouteReadTableOptions, upper_columns), OptionType::kUInt8T,
          OptionVerificationType::kNormal, OptionTypeFlags::kNone}},
        {"bottom_columns",
         {offsetof(RouteReadTableOptions, bottom_columns), OptionType::kUInt8T,
          OptionVerificationType::kNormal, OptionTypeFlags::kNone}},
        {"prepared_columns",
         {offsetof(RouteReadTableOptions, prepared_columns),
          OptionType::kUInt8T, OptionVerificationType::kNormal,
          OptionTypeFlags::kNone}},
        {"source_class_bits",
         {offsetof(RouteReadTableOptions, source_class_bits),
          OptionType::kUInt8T, OptionVerificationType::kNormal,
          OptionTypeFlags::kNone}},
        {"hash_keys",
         OptionTypeInfo::Array<uint64_t, 4>(
             offsetof(RouteReadTableOptions, hash_keys),
             OptionVerificationType::kNormal, OptionTypeFlags::kNone,
             {0, OptionType::kUInt64T, OptionVerificationType::kNormal,
              OptionTypeFlags::kNone})}};
    RegisterOptions(&options_, &types);
  }
  const char* Name() const override { return "RouteReadTable"; }
  Status PrepareOptions(const ConfigOptions& config) override {
    DisableCaches();
    return TableFactory::PrepareOptions(config);
  }
  Status ValidateOptions(const DBOptions&,
                         const ColumnFamilyOptions& cf) const override {
    return epoch::ValidateOptions(options_, cf.comparator);
  }
  std::string GetPrintableOptions() const override {
    return "  Route DATA block cache: disabled (forced)\n"
           "  Native filter/index: disabled (forced)\n";
  }
  using TableFactory::NewTableReader;
  Status NewTableReader(const ReadOptions& ro, const TableReaderOptions& r,
                        std::unique_ptr<RandomAccessFileReader>&& file,
                        uint64_t size, std::unique_ptr<TableReader>* result,
                        bool) const override {
    auto reader = std::make_unique<RouteReader>(r, options_, std::move(file));
    Status s = reader->Open(ro, size);
    if (s.ok()) *result = std::move(reader);
    return s;
  }
  TableBuilder* NewTableBuilder(const TableBuilderOptions& b,
                                WritableFileWriter* file) const override {
    return new RouteBuilder(b, options_, file);
  }
  bool IsDeleteRangeSupported() const override { return true; }

 private:
  Status ConfigureOptions(
      const ConfigOptions& config,
      const std::unordered_map<std::string, std::string>& values,
      std::unordered_map<std::string, std::string>* unused) override {
    // Accept old/native configuration files, but never construct or retain
    // caches, native filters or native indexes. In particular, do not parse a
    // cache capacity into a temporary allocation just to discard it.
    auto effective = values;
    for (auto it = effective.begin(); it != effective.end();) {
      if (it->first.find("cache") != std::string::npos ||
          it->first.find("filter") != std::string::npos ||
          it->first.find("index") != std::string::npos) {
        it = effective.erase(it);
      } else {
        ++it;
      }
    }
    DisableCaches();
    Status s = TableFactory::ConfigureOptions(config, effective, unused);
    DisableCaches();
    return s;
  }
  void DisableCaches() {
    options_.block_cache.reset();
    options_.cache_index_and_filter_blocks = false;
  }

  RouteReadTableOptions options_;
};
}  // namespace

Status EncodeReadProtocolConfig(uint32_t cf_id, const TableFactory& factory,
                                const Comparator& comparator,
                                std::string* output) {
  const auto* options = factory.GetOptions<RouteReadTableOptions>();
  if (!options)
    return Status::InvalidArgument("CF requires RouteReadTable factory");
  Status s = ValidateOptions(*options, &comparator);
  if (!s.ok()) return s;
  output->clear();
  PutFixed64(output, UINT64_C(0x3247464348545252));  // RRTHCFG2
  PutFixed32(output, 2);
  PutFixed32(output, cf_id);
  PutFixed64(output, options->hash_generation);
  PutFixed32(output, 3);  // AES PMAC wide
  PutFixed32(output, options->normalization_id);
  for (uint64_t key : options->hash_keys) PutFixed64(output, key);
  PutFixed32(output, options->prepared_columns);
  PutFixed32(output, 1);  // Fixed reversible class permutation protocol.
  PutFixed32(output, options->source_class_bits);
  PutLengthPrefixedSlice(output, Slice(comparator.Name()));
  PutFixed32(output, crc32c::Value(output->data(), output->size()));
  return Status::OK();
}
Status ValidateReadProtocolConfig(const std::string& encoded, uint32_t cf_id,
                                  const TableFactory& factory,
                                  const Comparator& comparator) {
  std::string expected;
  Status s = EncodeReadProtocolConfig(cf_id, factory, comparator, &expected);
  if (!s.ok()) return s;
  if (expected != encoded)
    return Status::InvalidArgument("Route read CF protocol differs from committed Manifest");
  return Status::OK();
}

Status ReadRouteTableCapsule(RandomAccessFileReader* file, uint64_t size,
                             ReadCapsuleBinding* binding, std::string* bytes,
                             uint64_t* metadata_bytes,
                             const RouteReadTableOptions* expected_protocol) {
  if (!file || !binding || !bytes)
    return Status::InvalidArgument("Route capsule output/reader");
  bytes->clear();
  if (metadata_bytes) *metadata_bytes = kFooterSize;
  Footer footer;
  Status s = ReadFooter(file, size, &footer);
  if (!s.ok()) return s;
  std::string encoded;
  s = ReadBytes(file, ReadOptions(), footer.catalog, &encoded);
  if (metadata_bytes) *metadata_bytes += footer.catalog.size;
  if (!s.ok()) return s;
  Catalog catalog;
  s = DecodeCatalog(encoded, &catalog);
  if (!s.ok()) return s;
  if (expected_protocol &&
      (catalog.protocol.keys() != expected_protocol->hash_keys ||
       catalog.protocol.normalization_id != expected_protocol->normalization_id ||
       catalog.hash_generation != expected_protocol->hash_generation))
    return Status::Corruption("Route capsule catalog differs from committed CF protocol");
  *binding = catalog.binding;
  s = ValidateCapsuleExtent(footer, catalog);
  if (!s.ok()) return s;
  s = ReadBytes(file, ReadOptions(), catalog.capsule, bytes);
  if (metadata_bytes) *metadata_bytes += catalog.capsule.size;
  if (!s.ok()) return s;
  ReadCapsuleView view;
  s = view.Decode(*bytes, *binding);
  if (s.ok() && (view.point_complete() != binding->point_complete ||
                 !view.range_complete() ||
                 (!binding->point_complete && view.identities() != 0)))
    s = Status::Corruption("Route SST capsule role/completeness");
  if (!s.ok()) bytes->clear();
  return s;
}

Status ReadRouteTableProperties(RandomAccessFileReader* file, uint64_t size,
                                std::unique_ptr<TableProperties>* result) {
  return ReadRouteTableMetadata(file, size, result, nullptr);
}
Status ReadRouteTableMetadata(RandomAccessFileReader* file, uint64_t size,
                              std::unique_ptr<TableProperties>* result,
                              RouteReadTableOptions* options) {
  Footer footer;
  Status s = ReadFooter(file, size, &footer);
  if (!s.ok()) return s;
  std::string encoded;
  s = ReadBytes(file, ReadOptions(), footer.catalog, &encoded);
  if (!s.ok()) return s;
  Catalog catalog;
  s = DecodeCatalog(encoded, &catalog);
  if (!s.ok()) return s;
  if (options) {
    if (footer.amq.size < 16)
      return Status::Corruption("Route SST AMQ descriptor too short");
    s = ReadBytes(file, ReadOptions(), {footer.amq.offset, 16}, &encoded);
    if (!s.ok()) return s;
    const uint32_t prepared = DecodeFixed32(encoded.data() + 12);
    if (prepared == 0 || prepared > 16)
      return Status::Corruption("Route SST prepared column descriptor");
    options->hash_keys = catalog.protocol.keys();
    options->hash_generation = catalog.hash_generation;
    options->normalization_id = catalog.protocol.normalization_id;
    options->prepared_columns = static_cast<uint8_t>(prepared);
    options->upper_columns = static_cast<uint8_t>(std::min(14U, prepared));
    options->bottom_columns = static_cast<uint8_t>(std::min(9U, prepared));
  }
  result->reset(new TableProperties(*catalog.properties));
  return s;
}
}  // namespace epoch

TableFactory* NewRouteReadTableFactory(const RouteReadTableOptions& options) {
  return new epoch::RouteFactory(options);
}
uint32_t RouteReadDataBlockCounter::ThreadSlot() {
  static std::atomic<uint32_t> next{0};
  thread_local const uint32_t slot = next.fetch_add(1, std::memory_order_relaxed) % 64;
  return slot;
}
}  // namespace ROCKSDB_NAMESPACE
