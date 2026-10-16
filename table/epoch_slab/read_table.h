// Copyright (c) 2011-present, Facebook, Inc. All rights reserved.
// Licensed under the Apache 2.0 License (see LICENSE.Apache).
#pragma once

#include "db/dbformat.h"
#include "rocksdb/route_read_table.h"
#include "table/epoch_slab/read_capsule.h"
#include "table/table_builder.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {

constexpr uint64_t kRouteReadTableMagic = 0x3154535352545252ULL;
// Comparator-ordered chain-head lookup in an already selected,
// checksum-verified Route data block. Key reconstruction borrows request
// scratch through key; returned value borrows block. Neither can escape the
// owning Get frame.
Status FindReadTablePoint(const Slice& block, const Slice& user_key,
                          IterKey* key, Slice* value, uint64_t* tag,
                          bool* matched,
                          const Comparator* comparator = BytewiseComparator());
// Supplied by the output planner, independently of the native physical level.
// The callback sees the already computed I32; routing need not hash again.
// Placement/lineage is the immutable creation fact, which a later Version
// placement must validate before using it as source evidence.
struct ReadTableBuildContext {
  ReadCapsuleBinding binding;
  bool bottom = false;
  std::function<uint32_t(const Slice&, uint32_t identity)> scope_for_key;
  // Transient install payload, not a second durable copy or publication.
  std::shared_ptr<ReadCapsuleOutputs> output_capsules;
};
// Read scoped evidence separately from the correctness metadata. Damage to
// this optional acceleration evidence never prevents opening the data reader.
// The returned binding is checksum-protected by the file catalog, and the
// caller must match it to its committed file fact before granting authority.
Status ReadRouteTableCapsule(RandomAccessFileReader* file, uint64_t file_size,
                             ReadCapsuleBinding* binding, std::string* bytes,
                             uint64_t* metadata_bytes = nullptr,
                             const RouteReadTableOptions* expected_protocol = nullptr);
// Independent footer/catalog property access for recovery and tools. It does
// not open a native table, read data blocks, or expand scoped identities.
Status ReadRouteTableProperties(RandomAccessFileReader* file,
                                uint64_t file_size,
                                std::unique_ptr<TableProperties>* result);
// Read-only tools can reconstruct the file's self-describing protocol. DB
// recovery must still validate it against the committed CF configuration.
Status ReadRouteTableMetadata(RandomAccessFileReader* file, uint64_t file_size,
                              std::unique_ptr<TableProperties>* properties,
                              RouteReadTableOptions* options);
// CF-level constant hash fact, encoded in the same Manifest transaction as
// CF creation / its first Version. Width activation is reader state, not seed
// identity; prepared-column capacity is part of the file-format contract.
Status EncodeReadProtocolConfig(uint32_t cf_id, const TableFactory& factory,
                                const Comparator& comparator,
                                std::string* output);
Status ValidateReadProtocolConfig(const std::string& encoded, uint32_t cf_id,
                                  const TableFactory& factory,
                                  const Comparator& comparator);

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
