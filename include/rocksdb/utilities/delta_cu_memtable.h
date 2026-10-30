// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
#pragma once

#include "rocksdb/memtablerep.h"

namespace ROCKSDB_NAMESPACE {

// Delta key codec: dbid[4]/relid[4]/cuid[8]/offset[4]/event[8], big endian.
// Explicit opt-in; use only for Delta CF with the bytewise comparator.
// The ordinary MemTable entry, protection, sequence and publication are intact.
class DeltaCuMemTableFactory : public MemTableRepFactory {
 public:
  static const char* kClassName() { return "DeltaCuMemTableFactory"; }
  const char* Name() const override { return kClassName(); }
  using MemTableRepFactory::CreateMemTableRep;
  MemTableRep* CreateMemTableRep(const MemTableRep::KeyComparator&, Allocator*,
                                 const SliceTransform*, Logger*) override;
  bool IsInsertConcurrentlySupported() const override { return true; }
  bool CanHandleDuplicatedKey() const override { return true; }
  Status ValidateOptions(const DBOptions&,
                         const ColumnFamilyOptions&) const override;
};

}  // namespace ROCKSDB_NAMESPACE
