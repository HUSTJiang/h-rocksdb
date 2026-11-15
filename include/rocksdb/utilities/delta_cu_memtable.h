// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
#pragma once

#include "rocksdb/memtablerep.h"

namespace ROCKSDB_NAMESPACE {

// Delta key codec: dbid[4]/relid[4]/cuid[8]/offset[4]/event[8], big endian.
// Selected for the "delta" CF by DBOptions::enable_delta_cf_acceleration and
// DBOptions::delta_cf_use_cu_memtable. Requires the bytewise comparator.
// The ordinary MemTable entry, protection, sequence and publication are intact.
// Foreground iteration uses a separate ordered reference index. That index
// owns its memory outside the memtable Arena/write-buffer/WBM budget and is
// compacted per CU by the writer. Retired nodes are reclaimed on subsequent
// writer maintenance when no reader protects them. Put values are not copied;
// native Delete encodings remain pinned until rep destruction. Process memory
// still grows with record count even with compressed payload/deletion spans.
class DeltaCuMemTableFactory : public MemTableRepFactory {
 public:
  // mem_cu_fast_index enables the bounded, sharded CU-prefix hash described
  // by the Delta P0 D-CFI design. It is an advisory layer over the canonical
  // ordered CU list, disabled by default, and never changes visibility or
  // ownership. max_slots bounds the total hash slots (one pointer per slot).
  explicit DeltaCuMemTableFactory(bool mem_cu_fast_index = false,
                                  size_t max_fast_index_slots = size_t{1} << 18)
      : mem_cu_fast_index_(mem_cu_fast_index),
        max_fast_index_slots_(max_fast_index_slots) {}
  static const char* kClassName() { return "DeltaCuMemTableFactory"; }
  const char* Name() const override { return kClassName(); }
  using MemTableRepFactory::CreateMemTableRep;
  MemTableRep* CreateMemTableRep(const MemTableRep::KeyComparator&, Allocator*,
                                 const SliceTransform*, Logger*) override;
  bool IsInsertConcurrentlySupported() const override { return true; }
  bool CanHandleDuplicatedKey() const override { return true; }
  Status ValidateOptions(const DBOptions&,
                         const ColumnFamilyOptions&) const override;

 private:
  const bool mem_cu_fast_index_;
  const size_t max_fast_index_slots_;
};

}  // namespace ROCKSDB_NAMESPACE
