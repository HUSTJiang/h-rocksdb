// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).

#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <vector>

#include "rocksdb/options.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "rocksdb/types.h"

namespace ROCKSDB_NAMESPACE {

class ColumnFamilyHandle;
class DB;
class Iterator;
class Transaction;
class TransactionDB;

enum class TableBackupColumnFamily : uint8_t {
  kDefault = 0,
  kDelta = 1,
};

// Persisted in BACKUP_META for the built-in fixed key layout. This identifier
// is part of the backup format and must remain stable.
constexpr char kDeltaKeyLayoutTableBackupCodecId[] =
    "gaussdb.fixed-be32-db-table-u64-cuid-u32-offset-u64-udseq.v1";

struct TableBackupTableIdentity {
  uint32_t db_id = 0;
  uint32_t table_id = 0;

  bool operator==(const TableBackupTableIdentity& other) const {
    return db_id == other.db_id && table_id == other.table_id;
  }

  bool operator<(const TableBackupTableIdentity& other) const {
    return db_id < other.db_id ||
           (db_id == other.db_id && table_id < other.table_id);
  }
};

// All ranges are half-open [begin, end). When end_is_infinite is true, `end`
// is ignored and the range extends to the end of the column family.
struct TableBackupKeyRange {
  std::string begin;
  std::string end;
  bool end_is_infinite = false;
};

// RocksDB has no table catalog. For this low-level spec, the caller must
// resolve every selected table to its complete key domains in both column
// families before invoking Create(). An empty default range list means the
// schema has no default-CF key domain; it must not be used merely because the
// table happens to contain no rows. Phase 1 always requires delta_ranges to
// contain the table's one full canonical delta range, even when that range
// currently has no rows.
struct ResolvedTableBackupSpec {
  TableBackupTableIdentity table;
  std::string key_codec_id;
  std::string schema_fingerprint;
  std::vector<TableBackupKeyRange> default_ranges;
  std::vector<TableBackupKeyRange> delta_ranges;
};

// A table using the fixed binary key layout used by the current delta
// workload in both column families:
//   db_id[4] | table_id[4] | cuid[8] | offset[4] | udseq[8], big-endian.
//
// The engine derives the complete [table-prefix, prefix-successor) range for
// both default and delta. The input list must still come from a stable catalog
// view; key-range scanning cannot discover empty tables.
struct DeltaKeyLayoutTableBackupSpec {
  TableBackupTableIdentity table;
  std::string schema_fingerprint;
};

// A read view owns or pins one logical snapshot for the complete backup. The
// engine supplies iterator bounds in ReadOptions. Implementations must retain
// the same physical/logical visibility boundary for both column families.
class TableBackupReadView {
 public:
  virtual ~TableBackupReadView() = default;

  virtual SequenceNumber snapshot_sequence() const = 0;
  virtual CommitSequenceNumber snapshot_csn() const = 0;
  virtual Xid xmin() const = 0;

  virtual Status NewIterator(ColumnFamilyHandle* column_family,
                             const ReadOptions& read_options,
                             std::unique_ptr<Iterator>* iterator) = 0;

  // Returns the current plain value. Phase 1 does not encode wide-column
  // entities, so implementations must fail instead of projecting away named
  // columns. The returned Slice only needs to remain valid until the iterator
  // advances.
  virtual Status GetPlainValue(const Iterator& iterator,
                               Slice* value) const = 0;

  // Called at backup validity checkpoints, including immediately before the
  // final directory is published. It must fail if the snapshot/GC pin or any
  // other visibility prerequisite has been lost. It must not acquire a new
  // snapshot or otherwise change the view.
  virtual Status Revalidate() const = 0;
};

struct TableBackupOptions {
  std::string backup_root;
  std::string backup_id;
  uint64_t target_sst_size = 128ULL << 20;
  size_t readahead_size = 2ULL << 20;

  // Audit metadata only. Setting this does not enumerate a table catalog;
  // the caller must still supply every table, including empty tables.
  bool all_tables = false;

  // Optional ownership check in addition to range bounds. Delta keys always
  // receive the built-in (db_id, table_id) validation. The fixed-layout entry
  // point also validates default keys before invoking this callback. Other
  // default-CF codecs should provide it when a range can include non-table
  // keys.
  std::function<Status(const TableBackupTableIdentity&, TableBackupColumnFamily,
                       const Slice&)>
      validate_key;
};

// A request submitted while the DB is already serving traffic. A subset
// request carries explicit table identities. For an all-tables request the
// list must be empty; the provider enumerates the authoritative catalog while
// holding its catalog/DDL guard.
struct DeltaKeyLayoutTableBackupRuntimeRequest {
  TableBackupOptions options;
  std::vector<TableBackupTableIdentity> tables;
};

// Per-request RAII state returned by TableBackupContextProvider. In addition
// to one read view, a production implementation owns the catalog/DDL guard,
// publication token, and logical GC/xmin pin needed by that view. Those
// resources must remain valid until this object is destroyed.
class TableBackupRuntimeContext : public TableBackupReadView {
 public:
  ~TableBackupRuntimeContext() override = default;

  // The complete, schema-fingerprinted table set resolved under the same
  // catalog guard as the read view. The reference must remain stable for the
  // lifetime of this context.
  virtual const std::vector<DeltaKeyLayoutTableBackupSpec>& resolved_tables()
      const = 0;
};

// The provider object may be long-lived, but Acquire() must build a fresh
// context only after each backup request arrives. It must not return a
// startup-time or previously used snapshot. Acquire() is called exactly once
// for every request that passes the entry point's static validation.
class TableBackupContextProvider {
 public:
  virtual ~TableBackupContextProvider() = default;

  virtual Status Acquire(
      const DeltaKeyLayoutTableBackupRuntimeRequest& request,
      std::unique_ptr<TableBackupRuntimeContext>* context) = 0;
};

struct TableBackupResult {
  std::string backup_dir;
  SequenceNumber snapshot_sequence = 0;
  CommitSequenceNumber snapshot_csn = kInvalidCsn;
  Xid xmin = kInvalidXid;
  uint64_t table_count = 0;
  uint64_t file_count = 0;
  uint64_t entry_count = 0;
  uint64_t logical_bytes = 0;
};

struct TableRestoreOptions {
  std::string backup_dir;

  // Empty means all tables recorded in BACKUP_META.
  std::vector<TableBackupTableIdentity> tables;

  // Phase-1 restore only supports identity mapping into physically pristine
  // default and delta column families. The caller must keep the DB offline
  // (no reads, writes, snapshots, DDL, or compactions) for the whole call.
  bool require_pristine_column_families = true;
};

struct TableRestoreResult {
  uint64_t table_count = 0;
  uint64_t file_count = 0;
  uint64_t entry_count = 0;
};

class TableBackupEngine {
 public:
  // Runtime request entry point for the fixed binary layout. It acquires one
  // fresh context from `provider` and retains it through SST creation,
  // metadata persistence, final directory publication, and backup-root fsync.
  // A subset provider must resolve exactly the requested identities; an
  // all-tables provider must enumerate the catalog under its own guard.
  static Status CreateForDeltaKeyLayoutTablesAtRuntime(
      DB* db, ColumnFamilyHandle* default_cf, ColumnFamilyHandle* delta_cf,
      TableBackupContextProvider* provider,
      const DeltaKeyLayoutTableBackupRuntimeRequest& request,
      TableBackupResult* result);

  // Convenience entry point for the fixed binary layout described by
  // DeltaKeyLayoutTableBackupSpec. It derives identical canonical table
  // ranges for default and delta and validates every scanned key against the
  // exact 28-byte codec. Both column families must report bytewise-compatible
  // comparator order using BytewiseComparator's stable name.
  static Status CreateForDeltaKeyLayoutTables(
      DB* db, ColumnFamilyHandle* default_cf, ColumnFamilyHandle* delta_cf,
      TableBackupReadView* read_view,
      const std::vector<DeltaKeyLayoutTableBackupSpec>& tables,
      const TableBackupOptions& options, TableBackupResult* result);

  // Creates <backup_root>/<backup_id> through an adjacent .inprogress
  // directory. `specs` are normalized and checked for cross-table overlap.
  static Status Create(DB* db, ColumnFamilyHandle* default_cf,
                       ColumnFamilyHandle* delta_cf,
                       TableBackupReadView* read_view,
                       const std::vector<ResolvedTableBackupSpec>& specs,
                       const TableBackupOptions& options,
                       TableBackupResult* result);

  // Restores all or a selected subset of the recorded tables. Non-empty SSTs
  // for default and delta are installed by one IngestExternalFiles() call.
  static Status Restore(DB* db, ColumnFamilyHandle* default_cf,
                        ColumnFamilyHandle* delta_cf,
                        const TableRestoreOptions& options,
                        TableRestoreResult* result);
};

// Generic RocksDB view using one DB Snapshot. This is suitable for ordinary
// RocksDB. `db` is borrowed and must outlive the returned view. GaussDB
// transaction deployments must use the specialized factory below so CSN/xmin
// and GDCT visibility are retained.
Status NewDBSnapshotTableBackupReadView(
    DB* db, const ReadOptions& base_read_options,
    std::unique_ptr<TableBackupReadView>* read_view);

// Creates a read-only backup adapter over a snapshot-bearing GaussDB
// transaction. Both objects are borrowed and must outlive the returned view.
// The transaction must contain no pending or previously flushed writes.
Status NewGaussdbTableBackupReadView(
    TransactionDB* db, Transaction* transaction,
    const ReadOptions& base_read_options,
    std::unique_ptr<TableBackupReadView>* read_view);

// Helpers for the built-in delta key layout:
//   db_id[4] | table_id[4] | cuid[8] | offset[4] | udseq[8], big-endian.
TableBackupKeyRange MakeDeltaTableBackupRange(uint32_t db_id,
                                              uint32_t table_id);
bool DeltaKeyBelongsToTable(const Slice& key,
                            const TableBackupTableIdentity& table);

}  // namespace ROCKSDB_NAMESPACE
