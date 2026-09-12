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
constexpr char kCUDescKeyLayoutTableBackupCodecId[] =
    "gaussdb.fixed-be32-db-table-u64-cuid.v1";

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

struct TableBackupTargetIdentity {
  TableBackupColumnFamily column_family = TableBackupColumnFamily::kDefault;
  TableBackupTableIdentity table;

  bool operator==(const TableBackupTargetIdentity& other) const {
    return column_family == other.column_family && table == other.table;
  }

  bool operator<(const TableBackupTargetIdentity& other) const {
    return table < other.table ||
           (!(other.table < table) &&
            static_cast<uint8_t>(column_family) <
                static_cast<uint8_t>(other.column_family));
  }
};

// All ranges are half-open [begin, end). When end_is_infinite is true, `end`
// is ignored and the range extends to the end of the column family.
struct TableBackupKeyRange {
  std::string begin;
  std::string end;
  bool end_is_infinite = false;
};

// Legacy two-CF resolved form. New code should prefer
// ResolvedTableBackupTarget so a request can select the CF independently for
// every table. Empty ranges mean that CF is not selected, rather than that the
// selected table happens to contain no rows.
struct ResolvedTableBackupSpec {
  TableBackupTableIdentity table;
  std::string key_codec_id;
  std::string schema_fingerprint;
  std::vector<TableBackupKeyRange> default_ranges;
  std::vector<TableBackupKeyRange> delta_ranges;
};

// The physical unit consumed by the RocksDB backup engine. A selected target
// always names exactly one column family and one logical table. Its ranges
// describe the complete key domain for that target, including an empty table.
struct ResolvedTableBackupTarget {
  TableBackupColumnFamily column_family = TableBackupColumnFamily::kDefault;
  TableBackupTableIdentity table;
  std::string key_codec_id;
  std::string schema_fingerprint;
  std::vector<TableBackupKeyRange> ranges;
};

// Legacy convenience form selecting the same identity in both CFs. New code
// should use DeltaKeyLayoutTableBackupTarget. Delta keys use the complete 28B
// layout while default/CUDesc keys share its BE32(db_id)|BE32(table_id)
// prefix. The engine derives the same prefix range, then validates default as
// the exact 16B CUDesc layout and delta as the exact 28B delta layout.
struct DeltaKeyLayoutTableBackupSpec {
  TableBackupTableIdentity table;
  std::string schema_fingerprint;
};

struct DeltaKeyLayoutTableBackupTarget {
  TableBackupColumnFamily column_family = TableBackupColumnFamily::kDefault;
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

enum class TableBackupSelectionMode : uint8_t {
  kExplicit = 0,
  kAll = 1,
};

// One runtime selection scope. kExplicit requires a non-empty, duplicate-free
// table list. kAll requires an empty list and asks the provider to enumerate
// that CF's complete authoritative catalog under its catalog/DDL guard.
struct DeltaKeyLayoutTableBackupScope {
  TableBackupColumnFamily column_family = TableBackupColumnFamily::kDefault;
  TableBackupSelectionMode mode = TableBackupSelectionMode::kExplicit;
  std::vector<TableBackupTableIdentity> tables;
};

// A request submitted while the DB is already serving traffic. `scopes` is
// the v2 representation and may select default-only, delta-only, or different
// tables in each CF. When scopes is empty, the legacy tables/all_tables fields
// retain their v1 meaning and select both CFs.
struct DeltaKeyLayoutTableBackupRuntimeRequest {
  TableBackupOptions options;
  std::vector<TableBackupTableIdentity> tables;
  std::vector<DeltaKeyLayoutTableBackupScope> scopes;
};

// Per-request RAII state returned by TableBackupContextProvider. In addition
// to one read view, a production implementation owns the catalog/DDL guard,
// publication token, and logical GC/xmin pin needed by that view. Those
// resources must remain valid until this object is destroyed.
class TableBackupRuntimeContext : public TableBackupReadView {
 public:
  ~TableBackupRuntimeContext() override = default;

  // V2 providers override this and return exactly the requested physical
  // targets. The reference must remain stable for this context's lifetime.
  virtual const std::vector<DeltaKeyLayoutTableBackupTarget>&
  resolved_targets() const;

  // Compatibility hook for v1 providers. When resolved_targets() is empty,
  // the runtime entry point expands each legacy descriptor to both CFs.
  virtual const std::vector<DeltaKeyLayoutTableBackupSpec>& resolved_tables()
      const;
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

enum class GaussdbTableBackupProtection : uint8_t {
  // Drain and block local transaction publication for the ENTIRE backup,
  // pause flush/compaction, and pin CSNLog/GDCT history. Unresolved versions
  // encountered by the scan fail with Busy instead of consulting/waiting on
  // upstream transactions. This is a conservative local fallback, NOT proof
  // that an upstream/global CSN boundary is complete.
  kLocalConservative = 0,
  // The source lease guarantees publication completeness, an active-reader
  // xmin/data-version pin and stable catalog/DDL. Local writes may continue.
  // CSNLog and GDCT pruning are still pinned locally as defense in depth.
  kUpstreamManaged = 1,
};

// Acquired anew on each request, before the provider creates its transaction
// and RocksDB snapshot. The provider owns this lease through final fsync.
// In local mode it supplies C/xmin and explicit stable physical identities;
// in upstream mode it additionally owns the upstream guards described above.
// Neither mode derives a safe global C from CSNLog or permits concurrent DDL,
// raw root-DB writes, ingestion, XLOG replay, or administrative maintenance.
class GaussdbTableBackupSourceLease {
 public:
  virtual ~GaussdbTableBackupSourceLease() = default;
  ReadOptions read_options;
  std::vector<DeltaKeyLayoutTableBackupTarget> targets;
  virtual Status Revalidate() const = 0;

  // Called once after S has been captured. An upstream implementation may
  // release its short publication fence here, retaining all history/DDL pins.
  virtual Status SnapshotAcquired(SequenceNumber /*sequence*/) {
    return Status::OK();
  }
};

struct GaussdbTableBackupProviderOptions {
  GaussdbTableBackupProtection protection =
      GaussdbTableBackupProtection::kLocalConservative;
  // Bounds waiting for in-flight local transaction publications, not the
  // subsequent background-job drain or total backup duration.
  uint64_t publication_drain_timeout_ms = 5000;
  std::function<Status(const DeltaKeyLayoutTableBackupRuntimeRequest&,
                       std::unique_ptr<GaussdbTableBackupSourceLease>*)>
      acquire_source;
};

// Creates a reusable provider, NOT a snapshot. DB must outlive the provider
// and every request context. Use explicit targets without a catalog; kAll
// still requires authoritative enumeration by acquire_source. Hooks must not
// write to this DB or start a nested local backup while local protection is
// held. No automatic fallback from upstream mode to local mode is performed.
Status NewGaussdbTableBackupContextProvider(
    TransactionDB* db, const GaussdbTableBackupProviderOptions& options,
    std::unique_ptr<TableBackupContextProvider>* provider);

struct TableBackupResult {
  std::string backup_dir;
  SequenceNumber snapshot_sequence = 0;
  CommitSequenceNumber snapshot_csn = kInvalidCsn;
  Xid xmin = kInvalidXid;
  uint64_t table_count = 0;
  uint64_t target_count = 0;
  uint64_t column_family_count = 0;
  uint64_t file_count = 0;
  uint64_t entry_count = 0;
  uint64_t logical_bytes = 0;
};

struct TableRestoreOptions {
  std::string backup_dir;

  // V2 target selection. Empty means all recorded targets unless the legacy
  // `tables` selector below is non-empty.
  std::vector<TableBackupTargetIdentity> targets;

  // Legacy selector: selects every recorded CF target for each listed table.
  // It is mutually exclusive with `targets`. Both empty means restore all.
  std::vector<TableBackupTableIdentity> tables;

  // Phase-1 restore only supports identity mapping into physically pristine
  // selected column families. Unselected CFs need not be pristine or bound,
  // but the caller must keep the DB offline (no reads, writes, snapshots, DDL,
  // or compactions) for the whole call.
  bool require_pristine_column_families = true;
};

struct TableRestoreResult {
  uint64_t table_count = 0;
  uint64_t target_count = 0;
  uint64_t column_family_count = 0;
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

  // Legacy convenience entry point selecting both CFs for every identity. It
  // derives identical canonical prefix ranges, validates default as 16-byte
  // CUDesc and delta as 28-byte delta keys, and requires bytewise order.
  static Status CreateForDeltaKeyLayoutTables(
      DB* db, ColumnFamilyHandle* default_cf, ColumnFamilyHandle* delta_cf,
      TableBackupReadView* read_view,
      const std::vector<DeltaKeyLayoutTableBackupSpec>& tables,
      const TableBackupOptions& options, TableBackupResult* result);

  // V2 fixed-prefix entry point. Each target independently selects one CF.
  // A handle may be null when that CF is not selected by any target.
  static Status CreateForDeltaKeyLayoutTargets(
      DB* db, ColumnFamilyHandle* default_cf, ColumnFamilyHandle* delta_cf,
      TableBackupReadView* read_view,
      const std::vector<DeltaKeyLayoutTableBackupTarget>& targets,
      const TableBackupOptions& options, TableBackupResult* result);

  // Creates <backup_root>/<backup_id> through an adjacent .inprogress
  // directory. `specs` are normalized and checked for cross-table overlap.
  static Status Create(DB* db, ColumnFamilyHandle* default_cf,
                       ColumnFamilyHandle* delta_cf,
                       TableBackupReadView* read_view,
                       const std::vector<ResolvedTableBackupSpec>& specs,
                       const TableBackupOptions& options,
                       TableBackupResult* result);

  // V2 low-level entry point. Only handles referenced by `targets` are
  // required. Every target must contain at least one complete range.
  static Status CreateTargets(
      DB* db, ColumnFamilyHandle* default_cf, ColumnFamilyHandle* delta_cf,
      TableBackupReadView* read_view,
      const std::vector<ResolvedTableBackupTarget>& targets,
      const TableBackupOptions& options, TableBackupResult* result);

  // Restores all or a selected subset of recorded physical targets. Non-empty
  // SSTs for all selected CFs are installed by one IngestExternalFiles() call.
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
bool CUDescKeyBelongsToTable(const Slice& key,
                             const TableBackupTableIdentity& table);

// Checks the shared BE32(db_id)|BE32(table_id) prefix. Unlike the delta
// helper, this accepts the shorter default/CUDesc key layout.
bool TablePrefixKeyBelongsToTable(const Slice& key,
                                  const TableBackupTableIdentity& table);

}  // namespace ROCKSDB_NAMESPACE
