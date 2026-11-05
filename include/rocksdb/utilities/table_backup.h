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

// Only the default column family is currently supported; historical
// non-default requests are rejected. Its role in a GaussDB deployment must
// be established by the integration rather than inferred from its name.
enum class TableBackupColumnFamily : uint8_t {
  kDefault = 0,
};

// Persisted in BACKUP_META for the built-in fixed key layout. This identifier
// is part of the backup format and must remain stable.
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

// Resolved ranges for default/CUDesc. Prefer the fixed-layout entry point
// when selecting complete physical tables by ID.
struct ResolvedTableBackupSpec {
  TableBackupTableIdentity table;
  std::string key_codec_id;
  std::string schema_fingerprint;
  std::vector<TableBackupKeyRange> default_ranges;
};

// The physical unit consumed by the RocksDB backup engine. A selected target
// always names exactly one column family and one physical table. Its ranges
// describe the complete key domain for that target, including an empty table.
struct ResolvedTableBackupTarget {
  TableBackupColumnFamily column_family = TableBackupColumnFamily::kDefault;
  TableBackupTableIdentity table;
  std::string key_codec_id;
  std::string schema_fingerprint;
  std::vector<TableBackupKeyRange> ranges;
};

// Fixed CUDesc layout: BE32(db_id)|BE32(table_id)|BE64(cuid).
struct DefaultTableBackupSpec {
  TableBackupTableIdentity table;
  std::string schema_fingerprint;
};

struct DefaultTableBackupTarget {
  TableBackupColumnFamily column_family = TableBackupColumnFamily::kDefault;
  TableBackupTableIdentity table;
  std::string schema_fingerprint;
};

// A read view owns or pins one logical snapshot for the complete backup. The
// engine supplies iterator bounds in ReadOptions. Implementations must retain
// the same physical/logical visibility boundary for default.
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

  // Whole-CF backup package filesystem. Null uses the source DB's Env.
  // The Env must remain alive throughout the synchronous operation. This is
  // not used by the older per-table backup APIs.
  Env* backup_env = nullptr;

  // Audit metadata only. Setting this does not enumerate a table catalog;
  // the caller must still supply every table, including empty tables.
  bool all_tables = false;

  // Optional ownership check in addition to range bounds and the built-in
  // 16-byte CUDesc key validation.
  std::function<Status(const TableBackupTableIdentity&, TableBackupColumnFamily,
                       const Slice&)>
      validate_key;
};

enum class TableBackupSelectionMode : uint8_t {
  kExplicit = 0,
  kAll = 1,
};

// Optional default scope. kAll asks the provider for the complete physical
// table list, including empty tables. No other CF is supported.
struct DefaultTableBackupScope {
  TableBackupColumnFamily column_family = TableBackupColumnFamily::kDefault;
  TableBackupSelectionMode mode = TableBackupSelectionMode::kExplicit;
  std::vector<TableBackupTableIdentity> tables;
};

// Runtime default-only request. Use tables plus options.all_tables,
// or a single default scope; never both.
struct DefaultTableBackupRuntimeRequest {
  TableBackupOptions options;
  std::vector<TableBackupTableIdentity> tables;
  std::vector<DefaultTableBackupScope> scopes;
};

// Simplified request for a kernel-side Roach/SQL adapter. Identities are
// already resolved from the upstream Map to default/CUDesc key prefixes;
// they are NOT necessarily user-table OIDs or RelFileNode.relNode values.
struct DefaultTableBackupRequest {
  // Already scoped to the source instance by the caller. The engine creates
  // exactly <backup_root>/<backup_id>; it does not append instance names.
  std::string backup_root;
  std::string backup_id;
  // Always an explicit, nonempty list, including empty physical tables.
  // For all_tables, the caller supplies the complete upstream Map selection;
  // the engine does not enumerate a catalog or infer tables from existing KV.
  std::vector<TableBackupTableIdentity> tables;
  bool all_tables = false;
  uint64_t target_sst_size = 128ULL << 20;
  size_t readahead_size = 2ULL << 20;
};

// Internal visibility context, normalized by the kernel-side adapter from
// the existing upstream backup context. These are not new mandatory SQL
// arguments. C is the GaussDB read boundary (committed CSN < C); xmin is the
// associated XID history boundary. Neither is an XLOG LSN.
//
// The caller guarantees that all transactions visible at C are published
// before Backup captures its RocksDB snapshot, and retains the required data,
// transaction history and physical identities for the entire synchronous call.
// No new lease/token service is required. The engine trusts that contract;
// it neither creates a global barrier nor converts an LSN into a read view.
struct GaussdbTableBackupContext {
  CommitSequenceNumber snapshot_csn = kInvalidCsn;
  Xid xmin = kInvalidXid;
};

// Whole-CF backup for the existing GaussDB CUDesc and Delta relations.
// The caller supplies handles from the source/target DB; table selection and
// physical identity conversion are performed by the GaussDB restore caller.
enum class GaussdbBackupColumnFamily : uint8_t { kCUDesc = 0, kDelta = 1 };

struct GaussdbBackupColumnFamilies {
  ColumnFamilyHandle* cudesc = nullptr;
  ColumnFamilyHandle* delta = nullptr;
};

// Source relation identity used by the GaussDB restore path. The source key
// prefix is BE32(database_id) followed by BE32(relfilenode).
struct GaussdbBackupRelation {
  GaussdbBackupColumnFamily column_family = GaussdbBackupColumnFamily::kCUDesc;
  uint32_t database_id = 0;
  uint32_t relfilenode = 0;
  // The restore point from the existing snapshot.info, not an XLOG LSN.
  CommitSequenceNumber expected_snapshot_csn = kInvalidCsn;
};

using GaussdbBackupRecordVisitor =
    std::function<Status(GaussdbBackupColumnFamily, const Slice&, const Slice&)>;

// Per-request state: one fixed read view plus the resolved physical targets.
// Publication completeness, history retention and stable identities must hold
// throughout the call. They may be maintained externally by the upstream
// backup protocol; no new upstream catalog or lease/token API is required.
class TableBackupRuntimeContext : public TableBackupReadView {
 public:
  ~TableBackupRuntimeContext() override = default;

  // V2 providers override this and return exactly the requested physical
  // targets. The reference must remain stable for this context's lifetime.
  virtual const std::vector<DefaultTableBackupTarget>& resolved_targets() const;

  // Compatibility hook for v1 providers. When resolved_targets() is empty,
  // the runtime entry point expands each legacy descriptor to default.
  virtual const std::vector<DefaultTableBackupSpec>& resolved_tables() const;
};

// The provider object may be long-lived, but Acquire() must build a fresh
// context only after each backup request arrives. It must not return a
// startup-time or previously used snapshot. Acquire() is called exactly once
// for every request that passes the entry point's static validation.
class TableBackupContextProvider {
 public:
  virtual ~TableBackupContextProvider() = default;

  virtual Status Acquire(
      const DefaultTableBackupRuntimeRequest& request,
      std::unique_ptr<TableBackupRuntimeContext>* context) = 0;
};

enum class GaussdbTableBackupProtection : uint8_t {
  // Drain and block local transaction publication for the ENTIRE backup,
  // pause flush/compaction, and pin CSNLog history. Unresolved versions
  // encountered by the scan fail with Busy instead of consulting/waiting on
  // upstream transactions. This is a conservative local fallback, NOT proof
  // that an upstream/global CSN boundary is complete.
  kLocalConservative = 0,
  // The source lease guarantees publication completeness, an active-reader
  // xmin/data-version pin and stable catalog/DDL. Local writes may continue.
  // CSNLog pruning is still pinned locally as defense in depth.
  kUpstreamManaged = 1,
};

// Acquired anew on each request, before the provider creates its transaction
// and RocksDB snapshot. The provider owns this lease through final fsync.
// In local mode it supplies C/xmin and explicit stable physical identities;
// in upstream mode the caller also maintains the guarantees described above,
// either externally or through resources owned by this local adapter.
// Neither mode derives a safe global C from CSNLog or permits concurrent DDL,
// raw root-DB writes, ingestion, XLOG replay, or administrative maintenance.
class GaussdbTableBackupSourceLease {
 public:
  virtual ~GaussdbTableBackupSourceLease() = default;
  ReadOptions read_options;
  std::vector<DefaultTableBackupTarget> targets;
  // The integration may rely on externally maintained guarantees instead
  // of introducing a new upstream lease/token API. Override if their validity
  // can be checked. The default does NOT establish retention/publication/DDL
  // protection; the caller must maintain those guarantees for the full call.
  virtual Status Revalidate() const { return Status::OK(); }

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
  std::function<Status(const DefaultTableBackupRuntimeRequest&,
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

  // Paths relative to backup_dir: BACKUP_META plus all SST files. Only
  // returned after successful publication; transport is the caller's job.
  std::vector<std::string> files;
};

struct TableRestoreOptions {
  std::string backup_dir;

  // V2 target selection. Empty means all recorded targets unless the legacy
  // `tables` selector below is non-empty.
  std::vector<TableBackupTargetIdentity> targets;

  // Selects the recorded default target for each listed table. It is mutually
  // exclusive with `targets`. Both empty means restore all recorded tables.
  std::vector<TableBackupTableIdentity> tables;

  // Phase-1 restore only supports identity mapping into a physically pristine
  // default CF. Other CFs need not be pristine or bound,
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

// Receives one selected record from a table backup. The key and value slices
// are valid only until the callback returns. The visitor owns any target
// identity conversion, writes, transaction boundaries, and rollback. Records
// from different files or tables are not guaranteed to be globally ordered.
using TableBackupRecordVisitor =
    std::function<Status(const TableBackupTargetIdentity&, const Slice&,
                         const Slice&)>;

class TableBackupEngine {
 public:
  // Export both complete CFs using one GaussDB read view. The physical
  // snapshot is captured during this call, not reconstructed at a historical
  // LSN. The upper layer maintains publication, history and DDL guarantees
  // through this call; context supplies its logical CSN and xmin boundaries.
  static Status Backup(TransactionDB* db,
                       const GaussdbBackupColumnFamilies& column_families,
                       const TableBackupOptions& options,
                       const GaussdbTableBackupContext& context,
                       TableBackupResult* result);

  // Low-level equivalent for tests and callers that already hold a view
  // belonging to db. options.validate_key is not applicable to whole CFs.
  static Status CreateColumnFamilyBackup(
      DB* db, const GaussdbBackupColumnFamilies& column_families,
      TableBackupReadView* view, const TableBackupOptions& options,
      TableBackupResult* result);

  // Verify a previously published whole-CF package before reusing it after a
  // repeated SQL request. The published package must remain immutable.
  static Status VerifyColumnFamilyBackup(
      DB* db, const GaussdbBackupColumnFamilies& column_families,
      const std::string& backup_dir, const std::string& expected_backup_id,
      const GaussdbTableBackupContext& context, Env* backup_env = nullptr);

  // Validates the complete package before visiting any records. The caller
  // must keep the package immutable and owns filtering, mapping and rollback.
  static Status RestoreColumnFamilyBackup(
      DB* db, const GaussdbBackupColumnFamilies& column_families,
      const std::string& backup_dir, const GaussdbBackupRecordVisitor& visitor,
      TableRestoreResult* result, Env* backup_env = nullptr);

  // Visit only the requested source relation. The caller performs the old/new
  // relfilenode rewrite and target transaction writes. A successful empty
  // result does not prove whether the source relation existed in the catalog.
  // The required expected_snapshot_csn must match the backup metadata. This
  // overload currently verifies and scans the complete backup package.
  static Status RestoreColumnFamilyBackup(
      DB* db, const GaussdbBackupColumnFamilies& column_families,
      const std::string& backup_dir, const GaussdbBackupRelation& relation,
      const GaussdbBackupRecordVisitor& visitor, TableRestoreResult* result,
      Env* backup_env = nullptr);

  // Recommended kernel-side entry point. Hides the default CF and provider,
  // always uses kUpstreamManaged, and never falls back to pausing transaction
  // publication or background work. Captures a new RocksDB snapshot for this
  // request while preserving the supplied logical C/xmin boundary unchanged.
  // The DB is borrowed; Roach must invoke this in the process owning the DB
  // through its existing registered SQL/C entry, not pass DB* across processes.
  // No original SST filenames, raw versions, XLOG or CU payloads are exported.
  static Status Backup(TransactionDB* db,
                       const DefaultTableBackupRequest& request,
                       const GaussdbTableBackupContext& context,
                       TableBackupResult* result);

  // Recommended restore entry for an already-open isolated target (or a
  // temporary CUDesc reader DB). Selects its default CF automatically and
  // retains all of the low-level Restore prerequisites. It does not open the
  // backup package as a DB, rewrite physical IDs/CU references, or replay logs.
  static Status Restore(DB* db, const TableRestoreOptions& options,
                        TableRestoreResult* result);

  // Visit selected records without ingesting SSTs or modifying db. The DB
  // supplies the filesystem and compatible default-CF options; it need not
  // be empty or offline. All selected files are checked before the first
  // callback. The caller must keep the published backup immutable throughout
  // the call and must handle rollback if a callback or subsequent read fails.
  // require_pristine_column_families applies only to the ingestion overload.
  // Only the currently supported default-CF backup format is accepted.
  static Status Restore(DB* db, const TableRestoreOptions& options,
                        const TableBackupRecordVisitor& visitor,
                        TableRestoreResult* result);

  // Runtime request entry point for the fixed binary layout. It acquires one
  // fresh context from `provider` and retains it through SST creation,
  // metadata persistence, final directory publication, and backup-root fsync.
  // A subset provider must resolve exactly the requested identities; an
  // all-tables provider must supply the upstream's complete stable table list.
  static Status CreateForDefaultTablesAtRuntime(
      DB* db, ColumnFamilyHandle* default_cf,
      TableBackupContextProvider* provider,
      const DefaultTableBackupRuntimeRequest& request,
      TableBackupResult* result);

  // Derives canonical default/CUDesc ranges from physical table identities.
  static Status CreateForDefaultTables(
      DB* db, ColumnFamilyHandle* default_cf, TableBackupReadView* read_view,
      const std::vector<DefaultTableBackupSpec>& tables,
      const TableBackupOptions& options, TableBackupResult* result);

  // Explicit default-only targets. Other CF values are rejected.
  static Status CreateForDefaultTargets(
      DB* db, ColumnFamilyHandle* default_cf, TableBackupReadView* read_view,
      const std::vector<DefaultTableBackupTarget>& targets,
      const TableBackupOptions& options, TableBackupResult* result);

  // Creates <backup_root>/<backup_id> through an adjacent .inprogress
  // directory. `specs` are normalized and checked for cross-table overlap.
  static Status Create(DB* db, ColumnFamilyHandle* default_cf,
                       TableBackupReadView* read_view,
                       const std::vector<ResolvedTableBackupSpec>& specs,
                       const TableBackupOptions& options,
                       TableBackupResult* result);

  // Low-level entry point. The default handle is required; every target
  // must contain at least one complete range.
  static Status CreateTargets(
      DB* db, ColumnFamilyHandle* default_cf, TableBackupReadView* read_view,
      const std::vector<ResolvedTableBackupTarget>& targets,
      const TableBackupOptions& options, TableBackupResult* result);

  // Restores all or a subset of recorded default targets, using one
  // IngestExternalFiles() call. Historical multi-CF/v1 packages are rejected.
  static Status Restore(DB* db, ColumnFamilyHandle* default_cf,
                        const TableRestoreOptions& options,
                        TableRestoreResult* result);

  static Status Restore(DB* db, ColumnFamilyHandle* default_cf,
                        const TableRestoreOptions& options,
                        const TableBackupRecordVisitor& visitor,
                        TableRestoreResult* result);
};

// Generic RocksDB view using one DB Snapshot. This is suitable for ordinary
// RocksDB. `db` is borrowed and must outlive the returned view. GaussDB
// transaction deployments must use the specialized factory below so CSN/xmin
// visibility are retained.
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

// Helpers for the fixed 16-byte CUDesc key layout.
TableBackupKeyRange MakeDefaultTableBackupRange(uint32_t db_id,
                                                uint32_t table_id);
bool CUDescKeyBelongsToTable(const Slice& key,
                             const TableBackupTableIdentity& table);

// Checks the shared BE32(db_id)|BE32(table_id) prefix.
bool TablePrefixKeyBelongsToTable(const Slice& key,
                                  const TableBackupTableIdentity& table);

}  // namespace ROCKSDB_NAMESPACE
