// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).

#include "rocksdb/utilities/table_backup.h"

#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "file/file_util.h"
#include "port/stack_trace.h"
#include "rocksdb/db.h"
#include "rocksdb/options.h"
#include "rocksdb/utilities/transaction.h"
#include "rocksdb/utilities/transaction_db.h"
#include "test_util/sync_point.h"
#include "test_util/testharness.h"
#include "test_util/testutil.h"
#include "util/coding.h"
#include "util/crc32c.h"

namespace ROCKSDB_NAMESPACE {

namespace {

void AppendBigEndian32(std::string* key, uint32_t value) {
  for (int shift = 24; shift >= 0; shift -= 8) {
    key->push_back(static_cast<char>(value >> shift));
  }
}

void AppendBigEndian64(std::string* key, uint64_t value) {
  for (int shift = 56; shift >= 0; shift -= 8) {
    key->push_back(static_cast<char>(value >> shift));
  }
}

std::string DeltaKey(uint32_t db_id, uint32_t table_id, uint64_t cuid,
                     uint32_t offset, uint64_t udseq) {
  std::string key;
  AppendBigEndian32(&key, db_id);
  AppendBigEndian32(&key, table_id);
  AppendBigEndian64(&key, cuid);
  AppendBigEndian32(&key, offset);
  AppendBigEndian64(&key, udseq);
  return key;
}

std::string CUDescKey(uint32_t db_id, uint32_t table_id, uint64_t cuid) {
  std::string key;
  AppendBigEndian32(&key, db_id);
  AppendBigEndian32(&key, table_id);
  AppendBigEndian64(&key, cuid);
  return key;
}

struct OpenedDb {
  DB* db = nullptr;
  std::vector<ColumnFamilyHandle*> handles;

  ~OpenedDb() { Close(); }

  void Close() {
    if (db == nullptr) return;
    for (auto* handle : handles) {
      EXPECT_OK(db->DestroyColumnFamilyHandle(handle));
    }
    handles.clear();
    delete db;
    db = nullptr;
  }
};

struct RuntimeContextState {
  uint64_t acquire_calls = 0;
  uint64_t revalidate_calls = 0;
  uint64_t destroyed_contexts = 0;
  int fail_revalidate_call = 0;
  std::vector<SequenceNumber> acquired_sequences;
  Env* env = nullptr;
  std::string expected_final_dir;
  bool final_dir_visible_when_destroyed = false;
};

class RuntimeTestContext final : public TableBackupRuntimeContext {
 public:
  RuntimeTestContext(std::unique_ptr<TableBackupReadView> read_view,
                     std::vector<DefaultTableBackupSpec> resolved_tables,
                     std::vector<DefaultTableBackupTarget> resolved_targets,
                     RuntimeContextState* state)
      : read_view_(std::move(read_view)),
        resolved_tables_(std::move(resolved_tables)),
        resolved_targets_(std::move(resolved_targets)),
        state_(state) {}

  ~RuntimeTestContext() override {
    ++state_->destroyed_contexts;
    if (state_->env != nullptr && !state_->expected_final_dir.empty()) {
      state_->final_dir_visible_when_destroyed =
          state_->env->FileExists(state_->expected_final_dir).ok();
    }
  }

  SequenceNumber snapshot_sequence() const override {
    return read_view_->snapshot_sequence();
  }

  CommitSequenceNumber snapshot_csn() const override {
    return read_view_->snapshot_csn();
  }

  Xid xmin() const override { return read_view_->xmin(); }

  Status NewIterator(ColumnFamilyHandle* column_family,
                     const ReadOptions& read_options,
                     std::unique_ptr<Iterator>* iterator) override {
    return read_view_->NewIterator(column_family, read_options, iterator);
  }

  Status GetPlainValue(const Iterator& iterator, Slice* value) const override {
    return read_view_->GetPlainValue(iterator, value);
  }

  Status Revalidate() const override {
    ++state_->revalidate_calls;
    if (state_->fail_revalidate_call > 0 &&
        state_->revalidate_calls ==
            static_cast<uint64_t>(state_->fail_revalidate_call)) {
      return Status::Aborted("injected runtime context invalidation");
    }
    return read_view_->Revalidate();
  }

  const std::vector<DefaultTableBackupSpec>& resolved_tables() const override {
    return resolved_tables_;
  }

  const std::vector<DefaultTableBackupTarget>& resolved_targets()
      const override {
    return resolved_targets_;
  }

 private:
  std::unique_ptr<TableBackupReadView> read_view_;
  std::vector<DefaultTableBackupSpec> resolved_tables_;
  std::vector<DefaultTableBackupTarget> resolved_targets_;
  RuntimeContextState* state_;
};

class RuntimeTestContextProvider final : public TableBackupContextProvider {
 public:
  RuntimeTestContextProvider(
      DB* db, std::vector<DefaultTableBackupSpec> resolved_tables,
      RuntimeContextState* state)
      : db_(db), resolved_tables_(std::move(resolved_tables)), state_(state) {}

  RuntimeTestContextProvider(
      DB* db, std::vector<DefaultTableBackupTarget> resolved_targets,
      RuntimeContextState* state)
      : db_(db),
        resolved_targets_(std::move(resolved_targets)),
        state_(state) {}

  Status Acquire(const DefaultTableBackupRuntimeRequest& request,
                 std::unique_ptr<TableBackupRuntimeContext>* context) override {
    ++state_->acquire_calls;
    if (context == nullptr) {
      return Status::InvalidArgument("runtime context output is null");
    }
    context->reset();
    if (!acquire_status.ok()) return acquire_status;
    if (return_null_context) return Status::OK();
    if (on_acquire) {
      Status s = on_acquire(request);
      if (!s.ok()) return s;
    }

    std::unique_ptr<TableBackupReadView> read_view;
    Status s = NewDBSnapshotTableBackupReadView(db_, ReadOptions(), &read_view);
    if (!s.ok()) return s;
    state_->acquired_sequences.push_back(read_view->snapshot_sequence());
    if (after_snapshot) {
      s = after_snapshot();
      if (!s.ok()) return s;
    }
    context->reset(new RuntimeTestContext(std::move(read_view),
                                          resolved_tables_, resolved_targets_,
                                          state_));
    return Status::OK();
  }

  Status acquire_status;
  bool return_null_context = false;
  std::function<Status()> after_snapshot;
  std::function<Status(const DefaultTableBackupRuntimeRequest&)> on_acquire;

 private:
  DB* db_;
  std::vector<DefaultTableBackupSpec> resolved_tables_;
  std::vector<DefaultTableBackupTarget> resolved_targets_;
  RuntimeContextState* state_;
};

}  // namespace

class TableBackupTest : public testing::Test {
 public:
  TableBackupTest() : env_(Env::Default()) {
    root_ = test::PerThreadDBPath(env_, "table_backup_test");
    DestroyDir(env_, root_).PermitUncheckedError();
    EXPECT_OK(env_->CreateDirIfMissing(root_));
  }

  ~TableBackupTest() override {
    source_.Close();
    target_.Close();
    DestroyDir(env_, root_).PermitUncheckedError();
  }

 protected:
  Status Open(const std::string& path, bool add_intermediate_cf,
              OpenedDb* opened,
              const Comparator* default_comparator = BytewiseComparator()) {
    Options options;
    options.env = env_;
    options.create_if_missing = true;
    options.create_missing_column_families = true;
    DBOptions db_options(options);

    ColumnFamilyOptions default_options(options);
    default_options.comparator = default_comparator;
    ColumnFamilyOptions delta_options(options);
    // This fixture exercises ordinary RocksDB; gaussdb_table_backup_test
    // covers the transaction integration without Delta optimizations.
    std::vector<ColumnFamilyDescriptor> descriptors;
    descriptors.emplace_back(kDefaultColumnFamilyName, default_options);
    if (add_intermediate_cf) {
      descriptors.emplace_back("other", default_options);
    }
    descriptors.emplace_back("delta", delta_options);
    return DB::Open(db_options, path, descriptors, &opened->handles,
                    &opened->db);
  }

  Status CreateBackup(const std::string& backup_id, TableBackupResult* result) {
    ReadOptions read_options;
    std::unique_ptr<TableBackupReadView> view;
    Status s =
        NewDBSnapshotTableBackupReadView(source_.db, read_options, &view);
    if (!s.ok()) return s;

    // These writes are deliberately later than the shared snapshot.
    s = source_.db->Put(WriteOptions(), source_.handles[0], "a/post", "late");
    if (!s.ok()) return s;
    s = source_.db->Put(WriteOptions(), source_.handles[1],
                        DeltaKey(7, 11, 900, 1, 1), "late-delta");
    if (!s.ok()) return s;

    ResolvedTableBackupSpec table1;
    table1.table = {7, 11};
    table1.key_codec_id = "test-v1";
    table1.schema_fingerprint = "schema-11";
    table1.default_ranges.push_back({"a", "b", false});

    ResolvedTableBackupSpec table2;
    table2.table = {7, 22};
    table2.key_codec_id = "test-v1";
    table2.schema_fingerprint = "schema-22";
    table2.default_ranges.push_back({"b", "c", false});

    TableBackupOptions options;
    options.backup_root = root_ + "/backups";
    options.backup_id = backup_id;
    options.target_sst_size = 1;
    options.all_tables = true;
    options.validate_key = [](const TableBackupTableIdentity& table,
                              TableBackupColumnFamily /*column_family*/,
                              const Slice& key) -> Status {
      const char expected = table.table_id == 11 ? 'a' : 'b';
      if (key.empty() || key.data()[0] != expected) {
        return Status::Corruption("default key belongs to another table");
      }
      return Status::OK();
    };
    return TableBackupEngine::Create(source_.db, source_.handles[0], view.get(),
                                     {table1, table2}, options, result);
  }

  Env* env_;
  std::string root_;
  OpenedDb source_;
  OpenedDb target_;
};

TEST_F(TableBackupTest, DefaultRangeAndOwnershipHelpers) {
  const TableBackupKeyRange range =
      MakeDefaultTableBackupRange(0x01020304, 0xfffffffe);
  ASSERT_EQ(range.begin.size(), 8U);
  ASSERT_FALSE(range.end_is_infinite);
  ASSERT_EQ(range.begin, std::string("\x01\x02\x03\x04\xff\xff\xff\xfe", 8));
  ASSERT_EQ(range.end, std::string("\x01\x02\x03\x04\xff\xff\xff\xff", 8));
  ASSERT_LT(BytewiseComparator()->Compare(range.begin, range.end), 0);

  const TableBackupKeyRange carry =
      MakeDefaultTableBackupRange(0x01020304, 0xffffffff);
  ASSERT_EQ(carry.begin, std::string("\x01\x02\x03\x04\xff\xff\xff\xff", 8));
  ASSERT_EQ(carry.end, std::string("\x01\x02\x03\x05", 4));
  ASSERT_FALSE(carry.end_is_infinite);

  const std::string matching = CUDescKey(0x01020304, 0xfffffffe, 5);
  ASSERT_TRUE(CUDescKeyBelongsToTable(matching, {0x01020304, 0xfffffffe}));
  ASSERT_FALSE(CUDescKeyBelongsToTable(matching, {0x01020305, 0xfffffffe}));
  ASSERT_FALSE(CUDescKeyBelongsToTable("short", {0x01020304, 0xfffffffe}));
  ASSERT_FALSE(CUDescKeyBelongsToTable(
      Slice(matching.data(), matching.size() - 1), {0x01020304, 0xfffffffe}));
  ASSERT_FALSE(
      CUDescKeyBelongsToTable(matching + "x", {0x01020304, 0xfffffffe}));

  const TableBackupKeyRange infinite =
      MakeDefaultTableBackupRange(0xffffffff, 0xffffffff);
  ASSERT_EQ(infinite.begin, std::string(8, '\xff'));
  ASSERT_TRUE(infinite.end_is_infinite);
  ASSERT_TRUE(infinite.end.empty());
}

TEST_F(TableBackupTest, CUDescOwnershipHelperRequiresExact16ByteKey) {
  const TableBackupTableIdentity table{0x01020304, 0xfffffffe};
  const std::string matching = CUDescKey(table.db_id, table.table_id, 5);
  ASSERT_EQ(matching.size(), 16U);
  ASSERT_TRUE(CUDescKeyBelongsToTable(matching, table));
  ASSERT_TRUE(TablePrefixKeyBelongsToTable(matching, table));

  ASSERT_FALSE(CUDescKeyBelongsToTable(
      Slice(matching.data(), matching.size() - 1), table));
  ASSERT_FALSE(CUDescKeyBelongsToTable(matching + "x", table));
  ASSERT_FALSE(CUDescKeyBelongsToTable(
      CUDescKey(table.db_id, table.table_id + 1, 5), table));

  const std::string delta = DeltaKey(table.db_id, table.table_id, 5, 7, 9);
  ASSERT_FALSE(CUDescKeyBelongsToTable(delta, table));
  ASSERT_TRUE(TablePrefixKeyBelongsToTable(delta, table));
  ASSERT_FALSE(TablePrefixKeyBelongsToTable("short", table));
}

TEST_F(TableBackupTest, WholeColumnFamilyBackupUsesOneSnapshotAndVisitsBoth) {
  ASSERT_OK(Open(root_ + "/source", false, &source_));
  ASSERT_OK(Open(root_ + "/target", false, &target_));
  ColumnFamilyHandle* source_cudesc = nullptr;
  ColumnFamilyHandle* target_cudesc = nullptr;
  ASSERT_OK(source_.db->CreateColumnFamily(ColumnFamilyOptions(), "cudesc",
                                           &source_cudesc));
  source_.handles.push_back(source_cudesc);
  ASSERT_OK(target_.db->CreateColumnFamily(ColumnFamilyOptions(), "cudesc",
                                           &target_cudesc));
  target_.handles.push_back(target_cudesc);
  GaussdbBackupColumnFamilies source_cfs{source_cudesc, source_.handles[1]};
  GaussdbBackupColumnFamilies target_cfs{target_cudesc, target_.handles[1]};
  ASSERT_OK(source_.db->Put(WriteOptions(), source_cfs.cudesc, "c1", "old-c"));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_cfs.delta, "d1", "old-d"));
  ASSERT_OK(target_.db->Put(WriteOptions(), target_cfs.delta, "keep", "value"));

  std::unique_ptr<TableBackupReadView> view;
  ASSERT_OK(NewDBSnapshotTableBackupReadView(source_.db, ReadOptions(), &view));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_cfs.cudesc, "c1", "new-c"));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_cfs.delta, "d2", "new-d"));
  TableBackupOptions options;
  options.backup_root = root_ + "/whole";
  options.backup_id = "both";
  options.target_sst_size = 1;
  TableBackupResult backup;
  ASSERT_OK(TableBackupEngine::CreateColumnFamilyBackup(
      source_.db, source_cfs, view.get(), options, &backup));
  ASSERT_EQ(backup.column_family_count, 2U);
  ASSERT_EQ(backup.entry_count, 2U);
  ASSERT_EQ(backup.file_count, 2U);
  std::map<std::string, std::string> values;
  TableRestoreResult restored;
  ASSERT_OK(TableBackupEngine::RestoreColumnFamilyBackup(
      target_.db, target_cfs, backup.backup_dir,
      [&values](GaussdbBackupColumnFamily cf, const Slice& key,
                const Slice& value) {
        values[(cf == GaussdbBackupColumnFamily::kCUDesc ? "c/" : "d/") +
               key.ToString()] = value.ToString();
        return Status::OK();
      },
      &restored));
  ASSERT_EQ(restored.entry_count, 2U);
  ASSERT_EQ(values.size(), 2U);
  ASSERT_EQ(values["c/c1"], "old-c");
  ASSERT_EQ(values["d/d1"], "old-d");
  std::string value;
  ASSERT_OK(target_.db->Get(ReadOptions(), target_cfs.delta, "keep", &value));
  ASSERT_EQ(value, "value");
}

TEST_F(TableBackupTest, WholeColumnFamilyBackupDetectsCorruptionBeforeVisit) {
  ASSERT_OK(Open(root_ + "/source", false, &source_));
  ColumnFamilyHandle* cudesc = nullptr;
  ASSERT_OK(
      source_.db->CreateColumnFamily(ColumnFamilyOptions(), "cudesc", &cudesc));
  source_.handles.push_back(cudesc);
  GaussdbBackupColumnFamilies cfs{cudesc, source_.handles[1]};
  ASSERT_OK(source_.db->Put(WriteOptions(), cfs.cudesc, "c", "value"));
  ASSERT_OK(source_.db->Put(WriteOptions(), cfs.delta, "d", "value"));
  std::unique_ptr<TableBackupReadView> view;
  ASSERT_OK(NewDBSnapshotTableBackupReadView(source_.db, ReadOptions(), &view));
  TableBackupOptions options;
  options.backup_root = root_ + "/whole";
  options.backup_id = "corrupt";
  TableBackupResult backup;
  ASSERT_OK(TableBackupEngine::CreateColumnFamilyBackup(
      source_.db, cfs, view.get(), options, &backup));
  ASSERT_OK(WriteStringToFile(
      env_, "corrupt", backup.backup_dir + "/data/delta/part-00000000.sst",
      true));
  unsigned calls = 0;
  Status s = TableBackupEngine::RestoreColumnFamilyBackup(
      source_.db, cfs, backup.backup_dir,
      [&calls](GaussdbBackupColumnFamily, const Slice&, const Slice&) {
        ++calls;
        return Status::OK();
      },
      nullptr);
  ASSERT_TRUE(s.IsCorruption());
  ASSERT_EQ(calls, 0U);
}

TEST_F(TableBackupTest, WholeColumnFamilyBackupSelectsOnlySourceRelation) {
  ASSERT_OK(Open(root_ + "/source", false, &source_));
  ColumnFamilyHandle* cudesc = nullptr;
  ASSERT_OK(
      source_.db->CreateColumnFamily(ColumnFamilyOptions(), "cudesc", &cudesc));
  source_.handles.push_back(cudesc);
  GaussdbBackupColumnFamilies cfs{cudesc, source_.handles[1]};
  ASSERT_OK(source_.db->Put(WriteOptions(), cfs.cudesc, CUDescKey(7, 11, 1),
                            "selected-c"));
  ASSERT_OK(source_.db->Put(WriteOptions(), cfs.cudesc, CUDescKey(7, 12, 1),
                            "other-rel"));
  ASSERT_OK(source_.db->Put(WriteOptions(), cfs.cudesc, CUDescKey(8, 11, 1),
                            "other-db"));
  ASSERT_OK(source_.db->Put(WriteOptions(), cfs.delta, DeltaKey(7, 11, 1, 1, 1),
                            "selected-d"));
  ASSERT_OK(source_.db->Put(WriteOptions(), cfs.delta, DeltaKey(7, 12, 1, 1, 1),
                            "other-d"));
  ASSERT_OK(source_.db->Put(WriteOptions(), cfs.cudesc, "short", "ignored"));
  std::unique_ptr<TableBackupReadView> view;
  ReadOptions read_options;
  read_options.snapshot_csn = 100;
  ASSERT_OK(NewDBSnapshotTableBackupReadView(source_.db, read_options, &view));
  TableBackupOptions options;
  options.backup_root = root_ + "/whole";
  options.backup_id = "relations";
  TableBackupResult backup;
  ASSERT_OK(TableBackupEngine::CreateColumnFamilyBackup(
      source_.db, cfs, view.get(), options, &backup));

  for (const auto cf : {GaussdbBackupColumnFamily::kCUDesc,
                        GaussdbBackupColumnFamily::kDelta}) {
    std::vector<std::string> values;
    TableRestoreResult result;
    GaussdbBackupRelation relation{cf, 7, 11, 100};
    ASSERT_OK(TableBackupEngine::RestoreColumnFamilyBackup(
        source_.db, cfs, backup.backup_dir, relation,
        [&values, cf](GaussdbBackupColumnFamily actual, const Slice&,
                      const Slice& value) {
          if (actual != cf) return Status::Corruption("wrong column family");
          values.push_back(value.ToString());
          return Status::OK();
        },
        &result));
    ASSERT_EQ(result.entry_count, 1U);
    ASSERT_EQ(values.size(), 1U);
    ASSERT_EQ(values[0], cf == GaussdbBackupColumnFamily::kCUDesc
                             ? "selected-c"
                             : "selected-d");
  }
  GaussdbBackupRelation absent{GaussdbBackupColumnFamily::kDelta, 7, 99, 100};
  TableRestoreResult result;
  unsigned calls = 0;
  ASSERT_OK(TableBackupEngine::RestoreColumnFamilyBackup(
      source_.db, cfs, backup.backup_dir, absent,
      [&calls](GaussdbBackupColumnFamily, const Slice&, const Slice&) {
        ++calls;
        return Status::OK();
      },
      &result));
  ASSERT_EQ(result.entry_count, 0U);
  ASSERT_EQ(calls, 0U);
  GaussdbBackupRelation invalid{static_cast<GaussdbBackupColumnFamily>(42), 7,
                                11, 100};
  ASSERT_TRUE(TableBackupEngine::RestoreColumnFamilyBackup(
                  source_.db, cfs, backup.backup_dir, invalid,
                  [](GaussdbBackupColumnFamily, const Slice&, const Slice&) {
                    return Status::OK();
                  },
                  nullptr)
                  .IsInvalidArgument());
  GaussdbBackupRelation selected{GaussdbBackupColumnFamily::kDelta, 7, 11, 100};
  ASSERT_TRUE(TableBackupEngine::RestoreColumnFamilyBackup(
                  source_.db, cfs, backup.backup_dir, selected,
                  [](GaussdbBackupColumnFamily, const Slice&, const Slice&) {
                    return Status::Aborted("target write failed");
                  },
                  nullptr)
                  .IsAborted());
  selected.expected_snapshot_csn = 101;
  ASSERT_TRUE(
      TableBackupEngine::RestoreColumnFamilyBackup(
          source_.db, cfs, backup.backup_dir, selected,
          [&calls](GaussdbBackupColumnFamily, const Slice&, const Slice&) {
            ++calls;
            return Status::OK();
          },
          nullptr)
          .IsInvalidArgument());
  ASSERT_EQ(calls, 0U);
}

TEST_F(TableBackupTest, WholeColumnFamilyBackupAcceptsEmptyColumnFamilies) {
  ASSERT_OK(Open(root_ + "/source", false, &source_));
  ColumnFamilyHandle* cudesc = nullptr;
  ASSERT_OK(
      source_.db->CreateColumnFamily(ColumnFamilyOptions(), "cudesc", &cudesc));
  source_.handles.push_back(cudesc);
  GaussdbBackupColumnFamilies cfs{cudesc, source_.handles[1]};
  std::unique_ptr<TableBackupReadView> view;
  ASSERT_OK(NewDBSnapshotTableBackupReadView(source_.db, ReadOptions(), &view));
  TableBackupOptions options;
  options.backup_root = root_ + "/whole";
  options.backup_id = "empty";
  TableBackupResult backup;
  ASSERT_OK(TableBackupEngine::CreateColumnFamilyBackup(
      source_.db, cfs, view.get(), options, &backup));
  ASSERT_EQ(backup.file_count, 0U);
  unsigned calls = 0;
  TableRestoreResult result;
  ASSERT_OK(TableBackupEngine::RestoreColumnFamilyBackup(
      source_.db, cfs, backup.backup_dir,
      [&calls](GaussdbBackupColumnFamily, const Slice&, const Slice&) {
        ++calls;
        return Status::OK();
      },
      &result));
  ASSERT_EQ(calls, 0U);
  ASSERT_EQ(result.column_family_count, 2U);
}

TEST_F(TableBackupTest, WholeColumnFamilyBackupUsesIndependentPackageEnv) {
  ASSERT_OK(Open(root_ + "/source", false, &source_));
  ColumnFamilyHandle* cudesc = nullptr;
  ASSERT_OK(source_.db->CreateColumnFamily(ColumnFamilyOptions(), "cudesc", &cudesc));
  source_.handles.push_back(cudesc);
  GaussdbBackupColumnFamilies cfs{cudesc, source_.handles[1]};
  ASSERT_OK(source_.db->Put(WriteOptions(), cfs.cudesc, CUDescKey(7, 11, 1), "value"));
  ReadOptions read;
  read.snapshot_csn = 100;
  std::unique_ptr<TableBackupReadView> view;
  ASSERT_OK(NewDBSnapshotTableBackupReadView(source_.db, read, &view));
  std::unique_ptr<Env> package_env(NewMemEnv(env_));
  TableBackupOptions options;
  options.backup_root = "/independent-package";
  options.backup_id = "one";
  options.backup_env = package_env.get();
  TableBackupResult backup;
  ASSERT_OK(TableBackupEngine::CreateColumnFamilyBackup(source_.db, cfs, view.get(), options, &backup));
  ASSERT_TRUE(env_->FileExists(backup.backup_dir).IsNotFound());
  ASSERT_OK(package_env->FileExists(backup.backup_dir + "/BACKUP_META"));
  GaussdbBackupRelation relation{GaussdbBackupColumnFamily::kCUDesc, 7, 11, 100};
  uint64_t calls = 0;
  ASSERT_OK(TableBackupEngine::RestoreColumnFamilyBackup(
      source_.db, cfs, backup.backup_dir, relation,
      [&calls](GaussdbBackupColumnFamily, const Slice&, const Slice& value) {
        ++calls;
        return value == Slice("value") ? Status::OK() : Status::Corruption("wrong value");
      }, nullptr, package_env.get()));
  ASSERT_EQ(calls, 1U);
}

TEST_F(TableBackupTest, WholeColumnFamilyBackupRejectsForeignHandles) {
  ASSERT_OK(Open(root_ + "/source", false, &source_));
  ASSERT_OK(Open(root_ + "/target", false, &target_));
  ColumnFamilyHandle* cudesc = nullptr;
  ASSERT_OK(
      source_.db->CreateColumnFamily(ColumnFamilyOptions(), "cudesc", &cudesc));
  source_.handles.push_back(cudesc);
  std::unique_ptr<TableBackupReadView> view;
  ASSERT_OK(NewDBSnapshotTableBackupReadView(source_.db, ReadOptions(), &view));
  TableBackupOptions options;
  options.backup_root = root_ + "/whole";
  options.backup_id = "foreign";
  GaussdbBackupColumnFamilies cfs{cudesc, target_.handles[1]};
  ASSERT_TRUE(TableBackupEngine::CreateColumnFamilyBackup(
                  source_.db, cfs, view.get(), options, nullptr)
                  .IsInvalidArgument());
  ASSERT_TRUE(env_->FileExists(options.backup_root).IsNotFound());
}

TEST_F(TableBackupTest, WholeColumnFamilyBackupDoesNotPublishInvalidView) {
  ASSERT_OK(Open(root_ + "/source", false, &source_));
  ColumnFamilyHandle* cudesc = nullptr;
  ASSERT_OK(source_.db->CreateColumnFamily(ColumnFamilyOptions(), "cudesc",
                                           &cudesc));
  source_.handles.push_back(cudesc);
  GaussdbBackupColumnFamilies cfs{cudesc, source_.handles[1]};
  ASSERT_OK(source_.db->Put(WriteOptions(), cfs.cudesc, "c", "value"));
  std::unique_ptr<TableBackupReadView> view;
  ASSERT_OK(NewDBSnapshotTableBackupReadView(source_.db, ReadOptions(), &view));
  RuntimeContextState state;
  state.fail_revalidate_call = 2;
  RuntimeTestContext context(std::move(view), {}, {}, &state);
  TableBackupOptions options;
  options.backup_root = root_ + "/whole";
  options.backup_id = "invalid-view";
  ASSERT_TRUE(TableBackupEngine::CreateColumnFamilyBackup(
                  source_.db, cfs, &context, options, nullptr)
                  .IsAborted());
  ASSERT_TRUE(env_->FileExists(options.backup_root + "/" + options.backup_id)
                  .IsNotFound());
  ASSERT_TRUE(env_->FileExists(options.backup_root + "/" + options.backup_id +
                               ".inprogress").IsNotFound());
}

TEST_F(TableBackupTest, WholeColumnFamilyBackupReuseRequiresMatchingContext) {
  ASSERT_OK(Open(root_ + "/source", false, &source_));
  ColumnFamilyHandle* cudesc = nullptr;
  ASSERT_OK(source_.db->CreateColumnFamily(ColumnFamilyOptions(), "cudesc", &cudesc));
  source_.handles.push_back(cudesc);
  GaussdbBackupColumnFamilies cfs{cudesc, source_.handles[1]};
  ASSERT_OK(source_.db->Put(WriteOptions(), cfs.cudesc, "c", "value"));
  ReadOptions read;
  read.snapshot_csn = 100;
  read.xmin = 200;
  std::unique_ptr<TableBackupReadView> view;
  ASSERT_OK(NewDBSnapshotTableBackupReadView(source_.db, read, &view));
  TableBackupOptions options;
  options.backup_root = root_ + "/whole";
  options.backup_id = "reusable";
  TableBackupResult backup;
  ASSERT_OK(TableBackupEngine::CreateColumnFamilyBackup(
      source_.db, cfs, view.get(), options, &backup));
  GaussdbTableBackupContext context{100, 200};
  ASSERT_OK(TableBackupEngine::VerifyColumnFamilyBackup(
      source_.db, cfs, backup.backup_dir, options.backup_id, context));
  ASSERT_TRUE(TableBackupEngine::VerifyColumnFamilyBackup(
      source_.db, cfs, backup.backup_dir, "other", context).IsInvalidArgument());
  context.xmin = 201;
  ASSERT_TRUE(TableBackupEngine::VerifyColumnFamilyBackup(
      source_.db, cfs, backup.backup_dir, options.backup_id, context).IsInvalidArgument());
  context.xmin = 200;
  ASSERT_OK(WriteStringToFile(env_, "corrupt", backup.backup_dir + "/data/cudesc/part-00000000.sst", true));
  ASSERT_TRUE(TableBackupEngine::VerifyColumnFamilyBackup(
      source_.db, cfs, backup.backup_dir, options.backup_id, context).IsCorruption());
}

TEST_F(TableBackupTest, DefaultTablesIncludeMemtableSstAndEmptyTables) {
  ASSERT_OK(Open(root_ + "/source", false, &source_));
  const std::string a = CUDescKey(7, 11, 1);
  const std::string b = CUDescKey(7, 11, 2);
  const std::string deleted = CUDescKey(7, 11, 3);
  const std::string persisted = CUDescKey(7, 11, 4);
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], a, "old"));
  ASSERT_OK(
      source_.db->Put(WriteOptions(), source_.handles[0], deleted, "old"));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], persisted,
                            "sst-only"));
  ASSERT_OK(source_.db->Flush(FlushOptions(), source_.handles[0]));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], a, "new"));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], b, "mem"));
  ASSERT_OK(source_.db->Delete(WriteOptions(), source_.handles[0], deleted));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0],
                            CUDescKey(7, 12, 1), "unselected"));
  std::unique_ptr<TableBackupReadView> view;
  ASSERT_OK(NewDBSnapshotTableBackupReadView(source_.db, ReadOptions(), &view));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], a, "too-late"));
  TableBackupOptions options;
  options.backup_root = root_ + "/backups";
  options.backup_id = "fixed";
  options.target_sst_size = 1;
  TableBackupResult result;
  ASSERT_OK(TableBackupEngine::CreateForDefaultTables(
      source_.db, source_.handles[0], view.get(),
      {{{7, 11}, "schema"}, {{7, 99}, "empty"}}, options, &result));
  ASSERT_EQ(result.table_count, 2U);
  ASSERT_EQ(result.column_family_count, 1U);
  ASSERT_EQ(result.entry_count, 3U);
  ASSERT_EQ(result.files.size(), result.file_count + 1);
  ASSERT_EQ(result.files.front(), "BACKUP_META");
  for (const auto& file : result.files) {
    ASSERT_OK(env_->FileExists(result.backup_dir + "/" + file));
    ASSERT_EQ(file.find("delta"), std::string::npos);
  }
  ASSERT_OK(Open(root_ + "/target", false, &target_));
  TableRestoreOptions restore;
  restore.backup_dir = result.backup_dir;
  TableRestoreResult restored;
  ASSERT_OK(TableBackupEngine::Restore(target_.db, target_.handles[0], restore,
                                       &restored));
  ASSERT_EQ(restored.table_count, 2U);
  std::string value;
  ASSERT_OK(target_.db->Get(ReadOptions(), target_.handles[0], a, &value));
  ASSERT_EQ(value, "new");
  ASSERT_OK(target_.db->Get(ReadOptions(), target_.handles[0], b, &value));
  ASSERT_EQ(value, "mem");
  ASSERT_OK(
      target_.db->Get(ReadOptions(), target_.handles[0], persisted, &value));
  ASSERT_EQ(value, "sst-only");
  ASSERT_TRUE(
      target_.db->Get(ReadOptions(), target_.handles[0], deleted, &value)
          .IsNotFound());
  ASSERT_TRUE(
      target_.db
          ->Get(ReadOptions(), target_.handles[0], CUDescKey(7, 12, 1), &value)
          .IsNotFound());
}

TEST_F(TableBackupTest, EmptyDefaultBackupReturnsMetadataOnly) {
  ASSERT_OK(Open(root_ + "/empty-source", false, &source_));
  std::unique_ptr<TableBackupReadView> view;
  ASSERT_OK(NewDBSnapshotTableBackupReadView(source_.db, ReadOptions(), &view));
  TableBackupOptions options;
  options.backup_root = root_ + "/backups";
  options.backup_id = "empty";
  TableBackupResult result;
  ASSERT_OK(TableBackupEngine::CreateForDefaultTables(
      source_.db, source_.handles[0], view.get(), {{{7, 99}, "empty"}}, options,
      &result));
  ASSERT_EQ(result.table_count, 1U);
  ASSERT_EQ(result.entry_count, 0U);
  ASSERT_EQ(result.file_count, 0U);
  ASSERT_EQ(result.files, std::vector<std::string>{"BACKUP_META"});
  ASSERT_OK(env_->FileExists(result.backup_dir + "/BACKUP_META"));
  ASSERT_OK(Open(root_ + "/empty-target", false, &target_));
  TableRestoreOptions restore;
  restore.backup_dir = result.backup_dir;
  TableRestoreResult restored;
  ASSERT_OK(TableBackupEngine::Restore(target_.db, target_.handles[0], restore,
                                       &restored));
  ASSERT_EQ(restored.table_count, 1U);
  ASSERT_EQ(restored.entry_count, 0U);
  ASSERT_EQ(restored.file_count, 0U);
}

TEST_F(TableBackupTest,
       DefaultOnlyBackupAndRestoreLeavesDeltaAndIndexUntouched) {
  ASSERT_OK(Open(root_ + "/default-only-source", false, &source_));
  const std::string selected = CUDescKey(7, 11, 100);
  const std::string adjacent = CUDescKey(7, 12, 100);
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], selected,
                            "cudesc-11"));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], adjacent,
                            "cudesc-12"));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[1],
                            DeltaKey(7, 11, 100, 1, 1), "ignored-delta"));

  ColumnFamilyHandle* source_index = nullptr;
  ASSERT_OK(source_.db->CreateColumnFamily(ColumnFamilyOptions(), "index",
                                           &source_index));
  source_.handles.push_back(source_index);
  ASSERT_OK(source_.db->Put(WriteOptions(), source_index, selected,
                            "must-not-export-index"));

  std::unique_ptr<TableBackupReadView> view;
  ASSERT_OK(NewDBSnapshotTableBackupReadView(source_.db, ReadOptions(), &view));
  TableBackupOptions options;
  options.backup_root = root_ + "/default-only-backups";
  options.backup_id = "default-only";
  TableBackupResult backup_result;
  ASSERT_OK(TableBackupEngine::CreateForDefaultTargets(
      source_.db, source_.handles[0], view.get(),
      {{TableBackupColumnFamily::kDefault, {7, 11}, "cudesc-schema"}}, options,
      &backup_result));
  EXPECT_EQ(backup_result.table_count, 1U);
  EXPECT_EQ(backup_result.target_count, 1U);
  EXPECT_EQ(backup_result.column_family_count, 1U);
  EXPECT_EQ(backup_result.entry_count, 1U);

  ASSERT_OK(Open(root_ + "/default-only-target", false, &target_));
  const std::string delta_sentinel = DeltaKey(99, 99, 1, 1, 1);
  ASSERT_OK(target_.db->Put(WriteOptions(), target_.handles[1],
                            delta_sentinel, "keep-delta"));
  ColumnFamilyHandle* target_index = nullptr;
  ASSERT_OK(target_.db->CreateColumnFamily(ColumnFamilyOptions(), "index",
                                           &target_index));
  target_.handles.push_back(target_index);
  ASSERT_OK(
      target_.db->Put(WriteOptions(), target_index, selected, "keep-index"));
  TableRestoreOptions restore_options;
  restore_options.backup_dir = backup_result.backup_dir;
  TableRestoreResult restore_result;
  ASSERT_OK(TableBackupEngine::Restore(target_.db, target_.handles[0],
                                       restore_options, &restore_result));
  EXPECT_EQ(restore_result.table_count, 1U);
  EXPECT_EQ(restore_result.target_count, 1U);
  EXPECT_EQ(restore_result.column_family_count, 1U);
  EXPECT_EQ(restore_result.entry_count, 1U);

  std::string value;
  ASSERT_OK(
      target_.db->Get(ReadOptions(), target_.handles[0], selected, &value));
  EXPECT_EQ(value, "cudesc-11");
  EXPECT_TRUE(
      target_.db->Get(ReadOptions(), target_.handles[0], adjacent, &value)
          .IsNotFound());
  ASSERT_OK(target_.db->Get(ReadOptions(), target_.handles[1], delta_sentinel,
                            &value));
  EXPECT_EQ(value, "keep-delta");
  ASSERT_OK(target_.db->Get(ReadOptions(), target_index, selected, &value));
  EXPECT_EQ(value, "keep-index");
}

TEST_F(TableBackupTest,
       RuntimeRequestAcquiresSnapshotOnlyAfterTheRequestArrives) {
  ASSERT_OK(Open(root_ + "/source", false, &source_));
  RuntimeContextState state;
  state.env = env_;
  RuntimeTestContextProvider provider(source_.db, {{{7, 11}, "schema"}},
                                      &state);
  ASSERT_EQ(state.acquire_calls, 0U);
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0],
                            CUDescKey(7, 11, 1), "before-request"));
  provider.after_snapshot = [&]() {
    return source_.db->Put(WriteOptions(), source_.handles[0],
                           CUDescKey(7, 11, 2), "after-snapshot");
  };
  DefaultTableBackupRuntimeRequest request;
  request.tables = {{7, 11}};
  request.options.backup_root = root_ + "/runtime";
  request.options.backup_id = "snapshot";
  state.expected_final_dir = request.options.backup_root + "/snapshot";
  TableBackupResult result;
  ASSERT_OK(TableBackupEngine::CreateForDefaultTablesAtRuntime(
      source_.db, source_.handles[0], &provider, request, &result));
  ASSERT_EQ(result.entry_count, 1U);
  ASSERT_EQ(state.acquire_calls, 1U);
  ASSERT_EQ(state.destroyed_contexts, 1U);
  ASSERT_TRUE(state.final_dir_visible_when_destroyed);
  ASSERT_OK(Open(root_ + "/target", false, &target_));
  TableRestoreOptions restore;
  restore.backup_dir = result.backup_dir;
  ASSERT_OK(TableBackupEngine::Restore(target_.db, target_.handles[0], restore,
                                       nullptr));
  std::string value;
  ASSERT_OK(target_.db->Get(ReadOptions(), target_.handles[0],
                            CUDescKey(7, 11, 1), &value));
  ASSERT_EQ(value, "before-request");
  ASSERT_TRUE(
      target_.db
          ->Get(ReadOptions(), target_.handles[0], CUDescKey(7, 11, 2), &value)
          .IsNotFound());
}

TEST_F(TableBackupTest,
       ScopedRuntimeRequestIsPassedOnceAndUsesRequestTimeSnapshot) {
  ASSERT_OK(Open(root_ + "/runtime-scope-source", false, &source_));

  RuntimeContextState state;
  const std::vector<DefaultTableBackupTarget> resolved_targets{
      {TableBackupColumnFamily::kDefault, {7, 44}, "cudesc-schema-44"}};
  RuntimeTestContextProvider provider(source_.db, resolved_targets, &state);
  ASSERT_EQ(state.acquire_calls, 0U);
  ASSERT_TRUE(state.acquired_sequences.empty());

  const std::string before_request = CUDescKey(7, 44, 1);
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], before_request,
                            "before-request"));

  bool received_scope = false;
  provider.on_acquire = [&](const DefaultTableBackupRuntimeRequest& r) {
    if (r.scopes.size() != 1 ||
        r.scopes[0].column_family != TableBackupColumnFamily::kDefault ||
        r.scopes[0].mode != TableBackupSelectionMode::kExplicit ||
        r.scopes[0].tables != std::vector<TableBackupTableIdentity>{{7, 44}}) {
      return Status::InvalidArgument("provider received a different scope");
    }
    received_scope = true;
    return Status::OK();
  };
  const std::string after_snapshot = CUDescKey(7, 44, 2);
  provider.after_snapshot = [&]() {
    return source_.db->Put(WriteOptions(), source_.handles[0], after_snapshot,
                           "after-snapshot");
  };

  DefaultTableBackupRuntimeRequest request;
  request.scopes.push_back({TableBackupColumnFamily::kDefault,
                            TableBackupSelectionMode::kExplicit, {{7, 44}}});
  request.options.backup_root = root_ + "/runtime-scope-backups";
  request.options.backup_id = "default-request-time-snapshot";
  TableBackupResult backup_result;
  ASSERT_OK(TableBackupEngine::CreateForDefaultTablesAtRuntime(
      source_.db, source_.handles[0], &provider, request, &backup_result));
  EXPECT_TRUE(received_scope);
  EXPECT_EQ(state.acquire_calls, 1U);
  ASSERT_EQ(state.acquired_sequences.size(), 1U);
  EXPECT_EQ(state.destroyed_contexts, 1U);
  EXPECT_EQ(backup_result.target_count, 1U);
  EXPECT_EQ(backup_result.column_family_count, 1U);
  EXPECT_EQ(backup_result.entry_count, 1U);

  ASSERT_OK(Open(root_ + "/runtime-scope-target", false, &target_));
  TableRestoreOptions restore_options;
  restore_options.backup_dir = backup_result.backup_dir;
  ASSERT_OK(TableBackupEngine::Restore(target_.db, target_.handles[0],
                                       restore_options, nullptr));
  std::string value;
  ASSERT_OK(target_.db->Get(ReadOptions(), target_.handles[0], before_request,
                            &value));
  EXPECT_EQ(value, "before-request");
  EXPECT_TRUE(
      target_.db->Get(ReadOptions(), target_.handles[0], after_snapshot, &value)
          .IsNotFound());
}

TEST_F(TableBackupTest, RuntimeRequestsDoNotReuseAnEarlierSnapshot) {
  ASSERT_OK(Open(root_ + "/runtime-repeat-source", false, &source_));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0],
                            CUDescKey(7, 11, 1), "first"));

  RuntimeContextState state;
  RuntimeTestContextProvider provider(source_.db, {{{7, 11}, "schema-11"}},
                                      &state);
  DefaultTableBackupRuntimeRequest request;
  request.tables.push_back({7, 11});
  request.options.backup_root = root_ + "/runtime-repeat-backups";
  request.options.backup_id = "first-request";
  ASSERT_OK(TableBackupEngine::CreateForDefaultTablesAtRuntime(
      source_.db, source_.handles[0], &provider, request, nullptr));

  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[1],
                            DeltaKey(7, 11, 2, 1, 1), "second"));
  request.tables.clear();
  request.options.all_tables = true;
  request.options.backup_id = "second-request-all-tables";
  ASSERT_OK(TableBackupEngine::CreateForDefaultTablesAtRuntime(
      source_.db, source_.handles[0], &provider, request, nullptr));

  ASSERT_EQ(state.acquire_calls, 2U);
  ASSERT_EQ(state.acquired_sequences.size(), 2U);
  ASSERT_LT(state.acquired_sequences[0], state.acquired_sequences[1]);
  ASSERT_EQ(state.destroyed_contexts, 2U);
  ASSERT_EQ(state.revalidate_calls, 6U);
}

TEST_F(TableBackupTest,
       RuntimeRequestRejectsInvalidOrMismatchedTableSelections) {
  ASSERT_OK(Open(root_ + "/runtime-selection-source", false, &source_));
  RuntimeContextState state;
  RuntimeTestContextProvider provider(source_.db, {{{7, 22}, "schema-22"}},
                                      &state);

  DefaultTableBackupRuntimeRequest request;
  request.options.backup_root = root_ + "/runtime-selection-backups";
  request.options.backup_id = "selection";
  Status s = TableBackupEngine::CreateForDefaultTablesAtRuntime(
      source_.db, source_.handles[0], &provider, request, nullptr);
  ASSERT_TRUE(s.IsInvalidArgument()) << s.ToString();
  ASSERT_EQ(state.acquire_calls, 0U);

  request.tables = {{7, 11}, {7, 11}};
  s = TableBackupEngine::CreateForDefaultTablesAtRuntime(
      source_.db, source_.handles[0], &provider, request, nullptr);
  ASSERT_TRUE(s.IsInvalidArgument()) << s.ToString();
  ASSERT_EQ(state.acquire_calls, 0U);

  request.tables = {{7, 11}};
  request.options.all_tables = true;
  s = TableBackupEngine::CreateForDefaultTablesAtRuntime(
      source_.db, source_.handles[0], &provider, request, nullptr);
  ASSERT_TRUE(s.IsInvalidArgument()) << s.ToString();
  ASSERT_EQ(state.acquire_calls, 0U);

  request.options.all_tables = false;
  s = TableBackupEngine::CreateForDefaultTablesAtRuntime(
      source_.db, source_.handles[0], &provider, request, nullptr);
  ASSERT_TRUE(s.IsInvalidArgument()) << s.ToString();
  ASSERT_EQ(state.acquire_calls, 1U);
  ASSERT_EQ(state.destroyed_contexts, 1U);
  ASSERT_TRUE(env_->FileExists(request.options.backup_root).IsNotFound());

  RuntimeContextState null_state;
  RuntimeTestContextProvider null_provider(source_.db, {{{7, 11}, "schema-11"}},
                                           &null_state);
  null_provider.return_null_context = true;
  s = TableBackupEngine::CreateForDefaultTablesAtRuntime(
      source_.db, source_.handles[0], &null_provider, request, nullptr);
  ASSERT_TRUE(s.IsInvalidArgument()) << s.ToString();
  ASSERT_EQ(null_state.acquire_calls, 1U);
}

TEST_F(TableBackupTest,
       RuntimeContextIsRevalidatedImmediatelyBeforeFinalPublish) {
  ASSERT_OK(Open(root_ + "/runtime-revalidate-source", false, &source_));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0],
                            CUDescKey(7, 11, 1), "value"));

  RuntimeContextState state;
  state.env = env_;
  state.fail_revalidate_call = 3;
  RuntimeTestContextProvider provider(source_.db, {{{7, 11}, "schema-11"}},
                                      &state);
  DefaultTableBackupRuntimeRequest request;
  request.tables.push_back({7, 11});
  request.options.backup_root = root_ + "/runtime-revalidate-backups";
  request.options.backup_id = "invalid-before-publish";
  state.expected_final_dir =
      request.options.backup_root + "/" + request.options.backup_id;

  const Status s = TableBackupEngine::CreateForDefaultTablesAtRuntime(
      source_.db, source_.handles[0], &provider, request, nullptr);
  ASSERT_TRUE(s.IsAborted()) << s.ToString();
  ASSERT_EQ(state.acquire_calls, 1U);
  ASSERT_EQ(state.revalidate_calls, 3U);
  ASSERT_EQ(state.destroyed_contexts, 1U);
  ASSERT_FALSE(state.final_dir_visible_when_destroyed);
  ASSERT_TRUE(env_->FileExists(state.expected_final_dir).IsNotFound());
  ASSERT_OK(env_->FileExists(state.expected_final_dir + ".inprogress"));
}

TEST_F(TableBackupTest, DefaultKeyLayoutRejectsMalformedDefaultKey) {
  ASSERT_OK(Open(root_ + "/malformed-default-source", false, &source_));
  std::string malformed = DeltaKey(7, 11, 100, 1, 1);
  malformed.pop_back();
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], malformed,
                            "malformed"));

  std::unique_ptr<TableBackupReadView> view;
  ASSERT_OK(NewDBSnapshotTableBackupReadView(source_.db, ReadOptions(), &view));
  TableBackupOptions options;
  options.backup_root = root_ + "/malformed-default-backups";
  options.backup_id = "malformed-default";
  const Status s = TableBackupEngine::CreateForDefaultTables(
      source_.db, source_.handles[0], view.get(), {{{7, 11}, "schema-11"}},
      options, nullptr);
  ASSERT_TRUE(s.IsCorruption()) << s.ToString();
  ASSERT_TRUE(env_->FileExists(options.backup_root + "/" + options.backup_id)
                  .IsNotFound());
}

TEST_F(TableBackupTest,
       DefaultKeyLayoutRejectsNonBytewiseDefaultComparatorBeforeStaging) {
  ASSERT_OK(Open(root_ + "/reverse-default-source", false, &source_,
                 ReverseBytewiseComparator()));
  std::unique_ptr<TableBackupReadView> view;
  ASSERT_OK(NewDBSnapshotTableBackupReadView(source_.db, ReadOptions(), &view));

  TableBackupOptions options;
  options.backup_root = root_ + "/reverse-default-backups";
  options.backup_id = "reverse-default";
  const Status s = TableBackupEngine::CreateForDefaultTables(
      source_.db, source_.handles[0], view.get(), {{{7, 11}, "schema-11"}},
      options, nullptr);
  ASSERT_TRUE(s.IsNotSupported()) << s.ToString();
  ASSERT_TRUE(env_->FileExists(options.backup_root).IsNotFound());
}

TEST_F(TableBackupTest,
       LowLevelCustomCodecStillSupportsNonBytewiseDefaultComparator) {
  ASSERT_OK(Open(root_ + "/reverse-custom-source", false, &source_,
                 ReverseBytewiseComparator()));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], "m", "value"));
  std::unique_ptr<TableBackupReadView> view;
  ASSERT_OK(NewDBSnapshotTableBackupReadView(source_.db, ReadOptions(), &view));

  ResolvedTableBackupSpec spec;
  spec.table = {7, 11};
  spec.key_codec_id = "custom-reverse-v1";
  spec.default_ranges.push_back({"z", "a", false});
  TableBackupOptions options;
  options.backup_root = root_ + "/reverse-custom-backups";
  options.backup_id = "reverse-custom";
  TableBackupResult result;
  ASSERT_OK(TableBackupEngine::Create(source_.db, source_.handles[0],
                                      view.get(), {spec}, options, &result));
  ASSERT_EQ(result.table_count, 1U);
  ASSERT_EQ(result.entry_count, 1U);
}

TEST_F(TableBackupTest, DefaultKeyLayoutRejectsDuplicateTableIdentity) {
  ASSERT_OK(Open(root_ + "/duplicate-layout-source", false, &source_));
  std::unique_ptr<TableBackupReadView> view;
  ASSERT_OK(NewDBSnapshotTableBackupReadView(source_.db, ReadOptions(), &view));

  TableBackupOptions options;
  options.backup_root = root_ + "/duplicate-layout-backups";
  options.backup_id = "duplicate-layout";
  const Status s = TableBackupEngine::CreateForDefaultTables(
      source_.db, source_.handles[0], view.get(),
      {{{7, 11}, "schema-a"}, {{7, 11}, "schema-b"}}, options, nullptr);
  ASSERT_TRUE(s.IsInvalidArgument()) << s.ToString();
  ASSERT_TRUE(env_->FileExists(options.backup_root).IsNotFound());
}

TEST_F(TableBackupTest, BackupRejectsWideColumnEntities) {
  ASSERT_OK(Open(root_ + "/source", false, &source_));
  const WideColumns columns{{kDefaultWideColumnName, "default"},
                            {"named", "value"}};
  ASSERT_OK(source_.db->PutEntity(WriteOptions(), source_.handles[0],
                                  "a/entity", columns));

  TableBackupResult result;
  const Status s = CreateBackup("wide-column", &result);
  ASSERT_TRUE(s.IsNotSupported()) << s.ToString();
}

TEST_F(TableBackupTest, GaussFactoryRejectsNonGaussTransaction) {
  Options options;
  options.env = env_;
  options.create_if_missing = true;
  TransactionDBOptions transaction_options;
  TransactionDB* transaction_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, transaction_options,
                                root_ + "/ordinary-transaction-db",
                                &transaction_db));
  ASSERT_NE(transaction_db, nullptr);
  Transaction* transaction = transaction_db->BeginTransaction(WriteOptions());
  ASSERT_NE(transaction, nullptr);
  transaction->SetSnapshot();

  ReadOptions read_options;
  read_options.snapshot_csn = 10;
  read_options.xmin = 1;
  std::unique_ptr<TableBackupReadView> view;
  const Status s = NewGaussdbTableBackupReadView(transaction_db, transaction,
                                                 read_options, &view);
  EXPECT_TRUE(s.IsNotSupported()) << s.ToString();
  EXPECT_EQ(view, nullptr);

  std::unique_ptr<TableBackupContextProvider> provider;
  EXPECT_TRUE(NewGaussdbTableBackupContextProvider(
      transaction_db, GaussdbTableBackupProviderOptions(), &provider).IsNotSupported());
  EXPECT_EQ(provider, nullptr);

  DefaultTableBackupRequest request;
  request.backup_root = root_ + "/unsupported-backup";
  request.backup_id = "snapshot";
  request.tables = {{7, 11}};
  TableBackupResult result;
  result.files = {"stale"};
  EXPECT_TRUE(TableBackupEngine::Backup(
                  transaction_db, request,
                  {read_options.snapshot_csn, read_options.xmin}, &result)
                  .IsNotSupported());
  EXPECT_TRUE(result.files.empty());
  EXPECT_TRUE(env_->FileExists(request.backup_root).IsNotFound());

  delete transaction;
  delete transaction_db;
}

TEST_F(TableBackupTest, SimpleRestoreKeepsOfflinePristineTargetChecks) {
  ASSERT_OK(Open(root_ + "/simple-source", false, &source_));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], "a/one", "a"));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], "b/one", "b"));
  TableBackupResult backup;
  ASSERT_OK(CreateBackup("simple-restore", &backup));
  TableRestoreOptions restore;
  restore.backup_dir = backup.backup_dir;
  restore.tables = {{7, 11}};
  TableRestoreResult result;
  result.entry_count = 123;
  ASSERT_TRUE(TableBackupEngine::Restore(nullptr, restore, &result)
                  .IsInvalidArgument());
  ASSERT_EQ(result.entry_count, 0U);

  ASSERT_OK(Open(root_ + "/simple-target", true, &target_));
  const Snapshot* held = target_.db->GetSnapshot();
  const Status with_snapshot =
      TableBackupEngine::Restore(target_.db, restore, &result);
  target_.db->ReleaseSnapshot(held);
  ASSERT_TRUE(with_snapshot.IsInvalidArgument());
  restore.require_pristine_column_families = false;
  ASSERT_TRUE(TableBackupEngine::Restore(target_.db, restore, &result)
                  .IsNotSupported());
  restore.require_pristine_column_families = true;
  ASSERT_OK(TableBackupEngine::Restore(target_.db, restore, &result));
  ASSERT_EQ(result.entry_count, 1U);
  std::string value;
  ASSERT_OK(
      target_.db->Get(ReadOptions(), target_.handles[0], "a/one", &value));
  ASSERT_EQ(value, "a");
  ASSERT_TRUE(
      target_.db->Get(ReadOptions(), target_.handles[0], "b/one", &value)
          .IsNotFound());
  ASSERT_TRUE(TableBackupEngine::Restore(target_.db, restore, &result)
                  .IsInvalidArgument());
  ASSERT_EQ(result.entry_count, 0U);
  ASSERT_OK(
      target_.db->Get(ReadOptions(), target_.handles[0], "a/one", &value));
  ASSERT_EQ(value, "a");
}

TEST_F(TableBackupTest, BackupAndRestoreSelectedDefaultTable) {
  ASSERT_OK(Open(root_ + "/source", false, &source_));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], "a/one", "a"));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], "b/one", "b"));
  TableBackupResult backup;
  ASSERT_OK(CreateBackup("snapshot", &backup));
  ASSERT_EQ(backup.entry_count, 2U);
  ASSERT_OK(Open(root_ + "/target", true, &target_));
  TableRestoreOptions options;
  options.backup_dir = backup.backup_dir;
  options.tables = {{7, 11}};
  TableRestoreResult restored;
  ASSERT_OK(TableBackupEngine::Restore(target_.db, target_.handles[0], options,
                                       &restored));
  ASSERT_EQ(restored.entry_count, 1U);
  std::string value;
  ASSERT_OK(
      target_.db->Get(ReadOptions(), target_.handles[0], "a/one", &value));
  ASSERT_EQ(value, "a");
  ASSERT_TRUE(
      target_.db->Get(ReadOptions(), target_.handles[0], "b/one", &value)
          .IsNotFound());
  ASSERT_TRUE(
      target_.db->Get(ReadOptions(), target_.handles[0], "a/post", &value)
          .IsNotFound());
}

TEST_F(TableBackupTest, VisitSelectedBackupRecordsWithNonEmptyTarget) {
  ASSERT_OK(Open(root_ + "/source", false, &source_));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], "a/one", "a"));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], "b/one", "b"));
  TableBackupResult backup;
  ASSERT_OK(CreateBackup("visit-selected", &backup));
  ASSERT_OK(Open(root_ + "/target", true, &target_));
  ASSERT_OK(target_.db->Put(WriteOptions(), target_.handles[0], "unrelated",
                            "keep"));

  TableRestoreOptions options;
  options.backup_dir = backup.backup_dir;
  options.tables = {{7, 11}};
  std::vector<TableBackupTargetIdentity> identities;
  const TableBackupRecordVisitor visitor =
      [&](const TableBackupTargetIdentity& identity, const Slice& key,
          const Slice& value) {
        identities.push_back(identity);
        return target_.db->Put(WriteOptions(), target_.handles[0],
                               "restored/" + key.ToString(), value);
      };
  TableRestoreResult restored;
  ASSERT_OK(TableBackupEngine::Restore(target_.db, options, visitor, &restored));
  ASSERT_EQ(restored.table_count, 1U);
  ASSERT_EQ(restored.target_count, 1U);
  ASSERT_EQ(restored.entry_count, 1U);
  ASSERT_EQ(identities.size(), 1U);
  ASSERT_EQ(identities[0].table.db_id, 7U);
  ASSERT_EQ(identities[0].table.table_id, 11U);
  ASSERT_EQ(identities[0].column_family, TableBackupColumnFamily::kDefault);
  std::string value;
  ASSERT_OK(target_.db->Get(ReadOptions(), target_.handles[0],
                            "restored/a/one", &value));
  ASSERT_EQ(value, "a");
  ASSERT_OK(target_.db->Get(ReadOptions(), target_.handles[0], "unrelated",
                            &value));
  ASSERT_EQ(value, "keep");
  ASSERT_TRUE(target_.db->Get(ReadOptions(), target_.handles[0],
                              "restored/b/one", &value)
                  .IsNotFound());
}

TEST_F(TableBackupTest, VisitChecksAllSelectedFilesBeforeCallingVisitor) {
  ASSERT_OK(Open(root_ + "/source", false, &source_));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], "a/one", "a"));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], "b/one", "b"));
  TableBackupResult backup;
  ASSERT_OK(CreateBackup("visit-corrupt", &backup));
  ASSERT_GE(backup.files.size(), 3U);
  ASSERT_OK(test::CorruptFile(env_, backup.backup_dir + "/" + backup.files.back(),
                              -1, 1, false));

  TableRestoreOptions options;
  options.backup_dir = backup.backup_dir;
  uint64_t calls = 0;
  const TableBackupRecordVisitor visitor =
      [&](const TableBackupTargetIdentity&, const Slice&, const Slice&) {
        ++calls;
        return Status::OK();
      };
  TableRestoreResult restored;
  restored.entry_count = 99;
  ASSERT_TRUE(TableBackupEngine::Restore(source_.db, options, visitor, &restored)
                  .IsCorruption());
  ASSERT_EQ(calls, 0U);
  ASSERT_EQ(restored.entry_count, 0U);
}

TEST_F(TableBackupTest, VisitPropagatesVisitorFailureAndRejectsInvalidInput) {
  ASSERT_OK(Open(root_ + "/source", false, &source_));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], "a/one", "a"));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], "b/one", "b"));
  TableBackupResult backup;
  ASSERT_OK(CreateBackup("visit-failure", &backup));
  TableRestoreOptions options;
  options.backup_dir = backup.backup_dir;
  uint64_t calls = 0;
  const TableBackupRecordVisitor visitor =
      [&](const TableBackupTargetIdentity&, const Slice&, const Slice&) {
        ++calls;
        return Status::IOError("injected visitor failure");
      };
  TableRestoreResult restored;
  ASSERT_TRUE(TableBackupEngine::Restore(source_.db, options, visitor, &restored)
                  .IsIOError());
  ASSERT_EQ(calls, 1U);
  ASSERT_EQ(restored.entry_count, 0U);
  ASSERT_TRUE(TableBackupEngine::Restore(source_.db, options,
                                        TableBackupRecordVisitor(), &restored)
                  .IsInvalidArgument());
  options.tables = {{7, 99}};
  ASSERT_TRUE(TableBackupEngine::Restore(source_.db, options, visitor, &restored)
                  .IsNotFound());
  ASSERT_EQ(calls, 1U);
}

TEST_F(TableBackupTest, VisitEmptyTableDoesNotCallVisitor) {
  ASSERT_OK(Open(root_ + "/source", false, &source_));
  std::unique_ptr<TableBackupReadView> view;
  ASSERT_OK(NewDBSnapshotTableBackupReadView(source_.db, ReadOptions(), &view));
  TableBackupOptions backup_options;
  backup_options.backup_root = root_ + "/empty-backups";
  backup_options.backup_id = "visit-empty";
  TableBackupResult backup;
  ASSERT_OK(TableBackupEngine::CreateForDefaultTables(
      source_.db, source_.handles[0], view.get(), {{{7, 11}, ""}},
      backup_options, &backup));
  ASSERT_EQ(backup.entry_count, 0U);

  TableRestoreOptions options;
  options.backup_dir = backup.backup_dir;
  options.tables = {{7, 11}};
  uint64_t calls = 0;
  const TableBackupRecordVisitor visitor =
      [&](const TableBackupTargetIdentity&, const Slice&, const Slice&) {
        ++calls;
        return Status::OK();
      };
  TableRestoreResult result;
  ASSERT_OK(TableBackupEngine::Restore(source_.db, options, visitor, &result));
  ASSERT_EQ(calls, 0U);
  ASSERT_EQ(result.table_count, 1U);
  ASSERT_EQ(result.entry_count, 0U);
  ASSERT_EQ(result.file_count, 0U);
}

TEST_F(TableBackupTest, VisitUsesAndChecksSourceComparator) {
  ASSERT_OK(Open(root_ + "/reverse-source", false, &source_,
                 ReverseBytewiseComparator()));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], "m", "value"));
  std::unique_ptr<TableBackupReadView> view;
  ASSERT_OK(NewDBSnapshotTableBackupReadView(source_.db, ReadOptions(), &view));
  ResolvedTableBackupSpec spec;
  spec.table = {7, 11};
  spec.key_codec_id = "custom-reverse-v1";
  spec.default_ranges.push_back({"z", "a", false});
  TableBackupOptions backup_options;
  backup_options.backup_root = root_ + "/reverse-backups";
  backup_options.backup_id = "visit-reverse";
  TableBackupResult backup;
  ASSERT_OK(TableBackupEngine::Create(source_.db, source_.handles[0], view.get(),
                                      {spec}, backup_options, &backup));

  TableRestoreOptions options;
  options.backup_dir = backup.backup_dir;
  uint64_t calls = 0;
  const TableBackupRecordVisitor visitor =
      [&](const TableBackupTargetIdentity&, const Slice&, const Slice&) {
        ++calls;
        return Status::OK();
      };
  ASSERT_OK(TableBackupEngine::Restore(source_.db, options, visitor, nullptr));
  ASSERT_EQ(calls, 1U);
  ASSERT_OK(Open(root_ + "/bytewise-target", false, &target_));
  ASSERT_TRUE(TableBackupEngine::Restore(target_.db, options, visitor, nullptr)
                  .IsInvalidArgument());
  ASSERT_EQ(calls, 1U);
}

TEST_F(TableBackupTest, EmptySelectionRestoresAllRecordedTables) {
  ASSERT_OK(Open(root_ + "/source", false, &source_));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], "a/one", "a"));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], "b/one", "b"));
  TableBackupResult backup;
  ASSERT_OK(CreateBackup("snapshot", &backup));
  ASSERT_EQ(backup.entry_count, 2U);
  ASSERT_OK(Open(root_ + "/target", true, &target_));
  TableRestoreOptions options;
  options.backup_dir = backup.backup_dir;

  TableRestoreResult restored;
  ASSERT_OK(TableBackupEngine::Restore(target_.db, target_.handles[0], options,
                                       &restored));
  ASSERT_EQ(restored.entry_count, 2U);
  std::string value;
  ASSERT_OK(
      target_.db->Get(ReadOptions(), target_.handles[0], "a/one", &value));
  ASSERT_EQ(value, "a");
  ASSERT_OK(
      target_.db->Get(ReadOptions(), target_.handles[0], "b/one", &value));
  ASSERT_TRUE(
      target_.db->Get(ReadOptions(), target_.handles[0], "a/post", &value)
          .IsNotFound());
}

TEST_F(TableBackupTest, RestoreRejectsNonPristineTargetBeforeDefaultIngests) {
  ASSERT_OK(Open(root_ + "/source", false, &source_));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], "a/one",
                            "default-value"));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[1],
                            DeltaKey(7, 11, 100, 1, 1), "delta-value"));
  TableBackupResult backup_result;
  ASSERT_OK(CreateBackup("snapshot-conflict", &backup_result));

  ASSERT_OK(Open(root_ + "/target", true, &target_));
  ASSERT_OK(
      target_.db->Put(WriteOptions(), target_.handles[0], "existing", "value"));
  TableRestoreOptions restore_options;
  restore_options.backup_dir = backup_result.backup_dir;
  restore_options.tables.push_back({7, 11});
  ASSERT_TRUE(TableBackupEngine::Restore(target_.db, target_.handles[0],
                                         restore_options, nullptr)
                  .IsInvalidArgument());

  std::string value;
  ASSERT_OK(
      target_.db->Get(ReadOptions(), target_.handles[0], "existing", &value));
  ASSERT_EQ(value, "value");
  ASSERT_TRUE(
      target_.db->Get(ReadOptions(), target_.handles[0], "a/one", &value)
          .IsNotFound());
  ASSERT_TRUE(target_.db
                  ->Get(ReadOptions(), target_.handles[2],
                        DeltaKey(7, 11, 100, 1, 1), &value)
                  .IsNotFound());
}

TEST_F(TableBackupTest, CrossTableOverlappingRangesAreRejected) {
  ASSERT_OK(Open(root_ + "/source", false, &source_));
  std::unique_ptr<TableBackupReadView> view;
  ASSERT_OK(NewDBSnapshotTableBackupReadView(source_.db, ReadOptions(), &view));
  ResolvedTableBackupSpec first;
  first.table = {1, 1};
  first.default_ranges.push_back({"a", "d", false});
  first.default_ranges.push_back(MakeDefaultTableBackupRange(1, 1));
  ResolvedTableBackupSpec second;
  second.table = {1, 2};
  second.default_ranges.push_back({"c", "e", false});
  second.default_ranges.push_back(MakeDefaultTableBackupRange(1, 2));
  TableBackupOptions options;
  options.backup_root = root_ + "/backups";
  options.backup_id = "overlap";
  ASSERT_TRUE(TableBackupEngine::Create(source_.db, source_.handles[0],
                                        view.get(), {first, second}, options,
                                        nullptr)
                  .IsInvalidArgument());
}

TEST_F(TableBackupTest, TooManyTablesFailBeforeCreatingStagingDirectory) {
  ASSERT_OK(Open(root_ + "/source", false, &source_));
  std::unique_ptr<TableBackupReadView> view;
  ASSERT_OK(NewDBSnapshotTableBackupReadView(source_.db, ReadOptions(), &view));

  // BACKUP_META uses a uint32 count and deliberately caps decoded table
  // records at 100000. This input is still well below the 64 MiB metadata cap,
  // so the per-record limit must be enforced independently.
  std::vector<ResolvedTableBackupSpec> specs;
  specs.reserve(100001);
  for (uint32_t table_id = 0; table_id < 100001; ++table_id) {
    ResolvedTableBackupSpec spec;
    spec.table = {1, table_id};
    spec.default_ranges.push_back(MakeDefaultTableBackupRange(1, table_id));
    specs.emplace_back(std::move(spec));
  }

  TableBackupOptions options;
  options.backup_root = root_ + "/too-many-table-backups";
  options.backup_id = "too-many-tables";
  const Status s = TableBackupEngine::Create(
      source_.db, source_.handles[0], view.get(), specs, options, nullptr);
  ASSERT_TRUE(s.IsInvalidArgument()) << s.ToString();
  ASSERT_TRUE(env_->FileExists(options.backup_root).IsNotFound());

  std::vector<DefaultTableBackupTarget> targets(100001);
  TableBackupResult stale;
  stale.backup_dir = "previous-success";
  stale.files = {"BACKUP_META"};
  ASSERT_TRUE(
      TableBackupEngine::CreateForDefaultTargets(
          source_.db, source_.handles[0], view.get(), targets, options, &stale)
          .IsInvalidArgument());
  ASSERT_TRUE(stale.backup_dir.empty());
  ASSERT_TRUE(stale.files.empty());
  ASSERT_TRUE(env_->FileExists(options.backup_root).IsNotFound());
}

TEST_F(TableBackupTest, OversizedMetadataStringFailsBeforeStaging) {
  ASSERT_OK(Open(root_ + "/source", false, &source_));
  std::unique_ptr<TableBackupReadView> view;
  ASSERT_OK(NewDBSnapshotTableBackupReadView(source_.db, ReadOptions(), &view));

  ResolvedTableBackupSpec spec;
  spec.table = {7, 9};
  spec.schema_fingerprint.assign((1U << 20) + 1, 'x');
  spec.default_ranges.push_back(MakeDefaultTableBackupRange(7, 9));

  TableBackupOptions options;
  options.backup_root = root_ + "/oversized-string-backups";
  options.backup_id = "oversized-string";
  const Status s = TableBackupEngine::Create(
      source_.db, source_.handles[0], view.get(), {spec}, options, nullptr);
  ASSERT_TRUE(s.IsInvalidArgument()) << s.ToString();
  ASSERT_TRUE(env_->FileExists(options.backup_root).IsNotFound());

  spec.schema_fingerprint.clear();
  options.backup_root = root_ + "/oversized-backup-id-root";
  options.backup_id.assign((1U << 20) + 1, 'b');
  const Status backup_id_status = TableBackupEngine::Create(
      source_.db, source_.handles[0], view.get(), {spec}, options, nullptr);
  ASSERT_TRUE(backup_id_status.IsInvalidArgument())
      << backup_id_status.ToString();
  ASSERT_TRUE(env_->FileExists(options.backup_root).IsNotFound());
}

TEST_F(TableBackupTest, OversizedScannedKeyCannotBecomeMetadataBound) {
  ASSERT_OK(Open(root_ + "/source", false, &source_));
  const std::string oversized_key((1U << 20) + 1, 'k');
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], oversized_key,
                            "value"));
  std::unique_ptr<TableBackupReadView> view;
  ASSERT_OK(NewDBSnapshotTableBackupReadView(source_.db, ReadOptions(), &view));

  ResolvedTableBackupSpec spec;
  spec.table = {7, 9};
  spec.default_ranges.push_back({"", "", true});

  TableBackupOptions options;
  options.backup_root = root_ + "/oversized-key-backups";
  options.backup_id = "oversized-key";
  const Status s = TableBackupEngine::Create(
      source_.db, source_.handles[0], view.get(), {spec}, options, nullptr);
  ASSERT_TRUE(s.IsInvalidArgument()) << s.ToString();
  ASSERT_TRUE(env_->FileExists(options.backup_root + "/" + options.backup_id)
                  .IsNotFound());
}

TEST_F(TableBackupTest, PartialDefaultTableRangeIsRejected) {
  ASSERT_OK(Open(root_ + "/source", false, &source_));
  std::unique_ptr<TableBackupReadView> view;
  ASSERT_OK(NewDBSnapshotTableBackupReadView(source_.db, ReadOptions(), &view));
  ResolvedTableBackupTarget target;
  target.table = {7, 9};
  target.key_codec_id = kCUDescKeyLayoutTableBackupCodecId;
  auto range = MakeDefaultTableBackupRange(7, 9);
  range.end = CUDescKey(7, 9, 10);
  target.ranges.push_back(range);
  TableBackupOptions options;
  options.backup_root = root_ + "/backups";
  options.backup_id = "partial";
  ASSERT_TRUE(TableBackupEngine::CreateTargets(source_.db, source_.handles[0],
                                               view.get(), {target}, options,
                                               nullptr)
                  .IsInvalidArgument());
}

TEST_F(TableBackupTest, MetadataCorruptionIsDetectedBeforeRestore) {
  ASSERT_OK(Open(root_ + "/source", false, &source_));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], "a/one",
                            "default-value"));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[1],
                            DeltaKey(7, 11, 100, 1, 1), "delta-value"));
  TableBackupResult backup_result;
  ASSERT_OK(CreateBackup("snapshot-corrupt", &backup_result));
  ASSERT_OK(test::CorruptFile(env_, backup_result.backup_dir + "/BACKUP_META",
                              -1, 1, false));

  ASSERT_OK(Open(root_ + "/target", true, &target_));
  TableRestoreOptions restore_options;
  restore_options.backup_dir = backup_result.backup_dir;
  ASSERT_TRUE(TableBackupEngine::Restore(target_.db, target_.handles[0],
                                         restore_options, nullptr)
                  .IsCorruption());
}

TEST_F(TableBackupTest, SstCorruptionIsDetectedBeforeDefaultIngests) {
  ASSERT_OK(Open(root_ + "/source", false, &source_));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], "a/one",
                            "default-value"));
  const std::string delta_key = DeltaKey(7, 11, 100, 1, 1);
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[1], delta_key,
                            "delta-value"));
  TableBackupResult backup_result;
  ASSERT_OK(CreateBackup("snapshot-sst-corrupt", &backup_result));

  const std::string default_sst = backup_result.backup_dir +
                                  "/data/default/db-00000007-table-0000000b/"
                                  "range-00000000-part-00000000.sst";
  ASSERT_OK(test::CorruptFile(env_, default_sst, -1, 1, false));

  ASSERT_OK(Open(root_ + "/target", true, &target_));
  TableRestoreOptions restore_options;
  restore_options.backup_dir = backup_result.backup_dir;
  restore_options.tables.push_back({7, 11});
  ASSERT_TRUE(TableBackupEngine::Restore(target_.db, target_.handles[0],
                                         restore_options, nullptr)
                  .IsCorruption());

  std::string value;
  EXPECT_TRUE(
      target_.db->Get(ReadOptions(), target_.handles[0], "a/one", &value)
          .IsNotFound());
  EXPECT_TRUE(
      target_.db->Get(ReadOptions(), target_.handles[2], delta_key, &value)
          .IsNotFound());
}

TEST_F(TableBackupTest,
       SstReplacementAfterPreflightIsDetectedOnPrivateIngestCopy) {
  ASSERT_OK(Open(root_ + "/source", false, &source_));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], "a/one",
                            "default-value"));
  const std::string delta_key = DeltaKey(7, 11, 100, 1, 1);
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[1], delta_key,
                            "delta-value"));
  TableBackupResult backup_result;
  ASSERT_OK(CreateBackup("snapshot-sst-replaced", &backup_result));

  const std::string default_sst = backup_result.backup_dir +
                                  "/data/default/db-00000007-table-0000000b/"
                                  "range-00000000-part-00000000.sst";
  bool source_corrupted = false;
  Status corruption_status;
  SyncPoint::GetInstance()->SetCallBack(
      "ExternalSstFileIngestionJob::Prepare:CopyFile", [&](void*) {
        if (!source_corrupted) {
          corruption_status =
              test::CorruptFile(env_, default_sst, -1, 1, false);
          source_corrupted = true;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  ASSERT_OK(Open(root_ + "/target", true, &target_));
  TableRestoreOptions restore_options;
  restore_options.backup_dir = backup_result.backup_dir;
  restore_options.tables.push_back({7, 11});
  const Status restore_status = TableBackupEngine::Restore(
      target_.db, target_.handles[0], restore_options, nullptr);

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(source_corrupted);
  ASSERT_OK(corruption_status);
  ASSERT_TRUE(restore_status.IsCorruption()) << restore_status.ToString();

  std::string value;
  EXPECT_TRUE(
      target_.db->Get(ReadOptions(), target_.handles[0], "a/one", &value)
          .IsNotFound());
  EXPECT_TRUE(
      target_.db->Get(ReadOptions(), target_.handles[2], delta_key, &value)
          .IsNotFound());
}

TEST_F(TableBackupTest, RejectsNonDefaultRequestsBeforeCreatingArtifacts) {
  ASSERT_OK(Open(root_ + "/source", false, &source_));
  std::unique_ptr<TableBackupReadView> view;
  ASSERT_OK(NewDBSnapshotTableBackupReadView(source_.db, ReadOptions(), &view));
  TableBackupOptions options;
  options.backup_root = root_ + "/rejected";
  options.backup_id = "bad-cf";
  for (const uint8_t kind : {1, 2, 255}) {
    ASSERT_TRUE(TableBackupEngine::CreateForDefaultTargets(
                    source_.db, source_.handles[0], view.get(),
                    {{static_cast<TableBackupColumnFamily>(kind), {7, 11}, ""}},
                    options, nullptr)
                    .IsInvalidArgument());
    RuntimeContextState state;
    RuntimeTestContextProvider provider(source_.db, {{{7, 11}, ""}}, &state);
    DefaultTableBackupRuntimeRequest request;
    request.options = options;
    request.scopes.push_back({static_cast<TableBackupColumnFamily>(kind),
                              TableBackupSelectionMode::kExplicit,
                              {{7, 11}}});
    ASSERT_TRUE(TableBackupEngine::CreateForDefaultTablesAtRuntime(
                    source_.db, source_.handles[0], &provider, request, nullptr)
                    .IsInvalidArgument());
    ASSERT_EQ(state.acquire_calls, 0U);
  }
  ASSERT_TRUE(TableBackupEngine::CreateForDefaultTables(
                  source_.db, source_.handles[1], view.get(), {{{7, 11}, ""}},
                  options, nullptr)
                  .IsInvalidArgument());
  ASSERT_TRUE(env_->FileExists(options.backup_root).IsNotFound());
}

TEST_F(TableBackupTest, RejectsHistoricalNonDefaultPackageAndSelection) {
  ASSERT_OK(Open(root_ + "/source", false, &source_));
  ASSERT_OK(
      source_.db->Put(WriteOptions(), source_.handles[0], "a/one", "value"));
  TableBackupResult backup;
  ASSERT_OK(CreateBackup("compatibility", &backup));
  ASSERT_OK(Open(root_ + "/target", false, &target_));
  TableRestoreOptions restore;
  restore.backup_dir = backup.backup_dir;
  restore.targets = {{static_cast<TableBackupColumnFamily>(1), {7, 11}}};
  ASSERT_TRUE(TableBackupEngine::Restore(target_.db, target_.handles[0],
                                         restore, nullptr)
                  .IsInvalidArgument());
  restore.targets.clear();
  const std::string path = backup.backup_dir + "/BACKUP_META";
  std::string original;
  ASSERT_OK(ReadFileToString(env_, path, &original));
  for (const uint8_t kind : {1, 2}) {
    std::string encoded = original;
    bool changed = false;
    for (size_t offset = 16; offset + 8 < encoded.size() - 4;) {
      const uint32_t tag = DecodeFixed32(encoded.data() + offset);
      const uint32_t length = DecodeFixed32(encoded.data() + offset + 4);
      ASSERT_LE(offset + 8 + length, encoded.size() - 4);
      if (tag == 2) {
        ASSERT_GT(length, 0U);
        encoded[offset + 8] = static_cast<char>(kind);
        changed = true;
        break;
      }
      offset += 8 + length;
    }
    ASSERT_TRUE(changed);
    EncodeFixed32(&encoded[encoded.size() - 4],
                  crc32c::Value(encoded.data(), encoded.size() - 4));
    ASSERT_OK(WriteStringToFile(env_, encoded, path, true));
    ASSERT_TRUE(TableBackupEngine::Restore(target_.db, target_.handles[0],
                                           restore, nullptr)
                    .IsNotSupported());
  }
  std::string legacy = original;
  EncodeFixed32(&legacy[8], 1);
  EncodeFixed32(&legacy[legacy.size() - 4],
                crc32c::Value(legacy.data(), legacy.size() - 4));
  ASSERT_OK(WriteStringToFile(env_, legacy, path, true));
  ASSERT_TRUE(TableBackupEngine::Restore(target_.db, target_.handles[0],
                                         restore, nullptr)
                  .IsNotSupported());
  // The current default-only v2 format remains readable.
  ASSERT_OK(WriteStringToFile(env_, original, path, true));
  ASSERT_OK(TableBackupEngine::Restore(target_.db, target_.handles[0], restore,
                                       nullptr));
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
