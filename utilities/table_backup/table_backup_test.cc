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
                     std::vector<DeltaKeyLayoutTableBackupSpec> resolved_tables,
                     std::vector<DeltaKeyLayoutTableBackupTarget>
                         resolved_targets,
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

  const std::vector<DeltaKeyLayoutTableBackupSpec>& resolved_tables()
      const override {
    return resolved_tables_;
  }

  const std::vector<DeltaKeyLayoutTableBackupTarget>& resolved_targets()
      const override {
    return resolved_targets_;
  }

 private:
  std::unique_ptr<TableBackupReadView> read_view_;
  std::vector<DeltaKeyLayoutTableBackupSpec> resolved_tables_;
  std::vector<DeltaKeyLayoutTableBackupTarget> resolved_targets_;
  RuntimeContextState* state_;
};

class RuntimeTestContextProvider final : public TableBackupContextProvider {
 public:
  RuntimeTestContextProvider(
      DB* db, std::vector<DeltaKeyLayoutTableBackupSpec> resolved_tables,
      RuntimeContextState* state)
      : db_(db), resolved_tables_(std::move(resolved_tables)), state_(state) {}

  RuntimeTestContextProvider(
      DB* db,
      std::vector<DeltaKeyLayoutTableBackupTarget> resolved_targets,
      RuntimeContextState* state)
      : db_(db),
        resolved_targets_(std::move(resolved_targets)),
        state_(state) {}

  Status Acquire(const DeltaKeyLayoutTableBackupRuntimeRequest& request,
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
  std::function<Status(const DeltaKeyLayoutTableBackupRuntimeRequest&)>
      on_acquire;

 private:
  DB* db_;
  std::vector<DeltaKeyLayoutTableBackupSpec> resolved_tables_;
  std::vector<DeltaKeyLayoutTableBackupTarget> resolved_targets_;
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
    // This fixture exercises the utility on ordinary RocksDB. Dedicated GDCT
    // tests cover the GaussDB runtime integration.
    delta_options.delta_options.enable_gdct = false;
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
    table1.delta_ranges.push_back(MakeDeltaTableBackupRange(7, 11));

    ResolvedTableBackupSpec table2;
    table2.table = {7, 22};
    table2.key_codec_id = "test-v1";
    table2.schema_fingerprint = "schema-22";
    table2.default_ranges.push_back({"b", "c", false});
    table2.delta_ranges.push_back(MakeDeltaTableBackupRange(7, 22));

    TableBackupOptions options;
    options.backup_root = root_ + "/backups";
    options.backup_id = backup_id;
    options.target_sst_size = 1;
    options.all_tables = true;
    options.validate_key = [](const TableBackupTableIdentity& table,
                              TableBackupColumnFamily column_family,
                              const Slice& key) -> Status {
      if (column_family == TableBackupColumnFamily::kDelta) {
        return Status::OK();
      }
      const char expected = table.table_id == 11 ? 'a' : 'b';
      if (key.empty() || key.data()[0] != expected) {
        return Status::Corruption("default key belongs to another table");
      }
      return Status::OK();
    };
    return TableBackupEngine::Create(source_.db, source_.handles[0],
                                     source_.handles[1], view.get(),
                                     {table1, table2}, options, result);
  }

  Env* env_;
  std::string root_;
  OpenedDb source_;
  OpenedDb target_;
};

TEST_F(TableBackupTest, DeltaRangeAndOwnershipHelpers) {
  const TableBackupKeyRange range =
      MakeDeltaTableBackupRange(0x01020304, 0xfffffffe);
  ASSERT_EQ(range.begin.size(), 8U);
  ASSERT_FALSE(range.end_is_infinite);
  ASSERT_EQ(range.begin, std::string("\x01\x02\x03\x04\xff\xff\xff\xfe", 8));
  ASSERT_EQ(range.end, std::string("\x01\x02\x03\x04\xff\xff\xff\xff", 8));
  ASSERT_LT(BytewiseComparator()->Compare(range.begin, range.end), 0);

  const TableBackupKeyRange carry =
      MakeDeltaTableBackupRange(0x01020304, 0xffffffff);
  ASSERT_EQ(carry.begin, std::string("\x01\x02\x03\x04\xff\xff\xff\xff", 8));
  ASSERT_EQ(carry.end, std::string("\x01\x02\x03\x05", 4));
  ASSERT_FALSE(carry.end_is_infinite);

  const std::string matching = DeltaKey(0x01020304, 0xfffffffe, 5, 7, 9);
  ASSERT_TRUE(DeltaKeyBelongsToTable(matching, {0x01020304, 0xfffffffe}));
  ASSERT_FALSE(DeltaKeyBelongsToTable(matching, {0x01020305, 0xfffffffe}));
  ASSERT_FALSE(DeltaKeyBelongsToTable("short", {0x01020304, 0xfffffffe}));
  ASSERT_FALSE(DeltaKeyBelongsToTable(
      Slice(matching.data(), matching.size() - 1), {0x01020304, 0xfffffffe}));
  ASSERT_FALSE(
      DeltaKeyBelongsToTable(matching + "x", {0x01020304, 0xfffffffe}));

  const TableBackupKeyRange infinite =
      MakeDeltaTableBackupRange(0xffffffff, 0xffffffff);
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

TEST_F(TableBackupTest,
       DeltaKeyLayoutTablesDeriveBothCfRangesAndRecordEmptyTables) {
  ASSERT_OK(Open(root_ + "/fixed-layout-source", false, &source_));

  const std::string default11 = CUDescKey(7, 11, 100);
  const std::string default22 = CUDescKey(7, 22, 200);
  const std::string delta11 = DeltaKey(7, 11, 101, 2, 2);
  const std::string delta22 = DeltaKey(7, 22, 201, 2, 2);
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], default11,
                            "default-11"));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], default22,
                            "default-22"));
  ASSERT_OK(
      source_.db->Put(WriteOptions(), source_.handles[1], delta11, "delta-11"));
  ASSERT_OK(
      source_.db->Put(WriteOptions(), source_.handles[1], delta22, "delta-22"));

  std::unique_ptr<TableBackupReadView> view;
  ASSERT_OK(NewDBSnapshotTableBackupReadView(source_.db, ReadOptions(), &view));
  TableBackupOptions backup_options;
  backup_options.backup_root = root_ + "/fixed-layout-backups";
  backup_options.backup_id = "all-catalog-tables";
  backup_options.target_sst_size = 1;
  backup_options.all_tables = true;
  uint64_t validated_keys = 0;
  backup_options.validate_key = [&validated_keys](
                                    const TableBackupTableIdentity&,
                                    TableBackupColumnFamily, const Slice&) {
    ++validated_keys;
    return Status::OK();
  };

  // The unordered input represents a catalog result. Table 33 is empty but
  // must still be recorded; it could not be discovered by scanning keys.
  const std::vector<DeltaKeyLayoutTableBackupSpec> tables{
      {{7, 22}, "schema-22"},
      {{7, 33}, "schema-33"},
      {{7, 11}, "schema-11"},
  };
  TableBackupResult backup_result;
  ASSERT_OK(TableBackupEngine::CreateForDeltaKeyLayoutTables(
      source_.db, source_.handles[0], source_.handles[1], view.get(), tables,
      backup_options, &backup_result));
  ASSERT_EQ(backup_result.table_count, 3U);
  ASSERT_EQ(backup_result.entry_count, 4U);
  ASSERT_EQ(validated_keys, 4U);

  ASSERT_OK(Open(root_ + "/fixed-layout-target", true, &target_));
  TableRestoreOptions restore_options;
  restore_options.backup_dir = backup_result.backup_dir;
  TableRestoreResult restore_result;
  ASSERT_OK(TableBackupEngine::Restore(target_.db, target_.handles[0],
                                       target_.handles[2], restore_options,
                                       &restore_result));
  ASSERT_EQ(restore_result.table_count, 3U);
  ASSERT_EQ(restore_result.entry_count, 4U);

  std::string value;
  ASSERT_OK(
      target_.db->Get(ReadOptions(), target_.handles[0], default11, &value));
  EXPECT_EQ(value, "default-11");
  ASSERT_OK(
      target_.db->Get(ReadOptions(), target_.handles[0], default22, &value));
  EXPECT_EQ(value, "default-22");
  ASSERT_OK(
      target_.db->Get(ReadOptions(), target_.handles[2], delta11, &value));
  EXPECT_EQ(value, "delta-11");
  ASSERT_OK(
      target_.db->Get(ReadOptions(), target_.handles[2], delta22, &value));
  EXPECT_EQ(value, "delta-22");
}

TEST_F(TableBackupTest, DeltaKeyLayoutExplicitSelectionExcludesAdjacentTable) {
  ASSERT_OK(Open(root_ + "/fixed-subset-source", false, &source_));
  const std::string default11 = CUDescKey(7, 11, 100);
  const std::string default12 = CUDescKey(7, 12, 100);
  const std::string delta11 = DeltaKey(7, 11, 101, 1, 1);
  const std::string delta12 = DeltaKey(7, 12, 101, 1, 1);
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], default11,
                            "default-11"));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], default12,
                            "default-12"));
  ASSERT_OK(
      source_.db->Put(WriteOptions(), source_.handles[1], delta11, "delta-11"));
  ASSERT_OK(
      source_.db->Put(WriteOptions(), source_.handles[1], delta12, "delta-12"));

  std::unique_ptr<TableBackupReadView> view;
  ASSERT_OK(NewDBSnapshotTableBackupReadView(source_.db, ReadOptions(), &view));
  TableBackupOptions backup_options;
  backup_options.backup_root = root_ + "/fixed-subset-backups";
  backup_options.backup_id = "table-11-only";
  TableBackupResult backup_result;
  ASSERT_OK(TableBackupEngine::CreateForDeltaKeyLayoutTables(
      source_.db, source_.handles[0], source_.handles[1], view.get(),
      {{{7, 11}, "schema-11"}}, backup_options, &backup_result));
  ASSERT_EQ(backup_result.table_count, 1U);
  ASSERT_EQ(backup_result.entry_count, 2U);

  ASSERT_OK(Open(root_ + "/fixed-subset-target", true, &target_));
  TableRestoreOptions restore_options;
  restore_options.backup_dir = backup_result.backup_dir;
  TableRestoreResult restore_result;
  ASSERT_OK(TableBackupEngine::Restore(target_.db, target_.handles[0],
                                       target_.handles[2], restore_options,
                                       &restore_result));
  ASSERT_EQ(restore_result.table_count, 1U);

  std::string value;
  ASSERT_OK(
      target_.db->Get(ReadOptions(), target_.handles[0], default11, &value));
  ASSERT_OK(
      target_.db->Get(ReadOptions(), target_.handles[2], delta11, &value));
  ASSERT_TRUE(
      target_.db->Get(ReadOptions(), target_.handles[0], default12, &value)
          .IsNotFound());
  ASSERT_TRUE(
      target_.db->Get(ReadOptions(), target_.handles[2], delta12, &value)
          .IsNotFound());
}

TEST_F(TableBackupTest,
       DefaultOnlyBackupAndRestoreDoesNotRequireOrInspectDelta) {
  ASSERT_OK(Open(root_ + "/default-only-source", false, &source_));
  const std::string selected = CUDescKey(7, 11, 100);
  const std::string adjacent = CUDescKey(7, 12, 100);
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], selected,
                            "cudesc-11"));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], adjacent,
                            "cudesc-12"));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[1],
                            DeltaKey(7, 11, 100, 1, 1), "ignored-delta"));

  std::unique_ptr<TableBackupReadView> view;
  ASSERT_OK(NewDBSnapshotTableBackupReadView(source_.db, ReadOptions(), &view));
  TableBackupOptions options;
  options.backup_root = root_ + "/default-only-backups";
  options.backup_id = "default-only";
  TableBackupResult backup_result;
  ASSERT_OK(TableBackupEngine::CreateForDeltaKeyLayoutTargets(
      source_.db, source_.handles[0], nullptr, view.get(),
      {{TableBackupColumnFamily::kDefault, {7, 11}, "cudesc-schema"}},
      options, &backup_result));
  EXPECT_EQ(backup_result.table_count, 1U);
  EXPECT_EQ(backup_result.target_count, 1U);
  EXPECT_EQ(backup_result.column_family_count, 1U);
  EXPECT_EQ(backup_result.entry_count, 1U);

  ASSERT_OK(Open(root_ + "/default-only-target", false, &target_));
  const std::string delta_sentinel = DeltaKey(99, 99, 1, 1, 1);
  ASSERT_OK(target_.db->Put(WriteOptions(), target_.handles[1],
                            delta_sentinel, "keep-delta"));
  TableRestoreOptions restore_options;
  restore_options.backup_dir = backup_result.backup_dir;
  TableRestoreResult restore_result;
  ASSERT_OK(TableBackupEngine::Restore(target_.db, target_.handles[0], nullptr,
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
}

TEST_F(TableBackupTest,
       DeltaOnlyBackupAndRestoreDoesNotRequireOrInspectDefault) {
  ASSERT_OK(Open(root_ + "/delta-only-source", false, &source_));
  const std::string selected = DeltaKey(7, 22, 100, 1, 1);
  const std::string adjacent = DeltaKey(7, 23, 100, 1, 1);
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[1], selected,
                            "delta-22"));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[1], adjacent,
                            "delta-23"));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0],
                            CUDescKey(7, 22, 100), "ignored-cudesc"));

  std::unique_ptr<TableBackupReadView> view;
  ASSERT_OK(NewDBSnapshotTableBackupReadView(source_.db, ReadOptions(), &view));
  TableBackupOptions options;
  options.backup_root = root_ + "/delta-only-backups";
  options.backup_id = "delta-only";
  TableBackupResult backup_result;
  ASSERT_OK(TableBackupEngine::CreateForDeltaKeyLayoutTargets(
      source_.db, nullptr, source_.handles[1], view.get(),
      {{TableBackupColumnFamily::kDelta, {7, 22}, "delta-schema"}}, options,
      &backup_result));
  EXPECT_EQ(backup_result.table_count, 1U);
  EXPECT_EQ(backup_result.target_count, 1U);
  EXPECT_EQ(backup_result.column_family_count, 1U);
  EXPECT_EQ(backup_result.entry_count, 1U);

  ASSERT_OK(Open(root_ + "/delta-only-target", false, &target_));
  const std::string default_sentinel = CUDescKey(99, 99, 1);
  ASSERT_OK(target_.db->Put(WriteOptions(), target_.handles[0],
                            default_sentinel, "keep-default"));
  TableRestoreOptions restore_options;
  restore_options.backup_dir = backup_result.backup_dir;
  TableRestoreResult restore_result;
  ASSERT_OK(TableBackupEngine::Restore(target_.db, nullptr, target_.handles[1],
                                       restore_options, &restore_result));
  EXPECT_EQ(restore_result.table_count, 1U);
  EXPECT_EQ(restore_result.target_count, 1U);
  EXPECT_EQ(restore_result.column_family_count, 1U);
  EXPECT_EQ(restore_result.entry_count, 1U);

  std::string value;
  ASSERT_OK(
      target_.db->Get(ReadOptions(), target_.handles[1], selected, &value));
  EXPECT_EQ(value, "delta-22");
  EXPECT_TRUE(
      target_.db->Get(ReadOptions(), target_.handles[1], adjacent, &value)
          .IsNotFound());
  ASSERT_OK(target_.db->Get(ReadOptions(), target_.handles[0],
                            default_sentinel, &value));
  EXPECT_EQ(value, "keep-default");
}

TEST_F(TableBackupTest, DifferentTablesCanBeSelectedInDefaultAndDelta) {
  ASSERT_OK(Open(root_ + "/mixed-target-source", false, &source_));
  const std::string default11 = CUDescKey(7, 11, 100);
  const std::string default22 = CUDescKey(7, 22, 100);
  const std::string delta11 = DeltaKey(7, 11, 100, 1, 1);
  const std::string delta22 = DeltaKey(7, 22, 100, 1, 1);
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], default11,
                            "selected-default-11"));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], default22,
                            "unselected-default-22"));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[1], delta11,
                            "unselected-delta-11"));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[1], delta22,
                            "selected-delta-22"));

  std::unique_ptr<TableBackupReadView> view;
  ASSERT_OK(NewDBSnapshotTableBackupReadView(source_.db, ReadOptions(), &view));
  TableBackupOptions options;
  options.backup_root = root_ + "/mixed-target-backups";
  options.backup_id = "default-11-delta-22";
  TableBackupResult backup_result;
  ASSERT_OK(TableBackupEngine::CreateForDeltaKeyLayoutTargets(
      source_.db, source_.handles[0], source_.handles[1], view.get(),
      {{TableBackupColumnFamily::kDefault, {7, 11}, "cudesc-schema-11"},
       {TableBackupColumnFamily::kDelta, {7, 22}, "delta-schema-22"}},
      options, &backup_result));
  EXPECT_EQ(backup_result.table_count, 2U);
  EXPECT_EQ(backup_result.target_count, 2U);
  EXPECT_EQ(backup_result.column_family_count, 2U);
  EXPECT_EQ(backup_result.entry_count, 2U);

  ASSERT_OK(Open(root_ + "/mixed-target-target", false, &target_));
  TableRestoreOptions restore_options;
  restore_options.backup_dir = backup_result.backup_dir;
  TableRestoreResult restore_result;
  ASSERT_OK(TableBackupEngine::Restore(target_.db, target_.handles[0],
                                       target_.handles[1], restore_options,
                                       &restore_result));
  EXPECT_EQ(restore_result.table_count, 2U);
  EXPECT_EQ(restore_result.target_count, 2U);

  std::string value;
  ASSERT_OK(
      target_.db->Get(ReadOptions(), target_.handles[0], default11, &value));
  EXPECT_EQ(value, "selected-default-11");
  EXPECT_TRUE(
      target_.db->Get(ReadOptions(), target_.handles[0], default22, &value)
          .IsNotFound());
  EXPECT_TRUE(
      target_.db->Get(ReadOptions(), target_.handles[1], delta11, &value)
          .IsNotFound());
  ASSERT_OK(
      target_.db->Get(ReadOptions(), target_.handles[1], delta22, &value));
  EXPECT_EQ(value, "selected-delta-22");
}

TEST_F(TableBackupTest,
       SameTableIdCanUseIndependentCodecsAndRestoreOneCfTarget) {
  ASSERT_OK(Open(root_ + "/independent-codec-source", false, &source_));
  const TableBackupTableIdentity table{7, 33};
  const std::string cudesc = CUDescKey(table.db_id, table.table_id, 100);
  const std::string delta =
      DeltaKey(table.db_id, table.table_id, 100, 1, 1);
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], cudesc,
                            "cudesc-value"));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[1], delta,
                            "delta-value"));

  ResolvedTableBackupTarget default_target;
  default_target.column_family = TableBackupColumnFamily::kDefault;
  default_target.table = table;
  default_target.key_codec_id = "test.cudesc-codec.v7";
  default_target.schema_fingerprint = "cudesc-schema";
  default_target.ranges.push_back(
      MakeDeltaTableBackupRange(table.db_id, table.table_id));
  ResolvedTableBackupTarget delta_target;
  delta_target.column_family = TableBackupColumnFamily::kDelta;
  delta_target.table = table;
  delta_target.key_codec_id = "test.delta-codec.v9";
  delta_target.schema_fingerprint = "delta-schema";
  delta_target.ranges.push_back(
      MakeDeltaTableBackupRange(table.db_id, table.table_id));

  std::unique_ptr<TableBackupReadView> view;
  ASSERT_OK(NewDBSnapshotTableBackupReadView(source_.db, ReadOptions(), &view));
  TableBackupOptions options;
  options.backup_root = root_ + "/independent-codec-backups";
  options.backup_id = "same-id-two-codecs";
  TableBackupResult backup_result;
  ASSERT_OK(TableBackupEngine::CreateTargets(
      source_.db, source_.handles[0], source_.handles[1], view.get(),
      {default_target, delta_target}, options, &backup_result));
  EXPECT_EQ(backup_result.table_count, 1U);
  EXPECT_EQ(backup_result.target_count, 2U);
  EXPECT_EQ(backup_result.column_family_count, 2U);
  EXPECT_EQ(backup_result.entry_count, 2U);

  std::string metadata;
  ASSERT_OK(ReadFileToString(env_, backup_result.backup_dir + "/BACKUP_META",
                             &metadata));
  EXPECT_NE(metadata.find(default_target.key_codec_id), std::string::npos);
  EXPECT_NE(metadata.find(delta_target.key_codec_id), std::string::npos);

  ASSERT_OK(Open(root_ + "/independent-codec-target", false, &target_));
  const std::string delta_sentinel = DeltaKey(99, 99, 1, 1, 1);
  ASSERT_OK(target_.db->Put(WriteOptions(), target_.handles[1],
                            delta_sentinel, "keep-delta"));
  TableRestoreOptions restore_options;
  restore_options.backup_dir = backup_result.backup_dir;
  restore_options.targets.push_back(
      {TableBackupColumnFamily::kDefault, table});
  TableRestoreResult restore_result;
  ASSERT_OK(TableBackupEngine::Restore(target_.db, target_.handles[0], nullptr,
                                       restore_options, &restore_result));
  EXPECT_EQ(restore_result.table_count, 1U);
  EXPECT_EQ(restore_result.target_count, 1U);
  EXPECT_EQ(restore_result.column_family_count, 1U);
  EXPECT_EQ(restore_result.entry_count, 1U);

  std::string value;
  ASSERT_OK(target_.db->Get(ReadOptions(), target_.handles[0], cudesc, &value));
  EXPECT_EQ(value, "cudesc-value");
  EXPECT_TRUE(
      target_.db->Get(ReadOptions(), target_.handles[1], delta, &value)
          .IsNotFound());
  ASSERT_OK(target_.db->Get(ReadOptions(), target_.handles[1], delta_sentinel,
                            &value));
  EXPECT_EQ(value, "keep-delta");
}

TEST_F(TableBackupTest,
       RuntimeRequestAcquiresSnapshotOnlyAfterTheRequestArrives) {
  ASSERT_OK(Open(root_ + "/runtime-source", false, &source_));

  RuntimeContextState state;
  state.env = env_;
  RuntimeTestContextProvider provider(source_.db, {{{7, 11}, "schema-11"}},
                                      &state);
  ASSERT_TRUE(state.acquired_sequences.empty());

  // The provider may exist for the lifetime of the service. Business writes
  // still happen before the backup request and must be captured by the fresh
  // snapshot acquired inside Acquire().
  const std::string early_default = CUDescKey(7, 11, 100);
  const std::string early_delta = DeltaKey(7, 11, 101, 1, 1);
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], early_default,
                            "early-default"));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[1], early_delta,
                            "early-delta"));

  const std::string late_default = CUDescKey(7, 11, 200);
  const std::string late_delta = DeltaKey(7, 11, 201, 1, 1);
  provider.after_snapshot = [&]() {
    Status s = source_.db->Put(WriteOptions(), source_.handles[0], late_default,
                               "late-default");
    if (!s.ok()) return s;
    return source_.db->Put(WriteOptions(), source_.handles[1], late_delta,
                           "late-delta");
  };

  DeltaKeyLayoutTableBackupRuntimeRequest request;
  request.tables.push_back({7, 11});
  request.options.backup_root = root_ + "/runtime-backups";
  request.options.backup_id = "request-time-snapshot";
  state.expected_final_dir =
      request.options.backup_root + "/" + request.options.backup_id;

  TableBackupResult backup_result;
  ASSERT_OK(TableBackupEngine::CreateForDeltaKeyLayoutTablesAtRuntime(
      source_.db, source_.handles[0], source_.handles[1], &provider, request,
      &backup_result));
  ASSERT_EQ(state.acquire_calls, 1U);
  ASSERT_EQ(state.acquired_sequences.size(), 1U);
  ASSERT_EQ(state.revalidate_calls, 3U);
  ASSERT_EQ(state.destroyed_contexts, 1U);
  ASSERT_TRUE(state.final_dir_visible_when_destroyed);
  ASSERT_EQ(backup_result.entry_count, 2U);

  ASSERT_OK(Open(root_ + "/runtime-target", false, &target_));
  TableRestoreOptions restore_options;
  restore_options.backup_dir = backup_result.backup_dir;
  ASSERT_OK(TableBackupEngine::Restore(target_.db, target_.handles[0],
                                       target_.handles[1], restore_options,
                                       nullptr));
  std::string value;
  ASSERT_OK(target_.db->Get(ReadOptions(), target_.handles[0], early_default,
                            &value));
  EXPECT_EQ(value, "early-default");
  ASSERT_OK(
      target_.db->Get(ReadOptions(), target_.handles[1], early_delta, &value));
  EXPECT_EQ(value, "early-delta");
  EXPECT_TRUE(
      target_.db->Get(ReadOptions(), target_.handles[0], late_default, &value)
          .IsNotFound());
  EXPECT_TRUE(
      target_.db->Get(ReadOptions(), target_.handles[1], late_delta, &value)
          .IsNotFound());
}

TEST_F(TableBackupTest,
       ScopedRuntimeRequestIsPassedOnceAndUsesRequestTimeSnapshot) {
  ASSERT_OK(Open(root_ + "/runtime-scope-source", false, &source_));

  RuntimeContextState state;
  const std::vector<DeltaKeyLayoutTableBackupTarget> resolved_targets{
      {TableBackupColumnFamily::kDefault, {7, 44}, "cudesc-schema-44"}};
  RuntimeTestContextProvider provider(source_.db, resolved_targets, &state);
  ASSERT_EQ(state.acquire_calls, 0U);
  ASSERT_TRUE(state.acquired_sequences.empty());

  const std::string before_request = CUDescKey(7, 44, 1);
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], before_request,
                            "before-request"));

  bool received_scope = false;
  provider.on_acquire = [&](const DeltaKeyLayoutTableBackupRuntimeRequest& r) {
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

  DeltaKeyLayoutTableBackupRuntimeRequest request;
  request.scopes.push_back({TableBackupColumnFamily::kDefault,
                            TableBackupSelectionMode::kExplicit, {{7, 44}}});
  request.options.backup_root = root_ + "/runtime-scope-backups";
  request.options.backup_id = "default-request-time-snapshot";
  TableBackupResult backup_result;
  ASSERT_OK(TableBackupEngine::CreateForDeltaKeyLayoutTablesAtRuntime(
      source_.db, source_.handles[0], nullptr, &provider, request,
      &backup_result));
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
  ASSERT_OK(TableBackupEngine::Restore(target_.db, target_.handles[0], nullptr,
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
  DeltaKeyLayoutTableBackupRuntimeRequest request;
  request.tables.push_back({7, 11});
  request.options.backup_root = root_ + "/runtime-repeat-backups";
  request.options.backup_id = "first-request";
  ASSERT_OK(TableBackupEngine::CreateForDeltaKeyLayoutTablesAtRuntime(
      source_.db, source_.handles[0], source_.handles[1], &provider, request,
      nullptr));

  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[1],
                            DeltaKey(7, 11, 2, 1, 1), "second"));
  request.tables.clear();
  request.options.all_tables = true;
  request.options.backup_id = "second-request-all-tables";
  ASSERT_OK(TableBackupEngine::CreateForDeltaKeyLayoutTablesAtRuntime(
      source_.db, source_.handles[0], source_.handles[1], &provider, request,
      nullptr));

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

  DeltaKeyLayoutTableBackupRuntimeRequest request;
  request.options.backup_root = root_ + "/runtime-selection-backups";
  request.options.backup_id = "selection";
  Status s = TableBackupEngine::CreateForDeltaKeyLayoutTablesAtRuntime(
      source_.db, source_.handles[0], source_.handles[1], &provider, request,
      nullptr);
  ASSERT_TRUE(s.IsInvalidArgument()) << s.ToString();
  ASSERT_EQ(state.acquire_calls, 0U);

  request.tables = {{7, 11}, {7, 11}};
  s = TableBackupEngine::CreateForDeltaKeyLayoutTablesAtRuntime(
      source_.db, source_.handles[0], source_.handles[1], &provider, request,
      nullptr);
  ASSERT_TRUE(s.IsInvalidArgument()) << s.ToString();
  ASSERT_EQ(state.acquire_calls, 0U);

  request.tables = {{7, 11}};
  request.options.all_tables = true;
  s = TableBackupEngine::CreateForDeltaKeyLayoutTablesAtRuntime(
      source_.db, source_.handles[0], source_.handles[1], &provider, request,
      nullptr);
  ASSERT_TRUE(s.IsInvalidArgument()) << s.ToString();
  ASSERT_EQ(state.acquire_calls, 0U);

  request.options.all_tables = false;
  s = TableBackupEngine::CreateForDeltaKeyLayoutTablesAtRuntime(
      source_.db, source_.handles[0], source_.handles[1], &provider, request,
      nullptr);
  ASSERT_TRUE(s.IsInvalidArgument()) << s.ToString();
  ASSERT_EQ(state.acquire_calls, 1U);
  ASSERT_EQ(state.destroyed_contexts, 1U);
  ASSERT_TRUE(env_->FileExists(request.options.backup_root).IsNotFound());

  RuntimeContextState null_state;
  RuntimeTestContextProvider null_provider(source_.db, {{{7, 11}, "schema-11"}},
                                           &null_state);
  null_provider.return_null_context = true;
  s = TableBackupEngine::CreateForDeltaKeyLayoutTablesAtRuntime(
      source_.db, source_.handles[0], source_.handles[1], &null_provider,
      request, nullptr);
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
  DeltaKeyLayoutTableBackupRuntimeRequest request;
  request.tables.push_back({7, 11});
  request.options.backup_root = root_ + "/runtime-revalidate-backups";
  request.options.backup_id = "invalid-before-publish";
  state.expected_final_dir =
      request.options.backup_root + "/" + request.options.backup_id;

  const Status s = TableBackupEngine::CreateForDeltaKeyLayoutTablesAtRuntime(
      source_.db, source_.handles[0], source_.handles[1], &provider, request,
      nullptr);
  ASSERT_TRUE(s.IsAborted()) << s.ToString();
  ASSERT_EQ(state.acquire_calls, 1U);
  ASSERT_EQ(state.revalidate_calls, 3U);
  ASSERT_EQ(state.destroyed_contexts, 1U);
  ASSERT_FALSE(state.final_dir_visible_when_destroyed);
  ASSERT_TRUE(env_->FileExists(state.expected_final_dir).IsNotFound());
  ASSERT_OK(env_->FileExists(state.expected_final_dir + ".inprogress"));
}

TEST_F(TableBackupTest, DeltaKeyLayoutRejectsMalformedDefaultKey) {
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
  const Status s = TableBackupEngine::CreateForDeltaKeyLayoutTables(
      source_.db, source_.handles[0], source_.handles[1], view.get(),
      {{{7, 11}, "schema-11"}}, options, nullptr);
  ASSERT_TRUE(s.IsCorruption()) << s.ToString();
  ASSERT_TRUE(env_->FileExists(options.backup_root + "/" + options.backup_id)
                  .IsNotFound());
}

TEST_F(TableBackupTest,
       DeltaKeyLayoutRejectsNonBytewiseDefaultComparatorBeforeStaging) {
  ASSERT_OK(Open(root_ + "/reverse-default-source", false, &source_,
                 ReverseBytewiseComparator()));
  std::unique_ptr<TableBackupReadView> view;
  ASSERT_OK(NewDBSnapshotTableBackupReadView(source_.db, ReadOptions(), &view));

  TableBackupOptions options;
  options.backup_root = root_ + "/reverse-default-backups";
  options.backup_id = "reverse-default";
  const Status s = TableBackupEngine::CreateForDeltaKeyLayoutTables(
      source_.db, source_.handles[0], source_.handles[1], view.get(),
      {{{7, 11}, "schema-11"}}, options, nullptr);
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
  spec.delta_ranges.push_back(MakeDeltaTableBackupRange(7, 11));
  TableBackupOptions options;
  options.backup_root = root_ + "/reverse-custom-backups";
  options.backup_id = "reverse-custom";
  TableBackupResult result;
  ASSERT_OK(TableBackupEngine::Create(source_.db, source_.handles[0],
                                      source_.handles[1], view.get(), {spec},
                                      options, &result));
  ASSERT_EQ(result.table_count, 1U);
  ASSERT_EQ(result.entry_count, 1U);
}

TEST_F(TableBackupTest, DeltaKeyLayoutRejectsDuplicateTableIdentity) {
  ASSERT_OK(Open(root_ + "/duplicate-layout-source", false, &source_));
  std::unique_ptr<TableBackupReadView> view;
  ASSERT_OK(NewDBSnapshotTableBackupReadView(source_.db, ReadOptions(), &view));

  TableBackupOptions options;
  options.backup_root = root_ + "/duplicate-layout-backups";
  options.backup_id = "duplicate-layout";
  const Status s = TableBackupEngine::CreateForDeltaKeyLayoutTables(
      source_.db, source_.handles[0], source_.handles[1], view.get(),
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

  delete transaction;
  delete transaction_db;
}

TEST_F(TableBackupTest, BackupAndRestoreSelectedTableAcrossBothCFs) {
  ASSERT_OK(Open(root_ + "/source", false, &source_));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0],
                            std::string("a\0one", 5), "default-11-a"));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], "a/two",
                            "default-11-b"));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], "b/one",
                            "default-22"));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], "z/system",
                            "not-selected"));

  const std::string delta11a = DeltaKey(7, 11, 100, 1, 1);
  const std::string delta11b = DeltaKey(7, 11, 100, 2, 2);
  const std::string delta22 = DeltaKey(7, 22, 200, 1, 1);
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[1], delta11a,
                            "delta-11-a"));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[1], delta11b,
                            "delta-11-b"));
  ASSERT_OK(
      source_.db->Put(WriteOptions(), source_.handles[1], delta22, "delta-22"));

  TableBackupResult backup_result;
  ASSERT_OK(CreateBackup("snapshot-1", &backup_result));
  ASSERT_EQ(backup_result.table_count, 2U);
  ASSERT_EQ(backup_result.entry_count, 6U);
  ASSERT_GE(backup_result.file_count, 4U);

  // The extra CF makes target delta's numeric CF id differ from the source.
  ASSERT_OK(Open(root_ + "/target", true, &target_));
  TableRestoreOptions restore_options;
  restore_options.backup_dir = backup_result.backup_dir;
  restore_options.tables.push_back({7, 11});
  TableRestoreResult restore_result;
  ASSERT_OK(TableBackupEngine::Restore(target_.db, target_.handles[0],
                                       target_.handles[2], restore_options,
                                       &restore_result));
  ASSERT_EQ(restore_result.table_count, 1U);
  ASSERT_EQ(restore_result.entry_count, 4U);

  std::string value;
  ASSERT_OK(target_.db->Get(ReadOptions(), target_.handles[0],
                            std::string("a\0one", 5), &value));
  ASSERT_EQ(value, "default-11-a");
  ASSERT_OK(
      target_.db->Get(ReadOptions(), target_.handles[0], "a/two", &value));
  ASSERT_EQ(value, "default-11-b");
  ASSERT_TRUE(
      target_.db->Get(ReadOptions(), target_.handles[0], "a/post", &value)
          .IsNotFound());
  ASSERT_TRUE(
      target_.db->Get(ReadOptions(), target_.handles[0], "b/one", &value)
          .IsNotFound());
  ASSERT_OK(
      target_.db->Get(ReadOptions(), target_.handles[2], delta11a, &value));
  ASSERT_EQ(value, "delta-11-a");
  ASSERT_OK(
      target_.db->Get(ReadOptions(), target_.handles[2], delta11b, &value));
  ASSERT_EQ(value, "delta-11-b");
  ASSERT_TRUE(
      target_.db->Get(ReadOptions(), target_.handles[2], delta22, &value)
          .IsNotFound());
  ASSERT_TRUE(target_.db
                  ->Get(ReadOptions(), target_.handles[2],
                        DeltaKey(7, 11, 900, 1, 1), &value)
                  .IsNotFound());
}

TEST_F(TableBackupTest, EmptySelectionRestoresAllRecordedTables) {
  ASSERT_OK(Open(root_ + "/source", false, &source_));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], "a/one",
                            "default-11-a"));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], "a/two",
                            "default-11-b"));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], "b/one",
                            "default-22"));
  const std::string delta11a = DeltaKey(7, 11, 100, 1, 1);
  const std::string delta11b = DeltaKey(7, 11, 100, 2, 2);
  const std::string delta22 = DeltaKey(7, 22, 200, 1, 1);
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[1], delta11a,
                            "delta-11-a"));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[1], delta11b,
                            "delta-11-b"));
  ASSERT_OK(
      source_.db->Put(WriteOptions(), source_.handles[1], delta22, "delta-22"));

  TableBackupResult backup_result;
  ASSERT_OK(CreateBackup("snapshot-all", &backup_result));
  ASSERT_OK(Open(root_ + "/target", true, &target_));
  TableRestoreOptions restore_options;
  restore_options.backup_dir = backup_result.backup_dir;
  TableRestoreResult restore_result;
  ASSERT_OK(TableBackupEngine::Restore(target_.db, target_.handles[0],
                                       target_.handles[2], restore_options,
                                       &restore_result));
  ASSERT_EQ(restore_result.table_count, 2U);
  ASSERT_EQ(restore_result.entry_count, 6U);
  ASSERT_EQ(restore_result.file_count, backup_result.file_count);

  std::string value;
  ASSERT_OK(
      target_.db->Get(ReadOptions(), target_.handles[0], "a/one", &value));
  EXPECT_EQ(value, "default-11-a");
  ASSERT_OK(
      target_.db->Get(ReadOptions(), target_.handles[0], "a/two", &value));
  EXPECT_EQ(value, "default-11-b");
  ASSERT_OK(
      target_.db->Get(ReadOptions(), target_.handles[0], "b/one", &value));
  EXPECT_EQ(value, "default-22");
  ASSERT_OK(
      target_.db->Get(ReadOptions(), target_.handles[2], delta11a, &value));
  EXPECT_EQ(value, "delta-11-a");
  ASSERT_OK(
      target_.db->Get(ReadOptions(), target_.handles[2], delta11b, &value));
  EXPECT_EQ(value, "delta-11-b");
  ASSERT_OK(
      target_.db->Get(ReadOptions(), target_.handles[2], delta22, &value));
  EXPECT_EQ(value, "delta-22");
  EXPECT_TRUE(
      target_.db->Get(ReadOptions(), target_.handles[0], "a/post", &value)
          .IsNotFound());
  EXPECT_TRUE(target_.db
                  ->Get(ReadOptions(), target_.handles[2],
                        DeltaKey(7, 11, 900, 1, 1), &value)
                  .IsNotFound());
}

TEST_F(TableBackupTest, RestoreRejectsNonPristineTargetBeforeEitherCFIngests) {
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
                                         target_.handles[2], restore_options,
                                         nullptr)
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
  first.delta_ranges.push_back(MakeDeltaTableBackupRange(1, 1));
  ResolvedTableBackupSpec second;
  second.table = {1, 2};
  second.default_ranges.push_back({"c", "e", false});
  second.delta_ranges.push_back(MakeDeltaTableBackupRange(1, 2));
  TableBackupOptions options;
  options.backup_root = root_ + "/backups";
  options.backup_id = "overlap";
  ASSERT_TRUE(TableBackupEngine::Create(source_.db, source_.handles[0],
                                        source_.handles[1], view.get(),
                                        {first, second}, options, nullptr)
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
    spec.delta_ranges.push_back(MakeDeltaTableBackupRange(1, table_id));
    specs.emplace_back(std::move(spec));
  }

  TableBackupOptions options;
  options.backup_root = root_ + "/too-many-table-backups";
  options.backup_id = "too-many-tables";
  const Status s = TableBackupEngine::Create(source_.db, source_.handles[0],
                                             source_.handles[1], view.get(),
                                             specs, options, nullptr);
  ASSERT_TRUE(s.IsInvalidArgument()) << s.ToString();
  ASSERT_TRUE(env_->FileExists(options.backup_root).IsNotFound());
}

TEST_F(TableBackupTest, OversizedMetadataStringFailsBeforeStaging) {
  ASSERT_OK(Open(root_ + "/source", false, &source_));
  std::unique_ptr<TableBackupReadView> view;
  ASSERT_OK(NewDBSnapshotTableBackupReadView(source_.db, ReadOptions(), &view));

  ResolvedTableBackupSpec spec;
  spec.table = {7, 9};
  spec.schema_fingerprint.assign((1U << 20) + 1, 'x');
  spec.delta_ranges.push_back(MakeDeltaTableBackupRange(7, 9));

  TableBackupOptions options;
  options.backup_root = root_ + "/oversized-string-backups";
  options.backup_id = "oversized-string";
  const Status s = TableBackupEngine::Create(source_.db, source_.handles[0],
                                             source_.handles[1], view.get(),
                                             {spec}, options, nullptr);
  ASSERT_TRUE(s.IsInvalidArgument()) << s.ToString();
  ASSERT_TRUE(env_->FileExists(options.backup_root).IsNotFound());

  spec.schema_fingerprint.clear();
  options.backup_root = root_ + "/oversized-backup-id-root";
  options.backup_id.assign((1U << 20) + 1, 'b');
  const Status backup_id_status = TableBackupEngine::Create(
      source_.db, source_.handles[0], source_.handles[1], view.get(), {spec},
      options, nullptr);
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
  spec.delta_ranges.push_back(MakeDeltaTableBackupRange(7, 9));

  TableBackupOptions options;
  options.backup_root = root_ + "/oversized-key-backups";
  options.backup_id = "oversized-key";
  const Status s = TableBackupEngine::Create(source_.db, source_.handles[0],
                                             source_.handles[1], view.get(),
                                             {spec}, options, nullptr);
  ASSERT_TRUE(s.IsInvalidArgument()) << s.ToString();
  ASSERT_TRUE(env_->FileExists(options.backup_root + "/" + options.backup_id)
                  .IsNotFound());
}

TEST_F(TableBackupTest, PartialDeltaTableRangeIsRejected) {
  ASSERT_OK(Open(root_ + "/source", false, &source_));
  std::unique_ptr<TableBackupReadView> view;
  ASSERT_OK(NewDBSnapshotTableBackupReadView(source_.db, ReadOptions(), &view));

  ResolvedTableBackupSpec spec;
  spec.table = {7, 9};
  spec.key_codec_id = "test-v1";
  spec.default_ranges.push_back({"a", "b", false});
  spec.delta_ranges.push_back(MakeDeltaTableBackupRange(7, 9));
  spec.delta_ranges[0].end = DeltaKey(7, 9, 10, 0, 0);
  spec.delta_ranges[0].end_is_infinite = false;

  TableBackupOptions options;
  options.backup_root = root_ + "/backups";
  options.backup_id = "partial-delta";
  ASSERT_TRUE(TableBackupEngine::Create(source_.db, source_.handles[0],
                                        source_.handles[1], view.get(), {spec},
                                        options, nullptr)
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
                                         target_.handles[2], restore_options,
                                         nullptr)
                  .IsCorruption());
}

TEST_F(TableBackupTest, SstCorruptionIsDetectedBeforeEitherCFIngests) {
  ASSERT_OK(Open(root_ + "/source", false, &source_));
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[0], "a/one",
                            "default-value"));
  const std::string delta_key = DeltaKey(7, 11, 100, 1, 1);
  ASSERT_OK(source_.db->Put(WriteOptions(), source_.handles[1], delta_key,
                            "delta-value"));
  TableBackupResult backup_result;
  ASSERT_OK(CreateBackup("snapshot-sst-corrupt", &backup_result));

  const std::string delta_sst = backup_result.backup_dir +
                                "/data/delta/db-00000007-table-0000000b/"
                                "range-00000000-part-00000000.sst";
  ASSERT_OK(test::CorruptFile(env_, delta_sst, -1, 1, false));

  ASSERT_OK(Open(root_ + "/target", true, &target_));
  TableRestoreOptions restore_options;
  restore_options.backup_dir = backup_result.backup_dir;
  restore_options.tables.push_back({7, 11});
  ASSERT_TRUE(TableBackupEngine::Restore(target_.db, target_.handles[0],
                                         target_.handles[2], restore_options,
                                         nullptr)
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

  const std::string delta_sst = backup_result.backup_dir +
                                "/data/delta/db-00000007-table-0000000b/"
                                "range-00000000-part-00000000.sst";
  bool source_corrupted = false;
  Status corruption_status;
  SyncPoint::GetInstance()->SetCallBack(
      "ExternalSstFileIngestionJob::Prepare:CopyFile", [&](void*) {
        if (!source_corrupted) {
          corruption_status = test::CorruptFile(env_, delta_sst, -1, 1, false);
          source_corrupted = true;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  ASSERT_OK(Open(root_ + "/target", true, &target_));
  TableRestoreOptions restore_options;
  restore_options.backup_dir = backup_result.backup_dir;
  restore_options.tables.push_back({7, 11});
  const Status restore_status =
      TableBackupEngine::Restore(target_.db, target_.handles[0],
                                 target_.handles[2], restore_options, nullptr);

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

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
