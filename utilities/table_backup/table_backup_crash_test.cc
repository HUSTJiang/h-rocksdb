// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).

#include <cstdio>
#include <cstdlib>
#include <memory>
#include <string>
#include <vector>

#include "file/file_util.h"
#include "port/stack_trace.h"
#include "rocksdb/db.h"
#include "rocksdb/options.h"
#include "rocksdb/utilities/table_backup.h"
#include "rocksdb/write_batch.h"
#include "test_util/sync_point.h"
#include "test_util/testharness.h"

// These tests simulate abrupt process exit, not power loss or a filesystem
// losing acknowledged writes. In particular, the AfterPublish case does not
// prove that rename survives power loss before the backup-root directory sync.
#if !defined(OS_WIN) && !defined(NDEBUG)
#include <errno.h>
#include <signal.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

#include <chrono>
#include <cstring>
#include <map>
#include <thread>

namespace ROCKSDB_NAMESPACE {
namespace {

constexpr int kInterruptedExit = 86;
constexpr int kSyncPointNotReachedExit = 87;
constexpr int kChildFailureExit = 88;
constexpr char kChildArgument[] = "--table-backup-crash-child";
std::string executable_path;

struct OpenedDb {
  DB* db = nullptr;
  std::vector<ColumnFamilyHandle*> handles;

  ~OpenedDb() { Close(); }

  void Close() {
    if (db == nullptr) return;
    for (auto* handle : handles) {
      db->DestroyColumnFamilyHandle(handle).PermitUncheckedError();
    }
    handles.clear();
    delete db;
    db = nullptr;
  }
};

Status OpenDatabase(const std::string& path, OpenedDb* opened) {
  Options options;
  options.create_if_missing = true;
  options.create_missing_column_families = true;
  options.disable_auto_compactions = true;
  options.delta_options.enable_gdct = false;
  const std::vector<ColumnFamilyDescriptor> descriptors{
      {kDefaultColumnFamilyName, ColumnFamilyOptions(options)},
      {"delta", ColumnFamilyOptions(options)}};
  return DB::Open(DBOptions(options), path, descriptors, &opened->handles,
                  &opened->db);
}

void AppendBigEndian(std::string* key, uint64_t value, int bytes) {
  for (int shift = (bytes - 1) * 8; shift >= 0; shift -= 8) {
    key->push_back(static_cast<char>(value >> shift));
  }
}

using Records = std::map<std::string, std::string>;

Records ExpectedRecords(size_t cf, bool include_table_b) {
  Records records;
  for (const uint32_t table_id : {11U, 22U}) {
    if (table_id == 22 && !include_table_b) continue;
    for (uint64_t row = 1; row <= 3; ++row) {
      std::string key;
      AppendBigEndian(&key, 7, 4);
      AppendBigEndian(&key, table_id, 4);
      AppendBigEndian(&key, row, 8);
      if (cf == 1) {
        AppendBigEndian(&key, 1, 4);
        AppendBigEndian(&key, row, 8);
      }
      records[key] = std::string(cf == 0 ? "cudesc-" : "delta-") +
                     std::to_string(table_id) + "-" + std::to_string(row);
    }
  }
  return records;
}

Status PopulateSource(OpenedDb* source) {
  WriteBatch batch;
  for (size_t cf = 0; cf < 2; ++cf) {
    for (const auto& entry : ExpectedRecords(cf, true)) {
      Status s = batch.Put(source->handles[cf], entry.first, entry.second);
      if (!s.ok()) return s;
    }
  }
  // The source can subsequently be reopened and backed up under a new ID.
  // Keep its WAL durable without requiring a flush of the source memtable.
  WriteOptions write_options;
  write_options.sync = true;
  return source->db->Write(write_options, &batch);
}

Status CreateBackup(OpenedDb* source, const std::string& root,
                    const std::string& backup_id, TableBackupResult* result) {
  std::unique_ptr<TableBackupReadView> view;
  Status s = NewDBSnapshotTableBackupReadView(source->db, ReadOptions(), &view);
  if (!s.ok()) return s;
  TableBackupOptions options;
  options.backup_root = root + "/backups";
  options.backup_id = backup_id;
  options.target_sst_size = 1;
  return TableBackupEngine::CreateForDeltaKeyLayoutTargets(
      source->db, source->handles[0], source->handles[1], view.get(),
      {{TableBackupColumnFamily::kDefault, {7, 11}, "cudesc-11"},
       {TableBackupColumnFamily::kDefault, {7, 22}, "cudesc-22"},
       {TableBackupColumnFamily::kDelta, {7, 11}, "delta-11"},
       {TableBackupColumnFamily::kDelta, {7, 22}, "delta-22"}},
      options, result);
}

TableRestoreOptions RestoreOptions(const std::string& backup_dir,
                                   bool selected_only = true) {
  TableRestoreOptions options;
  options.backup_dir = backup_dir;
  if (selected_only) {
    options.targets = {{TableBackupColumnFamily::kDefault, {7, 11}},
                       {TableBackupColumnFamily::kDelta, {7, 11}}};
  }
  return options;
}

Status CheckDatabase(OpenedDb* target, bool empty,
                     bool include_table_b = false) {
  for (size_t cf = 0; cf < 2; ++cf) {
    const Records expected =
        empty ? Records() : ExpectedRecords(cf, include_table_b);
    auto expected_it = expected.begin();
    std::unique_ptr<Iterator> iterator(
        target->db->NewIterator(ReadOptions(), target->handles[cf]));
    for (iterator->SeekToFirst(); iterator->Valid(); iterator->Next()) {
      if (expected_it == expected.end() ||
          iterator->key().compare(expected_it->first) != 0 ||
          iterator->value().compare(expected_it->second) != 0) {
        return Status::Corruption("unexpected restored key/value in CF",
                                  cf == 0 ? "default" : "delta");
      }
      ++expected_it;
    }
    if (!iterator->status().ok()) return iterator->status();
    if (expected_it != expected.end()) {
      return Status::Corruption("missing restored key/value in CF",
                                cf == 0 ? "default" : "delta");
    }
  }
  return Status::OK();
}

void ExitOnError(const Status& status) {
  if (status.ok()) return;
  std::fprintf(stderr, "crash child setup/operation failed: %s\n",
               status.ToString().c_str());
  _exit(kChildFailureExit);
}

int RunChild(const std::string& root, const std::string& operation,
             const std::string& sync_point) {
  OpenedDb source;
  ExitOnError(OpenDatabase(root + "/source", &source));
  ExitOnError(PopulateSource(&source));

  OpenedDb target;
  if (operation == "restore") {
    TableBackupResult result;
    ExitOnError(CreateBackup(&source, root, "interrupted", &result));
    source.Close();
    ExitOnError(OpenDatabase(root + "/target", &target));
  } else if (operation != "backup") {
    return kChildFailureExit;
  }

  SyncPoint::GetInstance()->SetCallBack(sync_point, [](void*) {
    // Deliberately bypass all DB, backup-context, and Env destructors.
    _exit(kInterruptedExit);
  });
  SyncPoint::GetInstance()->EnableProcessing();
  if (operation == "backup") {
    TableBackupResult result;
    ExitOnError(CreateBackup(&source, root, "interrupted", &result));
  } else {
    ExitOnError(TableBackupEngine::Restore(
        target.db, target.handles[0], target.handles[1],
        RestoreOptions(root + "/backups/interrupted"), nullptr));
  }
  // A release library linked into a debug test, or a misspelled/removed hook,
  // must fail rather than silently turning an interruption test into success.
  return kSyncPointNotReachedExit;
}

}  // namespace

class TableBackupCrashTest : public testing::Test {
 protected:
  void SetUp() override {
    ASSERT_FALSE(executable_path.empty());
    std::string pattern = test::TmpDir() + "/table-backup-crash-XXXXXX";
    std::vector<char> writable(pattern.begin(), pattern.end());
    writable.push_back('\0');
    char* root = mkdtemp(writable.data());
    ASSERT_NE(root, nullptr) << std::strerror(errno);
    root_ = root;
  }

  void TearDown() override {
    // root_ is exclusively owned and was resolved by mkdtemp, never a caller
    // supplied DB/workspace directory. Child processes have been reaped first.
    if (!root_.empty()) {
      EXPECT_OK(DestroyDir(Env::Default(), root_));
    }
  }

  Status InterruptAt(const std::string& operation,
                     const std::string& sync_point) {
    const char* program = executable_path.c_str();
    char* child_argv[] = {const_cast<char*>(program),
                          const_cast<char*>(kChildArgument),
                          const_cast<char*>(root_.c_str()),
                          const_cast<char*>(operation.c_str()),
                          const_cast<char*>(sync_point.c_str()),
                          nullptr};
    const pid_t child = fork();
    if (child < 0) return Status::IOError("fork", std::strerror(errno));
    if (child == 0) {
      // Only async-signal-safe operations until exec. In particular, do not
      // open RocksDB in the forked copy of the potentially multithreaded
      // parent.
      execv(program, child_argv);
      _exit(kChildFailureExit);
    }

    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(30);
    int child_status = 0;
    for (;;) {
      const pid_t waited = waitpid(child, &child_status, WNOHANG);
      if (waited == child) break;
      if (waited < 0) {
        if (errno == EINTR) continue;
        return Status::IOError("waitpid", std::strerror(errno));
      }
      if (std::chrono::steady_clock::now() >= deadline) {
        // This is our unreaped child only, never a process-group/broad kill.
        kill(child, SIGKILL);
        while (waitpid(child, &child_status, 0) < 0 && errno == EINTR) {
        }
        return Status::TimedOut("crash child did not reach sync point",
                                sync_point);
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    if (!WIFEXITED(child_status) ||
        WEXITSTATUS(child_status) != kInterruptedExit) {
      return Status::Corruption(
          "crash child did not exit at requested sync point",
          std::to_string(child_status));
    }
    return Status::OK();
  }

  void RestoreAndCheck(const std::string& backup_dir,
                       const std::string& target_name,
                       bool selected_only = true) {
    const std::string path = root_ + "/" + target_name;
    OpenedDb target;
    ASSERT_OK(OpenDatabase(path, &target));
    TableRestoreResult restored;
    ASSERT_OK(TableBackupEngine::Restore(
        target.db, target.handles[0], target.handles[1],
        RestoreOptions(backup_dir, selected_only), &restored));
    ASSERT_EQ(restored.table_count, selected_only ? 1U : 2U);
    ASSERT_EQ(restored.column_family_count, 2U);
    ASSERT_EQ(restored.entry_count, selected_only ? 6U : 12U);
    ASSERT_OK(CheckDatabase(&target, false, !selected_only));
    target.Close();
    ASSERT_OK(OpenDatabase(path, &target));
    ASSERT_OK(CheckDatabase(&target, false, !selected_only));
  }

  void CheckUnpublished(const std::string& sync_point,
                        bool metadata_was_written) {
    ASSERT_OK(InterruptAt("backup", sync_point));
    const std::string final_dir = root_ + "/backups/interrupted";
    const std::string staging_dir = final_dir + ".inprogress";
    ASSERT_TRUE(Env::Default()->FileExists(final_dir).IsNotFound());
    ASSERT_OK(Env::Default()->FileExists(staging_dir));
    const Status metadata =
        Env::Default()->FileExists(staging_dir + "/BACKUP_META");
    if (metadata_was_written) {
      ASSERT_OK(metadata);
    } else {
      ASSERT_TRUE(metadata.IsNotFound()) << metadata.ToString();
    }

    OpenedDb rejected_target;
    ASSERT_OK(OpenDatabase(root_ + "/rejected-target", &rejected_target));
    const Status restore = TableBackupEngine::Restore(
        rejected_target.db, rejected_target.handles[0],
        rejected_target.handles[1], RestoreOptions(staging_dir), nullptr);
    ASSERT_TRUE(restore.IsInvalidArgument()) << restore.ToString();
    ASSERT_OK(CheckDatabase(&rejected_target, true));
    rejected_target.Close();

    OpenedDb source;
    ASSERT_OK(OpenDatabase(root_ + "/source", &source));
    ASSERT_OK(CheckDatabase(&source, false, true));
    TableBackupResult retry;
    ASSERT_FALSE(CreateBackup(&source, root_, "interrupted", &retry).ok());
    ASSERT_OK(Env::Default()->FileExists(staging_dir));
    ASSERT_OK(CreateBackup(&source, root_, "retry-fresh-id", &retry));
    // A failed job is kept for inspection; a new ID permits forward progress.
    ASSERT_OK(Env::Default()->FileExists(staging_dir));
    RestoreAndCheck(retry.backup_dir, "all-retry-target", false);
    RestoreAndCheck(retry.backup_dir, "selected-retry-target");
  }

  void CheckPublished(const std::string& sync_point) {
    ASSERT_OK(InterruptAt("backup", sync_point));
    const std::string final_dir = root_ + "/backups/interrupted";
    ASSERT_OK(Env::Default()->FileExists(final_dir + "/BACKUP_META"));
    ASSERT_TRUE(
        Env::Default()->FileExists(final_dir + ".inprogress").IsNotFound());
    // Verify all recorded files, then independently restore only table A.
    RestoreAndCheck(final_dir, "all-target", false);
    RestoreAndCheck(final_dir, "selected-target");
    ASSERT_OK(Env::Default()->FileExists(final_dir + "/BACKUP_META"));

    OpenedDb source;
    ASSERT_OK(OpenDatabase(root_ + "/source", &source));
    TableBackupResult retry;
    const Status duplicate =
        CreateBackup(&source, root_, "interrupted", &retry);
    ASSERT_TRUE(duplicate.IsInvalidArgument()) << duplicate.ToString();
    ASSERT_OK(CreateBackup(&source, root_, "retry-fresh-id", &retry));
    RestoreAndCheck(retry.backup_dir, "retry-target");
  }

  void CheckInterruptedRestore(const std::string& sync_point,
                               bool committed_before_exit) {
    ASSERT_OK(InterruptAt("restore", sync_point));
    const std::string final_dir = root_ + "/backups/interrupted";
    OpenedDb target;
    ASSERT_OK(OpenDatabase(root_ + "/target", &target));
    // A restored CF must never appear without the other selected CF. Do a
    // whole-CF comparison, so unselected table B is also proven absent.
    ASSERT_OK(CheckDatabase(&target, !committed_before_exit));
    const Status retry = TableBackupEngine::Restore(
        target.db, target.handles[0], target.handles[1],
        RestoreOptions(final_dir), nullptr);
    if (committed_before_exit) {
      // This is intentionally not an idempotent-replay success contract.
      ASSERT_TRUE(retry.IsInvalidArgument()) << retry.ToString();
    } else {
      ASSERT_OK(retry);
    }
    ASSERT_OK(CheckDatabase(&target, false));
    target.Close();
    ASSERT_OK(OpenDatabase(root_ + "/target", &target));
    ASSERT_OK(CheckDatabase(&target, false));
    // Restoring copies/links the backup SSTs rather than consuming the backup.
    RestoreAndCheck(final_dir, "independent-retry-target");
  }

  std::string root_;
};

TEST_F(TableBackupCrashTest, ExitAfterDataSyncKeepsUnrestorableStage) {
  CheckUnpublished("TableBackup::Create:AfterDataSync", false);
}

TEST_F(TableBackupCrashTest, ExitBeforePublishKeepsUnrestorableStage) {
  CheckUnpublished("TableBackup::Create:BeforePublish", true);
}

TEST_F(TableBackupCrashTest, ExitAfterPublishRetainsSelectableBackup) {
  CheckPublished("TableBackup::Create:AfterPublish");
}

TEST_F(TableBackupCrashTest, ExitAfterRootSyncRetainsSelectableBackup) {
  CheckPublished("TableBackup::Create:AfterRootSync");
}

TEST_F(TableBackupCrashTest, ExitBeforeIngestReopensEmptyAndCanRetry) {
  CheckInterruptedRestore("TableBackup::Restore:BeforeIngest", false);
}

TEST_F(TableBackupCrashTest, ExitAfterIngestReopensBothCfsAndRejectsReplay) {
  // No returned success record is necessary to observe the completed ingest.
  CheckInterruptedRestore("TableBackup::Restore:AfterIngest", true);
}

TEST_F(TableBackupCrashTest, ExitBetweenCfPrepareJobsReopensEmptyAndCanRetry) {
  // IngestExternalFiles prepares args[1..n-1] before args[0]. Here the delta
  // files have been prepared/copied into the DB, but default has not. Neither
  // CF has entered the MANIFEST group. Uncommitted files must not become data
  // merely because the process exited before Prepare/Cleanup could finish.
  CheckInterruptedRestore("DBImpl::IngestExternalFiles:BeforeLastJobPrepare:0",
                          false);
}

TEST_F(TableBackupCrashTest,
       ExitAfterFirstCfSuperVersionRecoversBothCfsAndRejectsReplay) {
  // LogAndApply already committed both CF edits as one MANIFEST atomic group.
  // Only default's in-memory SuperVersion has been installed at this point;
  // recovery must reconstruct delta from the same committed group as well.
  // This is a process interruption after a complete MANIFEST commit, not a
  // simulation of torn MANIFEST writes, filesystem rollback, or power loss.
  CheckInterruptedRestore("DBImpl::IngestExternalFiles:InstallSVForFirstCF:0",
                          true);
}

}  // namespace ROCKSDB_NAMESPACE
#else
namespace ROCKSDB_NAMESPACE {
TEST(TableBackupCrashTest, RequiresDebugPosixBuild) {
  ROCKSDB_GTEST_SKIP("process interruption tests require a Debug POSIX build");
}
}  // namespace ROCKSDB_NAMESPACE
#endif

int main(int argc, char** argv) {
#if !defined(OS_WIN) && !defined(NDEBUG)
  if (argc == 5 && std::string(argv[1]) == ROCKSDB_NAMESPACE::kChildArgument) {
    return ROCKSDB_NAMESPACE::RunChild(argv[2], argv[3], argv[4]);
  }
  char* resolved = realpath(argv[0], nullptr);
  if (resolved == nullptr) {
    std::fprintf(stderr, "cannot resolve crash test executable: %s\n",
                 std::strerror(errno));
    return 1;
  }
  ROCKSDB_NAMESPACE::executable_path = resolved;
  std::free(resolved);
#endif
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
