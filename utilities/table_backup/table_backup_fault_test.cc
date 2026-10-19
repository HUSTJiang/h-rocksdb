// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).

#include <map>
#include <memory>
#include <string>
#include <vector>

#include "file/file_util.h"
#include "port/stack_trace.h"
#include "rocksdb/db.h"
#include "rocksdb/utilities/table_backup.h"
#include "test_util/testharness.h"
#include "test_util/testutil.h"
#include "utilities/table_backup/table_backup_test_util.h"

namespace ROCKSDB_NAMESPACE {
namespace {

using table_backup_test::BackupFaultFileSystem;
using table_backup_test::BackupIoFault;

std::string TestKey(uint32_t table_id) {
  std::string key(16, '\0');
  key[3] = 1;
  key[7] = static_cast<char>(table_id);
  key[15] = 1;
  return key;
}

class TableBackupFaultTest : public testing::TestWithParam<BackupIoFault> {
 public:
  TableBackupFaultTest()
      : fs_(std::make_shared<BackupFaultFileSystem>(
            Env::Default()->GetFileSystem())),
        env_(NewCompositeEnv(fs_)) {
    root_ = test::PerThreadDBPath(env_.get(), "table_backup_fault_test");
    DestroyDir(env_.get(), root_).PermitUncheckedError();
    EXPECT_OK(env_->CreateDirIfMissing(root_));
    options_.env = env_.get();
    options_.create_if_missing = true;
    options_.delta_options.enable_gdct = false;
    EXPECT_OK(DB::Open(options_, root_ + "/source", &source_));
    EXPECT_OK(source_->Put(WriteOptions(), TestKey(11), "before"));
    EXPECT_OK(source_->Put(WriteOptions(), TestKey(22), "unselected"));
  }

  ~TableBackupFaultTest() override {
    fs_->Disarm();
    delete target_;
    delete source_;
    DestroyDir(env_.get(), root_).PermitUncheckedError();
  }

 protected:
  Status Backup(const std::string& id, TableBackupResult* result) {
    std::unique_ptr<TableBackupReadView> view;
    Status s = NewDBSnapshotTableBackupReadView(source_, ReadOptions(), &view);
    if (!s.ok()) return s;
    TableBackupOptions options;
    options.backup_root = root_ + "/backups";
    options.backup_id = id;
    return TableBackupEngine::CreateForDefaultTargets(
        source_, source_->DefaultColumnFamily(), view.get(),
        {{TableBackupColumnFamily::kDefault, {1, 11}, "test-schema"}}, options,
        result);
  }

  Status Restore(const std::string& backup_path,
                 TableRestoreResult* result = nullptr) {
    TableRestoreOptions options;
    options.backup_dir = backup_path;
    return TableBackupEngine::Restore(target_, target_->DefaultColumnFamily(),
                                      options, result);
  }

  Status CaptureTree(const std::string& path,
                     std::map<std::string, std::string>* contents) {
    std::vector<std::string> children;
    Status s = env_->GetChildren(path, &children);
    if (!s.ok()) return s;
    (*contents)[path + "/"] = "";
    for (const auto& child : children) {
      if (child == "." || child == "..") continue;
      const std::string child_path = path + "/" + child;
      bool directory = false;
      s = env_->IsDirectory(child_path, &directory);
      if (!s.ok()) return s;
      if (directory) {
        s = CaptureTree(child_path, contents);
      } else {
        s = ReadFileToString(env_.get(), child_path, &(*contents)[child_path]);
      }
      if (!s.ok()) return s;
    }
    return Status::OK();
  }

  void ExpectRestoredValue(const std::string& expected) {
    std::string value;
    ASSERT_OK(target_->Get(ReadOptions(), TestKey(11), &value));
    EXPECT_EQ(expected, value);
    EXPECT_TRUE(target_->Get(ReadOptions(), TestKey(22), &value).IsNotFound());
    std::unique_ptr<Iterator> iterator(target_->NewIterator(ReadOptions()));
    iterator->SeekToFirst();
    ASSERT_TRUE(iterator->Valid());
    EXPECT_EQ(TestKey(11), iterator->key().ToString());
    iterator->Next();
    EXPECT_FALSE(iterator->Valid());
    ASSERT_OK(iterator->status());
  }

  std::shared_ptr<BackupFaultFileSystem> fs_;
  std::unique_ptr<Env> env_;
  std::string root_;
  Options options_;
  DB* source_ = nullptr;
  DB* target_ = nullptr;
};

TEST_P(TableBackupFaultTest, FailureIsNotSuccessAndNewIdCanRetry) {
  const std::string backups = root_ + "/backups";
  const std::string final = backups + "/failed";
  const std::string staging = final + ".inprogress";
  fs_->Arm(GetParam(), backups, "failed");
  TableBackupResult result;
  Status failure = Backup("failed", &result);
  EXPECT_TRUE(failure.IsIOError()) << failure.ToString();
  if (GetParam() == BackupIoFault::kSstAppendNoSpace) {
    EXPECT_TRUE(failure.IsNoSpace()) << failure.ToString();
  }
  EXPECT_EQ(fs_->hits(), 1U);
  EXPECT_TRUE(result.backup_dir.empty());
  EXPECT_TRUE(result.files.empty());
  EXPECT_EQ(result.entry_count, 0U);

  // Leave the backup fault armed while exercising the source: a backup-disk
  // error must not turn into a simulated source WAL/SST failure.
  std::string value;
  ASSERT_OK(source_->Get(ReadOptions(), TestKey(11), &value));
  EXPECT_EQ(value, "before");
  ASSERT_OK(source_->Put(WriteOptions(), TestKey(11), "after"));
  ASSERT_OK(source_->Flush(FlushOptions()));
  ASSERT_OK(source_->Get(ReadOptions(), TestKey(11), &value));
  EXPECT_EQ(value, "after");
  ASSERT_OK(source_->Get(ReadOptions(), TestKey(22), &value));
  EXPECT_EQ(value, "unselected");
  EXPECT_EQ(fs_->hits(), 1U);
  fs_->Disarm();

  ASSERT_OK(DB::Open(options_, root_ + "/target", &target_));
  const bool published = GetParam() == BackupIoFault::kRootDirectorySync;
  if (published) {
    // Rename already happened. The call failed its durability contract, but
    // the visible directory can be verified/restored in this running process.
    // This is NOT evidence that it survives a machine/power failure.
    ASSERT_OK(env_->FileExists(final));
    EXPECT_TRUE(env_->FileExists(staging).IsNotFound());
    ASSERT_OK(Restore(final));
    ExpectRestoredValue("before");
  } else {
    ASSERT_OK(env_->FileExists(staging));
    EXPECT_TRUE(env_->FileExists(final).IsNotFound());
    Status restore = Restore(staging);
    EXPECT_TRUE(restore.IsInvalidArgument()) << restore.ToString();
    std::unique_ptr<Iterator> iterator(target_->NewIterator(ReadOptions()));
    iterator->SeekToFirst();
    EXPECT_FALSE(iterator->Valid());
    ASSERT_OK(iterator->status());
  }

  const std::string artifact = published ? final : staging;
  std::map<std::string, std::string> before, after;
  ASSERT_OK(CaptureTree(artifact, &before));
  EXPECT_TRUE(Backup("failed", &result).IsInvalidArgument());
  ASSERT_OK(CaptureTree(artifact, &after));
  EXPECT_EQ(before, after);  // No overwrite, cleanup, or hidden retry.

  ASSERT_OK(Backup("retry-new-id", &result));
  EXPECT_EQ(result.entry_count, 1U);
  delete target_;
  target_ = nullptr;
  ASSERT_OK(DB::Open(options_, root_ + "/retry-target", &target_));
  ASSERT_OK(Restore(result.backup_dir));
  ExpectRestoredValue("after");
  delete target_;
  target_ = nullptr;
  ASSERT_OK(DB::Open(options_, root_ + "/retry-target", &target_));
  ExpectRestoredValue("after");
}

INSTANTIATE_TEST_CASE_P(IoBoundaries, TableBackupFaultTest,
                        testing::Values(BackupIoFault::kSstAppendNoSpace,
                                        BackupIoFault::kMetadataAppend,
                                        BackupIoFault::kMetadataSync,
                                        BackupIoFault::kDataDirectorySync,
                                        BackupIoFault::kMetadataDirectorySync,
                                        BackupIoFault::kMetadataRename,
                                        BackupIoFault::kPublishRename,
                                        BackupIoFault::kRootDirectorySync));

}  // namespace
}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
