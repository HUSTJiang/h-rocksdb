// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).

#pragma once

#include <memory>
#include <mutex>
#include <string>
#include <utility>

#include "rocksdb/file_system.h"

namespace ROCKSDB_NAMESPACE {
namespace table_backup_test {

enum class BackupIoFault {
  kNone,
  kSstAppendNoSpace,
  kMetadataAppend,
  kMetadataSync,
  kDataDirectorySync,
  kMetadataDirectorySync,
  kMetadataRename,
  kPublishRename,
  kRootDirectorySync,
};

// Errors originate at actual filesystem calls, not at engine status hooks.
// Only the exact armed backup's paths are affected; source DB/WAL/CSNLog I/O
// and other backups always pass through. Arm/Disarm may run beside DB workers.
class BackupFaultFileSystem final : public FileSystemWrapper {
 public:
  explicit BackupFaultFileSystem(const std::shared_ptr<FileSystem>& target)
      : FileSystemWrapper(target) {}

  const char* Name() const override { return "BackupFaultFileSystem"; }

  void Arm(BackupIoFault fault, const std::string& root,
           const std::string& id) {
    std::lock_guard<std::mutex> lock(mu_);
    fault_ = fault;
    root_ = root;
    final_ = root + "/" + id;
    staging_ = final_ + ".inprogress";
    staging_syncs_ = 0;
    hits_ = 0;
  }

  void Disarm() {
    std::lock_guard<std::mutex> lock(mu_);
    fault_ = BackupIoFault::kNone;
  }

  unsigned hits() const {
    std::lock_guard<std::mutex> lock(mu_);
    return hits_;
  }

  IOStatus NewWritableFile(const std::string& path, const FileOptions& options,
                           std::unique_ptr<FSWritableFile>* output,
                           IODebugContext* dbg) override {
    std::unique_ptr<FSWritableFile> file;
    IOStatus s = target()->NewWritableFile(path, options, &file, dbg);
    if (!s.ok()) return s;
    output->reset(new FaultFile(this, path, std::move(file)));
    return IOStatus::OK();
  }

  IOStatus NewDirectory(const std::string& path, const IOOptions& options,
                        std::unique_ptr<FSDirectory>* output,
                        IODebugContext* dbg) override {
    std::unique_ptr<FSDirectory> directory;
    IOStatus s = target()->NewDirectory(path, options, &directory, dbg);
    if (!s.ok()) return s;
    output->reset(new FaultDirectory(this, path, std::move(directory)));
    return IOStatus::OK();
  }

  IOStatus RenameFile(const std::string& from, const std::string& to,
                      const IOOptions& options, IODebugContext* dbg) override {
    {
      std::lock_guard<std::mutex> lock(mu_);
      if ((fault_ == BackupIoFault::kPublishRename && from == staging_ &&
           to == final_) ||
          (fault_ == BackupIoFault::kMetadataRename &&
           from == staging_ + "/BACKUP_META.tmp" &&
           to == staging_ + "/BACKUP_META")) {
        ++hits_;
        return IOStatus::IOError("injected backup rename failure", from);
      }
    }
    return target()->RenameFile(from, to, options, dbg);
  }

 private:
  IOStatus CheckFile(const std::string& path, bool sync) {
    std::lock_guard<std::mutex> lock(mu_);
    if (!sync && fault_ == BackupIoFault::kSstAppendNoSpace &&
        path.compare(0, staging_.size() + 6, staging_ + "/data/") == 0 &&
        path.size() >= 4 && path.compare(path.size() - 4, 4, ".sst") == 0) {
      ++hits_;
      return IOStatus::NoSpace("injected backup SST disk full", path);
    }
    if (path == staging_ + "/BACKUP_META.tmp" &&
        ((!sync && fault_ == BackupIoFault::kMetadataAppend) ||
         (sync && fault_ == BackupIoFault::kMetadataSync))) {
      ++hits_;
      return IOStatus::IOError("injected backup metadata I/O failure", path);
    }
    return IOStatus::OK();
  }

  IOStatus CheckDirectory(const std::string& path) {
    std::lock_guard<std::mutex> lock(mu_);
    if (path == staging_) ++staging_syncs_;
    if ((fault_ == BackupIoFault::kDataDirectorySync && path == staging_ &&
         staging_syncs_ == 1) ||
        (fault_ == BackupIoFault::kMetadataDirectorySync && path == staging_ &&
         staging_syncs_ == 2) ||
        (fault_ == BackupIoFault::kRootDirectorySync && path == root_)) {
      ++hits_;
      return IOStatus::IOError("injected backup directory sync failure", path);
    }
    return IOStatus::OK();
  }

  class FaultFile final : public FSWritableFileWrapper {
   public:
    FaultFile(BackupFaultFileSystem* fs, std::string path,
              std::unique_ptr<FSWritableFile> file)
        : FSWritableFileWrapper(file.get()),
          fs_(fs),
          path_(std::move(path)),
          file_(std::move(file)) {}

    IOStatus Append(const Slice& data, const IOOptions& options,
                    IODebugContext* dbg) override {
      IOStatus s = fs_->CheckFile(path_, false);
      return s.ok() ? target()->Append(data, options, dbg) : s;
    }
    IOStatus Append(const Slice& data, const IOOptions& options,
                    const DataVerificationInfo& info,
                    IODebugContext* dbg) override {
      IOStatus s = fs_->CheckFile(path_, false);
      return s.ok() ? target()->Append(data, options, info, dbg) : s;
    }
    IOStatus Sync(const IOOptions& options, IODebugContext* dbg) override {
      IOStatus s = fs_->CheckFile(path_, true);
      return s.ok() ? target()->Sync(options, dbg) : s;
    }
    IOStatus Fsync(const IOOptions& options, IODebugContext* dbg) override {
      IOStatus s = fs_->CheckFile(path_, true);
      return s.ok() ? target()->Fsync(options, dbg) : s;
    }

   private:
    BackupFaultFileSystem* fs_;
    std::string path_;
    std::unique_ptr<FSWritableFile> file_;
  };

  class FaultDirectory final : public FSDirectoryWrapper {
   public:
    FaultDirectory(BackupFaultFileSystem* fs, std::string path,
                   std::unique_ptr<FSDirectory> directory)
        : FSDirectoryWrapper(std::move(directory)),
          fs_(fs),
          path_(std::move(path)) {}
    IOStatus Fsync(const IOOptions& options, IODebugContext* dbg) override {
      IOStatus s = fs_->CheckDirectory(path_);
      return s.ok() ? FSDirectoryWrapper::Fsync(options, dbg) : s;
    }

   private:
    BackupFaultFileSystem* fs_;
    std::string path_;
  };

  mutable std::mutex mu_;
  BackupIoFault fault_ = BackupIoFault::kNone;
  std::string root_, final_, staging_;
  unsigned staging_syncs_ = 0;
  unsigned hits_ = 0;
};

}  // namespace table_backup_test
}  // namespace ROCKSDB_NAMESPACE
