// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
#include "rocksdb/utilities/tiered_sst_file_system.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <ctime>
#include <deque>
#include <filesystem>
#include <functional>
#include <future>
#include <map>
#include <random>
#include <set>
#include <thread>
#include <tuple>
#include <vector>

#ifndef OS_WIN
#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>
#endif

#include "db/db_impl/db_impl.h"
#include "db/memtable.h"
#include "db/write_batch_internal.h"
#include "env/env_chroot.h"
#include "file/filename.h"
#include "rocksdb/convenience.h"
#include "rocksdb/db.h"
#include "rocksdb/experimental.h"
#include "rocksdb/gaussdb/all_versions_iterator.h"
#include "rocksdb/sst_file_writer.h"
#include "rocksdb/statistics.h"
#include "rocksdb/utilities/checkpoint.h"
#include "rocksdb/utilities/delta_cu_memtable.h"
#include "rocksdb/utilities/transaction_db.h"
#include "table/block_based/delta_cu_consume.h"
#include "test_util/kvpack_point_comparator.h"
#include "test_util/sync_point.h"
#include "test_util/testharness.h"
#include "test_util/testutil.h"
#include "util/coding.h"
#include "util/scope_guard.h"
#include "utilities/merge_operators.h"
#include "utilities/transactions/gaussdb/gaussdb_txn.h"
#include "utilities/transactions/gaussdb/gaussdb_txn_snapshot_checker.h"
#include "utilities/transactions/gaussdb/lsn_csn_log.h"
#include "utilities/transactions/gaussdb/xid_oldest_lsn_mapping.h"
#include "utilities/transactions/gaussdb/xlog/wal_applyer.h"

namespace ROCKSDB_NAMESPACE {
#ifndef OS_WIN
namespace {
bool IsTable(const std::string& f) {
  return f.size() >= 4 && f.compare(f.size() - 4, 4, ".sst") == 0;
}

// The baseline path remapper does not override ReopenWritableFile. Supply
// that missing mapping in this test backend, otherwise ingestion attempts
// to open /db/... on the host instead of in its isolated test directory.
class TestNamespace : public ChrootFileSystem {
 public:
  TestNamespace(const std::shared_ptr<FileSystem>& fs, const std::string& root)
      : ChrootFileSystem(fs, root) {}
  IOStatus ReopenWritableFile(const std::string& f, const FileOptions& opts,
                              std::unique_ptr<FSWritableFile>* out,
                              IODebugContext* dbg) override {
    auto mapped = EncodePath(f);
    return mapped.first.ok()
               ? target()->ReopenWritableFile(mapped.second, opts, out, dbg)
               : mapped.first;
  }
};

class TestBackend : public FileSystemWrapper {
 public:
  explicit TestBackend(const std::shared_ptr<FileSystem>& fs)
      : FileSystemWrapper(fs) {}
  const char* Name() const override { return "Stage4LocalTestBackend"; }
  std::shared_ptr<FileSystem> backend() const { return target_; }
  class ControlledDirectory : public FSDirectoryWrapper {
   public:
    ControlledDirectory(std::unique_ptr<FSDirectory>&& dir,
                        std::atomic<bool>* fail_next_sync,
                        std::atomic<unsigned>* failures,
                        std::atomic<unsigned>* attempts)
        : FSDirectoryWrapper(std::move(dir)),
          fail_next_sync_(fail_next_sync),
          failures_(failures),
          attempts_(attempts) {}
    IOStatus Fsync(const IOOptions& options, IODebugContext* dbg) override {
      if (FailNextSync()) {
        return IOStatus::IOError("injected state directory fsync failure");
      }
      return FSDirectoryWrapper::Fsync(options, dbg);
    }
    IOStatus FsyncWithDirOptions(
        const IOOptions& options, IODebugContext* dbg,
        const DirFsyncOptions& dir_fsync_options) override {
      if (FailNextSync()) {
        return IOStatus::IOError("injected state directory fsync failure");
      }
      return FSDirectoryWrapper::FsyncWithDirOptions(options, dbg,
                                                     dir_fsync_options);
    }

   private:
    bool FailNextSync() {
      ++*attempts_;
      bool expected = true;
      if (!fail_next_sync_->compare_exchange_strong(expected, false)) {
        return false;
      }
      ++*failures_;
      return true;
    }
    std::atomic<bool>* fail_next_sync_;
    std::atomic<unsigned>* failures_;
    std::atomic<unsigned>* attempts_;
  };
  class ControlledWriter : public FSWritableFileOwnerWrapper {
   public:
    ControlledWriter(std::unique_ptr<FSWritableFile>&& f, TestBackend* owner,
                     bool journal, bool data, bool delta = false)
        : FSWritableFileOwnerWrapper(std::move(f)),
          owner_(owner),
          journal_(journal),
          data_(data),
          delta_(delta) {}
    using FSWritableFileOwnerWrapper::Append;
    IOStatus Append(const Slice& bytes, const IOOptions& io,
                    IODebugContext* context) override {
      if (journal_ && owner_->fail_publish)
        return IOStatus::IOError("injected placement publication failure");
      if (data_ && owner_->fail_append) {
        const Slice partial(bytes.data(), std::min<size_t>(3, bytes.size()));
        auto s = target()->Append(partial, io, context);
        return s.ok() ? IOStatus::IOError("injected partial write") : s;
      }
      if (data_) owner_->payload_bytes.fetch_add(bytes.size());
      if (delta_) owner_->delta_payload_bytes.fetch_add(bytes.size());
      return target()->Append(bytes, io, context);
    }
    IOStatus Close(const IOOptions& io, IODebugContext* dbg) override {
      auto s = target()->Close(io, dbg);
      if (data_ && owner_->on_payload_close) owner_->on_payload_close();
      if (s.ok() && data_ && owner_->fail_close)
        return IOStatus::IOError("injected close acknowledgement failure");
      return s;
    }
    IOStatus Sync(const IOOptions& io, IODebugContext* dbg) override {
      auto s = target()->Sync(io, dbg);
      if (s.ok() && journal_ && owner_->fail_next_journal_sync.exchange(false))
        return IOStatus::IOError(
            "injected journal sync acknowledgement failure");
      return s;
    }

   private:
    TestBackend* owner_;
    bool journal_, data_, delta_;
  };
  IOStatus NewWritableFile(const std::string& f, const FileOptions& opts,
                           std::unique_ptr<FSWritableFile>* out,
                           IODebugContext* dbg) override {
    const bool journal = f.find(".sst-placement") != std::string::npos;
    if (fail_marker && journal)
      return IOStatus::IOError("injected journal creation error");
    const bool data = f.find(".sst") != std::string::npos && !journal;
    if (data) ++writes;
    auto s = target()->NewWritableFile(f, opts, out, dbg);
    if (s.ok())
      out->reset(
          new ControlledWriter(std::move(*out), this, journal, data,
                               data && f.find("/delta/") != std::string::npos));
    return s;
  }
  IOStatus ReopenWritableFile(const std::string& f, const FileOptions& opts,
                              std::unique_ptr<FSWritableFile>* out,
                              IODebugContext* dbg) override {
    auto s = target()->ReopenWritableFile(f, opts, out, dbg);
    if (s.ok())
      out->reset(new ControlledWriter(
          std::move(*out), this, f.find(".sst-placement") != std::string::npos,
          false));
    return s;
  }
  IOStatus NewDirectory(const std::string& name, const IOOptions& opts,
                        std::unique_ptr<FSDirectory>* out,
                        IODebugContext* dbg) override {
    auto s = target()->NewDirectory(name, opts, out, dbg);
    if (name.find("two_phase") != std::string::npos) {
      ++state_directory_opens;
    }
    if (s.ok() && name.find("two_phase") != std::string::npos) {
      out->reset(new ControlledDirectory(
          std::move(*out), &fail_next_state_directory_sync,
          &state_directory_sync_failures, &state_directory_sync_attempts));
    }
    return s;
  }
  IOStatus NewSequentialFile(const std::string& f, const FileOptions& opts,
                             std::unique_ptr<FSSequentialFile>* out,
                             IODebugContext* dbg) override {
    if (f.find(".sst") != std::string::npos &&
        f.find(".sst-placement") == std::string::npos)
      ++sequential_reads;
    return target()->NewSequentialFile(f, opts, out, dbg);
  }
  IOStatus GetFileSize(const std::string& f, const IOOptions& io,
                       uint64_t* size, IODebugContext* dbg) override {
    ++size_queries;
    return target()->GetFileSize(f, io, size, dbg);
  }
  IOStatus GetChildren(const std::string& f, const IOOptions& io,
                       std::vector<std::string>* out,
                       IODebugContext* dbg) override {
    ++list_queries;
    return target()->GetChildren(f, io, out, dbg);
  }
  IOStatus DeleteFile(const std::string& f, const IOOptions& opts,
                      IODebugContext* dbg) override {
    if (IsTable(f) && on_before_payload_delete) on_before_payload_delete();
    if (fail_delete) return IOStatus::IOError("injected source delete failure");
    if (IsTable(f)) ++deletes;
    auto s = target()->DeleteFile(f, opts, dbg);
    if (delete_local_copy && IsTable(f)) {
      auto cleanup = delete_local_copy->DeleteFile(f, opts, dbg);
      cleanup.PermitUncheckedError();
    }
    if (on_payload_delete) on_payload_delete();
    return s;
  }
  IOStatus NewRandomAccessFile(const std::string& f, const FileOptions& opts,
                               std::unique_ptr<FSRandomAccessFile>* out,
                               IODebugContext* dbg) override {
    if (f.find(".sst") != std::string::npos) ++reads;
    if (IsTable(f) && on_sst_read) on_sst_read();
    if (fail_read && IsTable(f))
      return IOStatus::IOError("injected read error");
    return target()->NewRandomAccessFile(f, opts, out, dbg);
  }
  IOStatus FileExists(const std::string& f, const IOOptions& opts,
                      IODebugContext* dbg) override {
    ++exists_queries;
    if (fail_marker_lookup) {
      return IOStatus::IOError("injected location lookup error");
    }
    return target()->FileExists(f, opts, dbg);
  }
  std::atomic<unsigned> writes{0}, reads{0}, deletes{0}, sequential_reads{0};
  std::atomic<uint64_t> payload_bytes{0}, delta_payload_bytes{0};
  std::atomic<unsigned> exists_queries{0}, size_queries{0}, list_queries{0};
  std::atomic<unsigned> state_directory_opens{0};
  std::atomic<bool> fail_next_state_directory_sync{false};
  std::atomic<bool> fail_next_journal_sync{false};
  std::atomic<unsigned> state_directory_sync_failures{0},
      state_directory_sync_attempts{0};
  bool fail_marker = false, fail_read = false, fail_marker_lookup = false;
  bool fail_append = false, fail_publish = false, fail_close = false,
       fail_delete = false;
  std::shared_ptr<FileSystem> delete_local_copy;
  std::function<void()> on_sst_read, on_payload_close, on_payload_delete,
      on_before_payload_delete;
};
}  // namespace

class TieredSstTest : public testing::Test {
 protected:
  void SetUp() override {
    SetUpAtRoot(test::PerThreadDBPath("stage4_tiered_sst"));
  }
  // The process-crash harness supplies a stable, private namespace so a new
  // exec can reopen it. Normal gtests retain their per-thread fixture path.
  void SetUpAtRoot(const std::string& root) {
    root_ = root;
    ASSERT_OK(Env::Default()->CreateDirIfMissing(root_));
    ASSERT_OK(Env::Default()->CreateDirIfMissing(root_ + "/local"));
    ASSERT_OK(Env::Default()->CreateDirIfMissing(root_ + "/remote"));
    auto local = std::make_shared<TestNamespace>(FileSystem::Default(),
                                                 root_ + "/local");
    auto remote = std::make_shared<TestNamespace>(FileSystem::Default(),
                                                  root_ + "/remote");
    ASSERT_OK(local->PrepareOptions(ConfigOptions()));
    ASSERT_OK(remote->PrepareOptions(ConfigOptions()));
    local_ = std::make_shared<TestBackend>(local);
    remote_ = std::make_shared<TestBackend>(remote);
    fs_ = NewTieredSstFileSystem(remote_, local_);
    ASSERT_OK(fs_->CreateDirIfMissing("/db", IOOptions(), nullptr));
    ASSERT_OK(fs_->CreateDirIfMissing("/db/delta", IOOptions(), nullptr));
    remote_env_ = NewCompositeEnv(remote_);
    options_.env = remote_env_.get();

    options_.enable_sst_tiering = true;
    options_.sst_local_file_system = local_;
    options_.create_if_missing = true;
    options_.compression = kNoCompression;
    options_.disable_auto_compactions = true;
    options_.write_buffer_size = 1 << 20;
    options_.target_file_size_base = 1 << 20;
  }
  void TearDown() override {
    local_->fail_marker = local_->fail_read = local_->fail_marker_lookup =
        false;
    local_->fail_append = local_->fail_publish = false;
    remote_->fail_marker = remote_->fail_read = remote_->fail_marker_lookup =
        false;
    remote_->fail_append = remote_->fail_publish = false;
    remote_->on_sst_read = remote_->on_payload_close = nullptr;
    remote_->on_payload_delete = local_->on_payload_delete = nullptr;
    remote_->on_before_payload_delete = local_->on_before_payload_delete =
        nullptr;
    remote_->fail_delete = local_->fail_delete = false;
    remote_->fail_close = local_->fail_close = false;
    remote_->delete_local_copy.reset();
    CloseBudgetDb();
    // Only directories created by this fixture; never use a remote backend.
    auto env = NewCompositeEnv(fs_);
    Options cleanup;
    cleanup.env = env.get();
    EXPECT_OK(DestroyDB("/checkpoint", cleanup));
    EXPECT_OK(DestroyDB("/db", cleanup));
    std::vector<std::string> children;
    for (const auto& d : {"/db/delta", "/db", "/checkpoint"}) {
      if (fs_->GetChildren(d, IOOptions(), &children, nullptr).ok()) {
        for (const auto& f : children) {
          auto s =
              fs_->DeleteFile(std::string(d) + "/" + f, IOOptions(), nullptr);
          s.PermitUncheckedError();
        }
        auto s = fs_->DeleteDir(d, IOOptions(), nullptr);
        s.PermitUncheckedError();
      }
    }
    std::error_code ec;
    std::filesystem::remove_all(root_, ec);
    EXPECT_FALSE(ec) << ec.message();
  }
  void Open() {
    DB* raw = nullptr;
    ASSERT_OK(DB::Open(options_, "/db", &raw));
    db_.reset(raw);
  }
  void ColdReloadRoutes(
      const std::string& db_dir = "",
      const std::vector<std::string>& sst_paths = {}) {
    fs_.reset();
    local_ = std::make_shared<TestBackend>(local_->backend());
    remote_ = std::make_shared<TestBackend>(remote_->backend());
    remote_env_ = NewCompositeEnv(remote_);
    options_.env = remote_env_.get();
    options_.sst_local_file_system = local_;
    fs_ = NewTieredSstFileSystem(remote_, local_, db_dir, db_dir);
    ASSERT_OK(fs_->CreateDirIfMissing("/db", IOOptions(), nullptr));
    ASSERT_OK(fs_->CreateDirIfMissing("/db/delta", IOOptions(), nullptr));
    if (!sst_paths.empty()) {
      ASSERT_OK(fs_->RegisterDbPaths(sst_paths));
    }
  }
  void CloseBudgetDb() {
    for (auto* handle : budget_handles_) delete handle;
    budget_handles_.clear();
    budget_cf_ = nullptr;
    db_.reset();
  }
  void OpenBudgetDb() {
    CloseBudgetDb();
    options_.create_missing_column_families = true;
    const std::vector<ColumnFamilyDescriptor> cfs{
        {kDefaultColumnFamilyName, ColumnFamilyOptions(options_)},
        {"index", ColumnFamilyOptions(options_)}};
    DB* raw = nullptr;
    ASSERT_OK(DB::Open(options_, "/db", cfs, &budget_handles_, &raw));
    db_.reset(raw);
    budget_cf_ = budget_handles_[1];
  }
  void PutFileOn(FileSystem* fs, const std::string& name,
                 SstFilePlacement placement, const std::string& value) {
    FileOptions opts;
    opts.sst_file_placement = placement;
    std::unique_ptr<FSWritableFile> file;
    ASSERT_OK(fs->NewWritableFile(name, opts, &file, nullptr));
    ASSERT_OK(file->Append(value, IOOptions(), nullptr));
    ASSERT_OK(file->Sync(IOOptions(), nullptr));
    ASSERT_OK(file->Close(IOOptions(), nullptr));
    ASSERT_OK(RegisterSstFilePlacement(fs, name, placement, value.size()));
  }
  void PutFile(const std::string& name, SstFilePlacement placement,
               const std::string& value) {
    PutFileOn(fs_.get(), name, placement, value);
  }
  std::string ReadFile(const std::string& name) {
    std::unique_ptr<FSRandomAccessFile> file;
    auto s = fs_->NewRandomAccessFile(name, FileOptions(), &file, nullptr);
    EXPECT_OK(s);
    if (!s.ok()) return "";
    char buf[128];
    Slice data;
    EXPECT_OK(file->Read(0, sizeof(buf), IOOptions(), &data, buf, nullptr));
    return data.ToString();
  }
  std::vector<LiveFileMetaData> Files() {
    std::vector<LiveFileMetaData> files;
    db_->GetLiveFilesMetaData(&files);
    return files;
  }
  void Verify() {
    for (int i = 0; i < 200; ++i) {
      std::string value;
      ASSERT_OK(db_->Get(ReadOptions(), "k" + std::to_string(i), &value));
      ASSERT_EQ(value, "v" + std::to_string(i));
    }
    std::unique_ptr<Iterator> it(db_->NewIterator(ReadOptions()));
    unsigned n = 0;
    for (it->SeekToFirst(); it->Valid(); it->Next()) ++n;
    ASSERT_OK(it->status());
    ASSERT_EQ(n, 200U);
  }
  std::string root_;
  std::shared_ptr<TestBackend> local_, remote_;
  std::shared_ptr<FileSystem> fs_;
  std::unique_ptr<Env> remote_env_;
  Options options_;
  std::unique_ptr<DB> db_;
  std::vector<ColumnFamilyHandle*> budget_handles_;
  ColumnFamilyHandle* budget_cf_ = nullptr;
};

TEST_F(TieredSstTest, ExplicitFilesReadWithoutLocationParameterAndReopen) {
  PutFile("/db/delta/000101.sst", SstFilePlacement::kLocal, "local-data");
  PutFile("/db/delta/000102.sst", SstFilePlacement::kRemote, "remote-data");
  EXPECT_OK(local_->FileExists("/db/delta/000101.sst", IOOptions(), nullptr));
  EXPECT_TRUE(remote_->FileExists("/db/delta/000101.sst", IOOptions(), nullptr)
                  .IsNotFound());
  EXPECT_OK(remote_->FileExists("/db/delta/000102.sst", IOOptions(), nullptr));
  EXPECT_TRUE(local_->FileExists("/db/delta/000102.sst", IOOptions(), nullptr)
                  .IsNotFound());
  EXPECT_EQ(ReadFile("/db/delta/000101.sst"), "local-data");
  EXPECT_EQ(ReadFile("/db/delta/000102.sst"), "remote-data");
  fs_ = NewTieredSstFileSystem(remote_, local_);
  EXPECT_EQ(ReadFile("/db/delta/000101.sst"), "local-data");
  EXPECT_EQ(ReadFile("/db/delta/000102.sst"), "remote-data");
  std::unique_ptr<FSSequentialFile> seq;
  ASSERT_OK(fs_->NewSequentialFile("/db/delta/000101.sst", FileOptions(), &seq,
                                   nullptr));
  char buf[32];
  Slice value;
  ASSERT_OK(seq->Read(sizeof(buf), IOOptions(), &value, buf, nullptr));
  ASSERT_EQ(value, "local-data");
}

TEST_F(TieredSstTest, FileOptionsDefaultPlacementUsesOriginalBackend) {
  ASSERT_TRUE(ColumnFamilyOptions().sst_local_storage);
  PutFile("/db/delta/000101.sst", SstFilePlacement::kDefault, "default-obs");
  ASSERT_EQ(remote_->writes, 1U);
  ASSERT_EQ(local_->writes, 0U);
  ASSERT_TRUE(
      local_->FileExists("/db/delta/000101.sst.local", IOOptions(), nullptr)
          .IsNotFound());
  ASSERT_EQ(ReadFile("/db/delta/000101.sst"), "default-obs");
}

TEST_F(TieredSstTest,
       PushPublishesRemoteKeepsOldLocalReadersAndSurvivesReopen) {
  const std::string f = "/db/delta/000101.sst";
  PutFile(f, SstFilePlacement::kLocal, "same-immutable-bytes");
  auto other = NewTieredSstFileSystem(remote_, local_);
  std::unique_ptr<FSRandomAccessFile> old;
  ASSERT_OK(other->NewRandomAccessFile(f, FileOptions(), &old, nullptr));
  SstTransferResult result;
  ASSERT_OK(PushSstFileToRemote(fs_.get(), f, &result));
  ASSERT_EQ(result.active_placement, SstFilePlacement::kRemote);
  ASSERT_EQ(result.bytes_copied, 20U);
  ASSERT_TRUE(result.local_copy_retained);
  ASSERT_OK(local_->FileExists(f, IOOptions(), nullptr));
  ASSERT_OK(remote_->FileExists(f, IOOptions(), nullptr));
  ASSERT_TRUE(
      local_->FileExists(f + ".local", IOOptions(), nullptr).IsNotFound());
  char scratch[64];
  Slice value;
  ASSERT_OK(
      old->Read(0, sizeof(scratch), IOOptions(), &value, scratch, nullptr));
  ASSERT_EQ(value, "same-immutable-bytes");
  const auto local_reads = local_->reads.load();
  fs_ = other;
  ASSERT_EQ(ReadFile(f), "same-immutable-bytes");
  ASSERT_EQ(local_->reads, local_reads);
  fs_ = NewTieredSstFileSystem(remote_, local_);
  ASSERT_EQ(ReadFile(f), "same-immutable-bytes");
  const auto writes = remote_->writes.load();
  ASSERT_OK(PushSstFileToRemote(fs_.get(), f, &result));
  ASSERT_EQ(result.bytes_copied, 0U);
  ASSERT_EQ(remote_->writes, writes);
  old.reset();
  ASSERT_OK(fs_->DeleteFile(f, IOOptions(), nullptr));
  ASSERT_TRUE(local_->FileExists(f, IOOptions(), nullptr).IsNotFound());
  ASSERT_TRUE(
      local_->FileExists(f + ".local-copy", IOOptions(), nullptr).IsNotFound());
}

TEST_F(TieredSstTest, FailedUploadNeverCallsObsDeleteAndCanRetryAfterReopen) {
  const std::string f = "/db/delta/000101.sst";
  std::string payload(700000, 'x');
  payload[262143] = '\0';
  payload[524288] = 'z';
  PutFile(f, SstFilePlacement::kLocal, payload);
  remote_->delete_local_copy = local_;  // Match the supplied OBS DeleteFile.
  remote_->fail_append = true;
  SstTransferResult result;
  auto s = PushSstFileToRemote(fs_.get(), f, &result);
  ASSERT_TRUE(s.IsIOError());
  ASSERT_EQ(result.active_placement, SstFilePlacement::kLocal);
  ASSERT_EQ(remote_->deletes, 0U);
  ASSERT_OK(local_->FileExists(f, IOOptions(), nullptr));

  remote_->fail_append = false;
  fs_ = NewTieredSstFileSystem(remote_, local_);
  ASSERT_OK(PushSstFileToRemote(fs_.get(), f, &result));
  ASSERT_EQ(result.bytes_copied, payload.size());
  ASSERT_EQ(result.active_placement, SstFilePlacement::kRemote);
  ASSERT_EQ(remote_->deletes, 0U);
  std::unique_ptr<FSRandomAccessFile> reader;
  ASSERT_OK(fs_->NewRandomAccessFile(f, FileOptions(), &reader, nullptr));
  std::string scratch(payload.size(), '\0');
  Slice value;
  ASSERT_OK(reader->Read(0, scratch.size(), IOOptions(), &value, &scratch[0],
                         nullptr));
  ASSERT_EQ(value, Slice(payload));
}

TEST_F(TieredSstTest, CloseAndPublicationFailuresKeepLocalActive) {
  const std::string f = "/db/delta/000101.sst";
  PutFile(f, SstFilePlacement::kLocal, "verified");
  remote_->fail_close = true;
  SstTransferResult result;
  ASSERT_TRUE(PushSstFileToRemote(fs_.get(), f, &result).IsIOError());
  ASSERT_EQ(result.active_placement, SstFilePlacement::kLocal);
  ASSERT_EQ(ReadFile(f), "verified");
  remote_->fail_close = false;
  local_->fail_publish = true;
  ASSERT_TRUE(PushSstFileToRemote(fs_.get(), f, &result).IsIOError());
  ASSERT_EQ(result.active_placement, SstFilePlacement::kLocal);
  ASSERT_EQ(ReadFile(f), "verified");
  local_->fail_publish = false;
  ASSERT_OK(PushSstFileToRemote(fs_.get(), f, &result));
  ASSERT_EQ(result.bytes_copied, 0U);  // Reuse the already verified copy.
  ASSERT_EQ(ReadFile(f), "verified");
}

TEST_F(TieredSstTest, ExistingImmutableIdentityCannotBeOverwritten) {
  const std::string f = "/db/delta/000101.sst";
  PutFile(f, SstFilePlacement::kDefault, "existing-data");
  FileOptions options;
  options.sst_file_placement = SstFilePlacement::kLocal;
  std::unique_ptr<FSWritableFile> out;
  ASSERT_TRUE(
      fs_->NewWritableFile(f, options, &out, nullptr).IsInvalidArgument());
  ASSERT_EQ(ReadFile(f), "existing-data");
  ASSERT_EQ(local_->writes, 0U);
}

TEST_F(TieredSstTest,
       EveryCfCanBePinnedToOriginalBackendWithAccelerationOnOrOff) {
  ASSERT_TRUE(ColumnFamilyOptions().sst_local_storage);
  options_.sst_local_storage = false;
  for (bool accelerated : {false, true}) {
    options_.enable_delta_cf_acceleration = accelerated;
    options_.enable_index_cf_acceleration = accelerated;
    options_.enable_cudesc_cf_acceleration = accelerated;
    ASSERT_NO_FATAL_FAILURE(Open());
    std::vector<ColumnFamilyHandle*> handles{db_->DefaultColumnFamily()};
    for (const auto* name : {"delta", "index", "cudesc", "custom"}) {
      ColumnFamilyHandle* handle = nullptr;
      ASSERT_OK(db_->CreateColumnFamily(ColumnFamilyOptions(options_), name,
                                        &handle));
      handles.push_back(handle);
    }
    std::string key(28, '\0');
    key[15] = key[27] = 1;
    for (auto* handle : handles) {
      ASSERT_FALSE(db_->GetOptions(handle).sst_local_storage);
      ASSERT_OK(db_->Put(WriteOptions(), handle, key, "value"));
      ASSERT_OK(db_->Flush(FlushOptions(), handle));
    }
    std::vector<LiveFileMetaData> files;
    db_->GetLiveFilesMetaData(&files);
    ASSERT_EQ(files.size(), handles.size());
    for (const auto& file : files) {
      SstFilePlacement placement;
      ASSERT_OK(GetSstFilePlacement(db_->GetFileSystem(),
                                    file.db_path + "/" + file.relative_filename,
                                    &placement));
      ASSERT_EQ(placement, SstFilePlacement::kRemote);
    }
    ASSERT_EQ(local_->writes, 0U);
    for (size_t i = 1; i < handles.size(); ++i)
      ASSERT_OK(db_->DestroyColumnFamilyHandle(handles[i]));
    db_.reset();
    ASSERT_OK(DestroyDB("/db", options_));
  }
}

TEST_F(TieredSstTest, PhysicalFileSizeQueryDetectsExternalTruncation) {
  const std::string f = "/db/delta/000101.sst";
  for (auto kind : {SstFilePlacement::kRemote, SstFilePlacement::kLocal}) {
    PutFile(f, kind, "original-long-payload");
    auto backend = kind == SstFilePlacement::kLocal ? local_ : remote_;
    // Fault injection bypasses immutable publication, as a damaged disk does.
    std::unique_ptr<FSWritableFile> damaged;
    ASSERT_OK(backend->NewWritableFile(f, FileOptions(), &damaged, nullptr));
    ASSERT_OK(damaged->Append("bad", IOOptions(), nullptr));
    ASSERT_OK(damaged->Close(IOOptions(), nullptr));
    uint64_t physical_size = 0;
    ASSERT_OK(fs_->GetFileSize(f, IOOptions(), &physical_size, nullptr));
    ASSERT_EQ(physical_size, 3U);
    ASSERT_OK(fs_->DeleteFile(f, IOOptions(), nullptr));
  }
}

TEST_F(TieredSstTest, ColdDeletedIdentityCanBeReusedOnEitherBackend) {
  const std::string f = "/db/delta/000101.sst";
  for (auto old_kind : {SstFilePlacement::kRemote, SstFilePlacement::kLocal}) {
    for (auto new_kind :
         {SstFilePlacement::kRemote, SstFilePlacement::kLocal}) {
      ASSERT_NO_FATAL_FAILURE(PutFile(f, old_kind, "old-long-payload"));
      ASSERT_OK(fs_->DeleteFile(f, IOOptions(), nullptr));
      ASSERT_NO_FATAL_FAILURE(ColdReloadRoutes());
      ASSERT_NO_FATAL_FAILURE(PutFile(f, new_kind, "new"));
      ASSERT_NO_FATAL_FAILURE(ColdReloadRoutes());
      ASSERT_EQ(ReadFile(f), "new");
      uint64_t size = 0;
      ASSERT_OK(fs_->GetFileSize(f, IOOptions(), &size, nullptr));
      ASSERT_EQ(size, 3U);
      ASSERT_OK(fs_->DeleteFile(f, IOOptions(), nullptr));
    }
  }
}

TEST_F(TieredSstTest, DeletedIdentityCannotBeReusedWhileReaderPinsOldCopy) {
  const std::string f = "/db/delta/000101.sst";
  PutFile(f, SstFilePlacement::kRemote, "old-payload");
  std::unique_ptr<FSRandomAccessFile> reader;
  ASSERT_OK(fs_->NewRandomAccessFile(f, FileOptions(), &reader, nullptr));
  ASSERT_OK(fs_->DeleteFile(f, IOOptions(), nullptr));
  std::unique_ptr<FSWritableFile> writer;
  ASSERT_TRUE(fs_->NewWritableFile(f, FileOptions(), &writer, nullptr)
                  .IsInvalidArgument());
  char buffer[32];
  Slice got;
  ASSERT_OK(
      reader->Read(0, sizeof(buffer), IOOptions(), &got, buffer, nullptr));
  ASSERT_EQ(got.ToString(), "old-payload");
  reader.reset();
  // Wait for release cleanup without depending on background scheduling.
  SstTransferResult cleanup;
  ASSERT_OK(RetrySstTransferCleanup(fs_.get(), f, &cleanup));
  ASSERT_NO_FATAL_FAILURE(PutFile(f, SstFilePlacement::kRemote, "new"));
  ASSERT_NO_FATAL_FAILURE(ColdReloadRoutes());
  ASSERT_EQ(ReadFile(f), "new");
}

TEST_F(TieredSstTest, PosixMissingJournalDoesNotPreventDirectoryRemoval) {
  auto raw = FileSystem::Default();
  auto routed = NewTieredSstFileSystem(raw, raw);
  const auto dir = root_ + "/empty-no-journal";
  ASSERT_OK(routed->CreateDir(dir, IOOptions(), nullptr));
  ASSERT_OK(routed->DeleteDir(dir, IOOptions(), nullptr));
  ASSERT_TRUE(raw->FileExists(dir, IOOptions(), nullptr).IsNotFound());
}

TEST_F(TieredSstTest, RemotePayloadRejectsPullAndStaysReadable) {
  const std::string f = "/db/delta/000701.sst";
  PutFile(f, SstFilePlacement::kRemote, "remote-payload");
  SstTransferResult result;
  ASSERT_TRUE(PullSstFileToLocal(fs_.get(), f, &result).IsNotSupported());
  ASSERT_TRUE(StageSstFileToLocal(fs_.get(), f, &result).IsNotSupported());
  ASSERT_TRUE(local_->FileExists(f, IOOptions(), nullptr).IsNotFound());
  ASSERT_EQ(ReadFile(f), "remote-payload");
  ASSERT_NO_FATAL_FAILURE(ColdReloadRoutes());
  // A fresh owner learns the remote route from the MANIFEST registration.
  ASSERT_OK(RegisterSstFilePlacement(fs_.get(), f, SstFilePlacement::kRemote,
                                     std::strlen("remote-payload")));
  ASSERT_EQ(ReadFile(f), "remote-payload");
}

TEST_F(TieredSstTest,
       JournalSyncErrorCannotLosePushedPayloadAfterCleanupAndRecovery) {
  const std::string f = "/db/delta/000702.sst";
  PutFile(f, SstFilePlacement::kLocal, "sync-error-payload");
  local_->fail_next_journal_sync = true;
  SstTransferResult result;
  ASSERT_TRUE(PushSstFileToRemote(fs_.get(), f, &result).IsIOError());
  ASSERT_EQ(ReadFile(f), "sync-error-payload");
  ASSERT_OK(RetrySstTransferCleanup(fs_.get(), f, &result));
  ASSERT_NO_FATAL_FAILURE(ColdReloadRoutes());
  ASSERT_EQ(ReadFile(f), "sync-error-payload");
}

TEST_F(TieredSstTest, ReadsContinueLocallyUntilPushPublication) {
  const std::string f = "/db/delta/000101.sst";
  PutFile(f, SstFilePlacement::kLocal, "still-readable");
  std::promise<void> reached, release;
  auto released = release.get_future().share();
  std::atomic<bool> once{true};
  remote_->on_payload_close = [&] {
    if (once.exchange(false)) {
      reached.set_value();
      released.wait();
    }
  };
  auto push = std::async(std::launch::async,
                         [&] { return PushSstFileToRemote(fs_.get(), f); });
  auto cleanup = MakeScopeGuard([&] { release.set_value(); });
  ASSERT_EQ(reached.get_future().wait_for(std::chrono::seconds(5)),
            std::future_status::ready);
  ASSERT_EQ(ReadFile(f), "still-readable");
  cleanup.Dismiss();
  release.set_value();
  ASSERT_OK(push.get());
  ASSERT_EQ(ReadFile(f), "still-readable");
}

TEST_F(TieredSstTest, StageLocalCopyIsRejectedForRemoteSst) {
  const std::string f = "/db/delta/000101.sst";
  PutFile(f, SstFilePlacement::kDefault, "remote-only");
  SstTransferResult result;
  ASSERT_TRUE(StageSstFileToLocal(fs_.get(), f, &result).IsNotSupported());
  ASSERT_TRUE(result.staged_local_path.empty());
  ASSERT_EQ(result.active_placement, SstFilePlacement::kDefault);
  ASSERT_EQ(remote_->deletes, 0U);
  ASSERT_TRUE(local_->FileExists(f, IOOptions(), nullptr).IsNotFound());
  ASSERT_EQ(ReadFile(f), "remote-only");
}

TEST_F(TieredSstTest, TransferRejectsWrongFsAndNonSstNames) {
  ASSERT_TRUE(PushSstFileToRemote(remote_.get(), "/db/delta/000101.sst")
                  .IsNotSupported());
  ASSERT_TRUE(
      StageSstFileToLocal(nullptr, "/db/delta/000101.sst").IsNotSupported());
  ASSERT_TRUE(PushSstFileToRemote(fs_.get(), "/db/MANIFEST-000001")
                  .IsInvalidArgument());
}

TEST_F(TieredSstTest, PushThenTrashRenameRetiresLocalSource) {
  const std::string f = "/db/delta/000101.sst", trash = f + "0.trash";
  PutFile(f, SstFilePlacement::kLocal, "remote-only");
  ASSERT_OK(PushSstFileToRemote(fs_.get(), f));
  ASSERT_OK(fs_->RenameFile(f, trash, IOOptions(), nullptr));
  ASSERT_TRUE(local_->FileExists(trash, IOOptions(), nullptr).IsNotFound());
  ASSERT_OK(remote_->FileExists(trash, IOOptions(), nullptr));
  ASSERT_OK(fs_->DeleteFile(trash, IOOptions(), nullptr));
  for (const auto& name : {f, trash, trash + ".local-copy", trash + ".local-stage"}) {
    ASSERT_TRUE(local_->FileExists(name, IOOptions(), nullptr).IsNotFound());
  }
}

TEST_F(TieredSstTest, NativeDbPushesAnExistingLiveSstThroughPublicInterface) {
  options_.max_open_files = -1;
  ASSERT_NO_FATAL_FAILURE(Open());
  ASSERT_OK(db_->SetOptions({{"sst_local_storage", "true"}}));
  for (int i = 0; i < 200; ++i) {
    ASSERT_OK(db_->Put(WriteOptions(), "k" + std::to_string(i),
                       "v" + std::to_string(i)));
  }
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_NO_FATAL_FAILURE(Verify());
  const auto files = Files();
  ASSERT_EQ(files.size(), 1U);
  const auto f = files[0].db_path + "/" + files[0].relative_filename;
  SstTransferResult result;
  const auto reads_before = remote_->reads.load();
  const auto probes_before = remote_->exists_queries.load();
  const auto sizes_before = remote_->size_queries.load();
  const auto lists_before = remote_->list_queries.load();
  ASSERT_OK(TransferSstFile(db_.get(), nullptr, files[0].file_number,
                            SstFilePlacement::kRemote, &result));
  ASSERT_EQ(remote_->reads, reads_before);
  ASSERT_EQ(remote_->exists_queries, probes_before);
  ASSERT_EQ(remote_->size_queries, sizes_before);
  ASSERT_EQ(remote_->list_queries, lists_before);
  ASSERT_FALSE(result.source_cleanup_pending);
  ASSERT_TRUE(local_->FileExists(f, IOOptions(), nullptr).IsNotFound());
  ASSERT_EQ(result.active_placement, SstFilePlacement::kRemote);
  ASSERT_EQ(result.bytes_copied, files[0].size);
  uint64_t oldest_file_time = 0;
  ASSERT_OK(db_->GetCreationTimeOfOldestFile(&oldest_file_time));
  ASSERT_NO_FATAL_FAILURE(Verify());
  db_.reset();
  ASSERT_NO_FATAL_FAILURE(Open());
  ASSERT_NO_FATAL_FAILURE(Verify());
  Checkpoint* raw = nullptr;
  ASSERT_OK(Checkpoint::Create(db_.get(), &raw));
  std::unique_ptr<Checkpoint> checkpoint(raw);
  ASSERT_OK(checkpoint->CreateCheckpoint("/checkpoint"));
  checkpoint.reset();
  DB* copy = nullptr;
  ASSERT_OK(DB::Open(options_, "/checkpoint", &copy));
  std::unique_ptr<DB> saved(copy);
  std::string value;
  ASSERT_OK(saved->Get(ReadOptions(), "k103", &value));
  ASSERT_EQ(value, "v103");
}

TEST_F(TieredSstTest, ReaderOpenUsesNoStorageProbesAndNoPayloadWrapper) {
  const std::string f = "/db/delta/000101.sst";
  PutFile(f, SstFilePlacement::kLocal, "local");
  auto lp = local_->exists_queries.load(), rp = remote_->exists_queries.load();
  auto ls = local_->size_queries.load(), rs = remote_->size_queries.load();
  auto ll = local_->list_queries.load(), rl = remote_->list_queries.load();
  std::unique_ptr<FSRandomAccessFile> direct, routed;
  ASSERT_OK(local_->NewRandomAccessFile(f, FileOptions(), &direct, nullptr));
  ASSERT_OK(fs_->NewRandomAccessFile(f, FileOptions(), &routed, nullptr));
#if defined(__GXX_RTTI) || defined(_CPPRTTI)
  ASSERT_TRUE(typeid(*direct) == typeid(*routed));
#endif
  ASSERT_EQ(ReadFile(f), "local");
  std::unique_ptr<FSRandomAccessFile> missing;
  ASSERT_TRUE(fs_->NewRandomAccessFile("/db/delta/999999.sst", FileOptions(),
                                       &missing, nullptr)
                  .IsNotFound());
  ASSERT_EQ(local_->exists_queries, lp);
  ASSERT_EQ(remote_->exists_queries, rp);
  ASSERT_EQ(local_->size_queries, ls);
  ASSERT_EQ(remote_->size_queries, rs);
  ASSERT_EQ(local_->list_queries, ll);
  ASSERT_EQ(remote_->list_queries, rl);
  ASSERT_EQ(remote_->reads, 0U);
}

TEST_F(TieredSstTest, AllLocalDirectoryListingAvoidsRemoteUntilRemoteHistory) {
  const std::string dir = "/db/delta";
  const std::string local_f = dir + "/000101.sst";
  const std::string remote_f = dir + "/000102.sst";
  // A DB-open wrapper knows the DB/WAL roots and the registered CF paths.
  fs_ = NewTieredSstFileSystem(remote_, local_, "/db", "/db");
  ASSERT_OK(fs_->RegisterDbPaths({"/db", "/db/delta"}));
  PutFile(local_f, SstFilePlacement::kLocal, "local-only");

  std::vector<std::string> names;
  ASSERT_OK(fs_->GetChildren(dir, IOOptions(), &names, nullptr));
  const auto remote_lists = remote_->list_queries.load();
  names.clear();
  ASSERT_OK(fs_->GetChildren(dir, IOOptions(), &names, nullptr));
  ASSERT_EQ(remote_->list_queries, remote_lists);
  ASSERT_NE(std::find(names.begin(), names.end(), "000101.sst"), names.end());

  // The local journal alone proves this cold directory has no remote history.
  ColdReloadRoutes("/db", {"/db", "/db/delta"});
  names.clear();
  ASSERT_OK(fs_->GetChildren(dir, IOOptions(), &names, nullptr));
  ASSERT_EQ(remote_->list_queries, 0U);
  ASSERT_NE(std::find(names.begin(), names.end(), "000101.sst"), names.end());

  // Publishing any remote copy permanently marks the directory as mixed, so
  // the original backend must be listed from then on.
  PutFile(remote_f, SstFilePlacement::kLocal, "becomes-remote");
  ASSERT_OK(PushSstFileToRemote(fs_.get(), remote_f));
  names.clear();
  ASSERT_OK(fs_->GetChildren(dir, IOOptions(), &names, nullptr));
  ASSERT_EQ(remote_->list_queries, 1U);
  ASSERT_NE(std::find(names.begin(), names.end(), "000101.sst"), names.end());
  ASSERT_NE(std::find(names.begin(), names.end(), "000102.sst"), names.end());

  // A cold filesystem recovers the remote history from the local journal
  // before deciding whether the directory can take the all-local fast path.
  ColdReloadRoutes("/db", {"/db", "/db/delta"});
  names.clear();
  ASSERT_OK(fs_->GetChildren(dir, IOOptions(), &names, nullptr));
  ASSERT_EQ(remote_->list_queries, 1U);
  ASSERT_NE(std::find(names.begin(), names.end(), "000101.sst"), names.end());
  ASSERT_NE(std::find(names.begin(), names.end(), "000102.sst"), names.end());
  ASSERT_EQ(ReadFile(remote_f), "becomes-remote");
}

TEST_F(TieredSstTest, ColdRoutingRecoveryUsesJournalNotOldMemoryState) {
  const std::string local = "/db/delta/000101.sst";
  const std::string pushed = "/db/delta/000102.sst";
  const std::string journal_local = "/db/delta/000103.sst";
  PutFile(local, SstFilePlacement::kLocal, "created-local");
  PutFile(pushed, SstFilePlacement::kLocal, "pushed-remote");
  PutFile(journal_local, SstFilePlacement::kLocal, "journal-local");
  ASSERT_OK(PushSstFileToRemote(fs_.get(), pushed));
  // New backend identities force a different in-memory routing domain.
  auto cold_remote = std::make_shared<TestBackend>(remote_->backend());
  auto cold_local = std::make_shared<TestBackend>(local_->backend());
  auto cold = NewTieredSstFileSystem(cold_remote, cold_local);
  ASSERT_OK(cold->RegisterDbPaths({"/db/delta"}));
  // Historical MANIFEST additions must not override the migration journal.
  ASSERT_OK(RegisterSstFilePlacement(cold.get(), pushed,
                                     SstFilePlacement::kLocal, 13));
  ASSERT_OK(RegisterSstFilePlacement(cold.get(), journal_local,
                                     SstFilePlacement::kRemote, 12));
  auto original = fs_;
  fs_ = cold;
  ASSERT_EQ(ReadFile(local), "created-local");
  ASSERT_EQ(ReadFile(pushed), "pushed-remote");
  ASSERT_EQ(ReadFile(journal_local), "journal-local");
  fs_ = original;
}

TEST_F(TieredSstTest, RemoteMoveDeletesLocalAndIsIrreversible) {
  const std::string f = "/db/delta/000201.sst";
  PutFile(f, SstFilePlacement::kLocal, "remote-only");
  SstTransferResult result;
  ASSERT_OK(PushSstFileToRemote(fs_.get(), f, &result));
  ASSERT_EQ(result.active_placement, SstFilePlacement::kRemote);
  ASSERT_GT(result.bytes_copied, 0U);
  // The SST has exactly one durable medium after the move.
  ASSERT_TRUE(local_->FileExists(f, IOOptions(), nullptr).IsNotFound());
  ASSERT_OK(remote_->FileExists(f, IOOptions(), nullptr));

  // A fresh process resolves the journal to remote and reads the shared copy.
  auto cold_remote = std::make_shared<TestBackend>(remote_->backend());
  auto cold_local = std::make_shared<TestBackend>(local_->backend());
  auto cold = NewTieredSstFileSystem(cold_remote, cold_local);
  ASSERT_OK(cold->RegisterDbPaths({"/db/delta"}));
  SstFilePlacement placement;
  ASSERT_OK(GetSstFilePlacement(cold.get(), f, &placement));
  ASSERT_EQ(placement, SstFilePlacement::kRemote);
  auto original = fs_;
  fs_ = cold;
  ASSERT_EQ(ReadFile(f), "remote-only");
  fs_ = original;

  // Remote placement is irreversible: neither pull nor stage may recreate a
  // local durable copy.
  ASSERT_TRUE(PullSstFileToLocal(fs_.get(), f, &result).IsNotSupported());
  ASSERT_TRUE(StageSstFileToLocal(fs_.get(), f, &result).IsNotSupported());
  ASSERT_TRUE(local_->FileExists(f, IOOptions(), nullptr).IsNotFound());
  ASSERT_OK(remote_->FileExists(f, IOOptions(), nullptr));
}

TEST_F(TieredSstTest, NativeTransferDefersOnlyInFlightIterator) {
  options_.max_open_files = -1;
  options_.sst_local_storage = true;
  ASSERT_NO_FATAL_FAILURE(Open());
  for (int i = 0; i < 200; ++i)
    ASSERT_OK(db_->Put(WriteOptions(), "k" + std::to_string(i),
                       "v" + std::to_string(i)));
  ASSERT_OK(db_->Flush(FlushOptions()));
  auto files = Files();
  ASSERT_EQ(files.size(), 1U);
  const auto f = files[0].db_path + "/" + files[0].relative_filename;
  std::unique_ptr<Iterator> held(db_->NewIterator(ReadOptions()));
  held->SeekToFirst();
  ASSERT_TRUE(held->Valid());
  SstTransferResult result;
  ASSERT_OK(TransferSstFile(db_.get(), nullptr, files[0].file_number,
                            SstFilePlacement::kRemote, &result));
  ASSERT_TRUE(result.source_cleanup_pending);
  ASSERT_OK(local_->FileExists(f, IOOptions(), nullptr));
  unsigned n = 0;
  for (; held->Valid(); held->Next()) ++n;
  ASSERT_OK(held->status());
  ASSERT_EQ(n, 200U);
  held.reset();
  ASSERT_OK(RetrySstTransferCleanup(db_->GetFileSystem(), f, &result));
  ASSERT_FALSE(result.source_cleanup_pending);
  ASSERT_TRUE(local_->FileExists(f, IOOptions(), nullptr).IsNotFound());
  ASSERT_NO_FATAL_FAILURE(Verify());
  // Remote placement is irreversible: an explicit pull request is rejected and
  // the local directory stays empty.
  ASSERT_TRUE(TransferSstFile(db_.get(), nullptr, files[0].file_number,
                              SstFilePlacement::kLocal, &result)
                  .IsNotSupported());
  ASSERT_TRUE(local_->FileExists(f, IOOptions(), nullptr).IsNotFound());
  ASSERT_NO_FATAL_FAILURE(Verify());
  db_.reset();
  ASSERT_NO_FATAL_FAILURE(Open());
  ASSERT_NO_FATAL_FAILURE(Verify());
}

TEST_F(TieredSstTest, LastReaderCloseAutomaticallyDeletesSource) {
  const std::string f = "/db/delta/000101.sst";
  PutFile(f, SstFilePlacement::kLocal, "auto-cleanup");
  std::unique_ptr<FSRandomAccessFile> held;
  ASSERT_OK(fs_->NewRandomAccessFile(f, FileOptions(), &held, nullptr));
  SstTransferResult result;
  ASSERT_OK(PushSstFileToRemote(fs_.get(), f, &result));
  ASSERT_TRUE(result.source_cleanup_pending);
  std::promise<void> deleted;
  local_->on_payload_delete = [&] { deleted.set_value(); };
  held.reset();
  ASSERT_EQ(deleted.get_future().wait_for(std::chrono::seconds(5)),
            std::future_status::ready);
  ASSERT_OK(RetrySstTransferCleanup(fs_.get(), f, &result));
  ASSERT_FALSE(result.source_cleanup_pending);
  ASSERT_TRUE(local_->FileExists(f, IOOptions(), nullptr).IsNotFound());
  ASSERT_EQ(ReadFile(f), "auto-cleanup");
}

TEST_F(TieredSstTest, CleanupFailureReportsPublishedRouteAndCanRetry) {
  const std::string f = "/db/delta/000101.sst";
  PutFile(f, SstFilePlacement::kLocal, "delete-later");
  local_->fail_delete = true;
  SstTransferResult result;
  ASSERT_TRUE(PushSstFileToRemote(fs_.get(), f, &result).IsIOError());
  ASSERT_EQ(result.active_placement, SstFilePlacement::kRemote);
  ASSERT_TRUE(result.source_cleanup_pending);
  ASSERT_EQ(ReadFile(f), "delete-later");
  local_->fail_delete = false;
  ASSERT_OK(RetrySstTransferCleanup(fs_.get(), f, &result));
  ASSERT_FALSE(result.source_cleanup_pending);
  ASSERT_TRUE(local_->FileExists(f, IOOptions(), nullptr).IsNotFound());
}

TEST_F(TieredSstTest, LargePushStreamsOnceWithoutAnyTargetReadOrProbe) {
  const std::string f = "/db/delta/000101.sst";
  std::string payload((3 << 20) + 31, 's');
  payload[1048576] = '\0';
  payload[2097153] = 'z';
  PutFile(f, SstFilePlacement::kLocal, payload);
  auto source_reads = local_->sequential_reads.load();
  auto target_writes = remote_->writes.load();
  auto probes = remote_->exists_queries.load();
  auto sizes = remote_->size_queries.load();
  auto lists = remote_->list_queries.load();
  SstTransferResult result;
  ASSERT_OK(PushSstFileToRemote(fs_.get(), f, &result));
  ASSERT_EQ(result.bytes_copied, payload.size());
  ASSERT_EQ(local_->sequential_reads, source_reads + 1);
  ASSERT_EQ(remote_->writes, target_writes + 1);
  ASSERT_EQ(remote_->reads, 0U);
  ASSERT_EQ(remote_->sequential_reads, 0U);
  ASSERT_EQ(remote_->exists_queries, probes);
  ASSERT_EQ(remote_->size_queries, sizes);
  ASSERT_EQ(remote_->list_queries, lists);
  ASSERT_FALSE(result.local_copy_retained);
  ASSERT_FALSE(result.source_cleanup_pending);
  std::unique_ptr<FSRandomAccessFile> reader;
  ASSERT_OK(fs_->NewRandomAccessFile(f, FileOptions(), &reader, nullptr));
  std::string scratch(payload.size(), '\0');
  Slice data;
  ASSERT_OK(reader->Read(0, scratch.size(), IOOptions(), &data, &scratch[0],
                         nullptr));
  ASSERT_EQ(data, Slice(payload));
  fprintf(stdout,
          "push_bytes=%zu source_streams=1 target_writes=1 "
          "target_reads=0 target_probes=0 source_cleanup_pending=0\n",
          payload.size());
}

TEST_F(TieredSstTest, DirectAndRoutedSteadyReadCpuMeasurement) {
  // Informational A/B, no unstable timing threshold. Both handles have the
  // exact same dynamic backend type and invoke its Read directly.
  for (auto placement : {SstFilePlacement::kLocal, SstFilePlacement::kRemote}) {
    const std::string f = placement == SstFilePlacement::kLocal
                              ? "/db/delta/000101.sst"
                              : "/db/delta/000102.sst";
    PutFile(f, placement, std::string(1 << 20, 'b'));
    auto backend = placement == SstFilePlacement::kLocal ? local_ : remote_;
    std::unique_ptr<FSRandomAccessFile> direct, routed;
    ASSERT_OK(backend->NewRandomAccessFile(f, FileOptions(), &direct, nullptr));
    ASSERT_OK(fs_->NewRandomAccessFile(f, FileOptions(), &routed, nullptr));
    const auto measure = [](FSRandomAccessFile* reader) {
      timespec before{}, after{};
      clock_gettime(CLOCK_THREAD_CPUTIME_ID, &before);
      char scratch[4096];
      for (unsigned n = 0; n < 100000; ++n) {
        Slice data;
        auto s = reader->Read((n % 256) * sizeof(scratch), sizeof(scratch),
                              IOOptions(), &data, scratch, nullptr);
        if (!s.ok() || data.size() != sizeof(scratch)) return -1.0;
      }
      clock_gettime(CLOCK_THREAD_CPUTIME_ID, &after);
      return ((after.tv_sec - before.tv_sec) * 1e9 +
              (after.tv_nsec - before.tv_nsec)) /
             100000.0;
    };
    ASSERT_GT(measure(direct.get()), 0.0);
    ASSERT_GT(measure(routed.get()), 0.0);
    std::vector<double> direct_times, routed_times;
    for (int round = 0; round < 5; ++round) {
      if (round % 2) {
        routed_times.push_back(measure(routed.get()));
        direct_times.push_back(measure(direct.get()));
      } else {
        direct_times.push_back(measure(direct.get()));
        routed_times.push_back(measure(routed.get()));
      }
    }
    std::sort(direct_times.begin(), direct_times.end());
    std::sort(routed_times.begin(), routed_times.end());
    ASSERT_GT(direct_times.front(), 0.0);
    ASSERT_GT(routed_times.front(), 0.0);
    fprintf(stdout,
            "read_AB backend=%s bytes=4096 rounds=5 ops_per_round=100000 "
            "direct_cpu_ns=%.2f routed_cpu_ns=%.2f ratio=%.4f\n",
            placement == SstFilePlacement::kLocal ? "local" : "mock_remote",
            direct_times[2], routed_times[2],
            routed_times[2] / direct_times[2]);
  }
}

TEST_F(TieredSstTest, SameBackendTransferCannotTruncateItsOwnSource) {
  auto same = NewTieredSstFileSystem(local_, local_);
  ASSERT_OK(same->CreateDirIfMissing("/same", IOOptions(), nullptr));
  FileOptions opts;
  opts.sst_file_placement = SstFilePlacement::kLocal;
  std::unique_ptr<FSWritableFile> writer;
  const std::string f = "/same/000101.sst";
  ASSERT_OK(same->NewWritableFile(f, opts, &writer, nullptr));
  ASSERT_OK(writer->Append("unchanged", IOOptions(), nullptr));
  ASSERT_OK(writer->Close(IOOptions(), nullptr));
  SstTransferResult result;
  ASSERT_TRUE(PushSstFileToRemote(same.get(), f, &result).IsNotSupported());
  ASSERT_EQ(result.active_placement, SstFilePlacement::kLocal);
  std::unique_ptr<FSRandomAccessFile> reader;
  ASSERT_OK(same->NewRandomAccessFile(f, FileOptions(), &reader, nullptr));
  char scratch[16];
  Slice data;
  ASSERT_OK(
      reader->Read(0, sizeof(scratch), IOOptions(), &data, scratch, nullptr));
  ASSERT_EQ(data, "unchanged");
  reader.reset();
  ASSERT_OK(same->DeleteFile(f, IOOptions(), nullptr));
  ASSERT_OK(same->DeleteDir("/same", IOOptions(), nullptr));
}

TEST_F(TieredSstTest, JournalIgnoresIncompleteTailAndRejectsBadChecksum) {
  const std::string f = "/db/delta/000101.sst";
  PutFile(f, SstFilePlacement::kLocal, "recoverable");
  ASSERT_OK(PushSstFileToRemote(fs_.get(), f));
  std::unique_ptr<FSWritableFile> metadata;
  const std::string journal = "/db/delta/.sst-placement";
  ASSERT_OK(
      local_->ReopenWritableFile(journal, FileOptions(), &metadata, nullptr));
  ASSERT_OK(metadata->Append(std::string(3, '\0'), IOOptions(), nullptr));
  ASSERT_OK(metadata->Sync(IOOptions(), nullptr));
  ASSERT_OK(metadata->Close(IOOptions(), nullptr));
  auto cold_local = std::make_shared<TestBackend>(local_->backend());
  auto cold_remote = std::make_shared<TestBackend>(remote_->backend());
  auto cold = NewTieredSstFileSystem(cold_remote, cold_local);
  ASSERT_OK(cold->RegisterDbPaths({"/db/delta"}));
  SstFilePlacement placement;
  ASSERT_OK(GetSstFilePlacement(cold.get(), f, &placement));
  ASSERT_EQ(placement, SstFilePlacement::kRemote);
  // The next publication truncates the incomplete tail before appending.
  const std::string g = "/db/delta/000102.sst";
  {
    FileOptions fo;
    fo.sst_file_placement = SstFilePlacement::kLocal;
    std::unique_ptr<FSWritableFile> writer;
    ASSERT_OK(cold->NewWritableFile(g, fo, &writer, nullptr));
    ASSERT_OK(writer->Append("next", IOOptions(), nullptr));
    ASSERT_OK(writer->Close(IOOptions(), nullptr));
  }
  ASSERT_OK(RegisterSstFilePlacement(cold.get(), g, SstFilePlacement::kLocal,
                                     std::strlen("next")));
  ASSERT_OK(PushSstFileToRemote(cold.get(), g));
  auto again_local = std::make_shared<TestBackend>(local_->backend());
  auto again_remote = std::make_shared<TestBackend>(remote_->backend());
  auto again = NewTieredSstFileSystem(again_remote, again_local);
  ASSERT_OK(again->RegisterDbPaths({"/db/delta"}));
  ASSERT_OK(GetSstFilePlacement(again.get(), f, &placement));
  ASSERT_EQ(placement, SstFilePlacement::kRemote);
  ASSERT_OK(GetSstFilePlacement(again.get(), g, &placement));
  ASSERT_EQ(placement, SstFilePlacement::kRemote);
  // Do not let the original cached journal writer append at an old offset.
  fs_ = cold;
  local_ = cold_local;
  remote_ = cold_remote;
  std::unique_ptr<FSRandomRWFile> corrupt;
  ASSERT_OK(local_->NewRandomRWFile(journal, FileOptions(), &corrupt, nullptr));
  ASSERT_OK(corrupt->Write(5, Slice("!", 1), IOOptions(), nullptr));
  ASSERT_OK(corrupt->Close(IOOptions(), nullptr));
  auto bad_local = std::make_shared<TestBackend>(local_->backend());
  auto bad_remote = std::make_shared<TestBackend>(remote_->backend());
  auto bad = NewTieredSstFileSystem(bad_remote, bad_local);
  ASSERT_TRUE(bad->RegisterDbPaths({"/db/delta"}).IsCorruption());
  ASSERT_EQ(bad_remote->reads, 0U);
}

TEST_F(TieredSstTest,
       ConcurrentQueriesFlushAndCheckpointDuringRemoteMove) {
  options_.max_open_files = -1;
  options_.sst_local_storage = true;
  ASSERT_NO_FATAL_FAILURE(Open());
  for (int i = 0; i < 200; ++i)
    ASSERT_OK(db_->Put(WriteOptions(), "k" + std::to_string(i),
                       "v" + std::to_string(i)));
  ASSERT_OK(db_->Flush(FlushOptions()));
  auto files = Files();
  ASSERT_EQ(files.size(), 1U);
  const auto number = files[0].file_number;
  remote_->delete_local_copy = local_;
  std::atomic<bool> stop{false};
  std::vector<std::future<Status>> readers;
  for (int thread = 0; thread < 4; ++thread) {
    readers.push_back(std::async(std::launch::async, [&] {
      unsigned i = 0;
      while (!stop.load()) {
        std::string value;
        auto key = std::to_string(i++ % 200);
        auto s = db_->Get(ReadOptions(), "k" + key, &value);
        if (!s.ok()) return s;
        if (value != "v" + key) return Status::Corruption("changed SST bytes");
      }
      return Status::OK();
    }));
  }
  auto cleanup = MakeScopeGuard([&] { stop.store(true); });
  auto ingest = std::async(std::launch::async, [&] {
    for (int batch = 0; batch < 4; ++batch) {
      for (int i = 0; i < 100; ++i) {
        auto s =
            db_->Put(WriteOptions(), "extra" + std::to_string(batch * 100 + i),
                     std::string(128, 'e'));
        if (!s.ok()) return s;
      }
      auto s = db_->Flush(FlushOptions());
      if (!s.ok()) return s;
    }
    return Status::OK();
  });
  ASSERT_OK(
      TransferSstFile(db_.get(), nullptr, number, SstFilePlacement::kRemote));
  // Remote placement is irreversible, so the only repeated operation left is
  // an idempotent push while flush/checkpoint traffic continues.
  for (int round = 0; round < 8; ++round) {
    ASSERT_OK(
        TransferSstFile(db_.get(), nullptr, number, SstFilePlacement::kRemote));
    if (round == 3) {
      Checkpoint* raw = nullptr;
      ASSERT_OK(Checkpoint::Create(db_.get(), &raw));
      std::unique_ptr<Checkpoint> checkpoint(raw);
      ASSERT_OK(checkpoint->CreateCheckpoint("/checkpoint"));
    }
  }
  ASSERT_OK(ingest.get());
  stop.store(true);
  for (auto& reader : readers) ASSERT_OK(reader.get());
  cleanup.Dismiss();
  for (int i = 0; i < 200; ++i) {
    std::string value;
    ASSERT_OK(db_->Get(ReadOptions(), "k" + std::to_string(i), &value));
    ASSERT_EQ(value, "v" + std::to_string(i));
  }
  DB* saved_raw = nullptr;
  ASSERT_OK(DB::Open(options_, "/checkpoint", &saved_raw));
  std::unique_ptr<DB> saved(saved_raw);
  std::string value;
  ASSERT_OK(saved->Get(ReadOptions(), "k103", &value));
  ASSERT_EQ(value, "v103");
  saved.reset();
  CompactRangeOptions compact;
  compact.exclusive_manual_compaction = true;
  ASSERT_OK(db_->CompactRange(compact, nullptr, nullptr));
}

TEST_F(TieredSstTest, NativeColdOpenRecoversMovedFilesWithFreshBackends) {
  options_.sst_local_storage = true;
  options_.max_open_files = -1;
  ASSERT_NO_FATAL_FAILURE(Open());
  for (int i = 0; i < 100; ++i)
    ASSERT_OK(db_->Put(WriteOptions(), "k" + std::to_string(i),
                       "v" + std::to_string(i)));
  ASSERT_OK(db_->Flush(FlushOptions()));
  auto files = Files();
  ASSERT_EQ(files.size(), 1U);
  ASSERT_OK(TransferSstFile(db_.get(), nullptr, files[0].file_number,
                            SstFilePlacement::kRemote));
  // The second flush stays local: the reopened DB must resolve a mixed set
  // where one SST lives only on the shared backend and one only on disk.
  for (int i = 100; i < 200; ++i)
    ASSERT_OK(db_->Put(WriteOptions(), "k" + std::to_string(i),
                       "v" + std::to_string(i)));
  ASSERT_OK(db_->Flush(FlushOptions()));
  files = Files();
  ASSERT_EQ(files.size(), 2U);
  ASSERT_NO_FATAL_FAILURE(Verify());
  db_.reset();
  // Existing local SSTs remain readable even when new outputs go remote.
  options_.sst_local_storage = false;
  auto fresh_local = std::make_shared<TestBackend>(local_->backend());
  auto fresh_remote = std::make_shared<TestBackend>(remote_->backend());
  fs_ = NewTieredSstFileSystem(fresh_remote, fresh_local);
  local_ = fresh_local;
  remote_ = fresh_remote;
  remote_env_ = NewCompositeEnv(remote_);
  options_.env = remote_env_.get();
  options_.sst_local_file_system = local_;
  ASSERT_NO_FATAL_FAILURE(Open());
  ASSERT_NO_FATAL_FAILURE(Verify());
  ASSERT_GT(local_->reads, 0U);
  ASSERT_GT(remote_->reads, 0U);
}

TEST_F(TieredSstTest, PromoteL0PreservesMandatoryLocalManifestField) {
  options_.sst_local_storage = true;
  options_.max_manifest_file_size = 1;
  ASSERT_NO_FATAL_FAILURE(Open());
  for (int i = 0; i < 200; ++i)
    ASSERT_OK(db_->Put(WriteOptions(), "k" + std::to_string(i),
                       "v" + std::to_string(i)));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_OK(experimental::PromoteL0(db_.get(), db_->DefaultColumnFamily(), 2));
  auto files = Files();
  ASSERT_EQ(files.size(), 1U);
  ASSERT_EQ(files[0].level, 2);
  ASSERT_NO_FATAL_FAILURE(Verify());
  // Force a fresh snapshot after the move. Otherwise an older Local addition
  // in the same MANIFEST could conceal loss in the last level-move record.
  ColumnFamilyHandle* empty = nullptr;
  ASSERT_OK(db_->CreateColumnFamily(ColumnFamilyOptions(), "empty", &empty));
  ASSERT_OK(db_->DropColumnFamily(empty));
  ASSERT_OK(db_->DestroyColumnFamilyHandle(empty));
  db_.reset();
  // Turning off new local outputs must still recover the existing local SST.
  Options unconfigured = options_;
  unconfigured.sst_local_storage = false;
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(unconfigured, "/db", &raw));
  db_.reset(raw);
  ASSERT_NO_FATAL_FAILURE(Verify());
  const auto& recovered = static_cast<DBImpl*>(db_.get())
                              ->GetVersionSet()
                              ->GetColumnFamilySet()
                              ->GetDefault()
                              ->current()
                              ->storage_info()
                              ->LevelFiles(2);
  ASSERT_EQ(recovered.size(), 1U);
  ASSERT_EQ(recovered[0]->sst_file_placement, SstFilePlacement::kLocal);
  ASSERT_EQ(remote_->reads, 0U);
  db_.reset();
  ASSERT_NO_FATAL_FAILURE(Open());
  ASSERT_NO_FATAL_FAILURE(Verify());
}

TEST_F(TieredSstTest, PlacementRefreshDoesNotIncreaseWriteSlowdown) {
  options_.sst_local_storage = true;
  options_.level0_file_num_compaction_trigger = 1;
  options_.level0_slowdown_writes_trigger = 2;
  options_.level0_stop_writes_trigger = 100;
  options_.delayed_write_rate = 64U << 20;
  ASSERT_NO_FATAL_FAILURE(Open());
  for (int batch = 0; batch < 2; ++batch) {
    for (int i = batch * 100; i < (batch + 1) * 100; ++i)
      ASSERT_OK(db_->Put(WriteOptions(), "k" + std::to_string(i),
                         "v" + std::to_string(i)));
    ASSERT_OK(db_->Flush(FlushOptions()));
  }
  ASSERT_OK(db_->PauseBackgroundWork());
  auto resume =
      MakeScopeGuard([&] { EXPECT_OK(db_->ContinueBackgroundWork()); });
  ASSERT_OK(db_->SetOptions({{"disable_auto_compactions", "false"}}));
  uint64_t debt = 0, before = 0, after = 0;
  ASSERT_TRUE(db_->GetIntProperty(
      DB::Properties::kEstimatePendingCompactionBytes, &debt));
  ASSERT_GT(debt, 0U);
  ASSERT_TRUE(
      db_->GetIntProperty(DB::Properties::kActualDelayedWriteRate, &before));
  ASSERT_GT(before, 0U);
  auto files = Files();
  ASSERT_EQ(files.size(), 2U);
  ASSERT_OK(TransferSstFile(db_.get(), nullptr, files[0].file_number,
                            SstFilePlacement::kRemote));
  ASSERT_TRUE(
      db_->GetIntProperty(DB::Properties::kActualDelayedWriteRate, &after));
  ASSERT_EQ(after, before);
  // A second placement refresh (another SST) must not recalculate pressure
  // either. Remote placement is irreversible, so the test moves both SSTs.
  ASSERT_OK(TransferSstFile(db_.get(), nullptr, files[1].file_number,
                            SstFilePlacement::kRemote));
  ASSERT_TRUE(
      db_->GetIntProperty(DB::Properties::kActualDelayedWriteRate, &after));
  ASSERT_EQ(after, before);
  fprintf(stdout,
          "placement_pressure debt=%llu rate_before=%llu rate_after=%llu\n",
          static_cast<unsigned long long>(debt),
          static_cast<unsigned long long>(before),
          static_cast<unsigned long long>(after));
  // A real limit change must still invoke normal pressure recalculation.
  ASSERT_OK(db_->SetOptions({{"hard_pending_compaction_bytes_limit", "2"},
                             {"soft_pending_compaction_bytes_limit", "1"}}));
  uint64_t stopped = 0;
  ASSERT_TRUE(db_->GetIntProperty(DB::Properties::kIsWriteStopped, &stopped));
  ASSERT_EQ(stopped, 1U);
  ASSERT_OK(db_->SetOptions(
      {{"hard_pending_compaction_bytes_limit",
        std::to_string(options_.hard_pending_compaction_bytes_limit)},
       {"soft_pending_compaction_bytes_limit",
        std::to_string(options_.soft_pending_compaction_bytes_limit)}}));
}

TEST_F(TieredSstTest, EnumerateUnionHideMarkersAndRouteSizesDeletes) {
  PutFile("/db/delta/000101.sst", SstFilePlacement::kLocal, "aaa");
  PutFile("/db/delta/000102.sst", SstFilePlacement::kRemote, "bbbbb");
  std::vector<std::string> names;
  ASSERT_OK(fs_->GetChildren("/db/delta", IOOptions(), &names, nullptr));
  ASSERT_EQ(names, (std::vector<std::string>{"000101.sst", "000102.sst"}));
  std::vector<FileAttributes> attrs;
  ASSERT_OK(fs_->GetChildrenFileAttributes("/db/delta", IOOptions(), &attrs,
                                           nullptr));
  ASSERT_EQ(attrs.size(), 2U);
  ASSERT_EQ(attrs[0].size_bytes, 3U);
  ASSERT_EQ(attrs[1].size_bytes, 5U);
  const auto remote_reads = remote_->reads.load();
  ASSERT_OK(fs_->DeleteFile("/db/delta/000101.sst", IOOptions(), nullptr));
  EXPECT_TRUE(
      local_->FileExists("/db/delta/000101.sst.local", IOOptions(), nullptr)
          .IsNotFound());
  ASSERT_OK(fs_->DeleteFile("/db/delta/000102.sst", IOOptions(), nullptr));
  EXPECT_EQ(remote_->reads.load(), remote_reads);
}

TEST_F(TieredSstTest, ProbeBeforeAnotherInstanceCreatesLocalFile) {
  auto reader = NewTieredSstFileSystem(remote_, local_);
  ASSERT_TRUE(reader->FileExists("/db/delta/000101.sst", IOOptions(), nullptr)
                  .IsNotFound());
  PutFile("/db/delta/000101.sst", SstFilePlacement::kLocal, "published");
  fs_ = reader;
  ASSERT_EQ(ReadFile("/db/delta/000101.sst"), "published");
}

TEST_F(TieredSstTest, MarkerFailureDoesNotPublishLocalFile) {
  local_->fail_marker = true;
  FileOptions opts;
  opts.sst_file_placement = SstFilePlacement::kLocal;
  std::unique_ptr<FSWritableFile> out;
  auto s = fs_->NewWritableFile("/db/delta/000101.sst", opts, &out, nullptr);
  local_->fail_marker = false;
  EXPECT_TRUE(s.IsIOError());
  EXPECT_EQ(out, nullptr);
  EXPECT_TRUE(local_->FileExists("/db/delta/000101.sst", IOOptions(), nullptr)
                  .IsNotFound());
  EXPECT_EQ(remote_->writes, 0U);
}

TEST_F(TieredSstTest, ReadErrorsDoNotFallBackToOtherCopy) {
  PutFile("/db/delta/000101.sst", SstFilePlacement::kLocal, "correct");
  // Deliberately seed a different copy. This must never mask the real error.
  std::unique_ptr<FSWritableFile> f;
  ASSERT_OK(remote_->NewWritableFile("/db/delta/000101.sst", FileOptions(), &f,
                                     nullptr));
  ASSERT_OK(f->Append("wrong", IOOptions(), nullptr));
  ASSERT_OK(f->Close(IOOptions(), nullptr));
  local_->fail_read = true;
  std::unique_ptr<FSRandomAccessFile> r;
  EXPECT_TRUE(fs_->NewRandomAccessFile("/db/delta/000101.sst", FileOptions(),
                                       &r, nullptr)
                  .IsIOError());
  local_->fail_read = false;
  EXPECT_EQ(remote_->reads, 0U);
  fs_ = NewTieredSstFileSystem(remote_, local_);
  local_->fail_marker_lookup = true;
  EXPECT_OK(fs_->NewRandomAccessFile("/db/delta/000101.sst", FileOptions(), &r,
                                     nullptr));
  local_->fail_marker_lookup = false;
  EXPECT_EQ(remote_->reads, 0U);
}

TEST_F(TieredSstTest, LinkTrashRenameAndDeleteRetainPlacement) {
  PutFile("/db/delta/000101.sst", SstFilePlacement::kLocal, "held");
  std::unique_ptr<FSRandomAccessFile> held;
  ASSERT_OK(fs_->NewRandomAccessFile("/db/delta/000101.sst", FileOptions(),
                                     &held, nullptr));
  ASSERT_OK(fs_->LinkFile("/db/delta/000101.sst", "/db/delta/000102.sst",
                          IOOptions(), nullptr));
  ASSERT_TRUE(fs_->RenameFile("/db/delta/000101.sst",
                              "/db/delta/000101.sst0.trash", IOOptions(),
                              nullptr)
                  .IsBusy());
  held.reset();
  ASSERT_OK(fs_->RenameFile("/db/delta/000101.sst",
                            "/db/delta/000101.sst0.trash", IOOptions(),
                            nullptr));
  ASSERT_OK(fs_->NewRandomAccessFile("/db/delta/000101.sst0.trash",
                                     FileOptions(), &held, nullptr));
  ASSERT_EQ(ReadFile("/db/delta/000102.sst"), "held");
  ASSERT_OK(
      fs_->DeleteFile("/db/delta/000101.sst0.trash", IOOptions(), nullptr));
  char buf[16];
  Slice data;
  ASSERT_OK(held->Read(0, sizeof(buf), IOOptions(), &data, buf, nullptr));
  ASSERT_EQ(data, "held");
}

TEST_F(TieredSstTest, CrossBackendNameConflictsCannotShadowAnExistingSst) {
  PutFile("/db/delta/000101.sst", SstFilePlacement::kLocal, "local");
  PutFile("/db/delta/000102.sst", SstFilePlacement::kRemote, "remote");
  ASSERT_OK(fs_->RenameFile("/db/delta/000101.sst", "/db/delta/000101.sst",
                            IOOptions(), nullptr));
  ASSERT_FALSE(fs_->RenameFile("/db/delta/000101.sst", "/db/delta/000102.sst",
                               IOOptions(), nullptr)
                   .ok());
  ASSERT_FALSE(fs_->RenameFile("/db/delta/000102.sst", "/db/delta/000101.sst",
                               IOOptions(), nullptr)
                   .ok());
  ASSERT_FALSE(fs_->LinkFile("/db/delta/000102.sst", "/db/delta/000101.sst",
                             IOOptions(), nullptr)
                   .ok());
  ASSERT_EQ(ReadFile("/db/delta/000101.sst"), "local");
  ASSERT_EQ(ReadFile("/db/delta/000102.sst"), "remote");
}

TEST_F(TieredSstTest, NativeDbMixedSstsPointMultiGetIteratorAndReopen) {
  ASSERT_NO_FATAL_FAILURE(Open());
  for (int batch = 0; batch < 2; ++batch) {
    ASSERT_OK(db_->SetOptions(
        {{"sst_local_storage", batch == 0 ? "true" : "false"}}));
    for (int i = batch * 100; i < (batch + 1) * 100; ++i) {
      ASSERT_OK(db_->Put(WriteOptions(), "k" + std::to_string(i),
                         "v" + std::to_string(i)));
    }
    ASSERT_OK(db_->Flush(FlushOptions()));
  }
  ASSERT_EQ(local_->writes, 1U);
  ASSERT_EQ(remote_->writes, 1U);
  ASSERT_EQ(Files().size(), 2U);
  Verify();
  std::vector<Slice> keys{"k3", "k103", "missing"};
  std::vector<std::string> values;
  const auto statuses = db_->MultiGet(ReadOptions(), keys, &values);
  ASSERT_OK(statuses[0]);
  ASSERT_OK(statuses[1]);
  ASSERT_TRUE(statuses[2].IsNotFound());
  ASSERT_EQ(values[0], "v3");
  ASSERT_EQ(values[1], "v103");
  db_.reset();
  ASSERT_NO_FATAL_FAILURE(Open());
  Verify();
  ASSERT_GE(local_->reads.load(), 1U);
  ASSERT_GE(remote_->reads.load(), 1U);
}

TEST_F(TieredSstTest, CompactionCanExplicitlyOutputEitherBackend) {
  ASSERT_NO_FATAL_FAILURE(Open());
  ASSERT_OK(db_->SetOptions({{"sst_local_storage", "true"}}));
  for (int i = 0; i < 200; ++i) {
    ASSERT_OK(db_->Put(WriteOptions(), "k" + std::to_string(i),
                       "v" + std::to_string(i)));
  }
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_OK(db_->SetOptions({{"sst_local_storage", "false"}}));
  for (int i = 0; i < 100; ++i) {
    ASSERT_OK(db_->Put(WriteOptions(), "k" + std::to_string(i),
                       "v" + std::to_string(i)));
  }
  ASSERT_OK(db_->Flush(FlushOptions()));
  CompactRangeOptions compact;
  compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(compact, nullptr, nullptr));
  Verify();
  for (const auto& f : Files()) {
    ASSERT_OK(remote_->FileExists(f.db_path + "/" + f.relative_filename,
                                  IOOptions(), nullptr));
  }
  ASSERT_OK(db_->SetOptions({{"sst_local_storage", "true"}}));
  ASSERT_OK(db_->CompactRange(compact, nullptr, nullptr));
  Verify();
  for (const auto& f : Files()) {
    ASSERT_OK(local_->FileExists(f.db_path + "/" + f.relative_filename,
                                 IOOptions(), nullptr));
  }
  db_.reset();
  ASSERT_NO_FATAL_FAILURE(Open());
  Verify();
}

TEST_F(TieredSstTest, MixedCheckpointReopensWithMarkersAndBothBackends) {
  ASSERT_NO_FATAL_FAILURE(Open());
  for (int batch = 0; batch < 2; ++batch) {
    ASSERT_OK(db_->SetOptions(
        {{"sst_local_storage", batch == 0 ? "true" : "false"}}));
    for (int i = batch * 100; i < (batch + 1) * 100; ++i) {
      ASSERT_OK(db_->Put(WriteOptions(), "k" + std::to_string(i),
                         "v" + std::to_string(i)));
    }
    ASSERT_OK(db_->Flush(FlushOptions()));
  }
  Checkpoint* raw = nullptr;
  ASSERT_OK(Checkpoint::Create(db_.get(), &raw));
  std::unique_ptr<Checkpoint> cp(raw);
  ASSERT_OK(cp->CreateCheckpoint("/checkpoint"));
  cp.reset();
  DB* copy = nullptr;
  ASSERT_OK(DB::Open(options_, "/checkpoint", &copy));
  std::unique_ptr<DB> saved(copy);
  std::string v;
  ASSERT_OK(saved->Get(ReadOptions(), "k3", &v));
  ASSERT_EQ(v, "v3");
  ASSERT_OK(saved->Get(ReadOptions(), "k103", &v));
  ASSERT_EQ(v, "v103");
}

TEST_F(TieredSstTest, ExplicitSstWriterAndIngestionPreserveDestination) {
  ASSERT_NO_FATAL_FAILURE(Open());
  for (const auto tier :
       {SstFilePlacement::kLocal, SstFilePlacement::kRemote}) {
    const auto name = tier == SstFilePlacement::kLocal ? "/db/delta/000201.sst"
                                                       : "/db/delta/000202.sst";
    SstFileWriter writer(EnvOptions(), db_->GetOptions());
    ASSERT_OK(writer.Open(name, tier));
    const auto key = tier == SstFilePlacement::kLocal ? "a" : "b";
    ASSERT_OK(writer.Put(key, "value"));
    ASSERT_OK(writer.Finish());
    IngestExternalFileOptions ingest;
    ingest.move_files = true;
    ASSERT_OK(db_->IngestExternalFile({name}, ingest));
  }
  std::string v;
  ASSERT_OK(db_->Get(ReadOptions(), "a", &v));
  ASSERT_OK(db_->Get(ReadOptions(), "b", &v));
  db_.reset();
  ASSERT_NO_FATAL_FAILURE(Open());
  ASSERT_OK(db_->Get(ReadOptions(), "a", &v));
  ASSERT_OK(db_->Get(ReadOptions(), "b", &v));
}

TEST_F(TieredSstTest, ExplicitCfPathsAndConcurrentReads) {
  const auto key = [](int row) {
    std::string result(28, '\0');
    result[15] = 1;
    result[19] = static_cast<char>(row);
    result[27] = 1;
    return result;
  };
  ASSERT_NO_FATAL_FAILURE(Open());
  ColumnFamilyOptions cf(options_);
  cf.cf_paths = {DbPath("/db/delta", uint64_t{1} << 40)};
  cf.sst_local_storage = true;
  ColumnFamilyHandle* handle = nullptr;
  ASSERT_OK(db_->CreateColumnFamily(cf, "delta", &handle));
  for (int i = 0; i < 100; ++i) {
    ASSERT_OK(db_->Put(WriteOptions(), handle, key(i), "v"));
  }
  ASSERT_OK(db_->Flush(FlushOptions(), handle));
  cf.sst_local_storage = false;
  ASSERT_OK(db_->SetOptions(handle, {{"sst_local_storage", "false"}}));
  for (int i = 100; i < 200; ++i) {
    ASSERT_OK(db_->Put(WriteOptions(), handle, key(i), "v"));
  }
  ASSERT_OK(db_->Flush(FlushOptions(), handle));
  std::atomic<unsigned> errors{0};
  std::vector<std::thread> readers;
  for (unsigned t = 0; t < 4; ++t) {
    readers.emplace_back([&] {
      for (int i = 0; i < 1000; ++i) {
        std::string v;
        if (!db_->Get(ReadOptions(), handle, key(i % 200), &v).ok() || v != "v")
          ++errors;
      }
    });
  }
  CompactRangeOptions compact;
  compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(compact, handle, nullptr, nullptr));
  for (auto& reader : readers) reader.join();
  ASSERT_EQ(errors, 0U);
  ASSERT_OK(db_->DestroyColumnFamilyHandle(handle));
}

TEST_F(TieredSstTest, OptionsRoundTripAndInvalidConfiguration) {
  ColumnFamilyOptions cf;
  ASSERT_EQ(cf.sst_local_storage_budget, 0U);
  ASSERT_OK(GetColumnFamilyOptionsFromString(
      ConfigOptions(), cf,
      "sst_local_storage=true;sst_local_storage_budget=1048576", &cf));
  ASSERT_TRUE(cf.sst_local_storage);
  ASSERT_EQ(cf.sst_local_storage_budget, 1048576U);
  std::string serialized;
  ASSERT_OK(GetStringFromColumnFamilyOptions(ConfigOptions(), cf, &serialized));
  ColumnFamilyOptions parsed;
  ASSERT_OK(GetColumnFamilyOptionsFromString(
      ConfigOptions(), ColumnFamilyOptions(), serialized, &parsed));
  ASSERT_TRUE(parsed.sst_local_storage);
  ASSERT_EQ(parsed.sst_local_storage_budget, 1048576U);
  ASSERT_OK(GetColumnFamilyOptionsFromString(
      ConfigOptions(), parsed, "sst_local_storage_budget=0", &parsed));
  ASSERT_EQ(parsed.sst_local_storage_budget, 0U);
  DBOptions db;
  ASSERT_TRUE(db.enable_sst_tiering);
  ASSERT_OK(GetDBOptionsFromString(ConfigOptions(), db,
                                   "enable_sst_tiering=true", &db));
  ASSERT_TRUE(db.enable_sst_tiering);
  std::string db_serialized;
  ASSERT_OK(GetStringFromDBOptions(ConfigOptions(), db, &db_serialized));
  DBOptions db_parsed;
  ASSERT_OK(GetDBOptionsFromString(ConfigOptions(), db_parsed, db_serialized,
                                   &db_parsed));
  ASSERT_TRUE(db_parsed.enable_sst_tiering);
  for (const auto* removed : {"delta_cf_sst_local_storage_budget=0",
                              "index_cf_sst_local_storage_budget=0",
                              "cudesc_cf_sst_local_storage_budget=0"}) {
    ASSERT_NOK(GetDBOptionsFromString(ConfigOptions(), db, removed, &db));
  }
}

TEST_F(TieredSstTest, LegacyRemoteDatabaseCanAddLocalSsts) {
  options_.sst_local_storage = false;
  ASSERT_NO_FATAL_FAILURE(Open());
  for (int i = 0; i < 100; ++i) {
    ASSERT_OK(db_->Put(WriteOptions(), "k" + std::to_string(i),
                       "v" + std::to_string(i)));
  }
  ASSERT_OK(db_->Flush(FlushOptions()));
  db_.reset();

  options_.sst_local_storage = true;
  ASSERT_NO_FATAL_FAILURE(Open());
  for (int i = 100; i < 200; ++i) {
    ASSERT_OK(db_->Put(WriteOptions(), "k" + std::to_string(i),
                       "v" + std::to_string(i)));
  }
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_EQ(local_->writes, 1U);
  ASSERT_EQ(remote_->writes, 1U);
  Verify();
}

TEST(DeltaRetentionMapping, PartialTailProgressNeverCrossesAnActiveXid) {
  LsnXidRangeMapping mapping;
  mapping.SetLsnStepBeforeWrites(256, true);
  mapping.UpsertLsnAndXid(10, 100);
  EXPECT_EQ(mapping.FindOldestLsnAndCleanSelf(101, 12), 11U);
  mapping.UpsertLsnAndXid(20, 101);
  EXPECT_EQ(mapping.FindOldestLsnAndCleanSelf(101, 22), 11U);
  mapping.UpsertLsnAndXid(30, 102);
  EXPECT_EQ(mapping.FindOldestLsnAndCleanSelf(101, 32), 11U);
  EXPECT_EQ(mapping.FindOldestLsnAndCleanSelf(103, 32), 31U);
  mapping.UpsertLsnAndXid(600, 103);
  EXPECT_EQ(mapping.FindOldestLsnAndCleanSelf(103, 602), 31U);
  EXPECT_EQ(mapping.FindOldestLsnAndCleanSelf(104, 602), 601U);
}

TEST(DeltaRetentionMapping, InterleavedWritesRetainedSnapshotsAndIdleTail) {
  LsnXidRangeMapping mapping;
  mapping.SetLsnStepBeforeWrites(256, true);
  std::vector<std::pair<SequenceNumber, Xid>> records;
  std::set<Xid> active;
  SequenceNumber seq = 0;
  Xid next = 100;
  uint64_t random = 1;
  Xid previous_xmin = 100;
  for (unsigned step = 0; step < 4000; ++step) {
    random = random * 6364136223846793005ULL + 1;
    if (active.empty() || (random >> 32) % 4 == 0) active.insert(next++);
    auto current = active.begin();
    std::advance(current, (random >> 40) % active.size());
    const auto xid = *current;
    mapping.UpsertLsnAndXid(++seq, xid);
    records.emplace_back(seq, xid);
    if ((random >> 48) % 3 == 0) {
      active.erase(xid);
      ++seq;
    }
    const auto xmin = active.empty() ? next : *active.begin();
    ASSERT_GE(xmin, previous_xmin);
    previous_xmin = xmin;
    const auto frontier = mapping.FindOldestLsnAndCleanSelf(xmin, seq);
    for (const auto& record : records) {
      if (record.second >= xmin) {
        ASSERT_LE(frontier, record.first);
      }
    }
  }
  // With no old view/transaction remaining, the last partially filled bucket
  // can retire without manufacturing thousands of future publications.
  ++seq;
  EXPECT_EQ(mapping.FindOldestLsnAndCleanSelf(next, seq),
            records.back().first + 1);
}

TEST_F(TieredSstTest,
       LocalBudgetChecksActualBytesWithoutEstimateOrReservation) {
  FileOptions fo;
  fo.sst_file_placement = SstFilePlacement::kLocal;
  fo.sst_local_storage_budget = 100;
  // i0: local below budget. i1: budget drops to 50 while 64 local bytes
  // exist, so this output must go remote and one drain must migrate i0.
  // After the drain resets capacity, i2 with a 100-byte budget is local again.
  for (int i = 0; i < 3; ++i) {
    if (i == 1) fo.sst_local_storage_budget = 50;
    if (i == 2) fo.sst_local_storage_budget = 100;
    const auto name = "/db/delta/000" + std::to_string(200 + i) + ".sst";
    std::unique_ptr<FSWritableFile> f;
    ASSERT_OK(fs_->NewWritableFile(name, fo, &f, nullptr));
    ASSERT_OK(f->Append(std::string(64, 'x'), IOOptions(), nullptr));
    ASSERT_OK(f->Close(IOOptions(), nullptr));
    SstFilePlacement where;
    ASSERT_OK(GetSstFilePlacement(fs_.get(), name, &where));
    ASSERT_EQ(where, i == 1 ? SstFilePlacement::kRemote
                            : SstFilePlacement::kLocal);
    ASSERT_OK(RegisterSstFilePlacement(fs_.get(), name, where, 64));
    if (i == 1) {
      SstDrainStatus status;
      ASSERT_OK(WaitForSstDrain(fs_.get(), "", 5000, &status));
      ASSERT_FALSE(status.draining);
      SstFilePlacement migrated;
      ASSERT_OK(GetSstFilePlacement(fs_.get(), "/db/delta/000200.sst",
                                    &migrated));
      ASSERT_EQ(migrated, SstFilePlacement::kRemote);
    }
  }
  LocalSstSpace space;
  ASSERT_OK(GetLocalSstSpace(fs_.get(), "", &space));
  EXPECT_EQ(space.bytes, 64U);
  EXPECT_EQ(space.unknown_size_files, 0U);
  EXPECT_EQ(local_->writes, 2U);
  EXPECT_EQ(remote_->writes, 2U);
}

TEST_F(TieredSstTest, CapacityUsesActiveCopiesAndResetsAfterMigration) {
  PutFile("/db/delta/000220.sst", SstFilePlacement::kLocal,
          std::string(64, 'x'));
  ASSERT_OK(RegisterSstFilePlacement(fs_.get(), "/db/delta/000220.sst",
                                     SstFilePlacement::kLocal, 64, "delta"));
  std::unique_ptr<FSRandomAccessFile> old;
  ASSERT_OK(fs_->NewRandomAccessFile("/db/delta/000220.sst", FileOptions(),
                                     &old, nullptr));
  SstTransferResult moved;
  ASSERT_OK(PushSstFileToRemote(fs_.get(), "/db/delta/000220.sst", &moved));
  ASSERT_TRUE(moved.local_copy_retained);
  SstDrainStatus status;
  ASSERT_OK(GetSstDrainStatus(fs_.get(), "delta", &status));
  ASSERT_EQ(status.active_bytes, 0U);
  ASSERT_EQ(status.local_bytes, 64U);
  auto create = [&](const std::string& name, SstFilePlacement expected) {
    FileOptions fo;
    fo.sst_file_placement = SstFilePlacement::kLocal;
    fo.sst_local_storage_budget = 64;
    fo.sst_local_storage_scope = "delta";
    std::unique_ptr<FSWritableFile> f;
    ASSERT_OK(fs_->NewWritableFile(name, fo, &f, nullptr));
    ASSERT_OK(f->Append(std::string(64, 'y'), IOOptions(), nullptr));
    ASSERT_OK(f->Close(IOOptions(), nullptr));
    SstFilePlacement where;
    ASSERT_OK(GetSstFilePlacement(fs_.get(), name, &where));
    ASSERT_EQ(where, expected);
    ASSERT_OK(RegisterSstFilePlacement(fs_.get(), name, where, 64, "delta"));
  };
  // A pinned retired copy is physical space, not active capacity. This output
  // is local and fills the active budget exactly.
  ASSERT_NO_FATAL_FAILURE(
      create("/db/delta/000221.sst", SstFilePlacement::kLocal));
  ASSERT_OK(GetSstDrainStatus(fs_.get(), "delta", &status));
  ASSERT_EQ(status.active_bytes, 64U);
  // The next pre-write check sees the budget reached: this output is remote
  // and one drain migrates the active local copy.
  ASSERT_NO_FATAL_FAILURE(
      create("/db/delta/000222.sst", SstFilePlacement::kRemote));
  ASSERT_OK(WaitForSstDrain(fs_.get(), "delta", 10000, &status));
  ASSERT_FALSE(status.draining);
  ASSERT_FALSE(status.remote_only);
  ASSERT_EQ(status.active_bytes, 0U);
  LocalSstSpace space;
  ASSERT_OK(GetLocalSstSpace(fs_.get(), "/db/delta", &space));
  ASSERT_EQ(space.bytes, 64U);
  old.reset();
  ASSERT_OK(RetrySstTransferCleanup(fs_.get(), "/db/delta/000220.sst", &moved));
  ASSERT_FALSE(moved.local_copy_retained);
  ASSERT_OK(GetSstDrainStatus(fs_.get(), "delta", &status));
  ASSERT_EQ(status.active_bytes, 0U);
  ASSERT_EQ(status.local_bytes, 0U);
  ASSERT_NO_FATAL_FAILURE(
      create("/db/delta/000223.sst", SstFilePlacement::kLocal));
}

TEST_F(TieredSstTest, LocalSpaceTracksLinksRetirementWithoutRemoteProbes) {
  PutFile("/db/delta/000240.sst", SstFilePlacement::kLocal,
          std::string(40, 'a'));
  PutFile("/db/delta/000241.sst", SstFilePlacement::kRemote,
          std::string(60, 'b'));
  ASSERT_OK(fs_->LinkFile("/db/delta/000240.sst", "/db/000242.sst", IOOptions(),
                          nullptr));
  std::unique_ptr<FSRandomAccessFile> reader;
  ASSERT_OK(fs_->NewRandomAccessFile("/db/delta/000240.sst", FileOptions(),
                                     &reader, nullptr));
  ASSERT_OK(fs_->DeleteFile("/db/delta/000240.sst", IOOptions(), nullptr));
  LocalSstSpace space;
  ASSERT_OK(GetLocalSstSpace(fs_.get(), "", &space));
  ASSERT_EQ(space.bytes, 80U);
  ASSERT_EQ(space.peak_bytes, 80U);
  reader.reset();
  ASSERT_OK(RetrySstTransferCleanup(fs_.get(), "/db/delta/000240.sst"));
  const auto probes = local_->size_queries + remote_->size_queries +
                      local_->exists_queries + remote_->exists_queries;
  ASSERT_OK(GetLocalSstSpace(fs_.get(), "", &space));
  ASSERT_EQ(space.bytes, 40U);
  ASSERT_EQ(probes, local_->size_queries + remote_->size_queries +
                        local_->exists_queries + remote_->exists_queries);
  ASSERT_OK(fs_->DeleteFile("/db/000242.sst", IOOptions(), nullptr));
  ASSERT_OK(GetLocalSstSpace(fs_.get(), "", &space));
  ASSERT_EQ(space.bytes, 0U);
}

TEST_F(TieredSstTest, ColdOpenAccountsManifestLocalBytesBeforeAnyNewOutput) {
  options_.sst_local_storage = true;
  options_.sst_local_storage_budget = 1;
  options_.max_open_files = 5000;
  ASSERT_NO_FATAL_FAILURE(OpenBudgetDb());
  ASSERT_OK(
      db_->Put(WriteOptions(), budget_cf_, "first", std::string(8192, 'a')));
  ASSERT_OK(db_->Flush(FlushOptions(), budget_cf_));
  SstDrainStatus drained;
  ASSERT_OK(WaitForSstDrain(db_->GetFileSystem(), "", 10000, &drained));
  ASSERT_FALSE(drained.draining);
  CloseBudgetDb();
  auto local = std::make_shared<TestBackend>(local_->backend());
  auto remote = std::make_shared<TestBackend>(remote_->backend());
  fs_ = NewTieredSstFileSystem(remote, local);
  remote_env_ = NewCompositeEnv(remote);
  local_ = local;
  remote_ = remote;
  options_.env = remote_env_.get();
  options_.sst_local_file_system = local;
  ASSERT_NO_FATAL_FAILURE(OpenBudgetDb());
  LocalSstSpace space;
  ASSERT_OK(GetLocalSstSpace(db_->GetFileSystem(), "", &space));
  ASSERT_GT(space.bytes, 8192U);
  ASSERT_EQ(space.unknown_size_files, 0U);
  // The recovered active local bytes already reach the budget, so this new
  // output is remote and its admission drains the recovered local SST.
  ASSERT_OK(db_->Put(WriteOptions(), budget_cf_, "second",
                     "remote after cold recovery"));
  ASSERT_OK(db_->Flush(FlushOptions(), budget_cf_));
  ASSERT_EQ(local_->writes, 0U);
  ASSERT_OK(WaitForSstDrain(db_->GetFileSystem(), "", 10000, &drained));
  ASSERT_FALSE(drained.draining);
  ASSERT_EQ(remote_->writes, 2U);
}

TEST_F(TieredSstTest, CompactionFallbackAndReclaimedInputRestoreLocalCapacity) {
  options_.sst_local_storage = true;
  options_.sst_local_storage_budget = 1;
  ASSERT_NO_FATAL_FAILURE(OpenBudgetDb());
  ASSERT_OK(db_->Put(WriteOptions(), budget_cf_, "a", std::string(8192, 'a')));
  ASSERT_OK(db_->Flush(FlushOptions(), budget_cf_));
  SstDrainStatus drained;
  ASSERT_OK(WaitForSstDrain(db_->GetFileSystem(), "", 10000, &drained));
  ASSERT_FALSE(drained.draining);
  // Capacity was reached by the first local output, so the second flush goes
  // remote and drains the first one.
  ASSERT_OK(db_->Put(WriteOptions(), budget_cf_, "b", std::string(8192, 'b')));
  ASSERT_OK(db_->Flush(FlushOptions(), budget_cf_));
  ASSERT_OK(WaitForSstDrain(db_->GetFileSystem(), "", 10000, &drained));
  ASSERT_FALSE(drained.draining);
  ASSERT_FALSE(drained.remote_only);
  ASSERT_EQ(drained.active_bytes, 0U);
  CompactRangeOptions compact;
  compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(compact, budget_cf_, nullptr, nullptr));
  ASSERT_OK(static_cast<DBImpl*>(db_.get())->TEST_WaitForBackgroundWork());
  ASSERT_OK(WaitForSstDrain(db_->GetFileSystem(), "", 10000, &drained));
  // Capacity was reset by the previous drain, so compaction output is local.
  ASSERT_FALSE(drained.draining);
  ASSERT_GT(drained.active_bytes, 0U);
  // A new flush sees the compacted output occupying local capacity: it goes
  // remote, starts a drain, and the next flush can use local storage again.
  ASSERT_OK(db_->Put(WriteOptions(), budget_cf_, "c", std::string(8192, 'c')));
  ASSERT_OK(db_->Flush(FlushOptions(), budget_cf_));
  ASSERT_OK(WaitForSstDrain(db_->GetFileSystem(), "", 10000, &drained));
  ASSERT_FALSE(drained.draining);
  ASSERT_FALSE(drained.remote_only);
  ASSERT_EQ(drained.active_bytes, 0U);
  ASSERT_EQ(drained.failed_transfers, 0U);
  LocalSstSpace space;
  ASSERT_OK(GetLocalSstSpace(db_->GetFileSystem(), "", &space));
  ASSERT_EQ(space.unknown_size_files, 0U);
  for (const auto& file : Files()) {
    SstFilePlacement where;
    ASSERT_OK(GetSstFilePlacement(db_->GetFileSystem(),
                                  "/db/" + file.name.substr(1), &where));
    ASSERT_EQ(where, SstFilePlacement::kRemote);
  }
  const auto local_before = local_->writes.load();
  ASSERT_OK(db_->Put(WriteOptions(), budget_cf_, "d", std::string(8192, 'd')));
  ASSERT_OK(db_->Flush(FlushOptions(), budget_cf_));
  ASSERT_EQ(local_->writes, local_before + 1);
}

TEST_F(TieredSstTest,
       NativeBudgetTriggersMigrationAndCanReturnLocal) {
  options_.sst_local_storage = true;
  options_.sst_local_storage_budget = 1;
  ASSERT_NO_FATAL_FAILURE(OpenBudgetDb());
  ASSERT_OK(db_->Put(WriteOptions(), budget_cf_, "a", std::string(8192, 'a')));
  ASSERT_OK(db_->Flush(FlushOptions(), budget_cf_));
  SstDrainStatus drained;
  ASSERT_OK(WaitForSstDrain(db_->GetFileSystem(), "", 10000, &drained));
  ASSERT_FALSE(drained.draining);
  ASSERT_EQ(local_->writes, 1U);
  ASSERT_EQ(remote_->writes, 0U);
  // The pre-write check sees the budget reached: this output goes remote and
  // starts the asynchronous migration of the existing local SST.
  ASSERT_OK(db_->Put(WriteOptions(), budget_cf_, "c", std::string(8192, 'c')));
  ASSERT_OK(db_->Flush(FlushOptions(), budget_cf_));
  ASSERT_OK(WaitForSstDrain(db_->GetFileSystem(), "", 10000, &drained));
  ASSERT_FALSE(drained.draining);
  ASSERT_FALSE(drained.remote_only);
  ASSERT_EQ(drained.active_bytes, 0U);
  ASSERT_EQ(local_->writes, 1U);
  ASSERT_EQ(remote_->writes, 2U);
  ASSERT_OK(
      db_->SetOptions(budget_cf_, {{"sst_local_storage_budget", "1048576"}}));
  ASSERT_OK(db_->Put(WriteOptions(), budget_cf_, "b", std::string(8192, 'b')));
  ASSERT_OK(db_->Flush(FlushOptions(), budget_cf_));
  ASSERT_EQ(local_->writes, 2U);
  CloseBudgetDb();
  ASSERT_NO_FATAL_FAILURE(OpenBudgetDb());
  for (const auto* key : {"a", "b", "c"}) {
    std::string value;
    ASSERT_OK(db_->Get(ReadOptions(), budget_cf_, key, &value));
    ASSERT_EQ(value, std::string(8192, key[0]));
  }
}

TEST_F(TieredSstTest, SstPlacementIsIndependentOfDeltaAcceleration) {
  for (bool accelerated : {false, true}) {
    for (bool local : {false, true}) {
      SCOPED_TRACE(accelerated);
      SCOPED_TRACE(local);
      options_.enable_delta_cf_acceleration = accelerated;
      const std::string path = "/db/policy-" + std::to_string(accelerated) +
                               "-" + std::to_string(local);
      options_.sst_local_storage_budget = 0;
      DB* raw = nullptr;
      ASSERT_OK(DB::Open(options_, path, &raw));
      db_.reset(raw);
      ColumnFamilyOptions cf(options_);
      cf.sst_local_storage = local;
      std::vector<ColumnFamilyDescriptor> descriptors{
          {kDefaultColumnFamilyName, ColumnFamilyOptions(options_)}};
      std::vector<ColumnFamilyHandle*> handles;
      auto close = [&] {
        for (auto* handle : handles) delete handle;
        handles.clear();
        db_.reset();
      };
      auto guard = MakeScopeGuard(close);
      for (const auto* name : {"index", "delta", "cudesc"}) {
        ColumnFamilyHandle* handle = nullptr;
        ASSERT_OK(db_->CreateColumnFamily(cf, name, &handle));
        handles.push_back(handle);
        descriptors.emplace_back(name, cf);
      }
      for (int phase = 0; phase < 3; ++phase) {
        for (auto* handle : handles) {
          if (handle->GetName() == kDefaultColumnFamilyName) continue;
          if (phase == 2) {
            ASSERT_OK(db_->SetOptions(
                handle, {{"sst_local_storage", local ? "false" : "true"}}));
          }
          const bool expected_local = phase == 2 ? !local : local;
          const auto effective = db_->GetOptions(handle);
          ASSERT_EQ(effective.sst_local_storage, expected_local);
          if (handle->GetName() == "delta") {
            ASSERT_EQ(effective.enable_delta_local_lifecycle, accelerated);
          }
          const auto local_before = local_->writes.load();
          const auto remote_before = remote_->writes.load();
          std::string key(28, '\0');
          key[19] = static_cast<char>(phase + 1);
          key[27] = 1;
          ASSERT_OK(db_->Put(WriteOptions(), handle, key, "payload"));
          ASSERT_OK(db_->Flush(FlushOptions(), handle));
          ASSERT_EQ(local_->writes.load() - local_before,
                    expected_local ? 1U : 0U);
          ASSERT_EQ(remote_->writes.load() - remote_before,
                    expected_local ? 0U : 1U);
          std::string value;
          key[19] = 1;
          ASSERT_OK(db_->Get(ReadOptions(), handle, key, &value));
          ASSERT_EQ(value, "payload");
        }
        if (phase == 0) {
          close();
          ASSERT_OK(DB::Open(options_, path, descriptors, &handles, &raw));
          db_.reset(raw);
        }
      }
    }
  }
}

TEST_F(TieredSstTest, PerCfBudgetsAreIndependentOfNames) {
  ASSERT_EQ(kDefaultDeltaSstLocalStorageBudget, uint64_t{20} << 30);
  ASSERT_EQ(kDefaultIndexSstLocalStorageBudget, uint64_t{20} << 30);
  ASSERT_EQ(kDefaultCudescSstLocalStorageBudget, uint64_t{10} << 30);
  ASSERT_NO_FATAL_FAILURE(Open());
  std::vector<ColumnFamilyHandle*> handles;
  std::vector<ColumnFamilyDescriptor> descriptors{
      {kDefaultColumnFamilyName, ColumnFamilyOptions(options_)}};
  auto close = [&] {
    for (auto* handle : handles) delete handle;
    handles.clear();
    db_.reset();
  };
  auto guard = MakeScopeGuard(close);
  for (const auto* name : {"alpha", "beta", "gamma"}) {
    ColumnFamilyOptions cf(options_);
    cf.sst_local_storage = true;
    cf.sst_local_storage_budget = 1;
    ColumnFamilyHandle* handle = nullptr;
    ASSERT_OK(db_->CreateColumnFamily(cf, name, &handle));
    handles.push_back(handle);
    descriptors.emplace_back(name, cf);
  }
  for (int phase = 0; phase < 4; ++phase) {
    for (auto* handle : handles) {
      if (handle->GetName() == kDefaultColumnFamilyName) continue;
      ASSERT_EQ(db_->GetOptions(handle).sst_local_storage_budget,
                phase == 3 ? 0U : 1U);
      const auto local_before = local_->writes.load();
      const auto remote_before = remote_->writes.load();
      std::string key(28, '\0');
      key[19] = static_cast<char>(phase + 1);
      key[27] = 1;
      ASSERT_OK(db_->Put(WriteOptions(), handle, key, "payload"));
      ASSERT_OK(db_->Flush(FlushOptions(), handle));
      // Phase 0 and 2 start below the budget and write local. Phase 1 sees
      // the previous local SST, writes this output remote, and drains the old
      // one. Phase 3 has no budget limit and writes local again.
      ASSERT_EQ(local_->writes.load() - local_before,
                phase == 1 ? 0U : 1U);
      SstDrainStatus drained;
      ASSERT_OK(WaitForSstDrain(db_->GetFileSystem(), "", 10000, &drained));
      ASSERT_EQ(remote_->writes.load() - remote_before,
                phase == 1 ? 2U : 0U);
      std::string value;
      key[19] = 1;
      ASSERT_OK(db_->Get(ReadOptions(), handle, key, &value));
      ASSERT_EQ(value, "payload");
    }
    if (phase == 1 || phase == 2) {
      close();
      fs_.reset();
      fs_ = NewTieredSstFileSystem(remote_, local_);
      if (phase == 2) {
        for (auto& descriptor : descriptors) {
          descriptor.options.sst_local_storage_budget = 0;
        }
      }
      DB* raw = nullptr;
      ASSERT_OK(DB::Open(options_, "/db", descriptors, &handles, &raw));
      db_.reset(raw);
    }
  }
}

TEST_F(TieredSstTest, RoutingDefaultsToEnabledAndUnlimited) {
  ASSERT_TRUE(DBOptions().enable_sst_tiering);
  ASSERT_TRUE(ColumnFamilyOptions().sst_local_storage);
  ASSERT_EQ(ColumnFamilyOptions().sst_local_storage_budget, 0U);
  ASSERT_NO_FATAL_FAILURE(Open());
  ASSERT_OK(db_->Put(WriteOptions(), "key", "value"));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_EQ(local_->writes, 1U);
  ASSERT_EQ(remote_->writes, 0U);
}

TEST_F(TieredSstTest, LocalStorageFallsBackWhenTieringExplicitlyDisabled) {
  options_.enable_sst_tiering = false;
  options_.sst_local_storage = true;
  ASSERT_NO_FATAL_FAILURE(Open());
  ASSERT_FALSE(db_->GetOptions().sst_local_storage);
  ASSERT_OK(db_->Put(WriteOptions(), "key", "value"));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_EQ(local_->writes, 0U);
  ASSERT_EQ(remote_->writes, 1U);
}

TEST_F(TieredSstTest, LocalBudgetRequiresRoutingFilesystem) {
  options_.enable_sst_tiering = false;
  options_.sst_local_storage_budget = 1U << 20;
  DB* raw = nullptr;
  ASSERT_TRUE(DB::Open(options_, "/db", &raw).IsInvalidArgument());
  ASSERT_EQ(raw, nullptr);
}

TEST_F(TieredSstTest, ExplicitTieredEnvSupportsLocalPlacement) {
  auto env = NewCompositeEnv(fs_);
  options_.env = env.get();
  options_.enable_sst_tiering = false;
  options_.enable_delta_cf_acceleration = false;
  ASSERT_NO_FATAL_FAILURE(Open());
  ColumnFamilyOptions cf(options_);
  cf.sst_local_storage = true;
  ColumnFamilyHandle* handle = nullptr;
  ASSERT_OK(db_->CreateColumnFamily(cf, "delta", &handle));
  auto guard = MakeScopeGuard([&] {
    delete handle;
    db_.reset();
  });
  ASSERT_OK(db_->Put(WriteOptions(), handle, std::string(28, '\0'), "value"));
  ASSERT_OK(db_->Flush(FlushOptions(), handle));
  ASSERT_EQ(local_->writes, 1U);
  ASSERT_EQ(remote_->writes, 0U);
}

TEST_F(TieredSstTest, DeltaLifecycleProfileIsOptInAndKeepsCheckpointContract) {
  ASSERT_NO_FATAL_FAILURE(Open());
  ColumnFamilyOptions delta(options_);
  delta.enable_delta_local_lifecycle = true;
  delta.sst_local_storage = true;
  delta.sst_local_storage_budget = 1U << 20;
  ColumnFamilyHandle* handle = nullptr;
  ASSERT_OK(db_->CreateColumnFamily(delta, "delta", &handle));
  auto guard = MakeScopeGuard([&] { delete handle; });
  auto effective = db_->GetOptions(handle);
  ASSERT_TRUE(effective.sst_local_storage);
  ASSERT_GE(effective.max_write_buffer_number, 3);
  ASSERT_GE(effective.min_write_buffer_number_to_merge, 2);
  ASSERT_EQ(effective.experimental_mempurge_threshold,
            delta.experimental_mempurge_threshold);
  ASSERT_TRUE(db_->GetOptions().sst_local_storage);
  const std::string key(28, '\0');
  ASSERT_OK(db_->Put(WriteOptions(), handle, key, "payload"));
  ASSERT_OK(db_->Flush(FlushOptions(), handle));
  ASSERT_EQ(local_->writes, 1U);
  std::string value;
  ASSERT_OK(db_->Get(ReadOptions(), handle, key, &value));
  ASSERT_EQ(value, "payload");
}

std::string DeltaBinaryKeyForTest(uint64_t cu, uint32_t offset,
                                  uint64_t event = 1) {
  std::string key(28, '\0');
  key[3] = 1;
  key[7] = 2;
  for (unsigned i = 0; i < 8; ++i)
    key[20 + i] = static_cast<char>(event >> (56 - 8 * i));
  for (unsigned i = 0; i < 8; ++i)
    key[8 + i] = static_cast<char>(cu >> (56 - 8 * i));
  for (unsigned i = 0; i < 4; ++i)
    key[16 + i] = static_cast<char>(offset >> (24 - 8 * i));
  return key;
}

// Small/consume-only candidates intentionally wait for two identical input
// observations. Drive that quiet-tail protocol without wall-clock sleeps;
// byte-profitable candidates may already schedule on the first sweep.
void RunDeltaQuietSweeps(DBImpl* impl) {
  impl->SweepDeltaReclamation();
  impl->SweepDeltaReclamation();
}

class DeltaFlushProjectionTest : public TieredSstTest {
 protected:
  void OpenProjection() {
    options_.memtable_factory = std::make_shared<DeltaCuMemTableFactory>();
    options_.enable_delta_local_lifecycle = true;
    options_.flush_verify_memtable_count = true;
    ASSERT_NO_FATAL_FAILURE(Open());
  }
  void ExpectEntries(uint64_t entries, uint64_t deletions) {
    TablePropertiesCollection props;
    ASSERT_OK(db_->GetPropertiesOfAllTables(&props));
    uint64_t actual_entries = 0, actual_deletions = 0;
    for (const auto& item : props) {
      actual_entries += item.second->num_entries;
      actual_deletions += item.second->num_deletions;
    }
    EXPECT_EQ(entries, actual_entries);
    EXPECT_EQ(deletions, actual_deletions);
  }
};

TEST(DeltaCuDataDirectoryTest, OffsetFencesSelectInteriorDataBlock) {
  DeltaCuDirectoryNode data, consumption;
  data.consumption = false;
  for (uint32_t block = 0; block < 3; ++block) {
    DeltaCuPage page;
    const InternalKey first(DeltaBinaryKeyForTest(91, block * 100), 1, kTypeValue);
    const InternalKey last(DeltaBinaryKeyForTest(91, block * 100 + 79), 1, kTypeValue);
    memcpy(page.first.data(), first.Encode().data(), 36);
    memcpy(page.last.data(), last.Encode().data(), 36);
    page.handle = BlockHandle(100 + block * 100, 32);
    data.pages.push_back(page);
  }
  std::string encoded;
  DeltaCuJointDirectory::EncodeTo(data, consumption, &encoded);
  DeltaCuJointDirectory directory;
  ASSERT_OK(directory.DecodeFrom(encoded, 1000));
  DeltaCuConsumePages::Lookup lookup;
  size_t index;
  for (const auto& test : {std::make_pair(250U, 2U),
                            std::make_pair(90U, 1U),
                            std::make_pair(280U, 3U)}) {
    ASSERT_OK(directory.data.FindBound(nullptr, ReadOptions(),
        DeltaBinaryKeyForTest(91, test.first), false, true,
        kDisableGlobalSequenceNumber, 0, SIZE_MAX, &lookup, &index));
    ASSERT_EQ(test.second, index);
  }
}

TEST_F(DeltaFlushProjectionTest, PersistedOffsetDirectoryReadsInsideLargeCu) {
  options_.compression = kNoCompression;
  options_.write_buffer_size = 8U << 20;
  BlockBasedTableOptions table;
  table.block_size = 1024;
  table.block_cache = NewLRUCache(8U << 20);
  options_.table_factory.reset(NewBlockBasedTableFactory(table));
  ASSERT_NO_FATAL_FAILURE(OpenProjection());
  constexpr uint32_t rows = 4096;
  WriteBatch batch;
  for (uint32_t row = 0; row < rows; ++row)
    ASSERT_OK(batch.Put(DeltaBinaryKeyForTest(91, row), std::string(128, 'v')));
  ASSERT_OK(db_->Write(WriteOptions(), &batch));
  // Pin a real pre-delete version so flush must retain the consume page.
  // A deletion of an absent key can be eliminated by no-older-data proof.
  const Snapshot* before_delete = db_->GetSnapshot();
  auto release_snapshot =
      MakeScopeGuard([&] { db_->ReleaseSnapshot(before_delete); });
  WriteBatch consumes;
  for (uint32_t row = 0; row < rows; ++row)
    ASSERT_OK(consumes.Delete(DeltaBinaryKeyForTest(91, row)));
  ASSERT_OK(db_->Write(WriteOptions(), &consumes));
  ASSERT_OK(db_->Flush(FlushOptions()));
  TablePropertiesCollection properties;
  ASSERT_OK(db_->GetPropertiesOfAllTables(&properties));
  ASSERT_EQ(2U, properties.size());  // DATA and consume SSTs are independent.
  DeltaCuJointDirectory directory;
  bool found_data_directory = false;
  for (auto it = properties.begin(); it != properties.end(); ++it) {
    auto candidate = it->second->user_collected_properties.find(
        DeltaCuJointDirectory::kProperty);
    if (candidate == it->second->user_collected_properties.end()) continue;
    DeltaCuJointDirectory decoded;
    ASSERT_OK(decoded.DecodeFrom(candidate->second, UINT64_MAX));
    if (decoded.data.NumPages() == 0) continue;
    directory = std::move(decoded);
    found_data_directory = true;
    break;
  }
  ASSERT_TRUE(found_data_directory);
  ASSERT_GT(directory.data.NumPages(), 128U);
  ASSERT_GT(directory.data.root().height, 0U);
  // Warm DATA blocks and their immutable persisted directory nodes.
  ReadOptions old;
  old.snapshot = before_delete;
  std::unique_ptr<Iterator> scan(db_->NewIterator(old));
  uint32_t count = 0;
  for (scan->SeekToFirst(); scan->Valid(); scan->Next()) ++count;
  ASSERT_OK(scan->status());
  ASSERT_EQ(rows, count);
  scan.reset();
  std::string value;
  for (uint32_t row = 1; row < rows; row += 31) {
    ASSERT_OK(db_->Get(old, DeltaBinaryKeyForTest(91, row), &value));
    ASSERT_EQ(std::string(128, 'v'), value);
  }
}

TEST_F(DeltaFlushProjectionTest,
       RetainedVersionsReverseScanRejoinsAnchoredDataBlocks) {
  // More than max_sequential_skip_in_iterations versions per exact key makes
  // DBIter reseek forwards while serving Prev(). Keep every version observable
  // and span many data blocks and more than one memtable generation.
  options_.write_buffer_size = 8U << 20;
  ASSERT_NO_FATAL_FAILURE(OpenProjection());
  constexpr unsigned kRows = 4096;
  constexpr unsigned kVersions = 32;
  std::vector<const Snapshot*> snapshots;
  auto release = MakeScopeGuard([&] {
    for (const auto* snapshot : snapshots) db_->ReleaseSnapshot(snapshot);
  });
  for (unsigned wave = 0; wave < kVersions; ++wave) {
    WriteBatch batch;
    for (unsigned row = 0; row < kRows; ++row)
      ASSERT_OK(batch.Put(DeltaBinaryKeyForTest(1000, row),
                          std::string(128, static_cast<char>(wave + 1))));
    ASSERT_OK(db_->Write(WriteOptions(), &batch));
    snapshots.push_back(db_->GetSnapshot());
  }
  WriteBatch consumes;
  for (unsigned row = 0; row < kRows; ++row)
    ASSERT_OK(consumes.Delete(DeltaBinaryKeyForTest(1000, row)));
  ASSERT_OK(db_->Write(WriteOptions(), &consumes));
  ASSERT_OK(db_->Flush(FlushOptions()));
  for (unsigned wave = 0; wave < kVersions; ++wave) {
    ReadOptions read;
    read.snapshot = snapshots[wave];
    for (unsigned row = 0; row < kRows; ++row) {
      std::string value;
      ASSERT_OK(db_->Get(read, DeltaBinaryKeyForTest(1000, row), &value));
      ASSERT_EQ(value, std::string(128, static_cast<char>(wave + 1)));
    }
  }
  ReadOptions read;
  read.snapshot = snapshots.back();
  unsigned anchor_hits = 0;
  auto clear_callbacks = MakeScopeGuard([&] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  SyncPoint::GetInstance()->SetCallBack(
      "DeltaCuTableReader::IteratorDataDirectory:Hit",
      [&](void*) { ++anchor_hits; });
  SyncPoint::GetInstance()->EnableProcessing();
  std::unique_ptr<Iterator> iterator(db_->NewIterator(read));
  for (int row = kRows - 1, first = 1; row >= 0; --row) {
    if (first) {
      iterator->SeekToLast();
      first = 0;
    } else {
      iterator->Prev();
    }
    ASSERT_TRUE(iterator->Valid())
        << row << ": " << iterator->status().ToString();
    ASSERT_EQ(iterator->key().ToString(), DeltaBinaryKeyForTest(1000, row))
        << row;
    ASSERT_EQ(iterator->value(), std::string(128, char(kVersions))) << row;
  }
  iterator->Prev();
  ASSERT_FALSE(iterator->Valid());
  ASSERT_OK(iterator->status());
  // Exercise ordinary seek entry points after an anchored forward reseek,
  // including a forward/backward direction switch on the same iterator.
  for (unsigned row = 1; row + 1 < kRows; row += 127) {
    const auto key = DeltaBinaryKeyForTest(1000, row);
    iterator->Seek(key);
    ASSERT_TRUE(iterator->Valid());
    ASSERT_EQ(iterator->key(), key);
    iterator->Next();
    ASSERT_TRUE(iterator->Valid());
    ASSERT_EQ(iterator->key(), DeltaBinaryKeyForTest(1000, row + 1));
    iterator->Prev();
    ASSERT_TRUE(iterator->Valid());
    ASSERT_EQ(iterator->key(), key);
    iterator->SeekForPrev(key);
    ASSERT_TRUE(iterator->Valid());
    ASSERT_EQ(iterator->key(), key);
    ASSERT_EQ(iterator->value(), std::string(128, char(kVersions)));
    iterator->SeekToLast();
    ASSERT_TRUE(iterator->Valid());
    ASSERT_EQ(iterator->key(), DeltaBinaryKeyForTest(1000, kRows - 1));
  }
  // User keys split over multiple blocks must retain the native fallback.
  // Interior-only directory hits are checked by the dedicated routing tests.
  ASSERT_OK(iterator->status());
  iterator.reset();
  for (const auto* snapshot : snapshots) db_->ReleaseSnapshot(snapshot);
  snapshots.clear();
  CompactRangeOptions compact;
  compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(compact, nullptr, nullptr));
  db_.reset();
  ASSERT_NO_FATAL_FAILURE(Open());
  iterator.reset(db_->NewIterator(ReadOptions()));
  iterator->SeekToFirst();
  ASSERT_FALSE(iterator->Valid());
  ASSERT_OK(iterator->status());
  iterator.reset();
  ASSERT_OK(db_->VerifyChecksum());
}

TEST_F(DeltaFlushProjectionTest, ConsumedHistoryCreatesNoSst) {
  ASSERT_NO_FATAL_FAILURE(OpenProjection());
  for (unsigned row = 0; row < 512; ++row)
    ASSERT_OK(db_->Put(WriteOptions(), DeltaBinaryKeyForTest(9, row), "value"));
  for (unsigned row = 0; row < 512; ++row)
    ASSERT_OK(db_->Delete(WriteOptions(), DeltaBinaryKeyForTest(9, row)));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_NO_FATAL_FAILURE(ExpectEntries(0, 0));
  ASSERT_OK(db_->VerifyChecksum());
  db_.reset();
  ASSERT_NO_FATAL_FAILURE(Open());
  std::string value;
  for (unsigned row : {0U, 255U, 511U})
    ASSERT_TRUE(db_->Get(ReadOptions(), DeltaBinaryKeyForTest(9, row), &value)
                    .IsNotFound());
  ASSERT_NO_FATAL_FAILURE(ExpectEntries(0, 0));
}

TEST_F(DeltaFlushProjectionTest, SameCuDisjointConsumeRangeNeedsNoTombstone) {
  ASSERT_NO_FATAL_FAILURE(OpenProjection());
  for (unsigned row = 0; row < 4; ++row)
    ASSERT_OK(db_->Put(WriteOptions(), DeltaBinaryKeyForTest(9, row), "old"));
  ASSERT_OK(db_->Flush(FlushOptions()));
  for (unsigned row = 1024; row < 1056; ++row) {
    ASSERT_OK(db_->Put(WriteOptions(), DeltaBinaryKeyForTest(9, row), "new"));
    ASSERT_OK(db_->Delete(WriteOptions(), DeltaBinaryKeyForTest(9, row)));
  }
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_NO_FATAL_FAILURE(ExpectEntries(4, 0));
  db_.reset();
  ASSERT_NO_FATAL_FAILURE(Open());
  for (unsigned row = 0; row < 1056; ++row) {
    std::string value;
    const auto status =
        db_->Get(ReadOptions(), DeltaBinaryKeyForTest(9, row), &value);
    if (row < 4) {
      ASSERT_OK(status);
      ASSERT_EQ(value, "old");
    } else {
      ASSERT_TRUE(status.IsNotFound()) << row;
    }
  }
  ASSERT_OK(db_->VerifyChecksum());
}

TEST_F(DeltaFlushProjectionTest, ExistingInteriorKeyKeepsItsDeletionEvidence) {
  ASSERT_NO_FATAL_FAILURE(OpenProjection());
  ASSERT_OK(db_->Put(WriteOptions(), DeltaBinaryKeyForTest(9, 500), "old"));
  ASSERT_OK(db_->Flush(FlushOptions()));
  for (unsigned row = 0; row < 1024; ++row)
    ASSERT_OK(db_->Delete(WriteOptions(), DeltaBinaryKeyForTest(9, row)));
  ASSERT_OK(db_->Flush(FlushOptions()));
  // Native writes assign one sequence per row. The 1023 disjoint point units
  // can disappear; the unit protecting the old offset must remain.
  ASSERT_NO_FATAL_FAILURE(ExpectEntries(2, 1));
  db_.reset();
  ASSERT_NO_FATAL_FAILURE(Open());
  std::string value;
  ASSERT_TRUE(db_->Get(ReadOptions(), DeltaBinaryKeyForTest(9, 500), &value)
                  .IsNotFound());
  ASSERT_OK(db_->VerifyChecksum());
}

TEST_F(DeltaFlushProjectionTest,
       InterleavedEventsUseExactKeyAbsenceOnGenericFlush) {
  ASSERT_NO_FATAL_FAILURE(OpenProjection());
  for (unsigned row = 0; row < 4; ++row)
    ASSERT_OK(db_->Put(WriteOptions(), DeltaBinaryKeyForTest(9, row), "old"));
  ASSERT_OK(db_->Flush(FlushOptions()));
  for (unsigned event = 1; event <= 2; ++event) {
    for (unsigned row = 1024; row < 1056; ++row)
      ASSERT_OK(db_->Put(WriteOptions(), DeltaBinaryKeyForTest(9, row, event),
                         "new"));
    for (unsigned row = 1024; row < 1056; ++row)
      ASSERT_OK(
          db_->Delete(WriteOptions(), DeltaBinaryKeyForTest(9, row, event)));
  }
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_NO_FATAL_FAILURE(ExpectEntries(4, 0));
  db_.reset();
  ASSERT_NO_FATAL_FAILURE(Open());
  for (unsigned event = 1; event <= 2; ++event)
    for (unsigned row = 1024; row < 1056; ++row) {
      std::string value;
      ASSERT_TRUE(
          db_->Get(ReadOptions(), DeltaBinaryKeyForTest(9, row, event), &value)
              .IsNotFound());
    }
  ASSERT_OK(db_->VerifyChecksum());
}

TEST_F(DeltaFlushProjectionTest, SameOffsetDifferentEventKeepsItsOldSstValue) {
  ASSERT_NO_FATAL_FAILURE(OpenProjection());
  ASSERT_OK(db_->Put(WriteOptions(), DeltaBinaryKeyForTest(9, 7, 2), "event2"));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_OK(db_->Put(WriteOptions(), DeltaBinaryKeyForTest(9, 7, 1), "event1"));
  ASSERT_OK(db_->Delete(WriteOptions(), DeltaBinaryKeyForTest(9, 7, 1)));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_NO_FATAL_FAILURE(ExpectEntries(1, 0));
  db_.reset();
  ASSERT_NO_FATAL_FAILURE(Open());
  std::string value;
  ASSERT_TRUE(db_->Get(ReadOptions(), DeltaBinaryKeyForTest(9, 7, 1), &value)
                  .IsNotFound());
  ASSERT_OK(db_->Get(ReadOptions(), DeltaBinaryKeyForTest(9, 7, 2), &value));
  ASSERT_EQ(value, "event2");
  ASSERT_OK(db_->VerifyChecksum());
}

TEST_F(DeltaFlushProjectionTest,
       SameCuDisjointRangeStillKeepsSnapshotPayloadAndDelete) {
  ASSERT_NO_FATAL_FAILURE(OpenProjection());
  ASSERT_OK(db_->Put(WriteOptions(), DeltaBinaryKeyForTest(9, 0), "old"));
  ASSERT_OK(db_->Flush(FlushOptions()));
  for (unsigned row = 1024; row < 1032; ++row)
    ASSERT_OK(db_->Put(WriteOptions(), DeltaBinaryKeyForTest(9, row), "new"));
  const Snapshot* snapshot = db_->GetSnapshot();
  auto release = MakeScopeGuard([&] {
    if (snapshot) db_->ReleaseSnapshot(snapshot);
  });
  for (unsigned row = 1024; row < 1032; ++row)
    ASSERT_OK(db_->Delete(WriteOptions(), DeltaBinaryKeyForTest(9, row)));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_NO_FATAL_FAILURE(ExpectEntries(17, 8));
  ReadOptions old;
  old.snapshot = snapshot;
  for (unsigned row = 1024; row < 1032; ++row) {
    std::string value;
    ASSERT_OK(db_->Get(old, DeltaBinaryKeyForTest(9, row), &value));
    ASSERT_EQ(value, "new");
    ASSERT_TRUE(db_->Get(ReadOptions(), DeltaBinaryKeyForTest(9, row), &value)
                    .IsNotFound());
  }
  db_->ReleaseSnapshot(snapshot);
  snapshot = nullptr;
  CompactRangeOptions compact;
  compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(compact, nullptr, nullptr));
  db_.reset();
  ASSERT_NO_FATAL_FAILURE(Open());
  std::string value;
  ASSERT_OK(db_->Get(ReadOptions(), DeltaBinaryKeyForTest(9, 0), &value));
  ASSERT_EQ(value, "old");
  for (unsigned row = 1024; row < 1032; ++row)
    ASSERT_TRUE(db_->Get(ReadOptions(), DeltaBinaryKeyForTest(9, row), &value)
                    .IsNotFound());
  ASSERT_OK(db_->VerifyChecksum());
}

TEST_F(DeltaFlushProjectionTest, OlderRangeTombstoneBlocksExactAbsenceProof) {
  ASSERT_NO_FATAL_FAILURE(OpenProjection());
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                             DeltaBinaryKeyForTest(9, 0),
                             DeltaBinaryKeyForTest(9, 2048)));
  ASSERT_OK(db_->Flush(FlushOptions()));
  const auto key = DeltaBinaryKeyForTest(9, 1024);
  ASSERT_OK(db_->Put(WriteOptions(), key, "transient"));
  ASSERT_OK(db_->Delete(WriteOptions(), key));
  unsigned probes = 0, absences = 0;
  SyncPoint::GetInstance()->SetCallBack("BuildTable::DeltaExactRangeProbe",
                                        [&](void*) { ++probes; });
  SyncPoint::GetInstance()->SetCallBack("BuildTable::DeltaExactRangeAbsence",
                                        [&](void*) { ++absences; });
  auto clear = MakeScopeGuard([&] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_GT(probes, 0U);
  ASSERT_EQ(0U, absences);
  TablePropertiesCollection props;
  ASSERT_OK(db_->GetPropertiesOfAllTables(&props));
  uint64_t point_deletes = 0, range_deletes = 0;
  for (const auto& file : props) {
    point_deletes +=
        file.second->num_deletions - file.second->num_range_deletions;
    range_deletes += file.second->num_range_deletions;
  }
  ASSERT_EQ(1U, point_deletes);
  ASSERT_EQ(1U, range_deletes);
  db_.reset();
  ASSERT_NO_FATAL_FAILURE(Open());
  std::string value;
  ASSERT_TRUE(db_->Get(ReadOptions(), key, &value).IsNotFound());
  ASSERT_OK(db_->VerifyChecksum());
}

TEST_F(DeltaFlushProjectionTest, SameCuExactAbsenceCannotOverrideUnknownValue) {
  class Checker : public SnapshotChecker {
   public:
    SequenceNumber unknown = 0;
    bool UseCustomJobSnapshot() const override { return true; }
    bool HasStableTerminalKeyStates() const override { return true; }
    SequenceNumber GetCustomJobSnapshotSequenceNumber() const override {
      return kMaxSequenceNumber;
    }
    KeyState GetKeyState(SequenceNumber seq, SequenceNumber) const override {
      return seq == unknown ? KeyState::kUnknown
                            : KeyState::kCommittedAndInJobSnapshot;
    }
    SnapshotCheckerResult CheckInSnapshot(SequenceNumber seq,
                                          SequenceNumber) const override {
      return seq == unknown ? SnapshotCheckerResult::kNotInSnapshot
                            : SnapshotCheckerResult::kInSnapshot;
    }
  };
  ASSERT_NO_FATAL_FAILURE(OpenProjection());
  ASSERT_OK(db_->Put(WriteOptions(), DeltaBinaryKeyForTest(9, 0), "seed"));
  ASSERT_OK(db_->Flush(FlushOptions()));
  auto* checker = new Checker;
  static_cast<DBImpl*>(db_->GetRootDB())->SetSnapshotChecker(checker);
  const auto key = DeltaBinaryKeyForTest(9, 1024);
  ASSERT_OK(db_->Put(WriteOptions(), key, "unknown"));
  checker->unknown = db_->GetLatestSequenceNumber();
  ASSERT_OK(db_->Delete(WriteOptions(), key));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_NO_FATAL_FAILURE(ExpectEntries(3, 1));
  std::string value;
  ASSERT_TRUE(db_->Get(ReadOptions(), key, &value).IsNotFound());
  ASSERT_OK(db_->Get(ReadOptions(), DeltaBinaryKeyForTest(9, 0), &value));
  ASSERT_EQ("seed", value);
  ASSERT_OK(db_->VerifyChecksum());
}

TEST_F(DeltaFlushProjectionTest, RepeatedOverlapUsesPinnedFileBounds) {
  ASSERT_NO_FATAL_FAILURE(OpenProjection());
  unsigned cached = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "BuildTable::DeltaExactRangeCachedOverlap", [&](void*) { ++cached; });
  auto clear = MakeScopeGuard([&] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  SyncPoint::GetInstance()->EnableProcessing();
  for (bool bottommost : {false, true}) {
    const unsigned cu = bottommost ? 10 : 9;
    for (unsigned row = 0; row < 32; ++row)
      ASSERT_OK(
          db_->Put(WriteOptions(), DeltaBinaryKeyForTest(cu, row), "old"));
    ASSERT_OK(db_->Flush(FlushOptions()));
    if (bottommost) {
      CompactRangeOptions compact;
      compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
      ASSERT_OK(db_->CompactRange(compact, nullptr, nullptr));
    }
    cached = 0;
    for (unsigned row = 0; row < 32; ++row)
      ASSERT_OK(db_->Delete(WriteOptions(), DeltaBinaryKeyForTest(cu, row)));
    ASSERT_OK(db_->Flush(FlushOptions()));
    ASSERT_GT(cached,
              0U);  // Exercise both unordered L0 and sorted lower levels.
    ASSERT_NO_FATAL_FAILURE(ExpectEntries(64, 32));
    for (unsigned row = 0; row < 32; ++row) {
      std::string value;
      ASSERT_TRUE(
          db_->Get(ReadOptions(), DeltaBinaryKeyForTest(cu, row), &value)
              .IsNotFound());
    }
  }
  db_.reset();
  ASSERT_NO_FATAL_FAILURE(Open());
  for (unsigned cu : {9, 10})
    for (unsigned row = 0; row < 32; ++row) {
      std::string value;
      ASSERT_TRUE(
          db_->Get(ReadOptions(), DeltaBinaryKeyForTest(cu, row), &value)
              .IsNotFound());
    }
  ASSERT_OK(db_->VerifyChecksum());
}

TEST_F(DeltaFlushProjectionTest, MixedCuOverlapKeepsOnlyRequiredTombstones) {
  ASSERT_NO_FATAL_FAILURE(OpenProjection());
  ASSERT_OK(db_->Put(WriteOptions(), DeltaBinaryKeyForTest(20, 0), "old"));
  ASSERT_OK(db_->Put(WriteOptions(), DeltaBinaryKeyForTest(20, 1), "survivor"));
  ASSERT_OK(db_->Flush(FlushOptions()));
  for (uint64_t cu : {10U, 20U, 30U}) {
    ASSERT_OK(db_->Put(WriteOptions(), DeltaBinaryKeyForTest(cu, 0), "new"));
    ASSERT_OK(db_->Delete(WriteOptions(), DeltaBinaryKeyForTest(cu, 0)));
  }
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_NO_FATAL_FAILURE(ExpectEntries(3, 1));
  db_.reset();
  ASSERT_NO_FATAL_FAILURE(Open());
  std::string value;
  for (uint64_t cu : {10U, 20U, 30U})
    ASSERT_TRUE(db_->Get(ReadOptions(), DeltaBinaryKeyForTest(cu, 0), &value)
                    .IsNotFound());
  ASSERT_OK(db_->Get(ReadOptions(), DeltaBinaryKeyForTest(20, 1), &value));
  ASSERT_EQ("survivor", value);
  CompactRangeOptions compact;
  compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(compact, nullptr, nullptr));
  ASSERT_NO_FATAL_FAILURE(ExpectEntries(1, 0));
}

TEST_F(DeltaFlushProjectionTest, SeparateChannelsPreserveBothSstKeyBounds) {
  ASSERT_NO_FATAL_FAILURE(OpenProjection());
  for (uint64_t cu : {10U, 40U})
    ASSERT_OK(db_->Put(WriteOptions(), DeltaBinaryKeyForTest(cu, 0), "old"));
  ASSERT_OK(db_->Flush(FlushOptions()));
  for (uint64_t cu : {10U, 40U})
    ASSERT_OK(db_->Delete(WriteOptions(), DeltaBinaryKeyForTest(cu, 0)));
  for (uint64_t cu : {20U, 60U})
    ASSERT_OK(
        db_->Put(WriteOptions(), DeltaBinaryKeyForTest(cu, 0), "survivor"));
  ASSERT_OK(db_->Flush(FlushOptions()));
  auto verify = [&] {
    std::string value;
    for (uint64_t cu : {10U, 40U})
      ASSERT_TRUE(db_->Get(ReadOptions(), DeltaBinaryKeyForTest(cu, 0), &value)
                      .IsNotFound());
    for (uint64_t cu : {20U, 60U}) {
      ASSERT_OK(db_->Get(ReadOptions(), DeltaBinaryKeyForTest(cu, 0), &value));
      ASSERT_EQ("survivor", value);
    }
    ASSERT_OK(db_->VerifyChecksum());
  };
  ASSERT_NO_FATAL_FAILURE(verify());
  db_.reset();
  ASSERT_NO_FATAL_FAILURE(Open());
  ASSERT_NO_FATAL_FAILURE(verify());
  CompactRangeOptions compact;
  compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(compact, nullptr, nullptr));
  ASSERT_NO_FATAL_FAILURE(verify());
}

TEST_F(DeltaFlushProjectionTest, SnapshotRetainsConsumedValueAndDeletion) {
  ASSERT_NO_FATAL_FAILURE(OpenProjection());
  const auto key = DeltaBinaryKeyForTest(9, 255);
  ASSERT_OK(db_->Put(WriteOptions(), key, "pinned"));
  const Snapshot* snapshot = db_->GetSnapshot();
  ASSERT_OK(db_->Delete(WriteOptions(), key));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ReadOptions read;
  read.snapshot = snapshot;
  std::string value;
  ASSERT_OK(db_->Get(read, key, &value));
  ASSERT_EQ("pinned", value);
  ASSERT_TRUE(db_->Get(ReadOptions(), key, &value).IsNotFound());
  ASSERT_NO_FATAL_FAILURE(ExpectEntries(2, 1));
  db_->ReleaseSnapshot(snapshot);
  CompactRangeOptions compact;
  compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(compact, nullptr, nullptr));
  ASSERT_NO_FATAL_FAILURE(ExpectEntries(0, 0));
}

TEST_F(DeltaFlushProjectionTest, DifferentEventsAndReinsertSurviveProjection) {
  ASSERT_NO_FATAL_FAILURE(OpenProjection());
  const auto consumed = DeltaBinaryKeyForTest(9, 255, 1);
  const auto other_event = DeltaBinaryKeyForTest(9, 255, 2);
  ASSERT_OK(db_->Put(WriteOptions(), consumed, "old"));
  ASSERT_OK(db_->Put(WriteOptions(), other_event, "other-event"));
  ASSERT_OK(db_->Delete(WriteOptions(), consumed));
  ASSERT_OK(db_->Put(WriteOptions(), consumed, "reinserted"));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_NO_FATAL_FAILURE(ExpectEntries(2, 0));
  db_.reset();
  ASSERT_NO_FATAL_FAILURE(Open());
  std::string value;
  ASSERT_OK(db_->Get(ReadOptions(), consumed, &value));
  ASSERT_EQ("reinserted", value);
  ASSERT_OK(db_->Get(ReadOptions(), other_event, &value));
  ASSERT_EQ("other-event", value);
}

TEST_F(DeltaFlushProjectionTest, ConsumeOnlyFlushKeepsOlderSstBarrier) {
  ASSERT_NO_FATAL_FAILURE(OpenProjection());
  const auto key = DeltaBinaryKeyForTest(UINT64_MAX, UINT32_MAX, UINT64_MAX);
  ASSERT_OK(db_->Put(WriteOptions(), key, "old-sst"));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_OK(db_->Delete(WriteOptions(), key));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_NO_FATAL_FAILURE(ExpectEntries(2, 1));
  ASSERT_OK(db_->VerifyChecksum());
  db_.reset();
  ASSERT_NO_FATAL_FAILURE(Open());
  std::string value;
  ASSERT_TRUE(db_->Get(ReadOptions(), key, &value).IsNotFound());
}

TEST_F(DeltaFlushProjectionTest, ConsumeOnlyAbsentCuCreatesNoSst) {
  ASSERT_NO_FATAL_FAILURE(OpenProjection());
  ASSERT_OK(db_->Delete(WriteOptions(),
                        DeltaBinaryKeyForTest(UINT64_MAX, UINT32_MAX)));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_NO_FATAL_FAILURE(ExpectEntries(0, 0));
  db_.reset();
  ASSERT_NO_FATAL_FAILURE(Open());
  ASSERT_NO_FATAL_FAILURE(ExpectEntries(0, 0));
}

TEST_F(DeltaFlushProjectionTest, MergeCannotCrossElidedDeletion) {
  options_.merge_operator = MergeOperators::CreateStringAppendOperator();
  ASSERT_NO_FATAL_FAILURE(OpenProjection());
  const auto key = DeltaBinaryKeyForTest(9, 255);
  ASSERT_OK(db_->Put(WriteOptions(), key, "old"));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_OK(db_->Merge(WriteOptions(), key, "discarded"));
  ASSERT_OK(db_->Delete(WriteOptions(), key));
  ASSERT_OK(db_->Merge(WriteOptions(), key, "new"));
  ASSERT_OK(db_->Flush(FlushOptions()));
  db_.reset();
  ASSERT_NO_FATAL_FAILURE(Open());
  std::string value;
  ASSERT_OK(db_->Get(ReadOptions(), key, &value));
  ASSERT_EQ("new", value);
  CompactRangeOptions compact;
  compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(compact, nullptr, nullptr));
  ASSERT_OK(db_->Get(ReadOptions(), key, &value));
  ASSERT_EQ("new", value);
}

TEST_F(DeltaFlushProjectionTest, TerminalConsumeVersionsFoldAboveOlderSst) {
  ASSERT_NO_FATAL_FAILURE(OpenProjection());
  for (unsigned row = 0; row < 128; ++row)
    ASSERT_OK(db_->Put(WriteOptions(), DeltaBinaryKeyForTest(9, row), "old"));
  ASSERT_OK(db_->Flush(FlushOptions()));
  for (unsigned version = 0; version < 8; ++version) {
    WriteBatch batch;
    for (unsigned row = 0; row < 128; ++row)
      ASSERT_OK(batch.Delete(DeltaBinaryKeyForTest(9, row)));
    ASSERT_OK(db_->Write(WriteOptions(), &batch));
  }
  ASSERT_OK(db_->Flush(FlushOptions()));
  // Every older SST key still needs its final tombstone, not eight histories.
  ASSERT_NO_FATAL_FAILURE(ExpectEntries(256, 128));
  ASSERT_OK(db_->VerifyChecksum());
  db_.reset();
  ASSERT_NO_FATAL_FAILURE(Open());
  std::string value;
  for (unsigned row : {0U, 127U}) {
    const auto status =
        db_->Get(ReadOptions(), DeltaBinaryKeyForTest(9, row), &value);
    ASSERT_TRUE(status.IsNotFound()) << status.ToString();
  }
}

TEST_F(DeltaFlushProjectionTest,
       AtomicBatchProjectsPayloadButKeepsSequencesAndWal) {
  options_.avoid_flush_during_shutdown = true;
  ASSERT_NO_FATAL_FAILURE(OpenProjection());
  const auto key = DeltaBinaryKeyForTest(5, 7);
  ASSERT_OK(db_->Put(WriteOptions(), key, "old"));
  ASSERT_OK(db_->Flush(FlushOptions()));
  const Snapshot* before = db_->GetSnapshot();
  auto release = MakeScopeGuard([&] { db_->ReleaseSnapshot(before); });
  const auto sequence = db_->GetLatestSequenceNumber();
  WriteBatch batch(0, 0, 8, 0);
  ASSERT_OK(batch.Put(key, std::string(4096, 't')));
  ASSERT_OK(batch.Delete(key));
  ASSERT_OK(batch.Put(key, "final"));
  const auto original = batch.Data().substr(WriteBatchInternal::kHeader);
  auto clear_sync = MakeScopeGuard([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  WriteBatchInternal::SetDeltaAtomicProjection(&batch, true);
  std::atomic<unsigned> projected{0};
  SyncPoint::GetInstance()->SetCallBack("MemTableInserter::DeltaProjectedWrite",
                                        [&](void*) { ++projected; });
  SyncPoint::GetInstance()->EnableProcessing();
  WriteOptions write;
  write.protection_bytes_per_key = 8;
  ASSERT_OK(db_->Write(write, &batch));
  ASSERT_EQ(2U, projected);
  ASSERT_EQ(original, batch.Data().substr(WriteBatchInternal::kHeader));
  ASSERT_EQ(sequence + 3, db_->GetLatestSequenceNumber());
  uint64_t entries = 0;
  ASSERT_TRUE(
      db_->GetIntProperty(DB::Properties::kNumEntriesActiveMemTable, &entries));
  ASSERT_EQ(1U, entries);
  ReadOptions read;
  read.snapshot = before;
  std::string value;
  ASSERT_OK(db_->Get(read, key, &value));
  ASSERT_EQ("old", value);
  ASSERT_OK(db_->Get(ReadOptions(), key, &value));
  ASSERT_EQ("final", value);
  db_->ReleaseSnapshot(before);
  release.Dismiss();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  // No flush: reopen must replay the unmodified full original WAL batch.
  ASSERT_OK(db_->Close());
  db_.reset();
  ASSERT_NO_FATAL_FAILURE(Open());
  ASSERT_EQ(sequence + 3, db_->GetLatestSequenceNumber());
  ASSERT_OK(db_->Get(ReadOptions(), key, &value));
  ASSERT_EQ("final", value);
}

TEST_F(DeltaFlushProjectionTest, ProjectedAwayPayloadStillChecksProtection) {
  ASSERT_NO_FATAL_FAILURE(OpenProjection());
  const auto key = DeltaBinaryKeyForTest(5, 7);
  WriteBatch batch(0, 0, 8, 0);
  ASSERT_OK(batch.Put(key, "first-payload"));
  ASSERT_OK(batch.Put(key, "last-payload"));
  WriteBatchInternal::SetDeltaAtomicProjection(&batch, true);
  auto bytes = WriteBatchInternal::Contents(&batch);
  const auto position = bytes.ToString().find("first-payload");
  ASSERT_NE(std::string::npos, position);
  const_cast<char*>(bytes.data())[position] ^= 1;
  WriteOptions write;
  write.protection_bytes_per_key = 8;
  ASSERT_TRUE(db_->Write(write, &batch).IsCorruption());
}

TEST_F(DeltaFlushProjectionTest,
       ProjectionPermissionDoesNotEscapeOriginalBatch) {
  ASSERT_NO_FATAL_FAILURE(OpenProjection());
  for (unsigned mode = 0; mode < 6; ++mode) {
    WriteBatch original;
    const auto key = DeltaBinaryKeyForTest(10 + mode, 7);
    ASSERT_OK(original.Put(key, "first"));
    ASSERT_OK(original.Put(key, "last"));
    WriteBatchInternal::SetDeltaAtomicProjection(&original, true);
    std::unique_ptr<WriteBatch> copy;
    if (mode == 0) copy.reset(new WriteBatch(original));
    if (mode == 1) copy.reset(new WriteBatch(std::move(original)));
    if (mode == 2) {
      copy.reset(new WriteBatch);
      ASSERT_OK(WriteBatchInternal::Append(copy.get(), &original));
    }
    if (mode == 3) copy.reset(new WriteBatch(original.Data()));
    if (mode == 4) {
      original.Clear();
      ASSERT_OK(original.Put(key, "first"));
      ASSERT_OK(original.Put(key, "last"));
    }
    if (mode == 5) {
      original.SetSavePoint();
      ASSERT_OK(original.Put(key, "third"));
      copy.reset(new WriteBatch(original));
      ASSERT_FALSE(WriteBatchInternal::HasDeltaAtomicProjection(copy.get()));
      ASSERT_OK(copy->RollbackToSavePoint());
      ASSERT_FALSE(WriteBatchInternal::HasDeltaAtomicProjection(copy.get()));
    }
    ASSERT_OK(db_->Write(WriteOptions(), mode == 4 ? &original : copy.get()));
    uint64_t entries = 0;
    ASSERT_TRUE(db_->GetIntProperty(DB::Properties::kNumEntriesActiveMemTable,
                                    &entries));
    ASSERT_EQ(2U * (mode + 1), entries);
    std::string value;
    ASSERT_OK(db_->Get(ReadOptions(), key, &value));
    ASSERT_EQ("last", value);
  }
}

TEST_F(DeltaFlushProjectionTest, UnknownCoveredValueKeepsItsDeletionEvidence) {
  class Checker : public SnapshotChecker {
   public:
    SequenceNumber unknown = 0;
    bool UseCustomJobSnapshot() const override { return true; }
    bool HasStableTerminalKeyStates() const override { return true; }
    SequenceNumber GetCustomJobSnapshotSequenceNumber() const override {
      return kMaxSequenceNumber;
    }
    KeyState GetKeyState(SequenceNumber seq, SequenceNumber) const override {
      return seq == unknown ? KeyState::kUnknown
                            : KeyState::kCommittedAndInJobSnapshot;
    }
    SnapshotCheckerResult CheckInSnapshot(SequenceNumber seq,
                                          SequenceNumber) const override {
      return seq == unknown ? SnapshotCheckerResult::kNotInSnapshot
                            : SnapshotCheckerResult::kInSnapshot;
    }
  };
  ASSERT_NO_FATAL_FAILURE(OpenProjection());
  auto* checker = new Checker;
  static_cast<DBImpl*>(db_->GetRootDB())->SetSnapshotChecker(checker);
  const auto key = DeltaBinaryKeyForTest(5, 7);
  ASSERT_OK(db_->Put(WriteOptions(), key, "unknown"));
  checker->unknown = db_->GetLatestSequenceNumber();
  ASSERT_OK(db_->Delete(WriteOptions(), key));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_NO_FATAL_FAILURE(ExpectEntries(2, 1));
}

TEST_F(DeltaFlushProjectionTest,
       UnknownStatePersistsDeletionEvidenceWithoutMemPurge) {
  class Checker : public SnapshotChecker {
   public:
    SequenceNumber unknown = 0;
    bool UseCustomJobSnapshot() const override { return true; }
    bool HasStableTerminalKeyStates() const override { return true; }
    SequenceNumber GetCustomJobSnapshotSequenceNumber() const override {
      return kMaxSequenceNumber;
    }
    KeyState GetKeyState(SequenceNumber seq, SequenceNumber) const override {
      return seq == unknown ? KeyState::kUnknown
                            : KeyState::kCommittedAndInJobSnapshot;
    }
    SnapshotCheckerResult CheckInSnapshot(SequenceNumber seq,
                                          SequenceNumber) const override {
      return seq == unknown ? SnapshotCheckerResult::kNotInSnapshot
                            : SnapshotCheckerResult::kInSnapshot;
    }
  };
  ASSERT_NO_FATAL_FAILURE(OpenProjection());
  ColumnFamilyHandle* delta = nullptr;
  ColumnFamilyOptions delta_options(options_);
  delta_options.sst_local_storage = true;
  ASSERT_OK(db_->CreateColumnFamily(delta_options, "delta", &delta));
  auto close_delta = MakeScopeGuard([&] { delete delta; });
  auto* impl = static_cast<DBImpl*>(db_->GetRootDB());
  auto* checker = new Checker;
  impl->SetSnapshotChecker(checker);
  const auto key = DeltaBinaryKeyForTest(5, 7);
  ASSERT_OK(db_->Put(WriteOptions(), delta, key, "unknown"));
  checker->unknown = db_->GetLatestSequenceNumber();
  ASSERT_OK(db_->Delete(WriteOptions(), delta, key));
  std::atomic<unsigned> purges{0};
  SyncPoint::GetInstance()->SetCallBack("DBImpl::FlushJob:MemPurgeSuccessful",
                                        [&](void*) { ++purges; });
  auto stop_callbacks = MakeScopeGuard([&] {
    EXPECT_OK(impl->TEST_WaitForBackgroundWork());
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  SyncPoint::GetInstance()->EnableProcessing();
  for (unsigned sweep = 0; sweep < 2; ++sweep)
    impl->MaybeReclaimDeltaMemory(delta->GetID(), db_->GetLatestSequenceNumber(),
                                  true /* periodic_tail */);
  ASSERT_OK(impl->TEST_WaitForBackgroundWork());
  ASSERT_EQ(0U, purges);
  uint64_t entries = 0, deletions = 0;
  ASSERT_TRUE(db_->GetIntProperty(
      delta, DB::Properties::kNumEntriesImmMemTables, &entries));
  ASSERT_TRUE(db_->GetIntProperty(
      delta, DB::Properties::kNumDeletesImmMemTables, &deletions));
  ASSERT_EQ(0U, entries);
  ASSERT_EQ(0U, deletions);
  ASSERT_GT(local_->writes, 0U);
  ASSERT_EQ(0U, remote_->writes);
  // The retired payload-retaining generation is never republished. Ordinary
  // flush must preserve both the unresolved Value and its deletion evidence.
  ASSERT_OK(db_->Flush(FlushOptions(), delta));
  TablePropertiesCollection props;
  ASSERT_OK(db_->GetPropertiesOfAllTables(delta, &props));
  ASSERT_EQ(2U, props.size());  // Keep the unresolved DATA and delete evidence apart.
  uint64_t entries_written = 0, deletions_written = 0;
  for (const auto& item : props) {
    entries_written += item.second->num_entries;
    deletions_written += item.second->num_deletions;
  }
  ASSERT_EQ(2U, entries_written);
  ASSERT_EQ(1U, deletions_written);
  std::string value;
  ASSERT_TRUE(db_->Get(ReadOptions(), delta, key, &value).IsNotFound());
  ASSERT_OK(db_->VerifyChecksum());
}

TEST_F(DeltaFlushProjectionTest,
       JobSnapshotAllowsTerminalCuElisionBesideUnresolvedCu) {
  class Checker : public SnapshotChecker {
   public:
    SequenceNumber unknown = 0;
    bool UseCustomJobSnapshot() const override { return true; }
    bool HasStableTerminalKeyStates() const override { return true; }
    SequenceNumber GetCustomJobSnapshotSequenceNumber() const override {
      return kMaxSequenceNumber;
    }
    KeyState GetKeyState(SequenceNumber seq, SequenceNumber) const override {
      return seq == unknown ? KeyState::kUnknown
                            : KeyState::kCommittedAndInJobSnapshot;
    }
    SnapshotCheckerResult CheckInSnapshot(
        SequenceNumber seq, SequenceNumber snapshot) const override {
      return seq < snapshot ? SnapshotCheckerResult::kInSnapshot
                            : SnapshotCheckerResult::kNotInSnapshot;
    }
  };
  ASSERT_NO_FATAL_FAILURE(OpenProjection());
  auto* checker = new Checker;
  static_cast<DBImpl*>(db_->GetRootDB())->SetSnapshotChecker(checker);
  for (unsigned row = 0; row < 256; ++row)
    ASSERT_OK(db_->Put(WriteOptions(), DeltaBinaryKeyForTest(5, row), "old"));
  for (unsigned row = 0; row < 256; ++row)
    ASSERT_OK(db_->Delete(WriteOptions(), DeltaBinaryKeyForTest(5, row)));
  const auto unresolved = DeltaBinaryKeyForTest(9, 1);
  ASSERT_OK(db_->Put(WriteOptions(), unresolved, "unresolved"));
  checker->unknown = db_->GetLatestSequenceNumber();
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_NO_FATAL_FAILURE(ExpectEntries(1, 0));
  std::string value;
  ASSERT_OK(db_->Get(ReadOptions(), unresolved, &value));
  ASSERT_EQ("unresolved", value);
  ASSERT_TRUE(db_->Get(ReadOptions(), DeltaBinaryKeyForTest(5, 0), &value)
                  .IsNotFound());
  ASSERT_OK(db_->VerifyChecksum());
}

TEST_F(DeltaFlushProjectionTest, AbortedConsumeKeepsLiveValueWithoutTombstone) {
  class Checker : public SnapshotChecker {
   public:
    SequenceNumber aborted = 0;
    bool UseCustomJobSnapshot() const override { return true; }
    bool HasStableTerminalKeyStates() const override { return true; }
    SequenceNumber GetCustomJobSnapshotSequenceNumber() const override {
      return kMaxSequenceNumber;
    }
    KeyState GetKeyState(SequenceNumber seq, SequenceNumber) const override {
      return seq == aborted ? KeyState::kAborted
                            : KeyState::kCommittedAndInJobSnapshot;
    }
    SnapshotCheckerResult CheckInSnapshot(
        SequenceNumber seq, SequenceNumber snapshot) const override {
      return seq < snapshot ? SnapshotCheckerResult::kInSnapshot
                            : SnapshotCheckerResult::kNotInSnapshot;
    }
  };
  ASSERT_NO_FATAL_FAILURE(OpenProjection());
  auto* checker = new Checker;
  static_cast<DBImpl*>(db_->GetRootDB())->SetSnapshotChecker(checker);
  const auto key = DeltaBinaryKeyForTest(5, 7);
  ASSERT_OK(db_->Put(WriteOptions(), key, "live"));
  ASSERT_OK(db_->Delete(WriteOptions(), key));
  checker->aborted = db_->GetLatestSequenceNumber();
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_NO_FATAL_FAILURE(ExpectEntries(1, 0));
  std::string value;
  ASSERT_OK(db_->Get(ReadOptions(), key, &value));
  ASSERT_EQ("live", value);
  db_.reset();
  ASSERT_NO_FATAL_FAILURE(Open());
  ASSERT_OK(db_->Get(ReadOptions(), key, &value));
  ASSERT_EQ("live", value);
  ASSERT_OK(db_->VerifyChecksum());
}

TEST_F(DeltaFlushProjectionTest,
       ResolvingConsumeStateCannotElideOnlyItsDeletion) {
  class Checker : public SnapshotChecker {
   public:
    SequenceNumber resolving = 0;
    mutable unsigned lookups = 0;
    bool UseCustomJobSnapshot() const override { return true; }
    bool HasStableTerminalKeyStates() const override { return true; }
    SequenceNumber GetCustomJobSnapshotSequenceNumber() const override {
      return kMaxSequenceNumber;
    }
    KeyState GetKeyState(SequenceNumber seq, SequenceNumber) const override {
      if (seq == resolving && lookups++ == 0) return KeyState::kUnknown;
      return KeyState::kCommittedAndInJobSnapshot;
    }
    SnapshotCheckerResult CheckInSnapshot(
        SequenceNumber seq, SequenceNumber snapshot) const override {
      return seq < snapshot ? SnapshotCheckerResult::kInSnapshot
                            : SnapshotCheckerResult::kNotInSnapshot;
    }
  };
  ASSERT_NO_FATAL_FAILURE(OpenProjection());
  auto* checker = new Checker;
  static_cast<DBImpl*>(db_->GetRootDB())->SetSnapshotChecker(checker);
  const auto resolving = DeltaBinaryKeyForTest(5, 1);
  ASSERT_OK(db_->Put(WriteOptions(), resolving, "old"));
  ASSERT_OK(db_->Delete(WriteOptions(), resolving));
  checker->resolving = db_->GetLatestSequenceNumber();
  const auto terminal = DeltaBinaryKeyForTest(9, 1);
  ASSERT_OK(db_->Put(WriteOptions(), terminal, "terminal"));
  ASSERT_OK(db_->Delete(WriteOptions(), terminal));
  ASSERT_OK(db_->Flush(FlushOptions()));
  // The second CU enables projection, but the first Delete was not in the
  // eligibility cohort when data filtering ran. Its Value and barrier stay.
  ASSERT_NO_FATAL_FAILURE(ExpectEntries(2, 1));
  std::string value;
  ASSERT_TRUE(db_->Get(ReadOptions(), resolving, &value).IsNotFound());
  ASSERT_TRUE(db_->Get(ReadOptions(), terminal, &value).IsNotFound());
  db_.reset();
  ASSERT_NO_FATAL_FAILURE(Open());
  ASSERT_TRUE(db_->Get(ReadOptions(), resolving, &value).IsNotFound());
  ASSERT_OK(db_->VerifyChecksum());
}

TEST_F(DeltaFlushProjectionTest, OlderInFlightFlushPreventsDeletionElision) {
  options_.max_background_flushes = 2;
  options_.max_background_jobs = 4;
  options_.max_write_buffer_number = 4;
  ASSERT_NO_FATAL_FAILURE(OpenProjection());
  std::mutex mutex;
  std::condition_variable cv;
  unsigned entered = 0;
  bool release_first = false;
  SyncPoint::GetInstance()->SetCallBack(
      "FlushJob::WriteLevel0Table:num_memtables", [&](void*) {
        std::unique_lock<std::mutex> lock(mutex);
        ++entered;
        cv.notify_all();
        if (entered == 1) cv.wait(lock, [&] { return release_first; });
      });
  auto finish = MakeScopeGuard([&] {
    {
      std::lock_guard<std::mutex> lock(mutex);
      release_first = true;
    }
    cv.notify_all();
    EXPECT_OK(
        static_cast<DBImpl*>(db_->GetRootDB())->TEST_WaitForBackgroundWork());
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  SyncPoint::GetInstance()->EnableProcessing();
  const auto key = DeltaBinaryKeyForTest(5, 7);
  ASSERT_OK(db_->Put(WriteOptions(), key, "older-generation"));
  FlushOptions flush;
  flush.wait = false;
  ASSERT_OK(db_->Flush(flush));
  {
    std::unique_lock<std::mutex> lock(mutex);
    ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(10),
                            [&] { return entered >= 1; }));
  }
  ASSERT_OK(db_->Delete(WriteOptions(), key));
  ASSERT_OK(db_->Flush(flush));
  {
    std::unique_lock<std::mutex> lock(mutex);
    ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(10),
                            [&] { return entered >= 2; }));
    release_first = true;
  }
  cv.notify_all();
  ASSERT_OK(
      static_cast<DBImpl*>(db_->GetRootDB())->TEST_WaitForBackgroundWork());
  ASSERT_NO_FATAL_FAILURE(ExpectEntries(2, 1));
  std::string value;
  ASSERT_TRUE(db_->Get(ReadOptions(), key, &value).IsNotFound());
}

TEST_F(DeltaFlushProjectionTest,
       OlderInFlightFlushPersistsReclaimDeletionWithoutMemPurge) {
  options_.max_background_flushes = 2;
  options_.max_background_jobs = 4;
  options_.max_write_buffer_number = 4;
  ASSERT_NO_FATAL_FAILURE(OpenProjection());
  ColumnFamilyHandle* delta = nullptr;
  ColumnFamilyOptions delta_options(options_);
  delta_options.sst_local_storage = true;
  ASSERT_OK(db_->CreateColumnFamily(delta_options, "delta", &delta));
  auto close_delta = MakeScopeGuard([&] { delete delta; });
  auto* impl = static_cast<DBImpl*>(db_->GetRootDB());
  std::mutex mutex;
  std::condition_variable cv;
  bool first_entered = false, release_first = false, reclaimed = false;
  SyncPoint::GetInstance()->SetCallBack(
      "FlushJob::WriteLevel0Table:num_memtables", [&](void*) {
        std::unique_lock<std::mutex> lock(mutex);
        if (first_entered) return;
        first_entered = true;
        cv.notify_all();
        cv.wait(lock, [&] { return release_first; });
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::FlushJob:SSTFileCreated", [&](void*) {
        std::lock_guard<std::mutex> lock(mutex);
        reclaimed = true;
        cv.notify_all();
      });
  auto finish = MakeScopeGuard([&] {
    {
      std::lock_guard<std::mutex> lock(mutex);
      release_first = true;
    }
    cv.notify_all();
    EXPECT_OK(impl->TEST_WaitForBackgroundWork());
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  SyncPoint::GetInstance()->EnableProcessing();
  const auto key = DeltaBinaryKeyForTest(5, 7);
  ASSERT_OK(db_->Put(WriteOptions(), delta, key, "older-generation"));
  FlushOptions flush;
  flush.wait = false;
  ASSERT_OK(db_->Flush(flush, delta));
  {
    std::unique_lock<std::mutex> lock(mutex);
    ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(10),
                            [&] { return first_entered; }));
  }
  ASSERT_OK(db_->Delete(WriteOptions(), delta, key));
  for (unsigned sweep = 0; sweep < 2; ++sweep)
    impl->MaybeReclaimDeltaMemory(delta->GetID(), db_->GetLatestSequenceNumber(),
                                  true /* periodic_tail */);
  {
    std::unique_lock<std::mutex> lock(mutex);
    ASSERT_TRUE(
        cv.wait_for(lock, std::chrono::seconds(10), [&] { return reclaimed; }));
    // The second ordinary flush must persist its Delete before the older
    // generation is allowed to publish; an empty pinned Version is no proof.
    ASSERT_GT(local_->writes, 0U);
    ASSERT_EQ(0U, remote_->writes);
    release_first = true;
  }
  cv.notify_all();
  ASSERT_OK(impl->TEST_WaitForBackgroundWork());
  uint64_t deletions = 0;
  ASSERT_TRUE(db_->GetIntProperty(
      delta, DB::Properties::kNumDeletesImmMemTables, &deletions));
  ASSERT_EQ(0U, deletions);
  std::string value;
  ASSERT_TRUE(db_->Get(ReadOptions(), delta, key, &value).IsNotFound());
  ASSERT_OK(db_->Flush(FlushOptions(), delta));
  ASSERT_TRUE(db_->Get(ReadOptions(), delta, key, &value).IsNotFound());
  ASSERT_OK(db_->VerifyChecksum());
}

class DeltaLifecycleTest : public TieredSstTest {
 protected:
  void OpenEngine(bool local_profile = true, uint64_t budget = 64U << 20,
                  TxnDBKeepMinLogPolicy log_policy =
                      TxnDBKeepMinLogPolicy::kKeepEarliestWalLog) {
    path_ = root_ + "/gauss_delta";
    // CSNLOG is native POSIX code; metadata and SST routes remain separate
    // counted namespaces. Create parents only in this fixture's owned tree.
    std::filesystem::create_directories(path_);
    std::filesystem::create_directories(root_ + "/local" + path_);
    std::filesystem::create_directories(root_ + "/remote" + path_);
    engine_options_ = options_;
    engine_options_.enable_delta_cf_acceleration = local_profile;
    engine_options_.delta_cf_use_cu_memtable = cu_index_;
    engine_options_.create_missing_column_families = true;
    engine_options_.write_wal_to_xlog = engine_options_.write_manifest_to_xlog =
        false;
    engine_options_.txndb_keep_min_log_policy = log_policy;
    engine_options_.write_buffer_size = 8U << 20;
    ColumnFamilyOptions ordinary(engine_options_), delta(engine_options_);
    if (cu_index_)
      delta.memtable_factory = std::make_shared<DeltaCuMemTableFactory>();
    delta.enable_delta_local_lifecycle = local_profile;
    delta.sst_local_storage = local_profile;
    delta.sst_local_storage_budget = budget;
    delta.cf_paths = {{path_ + "/delta", 0}};
    descriptors_ = {{kDefaultColumnFamilyName, ordinary},
                    {"index", ordinary},
                    {"delta", delta},
                    {"cudesc", ordinary}};
    transaction_options_.write_policy = GAUSSDB;
    transaction_options_.default_write_batch_flush_threshold = 0;
    transaction_options_.get_oldest_xid_callback = [&] {
      std::lock_guard<std::mutex> lock(cleanup_callback_mutex_);
      if (cleanup_for_callback_ &&
          cleanup_for_callback_->GetState() == Transaction::COMMITTED)
        return std::max(oldest_.load(), cleanup_frontier_);
      return oldest_.load();
    };
    transaction_options_.get_dws_csn_callback = [](uint64_t) {
      return uint64_t{COMMITSEQNO_INPROGRESS};
    };
    transaction_options_.interrupt_callback = [] { return false; };
    transaction_options_.rollback_deletion_type_callback =
        [](TransactionDB*, ColumnFamilyHandle*, const Slice&) { return false; };
    ASSERT_NO_FATAL_FAILURE(ReopenEngine());
  }
  void ReopenEngine() {
    TransactionDB* raw = nullptr;
    ASSERT_OK(TransactionDB::Open(engine_options_, transaction_options_, path_,
                                  descriptors_, &handles_, &raw));
    engine_.reset(raw);
  }
  void CheckSwitchRecovery(bool enabled, bool cu_memtable) {
    options_.enable_delta_cf_acceleration = enabled;
    options_.delta_cf_use_cu_memtable = cu_memtable;
    cu_index_ = cu_memtable;
    ASSERT_NO_FATAL_FAILURE(OpenEngine(enabled));
    auto verify_options = [&] {
      auto effective = engine_->GetOptions(handles_[2]);
      ASSERT_EQ(enabled, effective.enable_delta_local_lifecycle);
      ASSERT_EQ(enabled && cu_memtable,
                effective.memtable_factory->IsInstanceOf(
                    DeltaCuMemTableFactory::kClassName()));
      ASSERT_EQ(!(enabled && cu_memtable),
                effective.memtable_factory->IsInstanceOf(
                    SkipListFactory::kClassName()));
    };
    verify_options();
    auto writer = NewTxn();
    for (unsigned row = 0; row < 64; ++row) {
      ASSERT_OK(writer->PutUnlock(handles_[2], DeltaBinaryKeyForTest(9, row),
                                  "committed"));
    }
    ASSERT_NO_FATAL_FAILURE(Commit(writer.get()));
    writer.reset();
    ASSERT_OK(engine_->Flush(FlushOptions(), handles_[2]));
    auto prepared = NewTxn();
    ASSERT_OK(prepared->Delete(handles_[2], DeltaBinaryKeyForTest(9, 0)));
    ASSERT_OK(prepared->PutUnlock(handles_[2], DeltaBinaryKeyForTest(9, 1),
                                  "prepared"));
    ASSERT_OK(prepared->FlushWriteBufferToDB());
    ASSERT_OK(prepared->Prepare());
    prepared.reset();
    uint64_t redo = 1;
    ASSERT_OK(engine_->Checkpoint(&redo, handles_, false));
    CloseEngine();
    ASSERT_NO_FATAL_FAILURE(ReopenEngine());
    verify_options();
    auto recovered = engine_->GetAllRecoveredPreparedTransactions();
    ASSERT_EQ(1U, recovered.size());
    ASSERT_OK(recovered[0]->CommitWithCsn(next_csn_++));
    delete recovered[0];
    recovered.clear();
    auto reader = NewTxn();
    ReadOptions read;
    read.xmin = oldest_.load();
    read.snapshot_csn = next_csn_;
    std::string value;
    ASSERT_TRUE(
        reader->Get(read, handles_[2], DeltaBinaryKeyForTest(9, 0), &value)
            .IsNotFound());
    ASSERT_OK(
        reader->Get(read, handles_[2], DeltaBinaryKeyForTest(9, 1), &value));
    ASSERT_EQ("prepared", value);
    ASSERT_OK(
        reader->Get(read, handles_[2], DeltaBinaryKeyForTest(9, 2), &value));
    ASSERT_EQ("committed", value);
    std::unique_ptr<AllVersionsIterator> versions(
        engine_->GetAllVersionsForDelta(read, handles_[2]));
    ASSERT_NE(nullptr, versions);
    unsigned count = 0;
    for (versions->SeekToFirst(); versions->Valid(); versions->Next()) ++count;
    ASSERT_OK(versions->status());
    ASSERT_GE(count, 63U);
  }
  void ObserveCleanup(std::shared_ptr<Transaction> tx = nullptr) {
    std::shared_ptr<Transaction> previous;
    {
      std::lock_guard<std::mutex> lock(cleanup_callback_mutex_);
      previous.swap(cleanup_for_callback_);
      cleanup_for_callback_ = std::move(tx);
      cleanup_frontier_ = next_xid_;
    }
  }
  void CloseEngine() {
    ObserveCleanup();
    for (auto* handle : handles_) delete handle;
    handles_.clear();
    engine_.reset();
  }
  void TearDown() override {
    if (engine_) {
      EXPECT_OK(static_cast<DBImpl*>(engine_->GetRootDB())
                    ->TEST_WaitForBackgroundWork());
    }
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    CloseEngine();
    if (HasFailure()) {
      // Retain raw engine logs from a failed local simulation before removing
      // the fixture's private namespaces. Never retain database payloads.
      unsigned index = 0;
      for (const auto& item :
           std::filesystem::recursive_directory_iterator(root_)) {
        if (item.is_regular_file() && item.path().filename() == "LOG") {
          std::filesystem::copy_file(
              item.path(),
              "build-stage4/logs/delta-lifecycle-20261028/failed-engine-" +
                  std::to_string(index++) + ".log",
              std::filesystem::copy_options::overwrite_existing);
        }
      }
    }
    TieredSstTest::TearDown();
  }
  void ExerciseCuOverlapProof(bool overlaps) {
    cu_index_ = true;
    ASSERT_NO_FATAL_FAILURE(OpenEngine());
    auto middle = NewTxn();
    ASSERT_OK(
        middle->PutUnlock(handles_[2], DeltaBinaryKeyForTest(20, 0), "middle"));
    ASSERT_OK(middle->PutUnlock(handles_[2], DeltaBinaryKeyForTest(20, 1),
                                "survivor"));
    ASSERT_NO_FATAL_FAILURE(Commit(middle.get()));
    middle.reset();
    ASSERT_OK(engine_->Flush(FlushOptions(), handles_[2]));
    const auto bytes_before = local_->delta_payload_bytes.load();
    auto pending = NewTxn();
    for (uint64_t cu : {10U, 30U})
      for (unsigned row = 0; row < 128; ++row)
        ASSERT_OK(pending->PutUnlock(handles_[2],
                                     DeltaBinaryKeyForTest(cu, row),
                                     std::string(512, 'v')));
    ASSERT_NO_FATAL_FAILURE(Commit(pending.get()));
    pending.reset();
    SyncPoint::GetInstance()->SetCallBack("GaussdbTxn::DeltaCleanupPublished",
                                          [&](void*) { oldest_ = next_xid_; });
    purges_.store(0);
    SyncPoint::GetInstance()->SetCallBack("BuildTable::DeltaConsumeElided",
                                          [&](void*) { ++purges_; });
    SyncPoint::GetInstance()->EnableProcessing();
    auto cleanup = NewTxn();
    for (uint64_t cu : {10U, 30U})
      for (unsigned row = 0; row < 128; ++row)
        ASSERT_OK(cleanup->Delete(handles_[2], DeltaBinaryKeyForTest(cu, row)));
    if (overlaps) {
      ASSERT_OK(cleanup->Delete(handles_[2], DeltaBinaryKeyForTest(20, 0)));
    }
    ASSERT_NO_FATAL_FAILURE(Commit(cleanup.get()));
    cleanup.reset();
    RunDeltaQuietSweeps(static_cast<DBImpl*>(engine_->GetRootDB()));
    ASSERT_OK(static_cast<DBImpl*>(engine_->GetRootDB())
                  ->TEST_WaitForBackgroundWork());
    if (overlaps) {
      ASSERT_GT(purges_, 0U);
      ASSERT_GT(local_->delta_payload_bytes, bytes_before);
    } else {
      ASSERT_GT(purges_, 0U);
      ASSERT_EQ(local_->delta_payload_bytes, bytes_before);
    }
    ASSERT_EQ(remote_->delta_payload_bytes, 0U);
    uint64_t redo = 1;
    ASSERT_OK(engine_->Checkpoint(&redo, handles_, false));
    CloseEngine();
    ASSERT_NO_FATAL_FAILURE(ReopenEngine());
    auto read = NewTxn();
    ReadOptions options;
    options.xmin = oldest_.load();
    options.snapshot_csn = next_csn_;
    std::string value;
    auto status =
        read->Get(options, handles_[2], DeltaBinaryKeyForTest(20, 0), &value);
    if (overlaps) {
      ASSERT_TRUE(status.IsNotFound());
    } else {
      ASSERT_OK(status);
    }
    ASSERT_OK(
        read->Get(options, handles_[2], DeltaBinaryKeyForTest(20, 1), &value));
    ASSERT_EQ(value, "survivor");
    for (uint64_t cu : {10U, 30U})
      ASSERT_TRUE(
          read->Get(options, handles_[2], DeltaBinaryKeyForTest(cu, 0), &value)
              .IsNotFound());
  }
  std::unique_ptr<Transaction> NewTxn(bool indexed = false,
                                      size_t protection = 0,
                                      bool snapshot = false) {
    WriteOptions write;
    write.protection_bytes_per_key = protection;
    std::unique_ptr<Transaction> tx(engine_->BeginTransaction(write));
    EXPECT_OK(tx->SetName(std::to_string(next_xid_++)));
    if (!indexed) tx->DisableIndexing();
    if (snapshot) tx->SetSnapshot();
    return tx;
  }
  void Commit(Transaction* tx) {
    ASSERT_OK(tx->FlushWriteBufferToDB());
    ASSERT_OK(tx->Prepare());
    ASSERT_OK(tx->CommitWithCsn(next_csn_++));
  }
  std::string RowKey(unsigned row) const {
    return cu_index_ ? DeltaBinaryKeyForTest(1, row)
                     : "cu1/" + std::to_string(row);
  }
  void WriteRows(unsigned count, size_t bytes = 512) {
    auto tx = NewTxn();
    for (unsigned i = 0; i < count; ++i)
      ASSERT_OK(tx->PutUnlock(handles_[2], RowKey(i), std::string(bytes, 'v')));
    ASSERT_NO_FATAL_FAILURE(Commit(tx.get()));
  }
  void ReadRow(unsigned row, bool present, uint64_t snapshot_csn = 0) {
    auto tx = NewTxn();
    ReadOptions ro;
    ro.xmin = oldest_.load();
    ro.snapshot_csn = snapshot_csn ? snapshot_csn : next_csn_;
    std::string value;
    auto status = tx->Get(ro, handles_[2], RowKey(row), &value);
    if (present) {
      ASSERT_OK(status);
      ASSERT_FALSE(value.empty());
    } else {
      ASSERT_TRUE(status.IsNotFound()) << status.ToString();
    }
    ASSERT_OK(tx->Rollback());
  }
  uint64_t DeltaMemory() {
    uint64_t bytes = 0;
    EXPECT_TRUE(engine_->GetIntProperty(
        handles_[2], DB::Properties::kSizeAllMemTables, &bytes));
    return bytes;
  }
  void ExercisePreparedRecovery(bool profile, TxnDBKeepMinLogPolicy policy,
                                bool commit_recovered = false,
                                bool binary = false,
                                bool row_publications = false,
                                bool affine = false) {
    ASSERT_NO_FATAL_FAILURE(OpenEngine(profile, 64U << 20, policy));
    auto key = [&](unsigned row) {
      return DeltaBinaryKeyForTest(31, row, affine ? 1000 + row : 1);
    };
    if (binary) {
      auto writer = NewTxn(false, binary ? 8 : 0, binary);
      for (unsigned row = 0; row < 256; ++row) {
        ASSERT_OK(writer->PutUnlock(handles_[2], key(row), "payload"));
        if (row_publications) {
          ASSERT_OK(writer->FlushWriteBufferToDB());
        }
      }
      if (row_publications) {
        ASSERT_EQ(static_cast<GaussdbTxn*>(writer.get())
                      ->TEST_GetUnpreparedSequenceNumbers()
                      .size(),
                  1U);
      }
      ASSERT_NO_FATAL_FAILURE(Commit(writer.get()));
    } else {
      ASSERT_NO_FATAL_FAILURE(WriteRows(256));
    }
    auto tx = NewTxn(false, binary ? 8 : 0, binary);
    for (unsigned i = 0; i < 256; ++i) {
      ASSERT_OK(tx->Delete(handles_[2],
                           binary ? key(i) : "cu1/" + std::to_string(i)));
      if (row_publications) {
        ASSERT_OK(tx->FlushWriteBufferToDB());
      }
    }
    if (row_publications) {
      ASSERT_EQ(static_cast<GaussdbTxn*>(tx.get())
                    ->TEST_GetUnpreparedSequenceNumbers()
                    .size(),
                1U);
    }
    ASSERT_OK(tx->FlushWriteBufferToDB());
    ASSERT_OK(tx->Prepare());
    if (affine) {
      // Force the encoded representation to exist before recovery. Checkpoint
      // alone may retain small prepared publications in WAL instead of SST.
      ASSERT_OK(engine_->Flush(FlushOptions(), handles_[2]));
    }
    uint64_t redo = 100000;
    ASSERT_OK(engine_->Checkpoint(&redo, handles_, false));
    if (affine) {
      TablePropertiesCollection properties;
      ASSERT_OK(engine_->GetPropertiesOfAllTables(handles_[2], &properties));
      uint64_t entries = 0;
      for (const auto& table : properties) {
        auto found = table.second->user_collected_properties.find(
            "rocksdb.delta.consume.affine.entries");
        if (found != table.second->user_collected_properties.end())
          entries += std::stoull(found->second);
      }
      ASSERT_EQ(256U, entries);
    }
    fprintf(
        stdout,
        "prepared_cleanup prepare_log=%llu last_log=%llu min_log_keep=%llu\n",
        (unsigned long long)static_cast<GaussdbTxn*>(tx.get())
            ->GetPrepareLogNumber(),
        (unsigned long long)static_cast<GaussdbTxn*>(tx.get())
            ->GetLastLogNumber(),
        (unsigned long long)static_cast<DBImpl*>(engine_->GetRootDB())
            ->GetVersionSet()
            ->min_log_number_to_keep());
    tx.reset();  // A prepared transaction stays prepared in the durable state.
    CloseEngine();
    ASSERT_NO_FATAL_FAILURE(ReopenEngine());
    auto recovered = engine_->GetAllRecoveredPreparedTransactions();
    ASSERT_EQ(recovered.size(), 1U);
    EXPECT_EQ(engine_->BeginTransaction(WriteOptions()), nullptr);
    if (commit_recovered) {
      ASSERT_OK(recovered[0]->CommitWithCsn(next_csn_++));
    } else {
      ASSERT_OK(recovered[0]->Rollback());
    }
    delete recovered[0];
    if (binary) {
      ReadOptions options;
      options.xmin = oldest_;
      options.snapshot_csn = next_csn_;
      std::string value;
      auto reader = NewTxn();
      auto status = reader->Get(options, handles_[2], key(255), &value);
      if (commit_recovered) {
        ASSERT_TRUE(status.IsNotFound());
      } else {
        ASSERT_OK(status);
        ASSERT_EQ(value, "payload");
      }
    } else {
      ASSERT_NO_FATAL_FAILURE(ReadRow(255, !commit_recovered));
    }
  }
  void ExerciseStateFileDirectorySyncRetry() {
    ASSERT_NO_FATAL_FAILURE(
        OpenEngine(true, 64U << 20, TxnDBKeepMinLogPolicy::kDoNotKeepLog));
    auto prepared = NewTxn(false, 8);
    const auto key = DeltaBinaryKeyForTest(999, 17, 1001);
    ASSERT_OK(prepared->PutUnlock(handles_[2], key, "state-retry-payload"));
    ASSERT_OK(prepared->FlushWriteBufferToDB());
    ASSERT_OK(prepared->Prepare());
    auto* db_impl = static_cast<DBImpl*>(engine_->GetRootDB());
    ASSERT_STREQ("TieredSstFileSystem",
                 db_impl->immutable_db_options().env->GetFileSystem()->Name());
    const auto prepare_log =
        static_cast<GaussdbTxn*>(prepared.get())->GetPrepareLogNumber();
    ASSERT_GT(prepare_log, 0U);
    ASSERT_EQ(prepare_log, db_impl->TEST_FindMinLogContainingOutstandingPrep());
    uint64_t redo = prepare_log + 1;
    remote_->state_directory_opens = 0;
    remote_->state_directory_sync_failures = 0;
    remote_->state_directory_sync_attempts = 0;
    remote_->fail_next_state_directory_sync = true;
    const auto failed_checkpoint = engine_->Checkpoint(&redo, handles_, false);
    ASSERT_GT(remote_->state_directory_opens, 0U);
    ASSERT_GT(remote_->state_directory_sync_attempts, 0U);
    ASSERT_EQ(1U, remote_->state_directory_sync_failures);
    ASSERT_TRUE(failed_checkpoint.IsIOError()) << failed_checkpoint.ToString();
    ASSERT_FALSE(remote_->fail_next_state_directory_sync);
    ASSERT_EQ(prepare_log, db_impl->TEST_FindMinLogContainingOutstandingPrep());
    // The first attempt wrote and renamed the state file, then the filesystem
    // returned an actual directory-fsync error. Retrying must validate and
    // sync that file without overwriting it.
    ASSERT_OK(engine_->Checkpoint(&redo, handles_, false));
    ASSERT_EQ(2U, remote_->state_directory_sync_attempts);
    ASSERT_EQ(1U, remote_->state_directory_sync_failures);
    ASSERT_EQ(0U, db_impl->TEST_FindMinLogContainingOutstandingPrep());
    prepared.reset();
    CloseEngine();
    ASSERT_NO_FATAL_FAILURE(ReopenEngine());
    auto recovered = engine_->GetAllRecoveredPreparedTransactions();
    ASSERT_EQ(1U, recovered.size());
    ASSERT_EQ("100001", recovered[0]->GetName());
    ASSERT_OK(recovered[0]->CommitWithCsn(next_csn_++));
    delete recovered[0];
    ReadOptions read;
    read.xmin = oldest_;
    read.snapshot_csn = next_csn_;
    auto reader = NewTxn(false, 8);
    std::string value;
    ASSERT_OK(reader->Get(read, handles_[2], key, &value));
    ASSERT_EQ("state-retry-payload", value);
    ASSERT_OK(reader->Rollback());
    ASSERT_OK(engine_->VerifyChecksum());
  }
  void ExerciseConcurrentCopyMergeCheckpoint(bool binary);
  void ExerciseThreeMergeShapes();
  void ExerciseConsumeHistory(bool affine);
  void ExerciseUpperLayerCleanupContract();
  void ExerciseUpperLayerDifferential(uint64_t seed,
                                      TxnDBKeepMinLogPolicy policy);
  void ExerciseUnindexedDuplicateBatch();
  void ExerciseSpanSavepoint();
  bool cu_index_ = false;
  void MeasureLifecycle(bool profile, uint64_t budget, const char* mode) {
    ASSERT_NO_FATAL_FAILURE(OpenEngine(profile, budget));
    constexpr unsigned rounds = 8, rows = 2048;
    constexpr size_t width = 512;
    purges_.store(0);
    SyncPoint::GetInstance()->SetCallBack(
        "GaussdbTxn::DeltaCleanupPublished",
        [&](void*) { oldest_.store(next_xid_); });
    SyncPoint::GetInstance()->SetCallBack("DBImpl::FlushJob:MemPurgeSuccessful",
                                          [&](void*) { ++purges_; });
    SyncPoint::GetInstance()->EnableProcessing();
    uint64_t peak_memory = 0, peak_local = 0, scanned = 0;
    const auto start = std::chrono::steady_clock::now();
    timespec cpu_start{}, cpu_end{};
    clock_gettime(CLOCK_PROCESS_CPUTIME_ID, &cpu_start);
    for (unsigned round = 0; round < rounds; ++round) {
      auto writer = NewTxn();
      const auto prefix = "cu" + std::to_string(1000 + round) + "/";
      for (unsigned row = 0; row < rows; ++row) {
        const auto key = prefix + std::to_string(row);
        ASSERT_OK(writer->PutUnlock(handles_[2], key, std::string(width, 'd')));
        // Model the existing primary-index-driven publication boundary.
        ASSERT_OK(writer->PutUnlock(handles_[1], key, "tid"));
        ASSERT_OK(writer->FlushWriteBufferToDB());
      }
      for (unsigned col = 0; col < 11; ++col) {
        ASSERT_OK(writer->PutUnlock(handles_[3], prefix + std::to_string(col),
                                    "CUDesc"));
        ASSERT_OK(writer->FlushWriteBufferToDB());
      }
      ASSERT_NO_FATAL_FAILURE(Commit(writer.get()));
      writer.reset();
      oldest_.store(next_xid_);
      peak_memory = std::max(peak_memory, DeltaMemory());
      std::shared_ptr<Transaction> merge(NewTxn().release());
      ReadOptions ro;
      ro.xmin = oldest_.load();
      ro.snapshot_csn = next_csn_;
      const std::string limit = prefix + "~";
      Slice lower(prefix), upper(limit);
      ro.iterate_lower_bound = &lower;
      ro.iterate_upper_bound = &upper;
      std::unique_ptr<Iterator> iterator(merge->GetIterator(ro, handles_[2]));
      unsigned seen = 0;
      for (iterator->Seek(lower); iterator->Valid(); iterator->Next()) {
        ASSERT_EQ(iterator->value().size(), width);
        ++seen;
      }
      ASSERT_OK(iterator->status());
      ASSERT_EQ(seen, rows);
      scanned += seen;
      iterator.reset();
      // Keep one CU out of four queued/unconsumed in every variant. This
      // exercises real local capacity fallback rather than assuming every
      // Delta becomes reclaimable before the next checkpoint.
      if (round % 4 != 3) {
        for (unsigned row = 0; row < rows; ++row)
          ASSERT_OK(merge->Delete(handles_[2], prefix + std::to_string(row)));
        // The simulated PG xmin observes committed state even during the
        // engine's post-commit hint. This works in Release without SyncPoints.
        ObserveCleanup(merge);
        ASSERT_NO_FATAL_FAILURE(Commit(merge.get()));
        ObserveCleanup();
      } else {
        ASSERT_OK(merge->Rollback());
      }
      merge.reset();
      oldest_.store(next_xid_);
      ASSERT_OK(static_cast<DBImpl*>(engine_->GetRootDB())
                    ->TEST_WaitForBackgroundWork());
      // Force some necessary checkpoint boundaries in both variants; do not
      // confuse avoiding Delta payload SSTs with removing checkpoint coverage.
      if ((round + 1) % 2 == 0) {
        uint64_t redo = 1;
        ASSERT_OK(engine_->Checkpoint(&redo, handles_, false));
      }
      peak_memory = std::max(peak_memory, DeltaMemory());
      LocalSstSpace space;
      ASSERT_OK(
          GetLocalSstSpace(engine_->GetRootDB()->GetFileSystem(), "", &space));
      peak_local = std::max(peak_local, space.bytes);
    }
    CompactRangeOptions compact;
    compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
    ASSERT_OK(engine_->CompactRange(compact, handles_[2], nullptr, nullptr));
    ASSERT_OK(static_cast<DBImpl*>(engine_->GetRootDB())
                  ->TEST_WaitForBackgroundWork());
    LocalSstSpace remaining;
    ASSERT_OK(GetLocalSstSpace(engine_->GetRootDB()->GetFileSystem(), "",
                               &remaining));
    clock_gettime(CLOCK_PROCESS_CPUTIME_ID, &cpu_end);
    const auto seconds =
        std::chrono::duration<double>(std::chrono::steady_clock::now() - start)
            .count();
    const double cpu_seconds = cpu_end.tv_sec - cpu_start.tv_sec +
                               (cpu_end.tv_nsec - cpu_start.tv_nsec) / 1e9;
    ASSERT_EQ(scanned, rounds * rows);
    if (profile) {
      ASSERT_GT(local_->delta_payload_bytes, 0U);
    }
    fprintf(stdout,
            "delta_lifecycle_bench mode=%s rows=%u seconds=%.6f "
            "rows_per_s=%.2f cpu_ns_per_row=%.2f local_delta_written=%llu "
            "remote_delta_written=%llu sampled_peak_mem=%llu "
            "sampled_peak_local=%llu local_remaining=%llu ram_purges=%u\n",
            mode, rounds * rows, seconds, rounds * rows / seconds,
            cpu_seconds * 1e9 / (rounds * rows),
            (unsigned long long)local_->delta_payload_bytes.load(),
            (unsigned long long)remote_->delta_payload_bytes.load(),
            (unsigned long long)peak_memory, (unsigned long long)peak_local,
            (unsigned long long)remaining.bytes, purges_.load());
  }
  std::mutex cleanup_callback_mutex_;
  std::shared_ptr<Transaction> cleanup_for_callback_;
  Xid cleanup_frontier_ = 100000;
  std::string path_;
  Options engine_options_;
  TransactionDBOptions transaction_options_;
  std::vector<ColumnFamilyDescriptor> descriptors_;
  std::vector<ColumnFamilyHandle*> handles_;
  std::unique_ptr<TransactionDB> engine_;
  std::atomic<unsigned> purges_{0};
  std::atomic<Xid> oldest_{100000};
  Xid next_xid_ = 100001;
  uint64_t next_csn_ = COMMITSEQNO_FIRST_NORMAL;
};

TEST_F(DeltaLifecycleTest, DeltaSwitchRecoveryEnabledCu) {
  CheckSwitchRecovery(true, true);
}
TEST_F(DeltaLifecycleTest, DeltaSwitchRecoveryEnabledSkipList) {
  CheckSwitchRecovery(true, false);
}
TEST_F(DeltaLifecycleTest, DeltaSwitchRecoveryDisabledCuSelection) {
  CheckSwitchRecovery(false, true);
}
TEST_F(DeltaLifecycleTest, DeltaSwitchRecoveryDisabledSkipList) {
  CheckSwitchRecovery(false, false);
}

TEST_F(DeltaLifecycleTest, AtomicDeleteProjectionRequiresExplicitPermission) {
  cu_index_ = true;
  ASSERT_NO_FATAL_FAILURE(OpenEngine());
  std::atomic<unsigned> projected{0};
  SyncPoint::GetInstance()->SetCallBack("MemTableInserter::DeltaProjectedWrite",
                                        [&](void*) { ++projected; });
  SyncPoint::GetInstance()->EnableProcessing();
  auto tx = NewTxn(false, 8, true);
  const auto key = DeltaBinaryKeyForTest(5, 7);
  ASSERT_OK(tx->PutUnlock(handles_[2], key, "value"));
  ASSERT_OK(tx->Delete(handles_[2], key));
  ASSERT_OK(tx->Delete(handles_[2], key));
  ASSERT_OK(tx->FlushWriteBufferToDB());
  ASSERT_EQ(0U, projected);
  uint64_t entries = 0;
  ASSERT_TRUE(engine_->GetIntProperty(
      handles_[2], DB::Properties::kNumEntriesActiveMemTable, &entries));
  ASSERT_EQ(3U, entries);
  ASSERT_OK(tx->Rollback());
}

TEST_F(DeltaLifecycleTest,
       AtomicDeleteProjectionPreservesAllVersionsAndPreparedRecovery) {
  cu_index_ = true;
  ASSERT_NO_FATAL_FAILURE(OpenEngine());
  std::atomic<unsigned> projected{0};
  SyncPoint::GetInstance()->SetCallBack("MemTableInserter::DeltaProjectedWrite",
                                        [&](void*) { ++projected; });
  SyncPoint::GetInstance()->EnableProcessing();
  auto tx = NewTxn(false, 8, true);
  const auto key = DeltaBinaryKeyForTest(5, 7);
  ASSERT_OK(tx->PutUnlock(handles_[2], key, "first"));
  ASSERT_OK(tx->Delete(handles_[2], key));
  ASSERT_OK(tx->Delete(handles_[2], key));
  ASSERT_OK(tx->PutUnlock(handles_[2], key, "last"));
  ASSERT_OK(tx->Delete(handles_[2], key));
  ASSERT_OK(tx->Delete(handles_[2], key));
  WriteBatchInternal::SetDeltaAtomicProjection(
      tx->GetWriteBatch()->GetWriteBatch(), true);
  ASSERT_OK(tx->FlushWriteBufferToDB());
  ASSERT_EQ(2U, projected);
  auto versions = [&] {
    ReadOptions read;
    read.xmin = oldest_.load();
    read.snapshot_csn = next_csn_;
    std::unique_ptr<AllVersionsIterator> it(
        engine_->GetAllVersionsForDelta(read, handles_[2]));
    std::vector<std::string> values;
    for (it->SeekToFirst(); it->Valid(); it->Next())
      values.push_back(it->Entry().value.ToString());
    EXPECT_OK(it->status());
    EXPECT_EQ((std::vector<std::string>{"last", "first"}), values);
  };
  versions();
  ASSERT_OK(tx->Prepare());
  tx.reset();
  uint64_t redo = 1;
  ASSERT_OK(engine_->Checkpoint(&redo, handles_, false));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  CloseEngine();
  ASSERT_NO_FATAL_FAILURE(ReopenEngine());
  auto recovered = engine_->GetAllRecoveredPreparedTransactions();
  ASSERT_EQ(1U, recovered.size());
  ASSERT_OK(recovered[0]->CommitWithCsn(next_csn_++));
  delete recovered[0];
  recovered.clear();
  versions();
}

TEST_F(DeltaLifecycleTest,
       CommittedConsumeCsnFoldsAboveOldestLsnWithoutDroppingPutVersions) {
  cu_index_ = true;
  ASSERT_NO_FATAL_FAILURE(OpenEngine());
  auto retained = NewTxn(false, 8, true);
  auto tx = NewTxn(false, 8, true);
  const auto key = DeltaBinaryKeyForTest(5, 7);
  ASSERT_OK(tx->PutUnlock(handles_[2], key, "first"));
  for (unsigned n = 0; n < 3; ++n) ASSERT_OK(tx->Delete(handles_[2], key));
  ASSERT_OK(tx->PutUnlock(handles_[2], key, "last"));
  for (unsigned n = 0; n < 3; ++n) ASSERT_OK(tx->Delete(handles_[2], key));
  const auto committed_csn = next_csn_;
  ASSERT_NO_FATAL_FAILURE(Commit(tx.get()));
  tx.reset();
  // The old reader/frontier excludes these mutations from ordinary terminal
  // reclamation. CSN equivalence only removes redundant Delete history.
  ASSERT_LT(
      static_cast<GaussdbTxnDB*>(engine_.get())->GetOldestSequenceNumber(true),
      engine_->GetLatestSequenceNumber());
  auto versions = [&] {
    ReadOptions read;
    read.xmin = oldest_.load();
    read.snapshot_csn = next_csn_;
    std::unique_ptr<AllVersionsIterator> it(
        engine_->GetAllVersionsForDelta(read, handles_[2]));
    std::vector<std::string> values;
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      const auto entry = it->Entry();
      values.push_back(entry.value.ToString());
      EXPECT_EQ(committed_csn, entry.xmin);
      EXPECT_EQ(committed_csn, entry.xmax);
      EXPECT_EQ(SequenceType::CSN, entry.xmin_type);
      EXPECT_EQ(SequenceType::CSN, entry.xmax_type);
    }
    EXPECT_OK(it->status());
    EXPECT_EQ((std::vector<std::string>{"last", "first"}), values);
  };
  versions();
  ASSERT_OK(engine_->Flush(FlushOptions(), handles_[2]));
  TablePropertiesCollection props;
  ASSERT_OK(engine_->GetPropertiesOfAllTables(handles_[2], &props));
  uint64_t entries = 0, deletions = 0;
  for (const auto& file : props) {
    entries += file.second->num_entries;
    deletions += file.second->num_deletions;
  }
  ASSERT_EQ(3U, entries);
  ASSERT_EQ(1U, deletions);
  versions();
  ASSERT_OK(retained->Rollback());
  retained.reset();
  CloseEngine();
  ASSERT_NO_FATAL_FAILURE(ReopenEngine());
  versions();
  CompactRangeOptions compact;
  compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(engine_->CompactRange(compact, handles_[2], nullptr, nullptr));
  versions();
  ASSERT_OK(engine_->VerifyChecksum());
}

TEST_F(DeltaLifecycleTest,
       CommittedConsumeCsnMixedRangesSurviveGenericFallbackAndRecovery) {
  cu_index_ = true;
  ASSERT_NO_FATAL_FAILURE(OpenEngine());
  auto retained = NewTxn(false, 8, true);
  auto tx = NewTxn(false, 8, true);
  const auto a = DeltaBinaryKeyForTest(5, 7);
  const auto b = DeltaBinaryKeyForTest(5, 8);
  ASSERT_OK(tx->PutUnlock(handles_[2], a, "a-first"));
  ASSERT_OK(tx->PutUnlock(handles_[2], b, "b-first"));
  ASSERT_OK(tx->Delete(handles_[2], a));
  ASSERT_OK(tx->Delete(handles_[2], b));
  ASSERT_OK(tx->Delete(handles_[2], a));  // a shorter consume span
  ASSERT_OK(tx->PutUnlock(handles_[2], a, "a-last"));
  ASSERT_OK(tx->Delete(handles_[2], a));
  ASSERT_OK(tx->Delete(handles_[2], b));
  ASSERT_OK(tx->Delete(handles_[2], a));
  const auto committed_csn = next_csn_;
  ASSERT_NO_FATAL_FAILURE(Commit(tx.get()));
  tx.reset();
  auto versions = [&] {
    ReadOptions read;
    read.xmin = oldest_.load();
    read.snapshot_csn = next_csn_;
    std::unique_ptr<AllVersionsIterator> it(
        engine_->GetAllVersionsForDelta(read, handles_[2]));
    std::vector<std::string> values;
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      const auto entry = it->Entry();
      values.push_back(entry.value.ToString());
      EXPECT_EQ(committed_csn, entry.xmin);
      EXPECT_EQ(committed_csn, entry.xmax);
      EXPECT_EQ(SequenceType::CSN, entry.xmin_type);
      EXPECT_EQ(SequenceType::CSN, entry.xmax_type);
    }
    EXPECT_OK(it->status());
    EXPECT_EQ((std::vector<std::string>{"a-last", "a-first", "b-first"}),
              values);
  };
  versions();
  std::atomic<unsigned> folds{0};
  SyncPoint::GetInstance()->SetCallBack(
      "CompactionIterator::DeltaCommittedDeletionFolded",
      [&](void*) { ++folds; });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(engine_->Flush(FlushOptions(), handles_[2]));
  ASSERT_GT(folds, 0U);  // overlapping native envelopes used the generic path
  TablePropertiesCollection props;
  ASSERT_OK(engine_->GetPropertiesOfAllTables(handles_[2], &props));
  uint64_t entries = 0, deletions = 0;
  for (const auto& file : props) {
    entries += file.second->num_entries;
    deletions += file.second->num_deletions;
  }
  ASSERT_EQ(5U, entries);
  ASSERT_EQ(2U, deletions);
  versions();
  ASSERT_OK(retained->Rollback());
  retained.reset();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  CloseEngine();
  ASSERT_NO_FATAL_FAILURE(ReopenEngine());
  versions();
  CompactRangeOptions compact;
  compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(engine_->CompactRange(compact, handles_[2], nullptr, nullptr));
  versions();
  ASSERT_OK(engine_->VerifyChecksum());
}

TEST_F(DeltaLifecycleTest,
       AffineRunTransportRetainsSnapshotAndUnrelatedEvents) {
  cu_index_ = true;
  ASSERT_NO_FATAL_FAILURE(OpenEngine());
  auto writer = NewTxn(false, 8);
  for (unsigned off = 0; off < 600; ++off) {
    ASSERT_OK(writer->PutUnlock(
        handles_[2], DeltaBinaryKeyForTest(702, off, 1000 + off), "payload"));
    if (off < 300) {
      ASSERT_OK(writer->PutUnlock(
          handles_[2], DeltaBinaryKeyForTest(702, off, 9000), "unrelated"));
    }
  }
  ASSERT_NO_FATAL_FAILURE(Commit(writer.get()));
  writer.reset();
  const Snapshot* retained = engine_->GetSnapshot();
  auto guard = MakeScopeGuard([&] {
    if (retained) engine_->ReleaseSnapshot(retained);
  });
  std::atomic<uint64_t> written{0};
  SyncPoint::GetInstance()->SetCallBack(
      "BlockBasedTableBuilder::AffineConsumeEntries",
      [&](void* p) { written += *static_cast<uint64_t*>(p); });
  SyncPoint::GetInstance()->SetCallBack("GaussdbTxn::DeltaCleanupPublished",
                                        [&](void*) { oldest_ = next_xid_; });
  SyncPoint::GetInstance()->EnableProcessing();
  auto cleanup = NewTxn(false, 8);
  for (unsigned off = 0; off < 300; ++off)
    ASSERT_OK(cleanup->Delete(handles_[2],
                              DeltaBinaryKeyForTest(702, off, 1000 + off)));
  ASSERT_NO_FATAL_FAILURE(Commit(cleanup.get()));
  cleanup.reset();
  ASSERT_OK(engine_->Flush(FlushOptions(), handles_[2]));
  ASSERT_EQ(300U, written);
  ReadOptions old;
  old.snapshot = retained;
  for (unsigned off = 0; off < 600; ++off) {
    std::string value;
    ASSERT_OK(engine_->GetRootDB()->Get(
        old, handles_[2], DeltaBinaryKeyForTest(702, off, 1000 + off), &value));
    ASSERT_EQ("payload", value);
  }
  engine_->ReleaseSnapshot(retained);
  retained = nullptr;
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  auto verify = [&] {
    ReadOptions read;
    read.xmin = oldest_;
    read.snapshot_csn = next_csn_;
    auto reader = NewTxn(false, 8);
    for (unsigned off = 0; off < 600; ++off) {
      std::string value;
      auto status =
          reader->Get(read, handles_[2],
                      DeltaBinaryKeyForTest(702, off, 1000 + off), &value);
      if (off < 300)
        ASSERT_TRUE(status.IsNotFound());
      else {
        ASSERT_OK(status);
        ASSERT_EQ("payload", value);
      }
      if (off < 300) {
        ASSERT_OK(reader->Get(read, handles_[2],
                              DeltaBinaryKeyForTest(702, off, 9000), &value));
        ASSERT_EQ("unrelated", value);
      }
    }
    ASSERT_OK(reader->Rollback());
  };
  verify();
  CompactRangeOptions compact;
  compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(engine_->CompactRange(compact, handles_[2], nullptr, nullptr));
  verify();
  uint64_t redo = 1;
  ASSERT_OK(engine_->Checkpoint(&redo, handles_, false));
  CloseEngine();
  ASSERT_NO_FATAL_FAILURE(ReopenEngine());
  verify();
  ASSERT_OK(engine_->VerifyChecksum());
}

TEST_F(DeltaLifecycleTest, MemAffineJointFlushRetiresExactPayloadAndDeletes) {
  cu_index_ = true;
  ASSERT_NO_FATAL_FAILURE(OpenEngine());
  auto writer = NewTxn(false, 8);
  for (unsigned off = 0; off < 300; ++off)
    ASSERT_OK(writer->PutUnlock(
        handles_[2], DeltaBinaryKeyForTest(701, off, 1000 + off), "payload"));
  ASSERT_NO_FATAL_FAILURE(Commit(writer.get()));
  writer.reset();
  unsigned affine = 0;
  std::atomic<unsigned> elided{0};
  SyncPoint::GetInstance()->SetCallBack("DeltaCuConsumeIndex::Affine:Installed",
                                        [&](void*) { ++affine; });
  SyncPoint::GetInstance()->SetCallBack("GaussdbTxn::DeltaCleanupPublished",
                                        [&](void*) { oldest_ = next_xid_; });
  SyncPoint::GetInstance()->SetCallBack(
      "BuildTable::DeltaConsumeElidedEntries",
      [&](void* p) { elided += *static_cast<uint64_t*>(p); });
  SyncPoint::GetInstance()->EnableProcessing();
  auto cleanup = NewTxn(false, 8);
  for (unsigned off = 0; off < 300; ++off)
    ASSERT_OK(cleanup->Delete(handles_[2],
                              DeltaBinaryKeyForTest(701, off, 1000 + off)));
  ASSERT_NO_FATAL_FAILURE(Commit(cleanup.get()));
  cleanup.reset();
  // This tiny CU does not necessarily trigger a maintenance request. Force
  // the ordinary flush rather than mistaking no scheduled work for elision.
  ASSERT_OK(engine_->Flush(FlushOptions(), handles_[2]));
  ASSERT_OK(
      static_cast<DBImpl*>(engine_->GetRootDB())->TEST_WaitForBackgroundWork());
  ASSERT_GT(affine, 0U);
  ASSERT_EQ(300U, elided);
  ASSERT_EQ(0U, local_->delta_payload_bytes);
  ASSERT_EQ(0U, remote_->delta_payload_bytes);
  uint64_t redo = 1;
  ASSERT_OK(engine_->Checkpoint(&redo, handles_, false));
  ASSERT_EQ(0U, local_->delta_payload_bytes);
  ASSERT_EQ(0U, remote_->delta_payload_bytes);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  CloseEngine();
  ASSERT_NO_FATAL_FAILURE(ReopenEngine());
  ReadOptions read;
  read.xmin = oldest_;
  read.snapshot_csn = next_csn_;
  auto reader = NewTxn(false, 8);
  for (unsigned off = 0; off < 300; ++off) {
    std::string value;
    ASSERT_TRUE(reader
                    ->Get(read, handles_[2],
                          DeltaBinaryKeyForTest(701, off, 1000 + off), &value)
                    .IsNotFound());
  }
  ASSERT_OK(reader->Rollback());
  ASSERT_OK(engine_->VerifyChecksum());
}

TEST_F(DeltaLifecycleTest,
       CleanupCommitsCoalesceBeforeOneSweepWithoutChangingVisibility) {
  cu_index_ = true;
  ASSERT_NO_FATAL_FAILURE(OpenEngine());
  auto* impl = static_cast<DBImpl*>(engine_->GetRootDB());
  impl->StopDeltaReclamation();  // Drive the production sweep
                                 // deterministically.
  ASSERT_NO_FATAL_FAILURE(WriteRows(1024));
  std::atomic<unsigned> flushes{0};
  SyncPoint::GetInstance()->SetCallBack("DBImpl::FlushJob:Flush",
                                        [&](void*) { ++flushes; });
  SyncPoint::GetInstance()->EnableProcessing();
  auto finish = MakeScopeGuard([&] {
    EXPECT_OK(impl->TEST_WaitForBackgroundWork());
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  for (unsigned first : {0U, 256U}) {
    auto cleanup = NewTxn();
    for (unsigned row = first; row < first + 256; ++row)
      ASSERT_OK(cleanup->Delete(handles_[2], RowKey(row)));
    ASSERT_NO_FATAL_FAILURE(Commit(cleanup.get()));
    cleanup.reset();
    oldest_.store(next_xid_);
  }
  ASSERT_OK(impl->TEST_WaitForBackgroundWork());
  ASSERT_EQ(0U, flushes.load());
  ASSERT_NO_FATAL_FAILURE(ReadRow(0, false));
  ASSERT_NO_FATAL_FAILURE(ReadRow(511, false));
  ASSERT_NO_FATAL_FAILURE(ReadRow(512, true));
  RunDeltaQuietSweeps(impl);
  ASSERT_OK(impl->TEST_WaitForBackgroundWork());
  ASSERT_EQ(1U, flushes.load());
  ASSERT_NO_FATAL_FAILURE(ReadRow(0, false));
  ASSERT_NO_FATAL_FAILURE(ReadRow(511, false));
  ASSERT_NO_FATAL_FAILURE(ReadRow(512, true));
  ASSERT_NO_FATAL_FAILURE(ReadRow(1023, true));
}

TEST_F(DeltaLifecycleTest,
       JointFlushReclaimsPayloadWithoutRetainingAGeneration) {
  cu_index_ = true;
  ASSERT_NO_FATAL_FAILURE(OpenEngine());
  ASSERT_NO_FATAL_FAILURE(WriteRows(512));
  const auto before = DeltaMemory();
  auto cleanup = NewTxn();
  for (unsigned i = 0; i < 512; ++i)
    ASSERT_OK(cleanup->Delete(handles_[2], RowKey(i)));
  ASSERT_OK(cleanup->FlushWriteBufferToDB());
  ASSERT_OK(cleanup->Prepare());
  purges_.store(0);
  std::atomic<unsigned> expanded_deletes{0};
  SyncPoint::GetInstance()->SetCallBack(
      "GaussdbTxn::DeltaCleanupPublished",
      [&](void*) { oldest_.store(next_xid_); });
  SyncPoint::GetInstance()->SetCallBack("DBImpl::FlushJob:MemPurgeSuccessful",
                                        [&](void*) { ++purges_; });
  SyncPoint::GetInstance()->SetCallBack(
      "CompactionIterator:ProcessKV", [&](void* arg) {
        if (static_cast<ParsedInternalKey*>(arg)->type == kTypeDeletion)
          ++expanded_deletes;
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(cleanup->CommitWithCsn(next_csn_++));
  cleanup.reset();
  RunDeltaQuietSweeps(static_cast<DBImpl*>(engine_->GetRootDB()));
  ASSERT_OK(
      static_cast<DBImpl*>(engine_->GetRootDB())->TEST_WaitForBackgroundWork());
  ASSERT_EQ(purges_, 0U);
  ASSERT_EQ(0U, expanded_deletes);
  const auto after = DeltaMemory();
  ASSERT_LT(after, before / 4);
  // Ordinary flush may create then abandon an empty builder. No payload or
  // tombstone bytes may be appended, even though a file was opened.
  ASSERT_EQ(local_->delta_payload_bytes, 0U);
  ASSERT_EQ(remote_->delta_payload_bytes, 0U);
  ASSERT_NO_FATAL_FAILURE(ReadRow(0, false));
  ASSERT_NO_FATAL_FAILURE(ReadRow(511, false));
  fprintf(stdout,
          "delta_ram_reclaim bytes_before=%llu bytes_after=%llu local_sst=0 "
          "remote_sst=0\n",
          (unsigned long long)before, (unsigned long long)after);
  // Add one survivor: checkpoint must persist it without resurrecting the
  // retired CU, even when both its tombstones and payload disappeared in RAM.
  auto survivor = NewTxn();
  const auto survivor_key = DeltaBinaryKeyForTest(2, 0);
  ASSERT_OK(survivor->PutUnlock(handles_[2], survivor_key, "still-live"));
  ASSERT_NO_FATAL_FAILURE(Commit(survivor.get()));
  survivor.reset();
  uint64_t redo = 1;
  ASSERT_OK(engine_->Checkpoint(&redo, handles_, false));
  ASSERT_GT(local_->writes, 0U);
  CloseEngine();
  ASSERT_NO_FATAL_FAILURE(ReopenEngine());
  ASSERT_NO_FATAL_FAILURE(ReadRow(0, false));
  auto reader = NewTxn();
  ReadOptions ro;
  ro.xmin = oldest_.load();
  ro.snapshot_csn = next_csn_;
  std::string live;
  ASSERT_OK(reader->Get(ro, handles_[2], survivor_key, &live));
  ASSERT_EQ(live, "still-live");
  ASSERT_OK(reader->Rollback());
}

TEST_F(DeltaLifecycleTest, UnrelatedMiddleCuSstDoesNotForceCleanupToDisk) {
  ASSERT_NO_FATAL_FAILURE(ExerciseCuOverlapProof(false));
}
TEST_F(DeltaLifecycleTest, OccupiedCuSstStillRequiresTombstoneCoverage) {
  ASSERT_NO_FATAL_FAILURE(ExerciseCuOverlapProof(true));
}

TEST_F(DeltaLifecycleTest,
       FullConsumeSpanCannotElideAnOlderSstBetweenAbsentEndpoints) {
  cu_index_ = true;
  ASSERT_NO_FATAL_FAILURE(OpenEngine());
  auto writer = NewTxn(false, 8);
  ASSERT_OK(writer->PutUnlock(handles_[2], DeltaBinaryKeyForTest(9, 31),
                              "old-interior"));
  ASSERT_NO_FATAL_FAILURE(Commit(writer.get()));
  writer.reset();
  ASSERT_OK(engine_->Flush(FlushOptions(), handles_[2]));
  auto cleanup = NewTxn(false, 8);
  // Keep the batch below the automatic 128-delete reclaim trigger, so this
  // test reaches ordinary flush with one complete direct consume span.
  for (unsigned row = 0; row < 64; ++row)
    ASSERT_OK(cleanup->Delete(handles_[2], DeltaBinaryKeyForTest(9, row)));
  ASSERT_OK(cleanup->FlushWriteBufferToDB());
  ASSERT_EQ(1U, static_cast<GaussdbTxn*>(cleanup.get())
                    ->TEST_GetUnpreparedSequenceNumbers()
                    .size());
  std::atomic<unsigned> full_span_probes{0};
  SyncPoint::GetInstance()->SetCallBack("GaussdbTxn::DeltaCleanupPublished",
                                        [&](void*) { oldest_ = next_xid_; });
  SyncPoint::GetInstance()->SetCallBack(
      "BuildTable::DeltaExactRangeProbe", [&](void* arg) {
        const auto& bounds = *static_cast<std::array<Slice, 2>*>(arg);
        if (bounds[0] == DeltaBinaryKeyForTest(9, 0) &&
            bounds[1] == DeltaBinaryKeyForTest(9, 63))
          ++full_span_probes;
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(cleanup->Prepare());
  ASSERT_OK(cleanup->CommitWithCsn(next_csn_++));
  cleanup.reset();
  oldest_.store(next_xid_);
  ASSERT_OK(
      static_cast<DBImpl*>(engine_->GetRootDB())->TEST_WaitForBackgroundWork());
  ASSERT_OK(engine_->Flush(FlushOptions(), handles_[2]));
  ASSERT_GT(full_span_probes, 0U);
  TablePropertiesCollection props;
  ASSERT_OK(engine_->GetPropertiesOfAllTables(handles_[2], &props));
  uint64_t entries = 0, deletions = 0;
  for (const auto& file : props) {
    entries += file.second->num_entries;
    deletions += file.second->num_deletions;
  }
  // Both endpoints have no older SST, but a single same-sequence span covers
  // offset 31 too. It cannot use two point proofs as an interval certificate.
  ASSERT_EQ(65U, entries);
  ASSERT_EQ(64U, deletions);
  CloseEngine();
  ASSERT_NO_FATAL_FAILURE(ReopenEngine());
  auto reader = NewTxn();
  ReadOptions read;
  read.xmin = oldest_.load();
  read.snapshot_csn = next_csn_;
  std::string value;
  ASSERT_TRUE(
      reader->Get(read, handles_[2], DeltaBinaryKeyForTest(9, 31), &value)
          .IsNotFound());
  ASSERT_OK(reader->Rollback());
  ASSERT_OK(engine_->VerifyChecksum());
}

TEST_F(DeltaLifecycleTest, SameCuDisjointPreparedDeleteCanAbortAfterFlush) {
  cu_index_ = true;
  ASSERT_NO_FATAL_FAILURE(OpenEngine());
  auto seed = NewTxn(false, 8);
  ASSERT_OK(seed->PutUnlock(handles_[2], DeltaBinaryKeyForTest(9, 0), "seed"));
  ASSERT_NO_FATAL_FAILURE(Commit(seed.get()));
  seed.reset();
  ASSERT_OK(engine_->Flush(FlushOptions(), handles_[2]));
  auto writer = NewTxn(false, 8);
  const auto key = DeltaBinaryKeyForTest(9, 1024);
  ASSERT_OK(writer->PutUnlock(handles_[2], key, "committed-payload"));
  ASSERT_NO_FATAL_FAILURE(Commit(writer.get()));
  writer.reset();
  oldest_.store(next_xid_);
  auto cleanup = NewTxn(false, 8);
  ASSERT_OK(cleanup->Delete(handles_[2], key));
  ASSERT_OK(cleanup->FlushWriteBufferToDB());
  ASSERT_OK(cleanup->Prepare());
  ASSERT_OK(engine_->Flush(FlushOptions(), handles_[2]));
  TablePropertiesCollection props;
  ASSERT_OK(engine_->GetPropertiesOfAllTables(handles_[2], &props));
  uint64_t entries = 0, deletions = 0;
  for (const auto& file : props) {
    entries += file.second->num_entries;
    deletions += file.second->num_deletions;
  }
  ASSERT_EQ(3U, entries);
  ASSERT_EQ(1U, deletions);
  ASSERT_OK(cleanup->Rollback());
  cleanup.reset();
  CloseEngine();
  ASSERT_NO_FATAL_FAILURE(ReopenEngine());
  auto verify = [&] {
    auto reader = NewTxn();
    ReadOptions read;
    read.xmin = oldest_.load();
    read.snapshot_csn = next_csn_;
    std::string value;
    ASSERT_OK(reader->Get(read, handles_[2], key, &value));
    ASSERT_EQ("committed-payload", value);
    ASSERT_OK(
        reader->Get(read, handles_[2], DeltaBinaryKeyForTest(9, 0), &value));
    ASSERT_EQ("seed", value);
    ASSERT_OK(reader->Rollback());
  };
  ASSERT_NO_FATAL_FAILURE(verify());
  CompactRangeOptions compact;
  compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(engine_->CompactRange(compact, handles_[2], nullptr, nullptr));
  ASSERT_NO_FATAL_FAILURE(verify());
  ASSERT_OK(engine_->VerifyChecksum());
}

TEST_F(DeltaLifecycleTest,
       SmallCleanupTailReclaimsWithoutMoreWritesOrCheckpoint) {
  cu_index_ = true;
  ASSERT_NO_FATAL_FAILURE(OpenEngine());
  for (unsigned count : {1U, 7U, 127U}) {
    ASSERT_NO_FATAL_FAILURE(WriteRows(count, 8192));
    const auto before = DeltaMemory();
    auto cleanup = NewTxn();
    for (unsigned row = 0; row < count; ++row)
      ASSERT_OK(cleanup->Delete(handles_[2], RowKey(row)));
    ASSERT_NO_FATAL_FAILURE(Commit(cleanup.get()));
    cleanup.reset();
    oldest_.store(next_xid_);
    // Only the one-second production sweep can drain this sub-128 tail.
    // No flush, input, manual GC or checkpoint is performed while waiting.
    for (unsigned attempt = 0; attempt < 500 && DeltaMemory() >= before / 2;
         ++attempt)
      Env::Default()->SleepForMicroseconds(10000);
    ASSERT_LT(DeltaMemory(), before / 2) << "count=" << count;
    ASSERT_NO_FATAL_FAILURE(ReadRow(0, false));
    ASSERT_EQ(local_->delta_payload_bytes, 0U);
    ASSERT_EQ(remote_->delta_payload_bytes, 0U);
  }
}

TEST_F(DeltaLifecycleTest, SmallCleanupTailKeepsNativeSnapshotAcrossFlush) {
  ASSERT_NO_FATAL_FAILURE(OpenEngine());
  ASSERT_NO_FATAL_FAILURE(WriteRows(7, 8192));
  const Snapshot* snapshot = engine_->GetSnapshot();
  ASSERT_NE(snapshot, nullptr);
  auto release = MakeScopeGuard([&] {
    if (snapshot) engine_->ReleaseSnapshot(snapshot);
  });
  auto cleanup = NewTxn();
  for (unsigned row = 0; row < 7; ++row)
    ASSERT_OK(cleanup->Delete(handles_[2], "cu1/" + std::to_string(row)));
  ASSERT_NO_FATAL_FAILURE(Commit(cleanup.get()));
  cleanup.reset();
  oldest_.store(next_xid_);
  Env::Default()->SleepForMicroseconds(1200000);
  ReadOptions read;
  read.snapshot = snapshot;
  std::string value;
  ASSERT_OK(engine_->GetRootDB()->Get(read, handles_[2], "cu1/0", &value));
  ASSERT_EQ(value, std::string(8192, 'v'));
  engine_->ReleaseSnapshot(snapshot);
  snapshot = nullptr;
  // Retired MemPurge outputs no longer pin the payload in RAM. The retained
  // snapshot can be served from an ordinary SST; correctness is observable
  // history, not a second decrease from an already empty 2 KiB memtable.
  ASSERT_NO_FATAL_FAILURE(ReadRow(0, false));
  uint64_t redo = 1;
  ASSERT_OK(engine_->Checkpoint(&redo, handles_, false));
  CloseEngine();
  ASSERT_NO_FATAL_FAILURE(ReopenEngine());
  ASSERT_NO_FATAL_FAILURE(ReadRow(0, false));
  ASSERT_OK(engine_->VerifyChecksum());
}

TEST_F(DeltaLifecycleTest, NativeSnapshotPinsPayloadThenIdleSweepReclaimsIt) {
  ASSERT_NO_FATAL_FAILURE(OpenEngine());
  ASSERT_EQ(engine_->GetOptions(handles_[2]).max_write_buffer_size_to_maintain,
            0);
  ASSERT_NO_FATAL_FAILURE(WriteRows(512));
  const Snapshot* snapshot = engine_->GetSnapshot();
  ASSERT_NE(snapshot, nullptr);
  auto release = MakeScopeGuard([&] { engine_->ReleaseSnapshot(snapshot); });
  SyncPoint::GetInstance()->SetCallBack("GaussdbTxn::DeltaCleanupPublished",
                                        [&](void*) { oldest_ = next_xid_; });
  SyncPoint::GetInstance()->EnableProcessing();
  auto cleanup = NewTxn();
  for (unsigned i = 0; i < 512; ++i)
    ASSERT_OK(cleanup->Delete(handles_[2], "cu1/" + std::to_string(i)));
  ASSERT_NO_FATAL_FAILURE(Commit(cleanup.get()));
  cleanup.reset();
  ASSERT_OK(
      static_cast<DBImpl*>(engine_->GetRootDB())->TEST_WaitForBackgroundWork());
  ReadOptions native;
  native.snapshot = snapshot;
  std::string value;
  ASSERT_OK(engine_->GetRootDB()->Get(native, handles_[2], "cu1/0", &value));
  ASSERT_EQ(value, std::string(512, 'v'));
  const auto pinned = DeltaMemory();
  ASSERT_GT(pinned, 64U << 10);
  release.Dismiss();
  engine_->ReleaseSnapshot(snapshot);
  uint64_t after = pinned;
  // No data writes, flush, checkpoint or forced compaction after release.
  for (unsigned attempt = 0; attempt < 250; ++attempt) {
    after = DeltaMemory();
    if (after < pinned / 4) break;
    Env::Default()->SleepForMicroseconds(10000);
  }
  ASSERT_LT(after, pinned / 4);
  fprintf(stdout,
          "delta_idle_reclaim pinned_bytes=%llu after_release_bytes=%llu\n",
          (unsigned long long)pinned, (unsigned long long)after);
}

TEST_F(DeltaLifecycleTest, InFlightIteratorRetainsOnlyItsRetiredPayload) {
  ASSERT_NO_FATAL_FAILURE(OpenEngine());
  ASSERT_NO_FATAL_FAILURE(WriteRows(512));
  std::unique_ptr<Iterator> old(
      engine_->GetRootDB()->NewIterator(ReadOptions(), handles_[2]));
  old->SeekToFirst();
  ASSERT_TRUE(old->Valid());
  SyncPoint::GetInstance()->SetCallBack("GaussdbTxn::DeltaCleanupPublished",
                                        [&](void*) { oldest_ = next_xid_; });
  SyncPoint::GetInstance()->EnableProcessing();
  auto cleanup = NewTxn();
  for (unsigned i = 0; i < 512; ++i)
    ASSERT_OK(cleanup->Delete(handles_[2], "cu1/" + std::to_string(i)));
  ASSERT_NO_FATAL_FAILURE(Commit(cleanup.get()));
  cleanup.reset();
  RunDeltaQuietSweeps(static_cast<DBImpl*>(engine_->GetRootDB()));
  ASSERT_OK(
      static_cast<DBImpl*>(engine_->GetRootDB())->TEST_WaitForBackgroundWork());
  ASSERT_NO_FATAL_FAILURE(ReadRow(0, false));
  const auto pinned = DeltaMemory();
  ASSERT_GT(pinned, 64U << 10);
  unsigned count = 0;
  for (old->SeekToFirst(); old->Valid(); old->Next()) {
    ASSERT_EQ(old->value(), std::string(512, 'v'));
    ++count;
  }
  ASSERT_OK(old->status());
  ASSERT_EQ(count, 512U);
  old.reset();
  ASSERT_LT(DeltaMemory(), pinned / 4);
}

TEST_F(DeltaLifecycleTest,
       NativeConflictCheckStillFindsNewerWriteWithoutHistory) {
  ASSERT_NO_FATAL_FAILURE(OpenEngine());
  ASSERT_NO_FATAL_FAILURE(WriteRows(256));
  TransactionOptions options;
  options.set_snapshot = true;
  options.csn = next_csn_;
  std::unique_ptr<Transaction> old(
      engine_->BeginTransaction(WriteOptions(), options));
  ASSERT_NE(old, nullptr);
  ASSERT_OK(old->SetName(std::to_string(next_xid_++)));
  auto writer = NewTxn();
  ASSERT_OK(writer->PutUnlock(handles_[2], "cu1/0", "newer"));
  ASSERT_NO_FATAL_FAILURE(Commit(writer.get()));
  writer.reset();
  ASSERT_OK(engine_->Flush(FlushOptions(), handles_[2]));
  ReadOptions read;
  read.xmin = oldest_.load();
  read.snapshot_csn = options.csn;
  std::string value;
  const auto status = old->GetForUpdate(read, handles_[2], "cu1/0", &value);
  ASSERT_TRUE(status.IsBusy()) << status.ToString();
  ASSERT_OK(old->Rollback());
}

TEST_F(DeltaLifecycleTest,
       PreparedAndRolledBackDeletesKeepOldSnapshotReadable) {
  ASSERT_NO_FATAL_FAILURE(OpenEngine());
  ASSERT_NO_FATAL_FAILURE(WriteRows(256));
  const auto old_csn = next_csn_;
  auto rollback = NewTxn();
  for (unsigned i = 0; i < 256; ++i)
    ASSERT_OK(rollback->Delete(handles_[2], "cu1/" + std::to_string(i)));
  ASSERT_OK(rollback->FlushWriteBufferToDB());
  ASSERT_NO_FATAL_FAILURE(ReadRow(0, true));
  ASSERT_OK(rollback->Rollback());
  rollback.reset();
  auto cleanup = NewTxn();
  for (unsigned i = 0; i < 256; ++i)
    ASSERT_OK(cleanup->Delete(handles_[2], "cu1/" + std::to_string(i)));
  ASSERT_OK(cleanup->FlushWriteBufferToDB());
  ASSERT_OK(cleanup->Prepare());
  ASSERT_NO_FATAL_FAILURE(ReadRow(0, true, old_csn));
  ASSERT_OK(engine_->Flush(FlushOptions(), handles_[2]));
  CompactRangeOptions compact;
  compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(engine_->CompactRange(compact, handles_[2], nullptr, nullptr));
  ASSERT_NO_FATAL_FAILURE(ReadRow(255, true, old_csn));
  ASSERT_OK(cleanup->CommitWithCsn(next_csn_++));
  cleanup.reset();
  ASSERT_OK(
      static_cast<DBImpl*>(engine_->GetRootDB())->TEST_WaitForBackgroundWork());
  ASSERT_NO_FATAL_FAILURE(ReadRow(0, true, old_csn));
  ASSERT_NO_FATAL_FAILURE(ReadRow(0, false));
  uint64_t redo = 1;
  ASSERT_OK(engine_->Checkpoint(&redo, handles_, false));
  CloseEngine();
  ASSERT_NO_FATAL_FAILURE(ReopenEngine());
  ASSERT_NO_FATAL_FAILURE(ReadRow(0, true, old_csn));
  ASSERT_NO_FATAL_FAILURE(ReadRow(0, false));
}

TEST_F(DeltaLifecycleTest,
       ExistingSstKeepsDeletionCoverageAndNewValuesSurvive) {
  ASSERT_NO_FATAL_FAILURE(OpenEngine());
  ASSERT_NO_FATAL_FAILURE(WriteRows(512));
  ASSERT_OK(engine_->Flush(FlushOptions(), handles_[2]));
  auto cleanup = NewTxn();
  for (unsigned i = 0; i < 512; ++i)
    ASSERT_OK(cleanup->Delete(handles_[2], "cu1/" + std::to_string(i)));
  ASSERT_OK(cleanup->PutUnlock(handles_[2], "other-cu/live",
                               std::string(128U << 10, 'x')));
  SyncPoint::GetInstance()->SetCallBack("GaussdbTxn::DeltaCleanupPublished",
                                        [&](void*) { oldest_ = next_xid_; });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_NO_FATAL_FAILURE(Commit(cleanup.get()));
  cleanup.reset();
  ASSERT_OK(
      static_cast<DBImpl*>(engine_->GetRootDB())->TEST_WaitForBackgroundWork());
  ASSERT_NO_FATAL_FAILURE(ReadRow(0, false));
  uint64_t redo = 1;
  ASSERT_OK(engine_->Checkpoint(&redo, handles_, false));
  CloseEngine();
  ASSERT_NO_FATAL_FAILURE(ReopenEngine());
  ASSERT_NO_FATAL_FAILURE(ReadRow(511, false));
  CompactRangeOptions compact;
  compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(engine_->CompactRange(compact, handles_[2], nullptr, nullptr));
  ASSERT_NO_FATAL_FAILURE(ReadRow(0, false));
  auto reader = NewTxn();
  ReadOptions ro;
  ro.xmin = oldest_.load();
  ro.snapshot_csn = next_csn_;
  std::string value;
  ASSERT_OK(reader->Get(ro, handles_[2], "other-cu/live", &value));
  ASSERT_EQ(value, std::string(128U << 10, 'x'));
  ASSERT_OK(reader->Rollback());
}

TEST_F(DeltaLifecycleTest,
       ConsumedOnDiskCuIsReclaimedWithoutAnotherCheckpoint) {
  ASSERT_NO_FATAL_FAILURE(OpenEngine());
  ASSERT_NO_FATAL_FAILURE(WriteRows(512));
  ASSERT_OK(engine_->Flush(FlushOptions(), handles_[2]));
  ASSERT_OK(engine_->SetOptions(handles_[2],
                                {{"disable_auto_compactions", "false"},
                                 {"level0_file_num_compaction_trigger", "100"},
                                 {"level0_slowdown_writes_trigger", "200"},
                                 {"level0_stop_writes_trigger", "300"}}));
  SyncPoint::GetInstance()->SetCallBack("GaussdbTxn::DeltaCleanupPublished",
                                        [&](void*) { oldest_ = next_xid_; });
  SyncPoint::GetInstance()->EnableProcessing();
  auto cleanup = NewTxn();
  for (unsigned i = 0; i < 512; ++i)
    ASSERT_OK(cleanup->Delete(handles_[2], "cu1/" + std::to_string(i)));
  ASSERT_NO_FATAL_FAILURE(Commit(cleanup.get()));
  cleanup.reset();
  ASSERT_OK(
      static_cast<DBImpl*>(engine_->GetRootDB())->TEST_WaitForBackgroundWork());
  ASSERT_NO_FATAL_FAILURE(ReadRow(0, false));
  LocalSstSpace space;
  // Candidate commits are coalesced by the one-second production sweep.
  for (unsigned attempt = 0; attempt < 500; ++attempt) {
    ASSERT_OK(GetLocalSstSpace(engine_->GetFileSystem(), "", &space));
    if (space.bytes == 0) break;
    Env::Default()->SleepForMicroseconds(10000);
  }
  ASSERT_EQ(space.bytes, 0U);
  ASSERT_GT(local_->deletes, 0U);
  ASSERT_EQ(remote_->delta_payload_bytes, 0U);
}

TEST_F(DeltaLifecycleTest, SavepointRollbackDoesNotMakePayloadReclaimable) {
  ASSERT_NO_FATAL_FAILURE(OpenEngine());
  ASSERT_NO_FATAL_FAILURE(WriteRows(256));
  auto tx = NewTxn();
  tx->SetSavePoint();
  for (unsigned i = 0; i < 256; ++i)
    ASSERT_OK(tx->Delete(handles_[2], "cu1/" + std::to_string(i)));
  ASSERT_OK(tx->FlushWriteBufferToDB());
  ASSERT_OK(tx->RollbackToSavePoint());
  ASSERT_NO_FATAL_FAILURE(Commit(tx.get()));
  tx.reset();
  ASSERT_OK(
      static_cast<DBImpl*>(engine_->GetRootDB())->TEST_WaitForBackgroundWork());
  ASSERT_NO_FATAL_FAILURE(ReadRow(0, true));
  uint64_t redo = 1;
  ASSERT_OK(engine_->Checkpoint(&redo, handles_, false));
  CloseEngine();
  ASSERT_NO_FATAL_FAILURE(ReopenEngine());
  ASSERT_NO_FATAL_FAILURE(ReadRow(255, true));
}

TEST_F(DeltaLifecycleTest, DeltaMemoryPressureSchedulesResidualImmutableWork) {
  ASSERT_NO_FATAL_FAILURE(OpenEngine());
  auto* root = static_cast<DBImpl*>(engine_->GetRootDB());
  auto* cfd = static_cast<ColumnFamilyHandleImpl*>(handles_[2])->cfd();
  ASSERT_OK(engine_->PauseBackgroundWork());
  // Build residual-immutable pressure without a foreground flush request.
  for (unsigned cu : {4U, 8U, 12U}) {
    auto writer = NewTxn(false, 8, true);
    for (unsigned row = 0; row < 128; ++row)
      ASSERT_OK(writer->PutUnlock(handles_[2], DeltaBinaryKeyForTest(cu, row),
                                  std::string(512, 'p')));
    ASSERT_NO_FATAL_FAILURE(Commit(writer.get()));
    writer.reset();
    ASSERT_OK(root->TEST_SwitchMemtable(cfd));
  }
  uint64_t stopped = 0;
  ASSERT_TRUE(
      engine_->GetIntProperty(DB::Properties::kIsWriteStopped, &stopped));
  ASSERT_EQ(stopped, 1U);
  oldest_ = next_xid_;
  ASSERT_OK(engine_->ContinueBackgroundWork());
  ASSERT_OK(root->TEST_WaitForBackgroundWork());
  ASSERT_TRUE(
      engine_->GetIntProperty(DB::Properties::kIsWriteStopped, &stopped));
  ASSERT_EQ(stopped, 0U);
  // Retired generations cannot be republished. Pressure persists survivors
  // through the normal flush and leaves no silent immutable behind.
  ASSERT_GT(local_->delta_payload_bytes, 0U);
  ASSERT_EQ(remote_->delta_payload_bytes, 0U);
  auto reader = NewTxn(false, 8, true);
  ReadOptions read;
  read.xmin = oldest_;
  read.snapshot_csn = next_csn_;
  for (unsigned cu : {4U, 8U, 12U}) {
    std::string value;
    ASSERT_OK(
        reader->Get(read, handles_[2], DeltaBinaryKeyForTest(cu, 127), &value));
    ASSERT_EQ(value, std::string(512, 'p'));
  }
}

TEST_F(DeltaLifecycleTest, ManualFlushAdmissionSchedulesSilentImmutables) {
  ASSERT_NO_FATAL_FAILURE(OpenEngine());
  auto* root = static_cast<DBImpl*>(engine_->GetRootDB());
  auto* cfd = static_cast<ColumnFamilyHandleImpl*>(handles_[2])->cfd();
  for (unsigned cu : {4U, 8U}) {
    auto writer = NewTxn(false, 8, true);
    for (unsigned row = 0; row < 128; ++row)
      ASSERT_OK(writer->PutUnlock(handles_[2], DeltaBinaryKeyForTest(cu, row),
                                  std::string(512, 'p')));
    ASSERT_NO_FATAL_FAILURE(Commit(writer.get()));
    writer.reset();
    ASSERT_OK(root->TEST_SwitchMemtable(cfd));
  }
  oldest_ = next_xid_;
  std::atomic<bool> entered{false}, queued_before_wait{false};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::WaitUntilFlushWouldNotStallWrites:StallWait", [&](void*) {
        if (!entered.load()) {
          queued_before_wait = cfd->queued_for_flush();
          entered = true;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  // Rescue lets the pre-fix test fail an assertion instead of hanging the
  // runner. The admission path must queue work before needing this rescue.
  std::thread rescue([&] {
    while (!entered.load()) Env::Default()->SleepForMicroseconds(100);
    FlushOptions force;
    force.wait = false;
    force.allow_write_stall = true;
    EXPECT_OK(engine_->Flush(force, handles_[2]));
  });
  const auto result = engine_->Flush(FlushOptions(), handles_[2]);
  rescue.join();
  ASSERT_OK(result);
  ASSERT_TRUE(queued_before_wait.load());
  ASSERT_GT(local_->delta_payload_bytes, 0U);
  uint64_t immutable = 1;
  ASSERT_TRUE(engine_->GetIntProperty(
      handles_[2], DB::Properties::kNumImmutableMemTable, &immutable));
  ASSERT_EQ(immutable, 0U);
}

TEST_F(DeltaLifecycleTest, ManualFlushSupersedesQueuedRamReclamation) {
  ASSERT_NO_FATAL_FAILURE(OpenEngine());
  auto writer = NewTxn(false, 8, true);
  for (unsigned cu : {4U, 8U})
    for (unsigned row = 0; row < 128; ++row)
      ASSERT_OK(writer->PutUnlock(handles_[2], DeltaBinaryKeyForTest(cu, row),
                                  std::string(512, 'p')));
  ASSERT_NO_FATAL_FAILURE(Commit(writer.get()));
  writer.reset();
  SyncPoint::GetInstance()->SetCallBack("GaussdbTxn::DeltaCleanupPublished",
                                        [&](void*) { oldest_ = next_xid_; });
  SyncPoint::GetInstance()->EnableProcessing();
  // Freeze execution, not request insertion: the reclamation request is first
  // in the native flush queue when manual persistence is requested.
  ASSERT_OK(engine_->PauseBackgroundWork());
  auto cleanup = NewTxn(false, 8, true);
  for (unsigned row = 0; row < 128; ++row)
    ASSERT_OK(cleanup->Delete(handles_[2], DeltaBinaryKeyForTest(4, row)));
  ASSERT_NO_FATAL_FAILURE(Commit(cleanup.get()));
  cleanup.reset();
  RunDeltaQuietSweeps(static_cast<DBImpl*>(engine_->GetRootDB()));
  FlushOptions flush;
  flush.wait = false;
  flush.allow_write_stall = true;
  ASSERT_OK(engine_->Flush(flush, handles_[2]));
  ASSERT_OK(engine_->ContinueBackgroundWork());
  ASSERT_OK(
      static_cast<DBImpl*>(engine_->GetRootDB())->TEST_WaitForBackgroundWork());
  // A manual flush must persist the surviving CU, rather than just replacing
  // the source with a silent MemPurge output having the same memtable ID.
  ASSERT_GT(local_->delta_payload_bytes, 0U);
  uint64_t immutable = 1;
  ASSERT_TRUE(engine_->GetIntProperty(
      handles_[2], DB::Properties::kNumImmutableMemTable, &immutable));
  ASSERT_EQ(immutable, 0U);
  uint64_t redo = 1;
  ASSERT_OK(engine_->Checkpoint(&redo, handles_, false));
  CloseEngine();
  ASSERT_NO_FATAL_FAILURE(ReopenEngine());
  auto reader = NewTxn(false, 8, true);
  ReadOptions read;
  read.xmin = oldest_;
  read.snapshot_csn = next_csn_;
  std::string value;
  ASSERT_TRUE(
      reader->Get(read, handles_[2], DeltaBinaryKeyForTest(4, 0), &value)
          .IsNotFound());
  ASSERT_OK(
      reader->Get(read, handles_[2], DeltaBinaryKeyForTest(8, 0), &value));
  ASSERT_EQ(value, std::string(512, 'p'));
}

TEST_F(DeltaLifecycleTest,
       ReclaimFlushWithConcurrentNewGenerationKeepsNewestValueAndProgresses) {
  cu_index_ = true;
  ASSERT_NO_FATAL_FAILURE(OpenEngine());
  ASSERT_NO_FATAL_FAILURE(WriteRows(257));
  auto* impl = static_cast<DBImpl*>(engine_->GetRootDB());
  std::mutex mutex;
  std::condition_variable changed;
  bool entered = false, release = false;
  std::atomic<unsigned> purges{0};
  SyncPoint::GetInstance()->SetCallBack("GaussdbTxn::DeltaCleanupPublished",
                                        [&](void*) { oldest_ = next_xid_; });
  SyncPoint::GetInstance()->SetCallBack("DBImpl::FlushJob:MemPurgeSuccessful",
                                        [&](void*) { ++purges; });
  SyncPoint::GetInstance()->SetCallBack(
      "FlushJob::WriteLevel0Table:num_memtables", [&](void*) {
        std::unique_lock<std::mutex> lock(mutex);
        if (entered) return;
        entered = true;
        changed.notify_all();
        changed.wait(lock, [&] { return release; });
      });
  auto finish = MakeScopeGuard([&] {
    {
      std::lock_guard<std::mutex> lock(mutex);
      release = true;
    }
    changed.notify_all();
    EXPECT_OK(impl->TEST_WaitForBackgroundWork());
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  SyncPoint::GetInstance()->EnableProcessing();
  auto cleanup = NewTxn();
  for (unsigned row = 1; row < 257; ++row)
    ASSERT_OK(cleanup->Delete(handles_[2], RowKey(row)));
  ASSERT_NO_FATAL_FAILURE(Commit(cleanup.get()));
  cleanup.reset();
  {
    std::unique_lock<std::mutex> lock(mutex);
    ASSERT_TRUE(changed.wait_for(lock, std::chrono::seconds(10),
                                 [&] { return entered; }));
  }
  // The older reclaim job has released the DB mutex. Publish and queue a
  // newer immutable before it completes, reproducing the old failure order.
  auto writer = NewTxn();
  ASSERT_OK(writer->PutUnlock(handles_[2], RowKey(0), "newest-generation"));
  ASSERT_NO_FATAL_FAILURE(Commit(writer.get()));
  writer.reset();
  FlushOptions flush;
  flush.wait = false;
  flush.allow_write_stall = true;
  ASSERT_OK(engine_->Flush(flush, handles_[2]));
  {
    std::lock_guard<std::mutex> lock(mutex);
    release = true;
  }
  changed.notify_all();
  ASSERT_OK(impl->TEST_WaitForBackgroundWork());
  ASSERT_EQ(0U, purges);
  uint64_t immutable = 1;
  ASSERT_TRUE(engine_->GetIntProperty(
      handles_[2], DB::Properties::kNumImmutableMemTable, &immutable));
  ASSERT_EQ(0U, immutable);
  auto verify = [&] {
    auto reader = NewTxn();
    ReadOptions read;
    read.xmin = oldest_;
    read.snapshot_csn = next_csn_;
    std::string value;
    ASSERT_OK(reader->Get(read, handles_[2], RowKey(0), &value));
    ASSERT_EQ("newest-generation", value);
    for (unsigned row = 1; row < 257; ++row)
      ASSERT_TRUE(
          reader->Get(read, handles_[2], RowKey(row), &value).IsNotFound());
    ASSERT_OK(reader->Rollback());
    ASSERT_OK(engine_->VerifyChecksum());
  };
  ASSERT_NO_FATAL_FAILURE(verify());
  finish.Dismiss();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  uint64_t redo = 1;
  ASSERT_OK(engine_->Checkpoint(&redo, handles_, false));
  CloseEngine();
  ASSERT_NO_FATAL_FAILURE(ReopenEngine());
  ASSERT_NO_FATAL_FAILURE(verify());
}

TEST_F(DeltaLifecycleTest, ManualFlushCoalescesWithRunningReclaimFlush) {
  ASSERT_NO_FATAL_FAILURE(OpenEngine());
  auto writer = NewTxn(false, 8, true);
  for (unsigned cu : {4U, 8U})
    for (unsigned row = 0; row < 128; ++row)
      ASSERT_OK(writer->PutUnlock(handles_[2], DeltaBinaryKeyForTest(cu, row),
                                  std::string(512, 'p')));
  ASSERT_NO_FATAL_FAILURE(Commit(writer.get()));
  writer.reset();
  SyncPoint::GetInstance()->SetCallBack("GaussdbTxn::DeltaCleanupPublished",
                                        [&](void*) { oldest_ = next_xid_; });
  SyncPoint::GetInstance()->EnableProcessing();
  std::atomic<unsigned> requested{0};
  SyncPoint::GetInstance()->SetCallBack("DBImpl::FlushJob:Flush", [&](void*) {
    if (requested.fetch_add(1) != 0) return;
    FlushOptions flush;
    flush.wait = false;
    flush.allow_write_stall = true;
    ASSERT_OK(engine_->Flush(flush, handles_[2]));
  });
  auto cleanup = NewTxn(false, 8, true);
  for (unsigned row = 0; row < 128; ++row)
    ASSERT_OK(cleanup->Delete(handles_[2], DeltaBinaryKeyForTest(4, row)));
  ASSERT_NO_FATAL_FAILURE(Commit(cleanup.get()));
  cleanup.reset();
  // Enter the periodic maintenance path after the command snapshot is gone.
  // No commit/destructor hook performs synchronous maintenance any longer.
  RunDeltaQuietSweeps(static_cast<DBImpl*>(engine_->GetRootDB()));
  ASSERT_OK(
      static_cast<DBImpl*>(engine_->GetRootDB())->TEST_WaitForBackgroundWork());
  // A manual flush must persist the surviving CU, rather than just replacing
  // the source with a silent MemPurge output having the same memtable ID.
  ASSERT_GT(requested.load(), 0U);
  ASSERT_GT(local_->delta_payload_bytes, 0U);
  uint64_t immutable = 1;
  ASSERT_TRUE(engine_->GetIntProperty(
      handles_[2], DB::Properties::kNumImmutableMemTable, &immutable));
  ASSERT_EQ(immutable, 0U);
  uint64_t redo = 1;
  ASSERT_OK(engine_->Checkpoint(&redo, handles_, false));
  CloseEngine();
  ASSERT_NO_FATAL_FAILURE(ReopenEngine());
  auto reader = NewTxn(false, 8, true);
  ReadOptions read;
  read.xmin = oldest_;
  read.snapshot_csn = next_csn_;
  std::string value;
  ASSERT_TRUE(
      reader->Get(read, handles_[2], DeltaBinaryKeyForTest(4, 0), &value)
          .IsNotFound());
  ASSERT_OK(
      reader->Get(read, handles_[2], DeltaBinaryKeyForTest(8, 0), &value));
  ASSERT_EQ(value, std::string(512, 'p'));
}

TEST_F(DeltaLifecycleTest,
       NativeDeleteOpaqueXlogWalReplayPreservesCsnAcrossReopen) {
  ASSERT_NO_FATAL_FAILURE(OpenEngine());
  std::vector<std::string> records;
  std::mutex records_mutex;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::WriteToWAL:log_entry", [&](void* arg) {
        std::lock_guard<std::mutex> lock(records_mutex);
        records.push_back(static_cast<Slice*>(arg)->ToString());
      });
  SyncPoint::GetInstance()->EnableProcessing();
  auto writer = NewTxn(false, 8, true);
  for (unsigned row = 0; row < 128; ++row)
    ASSERT_OK(writer->PutUnlock(handles_[2], DeltaBinaryKeyForTest(71, row),
                                "payload"));
  ASSERT_NO_FATAL_FAILURE(Commit(writer.get()));
  writer.reset();
  auto cleanup = NewTxn(false, 8, true);
  for (unsigned row = 0; row < 128; ++row)
    ASSERT_OK(cleanup->Delete(handles_[2], DeltaBinaryKeyForTest(71, row)));
  ASSERT_OK(cleanup->FlushWriteBufferToDB());
  ASSERT_OK(cleanup->Prepare());
  const auto sequences = static_cast<GaussdbTxn*>(cleanup.get())
                             ->TEST_GetUnpreparedSequenceNumbers();
  ASSERT_FALSE(sequences.empty());
  const auto expected_csn = next_csn_++;
  ASSERT_OK(cleanup->CommitWithCsn(expected_csn));
  cleanup.reset();
  SyncPoint::GetInstance()->DisableProcessing();
  CloseEngine();
  ASSERT_GE(records.size(), 6U);
  const auto replay_path = root_ + "/opaque-xlog";
  std::filesystem::create_directories(replay_path);
  DBOptions options;
  options.env = Env::Default();
  WalApplyer applyer;
  ASSERT_OK(applyer.Open(replay_path, options, transaction_options_));
  auto close = MakeScopeGuard([&] { EXPECT_OK(applyer.Close()); });
  uint64_t lsn = 100;
  for (const auto& record : records) {
    fprintf(stdout, "simulated_xlog_record lsn=%llu bytes=%s\n",
            (unsigned long long)lsn, Slice(record).ToString(true).c_str());
    ASSERT_OK(applyer.ApplyWal(record, lsn++));
  }
  for (const auto& sequence : sequences)
    for (size_t i = 0; i < sequence.second; ++i) {
      CommitSequenceNumber csn = kInvalidCsn;
      ASSERT_OK(
          applyer.GetCsnlog().CSNLogGetCommitSeqNo(sequence.first + i, csn));
      ASSERT_EQ(csn, expected_csn);
    }
  ASSERT_OK(applyer.Close());
  close.Dismiss();
  WalApplyer reopened;
  ASSERT_OK(reopened.Open(replay_path, options, transaction_options_));
  auto close_reopened = MakeScopeGuard([&] { EXPECT_OK(reopened.Close()); });
  for (const auto& sequence : sequences) {
    CommitSequenceNumber csn = kInvalidCsn;
    ASSERT_OK(reopened.GetCsnlog().CSNLogGetCommitSeqNo(sequence.first, csn));
    ASSERT_EQ(csn, expected_csn);
  }
}

TEST_F(DeltaLifecycleTest, NativeDeleteBinarySmallTailRetiresWithoutMemPurge) {
  ASSERT_NO_FATAL_FAILURE(OpenEngine());
  // An explicit generic MemPurge threshold must not republish Delta payload
  // generations or bypass the normal flush/snapshot retention contract.
  ASSERT_OK(engine_->SetOptions(
      handles_[2], {{"experimental_mempurge_threshold", "2.0"}}));
  std::atomic<unsigned> purges{0};
  SyncPoint::GetInstance()->SetCallBack("DBImpl::FlushJob:MemPurgeSuccessful",
                                        [&](void*) { ++purges; });
  SyncPoint::GetInstance()->EnableProcessing();
  for (unsigned count : {1U, 7U, 127U}) {
    auto writer = NewTxn();
    for (unsigned row = 0; row < count; ++row)
      ASSERT_OK(writer->PutUnlock(handles_[2],
                                  DeltaBinaryKeyForTest(count * 4, row),
                                  std::string(8192, 'p')));
    ASSERT_NO_FATAL_FAILURE(Commit(writer.get()));
    writer.reset();
    const auto before = DeltaMemory();
    auto cleanup = NewTxn(true);
    for (unsigned row = 0; row < count; ++row)
      ASSERT_OK(
          cleanup->Delete(handles_[2], DeltaBinaryKeyForTest(count * 4, row)));
    ASSERT_NO_FATAL_FAILURE(Commit(cleanup.get()));
    cleanup.reset();
    oldest_ = next_xid_;
    for (unsigned attempt = 0; attempt < 300 && DeltaMemory() + 4096 >= before;
         ++attempt)
      Env::Default()->SleepForMicroseconds(10000);
    ASSERT_LT(DeltaMemory() + 4096, before) << "tail=" << count;
    // Generic native filtering may also prove an empty output. Neither an
    // empty nor a nonempty flush is allowed to republish an old generation.
    ASSERT_EQ(0U, purges);
    ASSERT_EQ(remote_->delta_payload_bytes, 0U);
    auto reader = NewTxn();
    ReadOptions read;
    read.xmin = oldest_;
    read.snapshot_csn = next_csn_;
    std::string value;
    for (unsigned row = 0; row < count; ++row)
      ASSERT_TRUE(reader
                      ->Get(read, handles_[2],
                            DeltaBinaryKeyForTest(count * 4, row), &value)
                      .IsNotFound());
    ASSERT_OK(reader->Rollback());
    ASSERT_OK(engine_->VerifyChecksum());
  }
}

void DeltaLifecycleTest::ExerciseThreeMergeShapes() {
  ASSERT_NO_FATAL_FAILURE(OpenEngine());
  std::vector<std::string> consumed, survivors;
  // insert merge: dense event=1; update/delete merge: sparse rows and multiple
  // event keys at one offset. All three consume exact source Delta records.
  for (unsigned shape = 0; shape < 3; ++shape) {
    for (unsigned row = 0; row < 96; ++row) {
      for (uint64_t event : {1U, 2U, 9U}) {
        const auto key = DeltaBinaryKeyForTest(100 + shape, row, event);
        bool take = shape == 0   ? event == 1
                    : shape == 1 ? (row % 3 != 1 && event != 9)
                                 : (row % 5 == 0 && event != 1);
        (take ? consumed : survivors).push_back(key);
      }
    }
  }
  auto writer = NewTxn();
  for (const auto* keys : {&consumed, &survivors})
    for (const auto& key : *keys) {
      ASSERT_OK(writer->PutUnlock(handles_[2], key, "payload"));
      ASSERT_OK(writer->PutUnlock(handles_[1], key, "tid"));
    }
  ASSERT_OK(writer->PutUnlock(handles_[3], "desc", "merged CU"));
  ASSERT_NO_FATAL_FAILURE(Commit(writer.get()));
  writer.reset();
  const Snapshot* snapshot = engine_->GetSnapshot();
  auto release = MakeScopeGuard([&] {
    if (snapshot) engine_->ReleaseSnapshot(snapshot);
  });
  auto cleanup = NewTxn(true);
  for (const auto& key : consumed) ASSERT_OK(cleanup->Delete(handles_[2], key));
  ASSERT_NO_FATAL_FAILURE(Commit(cleanup.get()));
  cleanup.reset();
  ReadOptions read;
  read.xmin = oldest_;
  read.snapshot_csn = next_csn_;
  auto reader = NewTxn();
  std::string value;
  for (const auto& key : consumed) {
    ASSERT_TRUE(reader->Get(read, handles_[2], key, &value).IsNotFound());
    ASSERT_OK(reader->Get(read, handles_[1], key, &value));
    ASSERT_EQ(value, "tid");
  }
  for (const auto& key : survivors) {
    ASSERT_OK(reader->Get(read, handles_[2], key, &value));
    ASSERT_EQ(value, "payload");
  }
  ASSERT_OK(reader->Get(read, handles_[3], "desc", &value));
  ASSERT_EQ(value, "merged CU");
  ASSERT_OK(reader->Rollback());
  reader.reset();
  uint64_t redo = 1;
  ASSERT_OK(engine_->Checkpoint(&redo, handles_, false));
  ReadOptions native;
  native.snapshot = snapshot;
  for (const auto& key : consumed) {
    ASSERT_OK(engine_->GetRootDB()->Get(native, handles_[2], key, &value));
    ASSERT_EQ(value, "payload");
  }
  engine_->ReleaseSnapshot(snapshot);
  snapshot = nullptr;
  CloseEngine();
  ASSERT_NO_FATAL_FAILURE(ReopenEngine());
  reader = NewTxn();
  read.snapshot_csn = next_csn_;
  for (const auto& key : consumed)
    ASSERT_TRUE(reader->Get(read, handles_[2], key, &value).IsNotFound());
  for (const auto& key : survivors)
    ASSERT_OK(reader->Get(read, handles_[2], key, &value));
}

TEST_F(DeltaLifecycleTest,
       NativeDeleteThreeMergeShapesPreserveHolesEventsAndOldSnapshot) {
  ASSERT_NO_FATAL_FAILURE(ExerciseThreeMergeShapes());
}
TEST_F(DeltaLifecycleTest, CuIndexThreeMergeShapesAndOldSnapshot) {
  cu_index_ = true;
  ASSERT_NO_FATAL_FAILURE(ExerciseThreeMergeShapes());
}

void DeltaLifecycleTest::ExerciseUpperLayerCleanupContract() {
  ASSERT_NO_FATAL_FAILURE(OpenEngine());
  std::map<std::string, std::string> original;
  std::vector<std::string> holes;
  uint64_t cu = 401;
  // These are actual row counts, not CU capacities. Two transactions append
  // to each CU, starting at a nonzero offset and leaving allocation holes.
  for (uint32_t count : {1U, 17U, 255U, 258U, 513U}) {
    for (uint32_t part = 0; part < 2; ++part) {
      auto writer = NewTxn(false, 8, true);
      const uint32_t begin = part == 0 ? 0 : count / 2;
      const uint32_t end = part == 0 ? count / 2 : count;
      for (uint32_t row = begin; row < end; ++row) {
        const uint32_t offset = 13 + row;
        if (row % 11 == 3) {
          holes.push_back(DeltaBinaryKeyForTest(cu, offset));
          continue;
        }
        for (uint64_t event : {1U, 7U, 19U}) {
          if (event != 1 && row % 13 != 0) continue;
          auto key = DeltaBinaryKeyForTest(cu, offset, event);
          auto value = std::to_string(cu) + "/" + std::to_string(offset) + "/" +
                       std::to_string(event);
          original.emplace(key, value);
          ASSERT_OK(writer->PutUnlock(handles_[2], key, value));
          ASSERT_OK(writer->PutUnlock(handles_[1], key, "index"));
        }
      }
      ASSERT_NO_FATAL_FAILURE(Commit(writer.get()));
    }
    ++cu;
  }
  ASSERT_OK(engine_->Flush(FlushOptions(), handles_[2]));
  const Snapshot* retained = engine_->GetSnapshot();
  auto release_snapshot = MakeScopeGuard([&] {
    if (retained) engine_->ReleaseSnapshot(retained);
  });
  std::map<std::string, std::string> survivors = original;
  auto cleanup = NewTxn(false, 8, true);
  // Published but rolled-back cleanup must not become a coverage proof.
  const auto rolled_back_key = original.begin()->first;
  cleanup->SetSavePoint();
  ASSERT_OK(cleanup->Delete(handles_[2], rolled_back_key));
  ASSERT_OK(cleanup->FlushWriteBufferToDB());
  ASSERT_OK(cleanup->RollbackToSavePoint());
  size_t ordinal = 0;
  for (const auto& kv : original) {
    ++ordinal;
    // Leave both ordinary records and other events at the same offset alive.
    if (kv.first == rolled_back_key || ordinal % 3 == 0 ||
        kv.first.back() == 19) {
      continue;
    }
    ASSERT_OK(cleanup->Delete(handles_[2], kv.first));
    survivors.erase(kv.first);
    if (ordinal % 17 == 0) {
      ASSERT_OK(cleanup->PutUnlock(handles_[3], "desc", "merged subset"));
      ASSERT_OK(cleanup->FlushWriteBufferToDB());
    }
  }
  ASSERT_NO_FATAL_FAILURE(Commit(cleanup.get()));
  cleanup.reset();
  auto check = [&](bool check_old_snapshot) {
    auto reader = NewTxn(false, 8, true);
    ReadOptions read;
    read.xmin = oldest_;
    read.snapshot_csn = next_csn_;
    ReadOptions old;
    old.snapshot = retained;
    std::string value;
    for (const auto& kv : original) {
      auto status = reader->Get(read, handles_[2], kv.first, &value);
      if (survivors.count(kv.first)) {
        ASSERT_OK(status);
        ASSERT_EQ(kv.second, value);
      } else {
        ASSERT_TRUE(status.IsNotFound()) << status.ToString();
      }
      ASSERT_OK(reader->Get(read, handles_[1], kv.first, &value));
      ASSERT_EQ("index", value);
      if (check_old_snapshot) {
        ASSERT_OK(
            engine_->GetRootDB()->Get(old, handles_[2], kv.first, &value));
        ASSERT_EQ(kv.second, value);
      }
    }
    for (const auto& key : holes) {
      ASSERT_TRUE(reader->Get(read, handles_[2], key, &value).IsNotFound());
    }
    ASSERT_OK(reader->Rollback());
  };
  ASSERT_NO_FATAL_FAILURE(check(true));  // SST data plus RAM cleanup.
  ASSERT_OK(engine_->Flush(FlushOptions(), handles_[2]));
  ASSERT_NO_FATAL_FAILURE(check(true));
  CompactRangeOptions compact;
  compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(engine_->CompactRange(compact, handles_[2], nullptr, nullptr));
  ASSERT_NO_FATAL_FAILURE(check(true));
  engine_->ReleaseSnapshot(retained);
  retained = nullptr;
  uint64_t redo = 1;
  ASSERT_OK(engine_->Checkpoint(&redo, handles_, false));
  CloseEngine();
  ASSERT_NO_FATAL_FAILURE(ReopenEngine());
  ASSERT_NO_FATAL_FAILURE(check(false));
}

TEST_F(DeltaLifecycleTest, NativeDeleteUpperLayerPartialCuCleanupContract) {
  ASSERT_NO_FATAL_FAILURE(ExerciseUpperLayerCleanupContract());
}

TEST_F(DeltaLifecycleTest, CuIndexUpperLayerPartialCuCleanupContract) {
  cu_index_ = true;
  ASSERT_NO_FATAL_FAILURE(ExerciseUpperLayerCleanupContract());
}

void DeltaLifecycleTest::ExerciseUnindexedDuplicateBatch() {
  options_.disable_auto_compactions = false;
  ASSERT_NO_FATAL_FAILURE(OpenEngine());
  for (unsigned mode = 0; mode < 3; ++mode) {
    SCOPED_TRACE("mode=" + std::to_string(mode));
    auto tx = NewTxn(false, 8, true);
    const auto key = DeltaBinaryKeyForTest(800 + mode, 255, 7);
    const auto other = DeltaBinaryKeyForTest(800 + mode, 256, 7);
    ASSERT_OK(tx->PutUnlock(handles_[2], key, "first"));
    ASSERT_OK(tx->PutUnlock(handles_[1], key, "index"));
    ASSERT_OK(tx->PutUnlock(handles_[2], other, "neighbor"));
    ASSERT_OK(tx->PutUnlock(handles_[2], key, "second"));
    ASSERT_OK(tx->Delete(handles_[2], key));
    if (mode == 2) tx->EnableIndexing();
    ASSERT_OK(tx->PutUnlock(handles_[2], key, "final"));
    if (mode == 0) {
      ASSERT_OK(tx->FlushWriteBufferToDB());
      ASSERT_OK(tx->Prepare());
    }
    ASSERT_OK(tx->CommitWithCsn(next_csn_++));
  }
  auto check = [&] {
    auto reader = NewTxn();
    ReadOptions read;
    read.xmin = oldest_;
    read.snapshot_csn = next_csn_;
    std::string value;
    for (unsigned mode = 0; mode < 3; ++mode) {
      const auto key = DeltaBinaryKeyForTest(800 + mode, 255, 7);
      const auto other = DeltaBinaryKeyForTest(800 + mode, 256, 7);
      ASSERT_OK(reader->Get(read, handles_[2], key, &value));
      ASSERT_EQ("final", value);
      ASSERT_OK(reader->Get(read, handles_[2], other, &value));
      ASSERT_EQ("neighbor", value);
      ASSERT_OK(reader->Get(read, handles_[1], key, &value));
      ASSERT_EQ("index", value);
    }
    ASSERT_OK(reader->Rollback());
  };
  ASSERT_NO_FATAL_FAILURE(check());
  ASSERT_OK(engine_->Flush(FlushOptions(), handles_[2]));
  CompactRangeOptions compact;
  compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(engine_->CompactRange(compact, handles_[2], nullptr, nullptr));
  ASSERT_NO_FATAL_FAILURE(check());
  CloseEngine();
  ASSERT_NO_FATAL_FAILURE(ReopenEngine());
  ASSERT_NO_FATAL_FAILURE(check());
}

TEST_F(DeltaLifecycleTest, NativeUnindexedDuplicateBatchFlushAndDirectCommit) {
  ASSERT_NO_FATAL_FAILURE(ExerciseUnindexedDuplicateBatch());
}

TEST_F(DeltaLifecycleTest, CuIndexUnindexedDuplicateBatchFlushAndDirectCommit) {
  cu_index_ = true;
  ASSERT_NO_FATAL_FAILURE(ExerciseUnindexedDuplicateBatch());
}

TEST_F(DeltaLifecycleTest, ThreeCfReverseSkipsAbortedLargestKey) {
  cu_index_ = true;
  ASSERT_NO_FATAL_FAILURE(OpenEngine());
  auto writer = NewTxn(false, 8, true);
  for (unsigned cf : {1U, 2U, 3U}) {
    ASSERT_OK(
        writer->PutUnlock(handles_[cf], DeltaBinaryKeyForTest(1, 0), "a"));
    ASSERT_OK(
        writer->PutUnlock(handles_[cf], DeltaBinaryKeyForTest(1, 1), "b"));
  }
  ASSERT_NO_FATAL_FAILURE(Commit(writer.get()));
  writer.reset();
  auto aborted = NewTxn(false, 8, true);
  for (unsigned cf : {1U, 2U, 3U})
    ASSERT_OK(aborted->PutUnlock(handles_[cf], DeltaBinaryKeyForTest(2, 0),
                                 "aborted"));
  ASSERT_OK(aborted->FlushWriteBufferToDB());
  ASSERT_OK(aborted->Rollback());
  aborted.reset();
  auto reader = NewTxn(false, 8, true);
  ReadOptions read;
  read.xmin = oldest_;
  read.snapshot_csn = next_csn_;
  for (unsigned cf : {1U, 2U, 3U}) {
    SCOPED_TRACE(handles_[cf]->GetName());
    std::unique_ptr<Iterator> it(reader->GetIterator(read, handles_[cf]));
    it->SeekToLast();
    ASSERT_TRUE(it->Valid());
    ASSERT_EQ("b", it->value().ToString());
    it->Prev();
    ASSERT_TRUE(it->Valid());
    ASSERT_EQ("a", it->value().ToString());
    it->Prev();
    ASSERT_FALSE(it->Valid());
    ASSERT_OK(it->status());
  }
  ASSERT_OK(reader->Rollback());
}

void DeltaLifecycleTest::ExerciseUpperLayerDifferential(
    uint64_t seed, TxnDBKeepMinLogPolicy policy) {
  SCOPED_TRACE("seed=" + std::to_string(seed));
  std::mt19937_64 random(seed);
  options_.disable_auto_compactions = false;
  ASSERT_NO_FATAL_FAILURE(OpenEngine(true, 64U << 20, policy));
  struct DifferentialSide {
    std::string path;
    Options options;
    std::vector<ColumnFamilyDescriptor> descriptors;
    std::vector<ColumnFamilyHandle*> handles;
    std::unique_ptr<TransactionDB> db;
    void Close() {
      for (auto* handle : handles) delete handle;
      handles.clear();
      db.reset();
    }
    ~DifferentialSide() { Close(); }
  } sides[2];
  sides[0].path = path_;
  sides[0].options = engine_options_;
  sides[0].descriptors = descriptors_;
  sides[0].handles.swap(handles_);
  sides[0].db = std::move(engine_);
  sides[1].path = path_ + "_cu_differential";
  sides[1].options = engine_options_;
  sides[1].descriptors = descriptors_;
  sides[1].descriptors[2].options.memtable_factory =
      std::make_shared<DeltaCuMemTableFactory>();
  sides[1].descriptors[2].options.cf_paths = {{sides[1].path + "/delta", 0}};
  for (const auto& prefix :
       {std::string(), root_ + "/local", root_ + "/remote"}) {
    std::filesystem::create_directories(prefix + sides[1].path);
  }
  auto open = [&](DifferentialSide& side) {
    TransactionDB* raw = nullptr;
    ASSERT_OK(TransactionDB::Open(side.options, transaction_options_, side.path,
                                  side.descriptors, &side.handles, &raw));
    side.db.reset(raw);
  };
  ASSERT_NO_FATAL_FAILURE(open(sides[1]));
  struct TxState {
    uint64_t xid, csn = 0;
    bool aborted = false;
  };
  struct Operation {
    unsigned cf;
    std::string key, value;
    size_t transaction;
    bool deletion, valid = true, published = false;
  };
  struct Pair {
    size_t id;
    std::unique_ptr<Transaction> tx[2];
    std::vector<size_t> operations;
  };
  std::vector<TxState> states;
  std::vector<Operation> history;
  std::set<std::string> keys, prefixes;
  // Several namespaces, CUs, event streams, page edges and non-full CUs.
  for (uint64_t cu = 100; cu < 106; ++cu) {
    for (uint32_t offset : {0U, 1U, 2U, 7U, 17U, 127U, 128U, 254U, 255U, 256U,
                            257U, 511U, 512U, 1023U, 4095U, 59999U}) {
      for (uint64_t event : {1U, 3U, 17U}) {
        auto key = DeltaBinaryKeyForTest(cu, offset, event);
        key[3] = static_cast<char>(1 + cu % 2);
        key[7] = static_cast<char>(2 + cu % 3);
        keys.insert(key);
        prefixes.insert(key.substr(0, 16));
      }
    }
  }
  const std::vector<std::string> universe(keys.begin(), keys.end());
  const std::vector<std::string> cu_prefixes(prefixes.begin(), prefixes.end());
  auto begin = [&](Pair& pair, int64_t threshold = 0) {
    pair.id = states.size();
    states.push_back({next_xid_++});
    TransactionOptions options;
    options.write_batch_flush_threshold = threshold;
    WriteOptions write;
    write.protection_bytes_per_key = 8;
    for (unsigned side = 0; side < 2; ++side) {
      pair.tx[side].reset(sides[side].db->BeginTransaction(write, options));
      ASSERT_NE(nullptr, pair.tx[side]);
      ASSERT_OK(pair.tx[side]->SetName(std::to_string(states[pair.id].xid)));
      pair.tx[side]->DisableIndexing();
      pair.tx[side]->SetSnapshot();
    }
  };
  auto write = [&](Pair& pair, unsigned cf, const std::string& key,
                   bool deletion) {
    std::string value = std::to_string(states[pair.id].xid) + ":" +
                        std::to_string(history.size()) + ":";
    value.append(1 + random() % 513, static_cast<char>('a' + random() % 26));
    for (unsigned side = 0; side < 2; ++side) {
      auto s = deletion ? pair.tx[side]->Delete(sides[side].handles[cf], key)
                        : pair.tx[side]->PutUnlock(sides[side].handles[cf], key,
                                                   value);
      ASSERT_OK(s) << "side=" << side << " operation=" << history.size();
    }
    pair.operations.push_back(history.size());
    history.push_back({cf, key, value, pair.id, deletion});
    keys.insert(key);
  };
  auto publish = [&](Pair& pair) {
    for (auto& tx : pair.tx) {
      ASSERT_OK(tx->FlushWriteBufferToDB());
    }
    for (auto index : pair.operations) history[index].published = true;
  };
  auto finish = [&](Pair& pair, bool commit) {
    if (commit) {
      ASSERT_NO_FATAL_FAILURE(publish(pair));
      const auto csn = next_csn_++;
      for (auto& tx : pair.tx) {
        ASSERT_OK(tx->Prepare());
        ASSERT_OK(tx->CommitWithCsn(csn));
      }
      states[pair.id].csn = csn;
    } else {
      for (auto& tx : pair.tx) {
        ASSERT_OK(tx->Rollback());
      }
      states[pair.id].aborted = true;
    }
    for (auto& tx : pair.tx) tx.reset();
  };
  using Model = std::map<std::pair<unsigned, std::string>, std::string>;
  auto model = [&](uint64_t cutoff) {
    Model result;
    for (const auto& op : history) {
      const auto& state = states[op.transaction];
      if (!op.valid || !op.published || state.aborted || state.csn == 0 ||
          state.csn >= cutoff)
        continue;
      const auto key = std::make_pair(op.cf, op.key);
      if (op.deletion)
        result.erase(key);
      else
        result[key] = op.value;
    }
    return result;
  };
  Pair initial;
  ASSERT_NO_FATAL_FAILURE(begin(initial));
  for (size_t i = 0; i < universe.size(); ++i) {
    if (i % 5 == 0) continue;
    for (unsigned cf = 1; cf <= 3; ++cf) {
      ASSERT_NO_FATAL_FAILURE(write(initial, cf, universe[i], false));
    }
    if (i % 23 == 0) {
      ASSERT_NO_FATAL_FAILURE(publish(initial));
    }
  }
  ASSERT_NO_FATAL_FAILURE(finish(initial, true));
  const auto initial_csn = next_csn_;
  const Snapshot* pinned[2] = {sides[0].db->GetSnapshot(),
                               sides[1].db->GetSnapshot()};
  auto release = MakeScopeGuard([&] {
    for (unsigned side = 0; side < 2; ++side)
      if (pinned[side]) sides[side].db->ReleaseSnapshot(pinned[side]);
  });
  auto check_reads = [&] {
    const auto current = model(next_csn_);
    const auto old = model(initial_csn);
    Pair reader;
    ASSERT_NO_FATAL_FAILURE(begin(reader));
    for (unsigned side = 0; side < 2; ++side) {
      SCOPED_TRACE("side=" + std::to_string(side));
      for (unsigned cf = 1; cf <= 3; ++cf) {
        for (const auto& key : keys) {
          for (bool historic : {false, true}) {
            ReadOptions read;
            read.xmin = oldest_;
            read.snapshot_csn = historic ? initial_csn : next_csn_;
            std::string value;
            auto s = reader.tx[side]->Get(read, sides[side].handles[cf], key,
                                          &value);
            const auto& expected = historic ? old : current;
            auto entry = expected.find({cf, key});
            if (entry == expected.end()) {
              ASSERT_TRUE(s.IsNotFound())
                  << s.ToString() << " cf=" << cf
                  << " key=" << Slice(key).ToString(true)
                  << " historic=" << historic << " cutoff=" << read.snapshot_csn
                  << " value=" << value.substr(0, 32);
            } else {
              ASSERT_OK(s);
              ASSERT_EQ(entry->second, value);
            }
          }
          if (pinned[side]) {
            ReadOptions read;
            read.snapshot = pinned[side];
            std::string value;
            auto s = sides[side].db->GetRootDB()->Get(
                read, sides[side].handles[cf], key, &value);
            auto entry = old.find({cf, key});
            if (entry == old.end()) {
              ASSERT_TRUE(s.IsNotFound()) << s.ToString();
            } else {
              ASSERT_OK(s);
              ASSERT_EQ(entry->second, value);
            }
          }
        }
      }
    }
    ASSERT_NO_FATAL_FAILURE(finish(reader, false));
  };
  // Independent version oracle: only submitted/published operations and their
  // transaction outcomes. No CU/span/sequence implementation is consulted.
  using Row = std::tuple<std::string, std::string, uint64_t, SequenceType,
                         uint64_t, SequenceType>;
  auto expected_versions = [&](const std::string& prefix) {
    std::map<std::string, std::vector<size_t>> per_key;
    for (size_t i = 0; i < history.size(); ++i) {
      const auto& op = history[i];
      if (op.cf == 2 && op.valid && op.published &&
          !states[op.transaction].aborted &&
          (prefix.empty() || op.key.compare(0, prefix.size(), prefix) == 0))
        per_key[op.key].push_back(i);
    }
    std::vector<Row> result;
    for (const auto& item : per_key) {
      const TxState* consumed = nullptr;
      for (auto it = item.second.rbegin(); it != item.second.rend(); ++it) {
        const auto& op = history[*it];
        const auto& tx = states[op.transaction];
        // A version is closed by its first subsequent non-aborted deletion,
        // not by an unrelated later consume after another version was written.
        if (op.deletion) {
          consumed = &tx;
          continue;
        }
        result.emplace_back(
            op.key, op.value, tx.csn ? tx.csn : tx.xid,
            tx.csn ? SequenceType::CSN : SequenceType::XID,
            consumed ? (consumed->csn ? consumed->csn : consumed->xid)
                     : COMMITSEQNO_INVALID,
            !consumed       ? SequenceType::UNKNOWN
            : consumed->csn ? SequenceType::CSN
                            : SequenceType::XID);
      }
    }
    return result;
  };
  auto check_versions = [&](const std::string& prefix,
                            std::vector<std::string>* cleanable) {
    const auto expected = expected_versions(prefix);
    std::vector<Row> got[2];
    Pair owner;
    ASSERT_NO_FATAL_FAILURE(begin(owner));
    std::string upper = prefix;
    if (!upper.empty()) ++upper.back();
    Slice lower_slice(prefix), upper_slice(upper);
    for (unsigned side = 0; side < 2; ++side) {
      ReadOptions read;
      read.xmin = oldest_;
      read.snapshot_csn = next_csn_;
      read.readahead_size = 0;
      read.prefix_same_as_start = read.auto_prefix_mode = true;
      if (!prefix.empty()) {
        read.iterate_lower_bound = &lower_slice;
        read.iterate_upper_bound = &upper_slice;
      }
      std::unique_ptr<AllVersionsIterator> it(
          sides[side].db->GetAllVersionsForDelta(read, sides[side].handles[2]));
      ASSERT_NE(nullptr, it);
      owner.tx[side]->RegisterAllversionIterator(it.get());
      // Reseeking the same iterator must invalidate all version/span caches.
      for (unsigned pass = 0; pass < 2; ++pass) {
        got[side].clear();
        it->SeekToFirst();
        while (it->Valid()) {
          const auto e = it->Entry();
          got[side].emplace_back(e.key.ToString(), e.value.ToString(), e.xmin,
                                 e.xmin_type, e.xmax, e.xmax_type);
          it->Next();
        }
        ASSERT_OK(it->status());
        ASSERT_EQ(expected.size(), got[side].size()) << "side=" << side;
        for (size_t i = 0; i < expected.size(); ++i) {
          SCOPED_TRACE("version=" + std::to_string(i));
          ASSERT_EQ(expected[i], got[side][i]) << "side=" << side;
        }
      }
    }
    ASSERT_EQ(got[0], got[1]);
    if (cleanable) {
      std::set<std::string> seen;
      for (const auto& row : got[0]) {
        if (std::get<3>(row) == SequenceType::CSN &&
            std::get<5>(row) == SequenceType::UNKNOWN &&
            seen.insert(std::get<0>(row)).second)
          cleanable->push_back(std::get<0>(row));
      }
    }
    ASSERT_NO_FATAL_FAILURE(finish(owner, false));
  };
  auto storage_step = [&](bool compact) {
    for (auto& side : sides) {
      ASSERT_OK(side.db->Flush(FlushOptions(), side.handles[2]));
      if (compact) {
        CompactRangeOptions options;
        options.bottommost_level_compaction = BottommostLevelCompaction::kForce;
        ASSERT_OK(
            side.db->CompactRange(options, side.handles[2], nullptr, nullptr));
      }
    }
  };
  for (unsigned round = 0; round < 48; ++round) {
    SCOPED_TRACE("round=" + std::to_string(round));
    Pair tx;
    ASSERT_NO_FATAL_FAILURE(begin(tx, round % 2 ? 0 : 1024));
    const auto count = 1 + random() % 97;
    for (size_t n = 0; n < count; ++n) {
      const auto& key = universe[random() % universe.size()];
      ASSERT_NO_FATAL_FAILURE(write(tx, 2, key, random() % 4 == 0));
      if (n % 7 == 0) {
        ASSERT_NO_FATAL_FAILURE(write(tx, 1, key, false));
      }
      if (n % 13 == 0) {
        ASSERT_NO_FATAL_FAILURE(publish(tx));
      }
    }
    for (auto& t : tx.tx) t->SetSavePoint();
    const auto saved = tx.operations.size();
    for (unsigned n = 0; n < 9; ++n) {
      ASSERT_NO_FATAL_FAILURE(
          write(tx, 2, universe[random() % universe.size()], n % 2 == 0));
    }
    ASSERT_NO_FATAL_FAILURE(publish(tx));
    ASSERT_NO_FATAL_FAILURE(check_versions(cu_prefixes[round % 6], nullptr));
    for (auto& t : tx.tx) {
      ASSERT_OK(t->RollbackToSavePoint());
    }
    for (size_t n = saved; n < tx.operations.size(); ++n)
      history[tx.operations[n]].valid = false;
    tx.operations.resize(saved);
    ASSERT_NO_FATAL_FAILURE(
        write(tx, 3, universe[round % universe.size()], false));
    ASSERT_NO_FATAL_FAILURE(publish(tx));
    // Compaction must preserve published, in-progress transaction records.
    if (round % 12 == 0) {
      ASSERT_NO_FATAL_FAILURE(storage_step(true));
    }
    ASSERT_NO_FATAL_FAILURE(check_versions(cu_prefixes[round % 6], nullptr));
    ASSERT_NO_FATAL_FAILURE(finish(tx, round % 7 != 0));
    if (round % 4 == 0) {
      std::vector<std::string> cleanable;
      ASSERT_NO_FATAL_FAILURE(
          check_versions(cu_prefixes[round % 6], &cleanable));
      std::shuffle(cleanable.begin(), cleanable.end(), random);
      Pair cleanup;
      ASSERT_NO_FATAL_FAILURE(begin(cleanup));
      for (size_t i = 0; i < cleanable.size(); ++i) {
        if (i % 3 == 0) continue;  // A CU is deliberately only partly consumed.
        ASSERT_NO_FATAL_FAILURE(write(cleanup, 2, cleanable[i], true));
        if (i % 11 == 0) {
          ASSERT_NO_FATAL_FAILURE(publish(cleanup));
        }
      }
      ASSERT_NO_FATAL_FAILURE(finish(cleanup, round % 8 == 0));
      ASSERT_NO_FATAL_FAILURE(check_reads());
      ASSERT_NO_FATAL_FAILURE(check_versions("", nullptr));
    }
    if (round % 8 == 7) {
      ASSERT_NO_FATAL_FAILURE(storage_step(true));
    }
  }
  ASSERT_NO_FATAL_FAILURE(check_reads());
  ASSERT_NO_FATAL_FAILURE(check_versions("", nullptr));
  // Recover two unresolved prepared transactions, one committed and one
  // aborted after reopen. Exercise all supported retention policies.
  Pair prepared[2];
  for (unsigned p = 0; p < 2; ++p) {
    ASSERT_NO_FATAL_FAILURE(begin(prepared[p]));
    for (size_t i = p; i < universe.size(); i += 19) {
      ASSERT_NO_FATAL_FAILURE(write(prepared[p], 2, universe[i], i % 2 == 0));
    }
    ASSERT_NO_FATAL_FAILURE(publish(prepared[p]));
    for (auto& tx : prepared[p].tx) {
      ASSERT_OK(tx->Prepare());
    }
  }
  ASSERT_NO_FATAL_FAILURE(check_versions("", nullptr));
  for (unsigned side = 0; side < 2; ++side) {
    sides[side].db->ReleaseSnapshot(pinned[side]);
    pinned[side] = nullptr;
    uint64_t redo = 1;
    for (auto& pair : prepared) {
      redo = std::max(
          redo,
          static_cast<GaussdbTxn*>(pair.tx[side].get())->GetPrepareLogNumber() +
              1);
    }
    ASSERT_OK(sides[side].db->Checkpoint(&redo, sides[side].handles, false));
    for (auto& pair : prepared) pair.tx[side].reset();
    sides[side].Close();
    ASSERT_NO_FATAL_FAILURE(open(sides[side]));
    const auto recovered =
        sides[side].db->GetAllRecoveredPreparedTransactions();
    ASSERT_EQ(2U, recovered.size());
    for (auto* tx : recovered) {
      if (tx->GetName() == std::to_string(states[prepared[0].id].xid)) {
        ASSERT_OK(tx->CommitWithCsn(next_csn_));
      } else {
        ASSERT_EQ(std::to_string(states[prepared[1].id].xid), tx->GetName());
        ASSERT_OK(tx->Rollback());
      }
      delete tx;
    }
  }
  states[prepared[0].id].csn = next_csn_++;
  states[prepared[1].id].aborted = true;
  ASSERT_NO_FATAL_FAILURE(check_reads());
  ASSERT_NO_FATAL_FAILURE(check_versions("", nullptr));
  ASSERT_NO_FATAL_FAILURE(storage_step(true));
  ASSERT_NO_FATAL_FAILURE(check_reads());
  ASSERT_NO_FATAL_FAILURE(check_versions("", nullptr));
  fprintf(stdout,
          "upper_contract_differential seed=%llu policy=%d "
          "transactions=%zu operations=%zu keys=%zu rounds=48 passed=1\n",
          static_cast<unsigned long long>(seed), static_cast<int>(policy),
          states.size(), history.size(), keys.size());
}

TEST_F(DeltaLifecycleTest,
       UpperLayerRandomizedNativeCuWalRetentionDifferential) {
  const char* seed = std::getenv("DELTA_CU_CORRECTNESS_SEED");
  ASSERT_NO_FATAL_FAILURE(ExerciseUpperLayerDifferential(
      seed ? std::strtoull(seed, nullptr, 0) : 0x5eed1234U,
      TxnDBKeepMinLogPolicy::kKeepEarliestWalLog));
}

TEST_F(DeltaLifecycleTest,
       UpperLayerRandomizedNativeCuPrepareRetentionDifferential) {
  const char* seed = std::getenv("DELTA_CU_CORRECTNESS_SEED");
  ASSERT_NO_FATAL_FAILURE(ExerciseUpperLayerDifferential(
      seed ? std::strtoull(seed, nullptr, 0) : 0x7eed3456U,
      TxnDBKeepMinLogPolicy::kKeepEarliestPrepareLog));
}

TEST_F(DeltaLifecycleTest, UpperLayerRandomizedNativeCuStateFileDifferential) {
  const char* seed = std::getenv("DELTA_CU_CORRECTNESS_SEED");
  ASSERT_NO_FATAL_FAILURE(ExerciseUpperLayerDifferential(
      seed ? std::strtoull(seed, nullptr, 0) : 0x9eed5678U,
      TxnDBKeepMinLogPolicy::kDoNotKeepLog));
}

void DeltaLifecycleTest::ExerciseConsumeHistory(bool affine) {
  cu_index_ = true;
  ASSERT_NO_FATAL_FAILURE(OpenEngine());
  std::vector<std::string> keys;
  for (uint32_t row = 17; row < 25; ++row)
    keys.push_back(DeltaBinaryKeyForTest(311, row, affine ? 1000 + row : 5));
  auto writer = NewTxn();
  for (const auto& key : keys)
    ASSERT_OK(writer->PutUnlock(handles_[2], key, "payload"));
  ASSERT_NO_FATAL_FAILURE(Commit(writer.get()));
  writer.reset();
  ASSERT_OK(engine_->Flush(FlushOptions(), handles_[2]));
  const Snapshot* retained = engine_->GetSnapshot();
  ASSERT_NE(nullptr, retained);
  auto release_snapshot = MakeScopeGuard([&] {
    if (retained) engine_->ReleaseSnapshot(retained);
  });

  auto updater = NewTxn();
  for (const auto& key : keys)
    ASSERT_OK(updater->PutUnlock(handles_[2], key, "updated"));
  ASSERT_NO_FATAL_FAILURE(Commit(updater.get()));
  updater.reset();

  auto deleter = NewTxn();
  for (const auto& key : keys) ASSERT_OK(deleter->Delete(handles_[2], key));
  const uint64_t expected_xmax = next_csn_;
  ASSERT_NO_FATAL_FAILURE(Commit(deleter.get()));
  deleter.reset();

  // Keep a later aborted consume in the same source history. AllVersions
  // must skip it and select the committed sequence below it for xmax.
  auto aborted = NewTxn();
  ASSERT_OK(aborted->Delete(handles_[2], keys[3]));
  ASSERT_OK(aborted->FlushWriteBufferToDB());
  ASSERT_OK(aborted->Rollback());
  aborted.reset();

  auto* gauss = static_cast<GaussdbTxnDB*>(engine_.get());
  ReadOptions read;
  read.xmin = oldest_.load();
  read.snapshot_csn = next_csn_;
  auto check_all_versions = [&] {
    std::unique_ptr<AllVersionsIterator> versions(
        gauss->GetAllVersionsForDelta(read, handles_[2]));
    versions->SeekToFirst();
    for (const auto& key : keys) {
      for (const char* value : {"updated", "payload"}) {
        ASSERT_TRUE(versions->Valid()) << versions->status().ToString();
        const auto entry = versions->Entry();
        ASSERT_EQ(key, entry.key.ToString());
        ASSERT_EQ(value, entry.value.ToString());
        ASSERT_EQ(expected_xmax, entry.xmax);
        ASSERT_EQ(SequenceType::CSN, entry.xmax_type);
        versions->Next();
      }
    }
    ASSERT_FALSE(versions->Valid());
    ASSERT_OK(versions->status());
  };

  // The first pass merges an SST Put with the current RAM consume unit.
  check_all_versions();
  ASSERT_OK(engine_->Flush(FlushOptions(), handles_[2]));
  // The second pass reads both sides from SST, including its consume page.
  check_all_versions();
  CompactRangeOptions compact;
  compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(engine_->CompactRange(compact, handles_[2], nullptr, nullptr));
  // The snapshot keeps the old Put and its exact consumed xmax in the
  // compacted output SST.
  check_all_versions();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  // A rewrite and another consume must not replace the original versions'
  // xmax with the later transaction's XID/CSN. The native history closes each
  // version at its nearest subsequent non-aborted deletion.
  auto rewrite = NewTxn(false, 8, true);
  for (const auto& key : keys) {
    ASSERT_OK(rewrite->PutUnlock(handles_[2], key, "rewritten"));
  }
  ASSERT_NO_FATAL_FAILURE(Commit(rewrite.get()));
  rewrite.reset();
  auto later_cleanup = NewTxn(false, 8, true);
  for (const auto& key : keys) {
    ASSERT_OK(later_cleanup->Delete(handles_[2], key));
  }
  ASSERT_OK(later_cleanup->FlushWriteBufferToDB());
  auto check_repeated_cleanup = [&](uint64_t later_xmax,
                                    SequenceType later_type) {
    std::unique_ptr<AllVersionsIterator> versions(
        gauss->GetAllVersionsForDelta(read, handles_[2]));
    versions->SeekToFirst();
    for (const auto& key : keys) {
      for (const char* value : {"rewritten", "updated", "payload"}) {
        ASSERT_TRUE(versions->Valid()) << versions->status().ToString();
        const auto entry = versions->Entry();
        ASSERT_EQ(key, entry.key.ToString());
        ASSERT_EQ(value, entry.value.ToString());
        const bool rewritten = std::string(value) == "rewritten";
        ASSERT_EQ(rewritten ? later_xmax : expected_xmax, entry.xmax);
        ASSERT_EQ(rewritten ? later_type : SequenceType::CSN, entry.xmax_type);
        versions->Next();
      }
    }
    ASSERT_FALSE(versions->Valid());
    ASSERT_OK(versions->status());
  };
  ASSERT_NO_FATAL_FAILURE(check_repeated_cleanup(
      std::stoull(later_cleanup->GetName()), SequenceType::XID));
  const uint64_t later_csn = next_csn_;
  ASSERT_NO_FATAL_FAILURE(Commit(later_cleanup.get()));
  later_cleanup.reset();
  ASSERT_NO_FATAL_FAILURE(check_repeated_cleanup(later_csn, SequenceType::CSN));
  ASSERT_OK(engine_->Flush(FlushOptions(), handles_[2]));
  ASSERT_OK(engine_->CompactRange(compact, handles_[2], nullptr, nullptr));
  ASSERT_NO_FATAL_FAILURE(check_repeated_cleanup(later_csn, SequenceType::CSN));
  engine_->ReleaseSnapshot(retained);
  retained = nullptr;
}
TEST_F(DeltaLifecycleTest,
       CuIndexAllVersionsPreservesConsumedHistoryFromRamAndSst) {
  ASSERT_NO_FATAL_FAILURE(ExerciseConsumeHistory(false));
}
TEST_F(DeltaLifecycleTest, AffineConsumeAllVersionsHistoryAndAbortedDelete) {
  ASSERT_NO_FATAL_FAILURE(ExerciseConsumeHistory(true));
}
TEST_F(DeltaLifecycleTest, AffineConsumeWalRecoveryCommit) {
  cu_index_ = true;
  ASSERT_NO_FATAL_FAILURE(
      ExercisePreparedRecovery(true, TxnDBKeepMinLogPolicy::kKeepEarliestWalLog,
                               true, true, false, true));
}
TEST_F(DeltaLifecycleTest, AffineConsumeWalRecoveryAbort) {
  cu_index_ = true;
  ASSERT_NO_FATAL_FAILURE(
      ExercisePreparedRecovery(true, TxnDBKeepMinLogPolicy::kKeepEarliestWalLog,
                               false, true, false, true));
}
TEST_F(DeltaLifecycleTest, AffineConsumePrepareRecoveryCommit) {
  cu_index_ = true;
  ASSERT_NO_FATAL_FAILURE(ExercisePreparedRecovery(
      true, TxnDBKeepMinLogPolicy::kKeepEarliestPrepareLog, true, true, false,
      true));
}
TEST_F(DeltaLifecycleTest, AffineConsumePrepareRecoveryAbort) {
  cu_index_ = true;
  ASSERT_NO_FATAL_FAILURE(ExercisePreparedRecovery(
      true, TxnDBKeepMinLogPolicy::kKeepEarliestPrepareLog, false, true, false,
      true));
}
TEST_F(DeltaLifecycleTest, AffineConsumeStateFileRecoveryCommit) {
  cu_index_ = true;
  ASSERT_NO_FATAL_FAILURE(ExercisePreparedRecovery(
      true, TxnDBKeepMinLogPolicy::kDoNotKeepLog, true, true, false, true));
}
TEST_F(DeltaLifecycleTest, AffineConsumeStateFileRecoveryAbort) {
  cu_index_ = true;
  ASSERT_NO_FATAL_FAILURE(ExercisePreparedRecovery(
      true, TxnDBKeepMinLogPolicy::kDoNotKeepLog, false, true, false, true));
}

TEST_F(DeltaLifecycleTest, CuIndexPreparedRecoveryAbort) {
  cu_index_ = true;
  ASSERT_NO_FATAL_FAILURE(ExercisePreparedRecovery(
      true, TxnDBKeepMinLogPolicy::kKeepEarliestWalLog, false, true, true));
}
TEST_F(DeltaLifecycleTest, CuIndexPreparedRecoveryCommit) {
  cu_index_ = true;
  ASSERT_NO_FATAL_FAILURE(ExercisePreparedRecovery(
      true, TxnDBKeepMinLogPolicy::kKeepEarliestPrepareLog, true, true, true));
}
TEST_F(DeltaLifecycleTest, CuIndexPreparedRecoveryStateFiles) {
  cu_index_ = true;
  ASSERT_NO_FATAL_FAILURE(ExercisePreparedRecovery(
      true, TxnDBKeepMinLogPolicy::kDoNotKeepLog, true, true, true));
}
TEST_F(DeltaLifecycleTest, NativeDeletePreparedRecoveryAbort) {
  ASSERT_NO_FATAL_FAILURE(ExercisePreparedRecovery(
      true, TxnDBKeepMinLogPolicy::kKeepEarliestWalLog, false, true));
}
TEST_F(DeltaLifecycleTest, NativeDeletePreparedRecoveryCommit) {
  ASSERT_NO_FATAL_FAILURE(ExercisePreparedRecovery(
      true, TxnDBKeepMinLogPolicy::kKeepEarliestPrepareLog, true, true));
}
TEST_F(DeltaLifecycleTest, NativeDeletePreparedRecoveryStateFiles) {
  ASSERT_NO_FATAL_FAILURE(ExercisePreparedRecovery(
      true, TxnDBKeepMinLogPolicy::kDoNotKeepLog, true, true));
}

TEST_F(DeltaLifecycleTest, RowPublicationSpansRecoverEarliestWal) {
  ASSERT_NO_FATAL_FAILURE(ExercisePreparedRecovery(
      true, TxnDBKeepMinLogPolicy::kKeepEarliestWalLog, false, true, true));
}

TEST_F(DeltaLifecycleTest,
       DenseDeletesPreservePositiveAutomaticPublicationThreshold) {
  ASSERT_NO_FATAL_FAILURE(OpenEngine());
  WriteOptions write;
  write.protection_bytes_per_key = 8;
  TransactionOptions options;
  options.write_batch_flush_threshold = 4096;
  std::unique_ptr<Transaction> tx(engine_->BeginTransaction(write, options));
  ASSERT_OK(tx->SetName(std::to_string(next_xid_++)));
  tx->DisableIndexing();
  tx->SetSnapshot();
  for (unsigned row = 0; row < 300; ++row)
    ASSERT_OK(tx->Delete(handles_[2], DeltaBinaryKeyForTest(82, row)));
  // Original byte admission publishes 132 keys per batch, before the next
  // operation. Physical compression must not delay those publication points.
  ASSERT_EQ(tx->GetWriteBatch()->GetWriteBatch()->Count(), 36U);
  const auto& spans =
      static_cast<GaussdbTxn*>(tx.get())->TEST_GetUnpreparedSequenceNumbers();
  ASSERT_EQ(spans.size(), 1U);
  ASSERT_EQ(spans.begin()->second, 2U);
  ASSERT_OK(tx->FlushWriteBufferToDB());
  ASSERT_EQ(spans.begin()->second, 3U);
  ASSERT_OK(tx->Rollback());
}
TEST_F(DeltaLifecycleTest, RowPublicationSpansRecoverPrepareLog) {
  ASSERT_NO_FATAL_FAILURE(ExercisePreparedRecovery(
      true, TxnDBKeepMinLogPolicy::kKeepEarliestPrepareLog, true, true, true));
}
TEST_F(DeltaLifecycleTest, RowPublicationSpansRecoverStateFile) {
  ASSERT_NO_FATAL_FAILURE(ExercisePreparedRecovery(
      true, TxnDBKeepMinLogPolicy::kDoNotKeepLog, true, true, true));
}

void DeltaLifecycleTest::ExerciseSpanSavepoint() {
  ASSERT_NO_FATAL_FAILURE(OpenEngine());
  auto tx = NewTxn(false, 8, true);
  auto publish = [&](unsigned row) {
    for (unsigned cf = 1; cf <= 3; ++cf) {
      EXPECT_OK(
          tx->PutUnlock(handles_[cf], DeltaBinaryKeyForTest(80, row), "row"));
    }
    EXPECT_OK(tx->FlushWriteBufferToDB());
  };
  for (unsigned row = 0; row < 8; ++row) publish(row);
  auto spans = [&]() -> const std::map<SequenceNumber, size_t>& {
    return static_cast<GaussdbTxn*>(tx.get())
        ->TEST_GetUnpreparedSequenceNumbers();
  };
  ASSERT_EQ(spans().size(), 1U);
  ASSERT_EQ(spans().begin()->second, 8U);
  ReadOptions read;
  read.xmin = oldest_;
  read.snapshot_csn = next_csn_;
  std::string value;
  ASSERT_TRUE(tx->Get(read, handles_[2], DeltaBinaryKeyForTest(80, 7), &value)
                  .IsNotFound());
  tx->SetSnapshot();
  ASSERT_OK(tx->Get(read, handles_[2], DeltaBinaryKeyForTest(80, 7), &value));
  tx->SetSavePoint();
  const auto prefix = spans();
  for (unsigned row = 8; row < 16; ++row) publish(row);
  ASSERT_EQ(spans().size(), 1U);  // Extends the saved tail in place.
  auto other = NewTxn(false, 8, true);
  ASSERT_OK(
      other->PutUnlock(handles_[2], DeltaBinaryKeyForTest(81, 0), "other"));
  ASSERT_OK(other->FlushWriteBufferToDB());
  for (unsigned row = 16; row < 24; ++row) publish(row);
  ASSERT_EQ(spans().size(), 2U);
  tx->SetSnapshot();
  // Interior of the last span used to be missed by IsInUnprepareSeqs.
  ASSERT_OK(tx->Get(read, handles_[2], DeltaBinaryKeyForTest(80, 23), &value));
  ASSERT_TRUE(tx->Get(read, handles_[2], DeltaBinaryKeyForTest(81, 0), &value)
                  .IsNotFound());
  ASSERT_OK(tx->RollbackToSavePoint());
  ASSERT_EQ(spans(), prefix);
  publish(24);
  ASSERT_OK(tx->FlushWriteBufferToDB());
  ASSERT_OK(tx->Prepare());
  ASSERT_NO_FATAL_FAILURE(Commit(other.get()));
  tx.reset();
  other.reset();
  uint64_t redo = 1;
  ASSERT_OK(engine_->Checkpoint(&redo, handles_, false));
  CloseEngine();
  ASSERT_NO_FATAL_FAILURE(ReopenEngine());
  auto recovered = engine_->GetAllRecoveredPreparedTransactions();
  ASSERT_EQ(recovered.size(), 1U);
  ASSERT_OK(recovered[0]->CommitWithCsn(next_csn_++));
  delete recovered[0];
  auto reader = NewTxn();
  read.snapshot_csn = next_csn_;
  for (unsigned cf = 1; cf <= 3; ++cf) {
    for (unsigned row = 0; row <= 24; ++row) {
      auto status = reader->Get(read, handles_[cf],
                                DeltaBinaryKeyForTest(80, row), &value);
      if (row < 8 || row == 24) {
        ASSERT_OK(status);
        ASSERT_EQ(value, "row");
      } else {
        ASSERT_TRUE(status.IsNotFound()) << row;
      }
    }
  }
  ASSERT_OK(
      reader->Get(read, handles_[2], DeltaBinaryKeyForTest(81, 0), &value));
  ASSERT_EQ(value, "other");
}

TEST_F(DeltaLifecycleTest,
       RowPublicationSpansSavepointHolesAndCommandSnapshot) {
  ASSERT_NO_FATAL_FAILURE(ExerciseSpanSavepoint());
}
TEST_F(DeltaLifecycleTest, CuIndexSavepointHolesAndCommandSnapshot) {
  cu_index_ = true;
  ASSERT_NO_FATAL_FAILURE(ExerciseSpanSavepoint());
}
TEST_F(DeltaLifecycleTest, CuIndexConcurrentCopyMergeCheckpointAndCapacity) {
  cu_index_ = true;
  ASSERT_NO_FATAL_FAILURE(ExerciseConcurrentCopyMergeCheckpoint(true));
}

TEST_F(DeltaLifecycleTest, DeltaSwitchOffKeepsNativeSnapshotAcrossRecovery) {
  cu_index_ = true;
  ASSERT_NO_FATAL_FAILURE(OpenEngine(false));
  ASSERT_FALSE(engine_->GetOptions(handles_[2]).enable_delta_local_lifecycle);
  ASSERT_TRUE(
      engine_->GetOptions(handles_[2])
          .memtable_factory->IsInstanceOf(SkipListFactory::kClassName()));
  auto* gauss = static_cast<GaussdbTxnDB*>(engine_.get());
  auto writer = NewTxn(false, 8, true);
  for (unsigned row = 0; row < 32; ++row)
    ASSERT_OK(writer->PutUnlock(handles_[2], DeltaBinaryKeyForTest(177, row),
                                "payload"));
  ASSERT_OK(writer->FlushWriteBufferToDB());
  const auto put_seq = engine_->GetLatestSequenceNumber();
  ASSERT_LE(gauss->GetOldestSequenceNumber(true), put_seq);
  ASSERT_NO_FATAL_FAILURE(Commit(writer.get()));
  writer.reset();
  oldest_ = next_xid_;
  const Snapshot* snapshot = engine_->GetSnapshot();
  ASSERT_NE(snapshot, nullptr);
  auto release = MakeScopeGuard([&] {
    if (snapshot) engine_->ReleaseSnapshot(snapshot);
  });
  auto cleanup = NewTxn(false, 8, true);
  for (unsigned row = 0; row < 32; ++row)
    ASSERT_OK(cleanup->Delete(handles_[2], DeltaBinaryKeyForTest(177, row)));
  ASSERT_OK(cleanup->FlushWriteBufferToDB());
  const auto delete_seq = engine_->GetLatestSequenceNumber();
  ASSERT_LE(gauss->GetOldestSequenceNumber(true), delete_seq);
  ASSERT_NO_FATAL_FAILURE(Commit(cleanup.get()));
  cleanup.reset();
  oldest_ = next_xid_;
  ASSERT_LT(engine_->GetLatestSequenceNumber(), 256U);
  // With the master switch off the CU-specific early frontier is disabled.
  ASSERT_LE(gauss->GetOldestSequenceNumber(true), delete_seq);
  ASSERT_LE(gauss->GetOldestSequenceNumber(),
            engine_->GetLatestSequenceNumber());
  CompactRangeOptions compact;
  compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  uint64_t redo = 1;
  ASSERT_OK(engine_->Checkpoint(&redo, handles_, false));
  ASSERT_OK(engine_->CompactRange(compact, handles_[2], nullptr, nullptr));
  ReadOptions old;
  old.snapshot = snapshot;
  for (unsigned row = 0; row < 32; ++row) {
    std::string value;
    ASSERT_OK(engine_->GetRootDB()->Get(
        old, handles_[2], DeltaBinaryKeyForTest(177, row), &value));
    ASSERT_EQ(value, "payload");
  }
  engine_->ReleaseSnapshot(snapshot);
  snapshot = nullptr;
  ASSERT_OK(engine_->CompactRange(compact, handles_[2], nullptr, nullptr));
  ASSERT_OK(engine_->Checkpoint(&redo, handles_, false));
  CloseEngine();
  ASSERT_NO_FATAL_FAILURE(ReopenEngine());
  auto reader = NewTxn(false, 8, true);
  ReadOptions read;
  read.xmin = oldest_;
  read.snapshot_csn = next_csn_;
  for (unsigned row = 0; row < 32; ++row) {
    std::string value;
    ASSERT_TRUE(
        reader->Get(read, handles_[2], DeltaBinaryKeyForTest(177, row), &value)
            .IsNotFound());
  }
}

TEST_F(DeltaLifecycleTest, CuIndexNativeStoragePreparedCommitRecovery) {
  cu_index_ = true;
  ASSERT_NO_FATAL_FAILURE(ExercisePreparedRecovery(
      false, TxnDBKeepMinLogPolicy::kKeepEarliestWalLog, true, true, true));
}

TEST_F(DeltaLifecycleTest, PreparedCleanupRecoversBeforeCommitOrAbort) {
  ASSERT_NO_FATAL_FAILURE(ExercisePreparedRecovery(
      true, TxnDBKeepMinLogPolicy::kKeepEarliestWalLog));
}
TEST_F(DeltaLifecycleTest,
       PreparedRecoveryWithoutLifecycleUsesBalancedWalRetention) {
  ASSERT_NO_FATAL_FAILURE(ExercisePreparedRecovery(
      false, TxnDBKeepMinLogPolicy::kKeepEarliestWalLog));
}
TEST_F(DeltaLifecycleTest, PreparedRecoveryWithPrepareLogRetention) {
  ASSERT_NO_FATAL_FAILURE(ExercisePreparedRecovery(
      true, TxnDBKeepMinLogPolicy::kKeepEarliestPrepareLog));
}
TEST_F(DeltaLifecycleTest, PreparedRecoveryWithStateFilesCommitsTheCleanup) {
  ASSERT_NO_FATAL_FAILURE(ExercisePreparedRecovery(
      true, TxnDBKeepMinLogPolicy::kDoNotKeepLog, true));
}
TEST_F(DeltaLifecycleTest, StateFileDirectorySyncFailureCanRetrySafely) {
  ASSERT_NO_FATAL_FAILURE(ExerciseStateFileDirectorySyncRetry());
}

TEST_F(DeltaLifecycleTest, PublishedInProgressXidSurvivesConcurrentFlush) {
  ASSERT_NO_FATAL_FAILURE(OpenEngine());
  auto tx = NewTxn();
  ASSERT_OK(tx->PutUnlock(handles_[2], "active", std::string(512, 'v')));
  ASSERT_OK(tx->FlushWriteBufferToDB());
  const auto sequence = engine_->GetLatestSequenceNumber();
  GaussdbTxnSnapshotChecker checker(static_cast<GaussdbTxnDB*>(engine_.get()));
  EXPECT_EQ(checker.GetKeyState(sequence, sequence + 200000),
            KeyState::kUnknown);
  // Checkpoint/flush can encounter data that SQL has published but not yet
  // prepared. Keep that payload, then verify the original transaction commits.
  ASSERT_OK(engine_->Flush(FlushOptions(), handles_[2]));
  ASSERT_NO_FATAL_FAILURE(Commit(tx.get()));
  ReadOptions read;
  read.xmin = oldest_.load();
  read.snapshot_csn = next_csn_;
  std::string value;
  ASSERT_OK(engine_->Get(read, handles_[2], "active", &value));
  ASSERT_EQ(value, std::string(512, 'v'));
}

TEST_F(DeltaLifecycleTest, DisabledWalDoesNotRegisterANonexistentRetentionLog) {
  ASSERT_NO_FATAL_FAILURE(OpenEngine());
  WriteOptions write;
  write.disableWAL = true;
  TransactionOptions options;
  options.csn = next_csn_;
  std::unique_ptr<Transaction> tx(engine_->BeginTransaction(write, options));
  ASSERT_NE(tx, nullptr);
  ASSERT_OK(tx->SetName(std::to_string(next_xid_++)));
  ASSERT_OK(tx->PutUnlock(handles_[2], "no-wal", "live"));
  ASSERT_NO_FATAL_FAILURE(Commit(tx.get()));
  ReadOptions read;
  read.xmin = oldest_.load();
  read.snapshot_csn = next_csn_;
  std::string value;
  ASSERT_OK(engine_->Get(read, handles_[2], "no-wal", &value));
  ASSERT_EQ(value, "live");
}

TEST_F(DeltaLifecycleTest,
       NativeSnapshotProtectsDiskPayloadThenIdleSweepReclaimsIt) {
  ASSERT_NO_FATAL_FAILURE(OpenEngine());
  ASSERT_NO_FATAL_FAILURE(WriteRows(512));
  ASSERT_OK(engine_->Flush(FlushOptions(), handles_[2]));
  ASSERT_OK(engine_->SetOptions(handles_[2],
                                {{"disable_auto_compactions", "false"}}));
  const Snapshot* snapshot = engine_->GetSnapshot();
  ASSERT_NE(snapshot, nullptr);
  auto release = MakeScopeGuard([&] {
    if (snapshot) engine_->ReleaseSnapshot(snapshot);
  });
  SyncPoint::GetInstance()->SetCallBack("GaussdbTxn::DeltaCleanupPublished",
                                        [&](void*) { oldest_ = next_xid_; });
  SyncPoint::GetInstance()->EnableProcessing();
  auto cleanup = NewTxn();
  for (unsigned i = 0; i < 512; ++i)
    ASSERT_OK(cleanup->Delete(handles_[2], "cu1/" + std::to_string(i)));
  ASSERT_NO_FATAL_FAILURE(Commit(cleanup.get()));
  cleanup.reset();
  ASSERT_OK(engine_->Flush(FlushOptions(), handles_[2]));
  ASSERT_OK(
      static_cast<DBImpl*>(engine_->GetRootDB())->TEST_WaitForBackgroundWork());
  ReadOptions read;
  read.snapshot = snapshot;
  std::string value;
  ASSERT_OK(engine_->GetRootDB()->Get(read, handles_[2], "cu1/0", &value));
  ASSERT_EQ(value, std::string(512, 'v'));
  engine_->ReleaseSnapshot(snapshot);
  snapshot = nullptr;
  unsigned files_left = 1;
  for (unsigned attempt = 0; attempt < 500; ++attempt) {
    std::vector<LiveFileMetaData> files;
    engine_->GetLiveFilesMetaData(&files);
    files_left = 0;
    for (const auto& file : files)
      if (file.column_family_name == "delta") ++files_left;
    if (files_left == 0) break;
    Env::Default()->SleepForMicroseconds(10000);
  }
  ASSERT_EQ(files_left, 0U);
  ASSERT_NO_FATAL_FAILURE(ReadRow(0, false));
}

TEST_F(DeltaLifecycleTest, SmallDeleteTailWaitsForNormalCompaction) {
  cu_index_ = true;
  ASSERT_NO_FATAL_FAILURE(OpenEngine());
  ASSERT_NO_FATAL_FAILURE(WriteRows(1));
  oldest_.store(next_xid_);
  static_cast<GaussdbTxnDB*>(engine_.get())->GetOldestSequenceNumber(true);
  ASSERT_OK(engine_->Flush(FlushOptions(), handles_[2]));
  CompactRangeOptions compact;
  compact.change_level = true;
  compact.target_level = 1;
  compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(engine_->CompactRange(compact, handles_[2], nullptr, nullptr));
  std::vector<LiveFileMetaData> files;
  engine_->GetLiveFilesMetaData(&files);
  unsigned payload_files = 0;
  for (const auto& file : files) {
    if (file.column_family_name != "delta") continue;
    if (file.num_deletions != 0) continue;
    ASSERT_EQ(file.level, 1);
    ASSERT_EQ(file.largest_seqno, 0U);
    ++payload_files;
  }
  ASSERT_EQ(payload_files, 1U);
  const Snapshot* snapshot = engine_->GetSnapshot();
  ASSERT_NE(snapshot, nullptr);
  auto release = MakeScopeGuard([&] {
    if (snapshot) engine_->ReleaseSnapshot(snapshot);
  });
  auto cleanup = NewTxn();
  ASSERT_OK(cleanup->Delete(handles_[2], RowKey(0)));
  ASSERT_NO_FATAL_FAILURE(Commit(cleanup.get()));
  cleanup.reset();
  ASSERT_OK(engine_->Flush(FlushOptions(), handles_[2]));
  oldest_.store(next_xid_);
  ASSERT_OK(engine_->SetOptions(handles_[2],
                                {{"disable_auto_compactions", "false"},
                                 {"level0_file_num_compaction_trigger", "2"}}));
  ASSERT_OK(
      static_cast<DBImpl*>(engine_->GetRootDB())->TEST_WaitForBackgroundWork());
  ReadOptions read;
  read.snapshot = snapshot;
  std::string value;
  ASSERT_OK(engine_->GetRootDB()->Get(read, handles_[2], RowKey(0), &value));
  ASSERT_EQ(value, std::string(512, 'v'));
  engine_->ReleaseSnapshot(snapshot);
  snapshot = nullptr;
  // Advance the cleanup frontier synchronously. A single small L0 delete
  // file must not be specially marked just because its snapshot was released.
  static_cast<GaussdbTxnDB*>(engine_.get())->GetOldestSequenceNumber(true);
  ASSERT_OK(
      static_cast<DBImpl*>(engine_->GetRootDB())->TEST_WaitForBackgroundWork());
  files.clear();
  engine_->GetLiveFilesMetaData(&files);
  unsigned remaining = 0;
  for (const auto& file : files)
    if (file.column_family_name == "delta") ++remaining;
  ASSERT_EQ(remaining, 2U);
  ASSERT_NO_FATAL_FAILURE(ReadRow(0, false));
  ASSERT_OK(engine_->CompactRange(compact, handles_[2], nullptr, nullptr));
  files.clear();
  engine_->GetLiveFilesMetaData(&files);
  for (const auto& file : files) ASSERT_NE(file.column_family_name, "delta");
  ASSERT_NO_FATAL_FAILURE(ReadRow(0, false));
}

void DeltaLifecycleTest::ExerciseConcurrentCopyMergeCheckpoint(bool binary) {
  ASSERT_NO_FATAL_FAILURE(OpenEngine(true, 32U << 10));
  ASSERT_OK(engine_->SetOptions(handles_[2],
                                {{"disable_auto_compactions", "false"},
                                 {"level0_file_num_compaction_trigger", "2"}}));
  constexpr unsigned writers = 3, batches = 8, rows = 128;
  std::atomic<Xid> xid{500000};
  std::atomic<uint64_t> csn{1000};
  std::atomic<unsigned> remaining{writers}, errors{0}, consumed{0}, overlaps{0};
  std::mutex queue_mutex;
  std::condition_variable ready;
  std::deque<unsigned> committed;
  const auto prefix = [binary](unsigned cu) {
    if (binary) return DeltaBinaryKeyForTest(1000 + cu, 0).substr(0, 16);
    return "cu" + std::to_string(1000 + cu) + "/";
  };
  const auto key = [&](unsigned cu, unsigned row) {
    if (binary) return DeltaBinaryKeyForTest(1000 + cu, row);
    auto number = std::to_string(row);
    return prefix(cu) + std::string(6 - number.size(), '0') + number;
  };
  const auto report = [&](const Status& status) {
    if (!status.ok()) {
      ++errors;
      fprintf(stderr, "concurrent_delta %s\n", status.ToString().c_str());
    }
    return status.ok();
  };
  const auto begin = [&]() {
    WriteOptions write;
    write.protection_bytes_per_key = binary ? 8 : 0;
    std::unique_ptr<Transaction> tx(engine_->BeginTransaction(write));
    if (tx) {
      report(tx->SetName(std::to_string(xid.fetch_add(1))));
      tx->DisableIndexing();
      if (binary) tx->SetSnapshot();
    } else
      ++errors;
    return tx;
  };
  const auto commit = [&](Transaction* tx) {
    return report(tx->FlushWriteBufferToDB()) && report(tx->Prepare()) &&
           report(tx->CommitWithCsn(csn.fetch_add(1)));
  };
  std::vector<std::thread> producers;
  for (unsigned worker = 0; worker < writers; ++worker) {
    producers.emplace_back([&, worker] {
      for (unsigned batch = 0; batch < batches; ++batch) {
        const unsigned cu = worker * batches + batch;
        auto tx = begin();
        if (!tx) break;
        bool good = true;
        for (unsigned row = 0; row < rows && good; ++row) {
          good = report(tx->PutUnlock(handles_[2], key(cu, row),
                                      std::string(512, 'v'))) &&
                 report(tx->PutUnlock(handles_[1], key(cu, row), "tid")) &&
                 report(tx->FlushWriteBufferToDB());
        }
        if (!good ||
            !report(
                tx->PutUnlock(handles_[3], prefix(cu) + "desc", "CUDesc")) ||
            !commit(tx.get()))
          break;
        {
          std::lock_guard<std::mutex> lock(queue_mutex);
          committed.push_back(cu);
        }
        ready.notify_one();
      }
      --remaining;
      ready.notify_one();
    });
  }
  std::thread consumer([&] {
    for (;;) {
      unsigned cu;
      {
        std::unique_lock<std::mutex> lock(queue_mutex);
        ready.wait(lock,
                   [&] { return !committed.empty() || remaining.load() == 0; });
        if (committed.empty()) break;
        cu = committed.front();
        committed.pop_front();
      }
      auto tx = begin();
      if (!tx) break;
      ReadOptions read;
      read.xmin = oldest_.load();
      read.snapshot_csn = csn.load();
      const auto first = prefix(cu), end = prefix(cu + 1);
      Slice lower(first), upper(end);
      read.iterate_lower_bound = &lower;
      read.iterate_upper_bound = &upper;
      std::unique_ptr<Iterator> iterator(tx->GetIterator(read, handles_[2]));
      unsigned seen = 0;
      for (iterator->Seek(lower); iterator->Valid(); iterator->Next()) ++seen;
      report(iterator->status());
      if (seen != rows) {
        ++errors;
        fprintf(stderr, "concurrent_delta cu=%u seen=%u\n", cu, seen);
      }
      iterator.reset();
      bool good = true;
      for (unsigned row = 0; row < rows && good; ++row)
        good = report(tx->Delete(handles_[2], key(cu, row)));
      if (good && commit(tx.get())) ++consumed;
    }
  });
  std::thread checkpoint([&] {
    for (unsigned round = 0; round < 8; ++round) {
      if (remaining.load() != 0) ++overlaps;
      uint64_t redo = 1;
      report(engine_->Checkpoint(&redo, handles_, false));
      Env::Default()->SleepForMicroseconds(1000);
    }
  });
  for (auto& producer : producers) producer.join();
  consumer.join();
  checkpoint.join();
  ASSERT_EQ(errors, 0U);
  ASSERT_EQ(consumed, writers * batches);
  ASSERT_GT(overlaps, 0U);
  // Flush timing may coalesce the whole concurrent workload into a single
  // delta SST, in which case no later output ever observes the exhausted
  // budget. Two explicit batches make the capacity fallback deterministic:
  // after the first output occupies the 32KB budget the second one must be
  // routed to the original backend (directly or through the drain).
  const unsigned fallback_cu = writers * batches + 1;
  for (unsigned pass = 0; pass < 2; ++pass) {
    auto tx = begin();
    ASSERT_NE(tx, nullptr);
    for (unsigned row = 0; row < rows; ++row)
      ASSERT_OK(tx->PutUnlock(handles_[2], key(fallback_cu + pass, row),
                              std::string(512, 'f')));
    ASSERT_TRUE(commit(tx.get()));
    ASSERT_OK(engine_->Flush(FlushOptions(), handles_[2]));
  }
  {
    auto cleanup = begin();
    ASSERT_NE(cleanup, nullptr);
    for (unsigned pass = 0; pass < 2; ++pass)
      for (unsigned row = 0; row < rows; ++row)
        ASSERT_OK(cleanup->Delete(handles_[2], key(fallback_cu + pass, row)));
    ASSERT_TRUE(commit(cleanup.get()));
  }
  next_xid_ = xid.load() + 1;
  next_csn_ = csn.load() + 1;
  // Release the simulated long PG retention boundary. No further data input
  // is necessary: the periodic sweep must retire on-disk cleanup debt too.
  oldest_.store(next_xid_);
  unsigned delta_files = 1;
  for (unsigned attempt = 0; attempt < 500; ++attempt) {
    std::vector<LiveFileMetaData> files;
    engine_->GetLiveFilesMetaData(&files);
    delta_files = 0;
    for (const auto& file : files)
      if (file.column_family_name == "delta") ++delta_files;
    if (delta_files == 0) break;
    Env::Default()->SleepForMicroseconds(10000);
  }
  if (delta_files != 0) {
    auto* native = static_cast<DBImpl*>(engine_->GetRootDB());
    auto* gauss = static_cast<GaussdbTxnDB*>(engine_.get());
    fprintf(stdout,
            "delta_gc_tail frontier=%llu last_sequence=%llu xmin=%llu\n",
            (unsigned long long)gauss->GetOldestSequenceNumber(true),
            (unsigned long long)engine_->GetLatestSequenceNumber(),
            (unsigned long long)oldest_.load());
    std::vector<LiveFileMetaData> files;
    engine_->GetLiveFilesMetaData(&files);
    for (const auto& file : files)
      if (file.column_family_name == "delta") {
        fprintf(stdout,
                "delta_gc_file number=%llu level=%d smallest_seq=%llu "
                "largest_seq=%llu bytes=%llu\n",
                (unsigned long long)file.file_number, file.level,
                (unsigned long long)file.smallest_seqno,
                (unsigned long long)file.largest_seqno,
                (unsigned long long)file.size);
      }
    Arena arena;
    ReadOptions raw_options;
    auto* raw = native->NewInternalIterator(raw_options, &arena,
                                            kMaxSequenceNumber, handles_[2]);
    unsigned printed = 0;
    for (raw->SeekToFirst(); raw->Valid() && printed < 24;
         raw->Next(), ++printed) {
      ParsedInternalKey parsed;
      ASSERT_OK(ParseInternalKey(raw->key(), &parsed, true));
      CommitSequenceNumber state;
      ASSERT_OK(gauss->GetCommitSeqeunceNumber(parsed.sequence, state));
      fprintf(
          stdout,
          "delta_gc_record key=%s seq=%llu type=%u csn=%llu value_bytes=%zu\n",
          parsed.user_key.ToString(true).c_str(),
          (unsigned long long)parsed.sequence, unsigned(parsed.type),
          (unsigned long long)state, raw->value().size());
    }
    EXPECT_OK(raw->status());
    raw->~InternalIterator();
  }
  ASSERT_EQ(delta_files, 0U);
  ASSERT_GT(local_->delta_payload_bytes, 0U);
  ASSERT_GT(remote_->delta_payload_bytes, 0U);
  uint64_t redo = 1;
  ASSERT_OK(engine_->Checkpoint(&redo, handles_, false));
  CloseEngine();
  ASSERT_NO_FATAL_FAILURE(ReopenEngine());
  auto verify = NewTxn();
  ReadOptions read;
  read.xmin = oldest_.load();
  read.snapshot_csn = next_csn_;
  for (unsigned cu = 0; cu < writers * batches; ++cu) {
    for (unsigned row : {0U, rows - 1}) {
      std::string value;
      ASSERT_TRUE(
          verify->Get(read, handles_[2], key(cu, row), &value).IsNotFound());
      ASSERT_OK(verify->Get(read, handles_[1], key(cu, row), &value));
      ASSERT_EQ(value, "tid");
    }
  }
  ASSERT_OK(verify->Rollback());
  fprintf(stdout,
          "concurrent_delta writers=%u consumed_cus=%u checkpoint_overlap=%u "
          "local_written=%llu remote_written=%llu final_delta_files=%u\n",
          writers, consumed.load(), overlaps.load(),
          (unsigned long long)local_->delta_payload_bytes.load(),
          (unsigned long long)remote_->delta_payload_bytes.load(), delta_files);
}

TEST_F(DeltaLifecycleTest, ConcurrentCopyMergeCheckpointAndCapacityFallback) {
  ASSERT_NO_FATAL_FAILURE(ExerciseConcurrentCopyMergeCheckpoint(false));
}
TEST_F(DeltaLifecycleTest,
       NativeDeleteConcurrentBinaryCopyMergeCheckpointAndCapacityFallback) {
  ASSERT_NO_FATAL_FAILURE(ExerciseConcurrentCopyMergeCheckpoint(true));
}

TEST_F(DeltaLifecycleTest, PerformanceOriginalRemote) {
  ASSERT_NO_FATAL_FAILURE(
      MeasureLifecycle(false, 64U << 20, "original_remote"));
}
TEST_F(DeltaLifecycleTest, PerformanceLocalLifecycle) {
  ASSERT_NO_FATAL_FAILURE(MeasureLifecycle(true, 64U << 20, "local_lifecycle"));
}
TEST_F(DeltaLifecycleTest, PerformanceCapacityFallback) {
  ASSERT_NO_FATAL_FAILURE(
      MeasureLifecycle(true, 64U << 10, "capacity_fallback"));
}

TEST_F(TieredSstTest, GaussdbTransactionsThreeCfsCheckpointAndReopen) {
  // GaussDB's native CSNLOG uses physical paths, so the shared/original
  // backend must stay on the real filesystem. Isolate only the local SST
  // backend: that makes checkpoint-time migration copy real bytes and keeps
  // CSNLOG's physical paths valid.
  ASSERT_OK(Env::Default()->CreateDirIfMissing(root_ + "/gauss_local"));
  // The DB path is absolute; pre-create the chroot-mapped parent so the
  // local backend can create the DB directory one level at a time.
  std::error_code ec;
  std::filesystem::create_directories(root_ + "/gauss_local" + root_, ec);
  ASSERT_FALSE(ec) << ec.message();
  auto local_ns = std::make_shared<TestNamespace>(FileSystem::Default(),
                                                 root_ + "/gauss_local");
  ASSERT_OK(local_ns->PrepareOptions(ConfigOptions()));
  auto local = std::make_shared<TestBackend>(local_ns);
  auto remote = std::make_shared<TestBackend>(FileSystem::Default());
  auto env = NewCompositeEnv(remote);
  Options opts;
  opts.env = env.get();

  opts.enable_sst_tiering = true;
  opts.sst_local_file_system = local;
  opts.create_if_missing = opts.create_missing_column_families = true;
  opts.write_wal_to_xlog = opts.write_manifest_to_xlog = false;
  opts.txndb_keep_min_log_policy = TxnDBKeepMinLogPolicy::kKeepEarliestWalLog;
  opts.compression = kNoCompression;
  opts.disable_auto_compactions = true;
  TransactionDBOptions txopts;
  txopts.write_policy = GAUSSDB;
  txopts.default_write_batch_flush_threshold = 0;
  txopts.get_oldest_xid_callback = [] { return Xid{100000}; };
  txopts.get_dws_csn_callback = [](uint64_t) {
    return uint64_t{COMMITSEQNO_INPROGRESS};
  };
  txopts.interrupt_callback = [] { return false; };
  txopts.rollback_deletion_type_callback =
      [](TransactionDB*, ColumnFamilyHandle*, const Slice&) { return false; };
  test::NativeKVPackComparator cmp(false);
  ColumnFamilyOptions index(opts), ordinary(opts), delta(opts), cudesc(opts);
  index.comparator = &cmp;
  index.sst_local_storage = delta.sst_local_storage = cudesc.sst_local_storage =
      true;
  std::vector<ColumnFamilyDescriptor> cfs{{kDefaultColumnFamilyName, ordinary},
                                          {"index", index},
                                          {"delta", delta},
                                          {"cudesc", cudesc}};
  std::vector<ColumnFamilyHandle*> handles;
  std::unique_ptr<TransactionDB> engine;
  auto close = [&] {
    for (auto* handle : handles) delete handle;
    handles.clear();
    engine.reset();
  };
  auto guard = MakeScopeGuard(close);
  const auto path = root_ + "/gaussdb";
  TransactionDB* raw = nullptr;
  ASSERT_OK(TransactionDB::Open(opts, txopts, path, cfs, &handles, &raw));
  engine.reset(raw);
  const auto key = test::NativeKVPackComparator::Pack(
      1, test::KVPackPointComparator::kAll, 100, false, false, "tail");
  // DeltaCuMemTableFactory consumes the 28-byte Delta key protocol.
  const std::string delta_key(28, '\0');
  const auto first = CommitSequenceNumber{COMMITSEQNO_FIRST_NORMAL};
  for (unsigned round = 0; round < 2; ++round) {
    std::unique_ptr<Transaction> writer(
        engine->BeginTransaction(WriteOptions()));
    ASSERT_OK(writer->SetName(std::to_string(100001 + round)));
    for (unsigned cf = 1; cf < handles.size(); ++cf) {
      const auto& cf_key = cf == 2 ? delta_key : key;
      ASSERT_OK(writer->PutUnlock(handles[cf], cf_key, round ? "new" : "old"));
    }
    ASSERT_OK(writer->FlushWriteBufferToDB());
    ASSERT_OK(writer->Prepare());
    ASSERT_OK(writer->CommitWithCsn(first + round));
    writer.reset();
    for (unsigned cf = 1; cf < handles.size(); ++cf) {
      ASSERT_OK(engine->Flush(FlushOptions(), handles[cf]));
    }
  }
  ASSERT_EQ(local->writes, 6U);
  ASSERT_EQ(remote->writes, 0U);
  std::unique_ptr<Transaction> reader(engine->BeginTransaction(WriteOptions()));
  ASSERT_OK(reader->SetName("100003"));
  ReadOptions ro;
  ro.xmin = 100000;
  for (unsigned cf = 1; cf < handles.size(); ++cf) {
    std::string v;
    const auto& cf_key = cf == 2 ? delta_key : key;
    ro.snapshot_csn = first + 1;
    ASSERT_OK(reader->Get(ro, handles[cf], cf_key, &v));
    ASSERT_EQ(v, "old");
    ro.snapshot_csn = first + 2;
    ASSERT_OK(reader->Get(ro, handles[cf], cf_key, &v));
    ASSERT_EQ(v, "new");
  }
  ASSERT_OK(reader->Rollback());
  reader.reset();
  auto* db_impl = static_cast<DBImpl*>(engine->GetRootDB());
  const uint64_t manifest_before_failure =
      db_impl->TEST_Current_Manifest_FileNo();
  // Recovery takes precedence over the handoff sentinel.
  uint64_t recovery_redo = UINT64_MAX;
  ASSERT_OK(engine->Checkpoint(&recovery_redo, {handles[1]},
                               true /* recovery_in_progress */));
  ASSERT_EQ(0U, remote->writes.load());
  ASSERT_EQ(manifest_before_failure, db_impl->TEST_Current_Manifest_FileNo());

  // An upload failure must fail the offline checkpoint before it publishes the
  // new MANIFEST. Placement updates from the partially drained groups may
  // already be in the current MANIFEST, but the access layer has no new
  // handoff snapshot to copy and every SST remains readable here.
  remote->fail_append = true;
  {
    uint64_t failed_redo = UINT64_MAX;
    auto failed = engine->Checkpoint(&failed_redo, {handles[1]}, false);
    ASSERT_TRUE(failed.IsIOError()) << failed.ToString();
    ASSERT_NE(std::string::npos,
              failed.ToString().find("injected partial write"))
        << failed.ToString();
  }
  remote->fail_append = false;
  ASSERT_EQ(manifest_before_failure, db_impl->TEST_Current_Manifest_FileNo());
  reader.reset(engine->BeginTransaction(WriteOptions()));
  ASSERT_OK(reader->SetName("100006"));
  for (unsigned cf = 1; cf < handles.size(); ++cf) {
    std::string v;
    const auto& cf_key = cf == 2 ? delta_key : key;
    ro.snapshot_csn = first + 2;
    ASSERT_OK(reader->Get(ro, handles[cf], cf_key, &v));
    ASSERT_EQ(v, "new");
  }
  ASSERT_OK(reader->Rollback());
  reader.reset();

  uint64_t redo = UINT64_MAX;
  // Deliberately checkpoint only one CF. The MANIFEST copied by the access
  // layer still describes all CFs, so the drain must move local SSTs of CFs
  // that were not part of the flush request as well. KeepEarliestWalLog has no
  // outstanding prepare here, so checkpoint rewrites *redo_log_number to 0;
  // migration must already have been selected from the entry UINT64_MAX.
#ifndef NDEBUG
  const auto handoff_key = test::NativeKVPackComparator::Pack(
      1, test::KVPackPointComparator::kAll, 101, false, false, "tail");
  {
    std::unique_ptr<Transaction> writer(engine->BeginTransaction(WriteOptions()));
    ASSERT_OK(writer->SetName("100007"));
    ASSERT_OK(writer->PutUnlock(handles[3], handoff_key, "handoff"));
    ASSERT_OK(writer->FlushWriteBufferToDB());
    ASSERT_OK(writer->Prepare());
    ASSERT_OK(writer->CommitWithCsn(first + 2));
  }
  {
    // Install an SST from a different CF after the drain and before publishing
    // the new MANIFEST. This output must be remote even with unlimited budget.
    bool flushed = false;
    const char* before_manifest = "GaussdbTxnDB::Checkpoint:BeforeNewManifest";
    auto* sync = SyncPoint::GetInstance();
    sync->SetCallBack(before_manifest, [&](void*) {
      ASSERT_OK(engine->Flush(FlushOptions(), handles[3]));
      flushed = true;
    });
    auto stop = MakeScopeGuard([&] {
      sync->DisableProcessing();
      sync->ClearCallBack(before_manifest);
    });
    sync->EnableProcessing();
    ASSERT_OK(engine->Checkpoint(&redo, {handles[1]}, false));
    ASSERT_TRUE(flushed);
  }
#else
  ASSERT_OK(engine->Checkpoint(&redo, {handles[1]}, false));
#endif
  ASSERT_EQ(0U, redo);
  ASSERT_NE(manifest_before_failure, db_impl->TEST_Current_Manifest_FileNo());
  ASSERT_GT(remote->writes, 0U);
  {
    std::vector<LiveFileMetaData> live;
    engine->GetLiveFilesMetaData(&live);
    for (const auto& file : live) {
      // The checkpoint moves every live SST to the shared backend and leaves
      // no local payload behind; the MANIFEST and the journal agree.
      ASSERT_EQ(file.sst_file_placement, SstFilePlacement::kRemote);
      SstFilePlacement placement = SstFilePlacement::kLocal;
      ASSERT_OK(GetSstFilePlacement(
          engine->GetFileSystem(),
          file.db_path + "/" + file.relative_filename, &placement));
      ASSERT_EQ(placement, SstFilePlacement::kRemote);
      ASSERT_OK(remote->FileExists(
          file.db_path + "/" + file.relative_filename, IOOptions(), nullptr));
      ASSERT_TRUE(local->FileExists(
          file.db_path + "/" + file.relative_filename, IOOptions(), nullptr)
                      .IsNotFound());
    }
  }
  // A second checkpoint has no new local payload to publish: every SST is
  // already remote, so the sweep is idempotent and must not copy again.
  const uint64_t remote_payload = remote->payload_bytes.load();
  redo = UINT64_MAX;
  ASSERT_OK(engine->Checkpoint(&redo, {handles[1]}, false));
  ASSERT_EQ(remote->payload_bytes.load(), remote_payload);
  close();

  // Destination DN after the metadata-only migration: same shared backend,
  // brand-new local directory. Every SST must now be readable from the shared
  // backend even though the MANIFEST was the only thing copied over.
  std::error_code bec;
  std::filesystem::create_directories(root_ + "/gauss_local_b" + root_, bec);
  ASSERT_FALSE(bec) << bec.message();
  auto local_b_ns = std::make_shared<TestNamespace>(
      FileSystem::Default(), root_ + "/gauss_local_b");
  ASSERT_OK(local_b_ns->PrepareOptions(ConfigOptions()));
  auto local_b = std::make_shared<TestBackend>(local_b_ns);
  Options b_opts = opts;
  b_opts.sst_local_file_system = local_b;
  std::vector<ColumnFamilyHandle*> b_handles;
  TransactionDB* b_raw = nullptr;
  ASSERT_OK(TransactionDB::Open(b_opts, txopts, path, cfs, &b_handles, &b_raw));
  {
    std::unique_ptr<TransactionDB> b(b_raw);
    std::unique_ptr<Transaction> b_reader(b->BeginTransaction(WriteOptions()));
    ASSERT_OK(b_reader->SetName("100005"));
    for (unsigned cf = 1; cf < b_handles.size(); ++cf) {
      std::string v;
      const auto& cf_key = cf == 2 ? delta_key : key;
      ro.snapshot_csn = first + 2;
      ASSERT_OK(b_reader->Get(ro, b_handles[cf], cf_key, &v));
      ASSERT_EQ(v, "new");
    }
#ifndef NDEBUG
    ro.snapshot_csn = first + 3;
    std::string handoff_value;
    ASSERT_OK(b_reader->Get(ro, b_handles[3], handoff_key, &handoff_value));
    ASSERT_EQ("handoff", handoff_value);
#endif
    ASSERT_OK(b_reader->Rollback());
    for (auto* handle : b_handles) delete handle;
  }

  raw = nullptr;
  ASSERT_OK(TransactionDB::Open(opts, txopts, path, cfs, &handles, &raw));
  engine.reset(raw);
  {
    // The journal override must survive a reopen: every SST stays on the
    // shared backend and the source has no local payload to fall back to.
    std::vector<LiveFileMetaData> live;
    engine->GetLiveFilesMetaData(&live);
    for (const auto& file : live) {
      SstFilePlacement placement = SstFilePlacement::kLocal;
      ASSERT_OK(GetSstFilePlacement(
          engine->GetFileSystem(),
          file.db_path + "/" + file.relative_filename, &placement));
      ASSERT_EQ(placement, SstFilePlacement::kRemote);
    }
  }
  reader.reset(engine->BeginTransaction(WriteOptions()));
  ASSERT_OK(reader->SetName("100004"));
  for (unsigned cf = 1; cf < handles.size(); ++cf) {
    std::string v;
    const auto& cf_key = cf == 2 ? delta_key : key;
    ASSERT_OK(reader->Get(ro, handles[cf], cf_key, &v));
    ASSERT_EQ(v, "new");
  }
  ASSERT_OK(reader->Rollback());
}
TEST_F(TieredSstTest, GaussdbOrdinaryCheckpointKeepsLocalSsts) {
  auto run = [&](TxnDBKeepMinLogPolicy policy, const std::string& label) {
    SCOPED_TRACE(label);
    const char* expect_local_env =
        std::getenv("GAUSSDB_CHECKPOINT_EXPECT_LOCAL");
    const bool expect_local =
        expect_local_env == nullptr || std::string(expect_local_env) != "0";
    test::NativeKVPackComparator cmp(false);
    const std::string path = root_ + "/gauss_checkpoint_" + label;
    const std::string local_root =
        root_ + "/gauss_checkpoint_" + label + "_local";
    ASSERT_OK(Env::Default()->CreateDirIfMissing(local_root));
    std::error_code ec;
    std::filesystem::create_directories(local_root + root_, ec);
    ASSERT_FALSE(ec) << ec.message();
    auto local_ns = std::make_shared<TestNamespace>(FileSystem::Default(),
                                                    local_root);
    ASSERT_OK(local_ns->PrepareOptions(ConfigOptions()));
    auto local = std::make_shared<TestBackend>(local_ns);
    auto remote = std::make_shared<TestBackend>(FileSystem::Default());
    auto env = NewCompositeEnv(remote);
    Options opts;
    opts.env = env.get();
    opts.enable_sst_tiering = true;
    opts.sst_local_file_system = local;
    opts.sst_local_storage = true;
    opts.sst_local_storage_budget = 0;  // Unlimited local admission.
    opts.create_if_missing = opts.create_missing_column_families = true;
    opts.write_wal_to_xlog = opts.write_manifest_to_xlog = false;
    opts.txndb_keep_min_log_policy = policy;
    opts.compression = kNoCompression;
    opts.statistics = CreateDBStatistics();
    auto stats = opts.statistics;
    opts.write_buffer_size = 1U << 20;
    opts.target_file_size_base = 1U << 20;
    opts.level0_file_num_compaction_trigger = 2;
    opts.disable_auto_compactions = false;
    TransactionDBOptions txopts;
    txopts.write_policy = GAUSSDB;
    txopts.default_write_batch_flush_threshold = 0;
    txopts.get_oldest_xid_callback = [] { return Xid{100000}; };
    txopts.get_dws_csn_callback = [](uint64_t) {
      return uint64_t{COMMITSEQNO_INPROGRESS};
    };
    txopts.interrupt_callback = [] { return false; };
    txopts.rollback_deletion_type_callback =
        [](TransactionDB*, ColumnFamilyHandle*, const Slice&) {
          return false;
        };
    ColumnFamilyOptions ordinary(opts), index(opts), delta(opts),
        cudesc(opts);
    index.comparator = &cmp;
    for (auto* cf : {&ordinary, &index, &delta, &cudesc}) {
      cf->sst_local_storage = true;
      cf->sst_local_storage_budget = 0;
    }
    std::vector<ColumnFamilyDescriptor> cfs{
        {kDefaultColumnFamilyName, ordinary},
        {"index", index},
        {"delta", delta},
        {"cudesc", cudesc}};
    std::vector<ColumnFamilyHandle*> handles;
    std::unique_ptr<TransactionDB> engine;
    auto close = [&] {
      for (auto* handle : handles) delete handle;
      handles.clear();
      engine.reset();
    };
    auto guard = MakeScopeGuard(close);
    auto open = [&] {
      TransactionDB* raw = nullptr;
      ASSERT_OK(
          TransactionDB::Open(opts, txopts, path, cfs, &handles, &raw));
      engine.reset(raw);
    };
    ASSERT_NO_FATAL_FAILURE(open());
    ASSERT_EQ(0U, remote->writes.load());
    ASSERT_EQ(0U, remote->payload_bytes.load());

    auto key_for = [&](unsigned cf, uint64_t id) {
      if (cf == 2) {
        return DeltaBinaryKeyForTest(1, static_cast<uint32_t>(id));
      }
      return test::NativeKVPackComparator::Pack(
          cf == 1 ? 1 : 3, test::KVPackPointComparator::kAll, id, false,
          false, "tail");
    };
    auto write_one = [&](uint64_t id, CommitSequenceNumber csn,
                         const std::string& value) -> Status {
      std::unique_ptr<Transaction> tx(engine->BeginTransaction(WriteOptions()));
      if (!tx) {
        return Status::Aborted("null transaction");
      }
      Status s = tx->SetName(std::to_string(100000 + id));
      if (!s.ok()) return s;
      for (unsigned cf = 1; cf < handles.size(); ++cf) {
        s = tx->PutUnlock(handles[cf], key_for(cf, id), value);
        if (!s.ok()) return s;
      }
      s = tx->FlushWriteBufferToDB();
      if (!s.ok()) return s;
      s = tx->Prepare();
      if (!s.ok()) return s;
      return tx->CommitWithCsn(csn);
    };

    uint64_t next_id = 1;
    CommitSequenceNumber next_csn = COMMITSEQNO_FIRST_NORMAL;
    ASSERT_OK(write_one(next_id, next_csn, "snapshot-old"));
    const auto snapshot_csn = next_csn + 1;
    ++next_csn;
    for (unsigned cf = 1; cf < handles.size(); ++cf) {
      ASSERT_OK(engine->Flush(FlushOptions(), handles[cf]));
    }
    ASSERT_OK(write_one(next_id, next_csn, "snapshot-new"));
    ++next_csn;
    ASSERT_OK(write_one(++next_id, next_csn, "committed"));
    ++next_csn;

    std::unique_ptr<Transaction> prepared(
        engine->BeginTransaction(WriteOptions()));
    ASSERT_NE(nullptr, prepared);
    ASSERT_OK(prepared->SetName("200001"));
    for (unsigned cf = 1; cf < handles.size(); ++cf) {
      ASSERT_OK(prepared->PutUnlock(handles[cf], key_for(cf, 3000),
                                    "prepared"));
    }
    ASSERT_OK(prepared->FlushWriteBufferToDB());
    ASSERT_OK(prepared->Prepare());
    const uint64_t prepare_log =
        static_cast<GaussdbTxn*>(prepared.get())->GetPrepareLogNumber();
    const uint64_t first_redo =
        std::max<uint64_t>(1, prepare_log == 0 ? 1 : prepare_log + 1);

    std::atomic<bool> writer_done{false};
    std::atomic<bool> failed{false};
    std::mutex error_mutex;
    std::string error;
    auto fail = [&](const std::string& message) {
      failed.store(true);
      std::lock_guard<std::mutex> lock(error_mutex);
      if (error.empty()) error = message;
    };
    std::atomic<unsigned> ordinary_checkpoints{0};
    std::atomic<uint64_t> checkpoint_us{0}, max_checkpoint_us{0};
    std::atomic<uint64_t> local_peak_bytes{0};
    std::thread checkpointer([&] {
      uint64_t redo = first_redo;
      unsigned extra = 0;
      while ((!writer_done.load() || extra < 4) && !failed.load()) {
        if (writer_done.load()) ++extra;
        const uint64_t before_writes = remote->writes.load();
        const uint64_t before_bytes = remote->payload_bytes.load();
        uint64_t entry_redo = redo++;
        auto start = std::chrono::steady_clock::now();
        auto s = engine->Checkpoint(&entry_redo, handles, false);
        const auto elapsed =
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - start)
                .count();
        if (!s.ok()) {
          fail("ordinary checkpoint failed: " + s.ToString());
          break;
        }
        if (expect_local &&
            (remote->writes.load() != before_writes ||
             remote->payload_bytes.load() != before_bytes)) {
          fail("ordinary checkpoint wrote an SST to the remote backend");
          break;
        }
        LocalSstSpace local_space;
        auto space_status = GetLocalSstSpace(engine->GetFileSystem(), "",
                                             &local_space);
        if (!space_status.ok()) {
          fail("local SST accounting failed: " + space_status.ToString());
          break;
        }
        uint64_t peak = local_peak_bytes.load();
        while (peak < local_space.peak_bytes &&
               !local_peak_bytes.compare_exchange_weak(
                   peak, local_space.peak_bytes)) {
        }
        checkpoint_us.fetch_add(static_cast<uint64_t>(elapsed));
        uint64_t previous = max_checkpoint_us.load();
        while (previous < static_cast<uint64_t>(elapsed) &&
               !max_checkpoint_us.compare_exchange_weak(
                   previous, static_cast<uint64_t>(elapsed))) {
        }
        ++ordinary_checkpoints;
        Env::Default()->SleepForMicroseconds(500);
      }
    });
    std::thread maintenance([&] {
      for (unsigned round = 0; !writer_done.load() && round < 12; ++round) {
        for (unsigned cf = 1; cf < handles.size(); ++cf) {
          auto s = engine->Flush(FlushOptions(), handles[cf]);
          if (!s.ok()) {
            fail("concurrent flush failed: " + s.ToString());
            return;
          }
        }
        CompactRangeOptions compact;
        for (unsigned cf = 1; cf < handles.size(); ++cf) {
          auto s = engine->CompactRange(compact, handles[cf], nullptr, nullptr);
          if (!s.ok()) {
            fail("concurrent compaction failed: " + s.ToString());
            return;
          }
        }
        Env::Default()->SleepForMicroseconds(1000);
      }
    });

    std::vector<uint64_t> write_latency_us;
    write_latency_us.reserve(400);
    const auto workload_start = std::chrono::steady_clock::now();
    for (unsigned round = 0; round < 400 && !failed.load(); ++round) {
      const auto write_start = std::chrono::steady_clock::now();
      auto s = write_one(++next_id, next_csn, std::string(256, 'v'));
      write_latency_us.push_back(
          std::chrono::duration_cast<std::chrono::microseconds>(
              std::chrono::steady_clock::now() - write_start)
              .count());
      ++next_csn;
      if (!s.ok()) {
        fail("concurrent write failed: " + s.ToString());
        break;
      }
      if (round % 16 == 0) {
        Env::Default()->SleepForMicroseconds(200);
      }
    }
    const auto workload_us =
        std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - workload_start)
            .count();
    writer_done.store(true);
    maintenance.join();
    checkpointer.join();
    ASSERT_TRUE(error.empty()) << error;
    ASSERT_GT(ordinary_checkpoints.load(), 0U);

    for (unsigned cf = 1; cf < handles.size(); ++cf) {
      ASSERT_OK(engine->Flush(FlushOptions(), handles[cf]));
    }
    ASSERT_OK(static_cast<DBImpl*>(engine->GetRootDB())
                  ->TEST_WaitForBackgroundWork());
    uint64_t final_redo = first_redo + ordinary_checkpoints.load() + 1;
    ASSERT_OK(engine->Checkpoint(&final_redo, handles, false));
    if (expect_local) {
      ASSERT_EQ(0U, remote->writes.load());
      ASSERT_EQ(0U, remote->payload_bytes.load());
    }
    ASSERT_GT(local->writes.load(), 0U);

    std::vector<LiveFileMetaData> live;
    engine->GetLiveFilesMetaData(&live);
    ASSERT_GT(live.size(), 0U);
    if (expect_local) {
      for (const auto& file : live) {
        const std::string file_path =
            file.db_path + "/" + file.relative_filename;
        ASSERT_EQ(SstFilePlacement::kLocal, file.sst_file_placement);
        SstFilePlacement placement = SstFilePlacement::kDefault;
        ASSERT_OK(GetSstFilePlacement(engine->GetFileSystem(), file_path,
                                      &placement));
        ASSERT_EQ(SstFilePlacement::kLocal, placement);
        ASSERT_OK(local->FileExists(file_path, IOOptions(), nullptr));
        ASSERT_TRUE(
            remote->FileExists(file_path, IOOptions(), nullptr).IsNotFound());
      }
    }
    std::sort(write_latency_us.begin(), write_latency_us.end());
    auto percentile = [&](double p) -> uint64_t {
      if (write_latency_us.empty()) return 0;
      const size_t sample = static_cast<size_t>(
          (write_latency_us.size() - 1) * p);
      return write_latency_us[sample];
    };
    const uint64_t checkpoint_count = ordinary_checkpoints.load();
    const uint64_t avg_checkpoint_us =
        checkpoint_count == 0 ? 0 : checkpoint_us.load() / checkpoint_count;
    fprintf(stdout,
            "ordinary_checkpoint locality label=%s policy=%d expect_local=%d "
            "checkpoints=%u avg_us=%llu max_us=%llu local_peak_bytes=%llu "
            "local_writes=%u local_bytes=%llu remote_writes=%u "
            "remote_bytes=%llu live_files=%zu write_ops=%zu write_us=%lld "
            "write_ops_per_sec=%.1f p50_us=%llu p95_us=%llu p99_us=%llu "
            "max_write_us=%llu stall_us=%llu\n",
            label.c_str(), static_cast<int>(policy),
            expect_local ? 1 : 0, ordinary_checkpoints.load(),
            (unsigned long long)avg_checkpoint_us,
            (unsigned long long)max_checkpoint_us.load(),
            (unsigned long long)local_peak_bytes.load(),
            local->writes.load(),
            (unsigned long long)local->payload_bytes.load(),
            remote->writes.load(),
            (unsigned long long)remote->payload_bytes.load(), live.size(),
            write_latency_us.size(), (long long)workload_us,
            workload_us == 0 ? 0.0
                             : 1000000.0 * write_latency_us.size() /
                                   static_cast<double>(workload_us),
            (unsigned long long)percentile(0.50),
            (unsigned long long)percentile(0.95),
            (unsigned long long)percentile(0.99),
            (unsigned long long)(write_latency_us.empty()
                                     ? 0
                                     : write_latency_us.back()),
            (unsigned long long)stats->getTickerCount(STALL_MICROS));

    prepared.reset();
    close();
    ASSERT_NO_FATAL_FAILURE(open());
    auto recovered = engine->GetAllRecoveredPreparedTransactions();
    ASSERT_EQ(1U, recovered.size());
    ASSERT_OK(recovered[0]->CommitWithCsn(next_csn++));
    delete recovered[0];

    auto reader = std::unique_ptr<Transaction>(
        engine->BeginTransaction(WriteOptions()));
    ASSERT_NE(nullptr, reader);
    ReadOptions old_read;
    old_read.xmin = 100000;
    old_read.snapshot_csn = snapshot_csn;
    std::string value;
    for (unsigned cf = 1; cf < handles.size(); ++cf) {
      ASSERT_OK(reader->Get(old_read, handles[cf], key_for(cf, 1), &value));
      ASSERT_EQ("snapshot-old", value);
    }
    ReadOptions current_read;
    current_read.xmin = 100000;
    current_read.snapshot_csn = next_csn;
    for (unsigned cf = 1; cf < handles.size(); ++cf) {
      ASSERT_OK(reader->Get(current_read, handles[cf], key_for(cf, 1), &value));
      ASSERT_EQ("snapshot-new", value);
      ASSERT_OK(reader->Get(current_read, handles[cf], key_for(cf, 3000),
                            &value));
      ASSERT_EQ("prepared", value);
    }
    ASSERT_OK(reader->Rollback());

    const uint64_t after_reopen_writes = remote->writes.load();
    const uint64_t after_reopen_bytes = remote->payload_bytes.load();
    uint64_t reopen_redo = final_redo + 10;
    ASSERT_OK(engine->Checkpoint(&reopen_redo, handles, false));
    if (expect_local) {
      ASSERT_EQ(after_reopen_writes, remote->writes.load());
      ASSERT_EQ(after_reopen_bytes, remote->payload_bytes.load());
    }
  };
  ASSERT_NO_FATAL_FAILURE(
      run(TxnDBKeepMinLogPolicy::kKeepEarliestWalLog, "wal"));
  ASSERT_NO_FATAL_FAILURE(run(TxnDBKeepMinLogPolicy::kDoNotKeepLog, "state"));
}

// Repro/migration contract for GaussDB offline-elastic resize: node A keeps
// SSTs on its local backend (unlimited local budget) while CURRENT/MANIFEST
// live on the shared original backend. Node B shares that backend but has an
// empty local directory. After A's checkpoint drains local SSTs to the shared
// backend, the metadata-only migration must remain readable on B.
TEST_F(TieredSstTest, MetadataOnlyMigrationAfterCheckpointDrain) {
  options_.sst_local_storage = true;
  options_.sst_local_storage_budget = 0;
  ASSERT_NO_FATAL_FAILURE(Open());
  for (int i = 0; i < 200; ++i) {
    ASSERT_OK(db_->Put(WriteOptions(), "k" + std::to_string(i),
                       "v" + std::to_string(i)));
  }
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_NO_FATAL_FAILURE(Verify());
  const auto files = Files();
  ASSERT_EQ(files.size(), 1U);

  // Equivalent to the drain performed by GaussdbTxnDB::Checkpoint before the
  // new MANIFEST is written.
  SstTransferResult result;
  ASSERT_OK(TransferSstFile(db_.get(), nullptr, files[0].file_number,
                            SstFilePlacement::kRemote, &result));
  ASSERT_EQ(result.active_placement, SstFilePlacement::kRemote);
  db_.reset();

  ASSERT_OK(Env::Default()->CreateDirIfMissing(root_ + "/localB"));
  auto local_b_ns = std::make_shared<TestNamespace>(
      FileSystem::Default(), root_ + "/localB");
  ASSERT_OK(local_b_ns->PrepareOptions(ConfigOptions()));
  auto local_b = std::make_shared<TestBackend>(local_b_ns);
  Options b_options = options_;
  b_options.env = remote_env_.get();
  b_options.sst_local_file_system = local_b;
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(b_options, "/db", &raw));
  std::unique_ptr<DB> b(raw);
  for (int i = 0; i < 200; ++i) {
    std::string value;
    ASSERT_OK(b->Get(ReadOptions(), "k" + std::to_string(i), &value));
    ASSERT_EQ(value, "v" + std::to_string(i));
  }
}

TEST_F(TieredSstTest, ReadFallsBackFromMissingLocalToRemote) {
  const std::string f = "/db/delta/000301.sst";
  const std::string payload(96, 'r');
  PutFile(f, SstFilePlacement::kLocal, payload);
  // Publish immutable bytes to the shared backend without touching the route
  // or MANIFEST, then lose the node-local copy.
  PutFileOn(remote_.get(), f, SstFilePlacement::kRemote, payload);
  ASSERT_OK(local_->DeleteFile(f, IOOptions(), nullptr));
  ASSERT_EQ(ReadFile(f), payload);
  SstFilePlacement placement = SstFilePlacement::kDefault;
  ASSERT_OK(GetSstFilePlacement(fs_.get(), f, &placement));
  ASSERT_EQ(placement, SstFilePlacement::kRemote);
  uint64_t size = 0;
  ASSERT_OK(fs_->GetFileSize(f, IOOptions(), &size, nullptr));
  ASSERT_EQ(size, payload.size());
  ASSERT_OK(remote_->FileExists(f, IOOptions(), nullptr));
}

TEST_F(TieredSstTest, MissingRemoteIsNotMaskedByAStaleLocalAlias) {
  const std::string f = "/db/delta/000302.sst";
  const std::string payload(96, 'l');
  PutFile(f, SstFilePlacement::kRemote, payload);
  {
    std::unique_ptr<FSWritableFile> file;
    ASSERT_OK(local_->NewWritableFile(f + ".local-data", FileOptions(), &file,
                                      nullptr));
    ASSERT_OK(file->Append(payload, IOOptions(), nullptr));
    ASSERT_OK(file->Close(IOOptions(), nullptr));
  }
  // Remote placement is irreversible: losing the remote object is a real
  // error and a stale local alias must never be resurrected as the route.
  ASSERT_OK(remote_->DeleteFile(f, IOOptions(), nullptr));
  std::unique_ptr<FSRandomAccessFile> file;
  const auto s = fs_->NewRandomAccessFile(f, FileOptions(), &file, nullptr);
  ASSERT_TRUE(!s.ok()) << s.ToString();
  ASSERT_EQ(file, nullptr);
  SstFilePlacement placement = SstFilePlacement::kDefault;
  ASSERT_OK(GetSstFilePlacement(fs_.get(), f, &placement));
  ASSERT_EQ(placement, SstFilePlacement::kRemote);
}

TEST_F(TieredSstTest, ReadFallbackRejectsDifferentImmutableSize) {
  const std::string f = "/db/delta/000303.sst";
  PutFile(f, SstFilePlacement::kLocal, "expected-payload");
  PutFileOn(remote_.get(), f, SstFilePlacement::kRemote, "wrong");
  ASSERT_OK(local_->DeleteFile(f, IOOptions(), nullptr));
  std::unique_ptr<FSRandomAccessFile> file;
  const auto s = fs_->NewRandomAccessFile(f, FileOptions(), &file, nullptr);
  ASSERT_TRUE(s.IsCorruption()) << s.ToString();
  ASSERT_EQ(file, nullptr);
  SstFilePlacement placement = SstFilePlacement::kDefault;
  ASSERT_OK(GetSstFilePlacement(fs_.get(), f, &placement));
  ASSERT_EQ(placement, SstFilePlacement::kLocal);
}

TEST_F(TieredSstTest, CheckpointBarrierForcesRemoteAndWaitsForLocalWriter) {
  const std::string forced = "/db/delta/000304.sst";
  ASSERT_OK(SetSstRemoteOnly(fs_.get(), true));
  PutFile(forced, SstFilePlacement::kLocal, "forced-remote");
  SstFilePlacement placement = SstFilePlacement::kDefault;
  ASSERT_OK(GetSstFilePlacement(fs_.get(), forced, &placement));
  ASSERT_EQ(placement, SstFilePlacement::kRemote);
  ASSERT_TRUE(local_->FileExists(forced, IOOptions(), nullptr).IsNotFound());
  ASSERT_OK(remote_->FileExists(forced, IOOptions(), nullptr));
  SstTransferResult result;
  ASSERT_TRUE(PullSstFileToLocal(fs_.get(), forced, &result).IsNotSupported());
  // A local-source hard link would publish a new local route and must also be
  // rejected; a remote source remains safe and usable during the barrier.
  const std::string local_link_src = "/db/delta/000307.sst";
  const std::string remote_link_src = "/db/delta/000309.sst";
  const std::string link_dst = "/db/delta/000308.sst";
  ASSERT_OK(SetSstRemoteOnly(fs_.get(), false));
  PutFile(local_link_src, SstFilePlacement::kLocal, "local-link-source");
  PutFile(remote_link_src, SstFilePlacement::kRemote, "remote-link-source");
  ASSERT_OK(SetSstRemoteOnly(fs_.get(), true));
  ASSERT_TRUE(
      fs_->LinkFile(local_link_src, link_dst, IOOptions(), nullptr).IsBusy());
  ASSERT_OK(fs_->LinkFile(remote_link_src, link_dst, IOOptions(), nullptr));
  ASSERT_OK(GetSstFilePlacement(fs_.get(), link_dst, &placement));
  ASSERT_EQ(placement, SstFilePlacement::kRemote);
  ASSERT_OK(SetSstRemoteOnly(fs_.get(), false));

  // A local output admitted before the barrier must finish routing
  // registration before the barrier can report success.
  const std::string in_flight = "/db/delta/000305.sst";
  const std::string payload = "in-flight-local-output";
  std::promise<void> opened;
  std::promise<void> release;
  std::atomic<bool> writer_ok{true};
  std::atomic<bool> barrier_done{false};
  std::atomic<bool> barrier_ok{true};
  std::thread writer([&] {
    FileOptions options;
    options.sst_file_placement = SstFilePlacement::kLocal;
    options.sst_local_storage_scope = "/db:1";
    std::unique_ptr<FSWritableFile> file;
    auto s = fs_->NewWritableFile(in_flight, options, &file, nullptr);
    opened.set_value();
    if (!s.ok() || !file) {
      writer_ok.store(false);
      return;
    }
    release.get_future().wait();
    if (!file->Append(payload, IOOptions(), nullptr).ok() ||
        !file->Close(IOOptions(), nullptr).ok() ||
        !RegisterSstFilePlacement(fs_.get(), in_flight,
                                  SstFilePlacement::kLocal, payload.size())
             .ok()) {
      writer_ok.store(false);
    }
  });
  opened.get_future().wait();
  std::thread barrier([&] {
    barrier_ok.store(SetSstRemoteOnly(fs_.get(), true).ok());
    barrier_done.store(true);
  });
  std::this_thread::sleep_for(std::chrono::milliseconds(150));
  EXPECT_FALSE(barrier_done.load());
  release.set_value();
  writer.join();
  barrier.join();
  ASSERT_TRUE(writer_ok.load());
  ASSERT_TRUE(barrier_ok.load());
  ASSERT_TRUE(barrier_done.load());
  ASSERT_OK(GetSstFilePlacement(fs_.get(), in_flight, &placement));
  ASSERT_EQ(placement, SstFilePlacement::kLocal);
  ASSERT_OK(SetSstRemoteOnly(fs_.get(), false));

  // The barrier is per DB wrapper, not process-global routing state.
  const std::string other_path = "/db/delta/000306.sst";
  auto other = NewTieredSstFileSystem(remote_, local_, "/db", "/db");
  ASSERT_OK(SetSstRemoteOnly(other.get(), true));
  PutFile(other_path, SstFilePlacement::kLocal, "other-db-local");
  ASSERT_OK(GetSstFilePlacement(fs_.get(), other_path, &placement));
  ASSERT_EQ(placement, SstFilePlacement::kLocal);
  ASSERT_OK(SetSstRemoteOnly(other.get(), false));
}

TEST_F(TieredSstTest, LinkFileDiscoversRemoteSourceAndRecoversMissingLocal) {
  const std::string payload(96, 'x');
  // Export/import can supply a source that exists only on the original backend
  // and has no routing entry. Discovery must not recursively lock the held SST
  // lifecycle mutex.
  const std::string unregistered = "/db/delta/000310.sst";
  ASSERT_NO_FATAL_FAILURE(
      PutFileOn(remote_.get(), unregistered, SstFilePlacement::kRemote,
                payload));
  const std::string linked_remote = "/db/delta/000311.sst";
  ASSERT_OK(fs_->LinkFile(unregistered, linked_remote, IOOptions(), nullptr));
  SstFilePlacement placement = SstFilePlacement::kDefault;
  ASSERT_OK(GetSstFilePlacement(fs_.get(), linked_remote, &placement));
  ASSERT_EQ(placement, SstFilePlacement::kRemote);
  ASSERT_EQ(ReadFile(linked_remote), payload);
  ASSERT_EQ(ReadFile(unregistered), payload);

  // A local route whose payload disappeared must recover the remote copy
  // before linking, while the same lifecycle lock is already held.
  const std::string local_source = "/db/delta/000312.sst";
  const std::string linked_recovered = "/db/delta/000313.sst";
  PutFile(local_source, SstFilePlacement::kLocal, payload);
  ASSERT_NO_FATAL_FAILURE(PutFileOn(remote_.get(), local_source,
                                    SstFilePlacement::kRemote, payload));
  ASSERT_OK(local_->DeleteFile(local_source, IOOptions(), nullptr));
  ASSERT_OK(fs_->LinkFile(local_source, linked_recovered, IOOptions(), nullptr));
  ASSERT_OK(GetSstFilePlacement(fs_.get(), local_source, &placement));
  ASSERT_EQ(placement, SstFilePlacement::kRemote);
  ASSERT_OK(GetSstFilePlacement(fs_.get(), linked_recovered, &placement));
  ASSERT_EQ(placement, SstFilePlacement::kRemote);
  ASSERT_EQ(ReadFile(linked_recovered), payload);
}

TEST_F(TieredSstTest, BarrierSweepPublishesUnreferencedLocalLink) {
  const std::string payload(96, 's');
  const std::string external = "/db/delta/000320.sst";
  {
    std::unique_ptr<FSWritableFile> file;
    ASSERT_OK(local_->NewWritableFile(external, FileOptions(), &file, nullptr));
    ASSERT_OK(file->Append(payload, IOOptions(), nullptr));
    ASSERT_OK(file->Close(IOOptions(), nullptr));
  }
  // Model ingestion: LinkFile publishes a local route before any MANIFEST edit
  // references the new file.
  const std::string dest = "/db/delta/000321.sst";
  ASSERT_OK(fs_->LinkFile(external, dest, IOOptions(), nullptr));
  SstFilePlacement placement = SstFilePlacement::kDefault;
  ASSERT_OK(GetSstFilePlacement(fs_.get(), dest, &placement));
  ASSERT_EQ(placement, SstFilePlacement::kLocal);

  ASSERT_OK(SetSstRemoteOnly(fs_.get(), true));
  uint64_t migrated = 0;
  ASSERT_OK(MigrateLocalSstsToRemote(fs_.get(), &migrated));
  ASSERT_GE(migrated, 1U);
  ASSERT_OK(GetSstFilePlacement(fs_.get(), dest, &placement));
  ASSERT_EQ(placement, SstFilePlacement::kRemote);
  ASSERT_TRUE(local_->FileExists(dest, IOOptions(), nullptr).IsNotFound());
  ASSERT_EQ(ReadFile(dest), payload);
  ASSERT_OK(SetSstRemoteOnly(fs_.get(), false));
}

// A target node can open a metadata-only migration even if the MANIFEST still
// says local: the payload publication may have completed while the source
// checkpoint did not get to rewrite the placement. The first read adopts the
// surviving shared copy and persists the corrected route locally.
TEST_F(TieredSstTest, MetadataOnlyOpenFallsBackWhenManifestStillLocal) {
  options_.sst_local_storage = true;
  options_.sst_local_storage_budget = 0;
  ASSERT_NO_FATAL_FAILURE(Open());
  for (int i = 0; i < 200; ++i) {
    ASSERT_OK(db_->Put(WriteOptions(), "k" + std::to_string(i),
                       "v" + std::to_string(i)));
  }
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_NO_FATAL_FAILURE(Verify());
  const auto files = Files();
  ASSERT_EQ(files.size(), 1U);
  const auto& file = files[0];
  ASSERT_EQ(file.sst_file_placement, SstFilePlacement::kLocal);
  const auto path = file.db_path + "/" + file.relative_filename;

  std::string payload;
  {
    std::unique_ptr<FSSequentialFile> input;
    ASSERT_OK(local_->NewSequentialFile(path, FileOptions(), &input, nullptr));
    std::vector<char> scratch(4096);
    for (;;) {
      Slice got;
      ASSERT_OK(input->Read(scratch.size(), IOOptions(), &got, scratch.data(),
                            nullptr));
      payload.append(got.data(), got.size());
      if (got.size() < scratch.size()) break;
    }
  }
  ASSERT_GT(payload.size(), 0U);
  // Simulate "payloads already published, MANIFEST not yet repaired".
  ASSERT_NO_FATAL_FAILURE(
      PutFileOn(remote_.get(), path, SstFilePlacement::kRemote, payload));
  db_.reset();

  ASSERT_OK(Env::Default()->CreateDirIfMissing(root_ + "/localB"));
  auto local_b_ns = std::make_shared<TestNamespace>(FileSystem::Default(),
                                                    root_ + "/localB");
  ASSERT_OK(local_b_ns->PrepareOptions(ConfigOptions()));
  auto local_b = std::make_shared<TestBackend>(local_b_ns);
  Options b_options = options_;
  b_options.env = remote_env_.get();
  b_options.sst_local_file_system = local_b;
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(b_options, "/db", &raw));
  std::unique_ptr<DB> b(raw);
  for (int i = 0; i < 200; ++i) {
    std::string value;
    ASSERT_OK(b->Get(ReadOptions(), "k" + std::to_string(i), &value));
    ASSERT_EQ(value, "v" + std::to_string(i));
  }
  ASSERT_OK(b->VerifyChecksum());
  SstFilePlacement placement = SstFilePlacement::kDefault;
  ASSERT_OK(GetSstFilePlacement(b->GetFileSystem(), path, &placement));
  ASSERT_EQ(placement, SstFilePlacement::kRemote);
}

#include "env/tiered_sst_route_strict_test.inc"
#include "tools/delta_lifecycle_crash_harness.inc"
#endif  // OS_WIN
}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
#ifndef OS_WIN
  if (argc == 4 && std::string(argv[1]) == "--sst-route-crash") {
    return ROCKSDB_NAMESPACE::RunSstRouteCrashChild(argv[2], argv[3]);
  }
  if (const char* action = std::getenv("DELTA_LIFECYCLE_CRASH_ACTION")) {
    return ROCKSDB_NAMESPACE::RunDeltaLifecycleCrashChild(action);
  }
#endif
  return RUN_ALL_TESTS();
}
