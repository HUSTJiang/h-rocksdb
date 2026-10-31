// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
#include "rocksdb/utilities/tiered_sst_file_system.h"

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <cstdlib>
#include <ctime>
#include <deque>
#include <filesystem>
#include <functional>
#include <future>
#include <random>
#include <set>
#include <thread>
#include <tuple>

#include "db/db_impl/db_impl.h"
#include "db/memtable.h"
#include "env/env_chroot.h"
#include "file/filename.h"
#include "rocksdb/convenience.h"
#include "rocksdb/db.h"
#include "rocksdb/experimental.h"
#include "rocksdb/gaussdb/all_versions_iterator.h"
#include "rocksdb/sst_file_writer.h"
#include "rocksdb/utilities/checkpoint.h"
#include "rocksdb/utilities/delta_cu_memtable.h"
#include "rocksdb/utilities/transaction_db.h"
#include "test_util/kvpack_point_comparator.h"
#include "test_util/sync_point.h"
#include "test_util/testharness.h"
#include "test_util/testutil.h"
#include "util/scope_guard.h"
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
  bool fail_marker = false, fail_read = false, fail_marker_lookup = false;
  bool fail_append = false, fail_publish = false, fail_close = false,
       fail_delete = false;
  std::shared_ptr<FileSystem> delete_local_copy;
  std::function<void()> on_sst_read, on_payload_close, on_payload_delete;
};
}  // namespace

class TieredSstTest : public testing::Test {
 protected:
  void SetUp() override {
    root_ = test::PerThreadDBPath("stage4_tiered_sst");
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
    remote_->fail_delete = local_->fail_delete = false;
    remote_->fail_close = local_->fail_close = false;
    remote_->delete_local_copy.reset();
    db_.reset();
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
  void PutFile(const std::string& name, SstFilePlacement placement,
               const std::string& value) {
    FileOptions opts;
    opts.sst_file_placement = placement;
    std::unique_ptr<FSWritableFile> file;
    ASSERT_OK(fs_->NewWritableFile(name, opts, &file, nullptr));
    ASSERT_OK(file->Append(value, IOOptions(), nullptr));
    ASSERT_OK(file->Sync(IOOptions(), nullptr));
    ASSERT_OK(file->Close(IOOptions(), nullptr));
    ASSERT_OK(
        RegisterSstFilePlacement(fs_.get(), name, placement, value.size()));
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

TEST_F(TieredSstTest, DefaultPlacementIsAlwaysOriginalBackend) {
  ASSERT_FALSE(ColumnFamilyOptions().sst_local_storage);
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

TEST_F(TieredSstTest,
       StageDownloadsCandidateWithoutChangingRemoteReadsOrDeletingObs) {
  const std::string f = "/db/delta/000101.sst";
  PutFile(f, SstFilePlacement::kDefault, "remote-stays-active");
  SstTransferResult result;
  ASSERT_OK(StageSstFileToLocal(fs_.get(), f, &result));
  ASSERT_EQ(result.active_placement, SstFilePlacement::kRemote);
  ASSERT_EQ(result.staged_local_path, f + ".local-stage");
  ASSERT_OK(local_->FileExists(result.staged_local_path, IOOptions(), nullptr));
  ASSERT_TRUE(
      local_->FileExists(f + ".local", IOOptions(), nullptr).IsNotFound());
  ASSERT_EQ(remote_->deletes, 0U);
  const auto before = remote_->reads.load();
  ASSERT_EQ(ReadFile(f), "remote-stays-active");
  ASSERT_GT(remote_->reads.load(), before);
  std::vector<std::string> names;
  ASSERT_OK(fs_->GetChildren("/db/delta", IOOptions(), &names, nullptr));
  ASSERT_EQ(names, (std::vector<std::string>{"000101.sst"}));
  ASSERT_OK(fs_->DeleteFile(f, IOOptions(), nullptr));
  ASSERT_TRUE(local_->FileExists(result.staged_local_path, IOOptions(), nullptr)
                  .IsNotFound());
}

TEST_F(TieredSstTest, StageFailureLeavesObsSourceAndRoutingUntouched) {
  const std::string f = "/db/delta/000101.sst";
  PutFile(f, SstFilePlacement::kDefault, "remote-valid");
  local_->fail_append = true;
  SstTransferResult result;
  ASSERT_TRUE(StageSstFileToLocal(fs_.get(), f, &result).IsIOError());
  local_->fail_append = false;
  ASSERT_TRUE(result.staged_local_path.empty());
  ASSERT_EQ(result.active_placement, SstFilePlacement::kRemote);
  ASSERT_EQ(remote_->deletes, 0U);
  ASSERT_EQ(ReadFile(f), "remote-valid");
  ASSERT_OK(StageSstFileToLocal(fs_.get(), f, &result));
}

TEST_F(TieredSstTest, TransferRejectsWrongFsAndNonSstNames) {
  ASSERT_TRUE(PushSstFileToRemote(remote_.get(), "/db/delta/000101.sst")
                  .IsNotSupported());
  ASSERT_TRUE(
      StageSstFileToLocal(nullptr, "/db/delta/000101.sst").IsNotSupported());
  ASSERT_TRUE(PushSstFileToRemote(fs_.get(), "/db/MANIFEST-000001")
                  .IsInvalidArgument());
}

TEST_F(TieredSstTest, PushAndStageThenTrashRenameRetireAllCopies) {
  const std::string f = "/db/delta/000101.sst", trash = f + "0.trash";
  PutFile(f, SstFilePlacement::kLocal, "all-copies");
  ASSERT_OK(PushSstFileToRemote(fs_.get(), f));
  ASSERT_OK(StageSstFileToLocal(fs_.get(), f));
  ASSERT_OK(fs_->RenameFile(f, trash, IOOptions(), nullptr));
  ASSERT_TRUE(local_->FileExists(trash, IOOptions(), nullptr).IsNotFound());
  ASSERT_OK(remote_->FileExists(trash, IOOptions(), nullptr));
  ASSERT_OK(local_->FileExists(trash + ".local-stage", IOOptions(), nullptr));
  ASSERT_OK(fs_->DeleteFile(trash, IOOptions(), nullptr));
  for (const auto& name :
       {f, trash, trash + ".local-copy", trash + ".local-stage"}) {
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

TEST_F(TieredSstTest, PullUsesOneCopyAndFreesObsAfterOldReaderCloses) {
  const std::string f = "/db/delta/000101.sst";
  PutFile(f, SstFilePlacement::kRemote, "pulled-data");
  remote_->delete_local_copy = local_;
  std::unique_ptr<FSRandomAccessFile> old;
  ASSERT_OK(fs_->NewRandomAccessFile(f, FileOptions(), &old, nullptr));
  const auto gets = remote_->sequential_reads.load();
  const auto puts = local_->writes.load();
  const auto probes = remote_->exists_queries.load();
  const auto heads = remote_->size_queries.load();
  const auto lists = remote_->list_queries.load();
  SstTransferResult result;
  ASSERT_OK(PullSstFileToLocal(fs_.get(), f, &result));
  ASSERT_EQ(result.active_placement, SstFilePlacement::kLocal);
  ASSERT_TRUE(result.source_cleanup_pending);
  ASSERT_EQ(result.bytes_copied, 11U);
  ASSERT_EQ(remote_->sequential_reads, gets + 1);
  ASSERT_EQ(local_->writes, puts + 1);
  ASSERT_EQ(remote_->exists_queries, probes);
  ASSERT_EQ(remote_->size_queries, heads);
  ASSERT_EQ(remote_->list_queries, lists);
  ASSERT_EQ(remote_->deletes, 0U);
  ASSERT_EQ(ReadFile(f), "pulled-data");
  // The reference OBS reader opens its stream lazily. Even reads started
  // through an old handle after publication must still find the source.
  char scratch[32];
  Slice bytes;
  ASSERT_OK(
      old->Read(0, sizeof(scratch), IOOptions(), &bytes, scratch, nullptr));
  ASSERT_EQ(bytes, "pulled-data");
  old.reset();
  ASSERT_OK(RetrySstTransferCleanup(fs_.get(), f, &result));
  ASSERT_FALSE(result.source_cleanup_pending);
  ASSERT_EQ(remote_->deletes, 1U);
  ASSERT_TRUE(remote_->FileExists(f, IOOptions(), nullptr).IsNotFound());
  ASSERT_OK(local_->FileExists(f + ".local-data", IOOptions(), nullptr));
  ASSERT_EQ(ReadFile(f), "pulled-data");
  ASSERT_OK(PullSstFileToLocal(fs_.get(), f, &result));
  ASSERT_EQ(result.bytes_copied, 0U);
  ASSERT_OK(PushSstFileToRemote(fs_.get(), f, &result));
  ASSERT_FALSE(result.source_cleanup_pending);
  ASSERT_TRUE(
      local_->FileExists(f + ".local-data", IOOptions(), nullptr).IsNotFound());
  ASSERT_EQ(ReadFile(f), "pulled-data");
}

TEST_F(TieredSstTest, StagedPullReusesLocalBytesWithoutAnotherDownload) {
  const std::string f = "/db/delta/000101.sst";
  PutFile(f, SstFilePlacement::kRemote, "prefetched");
  ASSERT_OK(StageSstFileToLocal(fs_.get(), f));
  const auto gets = remote_->sequential_reads.load();
  const auto puts = local_->writes.load();
  SstTransferResult result;
  ASSERT_OK(PullSstFileToLocal(fs_.get(), f, &result));
  ASSERT_EQ(result.bytes_copied, 0U);
  ASSERT_EQ(remote_->sequential_reads, gets);
  ASSERT_EQ(local_->writes, puts);
  ASSERT_FALSE(result.source_cleanup_pending);
  ASSERT_EQ(remote_->deletes, 1U);
  ASSERT_EQ(ReadFile(f), "prefetched");
}

TEST_F(TieredSstTest, FailedPullKeepsRemoteThenRetryReclaimsSource) {
  const std::string f = "/db/delta/000101.sst";
  PutFile(f, SstFilePlacement::kRemote, "unmodified");
  local_->fail_append = true;
  SstTransferResult result;
  ASSERT_TRUE(PullSstFileToLocal(fs_.get(), f, &result).IsIOError());
  local_->fail_append = false;
  ASSERT_EQ(result.active_placement, SstFilePlacement::kRemote);
  ASSERT_EQ(ReadFile(f), "unmodified");
  ASSERT_EQ(remote_->deletes, 0U);
  local_->fail_publish = true;
  ASSERT_TRUE(PullSstFileToLocal(fs_.get(), f, &result).IsIOError());
  local_->fail_publish = false;
  ASSERT_EQ(result.active_placement, SstFilePlacement::kRemote);
  ASSERT_EQ(ReadFile(f), "unmodified");
  ASSERT_OK(PullSstFileToLocal(fs_.get(), f, &result));
  ASSERT_EQ(result.bytes_copied, 0U);
  ASSERT_FALSE(result.source_cleanup_pending);
  ASSERT_EQ(ReadFile(f), "unmodified");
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

TEST_F(TieredSstTest, ColdRoutingRecoveryUsesJournalNotOldMemoryState) {
  const std::string local = "/db/delta/000101.sst";
  const std::string pushed = "/db/delta/000102.sst";
  const std::string pulled = "/db/delta/000103.sst";
  PutFile(local, SstFilePlacement::kLocal, "created-local");
  PutFile(pushed, SstFilePlacement::kLocal, "pushed-remote");
  PutFile(pulled, SstFilePlacement::kRemote, "pulled-local");
  ASSERT_OK(PushSstFileToRemote(fs_.get(), pushed));
  ASSERT_OK(PullSstFileToLocal(fs_.get(), pulled));
  // New backend identities force a different in-memory routing domain.
  auto cold_remote = std::make_shared<TestBackend>(remote_->backend());
  auto cold_local = std::make_shared<TestBackend>(local_->backend());
  auto cold = NewTieredSstFileSystem(cold_remote, cold_local);
  ASSERT_OK(cold->RegisterDbPaths({"/db/delta"}));
  // Historical MANIFEST additions must not override the migration journal.
  ASSERT_OK(RegisterSstFilePlacement(cold.get(), pushed,
                                     SstFilePlacement::kLocal, 13));
  ASSERT_OK(RegisterSstFilePlacement(cold.get(), pulled,
                                     SstFilePlacement::kRemote, 12));
  auto original = fs_;
  fs_ = cold;
  ASSERT_EQ(ReadFile(local), "created-local");
  ASSERT_EQ(ReadFile(pushed), "pushed-remote");
  ASSERT_EQ(ReadFile(pulled), "pulled-local");
  fs_ = original;
}

TEST_F(TieredSstTest, NativeTransferDefersOnlyInFlightIteratorAndPullsBack) {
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
  remote_->delete_local_copy = local_;
  auto gets = remote_->sequential_reads.load();
  auto reads = local_->reads.load();
  ASSERT_OK(TransferSstFile(db_.get(), nullptr, files[0].file_number,
                            SstFilePlacement::kLocal, &result));
  ASSERT_EQ(remote_->sequential_reads, gets + 1);
  ASSERT_EQ(local_->reads, reads);  // No target readback/prefetch during pull.
  ASSERT_FALSE(result.source_cleanup_pending);
  ASSERT_TRUE(remote_->FileExists(f, IOOptions(), nullptr).IsNotFound());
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
  ASSERT_OK(PullSstFileToLocal(cold.get(), f));
  auto again_local = std::make_shared<TestBackend>(local_->backend());
  auto again_remote = std::make_shared<TestBackend>(remote_->backend());
  auto again = NewTieredSstFileSystem(again_remote, again_local);
  ASSERT_OK(again->RegisterDbPaths({"/db/delta"}));
  ASSERT_OK(GetSstFilePlacement(again.get(), f, &placement));
  ASSERT_EQ(placement, SstFilePlacement::kLocal);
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
       ConcurrentQueriesFlushAndCheckpointDuringBidirectionalMoves) {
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
  for (int round = 0; round < 8; ++round) {
    ASSERT_OK(
        TransferSstFile(db_.get(), nullptr, number, SstFilePlacement::kRemote));
    if (round == 3) {
      Checkpoint* raw = nullptr;
      ASSERT_OK(Checkpoint::Create(db_.get(), &raw));
      std::unique_ptr<Checkpoint> checkpoint(raw);
      ASSERT_OK(checkpoint->CreateCheckpoint("/checkpoint"));
    }
    ASSERT_OK(
        TransferSstFile(db_.get(), nullptr, number, SstFilePlacement::kLocal));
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
  ASSERT_OK(db_->SetOptions({{"sst_local_storage", "false"}}));
  for (int i = 100; i < 200; ++i)
    ASSERT_OK(db_->Put(WriteOptions(), "k" + std::to_string(i),
                       "v" + std::to_string(i)));
  ASSERT_OK(db_->Flush(FlushOptions()));
  files = Files();
  ASSERT_EQ(files.size(), 2U);
  ASSERT_OK(TransferSstFile(db_.get(), nullptr, files.front().file_number,
                            SstFilePlacement::kLocal));
  ASSERT_NO_FATAL_FAILURE(Verify());
  db_.reset();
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
  // Opening without the router must reject the persisted Local field before
  // any attempt to fetch the nonexistent OBS payload. This catches metadata
  // loss that the still-present local placement journal would otherwise hide.
  Options unconfigured = options_;
  unconfigured.enable_sst_tiering = false;
  unconfigured.sst_local_storage = false;
  DB* bad = nullptr;
  auto s = DB::Open(unconfigured, "/db", &bad);
  std::unique_ptr<DB> cleanup(bad);
  ASSERT_TRUE(s.IsNotSupported()) << s.ToString();
  ASSERT_EQ(remote_->reads, 0U);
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
  ASSERT_OK(TransferSstFile(db_.get(), nullptr, files[0].file_number,
                            SstFilePlacement::kLocal));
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
  ASSERT_NO_FATAL_FAILURE(Open());
  ColumnFamilyOptions cf(options_);
  cf.cf_paths = {DbPath("/db/delta", uint64_t{1} << 40)};
  cf.sst_local_storage = true;
  ColumnFamilyHandle* handle = nullptr;
  ASSERT_OK(db_->CreateColumnFamily(cf, "delta", &handle));
  for (int i = 0; i < 100; ++i) {
    ASSERT_OK(db_->Put(WriteOptions(), handle, "k" + std::to_string(i), "v"));
  }
  ASSERT_OK(db_->Flush(FlushOptions(), handle));
  cf.sst_local_storage = false;
  ASSERT_OK(db_->SetOptions(handle, {{"sst_local_storage", "false"}}));
  for (int i = 100; i < 200; ++i) {
    ASSERT_OK(db_->Put(WriteOptions(), handle, "k" + std::to_string(i), "v"));
  }
  ASSERT_OK(db_->Flush(FlushOptions(), handle));
  std::atomic<unsigned> errors{0};
  std::vector<std::thread> readers;
  for (unsigned t = 0; t < 4; ++t) {
    readers.emplace_back([&] {
      for (int i = 0; i < 1000; ++i) {
        std::string v;
        if (!db_->Get(ReadOptions(), handle, "k" + std::to_string(i % 200), &v)
                 .ok() ||
            v != "v")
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
  DBOptions db;
  ColumnFamilyOptions cf;
  ASSERT_OK(GetDBOptionsFromString(ConfigOptions(), DBOptions(),
                                   "enable_sst_tiering=true", &db));
  ASSERT_TRUE(db.enable_sst_tiering);
  ASSERT_OK(GetColumnFamilyOptionsFromString(
      ConfigOptions(), ColumnFamilyOptions(),
      "sst_local_storage=true;enable_delta_local_lifecycle=true;"
      "sst_local_storage_budget=1048576",
      &cf));
  ASSERT_TRUE(cf.sst_local_storage);
  ASSERT_TRUE(cf.enable_delta_local_lifecycle);
  ASSERT_EQ(cf.sst_local_storage_budget, 1048576U);
  std::string serialized;
  ASSERT_OK(GetStringFromColumnFamilyOptions(ConfigOptions(), cf, &serialized));
  ColumnFamilyOptions parsed;
  ASSERT_OK(GetColumnFamilyOptionsFromString(
      ConfigOptions(), ColumnFamilyOptions(), serialized, &parsed));
  ASSERT_TRUE(parsed.enable_delta_local_lifecycle);
  ASSERT_EQ(parsed.sst_local_storage_budget, cf.sst_local_storage_budget);
  options_.enable_sst_tiering = false;
  options_.sst_local_storage = true;
  DB* raw = nullptr;
  ASSERT_TRUE(DB::Open(options_, "/db", &raw).IsInvalidArgument());
  ASSERT_EQ(raw, nullptr);
}

TEST_F(TieredSstTest, LegacyRemoteDatabaseCanAddLocalSsts) {
  options_.enable_sst_tiering = false;
  ASSERT_NO_FATAL_FAILURE(Open());
  for (int i = 0; i < 100; ++i) {
    ASSERT_OK(db_->Put(WriteOptions(), "k" + std::to_string(i),
                       "v" + std::to_string(i)));
  }
  ASSERT_OK(db_->Flush(FlushOptions()));
  db_.reset();
  options_.enable_sst_tiering = true;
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
  for (int i = 0; i < 3; ++i) {
    const auto name = "/db/delta/000" + std::to_string(200 + i) + ".sst";
    std::unique_ptr<FSWritableFile> f;
    ASSERT_OK(fs_->NewWritableFile(name, fo, &f, nullptr));
    ASSERT_OK(f->Append(std::string(64, 'x'), IOOptions(), nullptr));
    ASSERT_OK(f->Close(IOOptions(), nullptr));
    SstFilePlacement where;
    ASSERT_OK(GetSstFilePlacement(fs_.get(), name, &where));
    ASSERT_EQ(where,
              i < 2 ? SstFilePlacement::kLocal : SstFilePlacement::kRemote);
    ASSERT_OK(RegisterSstFilePlacement(fs_.get(), name, where, 64));
  }
  LocalSstSpace space;
  ASSERT_OK(GetLocalSstSpace(fs_.get(), "", &space));
  EXPECT_EQ(space.bytes, 128U);
  EXPECT_EQ(space.unknown_size_files, 0U);
  EXPECT_EQ(local_->writes, 2U);
  EXPECT_EQ(remote_->writes, 1U);
}

TEST_F(TieredSstTest, BudgetIncludesRetiredCopiesAndReusesFreedCapacity) {
  PutFile("/db/delta/000220.sst", SstFilePlacement::kLocal,
          std::string(64, 'x'));
  std::unique_ptr<FSRandomAccessFile> old;
  ASSERT_OK(fs_->NewRandomAccessFile("/db/delta/000220.sst", FileOptions(),
                                     &old, nullptr));
  SstTransferResult moved;
  ASSERT_OK(PushSstFileToRemote(fs_.get(), "/db/delta/000220.sst", &moved));
  ASSERT_TRUE(moved.local_copy_retained);
  auto create = [&](const std::string& name, SstFilePlacement expected) {
    FileOptions fo;
    fo.sst_file_placement = SstFilePlacement::kLocal;
    fo.sst_local_storage_budget = 64;
    std::unique_ptr<FSWritableFile> f;
    ASSERT_OK(fs_->NewWritableFile(name, fo, &f, nullptr));
    ASSERT_OK(f->Append(std::string(64, 'y'), IOOptions(), nullptr));
    ASSERT_OK(f->Close(IOOptions(), nullptr));
    SstFilePlacement where;
    ASSERT_OK(GetSstFilePlacement(fs_.get(), name, &where));
    ASSERT_EQ(where, expected);
    ASSERT_OK(RegisterSstFilePlacement(fs_.get(), name, where, 64));
  };
  ASSERT_NO_FATAL_FAILURE(
      create("/db/delta/000221.sst", SstFilePlacement::kRemote));
  LocalSstSpace space;
  ASSERT_OK(GetLocalSstSpace(fs_.get(), "/db/delta", &space));
  ASSERT_EQ(space.bytes, 64U);
  old.reset();
  ASSERT_OK(RetrySstTransferCleanup(fs_.get(), "/db/delta/000220.sst", &moved));
  ASSERT_FALSE(moved.local_copy_retained);
  ASSERT_NO_FATAL_FAILURE(
      create("/db/delta/000222.sst", SstFilePlacement::kLocal));
}

TEST_F(TieredSstTest,
       LocalSpaceTracksPrefetchLinksRetirementAndPullWithoutProbes) {
  PutFile("/db/delta/000240.sst", SstFilePlacement::kLocal,
          std::string(40, 'a'));
  PutFile("/db/delta/000241.sst", SstFilePlacement::kRemote,
          std::string(60, 'b'));
  ASSERT_OK(StageSstFileToLocal(fs_.get(), "/db/delta/000241.sst"));
  ASSERT_OK(fs_->LinkFile("/db/delta/000240.sst", "/db/000242.sst", IOOptions(),
                          nullptr));
  std::unique_ptr<FSRandomAccessFile> reader;
  ASSERT_OK(fs_->NewRandomAccessFile("/db/delta/000240.sst", FileOptions(),
                                     &reader, nullptr));
  ASSERT_OK(fs_->DeleteFile("/db/delta/000240.sst", IOOptions(), nullptr));
  LocalSstSpace space;
  ASSERT_OK(GetLocalSstSpace(fs_.get(), "", &space));
  ASSERT_EQ(space.bytes, 140U);
  ASSERT_EQ(space.peak_bytes, 140U);
  reader.reset();
  ASSERT_OK(RetrySstTransferCleanup(fs_.get(), "/db/delta/000240.sst"));
  ASSERT_OK(PullSstFileToLocal(fs_.get(), "/db/delta/000241.sst"));
  const auto probes = local_->size_queries + remote_->size_queries +
                      local_->exists_queries + remote_->exists_queries;
  ASSERT_OK(GetLocalSstSpace(fs_.get(), "", &space));
  ASSERT_EQ(space.bytes, 100U);
  ASSERT_EQ(probes, local_->size_queries + remote_->size_queries +
                        local_->exists_queries + remote_->exists_queries);
  ASSERT_OK(fs_->DeleteFile("/db/delta/000241.sst", IOOptions(), nullptr));
  ASSERT_OK(fs_->DeleteFile("/db/000242.sst", IOOptions(), nullptr));
  ASSERT_OK(GetLocalSstSpace(fs_.get(), "", &space));
  ASSERT_EQ(space.bytes, 0U);
}

TEST_F(TieredSstTest, ColdOpenAccountsManifestLocalBytesBeforeAnyNewOutput) {
  options_.sst_local_storage = true;
  options_.sst_local_storage_budget = 1;
  options_.max_open_files = 5000;
  ASSERT_NO_FATAL_FAILURE(Open());
  ASSERT_OK(db_->Put(WriteOptions(), "first", std::string(8192, 'a')));
  ASSERT_OK(db_->Flush(FlushOptions()));
  db_.reset();
  auto local = std::make_shared<TestBackend>(local_->backend());
  auto remote = std::make_shared<TestBackend>(remote_->backend());
  fs_ = NewTieredSstFileSystem(remote, local);
  remote_env_ = NewCompositeEnv(remote);
  local_ = local;
  remote_ = remote;
  options_.env = remote_env_.get();
  options_.sst_local_file_system = local;
  ASSERT_NO_FATAL_FAILURE(Open());
  LocalSstSpace space;
  ASSERT_OK(GetLocalSstSpace(db_->GetFileSystem(), "", &space));
  ASSERT_GT(space.bytes, 8192U);
  ASSERT_EQ(space.unknown_size_files, 0U);
  ASSERT_OK(db_->Put(WriteOptions(), "second", "remote after cold recovery"));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_EQ(local_->writes, 0U);
  ASSERT_EQ(remote_->writes, 1U);
}

TEST_F(TieredSstTest, CompactionFallbackAndReclaimedInputRestoreLocalCapacity) {
  options_.sst_local_storage = true;
  options_.sst_local_storage_budget = 1;
  ASSERT_NO_FATAL_FAILURE(Open());
  ASSERT_OK(db_->Put(WriteOptions(), "a", std::string(8192, 'a')));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_OK(db_->Put(WriteOptions(), "b", std::string(8192, 'b')));
  ASSERT_OK(db_->Flush(FlushOptions()));
  CompactRangeOptions compact;
  compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(compact, nullptr, nullptr));
  ASSERT_OK(static_cast<DBImpl*>(db_.get())->TEST_WaitForBackgroundWork());
  LocalSstSpace space;
  ASSERT_OK(GetLocalSstSpace(db_->GetFileSystem(), "", &space));
  ASSERT_EQ(space.bytes, 0U);
  for (const auto& file : Files()) {
    SstFilePlacement where;
    ASSERT_OK(GetSstFilePlacement(db_->GetFileSystem(),
                                  "/db/" + file.name.substr(1), &where));
    ASSERT_EQ(where, SstFilePlacement::kRemote);
  }
  const auto local_before = local_->writes.load();
  ASSERT_OK(db_->Put(WriteOptions(), "c", std::string(8192, 'c')));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_EQ(local_->writes, local_before + 1);
}

TEST_F(TieredSstTest,
       NativeBudgetFallbackPersistsActualRouteAndCanReturnLocal) {
  options_.sst_local_storage = true;
  options_.sst_local_storage_budget = 1;
  ASSERT_NO_FATAL_FAILURE(Open());
  ASSERT_OK(db_->Put(WriteOptions(), "a", std::string(8192, 'a')));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_EQ(local_->writes, 1U);
  ASSERT_EQ(remote_->writes, 0U);
  ASSERT_OK(db_->Put(WriteOptions(), "c", std::string(8192, 'c')));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_EQ(remote_->writes, 1U);
  ASSERT_OK(db_->SetOptions({{"sst_local_storage_budget", "1048576"}}));
  ASSERT_OK(db_->Put(WriteOptions(), "b", std::string(8192, 'b')));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_EQ(local_->writes, 2U);
  db_.reset();
  ASSERT_NO_FATAL_FAILURE(Open());
  for (const auto* key : {"a", "b", "c"}) {
    std::string value;
    ASSERT_OK(db_->Get(ReadOptions(), key, &value));
    ASSERT_EQ(value, std::string(8192, key[0]));
  }
}

TEST_F(TieredSstTest, DeltaLifecycleProfileIsOptInAndKeepsCheckpointContract) {
  ASSERT_NO_FATAL_FAILURE(Open());
  ColumnFamilyOptions delta(options_);
  delta.enable_delta_local_lifecycle = true;
  delta.sst_local_storage_budget = 1U << 20;
  ColumnFamilyHandle* handle = nullptr;
  ASSERT_OK(db_->CreateColumnFamily(delta, "delta", &handle));
  auto guard = MakeScopeGuard([&] { delete handle; });
  auto effective = db_->GetOptions(handle);
  ASSERT_TRUE(effective.sst_local_storage);
  ASSERT_GE(effective.max_write_buffer_number, 3);
  ASSERT_GE(effective.min_write_buffer_number_to_merge, 2);
  ASSERT_EQ(effective.experimental_mempurge_threshold, 0.5);
  ASSERT_FALSE(db_->GetOptions().sst_local_storage);
  ASSERT_OK(db_->Put(WriteOptions(), handle, "cu1/1", "payload"));
  ASSERT_OK(db_->Flush(FlushOptions(), handle));
  ASSERT_EQ(local_->writes, 1U);
  std::string value;
  ASSERT_OK(db_->Get(ReadOptions(), handle, "cu1/1", &value));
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
    engine_options_.create_missing_column_families = true;
    engine_options_.write_wal_to_xlog = engine_options_.write_manifest_to_xlog =
        false;
    engine_options_.txndb_keep_min_log_policy = log_policy;
    engine_options_.index_cf_block_cache_size = 1U << 20;
    engine_options_.write_buffer_size = 8U << 20;
    ColumnFamilyOptions ordinary(engine_options_), delta(engine_options_);
    if (cu_index_) delta.memtable_factory = std::make_shared<DeltaCuMemTableFactory>();
    delta.enable_delta_local_lifecycle = local_profile;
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
    ASSERT_NO_FATAL_FAILURE(OpenEngine());
    auto middle = NewTxn();
    ASSERT_OK(
        middle->PutUnlock(handles_[2], DeltaBinaryKeyForTest(20, 0), "middle"));
    ASSERT_OK(middle->PutUnlock(handles_[2], DeltaBinaryKeyForTest(20, 1),
                                "survivor"));
    ASSERT_NO_FATAL_FAILURE(Commit(middle.get()));
    middle.reset();
    ASSERT_OK(engine_->Flush(FlushOptions(), handles_[2]));
    const auto writes_before = local_->writes.load();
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
    SyncPoint::GetInstance()->SetCallBack("FlushJob::DeltaDisjointCuProof",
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
    ASSERT_OK(static_cast<DBImpl*>(engine_->GetRootDB())
                  ->TEST_WaitForBackgroundWork());
    if (overlaps) {
      ASSERT_EQ(purges_, 0U);
      ASSERT_GT(local_->writes, writes_before);
    } else {
      ASSERT_GT(purges_, 0U);
      ASSERT_EQ(local_->writes, writes_before);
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
  void WriteRows(unsigned count, size_t bytes = 512) {
    auto tx = NewTxn();
    for (unsigned i = 0; i < count; ++i)
      ASSERT_OK(tx->PutUnlock(handles_[2], "cu1/" + std::to_string(i),
                              std::string(bytes, 'v')));
    ASSERT_NO_FATAL_FAILURE(Commit(tx.get()));
  }
  void ReadRow(unsigned row, bool present, uint64_t snapshot_csn = 0) {
    auto tx = NewTxn();
    ReadOptions ro;
    ro.xmin = oldest_.load();
    ro.snapshot_csn = snapshot_csn ? snapshot_csn : next_csn_;
    std::string value;
    auto status =
        tx->Get(ro, handles_[2], "cu1/" + std::to_string(row), &value);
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
                                bool row_publications = false) {
    ASSERT_NO_FATAL_FAILURE(OpenEngine(profile, 64U << 20, policy));
    if (binary) {
      auto writer = NewTxn(false, binary ? 8 : 0, binary);
      for (unsigned row = 0; row < 256; ++row) {
        ASSERT_OK(writer->PutUnlock(handles_[2], DeltaBinaryKeyForTest(31, row),
                                    "payload"));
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
      ASSERT_OK(tx->Delete(handles_[2], binary ? DeltaBinaryKeyForTest(31, i)
                                               : "cu1/" + std::to_string(i)));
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
    uint64_t redo = 100000;
    ASSERT_OK(engine_->Checkpoint(&redo, handles_, false));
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
      auto status = reader->Get(options, handles_[2],
                                DeltaBinaryKeyForTest(31, 255), &value);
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
  void ExerciseConcurrentCopyMergeCheckpoint(bool binary);
  void ExerciseThreeMergeShapes();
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

TEST_F(DeltaLifecycleTest,
       CleanupCommitReclaimsPayloadInRamBeforeWriteBufferFills) {
  ASSERT_NO_FATAL_FAILURE(OpenEngine());
  ASSERT_NO_FATAL_FAILURE(WriteRows(512));
  const auto before = DeltaMemory();
  auto cleanup = NewTxn();
  for (unsigned i = 0; i < 512; ++i)
    ASSERT_OK(cleanup->Delete(handles_[2], "cu1/" + std::to_string(i)));
  ASSERT_OK(cleanup->FlushWriteBufferToDB());
  ASSERT_OK(cleanup->Prepare());
  purges_.store(0);
  SyncPoint::GetInstance()->SetCallBack(
      "GaussdbTxn::DeltaCleanupPublished",
      [&](void*) { oldest_.store(next_xid_); });
  SyncPoint::GetInstance()->SetCallBack("DBImpl::FlushJob:MemPurgeSuccessful",
                                        [&](void*) { ++purges_; });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(cleanup->CommitWithCsn(next_csn_++));
  cleanup.reset();
  ASSERT_OK(
      static_cast<DBImpl*>(engine_->GetRootDB())->TEST_WaitForBackgroundWork());
  ASSERT_EQ(purges_, 1U);
  const auto after = DeltaMemory();
  ASSERT_LT(after, before / 4);
  ASSERT_EQ(local_->writes, 0U);
  ASSERT_EQ(remote_->writes, 0U);
  ASSERT_NO_FATAL_FAILURE(ReadRow(0, false));
  ASSERT_NO_FATAL_FAILURE(ReadRow(511, false));
  fprintf(stdout,
          "delta_ram_reclaim bytes_before=%llu bytes_after=%llu local_sst=0 "
          "remote_sst=0\n",
          (unsigned long long)before, (unsigned long long)after);
  // Add one survivor: checkpoint must persist it without resurrecting the
  // retired CU, even when both its tombstones and payload disappeared in RAM.
  auto survivor = NewTxn();
  ASSERT_OK(survivor->PutUnlock(handles_[2], "survivor", "still-live"));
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
  ASSERT_OK(reader->Get(ro, handles_[2], "survivor", &live));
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
       SmallCleanupTailReclaimsWithoutMoreWritesOrCheckpoint) {
  ASSERT_NO_FATAL_FAILURE(OpenEngine());
  for (unsigned count : {1U, 7U, 127U}) {
    ASSERT_NO_FATAL_FAILURE(WriteRows(count, 8192));
    const auto before = DeltaMemory();
    auto cleanup = NewTxn();
    for (unsigned row = 0; row < count; ++row)
      ASSERT_OK(cleanup->Delete(handles_[2], "cu1/" + std::to_string(row)));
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

TEST_F(DeltaLifecycleTest, SmallCleanupTailKeepsNativeSnapshotUntilReleased) {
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
  const auto before = DeltaMemory();
  engine_->ReleaseSnapshot(snapshot);
  snapshot = nullptr;
  for (unsigned attempt = 0; attempt < 500 && DeltaMemory() >= before / 2;
       ++attempt)
    Env::Default()->SleepForMicroseconds(10000);
  ASSERT_LT(DeltaMemory(), before / 2);
  ASSERT_NO_FATAL_FAILURE(ReadRow(0, false));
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
  for (unsigned attempt = 0; attempt < 100; ++attempt) {
    ASSERT_OK(GetLocalSstSpace(engine_->GetFileSystem(), "", &space));
    if (space.bytes == 0) break;
    Env::Default()->SleepForMicroseconds(1000);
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
  // Build the same residual-immutable pressure state that several independent
  // MemPurge completions can leave. No foreground writer requests a flush.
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
  // The three small live CUs fit in one memory output; pressure need not force
  // an SST or copy any whole CU's payload.
  ASSERT_EQ(local_->delta_payload_bytes, 0U);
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

TEST_F(DeltaLifecycleTest, ManualFlushSupersedesRunningRamReclamation) {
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
  SyncPoint::GetInstance()->SetCallBack(
      "FlushJob::MemPurge:BeforeKeepDeltaPayload", [&](void*) {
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
  static_cast<DBImpl*>(engine_->GetRootDB())->SweepDeltaReclamation();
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



TEST_F(DeltaLifecycleTest, NativeDeleteBinarySmallTailRetiresWithoutMoreWrites) {
  ASSERT_NO_FATAL_FAILURE(OpenEngine());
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
    ASSERT_EQ(local_->delta_payload_bytes, 0U);
    ASSERT_EQ(remote_->delta_payload_bytes, 0U);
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
          auto value = std::to_string(cu) + "/" + std::to_string(offset) +
                       "/" + std::to_string(event);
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
        ASSERT_OK(engine_->GetRootDB()->Get(old, handles_[2], kv.first,
                                            &value));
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
              ASSERT_TRUE(s.IsNotFound()) << s.ToString();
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

TEST_F(DeltaLifecycleTest,
       CuIndexAllVersionsPreservesConsumedHistoryFromRamAndSst) {
  cu_index_ = true;
  ASSERT_NO_FATAL_FAILURE(OpenEngine());
  std::vector<std::string> keys;
  for (uint32_t row = 17; row < 25; ++row)
    keys.push_back(DeltaBinaryKeyForTest(311, row, 5));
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



TEST_F(DeltaLifecycleTest, RowPublicationSpansSavepointHolesAndCommandSnapshot) {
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

TEST_F(DeltaLifecycleTest,
       CuIndexObservedTailKeepsNativeSnapshotWithLifecycleOff) {
  cu_index_ = true;
  ASSERT_NO_FATAL_FAILURE(OpenEngine(false));
  ASSERT_FALSE(engine_->GetOptions(handles_[2]).enable_delta_local_lifecycle);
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
  ASSERT_GT(gauss->GetOldestSequenceNumber(true), delete_seq);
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
  // GaussDB's native CSNLOG uses physical paths. Use the real local path
  // on both counted backends here; the other tests isolate the SST bytes in
  // two distinct directory trees. Both routes are still checked separately.
  auto local = std::make_shared<TestBackend>(FileSystem::Default());
  auto remote = std::make_shared<TestBackend>(FileSystem::Default());
  auto env = NewCompositeEnv(remote);
  Options opts;
  opts.env = env.get();
  opts.enable_sst_tiering = true;
  opts.sst_local_file_system = local;
  opts.create_if_missing = opts.create_missing_column_families = true;
  opts.write_wal_to_xlog = opts.write_manifest_to_xlog = false;
  opts.txndb_keep_min_log_policy = TxnDBKeepMinLogPolicy::kKeepEarliestWalLog;
  opts.index_cf_block_cache_size = 8U << 20;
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
  ColumnFamilyOptions index(opts), ordinary(opts), cudesc(opts);
  index.comparator = &cmp;
  index.sst_local_storage = cudesc.sst_local_storage = true;
  std::vector<ColumnFamilyDescriptor> cfs{{kDefaultColumnFamilyName, ordinary},
                                          {"index", index},
                                          {"delta", ordinary},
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
  const auto first = CommitSequenceNumber{COMMITSEQNO_FIRST_NORMAL};
  for (unsigned round = 0; round < 2; ++round) {
    std::unique_ptr<Transaction> writer(
        engine->BeginTransaction(WriteOptions()));
    ASSERT_OK(writer->SetName(std::to_string(100001 + round)));
    for (unsigned cf = 1; cf < handles.size(); ++cf) {
      ASSERT_OK(writer->PutUnlock(handles[cf], key, round ? "new" : "old"));
    }
    ASSERT_OK(writer->FlushWriteBufferToDB());
    ASSERT_OK(writer->Prepare());
    ASSERT_OK(writer->CommitWithCsn(first + round));
    writer.reset();
    for (unsigned cf = 1; cf < handles.size(); ++cf) {
      ASSERT_OK(engine->Flush(FlushOptions(), handles[cf]));
    }
  }
  ASSERT_EQ(local->writes, 4U);
  ASSERT_EQ(remote->writes, 2U);
  std::unique_ptr<Transaction> reader(engine->BeginTransaction(WriteOptions()));
  ASSERT_OK(reader->SetName("100003"));
  ReadOptions ro;
  ro.xmin = 100000;
  for (unsigned cf = 1; cf < handles.size(); ++cf) {
    std::string v;
    ro.snapshot_csn = first + 1;
    ASSERT_OK(reader->Get(ro, handles[cf], key, &v));
    ASSERT_EQ(v, "old");
    ro.snapshot_csn = first + 2;
    ASSERT_OK(reader->Get(ro, handles[cf], key, &v));
    ASSERT_EQ(v, "new");
  }
  ASSERT_OK(reader->Rollback());
  reader.reset();
  uint64_t redo = 1;
  ASSERT_OK(engine->Checkpoint(&redo, handles, false));
  close();
  raw = nullptr;
  ASSERT_OK(TransactionDB::Open(opts, txopts, path, cfs, &handles, &raw));
  engine.reset(raw);
  reader.reset(engine->BeginTransaction(WriteOptions()));
  ASSERT_OK(reader->SetName("100004"));
  for (unsigned cf = 1; cf < handles.size(); ++cf) {
    std::string v;
    ASSERT_OK(reader->Get(ro, handles[cf], key, &v));
    ASSERT_EQ(v, "new");
  }
  ASSERT_OK(reader->Rollback());
}
#endif  // OS_WIN
}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
