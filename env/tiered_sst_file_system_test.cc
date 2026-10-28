// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
#include "rocksdb/utilities/tiered_sst_file_system.h"

#include <algorithm>
#include <atomic>
#include <ctime>
#include <filesystem>
#include <functional>
#include <future>
#include <thread>

#include "env/env_chroot.h"
#include "file/filename.h"
#include "rocksdb/convenience.h"
#include "rocksdb/db.h"
#include "rocksdb/experimental.h"
#include "rocksdb/sst_file_writer.h"
#include "rocksdb/utilities/checkpoint.h"
#include "rocksdb/utilities/transaction_db.h"
#include "test_util/kvpack_point_comparator.h"
#include "test_util/testharness.h"
#include "test_util/testutil.h"
#include "util/scope_guard.h"
#include "utilities/transactions/gaussdb/lsn_csn_log.h"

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
                     bool journal, bool data)
        : FSWritableFileOwnerWrapper(std::move(f)),
          owner_(owner),
          journal_(journal),
          data_(data) {}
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
    bool journal_, data_;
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
      out->reset(new ControlledWriter(std::move(*out), this, journal, data));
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
      ConfigOptions(), ColumnFamilyOptions(), "sst_local_storage=true", &cf));
  ASSERT_TRUE(cf.sst_local_storage);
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
